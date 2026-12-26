use crate::{
    metrics,
    pb::*,
    s3::S3Client,
    shard::*,
    tls::Socket,
    wal::{Wal, MAX_RECORD_BYTES},
    Config,
};
use prost::Message as Prost;
use raft::{
    eraftpb::{
        ConfChange, ConfChangeType, Entry, EntryType, HardState, Message, MessageType, Snapshot,
    },
    storage::MemStorage,
    RawNode, StateRole, Storage,
};
use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap, HashSet, VecDeque},
    fs, io,
    sync::{
        atomic::{
            AtomicBool, AtomicU64, Ordering,
            Ordering::{Acquire, Release},
        },
        Arc, Mutex, RwLock,
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::{
        mpsc::{self, UnboundedReceiver as Rx, UnboundedSender as Tx},
        oneshot, watch, Notify, Semaphore,
    },
    time::{sleep, timeout},
};

mod coordinator;
mod lease_router;
mod tiering;
mod transport;

pub use coordinator::MemberChange;
use lease_router::LeaseDirectory;
use tiering::{fetch_bucket, Flights};
use transport::{packet, PacketKind, PeerHandle, FORWARD_TIMEOUT};

#[derive(Clone, Prost)]
struct Record {
    #[prost(uint64, tag = "1")]
    seq: u64,
    #[prost(message, optional, tag = "2")]
    hs: Option<HardState>,
    #[prost(message, repeated, tag = "3")]
    entries: Vec<Entry>,
    #[prost(message, optional, tag = "4")]
    snap: Option<Snapshot>,
    #[prost(message, optional, tag = "5")]
    bootstrap: Option<Membership>,
}

impl Record {
    fn from_ready(seq: &mut u64, entries: Vec<Entry>, hs: Option<HardState>) -> Vec<Self> {
        let mut record = Self {
            seq: *seq + 1,
            hs,
            ..Default::default()
        };
        let mut records = Vec::new();
        let mut size = record.encoded_len();
        for entry in entries {
            let len = prost::encoding::message::encoded_len(3, &entry);
            if size + len > MAX_RECORD_BYTES {
                let next = Self {
                    seq: record.seq + 1,
                    hs: record.hs.take(),
                    ..Default::default()
                };
                record.hs = next.hs.clone();
                if let Some(hs) = &mut record.hs {
                    hs.commit = hs.commit.min(record.entries.last().unwrap().index);
                }
                records.push(record);
                record = next;
                size = record.encoded_len();
            }
            size += len;
            record.entries.push(entry);
        }
        *seq = record.seq;
        records.push(record);
        records
    }
}

struct Disk {
    records: Vec<(u32, Record)>,
    done: Completion,
}

enum Completion {
    Bootstrap(oneshot::Sender<()>),
    Worker(Tx<(usize, Input)>, Vec<(usize, u64)>),
}

enum Write {
    Batch(Disk),
    Checkpoint(u32, u64),
}

fn batcher(
    wal: &mut Wal,
    mut checkpoints: HashMap<u32, u64>,
    mut rx: Rx<Write>,
    workers: Vec<Tx<(usize, Input)>>,
) {
    let mut requested = HashMap::<u32, Instant>::new();
    let mut next_scan = Instant::now();
    wal.truncate_before(&checkpoints).unwrap();
    while let Some(first) = rx.blocking_recv() {
        let mut done = vec![];
        let mut gc = false;
        for write in std::iter::once(first).chain(std::iter::from_fn(|| rx.try_recv().ok())) {
            match write {
                Write::Batch(d) => {
                    for (id, r) in d.records {
                        wal.append(1, id, r.seq, &r.encode_to_vec()).unwrap()
                    }
                    done.push(d.done);
                }
                Write::Checkpoint(id, seq) => {
                    checkpoints.insert(id, seq);
                    gc = true;
                }
            }
        }
        if !done.is_empty() {
            wal.sync().unwrap();
            for completion in done {
                match completion {
                    Completion::Bootstrap(tx) => {
                        let _ = tx.send(());
                    }
                    Completion::Worker(tx, ready) => {
                        for (id, number) in ready {
                            let _ = tx.send((id, Input::Persisted(number)));
                        }
                    }
                }
            }
        }
        if gc {
            wal.truncate_before(&checkpoints).unwrap()
        }
        let now = Instant::now();
        if !gc && now < next_scan {
            continue;
        }
        for id in wal.pinned_shards(&checkpoints, 4) {
            if requested.get(&id).is_some_and(|&until| now < until) {
                continue;
            }
            next_scan = now + Duration::from_secs(1);
            requested.insert(id, next_scan);
            let i = id as usize;
            let _ = workers[i % workers.len()].send((i, Input::ForceCheckpoint));
        }
    }
}

async fn persist(tx: &Tx<Write>, records: Vec<(u32, Record)>) {
    if records.is_empty() {
        return;
    }
    let (done, rx) = oneshot::channel();
    tx.send(Write::Batch(Disk {
        records,
        done: Completion::Bootstrap(done),
    }))
    .unwrap();
    rx.await.unwrap()
}

type EncodedSnapshot = (u64, Arc<Vec<u8>>);

fn encode_snapshot(
    capture: Captured,
    membership: Membership,
    s3: Option<&S3Client>,
) -> Result<Vec<u8>, Error> {
    let image = capture.raft_image(membership, |stub| {
        tokio::runtime::Handle::current().block_on(fetch_bucket(s3.unwrap(), stub))
    })?;
    Ok(image.encode_to_vec())
}

fn snapshot_data(
    cache: &Option<EncodedSnapshot>,
    index: u64,
    state: &RwLock<Shard>,
    membership: &Membership,
) -> impl FnOnce(Option<&S3Client>) -> Result<Arc<Vec<u8>>, Error> {
    let data = match cache {
        Some((cached, bytes)) if *cached == index => Ok(bytes.clone()),
        _ => Err((state.read().unwrap().capture(), membership.clone())),
    };
    move |s3| match data {
        Ok(bytes) => Ok(bytes),
        Err((capture, members)) => encode_snapshot(capture, members, s3).map(Arc::new),
    }
}

fn checkpoint_key(shard: usize) -> String {
    format!("checkpoints/shard-{shard}/latest.snap")
}

fn write_snapshot(dir: &std::path::Path, id: usize, bytes: &[u8]) -> io::Result<()> {
    write_checkpoint_file(dir, &format!("{id}.snap"), bytes)
}

fn write_checkpoint_file(dir: &std::path::Path, name: &str, bytes: &[u8]) -> io::Result<()> {
    let path = dir.join(name);
    let tmp = path.with_extension("tmp");
    fs::write(&tmp, bytes)?;
    fs::File::open(&tmp)?.sync_all()?;
    fs::rename(tmp, path)?;
    fs::File::open(dir)?.sync_all()
}

fn retired_seq(dir: &std::path::Path, i: usize) -> Option<u64> {
    match fs::read(dir.join(format!("{i}.retired"))) {
        Ok(bytes) => Some(u64::from_le_bytes(bytes.try_into().unwrap())),
        Err(err) if err.kind() == io::ErrorKind::NotFound => None,
        Err(err) => panic!("reading retirement checkpoint: {err}"),
    }
}

async fn retire_shard(e: &Engine, i: usize, seq: u64) {
    // The active WAL may still contain a suffix of the retired log after GC.
    let dir = e.cfg.dir.join("snap");
    tokio::task::spawn_blocking(move || {
        write_checkpoint_file(&dir, &format!("{i}.retired"), &seq.to_le_bytes()).unwrap();
        if let Err(err) = fs::remove_file(dir.join(format!("{i}.snap"))) {
            assert_eq!(err.kind(), io::ErrorKind::NotFound, "{err}");
        }
    })
    .await
    .unwrap();
    e.retired_seqs.lock().unwrap().insert(i, seq);
    e.disk.send(Write::Checkpoint(i as u32, seq)).unwrap();
}

#[derive(Default)]
struct Upload {
    scheduled: AtomicU64,
    uploaded: tokio::sync::Mutex<u64>,
}

fn save_snapshot(
    e: &Engine,
    id: u32,
    mut record: Record,
    captured: Option<(Captured, Membership)>,
    upload_to_s3: bool,
) -> oneshot::Receiver<Option<EncodedSnapshot>> {
    let dir = e.cfg.dir.join("snap");
    let disk = e.disk.clone();
    let (tx, rx) = oneshot::channel();
    let s3 = e.cfg.s3.clone();
    let upload = e.uploads[id as usize].clone();
    let handle = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || {
        let snap = record.snap.as_mut().unwrap();
        if let Some((capture, membership)) = captured {
            match encode_snapshot(capture, membership, s3.as_ref()) {
                Ok(data) => snap.data = data,
                Err((_, err)) => {
                    metrics::SNAPSHOTS[1].fetch_add(1, Ordering::Relaxed);
                    eprintln!("snapshot encoding failed: {err}");
                    let _ = tx.send(None);
                    return;
                }
            }
        }
        let index = snap.get_metadata().index;
        let result = write_snapshot(&dir, id as usize, &record.encode_to_vec());
        metrics::SNAPSHOTS[result.is_err() as usize].fetch_add(1, Ordering::Relaxed);
        result.unwrap();
        let _ = disk.send(Write::Checkpoint(id, record.seq));
        let snap = record.snap.unwrap();
        let Some(s3) = s3.filter(|_| upload_to_s3) else {
            let _ = tx.send(Some((index, Arc::new(snap.data))));
            return;
        };
        // A clean replica must not inherit the leader's WAL sequence, vote or log suffix.
        let meta = snap.get_metadata();
        let shared = Record {
            seq: 1,
            hs: Some(HardState {
                term: meta.term,
                vote: 0,
                commit: meta.index,
            }),
            snap: Some(snap.clone()),
            bootstrap: None,
            entries: vec![],
        };
        let _ = tx.send(Some((index, Arc::new(snap.data))));
        let shared_bytes = shared.encode_to_vec();
        upload.scheduled.fetch_max(index, Ordering::Relaxed);
        handle.spawn(async move {
            let mut uploaded = upload.uploaded.lock().await;
            if index <= *uploaded || index < upload.scheduled.load(Ordering::Relaxed) {
                return;
            }
            let key = checkpoint_key(id as usize);
            let result = s3.put_object(&key, &shared_bytes).await;
            metrics::S3_CHECKPOINTS[result.is_err() as usize].fetch_add(1, Ordering::Relaxed);
            match result {
                Ok(()) => *uploaded = index,
                Err(err) => eprintln!("upload {key}: {err}"),
            }
        });
    });
    rx
}

type Response = oneshot::Sender<Reply>;
enum Input {
    Retire,
    ForceCheckpoint,
    Persisted(u64),
    Raft(Box<Message>),
    Encoded(EncodedSnapshot),
    SnapshotSent(u64, raft::SnapshotStatus),
    Call(Box<Command>, Response),
}

const TICK: Duration = Duration::from_millis(50);
const ELECTION_TICKS: usize = 20;
struct PendingWrite {
    number: u64,
    through: u64,
    messages: Vec<Message>,
}

struct Group {
    persisting: VecDeque<PendingWrite>,
    deferred: Option<(u64, Vec<Entry>)>,
    startup_quiet_until: Option<Instant>,
    id: u32,
    node: RawNode<MemStorage>,
    state: Arc<RwLock<Shard>>,
    seq: u64,
    applied: u64,
    last_snap: u64,
    checkpoint_needed: bool,
    pending: HashMap<Vec<u8>, (Instant, Command, Response)>,
    reads: Vec<(u64, Vec<u8>)>,
    ack: HashMap<u64, Instant>,
    snapshotting: Option<oneshot::Receiver<Option<EncodedSnapshot>>>,
    cached: Option<EncodedSnapshot>,
    term: u64,
    expirations: BinaryHeap<Reverse<(i64, i64)>>,
    membership: Membership,
}

fn unavailable() -> Error {
    (status::UNAVAILABLE, "etcdserver: no leader".into())
}

struct LeaseState {
    term: AtomicU64,
    lease_until_ns: AtomicU64,
    lead_commit: AtomicU64,
    applied: AtomicU64,
    applied_tx: watch::Sender<u64>,
}

impl LeaseState {
    fn new() -> Self {
        Self {
            term: AtomicU64::new(0),
            lease_until_ns: AtomicU64::new(0),
            lead_commit: AtomicU64::new(0),
            applied: AtomicU64::new(0),
            applied_tx: watch::Sender::new(0),
        }
    }

    fn set_applied(&self, index: u64) {
        if self.applied.load(Ordering::Relaxed) != index {
            self.applied.store(index, Release);
            self.applied_tx.send_replace(index);
        }
    }

    fn is_ready(&self, now_ns: u64) -> bool {
        self.lease_until_ns.load(Acquire) > now_ns
            && self.lead_commit.load(Acquire) <= self.applied.load(Acquire)
    }
}

type Quotas = Mutex<HashMap<Arc<str>, Arc<Semaphore>>>;

/// Lock order when nesting locks:
/// * changes -> states[0] -> memberships
/// * states[i] -> leases.grants -> leases.bound
/// * Cross-shard watches acquire states[0..N] in ascending order.
pub struct Engine {
    lease_states: Vec<LeaseState>,
    uploads: Vec<Arc<Upload>>,
    rehydrating: Flights,
    rehydrate_limit: Arc<Semaphore>,
    cfg: Arc<Config>,
    states: Vec<Arc<RwLock<Shard>>>,
    local: Vec<AtomicBool>,
    workers: Vec<Tx<(usize, Input)>>,
    disk: Tx<Write>,
    leaders: Vec<AtomicU64>,
    leases: LeaseDirectory,
    epoch: Instant,
    peers: RwLock<HashMap<u64, PeerHandle>>,
    memberships: RwLock<Vec<Membership>>,
    retired_seqs: Mutex<HashMap<usize, u64>>,
    changes: tokio::sync::Mutex<()>,
    waiting: Mutex<HashMap<u64, Response>>,
    next: AtomicU64,
    quotas: Vec<Quotas>,
}

impl Engine {
    pub fn shard_count(&self) -> usize {
        self.states.len()
    }

    pub async fn watch_create(
        &self,
        req: WatchCreateRequest,
        tx: Sink,
    ) -> Result<Vec<usize>, Error> {
        let cross = spans_multiple_shards(&req.key, &req.range_end) && self.shard_count() > 1;
        if cross {
            if self.cfg.replication_factor > 0 {
                return Err((
                    status::UNIMPLEMENTED,
                    "cross-shard watch requires full replication".into(),
                ));
            }
            let mut states: Vec<_> = self.states.iter().map(|s| s.write().unwrap()).collect();
            if req.start_revision != 0 {
                let i = shard_for_key(&req.key, states.len());
                states[i].watch(req, tx, true, true);
                return Ok(vec![]);
            }
            for (i, state) in states.iter_mut().enumerate() {
                state.watch(req.clone(), tx.clone(), i == 0, true);
            }
            return Ok((0..states.len()).collect());
        }

        let i = shard_for_key(&req.key, self.shard_count());
        loop {
            {
                let mut state = self.states[i].write().unwrap();
                if !self.is_local_shard(i) {
                    return Err((status::UNAVAILABLE, "shard not hosted on this node".into()));
                }
                if state.cold_targets_for_watch(&req).is_empty() {
                    return Ok(if state.watch(req, tx, true, false) {
                        vec![i]
                    } else {
                        vec![]
                    });
                }
            }
            self.ensure_hot_for_watch(i, &req).await?;
        }
    }

    pub fn watch_cancel(&self, shards: &[usize], tx: &Sink, id: i64) {
        for &i in shards {
            self.states[i].write().unwrap().cancel(tx, id);
        }
    }

    pub fn watch_progress(&self, shards: &[usize]) -> i64 {
        if let &[i] = shards {
            let state = self.states[i].read().unwrap();
            if self.is_local_shard(i) {
                return state.rev;
            }
        }
        self.states[0].read().unwrap().rev
    }

    pub fn leader_count(&self) -> usize {
        self.leaders
            .iter()
            .filter(|l| l.load(Ordering::Relaxed) == self.cfg.id)
            .count()
    }

    pub async fn export(&self, i: usize) -> Result<(i64, bytes::Bytes), Error> {
        let data = self
            .call(
                i,
                Command {
                    export: true,
                    ..Default::default()
                },
                false,
            )
            .await?;
        let data = bytes::Bytes::from(data);
        let rev = i64::from_be_bytes(data.get(..8).ok_or_else(unavailable)?.try_into().unwrap());
        Ok((rev, data.slice(8..)))
    }

    fn initial_members(
        initial: &Membership,
        shard: usize,
        replication_factor: usize,
    ) -> Vec<PeerInfo> {
        let mut members = initial.members.clone();
        let offset = (shard - 1) % members.len();
        members.rotate_left(offset);
        if replication_factor > 0 {
            members.truncate(replication_factor);
        }
        members
    }

    async fn restore_checkpoints(
        cfg: &Config,
        dir: &std::path::Path,
        initial: &Membership,
    ) -> io::Result<bool> {
        for entry in fs::read_dir(&cfg.dir)?.chain(fs::read_dir(dir)?) {
            let path = entry?.path();
            if path
                .extension()
                .is_some_and(|ext| ext == "wal" || ext == "snap")
            {
                return Ok(false);
            }
        }
        let s3 = cfg.s3.as_ref().unwrap();
        let mut restored = Vec::new();
        let mut topology: Option<Topology> = None;
        for i in 0..cfg.shards {
            // The control checkpoint is fetched first and defines placement after rebalances.
            if i > 0 {
                let assigned = match &topology {
                    Some(t) => t
                        .shards
                        .get(i)
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::InvalidData,
                                format!("missing placement for shard {i}"),
                            )
                        })?
                        .voters
                        .contains(&cfg.id),
                    None => Self::initial_members(initial, i, cfg.replication_factor)
                        .iter()
                        .any(|p| p.id == cfg.id),
                };
                if !assigned {
                    continue;
                }
            }
            let key = checkpoint_key(i);
            if let Some(bytes) = s3.get_object(&key).await? {
                let snap = Record::decode(bytes.as_slice())?.snap.ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("missing snapshot in {key}"),
                    )
                })?;
                if i == 0 {
                    topology = Image::decode(snap.data.as_slice())?.topology()?;
                }
                restored.push((i, bytes));
            }
        }
        for (i, bytes) in &restored {
            write_snapshot(dir, *i, bytes)?;
        }
        Ok(!restored.is_empty())
    }

    async fn recover(
        cfg: Arc<Config>,
        count: usize,
    ) -> (Arc<Self>, Vec<(Vec<Group>, Rx<(usize, Input)>)>) {
        let n = cfg.shards;
        let mut groups: Vec<Vec<Group>> = (0..count).map(|_| vec![]).collect();
        let mut states = vec![];
        let mut stores = vec![];
        let mut seq = vec![0; n];
        let mut retired = HashMap::new();
        let initial = Membership {
            max_id: *cfg.peers.keys().next_back().unwrap(),
            members: cfg
                .peers
                .iter()
                .map(|(&id, peer)| PeerInfo {
                    id,
                    peer: peer.clone(),
                    client: cfg.clients.get(&id).cloned().unwrap_or_default(),
                })
                .collect(),
        };
        let mut memberships = vec![
            if cfg.join {
                Membership::default()
            } else {
                initial.clone()
            };
            n
        ];
        let mut checkpoints = HashMap::new();
        let mut bound = HashMap::new();
        let dir = cfg.dir.join("snap");
        fs::create_dir_all(&dir).unwrap();
        fs::File::open(&cfg.dir).unwrap().sync_all().unwrap();
        let s3_restored = cfg.s3_restore
            && Self::restore_checkpoints(&cfg, &dir, &initial)
                .await
                .expect("S3 checkpoint restore failed");
        for i in 0..n {
            let store = MemStorage::new();
            let mut s = Shard::new(cfg.retain);
            let mut path = dir.join(format!("{i}.snap"));
            let retired_at = retired_seq(&dir, i);
            if retired_at.is_none() && !path.try_exists().unwrap() {
                path = cfg.dir.join(format!("{i}.snap"));
            }
            if let Some(last) = retired_at {
                seq[i] = last;
                checkpoints.insert(i as u32, last);
                retired.insert(i, last);
            }
            if path.try_exists().unwrap() {
                let bytes = fs::read(path).unwrap();
                // metabackup wraps the exported image in a bare genesis Snapshot.
                let r = if bytes.first() == Some(&0x0a) {
                    let snap = Snapshot::decode(bytes.as_slice()).unwrap();
                    let meta = snap.get_metadata();
                    assert_eq!((meta.index, meta.term), (1, 1));
                    Record {
                        hs: Some(HardState {
                            term: 1,
                            commit: 1,
                            ..Default::default()
                        }),
                        snap: Some(snap),
                        ..Default::default()
                    }
                } else {
                    Record::decode(bytes.as_slice()).unwrap()
                };
                if retired_at.is_none_or(|last| r.seq > last) {
                    retired.remove(&i);
                    let snap = r.snap.unwrap();
                    let mut image = Image::decode(snap.data.as_slice()).unwrap();
                    memberships[i] = image.membership.take().unwrap_or_else(|| initial.clone());
                    memberships[i].validate(&snap);
                    s.restore(image);
                    store.wl().apply_snapshot(snap).unwrap();
                    store.wl().append(&r.entries).unwrap();
                    store.wl().set_hardstate(r.hs.unwrap());
                    seq[i] = r.seq;
                    checkpoints.insert(i as u32, r.seq);
                }
            }
            bound.extend(s.leases.keys().map(|&id| (id, i)));
            states.push(Arc::new(RwLock::new(s)));
            stores.push(store)
        }
        let mut wal = Wal::open(&cfg.dir, |_, id, b| {
            let r = Record::decode(b)?;
            let i = id as usize;
            if r.seq > seq[i] {
                assert_eq!(seq[i] + 1, r.seq);
                seq[i] = r.seq;
                if let Some(m) = r.bootstrap {
                    memberships[i] = m;
                }
                let mut w = stores[i].wl();
                w.append(&r.entries).unwrap();
                if let Some(h) = r.hs {
                    w.set_hardstate(h)
                }
            }
            Ok(r.seq)
        })
        .unwrap();
        let (disk, rx) = mpsc::unbounded_channel();
        // WAL replay starts with the original voter list even if --peers changed.
        let original = memberships[0].clone();
        let local: Vec<_> = (0..n).map(|_| AtomicBool::new(false)).collect();
        let mut bootstrap = vec![];
        for (i, store) in stores.into_iter().enumerate() {
            if retired.contains_key(&i) {
                continue;
            }
            let recovered = seq[i] != 0 || store.first_index().unwrap() != 1;
            if i > 0 && !recovered && !cfg.join && !original.members.is_empty() {
                let m = &mut memberships[i];
                let control = states[0].read().unwrap();
                if let Some(t) = &control.topology {
                    // A placement may already name a target that has no snapshot yet.
                    if cfg.replication_factor > 0 && !s3_restored {
                        continue;
                    }
                    m.max_id = original.max_id;
                    m.members = t.shards[i]
                        .voters
                        .iter()
                        .filter_map(|id| original.members.iter().find(|p| p.id == *id).cloned())
                        .collect();
                } else {
                    m.members = Self::initial_members(&original, i, cfg.replication_factor);
                }
            }
            if !recovered && i > 0 && cfg.replication_factor > 0 && !memberships[i].contains(cfg.id)
            {
                continue;
            }
            local[i].store(true, Ordering::Relaxed);
            if !recovered {
                seq[i] = 1;
                bootstrap.push((
                    i as u32,
                    Record {
                        seq: 1,
                        bootstrap: Some(memberships[i].clone()),
                        ..Default::default()
                    },
                ));
            }
            groups[i % count].push(Group::new(
                &cfg,
                i,
                store,
                states[i].clone(),
                memberships[i].clone(),
                seq[i],
                recovered,
            ));
        }
        let (workers, inputs): (Vec<_>, Vec<_>) =
            (0..count).map(|_| mpsc::unbounded_channel()).unzip();
        let notify = workers.clone();
        std::thread::spawn(move || batcher(&mut wal, checkpoints, rx, notify));
        persist(&disk, bootstrap).await;
        let e = Arc::new(Self {
            local,
            memberships: RwLock::new(memberships),
            retired_seqs: Mutex::new(retired),
            changes: Default::default(),
            rehydrate_limit: Arc::new(Semaphore::new(cfg.cold_max_rehydrate)),
            cfg,
            leaders: (0..n).map(|_| AtomicU64::new(0)).collect(),
            leases: LeaseDirectory::new(bound),
            epoch: Instant::now(),
            lease_states: (0..n).map(|_| LeaseState::new()).collect(),
            workers,
            states,
            disk,
            peers: Default::default(),
            waiting: Mutex::default(),
            next: AtomicU64::new(now() as u64 * 1000),
            quotas: (0..n).map(|_| Mutex::default()).collect(),
            uploads: (0..n).map(|_| Arc::default()).collect(),
            rehydrating: Mutex::default(),
        });
        // Replay committed configuration changes before accepting MemberList.
        for gs in &mut groups {
            for g in gs.iter() {
                e.lease_states[g.id as usize].set_applied(g.applied);
            }
            flush(&e, gs).await;
        }
        (e, groups.into_iter().zip(inputs).collect())
    }

    pub async fn start(cfg: Arc<Config>, listener: TcpListener) -> Arc<Self> {
        if let Some(s3) = &cfg.s3 {
            if let Err(err) = s3.ensure_bucket().await {
                eprintln!("S3 bucket unavailable: {err}");
                let s3 = s3.clone();
                tokio::spawn(async move {
                    loop {
                        sleep(Duration::from_secs(5)).await;
                        if s3.ensure_bucket().await.is_ok() {
                            break;
                        }
                    }
                });
            }
        }
        let n = cfg.shards;
        let count = n.min(4.max(std::thread::available_parallelism().unwrap().get() * 2));
        let (e, workers) = Self::recover(cfg, count).await;
        e.refresh_peers();
        if let Some(s3) = e.cfg.s3.clone().filter(|_| e.cfg.cold_idle_sec > 0) {
            tokio::spawn(e.clone().sweep(s3));
        }
        for (gs, input) in workers {
            tokio::spawn(worker(e.clone(), gs, input));
        }
        let coordinator = e.clone();
        tokio::spawn(async move {
            loop {
                sleep(Duration::from_millis(250)).await;
                if coordinator.cfg.replication_factor > 0 {
                    coordinator.retire_removed_shards().await;
                }
                if coordinator.leaders[0].load(Ordering::Relaxed) == coordinator.cfg.id {
                    coordinator.reconcile().await;
                }
            }
        });
        let engine = e.clone();
        tokio::spawn(async move {
            while let Ok((s, _)) = listener.accept().await {
                let e = engine.clone();
                tokio::spawn(async move {
                    let Ok(mut s) = e.cfg.peer_tls.accept(s).await else {
                        return;
                    };
                    if let Ok(Ok(id)) = timeout(Duration::from_secs(3), s.read_u64()).await {
                        if id < e.cfg.id {
                            if let Some(peer) = e.peers.read().unwrap().get(&id) {
                                let _ = peer.inbound.try_send(s);
                            }
                        }
                    }
                });
            }
        });
        e
    }

    fn request_key(&self) -> Vec<u8> {
        let mut key = self.cfg.id.to_be_bytes().to_vec();
        key.extend(self.id().to_be_bytes());
        key
    }

    fn id(&self) -> u64 {
        self.next.fetch_add(1, Ordering::Relaxed)
    }

    fn send(&self, i: usize, input: Input) {
        self.workers[i % self.workers.len()]
            .send((i, input))
            .unwrap()
    }

    pub fn max_request_bytes(&self) -> usize {
        self.cfg.max_request_bytes
    }

    fn now_ns(&self) -> u64 {
        self.epoch.elapsed().as_nanos() as u64
    }

    async fn call(&self, i: usize, c: Command, forwarded: bool) -> Reply {
        if c.is_read() && self.is_local_shard(i) {
            let ls = &self.lease_states[i];
            let term = ls.term.load(Acquire);
            if term != 0 && ls.lease_until_ns.load(Acquire) > self.now_ns() {
                let target = ls.lead_commit.load(Acquire);
                if ls.applied.load(Acquire) < target {
                    let mut rx = ls.applied_tx.subscribe();
                    let _ = timeout(Duration::from_millis(50), rx.wait_for(|&a| a >= target)).await;
                }
                let state = self.hot_read(i, &c).await?;
                if ls.is_ready(self.now_ns()) && ls.term.load(Acquire) == term {
                    return state.read(&c);
                }
            }
        }
        let retry = !forwarded && i > 0 && self.cfg.replication_factor > 0 && c.op.is_some();
        let deadline = Instant::now() + FORWARD_TIMEOUT;
        loop {
            let local = self.is_local_shard(i);
            let hint = self.leaders[i].load(Ordering::Relaxed);
            if local && (forwarded || hint == self.cfg.id || (!retry && hint == 0)) {
                break;
            }
            if forwarded {
                return Err(unavailable());
            }
            let voters = if local && !retry {
                vec![hint]
            } else {
                let mut voters = self.shard_voters(i);
                // Until removal commits, the previous voter may still be leader.
                if hint != 0 && !voters.contains(&hint) {
                    voters.push(hint)
                }
                if c.placement.is_some() {
                    for peer in &self.memberships.read().unwrap()[0].members {
                        if !voters.contains(&peer.id) {
                            voters.push(peer.id)
                        }
                    }
                }
                voters.sort_by_key(|&id| id != hint);
                voters
            };
            for target in voters.into_iter().filter(|&id| id != self.cfg.id) {
                match self
                    .try_remote(target, PacketKind::Forward, i, c.encode_to_vec())
                    .await?
                {
                    Err((status::UNAVAILABLE, _)) if !local || retry => continue,
                    Ok(data) => {
                        if !local {
                            self.leaders[i].store(target, Ordering::Relaxed);
                        }
                        return Ok(data);
                    }
                    Err(err) => return Err(err),
                }
            }
            if !retry || Instant::now() >= deadline {
                return Err(unavailable());
            }
            sleep(Duration::from_millis(20)).await;
        }
        self.ensure_hot_for_command(i, &c).await?;
        let mut permits = vec![];
        if self.cfg.quota > 0 {
            if let Some(op) = &c.op {
                let mut keys = std::collections::BTreeSet::new();
                op.visit(&mut |k, _, mutation| {
                    if mutation.is_some() {
                        if let Some((ks, _)) = split(k) {
                            keys.insert(ks);
                        }
                    }
                });
                let mut quotas = self.quotas[i].lock().unwrap();
                for key in keys {
                    let q = quotas.get(key).cloned().unwrap_or_else(|| {
                        let q = Arc::new(Semaphore::new(self.cfg.quota));
                        quotas.insert(Arc::from(key), q.clone());
                        q
                    });
                    permits.push(q.try_acquire_owned().map_err(|_| {
                        metrics::REJECTIONS.fetch_add(1, Ordering::Relaxed);
                        (
                            status::RESOURCE_EXHAUSTED,
                            "too many requests for keyspace".into(),
                        )
                    })?)
                }
            }
        }
        let (tx, rx) = oneshot::channel();
        self.send(i, Input::Call(Box::new(c), tx));
        timeout(Duration::from_secs(4), rx)
            .await
            .map_err(|_| unavailable())?
            .map_err(|_| unavailable())?
    }

    pub async fn execute(&self, op: RequestOp) -> Reply {
        let mut shard = None;
        let mut invalid_key = false;
        let mut leases = vec![];
        let mut cross = false;
        op.visit(&mut |k, end, l| {
            cross |= spans_multiple_shards(k, end);
            let i = shard_for_key(k, self.cfg.shards);
            if k.is_empty() || shard.replace(i).is_some_and(|x| x != i) {
                invalid_key = true
            }
            if let Some(id) = l.filter(|id| *id != 0 && !leases.contains(id)) {
                leases.push(id)
            }
        });
        if cross {
            return Err(invalid("cross-shard range/delete is unsupported"));
        }
        if invalid_key {
            return Err(invalid("empty key or cross-shard transaction"));
        }
        let i = shard.unwrap_or(0);
        let serializable = op.request_range.as_ref().is_some_and(|q| q.serializable);
        let mut c = Command {
            op: Some(op),
            ..Default::default()
        };
        if serializable && self.is_local_shard(i) {
            let state = self.hot_read(i, &c).await?;
            if self.is_local_shard(i) && self.memberships.read().unwrap()[i].contains(self.cfg.id) {
                return state.read(&c);
            }
        }
        let mut claimed = Vec::new();
        for id in leases {
            if self.leases.locate(id) == Some(i) {
                continue;
            }
            let node = LeaseDirectory::creator(id, self.cfg.id);
            let result = if node == self.cfg.id {
                self.leases.claim(id, i)
            } else {
                self.remote(node, PacketKind::Claim, i, id.to_be_bytes().to_vec())
                    .await
            };
            match result {
                Ok(b) => {
                    c.grants
                        .push(LeaseGrantRequest::decode(b.as_slice()).map_err(|_| unavailable())?);
                    claimed.push((id, node));
                }
                Err((status::NOT_FOUND, _)) => continue,
                Err(err) => return Err(err),
            }
        }
        let is_txn = c.op.as_ref().is_some_and(|op| op.request_txn.is_some());
        let result = self.call(i, c, false).await;
        for (id, node) in claimed {
            let local = self.is_local_shard(i);
            if node == self.cfg.id && local {
                continue;
            }
            let bound = if result.is_ok() && !is_txn {
                true
            } else if local {
                self.leases.locate(id) == Some(i)
            } else {
                let lookup = Command {
                    lookup: Some(LeaseTimeToLiveRequest { id, keys: false }),
                    ..Default::default()
                };
                match self.call(i, lookup, false).await {
                    Ok(_) => true,
                    Err((status::NOT_FOUND, _)) => false,
                    Err(_) => continue,
                }
            };
            if node == self.cfg.id {
                self.leases.finalize_claim(id, i, bound);
            } else {
                let mut data = id.to_be_bytes().to_vec();
                data.push(u8::from(bound));
                let _ = self.remote(node, PacketKind::FinalizeClaim, i, data).await;
            }
        }
        result
    }

    pub async fn compact(&self, revision: i64) -> Reply {
        if revision <= 0 {
            return Err(invalid("invalid revision"));
        }
        self.call(
            0,
            Command {
                compact: revision,
                ..Default::default()
            },
            false,
        )
        .await
    }
}
impl Command {
    fn is_read(&self) -> bool {
        self.export || self.lookup.is_some() || self.op.as_ref().is_some_and(RequestOp::read_only)
    }
}

fn quorum_time(ack: &HashMap<u64, Instant>, voters: usize) -> Option<Instant> {
    // The leader counts itself without waiting for a response.
    let mut times: Vec<_> = ack.values().copied().chain([Instant::now()]).collect();
    times.sort_unstable_by(|a, b| b.cmp(a));
    times.get(voters / 2).copied()
}

impl Group {
    fn new(
        cfg: &Config,
        i: usize,
        store: MemStorage,
        state: Arc<RwLock<Shard>>,
        membership: Membership,
        seq: u64,
        recovered: bool,
    ) -> Self {
        store.wl().set_conf_state(raft::eraftpb::ConfState {
            voters: membership.members.iter().map(|p| p.id).collect(),
            ..Default::default()
        });
        let applied = store.first_index().unwrap() - 1;
        let preferred = cfg.peers.keys().nth(i % cfg.peers.len()) == Some(&cfg.id);
        let config = raft::Config {
            id: cfg.id,
            min_election_tick: if preferred { 20 } else { 30 },
            max_election_tick: if preferred { 26 } else { 40 },
            applied,
            check_quorum: true,
            pre_vote: true,
            election_tick: ELECTION_TICKS,
            heartbeat_tick: 2,
            max_size_per_msg: 4 << 20,
            ..Default::default()
        };
        let node = RawNode::new(
            &config,
            store,
            &slog::Logger::root(slog::Discard, slog::o!()),
        )
        .unwrap();
        Self {
            persisting: VecDeque::new(),
            deferred: None,
            startup_quiet_until: (!cfg.join && recovered)
                .then(|| Instant::now() + TICK * ELECTION_TICKS as u32),
            id: i as u32,
            node,
            state,
            seq,
            applied,
            last_snap: applied,
            pending: HashMap::new(),
            reads: vec![],
            ack: HashMap::new(),
            checkpoint_needed: false,
            snapshotting: None,
            cached: None,
            term: 0,
            expirations: BinaryHeap::new(),
            membership,
        }
    }

    fn update_leader(&self, e: &Engine) {
        let leader = self.node.raft.leader_id;
        let shard = self.id as usize;
        let previous = e.leaders[shard].swap(leader, Ordering::Relaxed);
        if previous != leader {
            if previous != 0 {
                e.leases.clear_claims(shard);
            }
            metrics::CHANGES.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn update_membership(&mut self, e: &Arc<Engine>) {
        self.invalidate_quorum(e);
        e.memberships.write().unwrap()[self.id as usize] = self.membership.clone();
        e.refresh_peers();
    }

    fn propose_change(
        &mut self,
        key: Vec<u8>,
        cc: &ConfChange,
        placement: bool,
    ) -> Result<bool, Error> {
        if self.node.raft.has_pending_conf() {
            return Err(unavailable());
        }
        let add = cc.get_change_type() == ConfChangeType::AddNode;
        if add {
            let p =
                PeerInfo::decode(cc.context.as_slice()).map_err(|_| invalid("invalid member"))?;
            if self.membership.members.contains(&p) {
                return Ok(false);
            }
            if p.id != cc.node_id
                || (!placement && p.id <= self.membership.max_id)
                || self.membership.contains(p.id)
                || self.membership.members.iter().any(|m| m.peer == p.peer)
            {
                return Err((status::ALREADY_EXISTS, "member already exists".into()));
            }
        } else if !self.membership.contains(cc.node_id) {
            return Ok(false);
        } else if self.membership.members.len() == 1 {
            return Err(invalid("cannot remove last voter"));
        }
        self.node
            .propose_conf_change(key, cc.clone())
            .map_err(|_| unavailable())?;
        Ok(true)
    }

    fn apply_change(&mut self, e: &Arc<Engine>, ent: &Entry) {
        let cc = ConfChange::decode(ent.data.as_slice()).unwrap();
        let conf = self.node.apply_conf_change(&cc).unwrap();
        if cc.get_change_type() == ConfChangeType::AddNode {
            let p = PeerInfo::decode(cc.context.as_slice()).unwrap();
            self.membership.max_id = self.membership.max_id.max(p.id);
            self.membership.members.push(p);
        } else {
            self.membership.members.retain(|p| p.id != cc.node_id);
            if cc.node_id == e.cfg.id && self.leader() {
                let term = self.node.raft.term;
                self.node.raft.become_follower(term, 0);
                self.update_leader(e);
            }
        }
        self.node.store().wl().set_conf_state(conf);
        self.update_membership(e);
        if let Some((_, _, tx)) = self.pending.remove(&ent.context) {
            let _ = tx.send(Ok(vec![]));
        }
    }

    fn invalidate(&mut self, e: &Engine) {
        self.expirations = BinaryHeap::new();
        self.invalidate_quorum(e);
        self.pending.retain(|_, (_, c, _)| !c.renew);
        for l in self.state.write().unwrap().leases.values() {
            l.clear_expiring();
        }
    }

    fn invalidate_quorum(&mut self, e: &Engine) {
        self.ack.clear();
        e.lease_states[self.id as usize]
            .lease_until_ns
            .store(0, Release);
    }

    fn publish(&self, e: &Engine) {
        let ls = &e.lease_states[self.id as usize];
        let until_ns = if self.leader() && self.node.raft.apply_to_current_term() {
            quorum_time(&self.ack, self.membership.members.len())
                .map(|t| t + Duration::from_millis(450))
                .filter(|&until| until > Instant::now())
                .map_or(0, |until| until.duration_since(e.epoch).as_nanos() as u64)
        } else {
            0
        };
        ls.lead_commit
            .store(self.node.raft.raft_log.committed, Release);
        ls.term.store(
            if self.leader() {
                self.node.raft.term
            } else {
                0
            },
            Release,
        );
        ls.lease_until_ns.store(until_ns, Release);
    }

    fn step(&mut self, e: &Engine, mut m: Message) {
        use MessageType::*;
        let from = m.from;
        let kind = m.get_msg_type();
        // A restarted voter may still be part of the old leader's read quorum.
        if self.quiet() && matches!(kind, MsgRequestVote | MsgRequestPreVote | MsgTimeoutNow) {
            return;
        }
        let was_leader = self.leader();
        if was_leader && m.term > self.node.raft.term {
            self.invalidate_quorum(e)
        }
        let response = matches!(kind, MsgAppendResponse | MsgHeartbeatResponse);
        let request = matches!(kind, MsgAppend | MsgHeartbeat);
        // Echo the leader's monotonic send time. Delayed replies must not renew a partitioned leader's lease.
        let stamp = if (response || request) && m.context.len() == 8 {
            Some(m.take_context())
        } else {
            None
        };
        if was_leader
            && response
            && from != e.cfg.id
            && m.term == self.node.raft.term
            && self.membership.contains(from)
        {
            if kind == MsgHeartbeatResponse && m.reject {
                if let Some(progress) = self.node.raft.mut_prs().get_mut(from) {
                    progress.matched = progress.matched.min(m.commit);
                    progress.become_probe();
                }
            }
            if let Some(bytes) = &stamp {
                let sent = e.epoch
                    + Duration::from_nanos(u64::from_be_bytes(
                        bytes.as_slice().try_into().unwrap(),
                    ));
                let t = self.ack.entry(from).or_insert(sent);
                *t = (*t).max(sent);
            }
        }
        // The initial voters were bootstrapped outside the log. An empty joiner
        // needs a snapshot before it can interpret incremental changes.
        if request && self.membership.members.is_empty() && self.node.raft.snap().is_none() {
            self.node.raft.pending_request_snapshot = 1;
        }
        // After a disk wipe the leader may remember a match beyond the restored log.
        // Reject that heartbeat's commit so the leader probes from our durable prefix.
        let behind = kind == MsgHeartbeat && m.commit > self.node.raft.raft_log.last_index();
        if behind {
            m.commit = self.node.raft.raft_log.committed;
        }
        let start = self.node.raft.msgs.len();
        let _ = self.node.step(m);
        self.update_leader(e);
        if request {
            for reply in self.node.raft.msgs.iter_mut().skip(start) {
                if reply.to != from {
                    continue;
                }
                let kind = reply.get_msg_type();
                if behind && kind == MsgHeartbeatResponse {
                    reply.reject = true;
                }
                if let Some(bytes) = &stamp {
                    if matches!(kind, MsgAppendResponse | MsgHeartbeatResponse) {
                        reply.context = bytes.clone()
                    }
                }
            }
        }
        if was_leader && !self.leader() {
            self.invalidate(e)
        }
        if self.leader() {
            self.publish(e)
        }
    }

    fn leader(&self) -> bool {
        self.node.raft.state == StateRole::Leader
    }

    fn placement_change(
        &self,
        e: &Engine,
        target: &ShardPlacement,
    ) -> Result<Option<ConfChange>, Error> {
        let i = self.id as usize;
        if target.shard as usize != i
            || i == 0
            || e.cfg.replication_factor == 0
            || e.shard_voters(i) != target.voters
            || !e.lease_states[i].is_ready(e.now_ns())
        {
            return Err(unavailable());
        }
        if self.membership.members.len() == target.voters.len()
            && target.voters.iter().all(|&id| self.membership.contains(id))
        {
            return Ok(None);
        }
        let cluster = e.memberships.read().unwrap();
        let members = target
            .voters
            .iter()
            .map(|id| {
                cluster[0]
                    .members
                    .iter()
                    .find(|p| p.id == *id)
                    .cloned()
                    .ok_or_else(unavailable)
            })
            .collect::<Result<_, _>>()?;
        let intent = ReconfigIntent {
            members,
            ..Default::default()
        };
        let change = intent.pending_change(&self.membership);
        // Check progress in the same worker turn as the removal proposal.
        if change
            .as_ref()
            .is_some_and(|cc| cc.get_change_type() == ConfChangeType::RemoveNode)
        {
            let raft = &self.node.raft;
            for &id in &target.voters {
                let pr = raft.prs().get(id).ok_or_else(unavailable)?;
                if pr.matched == 0
                    || pr.state == raft::ProgressState::Snapshot
                    || raft.raft_log.committed.saturating_sub(pr.matched) > 64
                {
                    return Err(unavailable());
                }
            }
        }
        Ok(change)
    }

    fn request(&mut self, e: &Engine, mut c: Command, tx: Response) {
        if !self.leader() {
            let _ = tx.send(Err(unavailable()));
            return;
        }
        if let Some(target) = &c.placement {
            match self.placement_change(e, target) {
                Ok(Some(cc)) => c.change = Some(cc),
                Ok(None) => {
                    let _ = tx.send(Ok(self
                        .membership
                        .placement(self.id as usize)
                        .encode_to_vec()));
                    return;
                }
                Err(err) => {
                    let _ = tx.send(Err(err));
                    return;
                }
            }
        }
        let read = c.is_read();
        let key = e.request_key();
        if let Some(cc) = &c.change {
            match self.propose_change(key.clone(), cc, c.placement.is_some()) {
                Ok(true) => {}
                result => {
                    let _ = tx.send(result.map(|_| vec![]));
                    return;
                }
            }
        } else if read {
            self.node.read_index(key.clone())
        } else if self.node.propose(key.clone(), c.encode_to_vec()).is_err() {
            let _ = tx.send(Err(unavailable()));
            return;
        }
        self.pending.insert(key, (Instant::now(), c, tx));
    }

    fn quiet(&self) -> bool {
        self.startup_quiet_until.is_some_and(|t| Instant::now() < t)
    }
    fn tick(&mut self, e: &Engine) {
        if self.id == 0 {
            e.leases.expire_claims(|i| e.is_local_shard(i));
        }
        let was_leader = self.leader();
        if !self.quiet() {
            self.node.tick();
        }
        self.update_leader(e);
        self.pending
            .retain(|_, (t, _, _)| t.elapsed() < Duration::from_secs(4));
        if !self.leader() {
            if was_leader {
                self.invalidate(e)
            }
            return;
        }
        if self.term != self.node.raft.term {
            self.term = self.node.raft.term;
            let state = self.state.write().unwrap();
            self.expirations = state
                .leases
                .iter()
                .map(|(&id, l)| {
                    l.clear_expiring();
                    l.extend_deadline();
                    Reverse((l.deadline_ms(), id))
                })
                .collect();
        }
        self.publish(e);
        let now_ms = now();
        if self
            .expirations
            .peek()
            .is_none_or(|Reverse((dl, _))| *dl > now_ms)
        {
            return;
        }
        let candidates = self.expiration_candidates(now_ms);
        if candidates.is_empty() {
            return;
        }
        let revoke = self.mark_expired(candidates, now_ms);
        if !revoke.is_empty() {
            self.request(
                e,
                Command {
                    revoke,
                    ..Default::default()
                },
                oneshot::channel().0,
            )
        }
    }

    fn expiration_candidates(&mut self, now_ms: i64) -> Vec<i64> {
        let mut due = HashSet::new();
        while let Some(&Reverse((dl, id))) = self.expirations.peek() {
            if dl > now_ms {
                break;
            }
            self.expirations.pop();
            due.insert(id);
        }
        let state = self.state.read().unwrap();
        due.into_iter()
            .filter(|&id| {
                Self::expired_or_requeue(&state, &mut self.expirations, id, now_ms).is_some()
            })
            .collect()
    }

    fn mark_expired(&mut self, mut candidates: Vec<i64>, now_ms: i64) -> Vec<i64> {
        // KeepAlive can renew under a read lock until this exclusive check and mark.
        let state = self.state.write().unwrap();
        candidates.retain(|&id| {
            let Some(l) = Self::expired_or_requeue(&state, &mut self.expirations, id, now_ms)
            else {
                return false;
            };
            l.mark_expiring();
            true
        });
        candidates
    }

    fn expired_or_requeue<'a>(
        state: &'a Shard,
        expirations: &mut BinaryHeap<Reverse<(i64, i64)>>,
        id: i64,
        now_ms: i64,
    ) -> Option<&'a Lease> {
        let l = state.leases.get(&id)?;
        if l.is_expiring() {
            return None;
        }
        let deadline = l.deadline_ms();
        if deadline > now_ms {
            expirations.push(Reverse((deadline, id)));
            return None;
        }
        Some(l)
    }

    fn snapshot(&self) -> Snapshot {
        let mut s = Snapshot::default();
        let meta = s.mut_metadata();
        meta.index = self.applied;
        meta.term = self.node.store().term(self.applied).unwrap();
        meta.conf_state = Some(self.node.store().initial_state().unwrap().conf_state);
        s
    }

    fn transmit(&mut self, e: &Engine, msgs: Vec<Message>) {
        for mut m in msgs {
            if matches!(
                m.get_msg_type(),
                MessageType::MsgAppend | MessageType::MsgHeartbeat
            ) && m.context.is_empty()
            {
                m.context = e.now_ns().to_be_bytes().to_vec()
            }
            let permit = e
                .peers
                .read()
                .unwrap()
                .get(&m.to)
                .and_then(|p| p.raft_tx.clone().try_reserve_owned().ok());
            let Some(permit) = permit else {
                self.node.report_unreachable(m.to);
                if m.get_msg_type() == MessageType::MsgSnapshot {
                    self.node
                        .report_snapshot(m.to, raft::SnapshotStatus::Failure);
                }
                continue;
            };
            let i = self.id as usize;
            if m.get_msg_type() != MessageType::MsgSnapshot {
                permit.send(packet(0, PacketKind::Raft, i, &m.encode_to_vec()));
                continue;
            }
            let mut snap = self.snapshot();
            let index = self.applied;
            let encode = snapshot_data(&self.cached, index, &self.state, &self.membership);
            let worker = e.workers[i % e.workers.len()].clone();
            let to = m.to;
            let (tx, rx) = oneshot::channel();
            let sender = worker.clone();
            let s3 = e.cfg.s3.clone();
            tokio::task::spawn_blocking(move || {
                let bytes = match encode(s3.as_ref()) {
                    Ok(bytes) => bytes,
                    Err((_, err)) => {
                        eprintln!("encode snapshot for shard {i} -> {to}: {err}");
                        metrics::SNAPSHOTS[1].fetch_add(1, Ordering::Relaxed);
                        return;
                    }
                };
                snap.data = (*bytes).clone();
                let _ = sender.send((i, Input::Encoded((index, bytes))));
                m.snapshot = Some(snap);
                let mut outgoing = packet(0, PacketKind::Raft, i, &m.encode_to_vec());
                outgoing.sent = Some(tx);
                permit.send(outgoing);
            });
            tokio::spawn(async move {
                let status = if rx.await.is_ok() {
                    raft::SnapshotStatus::Finish
                } else {
                    raft::SnapshotStatus::Failure
                };
                let _ = worker.send((i, Input::SnapshotSent(to, status)));
            });
        }
    }

    async fn apply(&mut self, e: &Arc<Engine>, entries: Vec<Entry>) {
        for ent in entries {
            self.applied = ent.index;
            if ent.data.is_empty() {
                continue;
            }
            if ent.get_entry_type() == EntryType::EntryConfChange {
                self.apply_change(e, &ent);
                self.checkpoint_needed |= self.id == 0 && e.cfg.s3.is_some() && self.leader();
                continue;
            }
            let c = Command::decode(ent.data.as_slice()).unwrap();
            let mut state = loop {
                if self
                    .state
                    .read()
                    .unwrap()
                    .cold_targets_for_command(&c)
                    .is_empty()
                {
                    let state = self.state.write().unwrap();
                    if state.cold_targets_for_command(&c).is_empty() {
                        break state;
                    }
                }
                let hot = e.ensure_hot_for_command(self.id as usize, &c);
                if let Err((_, err)) = hot.await {
                    eprintln!("retrying committed entry after cold read failed: {err}");
                    sleep(Duration::from_secs(1)).await;
                }
            };
            let mut dispatches = vec![];
            let pending = self.pending.remove(&ent.context);
            let r = state.apply(
                &c,
                pending.as_ref().is_some_and(|(_, _, tx)| !tx.is_closed()),
                &mut dispatches,
            );

            if c.topology.is_some() && r.is_ok() {
                self.checkpoint_needed |= self.id == 0 && e.cfg.s3.is_some() && self.leader();
            }
            e.leases.bind_on_apply(self.id as usize, &state, &c);
            if self.leader() {
                for grant in &c.grants {
                    if let Some(l) = state.leases.get(&grant.id) {
                        self.expirations.push(Reverse((l.deadline_ms(), grant.id)));
                    }
                }
            }
            drop(state);
            for dispatch in dispatches {
                dispatch.send();
            }
            if let Some((_, _, tx)) = pending {
                let _ = tx.send(r);
            }
        }
    }

    fn checkpoint(&mut self, e: &Engine) {
        if let Some(rx) = &mut self.snapshotting {
            match rx.try_recv() {
                Ok(Some((index, data))) => {
                    self.cached = Some((index, data));
                    self.node.store().wl().compact(index).unwrap();
                    self.last_snap = index;
                    self.snapshotting = None
                }
                Err(oneshot::error::TryRecvError::Empty) => return,
                Err(err) => panic!("snapshot failed: {err}"),
                Ok(None) => {
                    self.snapshotting = None;
                    return;
                }
            }
        }
        if self.checkpoint_needed
            || self.applied - self.last_snap >= e.cfg.checkpoint_interval as u64
        {
            self.checkpoint_now(e);
        }
    }

    fn checkpoint_now(&mut self, e: &Engine) {
        if self.applied > self.last_snap
            && self.snapshotting.is_none()
            && self.node.snap().is_none()
        {
            // The checkpoint skips WAL records that may also contain unapplied entries.
            // Keep that suffix so restart can replay it.
            let entries = self
                .node
                .raft
                .raft_log
                .entries(
                    self.applied + 1,
                    None,
                    raft::GetEntriesContext::empty(false),
                )
                .unwrap();
            let record = Record {
                seq: self.seq,
                hs: Some(self.node.raft.hard_state()),
                snap: Some(self.snapshot()),
                bootstrap: None,
                entries,
            };
            let capture = self.state.read().unwrap().capture();
            self.checkpoint_needed = false;
            self.snapshotting = Some(save_snapshot(
                e,
                self.id,
                record,
                Some((capture, self.membership.clone())),
                self.leader(),
            ));
        }
    }

    fn prepare_snapshot(&mut self, e: &Arc<Engine>) -> bool {
        if !self.persisting.is_empty() {
            return false;
        }
        let s = self.node.snap().unwrap();
        if let Some(rx) = &mut self.snapshotting {
            match rx.try_recv() {
                Ok(Some((index, data))) if index == s.get_metadata().index => {
                    self.snapshotting = None;
                    self.install(e, s.clone(), index, data);
                    return true;
                }
                // A previous checkpoint or a superseded snapshot finished.
                Ok(_) => {}
                Err(oneshot::error::TryRecvError::Empty) => return false,
                Err(err) => panic!("snapshot failed: {err}"),
            }
        }
        self.seq += 1;
        let mut h = self.node.raft.hard_state();
        h.commit = s.get_metadata().index;
        let record = Record {
            seq: self.seq,
            hs: Some(h),
            snap: Some(s.clone()),
            ..Default::default()
        };
        self.snapshotting = Some(save_snapshot(e, self.id, record, None, false));
        false
    }

    fn install(&mut self, e: &Arc<Engine>, s: Snapshot, index: u64, data: Arc<Vec<u8>>) {
        self.applied = index;
        self.cached = Some((index, data));
        self.last_snap = self.applied;
        let mut image = Image::decode(s.data.as_slice()).unwrap();
        self.membership = image.membership.take().unwrap();
        self.membership.validate(&s);
        {
            let mut state = self.state.write().unwrap();
            e.leases
                .replace_shard_leases(self.id as usize, &mut state, image);
            self.expirations = BinaryHeap::new();
            self.node.store().wl().apply_snapshot(s).unwrap();
        }
        self.update_membership(e);
        e.lease_states[self.id as usize].set_applied(index);
    }

    async fn advance(&mut self, e: &Arc<Engine>, mut rd: raft::Ready) -> Vec<Record> {
        let number = rd.number();
        let persisted = rd.take_persisted_messages();
        // An empty sparse joiner cannot vote. Its first durable record must
        // be the snapshot that supersedes any retired log on disk.
        let joining =
            self.id != 0 && e.cfg.replication_factor > 0 && self.membership.members.is_empty();
        let records = if !joining && (!rd.entries().is_empty() || rd.hs().is_some()) {
            let mut w = self.node.store().wl();
            w.append(rd.entries()).unwrap();
            if let Some(h) = rd.hs() {
                w.set_hardstate(h.clone())
            }
            Record::from_ready(&mut self.seq, rd.take_entries(), rd.hs().cloned())
        } else {
            Vec::new()
        };
        let messages = rd.take_messages();
        let mut committed = rd.take_committed_entries();
        self.reads.extend(
            rd.take_read_states()
                .into_iter()
                .map(|r| (r.index, r.request_ctx)),
        );
        self.node.advance_append_async(rd);
        self.transmit(e, messages);
        if !records.is_empty() {
            self.persisting.push_back(PendingWrite {
                number,
                through: number,
                messages: persisted,
            });
        } else if let Some(p) = self.persisting.back_mut() {
            // Readies without a write share the preceding sync barrier.
            p.through = number;
            p.messages.extend(persisted);
        } else {
            self.transmit(e, persisted);
            self.node.on_persist_ready(number);
        }
        if let Some(p) = self.persisting.back() {
            // Membership needs the HardState commit for recovery.
            if committed
                .iter()
                .any(|ent| ent.get_entry_type() == EntryType::EntryConfChange)
            {
                self.deferred.get_or_insert_default().0 = p.number;
            }
            if let Some((_, entries)) = &mut self.deferred {
                entries.append(&mut committed);
            }
        }
        self.apply(e, committed).await;
        self.finish_apply(e).await;
        records
    }

    async fn persisted(&mut self, e: &Arc<Engine>, number: u64) {
        while self.persisting.front().is_some_and(|p| p.number <= number) {
            let p = self.persisting.pop_front().unwrap();
            self.transmit(e, p.messages);
            self.node.on_persist_ready(p.through);
        }
        if let Some((_, entries)) = self.deferred.take_if(|(n, _)| *n <= number) {
            // Raft has already restored the configuration of a pending snapshot.
            if self.node.snap().is_none() {
                self.apply(e, entries).await;
            }
        }
        self.finish_apply(e).await;
    }

    async fn finish_apply(&mut self, e: &Engine) {
        let log = &self.node.raft.raft_log;
        if self.applied > log.applied && self.applied <= log.persisted {
            self.node.advance_apply_to(self.applied);
        }
        e.lease_states[self.id as usize].set_applied(self.applied);
        for (index, key) in std::mem::take(&mut self.reads) {
            if index > self.applied {
                self.reads.push((index, key));
                continue;
            }
            if let Some((_, c, tx)) = self.pending.remove(&key) {
                let result = e
                    .hot_read(self.id as usize, &c)
                    .await
                    .and_then(|s| s.read(&c));
                let _ = tx.send(result);
            }
        }
        self.publish(e);
    }
}

async fn flush(e: &Arc<Engine>, groups: &mut [Group]) {
    let mut records = vec![];
    let mut ready = vec![];
    for g in groups.iter_mut() {
        while g.node.has_ready() {
            if g.node.snap().is_some() && !g.prepare_snapshot(e) {
                break;
            }
            let rd = g.node.ready();
            let number = rd.number();
            let batch = g.advance(e, rd).await;
            if !batch.is_empty() {
                records.extend(batch.into_iter().map(|r| (g.id, r)));
                ready.push((g.id as usize, number));
            }
        }
    }
    if let Some(&(id, _)) = ready.first() {
        let worker = e.workers[id % e.workers.len()].clone();
        e.disk
            .send(Write::Batch(Disk {
                records,
                done: Completion::Worker(worker, ready),
            }))
            .unwrap();
    }
    for g in groups {
        if g.node.snap().is_none() {
            g.checkpoint(e)
        }
    }
}

async fn worker(e: Arc<Engine>, mut groups: Vec<Group>, mut rx: Rx<(usize, Input)>) {
    let mut slots: HashMap<_, _> = groups
        .iter()
        .enumerate()
        .map(|(slot, g)| (g.id as usize, slot))
        .collect();
    let mut retiring = HashSet::new();
    let mut interval = tokio::time::interval(TICK);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        let mut batch = vec![];
        tokio::select! {
            _ = interval.tick() => for g in &mut groups { g.tick(&e) },
            msg = rx.recv() => {
                let Some(m) = msg else { return };
                batch.push(m);
            }
        }
        while batch.len() < 256 {
            if let Ok(m) = rx.try_recv() {
                batch.push(m)
            } else {
                break;
            }
        }
        let mut revokes: HashMap<usize, (Vec<i64>, Vec<Response>)> = HashMap::new();
        for (i, msg) in batch {
            let slot = if let Some(&slot) = slots.get(&i) {
                slot
            } else {
                let Input::Raft(m) = &msg else { continue };
                if i == 0
                    || !matches!(
                        m.get_msg_type(),
                        MessageType::MsgAppend
                            | MessageType::MsgSnapshot
                            | MessageType::MsgHeartbeat
                    )
                    || !e.shard_voters(i).contains(&e.cfg.id)
                {
                    continue;
                }
                let slot = groups.len();
                groups.push(Group::new(
                    &e.cfg,
                    i,
                    MemStorage::new(),
                    e.states[i].clone(),
                    Membership::default(),
                    e.retired_seqs
                        .lock()
                        .unwrap()
                        .get(&i)
                        .copied()
                        .unwrap_or_default(),
                    false,
                ));
                slots.insert(i, slot);
                e.memberships.write().unwrap()[i] = Membership::default();
                e.local[i].store(true, Ordering::Relaxed);
                slot
            };
            let g = &mut groups[slot];
            match msg {
                Input::Retire => {
                    retiring.insert(i);
                }
                Input::ForceCheckpoint => g.checkpoint_now(&e),
                Input::Persisted(number) => g.persisted(&e, number).await,
                Input::Encoded(data) => {
                    if data.0 == g.applied {
                        g.cached = Some(data)
                    }
                }
                Input::SnapshotSent(to, status) => g.node.report_snapshot(to, status),
                Input::Raft(m) => {
                    g.step(&e, *m);
                }
                Input::Call(c, tx) if g.leader() && !c.revoke.is_empty() => {
                    let (ids, waiters) = revokes.entry(slot).or_default();
                    ids.extend(c.revoke);
                    waiters.push(tx)
                }
                Input::Call(c, tx) => g.request(&e, *c, tx),
            }
        }
        for (slot, (revoke, waiters)) in revokes {
            let (tx, rx) = oneshot::channel();
            groups[slot].request(
                &e,
                Command {
                    revoke,
                    ..Default::default()
                },
                tx,
            );
            tokio::spawn(async move {
                if let Ok(r) = rx.await {
                    for tx in waiters {
                        let _ = tx.send(r.clone());
                    }
                }
            });
        }
        flush(&e, &mut groups).await;
        if e.cfg.replication_factor > 0 {
            for slot in (0..groups.len()).rev() {
                let g = &groups[slot];
                let i = g.id as usize;
                if retiring.contains(&i) && e.shard_voters(i).contains(&e.cfg.id) {
                    retiring.remove(&i);
                }
                if i == 0
                    || (!retiring.contains(&i)
                        && (g.membership.members.is_empty() || g.membership.contains(e.cfg.id)))
                    || !g.persisting.is_empty()
                    || g.snapshotting.is_some()
                {
                    continue;
                }
                retiring.remove(&i);
                let seq = g.seq;
                {
                    e.local[i].store(false, Ordering::Relaxed);
                    e.leaders[i].store(0, Ordering::Relaxed);
                    let mut state = g.state.write().unwrap();
                    e.leases.unbind_shard(i);
                    e.lease_states[i].lease_until_ns.store(0, Release);
                    state.cancel_all_watches();
                    let (replacement, dropped_cold) = state.replacement();
                    *state = replacement;
                    metrics::COLD_KEYSPACES.fetch_sub(dropped_cold, Ordering::Relaxed);
                    e.lease_states[i].set_applied(0);
                    e.lease_states[i].term.store(0, Release);
                }
                slots.remove(&i);
                groups.swap_remove(slot);
                retire_shard(&e, i, seq).await;
                if let Some(moved) = groups.get(slot) {
                    slots.insert(moved.id as usize, slot);
                }
            }
        }
    }
}

#[cfg(test)]
use crate::s3::mock_s3;

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn lock_shard(e: &Engine, i: usize) -> std::sync::RwLockReadGuard<'_, Shard> {
        e.states[i].read().unwrap()
    }

    pub(crate) async fn watch_engine(dir: &std::path::Path) -> Arc<Engine> {
        let mut cfg = node_config(dir, "127.0.0.1:1".into());
        cfg.shards = 2;
        let e = Engine::recover(Arc::new(cfg), 1).await.0;
        e.states[0].write().unwrap().rev = 9;
        e.states[1].write().unwrap().rev = 4;
        e
    }

    #[tokio::test]
    async fn watch_progress_uses_single_shard_or_shard_zero() {
        let dir = tempfile::tempdir().unwrap();
        let e = watch_engine(dir.path()).await;
        assert_eq!(e.watch_progress(&[1]), 4);
        assert_eq!(e.watch_progress(&[0, 1]), 9);
        assert_eq!(e.watch_progress(&[]), 9);
        e.local[1].store(false, Ordering::Relaxed);
        e.states[1].write().unwrap().rev = 1;
        assert_eq!(e.watch_progress(&[1]), 9);
    }

    #[tokio::test]
    async fn heartbeat_beyond_local_log_rejects_commit() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = node_config(dir.path(), "127.0.0.1:1".into());
        cfg.peers.insert(2, "127.0.0.1:2".into());
        let (e, mut workers) = Engine::recover(Arc::new(cfg), 1).await;
        let g = &mut workers[0].0[0];
        let mut heartbeat = Message {
            from: 2,
            to: 1,
            term: 1,
            commit: 10,
            ..Default::default()
        };
        heartbeat.set_msg_type(MessageType::MsgHeartbeat);
        g.step(&e, heartbeat);
        let reply = g.node.raft.msgs.last().unwrap();
        assert_eq!(reply.get_msg_type(), MessageType::MsgHeartbeatResponse);
        assert!(reply.reject);
        assert_eq!(reply.commit, 0);
    }

    #[tokio::test]
    async fn follower_append_with_commit_waits_for_local_sync() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = node_config(dir.path(), "127.0.0.1:1".into());
        cfg.peers.insert(2, "127.0.0.1:2".into());
        let (e, mut workers) = Engine::recover(Arc::new(cfg), 1).await;
        let (mut groups, mut rx) = workers.pop().unwrap();
        let put = Command {
            op: Some(RequestOp {
                request_put: Some(PutRequest {
                    key: b"k".to_vec(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut append = Message {
            from: 2,
            to: 1,
            term: 1,
            commit: 1,
            entries: vec![Entry {
                index: 1,
                term: 1,
                data: put.encode_to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        };
        append.set_msg_type(MessageType::MsgAppend);
        let before = lock_shard(&e, 0).rev;
        groups[0].step(&e, append);
        flush(&e, &mut groups).await;
        assert_eq!(groups[0].applied, 0);
        assert_eq!(lock_shard(&e, 0).rev, before);
        let Some((0, Input::Persisted(number))) = rx.recv().await else {
            panic!("missing WAL completion")
        };
        groups[0].persisted(&e, number).await;
        flush(&e, &mut groups).await;
        assert_eq!(groups[0].applied, 1);
        assert_eq!(lock_shard(&e, 0).rev, before + 1);
    }

    #[test]
    fn large_ready_splits_before_wal_append() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), |_, _, _| unreachable!()).unwrap();
        let mut seq = 126;
        let entries = (1..=3)
            .map(|index| Entry {
                index,
                data: vec![0; 6 << 20],
                ..Default::default()
            })
            .collect();
        let hs = HardState {
            term: 5,
            vote: 2,
            commit: 3,
        };
        let records = Record::from_ready(&mut seq, entries, Some(hs.clone()));
        assert_eq!(records.len(), 2);
        assert_eq!(seq, 128);
        assert_eq!(records[0].seq, 127);
        assert_eq!(records[1].seq, 128);
        let first = records[0].hs.as_ref().unwrap();
        assert_eq!((first.term, first.vote), (hs.term, hs.vote));
        assert_eq!(first.commit, records[0].entries.last().unwrap().index);
        assert_eq!(records[1].hs, Some(hs));
        assert_eq!(
            records
                .iter()
                .flat_map(|r| &r.entries)
                .map(|e| e.index)
                .collect::<Vec<_>>(),
            [1, 2, 3]
        );
        for r in records {
            wal.append(1, 1, r.seq, &r.encode_to_vec()).unwrap();
        }
        wal.sync().unwrap();
    }

    #[tokio::test]
    async fn retirement_unpins_sealed_wal() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = node_config(dir.path(), "127.0.0.1:1".into());
        cfg.shards = 2;
        cfg.replication_factor = 1;
        let (mut e, mut workers) = Engine::recover(Arc::new(cfg), 1).await;
        let (tx, mut disk) = mpsc::unbounded_channel();
        Arc::get_mut(&mut e).unwrap().disk = tx;
        let (groups, rx) = workers.pop().unwrap();
        let seq = groups[1].seq;
        let snap = dir.path().join("snap/1.snap");
        fs::write(&snap, []).unwrap();
        e.states[0].write().unwrap().topology = Some(Topology {
            version: 2,
            shards: vec![
                ShardPlacement::default(),
                ShardPlacement {
                    shard: 1,
                    voters: vec![2],
                },
            ],
        });
        e.send(1, Input::Retire);
        let task = tokio::spawn(worker(e.clone(), groups, rx));
        let checkpoint = timeout(Duration::from_secs(3), disk.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(checkpoint, Write::Checkpoint(1, n) if n == seq));
        assert!(!snap.exists());
        task.abort();
        let _ = task.await;
        let (restarted, _) = Engine::recover(e.cfg.clone(), 1).await;
        assert!(!restarted.is_local_shard(1));

        let path = dir.path().join("wal");
        let mut wal = Wal::open(&path, |_, _, _| unreachable!()).unwrap();
        wal.append(1, 1, seq, &vec![0; MAX_RECORD_BYTES]).unwrap();
        wal.append(1, 0, 1, b"x").unwrap();
        wal.sync().unwrap();
        let sealed = path.join("0000000000000000.wal");
        assert!(sealed.exists());
        let (tx, rx) = mpsc::unbounded_channel();
        tx.send(checkpoint).unwrap();
        drop(tx);
        tokio::task::spawn_blocking(move || batcher(&mut wal, HashMap::new(), rx, vec![]))
            .await
            .unwrap();
        assert!(!sealed.exists());
    }

    #[test]
    fn queued_workers_share_a_sync() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), |_, _, _| unreachable!()).unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        let mut waiters = vec![];
        for ids in [[0, 2], [1, 3]] {
            let (done, wait) = oneshot::channel();
            let records = ids
                .into_iter()
                .map(|id| {
                    (
                        id,
                        Record {
                            seq: 1,
                            ..Default::default()
                        },
                    )
                })
                .collect();
            tx.send(Write::Batch(Disk {
                records,
                done: Completion::Bootstrap(done),
            }))
            .unwrap();
            waiters.push(wait);
        }
        drop(tx);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                batcher(
                    &mut wal,
                    HashMap::new(),
                    rx,
                    vec![mpsc::unbounded_channel().0],
                )
            });
        });
        for waiter in waiters {
            waiter.blocking_recv().unwrap();
        }
        assert_eq!(wal.syncs, 1);
        drop(wal);
        let mut replayed = vec![];
        Wal::open(dir.path(), |_, id, b| {
            replayed.push(id);
            Ok(Record::decode(b)?.seq)
        })
        .unwrap();
        assert_eq!(replayed, [0, 2, 1, 3]);
    }

    #[test]
    fn lease_requires_recent_majority_and_applied_commit() {
        let now = Instant::now();
        let mut ack = HashMap::new();
        assert_eq!(quorum_time(&ack, 3), None);
        let old = now - Duration::from_secs(1);
        ack.insert(2, old);
        ack.insert(3, now);
        assert_eq!(quorum_time(&ack, 3), Some(now));
        assert_eq!(quorum_time(&ack, 4), Some(old));
        let ls = LeaseState::new();
        ls.lead_commit.store(4, Release);
        ls.lease_until_ns.store(450, Release);
        assert!(!ls.is_ready(1));
        ls.set_applied(4);
        assert!(ls.is_ready(1));
        assert!(!ls.is_ready(450));
        ls.lease_until_ns.store(0, Release);
        assert!(!ls.is_ready(0));
    }

    #[tokio::test]
    async fn lease_read_waits_for_apply_and_rechecks_leadership() {
        use std::{
            future::Future,
            task::{Context, Poll, Waker},
        };

        let dir = tempfile::tempdir().unwrap();
        let cfg = node_config(dir.path(), "127.0.0.1:1".into());
        let (e, mut workers) = Engine::recover(Arc::new(cfg), 1).await;
        let (mut groups, mut inputs) = workers.pop().unwrap();
        let ls = &e.lease_states[0];
        ls.term.store(1, Release);
        ls.lease_until_ns.store(u64::MAX, Release);
        let mut cx = Context::from_waker(Waker::noop());
        let read = || {
            e.call(
                0,
                Command {
                    export: true,
                    ..Default::default()
                },
                false,
            )
        };

        ls.lead_commit.store(1, Release);
        let mut valid = std::pin::pin!(read());
        assert!(valid.as_mut().poll(&mut cx).is_pending());
        assert_eq!(ls.applied_tx.receiver_count(), 1);
        ls.set_applied(1);
        assert!(matches!(valid.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
        assert!(inputs.is_empty());

        ls.lead_commit.store(2, Release);
        let mut invalidated = std::pin::pin!(read());
        assert!(invalidated.as_mut().poll(&mut cx).is_pending());
        assert_eq!(ls.applied_tx.receiver_count(), 1);
        assert!(inputs.is_empty());
        groups[0].invalidate_quorum(&e);
        ls.set_applied(2);
        assert!(invalidated.as_mut().poll(&mut cx).is_pending());
        assert!(matches!(inputs.try_recv(), Ok((0, Input::Call(_, _)))));
    }

    #[test]
    fn snapshot_cache_matches_applied_index() {
        let state = RwLock::new(Shard::new(2));
        let members = Membership::default();
        let bytes = snapshot_data(&None, 4, &state, &members)(None).unwrap();
        let cache = Some((4, bytes.clone()));
        assert!(Arc::ptr_eq(
            &bytes,
            &snapshot_data(&cache, 4, &state, &members)(None).unwrap()
        ));
        let fresh = snapshot_data(&cache, 5, &state, &members)(None).unwrap();
        assert!(!Arc::ptr_eq(&bytes, &fresh));
        assert_eq!(
            Image::decode(fresh.as_slice()).unwrap().membership,
            Some(members)
        );
    }

    pub(super) fn node_config(dir: &std::path::Path, addr: String) -> Config {
        Config {
            id: 1,
            dir: dir.into(),
            peers: std::collections::BTreeMap::from([(1, addr)]),
            clients: Default::default(),
            shards: 1,
            replication_factor: 0,
            retain: 2,
            quota: 64,
            max_request_bytes: 1_572_864,
            join: false,
            client_tls: Default::default(),
            peer_tls: Default::default(),
            s3: None,
            cold_idle_sec: 0,
            cold_max_rehydrate: 2,
            checkpoint_interval: 5000,
            s3_restore: false,
        }
    }

    pub(super) fn test_s3(endpoint: String) -> S3Client {
        S3Client::new(crate::s3::S3Config {
            endpoint,
            bucket: "bucket".into(),
            prefix: String::new(),
            region: "us-east-1".into(),
            access_key: "test".into(),
            secret_key: "test".into(),
            session_token: None,
        })
        .unwrap()
    }

    #[tokio::test]
    async fn restore_follows_rebalanced_control_checkpoint() {
        let (endpoint, store) = mock_s3::start().await;
        let s3 = test_s3(endpoint);
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = node_config(dir.path(), "127.0.0.1:1".into());
        cfg.s3 = Some(s3.clone());
        cfg.shards = 3;
        cfg.replication_factor = 1;
        let initial = Membership {
            max_id: 2,
            members: (1..=2)
                .map(|id| PeerInfo {
                    id,
                    ..Default::default()
                })
                .collect(),
        };
        // Initially node 1 hosts shard 1. Swap both data shards.
        let topology = Topology {
            version: 2,
            shards: vec![
                initial.placement(0),
                ShardPlacement {
                    shard: 1,
                    voters: vec![2],
                },
                ShardPlacement {
                    shard: 2,
                    voters: vec![1],
                },
            ],
        };
        for i in 0..cfg.shards {
            let mut state = Shard::new(cfg.retain);
            if i == 0 {
                state.topology = Some(topology.clone());
            }
            let image = state
                .capture()
                .raft_image(initial.clone(), |_| unreachable!())
                .unwrap();
            let record = Record {
                seq: 1,
                snap: Some(Snapshot {
                    data: image.encode_to_vec(),
                    ..Default::default()
                }),
                ..Default::default()
            };
            s3.put_object(&checkpoint_key(i), &record.encode_to_vec())
                .await
                .unwrap();
        }
        let snapshots = dir.path().join("snap");
        fs::create_dir(&snapshots).unwrap();
        Engine::restore_checkpoints(&cfg, &snapshots, &initial)
            .await
            .unwrap();
        assert_eq!(store.gets.load(Ordering::SeqCst), 2);
        assert!(snapshots.join("0.snap").exists());
        assert!(!snapshots.join("1.snap").exists());
        assert!(snapshots.join("2.snap").exists());
    }

    #[tokio::test]
    async fn sparse_restore_bootstraps_missing_data_checkpoint() {
        let (endpoint, _) = mock_s3::start().await;
        let s3 = test_s3(endpoint);
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = node_config(dir.path(), "127.0.0.1:1".into());
        cfg.shards = 3;
        cfg.replication_factor = 1;
        cfg.s3_restore = true;
        cfg.s3 = Some(s3.clone());
        let membership = Membership {
            max_id: 4,
            members: (1..=2)
                .map(|id| PeerInfo {
                    id,
                    ..Default::default()
                })
                .collect(),
        };
        let mut state = Shard::new(cfg.retain);
        state.topology = Some(Topology {
            version: 2,
            shards: vec![
                membership.placement(0),
                ShardPlacement {
                    shard: 1,
                    voters: vec![2],
                },
                ShardPlacement {
                    shard: 2,
                    voters: vec![1],
                },
            ],
        });
        let mut snap = Snapshot {
            data: state
                .capture()
                .raft_image(membership, |_| unreachable!())
                .unwrap()
                .encode_to_vec(),
            ..Default::default()
        };
        let meta = snap.mut_metadata();
        meta.index = 1;
        meta.term = 1;
        meta.mut_conf_state().voters = vec![1, 2];
        let record = Record {
            seq: 1,
            snap: Some(snap),
            hs: Some(HardState {
                term: 1,
                commit: 1,
                ..Default::default()
            }),
            ..Default::default()
        };
        s3.put_object(&checkpoint_key(0), &record.encode_to_vec())
            .await
            .unwrap();
        let (e, workers) = Engine::recover(Arc::new(cfg), 1).await;
        assert!(!e.is_local_shard(1));
        assert!(e.is_local_shard(2));
        assert_eq!(e.memberships.read().unwrap()[2].max_id, 4);
        for (groups, rx) in workers {
            tokio::spawn(worker(e.clone(), groups, rx));
        }
        e.execute(RequestOp {
            request_put: Some(PutRequest {
                key: b"/keyspaces/tidb/3/k".to_vec(),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();
        assert_eq!(lock_shard(&e, 2).rev, 2);
    }

    #[tokio::test]
    async fn retirement_marker_supersedes_stale_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = node_config(dir.path(), "127.0.0.1:1".into());
        cfg.shards = 2;
        let snaps = dir.path().join("snap");
        fs::create_dir(&snaps).unwrap();
        write_checkpoint_file(&snaps, "1.retired", &5u64.to_le_bytes()).unwrap();
        write_snapshot(
            &snaps,
            1,
            &Record {
                seq: 5,
                ..Default::default()
            }
            .encode_to_vec(),
        )
        .unwrap();
        let (e, _workers) = Engine::recover(Arc::new(cfg), 1).await;
        assert!(!e.is_local_shard(1));
    }

    #[tokio::test]
    async fn topology_commit_uploads_control_checkpoint() {
        let (endpoint, _) = mock_s3::start().await;
        let s3 = test_s3(endpoint);
        let dir = tempfile::tempdir().unwrap();
        let _e = single_node(dir.path(), Some(s3.clone())).await;
        let bytes = s3.get_object(&checkpoint_key(0)).await.unwrap().unwrap();
        let snap = Record::decode(bytes.as_slice()).unwrap().snap.unwrap();
        let image = Image::decode(snap.data.as_slice()).unwrap();
        assert_eq!(image.topology().unwrap().unwrap().shards[0].voters, vec![1]);
    }

    #[tokio::test]
    async fn shared_checkpoint_excludes_local_raft_state() {
        let (endpoint, _) = mock_s3::start().await;
        let s3 = test_s3(endpoint);
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = node_config(dir.path(), "127.0.0.1:1".into());
        cfg.s3 = Some(s3.clone());
        let (e, _workers) = Engine::recover(Arc::new(cfg), 1).await;
        let mut snap = Snapshot::default();
        snap.mut_metadata().index = 10;
        snap.mut_metadata().term = 2;
        let local = Record {
            seq: 44,
            hs: Some(HardState {
                term: 3,
                vote: 1,
                commit: 11,
            }),
            entries: vec![Entry {
                index: 11,
                term: 3,
                ..Default::default()
            }],
            snap: Some(snap),
            bootstrap: None,
        };
        save_snapshot(&e, 0, local.clone(), None, true)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            fs::read(dir.path().join("snap/0.snap")).unwrap(),
            local.encode_to_vec()
        );
        let bytes = timeout(Duration::from_secs(5), async {
            loop {
                if let Some(bytes) = s3
                    .get_object("checkpoints/shard-0/latest.snap")
                    .await
                    .unwrap()
                {
                    break bytes;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let shared = Record::decode(bytes.as_slice()).unwrap();
        assert_eq!(shared.seq, 1);
        assert_eq!(
            shared.hs,
            Some(HardState {
                term: 2,
                vote: 0,
                commit: 10
            })
        );
        assert_eq!(shared.snap, local.snap);
        assert!(shared.entries.is_empty());
        assert!(shared.bootstrap.is_none());
    }

    pub(super) async fn single_node(dir: &std::path::Path, s3: Option<S3Client>) -> Arc<Engine> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let mut cfg = node_config(dir, addr);
        cfg.s3 = s3;
        let e = Engine::start(Arc::new(cfg), listener).await;
        timeout(Duration::from_secs(10), async {
            while !e.lease_states[0].is_ready(e.now_ns()) {
                sleep(Duration::from_millis(10)).await;
            }
            if e.cfg.s3.is_some() {
                e.reconcile().await;
                while *e.uploads[0].uploaded.lock().await == 0 {
                    sleep(Duration::from_millis(10)).await;
                }
            }
        })
        .await
        .unwrap();
        e
    }

    pub(super) fn keep_alive(id: i64) -> Command {
        Command {
            lookup: Some(LeaseTimeToLiveRequest { id, keys: false }),
            renew: true,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn tick_fences_expiration_until_step_down() {
        let dir = tempfile::tempdir().unwrap();
        let e = single_node(dir.path(), None).await;
        let mut g = Group {
            persisting: VecDeque::new(),
            deferred: None,
            startup_quiet_until: None,
            id: 0,
            node: RawNode::new(
                &raft::Config {
                    id: 1,
                    ..Default::default()
                },
                MemStorage::new_with_conf_state((vec![1], vec![])),
                &slog::Logger::root(slog::Discard, slog::o!()),
            )
            .unwrap(),
            state: Arc::new(RwLock::new(Shard::new(0))),
            seq: 0,
            applied: 0,
            last_snap: 0,
            pending: HashMap::new(),
            reads: vec![],
            ack: HashMap::new(),
            checkpoint_needed: false,
            snapshotting: None,
            cached: None,
            term: 0,
            expirations: BinaryHeap::new(),
            membership: e.memberships.read().unwrap()[0].clone(),
        };
        for id in [1, 2] {
            let grant = Command {
                grants: vec![LeaseGrantRequest { id, ttl: 1 }],
                op: Some(RequestOp {
                    request_put: Some(PutRequest {
                        key: vec![id as u8],
                        lease: id,
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            };
            g.apply(
                &e,
                vec![Entry {
                    index: id as u64,
                    data: grant.encode_to_vec(),
                    ..Default::default()
                }],
            )
            .await;
        }
        assert!(g.expirations.is_empty());
        let state = g.state.clone();
        let wait_for_expiry = async |id| {
            while state.read().unwrap().leases[&id].remaining() > 0 {
                sleep(Duration::from_millis(10)).await;
            }
        };
        wait_for_expiry(2).await;
        g.state.write().unwrap().leases[&2].mark_expiring();
        g.node.campaign().unwrap();
        g.tick(&e);
        assert!(g.state.read().unwrap().leases[&2].remaining() > 0);
        assert!(!g.state.read().unwrap().leases[&2].is_expiring());

        wait_for_expiry(2).await;
        wait_for_expiry(1).await;
        let before = g.node.raft.raft_log.last_index();
        g.state.read().unwrap().read(&keep_alive(1)).unwrap();
        g.tick(&e);
        g.tick(&e);
        assert_eq!(g.node.raft.raft_log.last_index(), before + 1);
        assert_eq!(g.pending.values().next().unwrap().1.revoke, [2]);
        assert_eq!(g.state.read().unwrap().read(&keep_alive(2)), Err(missing()));
        let deadline = state.read().unwrap().leases[&1].deadline_ms();
        assert_eq!(g.expirations.as_slice(), &[Reverse((deadline, 1))]);
        assert!(state.read().unwrap().leases[&2].is_expiring());

        // Interleave a renewal after the read check but before the write fence.
        wait_for_expiry(1).await;
        g.expirations.push(Reverse((deadline, 1)));
        let candidates = g.expiration_candidates(deadline);
        assert_eq!(candidates, [1]);
        state.read().unwrap().read(&keep_alive(1)).unwrap();
        assert!(g.mark_expired(candidates, deadline).is_empty());
        let renewed = state.read().unwrap().leases[&1].deadline_ms();
        assert!(renewed > deadline);
        assert_eq!(g.expirations.as_slice(), &[Reverse((renewed, 1))]);
        assert!(!state.read().unwrap().leases[&1].is_expiring());
        let (tx, rx) = oneshot::channel();
        g.request(&e, keep_alive(1), tx);
        assert_eq!(g.node.raft.raft_log.last_index(), before + 1);
        g.node.raft.become_follower(g.term + 1, 0);
        g.invalidate(&e);
        assert_eq!(g.expirations.capacity(), 0);
        assert!(rx.await.is_err());
        assert!(!g.state.read().unwrap().leases[&2].is_expiring());
    }

    pub(super) async fn start_cluster(
        path: &std::path::Path,
        peers: &mut std::collections::BTreeMap<u64, String>,
        shards: usize,
        nodes: u64,
        replication_factor: usize,
    ) -> Vec<Arc<Engine>> {
        let mut listeners = vec![];
        for id in 1..=nodes {
            let l = TcpListener::bind(peers.get(&id).map(String::as_str).unwrap_or("127.0.0.1:0"))
                .await
                .unwrap();
            peers.insert(id, l.local_addr().unwrap().to_string());
            listeners.push(l)
        }
        let mut engines = vec![];
        for (i, l) in listeners.into_iter().enumerate() {
            let id = i as u64 + 1;
            engines.push(
                Engine::start(
                    Arc::new(Config {
                        id,
                        dir: path.join(id.to_string()),
                        peers: peers.clone(),
                        clients: Default::default(),
                        shards,
                        replication_factor,
                        retain: 10,
                        quota: 64,
                        max_request_bytes: 1_572_864,
                        join: false,
                        client_tls: Default::default(),
                        peer_tls: Default::default(),
                        s3: None,
                        cold_idle_sec: 0,
                        cold_max_rehydrate: 16,
                        checkpoint_interval: 5000,
                        s3_restore: false,
                    }),
                    l,
                )
                .await,
            )
        }
        engines
    }
}
