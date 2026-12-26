use crate::{metrics, pb::*, s3::S3Client, shard::*, tls::Socket, wal::Wal, Config};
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
pub fn shard_for_key(k: &[u8], n: usize) -> usize {
    let Some(rest) = k.strip_prefix(ROOT) else {
        return 0;
    };
    let ks = rest.split(|&b| b == b'/').next().unwrap();
    if ks.is_empty() {
        return 0;
    }
    ks.iter()
        .fold(2166136261u32, |h, b| (h ^ *b as u32).wrapping_mul(16777619)) as usize
        % n
}

pub fn spans_multiple_shards(k: &[u8], end: &[u8]) -> bool {
    if end.is_empty() {
        return false;
    }
    let Some((ks, _)) = split(k) else { return true };
    !end.strip_prefix(&k[..ROOT.len() + ks.len()])
        .is_some_and(|s| s.starts_with(b"/") || s == b"0")
}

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
    let path = dir.join(format!("{id}.snap"));
    let tmp = path.with_extension("tmp");
    fs::write(&tmp, bytes)?;
    fs::File::open(&tmp)?.sync_all()?;
    fs::rename(tmp, path)?;
    fs::File::open(dir)?.sync_all()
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
    (14, "etcdserver: no leader".into())
}

struct Packet {
    data: Vec<u8>,
    sent: Option<oneshot::Sender<()>>,
}
const FORWARD_TIMEOUT: Duration = Duration::from_secs(3);
struct PeerHandle {
    connected: watch::Receiver<bool>,
    raft_tx: mpsc::Sender<Packet>,
    rpc_tx: mpsc::Sender<Packet>,
    inbound: mpsc::Sender<Socket>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for PeerHandle {
    fn drop(&mut self) {
        self.task.abort()
    }
}

pub enum MemberChange {
    Add(String),
    Remove(u64),
}

struct Reservation {
    lease: Lease,
    claim: Option<Claim>,
}
struct Claim {
    shard: usize,
    claimed_at: Instant,
}

struct LeaseState {
    lease_until_ns: AtomicU64,
    lead_commit: AtomicU64,
    applied: AtomicU64,
    applied_tx: watch::Sender<u64>,
}

impl LeaseState {
    fn new() -> Self {
        Self {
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

pub struct Engine {
    lease_states: Vec<LeaseState>,
    uploads: Vec<Arc<Upload>>,
    rehydrating: Flights,
    rehydrate_limit: Arc<Semaphore>,
    pub cfg: Arc<Config>,
    pub states: Vec<Arc<RwLock<Shard>>>,
    local: Vec<AtomicBool>,
    workers: Vec<Tx<(usize, Input)>>,
    disk: Tx<Write>,
    leaders: Vec<AtomicU64>,
    bound: RwLock<HashMap<i64, usize>>,
    epoch: Instant,
    peers: RwLock<HashMap<u64, PeerHandle>>,
    memberships: RwLock<Vec<Membership>>,
    changes: tokio::sync::Mutex<()>,
    waiting: Mutex<HashMap<u64, Response>>,
    next: AtomicU64,
    grants: Mutex<HashMap<i64, Reservation>>,
    quotas: Vec<Quotas>,
}

fn packet(id: u64, kind: u8, shard: usize, data: &[u8]) -> Packet {
    let mut b = Vec::with_capacity(data.len() + 17);
    b.extend(((data.len() + 13) as u32).to_be_bytes());
    b.extend(id.to_be_bytes());
    b.push(kind);
    b.extend((shard as u32).to_be_bytes());
    b.extend(data);
    Packet {
        data: b,
        sent: None,
    }
}

impl Membership {
    fn placement(&self, i: usize) -> ShardPlacement {
        ShardPlacement {
            shard: i as u32,
            voters: self.members.iter().map(|p| p.id).collect(),
        }
    }

    fn validate(&self, snap: &Snapshot) {
        let voters = &snap.get_metadata().get_conf_state().voters;
        assert_eq!(self.members.len(), voters.len());
        assert!(self.members.iter().all(|p| voters.contains(&p.id)));
    }

    fn contains(&self, id: u64) -> bool {
        self.members.iter().any(|p| p.id == id)
    }
}

impl ReconfigIntent {
    fn pending_change(&self, current: &Membership) -> Option<ConfChange> {
        let mut cc = ConfChange::default();
        if let Some(peer) = self.members.iter().find(|p| !current.contains(p.id)) {
            cc.node_id = peer.id;
            cc.context = peer.encode_to_vec();
            cc.set_change_type(ConfChangeType::AddNode);
        } else {
            let peer = current
                .members
                .iter()
                .find(|p| !self.members.iter().any(|target| target.id == p.id))?;
            cc.node_id = peer.id;
            cc.set_change_type(ConfChangeType::RemoveNode);
        }
        Some(cc)
    }
}

type Flights = Mutex<HashMap<(usize, Arc<str>), Arc<Notify>>>;

struct RehydrateInflight;

impl RehydrateInflight {
    fn start() -> Self {
        metrics::COLD_REHYDRATE_INFLIGHT.fetch_add(1, Ordering::Relaxed);
        Self
    }
}

impl Drop for RehydrateInflight {
    fn drop(&mut self) {
        metrics::COLD_REHYDRATE_INFLIGHT.fetch_sub(1, Ordering::Relaxed);
    }
}

struct Flight<'a> {
    flights: &'a Flights,
    key: (usize, Arc<str>),
}

impl Drop for Flight<'_> {
    fn drop(&mut self) {
        self.flights
            .lock()
            .unwrap()
            .remove(&self.key)
            .unwrap()
            .notify_waiters();
    }
}

struct PackMeta {
    shard: usize,
    total_bytes: u64,
}

#[derive(Default)]
struct ColdPacks {
    seq: u64,
    packs: HashMap<Arc<str>, PackMeta>,
}

async fn fetch_bucket(s3: &S3Client, stub: &ColdStub) -> Result<Vec<u8>, Error> {
    let bytes = s3
        .get_range(&stub.object_key, stub.offset, stub.len as u64)
        .await
        .map_err(|e| (14, e.to_string()))?;
    if crc32fast::hash(&bytes) != stub.crc32 {
        return Err((15, "cold bucket CRC mismatch".into()));
    }
    Ok(bytes)
}

impl Engine {
    async fn rehydrate(&self, shard: usize, ks: Arc<str>, stub: ColdStub) -> Result<(), Error> {
        let key = (shard, ks);
        let wait = {
            let mut flights = self.rehydrating.lock().unwrap();
            if let Some(n) = flights.get(&key) {
                Some(n.clone().notified_owned())
            } else {
                flights.insert(key.clone(), Arc::new(Notify::new()));
                None
            }
        };
        if let Some(wait) = wait {
            wait.await;
            return Ok(());
        }
        let flight = Flight {
            flights: &self.rehydrating,
            key,
        };
        let ks = &flight.key.1;
        let state = &self.states[shard];
        // The previous flight may have finished between target discovery and registration.
        if !state.read().unwrap().is_cold(ks, &stub) {
            return Ok(());
        }
        let bytes = {
            let _permit = self.rehydrate_limit.acquire().await.unwrap();
            let _inflight = RehydrateInflight::start();
            fetch_bucket(self.cfg.s3.as_ref().unwrap(), &stub).await?
        };
        let mut state = state.write().unwrap();
        if state.install_rehydrated(ks, &stub, &bytes)? {
            metrics::COLD_KEYSPACES.fetch_sub(1, Ordering::Relaxed);
            metrics::COLD_REHYDRATIONS.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    async fn ensure_hot(
        &self,
        i: usize,
        targets: impl Fn(&Shard) -> Vec<(Arc<str>, ColdStub)>,
    ) -> Result<(), Error> {
        if self.cfg.s3.is_none() {
            return Ok(());
        }
        // Long exports and compactions can outlast the idle timeout. Keep earlier
        // ranges resident until the last fetch completes.
        let mut guard = None;
        loop {
            let cold = {
                let state = self.states[i].read().unwrap();
                let cold = targets(&state);
                if !cold.is_empty() && guard.is_none() {
                    guard = Some(state.eviction_guard.clone())
                }
                cold
            };
            if cold.is_empty() {
                return Ok(());
            }
            for (ks, stub) in cold {
                self.rehydrate(i, ks, stub).await?
            }
        }
    }

    async fn ensure_hot_for_command(&self, i: usize, c: &Command) -> Result<(), Error> {
        self.ensure_hot(i, |s| s.cold_targets_for_command(c)).await
    }

    pub async fn ensure_hot_for_watch(
        &self,
        i: usize,
        w: &WatchCreateRequest,
    ) -> Result<(), Error> {
        self.ensure_hot(i, |s| s.cold_targets_for_watch(w)).await
    }

    async fn hot_read(
        &self,
        i: usize,
        c: &Command,
    ) -> Result<std::sync::RwLockReadGuard<'_, Shard>, Error> {
        loop {
            {
                let state = self.states[i].read().unwrap();
                if state.cold_targets_for_command(c).is_empty() {
                    return Ok(state);
                }
            }
            self.ensure_hot_for_command(i, c).await?;
        }
    }

    async fn upload_pack<T>(
        &self,
        s3: &S3Client,
        i: usize,
        tracker: &mut ColdPacks,
        targets: Vec<(Arc<str>, T, Vec<u8>)>,
    ) -> io::Result<Vec<(Arc<str>, T, ColdStub)>> {
        tracker.seq += 1;
        let seq = tracker.seq;
        let object_key: Arc<str> =
            format!("cold/node-{}/shard-{i}/pack-{seq:016}.bin", self.cfg.id).into();
        let mut pack = vec![];
        let mut entries = vec![];
        for (ks, previous, bytes) in targets {
            let stub = ColdStub {
                object_key: object_key.clone(),
                offset: pack.len() as u64,
                len: bytes.len() as u32,
                crc32: crc32fast::hash(&bytes),
            };
            pack.extend(bytes);
            entries.push((ks, previous, stub));
        }
        s3.put_object(&object_key, &pack).await?;
        tracker.packs.insert(
            object_key,
            PackMeta {
                shard: i,
                total_bytes: pack.len() as u64,
            },
        );
        Ok(entries)
    }

    async fn evict(
        &self,
        s3: &S3Client,
        i: usize,
        idle_ms: i64,
        tracker: &mut ColdPacks,
    ) -> io::Result<()> {
        let targets = self.states[i]
            .read()
            .unwrap()
            .collect_evictable(idle_ms, 256, 4 << 20);
        if targets.is_empty() {
            return Ok(());
        }
        let evicted = self.upload_pack(s3, i, tracker, targets).await?;
        let mut state = self.states[i].write().unwrap();
        let count = state.commit_evictions(evicted, idle_ms) as u64;
        metrics::COLD_KEYSPACES.fetch_add(count, Ordering::Relaxed);
        metrics::COLD_EVICTIONS.fetch_add(count, Ordering::Relaxed);
        Ok(())
    }

    async fn compact_pack(
        &self,
        s3: &S3Client,
        i: usize,
        tracker: &mut ColdPacks,
        stubs: Vec<(Arc<str>, ColdStub)>,
    ) -> io::Result<()> {
        let mut targets = Vec::with_capacity(stubs.len());
        for (ks, stub) in stubs {
            let bytes = fetch_bucket(s3, &stub)
                .await
                .map_err(|(_, msg)| io::Error::other(msg))?;
            targets.push((ks, stub, bytes));
        }
        let replacements = self.upload_pack(s3, i, tracker, targets).await?;
        self.states[i]
            .write()
            .unwrap()
            .rewrite_cold_stubs(replacements);
        metrics::COLD_PACKS_COMPACTED.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn sweep_shard(&self, s3: &S3Client, i: usize, idle_ms: i64, tracker: &mut ColdPacks) {
        if let Err(err) = self.evict(s3, i, idle_ms, tracker).await {
            eprintln!("cold pack upload failed: {err}");
        }
        let stubs = self.states[i].read().unwrap().cold_stubs();
        let mut live = HashMap::new();
        for (ks, stub) in stubs {
            let (bytes, entries) = live
                .entry(stub.object_key.clone())
                .or_insert_with(|| (0u64, Vec::new()));
            *bytes += u64::from(stub.len);
            entries.push((ks, stub));
        }
        let mut dead = vec![];
        let mut sparse = vec![];
        for (key, meta) in &tracker.packs {
            if meta.shard != i {
                continue;
            }
            match live.remove(key) {
                None => dead.push(key.clone()),
                Some((bytes, entries)) if bytes > 0 && bytes * 4 < meta.total_bytes => {
                    sparse.push(entries)
                }
                _ => {}
            }
        }
        for entries in sparse {
            if let Err(err) = self.compact_pack(s3, i, tracker, entries).await {
                eprintln!("cold pack compaction failed: {err}");
            }
        }
        // Only this sweeper publishes stubs, always to fresh keys. Once dead,
        // a pack can only be read by a pre-existing capture or rehydration.
        // Revisit compacted packs on the next pass.
        for key in dead {
            if Arc::strong_count(&self.states[i].read().unwrap().eviction_guard) != 1
                || self
                    .rehydrating
                    .lock()
                    .unwrap()
                    .keys()
                    .any(|(s, _)| *s == i)
            {
                break;
            }
            match s3.delete_object(&key).await {
                Ok(()) => {
                    tracker.packs.remove(&key);
                    metrics::COLD_PACKS_DELETED.fetch_add(1, Ordering::Relaxed);
                }
                Err(err) => eprintln!("cold pack deletion failed for {key}: {err}"),
            }
        }
    }

    async fn sweep(self: Arc<Self>, s3: S3Client) {
        let idle = self.cfg.cold_idle_sec;
        let idle_ms = i64::try_from(idle.saturating_mul(1000)).unwrap_or(i64::MAX);
        let interval = if idle == 1 {
            Duration::from_millis(500)
        } else {
            Duration::from_secs((idle / 2).clamp(1, 30))
        };
        let mut tracker = ColdPacks {
            seq: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_micros() as u64,
            packs: HashMap::new(),
        };
        loop {
            sleep(interval).await;
            for i in 0..self.states.len() {
                self.sweep_shard(&s3, i, idle_ms, &mut tracker).await;
            }
        }
    }

    fn refresh_peers(self: &Arc<Self>) {
        let memberships = self.memberships.read().unwrap();
        let mut addresses = HashMap::new();
        // A removed peer may still be needed by a shard later in the change.
        for m in &memberships[..self.managed_shards()] {
            if m.members.is_empty() {
                addresses.extend(self.cfg.peers.iter().map(|(&id, a)| (id, a)));
            } else if m.contains(self.cfg.id) {
                addresses.extend(m.members.iter().map(|p| (p.id, &p.peer)));
            }
        }
        addresses.remove(&self.cfg.id);
        let mut peers = self.peers.write().unwrap();
        peers.retain(|id, _| addresses.contains_key(id));
        for (id, addr) in addresses {
            peers.entry(id).or_insert_with(|| {
                let (raft_tx, raft_rx) = mpsc::channel(2048);
                let (rpc_tx, rpc_rx) = mpsc::channel(1024);
                let (inbound, accepted) = mpsc::channel(1);
                let (status, connected) = watch::channel(false);
                let task = tokio::spawn(connection(
                    self.clone(),
                    id,
                    addr.clone(),
                    raft_rx,
                    rpc_rx,
                    accepted,
                    status,
                ));
                PeerHandle {
                    connected,
                    raft_tx,
                    rpc_tx,
                    inbound,
                    task,
                }
            });
        }
    }

    pub fn members(&self) -> Vec<Member> {
        self.memberships.read().unwrap()[0]
            .members
            .iter()
            .map(|p| {
                let client = self.cfg.clients.get(&p.id).unwrap_or(&p.client);
                Member {
                    id: p.id,
                    name: p.id.to_string(),
                    peer_urls: vec![format!("{}://{}", self.cfg.peer_tls.scheme(), p.peer)],
                    client_urls: if client.is_empty() {
                        vec![]
                    } else {
                        vec![format!("{}://{}", self.cfg.client_tls.scheme(), client)]
                    },
                    is_learner: false,
                }
            })
            .collect()
    }

    fn managed_shards(&self) -> usize {
        if self.cfg.replication_factor == 0 {
            self.cfg.shards
        } else {
            1
        }
    }

    pub async fn change_member(&self, change: MemberChange) -> Result<u64, Error> {
        let guard = self.changes.lock().await;
        let (id, intent) = {
            let state = self.states[0].read().unwrap();
            let memberships = self.memberships.read().unwrap();
            let first = &memberships[0];
            if first.members.is_empty() {
                return Err(unavailable());
            }
            if let Some(old) = &state.intent {
                if memberships[..self.managed_shards()]
                    .iter()
                    .any(|m| old.pending_change(m).is_some())
                {
                    return Err(unavailable());
                }
            }
            let mut members = first.members.clone();
            let id = match change {
                MemberChange::Add(peer) => {
                    if members.iter().any(|p| p.peer == peer) {
                        return Err((6, "peer already exists".into()));
                    }
                    let id = first.max_id + 1;
                    if id > 65535 {
                        return Err((8, "member IDs exhausted".into()));
                    }
                    let client = self.cfg.clients.get(&id).cloned().unwrap_or_default();
                    members.push(PeerInfo { id, peer, client });
                    id
                }
                MemberChange::Remove(id) => {
                    if !first.contains(id) {
                        return Err((5, "unknown member".into()));
                    }
                    if members.len() == 1 {
                        return Err(invalid("cannot remove last voter"));
                    }
                    members.retain(|p| p.id != id);
                    id
                }
            };
            (
                id,
                ReconfigIntent {
                    version: state.intent.as_ref().map_or(1, |old| old.version + 1),
                    members,
                },
            )
        };
        self.call(
            0,
            Command {
                intent: Some(intent.clone()),
                ..Default::default()
            },
            false,
        )
        .await?;
        drop(guard);
        timeout(Duration::from_secs(30), async {
            while self.memberships.read().unwrap()[..self.managed_shards()]
                .iter()
                .any(|m| intent.pending_change(m).is_some())
            {
                sleep(Duration::from_millis(20)).await;
            }
            id
        })
        .await
        .map_err(|_| unavailable())
    }

    pub async fn rebalance(
        &self,
        shard: usize,
        from: u64,
        to: u64,
    ) -> Result<(u64, Vec<u64>), Error> {
        if shard == 0 || shard >= self.cfg.shards || from == to || self.cfg.replication_factor == 0
        {
            return Err(invalid("invalid shard migration"));
        }
        let _guard = self.changes.lock().await;
        if !self.memberships.read().unwrap()[0].contains(to) {
            return Err(invalid("unknown target"));
        }
        let mut topology = self.states[0]
            .read()
            .unwrap()
            .topology
            .clone()
            .ok_or_else(unavailable)?;
        let placement = &mut topology.shards[shard];
        if placement.voters.contains(&to) {
            return Err(invalid("target already hosts shard"));
        }
        let source = placement
            .voters
            .iter_mut()
            .find(|id| **id == from)
            .ok_or_else(|| invalid("source does not host shard"))?;
        *source = to;
        let target = placement.clone();
        topology.version += 1;
        let version = topology.version;
        self.call(
            0,
            Command {
                topology: Some(topology),
                ..Default::default()
            },
            false,
        )
        .await?;
        timeout(Duration::from_secs(15), async {
            loop {
                match self.reconcile_placement(&target).await {
                    Ok(true) => return Ok((version, target.voters)),
                    Ok(false) | Err((14, _)) => sleep(Duration::from_millis(20)).await,
                    Err(err) => return Err(err),
                }
            }
        })
        .await
        .map_err(|_| unavailable())?
    }

    async fn reconcile_placement(&self, target: &ShardPlacement) -> Result<bool, Error> {
        let cmd = Command {
            placement: Some(target.clone()),
            ..Default::default()
        };
        let result = self.call(target.shard as usize, cmd, false).await?;
        // A configuration proposal acknowledges only one step. A leader
        // that already matches the placement returns its voter list.
        Ok(!result.is_empty())
    }

    async fn reconcile(&self) {
        let _guard = self.changes.lock().await;
        let topology = {
            let state = self.states[0].read().unwrap();
            if !self.lease_states[0].is_ready(self.now_ns()) {
                return;
            }
            let old = state.topology.as_ref();
            let memberships = self.memberships.read().unwrap();
            let managed = self.managed_shards();
            let changed = old.is_none_or(|t| {
                memberships[..managed]
                    .iter()
                    .zip(&t.shards)
                    .any(|(m, p)| m.members.iter().map(|p| p.id).ne(p.voters.iter().copied()))
            });
            changed.then(|| Topology {
                version: old.map_or(1, |t| t.version + 1),
                shards: memberships
                    .iter()
                    .enumerate()
                    .map(|(i, m)| match old {
                        Some(t) if i >= managed => t.shards[i].clone(),
                        _ => m.placement(i),
                    })
                    .collect(),
            })
        };
        if let Some(topology) = topology {
            let cmd = Command {
                topology: Some(topology),
                ..Default::default()
            };
            if self.call(0, cmd, false).await.is_err() {
                return;
            }
        }
        if self.cfg.replication_factor > 0 {
            let current = self.states[0].read().unwrap().topology.clone();
            if let Some(t) = current {
                for target in t.shards.iter().skip(1) {
                    if !self.lease_states[0].is_ready(self.now_ns()) {
                        return;
                    }
                    let _ = self.reconcile_placement(target).await;
                }
            }
        }
        for i in 0..self.managed_shards() {
            let change = {
                let state = self.states[0].read().unwrap();
                if !self.lease_states[0].is_ready(self.now_ns()) {
                    return;
                }
                let Some(intent) = &state.intent else { return };
                intent.pending_change(&self.memberships.read().unwrap()[i])
            };
            if let Some(change) = change {
                let cmd = Command {
                    change: Some(change),
                    ..Default::default()
                };
                if self.call(i, cmd, false).await.is_err() {
                    return;
                }
            }
        }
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
    ) -> io::Result<()> {
        for entry in fs::read_dir(&cfg.dir)?.chain(fs::read_dir(dir)?) {
            let path = entry?.path();
            if path
                .extension()
                .is_some_and(|ext| ext == "wal" || ext == "snap")
            {
                return Ok(());
            }
        }
        let s3 = cfg.s3.as_ref().unwrap();
        let mut restored = Vec::new();
        for i in 0..cfg.shards {
            // Shard zero is the control group and includes every peer.
            if i > 0
                && cfg.replication_factor > 0
                && !Self::initial_members(initial, i, cfg.replication_factor)
                    .iter()
                    .any(|p| p.id == cfg.id)
            {
                continue;
            }
            let key = checkpoint_key(i);
            if let Some(bytes) = s3.get_object(&key).await? {
                if Record::decode(bytes.as_slice())?.snap.is_none() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("missing snapshot in {key}"),
                    ));
                }
                restored.push((i, bytes));
            }
        }
        for (i, bytes) in restored {
            write_snapshot(dir, i, &bytes)?;
        }
        Ok(())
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
        if cfg.s3_restore {
            Self::restore_checkpoints(&cfg, &dir, &initial)
                .await
                .expect("S3 checkpoint restore failed");
        }
        for i in 0..n {
            let store = MemStorage::new();
            let mut s = Shard::new(cfg.retain);
            let mut path = dir.join(format!("{i}.snap"));
            if !path.try_exists().unwrap() {
                path = cfg.dir.join(format!("{i}.snap"))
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
            let recovered = seq[i] != 0 || store.first_index().unwrap() != 1;
            if i > 0 && !recovered && !cfg.join && !original.members.is_empty() {
                let m = &mut memberships[i];
                let control = states[0].read().unwrap();
                if let Some(t) = &control.topology {
                    // A placement may already name a target that has no snapshot yet.
                    if cfg.replication_factor > 0 {
                        continue;
                    }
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
            changes: Default::default(),
            rehydrate_limit: Arc::new(Semaphore::new(cfg.cold_max_rehydrate)),
            cfg,
            leaders: (0..n).map(|_| AtomicU64::new(0)).collect(),
            bound: RwLock::new(bound),
            epoch: Instant::now(),
            lease_states: (0..n).map(|_| LeaseState::new()).collect(),
            workers,
            states,
            disk,
            peers: Default::default(),
            waiting: Mutex::default(),
            next: AtomicU64::new(now() as u64 * 1000),
            grants: Mutex::default(),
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

    fn now_ns(&self) -> u64 {
        self.epoch.elapsed().as_nanos() as u64
    }

    fn is_local_shard(&self, i: usize) -> bool {
        self.local[i].load(Ordering::Relaxed)
    }

    fn shard_voters(&self, i: usize) -> Vec<u64> {
        if let Some(p) = self.states[0]
            .read()
            .unwrap()
            .topology
            .as_ref()
            .and_then(|t| t.shards.get(i))
        {
            return p.voters.clone();
        }
        self.memberships.read().unwrap()[i].placement(i).voters
    }

    pub fn topology_json(&self) -> String {
        let state = self.states[0].read().unwrap();
        let topology = state.topology.clone().unwrap_or_else(|| Topology {
            version: 0,
            shards: self
                .memberships
                .read()
                .unwrap()
                .iter()
                .enumerate()
                .map(|(i, m)| m.placement(i))
                .collect(),
        });
        let version = topology.version;
        let shards = topology
            .shards
            .into_iter()
            .map(|ShardPlacement { shard, voters }| {
                let leader = self.leaders[shard as usize].load(Ordering::Relaxed);
                format!(r#"{{"shard":{shard},"voters":{voters:?},"leader":{leader}}}"#)
            })
            .collect::<Vec<_>>()
            .join(",");
        format!(r#"{{"version":{version},"shards":[{shards}]}}"#)
    }

    async fn call(&self, i: usize, c: Command, forwarded: bool) -> Reply {
        if c.is_read() && self.is_local_shard(i) {
            let ls = &self.lease_states[i];
            if ls.lease_until_ns.load(Acquire) > self.now_ns() {
                let target = ls.lead_commit.load(Acquire);
                if ls.applied.load(Acquire) < target {
                    let mut rx = ls.applied_tx.subscribe();
                    let _ = timeout(Duration::from_millis(50), rx.wait_for(|&a| a >= target)).await;
                }
                let state = self.hot_read(i, &c).await?;
                if ls.lease_until_ns.load(Acquire) > self.now_ns()
                    && ls.applied.load(Acquire) >= target
                {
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
                match self.try_remote(target, 1, i, c.encode_to_vec()).await? {
                    Err((14, _)) if !local || retry => continue,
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
                        (8, "too many requests for keyspace".into())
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

    async fn remote(&self, to: u64, kind: u8, i: usize, data: Vec<u8>) -> Reply {
        self.try_remote(to, kind, i, data).await?
    }

    // An outer error means the peer may already have committed the write.
    async fn try_remote(&self, to: u64, kind: u8, i: usize, data: Vec<u8>) -> Result<Reply, Error> {
        let (peer, mut connected) = {
            let peers = self.peers.read().unwrap();
            let Some(handle) = peers.get(&to) else {
                return Ok(Err(unavailable()));
            };
            (handle.rpc_tx.clone(), handle.connected.clone())
        };
        if !*connected.borrow_and_update() {
            return Ok(Err(unavailable()));
        }
        let id = self.id();
        // Queueing and waiting for the reply share one deadline. Register the
        // waiter before publishing the packet so a fast reply cannot race it.
        let mut sent = false;
        let request = async {
            let permit = peer.reserve().await.map_err(|_| unavailable())?;
            let (tx, rx) = oneshot::channel();
            {
                // Keep publication on this connection. A disconnect drains its queue.
                let state = connected.borrow();
                if state.has_changed() || !*state {
                    return Err(unavailable());
                }
                self.waiting.lock().unwrap().insert(id, tx);
                permit.send(packet(id, kind, i, &data));
                sent = true;
            }
            rx.await.map_err(|_| unavailable())
        };
        let mut changes = connected.clone();
        let result = tokio::select! {
            result = timeout(FORWARD_TIMEOUT, request) => result.map_err(|_| unavailable()).and_then(|r| r),
            _ = changes.changed() => Err(unavailable()),
        };
        self.waiting.lock().unwrap().remove(&id);
        match result {
            Err(err) if !sent => Ok(Err(err)),
            result => result,
        }
    }

    fn local_leases(&self) -> LeaseLeasesResponse {
        let leases = self
            .grants
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(&id, grant)| {
                (grant.claim.is_none() && grant.lease.remaining() > 0).then_some(LeaseStatus { id })
            })
            .chain(
                self.bound
                    .read()
                    .unwrap()
                    .keys()
                    .map(|&id| LeaseStatus { id }),
            )
            .collect();
        LeaseLeasesResponse {
            header: header(1),
            leases,
        }
    }

    pub async fn list(&self) -> Reply {
        let mut out = self.local_leases();
        let peers: Vec<_> = self.peers.read().unwrap().keys().copied().collect();
        for peer in peers {
            let data = self.remote(peer, 5, 0, vec![]).await?;
            out.leases.extend(
                LeaseLeasesResponse::decode(data.as_slice())
                    .map_err(|_| unavailable())?
                    .leases,
            )
        }
        out.leases.sort_by_key(|l| l.id);
        out.leases.dedup_by_key(|l| l.id);
        Ok(out.encode_to_vec())
    }

    pub fn grant(&self, q: LeaseGrantRequest) -> Result<LeaseGrantResponse, Error> {
        let id = if q.id == 0 {
            ((self.cfg.id << 48) | (self.id() & 0xffffffffffff)) as i64
        } else {
            q.id
        };
        if q.ttl > 9_000_000_000 {
            return Err(invalid("too large lease TTL"));
        }
        let ttl = q.ttl.max(1);
        let mut g = self.grants.lock().unwrap();
        if g.contains_key(&id) || self.locate(id).is_some() {
            return Err((6, "etcdserver: lease already exists".into()));
        }
        g.insert(
            id,
            Reservation {
                lease: Lease::new(ttl),
                claim: None,
            },
        );
        Ok(LeaseGrantResponse {
            id,
            ttl,
            header: header(1),
            ..Default::default()
        })
    }

    fn locate(&self, id: i64) -> Option<usize> {
        self.bound.read().unwrap().get(&id).copied()
    }

    fn creator(&self, id: i64) -> u64 {
        let node = (id as u64) >> 48;
        if node == 0 {
            self.cfg.id
        } else {
            node
        }
    }

    fn claim(&self, id: i64, i: usize) -> Reply {
        let mut g = self.grants.lock().unwrap();
        let grant = g.get_mut(&id).ok_or_else(missing)?;
        let l = &grant.lease;
        if grant.claim.is_some() || l.remaining() == 0 {
            return Err(missing());
        }
        grant.claim = Some(Claim {
            shard: i,
            claimed_at: Instant::now(),
        });
        Ok(LeaseGrantRequest { id, ttl: l.ttl }.encode_to_vec())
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
        for id in leases {
            if self.locate(id) == Some(i) {
                continue;
            }
            let node = self.creator(id);
            let result = if node == self.cfg.id {
                self.claim(id, i)
            } else {
                self.remote(node, 2, i, id.to_be_bytes().to_vec()).await
            };
            match result {
                Ok(b) => c
                    .grants
                    .push(LeaseGrantRequest::decode(b.as_slice()).map_err(|_| unavailable())?),
                Err((5, _)) => continue,
                Err(err) => return Err(err),
            }
        }
        self.call(i, c, false).await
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

    pub async fn lease(&self, c: Command, local: bool) -> Reply {
        let id = c.lookup.as_ref().map_or_else(|| c.revoke[0], |q| q.id);
        let mut shard = self.locate(id);
        if shard.is_none() {
            let node = self.creator(id);
            if !local && !self.grants.lock().unwrap().contains_key(&id) {
                // A remote binding can outlive the creator's reservation or a restart.
                let mut peers = vec![];
                if node != self.cfg.id {
                    peers.push(node);
                }
                if self.cfg.replication_factor > 0 {
                    peers.extend(
                        self.peers
                            .read()
                            .unwrap()
                            .keys()
                            .copied()
                            .filter(|&p| p != node),
                    );
                }
                for peer in peers {
                    match self.remote(peer, 3, 0, c.encode_to_vec()).await {
                        Err((5, _)) => continue,
                        result => return result,
                    }
                }
                return Err(missing());
            }
            let mut g = self.grants.lock().unwrap();
            let grant = g.get(&id).ok_or_else(missing)?;
            let l = &grant.lease;
            if let Some(claim) = grant
                .claim
                .as_ref()
                .filter(|claim| !c.renew || !self.is_local_shard(claim.shard))
            {
                shard = Some(claim.shard)
            } else {
                if l.remaining() == 0 {
                    return Err(missing());
                }
                if c.lookup.is_some() {
                    if c.renew {
                        l.extend_deadline()
                    }
                    return Ok(LeaseTimeToLiveResponse {
                        id,
                        ttl: l.remaining(),
                        granted_ttl: l.ttl,
                        header: header(1),
                        ..Default::default()
                    }
                    .encode_to_vec());
                }
                g.remove(&id);
                return Ok(LeaseRevokeResponse { header: header(1) }.encode_to_vec());
            }
        }
        let revoke = c.lookup.is_none();
        let result = self.call(shard.unwrap(), c, false).await;
        if revoke && result.is_ok() {
            self.grants.lock().unwrap().remove(&id);
        }
        result
    }
}

async fn connection(
    e: Arc<Engine>,
    id: u64,
    addr: String,
    mut raft_rx: mpsc::Receiver<Packet>,
    mut rpc_rx: mpsc::Receiver<Packet>,
    mut accepted: mpsc::Receiver<Socket>,
    status: watch::Sender<bool>,
) {
    loop {
        let stream = if id < e.cfg.id {
            let Some(s) = accepted.recv().await else {
                return;
            };
            s
        } else {
            match timeout(Duration::from_secs(2), e.cfg.peer_tls.connect(&addr)).await {
                Ok(Ok(mut s)) => {
                    if s.write_u64(e.cfg.id).await.is_err() {
                        continue;
                    }
                    s
                }
                _ => {
                    sleep(Duration::from_millis(100)).await;
                    while raft_rx.try_recv().is_ok() {}
                    while rpc_rx.try_recv().is_ok() {}
                    continue;
                }
            }
        };
        let (r, w) = tokio::io::split(stream);
        status.send_replace(true);
        tokio::select! {
            _ = reader(e.clone(), id, r) => {},
            _ = writer(w, &mut raft_rx, &mut rpc_rx) => {}
        }
        status.send_replace(false);
        while raft_rx.try_recv().is_ok() {}
        while rpc_rx.try_recv().is_ok() {}
    }
}

async fn writer(
    mut s: impl tokio::io::AsyncWrite + Unpin,
    raft_rx: &mut mpsc::Receiver<Packet>,
    rpc_rx: &mut mpsc::Receiver<Packet>,
) -> io::Result<()> {
    let mut buf = Vec::new();
    while let Some(p) = tokio::select! {
        biased;
        p = raft_rx.recv() => p,
        p = rpc_rx.recv() => p,
    } {
        buf.clear();
        let mut sent = Vec::new();
        sent.extend(p.sent);
        buf.extend(p.data);
        while buf.len() < 1 << 20 {
            if let Ok(p) = raft_rx.try_recv().or_else(|_| rpc_rx.try_recv()) {
                sent.extend(p.sent);
                buf.extend(p.data)
            } else {
                break;
            }
        }
        s.write_all(&buf).await?;
        for tx in sent {
            let _ = tx.send(());
        }
    }
    Ok(())
}

async fn reader(e: Arc<Engine>, peer: u64, s: tokio::io::ReadHalf<Socket>) -> io::Result<()> {
    let mut s = tokio::io::BufReader::with_capacity(64 << 10, s);
    loop {
        let n = s.read_u32().await? as usize;
        if !(13..=128 << 20).contains(&n) {
            return Ok(());
        }
        let id = s.read_u64().await?;
        let kind = s.read_u8().await?;
        let i = s.read_u32().await? as usize;
        let mut data = vec![0; n - 13];
        s.read_exact(&mut data).await?;
        if kind == 4 {
            if let Some(tx) = e.waiting.lock().unwrap().remove(&id) {
                let _ = tx.send(if i == 0 {
                    Ok(data)
                } else {
                    Err((i as u8, String::from_utf8_lossy(&data).into()))
                });
            }
            continue;
        }
        if i >= e.cfg.shards {
            return Ok(());
        }
        if kind == 0 {
            let m = Message::decode(data.as_slice())?;
            if m.to == e.cfg.id && m.from == peer {
                e.send(i, Input::Raft(Box::new(m)))
            }
            continue;
        }
        let Some(tx) = e.peers.read().unwrap().get(&peer).map(|p| p.rpc_tx.clone()) else {
            return Ok(());
        };
        let e = e.clone();
        tokio::spawn(async move {
            let b = &data[..];
            let r = if kind == 5 {
                Ok(e.local_leases().encode_to_vec())
            } else if kind == 2 && b.len() == 8 {
                e.claim(i64::from_be_bytes(b.try_into().unwrap()), i)
            } else if let Ok(c) = Command::decode(b) {
                match kind {
                    1 => e.call(i, c, true).await,
                    3 if c.lookup.is_some() || !c.revoke.is_empty() => e.lease(c, true).await,
                    _ => Err(invalid("bad command")),
                }
            } else {
                Err(invalid("bad packet"))
            };
            let (code, out) = match r {
                Ok(b) => (0, b),
                Err((code, msg)) => (code as usize, msg.into_bytes()),
            };
            // A forwarded write may already have committed. A full RPC queue
            // must not silently discard its result during a burst.
            let _ = timeout(FORWARD_TIMEOUT, tx.send(packet(id, 4, code, &out))).await;
        });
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
                for grant in e.grants.lock().unwrap().values_mut() {
                    if grant.claim.as_ref().is_some_and(|c| c.shard == shard) {
                        grant.claim = None;
                    }
                }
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
                return Err((6, "member already exists".into()));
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
            e.grants.lock().unwrap().retain(|_, grant| {
                if grant.claim.as_ref().is_some_and(|c| {
                    e.is_local_shard(c.shard) && c.claimed_at.elapsed() >= FORWARD_TIMEOUT
                }) {
                    grant.claim = None;
                }
                grant.lease.remaining() > 0
            })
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
                permit.send(packet(0, 0, i, &m.encode_to_vec()));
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
                let mut outgoing = packet(0, 0, i, &m.encode_to_vec());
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
                let handle = tokio::runtime::Handle::current();
                let result =
                    if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread {
                        tokio::task::block_in_place(|| handle.block_on(hot))
                    } else {
                        hot.await
                    };
                if let Err((_, err)) = result {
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
            if !c.grants.is_empty() || !c.revoke.is_empty() {
                let mut g = e.grants.lock().unwrap();
                let mut bound = e.bound.write().unwrap();
                for grant in &c.grants {
                    if let Some(l) = state.leases.get(&grant.id) {
                        if self.leader() {
                            self.expirations.push(Reverse((l.deadline_ms(), grant.id)));
                        }
                        bound.insert(grant.id, self.id as usize);
                        g.remove(&grant.id);
                    } else if let Some(reservation) = g.get_mut(&grant.id) {
                        reservation.claim = None
                    }
                }
                for id in &c.revoke {
                    if !state.leases.contains_key(id) {
                        bound.remove(id);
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
        if self.applied - self.last_snap >= e.cfg.checkpoint_interval as u64 {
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
            let mut grants = e.grants.lock().unwrap();
            let mut bound = e.bound.write().unwrap();
            for id in state.leases.keys() {
                bound.remove(id);
            }
            state.restore(image);
            self.expirations = BinaryHeap::new();
            for id in state.leases.keys() {
                grants.remove(id);
            }
            bound.extend(state.leases.keys().map(|&id| (id, self.id as usize)));
            self.node.store().wl().apply_snapshot(s).unwrap();
        }
        self.update_membership(e);
        e.lease_states[self.id as usize].set_applied(index);
    }

    async fn advance(&mut self, e: &Arc<Engine>, mut rd: raft::Ready) -> Option<Record> {
        let number = rd.number();
        let persisted = rd.take_persisted_messages();
        // An empty sparse joiner cannot vote. Its first durable record must
        // be the snapshot that supersedes any retired log on disk.
        let joining =
            self.id != 0 && e.cfg.replication_factor > 0 && self.membership.members.is_empty();
        let record = if !joining && (!rd.entries().is_empty() || rd.hs().is_some()) {
            let mut w = self.node.store().wl();
            w.append(rd.entries()).unwrap();
            if let Some(h) = rd.hs() {
                w.set_hardstate(h.clone())
            }
            self.seq += 1;
            Some(Record {
                seq: self.seq,
                hs: rd.hs().cloned(),
                entries: rd.take_entries(),
                ..Default::default()
            })
        } else {
            None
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
        if record.is_some() {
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
            // Recovery replays membership only through the durable HardState commit.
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
        record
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
            if let Some(record) = g.advance(e, rd).await {
                records.push((g.id, record));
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
    let mut retired = HashMap::new();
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
                    retired.remove(&i).unwrap_or_default(),
                    false,
                ));
                slots.insert(i, slot);
                e.memberships.write().unwrap()[i] = Membership::default();
                e.local[i].store(true, Ordering::Relaxed);
                slot
            };
            let g = &mut groups[slot];
            match msg {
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
                if g.id == 0
                    || g.membership.members.is_empty()
                    || g.membership.contains(e.cfg.id)
                    || !g.persisting.is_empty()
                    || g.snapshotting.is_some()
                {
                    continue;
                }
                let i = g.id as usize;
                e.local[i].store(false, Ordering::Relaxed);
                e.leaders[i].store(0, Ordering::Relaxed);
                let mut state = g.state.write().unwrap();
                e.bound.write().unwrap().retain(|_, shard| *shard != i);
                e.lease_states[i].lease_until_ns.store(0, Release);
                *state = state.replacement();
                e.lease_states[i].set_applied(0);
                drop(state);
                retired.insert(i, g.seq);
                slots.remove(&i);
                groups.swap_remove(slot);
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

    pub(crate) async fn watch_engine(dir: &std::path::Path) -> Arc<Engine> {
        let mut cfg = node_config(dir, "127.0.0.1:1".into());
        cfg.shards = 2;
        Engine::recover(Arc::new(cfg), 1).await.0
    }

    #[tokio::test]
    async fn follower_forwards_before_local_quota() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = node_config(dir.path(), "127.0.0.1:1".into());
        cfg.peers.insert(2, "127.0.0.1:2".into());
        let (e, _workers) = Engine::recover(Arc::new(cfg), 1).await;
        e.leaders[0].store(2, Ordering::Relaxed);
        e.quotas[0]
            .lock()
            .unwrap()
            .insert("1".into(), Arc::new(Semaphore::new(0)));
        let op = RequestOp {
            request_put: Some(PutRequest {
                key: b"/keyspaces/tidb/1/x".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        // The disconnected leader's error must win over the follower's quota.
        assert_eq!(e.execute(op).await, Err(unavailable()));
    }

    #[tokio::test]
    async fn unavailable_lease_creator_stops_before_proposal() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = node_config(dir.path(), "127.0.0.1:1".into());
        let (e, mut workers) = Engine::recover(Arc::new(cfg), 1).await;
        let (_, inputs) = workers.pop().unwrap();
        let op = RequestOp {
            request_put: Some(PutRequest {
                key: b"key".into(),
                lease: (2 << 48) | 1,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(e.execute(op).await, Err(unavailable()));
        assert!(inputs.is_empty());
    }

    #[tokio::test]
    async fn stalled_sync_holds_follower_replies_but_allows_other_shards_to_append() {
        use MessageType::*;
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = node_config(dir.path(), "127.0.0.1:1".into());
        cfg.shards = 2;
        cfg.peers.insert(2, "127.0.0.1:2".into());
        let (mut e, mut workers) = Engine::recover(Arc::new(cfg), 1).await;
        let (disk, mut writes) = mpsc::unbounded_channel();
        let real_disk = std::mem::replace(&mut Arc::get_mut(&mut e).unwrap().disk, disk);
        let (raft_tx, mut replies) = mpsc::channel(8);
        e.peers.write().unwrap().insert(
            2,
            PeerHandle {
                raft_tx,
                connected: watch::channel(true).1,
                rpc_tx: mpsc::channel(1).0,
                inbound: mpsc::channel(1).0,
                task: tokio::spawn(std::future::pending()),
            },
        );
        let (groups, rx) = workers.pop().unwrap();
        let task = tokio::spawn(worker(e.clone(), groups, rx));
        let send = |id, kind| {
            let mut m = Message {
                from: 2,
                to: 1,
                term: 1,
                ..Default::default()
            };
            m.set_msg_type(kind);
            if kind == MsgAppend {
                m.entries.push(Entry {
                    term: 1,
                    index: 1,
                    ..Default::default()
                });
            }
            e.send(id, Input::Raft(Box::new(m)));
        };
        timeout(Duration::from_secs(3), async {
            send(0, MsgAppend);
            let first = writes.recv().await.unwrap();
            send(0, MsgHeartbeat);
            send(1, MsgAppend);
            let second = writes.recv().await.unwrap();
            assert!(matches!(&second, Write::Batch(d) if d.records[0].0 == 1));
            assert!(replies.is_empty());
            real_disk.send(first).unwrap();
            for kind in [MsgAppendResponse, MsgHeartbeatResponse] {
                let packet = replies.recv().await.unwrap();
                assert_eq!(&packet.data[13..17], &0u32.to_be_bytes());
                assert_eq!(
                    Message::decode(&packet.data[17..]).unwrap().get_msg_type(),
                    kind
                );
            }
            assert!(replies.is_empty());
            real_disk.send(second).unwrap();
            let packet = replies.recv().await.unwrap();
            assert_eq!(&packet.data[13..17], &1u32.to_be_bytes());
        })
        .await
        .unwrap();
        task.abort();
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
    async fn membership_waits_for_commit_hard_state() {
        check_membership_commit(false).await;
    }

    #[tokio::test]
    async fn membership_committed_before_append_ack_waits_for_sync() {
        check_membership_commit(true).await;
    }

    async fn check_membership_commit(commit_before_ack: bool) {
        async fn acknowledge(e: &Arc<Engine>, g: &mut Group, rx: &mut Rx<(usize, Input)>) {
            let Some((0, Input::Persisted(number))) =
                timeout(Duration::from_secs(3), rx.recv()).await.unwrap()
            else {
                panic!("expected WAL completion")
            };
            g.persisted(e, number).await;
        }

        let dir = tempfile::tempdir().unwrap();
        let mut cfg = node_config(dir.path(), "127.0.0.1:1".into());
        cfg.peers.insert(2, "127.0.0.1:2".into());
        let (e, mut workers) = Engine::recover(Arc::new(cfg), 1).await;
        let (mut groups, mut rx) = workers.pop().unwrap();
        let mut change = ConfChange {
            node_id: 2,
            ..Default::default()
        };
        change.set_change_type(ConfChangeType::RemoveNode);
        let mut entry = Entry {
            index: 1,
            term: 1,
            data: change.encode_to_vec(),
            ..Default::default()
        };
        entry.set_entry_type(EntryType::EntryConfChange);
        let mut append = Message {
            from: 2,
            to: 1,
            term: 1,
            entries: vec![entry],
            ..Default::default()
        };
        append.set_msg_type(MessageType::MsgAppend);
        groups[0].step(&e, append);
        flush(&e, &mut groups).await;
        let seq = groups[0].seq;
        if !commit_before_ack {
            acknowledge(&e, &mut groups[0], &mut rx).await;
        }

        let mut heartbeat = Message {
            from: 2,
            to: 1,
            term: 1,
            commit: 1,
            ..Default::default()
        };
        heartbeat.set_msg_type(MessageType::MsgHeartbeat);
        groups[0].step(&e, heartbeat);
        flush(&e, &mut groups).await;
        assert_eq!(
            groups[0]
                .node
                .store()
                .initial_state()
                .unwrap()
                .hard_state
                .commit,
            1
        );
        if commit_before_ack {
            assert_eq!(groups[0].seq, seq + 1);
            assert_eq!(groups[0].persisting.len(), 2);
            acknowledge(&e, &mut groups[0], &mut rx).await;
            flush(&e, &mut groups).await;
        }
        assert_eq!(groups[0].seq, seq + 1);
        assert!(groups[0].membership.contains(2));
        assert_eq!(groups[0].applied, 0);
        acknowledge(&e, &mut groups[0], &mut rx).await;
        assert!(!groups[0].membership.contains(2));
        assert_eq!(groups[0].applied, 1);
    }

    #[tokio::test]
    async fn raft_drains_before_saturated_rpc_queue() {
        let (raft_tx, mut raft_rx) = mpsc::channel(2);
        let (rpc_tx, mut rpc_rx) = mpsc::channel(2);
        for (tx, bytes) in [(&rpc_tx, b"cd"), (&raft_tx, b"ab")] {
            for &byte in bytes {
                tx.try_send(Packet {
                    data: vec![byte],
                    sent: None,
                })
                .unwrap();
            }
        }
        drop(raft_tx);
        drop(rpc_tx);
        let mut out = vec![];
        writer(&mut out, &mut raft_rx, &mut rpc_rx).await.unwrap();
        assert_eq!(out, b"abcd");
    }

    async fn check_range_routing(follower: &Engine) {
        let mut range = RangeRequest {
            key: ROOT.into(),
            range_end: b"/keyspaces/tidb0".into(),
            serializable: true,
            ..Default::default()
        };
        let error = invalid("cross-shard range/delete is unsupported");
        let delete = RequestOp {
            request_delete_range: Some(DeleteRangeRequest {
                key: range.key.clone(),
                range_end: range.range_end.clone(),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(follower.execute(delete).await, Err(error.clone()));
        let read = |q| RequestOp {
            request_range: Some(q),
            ..Default::default()
        };
        assert_eq!(follower.execute(read(range.clone())).await, Err(error));
        range.key = b"test".into();
        range.range_end.clear();
        // All forwarding permits are held, so a local read must finish on its first poll.
        tokio::select! {
            biased;
            result = follower.execute(read(range)) => {
                let data = result.unwrap();
                let response = RangeResponse::decode(data.as_slice()).unwrap();
                assert_eq!(response.header.unwrap().revision, 1);
            },
            _ = std::future::ready(()) => panic!("serializable read waited for the leader"),
        }
    }

    #[test]
    fn queued_workers_share_a_sync() {
        let dir = std::env::temp_dir().join(format!("group-{}", std::process::id()));
        let mut wal = Wal::open(&dir, |_, _, _| unreachable!()).unwrap();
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
        Wal::open(&dir, |_, id, b| {
            replayed.push(id);
            Ok(Record::decode(b)?.seq)
        })
        .unwrap();
        assert_eq!(replayed, [0, 2, 1, 3]);
        fs::remove_dir_all(dir).unwrap()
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

    #[test]
    fn async_snapshot_and_restart() {
        let dir = std::env::temp_dir().join(format!("snapshot-{}", std::process::id()));
        for restart in [false, true] {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(snapshot_round(&dir, restart));
        }
        fs::remove_dir_all(dir).unwrap();
    }

    fn node_config(dir: &std::path::Path, addr: String) -> Config {
        Config {
            id: 1,
            dir: dir.into(),
            peers: std::collections::BTreeMap::from([(1, addr)]),
            clients: Default::default(),
            shards: 1,
            replication_factor: 0,
            retain: 2,
            quota: 64,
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

    fn test_s3(endpoint: String) -> S3Client {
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

    // Serialize tests that share process-wide cold metrics.
    static COLD_TEST: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    fn assert_inflight(count: usize) {
        assert!(metrics::render(0).contains(&format!(
            "# TYPE etcd_plus_cold_rehydrate_inflight gauge\netcd_plus_cold_rehydrate_inflight {count}\n"
        )));
    }

    #[tokio::test]
    async fn dead_pack_gc() {
        check_pack_gc(5).await;
    }

    #[tokio::test]
    async fn sparse_pack_compaction() {
        check_pack_gc(4).await;
    }

    async fn check_pack_gc(read_count: u8) {
        let _lock = COLD_TEST.lock().await;
        let (endpoint, _store) = mock_s3::start().await;
        let s3 = test_s3(endpoint);
        let dir = tempfile::tempdir().unwrap();
        let e = single_node(dir.path(), Some(s3.clone())).await;
        let mut tracker = ColdPacks::default();
        let deleted = metrics::COLD_PACKS_DELETED.load(Ordering::Relaxed);
        let compacted = metrics::COLD_PACKS_COMPACTED.load(Ordering::Relaxed);
        let key = |i| format!("/keyspaces/tidb/{i}/x").into_bytes();
        for i in 1..=5 {
            e.execute(RequestOp {
                request_put: Some(PutRequest {
                    key: key(i),
                    value: vec![i; 128],
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .unwrap();
        }
        e.sweep_shard(&s3, 0, 0, &mut tracker).await;
        assert_eq!(tracker.packs.len(), 1);
        let old = tracker.packs.keys().next().unwrap().clone();
        assert!(s3.get_object(&old).await.unwrap().is_some());
        let capture = e.states[0].read().unwrap().capture();
        let read = |i| {
            let e = e.clone();
            async move {
                let bytes = e
                    .execute(RequestOp {
                        request_range: Some(RangeRequest {
                            key: key(i),
                            serializable: true,
                            ..Default::default()
                        }),
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                let response = RangeResponse::decode(bytes.as_slice()).unwrap();
                assert_eq!(response.kvs[0].value, vec![i; 128]);
            }
        };
        for i in 1..=read_count {
            read(i).await;
        }
        // Keep hot buckets resident while sweeping the original pack.
        e.sweep_shard(&s3, 0, i64::MAX, &mut tracker).await;
        if read_count == 4 {
            let stubs = e.states[0].read().unwrap().cold_stubs();
            assert_eq!(stubs.len(), 1);
            assert_ne!(stubs[0].1.object_key, old);
            assert_eq!(
                metrics::COLD_PACKS_COMPACTED.load(Ordering::Relaxed),
                compacted + 1
            );
            e.sweep_shard(&s3, 0, i64::MAX, &mut tracker).await;
        }
        assert!(s3.get_object(&old).await.unwrap().is_some());
        drop(capture);
        e.sweep_shard(&s3, 0, i64::MAX, &mut tracker).await;
        assert!(s3.get_object(&old).await.unwrap().is_none());
        assert_eq!(
            metrics::COLD_PACKS_DELETED.load(Ordering::Relaxed),
            deleted + 1
        );
        if read_count == 4 {
            read(5).await;
        }
        assert!(e.states[0].read().unwrap().cold_stubs().is_empty());
    }

    #[tokio::test]
    async fn bounded_cold_rehydration() {
        let _lock = COLD_TEST.lock().await;
        let (endpoint, store) = mock_s3::start().await;
        let s3 = test_s3(endpoint);
        let dir = tempfile::tempdir().unwrap();
        let e = single_node(dir.path(), Some(s3.clone())).await;
        let gate = Arc::new(Semaphore::new(0));
        *store.range_gate.lock().unwrap() = Some(gate.clone());
        let key = |i| format!("/keyspaces/tidb/{i}/x").into_bytes();
        for i in 1..=6 {
            e.execute(RequestOp {
                request_put: Some(PutRequest {
                    key: key(i),
                    value: vec![i],
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .unwrap();
        }
        let mut tracker = ColdPacks::default();
        e.evict(&s3, 0, 0, &mut tracker).await.unwrap();
        let read = |i| {
            let e = e.clone();
            tokio::spawn(async move {
                let bytes = e
                    .execute(RequestOp {
                        request_range: Some(RangeRequest {
                            key: key(i),
                            serializable: true,
                            ..Default::default()
                        }),
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                let response = RangeResponse::decode(bytes.as_slice()).unwrap();
                assert_eq!(response.kvs.len(), 1);
                assert_eq!(response.kvs[0].value, vec![i]);
            })
        };
        let stats = &store;
        let wait_for_ranges = |n| async move {
            timeout(Duration::from_secs(5), async {
                while stats.active_ranges.load(Ordering::SeqCst) != n {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_inflight(n);
        };
        let reads: Vec<_> = (1..=6).map(read).collect();
        wait_for_ranges(2).await;
        gate.add_permits(6);
        for task in reads {
            task.await.unwrap();
        }
        assert_eq!(store.gets.load(Ordering::SeqCst), 6);
        assert_eq!(store.peak_ranges.load(Ordering::SeqCst), 2);
        assert_inflight(0);

        e.evict(&s3, 0, 0, &mut tracker).await.unwrap();
        let task = read(1);
        wait_for_ranges(1).await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_inflight(0);
        assert_eq!(e.rehydrate_limit.available_permits(), 2);

        // Retry the cancelled read and leave the global cold-keyspace gauge clean.
        *store.range_gate.lock().unwrap() = None;
        for i in 1..=6 {
            read(i).await.unwrap();
        }
        assert_inflight(0);
    }

    #[tokio::test]
    async fn cold_mvcc_and_snapshot() {
        let _lock = COLD_TEST.lock().await;
        let (endpoint, store) = mock_s3::start().await;
        let s3 = test_s3(endpoint);
        let dir = tempfile::tempdir().unwrap();
        let e = single_node(dir.path(), Some(s3.clone())).await;
        let key = b"/keyspaces/tidb/1/x";
        let put = |value| RequestOp {
            request_put: Some(PutRequest {
                key: key.into(),
                value: vec![value],
                ..Default::default()
            }),
            ..Default::default()
        };
        let range = |revision| RequestOp {
            request_range: Some(RangeRequest {
                key: key.into(),
                revision,
                serializable: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        e.execute(put(1)).await.unwrap();
        let first = e.execute(range(0)).await.unwrap();
        let original = RangeResponse::decode(first.as_slice())
            .unwrap()
            .kvs
            .remove(0);
        let mut tracker = ColdPacks::default();
        e.evict(&s3, 0, 0, &mut tracker).await.unwrap();
        store.corrupt.store(true, Ordering::SeqCst);
        assert_eq!(e.execute(range(0)).await.unwrap_err().0, 15);
        assert_inflight(0);
        assert!(e.rehydrating.lock().unwrap().is_empty());
        let (a, b) = tokio::join!(e.execute(range(0)), e.execute(range(0)));
        assert_eq!(a.unwrap(), first);
        assert_eq!(b.unwrap(), first);
        assert_eq!(store.gets.load(Ordering::SeqCst), 2);
        e.evict(&s3, 0, 0, &mut tracker).await.unwrap();
        // Replicated entries can reach apply without passing through the local call path.
        let (tx, rx) = oneshot::channel();
        e.send(
            0,
            Input::Call(
                Box::new(Command {
                    op: Some(put(2)),
                    ..Default::default()
                }),
                tx,
            ),
        );
        timeout(Duration::from_secs(5), rx)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        e.evict(&s3, 0, 0, &mut tracker).await.unwrap();
        let history = e.execute(range(original.mod_revision)).await.unwrap();
        assert_eq!(
            RangeResponse::decode(history.as_slice()).unwrap().kvs,
            [original]
        );
        e.evict(&s3, 0, 0, &mut tracker).await.unwrap();
        let cas = RequestOp {
            request_txn: Some(TxnRequest {
                compare: vec![Compare {
                    key: key.into(),
                    version: 2,
                    ..Default::default()
                }],
                success: vec![put(3)],
                failure: vec![],
            }),
            ..Default::default()
        };
        let result = e.execute(cas).await.unwrap();
        assert!(TxnResponse::decode(result.as_slice()).unwrap().succeeded);
        e.evict(&s3, 0, 0, &mut tracker).await.unwrap();
        let delete = RequestOp {
            request_delete_range: Some(DeleteRangeRequest {
                key: key.into(),
                prev_kv: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        let result = e.execute(delete).await.unwrap();
        let deleted = DeleteRangeResponse::decode(result.as_slice()).unwrap();
        assert_eq!(deleted.prev_kvs[0].value, [3]);
        assert_eq!(deleted.prev_kvs[0].version, 3);
        let expected = e.export(0).await.unwrap();
        e.evict(&s3, 0, 0, &mut tracker).await.unwrap();
        let capture = e.states[0].read().unwrap().capture();
        let data = tokio::task::spawn_blocking(move || {
            encode_snapshot(capture, Membership::default(), Some(&s3))
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(metrics::COLD_KEYSPACES.load(Ordering::Relaxed), 1);
        e.states[0]
            .write()
            .unwrap()
            .restore(Image::decode(data.as_slice()).unwrap());
        assert_eq!(metrics::COLD_KEYSPACES.load(Ordering::Relaxed), 0);
        let restored = e.export(0).await.unwrap();
        assert_eq!(
            Image::decode(expected.1).unwrap(),
            Image::decode(restored.1).unwrap()
        );
    }

    async fn single_node(dir: &std::path::Path, s3: Option<S3Client>) -> Arc<Engine> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let mut cfg = node_config(dir, addr);
        cfg.s3 = s3;
        let e = Engine::start(Arc::new(cfg), listener).await;
        timeout(Duration::from_secs(10), async {
            while !e.lease_states[0].is_ready(e.now_ns()) {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        e
    }

    fn keep_alive(id: i64) -> Command {
        Command {
            lookup: Some(LeaseTimeToLiveRequest { id, keys: false }),
            renew: true,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn tick_fences_expiration_until_step_down() {
        let dir = std::env::temp_dir().join(format!("expire-{}", std::process::id()));
        let e = single_node(&dir, None).await;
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
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn bound_renewals_do_not_advance_raft() {
        let dir = std::env::temp_dir().join(format!("renew-{}", std::process::id()));
        let e = single_node(&dir, None).await;
        for id in [7, 8] {
            e.grant(LeaseGrantRequest { id, ttl: 60 }).unwrap();
            e.execute(RequestOp {
                request_put: Some(PutRequest {
                    key: format!("/keyspaces/tidb/1/{id}").into_bytes(),
                    lease: id,
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .unwrap();
        }
        let before = e.lease_states[0].applied.load(Acquire);
        let renew = |id| e.lease(keep_alive(id), false);
        let (a, b) = tokio::join!(renew(7), renew(8));
        let (tx, rx) = oneshot::channel();
        e.send(0, Input::Call(Box::new(keep_alive(7)), tx));
        rx.await.unwrap().unwrap();
        assert_eq!(e.lease_states[0].applied.load(Acquire), before);
        for (id, r) in [(7, a), (8, b)] {
            let ttl = LeaseTimeToLiveResponse::decode(r.unwrap().as_slice()).unwrap();
            assert_eq!((ttl.id, ttl.ttl), (id, 60));
        }
        e.grant(LeaseGrantRequest { id: 9, ttl: 60 }).unwrap();
        renew(9).await.unwrap();
        for id in [7, 9] {
            e.lease(
                Command {
                    revoke: vec![id],
                    ..Default::default()
                },
                false,
            )
            .await
            .unwrap();
            assert_eq!(renew(id).await, Err(missing()));
        }
        fs::remove_dir_all(dir).unwrap();
    }

    async fn snapshot_round(dir: &std::path::Path, restart: bool) {
        let start = Instant::now();
        let e = single_node(dir, None).await;
        if restart {
            assert!(start.elapsed() >= TICK * ELECTION_TICKS as u32);
        }
        let key = b"/keyspaces/tidb/1/test".to_vec();
        if !restart {
            let id = e.grant(LeaseGrantRequest { id: 7, ttl: 60 }).unwrap().id;
            e.claim(id, 0).unwrap();
            assert_eq!(e.claim(id, 0), Err(missing()));
            e.grants
                .lock()
                .unwrap()
                .get_mut(&id)
                .unwrap()
                .claim
                .as_mut()
                .unwrap()
                .claimed_at -= FORWARD_TIMEOUT;
            timeout(Duration::from_secs(1), async {
                while e.local_leases().leases.is_empty() {
                    sleep(Duration::from_millis(10)).await
                }
            })
            .await
            .unwrap();
            let put = RequestOp {
                request_put: Some(PutRequest {
                    key: key.clone(),
                    lease: id,
                    ..Default::default()
                }),
                ..Default::default()
            };
            e.execute(put.clone()).await.unwrap();
            let mut replies = vec![];
            for _ in 0..5000 {
                let (tx, rx) = oneshot::channel();
                e.send(
                    0,
                    Input::Call(
                        Box::new(Command {
                            op: Some(put.clone()),
                            ..Default::default()
                        }),
                        tx,
                    ),
                );
                replies.push(rx);
            }
            for rx in replies {
                rx.await.unwrap().unwrap();
            }
            timeout(Duration::from_secs(10), async {
                while !dir.join("snap/0.snap").exists() {
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            e.execute(put).await.unwrap();
        } else {
            assert_eq!(e.locate(7), Some(0));
            let read = RequestOp {
                request_range: Some(RangeRequest {
                    key,
                    ..Default::default()
                }),
                ..Default::default()
            };
            let data = e.execute(read).await.unwrap();
            assert_eq!(
                RangeResponse::decode(data.as_slice()).unwrap().kvs[0].version,
                5002
            );
            e.lease(
                Command {
                    revoke: vec![7],
                    ..Default::default()
                },
                false,
            )
            .await
            .unwrap();
            assert_eq!(e.locate(7), None);
        }
    }

    #[test]
    fn election_forward_and_restart() {
        let path = std::env::temp_dir().join(format!("multi-{}", std::process::id()));
        let mut peers = std::collections::BTreeMap::new();
        for restart in [false, true] {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(check_cluster(&path, &mut peers, restart));
        }
        fs::remove_dir_all(path).unwrap()
    }

    async fn start_cluster(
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

    #[tokio::test]
    async fn sparse_rebalance_reconciles_interrupted_move() {
        let dir = tempfile::tempdir().unwrap();
        let nodes = start_cluster(dir.path(), &mut Default::default(), 16, 6, 3).await;
        timeout(Duration::from_secs(15), async {
            while nodes.iter().any(|e| {
                e.states[0].read().unwrap().topology.is_none()
                    || (e.is_local_shard(1) && e.leaders[1].load(Ordering::Relaxed) == 0)
            }) {
                sleep(TICK).await;
            }
        })
        .await
        .unwrap();
        let admin = &nodes[5];
        let leader = nodes[0].leaders[1].load(Ordering::Relaxed);
        let follower = leader % 3 + 1;
        let key = b"/keyspaces/tidb/17/value".to_vec();
        admin
            .execute(RequestOp {
                request_put: Some(PutRequest {
                    key: key.clone(),
                    value: vec![42],
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .unwrap();
        let mut topology = admin.states[0].read().unwrap().topology.clone().unwrap();
        topology.version += 1;
        topology.shards[1].voters[follower as usize - 1] = 4;
        admin
            .call(
                0,
                Command {
                    topology: Some(topology),
                    ..Default::default()
                },
                false,
            )
            .await
            .unwrap();
        let source = &nodes[follower as usize - 1];
        timeout(Duration::from_secs(12), async {
            while source.is_local_shard(1) || !nodes[3].memberships.read().unwrap()[1].contains(4) {
                sleep(TICK).await;
            }
        })
        .await
        .unwrap();
        let get = RequestOp {
            request_range: Some(RangeRequest {
                key,
                serializable: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        for e in [source, &nodes[3]] {
            let data = e.execute(get.clone()).await.unwrap();
            assert_eq!(
                RangeResponse::decode(data.as_slice()).unwrap().kvs[0].value,
                [42]
            );
        }
        admin.rebalance(1, leader, 5).await.unwrap();
        assert!(!nodes[leader as usize - 1].is_local_shard(1));
        assert!(nodes[4].is_local_shard(1));
        admin.rebalance(1, 5, follower).await.unwrap();
        assert!(source.is_local_shard(1));
    }

    #[tokio::test]
    async fn sparse_cluster_routes_all_shards() {
        let dir = tempfile::tempdir().unwrap();
        let nodes = start_cluster(dir.path(), &mut Default::default(), 16, 6, 3).await;
        let first = &nodes[0];
        timeout(Duration::from_secs(15), async {
            while nodes.iter().any(|e| {
                e.states[0].read().unwrap().topology.is_none()
                    || e.peers
                        .read()
                        .unwrap()
                        .values()
                        .any(|p| !*p.connected.borrow())
                    || (0..16)
                        .any(|i| e.is_local_shard(i) && e.leaders[i].load(Ordering::Relaxed) == 0)
            }) {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let mut rows = vec![];
        for i in 0..16 {
            let voters: Vec<u64> = if i == 0 {
                (1..=6).collect()
            } else {
                (0..3).map(|j| ((i - 1 + j) % 6 + 1) as u64).collect()
            };
            for node in &nodes {
                assert_eq!(node.is_local_shard(i), voters.contains(&node.cfg.id));
                assert_eq!(node.shard_voters(i), voters);
            }
            let key = (0..)
                .map(|n| format!("/keyspaces/tidb/{n}/key").into_bytes())
                .find(|k| shard_for_key(k, 16) == i)
                .unwrap();
            let id = first
                .grant(LeaseGrantRequest { id: 0, ttl: 60 })
                .unwrap()
                .id;
            let put = |value| RequestOp {
                request_put: Some(PutRequest {
                    key: key.clone(),
                    value: vec![value],
                    lease: id,
                    ..Default::default()
                }),
                ..Default::default()
            };
            first.execute(put(1)).await.unwrap();
            let leader = first.leaders[i].load(Ordering::Relaxed);
            assert!(voters.contains(&leader));
            assert_eq!(
                nodes[leader as usize - 1].leaders[i].load(Ordering::Relaxed),
                leader
            );
            rows.push(format!(
                r#"{{"shard":{i},"voters":{voters:?},"leader":{leader}}}"#
            ));
            let cas = RequestOp {
                request_txn: Some(TxnRequest {
                    compare: vec![Compare {
                        key: key.clone(),
                        version: 1,
                        ..Default::default()
                    }],
                    success: vec![put(2)],
                    ..Default::default()
                }),
                ..Default::default()
            };
            let data = first.execute(cas).await.unwrap();
            assert!(TxnResponse::decode(data.as_slice()).unwrap().succeeded);
            let get = |serializable| RequestOp {
                request_range: Some(RangeRequest {
                    key: key.clone(),
                    serializable,
                    ..Default::default()
                }),
                ..Default::default()
            };
            for node in [first, &nodes[5]] {
                let data = node.execute(get(false)).await.unwrap();
                assert_eq!(
                    RangeResponse::decode(data.as_slice()).unwrap().kvs[0].value,
                    [2]
                );
            }
            if !first.is_local_shard(i) {
                let data = first.execute(get(true)).await.unwrap();
                assert_eq!(
                    RangeResponse::decode(data.as_slice()).unwrap().kvs[0].value,
                    [2]
                );
            }
            if i == 2 {
                sleep(FORWARD_TIMEOUT + TICK * 2).await;
                let mut lookup = keep_alive(id);
                lookup.lookup.as_mut().unwrap().keys = true;
                let data = first.lease(lookup, false).await.unwrap();
                assert_eq!(
                    LeaseTimeToLiveResponse::decode(data.as_slice())
                        .unwrap()
                        .keys,
                    std::slice::from_ref(&key)
                );
                first.grants.lock().unwrap().remove(&id);
            }
            first.lease(keep_alive(id), false).await.unwrap();
            let data = first.list().await.unwrap();
            assert!(LeaseLeasesResponse::decode(data.as_slice())
                .unwrap()
                .leases
                .iter()
                .any(|l| l.id == id));
            first
                .execute(RequestOp {
                    request_delete_range: Some(DeleteRangeRequest {
                        key: key.clone(),
                        ..Default::default()
                    }),
                    ..Default::default()
                })
                .await
                .unwrap();
            first
                .lease(
                    Command {
                        revoke: vec![id],
                        ..Default::default()
                    },
                    false,
                )
                .await
                .unwrap();
            let data = first.execute(get(false)).await.unwrap();
            assert!(RangeResponse::decode(data.as_slice())
                .unwrap()
                .kvs
                .is_empty());
        }
        let (mut client, server) = tokio::io::duplex(4096);
        client
            .write_all(b"GET /admin/topology HTTP/1.1\r\n\r\n")
            .await
            .unwrap();
        let mut stream: Socket = Box::new(server);
        crate::admin(first, &mut stream).await.unwrap();
        let mut response = String::new();
        client.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 200 OK"));
        assert_eq!(
            response.split_once("\r\n\r\n").unwrap().1,
            format!(r#"{{"version":1,"shards":[{}]}}"#, rows.join(","))
        );
    }

    #[tokio::test]
    async fn reconciles_interrupted_membership_change() {
        let dir = tempfile::tempdir().unwrap();
        let nodes = start_cluster(dir.path(), &mut Default::default(), 3, 3, 0).await;
        timeout(Duration::from_secs(15), async {
            let leader = loop {
                if let Some(node) = nodes
                    .iter()
                    .find(|e| e.lease_states[0].is_ready(e.now_ns()))
                {
                    break node;
                }
                sleep(TICK).await;
            };
            let guard = leader.changes.lock().await;
            let mut members = leader.memberships.read().unwrap()[0].members.clone();
            let removed = members.iter().find(|p| p.id != leader.cfg.id).unwrap().id;
            members.retain(|p| p.id != removed);
            let intent = ReconfigIntent {
                version: 1,
                members,
            };
            let change = intent.pending_change(&leader.memberships.read().unwrap()[0]);
            leader
                .call(
                    0,
                    Command {
                        intent: Some(intent),
                        ..Default::default()
                    },
                    true,
                )
                .await
                .unwrap();
            leader
                .call(
                    0,
                    Command {
                        change,
                        ..Default::default()
                    },
                    true,
                )
                .await
                .unwrap();
            assert!(leader.memberships.read().unwrap()[1].contains(removed));
            drop(guard);
            while nodes.iter().filter(|e| e.cfg.id != removed).any(|e| {
                e.memberships
                    .read()
                    .unwrap()
                    .iter()
                    .any(|m| m.contains(removed))
            }) {
                sleep(TICK).await;
            }
        })
        .await
        .unwrap();
    }

    async fn check_cluster(
        path: &std::path::Path,
        peers: &mut std::collections::BTreeMap<u64, String>,
        restart: bool,
    ) {
        let engines = start_cluster(path, peers, 1, 3, 0).await;
        let key = b"test".to_vec();
        let read = Command {
            op: Some(RequestOp {
                request_range: Some(RangeRequest {
                    key: key.clone(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let leader = timeout(Duration::from_secs(10), async {
            loop {
                for (i, e) in engines.iter().enumerate() {
                    if e.call(0, read.clone(), true).await.is_ok() {
                        return i;
                    }
                }
                sleep(Duration::from_millis(25)).await
            }
        })
        .await
        .unwrap();
        let follower = &engines[(leader + 1) % 3];
        timeout(Duration::from_secs(5), async {
            while !engines[leader].lease_states[0].is_ready(engines[leader].now_ns()) {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(!follower.lease_states[0].is_ready(follower.now_ns()));
        if !restart {
            let peer_id = engines[leader].cfg.id;
            let queue = follower.peers.read().unwrap()[&peer_id].rpc_tx.clone();
            let permits = timeout(FORWARD_TIMEOUT, queue.reserve_many(queue.max_capacity()))
                .await
                .unwrap()
                .unwrap();
            check_range_routing(follower).await;
            let request = follower.remote(peer_id, 5, 0, vec![]);
            tokio::pin!(request);
            tokio::select! {
                biased;
                result = &mut request => panic!("forward returned while queue was full: {result:?}"),
                _ = std::future::ready(()) => {}
            }
            drop(permits);
            request.await.unwrap();

            let write = RequestOp {
                request_put: Some(PutRequest {
                    key,
                    value: b"persist".to_vec(),
                    ..Default::default()
                }),
                ..Default::default()
            };
            follower.execute(write).await.unwrap();
        }
        let data = follower.call(0, read, false).await.unwrap();
        let r = RangeResponse::decode(data.as_slice()).unwrap();
        assert_eq!(r.kvs[0].value, b"persist");
        assert_eq!(r.header.unwrap().revision, 2);

        if restart {
            // Hold every queue slot so the request cannot finish before the
            // disconnect. Node 1 dials node 3, so removing it prevents redial.
            let queue = engines[2].peers.read().unwrap()[&1].rpc_tx.clone();
            let permits = timeout(FORWARD_TIMEOUT, queue.reserve_many(queue.max_capacity()))
                .await
                .unwrap()
                .unwrap();
            let call = engines[2].remote(1, 5, 0, vec![]);
            tokio::pin!(call);
            tokio::select! {
                biased;
                result = &mut call => panic!("unexpected early reply: {result:?}"),
                _ = std::future::ready(()) => {}
            }
            engines[0].peers.write().unwrap().remove(&3);
            let err = timeout(Duration::from_secs(1), call)
                .await
                .expect("queued forward did not wake on disconnect")
                .unwrap_err();
            assert_eq!(err, unavailable());
            drop(permits);
            let retry = engines[2].remote(1, 5, 0, vec![]);
            assert_eq!(
                timeout(Duration::from_secs(1), retry).await.unwrap(),
                Err(unavailable())
            );
        }
    }
}
