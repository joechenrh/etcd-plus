use crate::pb::*;
use bytes::{Bytes, BytesMut};
use prost::Message;
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    sync::{
        atomic::{AtomicBool, AtomicI64, Ordering},
        Arc, OnceLock,
    },
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::{mpsc, Notify};
pub const ROOT: &[u8] = b"/keyspaces/tidb/";
pub fn split(k: &[u8]) -> Option<(&str, &[u8])> {
    let rest = k.strip_prefix(ROOT)?;
    let i = rest.iter().position(|b| *b == b'/')?;
    (i > 0).then_some((std::str::from_utf8(&rest[..i]).ok()?, &rest[i + 1..]))
}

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
    if end.is_empty() || (end != [0] && end <= ROOT) || k >= b"/keyspaces/tidb0".as_slice() {
        return false;
    }
    let Some((ks, _)) = split(k) else { return true };
    !end.strip_prefix(&k[..ROOT.len() + ks.len()])
        .is_some_and(|s| s.starts_with(b"/") || s == b"0")
}

pub mod status {
    pub const CANCELED: u8 = 1;
    pub const INVALID_ARGUMENT: u8 = 3;
    pub const NOT_FOUND: u8 = 5;
    pub const ALREADY_EXISTS: u8 = 6;
    pub const RESOURCE_EXHAUSTED: u8 = 8;
    pub const FAILED_PRECONDITION: u8 = 9;
    pub const OUT_OF_RANGE: u8 = 11;
    pub const UNIMPLEMENTED: u8 = 12;
    pub const UNAVAILABLE: u8 = 14;
    pub const DATA_LOSS: u8 = 15;
}

pub type Error = (u8, String);
pub type Reply = Result<Vec<u8>, Error>;
pub fn invalid(s: &str) -> Error {
    (status::INVALID_ARGUMENT, format!("etcdserver: {s}"))
}

pub fn missing() -> Error {
    (
        status::NOT_FOUND,
        "etcdserver: requested lease not found".into(),
    )
}

fn compacted() -> Error {
    (
        status::OUT_OF_RANGE,
        "etcdserver: mvcc: required revision has been compacted".into(),
    )
}

fn future() -> Error {
    (
        status::OUT_OF_RANGE,
        "etcdserver: mvcc: required revision is a future revision".into(),
    )
}

pub fn header(revision: i64) -> Option<ResponseHeader> {
    Some(ResponseHeader {
        revision,
        ..Default::default()
    })
}

pub fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

pub struct Lease {
    pub ttl: i64,
    deadline: AtomicI64,
    expiring: AtomicBool,
    keys: HashSet<Vec<u8>>,
}

impl Clone for Lease {
    fn clone(&self) -> Self {
        Self {
            ttl: self.ttl,
            deadline: AtomicI64::new(self.deadline_ms()),
            expiring: AtomicBool::new(self.is_expiring()),
            keys: self.keys.clone(),
        }
    }
}

impl Lease {
    pub fn new(ttl: i64) -> Self {
        Self {
            ttl,
            expiring: AtomicBool::new(false),
            keys: HashSet::new(),
            deadline: AtomicI64::new(now() + ttl * 1000),
        }
    }

    pub fn is_expiring(&self) -> bool {
        self.expiring.load(Ordering::Acquire)
    }

    pub fn mark_expiring(&self) {
        self.expiring.store(true, Ordering::Release);
    }

    pub fn clear_expiring(&self) {
        self.expiring.store(false, Ordering::Release);
    }

    fn try_renew(&self) -> bool {
        if self.is_expiring() {
            return false;
        }
        self.extend_deadline();
        true
    }

    pub fn extend_deadline(&self) {
        self.deadline
            .fetch_max(now() + self.ttl * 1000, Ordering::Relaxed);
    }

    pub fn deadline_ms(&self) -> i64 {
        self.deadline.load(Ordering::Relaxed)
    }

    pub fn remaining(&self) -> i64 {
        (self.deadline_ms() - now() + 999).max(0) / 1000
    }
}

#[derive(Clone, PartialEq, Message)]
pub struct ShardPlacement {
    #[prost(uint32, tag = "1")]
    pub shard: u32,
    #[prost(uint64, repeated, tag = "2")]
    pub voters: Vec<u64>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Topology {
    #[prost(uint64, tag = "1")]
    pub version: u64,
    #[prost(message, repeated, tag = "2")]
    pub shards: Vec<ShardPlacement>,
}

impl Topology {
    fn voters_in(&self, intent: &ReconfigIntent) -> bool {
        self.shards
            .iter()
            .skip(1)
            .flat_map(|s| &s.voters)
            .all(|v| intent.members.iter().any(|m| m.id == *v))
    }
}

const TOPOLOGY_KEY: &str = "/_etcd_plus/topology";
const INTENT_KEY: &str = "/_etcd_plus/membership/intent";

#[derive(Clone, PartialEq, Message)]
pub struct ReconfigIntent {
    #[prost(uint64, tag = "1")]
    pub version: u64,
    #[prost(message, repeated, tag = "2")]
    pub members: Vec<PeerInfo>,
}

#[derive(Clone, Message)]
pub struct Command {
    #[prost(message, optional, tag = "1")]
    pub op: Option<RequestOp>,
    #[prost(int64, tag = "2")]
    pub compact: i64,
    #[prost(message, repeated, tag = "3")]
    pub grants: Vec<LeaseGrantRequest>,
    #[prost(int64, repeated, tag = "4")]
    pub revoke: Vec<i64>,
    #[prost(message, optional, tag = "5")]
    pub lookup: Option<LeaseTimeToLiveRequest>,
    #[prost(bool, tag = "6")]
    pub renew: bool,
    #[prost(bool, tag = "7")]
    pub export: bool,
    #[prost(message, optional, tag = "8")]
    pub change: Option<raft::eraftpb::ConfChange>,
    #[prost(message, optional, tag = "11")]
    pub intent: Option<ReconfigIntent>,
    #[prost(message, optional, tag = "12")]
    pub topology: Option<Topology>,
    #[prost(message, optional, tag = "13")]
    pub placement: Option<ShardPlacement>,
}

impl TxnRequest {
    pub(crate) fn attached_leases(&self, response: &TxnResponse, leases: &mut HashSet<i64>) {
        let ops = if response.succeeded {
            &self.success
        } else {
            &self.failure
        };
        for (op, reply) in ops.iter().zip(&response.responses) {
            if let (Some(put), Some(_)) = (&op.request_put, &reply.response_put) {
                if put.lease != 0 && !put.ignore_lease {
                    leases.insert(put.lease);
                }
            } else if let (Some(txn), Some(nested)) = (&op.request_txn, &reply.response_txn) {
                txn.attached_leases(nested, leases);
            }
        }
    }
}

impl RequestOp {
    pub fn visit<'a>(&'a self, f: &mut impl FnMut(&'a [u8], &[u8], Option<i64>)) {
        if let Some(r) = &self.request_range {
            f(&r.key, &r.range_end, None)
        } else if let Some(p) = &self.request_put {
            f(&p.key, &[], Some(if p.ignore_lease { 0 } else { p.lease }))
        } else if let Some(d) = &self.request_delete_range {
            f(&d.key, &d.range_end, Some(0))
        } else if let Some(t) = &self.request_txn {
            for c in &t.compare {
                f(&c.key, &c.range_end, None)
            }
            for op in t.success.iter().chain(&t.failure) {
                op.visit(f)
            }
        }
    }

    pub fn read_only(&self) -> bool {
        if self.request_range.is_some() {
            true
        } else if self.request_put.is_some() || self.request_delete_range.is_some() {
            false
        } else if let Some(t) = &self.request_txn {
            t.success.iter().chain(&t.failure).all(Self::read_only)
        } else {
            false
        }
    }
}

#[derive(Clone, PartialEq, Message)]
pub struct Image {
    #[prost(int64, tag = "1")]
    rev: i64,
    #[prost(int64, tag = "2")]
    floor: i64,
    #[prost(message, repeated, tag = "3")]
    events: Vec<Event>,
    #[prost(message, repeated, tag = "4")]
    leases: Vec<LeaseGrantRequest>,
    #[prost(map = "string,int64", tag = "5")]
    floors: HashMap<String, i64>,
    #[prost(message, optional, tag = "6")]
    pub membership: Option<Membership>,
    #[prost(map = "string,bytes", tag = "8")]
    internal: HashMap<String, Vec<u8>>,
}

impl Image {
    pub(crate) fn topology(&self) -> Result<Option<Topology>, prost::DecodeError> {
        self.internal
            .get(TOPOLOGY_KEY)
            .map(|data| Topology::decode(data.as_slice()))
            .transpose()
    }
}

#[derive(Default, Clone)]
struct History {
    suffix: Vec<u8>,
    versions: VecDeque<Version>,
}

#[derive(Clone)]
struct Version {
    order: usize,
    event: Arc<Event>,
}

impl std::ops::Deref for Version {
    type Target = Event;
    fn deref(&self) -> &Event {
        &self.event
    }
}

impl History {
    fn get(&self, r: i64) -> Option<&KeyValue> {
        let n = self
            .versions
            .partition_point(|e| e.kv.as_ref().unwrap().mod_revision <= r);
        self.versions
            .get(n.checked_sub(1)?)
            .filter(|e| e.kind == 0)?
            .kv
            .as_ref()
    }

    fn is_reclaimable_tombstone(&self, floor: i64) -> bool {
        self.versions.len() == 1
            && self.versions[0].kind == 1
            && self.versions[0].kv.as_ref().unwrap().mod_revision < floor
    }

    fn prune(&mut self, r: i64) {
        // Keep one predecessor for reads and watch replay at the boundary.
        while self
            .versions
            .get(1)
            .is_some_and(|v| v.kv.as_ref().unwrap().mod_revision < r)
        {
            self.versions.pop_front();
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColdStub {
    pub object_key: Arc<str>,
    pub offset: u64,
    pub len: u32,
    pub crc32: u32,
}

#[derive(Clone, Message)]
struct ColdBucket {
    #[prost(int64, tag = "1")]
    floor: i64,
    #[prost(message, repeated, tag = "2")]
    events: Vec<Event>,
    #[prost(uint64, repeated, tag = "3")]
    orders: Vec<u64>,
    #[prost(int64, repeated, tag = "4")]
    revisions: Vec<i64>,
}

impl ColdBucket {
    fn decode_for(ks: &str, bytes: &[u8]) -> Result<Self, Error> {
        let data = Self::decode(bytes).map_err(|e| (status::DATA_LOSS, e.to_string()))?;
        if data.orders.len() != data.events.len()
            || data
                .events
                .iter()
                .any(|e| e.kv.as_ref().and_then(|kv| split(&kv.key)).map(|x| x.0) != Some(ks))
        {
            return Err((status::DATA_LOSS, "invalid cold bucket".into()));
        }
        Ok(data)
    }
}

#[derive(Clone)]
enum BucketState {
    Hot(Vec<History>),
    Cold(ColdStub),
}

struct KsBucket {
    leased_keys: usize,
    floor: i64,
    last_access: AtomicI64,
    version: u64,
    state: BucketState,
    revisions: VecDeque<i64>,
}

impl Default for KsBucket {
    fn default() -> Self {
        Self {
            leased_keys: 0,
            floor: 0,
            last_access: AtomicI64::new(now()),
            version: 0,
            state: BucketState::Hot(vec![]),
            revisions: VecDeque::new(),
        }
    }
}

impl Clone for KsBucket {
    fn clone(&self) -> Self {
        Self {
            floor: self.floor,
            leased_keys: self.leased_keys,
            last_access: AtomicI64::new(self.last_access.load(Ordering::Relaxed)),
            version: self.version,
            state: self.state.clone(),
            revisions: self.revisions.clone(),
        }
    }
}

impl KsBucket {
    fn recount_leased_keys(&mut self, rev: i64) {
        self.leased_keys = self
            .hot()
            .iter()
            .filter_map(|h| h.get(rev))
            .filter(|kv| kv.lease != 0)
            .count();
    }

    fn hot(&self) -> &[History] {
        match &self.state {
            BucketState::Hot(keys) => keys,
            BucketState::Cold(_) => &[],
        }
    }

    fn touch(&self) {
        self.last_access.store(now(), Ordering::Relaxed);
    }

    fn mutate(&mut self) -> &mut Vec<History> {
        self.version += 1;
        let BucketState::Hot(keys) = &mut self.state else {
            unreachable!("cold mutation")
        };
        keys
    }

    fn prune(&mut self, floor: i64) {
        self.mutate().retain_mut(|h| {
            h.prune(floor);
            !h.is_reclaimable_tombstone(floor)
        });
    }

    fn idle(&self, time: i64, idle_ms: i64) -> bool {
        time - self.last_access.load(Ordering::Relaxed) >= idle_ms
    }
}

type Buckets = Arc<HashMap<Arc<str>, Arc<KsBucket>>>;
type Leases = Arc<HashMap<i64, Lease>>;

fn matches(k: &[u8], start: &[u8], end: &[u8]) -> bool {
    if end.is_empty() {
        k == start
    } else {
        k >= start && (end == [0] || k < end)
    }
}

#[derive(Clone)]
pub struct Sink {
    tx: mpsc::Sender<Delivery>,
    pub overflow: Arc<Notify>,
}

struct WatchEvents {
    events: Vec<Arc<Event>>,
    prev_kv: bool,
    encoded: OnceLock<Bytes>,
}

impl WatchEvents {
    fn encoded(&self) -> &Bytes {
        self.encoded.get_or_init(|| {
            // A WatchResponse containing only field 11 can follow any watch's header and ID.
            let mut buf = BytesMut::new();
            for event in &self.events {
                if self.prev_kv || event.prev_kv.is_none() {
                    prost::encoding::message::encode(11, event.as_ref(), &mut buf);
                } else {
                    let current = Event {
                        kind: event.kind,
                        kv: event.kv.clone(),
                        prev_kv: None,
                    };
                    prost::encoding::message::encode(11, &current, &mut buf);
                }
            }
            buf.freeze()
        })
    }
}

pub struct Delivery {
    response: WatchResponse,
    events: Option<Arc<WatchEvents>>,
}

impl Delivery {
    pub fn encode_into(&self, buf: &mut BytesMut) {
        match &self.events {
            Some(events) => append_frame_with_fields(buf, &self.response, events.encoded()),
            None => append_frame(buf, &self.response),
        }
    }
}

impl Sink {
    pub fn channel() -> (Self, mpsc::Receiver<Delivery>) {
        let (tx, rx) = mpsc::channel(1024);
        (
            Self {
                tx,
                overflow: Arc::default(),
            },
            rx,
        )
    }

    pub fn send(&self, response: WatchResponse) {
        self.deliver(Delivery {
            response,
            events: None,
        });
    }

    fn deliver(&self, d: Delivery) -> bool {
        match self.tx.try_send(d) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.overflow.notify_one();
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => false,
        }
    }
}

pub struct Dispatch(Sink, Delivery);
impl Dispatch {
    pub fn send(self) {
        self.0.deliver(self.1);
    }
}

struct Watch {
    req: WatchCreateRequest,
    tx: Sink,
}

#[derive(Default)]
struct WatchHub {
    prefixes: HashMap<Vec<u8>, Vec<Watch>>,
    lengths: std::collections::BTreeSet<usize>,
}

fn index(req: &WatchCreateRequest) -> Vec<u8> {
    let mut p = req.key.clone();
    if !req.range_end.is_empty() {
        while p.last() == Some(&255) {
            p.pop();
        }
        if let Some(x) = p.last_mut() {
            *x += 1
        }
        if p != req.range_end {
            return vec![];
        }
    }
    req.key.clone()
}

impl Watch {
    fn matching_events(&self, events: &[Arc<Event>]) -> Option<Arc<WatchEvents>> {
        let events: Vec<_> = events
            .iter()
            .filter(|e| {
                !self.req.filters.contains(&e.kind)
                    && matches(
                        &e.kv.as_ref().unwrap().key,
                        &self.req.key,
                        &self.req.range_end,
                    )
            })
            .cloned()
            .collect();
        (!events.is_empty()).then(|| {
            Arc::new(WatchEvents {
                events,
                prev_kv: self.req.prev_kv,
                encoded: OnceLock::new(),
            })
        })
    }

    fn delivery(&self, revision: i64, events: Arc<WatchEvents>) -> Delivery {
        Delivery {
            response: WatchResponse {
                watch_id: self.req.watch_id,
                header: header(revision),
                ..Default::default()
            },
            events: Some(events),
        }
    }
}

#[derive(Default)]
pub struct Shard {
    pub rev: i64,
    floor: i64,
    retain: usize,
    buckets: Buckets,
    version_base: u64,
    pub eviction_guard: Arc<()>,
    other: Arc<BTreeMap<Vec<u8>, History>>,
    pub leases: Leases,
    pub topology: Option<Topology>,
    pub intent: Option<Arc<ReconfigIntent>>,
    hub: WatchHub,
    changes: Vec<Arc<Event>>,
}

impl Shard {
    pub fn new(retain: usize) -> Self {
        Self {
            rev: 1,
            retain,
            ..Default::default()
        }
    }

    fn bucket_mut(&mut self, ks: &str) -> &mut KsBucket {
        let base = self.version_base;
        Arc::make_mut(
            Arc::make_mut(&mut self.buckets)
                .entry(ks.into())
                .or_insert_with(|| {
                    Arc::new(KsBucket {
                        version: base,
                        ..Default::default()
                    })
                }),
        )
    }

    fn visit_range(&self, k: &[u8], end: &[u8], mut visit: impl FnMut(&Arc<str>, &KsBucket)) {
        if !spans_multiple_shards(k, end) {
            if let Some((ks, _)) = split(k) {
                if let Some((id, b)) = self.buckets.get_key_value(ks) {
                    visit(id, b)
                }
            }
            return;
        }
        for (ks, b) in self.buckets.iter() {
            let mut prefix = [ROOT, ks.as_bytes(), b"/"].concat();
            if end != [0] && prefix.as_slice() >= end {
                continue;
            }
            *prefix.last_mut().unwrap() = b'0';
            if prefix.as_slice() > k {
                visit(ks, b)
            }
        }
    }

    fn targets(
        &self,
        visit: impl FnOnce(&mut dyn FnMut(&Arc<str>, &KsBucket)),
    ) -> Vec<(Arc<str>, ColdStub)> {
        let mut targets = HashMap::new();
        visit(&mut |ks, b| {
            if let BucketState::Cold(stub) = &b.state {
                targets.insert(ks.clone(), stub.clone());
            }
        });
        targets.into_iter().collect()
    }

    pub fn cold_targets_for_command(&self, c: &Command) -> Vec<(Arc<str>, ColdStub)> {
        self.targets(|visit| {
            if c.export || c.compact != 0 {
                for (ks, b) in self.buckets.iter() {
                    visit(ks, b)
                }
                return;
            }
            if let Some(op) = &c.op {
                op.visit(&mut |k, end, _| self.visit_range(k, end, &mut *visit))
            }
            for id in &c.revoke {
                if let Some(l) = self.leases.get(id) {
                    for k in &l.keys {
                        self.visit_range(k, &[], &mut *visit)
                    }
                }
            }
        })
    }

    pub fn cold_targets_for_watch(&self, req: &WatchCreateRequest) -> Vec<(Arc<str>, ColdStub)> {
        self.targets(|visit| {
            if req.start_revision > 0 {
                self.visit_range(&req.key, &req.range_end, visit)
            }
        })
    }

    pub fn collect_evictable(
        &self,
        idle_ms: i64,
        max_buckets: usize,
        max_bytes: usize,
    ) -> Vec<(Arc<str>, u64, Vec<u8>)> {
        if Arc::strong_count(&self.eviction_guard) > 1 {
            return vec![];
        }
        let time = now();
        let mut left = max_bytes;
        let mut out = vec![];
        for (ks, b) in self.buckets.iter() {
            if out.len() == max_buckets {
                break;
            }
            let BucketState::Hot(keys) = &b.state else {
                continue;
            };
            if !b.idle(time, idle_ms) || b.leased_keys != 0 {
                continue;
            }
            if keys
                .iter()
                .flat_map(|h| &h.versions)
                .map(|v| v.encoded_len())
                .sum::<usize>()
                > left
            {
                continue;
            }
            let mut data = ColdBucket {
                floor: b.floor,
                revisions: b.revisions.iter().copied().collect(),
                ..Default::default()
            };
            for v in keys.iter().flat_map(|h| &h.versions) {
                data.events.push((*v.event).clone());
                data.orders.push(v.order as u64);
            }
            if data.encoded_len() > left {
                continue;
            }
            let bytes = data.encode_to_vec();
            left -= bytes.len();
            out.push((ks.clone(), b.version, bytes))
        }
        out
    }

    pub fn commit_evictions(
        &mut self,
        evicted: Vec<(Arc<str>, u64, ColdStub)>,
        idle_ms: i64,
    ) -> usize {
        if Arc::strong_count(&self.eviction_guard) > 1 {
            return 0;
        }
        let time = now();
        let mut count = 0;
        for (ks, version, stub) in evicted {
            let Some(b) = Arc::make_mut(&mut self.buckets).get_mut(&ks) else {
                continue;
            };
            if matches!(b.state, BucketState::Hot(_))
                && b.version == version
                && b.idle(time, idle_ms)
                && b.leased_keys == 0
            {
                let b = Arc::make_mut(b);
                b.state = BucketState::Cold(stub);
                b.revisions = VecDeque::new();
                count += 1;
            }
        }
        count
    }

    pub fn cold_stubs(&self) -> Vec<(Arc<str>, ColdStub)> {
        self.buckets
            .iter()
            .filter_map(|(ks, b)| match &b.state {
                BucketState::Cold(stub) => Some((ks.clone(), stub.clone())),
                BucketState::Hot(_) => None,
            })
            .collect()
    }

    pub fn rewrite_cold_stubs(
        &mut self,
        replacements: Vec<(Arc<str>, ColdStub, ColdStub)>,
    ) -> usize {
        let mut count = 0;
        for (ks, old, new) in replacements {
            if self.is_cold(&ks, &old) {
                let b = Arc::make_mut(&mut self.buckets).get_mut(&ks).unwrap();
                Arc::make_mut(b).state = BucketState::Cold(new);
                count += 1;
            }
        }
        count
    }

    pub fn is_cold(&self, ks: &str, stub: &ColdStub) -> bool {
        matches!(self.buckets.get(ks).map(|b| &b.state), Some(BucketState::Cold(cur)) if cur == stub)
    }

    pub fn install_rehydrated(
        &mut self,
        ks: &str,
        stub: &ColdStub,
        bytes: &[u8],
    ) -> Result<bool, Error> {
        if !self.is_cold(ks, stub) {
            return Ok(false);
        }
        let data = ColdBucket::decode_for(ks, bytes)?;
        let mut keys = Vec::<History>::new();
        for (mut event, order) in data.events.into_iter().zip(data.orders) {
            event.prev_kv = None;
            let suffix = split(&event.kv.as_ref().unwrap().key).unwrap().1;
            if keys.last().is_none_or(|h| h.suffix != suffix) {
                keys.push(History {
                    suffix: suffix.into(),
                    versions: VecDeque::new(),
                })
            }
            keys.last_mut().unwrap().versions.push_back(Version {
                order: order as usize,
                event: Arc::new(event),
            });
        }
        let rev = self.rev;
        let b = self.bucket_mut(ks);
        b.floor = data.floor;
        b.revisions = data.revisions.into();
        b.state = BucketState::Hot(keys);
        b.recount_leased_keys(rev);
        b.touch();
        Ok(true)
    }

    fn history(&mut self, k: &[u8]) -> &mut History {
        if let Some((ks, s)) = split(k) {
            let b = self.bucket_mut(ks);
            b.touch();
            let v = b.mutate();
            let i = v
                .binary_search_by(|h| h.suffix.as_slice().cmp(s))
                .unwrap_or_else(|i| {
                    v.insert(
                        i,
                        History {
                            suffix: s.into(),
                            ..Default::default()
                        },
                    );
                    i
                });
            &mut v[i]
        } else {
            Arc::make_mut(&mut self.other).entry(k.into()).or_default()
        }
    }

    fn all(&self) -> impl Iterator<Item = &History> {
        self.other
            .values()
            .chain(self.buckets.values().flat_map(|b| b.hot()))
    }

    fn scoped_histories<'a>(
        &'a self,
        key: &'a [u8],
        end: &'a [u8],
    ) -> Option<impl Iterator<Item = &'a History>> {
        let (keys, suffix) =
            if let Some((ks, suffix)) = split(key).filter(|_| !spans_multiple_shards(key, end)) {
                let keys = self.buckets.get(ks).map_or(&[][..], |b| {
                    b.touch();
                    b.hot()
                });
                let start = keys.partition_point(|h| h.suffix.as_slice() < suffix);
                (&keys[start..], suffix)
            } else if end.is_empty() {
                let h = self.other.get(key);
                (h.map_or(&[][..], std::slice::from_ref), &[][..])
            } else {
                return None;
            };
        Some(keys.iter().take_while(move |h| {
            if end.is_empty() {
                h.suffix == suffix
            } else {
                h.versions
                    .front()
                    .is_none_or(|e| matches(&e.kv.as_ref().unwrap().key, key, end))
            }
        }))
    }

    fn select(&self, k: &[u8], end: &[u8], r: i64) -> Vec<KeyValue> {
        if let Some(histories) = self.scoped_histories(k, end) {
            return histories.filter_map(|h| h.get(r).cloned()).collect();
        }
        let mut v: Vec<_> = self
            .all()
            .filter_map(|h| h.get(r))
            .filter(|x| matches(&x.key, k, end))
            .cloned()
            .collect();
        v.sort_by(|a, b| a.key.cmp(&b.key));
        v
    }

    fn floor(&self, k: &[u8]) -> i64 {
        split(k)
            .and_then(|(id, _)| self.buckets.get(id))
            .map_or(self.floor, |b| b.floor.max(self.floor))
    }

    fn range_floor(&self, k: &[u8], end: &[u8]) -> i64 {
        let mut floor = self.floor;
        self.visit_range(k, end, |_, b| floor = floor.max(b.floor));
        floor
    }

    fn validate_revision(&self, q: &RangeRequest) -> Result<(), Error> {
        if q.revision > self.rev {
            return Err(future());
        }
        if q.revision > 0 && q.revision < self.floor(&q.key) {
            return Err(compacted());
        }
        Ok(())
    }
    fn range(&self, q: &RangeRequest) -> Result<RangeResponse, Error> {
        self.validate_revision(q)?;
        let mut kvs = self.select(
            &q.key,
            &q.range_end,
            if q.revision > 0 { q.revision } else { i64::MAX },
        );
        let count = kvs.len() as i64;
        kvs.retain(|x| {
            x.mod_revision >= q.min_mod_revision
                && (q.max_mod_revision == 0 || x.mod_revision <= q.max_mod_revision)
                && x.create_revision >= q.min_create_revision
                && (q.max_create_revision == 0 || x.create_revision <= q.max_create_revision)
        });
        let more = !q.count_only && q.limit > 0 && q.limit < (kvs.len() as i64);
        if q.count_only {
            kvs.clear()
        } else {
            if q.sort_order != 0 || q.sort_target != 0 {
                kvs.sort_by(|a, b| {
                    let o = match q.sort_target {
                        1 => a.version.cmp(&b.version),
                        2 => a.create_revision.cmp(&b.create_revision),
                        3 => a.mod_revision.cmp(&b.mod_revision),
                        4 => a.value.cmp(&b.value),
                        _ => a.key.cmp(&b.key),
                    };
                    if q.sort_order == 2 {
                        o.reverse()
                    } else {
                        o
                    }
                })
            }
            if more {
                kvs.truncate(q.limit as usize)
            }
            if q.keys_only {
                for x in &mut kvs {
                    x.value.clear()
                }
            }
        }
        Ok(RangeResponse {
            header: header(self.rev + i64::from(!self.changes.is_empty())),
            kvs,
            count,
            more,
        })
    }

    fn compare(&self, c: &Compare) -> bool {
        let mut v = self.select(&c.key, &c.range_end, i64::MAX);
        if v.is_empty() {
            if c.target == 3 {
                return false;
            }
            v.push(KeyValue::default())
        }
        v.iter().all(|x| {
            let o = match c.target {
                0 => x.version.cmp(&c.version),
                1 => x.create_revision.cmp(&c.create_revision),
                2 => x.mod_revision.cmp(&c.mod_revision),
                3 => x.value.cmp(&c.value),
                4 => x.lease.cmp(&c.lease),
                _ => return false,
            };
            match c.result {
                0 => o.is_eq(),
                1 => o.is_gt(),
                2 => o.is_lt(),
                3 => o.is_ne(),
                _ => false,
            }
        })
    }

    fn change(&mut self, kv: KeyValue, prev_kv: Option<KeyValue>, kind: i32) {
        let key = kv.key.clone();
        let e = Arc::new(Event {
            kind,
            kv: Some(kv),
            prev_kv: None,
        });
        let live = match prev_kv {
            Some(prev) => Arc::new(Event {
                prev_kv: Some(prev),
                ..(*e).clone()
            }),
            None => e.clone(),
        };
        let order = self.changes.len();
        self.history(&key)
            .versions
            .push_back(Version { order, event: e });
        self.changes.push(live)
    }

    fn delete(&mut self, x: KeyValue) {
        self.change(
            KeyValue {
                key: x.key.clone(),
                mod_revision: self.rev + 1,
                ..Default::default()
            },
            Some(x),
            1,
        )
    }

    fn op(&mut self, op: &RequestOp, need_reply: bool) -> Result<ResponseOp, Error> {
        let mut out = ResponseOp::default();
        if let Some(q) = &op.request_range {
            if need_reply {
                out.response_range = Some(self.range(q)?)
            } else {
                self.validate_revision(q)?
            }
        } else if let Some(p) = &op.request_put {
            let prev = self.select(&p.key, &[], i64::MAX).pop();
            if (p.ignore_value || p.ignore_lease) && prev.is_none() {
                return Err((status::INVALID_ARGUMENT, "etcdserver: key not found".into()));
            }
            let mut x = prev.clone().unwrap_or_else(|| KeyValue {
                key: p.key.clone(),
                create_revision: self.rev + 1,
                ..Default::default()
            });
            x.version += 1;
            x.mod_revision = self.rev + 1;
            if !p.ignore_value {
                x.value = p.value.clone()
            }
            if !p.ignore_lease {
                x.lease = p.lease
            }
            if x.lease != 0 && !self.leases.contains_key(&x.lease) {
                return Err(missing());
            }
            let prev_kv = if need_reply && p.prev_kv {
                prev.clone()
            } else {
                None
            };
            self.change(x, prev, 0);
            out.response_put = Some(PutResponse {
                header: header(self.rev + 1),
                prev_kv,
            })
        } else if let Some(d) = &op.request_delete_range {
            let mut prev = self.select(&d.key, &d.range_end, i64::MAX);
            let deleted = prev.len() as i64;
            if need_reply && d.prev_kv {
                for x in &prev {
                    self.delete(x.clone())
                }
            } else {
                for x in prev.drain(..) {
                    self.delete(x)
                }
            }
            out.response_delete_range = Some(DeleteRangeResponse {
                header: header(self.rev + i64::from(!self.changes.is_empty())),
                deleted,
                prev_kvs: prev,
            })
        } else if let Some(t) = &op.request_txn {
            let succeeded = t.compare.iter().all(|c| self.compare(c));
            let ops = if succeeded { &t.success } else { &t.failure };
            if need_reply {
                let responses = ops
                    .iter()
                    .map(|o| self.op(o, true))
                    .collect::<Result<_, _>>()?;
                out.response_txn = Some(TxnResponse {
                    header: header(self.rev + i64::from(!self.changes.is_empty())),
                    succeeded,
                    responses,
                })
            } else {
                for o in ops {
                    self.op(o, false)?;
                }
            }
        } else {
            return Err(invalid("invalid request"));
        }
        Ok(out)
    }

    fn read_op(&self, op: &RequestOp) -> Result<ResponseOp, Error> {
        let mut out = ResponseOp::default();
        if let Some(q) = &op.request_range {
            out.response_range = Some(self.range(q)?)
        } else if let Some(t) = &op.request_txn {
            let succeeded = t.compare.iter().all(|c| self.compare(c));
            let ops = if succeeded { &t.success } else { &t.failure };
            let responses = ops
                .iter()
                .map(|o| self.read_op(o))
                .collect::<Result<_, _>>()?;
            out.response_txn = Some(TxnResponse {
                header: header(self.rev),
                succeeded,
                responses,
            })
        } else {
            return Err(invalid("invalid read"));
        }
        Ok(out)
    }

    pub fn read(&self, c: &Command) -> Reply {
        if c.export {
            let mut data = self.rev.to_be_bytes().to_vec();
            self.capture().image().encode(&mut data).unwrap();
            return Ok(data);
        }
        if let Some(q) = &c.lookup {
            let l = self.leases.get(&q.id).ok_or_else(missing)?;
            if c.renew && !l.try_renew() {
                return Err(missing());
            }
            let mut res = LeaseTimeToLiveResponse {
                header: header(self.rev),
                id: q.id,
                ttl: l.remaining(),
                granted_ttl: l.ttl,
                ..Default::default()
            };
            if q.keys {
                res.keys = l.keys.iter().cloned().collect();
                res.keys.sort();
            }
            return Ok(res.encode_to_vec());
        }
        let out = self.read_op(c.op.as_ref().unwrap())?;
        Ok(if let Some(r) = out.response_range {
            r.encode_to_vec()
        } else {
            out.response_txn.unwrap().encode_to_vec()
        })
    }

    pub fn apply(
        &mut self,
        c: &Command,
        need_reply: bool,
        dispatches: &mut Vec<Dispatch>,
    ) -> Reply {
        if let Some(topo) = &c.topology {
            if topo.version != self.topology.as_ref().map_or(1, |old| old.version + 1) {
                return Err((status::UNAVAILABLE, "topology changed concurrently".into()));
            }
        }
        if let Some(intent) = &c.intent {
            // Concurrent coordinators may have built targets from the same previous intent.
            if intent.version != self.intent.as_ref().map_or(1, |old| old.version + 1) {
                return Err((
                    status::UNAVAILABLE,
                    "membership changed concurrently".into(),
                ));
            }
        }
        if c.topology.is_some() || c.intent.is_some() {
            let topology = c.topology.as_ref().or(self.topology.as_ref());
            let intent = c.intent.as_ref().or(self.intent.as_deref());
            if let (Some(topo), Some(intent)) = (topology, intent) {
                if !topo.voters_in(intent) {
                    return Err((
                        status::FAILED_PRECONDITION,
                        "data shard voter is not in cluster membership".into(),
                    ));
                }
            }
            if let Some(topo) = &c.topology {
                self.topology = Some(topo.clone());
            }
            if let Some(intent) = &c.intent {
                self.intent = Some(Arc::new(intent.clone()));
            }
            return Ok(vec![]);
        }
        if c.compact != 0 {
            if c.compact <= self.floor {
                return Err(compacted());
            }
            if c.compact > self.rev {
                return Err(future());
            }
            self.floor = c.compact;
            Arc::make_mut(&mut self.other).retain(|_, h| {
                h.prune(self.floor);
                !h.is_reclaimable_tombstone(self.floor)
            });
            for b in Arc::make_mut(&mut self.buckets).values_mut() {
                Arc::make_mut(b).prune(self.floor);
            }
            if !need_reply {
                return Ok(vec![]);
            }
            return Ok(CompactionResponse {
                header: header(self.rev),
            }
            .encode_to_vec());
        }
        let mut added = vec![];
        for g in &c.grants {
            Arc::make_mut(&mut self.leases)
                .entry(g.id)
                .or_insert_with(|| {
                    added.push(g.id);
                    Lease::new(g.ttl)
                });
        }
        let result = if let Some(op) = &c.op {
            match self.op(op, need_reply) {
                Ok(_) if !need_reply => vec![],
                Ok(o) => {
                    if let Some(r) = o.response_range {
                        r.encode_to_vec()
                    } else if let Some(r) = o.response_put {
                        r.encode_to_vec()
                    } else if let Some(r) = o.response_delete_range {
                        r.encode_to_vec()
                    } else {
                        o.response_txn.unwrap().encode_to_vec()
                    }
                }
                Err(e) => {
                    while let Some(x) = self.changes.pop() {
                        self.history(&x.kv.as_ref().unwrap().key)
                            .versions
                            .pop_back();
                    }
                    for id in added {
                        Arc::make_mut(&mut self.leases).remove(&id);
                    }
                    return Err(e);
                }
            }
        } else {
            let mut keys = vec![];
            for id in &c.revoke {
                if let Some(l) = Arc::make_mut(&mut self.leases).remove(id) {
                    keys.extend(l.keys);
                } else if need_reply && c.revoke.len() == 1 {
                    return Err(missing());
                }
            }
            keys.sort_unstable();
            let rev = self.rev;
            for k in keys {
                let x = self.history(&k).get(rev).unwrap().clone();
                self.delete(x)
            }
            if need_reply {
                LeaseRevokeResponse {
                    header: header(self.rev + i64::from(!self.changes.is_empty())),
                }
                .encode_to_vec()
            } else {
                vec![]
            }
        };
        for id in added {
            if !self
                .changes
                .iter()
                .any(|e| e.kv.as_ref().unwrap().lease == id)
            {
                Arc::make_mut(&mut self.leases).remove(&id);
            }
        }
        if !self.changes.is_empty() {
            self.rev += 1;
            let mut touched = std::collections::HashSet::new();
            for e in &self.changes {
                let kv = e.kv.as_ref().unwrap();
                let k = &kv.key;
                // Update the reverse index only after the entire transaction succeeds.
                let old = e.prev_kv.as_ref().map_or(0, |x| x.lease);
                if old != kv.lease {
                    if let Some(l) = Arc::make_mut(&mut self.leases).get_mut(&old) {
                        l.keys.remove(k);
                    }
                    if kv.lease != 0 {
                        Arc::make_mut(&mut self.leases)
                            .get_mut(&kv.lease)
                            .unwrap()
                            .keys
                            .insert(k.clone());
                    }
                }
                if self.retain > 0 || old != kv.lease {
                    if let Some((ks, _)) = split(k) {
                        let b =
                            Arc::make_mut(Arc::make_mut(&mut self.buckets).get_mut(ks).unwrap());
                        if old == 0 && kv.lease != 0 {
                            b.leased_keys += 1;
                        } else if old != 0 && kv.lease == 0 {
                            b.leased_keys -= 1;
                        }
                        if self.retain > 0 && b.revisions.back() != Some(&self.rev) {
                            b.revisions.push_back(self.rev);
                            if b.revisions.len() > self.retain {
                                b.floor = b.revisions.pop_front().unwrap();
                                b.prune(b.floor);
                            }
                        }
                    }
                }
                for &i in self.hub.lengths.range(..=k.len()) {
                    if let Some((p, _)) = self.hub.prefixes.get_key_value(&k[..i]) {
                        touched.insert(p.clone());
                    }
                }
            }
            for p in touched {
                let mut batches = HashMap::new();
                for w in &self.hub.prefixes[&p] {
                    let req = &w.req;
                    if self.rev < req.start_revision {
                        continue;
                    }
                    let key = (&req.key, &req.range_end, &req.filters, req.prev_kv);
                    if let Some(events) = batches
                        .entry(key)
                        .or_insert_with(|| w.matching_events(&self.changes))
                    {
                        dispatches
                            .push(Dispatch(w.tx.clone(), w.delivery(self.rev, events.clone())));
                    }
                }
            }
            self.changes.clear()
        }
        Ok(result)
    }

    fn events(&self, start: i64, key: &[u8], end: &[u8], need_prev_kv: bool) -> Vec<Arc<Event>> {
        let mut events = Vec::new();
        let mut append = |h: &History| {
            let since = h
                .versions
                .partition_point(|e| e.kv.as_ref().unwrap().mod_revision < start);
            for idx in since..h.versions.len() {
                let v = &h.versions[idx];
                let prev = idx
                    .checked_sub(1)
                    .filter(|_| need_prev_kv)
                    .map(|p| &h.versions[p])
                    .filter(|p| p.kind == 0);
                let event = match prev {
                    Some(prev) => Arc::new(Event {
                        prev_kv: prev.kv.clone(),
                        ..(*v.event).clone()
                    }),
                    None => v.event.clone(),
                };
                events.push((v.order, event));
            }
        };
        if let Some(histories) = self.scoped_histories(key, end) {
            histories.for_each(append);
        } else {
            for h in self.all() {
                if h.versions
                    .front()
                    .is_some_and(|v| matches(&v.kv.as_ref().unwrap().key, key, end))
                {
                    append(h);
                }
            }
        }
        events.sort_by_key(|(order, e)| (e.kv.as_ref().unwrap().mod_revision, *order));
        events.into_iter().map(|(_, e)| e).collect()
    }

    pub fn watch(&mut self, req: WatchCreateRequest, tx: Sink, first: bool, cross: bool) -> bool {
        let mut res = WatchResponse {
            header: header(self.rev),
            watch_id: req.watch_id,
            created: true,
            ..Default::default()
        };
        if first {
            tx.send(res.clone());
        }
        let floor = self.range_floor(&req.key, &req.range_end);
        if req.start_revision != 0 && (cross || req.start_revision < floor) {
            res.created = false;
            res.canceled = true;
            res.compact_revision = floor.max(1);
            tx.send(res);
            return false;
        }
        let p = index(&req);
        let w = Watch { req, tx };
        if w.req.start_revision > 0 {
            let events = self.events(
                w.req.start_revision,
                &w.req.key,
                &w.req.range_end,
                w.req.prev_kv,
            );
            for batch in events.chunk_by(|a, b| {
                a.kv.as_ref().unwrap().mod_revision == b.kv.as_ref().unwrap().mod_revision
            }) {
                if let Some(events) = w.matching_events(batch) {
                    let revision = batch[0].kv.as_ref().unwrap().mod_revision;
                    if !w.tx.deliver(w.delivery(revision, events)) {
                        return false;
                    }
                }
            }
        }
        self.hub.lengths.insert(p.len());
        self.hub.prefixes.entry(p).or_default().push(w);
        true
    }

    pub fn cancel_all_watches(&mut self) {
        for w in std::mem::take(&mut self.hub)
            .prefixes
            .into_values()
            .flatten()
        {
            w.tx.send(WatchResponse {
                watch_id: w.req.watch_id,
                header: header(self.rev),
                canceled: true,
                cancel_reason: "shard relocated".into(),
                ..Default::default()
            });
        }
    }

    pub fn cancel(&mut self, tx: &Sink, id: Option<i64>) {
        self.hub.prefixes.retain(|_, v| {
            v.retain(|w| {
                !w.tx.tx.same_channel(&tx.tx) || id.is_some_and(|id| w.req.watch_id != id)
            });
            !v.is_empty()
        });
        self.hub.lengths = self.hub.prefixes.keys().map(Vec::len).collect()
    }

    // Freeze the maps here and enumerate hot events and cold ranges off the Raft worker.
    pub fn capture(&self) -> Captured {
        Captured {
            _eviction_guard: self.eviction_guard.clone(),
            topology: self.topology.clone(),
            intent: self.intent.clone(),
            buckets: self.buckets.clone(),
            other: self.other.clone(),
            leases: self.leases.clone(),
            image: Image {
                rev: self.rev,
                floor: self.floor,
                ..Default::default()
            },
        }
    }

    pub fn replacement(&self) -> (Self, u64) {
        let mut s = Self::new(self.retain);
        // Captures of the previous state can still be reading its packs.
        s.eviction_guard = self.eviction_guard.clone();
        // Invalidate uploads started before this snapshot replaced the shard.
        s.version_base = self
            .buckets
            .values()
            .map(|b| b.version)
            .max()
            .unwrap_or(self.version_base)
            + 1;
        let dropped_cold = self
            .buckets
            .values()
            .filter(|b| matches!(b.state, BucketState::Cold(_)))
            .count() as u64;
        (s, dropped_cold)
    }

    pub fn restore(&mut self, img: Image) -> u64 {
        let (mut s, dropped_cold) = self.replacement();
        s.topology = img.topology().unwrap();
        s.intent = img
            .internal
            .get(INTENT_KEY)
            .map(|data| Arc::new(ReconfigIntent::decode(data.as_slice()).unwrap()));
        s.rev = img.rev;
        s.floor = img.floor;
        for (k, r) in img.floors {
            s.bucket_mut(&k).floor = r
        }
        for (order, mut e) in img.events.into_iter().enumerate() {
            e.prev_kv = None;
            let x = e.kv.as_ref().unwrap();
            let k = &x.key;
            if let Some((ks, _)) = split(k) {
                let b = s.bucket_mut(ks);
                if x.mod_revision > b.floor && b.revisions.back() != Some(&x.mod_revision) {
                    b.revisions.push_back(x.mod_revision)
                }
            }
            s.history(k).versions.push_back(Version {
                order,
                event: Arc::new(e),
            })
        }
        for l in img.leases {
            Arc::make_mut(&mut s.leases).insert(l.id, Lease::new(l.ttl));
        }
        let mut leases = std::mem::take(&mut s.leases);
        for kv in s
            .all()
            .filter_map(|h| h.get(s.rev))
            .filter(|x| x.lease != 0)
        {
            Arc::make_mut(&mut leases)
                .get_mut(&kv.lease)
                .unwrap()
                .keys
                .insert(kv.key.clone());
        }
        s.leases = leases;
        for bucket in Arc::make_mut(&mut s.buckets).values_mut() {
            Arc::make_mut(bucket).recount_leased_keys(s.rev);
        }
        for w in std::mem::take(&mut self.hub.prefixes)
            .into_values()
            .flatten()
        {
            let mut req = w.req;
            req.start_revision = req.start_revision.max(self.rev + 1);
            s.watch(req, w.tx, false, false);
        }
        *self = s;
        dropped_cold
    }
}

pub struct Captured {
    _eviction_guard: Arc<()>,
    topology: Option<Topology>,
    intent: Option<Arc<ReconfigIntent>>,
    buckets: Buckets,
    other: Arc<BTreeMap<Vec<u8>, History>>,
    leases: Leases,
    image: Image,
}

impl Captured {
    pub fn raft_image(
        mut self,
        membership: Membership,
        load: impl FnMut(&ColdStub) -> Result<Vec<u8>, Error>,
    ) -> Result<Image, Error> {
        self.image.membership = Some(membership);
        if let Some(topo) = self.topology.take() {
            self.image
                .internal
                .insert(TOPOLOGY_KEY.into(), topo.encode_to_vec());
        }
        if let Some(intent) = self.intent.take() {
            self.image
                .internal
                .insert(INTENT_KEY.into(), intent.encode_to_vec());
        }
        self.resolve(load)
    }

    fn image(self) -> Image {
        self.resolve(|_| unreachable!("export requires hot buckets"))
            .unwrap()
    }

    fn resolve(
        mut self,
        mut load: impl FnMut(&ColdStub) -> Result<Vec<u8>, Error>,
    ) -> Result<Image, Error> {
        let mut events = vec![];
        let mut cold = vec![];
        for (ks, b) in self.buckets.iter() {
            self.image.floors.insert(ks.to_string(), b.floor);
            if let BucketState::Cold(stub) = &b.state {
                cold.push((ks.clone(), stub.clone()))
            }
        }
        for h in self
            .other
            .values()
            .chain(self.buckets.values().flat_map(|b| b.hot()))
        {
            events.extend(h.versions.iter().map(|v| (v.order, v.event.clone())));
        }
        self.image.leases = self
            .leases
            .iter()
            .map(|(&id, l)| LeaseGrantRequest { id, ttl: l.ttl })
            .collect();
        drop((self.buckets, self.other, self.leases));
        for (ks, stub) in cold {
            let data = ColdBucket::decode_for(&ks, &load(&stub)?)?;
            events.extend(
                data.orders
                    .into_iter()
                    .zip(data.events)
                    .map(|(order, mut e)| {
                        e.prev_kv = None;
                        (order as usize, Arc::new(e))
                    }),
            );
        }
        events.sort_by_key(|(order, e)| (e.kv.as_ref().unwrap().mod_revision, *order));
        self.image.events = events
            .into_iter()
            .map(|(_, e)| Arc::unwrap_or_clone(e))
            .collect();
        Ok(self.image)
    }
}

#[test]
fn rollback_and_snapshot() {
    let mut s = Shard::new(3);
    let put = |lease| RequestOp {
        request_put: Some(PutRequest {
            key: b"/keyspaces/tidb/2/x".to_vec(),
            lease,
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut c = Command {
        op: Some(RequestOp {
            request_txn: Some(TxnRequest {
                success: vec![put(0), put(3)],
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(s.apply(&c, true, &mut vec![]).is_err());
    assert_eq!(s.rev, 1);
    assert!(s.events(0, &[], &[0], false).is_empty());
    c.op = Some(put(0));
    s.apply(&c, true, &mut vec![]).unwrap();
    let captured = s.capture();
    assert!(Arc::ptr_eq(&captured.buckets, &s.buckets));
    let img = captured.image();
    s.restore(Image::decode(img.encode_to_vec().as_slice()).unwrap());
    assert_eq!(s.capture().image(), img)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_op_uses_first_present_arm() {
        let mut op = RequestOp {
            request_range: Some(RangeRequest::default()),
            request_put: Some(PutRequest {
                lease: 7,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(op.read_only());
        let mut leases = vec![];
        op.visit(&mut |_, _, lease| leases.push(lease));
        assert_eq!(leases, [None]);

        op.request_range = None;
        op.request_txn = Some(TxnRequest::default());
        assert!(!op.read_only());
    }

    #[test]
    fn placement_and_removal_are_checked_in_commit_order() {
        let placement = |id, version| Command {
            topology: Some(Topology {
                version,
                shards: vec![
                    ShardPlacement {
                        shard: 0,
                        voters: vec![1, 2],
                    },
                    ShardPlacement {
                        shard: 1,
                        voters: vec![id],
                    },
                ],
            }),
            ..Default::default()
        };
        let intent = |ids: &[u64], version| Command {
            intent: Some(ReconfigIntent {
                version,
                members: ids
                    .iter()
                    .map(|&id| PeerInfo {
                        id,
                        ..Default::default()
                    })
                    .collect(),
            }),
            ..Default::default()
        };
        let mut state = Shard::new(2);
        let mut apply = |cmd| state.apply(&cmd, true, &mut vec![]);
        apply(placement(2, 1)).unwrap();
        assert_eq!(
            apply(intent(&[1], 1)).unwrap_err().0,
            status::FAILED_PRECONDITION
        );
        apply(placement(1, 2)).unwrap();
        apply(intent(&[1], 1)).unwrap();
        assert_eq!(
            apply(placement(2, 3)).unwrap_err().0,
            status::FAILED_PRECONDITION
        );
        apply(intent(&[1, 2], 2)).unwrap();
        apply(placement(2, 3)).unwrap();

        let pair = |id, t, v| Command {
            topology: placement(id, t).topology,
            ..intent(&[1], v)
        };
        for invalid in [pair(1, 3, 3), pair(1, 4, 2), pair(2, 4, 3)] {
            apply(invalid).unwrap_err();
        }
        apply(pair(1, 4, 3)).unwrap();
        assert_eq!(state.topology, placement(1, 4).topology);
        assert_eq!(state.intent.as_deref(), intent(&[1], 3).intent.as_ref());
    }

    #[test]
    fn membership_intent_survives_only_raft_snapshots() {
        let mut state = Shard::new(2);
        let cmd = Command {
            intent: Some(ReconfigIntent {
                version: 1,
                members: vec![PeerInfo {
                    id: 1,
                    peer: "localhost:2380".into(),
                    client: "localhost:2379".into(),
                }],
            }),
            ..Default::default()
        };
        state.apply(&cmd, true, &mut vec![]).unwrap();
        let placement = Command {
            topology: Some(Topology {
                version: 1,
                shards: vec![ShardPlacement {
                    shard: 0,
                    voters: vec![1],
                }],
            }),
            ..Default::default()
        };
        state.apply(&placement, true, &mut vec![]).unwrap();
        assert_eq!(state.rev, 1);
        assert!(state.select(INTENT_KEY.as_bytes(), &[], 1).is_empty());
        assert!(state.capture().image().internal.is_empty());
        let data = state
            .capture()
            .raft_image(Membership::default(), |_| unreachable!())
            .unwrap()
            .encode_to_vec();
        let mut restored = Shard::new(2);
        restored.restore(Image::decode(data.as_slice()).unwrap());
        assert_eq!(restored.topology, placement.topology);
        assert_eq!(
            restored.apply(&placement, true, &mut vec![]),
            Err((status::UNAVAILABLE, "topology changed concurrently".into()))
        );
        assert_eq!(restored.intent.as_deref(), cmd.intent.as_ref());
        assert!(restored.apply(&cmd, true, &mut vec![]).is_err());
    }

    fn put(key: &[u8], lease: i64) -> Command {
        Command {
            op: Some(RequestOp {
                request_put: Some(PutRequest {
                    key: key.into(),
                    lease,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn slim_history_preserves_live_and_replayed_previous_values() {
        let key = b"/keyspaces/tidb/1/x";
        let mut s = Shard::new(100);
        let watch = |s: &mut Shard, start_revision| {
            let (tx, rx) = Sink::channel();
            s.watch(
                WatchCreateRequest {
                    key: key.into(),
                    start_revision,
                    prev_kv: true,
                    ..Default::default()
                },
                tx,
                false,
                false,
            );
            rx
        };
        let mut live = watch(&mut s, 0);
        let mut dispatches = vec![];
        for value in [Some(b"v1"), Some(b"v2"), None, Some(b"v3")] {
            let mut cmd = put(key, 0);
            let op = cmd.op.as_mut().unwrap();
            if let Some(value) = value {
                op.request_put.as_mut().unwrap().value = value.into();
            } else {
                *op = RequestOp {
                    request_delete_range: Some(DeleteRangeRequest {
                        key: key.into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                };
            }
            s.apply(&cmd, false, &mut dispatches).unwrap();
        }
        for d in dispatches {
            d.send();
        }
        let slim = s.events(2, key, &[], false);
        assert_eq!(slim.len(), 4);
        for (v, e) in s.history(key).versions.iter().zip(&slim) {
            assert!(v.prev_kv.is_none());
            assert!(Arc::ptr_eq(&v.event, e));
        }
        let image = s.capture().image();
        assert!(image.events.iter().all(|e| e.prev_kv.is_none()));
        s.restore(image);
        let (ks, version, bytes) = s.collect_evictable(0, 1, 4096).pop().unwrap();
        let stub = ColdStub {
            object_key: "pack".into(),
            offset: 0,
            len: bytes.len() as u32,
            crc32: crc32fast::hash(&bytes),
        };
        assert_eq!(
            s.commit_evictions(vec![(ks.clone(), version, stub.clone())], 0),
            1
        );
        assert!(s.install_rehydrated(&ks, &stub, &bytes).unwrap());
        let mut replay = watch(&mut s, 2);
        for (event, prev) in slim
            .iter()
            .zip([None, slim[0].kv.clone(), slim[1].kv.clone(), None])
        {
            let expected = Event {
                prev_kv: prev,
                ..(**event).clone()
            };
            for rx in [&mut live, &mut replay] {
                let mut buf = BytesMut::new();
                rx.try_recv().unwrap().encode_into(&mut buf);
                let response =
                    WatchResponse::decode(decode_frame(&mut buf, 8 << 20).unwrap().unwrap())
                        .unwrap();
                assert_eq!(response.events, std::slice::from_ref(&expected));
            }
        }
        assert!(live.is_empty() && replay.is_empty());
    }

    fn delete(key: &[u8]) -> Command {
        Command {
            op: Some(RequestOp {
                request_delete_range: Some(DeleteRangeRequest {
                    key: key.into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn compact_reclaims_only_tombstones_below_floor() {
        for key in [b"/keyspaces/tidb/1/x".as_slice(), b"other"] {
            let mut s = Shard::new(0);
            s.apply(&put(key, 0), false, &mut vec![]).unwrap();
            s.apply(&delete(key), false, &mut vec![]).unwrap();
            let deleted = s.rev;
            let live = b"/keyspaces/tidb/2/live";
            s.apply(&put(live, 0), false, &mut vec![]).unwrap();
            for compact in [deleted, deleted + 1] {
                let cmd = Command {
                    compact,
                    ..Default::default()
                };
                s.apply(&cmd, false, &mut vec![]).unwrap();
                assert_eq!(s.select(live, &[], s.rev).len(), 1);
                assert!(s.select(key, &[], compact).is_empty());
                if compact == deleted {
                    let events = s.events(compact, key, &[], true);
                    assert_eq!(events.len(), 1);
                    assert_eq!(events[0].kind, 1);
                    assert!(events[0].prev_kv.is_some());
                }
            }
            assert!(s.other.is_empty());
            assert!(s.buckets.get("1").is_none_or(|b| b.hot().is_empty()));
        }
    }

    #[test]
    fn retention_reclaims_deleted_keys_after_floor_passes_delete() {
        let mut s = Shard::new(1);
        let key = b"/keyspaces/tidb/1/x";
        let live = put(b"/keyspaces/tidb/1/y", 0);
        for cmd in [put(key, 0), delete(key), live.clone()] {
            s.apply(&cmd, false, &mut vec![]).unwrap();
        }
        assert_eq!(s.buckets["1"].hot().len(), 2);
        s.apply(&live, false, &mut vec![]).unwrap();
        let keys = s.buckets["1"].hot();
        assert_eq!(keys.len(), 1);
        assert_eq!(keys[0].suffix, b"y");
    }

    #[test]
    fn shard_range_boundaries() {
        assert!(!spans_multiple_shards(b"/pd/a", b"/pd/z"));
        assert!(!spans_multiple_shards(b"foo", b"fop"));
        assert!(!spans_multiple_shards(b"a", b"\x00"));
        assert!(!spans_multiple_shards(b"/a", ROOT));
        assert!(!spans_multiple_shards(b"/keyspaces/tidb0", b"\x00"));
        assert!(!spans_multiple_shards(
            b"/keyspaces/tidb/1/a",
            b"/keyspaces/tidb/10"
        ));
        assert!(spans_multiple_shards(
            b"/keyspaces/tidb/1/a",
            b"/keyspaces/tidb/2/a"
        ));
        assert!(spans_multiple_shards(b"\x00", b"\x00"));
    }

    #[test]
    fn historical_range_watch_respects_bucket_compaction() {
        let mut s = Shard::new(1);
        let key = b"/keyspaces/tidb/1/x";
        let mut first = put(key, 0);
        first
            .op
            .as_mut()
            .unwrap()
            .request_put
            .as_mut()
            .unwrap()
            .value = b"original".into();
        s.apply(&first, false, &mut vec![]).unwrap();
        let previous = s.select(key, &[], s.rev).pop().unwrap();
        for _ in 0..2 {
            s.apply(&put(key, 0), false, &mut vec![]).unwrap();
        }
        let floor = s.buckets["1"].floor;
        assert_eq!(floor, previous.mod_revision + 1);
        assert_eq!(s.floor, 0);
        let range = s
            .range(&RangeRequest {
                key: key.into(),
                revision: floor,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(range.kvs[0].mod_revision, floor);
        for start_revision in [floor - 1, floor] {
            let (tx, mut rx) = Sink::channel();
            let active = s.watch(
                WatchCreateRequest {
                    key: b"/keyspaces/tidb/1/".into(),
                    range_end: b"/keyspaces/tidb/10".into(),
                    start_revision,
                    prev_kv: true,
                    ..Default::default()
                },
                tx,
                false,
                false,
            );
            let mut buf = BytesMut::new();
            rx.try_recv().unwrap().encode_into(&mut buf);
            let res =
                WatchResponse::decode(decode_frame(&mut buf, 8 << 20).unwrap().unwrap()).unwrap();
            if start_revision < floor {
                assert!(!active && res.canceled);
                assert_eq!(res.compact_revision, floor);
                assert!(res.events.is_empty());
            } else {
                assert!(active && !res.canceled);
                assert_eq!(res.events[0].kv.as_ref(), range.kvs.first());
                assert_eq!(res.events[0].prev_kv.as_ref(), Some(&previous));
            }
        }
    }

    #[test]
    fn replay_limits_history_to_the_watch_range() {
        let mut s = Shard::new(100);
        s.apply(&put(b"/keyspaces/tidb/2/x", 0), false, &mut vec![])
            .unwrap();
        let (ks, version, bytes) = s.collect_evictable(0, 1, 4096).pop().unwrap();
        let stub = ColdStub {
            object_key: "pack".into(),
            offset: 0,
            len: bytes.len() as u32,
            crc32: crc32fast::hash(&bytes),
        };
        assert_eq!(s.commit_evictions(vec![(ks, version, stub.clone())], 0), 1);

        let a = b"/keyspaces/tidb/1/a";
        let b = b"/keyspaces/tidb/1/b";
        let c = b"/keyspaces/tidb/1/c";
        for key in [a.as_slice(), b, c, b"other", a, b] {
            s.apply(&put(key, 0), false, &mut vec![]).unwrap();
        }
        let replay = |key: &[u8], end: &[u8]| {
            s.events(4, key, end, false)
                .into_iter()
                .map(|e| {
                    let kv = e.kv.as_ref().unwrap();
                    (kv.mod_revision, kv.key.clone())
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(
            replay(a, c),
            [(4, b.to_vec()), (7, a.to_vec()), (8, b.to_vec())]
        );
        assert_eq!(replay(b, &[]), [(4, b.to_vec()), (8, b.to_vec())]);
        assert_eq!(replay(b"other", &[]), [(6, b"other".to_vec())]);
        assert!(s.is_cold("2", &stub));
    }

    #[test]
    fn compact_and_export_preserve_idle_buckets() {
        let mut s = Shard::new(2);
        s.apply(&put(b"/keyspaces/tidb/1/x", 0), false, &mut vec![])
            .unwrap();
        let idle = now() - 60_000;
        s.buckets["1"].last_access.store(idle, Ordering::Relaxed);
        let compact = Command {
            compact: s.rev,
            ..Default::default()
        };
        assert!(s.cold_targets_for_command(&compact).is_empty());
        s.apply(&compact, false, &mut vec![]).unwrap();
        assert_eq!(s.buckets["1"].last_access.load(Ordering::Relaxed), idle);

        let export = Command {
            export: true,
            ..Default::default()
        };
        assert!(s.cold_targets_for_command(&export).is_empty());
        s.read(&export).unwrap();
        assert_eq!(s.buckets["1"].last_access.load(Ordering::Relaxed), idle);
        assert_eq!(s.collect_evictable(60_000, 1, 4096).len(), 1);
    }

    #[test]
    fn eviction_rechecks_versions_and_excludes_leases() {
        let mut s = Shard::new(2);
        let key = b"/keyspaces/tidb/1/x";
        let mut leased = put(b"/keyspaces/tidb/2/y", 1);
        leased.grants.push(LeaseGrantRequest { id: 1, ttl: 60 });
        s.apply(&leased, false, &mut vec![]).unwrap();
        s.apply(&put(key, 0), false, &mut vec![]).unwrap();
        let mut targets = s.collect_evictable(0, 256, 4 << 20);
        assert_eq!(targets.len(), 1);
        let (ks, v, bytes) = targets.pop().unwrap();
        assert_eq!(&*ks, "1");
        let stub = ColdStub {
            object_key: "pack".into(),
            offset: 0,
            len: bytes.len() as u32,
            crc32: crc32fast::hash(&bytes),
        };
        s.apply(&put(key, 0), false, &mut vec![]).unwrap();
        assert_eq!(
            s.commit_evictions(vec![(ks.clone(), v, stub.clone())], 0),
            0
        );
        let (_, v, bytes) = s.collect_evictable(0, 1, 4096).pop().unwrap();
        let stub = ColdStub {
            len: bytes.len() as u32,
            crc32: crc32fast::hash(&bytes),
            ..stub
        };
        assert_eq!(
            s.commit_evictions(vec![(ks.clone(), v, stub.clone())], 0),
            1
        );
        assert!(s.buckets["1"].hot().is_empty());
        assert_eq!(s.buckets["1"].revisions.capacity(), 0);
        let watch = WatchCreateRequest {
            key: key.into(),
            start_revision: 2,
            ..Default::default()
        };
        assert_eq!(
            s.cold_targets_for_watch(&watch),
            vec![(ks.clone(), stub.clone())]
        );
        assert!(s.install_rehydrated(&ks, &stub, &bytes).unwrap());
        assert!(!s.install_rehydrated(&ks, &stub, &bytes).unwrap());
        assert_eq!(s.select(key, &[], s.rev)[0].version, 2);
        let (tx, mut rx) = Sink::channel();
        s.watch(watch, tx, true, false);
        assert!(rx.try_recv().unwrap().response.created);
        for version in 1..=2 {
            let replay = rx.try_recv().unwrap();
            assert_eq!(
                replay.events.unwrap().events[0]
                    .kv
                    .as_ref()
                    .unwrap()
                    .version,
                version
            );
        }
    }

    #[test]
    fn renewal_extends_deadline_unless_expiring() {
        let mut s = Shard::new(0);
        Arc::make_mut(&mut s.leases).insert(1, Lease::new(60));
        let l = &s.leases[&1];
        let mut c = Command {
            lookup: Some(LeaseTimeToLiveRequest { id: 1, keys: false }),
            ..Default::default()
        };
        l.deadline.store(0, Ordering::Relaxed);
        s.read(&c).unwrap();
        assert_eq!(l.remaining(), 0);
        c.renew = true;
        s.read(&c).unwrap();
        assert!(l.remaining() > 0);
        l.mark_expiring();
        assert_eq!(s.read(&c), Err(missing()));
        c.renew = false;
        s.read(&c).unwrap();
        s.restore(s.capture().image());
        assert!(!s.leases[&1].is_expiring());
    }

    #[test]
    fn lease_index_tracks_moves_detaches_and_deletes() {
        let a = b"/keyspaces/tidb/1/a".as_slice();
        let b = b"/keyspaces/tidb/1/b".as_slice();
        let mut s = Shard::new(0);
        for id in [1, 2] {
            let mut c = put(a, id);
            c.grants.push(LeaseGrantRequest { id, ttl: 30 });
            s.apply(&c, true, &mut vec![]).unwrap();
            assert_eq!(s.buckets["1"].leased_keys, 1);
        }
        assert!(s.leases[&1].keys.is_empty());
        assert!(s.leases[&2].keys.contains(a));
        s.apply(&put(a, 0), true, &mut vec![]).unwrap();
        assert!(s.leases[&2].keys.is_empty());
        assert_eq!(s.buckets["1"].leased_keys, 0);
        s.apply(&put(b, 1), true, &mut vec![]).unwrap();
        let delete = Command {
            op: Some(RequestOp {
                request_delete_range: Some(DeleteRangeRequest {
                    key: b.into(),
                    range_end: b"/keyspaces/tidb/1/c".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        s.apply(&delete, false, &mut vec![]).unwrap();
        assert!(s.leases[&1].keys.is_empty());
        assert_eq!(s.buckets["1"].leased_keys, 0);
        for key in [a, b] {
            s.apply(&put(key, 2), false, &mut vec![]).unwrap();
        }
        s.restore(s.capture().image());
        assert_eq!(s.buckets["1"].leased_keys, 2);
        s.apply(
            &Command {
                revoke: vec![2],
                ..Default::default()
            },
            false,
            &mut vec![],
        )
        .unwrap();
        assert_eq!(s.buckets["1"].leased_keys, 0);
    }

    #[test]
    fn attached_leases_follow_nested_txn_responses() {
        let mut state = Shard::new(0);
        let absent = Compare {
            key: b"x".to_vec(),
            ..Default::default()
        };
        let nested = TxnRequest {
            compare: vec![absent.clone()],
            success: vec![put(b"y", 2).op.unwrap()],
            failure: vec![put(b"y", 3).op.unwrap()],
        };
        let txn = TxnRequest {
            compare: vec![absent],
            success: vec![
                put(b"x", 1).op.unwrap(),
                RequestOp {
                    request_range: Some(RangeRequest {
                        key: b"x".to_vec(),
                        ..Default::default()
                    }),
                    ..put(b"z", 4).op.unwrap()
                },
                RequestOp {
                    request_txn: Some(nested),
                    ..Default::default()
                },
            ],
            failure: vec![put(b"z", 4).op.unwrap()],
        };
        let cmd = Command {
            op: Some(RequestOp {
                request_txn: Some(txn.clone()),
                ..Default::default()
            }),
            grants: (1..=4)
                .map(|id| LeaseGrantRequest { id, ttl: 60 })
                .collect(),
            ..Default::default()
        };
        for expected in [HashSet::from([1, 3]), HashSet::from([4])] {
            let bytes = state.apply(&cmd, true, &mut vec![]).unwrap();
            let response = TxnResponse::decode(bytes.as_slice()).unwrap();
            let mut attached = HashSet::new();
            txn.attached_leases(&response, &mut attached);
            assert_eq!(attached, expected);
        }
    }

    #[test]
    fn follower_validates_ranges_without_encoding_txn_responses() {
        let mut s = Shard::new(0);
        for revision in [5, 0] {
            let txn = Command {
                op: Some(RequestOp {
                    request_txn: Some(TxnRequest {
                        success: vec![
                            put(b"x", 0).op.unwrap(),
                            RequestOp {
                                request_range: Some(RangeRequest {
                                    key: b"x".into(),
                                    revision,
                                    ..Default::default()
                                }),
                                ..Default::default()
                            },
                        ],
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            };
            let result = s.apply(&txn, false, &mut vec![]);
            if revision > 0 {
                assert_eq!(result, Err(future()));
                assert!(s.events(0, &[], &[0], false).is_empty());
            } else {
                assert_eq!(result, Ok(vec![]));
                assert_eq!(s.rev, 2);
            }
        }
    }

    #[test]
    fn negative_watch_id_cancels_only_that_watch() {
        let mut s = Shard::new(1);
        let (tx, mut rx) = Sink::channel();
        for watch_id in [-1, 2] {
            s.watch(
                WatchCreateRequest {
                    key: b"x".into(),
                    watch_id,
                    ..Default::default()
                },
                tx.clone(),
                true,
                false,
            );
            assert!(rx.try_recv().unwrap().response.created);
        }
        s.cancel(&tx, Some(-1));
        let mut dispatches = vec![];
        s.apply(&put(b"x", 0), false, &mut dispatches).unwrap();
        for dispatch in dispatches {
            dispatch.send();
        }
        assert_eq!(rx.try_recv().unwrap().response.watch_id, 2);
        assert!(rx.is_empty());
    }

    #[test]
    fn watches_share_committed_events_until_encoding() {
        let mut s = Shard::new(1);
        let c = put(b"x", 0);
        s.apply(&c, false, &mut vec![]).unwrap();
        let (tx, mut rx) = Sink::channel();
        for watch_id in 1..=4 {
            s.watch(
                WatchCreateRequest {
                    key: b"x".into(),
                    watch_id,
                    prev_kv: watch_id > 2,
                    ..Default::default()
                },
                tx.clone(),
                true,
                false,
            );
            assert!(rx.try_recv().unwrap().response.created);
        }
        let mut dispatches = vec![];
        s.apply(&c, false, &mut dispatches).unwrap();
        assert!(rx.is_empty());
        for d in dispatches {
            d.send()
        }
        let mut buf = BytesMut::new();
        for _ in 0..2 {
            let first = rx.try_recv().unwrap();
            let second = rx.try_recv().unwrap();
            first.encode_into(&mut buf);
            second.encode_into(&mut buf);
            assert!(std::ptr::eq(
                first.events.unwrap().encoded(),
                second.events.unwrap().encoded()
            ));
        }
        let event = s.events(s.rev, b"x", &[], true).pop().unwrap();
        assert!(event.prev_kv.is_some());
        for watch_id in 1..=4 {
            let mut expected = (*event).clone();
            if watch_id <= 2 {
                expected.prev_kv = None;
            }
            assert_eq!(
                WatchResponse::decode(decode_frame(&mut buf, 8 << 20).unwrap().unwrap()).unwrap(),
                WatchResponse {
                    header: header(s.rev),
                    watch_id,
                    events: vec![expected],
                    ..Default::default()
                }
            );
        }
        assert!(buf.is_empty());
    }

    #[tokio::test]
    async fn slow_watch_signals_overflow_at_capacity() {
        let mut s = Shard::new(1);
        let (tx, mut rx) = Sink::channel();
        s.watch(
            WatchCreateRequest {
                key: b"x".into(),
                ..Default::default()
            },
            tx.clone(),
            true,
            false,
        );
        assert!(rx.recv().await.unwrap().response.created);
        let c = put(b"x", 0);
        for _ in 0..=1024 {
            let mut dispatches = vec![];
            s.apply(&c, false, &mut dispatches).unwrap();
            assert_eq!(dispatches.len(), 1);
            dispatches.pop().unwrap().send();
        }
        assert_eq!(rx.len(), 1024);
        tokio::select! {
            biased;
            _ = tx.overflow.notified() => {},
            _ = std::future::ready(()) => panic!("slow stream was not canceled"),
        }
    }
}
