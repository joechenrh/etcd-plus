use crate::pb::*;
use prost::Message;
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    sync::{
        atomic::{AtomicI64, AtomicU64, Ordering},
        Arc,
    },
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{mpsc, Notify};
pub const ROOT: &[u8] = b"/keyspaces/tidb/";
pub fn split(k: &[u8]) -> Option<(&str, &[u8])> {
    let rest = k.strip_prefix(ROOT)?;
    let i = rest.iter().position(|b| *b == b'/')?;
    (i > 0).then_some((std::str::from_utf8(&rest[..i]).ok()?, &rest[i + 1..]))
}

pub type Error = (u8, String);
pub type Reply = Result<Vec<u8>, Error>;
pub fn invalid(s: &str) -> Error {
    (3, format!("etcdserver: {s}"))
}

pub fn missing() -> Error {
    (5, "etcdserver: requested lease not found".into())
}

fn compacted() -> Error {
    (
        11,
        "etcdserver: mvcc: required revision has been compacted".into(),
    )
}

fn future() -> Error {
    (
        11,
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
    generation: AtomicU64,
    keys: HashSet<Vec<u8>>,
}

impl Lease {
    pub fn new(ttl: i64) -> Self {
        Self {
            ttl,
            generation: AtomicU64::new(1),
            keys: HashSet::new(),
            deadline: AtomicI64::new(now() + ttl * 1000),
        }
    }

    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Relaxed)
    }

    pub fn renew(&self) {
        self.generation.fetch_add(1, Ordering::Relaxed);
        self.extend_deadline()
    }

    pub fn extend_deadline(&self) {
        self.deadline
            .fetch_max(now() + self.ttl * 1000, Ordering::Relaxed);
    }

    pub fn remaining(&self) -> i64 {
        (self.deadline.load(Ordering::Relaxed) - now() + 999).max(0) / 1000
    }
}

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
    #[prost(map = "int64,uint64", tag = "9")]
    pub expected_gen: HashMap<i64, u64>,
    #[prost(int64, repeated, tag = "10")]
    pub renew_ids: Vec<i64>,
    #[prost(message, optional, tag = "11")]
    pub intent: Option<ReconfigIntent>,
}

impl RequestOp {
    pub fn visit(&self, f: &mut impl FnMut(&[u8], &[u8], Option<i64>)) {
        if let Some(r) = &self.request_range {
            f(&r.key, &r.range_end, None)
        }
        if let Some(p) = &self.request_put {
            f(&p.key, &[], Some(p.lease))
        }
        if let Some(d) = &self.request_delete_range {
            f(&d.key, &d.range_end, Some(0))
        }
        if let Some(t) = &self.request_txn {
            for c in &t.compare {
                f(&c.key, &c.range_end, None)
            }
            for op in t.success.iter().chain(&t.failure) {
                op.visit(f)
            }
        }
    }

    pub fn read_only(&self) -> bool {
        self.request_range.is_some()
            || self
                .request_txn
                .as_ref()
                .is_some_and(|t| t.success.iter().chain(&t.failure).all(Self::read_only))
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
    #[prost(map = "int64,uint64", tag = "7")]
    generations: HashMap<i64, u64>,
    #[prost(map = "string,bytes", tag = "8")]
    internal: HashMap<String, Vec<u8>>,
}

#[derive(Default)]
struct History {
    suffix: Vec<u8>,
    versions: Vec<Version>,
}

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
        self.versions[..n]
            .last()
            .filter(|e| e.kind == 0)?
            .kv
            .as_ref()
    }

    fn prune(&mut self, r: i64) {
        let n = self
            .versions
            .partition_point(|e| e.kv.as_ref().unwrap().mod_revision < r);
        self.versions.drain(..n.saturating_sub(1));
    }
}

#[derive(Default)]
struct KsBucket {
    keys: Vec<History>,
    floor: i64,
    revisions: VecDeque<i64>,
}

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

pub struct Delivery {
    response: WatchResponse,
    events: Vec<Arc<Event>>,
    prev_kv: bool,
}

impl Delivery {
    pub fn encode(mut self) -> Vec<u8> {
        self.response.events = self
            .events
            .into_iter()
            .map(|e| Event {
                kind: e.kind,
                kv: e.kv.clone(),
                prev_kv: if self.prev_kv {
                    e.prev_kv.clone()
                } else {
                    None
                },
            })
            .collect();
        self.response.encode_to_vec()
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
            events: vec![],
            prev_kv: false,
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
    fn dispatch(&self, r: i64, events: &[Arc<Event>]) -> Option<Dispatch> {
        if r < self.req.start_revision {
            return None;
        }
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
            Dispatch(
                self.tx.clone(),
                Delivery {
                    response: WatchResponse {
                        watch_id: self.req.watch_id,
                        header: header(r),
                        ..Default::default()
                    },
                    events,
                    prev_kv: self.req.prev_kv,
                },
            )
        })
    }
}

#[derive(Default)]
pub struct Shard {
    pub lease_until: Option<Instant>,
    pub applied: u64,
    pub lead_commit_index: u64,
    pub rev: i64,
    floor: i64,
    retain: usize,
    buckets: HashMap<Arc<str>, KsBucket>,
    other: BTreeMap<Vec<u8>, History>,
    pub leases: HashMap<i64, Lease>,
    pub intent: Option<ReconfigIntent>,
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

    fn history(&mut self, k: &[u8]) -> &mut History {
        if let Some((ks, s)) = split(k) {
            let v = &mut self.buckets.entry(ks.into()).or_default().keys;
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
            self.other.entry(k.into()).or_default()
        }
    }

    fn all(&self) -> impl Iterator<Item = &History> {
        self.other
            .values()
            .chain(self.buckets.values().flat_map(|b| &b.keys))
    }

    fn select(&self, k: &[u8], end: &[u8], r: i64) -> Vec<KeyValue> {
        if let Some((ks, s)) = split(k).filter(|_| !crate::multiraft::spans_multiple_shards(k, end))
        {
            let Some(b) = self.buckets.get(ks) else {
                return vec![];
            };
            let start = b.keys.partition_point(|h| h.suffix.as_slice() < s);
            return b.keys[start..]
                .iter()
                .take_while(|h| {
                    if end.is_empty() {
                        h.suffix == s
                    } else {
                        h.versions
                            .first()
                            .is_none_or(|e| matches(&e.kv.as_ref().unwrap().key, k, end))
                    }
                })
                .filter_map(|h| h.get(r).cloned())
                .collect();
        }
        if end.is_empty() {
            return self
                .other
                .get(k)
                .and_then(|h| h.get(r))
                .cloned()
                .into_iter()
                .collect();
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
            prev_kv,
        });
        let order = self.changes.len();
        self.history(&key).versions.push(Version {
            order,
            event: e.clone(),
        });
        self.changes.push(e)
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
                return Err((3, "etcdserver: key not found".into()));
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

    pub fn has_valid_lease(&self) -> bool {
        self.applied >= self.lead_commit_index
            && self.lease_until.is_some_and(|until| Instant::now() < until)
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
        if let Some(intent) = &c.intent {
            // Concurrent coordinators may have built targets from the same previous intent.
            if intent.version != self.intent.as_ref().map_or(1, |old| old.version + 1) {
                return Err((14, "membership changed concurrently".into()));
            }
            self.intent = Some(intent.clone());
            return Ok(vec![]);
        }
        if !c.renew_ids.is_empty() {
            for id in &c.renew_ids {
                if let Some(lease) = self.leases.get(id) {
                    lease.renew();
                }
            }
            return Ok(vec![]);
        }
        if c.renew {
            self.leases
                .get(&c.lookup.as_ref().unwrap().id)
                .ok_or_else(missing)?
                .renew();
            return if need_reply { self.read(c) } else { Ok(vec![]) };
        }
        if c.compact != 0 {
            if c.compact <= self.floor {
                return Err(compacted());
            }
            if c.compact > self.rev {
                return Err(future());
            }
            self.floor = c.compact;
            for h in self
                .other
                .values_mut()
                .chain(self.buckets.values_mut().flat_map(|b| &mut b.keys))
            {
                h.prune(self.floor)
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
            self.leases.entry(g.id).or_insert_with(|| {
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
                        self.history(&x.kv.as_ref().unwrap().key).versions.pop();
                    }
                    for id in added {
                        self.leases.remove(&id);
                    }
                    return Err(e);
                }
            }
        } else {
            let mut keys = vec![];
            for id in &c.revoke {
                let expected = c.expected_gen.get(id).copied().unwrap_or_default();
                if let Some(l) = self.leases.get(id) {
                    if expected != 0 && l.generation() != expected {
                        continue;
                    }
                    keys.extend(self.leases.remove(id).unwrap().keys);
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
                self.leases.remove(&id);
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
                    if let Some(l) = self.leases.get_mut(&old) {
                        l.keys.remove(k);
                    }
                    if kv.lease != 0 {
                        self.leases
                            .get_mut(&kv.lease)
                            .unwrap()
                            .keys
                            .insert(k.clone());
                    }
                }
                if self.retain > 0 {
                    if let Some((ks, _)) = split(k) {
                        let b = self.buckets.get_mut(ks).unwrap();
                        if b.revisions.back() != Some(&self.rev) {
                            b.revisions.push_back(self.rev);
                            if b.revisions.len() > self.retain {
                                b.floor = b.revisions.pop_front().unwrap();
                                for h in &mut b.keys {
                                    h.prune(b.floor)
                                }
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
                for w in &self.hub.prefixes[&p] {
                    dispatches.extend(w.dispatch(self.rev, &self.changes))
                }
            }
            self.changes.clear()
        }
        Ok(result)
    }

    fn events(&self, start: i64) -> Vec<Arc<Event>> {
        let mut v: Vec<_> = self
            .all()
            .flat_map(|h| &h.versions)
            .filter(|e| e.kv.as_ref().unwrap().mod_revision >= start)
            .collect();
        v.sort_by_key(|e| (e.kv.as_ref().unwrap().mod_revision, e.order));
        v.into_iter().map(|v| v.event.clone()).collect()
    }

    pub fn watch(&mut self, req: WatchCreateRequest, tx: Sink, first: bool, cross: bool) {
        let mut res = WatchResponse {
            header: header(self.rev),
            watch_id: req.watch_id,
            created: true,
            ..Default::default()
        };
        if first {
            tx.send(res.clone());
        }
        let floor = self.floor(&req.key);
        if req.start_revision != 0 && (cross || req.start_revision <= floor) {
            res.created = false;
            res.canceled = true;
            res.compact_revision = floor.max(1);
            tx.send(res);
            return;
        }
        let p = index(&req);
        let w = Watch { req, tx };
        if w.req.start_revision > 0 {
            let events = self.events(w.req.start_revision);
            for batch in events.chunk_by(|a, b| {
                a.kv.as_ref().unwrap().mod_revision == b.kv.as_ref().unwrap().mod_revision
            }) {
                if let Some(Dispatch(tx, d)) =
                    w.dispatch(batch[0].kv.as_ref().unwrap().mod_revision, batch)
                {
                    if !tx.deliver(d) {
                        return;
                    }
                }
            }
        }
        self.hub.lengths.insert(p.len());
        self.hub.prefixes.entry(p).or_default().push(w)
    }

    pub fn cancel(&mut self, tx: &Sink, id: i64) {
        self.hub.prefixes.retain(|_, v| {
            v.retain(|w| !w.tx.tx.same_channel(&tx.tx) || (id >= 0 && w.req.watch_id != id));
            !v.is_empty()
        });
        self.hub.lengths = self.hub.prefixes.keys().map(Vec::len).collect()
    }

    pub fn capture(&self) -> Captured {
        Captured {
            intent: self.intent.clone(),
            events: self
                .all()
                .flat_map(|h| &h.versions)
                .map(|v| (v.order, v.event.clone()))
                .collect(),
            image: Image {
                membership: None,
                internal: HashMap::new(),
                generations: self
                    .leases
                    .iter()
                    .map(|(&id, l)| (id, l.generation()))
                    .collect(),
                rev: self.rev,
                floor: self.floor,
                events: vec![],
                leases: self
                    .leases
                    .iter()
                    .map(|(&id, l)| LeaseGrantRequest { id, ttl: l.ttl })
                    .collect(),
                floors: HashMap::new(),
            },
            floors: self
                .buckets
                .iter()
                .map(|(k, b)| (k.clone(), b.floor))
                .collect(),
        }
    }

    pub fn restore(&mut self, img: Image) {
        let mut s = Self::new(self.retain);
        s.intent = img
            .internal
            .get(INTENT_KEY)
            .map(|data| ReconfigIntent::decode(data.as_slice()).unwrap());
        s.rev = img.rev;
        s.floor = img.floor;
        for (k, r) in img.floors {
            s.buckets.entry(k.into()).or_default().floor = r
        }
        for (order, e) in img.events.into_iter().enumerate() {
            let x = e.kv.as_ref().unwrap();
            let k = &x.key;
            if let Some((ks, _)) = split(k) {
                let b = s.buckets.entry(ks.into()).or_default();
                if x.mod_revision > b.floor && b.revisions.back() != Some(&x.mod_revision) {
                    b.revisions.push_back(x.mod_revision)
                }
            }
            s.history(k).versions.push(Version {
                order,
                event: Arc::new(e),
            })
        }
        for l in img.leases {
            let lease = Lease::new(l.ttl);
            if let Some(&generation) = img.generations.get(&l.id) {
                lease.generation.store(generation, Ordering::Relaxed);
            }
            s.leases.insert(l.id, lease);
        }
        let mut leases = std::mem::take(&mut s.leases);
        for kv in s
            .all()
            .filter_map(|h| h.get(s.rev))
            .filter(|x| x.lease != 0)
        {
            leases
                .get_mut(&kv.lease)
                .unwrap()
                .keys
                .insert(kv.key.clone());
        }
        s.leases = leases;
        for w in std::mem::take(&mut self.hub.prefixes)
            .into_values()
            .flatten()
        {
            let mut req = w.req;
            req.start_revision = req.start_revision.max(self.rev + 1);
            s.watch(req, w.tx, false, false)
        }
        *self = s
    }
}

pub struct Captured {
    intent: Option<ReconfigIntent>,
    floors: Vec<(Arc<str>, i64)>,
    events: Vec<(usize, Arc<Event>)>,
    image: Image,
}

impl Captured {
    pub fn raft_image(mut self, membership: Membership) -> Image {
        self.image.membership = Some(membership);
        if let Some(intent) = self.intent.take() {
            self.image
                .internal
                .insert(INTENT_KEY.into(), intent.encode_to_vec());
        }
        self.image()
    }

    fn image(mut self) -> Image {
        self.events
            .sort_by_key(|(order, e)| (e.kv.as_ref().unwrap().mod_revision, *order));
        self.image.floors = self
            .floors
            .into_iter()
            .map(|(k, r)| (k.to_string(), r))
            .collect();
        self.image.events = self.events.into_iter().map(|(_, e)| (*e).clone()).collect();
        self.image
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
    assert!(s.events(0).is_empty());
    c.op = Some(put(0));
    s.apply(&c, true, &mut vec![]).unwrap();
    let captured = s.capture();
    assert!(Arc::ptr_eq(&captured.events[0].1, &s.events(0)[0]));
    assert!(Arc::ptr_eq(
        &captured.floors[0].0,
        s.buckets.keys().next().unwrap()
    ));
    let img = captured.image();
    s.restore(Image::decode(img.encode_to_vec().as_slice()).unwrap());
    assert_eq!(s.capture().image(), img)
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert_eq!(state.rev, 1);
        assert!(state.select(INTENT_KEY.as_bytes(), &[], 1).is_empty());
        assert!(state.capture().image().internal.is_empty());
        let data = state
            .capture()
            .raft_image(Membership::default())
            .encode_to_vec();
        let mut restored = Shard::new(2);
        restored.restore(Image::decode(data.as_slice()).unwrap());
        assert_eq!(restored.intent, cmd.intent);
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
    fn expiration_skips_renewed_lease_after_snapshot() {
        let mut s = Shard::new(0);
        let mut batch = Command::default();
        for id in [1, 2] {
            let mut c = put(&[id as u8], id);
            c.grants.push(LeaseGrantRequest { id, ttl: 10 });
            assert!(s.apply(&c, false, &mut vec![]).unwrap().is_empty());
            batch.revoke.push(id);
            batch.expected_gen.insert(id, s.leases[&id].generation());
        }
        let renew = Command {
            lookup: Some(LeaseTimeToLiveRequest { id: 1, keys: false }),
            renew: true,
            ..Default::default()
        };
        s.apply(&renew, false, &mut vec![]).unwrap();
        s.restore(s.capture().image());
        s.apply(&batch, false, &mut vec![]).unwrap();
        assert!(s.leases[&1].keys.contains(&vec![1]));
        assert_eq!(s.select(&[1], &[], s.rev).len(), 1);
        assert!(!s.leases.contains_key(&2));
        assert!(s.select(&[2], &[], s.rev).is_empty());
        batch.expected_gen.clear();
        s.apply(&batch, true, &mut vec![]).unwrap();
        assert!(s.select(&[1], &[], s.rev).is_empty());
    }

    #[test]
    fn lease_index_tracks_moves_detaches_and_deletes() {
        let mut s = Shard::new(0);
        for id in [1, 2] {
            let mut c = put(b"a", id);
            c.grants.push(LeaseGrantRequest { id, ttl: 30 });
            s.apply(&c, true, &mut vec![]).unwrap();
        }
        assert!(s.leases[&1].keys.is_empty());
        assert!(s.leases[&2].keys.contains(b"a".as_slice()));
        s.apply(&put(b"a", 0), true, &mut vec![]).unwrap();
        assert!(s.leases[&2].keys.is_empty());
        s.apply(&put(b"b", 1), true, &mut vec![]).unwrap();
        let delete = Command {
            op: Some(RequestOp {
                request_delete_range: Some(DeleteRangeRequest {
                    key: b"b".into(),
                    range_end: b"c".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        s.apply(&delete, false, &mut vec![]).unwrap();
        assert!(s.leases[&1].keys.is_empty());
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
                assert!(s.events(0).is_empty());
            } else {
                assert_eq!(result, Ok(vec![]));
                assert_eq!(s.rev, 2);
            }
        }
    }

    #[test]
    fn watches_share_committed_events_until_encoding() {
        let mut s = Shard::new(1);
        let c = put(b"x", 0);
        s.apply(&c, false, &mut vec![]).unwrap();
        let (tx, mut rx) = Sink::channel();
        for watch_id in [1, 2] {
            s.watch(
                WatchCreateRequest {
                    key: b"x".into(),
                    watch_id,
                    prev_kv: watch_id == 2,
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
        let first = rx.try_recv().unwrap();
        let second = rx.try_recv().unwrap();
        assert!(Arc::ptr_eq(&first.events[0], &second.events[0]));
        for d in [first, second] {
            let response = WatchResponse::decode(d.encode().as_slice()).unwrap();
            assert_eq!(response.events[0].prev_kv.is_some(), response.watch_id == 2);
        }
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
