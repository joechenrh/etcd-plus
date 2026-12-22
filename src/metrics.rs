use std::{
    fmt::Write,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    time::Instant,
};

const BOUNDS: [f64; 16] = [
    0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1., 2.5, 5.,
    10.,
];
#[derive(Default)]
pub struct Histogram {
    buckets: [AtomicU64; 17],
    nanos: AtomicU64,
}
impl Histogram {
    pub fn observe(&self, start: Instant) {
        let elapsed = start.elapsed();
        self.nanos.fetch_add(elapsed.as_nanos() as u64, Relaxed);
        let i = BOUNDS.partition_point(|b| *b < elapsed.as_secs_f64());
        self.buckets[i].fetch_add(1, Relaxed);
    }

    fn render(&self, out: &mut String, name: &str, method: Option<&str>) {
        let labels = method
            .map(|m| format!("method=\"{m}\","))
            .unwrap_or_default();
        let mut count = 0;
        for (i, b) in self.buckets.iter().enumerate() {
            count += b.load(Relaxed);
            let le = BOUNDS
                .get(i)
                .map_or_else(|| "+Inf".into(), ToString::to_string);
            writeln!(
                out,
                "etcd_plus_{name}_bucket{{{labels}le=\"{le}\"}} {count}"
            )
            .unwrap();
        }
        let labels = method
            .map(|m| format!("{{method=\"{m}\"}}"))
            .unwrap_or_default();
        writeln!(out, "etcd_plus_{name}_count{labels} {count}").unwrap();
        writeln!(
            out,
            "etcd_plus_{name}_sum{labels} {}",
            self.nanos.load(Relaxed) as f64 / 1e9
        )
        .unwrap();
    }
}

const METHODS: [&str; 16] = [
    "Range",
    "Put",
    "DeleteRange",
    "Txn",
    "Compact",
    "LeaseGrant",
    "LeaseRevoke",
    "LeaseKeepAlive",
    "LeaseTimeToLive",
    "LeaseLeases",
    "MemberList",
    "MemberAdd",
    "MemberRemove",
    "Watch",
    "Alarm",
    "Unknown",
];
const CODES: [&str; 17] = [
    "OK",
    "Canceled",
    "Unknown",
    "InvalidArgument",
    "DeadlineExceeded",
    "NotFound",
    "AlreadyExists",
    "PermissionDenied",
    "ResourceExhausted",
    "FailedPrecondition",
    "Aborted",
    "OutOfRange",
    "Unimplemented",
    "Internal",
    "Unavailable",
    "DataLoss",
    "Unauthenticated",
];

#[derive(Default)]
struct Rpc {
    duration: Histogram,
    errors: [AtomicU64; CODES.len()],
}
static RPC: std::sync::LazyLock<[Rpc; METHODS.len()]> = std::sync::LazyLock::new(Default::default);
pub fn observe_rpc(path: &str, start: Instant, code: u8) {
    let method = path.rsplit('/').next().unwrap();
    let rpc = &RPC[METHODS
        .iter()
        .position(|m| *m == method)
        .unwrap_or(METHODS.len() - 1)];
    rpc.duration.observe(start);
    if code != 0 {
        rpc.errors[code as usize].fetch_add(1, Relaxed);
    }
}

pub static WAL_SYNC: std::sync::LazyLock<Histogram> = std::sync::LazyLock::new(Default::default);
pub static SEGMENTS: AtomicU64 = AtomicU64::new(0);
pub static RECLAIMED: AtomicU64 = AtomicU64::new(0);
pub static S3_CHECKPOINTS: [AtomicU64; 2] = [AtomicU64::new(0), AtomicU64::new(0)];
pub static SNAPSHOTS: [AtomicU64; 2] = [AtomicU64::new(0), AtomicU64::new(0)];
pub static CHANGES: AtomicU64 = AtomicU64::new(0);
pub static WATCHES: AtomicU64 = AtomicU64::new(0);
pub static REJECTIONS: AtomicU64 = AtomicU64::new(0);

pub static COLD_PACKS_DELETED: AtomicU64 = AtomicU64::new(0);
pub static COLD_PACKS_COMPACTED: AtomicU64 = AtomicU64::new(0);
pub static COLD_KEYSPACES: AtomicU64 = AtomicU64::new(0);
pub static COLD_EVICTIONS: AtomicU64 = AtomicU64::new(0);
pub static COLD_REHYDRATE_INFLIGHT: AtomicU64 = AtomicU64::new(0);
pub static COLD_REHYDRATIONS: AtomicU64 = AtomicU64::new(0);

pub fn render(leaders: usize) -> String {
    let mut out = String::from("# TYPE etcd_plus_rpc_duration_seconds histogram\n");
    for (method, rpc) in METHODS.iter().zip(RPC.iter()) {
        rpc.duration
            .render(&mut out, "rpc_duration_seconds", Some(method));
    }
    out.push_str("# TYPE etcd_plus_rpc_errors_total counter\n");
    for (method, rpc) in METHODS.iter().zip(RPC.iter()) {
        for (code, n) in CODES.iter().zip(&rpc.errors).skip(1) {
            let value = n.load(Relaxed);
            if value > 0 {
                writeln!(
                    out,
                    "etcd_plus_rpc_errors_total{{method=\"{method}\",code=\"{code}\"}} {value}"
                )
                .unwrap();
            }
        }
    }
    out.push_str("# TYPE etcd_plus_wal_sync_duration_seconds histogram\n");
    WAL_SYNC.render(&mut out, "wal_sync_duration_seconds", None);
    for (name, counters) in [
        ("snapshots", &SNAPSHOTS),
        ("s3_checkpoints", &S3_CHECKPOINTS),
    ] {
        writeln!(out, "# TYPE etcd_plus_{name}_total counter").unwrap();
        for (result, n) in ["ok", "error"].iter().zip(counters) {
            writeln!(
                out,
                "etcd_plus_{name}_total{{result=\"{result}\"}} {}",
                n.load(Relaxed)
            )
            .unwrap();
        }
    }
    for (name, kind, value) in [
        (
            "cold_packs_deleted_total",
            "counter",
            COLD_PACKS_DELETED.load(Relaxed),
        ),
        (
            "cold_packs_compacted_total",
            "counter",
            COLD_PACKS_COMPACTED.load(Relaxed),
        ),
        ("cold_keyspaces", "gauge", COLD_KEYSPACES.load(Relaxed)),
        (
            "cold_evictions_total",
            "counter",
            COLD_EVICTIONS.load(Relaxed),
        ),
        (
            "cold_rehydrations_total",
            "counter",
            COLD_REHYDRATIONS.load(Relaxed),
        ),
        (
            "cold_rehydrate_inflight",
            "gauge",
            COLD_REHYDRATE_INFLIGHT.load(Relaxed),
        ),
        ("wal_segments", "gauge", SEGMENTS.load(Relaxed)),
        (
            "wal_reclaimed_segments_total",
            "counter",
            RECLAIMED.load(Relaxed),
        ),
        ("leader_changes_total", "counter", CHANGES.load(Relaxed)),
        ("leader_shards", "gauge", leaders as u64),
        ("watch_streams", "gauge", WATCHES.load(Relaxed)),
        (
            "keyspace_quota_rejections_total",
            "counter",
            REJECTIONS.load(Relaxed),
        ),
    ] {
        writeln!(
            out,
            "# TYPE etcd_plus_{name} {kind}\netcd_plus_{name} {value}"
        )
        .unwrap();
    }
    out
}
