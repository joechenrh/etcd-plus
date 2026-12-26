# etcd-plus

**High-density, multi-keyspace, etcd v3-compatible metadata server in Rust.**

[etcd-plus](https://github.com/joechenrh/etcd-plus) replaces a single-Raft-group etcd cluster for multi-tenant metadata workloads where thousands of independent keyspaces share the same cluster hardware. By sharding keyspaces across independent `raft-rs` groups, sharing a preallocated `fdatasync` WAL, and terminating gRPC on an event-driven `tokio + h2` runtime, `etcd-plus` fits far more connections and keyspaces onto the same 3-node footprint.

- **High connection & tenant density:** At 12,000 TCP connections (4,000 dedicated clients), `etcd-plus` uses **83% less peak RSS** (421 MiB vs 2,412 MiB, **5.7× density**) and **51% less server CPU** (260 vs 531 µs/op) than etcd v3.5.10.
- **Multi-keyspace isolation & horizontal scale:** Hosts 10,000+ concurrent keyspaces across independent Raft shards with per-keyspace in-flight write quotas; scales beyond 3 nodes via `--replication-factor`, Shard 0 topology routing, and online replica migration (`/admin/rebalance`).
- **S3-backed cold tiering & checkpoints:** Optionally packs idle keyspaces to S3/MinIO (`--cold-idle-sec`) leaving ~48-byte memory stubs with single-flight `Range GET` rehydration, plus async S3 shard checkpoints and full-cluster `--s3-restore`.
- **etcd v3 compatibility:** Passes **113/113 differential checks** against embedded etcd v3.5.10 through both leader and follower endpoints (transparent forwarding).
- **Production ops built in:** Client TLS & peer mTLS with certificate hot-reload, Prometheus `/metrics`, dynamic `MemberAdd`/`MemberRemove`/`--join` with shard-0 auto-reconciliation, and S3/MinIO backup & clean-cluster restore (`metabackup`).

---

## Multi-Keyspace Semantics & Scope

`etcd-plus` is designed for **multi-keyspace** clusters where each tenant's keys live under `/keyspaces/tidb/<keyspace_id>/...` (all other keys route to shard `0`).

| Capability | Behavior in `etcd-plus` |
|---|---|
| **Concurrent keyspaces** | Supported (verified up to 10,000 keyspaces on 3×2-CPU nodes) |
| **KV / Txn / DeleteRange / Lease** | Atomic & linearizable **within a single keyspace / shard**; cross-shard `Range`, `DeleteRange`, and `Txn` return `InvalidArgument` |
| **Live Watch** | Supports both **single-keyspace** watches (with historical `StartRevision` replay) and **cross-keyspace live prefix** watches (e.g. `/keyspaces/tidb/` with `StartRevision == 0`) |
| **Revisions & Compaction** | Monotonic **per shard** (not a global cross-shard sequence); explicit `Compact` targets shard `0`, while automatic per-shard history compaction runs on every shard |
| **Current gaps** | Auth/RBAC and multi-host / multi-day soak testing are not yet implemented — see [docs/PRODUCTION_READINESS.md](docs/PRODUCTION_READINESS.md) |

---

## Architecture

Every node runs the same single-process Rust binary (`etcd-plus`). Clients can connect to any node; follower nodes transparently forward requests over persistent multiplexed peer streams.

```text
                   etcd v3 clients (KV / Txn / Watch / Lease)
                                       │
                           gRPC over Tokio + h2 (epoll)
                                       │
                      /keyspaces/tidb/<ks_id>/...  ──►  FNV-1a(<ks_id>) % N
                                       │
                  ┌────────────────────┼────────────────────┐
                  ▼                    ▼                    ▼
             raft-rs 0            raft-rs 1      ...   raft-rs 15   ◄──► Peer Raft / RPC
                  │                    │                    │            (separate channels)
                  └────────────────────┼────────────────────┘
                                       ▼
                        Shared Preallocated WAL (16 MiB)
                       Dedicated OS Thread Group fdatasync
                                       │
                           Apply Committed Entries
                                       ▼
                     Two-Level Keyspace MVCC (Arc<KeyValue>)
                     Bounded Zero-Clone Watch + Async Snapshots
```

### Key Design Choices
1. **Multi-Raft on the same 3 nodes (16 shards by default):** Leaders are spread evenly across all 3 nodes so every replica contributes read/write capacity, while Raft consensus traffic uses a dedicated high-priority peer channel isolated from forwarded client RPCs.
2. **Shared preallocated WAL + async Ready pipeline:** All shards share one segmented 16 MiB `fallocate`-preallocated WAL flushed on a dedicated OS thread with `fdatasync`. Workers use `raft-rs` async Ready (`advance_append_async` / `on_persist_ready`) so Raft workers never block on disk sync and naturally coalesce writes across shards.
3. **0-RTT leader lease reads & serializable follower reads:** Leaders with fresh quorum confirmation serve linearizable reads directly from `RwLock`-guarded two-level keyspace MVCC buckets without a network `ReadIndex`; `RangeRequest.serializable` reads execute locally on followers.
4. **Lazy lease binding & zero-WAL leader renewals:** Unattached leases live in memory with zero WAL writes; the first attaching `Put`/`Txn` binds the lease to its keyspace shard. Bound `LeaseKeepAlive` renewals run on the shard leader with zero Raft/WAL writes, serialized against leader-driven expiration via an atomic `expiring` fence.
5. **Bounded zero-clone watch fan-out:** Committed events are shared via `Arc<Event>` and dispatched after releasing the shard write lock into bounded per-stream queues (`1,024` responses; slow consumers are closed with `ResourceExhausted`).
6. **S3 cold tiering & async checkpoints (`object_store`):** Idle keyspaces without active leases are packed into immutable S3 objects and replaced by ~48-byte `ColdStub`s, rehydrated on demand via single-flight `Range GET` bounded by `--cold-max-rehydrate` with CRC32 checks; background GC deletes dead packs and compacts packs below 25% live bytes. Shard leaders asynchronously upload shared S3 checkpoints (`checkpoints/shard-{shard}/latest.snap`) for full-cluster `--s3-restore`.
7. **Horizontal scaling & online shard rebalance:** Setting `--replication-factor` (e.g. `3` on a 6-node cluster) hosts only assigned data shards per node, persists the placement table on Shard 0 (`/admin/topology`), transparently forwards non-local shard requests across nodes, and supports online replica migration (`POST /admin/rebalance`) via `AddVoter -> catch-up -> RemoveVoter`.

---

## Benchmarks

Measured on a single Linux host with **3 server nodes × 2 CPUs each** (`taskset -c 0-1`, `2-3`, `4-5`) and `densityprobe` on CPUs `6–15`, 15 s steady state, 0 errors across all runs ([docs/eval-rust.json](docs/eval-rust.json)):

| Workload | Metric | etcd v3.5.10 | etcd-plus | Delta |
|---|---|---:|---:|---:|
| **Dedicated 4,000 clients**<br>(`perks-4000`, 12,000 TCP, 500 CAS/s) | Peak RSS | 2,412 MiB | **421 MiB** | **-83% (5.7×)** |
| | Server CPU | 531 µs/op | **260 µs/op** | **-51% (2.0×)** |
| | Read p99 | 149.7 ms | **2.5 ms** | **60× faster** |
| | CAS p50 / p99 | 1.3 / 122.6 ms | **0.7** / 143.0 ms | **1.9× faster p50** |
| **Shared 10,000 keyspaces**<br>(`multiks-10000`, 32 conns, 2,000 CAS/s, 1k revoke) | Peak RSS | 395 MiB | **189 MiB** | **-52% (2.1×)** |
| | Read p50 / p99 | 6.9 / 138.8 ms | **0.3 / 6.1 ms** | **23× p50, 23× p99** |
| | CAS p50 / p99 | 5.0 / 206.2 ms | **1.1 / 179.1 ms** | **4.5× p50, -13% p99** |
| | Revoke storm (1,000) | 128 ms | **38 ms** | **3.4× faster** |

> See [docs/PRODUCTION_READINESS.md](docs/PRODUCTION_READINESS.md) for all five workloads, 60-second soak results, and 4 fault-injection scenarios (`rolling`, `crash`, `isolation`, `expiry` — all passing in [docs/eval-faults-rust.json](docs/eval-faults-rust.json)).

---

## Quick Start

### Prerequisites
- Linux (x86_64/arm64) with stable Rust toolchain and a C compiler
- Go 1.23.12+ (only for the companion ops & verification tools in `cmd/`)

### Build
```bash
git clone https://github.com/joechenrh/etcd-plus.git
cd etcd-plus
make build build-tools
```

### Run a 3-Node Cluster
```bash
mkdir -p runs
dir=$(mktemp -d runs/cluster.XXXXXX)
peers=1=127.0.0.1:23801,2=127.0.0.1:23802,3=127.0.0.1:23803
clients=1=127.0.0.1:23791,2=127.0.0.1:23792,3=127.0.0.1:23793
pids=()
for i in 1 2 3; do
  bin/etcd-plus --id "$i" --data-dir "$dir/node$i" \
    --peers "$peers" --client-peers "$clients" \
    --listen-peer "127.0.0.1:2380$i" --listen-client "127.0.0.1:2379$i" \
    --stats-addr "127.0.0.1:2390$i" >"$dir/node$i.log" 2>&1 &
  pids+=("$!")
done
```

### Verify, Scrape Metrics & Backup/Restore
Run `diffprobe` only against a disposable cluster (it writes test keys and compacts shard 0):
```bash
bin/diffprobe -endpoint 127.0.0.1:23791
curl -fsS http://127.0.0.1:23901/metrics

# Backup to local directory (or S3/MinIO via -s3-endpoint / -s3-bucket / -prefix)
bin/metabackup backup -admin-addr 127.0.0.1:23901 -local-dir "$dir/backup"

kill "${pids[@]}" && wait
bin/metabackup restore -local-dir "$dir/backup" -voters 1,2,3 \
  -data-dirs "$dir/restored1,$dir/restored2,$dir/restored3"
```

### Enable S3 Cold Tiering & Async Checkpoints
For MinIO or static AWS credentials, set both `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, plus `AWS_SESSION_TOKEN` for temporary credentials. Leave both keys unset to use the AWS credential chain in `object_store`, including IRSA or an EC2 instance role.

These flags enable cold tiering (with bounded rehydration and automatic pack GC/compaction) and leader-only asynchronous shared shard checkpoints on local MinIO:
```bash
--s3-endpoint http://127.0.0.1:29000 --s3-bucket etcd-plus --s3-prefix prod \
--cold-idle-sec 300 --cold-max-rehydrate 16 --checkpoint-interval 5000
```
Use `--s3-restore` only for **full-cluster cold disaster recovery** with clean data directories. Shard 0’s checkpoint determines which data shards each member restores when it contains a topology.

For a single disk replacement on a live cluster, rebalance data shards off the old member in sparse clusters, then use `MemberRemove` and `MemberAdd`. Start the replacement with its new member ID and `--join` to preserve Raft quorum durability.

### Scale Beyond 3 Nodes & Rebalance Shards Online
Set `--replication-factor` (e.g. `3` on a 6-node cluster) so each node hosts Shard 0 plus only its assigned data shards while transparently forwarding non-local shard requests:
```bash
--shards 32 --replication-factor 3
```
Inspect shard placement and migrate a shard replica online (`AddVoter -> catch-up -> RemoveVoter`):
```bash
curl -fsS http://127.0.0.1:23901/admin/topology
curl -fsS -X POST "http://127.0.0.1:23901/admin/rebalance?shard=1&from=1&to=4"
```

### Enable Client, Peer, and Admin TLS
Add the following flags on every member (certificate/key files hot-reload automatically on mtime change; keep `--stats-addr` on a private network):
```bash
--client-tls-cert server.pem --client-tls-key server.key --client-tls-ca ca.pem \
--peer-tls-cert peer.pem --peer-tls-key peer.key --peer-tls-ca ca.pem \
--stats-tls-cert server.pem --stats-tls-key server.key --stats-tls-ca ca.pem
```
The optional `--stats-tls-ca` requires a trusted client certificate for every request on `--stats-addr`, including `/admin/snapshot`, `/admin/rebalance`, and `/metrics`. Omit it for server-only TLS.

See `cargo test --test ops mtls_rotation_and_metrics` for an end-to-end certificate rotation example.

---

## Repository Layout & Development

| Path | Description |
|---|---|
| `src/` | Rust `etcd-plus` server with `multiraft/` (`mod.rs`, `tiering.rs`, `transport.rs`, `coordinator.rs`, `lease_router.rs`), `shard.rs`, `wal.rs`, `s3.rs`, `grpc.rs`, `pb.rs`, `tls.rs`, `metrics.rs`, `main.rs` |
| `tests/` | Integration tests (`ops.rs` + `support/s3.rs`: mTLS rotation, Prometheus metrics, S3 cold tiering & checkpoint restore, dynamic membership, 6-node online shard rebalance) |
| `cmd/metabackup/` | Consistent multi-shard backup & clean-cluster restore CLI (Local / S3 / MinIO SigV4) |
| `cmd/{diffprobe,densityprobe,faultprobe,etcdnode}/` | Differential compatibility, density benchmark, fault-injection, and embedded etcd v3.5.10 baseline tools |
| `scripts/` | Reproducible benchmark, soak, fault-injection, S3 tiering, and MinIO backup verification scripts |
| `docs/` | [PRODUCTION_READINESS.md](docs/PRODUCTION_READINESS.md) and raw JSON evaluation artifacts |

### Common Commands
```bash
make test clippy test-go   # Rust tests, Clippy (-D warnings), Go -race tests & vet
make fmt                   # Format Rust and Go sources
make clean                 # Remove build outputs in bin/

# Reproducible evaluation suite (stop any running cluster first)
export ETCD_PLUS_BIN="$PWD/bin/etcd-plus"
scripts/eval_rust.sh        # 5-workload etcd vs etcd-plus benchmark
scripts/eval_soak.sh        # 60s sustained load & WAL reclamation
scripts/eval_faults.sh      # Rolling SIGKILL, full crash, tenant isolation, lease expiry storm
scripts/eval_s3_tiering.sh  # MinIO cold keyspace pack eviction, Range GET rehydration, S3 checkpoint restore
scripts/eval_backup_s3.sh   # S3/MinIO backup & clean-cluster restore (set MINIO_BIN if not on PATH)
```

## License

[Apache License 2.0](LICENSE)
