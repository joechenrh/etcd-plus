# etcd-plus production readiness

All three members ran on one Linux host over loopback. The tests cover TiDB's metadata operations and selected failures. Before broad cutover, validate multi-host latency, long-term memory use, disk stalls and partitions, and address authentication and tenant RBAC.

## Density comparison

The [2026-12-21 run](eval-rust.json) of `scripts/eval_rust.sh` used two CPUs per member and CPUs 6–15 for the probe. Each 15-second case ran against a fresh three-member cluster. The `perks` cases used one client per keyspace and 500 CAS/s. The `multiks` cases shared 32 clients and prefix watches, targeting 1,500 CAS/s at 4,000 keyspaces and 2,000 CAS/s at 8,000 and 10,000. The full rerun reported zero errors and one watch event per successful CAS in all ten cases. The first attempt failed at 10,000 keyspaces as described below.

RSS and CPU time cover all three members. Latencies are p99 in milliseconds.

| Workload | Server | Reads | CAS ops | Peak RSS (MiB) | CPU (s) | Read | CAS | Watch | Revoke burst (ms) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| perks-2000 | etcd | 30,000 | 7,500 | 1,282.2 | 31.25 | 9.94 | 8.66 | 8.75 | 19.94 |
| perks-2000 | etcd-plus | 30,000 | 7,500 | 224.1 | 13.64 | 1.80 | 356.18 | 356.63 | 8.86 |
| perks-4000 | etcd | 60,000 | 7,500 | 2,423.0 | 38.20 | 11.65 | 11.36 | 11.53 | 16.99 |
| perks-4000 | etcd-plus | 60,000 | 7,500 | 411.0 | 18.56 | 1.56 | 316.22 | 315.38 | 16.80 |
| multiks-4000 | etcd | 60,000 | 22,500 | 280.6 | 49.36 | 18.11 | 16.77 | 16.68 | 56.52 |
| multiks-4000 | etcd-plus | 60,000 | 22,500 | 119.1 | 44.05 | 10.91 | 364.06 | 366.78 | 17.49 |
| multiks-8000 | etcd | 120,000 | 30,000 | 409.7 | 52.41 | 36.57 | 34.16 | 60.88 | 154.47 |
| multiks-8000 | etcd-plus | 120,000 | 30,000 | 174.5 | 51.46 | 27.69 | 263.44 | 264.49 | 46.27 |
| multiks-10000 | etcd | 150,000 | 30,000 | 397.0 | 53.07 | 76.41 | 108.18 | 118.45 | 167.86 |
| multiks-10000 | etcd-plus | 150,000 | 30,000 | 197.4 | 59.04 | 9.99 | 275.58 | 297.92 | 41.58 |

At 4,000 dedicated clients, etcd-plus used 411.0 MiB of peak RSS against 2,423.0 MiB for etcd. It used 51% less CPU time. Across all five cases in the rerun, etcd-plus had lower read p99 and higher CAS and watch p99. Latencies varied on this shared host. At 8,000 keyspaces, etcd-plus CAS p99 rose from 33.7 ms in the first run to 263.4 ms in the second. The soak and fault results below come from earlier runs.

The first P1 run failed at 10,000 shared-client keyspaces. The probe connected to etcd-plus logged HTTP/2 `GOAWAY` with `ENHANCE_YOUR_CALM` and `too_many_data_frames`. The probe recorded 268 CAS errors, 29,732 successful CAS operations and 20,842 watch events. The bundled `h2` library sends this error when its connection budget for small DATA frames is exhausted. The table and JSON show the complete second run with the same release binary and settings. Treat 10,000-keyspace reliability as unresolved.

## Sustained load

[60-second soak](eval-soak-rust.json) using `scripts/eval_soak.sh`. Each member had two CPUs, two Tokio workers, 16 shards and 1,000 retained revisions per keyspace. The probe used CPUs 6–15, 4,000 keyspaces, 32 shared connections, demultiplexed watches, 1,500 CAS/s, two reads per keyspace every two seconds and 30-second leases.

The probe computes each write offset from the start to avoid an extra CAS from accumulated rounding. The soak uses `-drain-scheduled` to complete slots due within the 60-second window even if a timer wakes late. The report records elapsed time including that drain. Other benchmarks retain the deadline cutoff.

All 90,000 CAS operations and 240,000 reads succeeded. The probe received 90,000 watch events with zero reported errors. Completion took 60.004 s including drain. Aggregate peak RSS reached 262.2 MiB. Read, CAS and watch p99 were 13.6, 180.8 and 186.3 ms respectively. A low-priority build overlapped part of the soak, so these latencies include host contention.

Samples sum all three members. Disk columns use allocated blocks. Reclaimed segments are cumulative from the Prometheus counter.

| Time (s) | RSS (MiB) | WAL (MiB) | Snapshots (MiB) | Active segments | Reclaimed |
|---:|---:|---:|---:|---:|---:|
| 10 | 102.2 | 48.01 | 0.00 | 3 | 0 |
| 20 | 131.7 | 48.01 | 0.00 | 3 | 0 |
| 30 | 163.3 | 48.01 | 0.00 | 3 | 0 |
| 40 | 179.9 | 48.01 | 0.00 | 3 | 0 |
| 50 | 259.7 | 48.01 | 36.10 | 3 | 3 |
| 60 | 262.2 | 48.01 | 36.10 | 3 | 3 |

The 60-second run writes only 22–23 versions per keyspace. Memory grows as MVCC history fills and the first snapshots are built. A separate retention check used the same release and retention setting with 64 keyspaces, 32 connections, 4,000 CAS/s and 80 seconds of scheduled load. Each keyspace received 5,000 writes, exceeding the history limit fivefold. All 320,000 watch events arrived with zero errors. Aggregate RSS samples stayed between 172.9 and 185.2 MiB from 30 through 80 seconds as six segments were reclaimed. This supports bounded memory over the observed cycles. Longer tests are needed to rule out a slow leak.

## Fault injection

[All four scenarios](eval-faults-rust.json) passed with `scripts/eval_faults.sh`. The probe gave each member two CPUs and set the per-keyspace in-flight limit to 64.

| Scenario | Evidence |
|---|---|
| Rolling SIGKILL | CAS, read and watch cycles completed while each member was down (167, 90 and 115). After 53 retries, all three replicas independently verified the same 1,070 records with zero loss. |
| Simultaneous SIGKILL | Each restarted replica returned all 500 keys including 167 leased keys. Values, lease IDs, creation revisions and modification revisions matched. |
| Same-shard overload | Shard 12 admitted 52,386 requests from A and rejected 79,839 with ResourceExhausted. B completed 545 CAS/read cycles with zero errors and 12.1 ms p99 against a 100 ms limit. |
| 500 leases, TTL 2 s | The `/keyspaces/tidb/` prefix watch delivered 500 distinct DELETE events across 16 shards in 27 shard/revision batches. The last arrived 2,066 ms from the start of lease grants. Reads confirmed all keys were gone. |

An earlier rolling run made no progress during one member's three-second outage. A forward to the lost leader could wait for the entire three-second RPC timeout. The transport now signals disconnects to queued and in-flight callers and discards unsent packets from the old connection. It returns Unavailable so clients can resolve ambiguous writes safely. The regression check holds every peer queue slot, drops the dialer and requires both the blocked request and a subsequent retry to fail within one second.

An earlier isolation run during concurrent builds recorded zero B errors but missed the latency gate at 200.7 ms p99. The isolated reruns retained the original threshold. Reserve the host for performance comparisons.

## Replication and recovery after P1

A leader batches bound lease renewals from one worker input batch into one Raft entry per shard. Each renewal still needs quorum and advances the lease generation on every replica. Mixed-version operation with older binaries is unverified.

Checkpoint capture shares immutable events and keyspace names. Background tasks encode checkpoints and outgoing snapshots. Each shard can retain one encoded image and reuse it when the applied index matches. The cache adds memory proportional to the encoded images.

Shard 0 commits the target membership before any voter changes. Its leader checks for unfinished changes every 250 ms and retries through each shard leader. Convergence requires quorum on the affected shards. The internal intent survives Raft snapshots and stays out of client KV, watches and exported backups. `reconciles_interrupted_membership_change` verified that a removal applied only on shard 0 completed on two other shards without a client retry.

A watch stream that fills its 1,024-response queue closes with `ResourceExhausted`. Single-shard consumers can resume from the last processed revision plus one while history is retained. Cross-shard prefix watches are live only and require resynchronization after a disconnect.

## Operations

- [x] Client and peer mTLS, certificate rotation, HTTPS stats and Prometheus metrics passed `mtls_rotation_and_metrics`. Invalid initial credentials were rejected.
- [x] `dynamic_member_replacement_under_load` passed removal, addition and snapshot installation on a fresh joiner under load. Local reads on the restarted joiner recovered data from all four shards.
- [x] Formatting, Clippy with warnings denied, 19 Rust unit tests, 4 integration tests, `go test -race ./...` and `go vet ./...` passed.
- [x] `scripts/eval_backup_s3.sh` backed up to MinIO in 53 ms and restored into three empty directories. The manifest matched. The probe verified 300 regular keys, 100 leased keys, revisions, leases, CAS and Watch.
- [x] On fresh three-member clusters, `diffprobe` matched embedded etcd v3.5.10 on 113/113 checks through each of nodes 1 and 2 with 16 shards. Both endpoints also passed 113/113 with a single shard. Leader metrics confirmed node 1 led that shard and node 2 was a follower.
