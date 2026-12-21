# etcd-plus production readiness

All three members ran on one Linux host over loopback. The tests cover TiDB's metadata operations and selected failures. Before broad cutover, validate multi-host latency, long-term memory use, disk stalls and partitions, and address authentication and tenant RBAC.

## Density comparison

The [2026-12-21 run](eval-rust.json) of `scripts/eval_rust.sh` used two CPUs per member and CPUs 6–15 for the probe. Each 15-second case ran against a fresh three-member cluster. The `perks` cases used one client per keyspace and 500 CAS/s. The `multiks` cases shared 32 clients and prefix watches, targeting 1,500 CAS/s at 4,000 keyspaces and 2,000 CAS/s at 8,000 and 10,000. The probe reported zero errors and one watch event per successful CAS in all ten runs.

RSS and CPU time cover all three members. Latencies are p99 in milliseconds.

| Workload | Server | Reads | CAS ops | Peak RSS (MiB) | CPU (s) | Read | CAS | Watch | Revoke burst (ms) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| perks-2000 | etcd | 30,000 | 7,500 | 1,277.3 | 29.74 | 161.37 | 301.45 | 301.44 | 20.76 |
| perks-2000 | etcd-plus | 30,000 | 7,500 | 228.0 | 13.91 | 36.41 | 385.05 | 384.16 | 13.19 |
| perks-4000 | etcd | 60,000 | 7,500 | 2,426.3 | 37.97 | 78.57 | 210.96 | 210.96 | 21.57 |
| perks-4000 | etcd-plus | 60,000 | 7,500 | 416.9 | 19.26 | 2.57 | 8.85 | 10.35 | 10.97 |
| multiks-4000 | etcd | 60,000 | 22,500 | 281.0 | 44.99 | 47.72 | 57.24 | 67.85 | 72.41 |
| multiks-4000 | etcd-plus | 60,000 | 22,500 | 110.1 | 38.20 | 17.19 | 31.33 | 36.08 | 31.86 |
| multiks-8000 | etcd | 119,976 | 30,000 | 370.1 | 47.64 | 147.03 | 135.03 | 142.53 | 170.05 |
| multiks-8000 | etcd-plus | 120,000 | 29,999 | 179.4 | 50.17 | 41.55 | 57.68 | 71.97 | 37.76 |
| multiks-10000 | etcd | 149,946 | 30,000 | 491.2 | 44.46 | 687.90 | 641.77 | 665.14 | 251.48 |
| multiks-10000 | etcd-plus | 150,000 | 30,000 | 231.3 | 53.84 | 132.88 | 476.44 | 502.50 | 50.68 |

At 4,000 dedicated clients, etcd-plus used 416.9 MiB of peak RSS against 2,426.3 MiB for etcd. At 2,000 dedicated clients, etcd-plus had higher CAS and watch p99 despite lower CPU time and RSS. At 8,000 and 10,000 shared-client keyspaces, etcd-plus used more CPU time than etcd. These are single runs on a shared host. The soak and fault results below come from earlier runs.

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

## P0 compatibility

Bound lease renewals now go through Raft so every replica checks expiration against the same generation. Renewals require quorum and add WAL traffic. Older binaries do not understand replicated renewals or generation checks. Mixed-version operation is unverified.

A watch stream that fills its 1,024-response queue closes with `ResourceExhausted`. Single-shard consumers can resume from the last processed revision plus one while history is retained. Cross-shard prefix watches are live only and require resynchronization after a disconnect.

## Operations

- [x] Client and peer mTLS, certificate rotation, HTTPS stats and Prometheus metrics passed `mtls_rotation_and_metrics`. Invalid initial credentials were rejected.
- [x] `dynamic_member_replacement_under_load` passed removal, addition and snapshot installation on a fresh joiner under load.
- [x] Formatting, Clippy with warnings denied, 15 Rust unit tests, 4 integration tests, `go test -race ./...` and `go vet ./...` passed.
- [x] `scripts/eval_backup_s3.sh` backed up to MinIO in 53 ms and restored into three empty directories. The manifest matched. The probe verified 300 regular keys, 100 leased keys, revisions, leases, CAS and Watch. Fresh clusters matched embedded etcd v3.5.10 on 113/113 differential checks each through members 1 and 2.
