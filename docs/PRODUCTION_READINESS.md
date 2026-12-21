# etcd-plus production readiness

All three members ran on one Linux host over loopback. The tests cover TiDB's metadata operations and selected failures. Before broad cutover, validate multi-host latency, long-term memory use, disk stalls and partitions, and address authentication and tenant RBAC.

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

## Operations

- [x] Client and peer mTLS, certificate rotation, HTTPS stats and Prometheus metrics passed `mtls_rotation_and_metrics`. Invalid initial credentials were rejected.
- [x] `dynamic_member_replacement_under_load` passed removal, addition and snapshot installation on a fresh joiner under load.
- [x] Formatting, Clippy with warnings denied, 9 Rust unit tests, 3 integration tests and `go test -race ./...` passed.
- [x] `scripts/eval_backup_s3.sh` backed up to MinIO in 53 ms and restored into three empty directories. The manifest matched. The probe verified 300 regular keys, 100 leased keys, revisions, leases, CAS and Watch. Fresh clusters matched embedded etcd v3.5.10 on 113/113 differential checks each through members 1 and 2.
