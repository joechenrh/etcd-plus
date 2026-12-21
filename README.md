# etcd-plus

[etcd-plus](https://github.com/joechenrh/etcd-plus) is a high-density, etcd v3-compatible metadata service written in Rust. It uses Multi-Raft to spread independent keyspaces across consensus groups while sharing network workers and disk syncs.

On a three-member loopback cluster with 12,000 TCP connections, etcd-plus used **83% less peak RSS** and **51% less server CPU time** than etcd v3.5.10. CAS p99 was 316 ms for etcd-plus and 11 ms for etcd. It matched etcd on **113/113 differential checks** through both the leader and a follower.

The service targets keyspace-local KV, transaction, lease and watch workloads. Transactions must stay within one shard. Revisions are shard-local. The differential suite covers a subset of the v3 API. Review the [production readiness notes](docs/PRODUCTION_READINESS.md) before deploying, especially the limits around authentication, tenant access control and multi-host testing.

## Architecture

Each member runs the same stack. A request can enter through any member.

```text
                   etcd v3 clients
                          |
                 gRPC over Tokio + h2
                          |
             /keyspaces/tidb/<id>/...
                          |
                  FNV-1a on <id>
                          |
          +---------------+---------------+
          |               |               |
      raft-rs 0       raft-rs 1   ...  raft-rs 15  <--> peers
          |               |               |
          +---------------+---------------+
                          |
              shared preallocated WAL
                 batched fdatasync
                          |
             apply committed entries
                          |
             keyspace -> MVCC key history
                          |
                  watches + snapshots
```

- **16 shards by default.** Each Raft group elects its own leader. Two-level MVCC indexes keys within each keyspace, and per-keyspace admission limits bound concurrent work.
- **0-RTT leader lease reads.** A leader with recent quorum confirmation and an applied commit can serve reads without another peer round trip.
- **Lazy lease binding.** The first write attaching a lease determines its shard. Leaders batch concurrent bound renewals per shard.
- **Operations.** Client and peer TLS/mTLS support certificate hot reload. The stats listener serves Prometheus metrics at `/metrics`. Dynamic membership uses `MemberAdd`, `MemberRemove` and `--join` for a new member. The shard 0 leader resumes interrupted voter changes from replicated intent. `metabackup` supports local storage, S3 and MinIO.

## Quick start

Use Linux with a current stable Rust toolchain, a C compiler, `protoc`, Make and Go 1.23.12 or newer for the tools.

```bash
git clone https://github.com/joechenrh/etcd-plus.git
cd etcd-plus
make build build-tools
```

Start a fresh three-node cluster in Bash. Keep the shell open for the remaining commands.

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

Allow a few seconds for elections. Run the differential probe only on a disposable cluster. It writes data and exercises compaction.

```bash
bin/diffprobe -endpoint 127.0.0.1:23791
curl -fsS http://127.0.0.1:23901/metrics
bin/metabackup backup -admin-addr 127.0.0.1:23901 -local-dir "$dir/backup"
kill "${pids[@]}"
wait
bin/metabackup restore -local-dir "$dir/backup" -voters 1,2,3 \
  -data-dirs "$dir/restored1,$dir/restored2,$dir/restored3"
```

Restore into empty directories. To use S3, replace `-local-dir` on both commands with `-s3-endpoint https://s3.example.org -s3-bucket backups -prefix cluster1` and set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`.

### Enable mTLS

For a separate cluster, add these flags to every server invocation. Supply PEM files with the advertised address in the certificate SANs. Peer certificates need both client and server usage.

```bash
--client-tls-cert server.pem --client-tls-key server.key --client-tls-ca ca.pem \
--peer-tls-cert peer.pem --peer-tls-key peer.key --peer-tls-ca ca.pem \
--stats-tls-cert server.pem --stats-tls-key server.key
```

Use a client certificate signed by the configured CA. Keep the stats and snapshot listener private. Its HTTPS configuration provides server authentication only. Run `cargo test --test ops mtls_rotation_and_metrics` for a working certificate rotation example.

## Benchmarks

The [recorded comparison](docs/eval-rust.json) used three members with two CPUs each on one Linux host. Each dedicated client opened three TCP connections. Both servers completed 60,000 reads and 7,500 compare-and-swap (CAS) writes in the 15-second, 4,000-keyspace case.

| Metric at 12,000 connections | etcd v3.5.10 | etcd-plus |
|---|---:|---:|
| Aggregate peak RSS | 2,423.0 MiB | 411.0 MiB |
| Aggregate server CPU | 38.20 s | 18.56 s |
| Read p99 | 11.65 ms | 1.56 ms |
| CAS p99 | 11.36 ms | 316.22 ms |

At 6,000 connections, etcd-plus used 13.64 CPU seconds against etcd’s 31.25. CAS p99 reached 356.2 ms against 8.7 ms. A separate 10,000-keyspace run saw HTTP/2 disconnects and missed watch events. See the [full comparison](docs/PRODUCTION_READINESS.md#density-comparison) for all five workloads.

### Reproduce

Stop the quick-start cluster first. The benchmark scripts use CPUs 0–15, Bash, `taskset`, GNU coreutils, curl, jq and Python 3. Raise the open-file limit for high connection counts. The first three scripts replace their respective JSON reports in `docs/`.

```bash
export ETCD_PLUS_BIN="$PWD/bin/etcd-plus"
scripts/eval_rust.sh       # etcd baseline and etcd-plus, five workloads each
scripts/eval_soak.sh       # 60 seconds of scheduled load
scripts/eval_faults.sh     # crash, restart, overload and lease expiry
scripts/eval_backup_s3.sh  # MinIO on PATH or set MINIO_BIN
```

Run `make test clippy test-go` for Rust tests, Clippy, Go race tests and vet. Use `make fmt` to format both languages and `make clean` to remove build products.

## License

[Apache License 2.0](LICENSE)
