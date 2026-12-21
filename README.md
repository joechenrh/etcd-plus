# etcd-plus

[etcd-plus](https://github.com/joechenrh/etcd-plus) is a high-density, etcd v3-compatible metadata service written in Rust. It uses Multi-Raft to spread independent keyspaces across consensus groups while sharing network workers and disk syncs.

On a three-member loopback cluster, etcd-plus delivered **over 5.8× the memory density at 12,000 TCP connections** and **up to 2.2× the CPU efficiency** across the dedicated-client runs. It matched etcd v3.5.10 on **113/113 differential checks**.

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
- **Lazy lease binding.** The first write attaching a lease determines its shard.
- **Operations.** Client and peer TLS/mTLS support certificate hot reload. The stats listener serves Prometheus metrics at `/metrics`. Dynamic membership uses `MemberAdd`, `MemberRemove` and `--join` for a new member. `metabackup` supports local storage, S3 and MinIO.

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
| Aggregate peak RSS | 2,408.4 MiB | 407.4 MiB |
| Aggregate server CPU | 40.13 s | 18.73 s |
| Read p99 | 87.70 ms | 1.55 ms |
| CAS p99 | 126.33 ms | 57.83 ms |

At equal work, the RSS ratio was 5.91× and the CPU ratio was 2.14×. At 6,000 connections the CPU ratio was 2.16× (31.44 vs 14.57 CPU seconds). Results vary with connection sharing. At 10,000 keyspaces sharing 32 clients, etcd-plus used less memory but more CPU and had higher CAS p99.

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
