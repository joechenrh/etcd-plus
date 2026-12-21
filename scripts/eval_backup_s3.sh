#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
tmp=$(mktemp -d)
nodes=()
minio_pid=
stop_nodes() {
    for pid in "${nodes[@]}"; do kill "$pid" 2>/dev/null || true; done
    for pid in "${nodes[@]}"; do wait "$pid" || true; done
    nodes=()
}
cleanup() {
    rc=$?
    stop_nodes
    if [[ -n $minio_pid ]]; then
        kill "$minio_pid" 2>/dev/null || true
        wait "$minio_pid" || true
    fi
    if ((rc)); then tail -n 12 "$tmp"/*.log || true; fi
    rm -rf "$tmp"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
start_nodes() {
    for i in 1 2 3; do
        "$tmp/etcd-plus" -id "$i" -data-dir "$tmp/node$i" -shards 16 \
            -listen-client "127.0.0.1:2910$i" -listen-peer "127.0.0.1:2920$i" -stats-addr "127.0.0.1:2930$i" \
            -peers '1=127.0.0.1:29201,2=127.0.0.1:29202,3=127.0.0.1:29203' \
            -client-peers '1=127.0.0.1:29101,2=127.0.0.1:29102,3=127.0.0.1:29103' >"$tmp/node$i.log" 2>&1 &
        nodes+=("$!")
    done
    for i in {0..15}; do
        curl -fs --max-time 8 --retry 5 --retry-all-errors "http://127.0.0.1:29301/admin/snapshot?shard=$i" -o /dev/null
    done
    for pid in "${nodes[@]}"; do kill -0 "$pid"; done
}
go build -o "$tmp/" ./cmd/{metabackup,diffprobe} ./scripts/backup_probe
scripts/build_etcd_plus.sh "$tmp/etcd-plus"
export MINIO_ROOT_USER=backupadmin MINIO_ROOT_PASSWORD=backupsecret
export AWS_ACCESS_KEY_ID=$MINIO_ROOT_USER AWS_SECRET_ACCESS_KEY=$MINIO_ROOT_PASSWORD
"${MINIO_BIN:-minio}" server "$tmp/minio" --address 127.0.0.1:29000 >"$tmp/minio.log" 2>&1 &
minio_pid=$!
curl -fs --retry 5 --retry-connrefused http://127.0.0.1:29000/minio/health/ready
kill -0 "$minio_pid"
start_nodes
"$tmp/backup_probe" seed 127.0.0.1:29101 >"$tmp/expected"
store=(-s3-endpoint http://127.0.0.1:29000 -s3-bucket metabackups -prefix run1)
start=$(date +%s%3N)
"$tmp/metabackup" backup "${store[@]}" -admin-addr 127.0.0.1:29301 >"$tmp/manifest"
echo "s3://metabackups/run1 backup $(($(date +%s%3N)-start)) ms, manifest $(($(wc -c <"$tmp/manifest")-1)) bytes"
stop_nodes
rm -rf "$tmp"/node{1,2,3}
"$tmp/metabackup" restore "${store[@]}" -data-dirs "$tmp/node1,$tmp/node2,$tmp/node3" -voters 1,2,3 >"$tmp/restored"
cmp "$tmp/manifest" "$tmp/restored"
start_nodes
"$tmp/backup_probe" verify 127.0.0.1:29102 <"$tmp/expected"
for node in 1 2; do
    stop_nodes
    rm -rf "$tmp"/node{1,2,3}
    start_nodes
    echo "diffprobe node $node"
    "$tmp/diffprobe" -endpoint "127.0.0.1:2910$node"
done
