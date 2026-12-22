#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
tmp=$(mktemp -d)
nodes=()
minio_pid=
minio_dir=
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
    if [[ -n $minio_dir ]]; then rm -rf "$minio_dir"; fi
    rm -rf "$tmp"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
start_node() {
    local i=$1
    shift
    "$tmp/etcd-plus" --id "$i" --data-dir "$tmp/node$i" --shards 2 \
        --listen-client "127.0.0.1:2910$i" --listen-peer "127.0.0.1:2920$i" --stats-addr "127.0.0.1:2930$i" \
        --peers '1=127.0.0.1:29201,2=127.0.0.1:29202,3=127.0.0.1:29203' \
        --client-peers '1=127.0.0.1:29101,2=127.0.0.1:29102,3=127.0.0.1:29103' \
        --s3-endpoint http://127.0.0.1:29000 --s3-bucket tiering \
        --cold-idle-sec 2 --checkpoint-interval 50 "$@" >>"$tmp/node$i.log" 2>&1 &
    nodes[$i]=$!
}
wait_metric() {
    local node=$1 name=etcd_plus_$2 min=${3:-1}
    for _ in {1..60}; do
        kill -0 "${nodes[$node]}"
        if curl -fs --max-time 2 "http://127.0.0.1:2930$node/metrics" |
            awk -v name="$name" -v min="$min" '$1 == name && $2 >= min {print; found=1} END {exit !found}'; then
            return
        fi
        sleep 0.25
    done
    echo "node $node timed out waiting for $name >= $min" >&2
    return 1
}
wait_checkpoints() {
    local total i
    for _ in {1..60}; do
        for i in 1 2 3; do kill -0 "${nodes[$i]}"; done
        total=$(curl -fs --max-time 2 'http://127.0.0.1:2930[1-3]/metrics' |
            awk '$1 == "etcd_plus_s3_checkpoints_total{result=\"ok\"}" {sum += $2} END {print sum+0}')
        if ((total >= 2)); then
            echo "$total checkpoints uploaded across the cluster"
            return
        fi
        sleep 0.25
    done
    echo "timed out waiting for both shard checkpoints" >&2
    return 1
}
go build -o "$tmp/probe" ./scripts/tiering_probe
scripts/build_etcd_plus.sh "$tmp/etcd-plus"
export MINIO_ROOT_USER=backupadmin MINIO_ROOT_PASSWORD=backupsecret
export AWS_ACCESS_KEY_ID=$MINIO_ROOT_USER AWS_SECRET_ACCESS_KEY=$MINIO_ROOT_PASSWORD
minio_dir=$(mktemp -d "${XDG_RUNTIME_DIR:-$tmp}/minio.XXXXXXXX")
"${MINIO_BIN:-minio}" server "$minio_dir" --address 127.0.0.1:29000 >"$tmp/minio.log" 2>&1 &
minio_pid=$!
curl -fs --retry 5 --retry-connrefused http://127.0.0.1:29000/minio/health/ready
kill -0 "$minio_pid"
for i in 1 2 3; do start_node "$i"; done
for i in 0 1; do
    curl -fs --max-time 8 --retry 5 --retry-all-errors "http://127.0.0.1:29301/admin/snapshot?shard=$i" -o /dev/null
done
"$tmp/probe" seed 127.0.0.1:29101
wait_checkpoints
sleep 4
wait_metric 1 cold_keyspaces 128
wait_metric 1 cold_evictions_total 128
"$tmp/probe" update 127.0.0.1:29101
wait_metric 1 cold_rehydrations_total 128
wait_metric 1 cold_packs_deleted_total 1
kill "${nodes[3]}"
wait "${nodes[3]}" || true
unset 'nodes[3]'
rm -rf "$tmp/node3"
start_node 3 --s3-restore
for _ in {1..30}; do
    if "$tmp/probe" verify 127.0.0.1:29103 2>"$tmp/verify.log"; then
        for i in 0 1; do test -s "$tmp/node3/snap/$i.snap"; done
        echo "node 3 restored both shards and caught up"
        exit 0
    fi
    kill -0 "${nodes[3]}"
    sleep 0.5
done
exit 1
