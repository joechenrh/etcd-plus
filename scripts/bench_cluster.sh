#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

build=$(mktemp -d)
trap 'find "$build" -delete' EXIT
trap 'exit 130' INT TERM
go build -o "$build/" ./cmd/{densityprobe,etcdnode}

cluster=node1=http://127.0.0.1:23801,node2=http://127.0.0.1:23802,node3=http://127.0.0.1:23803
peers=1=127.0.0.1:23801,2=127.0.0.1:23802,3=127.0.0.1:23803
clients=1=127.0.0.1:23791,2=127.0.0.1:23792,3=127.0.0.1:23793
endpoints=127.0.0.1:23791,127.0.0.1:23792,127.0.0.1:23793
stats=127.0.0.1:23901,127.0.0.1:23902,127.0.0.1:23903

with_cluster() (
    local backend=$1 name=$2
    shift 2
    local tmp i cpu client peer pid_list
    local -a pids=() server
    local sampler=
    tmp=$(mktemp -d)
    cleanup() {
        if [[ -n $sampler ]]; then kill "$sampler" 2>/dev/null || true; wait "$sampler" || true; fi
        for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
        for pid in "${pids[@]}"; do wait "$pid" || true; done
        find "$tmp" -delete
    }
    trap cleanup EXIT
    trap 'exit 130' INT TERM
    echo "Running $name $backend" >&2
    for i in 1 2 3; do
        cpu=$((2*(i-1)))
        client=127.0.0.1:2379$i
        peer=127.0.0.1:2380$i
        if [[ $backend == etcd ]]; then
            server=("$build/etcdnode" -name "node$i" -initial-cluster "$cluster"
                -listen-client "http://$client" -listen-peer "http://$peer")
        else
            server=("$build/etcd-plus" --id "$i" --peers "$peers" --client-peers "$clients"
                --listen-client "$client" --listen-peer "$peer" --shards 16 --retain-revisions 1000 --threads 2)
        fi
        GOMAXPROCS=2 taskset -c "$cpu-$((cpu+1))" "${server[@]}" \
            -data-dir "$tmp/node$i" -stats-addr "127.0.0.1:2390$i" >"$tmp/$i.log" 2>&1 &
        pids+=("$!")
    done
    sleep 3
    for i in 1 2 3; do
        if ! kill -0 "${pids[i-1]}" || ! curl -fsS --max-time 2 "http://127.0.0.1:2390$i/stats" >/dev/null; then
            tail -c 2000 "$tmp/$i.log" >&2
            return 1
        fi
    done
    for pid in "${pids[@]}"; do kill -0 "$pid"; done
    pid_list=$(IFS=,; echo "${pids[*]}")
    "$@"
)

run_case() {
    with_cluster "$1" "$2" measure_density "${@:3}"
}

measure_density() {
    local n=$1 conns=$2 rate=$3 interval=$4 burst=$5
    shift 5
    local status=0 duration=${duration_s:-15}
    if declare -F sample_soak >/dev/null; then
        sample_soak "$tmp" "$pid_list" >"$build/samples" &
        sampler=$!
    fi
    GOMAXPROCS=10 taskset -c 6-15 timeout -k 5s 180s "$build/densityprobe" \
        -endpoints "$endpoints" -server-pids "$pid_list" -server-stats "$stats" \
        -duration "${duration}s" -ttl 30 -keyspaces "$n" -conns "$conns" -write-rate "$rate" \
        -read-interval "$interval" -burst-revoke "$burst" "$@" >"$tmp/result" 2>"$tmp/error" || status=$?
    if [[ -n $sampler && $status == 0 ]]; then
        wait "$sampler"
        sampler=
    fi
    if ! jq -e 'type == "object"' "$tmp/result" >/dev/null 2>&1; then
        echo '{}' >"$tmp/result"
        echo "No valid probe JSON" >>"$tmp/error"
        if (( status == 0 )); then status=1; fi
    fi
    if jq -e 'to_entries | any(.[]; (.key | endswith("_errors")) and .value > 0)' "$tmp/result" >/dev/null; then
        tail -c 2000 "$tmp/error" >&2
    fi
    jq -c --argjson duration_s "$duration" --arg backend "$backend" --arg case "$name" --argjson status "$status" \
        --argjson keyspaces "$n" --argjson conns "$conns" --argjson write_rate "$rate" \
        --arg read_interval "$interval" --argjson burst_revoke "$burst" \
        --arg error "$(tail -c 2000 "$tmp/error")" \
        '{ $case, $backend, $keyspaces, $conns, $write_rate, $read_interval, $burst_revoke,
           ttl:30, $duration_s } + . + (if $status == 0 then {} else {exit_code:$status, $error} end)' \
        "$tmp/result" | tee -a "$build/results"
}
