#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
build=$(mktemp -d)
trap 'find "$build" -delete' EXIT
trap 'exit 130' INT TERM
go build -o "$build/" ./cmd/faultprobe
output=docs/eval-faults-rust.json
scripts/build_etcd_plus.sh "$build/etcd-plus"
run() (
    dir=$(mktemp -d)
    trap 'find "$dir" -delete' EXIT
    trap 'exit 130' INT TERM
    cd "$dir"
    GOMAXPROCS=10 taskset -c 6-15 timeout -k 5 75 "$build/faultprobe" "$1" 2>nodes.log | tee -a "$build/results"
)
for scenario in rolling crash isolation expiry; do run "$scenario"; done
jq -s . "$build/results" >"$output"
jq -e 'length==4 and all(.pass)' "$output"
