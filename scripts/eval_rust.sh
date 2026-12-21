#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/bench_cluster.sh"

duration_s=15
scripts/build_etcd_plus.sh "$build/etcd-plus"

for workload in perks-2000 perks-4000 multiks-4000 multiks-8000 multiks-10000; do
    n=${workload#*-}
    case "$workload" in
        perks-*) args=(0 500 2s 200) ;;
        multiks-4000) args=(32 1500 2s 500 -demux-watch) ;;
        *) args=(32 2000 2s 1000 -demux-watch) ;;
    esac
    for backend in etcd etcd-plus; do
        run_case "$backend" "$workload" "$n" "${args[@]}"
    done
done
jq -s --arg fd_limit "$(ulimit -n)" \
    '{$fd_limit, server_cpus:["0-1","2-3","4-5"], probe_cpus:"6-15",
      results:map(. + {demux_watch:(.conns == 32)})}' "$build/results" >docs/eval-rust.json
jq -e '.results | length == 10 and all(.exit_code == null and .cas_ops > 0 and .read_ops > 0 and
    .server_peak_rss_mb > 0 and .server_cpu_sec > 0 and .watch_events == .cas_ops and
    (to_entries | all(.[] | select(.key | endswith("_errors")); .value == 0)))' docs/eval-rust.json
