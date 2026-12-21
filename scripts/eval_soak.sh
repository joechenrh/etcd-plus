#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/bench_cluster.sh"

sample_soak() {
    exec python3 - "$@" <<'PY'
import json
import sys
import time
from pathlib import Path
from urllib.request import urlopen


def disk(paths):
    blocks = 0
    for path in paths:
        try:
            blocks += path.stat().st_blocks
        except FileNotFoundError:
            pass  # A checkpoint can retire a file while we sample.
    return blocks / 2048


root = Path(sys.argv[1])
pids = sys.argv[2].split(',')
log = root / 'error'
while not log.exists() or 'starting steady state' not in log.read_text():
    time.sleep(.005)
start = time.monotonic()
for t in range(10, 61, 10):
    time.sleep(max(0, start + t - time.monotonic()))
    wal = list(root.glob('node*/*.wal'))
    rss = sum(int(Path(f'/proc/{pid}/status').read_text().split('VmRSS:')[1].split()[0]) for pid in pids)
    reclaimed = 0
    for i in range(1, 4):
        base = f'http://127.0.0.1:2390{i}'
        with urlopen(base + '/metrics', timeout=2) as response:
            reclaimed += next(int(line.split()[1]) for line in response
                              if line.startswith(b'etcd_plus_wal_reclaimed_segments_total '))

    sample = dict(t_s=t, rss_mib=rss/1024, wal_mib=disk(wal),
                  snap_mib=disk(root.glob('node*/snap/**/*')), segments=len(wal),
                  reclaimed=reclaimed)
    print(json.dumps(sample))
PY
}

duration_s=60
output=docs/eval-soak-rust.json
scripts/build_etcd_plus.sh "$build/etcd-plus"
run_case etcd-plus soak 4000 32 1500 2s 0 -demux-watch -drain-scheduled
jq --slurpfile samples "$build/samples" '{probe:(. + {demux_watch:true}), $samples}' "$build/results" >"$output"
jq -e '
    (.samples | length == 6 and last.reclaimed > 0 and all(.rss_mib > 0 and .segments >= 3)) and
    (.probe | .exit_code == null and .cas_ops > 0 and .watch_events == .cas_ops and
        .cas_ops == 90000 and .read_ops == 240000 and
        all(to_entries[]; (.key | endswith("_errors") | not) or .value == 0))
' "$output"
