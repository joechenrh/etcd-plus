#!/usr/bin/env bash
# Copy only the executable into the caller's temporary run directory.
set -euo pipefail
if [[ -n ${ETCD_PLUS_BIN:-} ]]; then
    cp "$ETCD_PLUS_BIN" "$1"
    exit 0
fi
CARGO_TARGET_DIR=$(mktemp -d)
export CARGO_TARGET_DIR
trap 'find "$CARGO_TARGET_DIR" -delete' EXIT
cargo build --locked --release
cp "$CARGO_TARGET_DIR/release/etcd-plus" "$1"
