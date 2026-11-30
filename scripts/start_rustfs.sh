#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DATA_DIR="${RUSTFS_DATA_DIR:-$ROOT/data/rustfs}"
ADDRESS="${RUSTFS_ADDRESS:-127.0.0.1:9000}"
export RUSTFS_ACCESS_KEY="${RUSTFS_ACCESS_KEY:-rustfsadmin}"
export RUSTFS_SECRET_KEY="${RUSTFS_SECRET_KEY:-rustfsadmin}"
mkdir -p "$DATA_DIR"
command -v rustfs >/dev/null || { echo "Put the rustfs binary on PATH first (see README)."; exit 1; }
echo "RustFS S3 endpoint http://$ADDRESS · data $DATA_DIR"
exec rustfs --address "$ADDRESS" "$DATA_DIR"   # add --access-key/--secret-key if your build needs flags
