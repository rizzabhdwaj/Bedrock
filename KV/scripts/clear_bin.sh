#!/usr/bin/env bash
# KV/bin cleanup – keep only the WAL files
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
BIN=$(cd -- "$script_dir/../bin" && pwd -P)

# Remove every file that isn’t a WAL or its metadata
for f in "$BIN"/node-*; do
    case "$f" in
        *.wal|*.wal.meta) ;;
        *) rm -f -- "$f" ;;
    esac
done
