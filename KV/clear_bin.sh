#!/usr/bin/env bash
# KV/bin cleanup – keep only the WAL files
set -euo pipefail

BIN=/home/rishabh/projects/bedrock/KV/bin

# Remove every file that isn’t a WAL or its metadata
for f in "$BIN"/node-*; do
    case "$f" in
        *) rm -f -- "$f" ;;
    esac
done

