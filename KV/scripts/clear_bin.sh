#!/usr/bin/env bash
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
BIN=$(cd -- "$script_dir/../bin" && pwd -P)

# Delete everything inside bin
find "$BIN" -mindepth 1 -delete

