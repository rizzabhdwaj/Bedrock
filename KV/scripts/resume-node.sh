#!/usr/bin/env bash
set -euo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/node-process.sh"

node_port_arg "$@"
node_resume "$port"
