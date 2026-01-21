#!/usr/bin/env bash
set -euo pipefail
BASE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
mkdir -p "$BASE_DIR/log"
chmod 755 "$BASE_DIR/log"
echo "OK: ensured $BASE_DIR/log"
