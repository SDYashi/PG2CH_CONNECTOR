#!/usr/bin/env bash
set -euo pipefail
BASE_DIR="${1:-/home/deepak/mybi_project/postgres2clickhouse__connector_webscripts}"
mkdir -p "$BASE_DIR/log" "$BASE_DIR/instance"
echo "Created: $BASE_DIR/log and $BASE_DIR/instance"
