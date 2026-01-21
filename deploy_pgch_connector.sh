#!/usr/bin/env bash
set -euo pipefail

BASE_DIR="/home/deepak/mybi_project"
ZIP_DIR="$BASE_DIR/zipfiles"
APP_DIR="$BASE_DIR/postgres2clickhouse__connector_webscripts"
TIMESTAMP=$(date +"%Y%m%d_%H%M%S")

# Find latest zip automatically
ZIP_FILE=$(ls -t "$ZIP_DIR"/postgres2clickhouse__connector_*.zip | head -n 1)

if [[ ! -f "$ZIP_FILE" ]]; then
  echo "❌ No postgres2clickhouse__connector zip found in $ZIP_DIR"
  exit 1
fi

echo "✅ Using ZIP: $ZIP_FILE"

# Backup existing project
if [[ -d "$APP_DIR" ]]; then
  BACKUP_DIR="${APP_DIR}_backup_$TIMESTAMP"
  echo "📦 Backing up existing project to: $BACKUP_DIR"
  mv "$APP_DIR" "$BACKUP_DIR"
fi

# Extract new version
echo "📂 Extracting ZIP..."
unzip -q "$ZIP_FILE" -d "$BASE_DIR"

# Normalize folder name if zip extracted differently
EXTRACTED_DIR=$(find "$BASE_DIR" -maxdepth 1 -type d -name "postgres2clickhouse*" | grep -v backup | head -n 1)

if [[ "$EXTRACTED_DIR" != "$APP_DIR" ]]; then
  mv "$EXTRACTED_DIR" "$APP_DIR"
fi

# Permissions
chmod -R 755 "$APP_DIR"

echo "✅ Deployment completed successfully"
echo "📍 Project location: $APP_DIR"
