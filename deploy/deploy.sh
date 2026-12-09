#!/usr/bin/env bash
# Updates the ai-insight-mcp checkout in APP_DIR (defaults to this script's parent repo) to the given ref.
# It does NOT restart the service: run `sudo systemctl restart ai-insight-mcp` afterwards.
# First install (needs sudo): see README.
set -euo pipefail
REF="${1:-main}"
APP="${APP_DIR:-$(cd "$(dirname "$0")/.." && pwd)}"
cd "$APP"
git fetch --prune origin
git checkout -q --detach "origin/$REF" 2>/dev/null || git checkout -q --detach "$REF"
bun install --frozen-lockfile --production
echo "checkout updated to $(git rev-parse --short HEAD); now run: sudo systemctl restart ai-insight-mcp"
