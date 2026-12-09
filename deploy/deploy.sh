#!/usr/bin/env bash
# Run on omarchy as neo. Pulls the given ref into /srv/stack/mcp/app and restarts the unit.
# First install (needs sudo): see README "Deploy".
set -euo pipefail
REF="${1:-main}"
APP=/srv/stack/mcp/app
if [ ! -d "$APP/.git" ]; then git clone git@github-ai-insight:BrettHamlin/ai-insight-mcp.git "$APP"; fi
cd "$APP"
git fetch --prune origin
git checkout -q --detach "origin/$REF" 2>/dev/null || git checkout -q --detach "$REF"
bun install --frozen-lockfile --production
echo "deployed $(git rev-parse --short HEAD)"
