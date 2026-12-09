#!/usr/bin/env bash
# Run on omarchy as neo. Updates the checkout in /srv/stack/mcp/app to the given ref.
# It does NOT restart the service: run `sudo systemctl restart ai-insight-mcp` afterwards.
# First install (needs sudo): see README "Deploy".
set -euo pipefail
REF="${1:-main}"
APP=/srv/stack/mcp/app
if [ ! -d "$APP/.git" ]; then git clone git@github-ai-insight:BrettHamlin/ai-insight-mcp.git "$APP"; fi
cd "$APP"
git fetch --prune origin
git checkout -q --detach "origin/$REF" 2>/dev/null || git checkout -q --detach "$REF"
bun install --frozen-lockfile --production
echo "checkout updated to $(git rev-parse --short HEAD); now run: sudo systemctl restart ai-insight-mcp"
