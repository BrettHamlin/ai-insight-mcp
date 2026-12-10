#!/usr/bin/env bash
# Upgrades this ai-insight-mcp install in place (code, SQL migrations, backfill, service restarts).
# Thin wrapper around scripts/upgrade.ts that finds bun even with a minimal PATH (launchd, t3-patcher).
# All arguments are passed through, e.g.: deploy/upgrade.sh --json   |   deploy/upgrade.sh --dry-run
set -euo pipefail
REPO="$(cd "$(dirname "$0")/.." && pwd)"
# Callers like launchd or t3-patcher may pass a minimal PATH; add the usual tool locations (git, clickhouse, bun).
export PATH="$PATH:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:$HOME/.bun/bin:$HOME/.local/bin"
BUN_BIN="${BUN:-}"
if [[ -z "$BUN_BIN" ]]; then
  for c in "$(command -v bun 2>/dev/null || true)" "$HOME/.bun/bin/bun" "$HOME/.local/share/mise/shims/bun" /opt/homebrew/bin/bun /usr/local/bin/bun; do
    if [[ -n "$c" && -x "$c" ]]; then BUN_BIN="$c"; break; fi
  done
fi
if [[ -z "$BUN_BIN" ]]; then
  echo "[ai-insight upgrade] bun not found (set BUN=/path/to/bun)" >&2
  exit 1
fi
exec "$BUN_BIN" "$REPO/scripts/upgrade.ts" "$@"
