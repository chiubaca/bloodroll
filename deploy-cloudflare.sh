#!/bin/sh
# Build the latest data into cloudflare/dist and deploy to bloodroll.chiubaca.com via Alchemy.
set -eu
cd "$(dirname "$0")"
export PATH="${HOME:-/home/chiubaca}/.local/share/pnpm:${PATH:-}"
python3 tools/embed_html.py
if [ -z "${GITHUB_TOKEN:-}" ] && command -v gh >/dev/null 2>&1; then
  GITHUB_TOKEN="$(gh auth token 2>/dev/null || true)"
  export GITHUB_TOKEN
fi
cd cloudflare
if [ ! -d node_modules ]; then
  pnpm install --frozen-lockfile || pnpm install
fi
pnpm run build
exec pnpm exec alchemy deploy --yes "$@"
