#!/bin/sh
# Start Bloodroll bound to the machine's Tailscale IPv4 address (or 127.0.0.1).
set -eu
cd "$(dirname "$0")"
export BLOODROLL_ROOT="$(pwd)"
PORT="${BLOODROLL_PORT:-8792}"
HOST="${BLOODROLL_HOST:-}"
if [ -z "$HOST" ]; then
  HOST="$(tailscale ip -4 2>/dev/null | head -n 1 || true)"
  [ -n "$HOST" ] || HOST="127.0.0.1"
fi
if [ ! -x ./bloodroll ]; then
  ./build.sh
fi
exec ./bloodroll --host "$HOST" --port "$PORT"
