#!/bin/sh
# Bloodroll nightly refresh: crawl GitHub for Blood projects, publish the new
# snapshot to Cloudflare, and verify the live site serves that snapshot.
# Used by the OpenCode automation "Bloodroll nightly refresh" (daily 03:00 Europe/London).
set -eu

ROOT="$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

# Cron/automation shells do not load the login PATH, so set it explicitly.
export HOME="${HOME:-/home/chiubaca}"
export PATH="$HOME/.nvm/versions/node/v25.2.1/bin:$HOME/.local/share/pnpm:$HOME/.local/bin:$HOME/.blood/bin:/usr/local/bin:/usr/bin:/bin:${PATH:-}"
export NO_COLOR=1

DATA_DIR="$ROOT/data"
LOG="$DATA_DIR/nightly-refresh.log"
LOCK="$DATA_DIR/nightly-refresh.lock"
mkdir -p "$DATA_DIR"

# Keep the log bounded (roughly the last 5,000 lines if it grows past 2 MB).
if [ -f "$LOG" ] && [ "$(wc -c < "$LOG")" -gt 2097152 ]; then
  tail -n 5000 "$LOG" > "$LOG.tmp" && mv "$LOG.tmp" "$LOG"
fi

exec 3>&1
exec 9>"$LOCK"
if ! flock -n 9; then
  echo "[$(date -u +%FT%TZ)] Bloodroll nightly refresh: another run is already in progress; skipping." | tee -a "$LOG" >&3
  exit 0
fi
exec >> "$LOG" 2>&1

say() {
  echo "$@"
  echo "$@" >&3
}

on_exit() {
  rc=$?
  if [ "$rc" -ne 0 ]; then
    say "[$(date -u +%FT%TZ)] Bloodroll nightly refresh FAILED (exit $rc). See $LOG"
  fi
}
trap on_exit EXIT

say "[$(date -u +%FT%TZ)] Bloodroll nightly refresh starting"

# 1. Crawl GitHub for Blood projects. crawl.py locks itself and handles rate limits.
/usr/bin/python3 crawler/crawl.py
/usr/bin/python3 - <<'PY'
import json, sys
d = json.load(open('data/projects.json'))
ps = d.get('projects') or []
m = d.get('meta') or {}
if not ps or not m.get('generated_at'):
    sys.exit('projects.json is missing projects or meta.generated_at')
print('crawl ok: %s projects, %s with .blood files, snapshot %s' % (m.get('total'), m.get('blood_projects'), m.get('generated_at')))
PY
say "[$(date -u +%FT%TZ)] Crawl finished: $(/usr/bin/python3 -c 'import json;d=json.load(open("data/projects.json"));m=d["meta"];print(str(m["total"])+" projects ("+str(m["blood_projects"])+" with .blood files), snapshot "+m["generated_at"])')"

# 2. Build cloudflare/dist from the new data and deploy the Worker.
./deploy-cloudflare.sh

# 3. Verify the live site serves the snapshot we just crawled (allow edge cache to settle).
EXPECT="$(/usr/bin/python3 -c 'import json;print(json.load(open("data/projects.json"))["meta"]["generated_at"])')"
LIVE=""
VERIFIED=0
i=1
while [ "$i" -le 12 ]; do
  LIVE="$(curl -fsS -m 20 "https://bloodroll.chiubaca.com/api/projects?cb=$(date +%s)" 2>/dev/null | /usr/bin/python3 -c 'import sys,json;print(json.load(sys.stdin)["meta"]["generated_at"])' 2>/dev/null || true)"
  if [ "$LIVE" = "$EXPECT" ]; then
    VERIFIED=1
    break
  fi
  sleep 10
  i=$((i + 1))
done
if [ "$VERIFIED" -ne 1 ]; then
  say "[$(date -u +%FT%TZ)] Live verification failed: live generated_at='$LIVE' expected='$EXPECT'"
  exit 1
fi

# 4. Notify IndexNow (Bing, Yandex, Seznam, Naver) that the canonical page changed. Non-fatal.
if [ -f cloudflare/indexnow.json ]; then
  INDEXNOW_KEY="$(/usr/bin/python3 -c 'import json;print(json.load(open("cloudflare/indexnow.json"))["key"])' 2>/dev/null || true)"
  if [ -n "$INDEXNOW_KEY" ]; then
    INDEXNOW_PAYLOAD="$(/usr/bin/python3 -c 'import json,sys;k=sys.argv[1];print(json.dumps({"host":"bloodroll.chiubaca.com","key":k,"keyLocation":"https://bloodroll.chiubaca.com/"+k+".txt","urlList":["https://bloodroll.chiubaca.com/"]}))' "$INDEXNOW_KEY")"
    INDEXNOW_CODE="$(curl -sS -m 20 -o /dev/null -w '%{http_code}' -X POST 'https://api.indexnow.org/indexnow' -H 'Content-Type: application/json; charset=utf-8' -d "$INDEXNOW_PAYLOAD" 2>/dev/null || true)"
    case "$INDEXNOW_CODE" in
      200|202|204) say "[$(date -u +%FT%TZ)] IndexNow submitted (HTTP $INDEXNOW_CODE)" ;;
      *) say "[$(date -u +%FT%TZ)] IndexNow submission returned HTTP $INDEXNOW_CODE (non-fatal)" ;;
    esac
  fi
fi

SUMMARY="$(/usr/bin/python3 -c 'import json;d=json.load(open("data/projects.json"));m=d["meta"];print("projects="+str(m["total"])+" blood="+str(m["blood_projects"])+" ecosystem="+str(m["ecosystem_projects"])+" packages="+str(m["unique_package_names"])+" snapshot="+m["generated_at"])')"
say "[$(date -u +%FT%TZ)] Bloodroll nightly refresh OK | $SUMMARY | live verified"
