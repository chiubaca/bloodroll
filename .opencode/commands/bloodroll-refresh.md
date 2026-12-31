---
description: Crawl GitHub for Blood projects and redeploy Bloodroll
---

Run the Bloodroll nightly refresh procedure for the project at `/home/chiubaca/Projects/bloodroll`.

1. Run the refresh script with a long timeout (allow up to 30 minutes):
   ```sh
   cd /home/chiubaca/Projects/bloodroll && ./scripts/nightly-refresh.sh
   ```
   It crawls GitHub for Blood projects, writes `data/projects.json`, rebuilds `cloudflare/dist`, deploys the Cloudflare Worker for `bloodroll.chiubaca.com`, and verifies the live snapshot. The full log is `data/nightly-refresh.log`.
2. If the script fails, read the tail of `data/nightly-refresh.log` and report the failure concisely. Do not hand-edit data or site code, and do not retry blindly more than once.
3. On success, report in this session: the live snapshot timestamp (UTC), project counts (total, with `.blood` files, ecosystem-only), and that the deploy + live verification succeeded.
