This is a Blood package (`package.blood` + `.blood` files) with a Python crawler.

- Web server: `main.blood` (HTML embedded from `web/app.html` by `tools/embed_html.py`).
- Crawler: `crawler/crawl.py` writes `data/projects.json` and `data/crawl_status.json`.
- Build: `./build.sh` (runs embed, `blood check`, `blood lint`, `blood build`).
- Run: `./run.sh` (binds to Tailscale IPv4, port 8791 by default).
- After editing `web/app.html`, run `./build.sh` so the HTML is embedded again.
- Run `blood check` and `blood test` after Blood edits.
- Cloudflare infra (`cloudflare/`): managed with `pnpm`, Alchemy (`alchemy.run.ts` / `alchemy.local.ts`), Effect TS (`src/worker.ts`), and `cf` CLI (not Wrangler). Run `pnpm run check` in `cloudflare/` after TypeScript edits.
