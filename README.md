# Bloodroll

**Is your Blood project's name already taken?**

Bloodroll is a small website that crawls GitHub for projects built with the
[Blood programming language](https://blood-lang.org/), lists every project with
its stars, and lets you check whether a project name or package name is already
in use.

It has two parts:

- **`main.blood`** — a Blood HTTP server (using `pkg/http`) that serves the UI and JSON API.
- **`crawler/crawl.py`** — a dependency-free Python crawler that queries the GitHub REST API, verifies repositories and writes `data/projects.json`.

## Quick start

```sh
./bloodroll          # or: ./run.sh  (binds to Tailscale IPv4 if available)
```

The server defaults to port **8792**. Pass `--host` / `--port` to change the bind
address, or set `BLOODROLL_HOST`, `BLOODROLL_PORT` and `BLOODROLL_ROOT` for
`run.sh`. The crawler needs a GitHub token: either `GITHUB_TOKEN` in the
environment or an authenticated `gh` CLI (`gh auth token`).

Build from source:

```sh
./build.sh           # embeds web/app.html, blood check, blood lint, blood build
```

## Hosting on Cloudflare

Production: **https://bloodroll.chiubaca.com/**

The hosted copy is an Effect + Alchemy Cloudflare Worker (`cloudflare/src/worker.ts`)
with an R2 bucket (`cloudflare/src/storage.ts`), static assets from
`cloudflare/dist`, and an hourly cron trigger (`0 * * * *`) that runs
`cloudflare/src/crawler.ts` to keep the catalogue fresh automatically. Manage the
stack with `pnpm` / `alchemy` (and `cf` CLI for ad-hoc Cloudflare operations), or
deploy the latest local snapshot with:

```sh
./deploy-cloudflare.sh
```

It re-embeds `web/app.html` if needed (run `./build.sh` first so the local
Blood binary matches), copies `data/projects.json` and `data/crawl_status.json`
into `cloudflare/dist`, and runs `alchemy deploy` (with `GITHUB_TOKEN` bound as
a Worker secret for the hourly cron) for `bloodroll.chiubaca.com`. See
`cloudflare/` for the Alchemy stack (`alchemy.run.ts`, `alchemy.local.ts`),
Worker, and build script.

## SEO and crawlers

- `web/app.html` carries snapshot tokens (`__TOTAL__`, `__BLOOD__`, `__ECO__`,
  `__PACKAGES__`, `__ISO__`, `__DATE_LONG__`, `__NOSCRIPT_TOP__`) that both
  `tools/embed_html.py` (Blood build) and `cloudflare/build.mjs` fill from
  `data/projects.json`. This keeps the meta description, Open Graph tags,
  JSON-LD `dateModified` and the `<noscript>` project list fresh on every crawl.
- `cloudflare/build.mjs` also writes `robots.txt` (with a sitemap link),
  `sitemap.xml` (lastmod = snapshot time), `llms.txt`, and copies
  `cloudflare/assets/og.png` (1200×630 social card).
- Head includes canonical, Open Graph/Twitter cards, and JSON-LD for `WebSite`
  (with name-check `SearchAction`), `WebApplication` and `Dataset`.
- IndexNow: `cloudflare/indexnow.json` holds the key; `build.mjs` publishes
  `/<key>.txt`, and `scripts/nightly-refresh.sh` POSTs the canonical URL to
  `api.indexnow.org` after each verified deploy (Bing, Yandex, Seznam, Naver).
  Google Search Console still needs a one-time manual sitemap submission.

## Refreshing data

- **Hourly (in Cloudflare Worker)** — `cloudflare/src/worker.ts` runs an hourly
  cron (`0 * * * *`) using `cloudflare/src/crawler.ts`, storing refreshed
  `projects.json`, `crawl_status.json`, and incremental crawl state in R2
  (`BloodrollData`).
- **Nightly local refresh** — The OpenCode automation **Bloodroll nightly refresh**
  runs every day at **03:00 Europe/London** (`scripts/nightly-refresh.sh`):

1. `python3 crawler/crawl.py` refreshes `data/projects.json` and `data/crawl_status.json`.
2. `./deploy-cloudflare.sh` rebuilds `cloudflare/dist` and deploys the Worker.
3. The script waits until `https://bloodroll.chiubaca.com/api/projects` serves the new snapshot.

Output is logged to `data/nightly-refresh.log`. Run it manually with:

```sh
./scripts/nightly-refresh.sh
```

OpenCode automations are tied to the session that created them; if that session
is deleted, the automation pauses and needs recreating.

## How the crawl works

1. **Discover** — reads a handful of public Blood indexes hosted on GitHub
   (Blood Watch, TechDev009, ExtraBinoss, neiii, HOL, Ucok23, build-on-blood,
   monikalnbo) and runs live GitHub repository search and code search
   (`filename:workspace.blood`, `filename:package.blood`, `topic:blood-lang`,
   Blood phrases, `org:anomalyco`, …).
2. **Verify** — fetches fresh repository metadata (stars, forks, description,
   topics, license, default branch, timestamps) and reads the default branch's
   git tree to count `.blood` source files. Generic text-search matches without
   any Blood signal are dropped.
3. **Index names** — repository names plus every `name: "…"` value found in
   `package.blood` files are indexed. The name checker treats both as taken.
4. **Store** — writes `data/projects.json` (sorted by stars) and
   `data/crawl_status.json`. Responses are cached in
   `crawler/cache.sqlite3`; git trees and package names are reused until a
   repository is pushed to again.

### API

| Route | Description |
| --- | --- |
| `GET /` | Single-page website |
| `GET /api/projects` | Full catalogue + crawl metadata as JSON |
| `GET /api/status` | Live crawl status/progress |
| `POST /api/crawl` | Start a background crawl (detached; poll `/api/status`) |
| `GET /api/health` | `ok` |

### Project classification

- **Blood code** — the default-branch git tree contains at least one `.blood` file.
- **Ecosystem** — no `.blood` files were found, but the repository is tagged or
  listed as part of the Blood ecosystem (awesome lists, editor support, tools).
  Unrelated repositories that merely mention “blood” are excluded.

## Repository layout

```text
main.blood             Blood HTTP server + embedded HTML
web/app.html           Single-page frontend (name checker + catalogue)
tools/embed_html.py    Copies web/app.html into APP_HTML in main.blood
crawler/crawl.py       GitHub crawler / verifier
data/projects.json     Latest crawl output (served by the API)
data/crawl_status.json Latest crawl progress/status
```

## Notes

- Unofficial; not affiliated with Anomaly or blood-lang.org.
- Data comes from the public GitHub API. GitHub search is capped at 1,000
  results per query, so broad queries are partitioned by star ranges.
- `package.blood` names can include local workspace package names as well as
  published library names; they all count as names in use.
