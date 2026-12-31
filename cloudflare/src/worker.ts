import * as Cloudflare from "@alchemy.run/cloudflare";
import type * as cf from "@cloudflare/workers-types";
import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Redacted from "effect/Redacted";
import { HttpServerRequest } from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import {
  bootstrapStateFromProjectsJson,
  runHourlyCrawl,
  type CrawlerStateData,
} from "./crawler.ts";
import { BloodrollData } from "./storage.ts";

const R2_PROJECTS_KEY = "projects.json";
const R2_STATUS_KEY = "crawl_status.json";
const R2_META_KEY = "snapshot_meta.json";
const R2_STATE_KEY = "crawler-state.json";

const JSON_HEADERS: Record<string, string> = {
  "content-type": "application/json; charset=utf-8",
  "x-content-type-options": "nosniff",
};

const jsonResponse = (
  body: unknown,
  init?: { status?: number; cacheControl?: string; headers?: Record<string, string> },
): HttpServerResponse.HttpServerResponse => {
  const status = init?.status ?? 200;
  return HttpServerResponse.text(JSON.stringify(body), {
    status,
    headers: {
      ...JSON_HEADERS,
      "cache-control": init?.cacheControl ?? "no-store",
      ...(init?.status ? { "x-bloodroll-status": String(init.status) } : {}),
      ...init?.headers,
    },
  });
};

const methodNotAllowed = (): HttpServerResponse.HttpServerResponse =>
  jsonResponse(
    { error: "method not allowed" },
    { status: 405, headers: { allow: "GET, HEAD" } },
  );

const readOptionalConfig = (key: string): Effect.Effect<string | undefined> =>
  Config.String(key).pipe(
    Effect.map((value: string) => {
      const trimmed = value.trim();
      return trimmed.length > 0 ? trimmed : undefined;
    }),
    Effect.catch(() => Effect.succeed(undefined)),
  );

interface AssetsFetcher {
  fetch(request: Request): Promise<Response>;
}

const fetchAsset = (assets: AssetsFetcher, url: URL, assetPath: string) =>
  Effect.tryPromise(() => assets.fetch(new Request(new URL(assetPath, url), { method: "GET" })));

const readAssetJson = <T>(assets: AssetsFetcher, url: URL, assetPath: string) =>
  fetchAsset(assets, url, assetPath).pipe(
    Effect.flatMap((res) =>
      res.ok ? Effect.tryPromise(() => res.json() as Promise<T>) : Effect.succeed(null),
    ),
    Effect.catch(() => Effect.succeed(null)),
  );

/**
 * Bloodroll Worker for https://bloodroll.chiubaca.com.
 *
 * Serves the static catalogue UI from `./dist` (`ASSETS`), exposes `/api/*`
 * backed by R2 (`BloodrollData`) with fallback to `./dist/_data`, and runs an
 * hourly cron (`0 * * * *`) to refresh Blood repositories from GitHub.
 */
export default Cloudflare.Worker(
  "Bloodroll",
  {
    name: "bloodroll",
    main: import.meta.url,
    domain: "bloodroll.chiubaca.com",
    workersDev: false,
    compatibility: {
      date: "2026-05-06",
    },
    assets: {
      directory: "./dist",
      notFoundHandling: "none",
    },
    env: {
      ...(process.env.GITHUB_TOKEN
        ? { GITHUB_TOKEN: Redacted.make(process.env.GITHUB_TOKEN) }
        : {}),
    },
    dev: {
      host: "127.0.0.1",
      port: 8793,
    },
  },
  Effect.gen(function* () {
    const bucket = yield* Cloudflare.R2.ReadWriteBucket(BloodrollData);
    const workerEnv = yield* Cloudflare.WorkerEnvironment;
    const githubToken = yield* readOptionalConfig("GITHUB_TOKEN");

    const getAssets = (): AssetsFetcher =>
      (workerEnv as unknown as { ASSETS: AssetsFetcher }).ASSETS;

    const shouldServeR2 = (assets: AssetsFetcher, originUrl: URL) =>
      Effect.gen(function* () {
        const [r2MetaObj, assetMeta] = yield* Effect.all(
          [
            bucket.get(R2_META_KEY).pipe(Effect.catch(() => Effect.succeed(null))),
            readAssetJson<{ generated_at?: string }>(assets, originUrl, "/_data/snapshot_meta.json"),
          ],
          { concurrency: 2 },
        );
        if (!r2MetaObj) return false;
        const r2Meta = yield* r2MetaObj
          .json<{ generated_at?: string }>()
          .pipe(Effect.catch(() => Effect.succeed(null)));
        if (!r2Meta?.generated_at) return false;
        if (!assetMeta?.generated_at) return true;
        return r2Meta.generated_at >= assetMeta.generated_at;
      });

    yield* Cloudflare.Workers.cron("0 * * * *", () =>
      Effect.gen(function* () {
        if (!githubToken) {
          yield* Effect.logWarning("Hourly crawl skipped: GITHUB_TOKEN secret is not configured.");
          return;
        }
        const assets = getAssets();
        const existingStateObj = yield* bucket
          .get(R2_STATE_KEY)
          .pipe(Effect.catch(() => Effect.succeed(null)));

        let initialState: CrawlerStateData | null = null;
        if (existingStateObj) {
          initialState = yield* existingStateObj
            .json<CrawlerStateData>()
            .pipe(Effect.catch(() => Effect.succeed(null)));
        }
        if (!initialState) {
          const seedRes = yield* fetchAsset(
            assets,
            new URL("https://bloodroll.chiubaca.com/"),
            "/_data/projects.json",
          ).pipe(Effect.catch(() => Effect.succeed(null)));
          if (seedRes && seedRes.ok) {
            const rawSeed = yield* Effect.tryPromise(() => seedRes.text()).pipe(
              Effect.catch(() => Effect.succeed("")),
            );
            if (rawSeed) initialState = bootstrapStateFromProjectsJson(rawSeed);
          }
        }
        if (!initialState) {
          initialState = {
            version: 1,
            last_discovery_at: "",
            candidates: {},
            repos: {},
            trees: {},
            packages: {},
            blobs: {},
          };
        }

        const output = yield* Effect.tryPromise(() => runHourlyCrawl(initialState, githubToken));

        const jsonPutOpts = { httpMetadata: { contentType: "application/json; charset=utf-8" } };
        yield* Effect.all(
          [
            bucket.put(R2_PROJECTS_KEY, JSON.stringify(output.projectsPayload), jsonPutOpts),
            bucket.put(R2_STATUS_KEY, JSON.stringify(output.statusPayload), jsonPutOpts),
            bucket.put(R2_META_KEY, JSON.stringify(output.snapshotMeta), jsonPutOpts),
            bucket.put(R2_STATE_KEY, JSON.stringify(output.state), jsonPutOpts),
          ],
          { concurrency: "unbounded" },
        );

        yield* Effect.log(String(output.statusPayload.message || "Hourly crawl complete"));
      }).pipe(
        Effect.catch((err) => Effect.logError(`Hourly crawl failed: ${String(err)}`)),
      ),
    );

    return {
      fetch: Effect.gen(function* () {
        const request = yield* HttpServerRequest;
        const url = new URL(request.url, "https://bloodroll.chiubaca.com");
        const path = url.pathname;
        const assets = getAssets();

        if (path === "/api/health") {
          return jsonResponse({ ok: true, service: "bloodroll", hosted: true, cron: "0 * * * *" });
        }

        if (path === "/api/projects") {
          if (request.method !== "GET" && request.method !== "HEAD") return methodNotAllowed();
          const useR2 = yield* shouldServeR2(assets, url);
          if (useR2) {
            const obj = yield* bucket
              .get(R2_PROJECTS_KEY)
              .pipe(Effect.catch(() => Effect.succeed(null)));
            if (obj) {
              const headers = new Headers(JSON_HEADERS);
              headers.set("cache-control", "public, max-age=120, stale-while-revalidate=600");
              if (request.method === "HEAD") {
                return HttpServerResponse.fromWeb(new Response(null, { status: 200, headers }));
              }
              if (obj.readable) {
                return HttpServerResponse.fromWeb(
                  new Response(obj.readable as unknown as ReadableStream, { status: 200, headers }),
                );
              }
              return HttpServerResponse.stream(obj.body, { status: 200, headers });
            }
          }

          const res = yield* fetchAsset(assets, url, "/_data/projects.json");
          if (!res.ok) return jsonResponse({ error: "catalogue snapshot is missing" }, { status: 500 });
          const headers = new Headers(JSON_HEADERS);
          headers.set("cache-control", "public, max-age=120, stale-while-revalidate=600");
          return HttpServerResponse.fromWeb(
            new Response(request.method === "HEAD" ? null : res.body, { status: 200, headers }),
          );
        }

        if (path === "/api/status") {
          if (request.method !== "GET" && request.method !== "HEAD") return methodNotAllowed();
          const useR2 = yield* shouldServeR2(assets, url);
          let st: Record<string, unknown> | null = null;
          if (useR2) {
            const obj = yield* bucket
              .get(R2_STATUS_KEY)
              .pipe(Effect.catch(() => Effect.succeed(null)));
            if (obj) {
              st = yield* obj
                .json<Record<string, unknown>>()
                .pipe(Effect.catch(() => Effect.succeed(null)));
            }
          }
          if (!st) {
            st = yield* readAssetJson<Record<string, unknown>>(assets, url, "/_data/crawl_status.json");
          }
          if (!st || typeof st !== "object") {
            st = { state: "done", phase: "done", message: "Static snapshot", errors: [] };
          }
          st.hosted = true;
          st.cron = "0 * * * *";
          st.hosted_message =
            "Hosted on Cloudflare. Refreshes hourly via Worker cron (0 * * * *).";
          return jsonResponse(st, { cacheControl: "public, max-age=60" });
        }

        if (path === "/api/crawl") {
          return jsonResponse({
            started: false,
            hosted: true,
            cron: "0 * * * *",
            message:
              "Hosted on Cloudflare. The catalogue refreshes automatically every hour via Worker cron (0 * * * *).",
          });
        }

        if (path.startsWith("/api/")) {
          return jsonResponse({ error: "not found" }, { status: 404 });
        }

        const rawWebReq = new Request(url.toString(), {
          method: request.method,
          headers: request.headers as unknown as Record<string, string>,
        });
        const assetRes = yield* Effect.tryPromise(() => assets.fetch(rawWebReq));
        return HttpServerResponse.fromWeb(assetRes);
      }).pipe(
        Effect.catch((err) =>
          Effect.succeed(
            jsonResponse(
              { error: "internal error", detail: String(err) },
              { status: 500 },
            ),
          ),
        ),
      ),
    };
  }).pipe(
    Effect.provide(
      Layer.mergeAll(
        Cloudflare.R2.ReadWriteBucketBinding,
        Cloudflare.Workers.CronEventSourceLive,
      ),
    ),
  ),
);
