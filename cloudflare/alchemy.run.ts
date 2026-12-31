import * as Alchemy from "alchemy";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Effect from "effect/Effect";
import Bloodroll from "./src/worker.ts";

/**
 * Infrastructure for Bloodroll (https://bloodroll.chiubaca.com).
 *
 * `Bloodroll` serves the static UI from `./dist`, exposes `/api/*` backed by
 * R2 (`BloodrollData`) with fallback to `./dist/_data`, and runs an hourly cron
 * (`0 * * * *`) to refresh Blood language repositories from GitHub.
 *
 * Deploy with `pnpm deploy`; inspect changes with `pnpm plan`; run locally
 * with `pnpm dev`.
 */
export default Alchemy.Stack(
  "Bloodroll",
  {
    providers: Cloudflare.providers(),
    state: Cloudflare.state(),
  },
  Effect.gen(function* () {
    const worker = yield* Bloodroll;

    return {
      url: worker.url,
      urls: worker.urls,
    };
  }),
);
