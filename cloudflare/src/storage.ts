import * as Cloudflare from "@alchemy.run/cloudflare";

/**
 * Durable R2 storage for the hourly Bloodroll catalogue refresh.
 * Holds `projects.json`, `crawl_status.json`, `snapshot_meta.json`, and
 * `crawler-state.json` across hourly cron executions.
 */
export const BloodrollData = Cloudflare.R2.Bucket("BloodrollData", {});
