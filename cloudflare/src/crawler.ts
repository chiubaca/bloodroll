/**
 * Hourly incremental GitHub crawler for the Bloodroll Cloudflare Worker.
 *
 * Designed to stay well within Cloudflare Workers subrequest and CPU limits:
 * - Bootstraps from the deployed `/_data/projects.json` snapshot when R2 state is empty.
 * - Uses incremental `sort=updated` repo search + `sort=indexed` code search.
 * - Refreshes metadata in 50-repo GraphQL batches (prioritizing new & stalest repos).
 * - Checks git trees for newly pushed repos and deduplicates `package.blood` by blob SHA.
 */

export const BLOOD_TOPICS = new Set(["blood-lang", "bloodlang", "blood-language"]);
const RAW_BASE = "https://raw.githubusercontent.com/";
const USER_AGENT = "bloodroll-worker-crawler/0.1 (+https://bloodroll.chiubaca.com)";

export const REPO_QUERIES = [
  "topic:blood-lang",
  "topic:bloodlang",
  "topic:blood-language",
  "topic:blood",
  "blood-lang",
  '"blood lang"',
  '"blood language"',
  '"written in blood"',
  '"built in blood"',
  '"built with blood"',
  "awesome-blood",
  '"blood-lang.org"',
  "package.blood",
  "workspace.blood",
  "org:anomalyco",
  "user:anomalyco",
];

export const CODE_QUERIES = [
  "filename:workspace.blood -repo:anomalyco/blood",
  "filename:package.blood -repo:anomalyco/blood",
];

const SEED_LISTS: ReadonlyArray<readonly [string, string, string]> = [
  ["blood-watch", "https://raw.githubusercontent.com/anomalyco/blood-watch/main/data/latest.json", "json:repos:name"],
  ["techdev", "https://raw.githubusercontent.com/TechDev009/awesome-blood/main/data/repos.json", "json:repos:repo"],
  ["extrabinoss", "https://raw.githubusercontent.com/ExtraBinoss/awesome-blood/main/README.md", "links"],
  ["neiii", "https://raw.githubusercontent.com/neiii/awesome-blood/main/projects.json", "links:projects:url"],
  ["hashgraph", "https://raw.githubusercontent.com/hashgraph-online/awesome-blood/main/blood.json", "links:resources:url"],
  ["ucok23", "https://raw.githubusercontent.com/Ucok23/awesome-blood/main/README.md", "links"],
  ["build-on-blood", "https://raw.githubusercontent.com/build-on-blood/awesome-blood/main/README.md", "links"],
  ["monikalnbo", "https://raw.githubusercontent.com/monikalnbo/awesome-blood/main/README.md", "links"],
];

const BROAD_QUERIES = new Set(["topic:blood-lang", "topic:blood", "blood-lang", '"written in blood"']);
const GITHUB_LINK_RE = /https?:\/\/github\.com\/([A-Za-z0-9_.-]+)\/([A-Za-z0-9_.-]+)/g;
const VALID_NAME_RE = /^[A-Za-z0-9_.-]+$/;
const PACKAGE_NAME_RE = /\bname\s*:\s*"([^"]+)"/;

const RESERVED_OWNERS = new Set([
  "about", "account", "apps", "blog", "business", "codespaces", "collections",
  "contact", "customer-stories", "dashboard", "discussions", "downloads",
  "education", "enterprise", "events", "explore", "features", "gist", "git-guides",
  "github", "issues", "join", "login", "marketplace", "new", "notifications",
  "open-source", "organizations", "orgs", "packages", "pricing", "pulls",
  "readme", "releases", "search", "security", "settings", "signup", "site",
  "solutions", "sponsors", "stars", "team", "topics", "trending", "users",
]);

const NON_REPO_SEGMENTS = new Set([
  "tree", "blob", "issues", "pull", "pulls", "discussions", "releases",
  "actions", "commits", "wiki", "labels", "milestones", "graphs", "network",
  "stargazers", "forks", "watchers", "raw", "blame",
]);

const GQL_REPO_FIELDS = `
  nameWithOwner
  name
  owner { login }
  description
  stargazerCount
  forkCount
  repositoryTopics(first: 20) { nodes { topic { name } } }
  primaryLanguage { name }
  licenseInfo { spdxId key }
  createdAt
  pushedAt
  updatedAt
  url
  homepageUrl
  isArchived
  isFork
  defaultBranchRef { name }
  diskUsage
`;

export interface RepoRecord {
  full_name: string;
  name: string;
  owner: string;
  description: string;
  stars: number;
  forks: number;
  topics: string[];
  language: string;
  license: string;
  created_at: string;
  pushed_at: string;
  updated_at: string;
  url: string;
  homepage: string;
  archived: boolean;
  fork: boolean;
  default_branch: string;
  size: number;
  meta_fetched_at?: number;
}

export interface TreeRecord {
  blood_files: number;
  package_paths: string[];
  package_shas?: Record<string, string>;
  workspace_paths?: string[];
  truncated?: boolean;
  unknown: boolean;
  pushed_at: string;
  branch: string;
  bootstrapped?: boolean;
}

export interface CandidateRecord {
  key: string;
  full_name: string;
  sources: string[];
  seed: boolean;
  last_seen_at: string;
}

export interface CrawlerStateData {
  version: 1;
  last_discovery_at: string;
  candidates: Record<string, CandidateRecord>;
  repos: Record<string, RepoRecord>;
  trees: Record<string, TreeRecord>;
  packages: Record<string, { pushed_at: string; branch: string; names: string[] }>;
  blobs: Record<string, string>;
}

export interface CrawlOutput {
  state: CrawlerStateData;
  projectsPayload: {
    meta: Record<string, unknown>;
    projects: Array<Record<string, unknown>>;
  };
  statusPayload: Record<string, unknown>;
  snapshotMeta: { generated_at: string };
}

function utcNowIso(tsMs = Date.now()): string {
  return new Date(tsMs).toISOString().replace(/\.\d{3}Z$/, "Z");
}

class Budget {
  remaining: number;
  used = 0;

  constructor(maxSubrequests: number) {
    this.remaining = maxSubrequests;
  }

  tryTake(): boolean {
    if (this.remaining <= 0) return false;
    this.remaining -= 1;
    this.used += 1;
    return true;
  }
}

async function mapConcurrent<T, R>(
  items: readonly T[],
  concurrency: number,
  fn: (item: T, index: number) => Promise<R>,
): Promise<R[]> {
  const results = new Array<R>(items.length);
  let next = 0;
  const workers = Array.from({ length: Math.min(concurrency, items.length) }, async () => {
    while (true) {
      const idx = next++;
      if (idx >= items.length) break;
      results[idx] = await fn(items[idx]!, idx);
    }
  });
  await Promise.all(workers);
  return results;
}

function normalizeRestRepo(raw: Record<string, any>, nowSec: number): RepoRecord {
  const fullName = String(raw.full_name || "");
  const owner = String((raw.owner && raw.owner.login) || fullName.split("/")[0] || "");
  const lic = raw.license;
  const licenseId = lic && typeof lic === "object" ? String(lic.spdx_id || lic.key || "") : "";
  return {
    full_name: fullName,
    name: String(raw.name || fullName.split("/").pop() || ""),
    owner,
    description: String(raw.description || ""),
    stars: Number(raw.stargazers_count || 0),
    forks: Number(raw.forks_count || 0),
    topics: Array.isArray(raw.topics) ? raw.topics.map((t: unknown) => String(t).toLowerCase()) : [],
    language: String(raw.language || ""),
    license: licenseId === "NOASSERTION" || licenseId === "OTHER" ? "" : licenseId,
    created_at: String(raw.created_at || ""),
    pushed_at: String(raw.pushed_at || ""),
    updated_at: String(raw.updated_at || ""),
    url: String(raw.html_url || (fullName ? `https://github.com/${fullName}` : "")),
    homepage: String(raw.homepage || ""),
    archived: Boolean(raw.archived),
    fork: Boolean(raw.fork),
    default_branch: String(raw.default_branch || ""),
    size: Number(raw.size || 0),
    meta_fetched_at: nowSec,
  };
}

function normalizeGraphqlRepo(node: Record<string, any>, nowSec: number): RepoRecord {
  const fullName = String(node.nameWithOwner || "");
  const parts = fullName.split("/");
  const owner = String((node.owner && node.owner.login) || parts[0] || "");
  const lic = node.licenseInfo;
  const licenseId = lic && typeof lic === "object" ? String(lic.spdxId || lic.key || "") : "";
  const topicNodes = (node.repositoryTopics && node.repositoryTopics.nodes) || [];
  const topics: string[] = [];
  for (const item of topicNodes) {
    const name = item && item.topic && item.topic.name;
    if (name) topics.push(String(name).toLowerCase());
  }
  return {
    full_name: fullName,
    name: String(node.name || parts[parts.length - 1] || ""),
    owner,
    description: String(node.description || ""),
    stars: Number(node.stargazerCount || 0),
    forks: Number(node.forkCount || 0),
    topics,
    language: String((node.primaryLanguage && node.primaryLanguage.name) || ""),
    license: licenseId === "NOASSERTION" || licenseId === "OTHER" ? "" : licenseId,
    created_at: String(node.createdAt || ""),
    pushed_at: String(node.pushedAt || ""),
    updated_at: String(node.updatedAt || ""),
    url: String(node.url || (fullName ? `https://github.com/${fullName}` : "")),
    homepage: String(node.homepageUrl || ""),
    archived: Boolean(node.isArchived),
    fork: Boolean(node.isFork),
    default_branch: String((node.defaultBranchRef && node.defaultBranchRef.name) || ""),
    size: Number(node.diskUsage || 0),
    meta_fetched_at: nowSec,
  };
}

function isExplicitBlood(repo: RepoRecord): boolean {
  for (const topic of repo.topics) {
    if (BLOOD_TOPICS.has(topic)) return true;
  }
  const haystack = `${repo.description} ${repo.homepage} ${repo.topics.join(" ")}`.toLowerCase();
  const needles = [
    "blood-lang", "blood lang", "blood language", "blood programming language",
    "written in blood", "built in blood", "built with blood",
    "source.blood", "blood compiler", "tree-sitter-blood", "blood vscode",
  ];
  return needles.some((n) => haystack.includes(n));
}

function packageNameFromText(text: string): string {
  const blockMatch = /\bPackage\s*\{/.exec(text);
  const tail = blockMatch ? text.slice(blockMatch.index + blockMatch[0].length) : text;
  const nameMatch = PACKAGE_NAME_RE.exec(tail);
  return nameMatch && nameMatch[1] ? nameMatch[1].trim() : "";
}

function pagePastCutoff(timestamps: string[], sinceIso: string | null): boolean {
  if (!sinceIso || timestamps.length === 0) return false;
  let older = 0;
  for (const ts of timestamps) {
    if (ts < sinceIso) older += 1;
  }
  return older * 4 >= timestamps.length * 3;
}

/**
 * Bootstrap initial crawler state from the deployed static `/_data/projects.json`
 * snapshot so the very first Worker cron starts warm instead of re-crawling 7,000+ repos.
 */
export function bootstrapStateFromProjectsJson(rawJson: string): CrawlerStateData {
  const doc = JSON.parse(rawJson) as {
    meta?: { generated_at?: string };
    projects?: Array<Record<string, any>>;
  };
  const projects = Array.isArray(doc.projects) ? doc.projects : [];
  const generatedAt = String((doc.meta && doc.meta.generated_at) || utcNowIso());
  const generatedSec = Math.floor(Date.parse(generatedAt) / 1000) || Math.floor(Date.now() / 1000);

  const candidates: Record<string, CandidateRecord> = {};
  const repos: Record<string, RepoRecord> = {};
  const trees: Record<string, TreeRecord> = {};
  const packages: Record<string, { pushed_at: string; branch: string; names: string[] }> = {};

  for (const p of projects) {
    const fullName = String(p.repo || p.id || "").trim();
    if (!fullName.includes("/")) continue;
    const key = fullName.toLowerCase();
    const sources = Array.isArray(p.sources) ? p.sources.map(String) : [];
    candidates[key] = {
      key,
      full_name: fullName,
      sources,
      seed: sources.some((s) => s.startsWith("seed:")),
      last_seen_at: generatedAt,
    };
    const pushedAt = String(p.pushed_at || "");
    repos[key] = {
      full_name: fullName,
      name: String(p.name || fullName.split("/").pop() || ""),
      owner: String(p.owner || fullName.split("/")[0] || ""),
      description: String(p.description || ""),
      stars: Number(p.stars || 0),
      forks: Number(p.forks || 0),
      topics: Array.isArray(p.topics) ? p.topics.map((t: unknown) => String(t).toLowerCase()) : [],
      language: String(p.language || ""),
      license: String(p.license || ""),
      created_at: String(p.created_at || ""),
      pushed_at: pushedAt,
      updated_at: String(p.updated_at || ""),
      url: String(p.url || `https://github.com/${fullName}`),
      homepage: String(p.homepage || ""),
      archived: Boolean(p.archived),
      fork: Boolean(p.fork),
      default_branch: "",
      size: 1,
      meta_fetched_at: generatedSec,
    };
    const pkgNames = Array.isArray(p.package_names) ? p.package_names.map(String) : [];
    trees[key] = {
      blood_files: Number(p.blood_files || 0),
      package_paths: [],
      unknown: Boolean(p.blood_files_unknown),
      pushed_at: pushedAt,
      branch: "",
      bootstrapped: true,
    };
    packages[key] = {
      pushed_at: pushedAt,
      branch: "",
      names: pkgNames,
    };
  }

  return {
    version: 1,
    last_discovery_at: generatedAt,
    candidates,
    repos,
    trees,
    packages,
    blobs: {},
  };
}

export async function runHourlyCrawl(
  initialState: CrawlerStateData,
  githubToken: string,
): Promise<CrawlOutput> {
  const startedMs = Date.now();
  const startedIso = utcNowIso(startedMs);
  const nowSec = Math.floor(startedMs / 1000);
  const budget = new Budget(650);

  const state: CrawlerStateData = {
    version: 1,
    last_discovery_at: initialState.last_discovery_at,
    candidates: { ...initialState.candidates },
    repos: { ...initialState.repos },
    trees: { ...initialState.trees },
    packages: { ...initialState.packages },
    blobs: { ...initialState.blobs },
  };

  const apiCalls = { core: 0, graphql: 0, search: 0, code_search: 0 };
  let coreRemaining = 5000;
  let coreReset = 0;
  let searchRemaining = 30;
  let codeRemaining = 10;

  const ghHeaders = {
    Accept: "application/vnd.github+json",
    "User-Agent": USER_AGENT,
    "X-GitHub-Api-Version": "2022-11-28",
    Authorization: `Bearer ${githubToken}`,
  };

  async function ghRest(
    path: string,
    bucket: keyof typeof apiCalls,
    params?: Record<string, string | number>,
  ): Promise<{ status: number; data: any }> {
    if (!budget.tryTake()) return { status: 0, data: null };
    const url = new URL(path.startsWith("http") ? path : `https://api.github.com/${path.replace(/^\/+/, "")}`);
    if (params) {
      for (const [k, v] of Object.entries(params)) url.searchParams.set(k, String(v));
    }
    try {
      const resp = await fetch(url.toString(), { headers: ghHeaders });
      apiCalls[bucket] += 1;
      const rem = resp.headers.get("x-ratelimit-remaining");
      const rst = resp.headers.get("x-ratelimit-reset");
      if (rem !== null) {
        const parsed = Number.parseInt(rem, 10);
        if (!Number.isNaN(parsed)) {
          if (bucket === "core") coreRemaining = parsed;
          else if (bucket === "search") searchRemaining = parsed;
          else if (bucket === "code_search") codeRemaining = parsed;
        }
      }
      if (rst !== null && bucket === "core") {
        const parsed = Number.parseInt(rst, 10);
        if (!Number.isNaN(parsed)) coreReset = parsed;
      }
      if (!resp.ok) return { status: resp.status, data: null };
      const data = await resp.json().catch(() => null);
      return { status: resp.status, data };
    } catch {
      return { status: 0, data: null };
    }
  }

  async function ghGraphql(query: string, variables?: Record<string, unknown>): Promise<{ status: number; data: any }> {
    if (!budget.tryTake()) return { status: 0, data: null };
    try {
      const resp = await fetch("https://api.github.com/graphql", {
        method: "POST",
        headers: { ...ghHeaders, "Content-Type": "application/json" },
        body: JSON.stringify(variables ? { query, variables } : { query }),
      });
      apiCalls.graphql += 1;
      if (!resp.ok) return { status: resp.status, data: null };
      const data = await resp.json().catch(() => null);
      return { status: resp.status, data };
    } catch {
      return { status: 0, data: null };
    }
  }

  async function fetchRawText(url: string): Promise<{ status: number; text: string | null }> {
    if (!budget.tryTake()) return { status: 0, text: null };
    try {
      const resp = await fetch(url, { headers: { "User-Agent": USER_AGENT } });
      if (!resp.ok) return { status: resp.status, text: null };
      return { status: resp.status, text: await resp.text() };
    } catch {
      return { status: 0, text: null };
    }
  }

  function addCandidate(fullName: string, source: string, seed = false): void {
    const clean = fullName.trim().replace(/^\/+|\/+$/g, "");
    const parts = clean.split("/");
    if (parts.length !== 2 || !parts[0] || !parts[1]) return;
    const key = clean.toLowerCase();
    const existing = state.candidates[key];
    if (!existing) {
      state.candidates[key] = {
        key,
        full_name: clean,
        sources: [source],
        seed,
        last_seen_at: startedIso,
      };
      return;
    }
    if (!existing.sources.includes(source)) existing.sources.push(source);
    existing.last_seen_at = startedIso;
    if (seed) existing.seed = true;
    if (source.startsWith("search:") || source.startsWith("code:")) existing.full_name = clean;
  }

  function clearSeedSource(source: string): void {
    for (const c of Object.values(state.candidates)) {
      if (c.sources.includes(source)) {
        c.sources = c.sources.filter((s) => s !== source);
        c.seed = c.sources.some((s) => s.startsWith("seed:"));
      }
    }
  }

  // 0. Check current rate limits
  const rl = await ghRest("rate_limit", "core");
  if (rl.status === 200 && rl.data && rl.data.resources) {
    const res = rl.data.resources;
    if (res.core) {
      coreRemaining = Number(res.core.remaining ?? coreRemaining);
      coreReset = Number(res.core.reset ?? coreReset);
    }
    if (res.search) searchRemaining = Number(res.search.remaining ?? searchRemaining);
    if (res.code_search) codeRemaining = Number(res.code_search.remaining ?? codeRemaining);
  }

  // 1. Seed lists (parallel)
  await Promise.all(
    SEED_LISTS.map(async ([name, url, spec]) => {
      const { status, text } = await fetchRawText(url);
      if (status !== 200 || text === null) return;
      const source = `seed:${name}`;
      clearSeedSource(source);

      const parseLinks = (body: string) => {
        GITHUB_LINK_RE.lastIndex = 0;
        let m: RegExpExecArray | null;
        while ((m = GITHUB_LINK_RE.exec(body)) !== null) {
          const owner = m[1]!;
          const repo = m[2]!.replace(/[.,);:'"]+$/, "").replace(/\.git$/, "");
          if (
            RESERVED_OWNERS.has(owner.toLowerCase()) ||
            NON_REPO_SEGMENTS.has(repo.toLowerCase()) ||
            repo === "" || repo === "." || repo === ".." || repo.toLowerCase() === "github.com"
          ) {
            continue;
          }
          addCandidate(`${owner}/${repo}`, source, true);
        }
      };

      if (spec.startsWith("json:")) {
        try {
          const doc = JSON.parse(text);
          const parts = spec.split(":");
          let arr: any = doc;
          for (const part of parts.slice(1, -1)) arr = arr && typeof arr === "object" ? arr[part] : null;
          const field = parts[parts.length - 1]!;
          if (Array.isArray(arr)) {
            for (const item of arr) {
              const val = item && typeof item === "object" ? item[field] : null;
              if (typeof val === "string") {
                if (val.includes("github.com/")) parseLinks(val);
                else addCandidate(val, source, true);
              }
            }
          }
        } catch {
          // ignore malformed seed json
        }
      } else if (spec.startsWith("links:")) {
        try {
          const doc = JSON.parse(text);
          const parts = spec.split(":");
          let arr: any = doc;
          for (const part of parts.slice(1)) arr = arr && typeof arr === "object" ? arr[part] : null;
          if (Array.isArray(arr)) {
            for (const item of arr) {
              if (item && typeof item === "object") {
                for (const field of ["url", "repo", "repository", "github", "homepage"]) {
                  const val = item[field];
                  if (typeof val === "string" && val.includes("github.com/")) parseLinks(val);
                }
              }
            }
          } else {
            parseLinks(text);
          }
        } catch {
          parseLinks(text);
        }
      } else {
        parseLinks(text);
      }
    }),
  );

  // 2. Discovery: incremental repo search + code search
  const lastDiscoveryMs = Date.parse(state.last_discovery_at || "");
  const sinceIso =
    !Number.isNaN(lastDiscoveryMs) && startedMs - lastDiscoveryMs < 14 * 86400 * 1000
      ? utcNowIso(lastDiscoveryMs - 2 * 3600 * 1000)
      : null;

  const freshFromSearch = new Set<string>();
  const uniqueRepoQueries: Array<{ q: string; extra: string[] }> = [];
  const hasOrgAnomalyco = REPO_QUERIES.includes("org:anomalyco");
  for (const q of REPO_QUERIES) {
    if (q === "user:anomalyco" && hasOrgAnomalyco) continue;
    const extra = q === "org:anomalyco" && REPO_QUERIES.includes("user:anomalyco") ? ["search:user:anomalyco"] : [];
    uniqueRepoQueries.push({ q, extra });
  }
  uniqueRepoQueries.sort((a, b) => (BROAD_QUERIES.has(a.q) ? 1 : 0) - (BROAD_QUERIES.has(b.q) ? 1 : 0));

  let restSearchBudget = Math.min(24, Math.max(0, searchRemaining - 2));
  const claimRestSearch = (): boolean => {
    if (restSearchBudget <= 0) return false;
    restSearchBudget -= 1;
    return true;
  };

  async function searchRepoGql(query: string, extra: string[]): Promise<void> {
    const source = `search:${query}`;
    const qStr = `${query} fork:false ${sinceIso ? "sort:updated-desc" : "sort:stars-desc"}`;
    const gql = `
      query($q: String!, $cursor: String) {
        search(query: $q, type: REPOSITORY, first: 100, after: $cursor) {
          pageInfo { hasNextPage endCursor }
          nodes {
            ... on Repository {
              nameWithOwner
              updatedAt
              pushedAt
            }
          }
        }
      }
    `;
    let cursor: string | null = null;
    for (let page = 1; page <= 5; page += 1) {
      const { status, data } = await ghGraphql(gql, { q: qStr, cursor });
      if (status !== 200 || !data?.data?.search) break;
      const sr = data.data.search;
      const nodes: Array<{ nameWithOwner?: string; updatedAt?: string; pushedAt?: string }> = (sr.nodes || []).filter(
        (n: any) => n && typeof n.nameWithOwner === "string",
      );
      const timestamps: string[] = [];
      for (const node of nodes) {
        const fn = node.nameWithOwner!;
        addCandidate(fn, source);
        for (const es of extra) addCandidate(fn, es);
        const ts = String(node.updatedAt || "") > String(node.pushedAt || "") ? String(node.updatedAt || "") : String(node.pushedAt || "");
        timestamps.push(ts);
      }
      if (pagePastCutoff(timestamps, sinceIso)) break;
      if (!sr.pageInfo?.hasNextPage || !sr.pageInfo?.endCursor) break;
      cursor = String(sr.pageInfo.endCursor);
    }
  }

  async function searchRepoRest(query: string, extra: string[]): Promise<boolean> {
    const source = `search:${query}`;
    for (let page = 1; page <= 3; page += 1) {
      if (!claimRestSearch()) return false;
      const { status, data } = await ghRest("search/repositories", "search", {
        q: `${query} fork:false`,
        sort: sinceIso ? "updated" : "stars",
        order: "desc",
        per_page: 100,
        page,
      });
      if (status !== 200 || !data || !Array.isArray(data.items)) break;
      const items = data.items as Array<Record<string, any>>;
      const timestamps: string[] = [];
      for (const item of items) {
        const fn = String(item.full_name || "");
        if (!fn) continue;
        addCandidate(fn, source);
        for (const es of extra) addCandidate(fn, es);
        const key = fn.toLowerCase();
        state.repos[key] = normalizeRestRepo(item, nowSec);
        freshFromSearch.add(key);
        const u = String(item.updated_at || "");
        const p = String(item.pushed_at || "");
        timestamps.push(u > p ? u : p);
      }
      if (pagePastCutoff(timestamps, sinceIso)) break;
      if (items.length < 100 || page * 100 >= Math.min(Number(data.total_count || 0), 1000)) break;
    }
    return true;
  }

  await Promise.all([
    mapConcurrent(uniqueRepoQueries, 6, async ({ q, extra }) => {
      if (BROAD_QUERIES.has(q)) {
        await searchRepoGql(q, extra);
      } else {
        const completed = await searchRepoRest(q, extra);
        if (!completed) await searchRepoGql(q, extra);
      }
    }),
    (async () => {
      const codePages: Array<{ q: string; page: number }> = [];
      const budgetCode = Math.min(6, Math.max(0, codeRemaining));
      const wsPages = Math.min(4, budgetCode);
      const pkgPages = Math.max(0, budgetCode - wsPages);
      for (let p = 1; p <= wsPages; p += 1) codePages.push({ q: CODE_QUERIES[0]!, page: p });
      for (let p = 1; p <= pkgPages; p += 1) codePages.push({ q: CODE_QUERIES[1]!, page: p });
      await mapConcurrent(codePages, 3, async ({ q, page }) => {
        const { status, data } = await ghRest("search/code", "code_search", {
          q,
          sort: "indexed",
          order: "desc",
          per_page: 100,
          page,
        });
        if (status !== 200 || !data || !Array.isArray(data.items)) return;
        const source = `code:${q}`;
        for (const item of data.items) {
          const fn = item?.repository?.full_name;
          if (typeof fn === "string" && fn.includes("/")) addCandidate(fn, source);
        }
      });
    })(),
  ]);

  // 3. Refresh metadata via batched GraphQL (50 repos/call, max 30 batches = 1,500 repos/hour)
  const candidatesList = Object.values(state.candidates);
  const toRefresh = candidatesList
    .filter((c) => !freshFromSearch.has(c.key))
    .sort((a, b) => {
      const ra = state.repos[a.key]?.meta_fetched_at ?? 0;
      const rb = state.repos[b.key]?.meta_fetched_at ?? 0;
      return ra - rb;
    })
    .slice(0, 1500);

  const metaStats = {
    cache: candidatesList.length - toRefresh.length,
    fetched: 0,
    missing: 0,
    skipped: 0,
  };
  const renamed: Record<string, string> = {};
  const removed = new Set<string>();

  const batches: CandidateRecord[][] = [];
  for (let i = 0; i < toRefresh.length; i += 50) batches.push(toRefresh.slice(i, i + 50));

  await mapConcurrent(batches, 10, async (batch) => {
    const valid: Array<{ idx: number; cand: CandidateRecord; owner: string; name: string }> = [];
    for (let i = 0; i < batch.length; i += 1) {
      const cand = batch[i]!;
      const parts = cand.full_name.split("/");
      if (parts.length === 2 && VALID_NAME_RE.test(parts[0]!) && VALID_NAME_RE.test(parts[1]!)) {
        valid.push({ idx: i, cand, owner: parts[0]!, name: parts[1]! });
      } else {
        metaStats.missing += 1;
        removed.add(cand.key);
      }
    }
    if (valid.length === 0) return;

    const fragments = valid
      .map(
        ({ idx, owner, name }) =>
          `r${idx}: repository(owner: ${JSON.stringify(owner)}, name: ${JSON.stringify(name)}) { ${GQL_REPO_FIELDS} }`,
      )
      .join(" ");
    const { status, data } = await ghGraphql(`query { ${fragments} }`);
    if (status !== 200 || !data?.data) {
      metaStats.skipped += valid.length;
      return;
    }

    const errorsByAlias: Record<string, string> = {};
    for (const err of data.errors || []) {
      const alias = err?.path?.[0];
      if (typeof alias === "string") errorsByAlias[alias] = String(err.type || "ERROR");
    }

    for (const { idx, cand } of valid) {
      const alias = `r${idx}`;
      const node = data.data[alias];
      if (node && typeof node === "object" && node.nameWithOwner) {
        const norm = normalizeGraphqlRepo(node, nowSec);
        state.repos[cand.key] = norm;
        const newKey = norm.full_name.toLowerCase();
        if (newKey !== cand.key) {
          state.repos[newKey] = norm;
          renamed[cand.key] = newKey;
        }
        metaStats.fetched += 1;
      } else if (errorsByAlias[alias] === "NOT_FOUND") {
        delete state.repos[cand.key];
        removed.add(cand.key);
        metaStats.missing += 1;
      } else {
        metaStats.skipped += 1;
      }
    }
  });

  // Resolve renames and removals
  for (const [oldKey, newKey] of Object.entries(renamed)) {
    const old = state.candidates[oldKey];
    if (!old) continue;
    const target = state.candidates[newKey];
    if (target) {
      for (const s of old.sources) {
        if (!target.sources.includes(s)) target.sources.push(s);
      }
      target.seed = target.seed || old.seed;
    } else {
      state.candidates[newKey] = { ...old, key: newKey };
    }
    if (oldKey !== newKey) {
      delete state.candidates[oldKey];
      delete state.repos[oldKey];
    }
  }
  for (const key of removed) {
    delete state.candidates[key];
    delete state.repos[key];
  }

  // 4. Git trees for repos whose pushed_at/branch changed (capped at 150 trees per hour)
  const reposNeedingTree = Object.values(state.repos)
    .filter((repo) => {
      const key = repo.full_name.toLowerCase();
      const t = state.trees[key];
      if (!t || t.unknown) return true;
      // Note: bootstrapped trees have branch === "" until first fresh tree fetch;
      // only re-fetch bootstrapped trees when pushed_at actually changes.
      if (t.pushed_at !== repo.pushed_at) return true;
      if (t.branch !== "" && t.branch !== repo.default_branch) return true;
      return false;
    })
    .sort((a, b) => {
      const ta = state.trees[a.full_name.toLowerCase()];
      const tb = state.trees[b.full_name.toLowerCase()];
      const ua = !ta || ta.unknown ? 0 : 1;
      const ub = !tb || tb.unknown ? 0 : 1;
      if (ua !== ub) return ua - ub;
      return b.pushed_at.localeCompare(a.pushed_at);
    })
    .slice(0, 150);

  await mapConcurrent(reposNeedingTree, 15, async (repo) => {
    const key = repo.full_name.toLowerCase();
    if (!repo.default_branch && repo.size === 0) {
      state.trees[key] = {
        blood_files: 0,
        package_paths: [],
        package_shas: {},
        workspace_paths: [],
        truncated: false,
        unknown: false,
        pushed_at: repo.pushed_at,
        branch: repo.default_branch,
      };
      return;
    }
    if (coreRemaining <= 25) return;
    const branch = repo.default_branch || "main";
    const { status, data } = await ghRest(
      `repos/${repo.full_name}/git/trees/${encodeURIComponent(branch)}`,
      "core",
      { recursive: 1 },
    );
    if (status === 200 && data && Array.isArray(data.tree)) {
      let bloodFiles = 0;
      const packagePaths: string[] = [];
      const packageShas: Record<string, string> = {};
      const workspacePaths: string[] = [];
      for (const item of data.tree) {
        if (item?.type !== "blob") continue;
        const p = String(item.path || "");
        const low = p.toLowerCase();
        const base = low.slice(low.lastIndexOf("/") + 1);
        if (low.endsWith(".blood")) bloodFiles += 1;
        if (base === "package.blood" && packagePaths.length < 400) {
          packagePaths.push(p);
          if (item.sha) packageShas[p] = String(item.sha);
        } else if (base === "workspace.blood" && workspacePaths.length < 20) {
          workspacePaths.push(p);
        }
      }
      state.trees[key] = {
        blood_files: bloodFiles,
        package_paths: packagePaths,
        package_shas: packageShas,
        workspace_paths: workspacePaths,
        truncated: Boolean(data.truncated),
        unknown: false,
        pushed_at: repo.pushed_at,
        branch: repo.default_branch,
      };
    } else if (status === 404 || status === 409 || status === 422) {
      state.trees[key] = {
        blood_files: 0,
        package_paths: [],
        package_shas: {},
        workspace_paths: [],
        truncated: false,
        unknown: false,
        pushed_at: repo.pushed_at,
        branch: repo.default_branch,
      };
    }
  });

  // 5. Filter Blood projects
  const byKey = new Map<string, { repo: RepoRecord; tree: TreeRecord; sources: Set<string>; seed: boolean }>();
  let droppedNoise = 0;
  for (const cand of Object.values(state.candidates)) {
    const repo = state.repos[cand.key];
    if (!repo) continue;
    const rkey = repo.full_name.toLowerCase();
    const tree: TreeRecord = state.trees[rkey] ?? {
      blood_files: -1,
      package_paths: [],
      unknown: true,
      pushed_at: repo.pushed_at,
      branch: repo.default_branch,
    };
    const isSeed = cand.seed;
    const isCode = cand.sources.some((s) => s.startsWith("code:"));
    const hasTopic = repo.topics.some((t) => BLOOD_TOPICS.has(t));
    const keep = tree.blood_files > 0 || isSeed || isCode || hasTopic || isExplicitBlood(repo);
    if (!keep) {
      droppedNoise += 1;
      continue;
    }
    let entry = byKey.get(rkey);
    if (!entry) {
      entry = { repo, tree, sources: new Set(), seed: false };
      byKey.set(rkey, entry);
    }
    for (const s of cand.sources) entry.sources.add(s);
    entry.seed = entry.seed || isSeed;
  }

  // 6. Resolve package names (blob SHA deduplicated)
  const blobsToFetch = new Map<string, { fullName: string; branch: string; path: string }>();
  for (const { repo, tree } of byKey.values()) {
    const rkey = repo.full_name.toLowerCase();
    const pkgCache = state.packages[rkey];
    if (
      pkgCache &&
      pkgCache.pushed_at === repo.pushed_at &&
      (pkgCache.branch === repo.default_branch || pkgCache.branch === "")
    ) {
      continue;
    }
    const shas = tree.package_shas || {};
    const branch = repo.default_branch || "main";
    for (const p of tree.package_paths || []) {
      const sha = shas[p];
      if (sha && state.blobs[sha] === undefined && !blobsToFetch.has(sha)) {
        blobsToFetch.set(sha, { fullName: repo.full_name, branch, path: p });
      }
    }
  }

  const blobEntries = Array.from(blobsToFetch.entries()).slice(0, Math.max(0, budget.remaining));
  await mapConcurrent(blobEntries, 20, async ([sha, info]) => {
    const branchQ = encodeURIComponent(info.branch);
    const repoQ = info.fullName.split("/").map(encodeURIComponent).join("/");
    const pathQ = info.path.split("/").map(encodeURIComponent).join("/");
    const { status, text } = await fetchRawText(`${RAW_BASE}${repoQ}/${branchQ}/${pathQ}`);
    if (status === 200 && text !== null) {
      const name = packageNameFromText(text);
      state.blobs[sha] = name.length <= 80 ? name : "";
    }
  });

  // 7. Assemble final projects.json + crawl_status.json
  const projects: Array<Record<string, unknown>> = [];
  const sourceCounts: Record<string, number> = {};
  let totalStars = 0;
  let totalBloodFiles = 0;
  const allPackages = new Set<string>();

  for (const { repo, tree, sources } of byKey.values()) {
    const rkey = repo.full_name.toLowerCase();
    let packageNames: string[] = [];
    const pkgPaths = tree.package_paths || [];
    const pkgCache = state.packages[rkey];
    if (pkgPaths.length === 0) {
      if (pkgCache && (tree.bootstrapped || tree.pushed_at !== repo.pushed_at)) {
        // Tree is bootstrapped or awaiting refresh for a newer push: keep prior package names.
        packageNames = pkgCache.names;
      } else {
        packageNames = [];
        state.packages[rkey] = {
          pushed_at: repo.pushed_at,
          branch: repo.default_branch,
          names: [],
        };
      }
    } else if (pkgPaths.length > 0) {
      const shas = tree.package_shas || {};
      const names = new Set<string>();
      let incomplete = false;
      for (const p of pkgPaths) {
        const sha = shas[p];
        const name = sha ? state.blobs[sha] : undefined;
        if (name === undefined) {
          incomplete = true;
        } else if (name) {
          names.add(name);
        }
      }
      if (incomplete && pkgCache) {
        // Preserve previously known package names until remaining blobs finish fetching.
        packageNames = Array.from(new Set([...pkgCache.names, ...names])).sort();
      } else {
        packageNames = Array.from(names).sort();
        if (!incomplete) {
          state.packages[rkey] = {
            pushed_at: repo.pushed_at,
            branch: repo.default_branch,
            names: packageNames,
          };
        }
      }
    }

    const sortedSources = Array.from(sources).sort();
    const bloodFiles = Math.max(0, Number(tree.blood_files || 0));
    const kind = bloodFiles > 0 ? "blood" : "ecosystem";
    projects.push({
      id: repo.full_name,
      repo: repo.full_name,
      name: repo.name,
      owner: repo.owner,
      stars: repo.stars,
      forks: repo.forks,
      description: repo.description,
      url: repo.url,
      homepage: repo.homepage,
      topics: repo.topics,
      language: repo.language,
      license: repo.license,
      created_at: repo.created_at,
      pushed_at: repo.pushed_at,
      updated_at: repo.updated_at,
      archived: repo.archived,
      fork: repo.fork,
      blood_files: tree.unknown ? -1 : bloodFiles,
      blood_files_unknown: Boolean(tree.unknown),
      package_names: packageNames,
      kind,
      sources: sortedSources,
    });

    totalStars += repo.stars;
    if (bloodFiles > 0) totalBloodFiles += bloodFiles;
    for (const pk of packageNames) allPackages.add(pk);
    for (const s of sortedSources) sourceCounts[s] = (sourceCounts[s] || 0) + 1;
  }

  projects.sort((a, b) => {
    const starDiff = Number(b.stars || 0) - Number(a.stars || 0);
    if (starDiff !== 0) return starDiff;
    const nameDiff = String(a.name || "").toLowerCase().localeCompare(String(b.name || "").toLowerCase());
    if (nameDiff !== 0) return nameDiff;
    return String(a.owner || "").toLowerCase().localeCompare(String(b.owner || "").toLowerCase());
  });

  const finishedIso = utcNowIso();
  const durationS = Math.round(((Date.now() - startedMs) / 1000) * 10) / 10;
  const bloodCount = projects.filter((p) => p.kind === "blood").length;
  const sortedSourceCounts = Object.fromEntries(
    Object.entries(sourceCounts).sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0])),
  );

  state.last_discovery_at = startedIso;

  const projectsPayload = {
    meta: {
      generated_at: finishedIso,
      duration_s: durationS,
      total: projects.length,
      blood_projects: bloodCount,
      ecosystem_projects: projects.length - bloodCount,
      total_stars: totalStars,
      total_blood_files: totalBloodFiles,
      unique_package_names: allPackages.size,
      fork_count: projects.filter((p) => Boolean(p.fork)).length,
      source_counts: sortedSourceCounts,
      queries: { repositories: REPO_QUERIES, code: CODE_QUERIES },
      seed_lists: SEED_LISTS.map(([name]) => name),
      stats: {
        candidates: Object.keys(state.candidates).length,
        metadata: metaStats,
        dropped_non_blood: droppedNoise,
        missing_repos: metaStats.missing,
        api_calls: apiCalls,
        subrequests_used: budget.used,
        core_remaining: coreRemaining,
        core_reset: coreReset,
      },
    },
    projects,
  };

  const summary = `Catalogued ${projects.length} projects (${bloodCount} with .blood files, ${allPackages.size} package names) in ${durationS}s`;
  const statusPayload = {
    state: "done",
    phase: "done",
    message: summary,
    started_at: startedIso,
    updated_at: finishedIso,
    finished_at: finishedIso,
    processed: projects.length,
    total: projects.length,
    found: projects.length,
    errors: [],
    hosted: true,
    cron: "0 * * * *",
    generated_at: finishedIso,
    hosted_message: "Refreshed hourly via Cloudflare Worker cron (0 * * * *).",
  };

  return {
    state,
    projectsPayload,
    statusPayload,
    snapshotMeta: { generated_at: finishedIso },
  };
}
