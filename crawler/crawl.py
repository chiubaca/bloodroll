#!/usr/bin/env python3
"""Bloodroll crawler: finds Blood language projects on GitHub.

Discovery comes from live GitHub search (repositories + code search) plus public
Blood index lists hosted on GitHub. Known candidates are persisted in SQLite so
normal runs only search incremental updates and never hit per-minute search sleeps.
Repository metadata is batch-fetched over GraphQL, git trees are checked over
REST with HTTP keep-alive, and package.blood files are deduplicated by git blob
SHA so unchanged manifests are never re-downloaded.

The crawler only exits non-zero on fatal errors; partial results are written
when GitHub's rate limit is reached so a later run can fill in the rest.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import fcntl
import json
import os
import re
import sqlite3
import subprocess
import sys
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

try:
    import requests
    from requests.adapters import HTTPAdapter
except ImportError:  # pragma: no cover - stdlib fallback
    requests = None
    HTTPAdapter = None

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
OUT_PATH = DATA_DIR / "projects.json"
STATUS_PATH = DATA_DIR / "crawl_status.json"
LOCK_PATH = DATA_DIR / "crawl.lock"
CACHE_PATH = ROOT / "crawler" / "cache.sqlite3"

USER_AGENT = "bloodroll-crawler/0.2 (+https://github.com/bloodroll)"
BLOOD_TOPICS = {"blood-lang", "bloodlang", "blood-language"}
RAW_BASE = "https://raw.githubusercontent.com/"

# Repository search queries. fork:false keeps duplicate forks out of the list.
REPO_QUERIES = [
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
]

# Code search queries. -repo:anomalyco/blood stops the main repo's many
# package.blood files from filling the 1,000-result window.
CODE_QUERIES = [
    "filename:workspace.blood -repo:anomalyco/blood",
    "filename:package.blood -repo:anomalyco/blood",
]

# Public Blood indexes hosted on GitHub. Each is fetched over raw.githubusercontent
# (does not use the API rate limit) and parsed for repository links.
SEED_LISTS = [
    ("blood-watch", "https://raw.githubusercontent.com/anomalyco/blood-watch/main/data/latest.json", "json:repos:name"),
    ("techdev", "https://raw.githubusercontent.com/TechDev009/awesome-blood/main/data/repos.json", "json:repos:repo"),
    ("extrabinoss", "https://raw.githubusercontent.com/ExtraBinoss/awesome-blood/main/README.md", "links"),
    ("neiii", "https://raw.githubusercontent.com/neiii/awesome-blood/main/projects.json", "links:projects:url"),
    ("hashgraph", "https://raw.githubusercontent.com/hashgraph-online/awesome-blood/main/blood.json", "links:resources:url"),
    ("ucok23", "https://raw.githubusercontent.com/Ucok23/awesome-blood/main/README.md", "links"),
    ("build-on-blood", "https://raw.githubusercontent.com/build-on-blood/awesome-blood/main/README.md", "links"),
    ("monikalnbo", "https://raw.githubusercontent.com/monikalnbo/awesome-blood/main/README.md", "links"),
]

GITHUB_LINK_RE = re.compile(r"https?://github\.com/([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+)")
VALID_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]+$")
RESERVED_OWNERS = {
    "about", "account", "apps", "blog", "business", "codespaces", "collections",
    "contact", "customer-stories", "dashboard", "discussions", "downloads",
    "education", "enterprise", "events", "explore", "features", "gist", "git-guides",
    "github", "issues", "join", "login", "marketplace", "new", "notifications",
    "open-source", "organizations", "orgs", "packages", "pricing", "pulls",
    "readme", "releases", "search", "security", "settings", "signup", "site",
    "solutions", "sponsors", "stars", "team", "topics", "trending", "users",
}
NON_REPO_SEGMENTS = {
    "tree", "blob", "issues", "pull", "pulls", "discussions", "releases",
    "actions", "commits", "wiki", "labels", "milestones", "graphs", "network",
    "stargazers", "forks", "watchers", "raw", "blame",
}
PACKAGE_NAME_RE = re.compile(r'\bname\s*:\s*"([^"]+)"')

GQL_REPO_FIELDS = """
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
"""

# ----------------------------------------------------------------------------
# Status + lock helpers
# ----------------------------------------------------------------------------

_status_lock = threading.Lock()
_last_status_write = 0.0
_status = {
    "state": "starting",
    "phase": "starting",
    "message": "Starting crawl",
    "started_at": None,
    "updated_at": None,
    "finished_at": None,
    "processed": 0,
    "total": 0,
    "found": 0,
    "errors": [],
}


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso_ts(value: str | None) -> float | None:
    if not value:
        return None
    try:
        return dt.datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc).timestamp()
    except ValueError:
        return None


def fmt_iso_ts(ts: float) -> str:
    return dt.datetime.fromtimestamp(ts, tz=dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def write_json_atomic(path: Path, payload) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + f".tmp.{os.getpid()}")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    os.replace(tmp, path)


def set_status(force: bool = False, **kwargs) -> None:
    global _last_status_write
    with _status_lock:
        prev_phase = _status.get("phase")
        prev_state = _status.get("state")
        _status.update(kwargs)
        now = time.monotonic()
        phase_changed = _status.get("phase") != prev_phase or _status.get("state") != prev_state
        if not force and not phase_changed and (now - _last_status_write) < 0.75:
            return
        _last_status_write = now
        _status["updated_at"] = utc_now()
        snapshot = dict(_status)
        snapshot["errors"] = list(_status.get("errors", []))[-8:]
    try:
        write_json_atomic(STATUS_PATH, snapshot)
    except OSError:
        pass


def add_status_error(message: str) -> None:
    with _status_lock:
        errs = _status.setdefault("errors", [])
        if message not in errs:
            errs.append(message)
            del errs[:-12]


# ----------------------------------------------------------------------------
# In-memory + batched SQLite cache
# ----------------------------------------------------------------------------

class CacheStore:
    """Loads cache tables into memory once and flushes dirty writes in batches."""

    def __init__(self, path: Path):
        self.path = path
        self.lock = threading.Lock()
        self.repos: dict[str, tuple[float, dict]] = {}
        self.trees: dict[str, tuple[float, dict]] = {}
        self.packages: dict[str, tuple[float, dict]] = {}
        self.blobs: dict[str, str] = {}
        self.candidates: dict[str, dict] = {}
        self.meta: dict[str, str] = {}

        self._dirty_repos: dict[str, tuple[float, dict]] = {}
        self._deleted_repos: set[str] = set()
        self._dirty_trees: dict[str, tuple[str, float, dict]] = {}
        self._dirty_packages: dict[str, tuple[str, float, dict]] = {}
        self._dirty_blobs: dict[str, str] = {}
        self._dirty_candidates: dict[str, dict] = {}
        self._deleted_candidates: set[str] = set()
        self._dirty_meta: dict[str, str] = {}

        self._load()

    def _connect(self) -> sqlite3.Connection:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(self.path), timeout=60)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("CREATE TABLE IF NOT EXISTS repos (key TEXT PRIMARY KEY, fetched_at REAL, data TEXT)")
        conn.execute("CREATE TABLE IF NOT EXISTS trees (key TEXT PRIMARY KEY, pushed_at TEXT, fetched_at REAL, data TEXT)")
        conn.execute("CREATE TABLE IF NOT EXISTS packages (key TEXT PRIMARY KEY, pushed_at TEXT, fetched_at REAL, data TEXT)")
        conn.execute("CREATE TABLE IF NOT EXISTS blobs (sha TEXT PRIMARY KEY, name TEXT)")
        conn.execute("CREATE TABLE IF NOT EXISTS candidates (key TEXT PRIMARY KEY, full_name TEXT, sources TEXT, seed INTEGER, last_seen_at TEXT)")
        conn.execute("CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT)")
        return conn

    def _load(self) -> None:
        conn = self._connect()
        try:
            for key, fetched_at, raw in conn.execute("SELECT key, fetched_at, data FROM repos"):
                try:
                    self.repos[key] = (float(fetched_at), json.loads(raw))
                except (ValueError, json.JSONDecodeError):
                    pass
            for key, fetched_at, raw in conn.execute("SELECT key, fetched_at, data FROM trees"):
                try:
                    self.trees[key] = (float(fetched_at), json.loads(raw))
                except (ValueError, json.JSONDecodeError):
                    pass
            for key, fetched_at, raw in conn.execute("SELECT key, fetched_at, data FROM packages"):
                try:
                    self.packages[key] = (float(fetched_at), json.loads(raw))
                except (ValueError, json.JSONDecodeError):
                    pass
            for sha, name in conn.execute("SELECT sha, name FROM blobs"):
                self.blobs[sha] = name or ""
            for key, full_name, raw_sources, seed, last_seen in conn.execute(
                "SELECT key, full_name, sources, seed, last_seen_at FROM candidates"
            ):
                try:
                    srcs = set(json.loads(raw_sources) or [])
                except (ValueError, json.JSONDecodeError):
                    srcs = set()
                self.candidates[key] = {
                    "key": key,
                    "full_name": full_name,
                    "sources": srcs,
                    "seed": bool(seed),
                    "last_seen_at": last_seen or "",
                }
            for key, value in conn.execute("SELECT key, value FROM meta"):
                self.meta[key] = value
        finally:
            conn.close()

        # Bootstrap candidate tracking from an existing projects.json on first upgrade.
        if not self.candidates and OUT_PATH.exists():
            self._bootstrap_from_projects_json()

    def _bootstrap_from_projects_json(self) -> None:
        try:
            doc = json.loads(OUT_PATH.read_text(encoding="utf-8"))
        except Exception:
            return
        projects = doc.get("projects")
        meta = doc.get("meta") or {}
        if not isinstance(projects, list) or not projects:
            return
        now_iso = meta.get("generated_at") or utc_now()
        for p in projects:
            full_name = (p.get("repo") or p.get("id") or "").strip()
            if "/" not in full_name:
                continue
            key = full_name.lower()
            sources = set(p.get("sources") or [])
            seed = any(s.startswith("seed:") for s in sources)
            rec = {
                "key": key,
                "full_name": full_name,
                "sources": sources,
                "seed": seed,
                "last_seen_at": now_iso,
            }
            self.candidates[key] = rec
            self._dirty_candidates[key] = rec
        if meta.get("generated_at") and "last_discovery_at" not in self.meta:
            self.meta["last_discovery_at"] = meta["generated_at"]
            self._dirty_meta["last_discovery_at"] = meta["generated_at"]

    def get_repo(self, key: str) -> tuple[float, dict] | None:
        with self.lock:
            return self.repos.get(key)

    def put_repo(self, key: str, data: dict, fetched_at: float | None = None) -> None:
        ts = time.time() if fetched_at is None else fetched_at
        with self.lock:
            self.repos[key] = (ts, data)
            self._dirty_repos[key] = (ts, data)
            self._deleted_repos.discard(key)

    def delete_repo(self, key: str) -> None:
        with self.lock:
            self.repos.pop(key, None)
            self._dirty_repos.pop(key, None)
            self._deleted_repos.add(key)

    def get_tree(self, key: str) -> tuple[float, dict] | None:
        with self.lock:
            return self.trees.get(key)

    def put_tree(self, key: str, data: dict, pushed_at: str = "") -> None:
        ts = time.time()
        with self.lock:
            self.trees[key] = (ts, data)
            self._dirty_trees[key] = (pushed_at, ts, data)

    def get_packages(self, key: str) -> tuple[float, dict] | None:
        with self.lock:
            return self.packages.get(key)

    def put_packages(self, key: str, data: dict, pushed_at: str = "") -> None:
        ts = time.time()
        with self.lock:
            self.packages[key] = (ts, data)
            self._dirty_packages[key] = (pushed_at, ts, data)

    def get_blob(self, sha: str) -> str | None:
        with self.lock:
            return self.blobs.get(sha)

    def put_blob(self, sha: str, name: str) -> None:
        with self.lock:
            self.blobs[sha] = name
            self._dirty_blobs[sha] = name

    def set_meta(self, key: str, value: str) -> None:
        with self.lock:
            self.meta[key] = value
            self._dirty_meta[key] = value

    def get_meta(self, key: str, default: str | None = None) -> str | None:
        with self.lock:
            return self.meta.get(key, default)

    def save_candidates(self, candidates: dict[str, dict], removed_keys: set[str] | None = None) -> None:
        with self.lock:
            for key, cand in candidates.items():
                rec = {
                    "key": key,
                    "full_name": cand["full_name"],
                    "sources": set(cand.get("sources") or ()),
                    "seed": bool(cand.get("seed")),
                    "last_seen_at": cand.get("last_seen_at") or "",
                }
                self.candidates[key] = rec
                self._dirty_candidates[key] = rec
                self._deleted_candidates.discard(key)
            if removed_keys:
                for key in removed_keys:
                    if key not in candidates:
                        self.candidates.pop(key, None)
                        self._dirty_candidates.pop(key, None)
                        self._deleted_candidates.add(key)

    def flush(self) -> None:
        with self.lock:
            repos = dict(self._dirty_repos)
            del_repos = set(self._deleted_repos)
            trees = dict(self._dirty_trees)
            pkgs = dict(self._dirty_packages)
            blobs = dict(self._dirty_blobs)
            cands = dict(self._dirty_candidates)
            del_cands = set(self._deleted_candidates)
            meta = dict(self._dirty_meta)

            self._dirty_repos.clear()
            self._deleted_repos.clear()
            self._dirty_trees.clear()
            self._dirty_packages.clear()
            self._dirty_blobs.clear()
            self._dirty_candidates.clear()
            self._deleted_candidates.clear()
            self._dirty_meta.clear()

        if not any((repos, del_repos, trees, pkgs, blobs, cands, del_cands, meta)):
            return

        def dumps(obj) -> str:
            return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))

        for attempt in range(4):
            conn = None
            try:
                conn = self._connect()
                with conn:
                    if repos:
                        conn.executemany(
                            "INSERT OR REPLACE INTO repos (key, fetched_at, data) VALUES (?, ?, ?)",
                            [(k, ts, dumps(d)) for k, (ts, d) in repos.items()],
                        )
                    if del_repos:
                        conn.executemany("DELETE FROM repos WHERE key = ?", [(k,) for k in del_repos])
                    if trees:
                        conn.executemany(
                            "INSERT OR REPLACE INTO trees (key, pushed_at, fetched_at, data) VALUES (?, ?, ?, ?)",
                            [(k, p, ts, dumps(d)) for k, (p, ts, d) in trees.items()],
                        )
                    if pkgs:
                        conn.executemany(
                            "INSERT OR REPLACE INTO packages (key, pushed_at, fetched_at, data) VALUES (?, ?, ?, ?)",
                            [(k, p, ts, dumps(d)) for k, (p, ts, d) in pkgs.items()],
                        )
                    if blobs:
                        conn.executemany(
                            "INSERT OR REPLACE INTO blobs (sha, name) VALUES (?, ?)",
                            list(blobs.items()),
                        )
                    if cands:
                        conn.executemany(
                            "INSERT OR REPLACE INTO candidates (key, full_name, sources, seed, last_seen_at) VALUES (?, ?, ?, ?, ?)",
                            [
                                (k, c["full_name"], dumps(sorted(c["sources"])), int(bool(c["seed"])), c.get("last_seen_at") or "")
                                for k, c in cands.items()
                            ],
                        )
                    if del_cands:
                        conn.executemany("DELETE FROM candidates WHERE key = ?", [(k,) for k in del_cands])
                    if meta:
                        conn.executemany(
                            "INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)",
                            list(meta.items()),
                        )
                return
            except sqlite3.OperationalError:
                time.sleep(0.15 * (attempt + 1))
            finally:
                if conn is not None:
                    conn.close()


# ----------------------------------------------------------------------------
# HTTP clients (pooled keep-alive via requests, stdlib fallback)
# ----------------------------------------------------------------------------

class RateLimited(Exception):
    def __init__(self, reset_at: float, bucket: str):
        super().__init__(f"{bucket} rate limit reached")
        self.reset_at = reset_at
        self.bucket = bucket


class RawClient:
    def __init__(self, pool_size: int = 96):
        self.session = None
        if requests is not None:
            s = requests.Session()
            adapter = HTTPAdapter(pool_connections=pool_size, pool_maxsize=pool_size)
            s.mount("https://", adapter)
            s.mount("http://", adapter)
            s.headers.update({"User-Agent": USER_AGENT})
            self.session = s

    def fetch_text(self, url: str, timeout: float = 12.0) -> tuple[int, str | None]:
        if self.session is not None:
            for attempt in range(3):
                try:
                    resp = self.session.get(url, timeout=timeout)
                    if resp.status_code == 200:
                        resp.encoding = resp.encoding or "utf-8"
                        return 200, resp.text
                    if resp.status_code in (404, 410):
                        return resp.status_code, None
                    if resp.status_code in (429, 500, 502, 503, 504):
                        time.sleep(0.4 * (attempt + 1))
                        continue
                    return resp.status_code, None
                except requests.RequestException:
                    time.sleep(0.3 * (attempt + 1))
            return 0, None

        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status, resp.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            return e.code, None
        except Exception:
            return 0, None


class GitHub:
    def __init__(self, token: str, pool_size: int = 128):
        self.token = token
        self.lock = threading.Lock()
        self.calls = {"core": 0, "graphql": 0, "search": 0, "code_search": 0}
        self.window: dict[str, list[float]] = {"search": [], "code_search": []}
        self.limits = {"search": (28, 60.0), "code_search": (9, 60.0)}
        self.core_remaining = 5000
        self.core_reset = 0
        self.graphql_remaining = 5000
        self.graphql_reset = 0
        self.search_remaining = 30
        self.search_reset = 0
        self.code_remaining = 10
        self.code_reset = 0

        self.session = None
        if requests is not None:
            s = requests.Session()
            adapter = HTTPAdapter(pool_connections=pool_size, pool_maxsize=pool_size)
            s.mount("https://", adapter)
            s.headers.update({
                "Accept": "application/vnd.github+json",
                "User-Agent": USER_AGENT,
                "X-GitHub-Api-Version": "2022-11-28",
                "Authorization": f"Bearer {token}",
            })
            self.session = s

    def _pace(self, bucket: str) -> None:
        if bucket not in self.limits:
            return
        limit, window = self.limits[bucket]
        while True:
            with self.lock:
                now = time.time()
                times = [t for t in self.window[bucket] if now - t < window]
                if len(times) < limit:
                    times.append(now)
                    self.window[bucket] = times
                    return
                wait = window - (now - times[0]) + 0.35
            time.sleep(max(0.2, min(wait, 5.0)))

    def _update_limits(self, bucket: str, headers) -> None:
        remaining = headers.get("x-ratelimit-remaining")
        reset = headers.get("x-ratelimit-reset")
        if remaining is None or reset is None:
            return
        try:
            rem = int(remaining)
            rst = int(reset)
        except ValueError:
            return
        with self.lock:
            if bucket == "core":
                self.core_remaining, self.core_reset = rem, rst
            elif bucket == "graphql":
                self.graphql_remaining, self.graphql_reset = rem, rst
            elif bucket == "search":
                self.search_remaining, self.search_reset = rem, rst
            else:
                self.code_remaining, self.code_reset = rem, rst

    def _bucket_state(self, bucket: str) -> tuple[int, int]:
        with self.lock:
            if bucket == "core":
                return self.core_remaining, self.core_reset
            if bucket == "graphql":
                return self.graphql_remaining, self.graphql_reset
            if bucket == "search":
                return self.search_remaining, self.search_reset
            return self.code_remaining, self.code_reset

    def _raw_http(self, method: str, url: str, json_body=None, timeout: float = 35.0):
        """Low-level HTTP dispatch returning (status, headers_dict, body_bytes)."""
        if self.session is not None:
            resp = self.session.request(method, url, json=json_body, timeout=timeout)
            return resp.status_code, resp.headers, resp.content
        headers = {
            "Accept": "application/vnd.github+json",
            "User-Agent": USER_AGENT,
            "X-GitHub-Api-Version": "2022-11-28",
            "Authorization": f"Bearer {self.token}",
        }
        data = None
        if json_body is not None:
            data = json.dumps(json_body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status, resp.headers, resp.read()
        except urllib.error.HTTPError as e:
            return e.code, e.headers, e.read() if hasattr(e, "read") else b""

    def request(self, path: str, params: dict | None = None, bucket: str = "core", json_body=None, method: str = "GET"):
        """Returns (status, data). status 0 means network failure. Raises RateLimited."""
        url = path if path.startswith("http") else "https://api.github.com/" + path.lstrip("/")
        if params:
            url += ("&" if "?" in url else "?") + urllib.parse.urlencode(params)
        last_error = ""
        for attempt in range(6):
            self._pace(bucket)
            try:
                status, hdrs, body = self._raw_http(method, url, json_body=json_body, timeout=35.0)
            except Exception as e:
                last_error = str(e)
                time.sleep(0.8 * (attempt + 1))
                continue

            self._update_limits(bucket, hdrs)
            with self.lock:
                self.calls[bucket] = self.calls.get(bucket, 0) + 1

            if 200 <= status < 300:
                if not body:
                    return status, None
                try:
                    return status, json.loads(body.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    return status, None

            if status in (403, 429):
                remaining, reset = self._bucket_state(bucket)
                retry_after = hdrs.get("retry-after")
                body_text = body.decode("utf-8", "replace")[:300]
                is_rate = remaining == 0 or "rate limit" in body_text.lower() or retry_after is not None
                if is_rate:
                    now = time.time()
                    if bucket in ("core", "graphql") and remaining == 0:
                        raise RateLimited(float(reset or (now + 60)), bucket)
                    wait = 0.0
                    if retry_after:
                        try:
                            wait = float(retry_after)
                        except ValueError:
                            wait = 5.0
                    elif reset:
                        wait = max(0.0, reset - now) + 1.0
                    if wait > 90 and bucket in ("core", "graphql"):
                        raise RateLimited(float(reset or (now + wait)), bucket)
                    time.sleep(max(1.0, min(wait, 65.0)))
                    continue

            if status in (400, 404, 409, 422, 451):
                try:
                    return status, json.loads(body.decode("utf-8"))
                except Exception:
                    return status, None

            if status in (500, 502, 503, 504):
                last_error = f"HTTP {status}"
                time.sleep(1.0 * (attempt + 1))
                continue

            return status, None
        return 0, {"error": last_error}

    def graphql(self, query: str, variables: dict | None = None) -> tuple[int, dict | None]:
        payload = {"query": query}
        if variables:
            payload["variables"] = variables
        return self.request("graphql", bucket="graphql", json_body=payload, method="POST")


# ----------------------------------------------------------------------------
# Repo normalisation + candidate tracking
# ----------------------------------------------------------------------------

def normalize_repo(github: dict) -> dict:
    owner = (github.get("owner") or {}).get("login") or (github.get("full_name") or "").split("/")[0]
    lic = github.get("license")
    license_id = ""
    if isinstance(lic, dict):
        license_id = lic.get("spdx_id") or lic.get("key") or ""
    return {
        "full_name": github.get("full_name") or "",
        "name": github.get("name") or (github.get("full_name") or "").split("/")[-1],
        "owner": owner,
        "description": github.get("description") or "",
        "stars": int(github.get("stargazers_count") or 0),
        "forks": int(github.get("forks_count") or 0),
        "topics": [str(t).lower() for t in (github.get("topics") or [])],
        "language": github.get("language") or "",
        "license": "" if license_id in ("NOASSERTION", "OTHER") else license_id,
        "created_at": github.get("created_at") or "",
        "pushed_at": github.get("pushed_at") or "",
        "updated_at": github.get("updated_at") or "",
        "url": github.get("html_url") or ("https://github.com/" + (github.get("full_name") or "")),
        "homepage": github.get("homepage") or "",
        "archived": bool(github.get("archived")),
        "fork": bool(github.get("fork")),
        "default_branch": github.get("default_branch") or "",
        "size": int(github.get("size") or 0),
    }


def normalize_graphql_repo(node: dict) -> dict:
    full_name = node.get("nameWithOwner") or ""
    parts = full_name.split("/")
    owner = ((node.get("owner") or {}).get("login")) or (parts[0] if parts else "")
    name = node.get("name") or (parts[-1] if parts else "")
    lic = node.get("licenseInfo")
    license_id = ""
    if isinstance(lic, dict):
        license_id = lic.get("spdxId") or lic.get("key") or ""
    topic_nodes = ((node.get("repositoryTopics") or {}).get("nodes")) or []
    topics = []
    for item in topic_nodes:
        if isinstance(item, dict):
            t = (item.get("topic") or {}).get("name")
            if t:
                topics.append(str(t).lower())
    return {
        "full_name": full_name,
        "name": name,
        "owner": owner,
        "description": node.get("description") or "",
        "stars": int(node.get("stargazerCount") or 0),
        "forks": int(node.get("forkCount") or 0),
        "topics": topics,
        "language": ((node.get("primaryLanguage") or {}).get("name")) or "",
        "license": "" if license_id in ("NOASSERTION", "OTHER") else license_id,
        "created_at": node.get("createdAt") or "",
        "pushed_at": node.get("pushedAt") or "",
        "updated_at": node.get("updatedAt") or "",
        "url": node.get("url") or (f"https://github.com/{full_name}" if full_name else ""),
        "homepage": node.get("homepageUrl") or "",
        "archived": bool(node.get("isArchived")),
        "fork": bool(node.get("isFork")),
        "default_branch": ((node.get("defaultBranchRef") or {}).get("name")) or "",
        "size": int(node.get("diskUsage") or 0),
    }


class CrawlState:
    def __init__(self, gh: GitHub, raw: RawClient, cache: CacheStore, max_age: float, tree_workers: int, raw_workers: int, gql_workers: int):
        self.gh = gh
        self.raw = raw
        self.cache = cache
        self.max_age = max_age
        self.tree_workers = tree_workers
        self.raw_workers = raw_workers
        self.gql_workers = gql_workers
        self.lock = threading.Lock()
        self.candidates: dict[str, dict] = {}
        self.renamed: dict[str, str] = {}
        self.removed: set[str] = set()
        self.fresh_from_search: set[str] = set()
        self.now_iso = utc_now()

        for key, rec in cache.candidates.items():
            self.candidates[key] = {
                "key": key,
                "full_name": rec["full_name"],
                "sources": set(rec.get("sources") or ()),
                "seed": bool(rec.get("seed")),
                "last_seen_at": rec.get("last_seen_at") or "",
            }

    def add(self, full_name: str, source: str, seed: bool = False) -> None:
        full_name = (full_name or "").strip().strip("/")
        if "/" not in full_name:
            return
        parts = full_name.split("/")
        if len(parts) != 2:
            return
        owner, repo = parts
        if not owner or not repo:
            return
        key = f"{owner}/{repo}".lower()
        with self.lock:
            c = self.candidates.get(key)
            if c is None:
                c = {
                    "key": key,
                    "full_name": f"{owner}/{repo}",
                    "sources": set(),
                    "seed": False,
                    "last_seen_at": self.now_iso,
                }
                self.candidates[key] = c
            c["sources"].add(source)
            c["last_seen_at"] = self.now_iso
            if seed:
                c["seed"] = True
            if source.startswith(("search:", "org:", "code:")) and "/" in full_name:
                c["full_name"] = full_name

    def add_repo_search_item(self, item: dict, source: str, extra_sources: tuple[str, ...] = ()) -> None:
        full_name = item.get("full_name")
        if not full_name:
            return
        self.add(full_name, source)
        for es in extra_sources:
            self.add(full_name, es)
        key = full_name.lower()
        norm = normalize_repo(item)
        self.cache.put_repo(key, norm)
        with self.lock:
            self.fresh_from_search.add(key)

    def clear_seed_source(self, source: str) -> None:
        with self.lock:
            for c in self.candidates.values():
                if source in c["sources"]:
                    c["sources"].discard(source)
                    c["seed"] = any(s.startswith("seed:") for s in c["sources"])


# ----------------------------------------------------------------------------
# Discovery: Seeds + GitHub repo/code search
# ----------------------------------------------------------------------------

def discover_seeds(state: CrawlState) -> None:
    def parse_links(text: str, source: str) -> int:
        n = 0
        for m in GITHUB_LINK_RE.finditer(text or ""):
            owner, repo = m.group(1), m.group(2)
            repo = repo.rstrip(".,);:'\"").removesuffix(".git")
            if owner.lower() in RESERVED_OWNERS or repo.lower() in NON_REPO_SEGMENTS or repo.lower() in ("", ".", ".."):
                continue
            if repo.lower() == "github.com":
                continue
            state.add(f"{owner}/{repo}", source, seed=True)
            n += 1
        return n

    def one_seed(entry: tuple[str, str, str]) -> str:
        name, url, spec = entry
        _, text = state.raw.fetch_text(url, timeout=15.0)
        source = f"seed:{name}"
        if text is None:
            return f"[seed] {name}: unavailable (kept cached)"
        state.clear_seed_source(source)
        added = 0
        if spec.startswith("json:"):
            try:
                doc = json.loads(text)
            except json.JSONDecodeError:
                return f"[seed] {name}: invalid json"
            parts = spec.split(":")
            arr = doc
            for part in parts[1:-1]:
                arr = arr.get(part) if isinstance(arr, dict) else None
            if isinstance(arr, list):
                field = parts[-1]
                for item in arr:
                    val = item.get(field) if isinstance(item, dict) else None
                    if isinstance(val, str):
                        if "github.com/" in val:
                            added += parse_links(val, source)
                        else:
                            state.add(val, source, seed=True)
                            added += 1
        elif spec.startswith("links:"):
            try:
                doc = json.loads(text)
            except json.JSONDecodeError:
                doc = None
            if doc is not None:
                parts = spec.split(":")
                arr = doc
                for part in parts[1:]:
                    arr = arr.get(part) if isinstance(arr, dict) else None
                if isinstance(arr, list):
                    for item in arr:
                        if isinstance(item, dict):
                            for field in ("url", "repo", "repository", "github", "homepage"):
                                val = item.get(field)
                                if isinstance(val, str) and "github.com/" in val:
                                    added += parse_links(val, source)
                else:
                    added += parse_links(text, source)
            else:
                added += parse_links(text, source)
        else:
            added += parse_links(text, source)
        return f"[seed] {name}: {added} links"

    with concurrent.futures.ThreadPoolExecutor(max_workers=len(SEED_LISTS)) as ex:
        for line in ex.map(one_seed, SEED_LISTS):
            print(line, file=sys.stderr)


def _page_past_cutoff(timestamps: list[str], since_iso: str | None) -> bool:
    """Stop paginating once at least 75% of the page is older than since_iso.

    GitHub's sort:updated index can place a few newly-starred items deeper in
    the result set; checking a 75% threshold prevents one live update from
    forcing all 10 pages when the page is already past the 2-hour overlap window.
    """
    if not since_iso or not timestamps:
        return False
    older = sum(1 for ts in timestamps if ts < since_iso)
    return (older * 4) >= (len(timestamps) * 3)


def _search_repo_rest(
    state: CrawlState,
    query: str,
    since_iso: str | None,
    claim_rest_page,
    stars_partition: str | None = None,
    extra_sources: tuple[str, ...] = (),
) -> tuple[int, int | None, bool, bool]:
    """Run one repo search query via REST while REST budget lasts.

    Returns (added, total_count, hit_cutoff, used_rest).
    """
    gh = state.gh
    base = query if stars_partition is None else f"{query} {stars_partition}"
    source = f"search:{query}"
    sort_mode = "updated" if since_iso else "stars"
    total = None
    added = 0
    hit_cutoff = False

    if not claim_rest_page():
        return 0, None, False, False

    status, data = gh.request("search/repositories", {
        "q": base + " fork:false",
        "sort": sort_mode,
        "order": "desc",
        "per_page": 100,
        "page": 1,
    }, bucket="search")
    if status != 200 or not isinstance(data, dict):
        if status != 0:
            print(f"[search] {base!r} page 1: HTTP {status} {str(data)[:120]}", file=sys.stderr)
        return 0, None, True, True

    total = int(data.get("total_count") or 0)
    if total > 1000 and stars_partition is None and since_iso is None:
        return 0, total, False, True

    items = data.get("items") or []
    for item in items:
        state.add_repo_search_item(item, source, extra_sources=extra_sources)
        added += 1

    timestamps = [max(it.get("updated_at") or "", it.get("pushed_at") or "") for it in items]
    if _page_past_cutoff(timestamps, since_iso):
        return added, total, True, True
    if len(items) < 100 or 100 >= min(total, 1000):
        return added, total, True, True

    max_page = min(10, (min(total, 1000) + 99) // 100)
    # Claim remaining pages up front; if not enough REST budget, finish via GraphQL.
    rest_pages: list[int] = []
    for p in range(2, max_page + 1):
        if claim_rest_page():
            rest_pages.append(p)
        else:
            break

    if not rest_pages:
        gql_added, gql_total, gql_hit = _search_repo_graphql(state, query, since_iso, stars_partition, extra_sources)
        return max(added, gql_added), gql_total or total, gql_hit, False

    # Fetch claimed REST pages concurrently in small batches when incremental cutoff isn't immediate.
    for page in rest_pages:
        status, data = gh.request("search/repositories", {
            "q": base + " fork:false",
            "sort": sort_mode,
            "order": "desc",
            "per_page": 100,
            "page": page,
        }, bucket="search")
        if status != 200 or not isinstance(data, dict):
            if status != 0:
                print(f"[search] {base!r} page {page}: HTTP {status} {str(data)[:120]}", file=sys.stderr)
            hit_cutoff = True
            break
        items = data.get("items") or []
        for item in items:
            state.add_repo_search_item(item, source, extra_sources=extra_sources)
            added += 1
        timestamps = [max(it.get("updated_at") or "", it.get("pushed_at") or "") for it in items]
        if _page_past_cutoff(timestamps, since_iso):
            hit_cutoff = True
            break
        if len(items) < 100 or page * 100 >= min(total, 1000):
            hit_cutoff = since_iso is None or total <= 1000
            break
    else:
        if len(rest_pages) + 1 < max_page:
            # Ran out of REST budget mid-query; let GraphQL finish cleanly.
            gql_added, gql_total, gql_hit = _search_repo_graphql(state, query, since_iso, stars_partition, extra_sources)
            return max(added, gql_added), gql_total or total, gql_hit, False
        hit_cutoff = since_iso is None or total <= 1000

    return added, total, hit_cutoff, True


def _search_repo_graphql(
    state: CrawlState,
    query: str,
    since_iso: str | None,
    stars_partition: str | None = None,
    extra_sources: tuple[str, ...] = (),
) -> tuple[int, int | None, bool]:
    """Run one repo search query via GraphQL (avoids 30/min REST search cap)."""
    gh = state.gh
    base = query if stars_partition is None else f"{query} {stars_partition}"
    source = f"search:{query}"
    sort_token = "sort:updated-desc" if since_iso else "sort:stars-desc"
    q_str = f"{base} fork:false {sort_token}"
    gql = """
    query($q: String!, $cursor: String) {
      search(query: $q, type: REPOSITORY, first: 100, after: $cursor) {
        repositoryCount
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
    """
    cursor = None
    total = None
    added = 0
    hit_cutoff = since_iso is None

    for page in range(1, 11):
        status, data = gh.graphql(gql, {"q": q_str, "cursor": cursor})
        if status != 200 or not isinstance(data, dict):
            if status != 0:
                print(f"[gql-search] {base!r} page {page}: HTTP {status}", file=sys.stderr)
            break
        sr = (data.get("data") or {}).get("search") or {}
        if total is None:
            total = int(sr.get("repositoryCount") or 0)
            if total > 1000 and stars_partition is None and since_iso is None:
                return added, total, False
        nodes = [n for n in (sr.get("nodes") or []) if isinstance(n, dict) and n.get("nameWithOwner")]
        for node in nodes:
            fn = node["nameWithOwner"]
            state.add(fn, source)
            for es in extra_sources:
                state.add(fn, es)
            added += 1
        timestamps = [max(n.get("updatedAt") or "", n.get("pushedAt") or "") for n in nodes]
        if _page_past_cutoff(timestamps, since_iso):
            hit_cutoff = True
            break
        pi = sr.get("pageInfo") or {}
        if not pi.get("hasNextPage"):
            hit_cutoff = since_iso is None or total <= 1000
            break
        cursor = pi.get("endCursor")
        if not cursor:
            break
    return added, total, hit_cutoff


def discover_repos(state: CrawlState, since_iso: str | None, full: bool) -> None:
    # org:anomalyco and user:anomalyco return identical results; query once and attribute both.
    queries: list[tuple[str, tuple[str, ...]]] = []
    has_org_anomalyco = "org:anomalyco" in REPO_QUERIES
    for q in REPO_QUERIES:
        if q == "user:anomalyco" and has_org_anomalyco:
            continue
        extra = ("search:user:anomalyco",) if q == "org:anomalyco" and "user:anomalyco" in REPO_QUERIES else ()
        queries.append((q, extra))

    # Strictly cap REST search calls to <= 25 so the 30/min bucket never sleeps.
    # Run smaller queries first so they get fast REST slots; large >1000 queries overflow to GraphQL.
    broad_queries = {"topic:blood-lang", "topic:blood", "blood-lang", '"written in blood"'}
    queries.sort(key=lambda item: (1 if item[0] in broad_queries else 0, item[0]))

    rest_budget_lock = threading.Lock()
    rest_budget = [min(25, max(0, state.gh.search_remaining - 2))] if not full else [0]

    def claim_rest_page() -> bool:
        with rest_budget_lock:
            if rest_budget[0] > 0:
                rest_budget[0] -= 1
                return True
            return False

    def run_query(item: tuple[str, tuple[str, ...]]) -> None:
        query, extra = item
        if query in broad_queries:
            # Skip unpartitioned call when full, or run GraphQL directly to avoid burning REST budget.
            added, total, hit_cutoff = _search_repo_graphql(state, query, since_iso, extra_sources=extra)
            used_rest = False
        else:
            added, total, hit_cutoff, used_rest = _search_repo_rest(state, query, since_iso, claim_rest_page, extra_sources=extra)
            if not used_rest and total is None:
                added, total, hit_cutoff = _search_repo_graphql(state, query, since_iso, extra_sources=extra)

        if (total or 0) > 1000 and (not hit_cutoff or since_iso is None):
            brackets = (
                ["stars:0", "stars:1..3", "stars:4..10", "stars:11..50", "stars:51..200", "stars:>200"]
                if since_iso is None
                else ["stars:1..5", "stars:>5"]
            )
            with concurrent.futures.ThreadPoolExecutor(max_workers=len(brackets)) as sub_ex:
                futs = [sub_ex.submit(_search_repo_graphql, state, query, since_iso, br, extra) for br in brackets]
                br_added = sum(f.result()[0] for f in futs)
            print(f"[search] {query!r} (partitioned): total={total} seen={added + br_added}", file=sys.stderr)
        else:
            mode = "rest" if used_rest else "gql"
            print(f"[search:{mode}] {query!r}: total={total} seen={added}", file=sys.stderr)

    with concurrent.futures.ThreadPoolExecutor(max_workers=min(12, len(queries))) as ex:
        list(ex.map(run_query, queries))


def discover_code(state: CrawlState, full: bool) -> None:
    gh = state.gh
    if not full and gh.code_remaining <= 0:
        print("[code] skipped (code_search burst exhausted; keeping cached candidates)", file=sys.stderr)
        return

    # GitHub code search allows 10 req/min. Normal runs use <= 9 calls total (0 sleep).
    if full:
        page_plan = [(q, list(range(1, 11))) for q in CODE_QUERIES]
    else:
        budget = min(9, max(1, gh.code_remaining))
        ws_pages = min(5, budget)
        pkg_pages = max(0, budget - ws_pages)
        page_plan = []
        if ws_pages > 0 and len(CODE_QUERIES) >= 1:
            page_plan.append((CODE_QUERIES[0], list(range(1, ws_pages + 1))))
        if pkg_pages > 0 and len(CODE_QUERIES) >= 2:
            page_plan.append((CODE_QUERIES[1], list(range(1, pkg_pages + 1))))

    def fetch_page(query: str, page: int) -> tuple[str, int, list[str], int | None]:
        status, data = gh.request("search/code", {
            "q": query,
            "sort": "indexed",
            "order": "desc",
            "per_page": 100,
            "page": page,
        }, bucket="code_search")
        if status != 200 or not isinstance(data, dict):
            return query, status, [], None
        total = data.get("total_count")
        names = []
        for item in data.get("items") or []:
            repo = item.get("repository") or {}
            fn = repo.get("full_name")
            if fn:
                names.append(fn)
        return query, status, names, int(total) if total is not None else None

    tasks = [(q, p) for q, pages in page_plan for p in pages]
    if not tasks:
        return

    summary: dict[str, dict] = {q: {"files": 0, "repos": set(), "total": None} for q, _ in page_plan}
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(4, len(tasks))) as ex:
        futs = [ex.submit(fetch_page, q, p) for q, p in tasks]
        for fut in concurrent.futures.as_completed(futs):
            q, status, names, total = fut.result()
            source = f"code:{q}"
            info = summary[q]
            if total is not None:
                info["total"] = total
            if status != 200 and status != 0:
                continue
            for fn in names:
                state.add(fn, source)
                info["repos"].add(fn.lower())
                info["files"] += 1

    for q, info in summary.items():
        print(f"[code] {q!r}: total={info['total']} files={info['files']} repos={len(info['repos'])}", file=sys.stderr)


# ----------------------------------------------------------------------------
# Enrichment stages: Batched GraphQL metadata + pipelined REST git trees
# ----------------------------------------------------------------------------

def fetch_repos_graphql_batch(state: CrawlState, batch: list[dict]) -> list[tuple[dict, dict | None, str]]:
    """Fetch up to ~50 repositories in a single GraphQL query."""
    valid_items: list[tuple[int, dict, str, str]] = []
    invalid_cands: list[dict] = []
    for idx, cand in enumerate(batch):
        parts = cand["full_name"].split("/")
        if len(parts) == 2 and VALID_NAME_RE.match(parts[0]) and VALID_NAME_RE.match(parts[1]):
            valid_items.append((idx, cand, parts[0], parts[1]))
        else:
            invalid_cands.append(cand)

    results: list[tuple[dict, dict | None, str]] = [(c, None, "missing") for c in invalid_cands]
    if not valid_items:
        return results

    alias_map = {f"r{idx}": cand for idx, cand, _, _ in valid_items}
    fragments = " ".join(
        f"r{idx}: repository(owner: {json.dumps(owner)}, name: {json.dumps(name)}) {{ {GQL_REPO_FIELDS} }}"
        for idx, _, owner, name in valid_items
    )
    query = f"query {{ {fragments} }}"

    status, payload = state.gh.graphql(query)
    if status != 200 or not isinstance(payload, dict) or not isinstance(payload.get("data"), dict):
        # If a batch of 50 hit a 502 or parse failure, split in half or fall back to REST.
        if len(batch) > 5:
            mid = len(batch) // 2
            return fetch_repos_graphql_batch(state, batch[:mid]) + fetch_repos_graphql_batch(state, batch[mid:])
        for cand in batch:
            results.append(_fetch_repo_rest_fallback(state, cand))
        return results

    data = payload["data"]
    errors_by_alias: dict[str, str] = {}
    for err in payload.get("errors") or []:
        path = err.get("path") or []
        if path and isinstance(path[0], str):
            errors_by_alias[path[0]] = err.get("type") or "ERROR"

    for alias, cand in alias_map.items():
        node = data.get(alias)
        key = cand["key"]
        if isinstance(node, dict) and node.get("nameWithOwner"):
            norm = normalize_graphql_repo(node)
            state.cache.put_repo(key, norm)
            new_key = norm["full_name"].lower()
            if new_key != key:
                state.cache.put_repo(new_key, norm)
                with state.lock:
                    state.renamed[key] = new_key
            results.append((cand, norm, "fetched"))
        elif errors_by_alias.get(alias) == "NOT_FOUND":
            state.cache.delete_repo(key)
            with state.lock:
                state.removed.add(key)
            results.append((cand, None, "missing"))
        else:
            cached = state.cache.get_repo(key)
            if cached is not None:
                results.append((cand, cached[1], "cache"))
            else:
                results.append((cand, None, "skipped"))
    return results


def _fetch_repo_rest_fallback(state: CrawlState, cand: dict) -> tuple[dict, dict | None, str]:
    key = cand["key"]
    full_name = cand["full_name"]
    cached = state.cache.get_repo(key)
    if state.gh.core_remaining <= 25:
        return (cand, cached[1], "cache") if cached is not None else (cand, None, "skipped")
    status, data = state.gh.request(f"repos/{full_name}", bucket="core")
    if status == 200 and isinstance(data, dict):
        norm = normalize_repo(data)
        state.cache.put_repo(key, norm)
        new_key = norm["full_name"].lower()
        if new_key != key:
            state.cache.put_repo(new_key, norm)
            with state.lock:
                state.renamed[key] = new_key
        return cand, norm, "fetched"
    if status == 404:
        state.cache.delete_repo(key)
        with state.lock:
            state.removed.add(key)
        return cand, None, "missing"
    if cached is not None:
        return cand, cached[1], "cache"
    return cand, None, "skipped"


def resolve_renames(state: CrawlState) -> None:
    if not state.renamed:
        return
    with state.lock:
        for old_key, new_key in list(state.renamed.items()):
            old = state.candidates.get(old_key)
            if old is None:
                continue
            if new_key in state.candidates:
                state.candidates[new_key]["sources"] |= old["sources"]
                state.candidates[new_key]["seed"] = state.candidates[new_key]["seed"] or old["seed"]
            else:
                old["key"] = new_key
                state.candidates[new_key] = old
            if state.candidates.get(old_key) is old and old_key != new_key:
                del state.candidates[old_key]
                state.removed.add(old_key)


def tree_from_response(data: dict) -> dict:
    tree = data.get("tree") or []
    blood_files = 0
    package_paths: list[str] = []
    package_shas: dict[str, str] = {}
    workspace_paths: list[str] = []
    for item in tree:
        if item.get("type") != "blob":
            continue
        path = item.get("path") or ""
        low = path.lower()
        base = low.rsplit("/", 1)[-1]
        if low.endswith(".blood"):
            blood_files += 1
        if base == "package.blood":
            if len(package_paths) < 400:
                package_paths.append(path)
                sha = item.get("sha") or ""
                if sha:
                    package_shas[path] = sha
        elif base == "workspace.blood" and len(workspace_paths) < 20:
            workspace_paths.append(path)
    return {
        "blood_files": blood_files,
        "package_paths": package_paths,
        "package_shas": package_shas,
        "workspace_paths": workspace_paths,
        "truncated": bool(data.get("truncated")),
        "total_entries": len(tree),
        "unknown": False,
    }


def get_tree(state: CrawlState, repo: dict) -> dict:
    gh = state.gh
    key = repo["full_name"].lower()
    branch = repo["default_branch"] or "main"
    cached = state.cache.get_tree(key)
    if cached is not None:
        _, data = cached
        if (not data.get("unknown")) and data.get("pushed_at") == repo["pushed_at"] and data.get("branch") == repo["default_branch"]:
            return data
    if not repo.get("default_branch") and int(repo.get("size") or 0) == 0:
        out = {"blood_files": 0, "package_paths": [], "package_shas": {}, "workspace_paths": [], "truncated": False, "unknown": False, "empty": True, "pushed_at": repo["pushed_at"], "branch": repo["default_branch"]}
        state.cache.put_tree(key, out, pushed_at=repo["pushed_at"])
        return out
    if gh.core_remaining <= 5:
        if cached is not None:
            data = dict(cached[1])
            data["stale"] = True
            return data
        return {"blood_files": -1, "package_paths": [], "package_shas": {}, "workspace_paths": [], "truncated": False, "unknown": True, "stale": True, "pushed_at": repo["pushed_at"], "branch": repo["default_branch"]}

    status, data = gh.request(
        f"repos/{repo['full_name']}/git/trees/{urllib.parse.quote(branch, safe='')}",
        {"recursive": 1},
        bucket="core",
    )
    if status == 200 and isinstance(data, dict) and isinstance(data.get("tree"), list):
        out = tree_from_response(data)
        out["pushed_at"] = repo["pushed_at"]
        out["branch"] = repo["default_branch"]
        state.cache.put_tree(key, out, pushed_at=repo["pushed_at"])
        return out
    if status in (404, 409, 422):
        out = {"blood_files": 0, "package_paths": [], "package_shas": {}, "workspace_paths": [], "truncated": False, "unknown": False, "empty": True, "pushed_at": repo["pushed_at"], "branch": repo["default_branch"]}
        state.cache.put_tree(key, out, pushed_at=repo["pushed_at"])
        return out
    if cached is not None:
        data = dict(cached[1])
        data["stale"] = True
        return data
    return {"blood_files": -1, "package_paths": [], "package_shas": {}, "workspace_paths": [], "truncated": False, "unknown": True, "pushed_at": repo["pushed_at"], "branch": repo["default_branch"]}


def package_name_from_text(text: str) -> str:
    """The package's own name: the first name field inside its Package { ... } block."""
    m = re.search(r"\bPackage\s*\{", text)
    start = m.end() if m else 0
    nm = PACKAGE_NAME_RE.search(text, start)
    return nm.group(1).strip() if nm else ""


def resolve_package_names(state: CrawlState, included: list[dict]) -> None:
    """Resolve package names across all included repos using blob SHA deduplication."""
    cache = state.cache
    # Map sha -> (full_name, branch, path) for uncached blobs
    blobs_to_fetch: dict[str, tuple[str, str, str]] = {}
    # Fallback list for legacy cached trees that lack package_shas
    legacy_to_fetch: list[tuple[str, str, str, str]] = []  # (rkey, full_name, branch, path)
    pending_entries: list[tuple[dict, list[str], dict[str, str]]] = []

    for entry in included:
        repo = entry["repo"]
        tree = entry["tree"]
        package_paths = [p for p in (tree.get("package_paths") or []) if p.lower().endswith("package.blood")]
        if not package_paths:
            entry["package_names"] = []
            continue

        key = repo["full_name"].lower()
        cached_pkg = cache.get_packages(key)
        if cached_pkg is not None:
            _, pdata = cached_pkg
            if pdata.get("pushed_at") == repo["pushed_at"] and pdata.get("branch") == repo["default_branch"] and isinstance(pdata.get("names"), list):
                entry["package_names"] = pdata["names"]
                continue

        package_shas: dict[str, str] = tree.get("package_shas") or {}
        branch = repo["default_branch"] or "main"
        pending_entries.append((entry, package_paths, package_shas))

        for path in package_paths:
            sha = package_shas.get(path)
            if sha:
                if cache.get_blob(sha) is None and sha not in blobs_to_fetch:
                    blobs_to_fetch[sha] = (repo["full_name"], branch, path)
            else:
                legacy_to_fetch.append((key, repo["full_name"], branch, path))

    total_fetches = len(blobs_to_fetch) + len(legacy_to_fetch)
    if total_fetches > 0:
        set_status(
            force=True,
            phase="packages",
            message=f"Reading {total_fetches} changed package.blood manifests",
            processed=0,
            total=total_fetches,
        )

    def fetch_one_manifest(full_name: str, branch: str, path: str) -> tuple[int, str]:
        branch_q = urllib.parse.quote(branch, safe="")
        repo_q = "/".join(urllib.parse.quote(part, safe="") for part in full_name.split("/"))
        url = f"{RAW_BASE}{repo_q}/{branch_q}/{urllib.parse.quote(path, safe='/')}"
        status, text = state.raw.fetch_text(url, timeout=10.0)
        if status == 200 and text is not None:
            name = package_name_from_text(text)
            return status, name if len(name) <= 80 else ""
        return status, ""

    legacy_results: dict[str, set[str]] = {}
    done_count = 0
    progress_lock = threading.Lock()

    def work_blob(item: tuple[str, tuple[str, str, str]]) -> None:
        nonlocal done_count
        sha, (full_name, branch, path) = item
        status, name = fetch_one_manifest(full_name, branch, path)
        if status == 200:
            cache.put_blob(sha, name)
        with progress_lock:
            done_count += 1
            if done_count % 100 == 0 or done_count == total_fetches:
                set_status(phase="packages", message=f"Reading package manifests {done_count}/{total_fetches}", processed=done_count, total=total_fetches)

    def work_legacy(item: tuple[str, str, str, str]) -> None:
        nonlocal done_count
        rkey, full_name, branch, path = item
        status, name = fetch_one_manifest(full_name, branch, path)
        if status == 200 and name:
            with progress_lock:
                legacy_results.setdefault(rkey, set()).add(name)
        with progress_lock:
            done_count += 1
            if done_count % 100 == 0 or done_count == total_fetches:
                set_status(phase="packages", message=f"Reading package manifests {done_count}/{total_fetches}", processed=done_count, total=total_fetches)

    if total_fetches > 0:
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(state.raw_workers, max(1, total_fetches))) as ex:
            futs = [ex.submit(work_blob, item) for item in blobs_to_fetch.items()]
            futs.extend(ex.submit(work_legacy, item) for item in legacy_to_fetch)
            for fut in concurrent.futures.as_completed(futs):
                fut.result()

    for entry, package_paths, package_shas in pending_entries:
        repo = entry["repo"]
        key = repo["full_name"].lower()
        names: set[str] = set(legacy_results.get(key, ()))
        for path in package_paths:
            sha = package_shas.get(path)
            if sha:
                name = cache.get_blob(sha)
                if name:
                    names.add(name)
        out = sorted(names)
        entry["package_names"] = out
        cache.put_packages(
            key,
            {"pushed_at": repo["pushed_at"], "branch": repo["default_branch"], "names": out},
            pushed_at=repo["pushed_at"],
        )


def is_explicit_blood(repo: dict) -> bool:
    topics = set(repo.get("topics") or [])
    if topics & BLOOD_TOPICS:
        return True
    text = " ".join([
        repo.get("description") or "",
        repo.get("homepage") or "",
        " ".join(sorted(topics)),
    ]).lower()
    needles = (
        "blood-lang", "blood lang", "blood language", "blood programming language",
        "written in blood", "built in blood", "built with blood",
        "source.blood", "blood compiler", "tree-sitter-blood", "blood vscode",
    )
    return any(n in text for n in needles)


# ----------------------------------------------------------------------------
# Main crawl
# ----------------------------------------------------------------------------

def crawl(args) -> int:
    started = time.time()
    set_status(
        force=True,
        state="running",
        phase="init",
        message="Starting crawl",
        started_at=utc_now(),
        processed=0,
        total=0,
        errors=[],
    )
    token = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
    if not token:
        try:
            token = subprocess.check_output(["gh", "auth", "token"], text=True, stderr=subprocess.DEVNULL).strip()
        except Exception:
            token = ""
    if not token:
        raise RuntimeError("No GitHub token found. Set GITHUB_TOKEN or run 'gh auth login'.")

    gh = GitHub(token, pool_size=max(128, args.workers + args.gql_workers))
    raw = RawClient(pool_size=max(96, args.raw_workers))
    cache = CacheStore(CACHE_PATH)

    status, data = gh.request("rate_limit", bucket="core")
    if status == 200 and isinstance(data, dict):
        resources = data.get("resources") or {}
        core = resources.get("core") or {}
        gql = resources.get("graphql") or {}
        srch = resources.get("search") or {}
        code_srch = resources.get("code_search") or {}
        gh.core_remaining = int(core.get("remaining") or 0)
        gh.core_reset = int(core.get("reset") or 0)
        gh.graphql_remaining = int(gql.get("remaining") or 5000)
        gh.graphql_reset = int(gql.get("reset") or 0)
        gh.search_remaining = int(srch.get("remaining") or 30)
        gh.search_reset = int(srch.get("reset") or 0)
        gh.code_remaining = int(code_srch.get("remaining") or 10)
        gh.code_reset = int(code_srch.get("reset") or 0)
        print(
            f"[rate] core={gh.core_remaining} graphql={gh.graphql_remaining} "
            f"search={gh.search_remaining} code={gh.code_remaining}",
            file=sys.stderr,
        )

    state = CrawlState(
        gh=gh,
        raw=raw,
        cache=cache,
        max_age=args.max_age,
        tree_workers=args.workers,
        raw_workers=args.raw_workers,
        gql_workers=args.gql_workers,
    )

    # 1. Seeds (parallel) ----------------------------------------------------
    set_status(force=True, phase="discovery", message="Reading Blood indexes on GitHub")
    discover_seeds(state)
    seed_total = len(state.candidates)
    set_status(
        force=True,
        phase="discovery",
        message=f"{seed_total} candidates after Blood indexes; querying GitHub search",
        total=seed_total,
    )

    # 2. GitHub discovery (incremental unless --full or cold cache) ----------
    last_discovery = cache.get_meta("last_discovery_at")
    since_iso: str | None = None
    if not args.full and last_discovery and state.candidates:
        ts = parse_iso_ts(last_discovery)
        if ts is not None and (time.time() - ts) < 14 * 86400:
            # 2-hour overlap buffer prevents boundary misses.
            since_iso = fmt_iso_ts(ts - 7200)

    discovery_started_iso = utc_now()
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
        repo_fut = ex.submit(discover_repos, state, since_iso, args.full)
        code_fut = ex.submit(discover_code, state, args.full)
        for fut in (repo_fut, code_fut):
            try:
                fut.result()
            except RateLimited as e:
                add_status_error(f"discovery rate limit ({e.bucket})")
            except Exception as e:
                add_status_error(f"discovery error: {e}")
                print(traceback.format_exc(), file=sys.stderr)

    with state.lock:
        candidates = list(state.candidates.values())
    print(f"[candidates] {len(candidates)} (since={since_iso or 'full'})", file=sys.stderr)

    # 3 & 4. Pipelined metadata (GraphQL batches) -> git trees (REST) --------
    set_status(
        force=True,
        phase="enriching",
        message=f"Refreshing metadata & checking .blood files for {len(candidates)} candidates",
        total=len(candidates),
        processed=0,
    )

    repos: dict[str, dict] = {}
    trees: dict[str, dict] = {}
    meta_stats = {"cache": 0, "fetched": 0, "missing": 0, "skipped": 0}
    meta_done = 0
    tree_submitted = 0
    tree_done = 0
    work_lock = threading.Lock()
    tree_futures: dict[concurrent.futures.Future, str] = {}

    now_ts = time.time()
    stale_candidates: list[dict] = []
    fresh_pairs: list[tuple[dict, dict, str]] = []

    for cand in candidates:
        key = cand["key"]
        cached = cache.get_repo(key)
        if cached is not None:
            fetched_at, repo_data = cached
            if key in state.fresh_from_search or (state.max_age > 0 and (now_ts - fetched_at) < state.max_age):
                fresh_pairs.append((cand, repo_data, "cache"))
                continue
        stale_candidates.append(cand)

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as tree_pool:

        def submit_tree(repo: dict) -> None:
            nonlocal tree_submitted
            rkey = repo["full_name"].lower()
            cached_t = cache.get_tree(rkey)
            if cached_t is not None:
                _, tdata = cached_t
                if (not tdata.get("unknown")) and tdata.get("pushed_at") == repo["pushed_at"] and tdata.get("branch") == repo["default_branch"]:
                    with work_lock:
                        trees[rkey] = tdata
                    return
            if not repo.get("default_branch") and int(repo.get("size") or 0) == 0:
                out = {"blood_files": 0, "package_paths": [], "package_shas": {}, "workspace_paths": [], "truncated": False, "unknown": False, "empty": True, "pushed_at": repo["pushed_at"], "branch": repo["default_branch"]}
                cache.put_tree(rkey, out, pushed_at=repo["pushed_at"])
                with work_lock:
                    trees[rkey] = out
                return
            with work_lock:
                if rkey in trees or rkey in tree_futures.values():
                    return
                fut = tree_pool.submit(get_tree, state, repo)
                tree_futures[fut] = rkey
                tree_submitted += 1

        # Immediately schedule cached repos and submit any trees they need.
        for _, repo_data, how in fresh_pairs:
            rkey = repo_data["full_name"].lower()
            with work_lock:
                meta_stats[how] += 1
                meta_done += 1
                repos[rkey] = repo_data
            submit_tree(repo_data)

        # Fetch stale/new repos in 50-repo GraphQL batches.
        batches = [stale_candidates[i:i + 50] for i in range(0, len(stale_candidates), 50)]
        if batches:
            with concurrent.futures.ThreadPoolExecutor(max_workers=min(args.gql_workers, len(batches))) as gql_pool:
                gql_futs = [gql_pool.submit(fetch_repos_graphql_batch, state, b) for b in batches]
                for fut in concurrent.futures.as_completed(gql_futs):
                    try:
                        batch_res = fut.result()
                    except RateLimited as e:
                        add_status_error(f"metadata rate limit ({e.bucket})")
                        continue
                    except Exception as e:
                        add_status_error(f"metadata batch error: {e}")
                        continue

                    to_tree: list[dict] = []
                    with work_lock:
                        for _, repo_data, how in batch_res:
                            meta_stats[how] = meta_stats.get(how, 0) + 1
                            meta_done += 1
                            if repo_data is not None:
                                rkey = repo_data["full_name"].lower()
                                repos[rkey] = repo_data
                                to_tree.append(repo_data)
                    for repo_data in to_tree:
                        submit_tree(repo_data)
                    set_status(
                        phase="enriching",
                        message=f"Metadata {meta_done}/{len(candidates)} · trees queued {tree_submitted}",
                        processed=meta_done,
                        total=len(candidates),
                    )

        # Wait for remaining tree fetches.
        if tree_futures:
            set_status(
                force=True,
                phase="verifying",
                message=f"Checking .blood files ({tree_submitted} updated repositories)",
                processed=0,
                total=tree_submitted,
            )
            for fut in concurrent.futures.as_completed(list(tree_futures.keys())):
                rkey = tree_futures[fut]
                try:
                    tdata = fut.result()
                except RateLimited:
                    cached = cache.get_tree(rkey)
                    tdata = dict(cached[1]) if cached else {"blood_files": -1, "package_paths": [], "package_shas": {}, "workspace_paths": [], "truncated": False, "unknown": True}
                    tdata["stale"] = True
                except Exception as e:
                    add_status_error(f"tree {rkey}: {e}")
                    tdata = {"blood_files": -1, "package_paths": [], "package_shas": {}, "workspace_paths": [], "truncated": False, "unknown": True}
                with work_lock:
                    trees[rkey] = tdata
                    tree_done += 1
                set_status(
                    phase="verifying",
                    message=f"Checking .blood files {tree_done}/{tree_submitted}",
                    processed=tree_done,
                    total=tree_submitted,
                )

    resolve_renames(state)

    # 5. Decide which candidates are Blood projects -------------------------
    by_key: dict[str, dict] = {}
    dropped_noise = 0
    for cand in candidates:
        key = cand["key"]
        if key in state.removed:
            continue
        rkey_target = state.renamed.get(key, key)
        repo = repos.get(rkey_target) or repos.get(key)
        if repo is None:
            continue
        rkey = repo["full_name"].lower()
        tree = trees.get(rkey, {"blood_files": -1})
        blood_files = int(tree.get("blood_files") or 0)
        topics = set(repo.get("topics") or [])
        is_seed = bool(cand.get("seed"))
        is_code = any(s.startswith("code:") for s in cand.get("sources", set()))
        explicit = is_explicit_blood(repo)
        keep = blood_files > 0 or is_seed or is_code or bool(topics & BLOOD_TOPICS) or explicit
        if not keep:
            dropped_noise += 1
            continue
        entry = by_key.get(rkey)
        if entry is None:
            entry = {"repo": repo, "tree": tree, "sources": set(), "seed": False}
            by_key[rkey] = entry
        entry["sources"] |= set(cand.get("sources") or [])
        entry["seed"] = entry["seed"] or is_seed
    included: list[dict] = list(by_key.values())

    print(f"[included] {len(included)} (dropped {dropped_noise} non-Blood matches)", file=sys.stderr)

    # 6. Package names from package.blood files (blob-SHA deduplicated) ------
    resolve_package_names(state, included)

    # 7. Write output & persist SQLite cache ---------------------------------
    set_status(force=True, phase="writing", message="Writing project catalogue", processed=len(included), total=len(included))
    projects = []
    source_counts: dict[str, int] = {}
    total_stars = 0
    total_blood_files = 0
    all_packages: set[str] = set()
    for entry in included:
        repo = entry["repo"]
        tree = entry["tree"]
        sources = sorted(entry.get("sources") or [])
        blood_files = int(tree.get("blood_files") or 0)
        package_names = entry.get("package_names") or []
        kind = "blood" if blood_files > 0 else "ecosystem"
        projects.append({
            "id": repo["full_name"],
            "repo": repo["full_name"],
            "name": repo["name"],
            "owner": repo["owner"],
            "stars": repo["stars"],
            "forks": repo["forks"],
            "description": repo["description"],
            "url": repo["url"],
            "homepage": repo["homepage"],
            "topics": repo["topics"],
            "language": repo["language"],
            "license": repo["license"],
            "created_at": repo["created_at"],
            "pushed_at": repo["pushed_at"],
            "updated_at": repo["updated_at"],
            "archived": repo["archived"],
            "fork": repo["fork"],
            "blood_files": blood_files,
            "blood_files_unknown": bool(tree.get("unknown")),
            "package_names": package_names,
            "kind": kind,
            "sources": sources,
        })
        total_stars += repo["stars"]
        if blood_files > 0:
            total_blood_files += blood_files
        all_packages.update(package_names)
        for s in sources:
            source_counts[s] = source_counts.get(s, 0) + 1

    projects.sort(key=lambda p: (-p["stars"], p["name"].lower(), p["owner"].lower()))
    elapsed = round(time.time() - started, 1)
    blood_count = sum(1 for p in projects if p["kind"] == "blood")
    meta = {
        "generated_at": utc_now(),
        "duration_s": elapsed,
        "total": len(projects),
        "blood_projects": blood_count,
        "ecosystem_projects": len(projects) - blood_count,
        "total_stars": total_stars,
        "total_blood_files": total_blood_files,
        "unique_package_names": len(all_packages),
        "fork_count": sum(1 for p in projects if p["fork"]),
        "source_counts": dict(sorted(source_counts.items(), key=lambda kv: (-kv[1], kv[0]))),
        "queries": {"repositories": REPO_QUERIES, "code": CODE_QUERIES},
        "seed_lists": [s[0] for s in SEED_LISTS],
        "stats": {
            "candidates": len(candidates),
            "metadata": meta_stats,
            "dropped_non_blood": dropped_noise,
            "missing_repos": meta_stats.get("missing", 0),
            "api_calls": dict(gh.calls),
            "core_remaining": gh.core_remaining,
            "core_reset": gh.core_reset,
        },
    }
    payload = {"meta": meta, "projects": projects}
    write_json_atomic(OUT_PATH, payload)

    cache.save_candidates(state.candidates, removed_keys=state.removed)
    cache.set_meta("last_discovery_at", discovery_started_iso)
    cache.flush()

    summary = f"Catalogued {len(projects)} projects ({blood_count} with .blood files, {len(all_packages)} package names) in {elapsed}s"
    set_status(
        force=True,
        state="done",
        phase="done",
        message=summary,
        processed=len(projects),
        total=len(projects),
        found=len(projects),
        finished_at=utc_now(),
    )
    print(summary, file=sys.stderr)
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="Crawl GitHub for Blood language projects")
    ap.add_argument("--max-age", type=float, default=120.0, help="Reuse cached repository metadata younger than this many seconds (default 120)")
    ap.add_argument("--workers", type=int, default=64, help="Concurrent GitHub REST workers for git trees")
    ap.add_argument("--gql-workers", type=int, default=30, help="Concurrent GitHub GraphQL batch workers")
    ap.add_argument("--raw-workers", type=int, default=64, help="Concurrent raw.githubusercontent workers")
    ap.add_argument("--full", action="store_true", help="Force full non-incremental search across all star brackets and code pages")
    args = ap.parse_args()

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    lock_file = open(LOCK_PATH, "w")
    try:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print("Another crawl is already running.", file=sys.stderr)
        return 0
    try:
        try:
            return crawl(args)
        except Exception as e:
            traceback.print_exc()
            add_status_error(str(e))
            set_status(force=True, state="error", phase="error", message=f"Crawl failed: {e}", finished_at=utc_now())
            return 1
    finally:
        try:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        lock_file.close()


if __name__ == "__main__":
    sys.exit(main())
