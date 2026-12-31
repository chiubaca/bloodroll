#!/usr/bin/env python3
"""Render snapshot SEO tokens and embed web/app.html into main.blood."""
from __future__ import annotations

import datetime as dt
import html as html_mod
import json
import re
from pathlib import Path
import sys

root = Path(__file__).resolve().parent.parent
html_path = root / "web" / "app.html"
main_path = root / "main.blood"
data_path = root / "data" / "projects.json"

MONTHS = ["January", "February", "March", "April", "May", "June", "July",
          "August", "September", "October", "November", "December"]
GITHUB_REPO_RE = re.compile(r"^https://github\.com/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")


def fmt_int(n) -> str:
    return f"{int(n or 0):,}"


def date_long(iso: str) -> str:
    try:
        t = dt.datetime.fromisoformat(iso.replace("Z", "+00:00")).astimezone(dt.timezone.utc)
        return f"{t.day} {MONTHS[t.month - 1]} {t.year}, {t:%H:%M} UTC"
    except Exception:
        return "unknown"


def render_seo(html: str, payload: dict) -> str:
    meta = payload.get("meta") or {}
    projects = payload.get("projects") or []
    total = int(meta.get("total") or len(projects))
    blood = int(meta.get("blood_projects") or 0)
    eco = int(meta.get("ecosystem_projects") or 0)
    packages = int(meta.get("unique_package_names") or 0)
    iso = str(meta.get("generated_at") or dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))

    top = sorted(projects, key=lambda p: (-int(p.get("stars") or 0), str(p.get("name") or "").lower()))[:15]
    items = []
    for p in top:
        repo = str(p.get("repo") or p.get("id") or "")
        url = str(p.get("url") or "")
        if not GITHUB_REPO_RE.match(url):
            url = "https://github.com/" + repo
        extra = ""
        if p.get("kind") == "blood" or int(p.get("blood_files") or 0) > 0:
            extra = f" — {fmt_int(p.get('blood_files') or 0)} .blood files"
        items.append(
            f'<li><a href="{html_mod.escape(url)}">{html_mod.escape(repo)}</a> — ★ {fmt_int(p.get("stars") or 0)}{extra}</li>'
        )
    top_html = ("<p>Top projects by GitHub stars:</p><ol>" + "".join(items) + "</ol>") if items else ""

    tokens = {
        "__TOTAL__": fmt_int(total) if total else "thousands of",
        "__BLOOD__": fmt_int(blood),
        "__ECO__": fmt_int(eco),
        "__PACKAGES__": fmt_int(packages),
        "__ISO__": iso,
        "__DATE_LONG__": date_long(iso),
        "__NOSCRIPT_TOP__": top_html,
    }
    for key, value in tokens.items():
        html = html.replace(key, value)
    return html


def main() -> None:
    html = html_path.read_text(encoding="utf-8")
    try:
        payload = json.loads(data_path.read_text(encoding="utf-8"))
    except Exception:
        payload = {}
    html = render_seo(html, payload)
    if '"#' in html:
        sys.exit("rendered web/app.html contains the raw-string terminator sequence")
    main = main_path.read_text(encoding="utf-8")
    marker = 'const APP_HTML: str = r#"'
    start = main.index(marker)
    body_start = main.index("\n", start) + 1
    end = main.index('"#', body_start)
    new_main = main[:start] + marker + "\n" + html + '"#' + main[end + 2:]
    main_path.write_text(new_main, encoding="utf-8")
    print(f"embedded {len(html)} bytes of web/app.html into main.blood")


if __name__ == "__main__":
    main()
