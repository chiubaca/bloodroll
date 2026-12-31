#!/usr/bin/env node
// Build the static bundle for the Cloudflare Worker from the local Bloodroll data.
import { copyFile, mkdir, readdir, readFile, rm, writeFile } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));
const root = path.resolve(here, '..');
const dist = path.join(here, 'dist');
const SITE = 'https://bloodroll.chiubaca.com/';

const MONTHS = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];
const GITHUB_REPO_RE = /^https:\/\/github\.com\/[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/;

function fmtInt(n) { return Number(n || 0).toLocaleString('en-US'); }
function escHtml(s) {
  return String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;').replace(/'/g, '&#39;');
}
function dateLong(iso) {
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return 'unknown';
  const hh = String(d.getUTCHours()).padStart(2, '0');
  const mm = String(d.getUTCMinutes()).padStart(2, '0');
  return d.getUTCDate() + ' ' + MONTHS[d.getUTCMonth()] + ' ' + d.getUTCFullYear() + ', ' + hh + ':' + mm + ' UTC';
}

function renderSeo(html, payload) {
  const meta = payload.meta || {};
  const projects = Array.isArray(payload.projects) ? payload.projects : [];
  const total = Number(meta.total || projects.length);
  const blood = Number(meta.blood_projects || 0);
  const eco = Number(meta.ecosystem_projects || 0);
  const packages = Number(meta.unique_package_names || 0);
  const iso = meta.generated_at || new Date().toISOString().replace(/\.\d{3}Z$/, 'Z');
  const top = [...projects]
    .sort((a, b) => Number(b.stars || 0) - Number(a.stars || 0) || String(a.name || '').localeCompare(String(b.name || '')))
    .slice(0, 15);
  const items = top.map((p) => {
    const repo = String(p.repo || p.id || '');
    let url = String(p.url || '');
    if (!GITHUB_REPO_RE.test(url)) url = 'https://github.com/' + repo;
    const bf = Number(p.blood_files || 0);
    const extra = (p.kind === 'blood' || bf > 0) ? ' — ' + fmtInt(bf) + ' .blood files' : '';
    return '<li><a href="' + escHtml(url) + '">' + escHtml(repo) + '</a> — ★ ' + fmtInt(p.stars || 0) + extra + '</li>';
  }).join('');
  const topHtml = items ? '<p>Top projects by GitHub stars:</p><ol>' + items + '</ol>' : '';
  const tokens = {
    '__TOTAL__': total ? fmtInt(total) : 'thousands of',
    '__BLOOD__': fmtInt(blood),
    '__ECO__': fmtInt(eco),
    '__PACKAGES__': fmtInt(packages),
    '__ISO__': iso,
    '__DATE_LONG__': dateLong(iso),
    '__NOSCRIPT_TOP__': topHtml,
  };
  for (const [key, value] of Object.entries(tokens)) html = html.split(key).join(value);
  if (html.includes('"#')) throw new Error('rendered HTML contains the Blood raw-string terminator');
  return html;
}

const rawHtml = await readFile(path.join(root, 'web', 'app.html'), 'utf8');
const projectsText = await readFile(path.join(root, 'data', 'projects.json'), 'utf8');
const projects = JSON.parse(projectsText);
if (!projects || !Array.isArray(projects.projects)) throw new Error('data/projects.json is not a valid catalogue');
if (rawHtml.includes('"#')) throw new Error('web/app.html contains the Blood raw-string terminator');
const html = renderSeo(rawHtml, projects);

let status = {};
try { status = JSON.parse(await readFile(path.join(root, 'data', 'crawl_status.json'), 'utf8')); } catch {}
const meta = projects.meta || {};
const iso = meta.generated_at || new Date().toISOString().replace(/\.\d{3}Z$/, 'Z');
const hostedStatus = {
  state: 'done',
  phase: 'done',
  message: status.message || ('Catalogued ' + (meta.total || 0) + ' projects'),
  started_at: status.started_at || null,
  updated_at: status.updated_at || meta.generated_at || null,
  finished_at: status.finished_at || meta.generated_at || null,
  processed: meta.total || 0,
  total: meta.total || 0,
  found: meta.total || 0,
  errors: [],
  hosted: true,
  generated_at: meta.generated_at || null,
};

const sitemap = '<?xml version="1.0" encoding="UTF-8"?>\n' +
  '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n' +
  '  <url>\n' +
  '    <loc>' + SITE + '</loc>\n' +
  '    <lastmod>' + iso + '</lastmod>\n' +
  '    <changefreq>daily</changefreq>\n' +
  '    <priority>1.0</priority>\n' +
  '  </url>\n' +
  '</urlset>\n';
const robots = 'User-agent: *\nAllow: /\n\nSitemap: ' + SITE + 'sitemap.xml\n';
const llms = `# Bloodroll

> Bloodroll is a public catalogue of projects built with the Blood programming language (blood-lang.org). It lists repository names, package.blood package names and GitHub stars, and answers whether a Blood project or package name is already taken.

## Canonical
- Website: ${SITE}
- Name checker: ${SITE}?q=bloodshot
- Public catalogue JSON: ${SITE}api/projects
- Snapshot: ${iso} (${fmtInt(meta.total || projects.projects.length)} projects, ${fmtInt(meta.blood_projects || 0)} with .blood files, ${fmtInt(meta.ecosystem_projects || 0)} ecosystem-only, ${fmtInt(meta.unique_package_names || 0)} package names)

## For agents
- Skill: https://github.com/chiubaca/skills/tree/main/skills/bloodroll
- Read the JSON directly (read-only, no auth): curl -s ${SITE}api/projects
- Name check: compare the query case-insensitively, ignoring spaces, dashes, dots and underscores, against each project's repository name and package_names array.
- Project objects include repo, name, owner, stars, forks, description, url, homepage, topics, blood_files, blood_files_unknown, package_names, kind, sources, created_at, pushed_at.

## Pages
- [Home](${SITE})
- [Sitemap](${SITE}sitemap.xml)
`;

await rm(dist, { recursive: true, force: true });
await mkdir(path.join(dist, '_data'), { recursive: true });
await writeFile(path.join(dist, 'index.html'), html);
await writeFile(path.join(dist, '_data', 'projects.json'), projectsText);
await writeFile(path.join(dist, '_data', 'crawl_status.json'), JSON.stringify(hostedStatus));
await writeFile(path.join(dist, '_data', 'snapshot_meta.json'), JSON.stringify({ generated_at: iso }));
await writeFile(path.join(dist, 'robots.txt'), robots);
await writeFile(path.join(dist, 'sitemap.xml'), sitemap);
await writeFile(path.join(dist, 'llms.txt'), llms);
const assetsDir = path.join(here, 'assets');
if (existsSync(assetsDir)) {
  for (const file of await readdir(assetsDir)) {
    if (file.startsWith('.')) continue;
    await copyFile(path.join(assetsDir, file), path.join(dist, file));
  }
} else {
  console.warn('warning: cloudflare/assets is missing; og:image and verification files will 404');
}

let indexnow = null;
try { indexnow = JSON.parse(await readFile(path.join(here, 'indexnow.json'), 'utf8')); } catch {}
if (indexnow && indexnow.key) {
  await writeFile(path.join(dist, indexnow.key + '.txt'), indexnow.key + '\n');
  console.log('IndexNow key file: ' + indexnow.key + '.txt');
} else {
  console.warn('warning: cloudflare/indexnow.json is missing; IndexNow key file not written');
}
console.log('Built cloudflare/dist: ' + projects.projects.length + ' projects, snapshot ' + iso);
