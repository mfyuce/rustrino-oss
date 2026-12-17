// @ts-check
/**
 * data-value-parity — real DATA comparison between the original Trino Grafana
 * (32222) and the Rustrino Grafana (32372), not just error/rowCount presence.
 *
 * For each dashboard title present on both sides:
 *   - navigate Trino-side dashboard, capture /api/ds/query req+resp per panel
 *     (rawSql, executedSql, datasource type, error, actual frame values)
 *   - navigate Rustrino-side dashboard, same capture
 *   - pair panels by refId+panel title, classify:
 *       REAL_MATCH, MISMATCH, RUSTRINO_EMPTY_TRINO_HASDATA,
 *       RUSTRINO_ERROR, TRINO_ERROR, BOTH_EMPTY, UNPAIRED
 *
 * Trino side is read-only navigation only — never mutate.
 *
 * Output: reports/data-value-parity.json (raw, per-panel) +
 *         reports/data-value-parity.md   (human summary + worst offenders)
 */
const { test } = require('@playwright/test');
const fs = require('fs');
const path = require('path');

const TRINO_BASE = (process.env.TRINO_GRAFANA || 'http://localhost:3001');
const RUSTRINO_BASE = (process.env.RUSTRINO_GRAFANA || 'http://localhost:3000');
const AUTH_USER = 'admin';
const AUTH_PASS = (process.env.GRAFANA_PASS || '');
const TIME_RANGE = 'from=now-1h&to=now&refresh=';
const PANEL_LOAD_WAIT_MS = 9_000;
const NAV_TIMEOUT_MS = 30_000;

const REPORTS = path.join(__dirname, '..', 'reports');

// Dated snapshots, personal test/scratch copies, and named backups aren't real
// migration-parity targets — user call (2026-08-14): don't triage these, exclude
// from the bench so they stop showing up as work items.
// Titles to skip (snapshots, personal copies) come from the environment in this deposit copy.
const EXCLUDE_TITLE_PATTERNS = (process.env.PARITY_EXCLUDE_RE || '').split('||').filter(Boolean).map((s) => new RegExp(s, 'i'));
const EXCLUDE_TITLES_EXACT = new Set((process.env.PARITY_EXCLUDE_TITLES || '').split('|').filter(Boolean));
function isExcludedTitle(title) {
  if (EXCLUDE_TITLES_EXACT.has(title)) return true;
  return EXCLUDE_TITLE_PATTERNS.some((re) => re.test(title));
}

async function login(context, base) {
  const resp = await context.request.post(`${base}/login`, {
    data: { user: AUTH_USER, password: AUTH_PASS },
    headers: { 'Content-Type': 'application/json' },
    timeout: 15_000,
  }).catch(() => null);
  return resp ? resp.status() : null;
}

async function getDashboards(base) {
  const r = await fetch(`${base}/api/search?type=dash-db&limit=500`, {
    headers: { Authorization: 'Basic ' + Buffer.from(`${AUTH_USER}:${AUTH_PASS}`).toString('base64') },
  });
  return r.json();
}

/** Capture all /api/ds/query traffic while a dashboard is open. panelId/panelTitle come
 *  from Grafana's proxy headers (x-panel-id, x-panel-title), not the JSON body — modern
 *  Grafana does not put panelId on the query objects themselves. Returns array of
 *  { panelId, panelTitle, refId, datasourceType, rawSql, executedSql, error, values, fieldNames } */
async function captureDashboard(page, base, dash) {
  const entries = [];
  const requests = new Map();

  const reqHandler = (request) => {
    if (!request.url().includes('/api/ds/query')) return;
    try {
      const post = request.postDataJSON();
      if (!post?.queries) return;
      const h = request.headers();
      const panelId = h['x-panel-id'] || null;
      const panelTitle = h['x-panel-title'] || null;
      const qs = post.queries.map(q => ({
        refId: q.refId,
        panelId, panelTitle,
        datasourceType: q.datasource?.type || null,
        rawSql: q.rawSql || q.rawSQL || null,
        query: typeof q.query === 'string' ? q.query : null,
      }));
      requests.set(request, qs);
    } catch {}
  };
  const respHandler = async (response) => {
    if (!response.url().includes('/api/ds/query')) return;
    const status = response.status();
    const req = response.request();
    const qs = requests.get(req) || [];
    let body = null;
    try { body = JSON.parse(await response.text()); } catch {}

    if (status >= 400 || !body?.results) {
      for (const q of qs) {
        entries.push({
          panelId: q.panelId, panelTitle: q.panelTitle,
          refId: q.refId, datasourceType: q.datasourceType,
          rawSql: q.rawSql, query: q.query, executedSql: null,
          error: body?.error || body?.message || `HTTP ${status}`,
          values: null, fieldNames: null, rowCount: 0,
        });
      }
      return;
    }
    for (const [refId, result] of Object.entries(body.results)) {
      const q = qs.find(x => x.refId === refId) || {};
      const frame = result?.frames?.[0];
      const meta = frame?.schema?.meta;
      const fieldNames = (frame?.schema?.fields || []).map(f => f.name);
      const values = frame?.data?.values || null;
      const rowCount = (values && values[0]) ? values[0].length : 0;
      entries.push({
        panelId: q.panelId, panelTitle: q.panelTitle,
        refId, datasourceType: q.datasourceType,
        rawSql: q.rawSql, query: q.query,
        executedSql: meta?.executedQueryString || null,
        error: result.error || null,
        values, fieldNames, rowCount,
      });
    }
  };

  page.on('request', reqHandler);
  page.on('response', respHandler);
  try {
    await page.goto(`${base}${dash.url}?${TIME_RANGE}&kiosk`, { waitUntil: 'networkidle', timeout: NAV_TIMEOUT_MS });
  } catch {
    try { await page.goto(`${base}${dash.url}?${TIME_RANGE}&kiosk`, { waitUntil: 'domcontentloaded', timeout: 15_000 }); } catch {}
  }
  await page.waitForTimeout(PANEL_LOAD_WAIT_MS);
  page.off('request', reqHandler);
  page.off('response', respHandler);
  return entries;
}

function sample(values, n = 5) {
  if (!values) return null;
  return values.map(col => (Array.isArray(col) ? col.slice(0, n) : col));
}

function numericSummary(values) {
  // For each numeric-looking column, {min,max,sum,count}. Used for tolerant comparison
  // on live/moving time-series data rather than exact byte equality.
  if (!values) return null;
  return values.map(col => {
    if (!Array.isArray(col)) return null;
    const nums = col.filter(v => typeof v === 'number' && Number.isFinite(v));
    if (nums.length === 0) return { nonNumeric: true, len: col.length };
    const sum = nums.reduce((a, b) => a + b, 0);
    return { len: col.length, min: Math.min(...nums), max: Math.max(...nums), sum, avg: sum / nums.length };
  });
}

function classify(t, r) {
  const tHas = t && !t.error && (t.rowCount || 0) > 0;
  const rHas = r && !r.error && (r.rowCount || 0) > 0;
  if (!t && !r) return 'UNPAIRED';
  if (!t) return 'UNPAIRED_RUSTRINO_ONLY';
  if (!r) return 'UNPAIRED_TRINO_ONLY';
  if (t.error && r.error) return 'BOTH_ERROR';
  if (t.error) return 'TRINO_ERROR';
  if (r.error) return 'RUSTRINO_ERROR';
  if (!tHas && !rHas) return 'BOTH_EMPTY';
  if (tHas && !rHas) return 'RUSTRINO_EMPTY_TRINO_HASDATA';
  if (!tHas && rHas) return 'TRINO_EMPTY_RUSTRINO_HASDATA';
  // both have data — compare row counts and numeric summaries with tolerance
  const rcDelta = Math.abs((t.rowCount || 0) - (r.rowCount || 0));
  const rcRel = rcDelta / Math.max(t.rowCount || 1, r.rowCount || 1);
  const tSum = numericSummary(t.values);
  const rSum = numericSummary(r.values);
  let numericMismatch = false;
  if (tSum && rSum && tSum.length && rSum.length) {
    for (let i = 0; i < Math.min(tSum.length, rSum.length); i++) {
      const a = tSum[i], b = rSum[i];
      if (!a || !b || a.nonNumeric || b.nonNumeric) continue;
      const denom = Math.max(Math.abs(a.avg), Math.abs(b.avg), 1);
      if (Math.abs(a.avg - b.avg) / denom > 0.5) { numericMismatch = true; break; }
    }
  }
  if (rcRel > 0.6 || numericMismatch) return 'MISMATCH';
  return 'REAL_MATCH';
}

test('data value parity — Trino vs Rustrino real data comparison', async ({ browser }) => {
  test.setTimeout(3 * 60 * 60_000); // up to 3h ceiling; expect to finish well under

  let trinoDash = await getDashboards(TRINO_BASE);
  let rustrinoDash = await getDashboards(RUSTRINO_BASE);
  const excludedBefore = trinoDash.length + rustrinoDash.length;
  trinoDash = trinoDash.filter((d) => !isExcludedTitle(d.title));
  rustrinoDash = rustrinoDash.filter((d) => !isExcludedTitle(d.title));
  const excludedCount = excludedBefore - (trinoDash.length + rustrinoDash.length);
  console.log(`Trino: ${trinoDash.length} dashboards, Rustrino: ${rustrinoDash.length} dashboards (${excludedCount} dated/test/copy/backup dashboards excluded)`);

  // Duplicate titles exist on both sides (known recurring issue in this project —
  // see D-22 dashboard-dup cleanup history). Pair by (title, folder) first, falling
  // back to (title, occurrence-index) so duplicates don't all collapse onto one match.
  const rustrinoByKey = new Map(); // "title::folder" -> [dashboards]
  for (const d of rustrinoDash) {
    const k = `${d.title}::${d.folderTitle || ''}`;
    if (!rustrinoByKey.has(k)) rustrinoByKey.set(k, []);
    rustrinoByKey.get(k).push(d);
  }
  const rustrinoByTitleOnly = new Map(); // title -> [dashboards], for fallback pairing
  for (const d of rustrinoDash) {
    if (!rustrinoByTitleOnly.has(d.title)) rustrinoByTitleOnly.set(d.title, []);
    rustrinoByTitleOnly.get(d.title).push(d);
  }
  const usedFallbackIdx = new Map(); // title -> next index to hand out

  const pairs2 = [];
  const dupWarnings = [];
  for (const td of trinoDash) {
    const k = `${td.title}::${td.folderTitle || ''}`;
    const byFolder = rustrinoByKey.get(k);
    if (byFolder && byFolder.length) {
      pairs2.push([td, byFolder.shift()]);
      continue;
    }
    const byTitle = rustrinoByTitleOnly.get(td.title);
    if (byTitle && byTitle.length) {
      const idx = usedFallbackIdx.get(td.title) || 0;
      if (idx < byTitle.length) {
        pairs2.push([td, byTitle[idx]]);
        usedFallbackIdx.set(td.title, idx + 1);
        if (byTitle.length > 1) dupWarnings.push(`"${td.title}" has ${byTitle.length} rustrino dashboards with this title — paired by occurrence order, folder mismatch.`);
      }
    }
  }
  if (dupWarnings.length) console.log(`DUPLICATE TITLE WARNINGS:\n${dupWarnings.join('\n')}`);

  let both = pairs2.map(([td, rd]) => ({ td, rd }));
  const TITLES = process.env.PARITY_TITLES
    ? process.env.PARITY_TITLES.split('|').map(s => s.trim())
    : null;
  if (TITLES) both = both.filter(({ td }) => TITLES.includes(td.title));
  const LIMIT = process.env.PARITY_LIMIT ? parseInt(process.env.PARITY_LIMIT, 10) : null;
  if (LIMIT) both = both.slice(0, LIMIT);
  console.log(`${both.length} dashboards title-matched on both sides.`);

  const trinoCtx = await browser.newContext();
  const rustrinoCtx = await browser.newContext();
  await login(trinoCtx, TRINO_BASE);
  await login(rustrinoCtx, RUSTRINO_BASE);
  const trinoPage = await trinoCtx.newPage();
  const rustrinoPage = await rustrinoCtx.newPage();

  const perDashboard = [];

  for (let i = 0; i < both.length; i++) {
    const { td, rd } = both[i];
    process.stdout.write(`[${i + 1}/${both.length}] ${td.title} [T:${td.folderTitle || ''}/R:${rd.folderTitle || ''}] ... `);

    let tEntries = [], rEntries = [];
    try { tEntries = await captureDashboard(trinoPage, TRINO_BASE, td); } catch (e) { console.log(`trino nav err: ${e}`); }
    try { rEntries = await captureDashboard(rustrinoPage, RUSTRINO_BASE, rd); } catch (e) { console.log(`rustrino nav err: ${e}`); }

    // Template/dashboard-variable queries have no panelId — they aren't panels, exclude
    // them from the panel-parity comparison (tallied separately below for visibility).
    const tVarQueries = tEntries.filter(e => !e.panelId);
    const rVarQueries = rEntries.filter(e => !e.panelId);
    tEntries = tEntries.filter(e => e.panelId);
    rEntries = rEntries.filter(e => e.panelId);

    // Only compare panels where the Trino side actually used the trino-datasource
    // (ground truth engine) — panels on 32222 that already point at rustrino/postgres
    // datasource, or at Prometheus/Quickwit directly (same backend on both sides,
    // not a test of SQL-engine correctness), are not a meaningful baseline.
    const tRelevant = tEntries.filter(e => (e.datasourceType || '').includes('trino'));
    const tQuickwit = tEntries.filter(e => (e.datasourceType || '').includes('quickwit'));
    const tOtherEngine = tEntries.filter(e => !(e.datasourceType || '').includes('trino') && !(e.datasourceType || '').includes('quickwit'));

    // Correlate by panel TITLE, not refId/panelId: refIds are assigned by
    // Grafana per-target and are NOT guaranteed stable once a panel's queries
    // are rewritten during the Trino->Rustrino conversion (a rewritten panel
    // can gain/lose/reorder targets), and panelId can drift too if panels were
    // added/removed/reordered in the JSON. Title is the stable human identity.
    // Within a title, pair by occurrence order — this naturally handles both
    // genuine duplicate-titled panels (D-22 history) and multi-target panels
    // (>1 refId under the same title), as long as target emission order is
    // consistent, which it is (Grafana fires queries in target-array order).
    const groupByTitle = (list) => {
      const m = new Map();
      for (const e of list) {
        const t = e.panelTitle || `(untitled p${e.panelId})`;
        if (!m.has(t)) m.set(t, []);
        m.get(t).push(e);
      }
      return m;
    };
    const tGroups = groupByTitle(tRelevant);
    const rGroups = groupByTitle(rEntries);
    // Titles Trino has under a datasource excluded from tRelevant (quickwit-direct,
    // prometheus, postgres, etc. — same backend on both sides, so a Rustrino panel
    // with this title isn't "extra", it's just not a SQL-engine-correctness test).
    // Without this, every such title's Rustrino-side panel falsely reads as
    // UNPAIRED_RUSTRINO_ONLY (a phantom "missing on Trino" signal) even though
    // Trino has an exact-title counterpart panel one datasource-hop away.
    const tSameDsTitles = new Set(groupByTitle([...tQuickwit, ...tOtherEngine]).keys());
    const allTitles = new Set([...tGroups.keys(), ...rGroups.keys()]);

    const pairs = [];
    for (const title of allTitles) {
      const tList = tGroups.get(title) || [];
      const rList = rGroups.get(title) || [];
      if (tList.length === 0 && tSameDsTitles.has(title)) {
        // Trino has this panel too, just on a datasource both sides already share —
        // not a fair SQL-engine comparison and not a genuine gap. Tally separately,
        // don't count toward REAL_MATCH/error/unpaired totals.
        for (let idx = 0; idx < rList.length; idx++) {
          const r = rList[idx];
          const k = `${title}#${idx}::R${r.refId}`;
          pairs.push({ key: k, cls: 'SAME_DATASOURCE_SKIP', trino: null, rustrino: r });
        }
        continue;
      }
      const n = Math.max(tList.length, rList.length);
      for (let idx = 0; idx < n; idx++) {
        const t = tList[idx] || null;
        const r = rList[idx] || null;
        const cls = classify(t, r);
        const k = `${title}#${idx}${t ? '::T' + t.refId : ''}${r ? '::R' + r.refId : ''}`;
        pairs.push({ key: k, cls, trino: t, rustrino: r });
      }
    }

    const counts = {};
    for (const p of pairs) counts[p.cls] = (counts[p.cls] || 0) + 1;
    console.log(JSON.stringify(counts));

    perDashboard.push({
      title: td.title, trino_uid: td.uid, rustrino_uid: rd.uid,
      trino_folder: td.folderTitle || '', rustrino_folder: rd.folderTitle || '',
      folder_mismatch: (td.folderTitle || '') !== (rd.folderTitle || ''),
      trino_relevant_queries: tRelevant.length,
      trino_quickwit_queries: tQuickwit.length,
      trino_other_engine_queries: tOtherEngine.length,
      rustrino_queries: rEntries.length,
      trino_var_queries: tVarQueries.length, rustrino_var_queries: rVarQueries.length,
      counts, pairs,
    });
  }

  await trinoCtx.close();
  await rustrinoCtx.close();

  fs.mkdirSync(REPORTS, { recursive: true });
  fs.writeFileSync(path.join(REPORTS, 'data-value-parity.json'), JSON.stringify(perDashboard, null, 2));

  // ---- human summary ----
  const totals = {};
  for (const d of perDashboard) for (const [k, v] of Object.entries(d.counts)) totals[k] = (totals[k] || 0) + v;
  // SAME_DATASOURCE_SKIP pairs aren't a SQL-engine-correctness comparison (Trino's
  // panel with this title already uses the same datasource Rustrino does) — exclude
  // from the headline denominator, report separately below instead.
  const sameDsSkip = totals['SAME_DATASOURCE_SKIP'] || 0;
  const grandTotal = Object.values(totals).reduce((a, b) => a + b, 0) - sameDsSkip;

  const lines = [`# Data Value Parity — Trino (32222) vs Rustrino (32372)`, ``, `Generated: ${new Date().toISOString()}`, ``];
  lines.push(`## Totals across ${perDashboard.length} dashboards, ${grandTotal} panel-query pairs`);
  lines.push('');
  for (const [k, v] of Object.entries(totals).sort((a, b) => b[1] - a[1])) {
    if (k === 'SAME_DATASOURCE_SKIP') continue;
    const pct = grandTotal ? ((v / grandTotal) * 100).toFixed(1) : '0.0';
    lines.push(`- **${k}**: ${v} (${pct}%)`);
  }
  const realMatch = totals['REAL_MATCH'] || 0;
  lines.push('');
  lines.push(`**Real-data parity rate: ${grandTotal ? ((realMatch / grandTotal) * 100).toFixed(1) : '0.0'}%** (REAL_MATCH / total pairs where Trino used the trino-datasource)`);
  if (sameDsSkip) lines.push(`(${sameDsSkip} additional Rustrino panels excluded as SAME_DATASOURCE_SKIP — Trino has a same-titled panel already on a shared, non-SQL-engine datasource, not a fair comparison)`);
  lines.push('');

  if (dupWarnings.length) {
    lines.push(`## Duplicate-title warnings (${dupWarnings.length})`);
    for (const w of dupWarnings) lines.push(`- ${w}`);
    lines.push('');
  }

  lines.push(`## Per-dashboard breakdown`);
  lines.push('| dashboard | trino folder | rustrino folder | trino trino-ds queries | rustrino queries | REAL_MATCH | MISMATCH | RUSTRINO_EMPTY_TRINO_HASDATA | RUSTRINO_ERROR | other |');
  lines.push('|---|---|---|---|---|---|---|---|---|---|');
  for (const d of perDashboard.sort((a, b) => a.title.localeCompare(b.title))) {
    const c = d.counts;
    const known = ['REAL_MATCH', 'MISMATCH', 'RUSTRINO_EMPTY_TRINO_HASDATA', 'RUSTRINO_ERROR'];
    const other = Object.entries(c).filter(([k]) => !known.includes(k)).reduce((a, [, v]) => a + v, 0);
    const folderFlag = d.folder_mismatch ? ' ⚠' : '';
    lines.push(`| ${d.title} | ${d.trino_folder} | ${d.rustrino_folder}${folderFlag} | ${d.trino_relevant_queries} | ${d.rustrino_queries} | ${c.REAL_MATCH || 0} | ${c.MISMATCH || 0} | ${c.RUSTRINO_EMPTY_TRINO_HASDATA || 0} | ${c.RUSTRINO_ERROR || 0} | ${other} |`);
  }
  lines.push('');

  // worst offenders: MISMATCH + RUSTRINO_EMPTY_TRINO_HASDATA + RUSTRINO_ERROR, pick up to 20
  const offenders = [];
  for (const d of perDashboard) {
    for (const p of d.pairs) {
      if (['MISMATCH', 'RUSTRINO_EMPTY_TRINO_HASDATA', 'RUSTRINO_ERROR'].includes(p.cls)) {
        offenders.push({ dashboard: d.title, ...p });
      }
    }
  }
  lines.push(`## Worst offenders (${offenders.length} total, showing up to 20)`);
  for (const o of offenders.slice(0, 20)) {
    lines.push(`### ${o.dashboard} — ${o.key} — ${o.cls}`);
    lines.push('```sql');
    lines.push(`-- TRINO rawSql:\n${o.trino?.rawSql || o.trino?.query || '(none)'}`);
    lines.push(`-- RUSTRINO rawSql:\n${o.rustrino?.rawSql || o.rustrino?.query || '(none)'}`);
    lines.push('```');
    lines.push(`- trino: error=${JSON.stringify(o.trino?.error)} rowCount=${o.trino?.rowCount} sample=${JSON.stringify(sample(o.trino?.values))}`);
    lines.push(`- rustrino: error=${JSON.stringify(o.rustrino?.error)} rowCount=${o.rustrino?.rowCount} sample=${JSON.stringify(sample(o.rustrino?.values))}`);
    lines.push('');
  }

  fs.writeFileSync(path.join(REPORTS, 'data-value-parity.md'), lines.join('\n'));
  console.log(`\nDONE. Real-data parity: ${realMatch}/${grandTotal}. Reports in ${REPORTS}/data-value-parity.{md,json}`);
});
