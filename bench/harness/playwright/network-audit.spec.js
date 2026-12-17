// @ts-check
/**
 * Network Audit — open every dashboard in headless browser, intercept
 * /api/ds/query request+response pairs, output per-panel structured report:
 *
 * For each dashboard, for each panel target query:
 *   - rawSql (template, with ${vars})       — from request payload
 *   - executedQueryString (post-substitution) — from response frames meta
 *   - error                                   — from response result.error
 *   - rowCount                                — frames[0].data.values[0].length
 *   - httpStatus                              — response status
 *
 * Output: reports/network-audit.json (machine-readable, used by auto-fix
 * pipeline) + reports/network-audit.md (human-readable summary).
 *
 * Strategy:
 *   - request handler captures POST body (rawSql per query)
 *   - response handler captures status + body (error + executedQueryString)
 *   - correlate by request order
 */
const { test } = require('@playwright/test');
const fs = require('fs');
const path = require('path');

const GRAFANA = (process.env.RUSTRINO_GRAFANA || 'http://localhost:3000');
const TIME_RANGE = 'from=now-1h&to=now';
const PANEL_LOAD_WAIT = 12_000;

async function getDashboards() {
  const r = await fetch(`${GRAFANA}/api/search?type=dash-db&limit=500`, {
    headers: { Authorization: 'Basic ' + Buffer.from((process.env.GRAFANA_AUTH || '')).toString('base64') },
  });
  return r.json();
}

const audit = [];  // flat list of { dashboard_uid, title, folder, refId, rawSql, executedSql, error, rowCount, httpStatus }

test.afterAll(() => {
  const reportsDir = path.join(__dirname, '..', 'reports');
  fs.mkdirSync(reportsDir, { recursive: true });
  fs.writeFileSync(path.join(reportsDir, 'network-audit.json'),
    JSON.stringify(audit, null, 2));

  // Human summary
  const byDash = {};
  for (const e of audit) {
    const key = `${e.title} [${e.dashboard_uid}]`;
    (byDash[key] = byDash[key] || []).push(e);
  }
  const lines = [`# Network Audit — ${new Date().toISOString()}`, ``];
  const totals = { total: audit.length, errors: 0, ok: 0, no_data: 0 };
  for (const [dash, entries] of Object.entries(byDash)) {
    const errs = entries.filter(e => e.error || e.httpStatus >= 400);
    const ok = entries.filter(e => !e.error && (e.rowCount || 0) > 0);
    const no_data = entries.filter(e => !e.error && (e.rowCount || 0) === 0);
    totals.errors += errs.length;
    totals.ok += ok.length;
    totals.no_data += no_data.length;
    lines.push(`## ${dash}`);
    lines.push(`  total=${entries.length} ok=${ok.length} no_data=${no_data.length} errors=${errs.length}`);
    for (const e of errs) {
      const shortErr = (e.error || `HTTP ${e.httpStatus}`).slice(0, 200);
      lines.push(`  ❌ refId=${e.refId}: ${shortErr.replace(/\n/g, ' ')}`);
    }
    lines.push(``);
  }
  lines.unshift(`Totals: ok=${totals.ok}, no_data=${totals.no_data}, errors=${totals.errors}, queries=${totals.total}`);
  lines.unshift(``);
  fs.writeFileSync(path.join(reportsDir, 'network-audit.md'), lines.join('\n'));

  console.log(`\nAUDIT TOTAL ${audit.length} queries — errors=${totals.errors} ok=${totals.ok} no_data=${totals.no_data}`);
});

test('network audit — capture rawSql + executedSql + error per panel', async ({ page }) => {
  const dashboards = await getDashboards();
  console.log(`\n${dashboards.length} dashboards to audit.\n`);

  for (const dash of dashboards) {
    const { uid, title, url, folderTitle } = dash;
    const requests = new Map();  // request.url → { rawSqls: [{refId, rawSql}] }

    const reqHandler = (request) => {
      if (!request.url().includes('/api/ds/query')) return;
      try {
        const post = request.postDataJSON();
        if (!post?.queries) return;
        const rawSqls = post.queries.map(q => ({ refId: q.refId, rawSql: q.rawSql || q.rawSQL || '' }));
        requests.set(request, rawSqls);
      } catch {}
    };
    const respHandler = async (response) => {
      if (!response.url().includes('/api/ds/query')) return;
      const status = response.status();
      const req = response.request();
      const rawSqls = requests.get(req) || [];
      let body = null;
      let bodyText = null;
      try { bodyText = await response.text(); } catch {}
      if (bodyText) {
        try { body = JSON.parse(bodyText); } catch {}
      }

      // For non-200, Grafana often returns JSON with per-refId errors UNDER results,
      // OR a generic body.error / body.message. Mine all of those for richer detail.
      // results[refId].error is the most specific — capture it per refId when present.
      if (status >= 400) {
        // Try to extract per-refId error from body.results first.
        const perRefId = (body?.results && typeof body.results === 'object') ? body.results : null;
        if (perRefId) {
          for (const [refId, result] of Object.entries(perRefId)) {
            const rawSql = (rawSqls.find(r => r.refId === refId) || {}).rawSql || null;
            const executedSql = result?.frames?.[0]?.schema?.meta?.executedQueryString || null;
            audit.push({
              dashboard_uid: uid, title, folder: folderTitle || '',
              refId, rawSql, executedSql,
              error: result?.error || body?.error || body?.message || `HTTP ${status}`,
              rowCount: 0, httpStatus: status,
            });
          }
        } else {
          // Fall back: one entry per rawSql request — include best-effort error text.
          const fallbackErr = body?.error || body?.message
            || (bodyText && bodyText.length < 500 ? bodyText : null)
            || `HTTP ${status}`;
          for (const r of rawSqls) {
            audit.push({
              dashboard_uid: uid, title, folder: folderTitle || '',
              refId: r.refId, rawSql: r.rawSql, executedSql: null,
              error: fallbackErr,
              rowCount: 0, httpStatus: status,
            });
          }
        }
        return;
      }
      if (!body?.results) return;
      for (const [refId, result] of Object.entries(body.results)) {
        const meta = result?.frames?.[0]?.schema?.meta;
        const executedSql = meta?.executedQueryString || null;
        const values = result?.frames?.[0]?.data?.values;
        const rowCount = (values && values[0]) ? values[0].length : 0;
        const rawSql = (rawSqls.find(r => r.refId === refId) || {}).rawSql || null;
        audit.push({
          dashboard_uid: uid, title, folder: folderTitle || '',
          refId, rawSql, executedSql,
          error: result.error || null,
          rowCount, httpStatus: status,
        });
      }
    };

    page.on('request', reqHandler);
    page.on('response', respHandler);

    try {
      await page.goto(`${GRAFANA}${url}?${TIME_RANGE}`, { timeout: 30_000, waitUntil: 'domcontentloaded' });
    } catch {}
    await page.waitForTimeout(PANEL_LOAD_WAIT);
    page.off('request', reqHandler);
    page.off('response', respHandler);

    const errs = audit.filter(a => a.dashboard_uid === uid && (a.error || a.httpStatus >= 400)).length;
    console.log(`${errs > 0 ? '❌' : '✅'} ${title} — errors=${errs}`);
  }
});
