// @ts-check
/**
 * perf-crawl — open every dashboard on a Grafana, time the render, write CSV.
 * Used for the under-load benchmark in the Rustrino paper (Section V.D).
 *
 * Env vars:
 *   GRAFANA_BASE  full URL, e.g. http://grafana-host:32222  (Trino-side trino-grafana)
 *                                http://grafana-host:32372  (Rustrino-side rustrino-grafana)
 *   GRAFANA_AUTH  basic-auth user:pass  (default "<user>:<pass>")
 *   PERF_OUT      output CSV path
 *   PERF_LABEL    label written into each row
 *
 * Output CSV columns:
 *   ts_start_ms,ts_end_ms,duration_ms,uid,title,folder,panel_queries,query_errors,empty_panels,label
 *
 * empty_panels counts panel queries whose HTTP status was 200 but whose
 * response body carried no data rows (zero frames OR all frames have
 * zero-length value arrays). For a Grafana dashboard that is expected
 * to render real data, an "empty" panel is operationally a failure
 * even when the wire-level result was a success.
 *
 * The "ts_start_ms" / "ts_end_ms" columns let us overlay this CSV onto the
 * time-series produced by perf-monitor.sh.
 */
const { test } = require('@playwright/test');
const fs = require('fs');
const path = require('path');

const GRAFANA = process.env.GRAFANA_BASE || (process.env.RUSTRINO_GRAFANA || 'http://localhost:3000');
const AUTH    = process.env.GRAFANA_AUTH || (process.env.GRAFANA_AUTH || '');
const OUT     = process.env.PERF_OUT     || '/tmp/perf-crawl.csv';
const LABEL   = process.env.PERF_LABEL   || 'unknown';
// When set, every empty-panel and every errored panel is appended to this
// JSONL file with the dashboard uid/title + the offending SQL (pulled from
// the original /api/ds/query POST body) + the reason. Lets the operator
// triage which panels need attention without re-crawling.
const DUMP    = process.env.PERF_DUMP    || '';
// refresh= explicitly disables Grafana's auto-refresh polling; without
// this, networkidle never settles because the dashboard keeps polling.
const TIME_RANGE = 'from=now-1h&to=now&refresh=';
const PANEL_LOAD_WAIT_MS = 2_000;
const NAV_TIMEOUT_MS     = 45_000;

async function getDashboards() {
  const r = await fetch(`${GRAFANA}/api/search?type=dash-db&limit=500`, {
    headers: { Authorization: 'Basic ' + Buffer.from(AUTH).toString('base64') },
  });
  return r.json();
}

const rows = [];

// JSONL dump handle: opened lazily on first append, flushed on test end.
let dumpFh = null;
function dumpAppend(rec) {
  if (!DUMP) return;
  if (!dumpFh) {
    fs.mkdirSync(path.dirname(DUMP), { recursive: true });
    dumpFh = fs.openSync(DUMP, 'w');
  }
  fs.writeSync(dumpFh, JSON.stringify({ label: LABEL, ts_ms: Date.now(), ...rec }) + '\n');
}

test.afterAll(() => {
  if (dumpFh) { try { fs.closeSync(dumpFh); } catch {} }
  const header = 'ts_start_ms,ts_end_ms,duration_ms,uid,title,folder,panel_queries,query_errors,empty_panels,label\n';
  const body = rows.map(r => [
    r.ts_start_ms, r.ts_end_ms, r.duration_ms, r.uid,
    JSON.stringify(r.title), JSON.stringify(r.folder || ''),
    r.panel_queries, r.query_errors, r.empty_panels, LABEL
  ].join(',')).join('\n');
  fs.mkdirSync(path.dirname(OUT), { recursive: true });
  fs.writeFileSync(OUT, header + body + '\n');
  const totals = rows.reduce((a, r) => ({
    q: a.q + r.panel_queries, e: a.e + r.query_errors, m: a.m + r.empty_panels,
  }), { q: 0, e: 0, m: 0 });
  console.log(`\nperf-crawl: wrote ${rows.length} dashboards to ${OUT}` +
              ` (panel_queries=${totals.q}, query_errors=${totals.e}, empty_panels=${totals.m})`);
});

test('perf-crawl: open every dashboard, record render time', async ({ page, browser, context }) => {
  test.setTimeout(60 * 60_000); // up to 1h total

  // Some Grafana deployments disable anonymous access; log in to seed the
  // session cookie before navigating. Idempotent on Grafanas that already
  // allow anon (the /login POST still succeeds).
  const [user, pass] = AUTH.split(':');
  try {
    const loginResp = await context.request.post(`${GRAFANA}/login`, {
      data: { user, password: pass },
      headers: { 'Content-Type': 'application/json' },
      timeout: 15_000,
    });
    console.log(`login @ ${GRAFANA}: ${loginResp.status()}`);
  } catch (e) {
    console.warn(`login failed (continuing with anon): ${e}`);
  }

  const dashboards = await getDashboards();
  console.log(`\nperf-crawl @ ${GRAFANA} (label=${LABEL}): ${dashboards.length} dashboards.\n`);

  for (const dash of dashboards) {
    const { uid, title, url, folderTitle } = dash;
    let queryCount = 0;
    let queryErrors = 0;
    let emptyPanels = 0;

    // Request → posted SQL targets map. Cleared at the end of each dashboard
    // so it never grows beyond the panels of one dashboard.
    const sqlByRequest = new WeakMap();
    const dashUrl = `${GRAFANA}${url}`;

    const reqHandler = (request) => {
      if (!request.url().includes('/api/ds/query')) return;
      queryCount += 1;
      if (!DUMP) return;
      try {
        const body = JSON.parse(request.postData() || '{}');
        const map = {};
        for (const t of body.queries || []) {
          const sql = t.rawSql || t.expr || t.query || '';
          map[t.refId || '?'] = { sql, datasource: t.datasource || null };
        }
        // panelId may live on the request URL (query string), in the request
        // body, or on individual targets — capture whatever is present.
        let panelId = null;
        try {
          const u = new URL(request.url());
          panelId = u.searchParams.get('panelId');
        } catch {}
        if (!panelId) panelId = body.panelId || (body.queries && body.queries[0] && body.queries[0].panelId) || null;
        sqlByRequest.set(request, { map, panelId, reqUrl: request.url() });
      } catch { /* ignore */ }
    };
    const respHandler = async (response) => {
      if (!response.url().includes('/api/ds/query')) return;
      const req = response.request();
      const reqMeta = sqlByRequest.get(req) || { map: {}, panelId: null, reqUrl: req.url() };
      const sqlMap = reqMeta.map;
      // Deep-link to the specific panel (best effort: viewPanel works for
      // Grafana 8+; if panelId is null, just opens the dashboard).
      const panelHref = reqMeta.panelId
        ? `${dashUrl}?viewPanel=${reqMeta.panelId}&${TIME_RANGE}`
        : `${dashUrl}?${TIME_RANGE}`;
      const base = {
        dash_uid: uid, dash_title: title, dash_url: dashUrl,
        panel_id: reqMeta.panelId, panel_url: panelHref,
        request_url: reqMeta.reqUrl,
      };
      if (response.status() >= 400) {
        queryErrors += 1;
        dumpAppend({ ...base, kind: 'http_error',
                     status: response.status(), targets: sqlMap });
        return;
      }
      try {
        const j = await response.json();
        if (!j || !j.results) return;
        for (const [refId, v] of Object.entries(j.results)) {
          const sqlEntry = sqlMap[refId] || { sql: '', datasource: null };
          if (v.error || v.status >= 400) {
            queryErrors += 1;
            dumpAppend({ ...base, kind: 'query_error',
                         refId, status: v.status || null, error: v.error || null,
                         sql: sqlEntry.sql, datasource: sqlEntry.datasource });
            continue;
          }
          const frames = v.frames || [];
          if (frames.length === 0) {
            emptyPanels += 1;
            dumpAppend({ ...base, kind: 'empty_no_frames',
                         refId, sql: sqlEntry.sql, datasource: sqlEntry.datasource });
            continue;
          }
          let totalRows = 0;
          for (const f of frames) {
            const cols = (f.data && f.data.values) || [];
            if (cols.length === 0) continue;
            totalRows += (cols[0] && cols[0].length) || 0;
          }
          if (totalRows === 0) {
            emptyPanels += 1;
            dumpAppend({ ...base, kind: 'empty_zero_rows',
                         refId, n_frames: frames.length,
                         sql: sqlEntry.sql, datasource: sqlEntry.datasource });
          }
        }
      } catch { /* not JSON */ }
    };
    page.on('request',  reqHandler);
    page.on('response', respHandler);

    const navUrl = `${dashUrl}?${TIME_RANGE}&kiosk`;
    const t0 = Date.now();
    try {
      // With refresh= disabled, networkidle is a meaningful render-complete
      // signal: it fires once all panel /api/ds/query requests have settled.
      await page.goto(navUrl, { waitUntil: 'networkidle', timeout: NAV_TIMEOUT_MS });
    } catch {
      // dashboard never settled within budget; fall back to domcontentloaded.
      try { await page.goto(navUrl, { waitUntil: 'domcontentloaded', timeout: 15_000 }); }
      catch {}
    }
    // brief settle window for any post-networkidle paint
    await page.waitForTimeout(PANEL_LOAD_WAIT_MS);
    const t1 = Date.now();

    page.off('request', reqHandler);
    page.off('response', respHandler);

    rows.push({
      ts_start_ms: t0, ts_end_ms: t1, duration_ms: t1 - t0,
      uid, title, folder: folderTitle || '',
      panel_queries: queryCount, query_errors: queryErrors, empty_panels: emptyPanels,
    });
    console.log(`  ${title.padEnd(40).slice(0,40)}  ${t1-t0}ms  q=${queryCount}  err=${queryErrors}  empty=${emptyPanels}`);
  }
});
