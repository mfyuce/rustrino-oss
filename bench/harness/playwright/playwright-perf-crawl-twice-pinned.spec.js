// @ts-check
/**
 * perf-crawl-twice-pinned — positive-case companion to perf-crawl-twice.
 *
 * Identical to perf-crawl-twice.spec.js except the Grafana time range is
 * pinned to an absolute millisecond window computed once at script start
 * (from=ABS_MS&to=ABS_MS). Pass 1 and pass 2 therefore issue byte-identical
 * datasource queries, so a TTL-valid result cache should produce a non-zero
 * rustrino_qw_cache_hits delta and a measurable per-dashboard pass-2 speedup.
 *
 * Pair with perf-crawl-twice.spec.js (free-running now-1h/now) for the
 * negative/positive contrast reported in Section V.E.
 */
const { test } = require('@playwright/test');
const fs = require('fs');
const path = require('path');

const GRAFANA = process.env.GRAFANA_BASE || (process.env.RUSTRINO_GRAFANA || 'http://localhost:3000');
const AUTH    = process.env.GRAFANA_AUTH || (process.env.GRAFANA_AUTH || '');
const OUT     = process.env.PERF_OUT     || '/tmp/perf-crawl-twice-pinned.csv';
const LABEL   = process.env.PERF_LABEL   || 'twice-pinned';
const WIN_SEC = parseInt(process.env.PERF_WINDOW_SEC || '3600', 10);
const TO_MS   = Date.now();
const FROM_MS = TO_MS - WIN_SEC * 1000;
const TIME_RANGE = `from=${FROM_MS}&to=${TO_MS}&refresh=`;
const PANEL_LOAD_WAIT_MS = 2_000;
const NAV_TIMEOUT_MS     = 45_000;
const BETWEEN_PASS_WAIT_MS = 500;

async function getDashboards() {
  const r = await fetch(`${GRAFANA}/api/search?type=dash-db&limit=500`, {
    headers: { Authorization: 'Basic ' + Buffer.from(AUTH).toString('base64') },
  });
  return r.json();
}

const rows = [];

test.afterAll(() => {
  const header = 'ts_start_ms,ts_end_ms,duration_ms,uid,title,folder,panel_queries,query_errors,pass,label\n';
  const body = rows.map(r => [
    r.ts_start_ms, r.ts_end_ms, r.duration_ms, r.uid,
    JSON.stringify(r.title), JSON.stringify(r.folder || ''),
    r.panel_queries, r.query_errors, r.pass, LABEL
  ].join(',')).join('\n');
  fs.mkdirSync(path.dirname(OUT), { recursive: true });
  fs.writeFileSync(OUT, header + body + '\n');
  console.log(`\nperf-crawl-twice-pinned: wrote ${rows.length} rows to ${OUT}`);
});

test('perf-crawl-twice-pinned: each dashboard rendered twice with a fixed absolute window', async ({ page, context }) => {
  test.setTimeout(60 * 60_000);

  const [user, pass] = AUTH.split(':');
  try {
    const r = await context.request.post(`${GRAFANA}/login`,
      { data: { user, password: pass },
        headers: { 'Content-Type': 'application/json' },
        timeout: 15_000 });
    console.log(`login @ ${GRAFANA}: ${r.status()}`);
  } catch (e) { console.warn(`login failed: ${e}`); }

  const dashboards = await getDashboards();
  console.log(`\nperf-crawl-twice-pinned @ ${GRAFANA} (label=${LABEL}, window=${WIN_SEC}s, from=${FROM_MS}, to=${TO_MS}): ${dashboards.length} dashboards x 2 passes.\n`);

  for (const dash of dashboards) {
    const { uid, title, url, folderTitle } = dash;
    for (let p = 1; p <= 2; p++) {
      let queryCount = 0;
      let queryErrors = 0;
      const reqHandler = (request) => {
        if (request.url().includes('/api/ds/query')) queryCount += 1;
      };
      const respHandler = async (response) => {
        if (!response.url().includes('/api/ds/query')) return;
        if (response.status() >= 400) { queryErrors += 1; return; }
        try {
          const j = await response.json();
          if (j && j.results) {
            for (const v of Object.values(j.results)) {
              if (v.error || v.status >= 400) queryErrors += 1;
            }
          }
        } catch { /* not JSON */ }
      };
      page.on('request',  reqHandler);
      page.on('response', respHandler);

      const dashUrl = `${GRAFANA}${url}?${TIME_RANGE}&kiosk&_p=${p}`;
      const t0 = Date.now();
      try {
        await page.goto(dashUrl, { waitUntil: 'networkidle', timeout: NAV_TIMEOUT_MS });
      } catch {
        try { await page.goto(dashUrl, { waitUntil: 'domcontentloaded', timeout: 15_000 }); }
        catch {}
      }
      await page.waitForTimeout(PANEL_LOAD_WAIT_MS);
      const t1 = Date.now();

      page.off('request', reqHandler);
      page.off('response', respHandler);

      rows.push({
        ts_start_ms: t0, ts_end_ms: t1, duration_ms: t1 - t0,
        uid, title, folder: folderTitle || '',
        panel_queries: queryCount, query_errors: queryErrors, pass: p,
      });
      console.log(`  ${(`[${p}] `+title).padEnd(40).slice(0,40)}  ${t1-t0}ms  q=${queryCount}  err=${queryErrors}`);
      if (p === 1) await page.waitForTimeout(BETWEEN_PASS_WAIT_MS);
    }
  }
});
