# Rustrino

A **federated SQL query engine** written in Rust, built on [Apache DataFusion](https://datafusion.apache.org/).
Exposes a **PostgreSQL wire protocol** interface (port 5433) and an HTTP API (port 8765),
so Grafana, `psql`, JDBC/ODBC clients, and any tool that speaks Postgres can query
Quickwit, PostgreSQL, Prometheus, and OpenAPI sources with a single SQL statement —
including cross-source JOINs.

Single-instance, monolithic k8s deployment — no coordinator/worker split.

**Status: pre-1.0 alpha**, under active development — see [SECURITY.md](SECURITY.md) for
the support policy. The 4 core connectors below are used daily in a production
Grafana-dashboard-migration deployment; the optional feature-gated connectors
(GraphQL/CoAP/MQTT/MySQL/ClickHouse/ODBC/MSSQL/DuckDB/Flight SQL) see lighter use.
Known DataFusion-level SQL gaps: `JSONB` operators (`::jsonb`, `->>`, `jsonb_array_elements`)
aren't implemented — `regexp_match` against the raw text column is a working escape hatch
for simple field extraction. Full dialect differences: [SQL_REFERENCE.md](./SQL_REFERENCE.md).

## Architecture

```
┌─────────────┐  pgwire :5433        ┌──────────────────────────────────┐
│  Grafana    │ ───────────────────▶ │                                  │
│  psql       │                      │       rustrino-server            │
│  jdbc/odbc  │                      │  ┌────────────────────────────┐  │
└─────────────┘                      │  │  DataFusion SessionContext │  │
                                     │  │   register_catalog("pg")   │  │
┌─────────────┐  HTTP :8765          │  │   register_udtf("qw_raw")  │  │
│  curl       │ ───────────────────▶ │  │   register_udtf("qw_agg")  │  │
│  app code   │  POST /query SQL     │  └────────────┬───────────────┘  │
└─────────────┘                      │               │                  │
                                     └───────────────┼──────────────────┘
                                                     │
                         ┌───────────────────────────┼──────────────────────────┐
                         ▼                           ▼                          ▼
                 ┌─────────────┐          ┌──────────────────┐        ┌─────────────────┐
                 │  Quickwit   │          │   PostgreSQL     │        │  Prometheus /   │
                 │  qw_raw/agg │          │  pg.<sch>.<tbl>  │        │  OpenAPI / GeoIP│
                 └─────────────┘          └──────────────────┘        └─────────────────┘
```

## Connectors

| Connector | SQL surface | Status |
|---|---|:---:|
| **Quickwit** | `qw_raw(index, query, max_hits, start_ts, end_ts, compat, cache, columns_hint)` TVF<br>`qw_agg(index, dsl, start_ts, end_ts, query, compat, strip_suffixes, cache)` TVF<br>In-process [moka](https://github.com/moka-rs/moka) LRU cache (TTL + capacity) | ✓ |
| **PostgreSQL** | `<catalog>.<schema>.<table>` 3-part path via native `CatalogProvider`<br>Connection pool: bb8 + tokio-postgres | ✓ |
| **Prometheus** | `prom_instant(query, time?)` TVF — `/api/v1/query`<br>`prom_query(query, start, end, step)` TVF — `/api/v1/query_range` | ✓ |
| **OpenAPI** | V1: `oa_get(path, query?)` TVF — HTTP GET → JSON flatten<br>V2: spec-driven `<catalog>.<resource>` table registration + eq/IN/range predicate pushdown (lazy fetch)<br>Auto-pagination: `link_header` / `cursor` / `page` (config-driven) + opt-in response TTL cache<br>Opt-in writes: `INSERT INTO`→POST, `UPDATE`→PUT, `DELETE`→DELETE (`writable` + `write_methods` allowlist + required auth + `RUSTRINO_ALLOW_WRITES`) | ✓ |
| **GeoIP UDFs** | `ip_to_country(ip)`, `ip_to_latitude(ip)`, `ip_to_longitude(ip)` — MaxMind MMDB, mmap | ✓ |

## Quick start

```bash
# 1. Bring up dependencies (Quickwit on :47280, Postgres on :15433)
docker run -d --name pg -p 15433:5432 \
  -e POSTGRES_PASSWORD=test -e POSTGRES_DB=smoke postgres:16-alpine

# 2. Configure connectors
cp conf/connectors/pg.json.example conf/connectors/pg.json
# edit host/port/db/sslmode to match your environment

# 3. (optional) GeoIP UDFs — provide your own MMDB files
mkdir -p geolocation
# copy GeoLite2-Country.mmdb and GeoLite2-City.mmdb into geolocation/

# 4. Run
RUSTRINO_PG_PASSWORD=test \
RUSTRINO_GEOIP_COUNTRY_DB=$PWD/geolocation/GeoLite2-Country.mmdb \
RUSTRINO_GEOIP_CITY_DB=$PWD/geolocation/GeoLite2-City.mmdb \
cargo run -p rustrino-server
```

**Endpoints:**
- HTTP `:8765` — `GET /healthz`, `/version`, `/info`, `/metrics`, `POST /query` (body = SQL → Arrow JSON)
- pgwire `:5433` — `psql -h localhost -p 5433 -U postgres -d rustrino`
  (user/password are arbitrary; auth is not enforced in V1)

### Docker Compose (5 minutes)

```bash
RUSTRINO_PG_PASSWORD=<pg-pwd> \
  docker compose -f docker/compose.yml up --build
```

- `http://localhost:8765/healthz` → Rustrino HTTP
- `psql -h localhost -p 5433` → pgwire
- `http://localhost:3000` → Grafana 11.3 (admin/admin), Rustrino datasource pre-provisioned

Connector addresses are in `docker/connectors/{pg,qw,prom}.json` — edit to match your host.

### Kubernetes — Helm chart

```bash
docker build -t rustrino:dev .
helm install rustrino ./helm/rustrino -n <namespace> [-f my-values.yaml]
kubectl -n <namespace> port-forward svc/rustrino 8765:8765 5433:5433
```

Override example (`my-values.yaml`):

```yaml
image:
  registry: <your-registry>
  tag: 0.0.1
secrets:
  pgPasswordRef:
    name: <your-secret>
    key:  <your-key>
connectors:
  pg.json: |
    { "kind": "postgres", "catalog": "pg", "options": { ... } }
  qw.json: |
    { "kind": "quickwit", "catalog": "qw", "options": { ... } }
```

### Grafana datasource (Postgres)

| Field | Value |
|---|---|
| Host | `rustrino:5433` (in-cluster) or `localhost:5433` (port-forward) |
| Database | `rustrino` |
| User | anything |
| Password | anything |
| TLS/SSL Mode | `disable` |
| PostgreSQL version | 15 |

Test query: `SELECT 1::BIGINT`

## HTTP API reference

### `POST /query`

Body: raw SQL string (`Content-Type: text/plain` or `application/x-www-form-urlencoded`).

Response: Arrow JSON array (`[{col: val, ...}, ...]`).

| Status | Meaning |
|---|---|
| 200 | Success — Arrow JSON body |
| 400 | Plan error (parse / semantic / schema, e.g. a table that does not exist) — client side |
| 403 | Rejected by the read-only SQL guard (DDL / `COPY` / engine `SET` / DML; see [SQL_REFERENCE.md](SQL_REFERENCE.md#read-only-by-default)) — client side |
| 500 | Execution error (connector down, runtime fault, a value that does not fit its column) before the first row — server side, the message is in the body |
| 504 | Query timeout or cancel before the first row (`RUSTRINO_QUERY_TIMEOUT_SECS` set and budget exceeded). The status line is only committed with the first non-empty batch, so an aggregate that has produced nothing yet (`count(*)`, `GROUP BY`) is still a 504 with the reason. After the first batch the chunked body is **aborted** instead on a timeout, cancel or error (the client sees a transfer error, never a well-formed but truncated array) |

Every response includes an `X-Request-Id` header. If the client sends `X-Request-Id`,
the same value is propagated to logs and the response; otherwise `r-<unix_ms>-<seq>`
is generated. Appears as `request_id=...` in server logs for slow-query debugging.

### `GET /info`

Returns JSON: `{version, query_timeout_secs, connectors[{catalog, kind}], catalogs, tvfs, udfs}`.
Useful for "what's registered?" debugging in k8s deployments.

### `GET /metrics`

Prometheus text format, suitable for a k8s ServiceMonitor scrape target.

| Metric | Type | Description |
|---|---|---|
| `rustrino_query_total` | counter | HTTP `/query` requests completed |
| `rustrino_query_fail_total` | counter | 5xx + 504 server-side failures |
| `rustrino_query_duration_ms_sum` | counter | Sum of `/query` durations (ms) |
| `rustrino_query_in_flight` | gauge | Currently in-flight `/query` requests |
| `rustrino_planned_total` | counter | Queries past DataFusion optimizer (HTTP + pgwire) |
| `rustrino_sql_guard_rejected_total` | counter | Statements rejected by the read-only SQL guard (HTTP 403 + pgwire 42501) |
| `rustrino_qw_cache_hits` | counter | Quickwit search cache hits |
| `rustrino_qw_cache_misses` | counter | Quickwit search cache misses (HTTP fetches) |
| `rustrino_proc_rss_bytes` | gauge | Resident set size (`/proc/self/status VmRSS`) |
| `rustrino_proc_virtual_bytes` | gauge | Virtual memory size (`/proc/self/status VmSize`) |
| `rustrino_connectors` | gauge | Registered connector count |
| `rustrino_connector_query_total{connector="..."}` | counter | Queries per connector (optimizer-level) |

### Admin endpoints and the security model

Rustrino has **no authentication** on either listener: HTTP accepts every request, and pgwire accepts any user and
password and speaks plaintext (`sslmode=disable`). What an anonymous client can reach is therefore the whole API:

| Endpoint | What it exposes or does |
|---|---|
| `POST /query`, pgwire | Reads every registered source. DDL, `COPY`, engine `SET` and DML are rejected by default ([Read-only by default](SQL_REFERENCE.md#read-only-by-default)). |
| `POST /api/explain` | Logical and physical plan as JSON; guarded exactly like `/query`. |
| `GET /api/queries` | Running queries and the last 50 finished ones: ids, timings and the first 200 characters of each statement (literal values from dashboards included). |
| `DELETE /api/queries/{id}` | Cancels a running query by id; the ids come from the listing above. |
| `GET /api/mem` (`?purge=1`) | Process and allocator memory breakdown; `purge=1` asks jemalloc to return memory. |
| `GET /info`, `/version`, `/metrics`, `/healthz` | Catalogs, tables and connector kinds (and the error text of connectors that failed to register), version, counters, liveness. |
| `GET /ui` | The built-in query console. |

Keep the service on the cluster network. The Helm chart defaults to `service.type: NodePort`, which publishes both ports
on every node; use `ClusterIP`, or restrict the two ports at the network (an ingress `NetworkPolicy` that admits only
Grafana and Prometheus). The chart does not ship such a policy.

## Environment variables

| Variable | Default | Description |
|---|---|---|
| `RUSTRINO_HTTP_ADDR` | `0.0.0.0:8765` | HTTP listener bind address |
| `RUSTRINO_PG_ADDR` | `0.0.0.0:5433` | pgwire listener bind address |
| `RUSTRINO_CONN_DIR` | `conf/connectors` | Connector JSON config directory |
| `RUSTRINO_QUERY_TIMEOUT_SECS` | _(unset)_ | One absolute per-query budget in seconds — planning, stream setup and the streaming body share it — on HTTP (504, or an aborted body after the first byte) and pgwire (SQLSTATE `57014`, also mid-stream); `0`/unset = disabled |
| `RUSTRINO_ALLOW_WRITE_SQL` | _(unset)_ | Opt out of the read-only SQL guard on HTTP **and** pgwire: unauthenticated clients may then run DDL, `COPY ... TO '<file>'`, process-global `SET datafusion.*` and DML on the shared engine. See [SQL_REFERENCE.md](SQL_REFERENCE.md#read-only-by-default) |
| `RUSTRINO_ALLOW_DML` | _(unset)_ | Re-enables only `INSERT`/`UPDATE`/`DELETE` (needed for the OpenAPI connector's opt-in writes together with `RUSTRINO_ALLOW_WRITES`); DDL, `COPY` and engine `SET` stay rejected |
| `RUSTRINO_CACHE_CAPACITY` | `1024` | Quickwit cache max entries (moka) |
| `RUSTRINO_CACHE_BACKEND` | `moka` | Cache backend: `moka` (in-process, zero-dep) or `redis` (restart-persistent, multi-pod) |
| `RUSTRINO_REDIS_URL` | `redis://127.0.0.1:6379` | Redis URL (when `RUSTRINO_CACHE_BACKEND=redis`) |
| `RUSTRINO_REDIS_POOL_SIZE` | `10` | Redis connection pool size — tune to match concurrent dashboard panel count |
| `RUSTRINO_REDIS_MIN_IDLE` | `0` | Pre-warm N idle connections on startup (0 = lazy connect) |
| `RUST_LOG` | `info,rustrino=debug` | tracing-subscriber filter |
| `RUSTRINO_GEOIP_COUNTRY_DB` | _(unset)_ | GeoIP MMDB Country file path; UDFs are skipped with a warning if unset |
| `RUSTRINO_GEOIP_CITY_DB` | _(unset)_ | GeoIP MMDB City file path |
| `RUSTRINO_GEOIP_USE_MMAP` | _(unset)_ | If truthy, MMDB is opened with mmap (recommended for large City DB) |

## Cache architecture (Quickwit)

Quickwit queries follow a two-phase flow: **schema discovery** (small HTTP call to
`/api/v1/indexes/<index>`) then **search** (potentially large response). Both phases
can be cached independently.

| Layer | Backend | Scope | Restart-safe |
|---|---|---|:---:|
| Schema | Always in-process moka | metadata only, ≤64 entries | ✗ |
| Search results | **moka** (default) | all queries, configurable capacity | ✗ |
| Search results | **redis** (opt-in) | all queries, TTL-keyed | ✓ |

Cache is **optional** — set `cache_ttl_secs=0` in the connector JSON to disable it entirely.
When disabled, every query hits Quickwit directly with no overhead.

### Moka (default — `RUSTRINO_CACHE_BACKEND=moka`)

In-process LRU cache. Sub-microsecond hit latency. Cache is lost on restart.
Ideal for single-pod deployments or environments where warm-up latency is acceptable.

```
rustrino RSS (idle): ~35 MB (process) + heap for cached results
```

### Redis (`RUSTRINO_CACHE_BACKEND=redis`)

Search results are serialized as JSON and stored in Redis with TTL.
The process itself stays ~35 MB RSS — cache memory lives in Redis.

```
rustrino RSS (idle): ~35 MB  ← constant regardless of cache size
Redis RSS:           ~50 MB  ← scales with cached query count
Total:               ~85 MB  vs Trino coordinator baseline ~1–16 GB
```

Benefits:
- **Restart-persistent**: cache survives pod restarts; first query after redeploy is fast
- **Multi-pod**: multiple rustrino instances share one cache (horizontal scaling)
- **Predictable RSS**: rustrino memory footprint stays flat

Redis connection pool managed by [deadpool-redis](https://github.com/bikeshedder/deadpool).
`RUSTRINO_REDIS_POOL_SIZE` controls the number of parallel TCP connections (default 10).
Set it to roughly the number of concurrent dashboard panels expected.
`RUSTRINO_REDIS_MIN_IDLE` pre-warms N connections on startup to avoid first-request latency spikes.

```bash
# Example — Redis on localhost
RUSTRINO_CACHE_BACKEND=redis \
RUSTRINO_REDIS_URL=redis://127.0.0.1:6379 \
RUSTRINO_REDIS_POOL_SIZE=32 \
RUSTRINO_REDIS_MIN_IDLE=4 \
cargo run -p rustrino-server
```

**Docker Compose** (with built-in Redis):

```bash
docker compose -f docker/compose.yml --profile redis up
```

**Helm** (external Redis):

```yaml
# values-redis.yaml
cache:
  backend: redis
  redis:
    url: redis://my-redis:6379
    poolSize: 32
    minIdle: 4
```

```bash
helm upgrade rustrino ./helm/rustrino -n mynamespace \
  -f values-redis.yaml --reuse-values
```

Connector JSON — TTL and capacity:
```json
{
  "kind": "quickwit",
  "catalog": "qw",
  "options": {
    "url": "http://quickwit:7280",
    "cache_ttl_secs": 60,
    "cache_capacity": 1024
  }
}
```

Set `cache_ttl_secs: 0` to disable caching entirely for this connector instance.

Connector failures at startup: a connector whose `register` fails (database or Quickwit unreachable while the pod starts) is skipped and retried every `RUSTRINO_CONNECTOR_RETRY_SECS` seconds (default `60`, `0` = off) until it registers. `/healthz` stays `200` (text `ok (degraded: ...)`, details in `/info` under `failed_connectors`) unless a connector configured `"critical": true` failed, so a dependency that is down does not put the pod into a restart loop. The Helm chart adds a `startupProbe` (`probes.startup`).

Catalog self-healing: the `qw.default.<index>` tables are built when the pod starts. If Quickwit (or DNS) is down at that moment, the build is retried every `catalog_retry_secs` (default `60`, `0` = off) until every listed index is registered, so no restart is needed; `qw_raw`/`qw_agg` work either way. A complete catalog is not rebuilt on those ticks. Optional `schema_refresh_secs` additionally rebuilds a complete catalog that often, so new indexes appear without a restart. A rebuild that loses tables to failed index describes keeps the previous, larger catalog (WARN `keeping the previous N-table catalog`).

## Cross-source JOIN examples

```sql
-- Quickwit + PostgreSQL: JOIN network flows with user records
SELECT u.name,
       count(*)               AS conns,
       count(DISTINCT q.proto) AS protos
FROM pg.app.users u
JOIN qw_raw('conntrack_nat', '*', 5000, 1774990800, 1777582800, 'true', false, '') q
  ON q.orig_src = u.last_ip
GROUP BY u.name
ORDER BY conns DESC;
```

```sql
-- 5-source federated query: pg + qw + prom + GeoIP UDFs
WITH user_geo AS (
  SELECT name, last_ip,
         ip_to_country(last_ip)                          AS country,
         round(ip_to_latitude(last_ip)::numeric, 2)      AS lat
  FROM pg.app.users
), conn_count AS (
  SELECT u.name, count(q.orig_src) AS qw_hits
  FROM pg.app.users u
  LEFT JOIN qw_raw('conntrack_nat', '*', 5000, 1774990800, 1777582800, 'true', false, '') q
    ON q.orig_src = u.last_ip
  GROUP BY u.name
), prom_health AS (
  SELECT max(value) AS prom_up FROM prom_instant('up')
)
SELECT g.name, g.country, g.lat, c.qw_hits, p.prom_up
FROM user_geo g
LEFT JOIN conn_count c ON c.name = g.name
CROSS JOIN prom_health p
ORDER BY g.name;
```

Both queries work identically over HTTP `/query` and pgwire `:5433` —
they share a single `SessionContext`.

## SQL reference

Full TVF/UDF signatures, argument docs, type mappings, and worked examples:
**[SQL_REFERENCE.md](./SQL_REFERENCE.md)**

### What SQL dialect does Rustrino speak?

Rustrino uses **Apache DataFusion SQL** (v53) — ANSI SQL parsed by
[sqlparser-rs](https://github.com/sqlparser-rs/sqlparser-rs) in PostgreSQL mode,
transported over the PostgreSQL wire protocol.

**What this means in practice:**

| Question | Answer |
|---|---|
| Can I use `psql`? | Yes — `psql -h host -p 5433 -U rustrino` works as-is |
| Is it PostgreSQL SQL? | Syntax yes (`::`cast, `"quoted"` idents, `$1` params); built-in functions mostly no |
| Is it Trino/Presto SQL? | No — different TVF calling convention, different function names |
| ANSI JOIN/CTE/window? | Yes — `WITH`, `JOIN`, `GROUP BY`, `HAVING`, `WINDOW`, `UNION ALL` all work |
| `LIKE` / `NOT LIKE`? | Yes — pushed down to Postgres connector natively (R10b) |

**Key differences from PostgreSQL** (things that look like PG but don't work):

| Postgres / Trino | DataFusion equivalent |
|---|---|
| `IF(cond, a, b)` | `CASE WHEN cond THEN a ELSE b END` |
| `max_by(val, ord)` | `first_value(val ORDER BY ord DESC)` |
| `listagg(col, ',') WITHIN GROUP` | `string_agg(col, ',')` |
| `date_diff('s', a, b)` | `EXTRACT(EPOCH FROM b) - EXTRACT(EPOCH FROM a)` |
| `from_unixtime(ts)` | `to_timestamp(ts)` |
| `to_char(ts, 'HH24:MI')` | `date_format(ts, '%H:%M')` |
| `col ~ 'pattern'` regex | `regexp_match(col, 'pattern') IS NOT NULL` |
| `ARRAY_AGG(...)[1]` | `list_element(array_agg(...), 1)` |
| `(WITH x AS ... SELECT)` subquery | Flatten to top-level CTEs (DataFusion requires `WITH` at statement start) |

Full reference: <https://datafusion.apache.org/user-guide/sql/index.html>

## Workspace structure (7 crates)

| Crate | Responsibility |
|---|---|
| `rustrino-core` | `Connector` / `ConnectorBuilder` trait, `ConnectorRegistry`, JSON config loader |
| `rustrino-server` | Binary: DataFusion `SessionContext`, axum HTTP, datafusion-postgres pgwire |
| `rustrino-connector-quickwit` | `QuickwitClient` (moka cache), `qw_raw` + `qw_agg` TVF, `AggsDslCompiler` |
| `rustrino-connector-postgres` | datafusion-table-providers adapter; `register_catalog` 3-part path |
| `rustrino-connector-prometheus` | `prom_instant` + `prom_query` TVF |
| `rustrino-connector-openapi` | `oa_get` TVF V1 + spec-driven V2 (lazy, eq/range pushdown, JWT/OAuth2/SigV4, pagination, writes, Swagger 2.0/YAML) |
| `rustrino-connector-graphql` | `gql_query` TVF + config-driven TableProvider (WHERE→arg Exact, IN, range, projection, Relay pagination, nested `path=`, `__schema` introspection with `nested_depth`) |
| `rustrino-connector-coap` | `coap_get` TVF + GET TableProvider + CoAP-Observe RFC 7641 (UDP, CBOR/JSON, block-wise, `observe_tables` config) |
| `rustrino-connector-mqtt` | MQTT 3.1.1 + 5.0 snapshot TableProvider (`HybridBuffer` max_rows+TTL, topic wildcard +/#, JSON/CBOR/UTF-8) |
| `rustrino-connector-mysql` | MySQL catalog (`--features mysql`), TLS-free |
| `rustrino-connector-clickhouse` | ClickHouse HTTP native protocol (`--features clickhouse`) |
| `rustrino-connector-odbc` | Generic ODBC (MS SQL, Hive, Oracle, Teradata; `--features odbc`) |
| `rustrino-connector-mssql` | MS SQL Server native TDS via tiberius (`--features mssql`) |
| `rustrino-connector-duckdb` | DuckDB file catalog (`--features duckdb`) |
| `rustrino-connector-flight` | Arrow Flight SQL server+client (`--features flight`, `arrow-flight = "58"`) |
| `rustrino-core` | `Connector`/`ConnectorBuilder` trait, registry, JSON→Arrow flatten, `HybridBuffer` streaming |
| `rustrino-udf-geoip` | `ip_to_country/lat/lon` `ScalarUDF` (mmap MMDB) |

Optional features (not in `default`): `graphql`, `coap`, `mqtt`, `mysql`, `clickhouse`,
`odbc`, `mssql`, `duckdb`, `flight`; `full` = all. Build with
`cargo build --features graphql,coap,mqtt,flight` to include IoT + Flight connectors.

Key dependencies: DataFusion 53.1.0, axum 0.8, datafusion-postgres 0.16, reqwest 0.12,
rumqttc 0.25, coap 0.26, ciborium 0.2, tikv-jemallocator 0.6 (global allocator).

## Vendor patch

`vendor/datafusion-table-providers/` — patched v0.11.0 copy.
`core/src/util/ns_lookup.rs` `verify_*` functions are no-ops: hickory-resolver
init fails in air-gapped environments; real connectivity is tested via
TCP+TLS+SQL handshake in `postgrespool::test_connection`.
Details: [`vendor/datafusion-table-providers/RUSTRINO_PATCH.md`](vendor/datafusion-table-providers/RUSTRINO_PATCH.md).

## Related projects

| Project | pgwire | Federation | Custom connector | License |
|---|:---:|:---:|:---:|---|
| **Rustrino** | ✓ | ✓ (Quickwit, PG, Prometheus, OpenAPI, GraphQL, CoAP, MQTT, MySQL, ClickHouse, ODBC, MSSQL, DuckDB, Flight SQL — 13 connectors) | First-class trait | Apache-2.0 |
| **Spice.ai OSS** | ✗ | ✓ (30+) | Fork | Apache-2.0 |
| **Roapi** | ✓ | partial (S3/PG/MySQL/files) | Fork | Apache-2.0 |
| **GreptimeDB** | ✓ | ✗ (time-series single store) | — | Apache-2.0 |
| **DuckDB** | ✗ | ✓ (extensions) | Extension | MIT |

## Development

```bash
cargo build              # full workspace
cargo test --workspace   # unit + integration (testcontainers for Postgres)
cargo clippy --workspace -- -D warnings
cargo fmt --all -- --check
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for full development guide including
smoke test setup, vendor patch refresh, and adding new connectors.

## Community

- Contributing: [CONTRIBUTING.md](CONTRIBUTING.md)
- Code of conduct: [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)
- Security policy: [SECURITY.md](SECURITY.md)

## Measurements

[`bench/`](bench/README.md) holds the raw measurements, load generator, crawl and parity harnesses and the synthetic
reproduction stack behind the paper; the same files are archived on Zenodo.

## Citation

If you use Rustrino in your work, please cite it — see [CITATION.cff](CITATION.cff)
(also usable via GitHub's "Cite this repository" button). Archived releases and the
accompanying measurement datasets are on Zenodo:
[10.5281/zenodo.20603786](https://doi.org/10.5281/zenodo.20603786).

## License

Apache-2.0 — see [LICENSE](LICENSE).
