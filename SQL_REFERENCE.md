# Rustrino SQL Reference

Federated SQL surface exposed by `rustrino-server` over pgwire (`:5433`)
and HTTP (`POST :8765/query`). All queries share one `SessionContext` —
plan + execute path is identical across both transports.

**Quick links**:
[Dialect](#sql-dialect) · [TVFs](#tvfs) · [Scalar UDFs](#scalar-udfs) · [Catalog tables](#catalog-tables) ·
[Type mapping](#type-mapping) · [Examples](#examples) · [Read-only](#read-only-by-default) · [Limits](#limits)

> Bu doküman canlı ile senkron tutulur. Yeni TVF/UDF eklendiğinde
> CHANGELOG.md ile birlikte güncellenmesi beklenir.

---

## SQL Dialect

**Rustrino, Apache DataFusion SQL (v53) konuşur.**

DataFusion SQL, [sqlparser-rs](https://github.com/sqlparser-rs/sqlparser-rs)'in
PostgreSQL modunda parse ettiği ANSI SQL üst kümesidir.
Taşıma katmanı PostgreSQL wire protocol (pgwire) olduğu için
`psql`, JDBC/ODBC, Grafana PostgreSQL datasource — bunların hepsi
Rustrino'ya doğrudan bağlanır. Ama Rustrino ne tam PostgreSQL'dir ne Trino.

### Neyin SQL'i?

```
┌─────────────────────────────────────────────────────────────┐
│  Rustrino SQL = DataFusion SQL (ANSI) + PostgreSQL syntax   │
│                                                             │
│  Transport: pgwire  →  psql/Grafana/JDBC konuşabilir        │
│  Parser: sqlparser-rs PostgreSQL mode                       │
│  Runtime: Apache DataFusion 53.1.0                         │
│                                                             │
│  NOT: full PostgreSQL  (built-in PG functions çalışmaz)     │
│  NOT: Trino/Presto     (farklı TVF/function isimleri)       │
└─────────────────────────────────────────────────────────────┘
```

### Ne çalışır

| Özellik | Durum | Not |
|---|---|---|
| `SELECT / FROM / WHERE / GROUP BY / HAVING / ORDER BY / LIMIT` | ✓ | ANSI SQL core |
| `WITH ... AS (...)` CTE | ✓ | Sadece statement başında; FROM içinde `WITH` → hata |
| `JOIN` (INNER/LEFT/RIGHT/FULL/CROSS) | ✓ | Cross-source join de çalışır |
| `UNION ALL` cross-source | ✓ | pg + qw_raw + prom + MemTable |
| Window functions (`ROW_NUMBER`, `LAG`, `FIRST_VALUE`) | ✓ | `OVER (PARTITION BY ... ORDER BY ...)` |
| `CAST(x AS type)` / `x::type` | ✓ | PostgreSQL `::` cast syntax |
| `LIKE` / `NOT LIKE` / `ILIKE` | ✓ | Pushdown to Postgres (R10b) |
| `IN (...)` / `NOT IN` | ✓ | |
| `IS NULL` / `IS NOT NULL` | ✓ | |
| Subqueries (correlated + uncorrelated) | ✓ | |
| `CASE WHEN ... THEN ... ELSE ... END` | ✓ | `IF()` yerine bunu kullan |
| `regexp_match(col, pattern)` | ✓ | `col ~ 'pattern'` yerine |
| `string_agg(col, ',')` | ✓ | `listagg` yerine |
| `first_value(col ORDER BY x DESC)` | ✓ | `max_by(col, x)` yerine |
| `date_format(ts, '%H:%M')` | ✓ | `to_char` yerine |
| `to_timestamp(epoch)` | ✓ | `from_unixtime` yerine |
| `EXTRACT(EPOCH FROM ts)` | ✓ | `date_diff` yerine |

### Ne çalışmaz (ve ne kullanmalı)

| Postgres / Trino yazımı | DataFusion karşılığı |
|---|---|
| `IF(cond, a, b)` | `CASE WHEN cond THEN a ELSE b END` |
| `max_by(val, ord)` | `first_value(val ORDER BY ord DESC)` |
| `listagg(col, ',') WITHIN GROUP (ORDER BY ...)` | `string_agg(col, ',')` |
| `date_diff('second', a, b)` | `CAST(EXTRACT(EPOCH FROM b) AS BIGINT) - CAST(EXTRACT(EPOCH FROM a) AS BIGINT)` |
| `from_unixtime(ts)` | `to_timestamp(ts)` |
| `from_iso8601_timestamp(str)` | `to_timestamp(str)` |
| `to_char(ts, 'HH24:MI:SS')` | `date_format(ts, '%H:%M:%S')` |
| `col ~ 'regex'` | `regexp_match(col, 'regex') IS NOT NULL` |
| `(array_agg(col))[1]` | `list_element(array_agg(col), 1)` |
| `ARRAY_AGG(x) FILTER (WHERE cond)` | `list_element(regexp_match(x, 'pattern'), 1)` veya subquery |
| `TRY_CAST(x AS type)` | `TRY(CAST(x AS type))` — DataFusion desteklemez; `CAST` (safe) kullan |
| `FROM (WITH x AS ... SELECT ...)` subquery içi CTE | Tüm CTE'leri üst seviyeye taşı (flat-CTE pattern, D-04) |
| `APPROX_DISTINCT(col)` | `count(DISTINCT col)` |
| `date_add('day', n, ts)` | `ts + INTERVAL 'n' DAY` |
| `%i` in format strings | `%M` (minute) — `to_char` / `date_format` farkı |

### Grafana-spesifik

| Grafana macro | DataFusion karşılığı |
|---|---|
| `$__timeFilter(ts)` | Desteklenmiyor; `ts BETWEEN $__from/1000 AND $__to/1000` |
| `$__from` / `$__to` | Epoch ms — TVF'lere geçirirken `/ 1000` (epoch sn) |
| `${var}` TVF argümanlarında | Grafana Postgres datasource resolver çalışır |
| `{% if var == 'X' %}` Jinja | Desteklenmiyor; `CASE WHEN '${var}' = 'X' THEN ...` kullan |

---

## TVFs

Tüm TVF'ler **pozisyonel argümanlı**. DataFusion `name => value` named-arg
desteklemez; Trino dünyasından gelirken pozisyonel sıra korunur.
String/integer/boolean argümanlar VARCHAR olarak da geçirilebilir
(`'1000'`, `'true'`) — Grafana `${var:csv}` substitution genelde string
döner.

### `qw_raw` — Quickwit ham hits

```sql
qw_raw(
  qwindex          VARCHAR,           -- 1
  query            VARCHAR = '*',     -- 2
  max_hits         BIGINT  = 1000,    -- 3
  start_timestamp  BIGINT  = now-15m, -- 4  epoch seconds
  end_timestamp    BIGINT  = now,     -- 5  epoch seconds
  compat           BOOLEAN = false,   -- 6  true → tüm kolonlar Utf8
  cache            BOOLEAN = true,    -- 7  false → moka cache bypass
  columns          VARCHAR = '',      -- 8  hint: 'parent.child' veya 'flatname'
  -- 9-14: Java compat no-op (aggs, name, dbtype, replacefromcolumns, hasjs, sqlversion)
)
```

**Şema**: Quickwit `describe_index` doc-mapping'den türetilir
(`compat=true` ile hepsi Utf8). `mode: dynamic` index'lerde sadece açıkça
deklare edilmiş alanlar gelir — diğer field'lar için `columns` hint kullan.

**`columns` hint formatları**:

| Form | Anlamı | Örnek |
|---|---|---|
| `parent.child` | Nested JSON path; alias = son dot'tan sonraki kısım | `'attributes.host_name'` → kolon `host_name` |
| `parent.a.b.c` | Dotted child; alias = leaf basename | `'resource_attributes.host.uuid'` → kolon `uuid` |
| `name` | **Top-level** field (dynamic-mode için) | `'eventid'` → kolon `eventid` Utf8 |
| Multiple | Virgülle ayrılır | `'attributes.src_ip,attributes.dst_ip,eventid'` |

**Örnek**:

```sql
-- Standard otel-logs hit, attributes flatten
SELECT to_timestamp(cast("observed_timestamp_nanos" as double)/1e9) AS ts,
       host_name, src_ip
FROM qw_raw('otel-logs-v0_7',
            'attributes.log.file.name:audit.log',
            1000, 1700000000, 1700003600, false, true,
            'attributes.host_name,attributes.src_ip')
WHERE "observed_timestamp_nanos" IS NOT NULL;

-- Dynamic-mode userinfo: top-level fields via columns hint (TBD-11)
SELECT eventid, targetusername, ipaddress
FROM qw_raw('userinfo', 'eventid:4768', 1000,
            1700000000, 1700003600, false, true,
            'eventid,targetusername,ipaddress');
```

### `qw_agg` — Quickwit aggregations DSL

```sql
qw_agg(
  qwindex          VARCHAR,           -- 1
  dsl              VARCHAR,           -- 2  AggsDsl (terms/histogram/metrics)
  start_timestamp  BIGINT,            -- 3
  end_timestamp    BIGINT,            -- 4
  query            VARCHAR = '*',     -- 5  Lucene filter
  compat           BOOLEAN = false,   -- 6
  strip_suffixes   BOOLEAN = true,    -- 7  drop _stats / _count suffixes
  cache            BOOLEAN = true     -- 8
)
```

**DSL** (Java `AggsDslCompiler` paritesi): JSON-array literal of agg calls.
Compiler iç içe geçirme (histogram → terms → metrics) ve flatten yapar;
sonuç düz RecordBatch (kartezyen rows).

| Agg call | Anlamı |
|---|---|
| `histogram(id=X, field=ts_field, interval=300s, min=N)` | Time bucket; **interval mutlaka numeric+`s`/`m`/`h`/`d` formatında** |
| `terms(id=X, field=f, size=N, order=id:Y:desc, min=N)` | Group-by; `order` opsiyonel ve başka agg'a referans |
| `avg(id=X, field=f)` / `sum` / `min` / `max` / `count` / `value_count` | Metric aggs |

**Önemli**: `interval` Tantivy'nin `date_histogram` parser'ına gider.
Geçersiz string (`s` tek başına, `0s`, fractional) → 500 NumberMissing.
Grafana variable kullanırken empty-substitution riskine karşı CASE WHEN
fallback ile sarma:

```sql
-- view_X_rustrino içinde app_settings'te:
interval=${resolution_in_seconds:csv}s    -- ✗ resolution boş kalırsa 'interval=s' → 500
-- Sarma (Grafana variable definition'da):
CASE WHEN '${resolution_in_seconds:csv}'='' OR IS NULL
     THEN '60s' ELSE '${resolution_in_seconds:csv}s' END
```

**Output kolonları**: DSL `id` adlarından türetilir. terms/histogram
"3" gibi numeric ID kullandıysa string olarak gelir
(quoted `"3"`). `strip_suffixes=false` ise `_stats.avg` gibi orijinal
yollar korunur.

**Örnek**:

```sql
SELECT to_timestamp(cast("3" as double)/1000) AS time,
       "17" AS host,
       cast("avg" as double) AS rsrp
FROM qw_agg('metrics_idx', '[
    histogram(id=3, field=span_start_timestamp_nanos, interval=120s, min=1),
    terms(id=17, field=span_attributes.h, size=100, min=1),
    avg(id=avg, field=span_attributes.rsrp)
]', 1700000000, 1700003600, 'span_attributes.p:demo_probe AND span_attributes.t:demo_lte');
```

### `prom_instant` — Prometheus `/api/v1/query`

```sql
prom_instant(query VARCHAR, time BIGINT = now)
```

Result schema: `metric STRING, labels_json STRING, value FLOAT64, ts INT64`.

```sql
SELECT * FROM prom_instant('up{job="rustrino"}');
```

### `prom_query` — Prometheus `/api/v1/query_range`

```sql
prom_query(query VARCHAR, start BIGINT, end BIGINT, step BIGINT)
```

Returns time-series matrix (one row per sample), aynı schema + repeating
labels.

```sql
SELECT ts, value FROM prom_query('rate(http_requests_total[1m])',
                                  1700000000, 1700003600, 30)
WHERE labels_json LIKE '%status="500"%';
```

### `oa_get` — OpenAPI generic HTTP GET (V1)

```sql
oa_get(path VARCHAR, query VARCHAR = '')
```

Eager fetch + JSON → Arrow flatten. Array root, `{data: []}`, `{items: []}`,
`{results: []}` desteklenir. Auth: `auth_bearer_env` config alanı (env
var adı). V1 hızlı bağlantı için; spec-driven V2 register `<catalog>.
default.<table>` lazy provider kullanılır.

```sql
SELECT id, status FROM oa_get('/orders', 'status=open&limit=100');
```

### `gql_query` — GraphQL ham sorgu (`--features graphql`)

```sql
gql_query(query VARCHAR, json_pointer VARCHAR = '/data')
```

GraphQL endpoint'e `POST {"query": ...}` atar, `json_pointer` (RFC 6901)
ile response'u gezer, JSON → Arrow flatten. `errors[]` alanı HTTP 200'de
de hata olarak yüzeylenir.

```sql
SELECT id, name FROM gql_query('query { users { id name } }', '/data/users');
```

Config-tanımlı tablo (`tables` + `arguments`) ile WHERE pushdown:
```sql
-- connector config: tables:[{name:"users", arguments:["role"]}]
SELECT id FROM users WHERE role = 'admin';         -- Exact: field(role:"admin")
SELECT id FROM posts WHERE id IN (1, 2, 3);       -- list literal: field(id:[1,2,3])
-- Relay pagination: connector config: pagination:{cursor_arg:"after"}
SELECT id, title FROM posts ORDER BY id;           -- edges/node/pageInfo otomatik
```

### `coap_get` — CoAP UDP GET (`--features coap`)

```sql
coap_get(path VARCHAR)
```

Inline query string destekli: `coap_get('/sensors?room=kitchen')`. CBOR
(content-format 60) otomatik JSON'a decode edilir. Block-wise transfer
(RFC 7959) `coap` crate tarafından yönetilir.

```sql
SELECT value, unit FROM coap_get('/sensors/temperature?room=kitchen');
```

Config-tanımlı tablo (`tables` + `query_params`) ile WHERE pushdown:
```sql
-- connector config: tables:[{name:"temp", path:"/sensors/temperature", query_params:["room"]}]
SELECT value FROM temp WHERE room = 'kitchen';   -- → ?room=kitchen (Exact)
```

**CoAP-Observe** (`observe_tables` config) ayrı `TABLE` olarak register olur —
SELECT sorgu anındaki buffer snapshot'ını döner (Faz 3, RFC 7641).

---

## Scalar UDFs

### GeoIP

```sql
ip_to_country(ip VARCHAR)   → VARCHAR
ip_to_latitude(ip VARCHAR)  → FLOAT64
ip_to_longitude(ip VARCHAR) → FLOAT64
```

`RUSTRINO_GEOIP_COUNTRY_DB` ve `RUSTRINO_GEOIP_CITY_DB` env'lerinden MMDB mmap.
MMDB binary'leri repo'da değildir (MaxMind/IP2Location EULA).

```sql
SELECT name,
       ip_to_country(last_ip)  AS country,
       ip_to_latitude(last_ip) AS lat
FROM pg.app.users
WHERE last_ip IS NOT NULL;
```

---

## Catalog tables

### PostgreSQL — 3-parça path

```
<catalog>.<schema>.<table>
```

Connector config `conf/connectors/<catalog>.json` (`kind: "postgres"`)
ile yüklenir. Predicate pushdown: `=`, `IN`, `LIKE`/`NOT LIKE`/`ILIKE`,
scalar function calls (ör. `lower(col) = ?`) — R10b.

```sql
SELECT * FROM pg.app.users WHERE id = 42;
SELECT * FROM tenant.public.site WHERE operational_status = 'ACTIVE';
```

**Tip eşlemesi**: `text/varchar` → Utf8, `int4/int8/numeric` → Int64,
`float4/float8` → Float64, `bool` → Boolean, `timestamp[tz]` →
Timestamp(Nanosecond, UTC), `date` → Date32.
**Özel tipler**: `inet`/`cidr`/`macaddr` → `Utf8` (string), `jsonb` → `Utf8` (R10a).
Filtre yazmak için `json_get_str(col, 'key') = 'val'` UDF kullan.

Fields that are too sparse to appear in the sampled hits can be declared with the environment variable
`RUSTRINO_QW_FALLBACK_FIELDS`, e.g. `{"my-index": {"score": "float64", "host": "utf8"}}` (types: `utf8`, `float64`, `int64`).

### Quickwit — katalog tablosu + aggregation pushdown (R07)

`FROM <catalog>.default."<index>"` ile Quickwit index'i düz SQL tablosu gibi
sorgulanır (TVF'siz). Index'ler startup'ta otomatik register edilir.

```sql
SELECT proto, count(*) AS n
FROM qw.default."example-flows"
WHERE dport = 443
GROUP BY proto;
```

**Aggregation pushdown (R07):** `GROUP BY` + aggregate'ler otomatik olarak
Quickwit'in server-side aggregation API'sine (`terms`/`date_histogram` +
`sum`/`avg`/`min`/`max`/`count`) çevrilir — ham doc çekilmez. Düz SQL, elle
`qw_agg(...)` DSL'i yazmaya eşdeğer hale gelir.

Push edilen şekiller:
- `GROUP BY <fast_field>` → `terms` (çoklu kolon → nested terms).
- `GROUP BY date_bin(INTERVAL '1' HOUR, <ts>)` / `date_trunc('hour', <ts>)` →
  `date_histogram` (herhangi **fast datetime** alanı; saniye/dakika/saat/gün
  aralıkları — ay/yıl **değil**).
- `count(*)` → `value_count(timestamp_field)`; `count(col)`/`sum`/`avg`/`min`/
  `max(col)` → ilgili metric. **Alanlar fast (aggregatable) olmalı.**
- `WHERE`: `=`/`IN`/`OR`/sayısal range/prefix `LIKE` → Tantivy query;
  `<ts> >= .. AND <ts> < ..` → `start`/`end_timestamp`.

Push **edilemeyen** durumlar (scripted group key `substr(..)`/`CASE`,
hesaplanmış metric girdisi `sum(a*b)`, non-fast field, çevrilemeyen WHERE,
ay/yıl interval) → `RUSTRINO_QW_AGG_FALLBACK`:
- `error` (default): net plan-time hatası (correctness-first; sessiz-yanlış yok).
- `scan`: 10k-capped raw scan'e düş (yaklaşık sonuç; >10k satırda eksik).

`count(DISTINCT col)` DataFusion tarafından iç `GROUP BY col`'a rewrite edilip
`terms` olarak push edilir → `RUSTRINO_QW_AGG_TERMS_SIZE` ile sınırlı
(default 10000; low-cardinality'de exact).

| Env | Default | Anlamı |
|---|---|---|
| `RUSTRINO_QW_AGG_FALLBACK` | `error` | push edilemeyende: `error` / `scan` |
| `RUSTRINO_QW_AGG_TERMS_SIZE` | `10000` | terms top-N (group cardinality sınırı) |

### OpenAPI V2 — spec-driven register

```
<catalog>.default.<table>
```

Connector config `kind: "openapi"`, OpenAPI 3 spec'den her endpoint
register edilir. `OpenApiTableProvider` lazy scan: eq filter pushdown,
path template substitution, query string build, required missing →
plan error.

### GraphQL tables (`--features graphql`)

```
<catalog>.<table>           -- config tables
```

`introspect: true` ile `__schema` → otomatik tablo keşfi. Pushdown:
WHERE col=val → field(col:val) Exact; IN → list literal; range_args config
ile Gt/Lt Inexact. Nested: `path="address.city"` config ile `address { city }`.

### MQTT snapshot tables (`--features mqtt`)

```
<catalog>.<table>           -- config tables bölümünden her topic → tablo
```

`SELECT` → sorgu anındaki `HybridBuffer` snapshot'ı (bounded). Broker'a
sürekli bağlı; yeni mesajlar arka planda buffer'a push edilir.
`format: json|cbor|utf8`, `max_rows: 10000`, `ttl_secs: 3600`.
Filter pushdown Unsupported — WHERE DataFusion tarafında uygulanır.

```sql
-- sensors/room1/temperature mesajları gelince:
SELECT room, value, unit FROM temperature WHERE value > 20.0;
```

### CoAP-Observe tables (`--features coap`, `observe_tables` config)

RFC 7641 Observe resource notification'ları `HybridBuffer`'a push edilir.
`SELECT` → snapshot. `format: json|cbor|utf8`, `max_rows`, `ttl_secs`.

### Arrow Flight SQL tables (`--features flight`)

```
<catalog>.<schema>.<table>  -- upstream Flight server'ın tablo listesi
```

Connector config: `kind: "flight"`, `url: "http://host:port"`, opsiyonel
`username`/`password`/`password_env`. Upstream Flight SQL sunucusu (örn. DataFusion
standalone, Ballista) `GetSqlInfo` + `GetFlightInfoTables` ile keşfedilir. SQL
sorgusu `DoGet` üzerinden Arrow IPC stream olarak alınır.

```json
{ "kind": "flight", "catalog": "remote",
  "options": { "url": "http://my-flight-server:50051" } }
```

```sql
SELECT * FROM remote.public.events WHERE ts > 1700000000;
```

### MySQL tables (`--features mysql`)

`kind: "mysql"`, `host`/`port`/`user`/`db`/`password_env` config.
`<catalog>.<schema>.<table>` path. TLS-free iç ağ kullanım durumu için.

### ClickHouse tables (`--features clickhouse`)

`kind: "clickhouse"`, HTTP native protokol. `url: "http://host:8123"`.

### DuckDB tables (`--features duckdb`)

`kind: "duckdb"`, `path: "/data/local.db"`. DuckDB dosyası okuma.

### ODBC / MS SQL tables (`--features odbc` veya `--features mssql`)

ODBC: `kind: "odbc"`, `connection_string`. MS SQL: `kind: "mssql"`, tiberius TDS
(`host`/`port`/`user`/`password_env`/`database`). ODBC connector'da `unixodbc-dev`
runtime bağımlılığı var.

---

## Type mapping

### Quickwit doc-mapping → Arrow

| Quickwit `type` | Arrow DataType | Notes |
|---|---|---|
| `text` / `ip` / `bytes` / `json` | `Utf8` | json sürümler stringified geliyor; flatten için `columns` hint |
| `u64` / `i64` | `Int64` | u64 > i64::MAX → null (V1 sınırı) |
| `f64` | `Float64` | |
| `bool` | `Boolean` | |
| `datetime` | `Timestamp(Nanosecond, "UTC")` | |
| `object` | atlanır (nested flatten yok) | `columns` hint ile leaf'ler çıkarılır |
| bilinmeyen | `Utf8` | defensive default |

`compat=true` → tüm kolonlar `Utf8` (Java connector birebir paritesi).

### Postgres → Arrow

Standart `datafusion-table-providers` mapping. Bilinen sınırlamalar
yukarıda.

---

## Examples

### Grafana ile cross-source JOIN

```sql
-- Postgres user'ı + Quickwit conntrack + Prometheus uptime
WITH user_geo AS (
  SELECT name, last_ip, ip_to_country(last_ip) AS country
  FROM pg.app.users
), conn_count AS (
  SELECT u.name, count(q.orig_src) AS qw_hits
  FROM pg.app.users u
  LEFT JOIN qw_raw('conntrack_nat', '*', 5000,
                   ${__from:date:seconds}, ${__to:date:seconds}, 'true') q
    ON q.orig_src = u.last_ip
  GROUP BY u.name
)
SELECT g.name, g.country, c.qw_hits
FROM user_geo g LEFT JOIN conn_count c ON c.name = g.name;
```

### Conditional Jinja → CASE WHEN

Trino tarafında `{% if '${var:csv}' == 'X' %}...{% else %}...{% endif %}`
panel-level Jinja DataFusion'da yok. İki yaklaşım:

1. **Tek branch'i hardcode**: Default case'i tut, alternatifleri
   feature-loss kabul (TBD-13).
2. **UNION ALL + WHERE**: Her branch'i bir SELECT olarak yaz, WHERE'de
   variable check ile filtrele (her zaman ikisi de execute olur —
   var resolution'a dikkat):

```sql
SELECT ...
FROM (${view_a:text}) j
WHERE '${kind:csv}' != 'X'

UNION ALL

SELECT ...
FROM (${view_b:text}) j
WHERE '${kind:csv}' = 'X'
```

### Grafana variable empty-substitution güvenliği

`${var:csv}` boş kalırsa SQL `''` üretir. Boş-string check ile sarma:

```sql
WHERE '${sites:csv}' = '-' OR '${sites:csv}' = ''
   OR regexp_match(host, '^${sites:regex}$') IS NOT NULL
```

---

## Read-only by default

`rustrino-server` serves one shared `SessionContext` to unauthenticated clients, so both
network transports — HTTP (`POST /query`, `POST /api/explain`) and pgwire (simple and
extended protocol) — accept **queries only** unless the operator opts out
(`crates/rustrino-server/src/sql_guard.rs`).

| Allowed | Rejected — HTTP `403`, pgwire SQLSTATE `42501`, message names the env vars |
|---|---|
| `SELECT` / `WITH` / `VALUES` (TVFs, CTEs, `UNION`, subqueries, `::` casts), `EXPLAIN [ANALYZE]` of a query, `DESCRIBE`, `SHOW ...`, `BEGIN`/`COMMIT`/`ROLLBACK` (no-ops), session-local `SET` (`statement_timeout`, `application_name`, `extra_float_digits`, `datestyle`, `intervalstyle`, `bytea_output`, `search_path`, `TIME ZONE` and its `timezone` spelling), driver-handshake `SET`s (`client_encoding`, `standard_conforming_strings`, `SESSION CHARACTERISTICS`, ... — answered `SET`, never forwarded to the engine) | `CREATE` / `DROP` / `ALTER` anything — `CREATE VIEW`, `CREATE TABLE AS`, `SELECT ... INTO`, `CREATE EXTERNAL TABLE ... LOCATION '<path>'` (reads server files); `COPY ... TO '<path>'` (writes server files — also under `EXPLAIN ANALYZE`); `SET datafusion.*` or any dotted engine key (process-global for every client: after one client's `SET datafusion.execution.batch_size`, every other client read the new value back; `SET datafusion.runtime.memory_limit = '1K'` was accepted); `INSERT` / `UPDATE` / `DELETE` / `MERGE`; `PREPARE` / `EXECUTE` / `DEALLOCATE`, `RESET`, `DISCARD`, `CALL`, `LOAD`, `TRUNCATE`, `GRANT`, ... — everything not on the allow-list |

The check runs on the DataFusion `LogicalPlan` (`SQLOptions::verify_plan`, so nested forms such
as `EXPLAIN ANALYZE COPY ...`, `CREATE VIEW ... AS ...` or DML under a CTE are caught) and, on
pgwire, additionally on the parsed statement before planning: `Parse` fails early, and in a
multi-statement simple-query string (`SELECT 1; DROP VIEW v`) the offending statement is rejected
and never runs. The local shell (`rustrino -c SQL`, interactive REPL) is an operator tool and is
not restricted.

Opt-out, read once at startup (one `info!` line reports the effective mode):

| Env | Effect |
|---|---|
| `RUSTRINO_ALLOW_DML=1` | additionally allows `INSERT` / `UPDATE` / `DELETE` — not `COPY`, not DDL, not engine `SET` |
| `RUSTRINO_ALLOW_WRITE_SQL=1` | restores the previous behaviour completely: DDL + `COPY` + engine `SET` + DML on both transports |

**Behaviour change for write-capable connectors.** `INSERT` / `UPDATE` / `DELETE` now need
`RUSTRINO_ALLOW_DML=1` (or `RUSTRINO_ALLOW_WRITE_SQL=1`) *in addition to* the connector-level
switches. Write-capable paths in this tree: the OpenAPI V2 provider
(`crates/rustrino-connector-openapi/src/provider.rs` — `insert_into` → POST, `update` → PUT,
`delete_from` → DELETE, gated by `writable: true`, the `write_methods` allowlist and
`RUSTRINO_ALLOW_WRITES=1`); no other Rustrino connector overrides `TableProvider::insert_into`
(the DuckDB connector's `access_mode` defaults to `read_only`), and the vendored writers in
`vendor/datafusion-table-providers/core/src/{postgres,sqlite,mysql,duckdb,adbc}/write.rs` are not
registered by any connector. In-memory tables created by `CREATE TABLE` / `SELECT INTO` are DDL and
therefore need `RUSTRINO_ALLOW_WRITE_SQL=1`.

---

## Federation semantics and limits

Rustrino is a federated SQL proxy in the sense of **routing**: each relation is read from the
backend that owns it. Joins are **not** pushed down across sources — `postgres-federation` is
compiled out on purpose (internal notes TBD-38 #16): every cross-source join (Quickwit×Postgres,
Postgres×Postgres, …) is a local DataFusion hash join over relations that each connector first
materialises in memory. Consequences to keep in mind when writing or reviewing a query:

- **Quickwit relations are capped samples unless aggregated server-side.** `qw_raw(…, max_hits)`
  returns at most `max_hits` rows (default 1000; Quickwit's own ceiling is 10 000); a scan of
  `qw.default."<index>"` returns at most 10 000. `count(*)`, a join or a `GROUP BY` computed *above*
  such a scan sees the sample, not the index. A `GROUP BY` pushed into Quickwit is a terms
  aggregation: default `size` 10 000, buckets beyond it are dropped, and rows whose key is NULL are
  dropped unless `qw_terms(col, 'missing=…')` is used.
- **Truncation is signalled, not hidden:** `/metrics` carries `rustrino_qw_truncated_results_total{path}`
  (a scan returned fewer hits than Quickwit matched), `rustrino_qw_terms_sum_other_total` (a terms
  aggregation dropped buckets; it also counts explicit top-N such as `qw_terms(.., 'size=N')`),
  and the server log has a WARN per (signal, index) per minute naming the index, `num_hits`,
  returned rows and the cap.
- **`LIMIT` without `ORDER BY`** is honoured by the Quickwit providers. (Upstream DataFusion 53.1
  drops the limit for other in-memory relations when a column-subset projection is swapped in,
  e.g. `SELECT col FROM (VALUES …) t LIMIT 1`; tracked in internal notes.)
- **No cross-source snapshot.** Every Postgres scan in a statement opens its own connection and
  transaction; Quickwit responses are cached (default 60 s); streaming connectors (MQTT, Iggy) are
  snapshots. Three sources in one join have three "as of" times.
- **Table-function arguments are plan-time literals** (`qw_raw`, `qw_agg`, `oa_get`): a value coming
  from another relation cannot parameterise a TVF call.

---

## Limits

- **Lazy schema gerekiyor (qw_agg / oa_get V1)**: planlama anında
  Quickwit'e `describe_index` HTTP çağrısı yapılır → small overhead.
  qw_raw `mode: dynamic` index'lerde `columns` hint olmadan ek kolonlar
  görünmez (TBD-11 ile mitigasyon).
- **DataFusion 53 sözdizimi farkları**: `IF()`, `max_by()`, `from_iso8601_timestamp()`,
  `date_add()`, `to_char()`, `listagg WITHIN GROUP`, `~` regex, `(array_agg(...))[1]` —
  bunların hiçbiri yok. [SQL Dialect](#sql-dialect) bölümündeki karşılık tablosuna bak.
- **Cross-source `UNION ALL`** (pg + qw_raw / prom / MemTable): DataFusion
  53 + datafusion-table-providers 0.11 ile çalışıyor (3 integration test).
  Eski R10c kapatıldı.
- **Postgres `inet`/`cidr`/`jsonb`**: `Utf8` olarak map edilir (R10a). Filtreleme için
  `json_get_str(col, 'key') = 'val'` kullan.
- **Async-from-sync TVF pattern**: `qw_raw` ve `qw_agg` sync; Quickwit HTTP
  çağrısı `tokio::task::block_in_place` ile sync'e indirilir, sonra MemTable.
  V1 ölçeği için OK; gerçek lazy provider'a (predicate pushdown'a Quickwit'e
  taşımak) ileride.

---

## Daha fazla

- **TVF implementasyonu**: `crates/rustrino-connector-quickwit/src/raw.rs`,
  `crates/rustrino-connector-prometheus/src/lib.rs`,
  `crates/rustrino-connector-openapi/src/lib.rs`
- **AggsDslCompiler**: `crates/rustrino-connector-quickwit/src/aggs_dsl.rs`
  (Java parite, 83-fixture corpus + 14+2 unit tests)
- **GeoIP UDF**: `crates/rustrino-udf-geoip/`
- **DataFusion docs**: <https://datafusion.apache.org/user-guide/sql/index.html>
- **Quickwit aggs DSL**: <https://quickwit.io/docs/reference/aggregation>

İhtiyaç duyduğun bir özellik veya örnek yoksa
[GitHub issue](https://github.com/mfyuce/rustrino-oss/issues) aç.

## Rollup routing and counter fields (TBD-54, 2026-11-12)
When history routing sends `qw_agg` to a rollup index (`<index>_<minutes>`, e.g. `metrics_idx` -> `metrics_idx_15`), the rollup rows carry no bare `span_attributes.tx`/`rx`, only `tx_min/tx_max/tx_sum/tx_avg/tx_count` (same for `rx`) plus `timestamp_min/timestamp_max`. The TVF therefore rewrites, in the aggregation request only:
- `min(field=span_attributes.tx|rx)` -> `span_attributes.<f>_min`, `max(...)` -> `span_attributes.<f>_max` (min of mins / max of maxes: exact for a counter);
- the output column names (ids) do not change, so the views' `(max_tx - min_tx) / duration` keeps working; bucket duration falls back to the view's `0 -> 900 s` branch because rollup rows have one start timestamp per bucket.
**Explicitly unsupported on a rollup** (not rewritten, they return NULL and the server logs a WARN naming `kind:field`): `avg`, `sum`, `stats`, `value_count`, percentiles etc. on `span_attributes.tx|rx`. Windows beyond `history_cutoff_hours` for panels that need such aggregations stay unsupported until the rollup ETL author supplies the intended shape. The mapping is by index-name pattern (`<base>_<digits>`); a history index with another name (e.g. a full copy) is queried as is. Undo: revert the `agg.rs` change (`is_rollup_of` / `remap_counter_fields_for_rollup`).
