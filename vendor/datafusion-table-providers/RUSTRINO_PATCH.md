# RUSTRINO_PATCH

Bu vendor kopya `datafusion-table-providers v0.11.0`
(https://github.com/datafusion-contrib/datafusion-table-providers) kaynağıdır.
10 patch içeriyor (aşağıda), hepsi `core/src/` altında birkaç dosyada.

## Patch — `core/src/util/ns_lookup.rs`

**Sorun.** `PostgresConnectionPool::new` (postgrespool.rs:319) içinde
`verify_postgres_config(&config)` çağrısı var; bu fonksiyon her host için
`verify_ns_lookup_and_tcp_connect(host, port)`'a iniyor. `verify_ns_lookup`
`hickory_resolver::TokioResolver::builder_tokio()` ile resolver kuruyor —
bu init `/etc/resolv.conf` parse'ında veya UDP-erişimi engelli nameserver'larla
karşılaşıldığında **erken hata** dönüyor. Sonuç: `127.0.0.1` IP literal'i bile
resolve edilemediği için pool init "Cannot connect to PostgreSQL on host:port"
ile bütün postgres bağlantılarını engelliyor (kapalı/firewall'lı k8s
ortamlarında, ofis ağlarında, izole geliştirme ortamlarında).

**Patch.**
- `verify_endpoint_connection` → no-op `Ok(())`.
- `verify_ns_lookup_and_tcp_connect` → no-op `Ok(())`.

Asıl bağlantı doğrulaması zaten `postgrespool::test_connection`
(postgrespool.rs:488) tarafından **TCP + TLS + SQL handshake** ile yapılıyor;
bu DNS pre-flight'ı gereksiz, gerçekten yanlış host/port `test_connection`'da
yakalanıyor.

## Patch 2 — `core/src/postgres.rs` + `postgresconn.rs`: jsonb → Utf8

**Sorun.** `UnsupportedTypeAction::default()` = `Error`. `jsonb`, `composite`
gibi tipler Arrow'a map edilemiyor → schema registration fail → `tenant.public.site`
gibi jsonb kolonlu tablolar kayıt edilemiyor.

**Patch.**
- `postgres.rs:257`: `UnsupportedTypeAction::Error` → `UnsupportedTypeAction::String`
- `postgresconn.rs:210`: aynı değişiklik

Sonuç: `jsonb` → `DataType::Utf8` olarak map edilir (schema.rs:103'teki `String` branch).
Runtime'da JSON string olarak okunur.

## Patch 3 — `sql_provider_datafusion/{expr,mod}.rs`: regex predicate pushdown disable (2026-05-15)

**Sorun.** DataFusion Unparser `regexp_match(col, '"x":"([^"]+)"')` gibi
predicate'leri olduğu gibi SQL string'e basıp tokio-postgres üzerinden
PG'ye gönderiyor. PG SQL parser regex pattern içindeki `[` karakterini
SQL syntax olarak yorumluyor → SQLSTATE 42601 `syntax error at or near
"["`. Crawler 2026-05-15: 143 panel hatası bu paterne ait, view_alerts_pg
ve regex'li benzer view'lar üzerinden inline edilen dashboardlar etkileniyordu.

**Patch.**
- `expr.rs`: `expr_contains_regex_function()` helper'ı eklendi (subquery
  paterninin eşi); `Expr::ScalarFunction` agacında ismi `regex` içeren
  bir UDF bulunca `true` döner.
- `mod.rs::default_filter_pushdown()`: subquery kontrolü zincirine regex
  kontrolü eklendi. Regex'li predicate → `Unsupported` → DataFusion plan'da
  kalır, PG'ye gönderilmez.

**Tradeoff.** Regex'li predicate'lerde daha fazla satır PG'den çekilip
in-process filtrelenir. view_alerts_pg gibi zaten LIMIT'li kullanımlarda
performans farkı yok. Upstream çözümü: Unparser'ın regex pattern serializer'ı
düzeltilmeli (regex meta karakterleri escape edilmeli) — bu bir
datafusion-sql PR konusu.

## Patch 4 — `sql/sql_provider_datafusion/federation.rs`: array-subscript syntax fix (2026-06-16)

**Sorun.** `datafusion_federation` bir SQL planını backend'e push ederken DataFusion Unparser
kullanır. Unparser `list_element(fn(args), n)` → `fn(args)[n]` üretiyor; ama PostgreSQL'de
fonksiyon çağrısı sonucu subscript edilecekse `(fn(args))[n]` gerekiyor (parantez zorunlu).
Özellikle `list_element(regexp_match(labels, '"host","([^"]+)"'), 1)` paterninde:
Unparser → `regexp_match(labels, '"host","([^"]+)"')[1]` → PG SQLSTATE 42601 `[`.
Hata 200+chunked header'dan SONRA geliyor → client IncompleteRead, "query ok" yanıltıcı.
Etkilenen dashboard: an alarm-history dashboard (9× `list_element(regexp_match(...), 1)` labels CTE,
5× annotation CTE) + ileriki tüm `list_element`→subscript konversiyonları.

**Patch.** `federation.rs::SQLExecutor::execute()` içinde `fix_pg_function_subscripts(query)`
çağrılır. Bu fonksiyon:
- Hızlı çıkış: SQL'de `)[` yoksa no-op
- Pass 1: `(` → `)` eşleşme haritası (string literal skip ederek)
- Pass 2: `word(...)[\d+]` paternleri tespit → `(word(...))[n]` olarak sarmala
- Sonuç: `(regexp_match(...))[1]` → PostgreSQL'e doğru syntax
- 5 unit test `fix_subscript_tests` modülünde

**Tradeoff.** Minimal: sadece `)[` içeren SQL'lerde aktif. Tüm backend'lere (Postgres/MySQL/
SQLite/DuckDB) uygulanır ama diğerleri etkilenmez (ya `regexp_match` desteği yok, ya da
ekstra parantez geçerli SQL). Upstream çözümü: DataFusion Unparser'a fonksiyon-subscript
parantezleme mantığı eklenmeli.

## Patch 5 — `sql_provider_datafusion/mod.rs`: LikeExpr/ScalarFunctionExpr pushdown, feature-gated (R10b, 2026-05-28; belgelendi + gate eklendi 2026-09-02)

**Bu patch, RUSTRINO_PATCH.md'de hiç belgelenmemişti** — JSS makalesi "insafsız
hakem" review'ında (M4/I2, 2026-09-02) yakalandı: makale "isolated behind a
feature flag" diyordu ama kodda `#[cfg]` yoktu ve bu dosyada da kayıtlı değildi.
Metin düzeltmesi aynı gün yapıldı (main.tex); asıl gate + ablasyon deneyi TBD-37
Karar 3'te (2026-09-02, kullanıcı onayı) buraya taşındı.

**Ne yapıyor.** `physical_expr_to_logical_expr` (mod.rs:365-476), `LikeExpr` ve
`ScalarFunctionExpr` physical düğümlerini logical `Expr::Like`/`Expr::ScalarFunction`'a
çeviriyor — ama bu fonksiyon yalnızca `handle_child_pushdown_result` (mod.rs:674,
DataFusion'un physical-plan-sonrası "child pushdown" callback'i, `parent_filter.filter`
üzerinden) tarafından çağrılıyor. `SqlTable::scan()`'ın normal yolu
(`supports_filters_pushdown` → `scan_to_sql` → `Unparser::plan_to_sql`, mod.rs:122-151)
zaten **logical** `Expr` alıyor — `Expr::Like`/`Expr::ScalarFunction` orada hiç
dönüşüm gerektirmeden native destekleniyor.

**Feature gate eklendi (`pushdown-ext`, `core/Cargo.toml`, default ON).** İki
match-arm de `#[cfg(feature = "pushdown-ext")]` ile sarıldı; kapalıyken ikisi de
derlenmiyor, `physical_expr_to_logical_expr` bu iki tip için `None` dönüp normal
akışa (in-process filtreleme) düşüyor.

**Ablasyon sonucu (2026-09-02, JSS TBD-37 Karar 3) — gerçek etki gözlemlenemedi.**
İki debug build (feature açık/kapalı, `cargo build -p rustrino-server`, hash'leri
farklı doğrulandı — 654e4b5d.../8bd7ad8e...) canlı `postgres`'e (NodePort
31953, `postgres_viewer`) doğrudan bağlanan yerel instance'lar olarak çalıştırıldı.
4 farklı sorgu şekli denendi — tek tablo `WHERE col LIKE`, `WHERE lower(col) LIKE`,
JOIN + LIKE, correlated `EXISTS (... LIKE ...)` — **hepsi iki build'de de bit-bit
aynı `SqlExec sql:` çıktısını üretti** (`tracing::debug!` log'undan doğrulandı,
`RUST_LOG=debug`); `handle_child_pushdown_result` hiçbirinde tetiklenmedi.
Sebep: bu 4 şeklin hepsi `scan_to_sql`'in logical-Expr yoluna düşüyor, patch'in
gate'lediği physical-Expr yoluna hiç girmiyor.

**Prodüksiyon corpus'unda bu path'i gerçekten tetikleyen bir sorgu bulunamadı.**
Corpus'taki tek gerçek catalog-shaped (Postgres) LIKE kullanımı `Alarms.json`'ın
`ms.silenced_alerts LIKE '%"' || l2.labels_hash || '"%'` satırı (internal notes'nin
belgelediği array-membership-via-LIKE tekniği, correlated `EXISTS` içinde) — en
olası aday, çünkü decorrelation sonrası filtre join'in "child" tarafına geç
ulaşabilir. Ama `silence` bu ortamda 0 satır (önceki JSONB-fix oturumunda da
doğrulanmış), yani gözlemlenebilir bir sonuç üretmiyor. Sentetik bir correlated
EXISTS denemesi (`dashboard`/`annotation` üzerinden) de aynı logical-path'e düştü,
bu hipotezi doğrulamadı.

**Sonuç: patch güvenlik açısından zararsız (default ON, davranış değişmiyor,
`cargo test --workspace` yeşil) ama bu projenin gerçek production sorgu
kalıplarından hiçbiri üzerinde ölçülebilir bir etkisi gösterilemedi.** Makalenin
"primary technical novelty" çerçevesi bu bulguya göre revize edildi (main.tex,
aynı commit). Patch kod tabanında kalıyor (zararsız, ve teorik olarak hâlâ
`handle_child_pushdown_result`'ın bir gün gerçekten tetiklendiği bir senaryoyu
kapsıyor) — kaldırma önerilmiyor, sadece iddia küçültüldü.

## Patch 6 — `sql/arrow_sql_gen/postgres.rs`: decode yolunda process'i öldüren 3 panic (TBD-39 P02/P03/P04, 2026-10-08)

**Sorun.** Rustrino'nun release profili `panic = "abort"` (kök `Cargo.toml`): decode
yolundaki herhangi bir panic tek sorguyu değil **bütün process'i** öldürür (SIGABRT,
exit 134). `rows_to_arrow` içinde üç yer, geçerli ama beklenmedik bir Postgres şeklinde
panikliyordu — tetiklemek için o tabloyu sorgulamak yeterli, kimlik doğrulama yok:

- **P02** — NULL composite (row-type) kolon. `StructBuilder::append_null()` yalnızca
  üst yapının null bitini yazar, child builder'lara hiçbir şey eklemez; `finish()` →
  `validate_content` "StructBuilder ... are of unequal lengths" ile panikler.
- **P03** — `handle_composite_types!`'ın `_ => unimplemented!(...)` kolu. Şema eşlemesi
  (`map_column_type_to_data_type`) bir composite child tipini kabul ediyor ama decoder'ı
  yok: date, timestamp, numeric, list, point, iç içe composite, ...
- **P04** — enum kolon. `StringDictionaryBuilder<Int8Type>::append_value` anahtar
  taşmasında (batch içinde 129. farklı etiket) `.expect("dictionary key overflow")` ile
  panikler.

**Patch.**
- Yeni `append_composite_row(builder, column_name, fields, Option<&CompositeType>)`:
  composite'in her alanını dolaşır; `None` (SQL NULL) için de **her child'a** `append_null()`
  yazar, sonra üst yapıya `append(composite.is_some())`. Eski inline kod bu yardımcıya taşındı.
- `handle_composite_type!` artık `Option<&CompositeType>` alır (`None` → null değer).
- `handle_composite_types!` fallback kolu `unimplemented!` yerine `UnsupportedDataType`
  hatası döner; mesajda `kolon.child` ve Arrow tipi geçer (ör. `c.created ... Date32`).
- Yeni `append_enum_value(...)`: fallible `append()`; taşma yeni `FailedToAppendEnumValue`
  hatası olur (yalnız o sorgu başarısız olur). Dictionary anahtar tipi **değişmedi**
  (hâlâ `Int8`, bkz. `schema.rs`/`arrow.rs`): tüm enum kolonlarının Arrow tipini değiştirmek
  gerçek bir davranış değişikliği olurdu; 128'den fazla farklı etiketli enum zaten çok nadir.
- 4 yeni unit test (`postgres::tests`): `composite_null_keeps_child_builders_aligned`,
  `composite_child_without_decoder_is_an_error_not_a_panic`,
  `enum_dictionary_key_overflow_is_an_error_not_a_panic` ve
  `mapped_builtin_types_never_panic_in_builder_or_composite_paths` (tüm built-in Postgres
  tipleri için builder fabrikası + composite child yolu panik etmez).

**Tradeoff.** Date/timestamp/numeric/list içeren composite child'lar hâlâ **desteklenmiyor**
(sorgu hatayla düşer, process düşmez) — decoder eklemek ayrı bir feature işi. `Int8` anahtarla
129+ farklı enum etiketi içeren batch hatayla düşer (eskiden crash).

**Test nasıl koşulur.** Vendor kendi workspace'i (kök workspace `exclude = ["vendor"]`),
bu yüzden kökten `cargo test -p` çalışmaz ("not a member of the workspace"):

    cd vendor/datafusion-table-providers
    RUSTUP_TOOLCHAIN=stable CARGO_TARGET_DIR=<scratch> \
      cargo test -p datafusion-table-providers --features postgres,federation --lib --locked

`RUSTUP_TOOLCHAIN=stable` gerekli: buradaki `rust-toolchain.toml` 1.93.0 sabitliyor ve rustup
onu sessizce indirip kurar. `--features ...,federation` gerekli: `util/constraints.rs` testleri
`datafusion::parquet` ister, bunu yalnızca `federation` transitif olarak açar. `--locked`
vendor'un `Cargo.lock`'unu değiştirmekten korur.

## Patch 7 — `sql/arrow_sql_gen/postgres.rs` + yeni `postgres/numeric.rs` + `postgres/schema.rs`: NUMERIC decode'da process abort ve sessiz büyüklük hatası (TBD-39 NEW-1 + P01, 2026-10-09)

**Sorun.** NUMERIC / NUMERIC[] kolonlar `rust_decimal::Decimal::from_sql` ile okunuyordu.

- **NEW-1 (crash).** `Decimal::from_sql` → `checked_from_postgres`, büyük ve seyrek bir değer
  için (`1e32`, `1e38`, `1e100`) çarpanı kontrolsüz `from_i128_with_scale(10^(4·n), 0)` ile
  kurar; 96 biti aşınca `rust_decimal-1.41.0/src/decimal.rs:475` panikler ("Number exceeds
  maximum value that can be represented"). Panik `FromSql` içinde, `try_get` yakalayamaz;
  release `panic = "abort"` → bütün process ölür. İzole ölçüm (`rustrino.after`, PG 14):
  `SELECT id, n FROM pgtest.public.num_t WHERE id = 6` (n = `1e32`) HTTP'de, pgwire simple ve
  extended protokolde **exit 134**; `numeric[]` içindeki `1e32` de aynı.
- **P01 (sessiz yanlış değer).** rust_decimal en fazla 28 hane taşır; `rescale(20)` sığmayınca
  sessizce daha küçük bir scale bırakır ama mantissa yine kolonun Arrow scale'iyle etiketlenir
  → değer 10^k kat küçülür. Ölçülen: `792281626` → `79228162.6`, `1e19` → `100000000` (1e8),
  `7.9e28` → `790000000`, `999999999999999999.99999999999999999999` → `100000000`;
  `numeric(38,10)` kolonda `1e19` → `1e18`, `1234567890123456789012345678.0123456789` →
  `1234567890123456789.0123456780`. Negatif scale'li kolon (`numeric(2,-3)`, PG 15+) scale 0'a
  zorlanıyordu (`u32::try_from(-3).unwrap_or_default()`) → 1000 kat büyük değer.
- **Şema.** `numeric(50,10)` (precision > 38) ve `numeric(3,5)` (scale > precision, PG 15+)
  geçersiz bir Arrow tipi üretiyordu (builder sessizce `Decimal128(38,10)`'a düşer, batch
  hatası); `numeric(1000)` hiç parse edilemiyordu (`u8`).

**Patch.**
- Yeni `postgres/numeric.rs`: `PgNumeric` binary NUMERIC formatını (`ndigits`, `weight`,
  `sign` 0x0000/0x4000/0xC000 NaN/0xD000 +Inf/0xF000 −Inf, `dscale`, base-10000 haneler) kendi
  `FromSql` impl'iyle parse eder; bozuk her girdi (kısa header, hane sayısı uyuşmazlığı,
  ≥ 10000 hane, geçersiz sign, dscale > 0x3FFF) hata. `to_decimal128(precision, scale)` checked
  `i128` aritmetiğiyle dönüştürür: sığan değer **tam**; hedef scale'den fazla ondalık **half
  away from zero** yuvarlanır (PG'nin kendi numeric yuvarlaması; eski `rescale` da aynı kuralı
  uyguladığından eskiden doğru okunan değerler byte-byte aynı); `dscale` sonrası haneler
  `numeric_recv` gibi kesilir; `|değer| ≥ 10^precision`, NaN, ±Infinity → kolonu ve tipi
  söyleyen hata, ör. `Failed to convert a NUMERIC value of column 'n': value out of range for
  Decimal128(38, 20): it has 33 integer digit(s), at most 18 fit`. Hiçbir yol panik etmez.
- `rows_to_arrow`: NUMERIC / NUMERIC[] kolonun hedef tipi her zaman projected schema'daki
  `Decimal128(p, s)` (yoksa unconstrained `numeric` eşlemesi `(38, 20)`); "ilk satırdan scale"
  tahmini kaldırıldı; geçersiz hedef tip açık hata. NUMERIC[] aynı yoldan (NULL eleman
  destekli); hatalı bir eleman varsa liste builder'a hiçbir şey eklenmez.
- `schema.rs::parse_numeric_type`: precision `u16` (PG 1..=1000), scale `i16`; geçerli Arrow
  tipine eşleme `decimal128_for_numeric_typmod`: `0 ≤ s ≤ p ≤ 38` aynen; negatif scale →
  `Decimal128(p − s, 0)` (tam; pgwire'ın kodlayamadığı negatif-scale Arrow tipi yok); `s > p` →
  `Decimal128(s, s)`; 38'den fazla hane → 38'e tavan, scale korunur. Precision 0 hata.
  Unconstrained `numeric` için `(38, 20)` artık `UNCONSTRAINED_NUMERIC_DECIMAL128` sabiti.
- `use rust_decimal::Decimal` yalnızca testlerde kaldı.

**Tradeoff.**
- Unconstrained `numeric` hâlâ `Decimal128(38, 20)`: 18 tam haneden büyük değer (≥ 1e18) artık
  **sorgu hatası** (eskiden yanlış değer ya da crash). Daha büyük değerleri taşımak tipi
  değiştirmeyi (`Decimal256`/`Utf8`) gerektirir — dashboard'ların gördüğü tip değişir,
  kullanıcı kararı.
- **pgwire (Grafana) sınırı — bu patch'in dışında, deploy öncesi düzeltilmeli.** `arrow-pg 0.13`
  Decimal128'i `rust_decimal` ile kodlar (96-bit mantissa): scale 20'de `|değer| ≥ ~7.92e8`
  olan scalar değer pgwire'da `Numeric value conversion failed` hatası (HTTP'de tam değer).
  Liste kodlayıcısı (`arrow-pg-0.13.0/src/list_encoder.rs:162`) panikleyen
  `Decimal::from_i128_with_scale` kullanır: `SELECT make_array(CAST(1000000000 AS
  DECIMAL(38,20)))` **bugünkü binary'de de** pgwire üzerinden process'i öldürür (exit 134, saf
  SQL, veri gerekmez). Bu patch'ten sonra `array_agg(n)` gibi bir sorgu, eskiden ×10 küçültülmüş
  değer dönen `7.92e8 ≤ |n| < 1e18` aralığında aynı panik yoluna girer (debug build'de
  gözlendi). Düzeltme sunucu tarafında: list encoder'da `try_from_i128_with_scale` + hata.
  **Güncelleme (2026-10-09): giderildi.** `vendor/arrow-pg` Patch 1 (`158866f`) Decimal128/256'yı
  kendi NUMERIC encoder'ıyla (rust_decimal'siz) kodlar. Release binary'de (`bad96c4`, `panic =
  "abort"`) doğrulandı: `SELECT make_array(CAST(1000000000 AS DECIMAL(38,20)))` pgwire'da
  `{1000000000.00000000000000000000}` döner (eskiden exit 134); skaler decimal pgwire text ve
  binary'de tam (`CAST('-123456789012345678.123456789' AS DECIMAL(38,9))` ve en büyük 38 haneli
  tamsayı aynen). Bu paragrafın uyarısı artık geçerli değil; HTTP'deki `200` + kesik gövde notu
  aşağıda geçerli.
- HTTP'de dönüşüm hatası, cevap header'ı gönderildikten sonra oluştuğu için `200` + kesik gövde
  (`[`) olarak görünür ve log "query ok" der (mevcut sunucu davranışı, bu patch'in dışında);
  pgwire düzgün `ERROR` döner.
- Projected schema olmadan çağrılan `rows_to_arrow` (Rustrino'da kullanılmayan yol) artık
  `(38, 20)` kullanır (eskiden ilk satırın scale'i, ilk satır NULL ise 0).

**Test.** Patch 7–10 için koşulan komut (2026-10-09, sonuç `124 passed; 0 failed`; bu makinede
OpenSSL başlıkları için önce `source <scratch>/env_cache.sh`):

    cd vendor/datafusion-table-providers
    RUSTUP_TOOLCHAIN=stable CARGO_TARGET_DIR=<scratch>/vtarget \
      cargo test -p datafusion-table-providers --features postgres,federation --lib --locked --offline

Yeni testler (`postgres::numeric::tests`,
`postgres::schema::tests`): `numeric_real_postgres_wire_values_convert_exactly_or_fail_loudly`
(PG 14.24 `numeric_send` byte'ları), `numeric_rounds_half_away_from_zero_when_scaling_down`,
`numeric_errors_name_the_problem_and_the_arrow_type`, `numeric_malformed_wire_is_an_error`,
`numeric_decode_never_panics_on_any_wire_bytes_or_target` (~28 bin girdi × 13 hedef,
`catch_unwind`), `numeric_random_valid_encodings_match_an_independent_string_oracle` (30.000
rastgele geçerli kodlama, string aritmetiğiyle bağımsız oracle),
`numeric_array_elements_convert_exactly_with_nulls`,
`numeric_array_out_of_range_or_nan_element_is_an_error_not_a_panic`,
`numeric_negative_scale_column_keeps_magnitude`,
`numeric_typmods_map_to_a_valid_decimal128_of_the_right_magnitude`. Fix'ten önce (test
adapter'ı eski arm'ın birebir kopyası: `Decimal::from_sql` + `rescale` + `mantissa`; eski şema
eşlemesi) o anki 9 testin 9'u da düştü (1e32/1e100 panik, 792281626 → 79228162.6, 1e19 → 1e8
...); sonradan eklenen `numeric_malformed_wire_is_an_error` dahil son test seti eski decode
mantığına karşı yeniden koşuldu: 9 NUMERIC testinden 8'i düştü (negatif-scale testini şema
düzeltmesi tek başına geçiriyor). Mutasyon kontrolü: 13 fix noktasının her biri tek başına geri
alınınca en az bir test düşüyor.

## Patch 8 — `db_connection_pool/dbconnection/postgresconn.rs`: partitioned tablo boş şemayla kaydediliyordu (P06, 2026-10-09)

**Sorun.** `TABLES_QUERY` `relkind IN ('r','v','m','p')` listeliyordu ama `SCHEMA_QUERY`
`('r','v','m')` ile filtreliyordu: partitioned parent (`relkind = 'p'`) tablo olarak kayıtlı,
kolonları **yok**. İzole ölçüm: `SELECT id FROM pgtest.public.part_p` → `Schema error: No field
named id`; `count(*)` → `Internal error: Physical input schema ... (physical) 1 vs (logical) 0`.
Zaman serisi tenant verisinde partitioning yaygın.

**Patch.** Tek `table_relkinds!()` macro'su (`('r','v','m','p')`); iki sorgu da `concat!` ile onu
kullanır — artık birbirinden ayrışamazlar.

**Tradeoff.** Davranış yalnızca `'p'` için değişti: parent artık gerçek kolonlarıyla gelir ve
bütün partition'ları tarar (partition'ın kendisi zaten `'r'` olarak listeleniyordu). Foreign
table (`'f'`) iki sorguda da yok (değişmedi).

**Test.** Komut Patch 7'deki. `postgresconn::tests::schema_query_covers_every_relkind_that_tables_query_lists`
(fix'ten önce: `["m", "r", "v"] != ["m", "p", "r", "v"]`). İzole uçtan uca: range-partitioned
`part_p` (3 satır) önce hata, sonra `count = 3`, `id = 1, 2, 3` (HTTP ve pgwire).

## Patch 9 — `sql_provider_datafusion/mod.rs`: SQL'e clause eklerken literal bozulması ve UTF-8 panik (NEW-2 + P11, 2026-10-09)

**Sorun.** `insert_where_clause`, `SqlExec::fetch`, `with_fetch` ve `try_pushdown_sort`,
` LIMIT ` / ` WHERE ` / ` ORDER BY `'u `sql.to_uppercase()` içinde arayıp bulunan byte
offset'ini **orijinal** string'e uyguluyordu:

- `to_uppercase` byte uzunluğunu korumaz (`ı` → `I` −1, `ß` → `SS` +1, `ǰ` → `J̌` +1,
  `ﬁ` → `FI` −1): offset kayar; çok baytlı bir karakterin ortasına düşerse `&sql[..pos]`
  panikler → `panic = "abort"` ile process ölür. İzole ölçüm (`rustrino.after`):
  `SELECT id FROM pgtest.public.lit_t WHERE name = 'xı LIMIT y' ORDER BY id` → **exit 134**
  (HTTP ve pgwire; panik `mod.rs:618`, `try_pushdown_sort`); `'ﬁ LIMIT 2'` aynı. Kayma bir
  karakter sınırına denk gelince sessiz yanlış SQL: `SELECT id FROM (SELECT id FROM lit_t WHERE
  name = 'ılık' LIMIT 3) s ORDER BY id` → PG'ye `... = 'ılık ORDER BY id ASC NULLS LAST') LIMIT 3`
  gitti, 0 satır (doğrusu 1).
- Arama tırnakları bilmiyordu: literal ya da quoted identifier içindeki ` LIMIT ` clause
  sanılıyordu: `WHERE name = 'x LIMIT y' ORDER BY id` → `'x ORDER BY id ASC NULLS LAST LIMIT y'`
  (sessiz yanlış filtre, 0 satır; HTTP ve pgwire).

**Patch.** Tek, küçük bir locator (`find_clause_keywords`): orijinal byte'lar üzerinde ASCII
case-insensitive eşleşme; keyword'ün önünde, arkasında (ve `ORDER`/`BY` arasında) ASCII
whitespace; tek tırnaklı literal, çift tırnaklı identifier, `--` ve iç içe `/* */` yorumları
atlanır; yalnız parantez derinliği 0 sayılır ("son LIMIT" = son derinlik-0 LIMIT). Dönen
offset'ler her zaman bir ASCII whitespace byte'ı (char boundary). Kesmeler
`split_at_checked` / `str::get` ile; olmazsa pushdown yapılmaz (`insert_where_clause` → `None`
→ bütün filtreler `PushedDown::No`; sort → `Unsupported`; `with_fetch`/`fetch` → `None`): panik
yok, yanlış SQL yok. Repo taraması (`grep -rn "to_uppercase()\|to_lowercase()"` vendor
`core/src` + `crates/*/src`, 18 yer): büyük/küçük harf kopyasında bulunan bir offset'i orijinal
string'e uygulayan başka yer yok (diğerleri tam-string karşılaştırma ya da kopyanın kendisini
kesiyor).

**Tradeoff.** `E'...'` ve dollar-quoted (`$$...$$`) string'ler tanınmaz (DataFusion unparser
üretmiyor). Sondaki bir `--` yorumundan sonra yapılan ekleme yorumun içine düşer (unparser yorum
üretmiyor). `fetch` eskisi gibi son LIMIT'ten sonraki **bütün** kuyruğu sayı olarak okur:
kuyrukta yorum varsa `None` (eskiden yorumdaki sayı). Tırnak içindeki ikili tırnak (`''`, `""`)
özel durum gerektirmez (kapat + hemen yeniden aç = aynı byte'lar tırnak içinde).

**Test.** Komut Patch 7'deki. `sql_provider_datafusion::tests::clause_locator_tests`: 4 karakterizasyon testi (17
ASCII şekil; fix'ten önce de sonra da geçer), `keyword_inside_a_string_literal_is_not_a_clause_boundary`,
`keyword_inside_a_quoted_identifier_is_not_a_clause_boundary`,
`keyword_inside_a_comment_is_not_a_clause_boundary`, `keywords_in_a_subquery_are_ignored`,
`length_changing_case_folds_in_literals_do_not_move_the_splice` (ı ß ǰ ﬁ 日 😀),
`multibyte_text_directly_before_a_keyword_never_panics`,
`mutation_sweep_never_panics_and_never_rewrites_a_literal` (11 tohum, her char sınırına 9 ekleme
+ ≤ 12 karakterlik silmeler, 12.740 varyant; fix'ten önce 139 panik + 6.534 literal bozulması)
ve `locator_matching_rules`. Var olan 6 `insert_where_clause` testi `Option` dönüşüne uyarlandı
(aynı string'ler). Mutasyon kontrolü: dört çağrı noktası ve locator'ın dört kuralı tek tek geri
alınınca her biri en az bir testi düşürüyor.

## Patch 10 — `sql/arrow_sql_gen/postgres.rs`: NULL eleman içeren dizi kolonu bütün sorguyu düşürüyordu (P07, 2026-10-09)

**Sorun.** `handle_primitive_array_type!` bir dizi hücresini `Option<Vec<T>>` olarak decode
ediyordu; `{1,NULL,3}` gibi tek bir NULL eleman `tokio-postgres`'te "a Postgres value was
`NULL`" hatası verir ve bütün sorgu `Failed to get a row value for _int4: error deserializing
column 1` ile düşer. Etkilenen arm'lar: `int2[]`, `int4[]`, `int8[]`, `oid[]`, `float4[]`,
`float8[]`, `text[]`, `bool[]`, `bytea[]`; tarama aynı hatayı `_geometry`/`_geography`
arm'ında da buldu. İzole ölçüm (`rustrino.after`): NULL elemanlı dokuz kolonun hepsi HTTP'de
kesik gövde (`[`); pgwire'da (`int4[]` ile denendi) `error deserializing column 1`.

**Patch.** `type ArrayCell<T> = Option<Vec<Option<T>>>` ve `append_list_cell(builder, cell)`:
NULL eleman Arrow listesinde null item olur (şemadaki list item zaten `nullable`), NULL dizi null
liste. Macro ve geometry arm'ı ikisini birlikte kullanır (decode tipi helper'ın imzasına bağlı,
biri tek başına geri alınamaz). NUMERIC[] zaten `Option` eleman kullanıyordu (Patch 7).

**Tradeoff.** Yok: NULL içermeyen diziler aynı çıkar; çok boyutlu diziler eskisi gibi hata.

**Test.** Komut Patch 7'deki. Arm başına bir test (`postgres::tests::{int2,int4,int8,oid,float4,float8,text,bool,
bytea,geometry}_array_with_null_element`): `array_send` byte'larıyla `{a, NULL, b}` ve ardından
NULL dizi. Fix'ten önce (eski `Option<Vec<T>>` tipiyle) 10'u da "a Postgres value was `NULL`"
ile düştü. İzole uçtan uca: `arr_t` (NULL elemanlı 9 dizi kolonu) önce 9 hata, sonra `[1,null,3]`
vb. (HTTP, pgwire simple ve extended).

## Upstream'a alma planı

Faz 6 (Quickwit native DataFusion entegrasyonu olgunlaşana kadar) bu vendor
kalıcı; eğer upstream'de `verify_postgres_config`'i opsiyonel yapan bir flag
açılırsa (issue/PR açılabilir), vendor kaldırılıp doğrudan crate kullanılır.

## Yenileme

Yeni sürüm (örn. v0.12) gelince:
1. `vendor/datafusion-table-providers/` sil.
2. `tar -xzf datafusion-table-providers-v0.12.tar.gz` ile yeniden kopyala
   (sadece `core/`, `Cargo.toml`, `LICENSE`, `README.md`, `Makefile`, `rust-toolchain.toml`
   yeterli; `python/`, `benches/` atılır).
3. Bu dosyadaki **10** patch'i yeniden uygula:
   - `core/src/util/ns_lookup.rs` no-op (Patch 1)
   - `core/src/postgres.rs:257` + `postgresconn.rs:210` UnsupportedTypeAction::String (Patch 2)
   - `core/src/sql/sql_provider_datafusion/{expr,mod}.rs` regex pushdown disable (Patch 3)
   - `core/src/sql/sql_provider_datafusion/federation.rs` array-subscript parens fix (Patch 4)
   - `core/src/sql/sql_provider_datafusion/mod.rs` LikeExpr/ScalarFunctionExpr pushdown,
     `pushdown-ext` feature-gated in `core/Cargo.toml` (Patch 5)
   - `core/src/sql/arrow_sql_gen/postgres.rs` `append_composite_row`/`append_enum_value`
     + `handle_composite_type(s)!` (Patch 6)
   - `core/src/sql/arrow_sql_gen/postgres/numeric.rs` (yeni dosya, `PgNumeric`) +
     `postgres.rs` NUMERIC/NUMERIC[] arm'ları + `schema.rs` `parse_numeric_type` (Patch 7)
   - `core/src/sql/db_connection_pool/dbconnection/postgresconn.rs` `table_relkinds!()` (Patch 8)
   - `core/src/sql/sql_provider_datafusion/mod.rs` `find_clause_keywords` ve dört çağrı
     noktası (Patch 9)
   - `core/src/sql/arrow_sql_gen/postgres.rs` `ArrayCell`/`append_list_cell` +
     `handle_primitive_array_type!` + `_geometry` arm'ı (Patch 10)
4. `cargo build`.

Patch birkaç dosyada, hepsi küçük diff'ler → tek tek re-apply kolay.
