# RUSTRINO_PATCH

Bu vendor kopya `arrow-pg v0.13.0` (crates.io; datafusion-postgres 0.16.0'ın pgwire sonuç
encoder'ı ve bind-parametre decoder'ı; https://github.com/datafusion-contrib/datafusion-postgres,
`arrow-pg/`, git `a958f1f`) kaynağıdır: registry'deki `arrow-pg-0.13.0` dizininin birebir kopyası
(`.crate` sha256 `34ec6f5d…`, kök `Cargo.lock`'taki checksum) + aşağıdaki patch + `offline-tests/`
(yalnız test koşturucu). Kök `Cargo.toml`: `[patch.crates-io] arrow-pg = { path = "vendor/arrow-pg" }`.
`Cargo.toml`, `Cargo.lock`, `README.md` değişmedi (`Cargo.toml.orig` kök `.gitignore`'daki `*.orig`
yüzünden git'e girmez).

## Patch 1 — pgwire encoder/decoder'da process'i öldüren panic'ler ve sessiz yanlış değerler (2026-10-09)

**Sorun.** Release profili `panic = "abort"`: pgwire sorgu yolundaki her panic bütün process'i
öldürür. İzole ölçüm (`rustrino.after`, release; kimlik doğrulama ve tablo gerekmez), **exit 134**:
- `SELECT make_array(CAST(1000000000 AS DECIMAL(38,20)))` ve büyük decimal `array_agg`
  (`list_encoder.rs` `Decimal::from_i128_with_scale`: rust_decimal 96-bit mantissa, scale ≤ 28).
- `SELECT named_struct('a', CAST(1000000000 AS DECIMAL(38,20)))`, `named_struct('a',
  arrow_cast(1.5, 'Float16'))` (`struct_encoder.rs` iki `.unwrap()`: alanın her hatası panic).
- `arrow_cast(make_array(1,2,3), 'LargeList(Int64)')` / `'FixedSizeList(3, Int64)'`
  (`encoder.rs` üç liste türünü de `ListArray`'e downcast + `unwrap`).
- Extended protocol bind parametresi: binary NUMERIC `1e32` (rust_decimal `from_sql`), 16 bayttan
  kısa binary INTERVAL veya INTERVAL[] elemanı (pg_interval_2 `bytes::Buf::get_i64`).
Sessiz yanlış değer: NUMERIC parametre `123.45` → `1.23` (`to_i128()` kesri atar); NULL interval →
`00:00:00`; `Duration(Second)` i64::MAX → `-00:00:01`, interval parametresi µs×1000 taşması (release'te
wrap, debug'da panic). Gereksiz hata: Decimal128 skaler |değer| ≥ 2^96 (DECIMAL(38,20)'de ≥ ~7.92e8),
scale > 28, her negatif scale (`*s as u32` → "Scale 4294967293 ..."), Decimal256 hiç ("Unsupported
Datatype") — HTTP bunların hepsini tam döndürüyor.

**Patch.**
- Yeni `src/numeric.rs`, `PgNumeric`: Arrow mantissa'nın (i128/i256) ondalık hanelerinden tam
  NUMERIC. Text = numeric_out (tam olarak `max(scale,0)` ondalık hane); binary = rust_decimal'in
  `ToSql` düzeni (sıfır: ndigits 0/weight 0/dscale 0; nokta 10000'lik hane sınırında; sondaki sıfır
  haneler yalnız nokta sonrasında atılır), yani rust_decimal'in tutabildiği her değer **byte-byte
  aynı**. Negatif scale = sondaki sıfırlar, dscale 0. Panik edebilen işlem yok.
- `numeric.rs` `NumericParam` (datafusion feature): binary NUMERIC parametresi kendi parser'ıyla
  (numeric_recv gibi dscale altı kesilir; NaN/±Inf, hane ≥ 10000, uzunluk/sign/dscale hatası → hata;
  ≤ 38 hane tam; sığmak için yalnız sondaki kesir sıfırları atılır). Text parametre eskisi gibi
  rust_decimal parser'ıyla (sözdizimi ve aralık aynı), dönüşüm `mantissa()/scale()` ile tam.
- `encoder.rs`: Decimal128/Decimal256 → `PgNumeric`; Interval arm'larına NULL kontrolü;
  `Duration` s/ms → `duration_to_micros` (checked, 22008); liste türleri kendi array tiplerine.
- `list_encoder.rs`: Decimal128/Decimal256 listeleri `PgNumeric`; Duration listeleri checked; PG tipi
  array değilse hata (postgres-types'ın `expected array type` paniği yerine).
- `struct_encoder.rs`: `.unwrap()` → `?` (iki yer). `datatypes.rs`: Decimal256 → NUMERIC/NUMERIC[].
- `datatypes/df.rs`: NUMERIC → `NumericParam`; INTERVAL/INTERVAL[] → `IntervalParam` (16 bayt kontrolü)
  + `interval_param_nanos` (checked). `error.rs`: `user_error(sqlstate, mesaj)`.

**Tradeoff.**
- Davranış değişiklikleri (hepsi çökme/yanlış değer/gereksiz hata → tam değer veya temiz hata):
  büyük ve yüksek-scale decimal, negatif scale, Decimal256, LargeList/FixedSizeList artık değer döner;
  NULL interval NULL; taşan Duration ve interval parametresi 22008 hatası; NUMERIC parametre tam
  (eskiden kesirli kısmı yok); struct alan hatası sorgu hatası.
- Binary NUMERIC'te sıfır her scale'de dscale 0 ile gider; tamsayı kısmındaki sıfır 10000'lik haneler
  atılmaz (rust_decimal düzeni, PG'den farklı ama değer aynı) — byte uyumu için bilerek korundu.
- Değişmeyenler (panic değil, rapor edildi): chrono aralığı dışı timestamp/date/time hâlâ NULL;
  iç içe liste/map/union/dictionary eleman arm'ları (tip eşlemesi zaten reddediyor) yer tutucu metin;
  pg_interval_2 `postgres_verbose`/`sql_standard` stillerinde days = i32::MIN negasyonu (debug panic,
  release yanlış metin); `rust_decimal` text parametre aralığı (28 hane).
- **Açık kalan (bu patch'te yok):** pgwire `Format::format_for` Bind mesajındaki format kodlarını
  sınır kontrolsüz indeksliyor; sütun/parametre sayısından az kod (ör. 3 sütuna 2 sonuç format kodu)
  bugünkü binary'de exit 134. Düzeltme taslağı test edilmedi, vendor'a girmedi.

**Test.** Vendor kendi başına offline çözümlenemiyor (opsiyonel postgis bağımlılıkları cache'te yok)
ve cargo dev-dependency'li üye-olmayan paketi test etmiyor; bu yüzden `offline-tests/` aynı kaynakları
(`../src/lib.rs`, unit testler dahil) `arrow`+`datafusion` feature'larıyla derler:

    cd vendor/arrow-pg/offline-tests
    cp ../../../Cargo.lock .
    RUSTUP_TOOLCHAIN=stable CARGO_TARGET_DIR=<scratch> cargo test --offline --lib -- --test-threads=1

Sonuç (2026-10-09): `29 passed; 0 failed` (7 upstream + 3 `numeric` + 19 `rustrino_patch_tests`).
`src/rustrino_patch_tests.rs` yalnız public API'yi (`encode_value`, `encode_list`,
`field_into_pg_type`, `deserialize_parameters`, pgwire `DataRowEncoder`) kullanır; aynı dosya patch'siz
kaynakla koşuldu: 2 karakterizasyon testi (rust_decimal ile byte-byte eşitlik, diğer tiplerin text
çıktısı) ve text-parametre panik taraması önce de geçer, kalan 16 test öngörülen nedenle düşer (liste
decimal paniği, struct `unwrap` paniği, `Option::unwrap()` liste downcast, `expected array type`,
Duration taşma paniği, `advance out of bounds`, 813 panikleyen NUMERIC parametre girdisi, kesirsiz
parametreler, NULL interval `00:00:00`, ...). Mutasyon kontrolü: 29 mutant, 28'i en az bir isimli
testi düşürüyor; sağ kalan M27 (tamsayı-hane erken sınırı) eşdeğer mutant, yalnız bellek sınırı.

## Patch 2 — Bind'deki format-kodu sayısı: eksik kodlarda process'i öldüren indeks paniği (2026-10-09)

**Sorun.** `Bind` mesajı sonuç kolonları ve parametreler için 0, 1 ya da kolon/parametre başına bir
format kodu taşıyabilir. pgwire 0.38.3 bunun dışındaki her sayıyı `Format::Individual(codes)` yapar ve
`Format::format_for(idx)` (`pgwire-0.38.3/src/api/portal.rs:66`, `fv[idx]`) sınır denetimi yapmadan
indeksler: kolon sayısından az sonuç format kodu (F01) ya da parametre sayısından az parametre format
kodu (F02) ilk eksik indekste panikler; release profilinde bu **bütün process'in** ölümüdür, kimlik
doğrulama ve tablo gerekmez, tek bir hazırlanmış `Bind` yeter. arrow-pg bu çağrıya iki yerden varır:
`datatypes.rs::arrow_schema_to_pg_fields` (sonuç formatları) ve `datatypes/df.rs::deserialize_parameters`
(`portal.parameter(i)`).

**Patch.** `too_few_format_codes(format, count)` yardımcısı: `Format::Individual(codes)` ve `codes.len() <
count` ise kod sayısını döner. İki çağrı yeri bunu `RUSTRINO PATCH` yorumuyla denetler ve PostgreSQL'in
kendi cevabını verir: SQLSTATE `08P01` (protocol_violation), "bind message has N result formats but query
has M columns" / "... N parameter formats but M parameters". Fazla kodlar eskisi gibi yok sayılır; 0 ve 1
kod (Unified) ve tam sayı (Individual) davranışı değişmez.

**Tradeoff.** Hatalı Bind artık hata döner (eskiden process ölürdü); geçerli istemciler etkilenmez.
`Format::format_for`'u pgwire içinde düzeltmek pgwire'ı vendor'lamayı gerektirirdi (bu patch'in kapsamı dışı).

**Test.** `rustrino_patch_tests::bind_with_too_few_result_format_codes_is_a_protocol_error_not_a_panic`
ve `...parameter_format_codes...`: patch'siz kaynakla ikisi de düşer (`result format codes [0, 0] for 3
columns must be 08P01`; parametre testi 08P01 yerine panik), patch'le geçer; kontrol girdileri (0/1/tam/fazla
kod) iki halde de geçer. Süreç düzeyi: ham extended-protocol istemcisi (`--rfmt 0,0` ve `--pfmt 0,0`, 3
kolon/parametre) sunucuyu patch'siz halde panik hattına düşürür, patch'le `ERROR 08P01` döner ve aynı
instance sonraki sorguya cevap verir.

## Yenileme

Yeni sürümde: dizini yeniden kopyala, `src/numeric.rs` ve `src/rustrino_patch_tests.rs`'i taşı,
`RUSTRINO PATCH` yorumlu yerleri (`encoder.rs`, `list_encoder.rs`, `struct_encoder.rs`,
`datatypes.rs`, `datatypes/df.rs`, `error.rs`, `lib.rs`) yeniden uygula, `offline-tests/` ile koş.
