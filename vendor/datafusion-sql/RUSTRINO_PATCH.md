# RUSTRINO_PATCH

Bu vendor kopya `datafusion-sql v53.1.0`
(https://github.com/apache/datafusion) kaynağıdır.
Sadece **tek** yerde patch'lenmiştir.

## Patch — `src/unparser/expr.rs`

**Sorun.** `array_element_to_sql` fonksiyonu `list_element(regexp_match(...), 1)`
ifadesini unparsing yaparken `regexp_match(labels, pattern)[1]` üretiyor.
Postgres bu syntax'ı reddediyor (SQLSTATE 42601) çünkü array subscript için
fonksiyon çağrısı parantez içinde olmalı: `(regexp_match(labels, pattern))[1]`.

**Etki.** `view_alerts_pg_rustrino` CTE içindeki label extraction ifadeleri
DataFusion federation ile Postgres'e push edilince SQL parse hatası alıyordu.
Mid-stream truncation (200+chunked header, IncompleteRead) görünüyordu.
Alarms / an alarm-history dashboard dashboard'ları etkileniyordu (D-19).

**Patch.**
- `array_element_to_sql` içinde `array` ifadesi `Function | BinaryOp | Case | Cast`
  varyantlarından biriyse `ast::Expr::Nested(Box::new(array))` ile sarmala.
- Bu parantez ekler: `func(...)[idx]` → `(func(...))[idx]`.
- Basit sütun (`Identifier`) ve literal ifadeler etkilenmez.
