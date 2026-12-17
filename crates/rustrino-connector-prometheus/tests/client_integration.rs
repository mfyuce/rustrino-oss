//! `PrometheusClient` mockito entegrasyon testi — `/api/v1/query` ve
//! `/api/v1/query_range` yanıt parse'ı + label `__name__` ayrıştırması.

use std::sync::Arc;
use std::time::Duration;

use rustrino_connector_prometheus::{PromData, PromInstantTvf, PrometheusClient};

#[tokio::test]
async fn instant_vector_parses() {
    let mut server = mockito::Server::new_async().await;
    let m = server
        .mock("GET", "/api/v1/query")
        .match_query(mockito::Matcher::UrlEncoded("query".into(), "up".into()))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(
            r#"{
              "status":"success",
              "data":{
                "resultType":"vector",
                "result":[
                  {
                    "metric":{"__name__":"up","job":"prometheus","instance":"localhost:9090"},
                    "value":[1735689600.5,"1"]
                  }
                ]
              }
            }"#,
        )
        .create_async()
        .await;

    let client = PrometheusClient::new(
        &server.url(),
        Duration::from_secs(2),
        Duration::from_secs(5),
    )
    .unwrap();

    let data = client.instant_query("up", None).await.unwrap();
    match data {
        PromData::Vector(entries) => {
            assert_eq!(entries.len(), 1);
            assert_eq!(
                entries[0].metric.get("__name__").map(String::as_str),
                Some("up")
            );
            assert_eq!(
                entries[0].metric.get("job").map(String::as_str),
                Some("prometheus")
            );
        }
        other => panic!("vector bekleniyordu, got {other:?}"),
    }
    m.assert_async().await;
}

#[tokio::test]
async fn range_matrix_parses() {
    let mut server = mockito::Server::new_async().await;
    server
        .mock("GET", "/api/v1/query_range")
        .match_query(mockito::Matcher::Any)
        .with_status(200)
        .with_body(
            r#"{
              "status":"success",
              "data":{
                "resultType":"matrix",
                "result":[
                  {
                    "metric":{"__name__":"http_requests_total","method":"GET"},
                    "values":[[1700000000,"10"],[1700000015,"12"],[1700000030,"15"]]
                  }
                ]
              }
            }"#,
        )
        .create_async()
        .await;

    let client = PrometheusClient::new(
        &server.url(),
        Duration::from_secs(2),
        Duration::from_secs(5),
    )
    .unwrap();

    let data = client
        .range_query("http_requests_total", 1700000000.0, 1700000030.0, "15s")
        .await
        .unwrap();

    match data {
        PromData::Matrix(entries) => {
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].values.len(), 3);
        }
        other => panic!("matrix bekleniyordu, got {other:?}"),
    }
}

#[tokio::test]
async fn instant_query_with_time_param() {
    let mut server = mockito::Server::new_async().await;
    let m = server
        .mock("GET", "/api/v1/query")
        .match_query(mockito::Matcher::AllOf(vec![
            mockito::Matcher::UrlEncoded("query".into(), "up".into()),
            mockito::Matcher::UrlEncoded("time".into(), "1700000000".into()),
        ]))
        .with_status(200)
        .with_body(r#"{"status":"success","data":{"resultType":"vector","result":[]}}"#)
        .create_async()
        .await;

    let client = PrometheusClient::new(
        &server.url(),
        Duration::from_secs(2),
        Duration::from_secs(5),
    )
    .unwrap();

    let data = client
        .instant_query("up", Some(1_700_000_000.0))
        .await
        .unwrap();
    match data {
        PromData::Vector(entries) => assert!(entries.is_empty()),
        other => panic!("empty vector bekleniyordu, got {other:?}"),
    }
    m.assert_async().await;
}

#[tokio::test]
async fn error_status_propagates() {
    let mut server = mockito::Server::new_async().await;
    server
        .mock("GET", "/api/v1/query")
        .match_query(mockito::Matcher::Any)
        .with_status(200)
        .with_body(r#"{"status":"error","errorType":"bad_data","error":"invalid PromQL"}"#)
        .create_async()
        .await;

    let client = PrometheusClient::new(
        &server.url(),
        Duration::from_secs(2),
        Duration::from_secs(5),
    )
    .unwrap();

    let err = client.instant_query("rate(up[", None).await.unwrap_err();
    let msg = format!("{err}");
    assert!(
        msg.contains("invalid PromQL") || msg.contains("error"),
        "expected error msg, got: {msg}"
    );
}

#[tokio::test()]
async fn scalar_result_emits_single_row_through_tvf() {
    // Prometheus `time()` / `scalar(...)` çıktıları `resultType:scalar`.
    // Şimdi prom_instant TVF bu durumu metric_name=null + labels="{}"
    // ile tek satıra map eder.
    use datafusion::arrow::array::Array;
    use datafusion::prelude::SessionContext;
    let mut server = mockito::Server::new_async().await;
    let _m = server
        .mock("GET", "/api/v1/query")
        .match_query(mockito::Matcher::UrlEncoded(
            "query".into(),
            "time()".into(),
        ))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(
            r#"{"status":"success","data":{"resultType":"scalar","result":[1700000000.5,"42.5"]}}"#,
        )
        .create_async()
        .await;

    let client = PrometheusClient::new(
        &server.url(),
        Duration::from_secs(2),
        Duration::from_secs(5),
    )
    .unwrap();
    let ctx = SessionContext::new();
    ctx.register_udtf(
        "prom_instant",
        Arc::new(PromInstantTvf::new(Arc::new(client))),
    );

    let df = ctx
        .sql("SELECT metric_name, labels, timestamp, value FROM prom_instant('time()')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    assert_eq!(df.len(), 1);
    let batch = &df[0];
    assert_eq!(batch.num_rows(), 1, "scalar tek satır vermeli");
    let name = batch
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .unwrap();
    assert!(name.is_null(0), "metric_name null olmalı");
    let labels = batch
        .column(1)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .unwrap();
    assert_eq!(labels.value(0), "{}");
    let ts = batch
        .column(2)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Float64Array>()
        .unwrap();
    assert!((ts.value(0) - 1700000000.5).abs() < 1e-6);
    let value = batch
        .column(3)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Float64Array>()
        .unwrap();
    assert!((value.value(0) - 42.5).abs() < 1e-6);
}

#[tokio::test()]
async fn metric_name_eq_filter_is_pushed_into_pure_matcher_query() {
    // R09a: kullanıcı PromQL'i `{job="api"}` ve `WHERE metric_name='up'`
    // → augmented query `{__name__="up", job="api"}`. mockito query
    // string'i `query=` olarak görür (URL-decode ile).
    use datafusion::prelude::SessionContext;
    let mut server = mockito::Server::new_async().await;
    let m = server
        .mock("GET", "/api/v1/query")
        .match_query(mockito::Matcher::UrlEncoded(
            "query".into(),
            r#"{__name__="up", job="api"}"#.into(),
        ))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(
            r#"{"status":"success","data":{"resultType":"vector","result":[
                {"metric":{"__name__":"up","job":"api"},"value":[1700000000.0,"1"]}
            ]}}"#,
        )
        .expect(1)
        .create_async()
        .await;

    let client = PrometheusClient::new(
        &server.url(),
        Duration::from_secs(2),
        Duration::from_secs(5),
    )
    .unwrap();
    let ctx = SessionContext::new();
    ctx.register_udtf(
        "prom_instant",
        Arc::new(PromInstantTvf::new(Arc::new(client))),
    );

    let df = ctx
        .sql(r#"SELECT count(*) AS c FROM prom_instant('{job="api"}') WHERE metric_name = 'up'"#)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let arr = df[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .unwrap();
    assert_eq!(arr.value(0), 1);
    m.assert_async().await;
}

#[tokio::test()]
async fn metric_name_eq_filter_skipped_for_non_pure_matcher_query() {
    // PromQL `up` (metric selector) augmentation atlanır → orijinal
    // query gönderilir; downstream metric_name = 'up' filter'ı yine
    // DataFusion'da uygulanır.
    use datafusion::prelude::SessionContext;
    let mut server = mockito::Server::new_async().await;
    let m = server
        .mock("GET", "/api/v1/query")
        .match_query(mockito::Matcher::UrlEncoded("query".into(), "up".into()))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(
            r#"{"status":"success","data":{"resultType":"vector","result":[
                {"metric":{"__name__":"up","instance":"a"},"value":[1700000000.0,"1"]},
                {"metric":{"__name__":"up","instance":"b"},"value":[1700000000.0,"0"]}
            ]}}"#,
        )
        .expect(1)
        .create_async()
        .await;

    let client = PrometheusClient::new(
        &server.url(),
        Duration::from_secs(2),
        Duration::from_secs(5),
    )
    .unwrap();
    let ctx = SessionContext::new();
    ctx.register_udtf(
        "prom_instant",
        Arc::new(PromInstantTvf::new(Arc::new(client))),
    );

    let df = ctx
        .sql("SELECT count(*) AS c FROM prom_instant('up') WHERE metric_name = 'up'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let arr = df[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .unwrap();
    assert_eq!(arr.value(0), 2);
    m.assert_async().await;
}

#[tokio::test()]
async fn labels_like_pattern_pushed_into_pure_matcher_query() {
    // R09a: kullanıcı PromQL'i `{}` (boş matcher) ve `WHERE labels LIKE
    // '%"job":"api"%'` → augmented `{job="api"}`.
    use datafusion::prelude::SessionContext;
    let mut server = mockito::Server::new_async().await;
    let m = server
        .mock("GET", "/api/v1/query")
        .match_query(mockito::Matcher::UrlEncoded(
            "query".into(),
            r#"{job="api"}"#.into(),
        ))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(
            r#"{"status":"success","data":{"resultType":"vector","result":[
                {"metric":{"__name__":"up","job":"api"},"value":[1700000000.0,"1"]}
            ]}}"#,
        )
        .expect(1)
        .create_async()
        .await;

    let client = PrometheusClient::new(
        &server.url(),
        Duration::from_secs(2),
        Duration::from_secs(5),
    )
    .unwrap();
    let ctx = SessionContext::new();
    ctx.register_udtf(
        "prom_instant",
        Arc::new(PromInstantTvf::new(Arc::new(client))),
    );

    let df = ctx
        .sql(r#"SELECT count(*) AS c FROM prom_instant('{}') WHERE labels LIKE '%"job":"api"%'"#)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let arr = df[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .unwrap();
    assert_eq!(arr.value(0), 1);
    m.assert_async().await;
}

#[tokio::test()]
async fn prom_instant_null_time_arg_uses_default() {
    // R09a paritesi: pozisyonel arg sırasında time'ı atlamak için
    // SQL `NULL` literal'i. `prom_instant('up', NULL)` time param
    // göndermeden default'a (sunucu now()) düşer.
    use datafusion::prelude::SessionContext;
    let mut server = mockito::Server::new_async().await;
    // mock query'i sadece `query=up` kısmıyla eşleştir; `time=` arg'ı
    // gönderilmemeli. UrlEncoded matcher var olmayan key'i tolere
    // etmez ama bizim mock sadece `query` URL-encoded eşliyor; ek
    // param'lar (varsa) gelirse mockito reddeder. Yani `time` yok
    // doğrulaması bu mock match'iyle netleşir.
    let m = server
        .mock("GET", "/api/v1/query")
        .match_query(mockito::Matcher::Regex("^query=up$".into()))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(
            r#"{"status":"success","data":{"resultType":"vector","result":[
                {"metric":{"__name__":"up"},"value":[1700000000.0,"1"]}
            ]}}"#,
        )
        .expect(1)
        .create_async()
        .await;

    let client = PrometheusClient::new(
        &server.url(),
        Duration::from_secs(2),
        Duration::from_secs(5),
    )
    .unwrap();
    let ctx = SessionContext::new();
    ctx.register_udtf(
        "prom_instant",
        Arc::new(PromInstantTvf::new(Arc::new(client))),
    );

    let df = ctx
        .sql("SELECT count(*) AS c FROM prom_instant('up', NULL)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let arr = df[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .unwrap();
    assert_eq!(arr.value(0), 1);
    m.assert_async().await;
}

#[tokio::test()]
async fn prom_query_null_args_use_defaults() {
    // prom_query'nin start/end/step arg'ları NULL ile default'a düşer
    // (server now-1h, now, "15s"). Reqwest client `query=...&start=...&
    // end=...&step=15s` sırasını koruyor; regex ile shape doğrulanır
    // (start/end değerleri runtime now() bağlı, sayı match'i `\d+(\.\d+)?`).
    use rustrino_connector_prometheus::PromRangeTvf;

    use datafusion::prelude::SessionContext;
    let mut server = mockito::Server::new_async().await;
    let m = server
        .mock("GET", "/api/v1/query_range")
        .match_query(mockito::Matcher::Regex(
            r#"^query=up&start=\d+(\.\d+)?&end=\d+(\.\d+)?&step=15s$"#.into(),
        ))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"{"status":"success","data":{"resultType":"matrix","result":[]}}"#)
        .expect(1)
        .create_async()
        .await;

    let client = PrometheusClient::new(
        &server.url(),
        Duration::from_secs(2),
        Duration::from_secs(5),
    )
    .unwrap();
    let ctx = SessionContext::new();
    ctx.register_udtf("prom_query", Arc::new(PromRangeTvf::new(Arc::new(client))));

    let df = ctx
        .sql("SELECT count(*) AS c FROM prom_query('up', NULL, NULL, NULL)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let arr = df[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int64Array>()
        .unwrap();
    assert_eq!(arr.value(0), 0); // empty matrix
    m.assert_async().await;
}

#[tokio::test()]
async fn string_result_emits_single_row_with_value_str() {
    // R09b: resultType:string → 1 satır, value=NULL, value_str=string değeri.
    use datafusion::arrow::array::Array;
    use datafusion::prelude::SessionContext;
    let mut server = mockito::Server::new_async().await;
    let _m = server
        .mock("GET", "/api/v1/query")
        .match_query(mockito::Matcher::UrlEncoded(
            "query".into(),
            "some_string_expr".into(),
        ))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(
            r#"{"status":"success","data":{"resultType":"string","result":[1700000000.0,"hello world"]}}"#,
        )
        .create_async()
        .await;

    let client = PrometheusClient::new(
        &server.url(),
        Duration::from_secs(2),
        Duration::from_secs(5),
    )
    .unwrap();
    let ctx = SessionContext::new();
    ctx.register_udtf(
        "prom_instant",
        Arc::new(PromInstantTvf::new(Arc::new(client))),
    );

    let df = ctx
        .sql("SELECT metric_name, labels, timestamp, value, value_str FROM prom_instant('some_string_expr')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    assert_eq!(df.len(), 1);
    let batch = &df[0];
    assert_eq!(batch.num_rows(), 1, "string resultType tek satır vermeli");

    let name = batch
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .unwrap();
    assert!(name.is_null(0), "metric_name null olmalı");

    let labels = batch
        .column(1)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .unwrap();
    assert_eq!(labels.value(0), "{}");

    let ts = batch
        .column(2)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Float64Array>()
        .unwrap();
    assert!((ts.value(0) - 1700000000.0).abs() < 1e-6);

    let value = batch
        .column(3)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Float64Array>()
        .unwrap();
    assert!(value.is_null(0), "numeric value null olmalı");

    let value_str = batch
        .column(4)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .unwrap();
    assert_eq!(value_str.value(0), "hello world");
}

#[tokio::test()]
async fn labels_map_column_populated() {
    // R09c: labels_map Map<Utf8,Utf8> kolonu vector sonuçlar için
    // BTreeMap sırasında (alphabetical) key-value çiftleri içermeli.
    use datafusion::arrow::array::{Array, MapArray, StringArray};
    use datafusion::prelude::SessionContext;
    let mut server = mockito::Server::new_async().await;
    let _m = server
        .mock("GET", "/api/v1/query")
        .match_query(mockito::Matcher::UrlEncoded("query".into(), "up".into()))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(
            r#"{"status":"success","data":{"resultType":"vector","result":[
                {"metric":{"__name__":"up","job":"prometheus","instance":"localhost:9090"},
                 "value":[1735689600.5,"1"]}
            ]}}"#,
        )
        .create_async()
        .await;

    let client = PrometheusClient::new(
        &server.url(),
        Duration::from_secs(2),
        Duration::from_secs(5),
    )
    .unwrap();
    let ctx = SessionContext::new();
    ctx.register_udtf(
        "prom_instant",
        Arc::new(PromInstantTvf::new(Arc::new(client))),
    );

    let df = ctx
        .sql("SELECT labels_map FROM prom_instant('up')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    assert_eq!(df.len(), 1);
    let batch = &df[0];
    assert_eq!(batch.num_rows(), 1);

    let map_col = batch.column(0).as_any().downcast_ref::<MapArray>().unwrap();

    // Row 0: BTreeMap order → "instance" < "job" (__name__ filtered out)
    let entry = map_col.value(0);
    let keys = entry
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let vals = entry
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();

    assert_eq!(keys.len(), 2);
    assert_eq!(keys.value(0), "instance");
    assert_eq!(vals.value(0), "localhost:9090");
    assert_eq!(keys.value(1), "job");
    assert_eq!(vals.value(1), "prometheus");
}

#[tokio::test]
async fn http_500_propagates() {
    let mut server = mockito::Server::new_async().await;
    server
        .mock("GET", "/api/v1/query")
        .match_query(mockito::Matcher::Any)
        .with_status(500)
        .with_body("Internal")
        .create_async()
        .await;

    let client = PrometheusClient::new(
        &server.url(),
        Duration::from_secs(2),
        Duration::from_secs(5),
    )
    .unwrap();

    let err = client.instant_query("up", None).await.unwrap_err();
    assert!(format!("{err}").contains("500"));
}
