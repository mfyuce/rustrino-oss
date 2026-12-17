//! CoAP connector integration testleri: Observe buffer→SQL path.
//!
//! Gerçek CoAP server gerektirmez — mesajları doğrudan `HybridBuffer`'a
//! inject ederek `CoapObserveTableProvider` → DataFusion → SQL yolunu test eder.
//! CBOR decode + URL parsing unit testleri client.rs/observe.rs'de kapsanıyor.

use std::sync::{Arc, RwLock};

use datafusion::prelude::SessionContext;
use rustrino_connector_coap::observe::{
    CoapObserveTableProvider, ColumnDef, ObserveFormat, ObserveTableDef,
};
use rustrino_core::HybridBuffer;
use serde_json::json;

fn sensor_def(name: &str) -> ObserveTableDef {
    ObserveTableDef {
        name: name.to_string(),
        url: "coap://localhost:5683/sensors/temp".to_string(),
        columns: vec![
            ColumnDef {
                name: "room".to_string(),
                col_type: "string".to_string(),
            },
            ColumnDef {
                name: "value".to_string(),
                col_type: "float".to_string(),
            },
        ],
        format: ObserveFormat::Json,
        max_rows: 1000,
        ttl_secs: None,
    }
}

fn inject(buffer: &Arc<RwLock<HybridBuffer>>, values: &[serde_json::Value]) {
    let mut buf = buffer.write().unwrap();
    for v in values {
        buf.push(v.clone());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observe_buffer_to_sql_select_all() {
    let def = sensor_def("temp_sensors");
    let buffer = Arc::new(RwLock::new(HybridBuffer::new(1000, None)));
    inject(
        &buffer,
        &[
            json!({"room": "kitchen",  "value": 22.5}),
            json!({"room": "bedroom",  "value": 19.0}),
            json!({"room": "bathroom", "value": 24.0}),
        ],
    );

    let ctx = SessionContext::new();
    ctx.register_table(
        "temp_sensors",
        Arc::new(CoapObserveTableProvider::new(Arc::clone(&buffer), &def)),
    )
    .unwrap();

    let df = ctx
        .sql("SELECT room, value FROM temp_sensors ORDER BY room")
        .await
        .unwrap();
    let batches = df.collect().await.unwrap();
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 3, "3 notification satırı görünmeli");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observe_buffer_where_filter() {
    let def = sensor_def("filtered");
    let buffer = Arc::new(RwLock::new(HybridBuffer::new(1000, None)));
    inject(
        &buffer,
        &[
            json!({"room": "kitchen", "value": 22.5}),
            json!({"room": "bedroom", "value": 19.0}),
            json!({"room": "living",  "value": 25.0}),
        ],
    );

    let ctx = SessionContext::new();
    ctx.register_table(
        "filtered",
        Arc::new(CoapObserveTableProvider::new(Arc::clone(&buffer), &def)),
    )
    .unwrap();

    let df = ctx
        .sql("SELECT room FROM filtered WHERE value > 22.0 ORDER BY room")
        .await
        .unwrap();
    let batches = df.collect().await.unwrap();
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 2, "kitchen + living > 22; bedroom dışarıda");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observe_empty_buffer_zero_rows() {
    let def = sensor_def("empty_sensor");
    let buffer = Arc::new(RwLock::new(HybridBuffer::new(100, None)));

    let ctx = SessionContext::new();
    ctx.register_table(
        "empty_sensor",
        Arc::new(CoapObserveTableProvider::new(Arc::clone(&buffer), &def)),
    )
    .unwrap();

    let df = ctx.sql("SELECT room FROM empty_sensor").await.unwrap();
    let batches = df.collect().await.unwrap();
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 0, "boş buffer → 0 satır");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observe_max_rows_eviction_visible_at_query() {
    let def = sensor_def("capped_sensor");
    let buffer = Arc::new(RwLock::new(HybridBuffer::new(2, None)));
    inject(
        &buffer,
        &[
            json!({"room": "a", "value": 1.0}),
            json!({"room": "b", "value": 2.0}),
            json!({"room": "c", "value": 3.0}), // a evicted
        ],
    );

    let ctx = SessionContext::new();
    ctx.register_table(
        "capped_sensor",
        Arc::new(CoapObserveTableProvider::new(Arc::clone(&buffer), &def)),
    )
    .unwrap();

    let df = ctx
        .sql("SELECT room FROM capped_sensor ORDER BY room")
        .await
        .unwrap();
    let batches = df.collect().await.unwrap();
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 2, "max_rows=2 → b+c kaldı; a evicted");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observe_utf8_format_payload_column() {
    let def = ObserveTableDef {
        name: "raw_coap".to_string(),
        url: "coap://h/r".to_string(),
        columns: vec![],
        format: ObserveFormat::Utf8,
        max_rows: 100,
        ttl_secs: None,
    };
    let buffer = Arc::new(RwLock::new(HybridBuffer::new(100, None)));
    {
        let mut buf = buffer.write().unwrap();
        buf.push(json!({"payload": "sensor_reading=22.5"}));
        buf.push(json!({"payload": "heartbeat"}));
    }

    let ctx = SessionContext::new();
    ctx.register_table(
        "raw_coap",
        Arc::new(CoapObserveTableProvider::new(Arc::clone(&buffer), &def)),
    )
    .unwrap();

    let df = ctx
        .sql("SELECT payload FROM raw_coap WHERE payload LIKE 'sensor%'")
        .await
        .unwrap();
    let batches = df.collect().await.unwrap();
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 1, "'sensor_reading=22.5' LIKE 'sensor%' eşleşmeli");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observe_aggregate_over_buffer() {
    let def = sensor_def("agg_sensor");
    let buffer = Arc::new(RwLock::new(HybridBuffer::new(1000, None)));
    inject(
        &buffer,
        &[
            json!({"room": "kitchen", "value": 20.0}),
            json!({"room": "kitchen", "value": 22.0}),
            json!({"room": "bedroom", "value": 18.0}),
        ],
    );

    let ctx = SessionContext::new();
    ctx.register_table(
        "agg_sensor",
        Arc::new(CoapObserveTableProvider::new(Arc::clone(&buffer), &def)),
    )
    .unwrap();

    let df = ctx
        .sql("SELECT room, AVG(value) as avg_temp FROM agg_sensor GROUP BY room ORDER BY room")
        .await
        .unwrap();
    let batches = df.collect().await.unwrap();
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 2, "2 distinct room → 2 satır");

    use datafusion::arrow::array::Float64Array;
    let b = &batches[0];
    let avgs = b
        .column_by_name("avg_temp")
        .unwrap()
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    // bedroom=18.0, kitchen=21.0 (ORDER BY room)
    assert!((avgs.value(0) - 18.0).abs() < 0.01, "bedroom avg=18.0");
    assert!((avgs.value(1) - 21.0).abs() < 0.01, "kitchen avg=21.0");
}
