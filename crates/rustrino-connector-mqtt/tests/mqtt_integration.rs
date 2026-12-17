//! MQTT connector integration testleri: buffer→SQL path.
//!
//! Gerçek MQTT broker gerektirmez — mesajları doğrudan `HybridBuffer`'a
//! inject ederek `MqttTableProvider` → DataFusion → SQL yolunu test eder.
//! Bu yol; payload decode + tablo keşfi + snapshot + SQL query + Arrow sonuç
//! zincirini tamamen kapsar. Broker→buffer yolu unit testlerinde kapsanıyor
//! (dispatch_message, subscriber.rs).

use std::sync::{Arc, RwLock};

use datafusion::prelude::SessionContext;
use rustrino_connector_mqtt::provider::{ColumnDef, MqttTableProvider, PayloadFormat, TableDef};
use rustrino_core::HybridBuffer;
use serde_json::json;

fn make_table(name: &str, topic: &str, columns: Vec<ColumnDef>) -> TableDef {
    TableDef {
        name: name.to_string(),
        topic: topic.to_string(),
        columns,
        format: PayloadFormat::Json,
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
async fn buffer_to_sql_select_star() {
    let def = make_table(
        "sensors",
        "sensors/#",
        vec![
            ColumnDef {
                name: "room".to_string(),
                col_type: "string".to_string(),
            },
            ColumnDef {
                name: "value".to_string(),
                col_type: "float".to_string(),
            },
        ],
    );
    let buffer = Arc::new(RwLock::new(HybridBuffer::new(1000, None)));
    inject(
        &buffer,
        &[
            json!({"room": "kitchen", "value": 22.5}),
            json!({"room": "bedroom", "value": 19.0}),
        ],
    );

    let ctx = SessionContext::new();
    ctx.register_table(
        "sensors",
        Arc::new(MqttTableProvider::new(Arc::clone(&buffer), &def)),
    )
    .unwrap();

    let df = ctx
        .sql("SELECT room, value FROM sensors ORDER BY room")
        .await
        .unwrap();
    let batches = df.collect().await.unwrap();
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 2, "buffer'daki iki satır görünmeli");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn buffer_where_filter_applied_by_datafusion() {
    let def = make_table(
        "temps",
        "temp/#",
        vec![
            ColumnDef {
                name: "room".to_string(),
                col_type: "string".to_string(),
            },
            ColumnDef {
                name: "value".to_string(),
                col_type: "float".to_string(),
            },
        ],
    );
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
        "temps",
        Arc::new(MqttTableProvider::new(Arc::clone(&buffer), &def)),
    )
    .unwrap();

    let df = ctx
        .sql("SELECT room FROM temps WHERE value > 21.0 ORDER BY room")
        .await
        .unwrap();
    let batches = df.collect().await.unwrap();
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        total, 2,
        "kitchen (22.5) + living (25.0) > 21; bedroom (19.0) dışarıda"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_buffer_returns_zero_rows() {
    let def = make_table(
        "empty",
        "t",
        vec![ColumnDef {
            name: "x".to_string(),
            col_type: "int".to_string(),
        }],
    );
    let buffer = Arc::new(RwLock::new(HybridBuffer::new(100, None)));
    let ctx = SessionContext::new();
    ctx.register_table(
        "empty",
        Arc::new(MqttTableProvider::new(Arc::clone(&buffer), &def)),
    )
    .unwrap();

    let df = ctx.sql("SELECT x FROM empty").await.unwrap();
    let batches = df.collect().await.unwrap();
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn max_rows_eviction_visible_at_query_time() {
    let def = make_table(
        "capped",
        "c",
        vec![ColumnDef {
            name: "id".to_string(),
            col_type: "int".to_string(),
        }],
    );
    let buffer = Arc::new(RwLock::new(HybridBuffer::new(3, None))); // max 3
    inject(
        &buffer,
        &[
            json!({"id": 1}),
            json!({"id": 2}),
            json!({"id": 3}),
            json!({"id": 4}),
            json!({"id": 5}), // 1+2 evicted
        ],
    );

    let ctx = SessionContext::new();
    ctx.register_table(
        "capped",
        Arc::new(MqttTableProvider::new(Arc::clone(&buffer), &def)),
    )
    .unwrap();

    let df = ctx.sql("SELECT id FROM capped ORDER BY id").await.unwrap();
    let batches = df.collect().await.unwrap();
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 3, "max_rows=3 → 3+4+5 kaldı");

    let b = &batches[0];
    use datafusion::arrow::array::Int64Array;
    let ids = b
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(ids.value(0), 3);
    assert_eq!(ids.value(2), 5);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn utf8_format_payload_column() {
    let def = TableDef {
        name: "raw".to_string(),
        topic: "raw/#".to_string(),
        columns: vec![],
        format: PayloadFormat::Utf8,
        max_rows: 100,
        ttl_secs: None,
    };
    let buffer = Arc::new(RwLock::new(HybridBuffer::new(100, None)));
    // UTF-8 mesaj → {payload: "..."} wrap; bunu manuell push ediyoruz
    {
        let mut buf = buffer.write().unwrap();
        buf.push(json!({"payload": "hello sensor"}));
        buf.push(json!({"payload": "world"}));
    }

    let ctx = SessionContext::new();
    ctx.register_table(
        "raw",
        Arc::new(MqttTableProvider::new(Arc::clone(&buffer), &def)),
    )
    .unwrap();

    let df = ctx
        .sql("SELECT payload FROM raw WHERE payload LIKE 'hello%'")
        .await
        .unwrap();
    let batches = df.collect().await.unwrap();
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 1, "'hello sensor' LIKE 'hello%' eşleşmeli");
}
