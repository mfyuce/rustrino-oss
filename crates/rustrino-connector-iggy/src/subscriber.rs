//! Iggy background subscriber task.
//!
//! Her `TableDef` için ayrı `tokio::spawn` ile başlatılır.
//! Iggy SDK `IggyConsumer` (Stream trait) → HybridBuffer push.
//! SDK reconnect'i içselleştirir; init hatası → 5s retry.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;
use iggy::prelude::*;
use serde_json::Value;
use tracing::{debug, info, warn};

use rustrino_core::sync::LockRecover;
use rustrino_core::HybridBuffer;

use crate::provider::{PayloadFormat, TableDef};

/// Global Iggy mesaj sayacı — `/metrics`'te `rustrino_iggy_messages_total`.
pub static IGGY_MESSAGES_TOTAL: AtomicU64 = AtomicU64::new(0);

pub fn iggy_stats() -> u64 {
    IGGY_MESSAGES_TOTAL.load(Ordering::Relaxed)
}

/// Tek tablo için sonsuz subscriber döngüsü (tokio::spawn'da çalışır).
pub async fn run_subscriber(
    url: String,
    def: TableDef,
    buffer: Arc<Mutex<HybridBuffer>>,
    catalog: String,
) {
    let consumer_name = def
        .consumer_name
        .clone()
        .unwrap_or_else(|| format!("rustrino-{}-{}", catalog, def.name));

    loop {
        let result = try_consume(&url, &def, &buffer, &consumer_name, &catalog).await;
        if let Err(e) = result {
            warn!(
                catalog = %catalog,
                stream = %def.stream,
                topic = %def.topic,
                err = %e,
                "Iggy subscriber error — retry in 5s"
            );
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }
}

async fn try_consume(
    url: &str,
    def: &TableDef,
    buffer: &Arc<Mutex<HybridBuffer>>,
    consumer_name: &str,
    catalog: &str,
) -> anyhow::Result<()> {
    let client = IggyClient::from_connection_string(url)?;
    client.connect().await?;

    let poll_interval = IggyDuration::from(Duration::from_millis(def.poll_interval_ms));

    // Consumer group varsa → group builder (partition auto-assign);
    // yoksa → standalone consumer (partition explicit).
    let consumer_builder = if let Some(ref grp) = def.consumer_group {
        client
            .consumer_group(grp, &def.stream, &def.topic)?
            .auto_commit(AutoCommit::When(AutoCommitWhen::PollingMessages))
            .create_consumer_group_if_not_exists()
            .auto_join_consumer_group()
            .polling_strategy(PollingStrategy::next())
            .poll_interval(poll_interval)
            .batch_length(def.batch_size)
    } else {
        client
            .consumer(consumer_name, &def.stream, &def.topic, def.partition)?
            .auto_commit(AutoCommit::When(AutoCommitWhen::PollingMessages))
            .polling_strategy(PollingStrategy::next())
            .poll_interval(poll_interval)
            .batch_length(def.batch_size)
    };

    let mut consumer = consumer_builder.build();
    consumer.init().await?;

    info!(
        catalog = %catalog,
        stream = %def.stream,
        topic = %def.topic,
        consumer = %consumer_name,
        "Iggy consumer initialized"
    );

    while let Some(received) = consumer.next().await {
        let received = received?;
        let offset = received.current_offset;
        let partition = received.partition_id;
        let payload: &Bytes = &received.message.payload;

        debug!(
            table = %def.name,
            offset,
            partition,
            bytes = payload.len(),
            "Iggy message"
        );

        match decode_payload(payload, &def.format, offset, partition) {
            Ok(val) => store_message(buffer, val),
            Err(e) => {
                warn!(
                    table = %def.name,
                    offset,
                    err = %e,
                    "Iggy payload decode error — atlandı"
                );
            }
        }
    }

    Ok(())
}

/// Appends one decoded message to the table's ring buffer. Poison-tolerant:
/// a panic that happened while the buffer was held (e.g. during a scan) must
/// not make every later message panic the subscriber.
fn store_message(buffer: &Mutex<HybridBuffer>, val: Value) {
    buffer.lock_recover().push(val);
    IGGY_MESSAGES_TOTAL.fetch_add(1, Ordering::Relaxed);
}

/// Payload bytes → JSON Value (iggy_offset / iggy_partition meta inject edilir).
pub fn decode_payload(
    payload: &[u8],
    format: &PayloadFormat,
    offset: u64,
    partition: u32,
) -> anyhow::Result<Value> {
    let mut val: Value = match format {
        PayloadFormat::Json => {
            serde_json::from_slice(payload).map_err(|e| anyhow::anyhow!("JSON decode: {e}"))?
        }
        PayloadFormat::Utf8 => {
            let s =
                std::str::from_utf8(payload).map_err(|e| anyhow::anyhow!("UTF-8 decode: {e}"))?;
            let mut m = serde_json::Map::new();
            m.insert("payload".into(), Value::String(s.to_owned()));
            Value::Object(m)
        }
    };

    // Metadata inject
    if let Value::Object(ref mut map) = val {
        map.insert(
            "iggy_offset".into(),
            Value::Number(serde_json::Number::from(offset as i64)),
        );
        map.insert(
            "iggy_partition".into(),
            Value::Number(serde_json::Number::from(partition as i32)),
        );
    }

    Ok(val)
}

// ─── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn decode_json_flat_with_metadata() {
        let payload = br#"{"namespace":"kube-system","reason":"Pulling"}"#;
        let val = decode_payload(payload, &PayloadFormat::Json, 42, 1).unwrap();
        assert_eq!(val["namespace"], json!("kube-system"));
        assert_eq!(val["reason"], json!("Pulling"));
        assert_eq!(val["iggy_offset"], json!(42));
        assert_eq!(val["iggy_partition"], json!(1));
    }

    #[test]
    fn decode_json_array_returns_array_as_is() {
        // JSON array payload — metadata inject edilemez (Object değil), olduğu gibi döner
        let payload = br#"[{"id":1},{"id":2}]"#;
        let val = decode_payload(payload, &PayloadFormat::Json, 0, 1).unwrap();
        assert!(val.is_array());
    }

    #[test]
    fn decode_utf8_wraps_payload_with_metadata() {
        let payload = b"pod-crash: OOMKilled";
        let val = decode_payload(payload, &PayloadFormat::Utf8, 100, 2).unwrap();
        assert_eq!(val["payload"], json!("pod-crash: OOMKilled"));
        assert_eq!(val["iggy_offset"], json!(100));
        assert_eq!(val["iggy_partition"], json!(2));
    }

    #[test]
    fn decode_invalid_json_returns_error() {
        let payload = b"not json at all {{{";
        let result = decode_payload(payload, &PayloadFormat::Json, 0, 1);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("JSON decode"));
    }

    #[test]
    fn decode_invalid_utf8_returns_error() {
        let payload = &[0xFF, 0xFE, 0x00]; // geçersiz UTF-8
        let result = decode_payload(payload, &PayloadFormat::Utf8, 0, 1);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("UTF-8 decode"));
    }

    #[test]
    fn decode_offset_zero_partition_large() {
        let payload = br#"{"x":1}"#;
        let val = decode_payload(payload, &PayloadFormat::Json, 0, 255).unwrap();
        assert_eq!(val["iggy_offset"], json!(0));
        assert_eq!(val["iggy_partition"], json!(255));
    }

    #[test]
    fn store_message_recovers_a_poisoned_buffer() {
        let buffer = Arc::new(Mutex::new(HybridBuffer::new(10, None)));
        let b = Arc::clone(&buffer);
        let joined = std::thread::spawn(move || {
            let _guard = b.lock().unwrap();
            panic!("panic while holding the Iggy buffer (test)");
        })
        .join();
        assert!(joined.is_err() && buffer.is_poisoned());

        // OLD code path: the former `lock().expect(..)` in try_consume panics,
        // ending the subscriber loop at the next message.
        let old = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            buffer
                .lock()
                .expect("Iggy buffer poisoned")
                .push(json!({"seq": 0}));
        }));
        let payload = old.expect_err("plain lock().expect() must panic");
        let msg = payload
            .downcast_ref::<String>()
            .cloned()
            .unwrap_or_default();
        assert!(
            msg.starts_with("Iggy buffer poisoned: PoisonError"),
            "{msg}"
        );

        // NEW: the message is stored and counted.
        let before = iggy_stats();
        store_message(&buffer, json!({"seq": 1}));
        store_message(&buffer, json!({"seq": 2}));
        assert_eq!(buffer.lock_recover().len(), 2);
        assert!(iggy_stats() >= before + 2);
    }

    #[test]
    fn buffer_push_and_snapshot() {
        use rustrino_core::HybridBuffer;
        let mut buf = HybridBuffer::new(10, None);
        let payload = br#"{"event":"start","iggy_offset":1,"iggy_partition":1}"#;
        let val: Value = serde_json::from_slice(payload).unwrap();
        buf.push(val.clone());
        buf.push(val);
        let snap = buf.snapshot();
        assert_eq!(snap.len(), 2);
        assert_eq!(snap[0]["event"], json!("start"));
    }

    #[test]
    fn buffer_respects_max_rows_drop_oldest() {
        use rustrino_core::HybridBuffer;
        let mut buf = HybridBuffer::new(3, None);
        for i in 0..5u64 {
            let v = json!({"seq": i, "iggy_offset": i, "iggy_partition": 1});
            buf.push(v);
        }
        let snap = buf.snapshot();
        assert_eq!(snap.len(), 3);
        // Son 3 mesaj (2,3,4) kalmış olmalı
        assert_eq!(snap[0]["seq"], json!(2u64));
        assert_eq!(snap[2]["seq"], json!(4u64));
    }
}
