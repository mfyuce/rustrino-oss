//! MQTT subscriber background task.
//!
//! `tokio::spawn` ile başlatılır, sonsuza dek çalışır.
//! Gelen Publish mesajlarını topic pattern'e göre eşleşen buffer'a push eder.
//! MQTT 3.1.1 ve MQTT 5.0 için ayrı dispatch (aynı buffer paylaşılır).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use bytes::Bytes;
use serde_json::Value;
use tracing::{debug, info, warn};

use crate::provider::{PayloadFormat, TableDef};
use crate::topic::topic_matches;
use rustrino_connector_coap::client::cbor_to_json_value;
use rustrino_core::sync::RwLockRecover;
use rustrino_core::HybridBuffer;

/// Global MQTT mesaj sayacı — `/metrics`'te `rustrino_mqtt_messages_total` olarak expose edilir.
pub static MQTT_MESSAGES_TOTAL: AtomicU64 = AtomicU64::new(0);

/// `(messages_total)` — `mqtt_*` metrics endpoint'i için.
pub fn mqtt_stats() -> u64 {
    MQTT_MESSAGES_TOTAL.load(Ordering::Relaxed)
}

/// Bir topic'in buffer + metadata'sı.
pub struct TopicBuffer {
    pub filter: String,
    pub format: PayloadFormat,
    pub buffer: Arc<RwLock<HybridBuffer>>,
}

/// MQTT 3.1.1 subscriber loop.
pub async fn run_v311(
    client: rumqttc::AsyncClient,
    mut eventloop: rumqttc::EventLoop,
    topic_buffers: Vec<Arc<TopicBuffer>>,
    qos: rumqttc::QoS,
    catalog: String,
) {
    use rumqttc::{Event, Packet};

    // Subscribe
    for tb in &topic_buffers {
        if let Err(e) = client.subscribe(&tb.filter, qos).await {
            warn!(catalog = %catalog, topic = %tb.filter, err = %e, "MQTT v311 subscribe error");
        } else {
            info!(catalog = %catalog, topic = %tb.filter, "MQTT v311 subscribed");
        }
    }

    loop {
        match eventloop.poll().await {
            Ok(Event::Incoming(Packet::Publish(msg))) => {
                debug!(catalog = %catalog, topic = %msg.topic, len = msg.payload.len(), "MQTT v311 publish");
                dispatch_message(&msg.topic, &msg.payload, &topic_buffers, &catalog);
            }
            Ok(Event::Incoming(Packet::ConnAck(_))) => {
                info!(catalog = %catalog, "MQTT v311 connected");
            }
            Ok(_) => {} // diğer event'ler (PingResp, SubAck, vb.)
            Err(e) => {
                warn!(catalog = %catalog, err = %e, "MQTT v311 connection error — retry in 5s");
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    }
}

/// MQTT 5.0 subscriber loop.
pub async fn run_v5(
    client: rumqttc::v5::AsyncClient,
    mut eventloop: rumqttc::v5::EventLoop,
    topic_buffers: Vec<Arc<TopicBuffer>>,
    qos: rumqttc::QoS,
    catalog: String,
) {
    use rumqttc::v5::{mqttbytes::v5::Packet, Event};

    // v5 QoS dönüşümü (rumqttc::QoS enum değerleri aynı sırada)
    let v5_qos = match qos {
        rumqttc::QoS::AtMostOnce => rumqttc::v5::mqttbytes::QoS::AtMostOnce,
        rumqttc::QoS::AtLeastOnce => rumqttc::v5::mqttbytes::QoS::AtLeastOnce,
        rumqttc::QoS::ExactlyOnce => rumqttc::v5::mqttbytes::QoS::ExactlyOnce,
    };

    // Subscribe
    for tb in &topic_buffers {
        if let Err(e) = client.subscribe(&tb.filter, v5_qos).await {
            warn!(catalog = %catalog, topic = %tb.filter, err = %e, "MQTT v5 subscribe error");
        } else {
            info!(catalog = %catalog, topic = %tb.filter, "MQTT v5 subscribed");
        }
    }

    loop {
        match eventloop.poll().await {
            Ok(Event::Incoming(Packet::Publish(msg))) => {
                // v5'te topic Bytes; UTF-8 dönüştür
                let topic_str = std::str::from_utf8(&msg.topic).unwrap_or("<invalid>");
                debug!(catalog = %catalog, topic = %topic_str, len = msg.payload.len(), "MQTT v5 publish");
                dispatch_message(topic_str, &msg.payload, &topic_buffers, &catalog);
            }
            Ok(Event::Incoming(Packet::ConnAck(_))) => {
                info!(catalog = %catalog, "MQTT v5 connected");
            }
            Ok(_) => {}
            Err(e) => {
                warn!(catalog = %catalog, err = %e, "MQTT v5 connection error — retry in 5s");
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    }
}

/// Gelen payload'ı eşleşen topic buffer'ına push eder.
fn dispatch_message(
    topic: &str,
    payload: &Bytes,
    topic_buffers: &[Arc<TopicBuffer>],
    catalog: &str,
) {
    for tb in topic_buffers {
        if topic_matches(&tb.filter, topic) {
            match decode_payload(payload, &tb.format) {
                Ok(val) => {
                    // Poison-tolerant: a panic while the buffer was held (e.g. in a
                    // scan) must not make every later message panic this loop.
                    tb.buffer.write_recover().push(val);
                    MQTT_MESSAGES_TOTAL.fetch_add(1, Ordering::Relaxed);
                }
                Err(e) => {
                    warn!(catalog = %catalog, topic = %topic, err = %e, "payload decode error — atlandı");
                }
            }
            break;
        }
    }
}

/// Payload → `serde_json::Value`.
fn decode_payload(payload: &Bytes, format: &PayloadFormat) -> anyhow::Result<Value> {
    match format {
        PayloadFormat::Json => {
            serde_json::from_slice(payload).map_err(|e| anyhow::anyhow!("JSON decode: {e}"))
        }
        PayloadFormat::Cbor => cbor_to_json_value(payload),
        PayloadFormat::Utf8 => {
            let s =
                std::str::from_utf8(payload).map_err(|e| anyhow::anyhow!("UTF-8 decode: {e}"))?;
            Ok(Value::Object({
                let mut m = serde_json::Map::new();
                m.insert("payload".into(), Value::String(s.to_string()));
                m
            }))
        }
    }
}

/// `TableDef`'ten `TopicBuffer` oluştur.
pub fn make_topic_buffer(def: &TableDef) -> Arc<TopicBuffer> {
    Arc::new(TopicBuffer {
        filter: def.topic.clone(),
        format: def.format.clone(),
        buffer: Arc::new(RwLock::new(HybridBuffer::new(def.max_rows, def.ttl_secs))),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn utf8_payload(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    #[test]
    fn decode_json_flat_object() {
        let b = utf8_payload(r#"{"room":"k","temp":22.5}"#);
        let v = decode_payload(&b, &PayloadFormat::Json).unwrap();
        assert_eq!(v["room"], json!("k"));
        assert!((v["temp"].as_f64().unwrap() - 22.5).abs() < 1e-9);
    }

    #[test]
    fn decode_json_array() {
        let b = utf8_payload(r#"[{"id":1},{"id":2}]"#);
        let v = decode_payload(&b, &PayloadFormat::Json).unwrap();
        assert!(v.is_array());
    }

    #[test]
    fn decode_utf8_wraps_in_payload_key() {
        let b = utf8_payload("hello sensor");
        let v = decode_payload(&b, &PayloadFormat::Utf8).unwrap();
        assert_eq!(v["payload"], json!("hello sensor"));
    }

    #[test]
    fn decode_cbor_round_trip() {
        // Encode {temp: 22.5} as CBOR, decode back
        let map = ciborium::Value::Map(vec![(
            ciborium::Value::Text("temp".into()),
            ciborium::Value::Float(22.5),
        )]);
        let mut buf = Vec::new();
        ciborium::into_writer(&map, &mut buf).unwrap();
        let v = decode_payload(&Bytes::from(buf), &PayloadFormat::Cbor).unwrap();
        assert!(v["temp"].as_f64().is_some());
    }

    #[test]
    fn dispatch_sends_to_matching_buffer() {
        let def = TableDef {
            name: "t".into(),
            topic: "sensors/+/temp".into(),
            columns: vec![],
            format: PayloadFormat::Json,
            max_rows: 100,
            ttl_secs: None,
        };
        let tb = make_topic_buffer(&def);
        let tbs = vec![Arc::clone(&tb)];

        let payload = utf8_payload(r#"{"value":22}"#);
        dispatch_message("sensors/room1/temp", &payload, &tbs, "test");
        assert_eq!(tb.buffer.read().unwrap().len(), 1);
    }

    #[test]
    fn dispatch_recovers_a_poisoned_buffer() {
        let def = TableDef {
            name: "t".into(),
            topic: "sensors/+/temp".into(),
            columns: vec![],
            format: PayloadFormat::Json,
            max_rows: 100,
            ttl_secs: None,
        };
        let tb = make_topic_buffer(&def);
        let b = Arc::clone(&tb.buffer);
        let joined = std::thread::spawn(move || {
            let _guard = b.write().unwrap();
            panic!("panic while holding the MQTT buffer (test)");
        })
        .join();
        assert!(joined.is_err() && tb.buffer.is_poisoned());

        // OLD code path: the former `write().expect(..)` in dispatch_message
        // panics, which ended run_v311/run_v5 at the next message.
        let old = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            tb.buffer
                .write()
                .expect("MQTT buffer poisoned")
                .push(json!({"value": 0}));
        }));
        let payload = old.expect_err("plain write().expect() must panic");
        let msg = payload
            .downcast_ref::<String>()
            .cloned()
            .unwrap_or_default();
        assert!(
            msg.starts_with("MQTT buffer poisoned: PoisonError"),
            "{msg}"
        );

        // NEW: the message is stored and counted.
        let before = mqtt_stats();
        let payload = utf8_payload(r#"{"value":22}"#);
        dispatch_message("sensors/room1/temp", &payload, &[Arc::clone(&tb)], "test");
        assert_eq!(tb.buffer.read_recover().len(), 1);
        assert!(mqtt_stats() > before);
    }

    #[test]
    fn dispatch_no_match_does_not_push() {
        let def = TableDef {
            name: "t".into(),
            topic: "sensors/+/temp".into(),
            columns: vec![],
            format: PayloadFormat::Json,
            max_rows: 100,
            ttl_secs: None,
        };
        let tb = make_topic_buffer(&def);
        let tbs = vec![Arc::clone(&tb)];

        let payload = utf8_payload(r#"{"value":22}"#);
        dispatch_message("other/room1/humidity", &payload, &tbs, "test");
        assert_eq!(tb.buffer.read().unwrap().len(), 0);
    }
}
