//! CoAP GET client: UDP transport + CBOR/JSON decode.
//!
//! `coap::UdpCoAPClient::get(url)` — CON/ACK retry, block-wise transfer (RFC 7959)
//! `coap` crate tarafından otomatik. Content-format option 60 (CBOR) →
//! `ciborium::Value` → `serde_json::Value`. Diğer veya yoksa → UTF-8 JSON parse.

use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use coap::UdpCoAPClient;
use coap_lite::CoapOption;
use serde_json::Value;
use tracing::debug;

#[derive(Debug, Clone)]
pub struct CoapClient {
    /// `coap://host:port` — trailing slash yok.
    base: String,
    timeout: Duration,
}

impl CoapClient {
    pub fn new(base: &str, timeout_ms: u64) -> Self {
        let base = base.trim_end_matches('/').to_string();
        Self {
            base,
            timeout: Duration::from_millis(timeout_ms),
        }
    }

    pub fn base_url(&self) -> &str {
        &self.base
    }

    /// CoAP GET `path` (opsiyonel `query`).
    /// URL: `{base}{path}?{query}`
    pub async fn get(&self, path: &str, query: Option<&str>) -> Result<Value> {
        let url = match query {
            Some(q) if !q.is_empty() => format!("{}{path}?{q}", self.base),
            _ => format!("{}{path}", self.base),
        };
        debug!(%url, "CoAP GET");

        let resp = tokio::time::timeout(self.timeout, UdpCoAPClient::get(&url))
            .await
            .map_err(|_| {
                anyhow!(
                    "CoAP GET timeout ({:.1}s): {url}",
                    self.timeout.as_secs_f64()
                )
            })?
            .map_err(|e| anyhow!("CoAP GET {url}: {e}"))?;

        let payload = &resp.message.payload;
        let is_cbor = detect_cbor(&resp.message);

        debug!(
            url = %url,
            payload_len = payload.len(),
            cbor = is_cbor,
            "CoAP response"
        );

        if is_cbor {
            cbor_to_json_value(payload)
                .with_context(|| format!("CBOR decode ({} bytes)", payload.len()))
        } else {
            serde_json::from_slice(payload)
                .with_context(|| format!("CoAP JSON decode ({} bytes)", payload.len()))
        }
    }
}

/// CoAP content-format option 12 → CBOR (60) ise true.
fn detect_cbor(pkt: &coap_lite::Packet) -> bool {
    pkt.get_option(CoapOption::ContentFormat)
        .and_then(|list| list.front())
        .map(|bytes| parse_content_format(bytes) == 60)
        .unwrap_or(false)
}

fn parse_content_format(bytes: &[u8]) -> u16 {
    match bytes.len() {
        0 => 0,
        1 => u16::from(bytes[0]),
        _ => u16::from_be_bytes([bytes[0], bytes[1]]),
    }
}

/// CBOR bytes → `serde_json::Value`.
pub fn cbor_to_json_value(bytes: &[u8]) -> Result<Value> {
    let cbor: ciborium::Value =
        ciborium::from_reader(bytes).map_err(|e| anyhow!("ciborium parse: {e}"))?;
    Ok(cbor_to_json(&cbor))
}

fn cbor_to_json(v: &ciborium::Value) -> Value {
    use ciborium::Value as C;
    match v {
        C::Null => Value::Null,
        C::Bool(b) => Value::Bool(*b),
        C::Integer(i) => {
            let n = i128::from(*i);
            if let Ok(x) = i64::try_from(n) {
                Value::Number(x.into())
            } else {
                // i128 aralık dışı → f64 fallback
                serde_json::Number::from_f64(n as f64)
                    .map(Value::Number)
                    .unwrap_or(Value::Null)
            }
        }
        C::Float(f) => serde_json::Number::from_f64(*f)
            .map(Value::Number)
            .unwrap_or(Value::Null),
        C::Text(s) => Value::String(s.clone()),
        C::Bytes(b) => {
            // Bytes → hex string
            use std::fmt::Write;
            let mut hex_str = String::with_capacity(b.len() * 2);
            for byte in b {
                let _ = write!(&mut hex_str, "{byte:02x}");
            }
            Value::String(hex_str)
        }
        C::Array(arr) => Value::Array(arr.iter().map(cbor_to_json).collect()),
        C::Map(map) => {
            let obj: serde_json::Map<String, Value> = map
                .iter()
                .filter_map(|(k, val)| {
                    let key = match k {
                        C::Text(s) => s.clone(),
                        C::Integer(i) => i128::from(*i).to_string(),
                        _ => return None,
                    };
                    Some((key, cbor_to_json(val)))
                })
                .collect();
            Value::Object(obj)
        }
        C::Tag(_, inner) => cbor_to_json(inner),
        // ciborium::Value diğer varyantlar (future-proof)
        _ => Value::Null,
    }
}

// ─── Unit tests ───────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_content_format_single_byte() {
        assert_eq!(parse_content_format(&[50]), 50); // JSON
        assert_eq!(parse_content_format(&[60]), 60); // CBOR
        assert_eq!(parse_content_format(&[]), 0);
    }

    #[test]
    fn parse_content_format_two_bytes() {
        // 60 = 0x00 0x3C
        assert_eq!(parse_content_format(&[0x00, 0x3C]), 60);
    }

    #[test]
    fn cbor_round_trip_flat_object() {
        let mut buf = Vec::new();
        let map = ciborium::Value::Map(vec![
            (
                ciborium::Value::Text("room".into()),
                ciborium::Value::Text("kitchen".into()),
            ),
            (
                ciborium::Value::Text("temp".into()),
                ciborium::Value::Float(22.5),
            ),
        ]);
        ciborium::into_writer(&map, &mut buf).unwrap();
        let json = cbor_to_json_value(&buf).unwrap();
        assert_eq!(json["room"], Value::String("kitchen".into()));
        assert!(json["temp"].as_f64().is_some());
    }

    #[test]
    fn cbor_round_trip_array() {
        let arr = ciborium::Value::Array(vec![
            ciborium::Value::Map(vec![(
                ciborium::Value::Text("id".into()),
                ciborium::Value::Integer(1.into()),
            )]),
            ciborium::Value::Map(vec![(
                ciborium::Value::Text("id".into()),
                ciborium::Value::Integer(2.into()),
            )]),
        ]);
        let mut buf = Vec::new();
        ciborium::into_writer(&arr, &mut buf).unwrap();
        let json = cbor_to_json_value(&buf).unwrap();
        assert!(json.is_array());
        assert_eq!(json.as_array().unwrap().len(), 2);
    }

    #[test]
    fn cbor_bytes_encoded_as_hex() {
        let bytes_val = ciborium::Value::Bytes(vec![0xDE, 0xAD, 0xBE, 0xEF]);
        let v = cbor_to_json(&bytes_val);
        assert_eq!(v, Value::String("deadbeef".into()));
    }

    #[test]
    fn cbor_integer_key_stringified() {
        let map = ciborium::Value::Map(vec![(
            ciborium::Value::Integer(1.into()),
            ciborium::Value::Text("one".into()),
        )]);
        let mut buf = Vec::new();
        ciborium::into_writer(&map, &mut buf).unwrap();
        let json = cbor_to_json_value(&buf).unwrap();
        assert_eq!(json["1"], Value::String("one".into()));
    }

    #[test]
    fn cbor_null_maps_to_json_null() {
        assert_eq!(cbor_to_json(&ciborium::Value::Null), Value::Null);
    }
}
