//! Streaming connector'lar için paylaşılan altyapı.
//!
//! `HybridBuffer` hem MQTT hem CoAP-Observe connector'ları tarafından kullanılır:
//! per-topic/resource bounded ring buffer, max_rows + TTL hybrid eviction, drop-oldest.
//! `snapshot()` DataFusion pull-based `scan()` ile uyumlu sınırlı anlık görüntü döner.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use serde_json::Value;

/// Per-topic/per-resource hybrid ring buffer.
///
/// Eviction kuralları (her `push()` çağrısında uygulanır):
/// 1. `max_rows` aşıldıysa en eski satırı çıkar (drop-oldest).
/// 2. TTL tanımlıysa, zaman aşımlı satırları temizle.
///
/// `snapshot()` çağrısında ek TTL temizliği yapılır (sorgu anında)
/// ve mevcut tüm satırlar klonlanarak döndürülür.
#[derive(Debug)]
pub struct HybridBuffer {
    rows: VecDeque<Value>,
    timestamps: VecDeque<Instant>,
    max_rows: usize,
    ttl: Option<Duration>,
}

impl HybridBuffer {
    pub fn new(max_rows: usize, ttl_secs: Option<u64>) -> Self {
        assert!(max_rows > 0, "max_rows > 0 olmalı");
        Self {
            rows: VecDeque::with_capacity(max_rows.min(1024)),
            timestamps: VecDeque::with_capacity(max_rows.min(1024)),
            max_rows,
            ttl: ttl_secs.map(Duration::from_secs),
        }
    }

    /// Yeni satır ekle, eviction uygula.
    pub fn push(&mut self, val: Value) {
        let now = Instant::now();
        self.rows.push_back(val);
        self.timestamps.push_back(now);
        while self.rows.len() > self.max_rows {
            self.rows.pop_front();
            self.timestamps.pop_front();
        }
        if let Some(ttl) = self.ttl {
            let cutoff = now - ttl;
            while self.timestamps.front().is_some_and(|&t| t < cutoff) {
                self.rows.pop_front();
                self.timestamps.pop_front();
            }
        }
    }

    /// Sorgu anındaki snapshot — TTL temizliği sonrası tüm satırları klonla.
    pub fn snapshot(&mut self) -> Vec<Value> {
        if let Some(ttl) = self.ttl {
            let now = Instant::now();
            let cutoff = now - ttl;
            while self.timestamps.front().is_some_and(|&t| t < cutoff) {
                self.rows.pop_front();
                self.timestamps.pop_front();
            }
        }
        self.rows.iter().cloned().collect()
    }

    /// Sorgu anındaki snapshot (referans) — klonlama yapmadan hızlı batch oluşturmak için.
    pub fn snapshot_ref(&mut self) -> Vec<&Value> {
        if let Some(ttl) = self.ttl {
            let now = Instant::now();
            let cutoff = now - ttl;
            while self.timestamps.front().is_some_and(|&t| t < cutoff) {
                self.rows.pop_front();
                self.timestamps.pop_front();
            }
        }
        self.rows.iter().collect()
    }

    /// Read-only snapshot (referans) — RwLock read lock ile eşzamanlı sorgular için.
    pub fn snapshot_ref_read(&self) -> Vec<&Value> {
        if let Some(ttl) = self.ttl {
            let now = Instant::now();
            let cutoff = now - ttl;
            self.rows
                .iter()
                .zip(self.timestamps.iter())
                .filter_map(|(v, &t)| if t >= cutoff { Some(v) } else { None })
                .collect()
        } else {
            self.rows.iter().collect()
        }
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn val(n: i64) -> Value {
        json!({"id": n})
    }

    #[test]
    fn push_and_snapshot_basic() {
        let mut buf = HybridBuffer::new(100, None);
        buf.push(val(1));
        buf.push(val(2));
        let snap = buf.snapshot();
        assert_eq!(snap.len(), 2);
    }

    #[test]
    fn max_rows_eviction_drops_oldest() {
        let mut buf = HybridBuffer::new(3, None);
        for i in 1..=5 {
            buf.push(val(i));
        }
        let snap = buf.snapshot();
        assert_eq!(snap.len(), 3);
        assert_eq!(snap[0]["id"], 3);
    }

    #[test]
    fn ttl_zero_evicts_all() {
        let mut buf = HybridBuffer::new(1000, Some(0));
        buf.push(val(1));
        assert!(buf.snapshot().is_empty());
    }

    #[test]
    fn empty_snapshot_is_empty() {
        let mut buf = HybridBuffer::new(100, None);
        assert!(buf.snapshot().is_empty());
    }

    #[test]
    fn max_rows_exact_count_after_overflow() {
        let mut buf = HybridBuffer::new(5, None);
        for i in 0..20 {
            buf.push(val(i));
        }
        assert_eq!(buf.len(), 5);
        let snap = buf.snapshot();
        assert_eq!(snap[0]["id"], 15);
    }
}
