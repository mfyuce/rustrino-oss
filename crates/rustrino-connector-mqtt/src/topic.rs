//! MQTT topic pattern matching (RFC 3.4.2).
//!
//! Wildcard'lar:
//! - `+` → tek seviye (örn. `sensors/+/temp` → `sensors/room1/temp`)
//! - `#` → çok seviye, filtre sonunda olmalı (örn. `sensors/#`)

/// MQTT subscription `filter`'ının verilen `topic`'le eşleşip eşleşmediğini döner.
pub fn topic_matches(filter: &str, topic: &str) -> bool {
    // Boş topic veya "$SYS" özel topic'leri normal wildcard'larla eşleşmez
    if topic.is_empty() {
        return false;
    }

    let mut f_iter = filter.split('/');
    let mut t_iter = topic.split('/');

    loop {
        let f = f_iter.next();
        let t = t_iter.next();

        match (f, t) {
            // "#" → kalan tüm topic seviyeleriyle eşleşir
            (Some("#"), _) => return true,
            // Her iki taraf bitti → eşleşme
            (None, None) => return true,
            // Bir taraf bitti, diğer değil → eşleşme yok
            (None, Some(_)) | (Some(_), None) => return false,
            // "+" → tek seviye wildcard
            (Some("+"), Some(_)) => continue,
            // Sabit segment → eşit olmalı
            (Some(fp), Some(tp)) if fp == tp => continue,
            _ => return false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_match() {
        assert!(topic_matches("a/b/c", "a/b/c"));
        assert!(!topic_matches("a/b/c", "a/b/d"));
    }

    #[test]
    fn single_level_wildcard() {
        assert!(topic_matches("sensors/+/temp", "sensors/room1/temp"));
        assert!(topic_matches("sensors/+/temp", "sensors/room2/temp"));
        assert!(!topic_matches("sensors/+/temp", "sensors/room1/humidity"));
        assert!(!topic_matches("sensors/+/temp", "sensors/a/b/temp")); // çok derin
    }

    #[test]
    fn multi_level_wildcard_hash() {
        assert!(topic_matches("sensors/#", "sensors/room1/temp"));
        assert!(topic_matches("sensors/#", "sensors/a/b/c"));
        assert!(topic_matches("sensors/#", "sensors/x"));
        assert!(topic_matches("#", "any/topic/at/all"));
        assert!(!topic_matches("other/#", "sensors/room1"));
    }

    #[test]
    fn multiple_plus_wildcards() {
        assert!(topic_matches("+/+/temp", "a/b/temp"));
        assert!(!topic_matches("+/+/temp", "a/temp"));
    }

    #[test]
    fn no_match_different_depth() {
        assert!(!topic_matches("a/b", "a/b/c"));
        assert!(!topic_matches("a/b/c", "a/b"));
    }

    #[test]
    fn empty_topic_no_match() {
        assert!(!topic_matches("a", ""));
    }

    #[test]
    fn hash_only_matches_all() {
        assert!(topic_matches("#", "a"));
        assert!(topic_matches("#", "a/b/c/d"));
    }
}
