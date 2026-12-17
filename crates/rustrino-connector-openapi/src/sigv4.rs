//! R08k: AWS Signature Version 4 (SigV4) request signing.
//!
//! Manuel implementasyon (`hmac` + `sha2` + `hex`) — aws-sdk'nin smithy
//! runtime'ını çekmeden. Hedef: API Gateway / `execute-api` ve genel
//! AWS-imzalı HTTP endpoint'leri.
//!
//! İmza yüzeyi: `host` + `x-amz-date` (+ session token varsa
//! `x-amz-security-token`). `host`'u reqwest otomatik gönderir; imza onu
//! URL'den hesaplar. `x-amz-date` / `Authorization` (+ opsiyonel token)
//! döndürülen header listesinde isteğe eklenir.
//!
//! **Kapsam dışı:** S3-stil double-encoding ve zorunlu signed
//! `x-amz-content-sha256`. Payload hash canonical request'e her zaman
//! girer ama signed-header değildir (S3 hariç servislerin beklediği biçim).

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use reqwest::header::{HeaderName, HeaderValue, AUTHORIZATION};
use serde::Deserialize;
use sha2::{Digest, Sha256};

type HmacSha256 = Hmac<Sha256>;

/// Connector config'inden `auth_sigv4` block'u.
///
/// Credential alanları **env değişken adı** olarak okunur (config dosyasına
/// plaintext access-key/secret yazılmaz; JWT/SigV4 ortak pattern).
#[derive(Debug, Clone, Deserialize)]
pub struct SigV4Config {
    /// AWS access key id'yi tutan env değişkeninin adı (örn `AWS_ACCESS_KEY_ID`).
    pub access_key_id_env: String,
    /// AWS secret access key'i tutan env değişkeninin adı.
    pub secret_access_key_env: String,
    /// İmza scope'u için AWS bölgesi (örn `eu-central-1`).
    pub region: String,
    /// İmza scope'u için AWS servis adı (örn `execute-api`, `s3`).
    pub service: String,
    /// STS geçici credential'ları için opsiyonel session token env adı.
    /// Set ise `x-amz-security-token` header'ı eklenir ve imzaya girer.
    pub session_token_env: Option<String>,
}

/// Env'den çözülmüş credential'larla SigV4 imzalayıcı. Builder sırasında
/// resolve edilir → eksik env config-load aşamasında patlar.
#[derive(Debug)]
pub struct SigV4Signer {
    access_key_id: String,
    secret_access_key: String,
    region: String,
    service: String,
    session_token: Option<String>,
}

impl SigV4Signer {
    /// Env'den credential'ları **şimdi** resolve et (eksikse hata).
    pub fn new(cfg: SigV4Config) -> Result<Self> {
        let access_key_id = std::env::var(&cfg.access_key_id_env).with_context(|| {
            format!(
                "openapi SigV4: access_key_id_env=`{}` env değişkeni set değil",
                cfg.access_key_id_env
            )
        })?;
        let secret_access_key = std::env::var(&cfg.secret_access_key_env).with_context(|| {
            format!(
                "openapi SigV4: secret_access_key_env=`{}` env değişkeni set değil",
                cfg.secret_access_key_env
            )
        })?;
        let session_token = match &cfg.session_token_env {
            None => None,
            Some(name) => Some(std::env::var(name).with_context(|| {
                format!("openapi SigV4: session_token_env=`{name}` env değişkeni set değil")
            })?),
        };
        Ok(Self {
            access_key_id,
            secret_access_key,
            region: cfg.region,
            service: cfg.service,
            session_token,
        })
    }

    /// İsteği imzala → isteğe eklenecek header'lar: `x-amz-date`,
    /// (opsiyonel) `x-amz-security-token`, `Authorization`.
    ///
    /// `method` upper-case HTTP verb, `url` mutlak URL, `body` gönderilecek
    /// ham gövde byte'ları (GET'te boş). `now` imza zaman damgası.
    pub fn sign(
        &self,
        method: &str,
        url: &str,
        body: &[u8],
        now: DateTime<Utc>,
    ) -> Result<Vec<(HeaderName, HeaderValue)>> {
        let parsed = reqwest::Url::parse(url)
            .with_context(|| format!("openapi SigV4: URL parse `{url}`"))?;
        let host = canonical_host(&parsed)
            .ok_or_else(|| anyhow::anyhow!("openapi SigV4: URL host yok `{url}`"))?;

        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let date_stamp = now.format("%Y%m%d").to_string();

        // 1) Canonical request
        let canonical_uri = canonical_path(parsed.path());
        let canonical_query = canonical_query_string(parsed.query());
        let payload_hash = hex::encode(sha256(body));

        // Signed headers: host + x-amz-date (+ session token varsa). Lower-case
        // ad, trim'lenmiş değer, ada göre sıralı.
        let mut signed: Vec<(&str, String)> =
            vec![("host", host), ("x-amz-date", amz_date.clone())];
        if let Some(tok) = &self.session_token {
            signed.push(("x-amz-security-token", tok.clone()));
        }
        signed.sort_by(|a, b| a.0.cmp(b.0));
        let mut signed_headers = String::with_capacity(signed.len() * 16);
        let mut canonical_headers = String::with_capacity(signed.len() * 64);
        for (i, (k, v)) in signed.iter().enumerate() {
            if i > 0 {
                signed_headers.push(';');
            }
            signed_headers.push_str(k);
            canonical_headers.push_str(k);
            canonical_headers.push(':');
            canonical_headers.push_str(v.trim());
            canonical_headers.push('\n');
        }

        let canonical_request = format!(
            "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
        );

        // 2) String to sign
        let scope = format!("{date_stamp}/{}/{}/aws4_request", self.region, self.service);
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
            hex::encode(sha256(canonical_request.as_bytes()))
        );

        // 3) Signing key + 4) signature
        let signing_key = self.signing_key(&date_stamp);
        let signature = hex::encode(hmac(&signing_key, string_to_sign.as_bytes()));

        // 5) Authorization header
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
            self.access_key_id
        );

        let mut out: Vec<(HeaderName, HeaderValue)> = Vec::with_capacity(3);
        out.push((
            HeaderName::from_static("x-amz-date"),
            HeaderValue::from_str(&amz_date).context("SigV4 x-amz-date header")?,
        ));
        if let Some(tok) = &self.session_token {
            out.push((
                HeaderName::from_static("x-amz-security-token"),
                HeaderValue::from_str(tok).context("SigV4 x-amz-security-token header")?,
            ));
        }
        out.push((
            AUTHORIZATION,
            HeaderValue::from_str(&authorization).context("SigV4 Authorization header")?,
        ));
        Ok(out)
    }

    /// SigV4 türetilmiş imza anahtarı: HMAC zinciri (date→region→service→
    /// aws4_request).
    fn signing_key(&self, date_stamp: &str) -> Vec<u8> {
        let k_secret = format!("AWS4{}", self.secret_access_key);
        let k_date = hmac(k_secret.as_bytes(), date_stamp.as_bytes());
        let k_region = hmac(&k_date, self.region.as_bytes());
        let k_service = hmac(&k_region, self.service.as_bytes());
        hmac(&k_service, b"aws4_request")
    }
}

/// Host header değeri — default olmayan port varsa `host:port`.
/// reqwest'in gönderdiği `Host` ile birebir aynı olmalı (imza host'u kapsar).
fn canonical_host(url: &reqwest::Url) -> Option<String> {
    let host = url.host_str()?;
    match url.port() {
        Some(p) => Some(format!("{host}:{p}")),
        None => Some(host.to_string()),
    }
}

/// Canonical URI: mutlak path, RFC3986 unreserved dışındaki byte'lar
/// `%XX` (upper-case); `/` korunur. Boş path → `/`.
fn canonical_path(path: &str) -> String {
    if path.is_empty() {
        return "/".to_string();
    }
    uri_encode(path, false)
}

/// Canonical query string: `key=value` çiftleri decode→AWS-encode→ada (sonra
/// değere) göre sıralı, `&` ile birleşik. Query yoksa boş string.
fn canonical_query_string(query: Option<&str>) -> String {
    let Some(q) = query.filter(|q| !q.is_empty()) else {
        return String::new();
    };
    let mut pairs: Vec<(String, String)> = q
        .split('&')
        .map(|kv| {
            let mut it = kv.splitn(2, '=');
            let k = it.next().unwrap_or("");
            let v = it.next().unwrap_or("");
            (
                uri_encode(&decode_component(k), true),
                uri_encode(&decode_component(v), true),
            )
        })
        .collect();
    pairs.sort();
    pairs
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

/// `%XX` decode (geçersizse ham bırak) — query bileşenini normalize etmek için.
fn decode_component(s: &str) -> String {
    urlencoding::decode(s)
        .map(|c| c.into_owned())
        .unwrap_or_else(|_| s.to_string())
}

/// AWS UriEncode: unreserved (`A-Za-z0-9-._~`) hariç her byte `%XX` (upper).
/// `encode_slash=false` → `/` korunur (path için); `true` → `/` de encode
/// edilir (query için). Boşluk her zaman `%20`.
fn uri_encode(input: &str, encode_slash: bool) -> String {
    let mut out = String::with_capacity(input.len());
    for &b in input.as_bytes() {
        let unreserved = b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~');
        if unreserved || (b == b'/' && !encode_slash) {
            out.push(b as char);
        } else {
            out.push('%');
            use std::fmt::Write;
            write!(out, "{b:02X}").unwrap();
        }
    }
    out
}

fn sha256(data: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(data);
    h.finalize().into()
}

fn hmac(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut m = <HmacSha256 as Mac>::new_from_slice(key)
        .expect("HMAC herhangi bir key uzunluğu kabul eder");
    m.update(data);
    m.finalize().into_bytes().to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn signer() -> SigV4Signer {
        // AWS SigV4 resmi test suite credential'ları (get-vanilla).
        SigV4Signer {
            access_key_id: "AKIDEXAMPLE".to_string(),
            secret_access_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".to_string(),
            region: "us-east-1".to_string(),
            service: "service".to_string(),
            session_token: None,
        }
    }

    /// AWS resmi `get-vanilla` test vektörü — tam imza zinciri (canonical
    /// request → string-to-sign → signing key → signature).
    #[test]
    fn aws_get_vanilla_vector() {
        let now = Utc.with_ymd_and_hms(2015, 8, 30, 12, 36, 0).unwrap();
        let headers = signer()
            .sign("GET", "https://example.amazonaws.com/", b"", now)
            .expect("sign");

        // x-amz-date + Authorization (session token yok → 2 header).
        assert_eq!(headers.len(), 2);
        assert_eq!(headers[0].0.as_str(), "x-amz-date");
        assert_eq!(headers[0].1.to_str().unwrap(), "20150830T123600Z");

        let auth = headers[1].1.to_str().unwrap();
        assert_eq!(
            auth,
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, \
             SignedHeaders=host;x-amz-date, \
             Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31"
        );
    }

    /// Session token → x-amz-security-token hem header'a eklenir hem signed
    /// header listesine girer (sıralı: host;x-amz-date;x-amz-security-token).
    #[test]
    fn session_token_adds_signed_header() {
        let mut s = signer();
        s.session_token = Some("TOKEN123".to_string());
        let now = Utc.with_ymd_and_hms(2015, 8, 30, 12, 36, 0).unwrap();
        let headers = s
            .sign("GET", "https://example.amazonaws.com/", b"", now)
            .expect("sign");
        assert_eq!(headers.len(), 3);
        assert_eq!(headers[1].0.as_str(), "x-amz-security-token");
        assert_eq!(headers[1].1.to_str().unwrap(), "TOKEN123");
        let auth = headers[2].1.to_str().unwrap();
        assert!(
            auth.contains("SignedHeaders=host;x-amz-date;x-amz-security-token"),
            "got: {auth}"
        );
    }

    #[test]
    fn canonical_path_encodes_and_preserves_slash() {
        assert_eq!(canonical_path(""), "/");
        assert_eq!(canonical_path("/"), "/");
        assert_eq!(canonical_path("/posts/123"), "/posts/123");
        // Boşluk %20, '/' korunur.
        assert_eq!(canonical_path("/a b/c"), "/a%20b/c");
    }

    #[test]
    fn canonical_query_sorts_and_encodes() {
        // Sıralama ada göre; '/' query'de encode edilir.
        assert_eq!(canonical_query_string(Some("b=2&a=1")), "a=1&b=2");
        assert_eq!(canonical_query_string(None), "");
        assert_eq!(canonical_query_string(Some("")), "");
    }
}
