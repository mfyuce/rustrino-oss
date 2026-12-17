use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use chrono::Utc;
use moka::future::Cache;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, AUTHORIZATION, CONTENT_TYPE};
use reqwest::Client;
use serde_json::Value;
use tracing::debug;

use crate::auth::JwtTokenManager;
use crate::sigv4::SigV4Signer;

/// R08j: response cache hit/miss sayaçları (process-global, `/metrics` için).
pub static RESPONSE_CACHE_HITS: AtomicU64 = AtomicU64::new(0);
pub static RESPONSE_CACHE_MISSES: AtomicU64 = AtomicU64::new(0);

/// `(hits, misses)` — `oa_*` response cache. Cache kapalıyken ikisi de 0.
pub fn response_cache_stats() -> (u64, u64) {
    (
        RESPONSE_CACHE_HITS.load(Ordering::Relaxed),
        RESPONSE_CACHE_MISSES.load(Ordering::Relaxed),
    )
}

/// Cache değeri: parse edilmiş JSON gövde + ham `Link` header (pagination
/// hit'te de çalışsın diye). `Arc` ile ucuz klonlanır.
type CachedResponse = Arc<(Value, Option<String>)>;

/// Minimal OpenAPI HTTP client.
///
/// Auth modeli:
/// - **Static bearer** (`auth_bearer_env` → tek string env'den okunan
///   token, V1 davranışı): per-request `Authorization: Bearer <token>`.
/// - **JWT/OAuth2** (`auth_jwt` block, V2-d): [`JwtTokenManager`] üzerinden
///   token endpoint'e gidip dinamik token al; expires_in geldiyse refresh
///   et (`refresh_token` varsa, yoksa kullanıcı adı/şifre ile re-login).
///   JWT tanımlı ise statik bearer'dan **öncelikli**.
/// - **AWS SigV4** (`auth_sigv4` block, R08k): [`SigV4Signer`] her isteği
///   imzalar (method + URI + query + host + x-amz-date + payload hash) ve
///   `Authorization` + `x-amz-date` (+ opsiyonel `x-amz-security-token`)
///   header'larını üretir. Bearer/JWT'den farklı olarak tek string değil
///   istek-bağımlı header seti döner.
/// - **None** — Authorization header gönderilmez.
///
/// Statik header'lar (`headers` map) tüm modlarda gönderilir.
#[derive(Debug, Clone)]
pub enum AuthMode {
    None,
    Bearer(String),
    Jwt(Arc<JwtTokenManager>),
    SigV4(Arc<SigV4Signer>),
}

#[derive(Clone)]
pub struct OpenApiClient {
    base_url: String,
    http: Client,
    auth: AuthMode,
    /// R08j: opsiyonel in-process TTL response cache, mutlak URL ile
    /// anahtarlanır. `None` → cache kapalı (default; geriye dönük).
    response_cache: Option<Cache<String, CachedResponse>>,
}

impl std::fmt::Debug for OpenApiClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenApiClient")
            .field("base_url", &self.base_url)
            .field("auth", &self.auth)
            .field("response_cache", &self.response_cache.is_some())
            .finish()
    }
}

impl OpenApiClient {
    pub fn new(
        base_url: impl Into<String>,
        connect: Duration,
        read: Duration,
        bearer_token: Option<String>,
        extra_headers: Vec<(String, String)>,
    ) -> Result<Self> {
        Self::with_auth(
            base_url,
            connect,
            read,
            match bearer_token {
                Some(t) => AuthMode::Bearer(t),
                None => AuthMode::None,
            },
            extra_headers,
        )
    }

    pub fn with_auth(
        base_url: impl Into<String>,
        connect: Duration,
        read: Duration,
        auth: AuthMode,
        extra_headers: Vec<(String, String)>,
    ) -> Result<Self> {
        let mut headers = HeaderMap::new();
        for (k, v) in extra_headers {
            let name = reqwest::header::HeaderName::from_bytes(k.as_bytes())
                .map_err(|e| anyhow!("OpenAPI header name `{k}`: {e}"))?;
            let value = HeaderValue::from_str(&v)
                .map_err(|e| anyhow!("OpenAPI header `{k}` value: {e}"))?;
            headers.insert(name, value);
        }

        let http = Client::builder()
            .connect_timeout(connect)
            .timeout(read)
            .default_headers(headers)
            .user_agent(concat!("rustrino/", env!("CARGO_PKG_VERSION")))
            .build()
            .context("reqwest::Client build")?;

        Ok(Self {
            base_url: base_url.into().trim_end_matches('/').to_string(),
            http,
            auth,
            response_cache: None,
        })
    }

    /// R08j: in-process TTL response cache'i aç. `ttl` sıfır → no-op (kapalı
    /// kalır). `capacity` 0 → default 256 girdi. Builder-style: mevcut
    /// `new`/`with_auth` çağrıları değişmeden çalışır (cache kapalı default).
    pub fn with_response_cache(mut self, ttl: Duration, capacity: u64) -> Self {
        if ttl.is_zero() {
            return self;
        }
        let cap = if capacity == 0 { 256 } else { capacity };
        self.response_cache = Some(Cache::builder().time_to_live(ttl).max_capacity(cap).build());
        self
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Spec HTTP fetch'inde aynı auth + timeout bağlamını yeniden kullanmak
    /// için iç reqwest client'ını ödünç ver.
    pub fn http_client(&self) -> &Client {
        &self.http
    }

    /// `<base>/<path>?<query>` mutlak URL'i kur. Path başında '/' opsiyonel.
    fn build_url(&self, path: &str, query: Option<&str>) -> String {
        let path = path.trim_start_matches('/');
        match query {
            Some(q) if !q.is_empty() => format!("{}/{}?{}", self.base_url, path, q),
            _ => format!("{}/{}", self.base_url, path),
        }
    }

    /// Mutlak URL'e GET → (parse edilmiş JSON gövde, ham `Link` response
    /// header'ı). Auth header'ı her istekte dinamik inject edilir (JWT
    /// modunda token expiry'ye göre yenilenir). `Link` header'ı R08f
    /// pagination (RFC 8288 `rel="next"`) için döndürülür; body tüketilmeden
    /// önce okunur.
    async fn get_url(&self, url: &str) -> Result<(Value, Option<String>)> {
        // R08j: cache hit → ağ isteği yok. Anahtar mutlak URL; değer
        // `(body, link)` Arc'ta. Authorization header URL'e girmediği için
        // farklı token'lar aynı URL'i paylaşır — connector tek auth bağlamı
        // taşıdığından güvenli.
        if let Some(cache) = &self.response_cache {
            if let Some(hit) = cache.get(url).await {
                RESPONSE_CACHE_HITS.fetch_add(1, Ordering::Relaxed);
                debug!(url, "openapi GET (cache hit)");
                return Ok((*hit).clone());
            }
            RESPONSE_CACHE_MISSES.fetch_add(1, Ordering::Relaxed);
        }

        debug!(url, "openapi GET");
        let mut req = self.http.get(url);
        for (name, value) in self.auth_headers("GET", url, b"").await? {
            req = req.header(name, value);
        }
        let resp = req.send().await.with_context(|| format!("GET {url}"))?;
        let status = resp.status();
        let link = resp
            .headers()
            .get(reqwest::header::LINK)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string());
        let body = resp.text().await.with_context(|| format!("body {url}"))?;
        if !status.is_success() {
            anyhow::bail!(
                "openapi GET {url} → {status} body={}",
                truncate_for_error(&body)
            );
        }
        let value = serde_json::from_str::<Value>(&body)
            .with_context(|| format!("openapi {url}: JSON parse"))?;

        if let Some(cache) = &self.response_cache {
            cache
                .insert(url.to_string(), Arc::new((value.clone(), link.clone())))
                .await;
        }
        Ok((value, link))
    }

    /// `GET <base>/<path>?<query>`. Path başında '/' opsiyonel — biz
    /// canonicalize ederiz.
    pub async fn get_json(&self, path: &str, query: Option<&str>) -> Result<Value> {
        let url = self.build_url(path, query);
        self.get_url(&url).await.map(|(v, _)| v)
    }

    /// `get_json` gibi ama ham `Link` response header'ını da döndürür
    /// (R08f Link-header pagination).
    pub async fn get_json_with_link(
        &self,
        path: &str,
        query: Option<&str>,
    ) -> Result<(Value, Option<String>)> {
        let url = self.build_url(path, query);
        self.get_url(&url).await
    }

    /// `Link` header'ındaki `rel="next"` mutlak URL'ini takip et — aynı
    /// auth/timeout bağlamı kullanılır. Body + bir sonraki sayfanın `Link`
    /// header'ı döner.
    pub async fn get_json_abs_with_link(&self, url: &str) -> Result<(Value, Option<String>)> {
        self.get_url(url).await
    }

    /// R08h: yazma isteği (`POST`/`PUT`/`DELETE`) — `body` JSON gövdesi
    /// gönderilir, response gövdesi (varsa JSON) döner. Auth header'ı
    /// GET ile aynı şekilde inject edilir. Cache'e dokunmaz (yazma idempotent
    /// değil). 2xx dışı status → hata.
    pub async fn write_json(
        &self,
        method: WriteMethod,
        path: &str,
        query: Option<&str>,
        body: &Value,
    ) -> Result<Value> {
        let url = self.build_url(path, query);
        debug!(url, ?method, "openapi WRITE");
        // Gövdeyi tek sefer serialize et — SigV4 payload hash'i gönderilen
        // byte'larla birebir eşleşmeli. `req.json` da aynı `serde_json::to_vec`'i
        // kullandığından wire-byte'lar özdeş (davranış değişmez).
        let bytes = serde_json::to_vec(body).context("openapi write body serialize")?;
        let mut req = match method {
            WriteMethod::Post => self.http.post(&url),
            WriteMethod::Put => self.http.put(&url),
            WriteMethod::Delete => self.http.delete(&url),
        };
        req = req
            .header(CONTENT_TYPE, "application/json")
            .body(bytes.clone());
        for (name, value) in self.auth_headers(method.as_str(), &url, &bytes).await? {
            req = req.header(name, value);
        }
        let resp = req
            .send()
            .await
            .with_context(|| format!("{method:?} {url}"))?;
        let status = resp.status();
        let text = resp.text().await.with_context(|| format!("body {url}"))?;
        if !status.is_success() {
            anyhow::bail!("openapi {method:?} {url} → {status} body={text}");
        }
        // Yazma response'ı boş olabilir (204) ya da JSON dönebilir; boşsa Null.
        if text.trim().is_empty() {
            Ok(Value::Null)
        } else {
            serde_json::from_str::<Value>(&text)
                .with_context(|| format!("openapi {url}: write response JSON parse"))
        }
    }

    /// R08h build-time guard: connector auth'suz mu? `writable` connector'lar
    /// auth'suz olamaz (yanlışlıkla açık yazma yüzeyi engellenir).
    pub fn auth_is_none(&self) -> bool {
        matches!(self.auth, AuthMode::None)
    }

    /// İstek-bağımlı auth header'ları. Bearer/JWT tek `Authorization` döner;
    /// SigV4 method+URL+body üzerinden imzalayıp `Authorization` + `x-amz-date`
    /// (+ opsiyonel `x-amz-security-token`) döner. `None` → boş liste.
    async fn auth_headers(
        &self,
        method: &str,
        url: &str,
        body: &[u8],
    ) -> Result<Vec<(HeaderName, HeaderValue)>> {
        match &self.auth {
            AuthMode::None => Ok(Vec::new()),
            AuthMode::Bearer(t) => Ok(vec![(
                AUTHORIZATION,
                HeaderValue::from_str(&format!("Bearer {t}"))
                    .context("openapi Bearer Authorization header")?,
            )]),
            AuthMode::Jwt(mgr) => {
                let t = mgr.current_token().await?;
                Ok(vec![(
                    AUTHORIZATION,
                    HeaderValue::from_str(&format!("Bearer {t}"))
                        .context("openapi JWT Authorization header")?,
                )])
            }
            AuthMode::SigV4(signer) => signer.sign(method, url, body, Utc::now()),
        }
    }
}

/// R08h: desteklenen HTTP yazma metodları.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteMethod {
    Post,
    Put,
    Delete,
}

impl WriteMethod {
    /// SigV4 canonical request için upper-case HTTP verb.
    fn as_str(self) -> &'static str {
        match self {
            WriteMethod::Post => "POST",
            WriteMethod::Put => "PUT",
            WriteMethod::Delete => "DELETE",
        }
    }
}

/// Upstream error bodies can be huge or contain data; cap what goes into error text.
/// Cuts on a char boundary (never slices bytes blindly: TBD-39).
fn truncate_for_error(body: &str) -> String {
    const MAX_CHARS: usize = 512;
    let mut it = body.chars();
    let head: String = it.by_ref().take(MAX_CHARS).collect();
    if it.next().is_some() {
        format!("{head}…[truncated]")
    } else {
        head
    }
}

#[cfg(test)]
mod truncate_for_error_tests {
    use super::truncate_for_error;

    #[test]
    fn short_body_is_unchanged() {
        assert_eq!(truncate_for_error("boom"), "boom");
    }

    #[test]
    fn long_multibyte_body_is_cut_on_char_boundary() {
        let body = "ş".repeat(5000);
        let out = truncate_for_error(&body);
        assert!(out.ends_with("[truncated]"));
        assert!(out.chars().count() < 600);
    }
}
