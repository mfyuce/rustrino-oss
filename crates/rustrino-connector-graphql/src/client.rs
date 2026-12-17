use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, AUTHORIZATION};
use reqwest::Client;
use serde_json::Value;
use tracing::debug;

/// GraphQL connector auth modeli (MVP). Static bearer (`auth_bearer_env`) ya da
/// auth'suz; statik `headers` map tüm modlarda gönderilir. (JWT/SigV4 reuse —
/// openapi connector'da var — ileride eklenebilir.)
#[derive(Debug, Clone)]
pub enum AuthMode {
    None,
    Bearer(String),
}

/// Minimal GraphQL HTTP client — tek endpoint'e `POST {query, variables}`.
#[derive(Clone)]
pub struct GraphQlClient {
    url: String,
    http: Client,
    auth: AuthMode,
}

impl std::fmt::Debug for GraphQlClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GraphQlClient")
            .field("url", &self.url)
            .field("auth", &self.auth)
            .finish()
    }
}

impl GraphQlClient {
    pub fn new(
        url: impl Into<String>,
        connect: Duration,
        read: Duration,
        bearer_token: Option<String>,
        extra_headers: Vec<(String, String)>,
    ) -> Result<Self> {
        let mut headers = HeaderMap::new();
        for (k, v) in extra_headers {
            let name = HeaderName::from_bytes(k.as_bytes())
                .map_err(|e| anyhow!("graphql header name `{k}`: {e}"))?;
            let value = HeaderValue::from_str(&v)
                .map_err(|e| anyhow!("graphql header `{k}` value: {e}"))?;
            headers.insert(name, value);
        }

        let http = Client::builder()
            .connect_timeout(connect)
            .timeout(read)
            .default_headers(headers)
            .user_agent(concat!("rustrino/", env!("CARGO_PKG_VERSION")))
            .build()
            .context("graphql reqwest::Client build")?;

        Ok(Self {
            url: url.into(),
            http,
            auth: match bearer_token {
                Some(t) => AuthMode::Bearer(t),
                None => AuthMode::None,
            },
        })
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    pub fn auth_is_none(&self) -> bool {
        matches!(self.auth, AuthMode::None)
    }

    /// GraphQL POST: gövde `{"query": <query>, "variables": <variables>?}`.
    /// 2xx + GraphQL-level `errors[]` yoksa **tam response Value** döner
    /// (caller `json_pointer` ile `data` altına iner). GraphQL spec'i gereği
    /// hatalar 200 + `errors` array'iyle de gelebilir → kontrol edilir.
    pub async fn execute(&self, query: &str, variables: Option<Value>) -> Result<Value> {
        let mut body = serde_json::Map::new();
        body.insert("query".to_string(), Value::String(query.to_string()));
        if let Some(v) = variables {
            body.insert("variables".to_string(), v);
        }

        debug!(url = %self.url, "graphql POST");
        let mut req = self.http.post(&self.url).json(&Value::Object(body));
        if let AuthMode::Bearer(t) = &self.auth {
            req = req.header(AUTHORIZATION, format!("Bearer {t}"));
        }

        let resp = req
            .send()
            .await
            .with_context(|| format!("graphql POST {}", self.url))?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .with_context(|| format!("graphql body {}", self.url))?;
        if !status.is_success() {
            return Err(anyhow!(
                "graphql POST {} → {} body={}",
                self.url,
                status,
                text
            ));
        }

        let v: Value = serde_json::from_str(&text)
            .with_context(|| format!("graphql {}: JSON parse", self.url))?;

        // GraphQL: HTTP 200 + non-empty `errors[]` → application-level hata.
        if let Some(Value::Array(errs)) = v.get("errors") {
            if !errs.is_empty() {
                return Err(anyhow!(
                    "graphql {} errors: {}",
                    self.url,
                    Value::Array(errs.clone())
                ));
            }
        }
        Ok(v)
    }
}
