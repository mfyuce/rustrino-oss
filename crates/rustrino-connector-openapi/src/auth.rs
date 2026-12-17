//! V2-d: JWT / OAuth2 token alma + expiry-aware refresh.
//!
//! Statik `auth_bearer_env` (V1) ile karşılıklı dışlamasız çalışır;
//! ikisi birden config'de olursa **JWT öncelikli**dir. Akış:
//!
//! 1. İlk istek geldiğinde (`current_token`) cache boşsa token endpoint'e
//!    `grant_type` ile gidip access_token + (opsiyonel) refresh_token +
//!    expires_in al.
//! 2. Sonraki isteklerde cache + expiry karşılaştırması yapılır
//!    (`refresh_threshold_secs` default 60 → expiry'den 60s önce refresh).
//! 3. Refresh: `refresh_token` cache'liyse `grant_type=refresh_token`,
//!    yoksa orijinal grant (password / client_credentials) tekrar
//!    uygulanır.
//! 4. Concurrency: read-lock happy path; write-lock altında double-checked
//!    re-read (paralel istekler tek refresh tetikler).
//!
//! Field override'ları yaygın "non-standart" API'ler için
//! (`accessToken`, `tokenValue`, `expiresIn` gibi camelCase varyantları).

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use reqwest::Client;
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::RwLock;
use tracing::debug;

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum JwtGrantType {
    /// `grant_type=password` — username + password env.
    Password,
    /// `grant_type=client_credentials` — client_id + client_secret env.
    ClientCredentials,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum JwtBodyFormat {
    /// `application/x-www-form-urlencoded` — OAuth2 standart.
    #[default]
    Form,
    /// `application/json` — bazı non-OAuth2 API'ler.
    Json,
}

/// Connector config'ten gelen `auth_jwt` block'u.
///
/// Credential alanları **env değişken adı** olarak okunur (config dosyasına
/// plaintext password/secret yazılmaz).
#[derive(Debug, Clone, Deserialize)]
pub struct JwtConfig {
    pub token_url: String,
    pub grant_type: JwtGrantType,
    #[serde(default)]
    pub body_format: JwtBodyFormat,

    pub username_env: Option<String>,
    pub password_env: Option<String>,
    pub client_id_env: Option<String>,
    pub client_secret_env: Option<String>,
    pub scope: Option<String>,

    #[serde(default = "default_access_token_field")]
    pub access_token_field: String,
    #[serde(default = "default_expires_in_field")]
    pub expires_in_field: String,
    #[serde(default = "default_refresh_token_field")]
    pub refresh_token_field: String,
    #[serde(default = "default_refresh_threshold_secs")]
    pub refresh_threshold_secs: u64,
}

fn default_access_token_field() -> String {
    "access_token".to_string()
}
fn default_expires_in_field() -> String {
    "expires_in".to_string()
}
fn default_refresh_token_field() -> String {
    "refresh_token".to_string()
}
fn default_refresh_threshold_secs() -> u64 {
    60
}

#[derive(Debug, Default)]
struct TokenState {
    access_token: Option<String>,
    refresh_token: Option<String>,
    expires_at: Option<Instant>,
}

#[derive(Debug)]
pub struct JwtTokenManager {
    cfg: JwtConfig,
    state: RwLock<TokenState>,
    http: Client,
    /// Builder sırasında env'den çözülmüş credential değerleri.
    /// `username_env="MYAPI_USER"` → `creds.username = std::env::var(...)`.
    creds: ResolvedCreds,
}

#[derive(Debug, Clone, Default)]
struct ResolvedCreds {
    username: Option<String>,
    password: Option<String>,
    client_id: Option<String>,
    client_secret: Option<String>,
}

impl JwtTokenManager {
    /// Builder — env'den credential'ları **şimdi** resolve et (eksikse hata).
    /// Bu sayede missing env hataları config load aşamasında patlar,
    /// ilk request'te değil.
    pub fn new(cfg: JwtConfig, http: Client) -> Result<Arc<Self>> {
        let creds = resolve_creds(&cfg)?;
        Ok(Arc::new(Self {
            cfg,
            state: RwLock::new(TokenState::default()),
            http,
            creds,
        }))
    }

    /// Cache'li/refresh'li mevcut access_token'ı döndür. Eksikse veya
    /// `refresh_threshold_secs` içine girdiyse refresh yap.
    pub async fn current_token(&self) -> Result<String> {
        // Hızlı yol — read lock
        {
            let s = self.state.read().await;
            if let Some(t) = &s.access_token {
                if !is_expiring(s.expires_at, self.cfg.refresh_threshold_secs) {
                    return Ok(t.clone());
                }
            }
        }
        // Yavaş yol — write lock + double-check
        let mut s = self.state.write().await;
        if let Some(t) = &s.access_token {
            if !is_expiring(s.expires_at, self.cfg.refresh_threshold_secs) {
                return Ok(t.clone());
            }
        }
        let prior_refresh = s.refresh_token.clone();
        let new_state = self.fetch_token(prior_refresh.as_deref()).await?;
        *s = new_state;
        s.access_token
            .clone()
            .ok_or_else(|| anyhow!("openapi JWT: token endpoint access_token döndürmedi"))
    }

    async fn fetch_token(&self, prior_refresh: Option<&str>) -> Result<TokenState> {
        let mut params: Vec<(String, String)> = Vec::new();
        match (prior_refresh, self.cfg.grant_type) {
            (Some(rt), _) => {
                params.push(("grant_type".into(), "refresh_token".into()));
                params.push(("refresh_token".into(), rt.to_string()));
            }
            (None, JwtGrantType::Password) => {
                params.push(("grant_type".into(), "password".into()));
                let user = self.creds.username.as_ref().ok_or_else(|| {
                    anyhow!("openapi JWT: password grant için `username_env` gerek")
                })?;
                let pass = self.creds.password.as_ref().ok_or_else(|| {
                    anyhow!("openapi JWT: password grant için `password_env` gerek")
                })?;
                params.push(("username".into(), user.clone()));
                params.push(("password".into(), pass.clone()));
            }
            (None, JwtGrantType::ClientCredentials) => {
                params.push(("grant_type".into(), "client_credentials".into()));
            }
        }
        // client_id/secret her grant için body'ye eklenir (yaygın pratik).
        if let Some(cid) = &self.creds.client_id {
            params.push(("client_id".into(), cid.clone()));
        }
        if let Some(csec) = &self.creds.client_secret {
            params.push(("client_secret".into(), csec.clone()));
        }
        if let Some(scope) = &self.cfg.scope {
            params.push(("scope".into(), scope.clone()));
        }

        debug!(
            url = %self.cfg.token_url,
            grant = ?self.cfg.grant_type,
            using_refresh = prior_refresh.is_some(),
            "openapi JWT token fetch"
        );
        let req = self.http.post(&self.cfg.token_url);
        let req = match self.cfg.body_format {
            JwtBodyFormat::Form => req.form(&params),
            JwtBodyFormat::Json => {
                let map: serde_json::Map<String, Value> = params
                    .into_iter()
                    .map(|(k, v)| (k, Value::String(v)))
                    .collect();
                req.json(&Value::Object(map))
            }
        };
        let resp = req
            .send()
            .await
            .with_context(|| format!("openapi JWT token POST {}", self.cfg.token_url))?;
        let status = resp.status();
        let body = resp
            .text()
            .await
            .with_context(|| format!("openapi JWT token body {}", self.cfg.token_url))?;
        if !status.is_success() {
            return Err(anyhow!(
                "openapi JWT token POST {} → {} body={}",
                self.cfg.token_url,
                status,
                body
            ));
        }
        let v: Value =
            serde_json::from_str(&body).context("openapi JWT token response JSON parse")?;

        let access = v
            .get(&self.cfg.access_token_field)
            .and_then(Value::as_str)
            .ok_or_else(|| {
                anyhow!(
                    "openapi JWT response'ta `{}` alanı yok / string değil",
                    self.cfg.access_token_field
                )
            })?
            .to_string();
        let refresh = v
            .get(&self.cfg.refresh_token_field)
            .and_then(Value::as_str)
            .map(str::to_string)
            // Refresh grant'ında yeni refresh dönmediyse eskiyi koru.
            .or_else(|| prior_refresh.map(str::to_string));
        let expires_at = v
            .get(&self.cfg.expires_in_field)
            .and_then(Value::as_u64)
            .map(|secs| Instant::now() + Duration::from_secs(secs));

        Ok(TokenState {
            access_token: Some(access),
            refresh_token: refresh,
            expires_at,
        })
    }
}

fn is_expiring(at: Option<Instant>, threshold_secs: u64) -> bool {
    match at {
        // expires_in dönmediyse expiry-aware kararı veremiyoruz; non-expiring varsay.
        None => false,
        Some(t) => Instant::now() + Duration::from_secs(threshold_secs) >= t,
    }
}

fn resolve_creds(cfg: &JwtConfig) -> Result<ResolvedCreds> {
    let read = |env_name: &Option<String>, label: &str| -> Result<Option<String>> {
        match env_name {
            None => Ok(None),
            Some(name) => Ok(Some(std::env::var(name).with_context(|| {
                format!("openapi JWT: {label}=`{name}` env değişkeni set değil")
            })?)),
        }
    };
    Ok(ResolvedCreds {
        username: read(&cfg.username_env, "username_env")?,
        password: read(&cfg.password_env, "password_env")?,
        client_id: read(&cfg.client_id_env, "client_id_env")?,
        client_secret: read(&cfg.client_secret_env, "client_secret_env")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn is_expiring_handles_no_expiry() {
        assert!(!is_expiring(None, 60));
    }

    #[test]
    fn is_expiring_in_threshold_window() {
        let near = Instant::now() + Duration::from_secs(30);
        assert!(is_expiring(Some(near), 60));
    }

    #[test]
    fn is_expiring_far_future() {
        let far = Instant::now() + Duration::from_secs(3600);
        assert!(!is_expiring(Some(far), 60));
    }
}
