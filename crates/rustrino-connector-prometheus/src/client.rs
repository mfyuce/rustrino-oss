use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use reqwest::Client;
use serde::Deserialize;
use std::collections::HashMap;
use tracing::debug;

/// Prometheus HTTP API client (`/api/v1/query`, `/api/v1/query_range`).
#[derive(Debug)]
pub struct PrometheusClient {
    base_url: String,
    http: Client,
}

#[derive(Debug, Deserialize)]
pub struct PromResponse {
    pub status: String,
    #[serde(default)]
    pub error_type: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub data: Option<PromData>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "resultType", content = "result", rename_all = "lowercase")]
pub enum PromData {
    Scalar([serde_json::Value; 2]),
    String([serde_json::Value; 2]),
    Vector(Vec<PromVectorEntry>),
    Matrix(Vec<PromMatrixEntry>),
}

#[derive(Debug, Deserialize)]
pub struct PromVectorEntry {
    pub metric: HashMap<String, String>,
    /// `[timestamp_secs_f64, value_str]`
    pub value: [serde_json::Value; 2],
}

#[derive(Debug, Deserialize)]
pub struct PromMatrixEntry {
    pub metric: HashMap<String, String>,
    /// `[[timestamp_secs_f64, value_str], ...]`
    pub values: Vec<[serde_json::Value; 2]>,
}

impl PrometheusClient {
    pub fn new(base_url: &str, connect: Duration, read: Duration) -> Result<Self> {
        let http = Client::builder()
            .connect_timeout(connect)
            .timeout(read)
            .build()
            .context("reqwest::Client build")?;
        Ok(Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            http,
        })
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// `GET /api/v1/query?query=...&time=...`
    pub async fn instant_query(&self, query: &str, time_secs: Option<f64>) -> Result<PromData> {
        let mut req = self
            .http
            .get(format!("{}/api/v1/query", self.base_url))
            .query(&[("query", query)]);
        if let Some(t) = time_secs {
            req = req.query(&[("time", t.to_string().as_str())]);
        }
        debug!(%query, ?time_secs, "prom instant_query");
        let resp = req.send().await.context("prom instant_query send")?;
        Self::parse(resp).await
    }

    /// `GET /api/v1/query_range?query=...&start=...&end=...&step=...`
    pub async fn range_query(
        &self,
        query: &str,
        start_secs: f64,
        end_secs: f64,
        step: &str,
    ) -> Result<PromData> {
        debug!(%query, start_secs, end_secs, %step, "prom range_query");
        let resp = self
            .http
            .get(format!("{}/api/v1/query_range", self.base_url))
            .query(&[
                ("query", query),
                ("start", &start_secs.to_string()),
                ("end", &end_secs.to_string()),
                ("step", step),
            ])
            .send()
            .await
            .context("prom range_query send")?;
        Self::parse(resp).await
    }

    async fn parse(resp: reqwest::Response) -> Result<PromData> {
        let status = resp.status();
        let bytes = resp.bytes().await.context("prom response body")?;

        let parsed_opt: Option<PromResponse> = serde_json::from_slice(&bytes).ok();
        if let Some(parsed) = parsed_opt {
            if parsed.status != "success" || !status.is_success() {
                let err = parsed.error.or(parsed.error_type).unwrap_or_else(|| {
                    if !status.is_success() {
                        status.to_string()
                    } else {
                        "unknown".to_string()
                    }
                });
                return Err(anyhow!("prom error: {err}"));
            }
            return parsed
                .data
                .ok_or_else(|| anyhow!("prom response: success but no data field"));
        }

        let body = String::from_utf8_lossy(&bytes);
        if !status.is_success() {
            return Err(anyhow!("prom HTTP {status}: {body}"));
        }
        Err(anyhow!("prom JSON parse error: {body}"))
    }
}
