//! R08f: OpenAPI response pagination.
//!
//! REST API'ları arasında pagination için tek bir standart yok; bu yüzden
//! stil **config-driven** seçilir (`pagination` connector option'ı). Üç stil
//! desteklenir:
//!
//! - **`link_header`**: RFC 8288 `Link: <url>; rel="next"` response header'ını
//!   takip et (mutlak URL fetch).
//! - **`cursor`**: response body'deki bir alandan (`next_page_token` / `next`,
//!   dotted-path destekli) cursor oku → sonraki istekte query param olarak
//!   gönder.
//! - **`page`**: artan sayfa numarası query param'ı (`page=1,2,…`); sayfa boş
//!   dönene (ya da `size` biliniyorsa `size`'dan az dönene) kadar.
//!
//! Tüm stiller `max_pages` güvenlik tavanına sahiptir (default 50); tavan
//! aşılırsa `warn!` ile loglanır — sessiz truncation yok.
//!
//! Pagination tanımlı **değilse** (`cfg = None`) tek istek atılır; davranış
//! R08f öncesiyle birebir aynıdır.

use anyhow::Result;
use serde::Deserialize;
use serde_json::Value;
use tracing::{debug, warn};

use crate::client::OpenApiClient;
use crate::flatten::rows_from_value;

fn default_max_pages() -> usize {
    50
}
fn default_page_param() -> String {
    "page".to_string()
}
fn default_start_page() -> i64 {
    1
}

/// `pagination` connector option'ı. `style` alanı stil seçer.
///
/// ```json
/// { "style": "link_header", "max_pages": 100 }
/// { "style": "cursor", "next_field": "meta.next_cursor", "token_param": "cursor" }
/// { "style": "page", "page_param": "page", "size_param": "per_page", "size": 100 }
/// ```
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(tag = "style", rename_all = "snake_case")]
pub enum PaginationConfig {
    /// RFC 8288 `Link` header `rel="next"`.
    LinkHeader {
        #[serde(default = "default_max_pages")]
        max_pages: usize,
    },
    /// Body cursor → query param.
    Cursor {
        /// Body'de cursor'un okunacağı alan; dotted-path destekli
        /// (`meta.next`). null / boş string / object / array → "son sayfa".
        next_field: String,
        /// Cursor'un gönderileceği query param adı.
        token_param: String,
        /// İlk isteğe eklenecek opsiyonel başlangıç cursor'u.
        #[serde(default)]
        start_token: Option<String>,
        #[serde(default = "default_max_pages")]
        max_pages: usize,
    },
    /// Artan sayfa numarası query param'ı.
    Page {
        #[serde(default = "default_page_param")]
        page_param: String,
        #[serde(default = "default_start_page")]
        start_page: i64,
        /// Opsiyonel sayfa-boyutu query param'ı (`per_page`).
        #[serde(default)]
        size_param: Option<String>,
        /// Sayfa boyutu; verilirse "satır sayısı < size → son sayfa" durağı
        /// aktif olur. Yoksa boş sayfa görülene kadar devam edilir.
        #[serde(default)]
        size: Option<i64>,
        #[serde(default = "default_max_pages")]
        max_pages: usize,
    },
}

/// Tüm sayfaları getir; her sayfanın ham JSON yanıtı (sırayla) döner.
/// `cfg = None` → tek istek (pagination yok).
pub async fn fetch_all_pages(
    client: &OpenApiClient,
    path: &str,
    base_query: Option<&str>,
    cfg: Option<&PaginationConfig>,
) -> Result<Vec<Value>> {
    match cfg {
        None => Ok(vec![client.get_json(path, base_query).await?]),
        Some(PaginationConfig::LinkHeader { max_pages }) => {
            fetch_link_header(client, path, base_query, *max_pages).await
        }
        Some(PaginationConfig::Cursor {
            next_field,
            token_param,
            start_token,
            max_pages,
        }) => {
            fetch_cursor(
                client,
                path,
                base_query,
                next_field,
                token_param,
                start_token.as_deref(),
                *max_pages,
            )
            .await
        }
        Some(PaginationConfig::Page {
            page_param,
            start_page,
            size_param,
            size,
            max_pages,
        }) => {
            fetch_page(
                client,
                path,
                base_query,
                page_param,
                *start_page,
                size_param.as_deref(),
                *size,
                *max_pages,
            )
            .await
        }
    }
}

/// `link_header`: ilk sayfayı çek, `Link` header'ındaki `rel="next"` mutlak
/// URL'ini takip et.
async fn fetch_link_header(
    client: &OpenApiClient,
    path: &str,
    base_query: Option<&str>,
    max_pages: usize,
) -> Result<Vec<Value>> {
    let mut pages = Vec::new();
    let (first, link) = client.get_json_with_link(path, base_query).await?;
    pages.push(first);
    let mut next = link.as_deref().and_then(parse_link_next);
    while let Some(url) = next {
        if pages.len() >= max_pages {
            warn!(
                max_pages,
                "openapi pagination(link_header): max_pages tavanına ulaşıldı — kalan sayfalar atlandı"
            );
            break;
        }
        debug!(%url, "openapi pagination(link_header) next");
        let (body, link) = client.get_json_abs_with_link(&url).await?;
        pages.push(body);
        next = link.as_deref().and_then(parse_link_next);
    }
    Ok(pages)
}

/// `cursor`: body'deki `next_field`'tan cursor oku → `token_param` query'siyle
/// sonraki sayfayı iste. Cursor yoksa dur.
#[allow(clippy::too_many_arguments)]
async fn fetch_cursor(
    client: &OpenApiClient,
    path: &str,
    base_query: Option<&str>,
    next_field: &str,
    token_param: &str,
    start_token: Option<&str>,
    max_pages: usize,
) -> Result<Vec<Value>> {
    let mut pages = Vec::new();
    let mut token: Option<String> = start_token.map(|s| s.to_string());
    loop {
        let extra: Vec<(String, String)> = match &token {
            Some(t) => vec![(token_param.to_string(), t.clone())],
            None => vec![],
        };
        let query = append_query(base_query, &extra);
        let body = client.get_json(path, query.as_deref()).await?;
        let next = json_path_str(&body, next_field);
        pages.push(body);
        match next {
            Some(t) => {
                if pages.len() >= max_pages {
                    warn!(
                        max_pages,
                        "openapi pagination(cursor): max_pages tavanına ulaşıldı — kalan sayfalar atlandı"
                    );
                    break;
                }
                debug!(token = %t, "openapi pagination(cursor) next");
                token = Some(t);
            }
            None => break,
        }
    }
    Ok(pages)
}

/// `page`: artan sayfa numarası. Sayfa boş (ya da `size` biliniyorsa
/// `size`'dan az satır) dönene kadar devam.
#[allow(clippy::too_many_arguments)]
async fn fetch_page(
    client: &OpenApiClient,
    path: &str,
    base_query: Option<&str>,
    page_param: &str,
    start_page: i64,
    size_param: Option<&str>,
    size: Option<i64>,
    max_pages: usize,
) -> Result<Vec<Value>> {
    let mut pages = Vec::new();
    let mut page_num = start_page;
    let mut fetched = 0usize;
    loop {
        let mut extra: Vec<(String, String)> = vec![(page_param.to_string(), page_num.to_string())];
        if let (Some(sp), Some(sz)) = (size_param, size) {
            extra.push((sp.to_string(), sz.to_string()));
        }
        let query = append_query(base_query, &extra);
        let body = client.get_json(path, query.as_deref()).await?;
        let row_count = rows_from_value(&body).map(|r| r.len()).unwrap_or(0);
        pages.push(body);
        fetched += 1;

        // Durak koşulu: size biliniyorsa "satır < size", yoksa "boş sayfa".
        let last_page = match size {
            Some(sz) if sz > 0 => (row_count as i64) < sz,
            _ => row_count == 0,
        };
        if last_page {
            break;
        }
        if fetched >= max_pages {
            warn!(
                max_pages,
                "openapi pagination(page): max_pages tavanına ulaşıldı — kalan sayfalar atlandı"
            );
            break;
        }
        page_num += 1;
    }
    Ok(pages)
}

/// `base&k1=v1&k2=v2` — base query string'e ek param'ları percent-encode'lu
/// ekle. Hepsi boşsa `None`.
fn append_query(base: Option<&str>, extra: &[(String, String)]) -> Option<String> {
    let mut parts: Vec<String> = Vec::new();
    if let Some(b) = base {
        if !b.is_empty() {
            parts.push(b.to_string());
        }
    }
    for (k, v) in extra {
        parts.push(format!("{}={}", k, urlencoding::encode(v)));
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("&"))
    }
}

/// RFC 8288 `Link` header'ından `rel="next"` URL'sini ayıkla. Örn:
/// `<https://api/x?page=2>; rel="next", <https://api/x?page=9>; rel="last"`.
pub(crate) fn parse_link_next(header: &str) -> Option<String> {
    for part in header.split(',') {
        let part = part.trim();
        let mut segs = part.split(';');
        let url_seg = match segs.next() {
            Some(s) => s.trim(),
            None => continue,
        };
        if url_seg.len() < 2 || !url_seg.starts_with('<') || !url_seg.ends_with('>') {
            continue;
        }
        let url = &url_seg[1..url_seg.len() - 1];
        let is_next = segs.any(|s| {
            s.trim()
                .strip_prefix("rel=")
                .map(|r| r.trim_matches('"').eq_ignore_ascii_case("next"))
                .unwrap_or(false)
        });
        if is_next {
            return Some(url.to_string());
        }
    }
    None
}

/// Dotted-path ile body'den string/numeric cursor oku. null / boş string /
/// bool / array / object → `None` (cursor yok = son sayfa).
fn json_path_str(value: &Value, path: &str) -> Option<String> {
    let mut cur = value;
    for seg in path.split('.') {
        cur = cur.get(seg)?;
    }
    match cur {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn link_next_basic() {
        let h = r#"<https://api/x?page=2>; rel="next", <https://api/x?page=9>; rel="last""#;
        assert_eq!(parse_link_next(h).as_deref(), Some("https://api/x?page=2"));
    }

    #[test]
    fn link_next_only_last_returns_none() {
        let h = r#"<https://api/x?page=1>; rel="prev", <https://api/x?page=9>; rel="last""#;
        assert_eq!(parse_link_next(h), None);
    }

    #[test]
    fn link_next_unquoted_rel_and_extra_params() {
        // rel değeri tırnaksız + ekstra param (title) toleranslı.
        let h = r#"<https://api/x?cursor=abc>; rel=next; title="Next page""#;
        assert_eq!(
            parse_link_next(h).as_deref(),
            Some("https://api/x?cursor=abc")
        );
    }

    #[test]
    fn link_next_empty_header() {
        assert_eq!(parse_link_next(""), None);
        assert_eq!(parse_link_next("garbage without brackets"), None);
    }

    #[test]
    fn append_query_merges_and_encodes() {
        assert_eq!(append_query(None, &[]), None);
        assert_eq!(
            append_query(Some("a=1"), &[("page".into(), "2".into())]).as_deref(),
            Some("a=1&page=2")
        );
        // base boş ise sadece extra.
        assert_eq!(
            append_query(Some(""), &[("page".into(), "3".into())]).as_deref(),
            Some("page=3")
        );
        // değer percent-encode edilir.
        assert_eq!(
            append_query(None, &[("c".into(), "a b&c".into())]).as_deref(),
            Some("c=a%20b%26c")
        );
    }

    #[test]
    fn json_path_str_dotted_and_types() {
        let v = json!({"meta": {"next": "tok123"}, "page": 4, "done": false, "empty": ""});
        assert_eq!(json_path_str(&v, "meta.next").as_deref(), Some("tok123"));
        // numeric cursor → string'e çevrilir.
        assert_eq!(json_path_str(&v, "page").as_deref(), Some("4"));
        // boş string / bool / eksik alan → None (son sayfa sinyali).
        assert_eq!(json_path_str(&v, "empty"), None);
        assert_eq!(json_path_str(&v, "done"), None);
        assert_eq!(json_path_str(&v, "missing"), None);
        assert_eq!(json_path_str(&v, "meta.missing"), None);
    }

    #[test]
    fn config_parse_link_header_defaults() {
        let cfg: PaginationConfig =
            serde_json::from_value(json!({"style": "link_header"})).unwrap();
        assert_eq!(cfg, PaginationConfig::LinkHeader { max_pages: 50 });
    }

    #[test]
    fn config_parse_cursor() {
        let cfg: PaginationConfig = serde_json::from_value(json!({
            "style": "cursor",
            "next_field": "meta.next_cursor",
            "token_param": "cursor",
            "max_pages": 10
        }))
        .unwrap();
        assert_eq!(
            cfg,
            PaginationConfig::Cursor {
                next_field: "meta.next_cursor".into(),
                token_param: "cursor".into(),
                start_token: None,
                max_pages: 10,
            }
        );
    }

    #[test]
    fn config_parse_page_defaults() {
        let cfg: PaginationConfig = serde_json::from_value(json!({"style": "page"})).unwrap();
        assert_eq!(
            cfg,
            PaginationConfig::Page {
                page_param: "page".into(),
                start_page: 1,
                size_param: None,
                size: None,
                max_pages: 50,
            }
        );
    }

    #[test]
    fn config_parse_unknown_style_errors() {
        let r: Result<PaginationConfig, _> = serde_json::from_value(json!({"style": "wat"}));
        assert!(r.is_err());
    }
}
