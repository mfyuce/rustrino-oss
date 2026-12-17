//! OpenAPI 3.x spec parse + GET endpoint enumeration (V2 altyapı).
//!
//! Tüm GET endpoint'leri (parametersiz, path-param'lı, query-param'lı)
//! döndürülür. Caller (`connector.rs`) `is_parameter_free()` ile filter
//! edip uygun olanları V2-a'da `MemTable` olarak register eder; geri
//! kalan path-param'lı / required-query'li endpoint'ler V2-b/c'deki
//! `OpenApiTableProvider` (lazy + filter pushdown) için ayrılır.
//!
//! - Table name: `operation_id` varsa snake_case'i (`listPosts` →
//!   `list_posts`); yoksa path'in son non-template segmenti
//!   (örn `/posts/{id}` → `posts`).
//! - `path_params`: openapiv3 `Parameter::Path` listesi + path
//!   template'inden çıkarılan `{x}` placeholder'ları (defansif birleşim).
//!   Her path-param `required=true`.
//! - `query_params`: openapiv3 `Parameter::Query` listesi (header/cookie
//!   atlanır — statik `headers` config'le karşılanır).
//! - Tip mapping: openapiv3 Parameter schema'sından Arrow tipine
//!   (`Utf8` / `Int64` / `Float64` / `Boolean`); ref → components.schemas
//!   resolve, transitive ref Utf8 fallback.
//!
//! Hariç:
//! - `requestBody`: GET'lerde nadir; atlanır.
//! - Response schema discovery: `schema_parser.rs` modülünde, ayrı
//!   `parse_response_fields(op, components)` fonksiyonu üzerinden.

use anyhow::{anyhow, Context, Result};
use datafusion::arrow::datatypes::DataType;
use openapiv3::{
    Components, OpenAPI, Operation, Parameter, ParameterSchemaOrContent, ReferenceOr, Schema,
    SchemaKind, Type,
};

/// V2-b/c için endpoint parametre bilgisi — TableProvider filter
/// pushdown sırasında hangi WHERE ifadelerinin path/query'e map
/// edileceğini bilmek için kullanılır.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndpointParam {
    /// OpenAPI'deki parametre adı (örn `id`, `category`). Aynı zamanda
    /// table kolonu adı olarak da kullanılır.
    pub name: String,
    /// Path-param her zaman `true`; query/header/cookie spec'in
    /// `required` flag'ine göre.
    pub required: bool,
    /// Arrow tipi — `infer_arrow_type` ile schema'dan türetilir.
    /// Schema yoksa Utf8 (defansif).
    pub data_type: DataType,
}

/// Spec'ten keşfedilen bir GET endpoint'i. Path-param'sız ve required
/// query'siz olanlar V2-a'da `MemTable` olarak register edilir; path-
/// param'lı veya required query'li olanlar V2-b/c'deki
/// `OpenApiTableProvider`'a (lazy + filter pushdown) yönlendirilir.
#[derive(Debug, Clone)]
pub struct DiscoveredEndpoint {
    /// `register_table` adı (snake_case, idempotent).
    pub table_name: String,
    /// HTTP path, base_url'a göre rölatif (örn `/posts`, `/users/{id}`).
    pub http_path: String,
    /// `{name}` template'lerinden çıkarılmış path parametreleri (her
    /// zaman `required=true`).
    pub path_params: Vec<EndpointParam>,
    /// `?name=value` query parametreleri (V2-a'da hepsi optional kabul;
    /// V2-c'de filter pushdown).
    pub query_params: Vec<EndpointParam>,
}

impl DiscoveredEndpoint {
    /// V2-a uygunluğu: hiç path param yok ve hiç required query/header/
    /// cookie yok. Bu endpoint'ler register sırasında eager probe fetch
    /// + MemTable olarak kayıt edilebilir.
    pub fn is_parameter_free(&self) -> bool {
        self.path_params.is_empty() && self.query_params.iter().all(|p| !p.required)
    }
}

/// Spec metni → register edilecek endpoint listesi.
///
/// JSON ve YAML kabul edilir (R08i); Swagger 2.0 spec'leri otomatik 3.0'a
/// dönüştürülür. Parse merkezi [`parse_spec`]'tedir.
pub fn discover_endpoints(spec_text: &str) -> Result<Vec<DiscoveredEndpoint>> {
    let spec = parse_spec(spec_text)?;
    discover_from_openapi(&spec)
}

/// Spec metnini (JSON veya YAML, OpenAPI 3.x veya Swagger 2.0) parse edip
/// [`OpenAPI`]'a (3.x model) çevir. Swagger 2.0 ise önce
/// [`crate::swagger2::convert_to_v3`] ile 3.0'a dönüştürülür. **Tek parse
/// noktası** — hem `discover_endpoints` hem `connector.rs` şema keşfi buradan
/// geçer (2.0/YAML desteği downstream'i değiştirmez).
pub fn parse_spec(spec_text: &str) -> Result<OpenAPI> {
    let doc = parse_json_or_yaml(spec_text)?;
    let doc = if crate::swagger2::is_swagger_v2(&doc) {
        crate::swagger2::convert_to_v3(doc)
    } else {
        doc
    };
    serde_json::from_value(doc).context("openapi spec deserialize (3.x model)")
}

/// Spec metnini JSON ya da YAML olarak Value'ya parse et. JSON önce denenir
/// (hızlı/strict); başarısızsa YAML (JSON, YAML'ın alt kümesi).
fn parse_json_or_yaml(text: &str) -> Result<serde_json::Value> {
    match serde_json::from_str::<serde_json::Value>(text) {
        Ok(v) => Ok(v),
        Err(_) => serde_yaml::from_str::<serde_json::Value>(text)
            .context("openapi spec parse (JSON ve YAML denendi, ikisi de başarısız)"),
    }
}

fn discover_from_openapi(spec: &OpenAPI) -> Result<Vec<DiscoveredEndpoint>> {
    let mut out = Vec::new();
    let mut seen_names = std::collections::HashSet::<String>::new();
    let components = spec.components.as_ref();

    for (path, item_ref) in spec.paths.iter() {
        let item = match item_ref {
            ReferenceOr::Item(it) => it,
            ReferenceOr::Reference { .. } => continue,
        };
        let Some(get) = item.get.as_ref() else {
            continue;
        };

        let (path_params, query_params) =
            extract_params(path, &item.parameters, &get.parameters, components);

        let raw_name = derive_table_name(get, path);
        let name = unique_name(&raw_name, &mut seen_names);

        out.push(DiscoveredEndpoint {
            table_name: name,
            http_path: path.clone(),
            path_params,
            query_params,
        });
    }
    Ok(out)
}

/// Path-level + operation-level parametrelerini birleştir, path/query
/// listelerine ayır. Header ve cookie parametreleri V2-b/c kapsamı dışı
/// (statik `headers` config'le karşılanır).
fn extract_params(
    path: &str,
    path_level: &[ReferenceOr<Parameter>],
    op_level: &[ReferenceOr<Parameter>],
    components: Option<&Components>,
) -> (Vec<EndpointParam>, Vec<EndpointParam>) {
    let mut path_params: Vec<EndpointParam> = Vec::new();
    let mut query_params: Vec<EndpointParam> = Vec::new();
    let mut seen_path: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut seen_query: std::collections::HashSet<String> = std::collections::HashSet::new();

    for p in path_level.iter().chain(op_level.iter()) {
        let p = match p {
            ReferenceOr::Item(p) => p,
            ReferenceOr::Reference { .. } => continue,
        };
        match p {
            Parameter::Path { parameter_data, .. } => {
                if seen_path.insert(parameter_data.name.clone()) {
                    path_params.push(EndpointParam {
                        name: parameter_data.name.clone(),
                        required: true,
                        data_type: param_data_type(&parameter_data.format, components),
                    });
                }
            }
            Parameter::Query { parameter_data, .. } => {
                if seen_query.insert(parameter_data.name.clone()) {
                    query_params.push(EndpointParam {
                        name: parameter_data.name.clone(),
                        required: parameter_data.required,
                        data_type: param_data_type(&parameter_data.format, components),
                    });
                }
            }
            // Header/Cookie V2-b/c'de pushdown'a girmez (statik header
            // config'le karşılanmalı). Discover sırasında atla.
            Parameter::Header { .. } | Parameter::Cookie { .. } => continue,
        }
    }

    // Path template'inde belirtilmiş ama parameter listesinde geçmeyen
    // `{x}` placeholder'larını da defansif olarak path_params'a ekle
    // (Utf8 default tip).
    for placeholder in iter_path_placeholders(path) {
        if seen_path.insert(placeholder.to_string()) {
            path_params.push(EndpointParam {
                name: placeholder.to_string(),
                required: true,
                data_type: DataType::Utf8,
            });
        }
    }

    (path_params, query_params)
}

fn iter_path_placeholders(path: &str) -> impl Iterator<Item = &str> {
    path.split('/').filter_map(|seg| {
        if seg.starts_with('{') && seg.ends_with('}') && seg.len() >= 2 {
            Some(&seg[1..seg.len() - 1])
        } else {
            None
        }
    })
}

fn param_data_type(
    schema_or_content: &ParameterSchemaOrContent,
    components: Option<&Components>,
) -> DataType {
    match schema_or_content {
        ParameterSchemaOrContent::Schema(sref) => {
            let resolved = match sref {
                ReferenceOr::Item(s) => Some(s),
                ReferenceOr::Reference { reference } => {
                    resolve_components_schema(reference, components)
                }
            };
            match resolved {
                Some(s) => primitive_arrow_type(s),
                None => DataType::Utf8,
            }
        }
        ParameterSchemaOrContent::Content(_) => DataType::Utf8,
    }
}

fn primitive_arrow_type(schema: &Schema) -> DataType {
    match &schema.schema_kind {
        SchemaKind::Type(Type::Integer(_)) => DataType::Int64,
        SchemaKind::Type(Type::Number(_)) => DataType::Float64,
        SchemaKind::Type(Type::Boolean(_)) => DataType::Boolean,
        SchemaKind::Type(Type::String(_)) => DataType::Utf8,
        // Object/Array path/query params — nadir; Utf8 (URL-encoded JSON).
        _ => DataType::Utf8,
    }
}

fn resolve_components_schema<'a>(
    reference: &str,
    components: Option<&'a Components>,
) -> Option<&'a Schema> {
    const PREFIX: &str = "#/components/schemas/";
    let name = reference.strip_prefix(PREFIX)?;
    let comps = components?;
    match comps.schemas.get(name)? {
        ReferenceOr::Item(s) => Some(s),
        // Transitive ref'i kovalamıyoruz — schema_parser tarafında
        // tam resolution yapılır; param için Utf8 fallback yeterli.
        ReferenceOr::Reference { .. } => None,
    }
}

fn derive_table_name(op: &Operation, path: &str) -> String {
    if let Some(id) = op.operation_id.as_deref() {
        let snake = to_snake_case(id);
        if !snake.is_empty() {
            return snake;
        }
    }
    // Fallback: path son non-template segmenti.
    let last = path
        .split('/')
        .rfind(|s| !s.is_empty() && !s.starts_with('{'))
        .unwrap_or("endpoint");
    to_snake_case(last)
}

fn to_snake_case(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 4);
    let mut prev_lower = false;
    for ch in s.chars() {
        if ch.is_ascii_uppercase() {
            if prev_lower {
                out.push('_');
            }
            out.push(ch.to_ascii_lowercase());
            prev_lower = false;
        } else if ch.is_ascii_alphanumeric() {
            out.push(ch);
            prev_lower = ch.is_ascii_lowercase();
        } else {
            // Non-alphanumeric → `_` (idempotent collapse aşağıda).
            if !out.ends_with('_') && !out.is_empty() {
                out.push('_');
            }
            prev_lower = false;
        }
    }
    out.trim_matches('_').to_string()
}

fn unique_name(raw: &str, seen: &mut std::collections::HashSet<String>) -> String {
    if seen.insert(raw.to_string()) {
        return raw.to_string();
    }
    for n in 2..1000 {
        let candidate = format!("{raw}_{n}");
        if seen.insert(candidate.clone()) {
            return candidate;
        }
    }
    // Defensive — extremely unlikely.
    format!("{raw}_x")
}

/// Spec metnini disk'ten ya da network'ten getir.
///
/// `path` set ise dosyadan, `url` set ise HTTP GET ile çekilir.
/// İkisi birden set ise `path` öncelikli.
pub async fn load_spec_text(
    path: Option<&str>,
    url: Option<&str>,
    http: &reqwest::Client,
) -> Result<String> {
    if let Some(p) = path {
        return std::fs::read_to_string(p).with_context(|| format!("openapi spec_path={p}"));
    }
    if let Some(u) = url {
        let resp = http
            .get(u)
            .send()
            .await
            .with_context(|| format!("openapi spec_url GET {u}"))?;
        let status = resp.status();
        let body = resp
            .text()
            .await
            .with_context(|| format!("openapi spec_url body {u}"))?;
        if !status.is_success() {
            return Err(anyhow!("openapi spec_url GET {u} → {status}"));
        }
        return Ok(body);
    }
    Err(anyhow!(
        "openapi V2: `spec_path` veya `spec_url` config alanlarından biri gerek"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn endpoints(spec: &str) -> Vec<DiscoveredEndpoint> {
        discover_endpoints(spec).expect("spec parse")
    }

    #[test]
    fn snake_case_basic() {
        assert_eq!(to_snake_case("getPosts"), "get_posts");
        assert_eq!(to_snake_case("listUsersV2"), "list_users_v2");
        assert_eq!(to_snake_case("user-by-id"), "user_by_id");
        assert_eq!(to_snake_case("__weird__"), "weird");
        assert_eq!(to_snake_case("simple"), "simple");
    }

    #[test]
    fn enumerates_get_endpoints_with_param_info() {
        let spec = r#"{
            "openapi": "3.0.0",
            "info": {"title": "t", "version": "1"},
            "paths": {
                "/posts":   {"get": {"operationId": "listPosts",  "responses": {"200": {"description": "ok"}}}},
                "/users":   {"get": {"operationId": "listUsers",  "responses": {"200": {"description": "ok"}}}},
                "/posts/{id}": {"get": {"operationId": "getPost", "parameters": [{"name": "id", "in": "path", "required": true, "schema": {"type": "integer"}}], "responses": {"200": {"description": "ok"}}}},
                "/posts/search": {"post": {"operationId": "search", "responses": {"200": {"description": "ok"}}}}
            }
        }"#;
        let eps = endpoints(spec);
        let by_name: std::collections::HashMap<_, _> =
            eps.iter().map(|e| (e.table_name.as_str(), e)).collect();

        // POST atlanır.
        assert!(!by_name.contains_key("search"));

        // Parametersiz GET'ler is_parameter_free.
        let lp = by_name.get("list_posts").expect("list_posts");
        assert!(lp.path_params.is_empty());
        assert!(lp.query_params.is_empty());
        assert!(lp.is_parameter_free());

        // Path-param'lı endpoint artık discovery'de var ama
        // is_parameter_free=false.
        let gp = by_name.get("get_post").expect("get_post");
        assert_eq!(gp.path_params.len(), 1);
        assert_eq!(gp.path_params[0].name, "id");
        assert!(gp.path_params[0].required);
        assert_eq!(gp.path_params[0].data_type, DataType::Int64);
        assert!(!gp.is_parameter_free());
    }

    #[test]
    fn required_query_param_marks_endpoint_non_free() {
        let spec = r#"{
            "openapi": "3.0.0",
            "info": {"title": "t", "version": "1"},
            "paths": {
                "/list": {
                    "get": {
                        "operationId": "list",
                        "parameters": [
                            {"name": "since", "in": "query", "required": true, "schema": {"type": "string"}}
                        ],
                        "responses": {"200": {"description": "ok"}}
                    }
                },
                "/optional": {
                    "get": {
                        "operationId": "withOptional",
                        "parameters": [
                            {"name": "limit", "in": "query", "required": false, "schema": {"type": "integer"}}
                        ],
                        "responses": {"200": {"description": "ok"}}
                    }
                }
            }
        }"#;
        let eps = endpoints(spec);
        let by_name: std::collections::HashMap<_, _> =
            eps.iter().map(|e| (e.table_name.as_str(), e)).collect();

        // Required query: discovery'de var, is_parameter_free=false.
        let l = by_name.get("list").expect("list");
        assert_eq!(l.query_params.len(), 1);
        assert_eq!(l.query_params[0].name, "since");
        assert!(l.query_params[0].required);
        assert_eq!(l.query_params[0].data_type, DataType::Utf8);
        assert!(!l.is_parameter_free());

        // Optional query: is_parameter_free=true.
        let wo = by_name.get("with_optional").expect("with_optional");
        assert_eq!(wo.query_params.len(), 1);
        assert!(!wo.query_params[0].required);
        assert_eq!(wo.query_params[0].data_type, DataType::Int64);
        assert!(wo.is_parameter_free());
    }

    #[test]
    fn path_template_placeholder_inferred_when_param_list_missing() {
        // Defansif: path'te `{x}` var ama parameter listesinde yok →
        // path_params'a Utf8 default tipiyle eklenir.
        let spec = r#"{
            "openapi": "3.0.0",
            "info": {"title": "t", "version": "1"},
            "paths": {
                "/x/{slug}": {"get": {"operationId": "byslug", "responses": {"200": {"description": "ok"}}}}
            }
        }"#;
        let eps = endpoints(spec);
        assert_eq!(eps.len(), 1);
        let p = &eps[0];
        assert_eq!(p.path_params.len(), 1);
        assert_eq!(p.path_params[0].name, "slug");
        assert!(p.path_params[0].required);
        assert_eq!(p.path_params[0].data_type, DataType::Utf8);
    }

    #[test]
    fn fallback_path_segment_when_no_operation_id() {
        let spec = r#"{
            "openapi": "3.0.0",
            "info": {"title": "t", "version": "1"},
            "paths": {
                "/items": {"get": {"responses": {"200": {"description": "ok"}}}}
            }
        }"#;
        let eps = endpoints(spec);
        assert_eq!(eps.len(), 1);
        assert_eq!(eps[0].table_name, "items");
    }

    #[test]
    fn duplicate_names_get_suffix() {
        let spec = r#"{
            "openapi": "3.0.0",
            "info": {"title": "t", "version": "1"},
            "paths": {
                "/a/items": {"get": {"responses": {"200": {"description": "ok"}}}},
                "/b/items": {"get": {"responses": {"200": {"description": "ok"}}}}
            }
        }"#;
        let eps = endpoints(spec);
        assert_eq!(eps.len(), 2);
        let names: Vec<_> = eps.iter().map(|e| e.table_name.as_str()).collect();
        assert!(names.contains(&"items"), "got {:?}", names);
        assert!(names.contains(&"items_2"), "got {:?}", names);
    }

    #[test]
    fn swagger_v2_spec_discovered() {
        // R08i: Swagger 2.0 spec → parse_spec convert → endpoint enumeration.
        let spec = r##"{
            "swagger": "2.0",
            "info": {"title": "t", "version": "1"},
            "basePath": "/v2",
            "paths": {
                "/pets":      {"get": {"operationId": "listPets", "responses": {"200": {"description": "ok"}}}},
                "/pets/{id}": {"get": {"operationId": "getPet", "parameters": [{"name": "id", "in": "path", "required": true, "type": "integer"}], "responses": {"200": {"description": "ok"}}}}
            }
        }"##;
        let eps = endpoints(spec);
        let by_name: std::collections::HashMap<_, _> =
            eps.iter().map(|e| (e.table_name.as_str(), e)).collect();
        assert!(by_name
            .get("list_pets")
            .expect("list_pets")
            .is_parameter_free());
        let gp = by_name.get("get_pet").expect("get_pet");
        assert_eq!(gp.path_params.len(), 1);
        assert_eq!(gp.path_params[0].name, "id");
        // 2.0 inline `type: integer` → schema.type → Int64 (downstream değişmedi).
        assert_eq!(gp.path_params[0].data_type, DataType::Int64);
    }

    #[test]
    fn yaml_spec_parsed() {
        // R08i: YAML (3.x) — JSON parse fail → serde_yaml fallback.
        let spec = "openapi: 3.0.0\ninfo:\n  title: t\n  version: '1'\npaths:\n  /items:\n    get:\n      operationId: listItems\n      responses:\n        '200':\n          description: ok\n";
        let eps = endpoints(spec);
        assert_eq!(eps.len(), 1);
        assert_eq!(eps[0].table_name, "list_items");
    }
}
