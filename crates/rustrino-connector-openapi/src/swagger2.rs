//! R08i: Swagger 2.0 → OpenAPI 3.0 dönüşümü (`serde_json::Value` seviyesinde).
//!
//! `openapiv3` crate yalnızca 3.x parse eder. Swagger 2.0 spec'leri
//! desteklemek için doc'u Value olarak okuyup 3.0 şekline dönüştürürüz;
//! ardından mevcut `openapiv3` pipeline'ı (`spec.rs`, `schema_parser.rs`,
//! `provider.rs`) değişmeden çalışır.
//!
//! Dönüşüm kapsamı (connector'ın tükettiği subset):
//! - `swagger: "2.0"` → `openapi: "3.0.3"`
//! - `host` + `basePath` + `schemes` → `servers`
//! - `definitions` → `components.schemas`
//! - non-body param tip alanları (`type`/`format`/`items`/...) → `schema` altı
//! - `in: body` param → `requestBody`; `in: formData` → form `requestBody`
//! - response `schema` → `content.<media>.schema`
//! - `$ref: #/definitions/X` → `#/components/schemas/X` (recursive)
//!
//! **Kapsam dışı:** `securityDefinitions` (connector auth'u config'ten alır,
//! spec security'sini yok sayar → dönüştürmek yerine düşürülür).

use serde_json::{json, Map, Value};

/// Doc Swagger 2.0 mı? (`swagger` alanı `"2."` ile başlıyor).
pub fn is_swagger_v2(doc: &Value) -> bool {
    doc.get("swagger")
        .and_then(Value::as_str)
        .map(|s| s.starts_with("2."))
        .unwrap_or(false)
}

/// 2.0 param/schema tip anahtarları — non-body param'da inline; 3.0'da
/// `schema` altına taşınır.
const SCHEMA_KEYS: &[&str] = &[
    "type",
    "format",
    "items",
    "enum",
    "default",
    "minimum",
    "maximum",
    "exclusiveMinimum",
    "exclusiveMaximum",
    "minLength",
    "maxLength",
    "pattern",
    "minItems",
    "maxItems",
    "uniqueItems",
    "multipleOf",
];

/// Swagger 2.0 Value → OpenAPI 3.0 Value. 2.0 değilse aynen döner.
pub fn convert_to_v3(doc: Value) -> Value {
    let Value::Object(mut root) = doc else {
        return doc;
    };
    if !root
        .get("swagger")
        .and_then(Value::as_str)
        .map(|s| s.starts_with("2."))
        .unwrap_or(false)
    {
        return Value::Object(root);
    }

    // swagger → openapi
    root.remove("swagger");
    root.insert("openapi".into(), json!("3.0.3"));

    // host + basePath + schemes → servers
    let host = root.remove("host").and_then(|v| as_string(&v));
    let base_path = root
        .remove("basePath")
        .and_then(|v| as_string(&v))
        .unwrap_or_default();
    let scheme = root
        .remove("schemes")
        .and_then(|v| match v {
            Value::Array(a) => a.first().and_then(as_string),
            _ => None,
        })
        .unwrap_or_else(|| "https".to_string());
    if let Some(h) = host {
        root.insert(
            "servers".into(),
            json!([{ "url": format!("{scheme}://{h}{base_path}") }]),
        );
    } else if !base_path.is_empty() {
        root.insert("servers".into(), json!([{ "url": base_path }]));
    }

    // global consumes/produces — operasyon default'u
    let global_consumes = take_string_array(&mut root, "consumes");
    let global_produces = take_string_array(&mut root, "produces");

    // 2.0-only top-level alanları al (3.0 components'a taşınacak / düşecek)
    let definitions = root.remove("definitions");
    let global_params = root.remove("parameters");
    let global_responses = root.remove("responses");
    root.remove("securityDefinitions"); // connector spec-security'yi kullanmaz → düş

    // paths transform
    if let Some(Value::Object(paths)) = root.get_mut("paths") {
        for (_p, item) in paths.iter_mut() {
            transform_path_item(item, &global_consumes, &global_produces);
        }
    }

    // components
    let mut components = match root.remove("components") {
        Some(Value::Object(m)) => m,
        _ => Map::new(),
    };
    if let Some(defs) = definitions {
        components.insert("schemas".into(), defs);
    }
    if let Some(Value::Object(m)) = global_params {
        let mut out = Map::new();
        for (k, mut v) in m {
            transform_parameter(&mut v);
            out.insert(k, v);
        }
        components.insert("parameters".into(), Value::Object(out));
    }
    if let Some(resps) = global_responses {
        components.insert("responses".into(), resps);
    }
    if !components.is_empty() {
        root.insert("components".into(), Value::Object(components));
    }

    // recursive $ref rewrite (#/definitions → #/components/schemas, vs.)
    let mut out = Value::Object(root);
    rewrite_refs(&mut out);
    out
}

fn transform_path_item(item: &mut Value, gc: &[String], gp: &[String]) {
    let Value::Object(obj) = item else {
        return;
    };
    // path-level parameters (op-level ile birleşir) — non-body type-move.
    if let Some(Value::Array(params)) = obj.get_mut("parameters") {
        for p in params.iter_mut() {
            transform_parameter(p);
        }
    }
    for method in ["get", "put", "post", "delete", "options", "head", "patch"] {
        if let Some(op) = obj.get_mut(method) {
            transform_operation(op, gc, gp);
        }
    }
}

fn transform_operation(op: &mut Value, gc: &[String], gp: &[String]) {
    let Value::Object(o) = op else {
        return;
    };
    let consumes = non_empty_or(take_string_array(o, "consumes"), gc);
    let produces = non_empty_or(take_string_array(o, "produces"), gp);
    let req_cts = default_if_empty(consumes, "application/json");
    let resp_cts = default_if_empty(produces, "application/json");

    // parameters split: body → requestBody, formData → form body, diğerleri kalır
    let mut body_param: Option<Value> = None;
    let mut form_params: Vec<Value> = Vec::new();
    let mut kept: Vec<Value> = Vec::new();
    if let Some(Value::Array(params)) = o.remove("parameters") {
        for mut p in params {
            match p.get("in").and_then(Value::as_str) {
                Some("body") => body_param = Some(p),
                Some("formData") => form_params.push(p),
                _ => {
                    transform_parameter(&mut p);
                    kept.push(p);
                }
            }
        }
    }
    if !kept.is_empty() {
        o.insert("parameters".into(), Value::Array(kept));
    }

    // requestBody
    if let Some(bp) = body_param {
        let schema = bp.get("schema").cloned().unwrap_or_else(|| json!({}));
        let required = bp.get("required").and_then(Value::as_bool).unwrap_or(false);
        let content: Map<String, Value> = req_cts
            .iter()
            .map(|ct| (ct.clone(), json!({ "schema": schema })))
            .collect();
        o.insert(
            "requestBody".into(),
            json!({ "content": Value::Object(content), "required": required }),
        );
    } else if !form_params.is_empty() {
        let mut props = Map::new();
        let mut required_list = Vec::new();
        for fp in &form_params {
            if let Some(name) = fp.get("name").and_then(Value::as_str) {
                props.insert(name.to_string(), param_schema_value(fp));
                if fp.get("required").and_then(Value::as_bool) == Some(true) {
                    required_list.push(json!(name));
                }
            }
        }
        let mut schema = json!({ "type": "object", "properties": Value::Object(props) });
        if !required_list.is_empty() {
            schema
                .as_object_mut()
                .unwrap()
                .insert("required".into(), Value::Array(required_list));
        }
        o.insert(
            "requestBody".into(),
            json!({ "content": { "application/x-www-form-urlencoded": { "schema": schema } } }),
        );
    }

    // responses: `schema` → `content.<media>.schema`; `description` zorunlu
    if let Some(Value::Object(responses)) = o.get_mut("responses") {
        for (_code, resp) in responses.iter_mut() {
            if let Value::Object(r) = resp {
                if let Some(schema) = r.remove("schema") {
                    let content: Map<String, Value> = resp_cts
                        .iter()
                        .map(|ct| (ct.clone(), json!({ "schema": schema.clone() })))
                        .collect();
                    r.insert("content".into(), Value::Object(content));
                }
                r.entry("description").or_insert_with(|| json!(""));
            }
        }
    }
}

/// non-body parametre: inline tip alanlarını `schema` altına taşı. openapiv3
/// query/path/header param'ı flatten edilmiş `schema`/`content` ister → her
/// zaman bir `schema` garanti edilir (tipsizse boş `{}` = Any).
fn transform_parameter(p: &mut Value) {
    let Value::Object(obj) = p else {
        return;
    };
    // body/formData op-level'da ayrılır; defansif: buraya gelirse dokunma.
    match obj.get("in").and_then(Value::as_str) {
        Some("body") | Some("formData") => return,
        _ => {}
    }
    if obj.contains_key("schema") || obj.contains_key("content") {
        return; // zaten 3.0 biçimi
    }
    let mut schema = Map::new();
    for &k in SCHEMA_KEYS {
        if let Some(v) = obj.remove(k) {
            schema.insert(k.to_string(), v);
        }
    }
    obj.remove("collectionFormat"); // 2.0-only; 3.0 style/explode (atla)
    obj.insert("schema".into(), Value::Object(schema));
}

/// formData param → 3.0 object property schema değeri (mutasyonsuz).
fn param_schema_value(fp: &Value) -> Value {
    let mut schema = Map::new();
    if let Value::Object(obj) = fp {
        for &k in SCHEMA_KEYS {
            if let Some(v) = obj.get(k) {
                schema.insert(k.to_string(), v.clone());
            }
        }
    }
    Value::Object(schema)
}

fn rewrite_refs(v: &mut Value) {
    match v {
        Value::Object(map) => {
            if let Some(Value::String(r)) = map.get_mut("$ref") {
                if let Some(rest) = r.strip_prefix("#/definitions/") {
                    *r = format!("#/components/schemas/{rest}");
                } else if let Some(rest) = r.strip_prefix("#/parameters/") {
                    *r = format!("#/components/parameters/{rest}");
                } else if let Some(rest) = r.strip_prefix("#/responses/") {
                    *r = format!("#/components/responses/{rest}");
                }
            }
            for (_k, child) in map.iter_mut() {
                rewrite_refs(child);
            }
        }
        Value::Array(arr) => {
            for child in arr.iter_mut() {
                rewrite_refs(child);
            }
        }
        _ => {}
    }
}

// --- küçük yardımcılar ---

fn as_string(v: &Value) -> Option<String> {
    v.as_str().map(str::to_string)
}

fn take_string_array(obj: &mut Map<String, Value>, key: &str) -> Vec<String> {
    match obj.remove(key) {
        Some(Value::Array(a)) => a.iter().filter_map(as_string).collect(),
        _ => Vec::new(),
    }
}

fn non_empty_or(v: Vec<String>, fallback: &[String]) -> Vec<String> {
    if v.is_empty() {
        fallback.to_vec()
    } else {
        v
    }
}

fn default_if_empty(v: Vec<String>, default: &str) -> Vec<String> {
    if v.is_empty() {
        vec![default.to_string()]
    } else {
        v
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openapiv3::OpenAPI;

    const SWAGGER2: &str = r##"{
        "swagger": "2.0",
        "info": {"title": "petstore", "version": "1.0"},
        "host": "api.example.com",
        "basePath": "/v2",
        "schemes": ["https"],
        "consumes": ["application/json"],
        "produces": ["application/json"],
        "paths": {
            "/pets": {
                "get": {
                    "operationId": "listPets",
                    "responses": {"200": {"description": "ok", "schema": {"$ref": "#/definitions/Pet"}}}
                },
                "post": {
                    "operationId": "createPet",
                    "parameters": [
                        {"name": "body", "in": "body", "required": true, "schema": {"$ref": "#/definitions/Pet"}}
                    ],
                    "responses": {"201": {"description": "created"}}
                }
            },
            "/pets/{id}": {
                "get": {
                    "operationId": "getPet",
                    "parameters": [
                        {"name": "id", "in": "path", "required": true, "type": "integer", "format": "int64"},
                        {"name": "verbose", "in": "query", "required": false, "type": "boolean"}
                    ],
                    "responses": {"200": {"description": "ok", "schema": {"$ref": "#/definitions/Pet"}}}
                }
            }
        },
        "definitions": {
            "Pet": {"type": "object", "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}}
        }
    }"##;

    fn converted() -> Value {
        let doc: Value = serde_json::from_str(SWAGGER2).unwrap();
        assert!(is_swagger_v2(&doc));
        convert_to_v3(doc)
    }

    #[test]
    fn sets_openapi_version_and_servers() {
        let v = converted();
        assert_eq!(v["openapi"], json!("3.0.3"));
        assert!(v.get("swagger").is_none());
        assert_eq!(v["servers"][0]["url"], json!("https://api.example.com/v2"));
    }

    #[test]
    fn moves_definitions_to_components_and_rewrites_refs() {
        let v = converted();
        assert!(v["components"]["schemas"]["Pet"].is_object());
        assert!(v.get("definitions").is_none());
        // response $ref rewritten
        let r = &v["paths"]["/pets"]["get"]["responses"]["200"]["content"]["application/json"]
            ["schema"]["$ref"];
        assert_eq!(r, &json!("#/components/schemas/Pet"));
    }

    #[test]
    fn non_body_param_type_moved_to_schema() {
        let v = converted();
        let params = v["paths"]["/pets/{id}"]["get"]["parameters"]
            .as_array()
            .unwrap();
        let id = params.iter().find(|p| p["name"] == json!("id")).unwrap();
        assert_eq!(id["in"], json!("path"));
        assert_eq!(id["schema"]["type"], json!("integer"));
        assert_eq!(id["schema"]["format"], json!("int64"));
        assert!(id.get("type").is_none(), "inline type kaldırılmalı");
    }

    #[test]
    fn body_param_becomes_request_body() {
        let v = converted();
        let post = &v["paths"]["/pets"]["post"];
        // body param parameters listesinden çıkmış olmalı
        assert!(
            post.get("parameters").is_none() || post["parameters"].as_array().unwrap().is_empty()
        );
        let schema = &post["requestBody"]["content"]["application/json"]["schema"]["$ref"];
        assert_eq!(schema, &json!("#/components/schemas/Pet"));
        assert_eq!(post["requestBody"]["required"], json!(true));
    }

    /// En kritik test: dönüştürülen doc `openapiv3::OpenAPI` olarak parse
    /// edilebilmeli (downstream pipeline'ın çalışması için).
    #[test]
    fn converted_doc_deserializes_as_openapi_v3() {
        let v = converted();
        let spec: OpenAPI = serde_json::from_value(v).expect("openapiv3 deserialize");
        assert_eq!(spec.openapi, "3.0.3");
        assert!(spec.paths.paths.contains_key("/pets"));
        assert!(spec.paths.paths.contains_key("/pets/{id}"));
    }
}
