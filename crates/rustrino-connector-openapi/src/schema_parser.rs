//! V2-b/c altyapısı: OpenAPI 3.x response schema → Arrow [`Schema`].
//!
//! Path-param'lı endpoint'ler için register-time probe fetch yapılamaz
//! (path-param değeri henüz yok). Bu yüzden tablonun Arrow schema'sını
//! spec'in `responses.200.content.application/json.schema` block'undan
//! türetmek gerekir. V2-a parametersiz GET'ler için de bu yaklaşım
//! kullanılabilir (eager probe yedek olur).
//!
//! Tip mapping V2-a flatten paritesi (basit küme): `Utf8` / `Int64` /
//! `Float64` / `Boolean`. Nested object / array Utf8 (JSON serialize).
//! Format detayları (date / date-time / int32 / float) V2-c sonrasına.

use anyhow::{anyhow, Result};
use datafusion::arrow::datatypes::{DataType, Field};
use openapiv3::{Components, Operation, ReferenceOr, Schema, SchemaKind, StatusCode, Type};

/// Operation'ın `responses.200.content.application/json.schema` block'undan
/// Arrow Field listesi üret. Schema yoksa `None`; bu durumda caller probe
/// fetch'e fallback eder.
pub fn parse_response_fields(
    op: &Operation,
    components: Option<&Components>,
) -> Result<Option<Vec<Field>>> {
    let Some(resp_ref) = op
        .responses
        .responses
        .get(&StatusCode::Code(200))
        .or(op.responses.default.as_ref())
    else {
        return Ok(None);
    };
    let resp = match resp_ref {
        ReferenceOr::Item(r) => r,
        ReferenceOr::Reference { .. } => return Ok(None),
    };
    let Some(media) = resp.content.get("application/json") else {
        return Ok(None);
    };
    let Some(schema_ref) = media.schema.as_ref() else {
        return Ok(None);
    };
    let schema = resolve_schema(schema_ref, components)?;
    Ok(Some(top_level_fields(schema, components)?))
}

fn top_level_fields(schema: &Schema, components: Option<&Components>) -> Result<Vec<Field>> {
    match &schema.schema_kind {
        SchemaKind::Type(Type::Object(obj)) => object_fields(
            &obj.properties
                .iter()
                .map(|(k, v)| (k.clone(), v))
                .collect::<Vec<_>>(),
            &obj.required,
            components,
        ),
        SchemaKind::Type(Type::Array(arr)) => match &arr.items {
            Some(items) => {
                let item_schema = resolve_schema_box(items, components)?;
                match &item_schema.schema_kind {
                    SchemaKind::Type(Type::Object(obj)) => object_fields(
                        &obj.properties
                            .iter()
                            .map(|(k, v)| (k.clone(), v))
                            .collect::<Vec<_>>(),
                        &obj.required,
                        components,
                    ),
                    // primitive of array → tek "value" kolonu (nadir)
                    _ => Ok(vec![Field::new(
                        "value",
                        infer_arrow_type(item_schema, components)?,
                        true,
                    )]),
                }
            }
            None => Ok(vec![]),
        },
        // primitive top-level → tek "value" kolonu
        SchemaKind::Type(_) => Ok(vec![Field::new(
            "value",
            infer_arrow_type(schema, components)?,
            schema.schema_data.nullable,
        )]),
        // OneOf / AllOf / AnyOf / Any: V2-c için tip belirsiz → caller probe'a düşer.
        _ => Ok(vec![]),
    }
}

fn object_fields(
    props: &[(String, &ReferenceOr<Box<Schema>>)],
    _required: &[String],
    components: Option<&Components>,
) -> Result<Vec<Field>> {
    // V2-b/c: tüm field'lar `nullable=true`. JSON flatten yolu da
    // nullable=true üretir; declared schema ile runtime schema arasında
    // nullability mismatch DataFusion `Internal` hatasına yol açıyor
    // ("Physical input schema should be the same as the one converted
    // from logical input schema"). Spec'in `required` listesi şu an
    // göz ardı edilir; ileride query optimizer için kullanılırsa flatten
    // tarafına da NOT NULL bilgisi taşınmalı.
    let mut out = Vec::with_capacity(props.len());
    for (name, sref) in props {
        let s = resolve_schema_box(sref, components)?;
        let dt = infer_arrow_type(s, components)?;
        out.push(Field::new(name, dt, true));
    }
    Ok(out)
}

fn infer_arrow_type(schema: &Schema, components: Option<&Components>) -> Result<DataType> {
    Ok(match &schema.schema_kind {
        SchemaKind::Type(Type::String(_)) => DataType::Utf8,
        SchemaKind::Type(Type::Integer(_)) => DataType::Int64,
        SchemaKind::Type(Type::Number(_)) => DataType::Float64,
        SchemaKind::Type(Type::Boolean(_)) => DataType::Boolean,
        // Nested object / array → JSON string (V2-a flatten paritesi)
        SchemaKind::Type(Type::Object(_)) => DataType::Utf8,
        SchemaKind::Type(Type::Array(_)) => DataType::Utf8,
        // Compositional schemas: tip belirsiz → Utf8 (defansif)
        SchemaKind::OneOf { .. }
        | SchemaKind::AllOf { .. }
        | SchemaKind::AnyOf { .. }
        | SchemaKind::Not { .. }
        | SchemaKind::Any(_) => {
            // AllOf'u tek bir component'a indirgemeye çalışmıyoruz V2-b/c'de.
            let _ = components;
            DataType::Utf8
        }
    })
}

/// `#/components/schemas/Foo` referansını çöz; aksi halde inline schema'yı
/// döndür.
fn resolve_schema<'a>(
    sref: &'a ReferenceOr<Schema>,
    components: Option<&'a Components>,
) -> Result<&'a Schema> {
    match sref {
        ReferenceOr::Item(s) => Ok(s),
        ReferenceOr::Reference { reference } => follow_reference(reference, components),
    }
}

fn resolve_schema_box<'a>(
    sref: &'a ReferenceOr<Box<Schema>>,
    components: Option<&'a Components>,
) -> Result<&'a Schema> {
    match sref {
        ReferenceOr::Item(s) => Ok(s),
        ReferenceOr::Reference { reference } => follow_reference(reference, components),
    }
}

fn follow_reference<'a>(reference: &str, components: Option<&'a Components>) -> Result<&'a Schema> {
    const PREFIX: &str = "#/components/schemas/";
    let name = reference.strip_prefix(PREFIX).ok_or_else(|| {
        anyhow!("openapi schema ref `{reference}` desteklenmiyor (sadece {PREFIX}<Name>)")
    })?;
    let comps = components
        .ok_or_else(|| anyhow!("openapi spec'te components yok ama ref var: {reference}"))?;
    let entry = comps
        .schemas
        .get(name)
        .ok_or_else(|| anyhow!("openapi components.schemas.{name} bulunamadı"))?;
    match entry {
        ReferenceOr::Item(s) => Ok(s),
        ReferenceOr::Reference { reference: r2 } => follow_reference(r2, components),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openapiv3::OpenAPI;

    fn parse(spec_text: &str) -> OpenAPI {
        serde_json::from_str(spec_text).expect("spec parse")
    }

    fn fields_of(spec_text: &str, path: &str) -> Vec<Field> {
        let spec = parse(spec_text);
        let path_item = match spec.paths.paths.get(path).expect("path") {
            ReferenceOr::Item(it) => it,
            _ => panic!("ref"),
        };
        let op = path_item.get.as_ref().expect("get");
        parse_response_fields(op, spec.components.as_ref())
            .expect("parse")
            .expect("schema")
    }

    #[test]
    fn array_of_objects_inline_all_nullable() {
        // V2-b/c: tüm field'lar `nullable=true` (flatten yolu nullable
        // üretiyor; mismatch'i önlemek için schema_parser de gevşek).
        let spec = r##"{
            "openapi": "3.0.0",
            "info": {"title": "t", "version": "1"},
            "paths": {
                "/items": {"get": {
                    "responses": {"200": {"description": "ok", "content": {"application/json": {"schema": {
                        "type": "array",
                        "items": {"type": "object", "required": ["id"], "properties": {
                            "id": {"type": "integer"},
                            "name": {"type": "string"},
                            "active": {"type": "boolean"},
                            "weight": {"type": "number"}
                        }}
                    }}}}}
                }}
            }
        }"##;
        let f = fields_of(spec, "/items");
        let by_name: std::collections::HashMap<_, _> =
            f.iter().map(|x| (x.name().as_str(), x)).collect();
        assert_eq!(by_name["id"].data_type(), &DataType::Int64);
        assert!(by_name["id"].is_nullable(), "V2-b/c: tümü nullable");
        assert_eq!(by_name["name"].data_type(), &DataType::Utf8);
        assert!(by_name["name"].is_nullable());
        assert_eq!(by_name["active"].data_type(), &DataType::Boolean);
        assert_eq!(by_name["weight"].data_type(), &DataType::Float64);
    }

    #[test]
    fn nested_object_becomes_utf8() {
        let spec = r##"{
            "openapi": "3.0.0",
            "info": {"title": "t", "version": "1"},
            "paths": {
                "/users": {"get": {
                    "responses": {"200": {"description": "ok", "content": {"application/json": {"schema": {
                        "type": "object",
                        "properties": {
                            "id": {"type": "integer"},
                            "address": {"type": "object", "properties": {"city": {"type": "string"}}},
                            "tags": {"type": "array", "items": {"type": "string"}}
                        }
                    }}}}}
                }}
            }
        }"##;
        let f = fields_of(spec, "/users");
        let by_name: std::collections::HashMap<_, _> =
            f.iter().map(|x| (x.name().as_str(), x)).collect();
        assert_eq!(by_name["address"].data_type(), &DataType::Utf8);
        assert_eq!(by_name["tags"].data_type(), &DataType::Utf8);
    }

    #[test]
    fn ref_resolution_via_components() {
        let spec = r##"{
            "openapi": "3.0.0",
            "info": {"title": "t", "version": "1"},
            "paths": {
                "/posts": {"get": {
                    "responses": {"200": {"description": "ok", "content": {"application/json": {"schema": {
                        "type": "array", "items": {"$ref": "#/components/schemas/Post"}
                    }}}}}
                }}
            },
            "components": {"schemas": {
                "Post": {"type": "object", "required": ["id"], "properties": {
                    "id": {"type": "integer"},
                    "title": {"type": "string"}
                }}
            }}
        }"##;
        let f = fields_of(spec, "/posts");
        assert_eq!(f.len(), 2);
        let by_name: std::collections::HashMap<_, _> =
            f.iter().map(|x| (x.name().as_str(), x)).collect();
        assert!(by_name.contains_key("id"));
        assert!(by_name.contains_key("title"));
    }

    #[test]
    fn all_fields_nullable_v2b_simplification() {
        let spec = r##"{
            "openapi": "3.0.0",
            "info": {"title": "t", "version": "1"},
            "paths": {
                "/x": {"get": {
                    "responses": {"200": {"description": "ok", "content": {"application/json": {"schema": {
                        "type": "object", "required": ["nm"], "properties": {
                            "nm": {"type": "string", "nullable": true},
                            "id": {"type": "integer"}
                        }
                    }}}}}
                }}
            }
        }"##;
        let f = fields_of(spec, "/x");
        let by_name: std::collections::HashMap<_, _> =
            f.iter().map(|x| (x.name().as_str(), x)).collect();
        // V2-b/c: spec'in `required` ve `nullable` flag'leri göz ardı,
        // tüm field'lar `nullable=true`.
        assert!(by_name["nm"].is_nullable());
        assert!(by_name["id"].is_nullable());
    }

    #[test]
    fn missing_schema_returns_none() {
        let spec = r##"{
            "openapi": "3.0.0",
            "info": {"title": "t", "version": "1"},
            "paths": {
                "/x": {"get": {
                    "responses": {"200": {"description": "ok"}}
                }}
            }
        }"##;
        let s = parse(spec);
        let path_item = match s.paths.paths.get("/x").unwrap() {
            ReferenceOr::Item(it) => it,
            _ => panic!(),
        };
        let op = path_item.get.as_ref().unwrap();
        let r = parse_response_fields(op, s.components.as_ref()).unwrap();
        assert!(r.is_none());
    }

    #[test]
    fn primitive_top_level_yields_value_column() {
        let spec = r##"{
            "openapi": "3.0.0",
            "info": {"title": "t", "version": "1"},
            "paths": {
                "/count": {"get": {
                    "responses": {"200": {"description": "ok", "content": {"application/json": {"schema": {
                        "type": "integer"
                    }}}}}
                }}
            }
        }"##;
        let f = fields_of(spec, "/count");
        assert_eq!(f.len(), 1);
        assert_eq!(f[0].name(), "value");
        assert_eq!(f[0].data_type(), &DataType::Int64);
    }

    #[test]
    fn unknown_ref_target_errors() {
        let spec = r##"{
            "openapi": "3.0.0",
            "info": {"title": "t", "version": "1"},
            "paths": {
                "/x": {"get": {
                    "responses": {"200": {"description": "ok", "content": {"application/json": {"schema": {
                        "$ref": "#/components/schemas/Missing"
                    }}}}}
                }}
            },
            "components": {"schemas": {}}
        }"##;
        let s = parse(spec);
        let path_item = match s.paths.paths.get("/x").unwrap() {
            ReferenceOr::Item(it) => it,
            _ => panic!(),
        };
        let op = path_item.get.as_ref().unwrap();
        let r = parse_response_fields(op, s.components.as_ref());
        assert!(r.is_err());
        assert!(format!("{:#}", r.unwrap_err()).contains("Missing"));
    }
}
