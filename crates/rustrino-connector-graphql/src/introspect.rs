//! V06 Faz 1 (son parça): `__schema` introspection → otomatik tablo keşfi.
//!
//! `introspect: true` config'inde connector startup'ta standart GraphQL introspection
//! sorgusunu atar ve root **Query** type'ının field'larını SQL tablosuna çevirir:
//! - **Tablo** ← OBJECT (veya `LIST<OBJECT>`, `NON_NULL` sarmaları açılır) dönen root field.
//! - **Kolon** ← dönen OBJECT'in SCALAR/ENUM field'ları.
//! - **Nested kolon** (depth≥1): OBJECT field'ların SCALAR alt-field'ları →
//!   `name="parent_child"`, `path=Some("parent.child")` (underscore SQL adı).
//! - **Argüman** ← field'ın SCALAR argümanları → Eq/IN Exact pushdown.
//!   Object field'ı olmayan argüman → `filter_only` sözde kolon.
//!
//! `nested_depth=0` (default) ← mevcut davranış: OBJECT field'lar atlanır.
//! `nested_depth=1` ← bir seviye nested SCALAR field'lar eklenir.

use serde::Deserialize;
use serde_json::Value;

use crate::provider::{ColumnDef, TableDef};

pub const INTROSPECTION_QUERY: &str = r#"
query RustrinoIntrospection {
  __schema {
    queryType { name }
    types {
      kind
      name
      fields(includeDeprecated: false) {
        name
        args { name type { ...TypeRef } }
        type { ...TypeRef }
      }
    }
  }
}
fragment TypeRef on __Type {
  kind name
  ofType { kind name
    ofType { kind name
      ofType { kind name
        ofType { kind name
          ofType { kind name
            ofType { kind name
              ofType { kind name }
}}}}}}}
"#;

#[derive(Debug, Deserialize)]
struct TypeRef {
    kind: String,
    name: Option<String>,
    #[serde(rename = "ofType")]
    of_type: Option<Box<TypeRef>>,
}

#[derive(Debug, Deserialize)]
struct InputValue {
    name: String,
    #[serde(rename = "type")]
    ty: TypeRef,
}

#[derive(Debug, Deserialize)]
struct FieldDef {
    name: String,
    #[serde(default)]
    args: Vec<InputValue>,
    #[serde(rename = "type")]
    ty: TypeRef,
}

#[derive(Debug, Deserialize)]
struct FullType {
    name: Option<String>,
    fields: Option<Vec<FieldDef>>,
}

#[derive(Debug, Deserialize)]
struct RootTypeName {
    name: Option<String>,
}

#[derive(Debug, Deserialize)]
struct IntrospectSchema {
    #[serde(rename = "queryType")]
    query_type: Option<RootTypeName>,
    types: Vec<FullType>,
}

/// `NON_NULL`/`LIST` sarmalarını açar → temel tipin `(kind, name)`.
fn unwrap_named(t: &TypeRef) -> (&str, Option<&str>) {
    let mut cur = t;
    while matches!(cur.kind.as_str(), "NON_NULL" | "LIST") {
        match cur.of_type.as_deref() {
            Some(inner) => cur = inner,
            None => break,
        }
    }
    (cur.kind.as_str(), cur.name.as_deref())
}

fn scalar_col_type(name: Option<&str>) -> &'static str {
    match name {
        Some("Int") => "int",
        Some("Float") => "float",
        Some("Boolean") => "bool",
        _ => "string",
    }
}

/// GraphQL introspection response → otomatik `TableDef`'ler.
///
/// `nested_depth=0`: yalnızca top-level SCALAR/ENUM field'lar kolon olur.
/// `nested_depth=1`: OBJECT field'ların SCALAR alt-field'ları da eklenir
///   (`name="parent_child"`, `path=Some("parent.child")`).
pub fn tables_from_introspection(resp: &Value, nested_depth: u32) -> anyhow::Result<Vec<TableDef>> {
    let schema_val = resp.pointer("/data/__schema").ok_or_else(|| {
        anyhow::anyhow!(
            "introspection response'ta /data/__schema yok (endpoint introspection kapalı olabilir)"
        )
    })?;
    let schema: IntrospectSchema = serde_json::from_value(schema_val.clone())
        .map_err(|e| anyhow::anyhow!("introspection __schema parse: {e}"))?;

    let query_type_name = schema
        .query_type
        .as_ref()
        .and_then(|q| q.name.as_deref())
        .unwrap_or("Query");

    let by_name: std::collections::HashMap<&str, &FullType> = schema
        .types
        .iter()
        .filter_map(|t| t.name.as_deref().map(|n| (n, t)))
        .collect();

    let Some(query_type) = by_name.get(query_type_name) else {
        return Ok(vec![]);
    };
    let Some(root_fields) = query_type.fields.as_ref() else {
        return Ok(vec![]);
    };

    let mut tables = Vec::new();
    for f in root_fields {
        let (kind, type_name) = unwrap_named(&f.ty);
        if kind != "OBJECT" {
            continue;
        }
        let Some(obj_name) = type_name else { continue };
        let Some(obj_type) = by_name.get(obj_name) else {
            continue;
        };
        let Some(obj_fields) = obj_type.fields.as_ref() else {
            continue;
        };

        let mut columns: Vec<ColumnDef> = obj_fields
            .iter()
            .flat_map(|cf| {
                let (ck, cname) = unwrap_named(&cf.ty);
                match ck {
                    "SCALAR" | "ENUM" => vec![ColumnDef {
                        name: cf.name.clone(),
                        col_type: scalar_col_type(cname).to_string(),
                        filter_only: false,
                        path: None,
                    }],
                    "OBJECT" if nested_depth >= 1 => {
                        // Depth-1: nested OBJECT'in SCALAR alt-field'larını ekle.
                        // Ör. `address: Address { city: String, zip: Int }` →
                        // `address_city` (path=address.city) + `address_zip` (path=address.zip).
                        let mut nested = vec![];
                        if let Some(nested_name) = cname {
                            if let Some(nested_type) = by_name.get(nested_name) {
                                if let Some(nested_fields) = nested_type.fields.as_ref() {
                                    for nf in nested_fields {
                                        let (nk, ncname) = unwrap_named(&nf.ty);
                                        if nk == "SCALAR" || nk == "ENUM" {
                                            nested.push(ColumnDef {
                                                name: format!("{}_{}", cf.name, nf.name),
                                                col_type: scalar_col_type(ncname).to_string(),
                                                filter_only: false,
                                                path: Some(format!("{}.{}", cf.name, nf.name)),
                                            });
                                        }
                                    }
                                }
                            }
                        }
                        nested
                    }
                    _ => vec![],
                }
            })
            .collect();

        if columns.is_empty() {
            continue;
        }

        // Argümanlar: field'ın SCALAR argümanları → Exact pushdown. Object field'ı
        // olmayan argüman → `filter_only` sözde kolon.
        let mut arguments = Vec::new();
        for a in &f.args {
            let (ak, aname) = unwrap_named(&a.ty);
            if ak != "SCALAR" && ak != "ENUM" {
                continue;
            }
            arguments.push(a.name.clone());
            if !columns.iter().any(|c| c.name == a.name) {
                columns.push(ColumnDef {
                    name: a.name.clone(),
                    col_type: scalar_col_type(aname).to_string(),
                    filter_only: true,
                    path: None,
                });
            }
        }

        tables.push(TableDef {
            name: f.name.clone(),
            field: Some(f.name.clone()),
            json_pointer: None,
            columns,
            arguments,
            pagination: None,
            range_args: std::collections::HashMap::new(),
        });
    }
    Ok(tables)
}

/// Introspected + config tabloları birleştir — **isim çakışırsa config kazanır**.
pub fn merge_tables(introspected: Vec<TableDef>, config: Vec<TableDef>) -> Vec<TableDef> {
    let cfg_names: std::collections::HashSet<&str> =
        config.iter().map(|t| t.name.as_str()).collect();
    let mut out: Vec<TableDef> = introspected
        .into_iter()
        .filter(|t| !cfg_names.contains(t.name.as_str()))
        .collect();
    out.extend(config);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_schema() -> Value {
        // Query { users(role: String): [User], version: String }
        // User  { id: Int!, name: String, active: Boolean, address: Address, manager: User }
        // Address { city: String, zip: Int }
        serde_json::json!({
            "data": { "__schema": {
                "queryType": { "name": "Query" },
                "types": [
                    { "kind": "OBJECT", "name": "Query", "fields": [
                        { "name": "users",
                          "args": [ { "name": "role", "type": { "kind": "SCALAR", "name": "String", "ofType": null } } ],
                          "type": { "kind": "LIST", "name": null,
                                    "ofType": { "kind": "OBJECT", "name": "User", "ofType": null } } },
                        { "name": "version", "args": [],
                          "type": { "kind": "SCALAR", "name": "String", "ofType": null } }
                    ] },
                    { "kind": "OBJECT", "name": "User", "fields": [
                        { "name": "id", "args": [],
                          "type": { "kind": "NON_NULL", "name": null,
                                    "ofType": { "kind": "SCALAR", "name": "Int", "ofType": null } } },
                        { "name": "name", "args": [], "type": { "kind": "SCALAR", "name": "String", "ofType": null } },
                        { "name": "active", "args": [], "type": { "kind": "SCALAR", "name": "Boolean", "ofType": null } },
                        { "name": "address", "args": [], "type": { "kind": "OBJECT", "name": "Address", "ofType": null } },
                        { "name": "manager", "args": [], "type": { "kind": "OBJECT", "name": "User", "ofType": null } }
                    ] },
                    { "kind": "OBJECT", "name": "Address", "fields": [
                        { "name": "city", "args": [], "type": { "kind": "SCALAR", "name": "String", "ofType": null } },
                        { "name": "zip", "args": [], "type": { "kind": "SCALAR", "name": "Int", "ofType": null } }
                    ] }
                ]
            } }
        })
    }

    #[test]
    fn discovers_object_returning_root_field_as_table() {
        let tables = tables_from_introspection(&sample_schema(), 0).unwrap();
        assert_eq!(tables.len(), 1);
        assert_eq!(tables[0].name, "users");
    }

    #[test]
    fn scalar_fields_depth0_skips_nested_objects() {
        let tables = tables_from_introspection(&sample_schema(), 0).unwrap();
        let cols = &tables[0].columns;
        // depth=0: id/name/active (SCALAR) + role filter_only; address+manager (OBJECT) atlandı.
        assert_eq!(cols.len(), 4);
        assert_eq!(cols[0].name, "id");
        assert_eq!(cols[0].col_type, "int");
        assert!(!cols[0].filter_only);
        assert_eq!(cols[1].name, "name");
        assert_eq!(cols[2].name, "active");
        assert!(cols[2].col_type == "bool");
        assert_eq!(cols[3].name, "role");
        assert!(cols[3].filter_only, "filter_only argüman");
    }

    #[test]
    fn nested_depth1_expands_object_fields() {
        let tables = tables_from_introspection(&sample_schema(), 1).unwrap();
        let cols = &tables[0].columns;
        // depth=1: id/name/active (scalar) +
        //   address_city (path=address.city) + address_zip (path=address.zip) +
        //   manager_id + manager_name + manager_active (manager=User, 1 level) +
        //   role (filter_only)
        let names: Vec<&str> = cols.iter().map(|c| c.name.as_str()).collect();
        assert!(names.contains(&"id"));
        assert!(names.contains(&"name"));
        assert!(names.contains(&"active"));
        assert!(names.contains(&"address_city"), "address_city bulunmalı");
        assert!(names.contains(&"address_zip"), "address_zip bulunmalı");
        // manager → User type (self-ref); depth=1 → manager_id/name/active
        assert!(names.contains(&"manager_id"), "manager_id bulunmalı");

        // path kontrolü
        let city = cols.iter().find(|c| c.name == "address_city").unwrap();
        assert_eq!(city.path.as_deref(), Some("address.city"));
        assert!(!city.filter_only);
        assert_eq!(city.col_type, "string");

        let zip = cols.iter().find(|c| c.name == "address_zip").unwrap();
        assert_eq!(zip.path.as_deref(), Some("address.zip"));
        assert_eq!(zip.col_type, "int");
    }

    #[test]
    fn scalar_args_become_pushdown_arguments() {
        let tables = tables_from_introspection(&sample_schema(), 0).unwrap();
        assert_eq!(tables[0].arguments, vec!["role".to_string()]);
    }

    #[test]
    fn unwrap_through_nonnull_and_list() {
        let t: TypeRef = serde_json::from_value(serde_json::json!({
            "kind": "NON_NULL", "name": null,
            "ofType": { "kind": "LIST", "name": null,
                        "ofType": { "kind": "OBJECT", "name": "User", "ofType": null } }
        }))
        .unwrap();
        assert_eq!(unwrap_named(&t), ("OBJECT", Some("User")));
    }

    #[test]
    fn missing_schema_pointer_errors() {
        let bad = serde_json::json!({ "data": { "something_else": 1 } });
        assert!(tables_from_introspection(&bad, 0).is_err());
    }

    #[test]
    fn config_table_overrides_introspected_same_name() {
        let introspected = tables_from_introspection(&sample_schema(), 0).unwrap();
        let config = vec![TableDef {
            name: "users".to_string(),
            field: Some("allUsers".to_string()),
            json_pointer: Some("/data/allUsers".to_string()),
            columns: vec![ColumnDef {
                name: "id".to_string(),
                col_type: "int".to_string(),
                filter_only: false,
                path: None,
            }],
            arguments: vec![],
            pagination: None,
            range_args: std::collections::HashMap::new(),
        }];
        let merged = merge_tables(introspected, config);
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].field.as_deref(), Some("allUsers"));
        assert_eq!(merged[0].columns.len(), 1);
    }

    #[test]
    fn empty_when_no_query_type() {
        let v = serde_json::json!({ "data": { "__schema": {
            "queryType": { "name": "Query" },
            "types": []
        } } });
        assert!(tables_from_introspection(&v, 0).unwrap().is_empty());
    }
}
