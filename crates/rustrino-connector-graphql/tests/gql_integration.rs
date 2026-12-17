//! GraphQL connector uçtan uca: mockito GraphQL endpoint → builder → register
//! → SQL. Multi-thread runtime gereklidir (async scan()).

use datafusion::prelude::SessionContext;
use rustrino_connector_graphql::GraphQlBuilder;
use rustrino_core::{ConnectorBuilder, ConnectorConfig};

fn cfg(url: String) -> ConnectorConfig {
    ConnectorConfig {
        critical: false,
        kind: "graphql".to_string(),
        catalog: "gql".to_string(),
        options: serde_json::json!({ "url": url }),
        source_path: None,
    }
}

async fn register_ctx(server_url: String) -> SessionContext {
    let connector = GraphQlBuilder
        .build(&cfg(format!("{server_url}/graphql")))
        .expect("build connector");
    let ctx = SessionContext::new();
    connector.register(&ctx).await.expect("register");
    ctx
}

// ─── Mevcut testler (geriye dönük uyum) ────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gql_query_explicit_pointer_end_to_end() {
    let mut server = mockito::Server::new_async().await;
    let body = r#"{"data":{"users":[
        {"id":1,"name":"alice","active":true},
        {"id":2,"name":"bob","active":false}
    ]}}"#;
    let _m = server
        .mock("POST", "/graphql")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(body)
        .create_async()
        .await;

    let ctx = register_ctx(server.url()).await;
    let df = ctx
        .sql("SELECT id, name, active FROM gql_query('query { users { id name active } }', '/data/users') ORDER BY id")
        .await
        .expect("plan sql");
    let batches = df.collect().await.expect("collect");
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 2);

    let b = &batches[0];
    let names = b
        .column_by_name("name")
        .unwrap()
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .unwrap();
    assert_eq!(names.value(0), "alice");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gql_query_default_pointer_unwraps_data() {
    let mut server = mockito::Server::new_async().await;
    let body = r#"{"data":{"items":[{"k":"a"},{"k":"b"},{"k":"c"}]}}"#;
    let _m = server
        .mock("POST", "/graphql")
        .with_status(200)
        .with_body(body)
        .create_async()
        .await;

    let ctx = register_ctx(server.url()).await;
    let df = ctx
        .sql("SELECT k FROM gql_query('query { items { k } }')")
        .await
        .expect("plan sql");
    let batches = df.collect().await.expect("collect");
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gql_errors_field_surfaces_as_error() {
    let mut server = mockito::Server::new_async().await;
    let body = r#"{"errors":[{"message":"field 'bogus' not found"}],"data":null}"#;
    let _m = server
        .mock("POST", "/graphql")
        .with_status(200)
        .with_body(body)
        .create_async()
        .await;

    let ctx = register_ctx(server.url()).await;
    let res = async {
        let df = ctx
            .sql("SELECT * FROM gql_query('query { bogus }')")
            .await?;
        df.collect().await
    }
    .await;
    assert!(res.is_err(), "GraphQL errors[] hata olarak yüzeylenmeli");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn config_table_argument_pushdown_end_to_end() {
    let mut server = mockito::Server::new_async().await;
    let _m = server
        .mock("POST", "/graphql")
        .match_body(mockito::Matcher::Regex("admin".to_string()))
        .with_status(200)
        .with_body(r#"{"data":{"users":[{"id":1,"name":"alice","role":"admin"}]}}"#)
        .create_async()
        .await;

    let connector = GraphQlBuilder
        .build(&ConnectorConfig {
            critical: false,
            kind: "graphql".to_string(),
            catalog: "gql".to_string(),
            options: serde_json::json!({
                "url": format!("{}/graphql", server.url()),
                "tables": [{
                    "name": "users",
                    "columns": [
                        {"name": "id", "type": "int"},
                        {"name": "name", "type": "string"},
                        {"name": "role", "type": "string"}
                    ],
                    "arguments": ["role"]
                }]
            }),
            source_path: None,
        })
        .expect("build");
    let ctx = SessionContext::new();
    connector.register(&ctx).await.expect("register");

    let df = ctx
        .sql("SELECT id, name FROM users WHERE role = 'admin'")
        .await
        .expect("plan");
    let batches = df.collect().await.expect("collect");
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn introspection_discovers_table_then_pushdown_query() {
    let mut server = mockito::Server::new_async().await;

    let introspection = r#"{"data":{"__schema":{
        "queryType":{"name":"Query"},
        "types":[
            {"kind":"OBJECT","name":"Query","fields":[
                {"name":"users",
                 "args":[{"name":"role","type":{"kind":"SCALAR","name":"String","ofType":null}}],
                 "type":{"kind":"LIST","name":null,
                         "ofType":{"kind":"OBJECT","name":"User","ofType":null}}},
                {"name":"version","args":[],
                 "type":{"kind":"SCALAR","name":"String","ofType":null}}
            ]},
            {"kind":"OBJECT","name":"User","fields":[
                {"name":"id","args":[],"type":{"kind":"SCALAR","name":"Int","ofType":null}},
                {"name":"name","args":[],"type":{"kind":"SCALAR","name":"String","ofType":null}},
                {"name":"active","args":[],"type":{"kind":"SCALAR","name":"Boolean","ofType":null}},
                {"name":"manager","args":[],"type":{"kind":"OBJECT","name":"User","ofType":null}}
            ]}
        ]
    }}}"#;
    let _m_introspect = server
        .mock("POST", "/graphql")
        .match_body(mockito::Matcher::Regex("__schema".to_string()))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(introspection)
        .create_async()
        .await;
    let _m_data = server
        .mock("POST", "/graphql")
        .match_body(mockito::Matcher::Regex("admin".to_string()))
        .with_status(200)
        .with_body(r#"{"data":{"users":[{"id":1,"name":"alice","active":true}]}}"#)
        .create_async()
        .await;

    let connector = GraphQlBuilder
        .build(&ConnectorConfig {
            critical: false,
            kind: "graphql".to_string(),
            catalog: "gql".to_string(),
            options: serde_json::json!({
                "url": format!("{}/graphql", server.url()),
                "introspect": true
            }),
            source_path: None,
        })
        .expect("build");
    let ctx = SessionContext::new();
    connector
        .register(&ctx)
        .await
        .expect("register + introspect");

    let df = ctx
        .sql("SELECT id, name FROM users WHERE role = 'admin'")
        .await
        .expect("plan (introspected table)");
    let batches = df.collect().await.expect("collect");
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 1, "introspected tablo + argument pushdown 1 satır");
}

// ─── Yeni testler: IN pushdown ─────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn in_list_argument_pushdown_end_to_end() {
    // Mock YALNIZCA body'de "[1, 2]" listesini içeriyorsa eşleşir → IN pushdown kanıtı.
    let mut server = mockito::Server::new_async().await;
    let _m = server
        .mock("POST", "/graphql")
        .match_body(mockito::Matcher::Regex(r"\[1, 2\]".to_string()))
        .with_status(200)
        .with_body(r#"{"data":{"posts":[{"id":1,"title":"hello"},{"id":2,"title":"world"}]}}"#)
        .create_async()
        .await;

    let connector = GraphQlBuilder
        .build(&ConnectorConfig {
            critical: false,
            kind: "graphql".to_string(),
            catalog: "gql".to_string(),
            options: serde_json::json!({
                "url": format!("{}/graphql", server.url()),
                "tables": [{
                    "name": "posts",
                    "columns": [
                        {"name": "id", "type": "int"},
                        {"name": "title", "type": "string"}
                    ],
                    "arguments": ["id"]
                }]
            }),
            source_path: None,
        })
        .expect("build");
    let ctx = SessionContext::new();
    connector.register(&ctx).await.expect("register");

    let df = ctx
        .sql("SELECT id, title FROM posts WHERE id IN (1, 2)")
        .await
        .expect("plan");
    let batches = df.collect().await.expect("collect");
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 2, "IN pushdown 2 satır döndürmeli");
}

// ─── Yeni testler: nested field ─────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nested_field_config_end_to_end() {
    // Response'ta address.city nested → provider.rs flatten_nested_rows ile
    // top-level "city" kolonuna dönüştürülmeli.
    let mut server = mockito::Server::new_async().await;
    // Mock: query body'de "address { city }" beklenir (nested selection pushdown).
    let _m = server
        .mock("POST", "/graphql")
        .match_body(mockito::Matcher::Regex("address".to_string()))
        .with_status(200)
        .with_body(
            r#"{"data":{"users":[
            {"id":1,"name":"alice","address":{"city":"Paris"}},
            {"id":2,"name":"bob","address":{"city":"Berlin"}}
        ]}}"#,
        )
        .create_async()
        .await;

    let connector = GraphQlBuilder
        .build(&ConnectorConfig {
            critical: false,
            kind: "graphql".to_string(),
            catalog: "gql".to_string(),
            options: serde_json::json!({
                "url": format!("{}/graphql", server.url()),
                "tables": [{
                    "name": "users",
                    "columns": [
                        {"name": "id", "type": "int"},
                        {"name": "name", "type": "string"},
                        {"name": "city", "type": "string", "path": "address.city"}
                    ]
                }]
            }),
            source_path: None,
        })
        .expect("build");
    let ctx = SessionContext::new();
    connector.register(&ctx).await.expect("register");

    let df = ctx
        .sql("SELECT id, name, city FROM users ORDER BY id")
        .await
        .expect("plan");
    let batches = df.collect().await.expect("collect");
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 2, "nested field ile 2 satır bekleniyor");

    // city kolonunun değerlerini doğrula
    let b = &batches[0];
    let cities = b
        .column_by_name("city")
        .unwrap()
        .as_any()
        .downcast_ref::<datafusion::arrow::array::StringArray>()
        .unwrap();
    assert_eq!(cities.value(0), "Paris");
    assert_eq!(cities.value(1), "Berlin");
}

// ─── Yeni testler: Relay cursor pagination ──────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn relay_pagination_follows_cursor_end_to_end() {
    // Sayfa 1: hasNextPage=true + endCursor="cursor1"
    // Sayfa 2: hasNextPage=false → dur
    // Toplam: 3 + 2 = 5 satır
    let mut server = mockito::Server::new_async().await;

    // Sayfa 1: "after" içermiyor (ilk istek)
    let page1 = r#"{"data":{"posts":{
        "edges":[
            {"node":{"id":1,"title":"a"}},
            {"node":{"id":2,"title":"b"}},
            {"node":{"id":3,"title":"c"}}
        ],
        "pageInfo":{"hasNextPage":true,"endCursor":"cursor1"}
    }}}"#;
    // Sayfa 2: "cursor1" içeriyor
    let page2 = r#"{"data":{"posts":{
        "edges":[
            {"node":{"id":4,"title":"d"}},
            {"node":{"id":5,"title":"e"}}
        ],
        "pageInfo":{"hasNextPage":false,"endCursor":null}
    }}}"#;

    let _m1 = server
        .mock("POST", "/graphql")
        .match_body(mockito::Matcher::Regex("cursor1".to_string()))
        .with_status(200)
        .with_body(page2)
        .create_async()
        .await;
    let _m2 = server
        .mock("POST", "/graphql")
        .with_status(200)
        .with_body(page1)
        .create_async()
        .await;

    let connector = GraphQlBuilder
        .build(&ConnectorConfig {
            critical: false,
            kind: "graphql".to_string(),
            catalog: "gql".to_string(),
            options: serde_json::json!({
                "url": format!("{}/graphql", server.url()),
                "tables": [{
                    "name": "posts",
                    "columns": [
                        {"name": "id", "type": "int"},
                        {"name": "title", "type": "string"}
                    ],
                    "pagination": {
                        "cursor_arg": "after",
                        "page_size_arg": "first",
                        "page_size": 3,
                        "max_pages": 10
                    }
                }]
            }),
            source_path: None,
        })
        .expect("build");
    let ctx = SessionContext::new();
    connector.register(&ctx).await.expect("register");

    let df = ctx
        .sql("SELECT id, title FROM posts ORDER BY id")
        .await
        .expect("plan");
    let batches = df.collect().await.expect("collect");
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 5, "Relay pagination 2 sayfa = 5 satır bekleniyor");
}
