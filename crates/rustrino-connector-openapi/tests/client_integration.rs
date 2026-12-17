//! `OpenApiClient` + `oa_get` flatten yolunun mockito ile entegrasyon
//! testi. Gerçek HTTP (loopback) — request/response yolu, auth header,
//! query string handling, JSON flatten kombinasyonu.

use std::time::Duration;

use rustrino_connector_openapi::{json_to_record_batch, OpenApiClient};

#[tokio::test]
async fn array_response_flattens_correctly() {
    let mut server = mockito::Server::new_async().await;
    let m = server
        .mock("GET", "/posts")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":1,"title":"a"},{"id":2,"title":"b"}]"#)
        .create_async()
        .await;

    let client = OpenApiClient::new(
        server.url(),
        Duration::from_secs(2),
        Duration::from_secs(5),
        None,
        vec![],
    )
    .unwrap();

    let resp = client.get_json("/posts", None).await.unwrap();
    let batch = json_to_record_batch(&resp).unwrap();
    assert_eq!(batch.num_rows(), 2);
    assert_eq!(batch.num_columns(), 2);
    m.assert_async().await;
}

#[tokio::test]
async fn query_string_appended() {
    let mut server = mockito::Server::new_async().await;
    let m = server
        .mock("GET", "/users")
        .match_query(mockito::Matcher::UrlEncoded("role".into(), "admin".into()))
        .with_status(200)
        .with_body(r#"[{"id":1}]"#)
        .create_async()
        .await;

    let client = OpenApiClient::new(
        server.url(),
        Duration::from_secs(2),
        Duration::from_secs(5),
        None,
        vec![],
    )
    .unwrap();

    let resp = client.get_json("/users", Some("role=admin")).await.unwrap();
    assert_eq!(resp.as_array().unwrap().len(), 1);
    m.assert_async().await;
}

#[tokio::test]
async fn bearer_auth_header_sent() {
    let mut server = mockito::Server::new_async().await;
    let m = server
        .mock("GET", "/secret")
        .match_header("authorization", "Bearer s3cr3t")
        .with_status(200)
        .with_body("[]")
        .create_async()
        .await;

    let client = OpenApiClient::new(
        server.url(),
        Duration::from_secs(2),
        Duration::from_secs(5),
        Some("s3cr3t".to_string()),
        vec![],
    )
    .unwrap();

    let resp = client.get_json("/secret", None).await.unwrap();
    assert!(resp.as_array().unwrap().is_empty());
    m.assert_async().await;
}

#[tokio::test]
async fn extra_headers_sent() {
    let mut server = mockito::Server::new_async().await;
    let m = server
        .mock("GET", "/v1/things")
        .match_header("x-api-version", "2026-04-01")
        .match_header("x-trace", "abc")
        .with_status(200)
        .with_body("[]")
        .create_async()
        .await;

    let client = OpenApiClient::new(
        server.url(),
        Duration::from_secs(2),
        Duration::from_secs(5),
        None,
        vec![
            ("X-Api-Version".to_string(), "2026-04-01".to_string()),
            ("X-Trace".to_string(), "abc".to_string()),
        ],
    )
    .unwrap();

    client.get_json("/v1/things", None).await.unwrap();
    m.assert_async().await;
}

#[tokio::test]
async fn http_500_propagates_as_error() {
    let mut server = mockito::Server::new_async().await;
    server
        .mock("GET", "/broken")
        .with_status(500)
        .with_body(r#"{"err":"oops"}"#)
        .create_async()
        .await;

    let client = OpenApiClient::new(
        server.url(),
        Duration::from_secs(2),
        Duration::from_secs(5),
        None,
        vec![],
    )
    .unwrap();

    let err = client.get_json("/broken", None).await.unwrap_err();
    let msg = format!("{err}");
    assert!(msg.contains("500"), "expected status in error: {msg}");
}

#[tokio::test]
async fn wrapped_data_array_flattens() {
    let mut server = mockito::Server::new_async().await;
    server
        .mock("GET", "/list")
        .with_status(200)
        .with_body(r#"{"data":[{"x":1},{"x":2},{"x":3}],"meta":{"page":1}}"#)
        .create_async()
        .await;

    let client = OpenApiClient::new(
        server.url(),
        Duration::from_secs(2),
        Duration::from_secs(5),
        None,
        vec![],
    )
    .unwrap();

    let resp = client.get_json("/list", None).await.unwrap();
    let batch = json_to_record_batch(&resp).unwrap();
    assert_eq!(batch.num_rows(), 3);
    assert_eq!(batch.num_columns(), 1);
    assert_eq!(batch.schema().field(0).name(), "x");
}
