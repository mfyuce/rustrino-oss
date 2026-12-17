//! R08j: response TTL cache (mockito).
//!
//! Cache açıkken aynı URL'in ikinci fetch'i sunucuya gitmemeli (mockito
//! `.expect(1)` ile doğrulanır). Cache kapalıyken (default) her fetch
//! sunucuya gider — geriye dönük davranış.

use std::time::Duration;

use rustrino_connector_openapi::OpenApiClient;

fn base_client(base: &str) -> OpenApiClient {
    OpenApiClient::new(
        base,
        Duration::from_millis(500),
        Duration::from_millis(2000),
        None,
        vec![],
    )
    .unwrap()
}

#[tokio::test]
async fn cache_enabled_serves_second_fetch_without_network() {
    let mut server = mockito::Server::new_async().await;
    // Sunucu yalnızca BİR kez çağrılmalı; ikinci fetch cache'ten gelir.
    let m = server
        .mock("GET", "/items")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":1},{"id":2}]"#)
        .expect(1)
        .create_async()
        .await;

    let client = base_client(&server.url()).with_response_cache(Duration::from_secs(60), 16);

    let first = client.get_json("/items", None).await.unwrap();
    let second = client.get_json("/items", None).await.unwrap();
    assert_eq!(first, second, "cache hit aynı gövdeyi döndürmeli");

    // İkinci istek sunucuya gitmediği için mock hâlâ tam 1 çağrı görmeli.
    m.assert_async().await;
}

#[tokio::test]
async fn cache_disabled_default_hits_server_each_time() {
    let mut server = mockito::Server::new_async().await;
    // Cache yok → iki ayrı fetch iki kez sunucuya gider.
    let m = server
        .mock("GET", "/items")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":1}]"#)
        .expect(2)
        .create_async()
        .await;

    let client = base_client(&server.url()); // cache kapalı (default)
    let _ = client.get_json("/items", None).await.unwrap();
    let _ = client.get_json("/items", None).await.unwrap();

    m.assert_async().await;
}

#[tokio::test]
async fn distinct_urls_are_cached_separately() {
    let mut server = mockito::Server::new_async().await;
    let a = server
        .mock("GET", "/a")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":1}]"#)
        .expect(1)
        .create_async()
        .await;
    let b = server
        .mock("GET", "/b")
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"[{"id":2}]"#)
        .expect(1)
        .create_async()
        .await;

    let client = base_client(&server.url()).with_response_cache(Duration::from_secs(60), 16);
    // Her URL bir kez çekilir; tekrarları cache'ten.
    let _ = client.get_json("/a", None).await.unwrap();
    let _ = client.get_json("/a", None).await.unwrap();
    let _ = client.get_json("/b", None).await.unwrap();
    let _ = client.get_json("/b", None).await.unwrap();

    a.assert_async().await;
    b.assert_async().await;
}
