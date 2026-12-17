//! V2-d: JWT/OAuth2 token + refresh end-to-end (mockito).
//!
//! Senaryolar:
//! - **Password grant + statik token**: ilk request `Authorization`
//!   dinamik olarak inject edilir; aynı token ikinci request'te de
//!   kullanılır (cache).
//! - **Refresh cycle**: ilk fetch'te `refresh_token` ile birlikte token
//!   alınır; `expires_in=0` (anında expire) → ikinci request'te refresh
//!   çağrısı (`grant_type=refresh_token`) yapılır.
//! - **Re-login**: `expires_in=0` ve `refresh_token` dönmediyse, ikinci
//!   request password grant'ı tekrar çağırır.
//! - **JSON body format**: non-OAuth2 login API'leri
//!   (`{"username":...}` body, `{"token":...}` response).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use rustrino_connector_openapi::{
    auth::{JwtBodyFormat, JwtConfig, JwtGrantType, JwtTokenManager},
    client::{AuthMode, OpenApiClient},
};

static ENV_COUNTER: AtomicU64 = AtomicU64::new(0);

fn unique_env(prefix: &str) -> String {
    let n = ENV_COUNTER.fetch_add(1, Ordering::SeqCst);
    format!("RUSTRINO_TEST_{prefix}_{n}")
}

fn build_client(server_url: String, auth: AuthMode) -> OpenApiClient {
    OpenApiClient::with_auth(
        server_url,
        Duration::from_secs(2),
        Duration::from_secs(5),
        auth,
        vec![],
    )
    .unwrap()
}

#[tokio::test]
async fn password_grant_caches_token_across_requests() {
    let mut server = mockito::Server::new_async().await;
    let token_mock = server
        .mock("POST", "/oauth/token")
        .match_body(mockito::Matcher::AllOf(vec![
            mockito::Matcher::UrlEncoded("grant_type".into(), "password".into()),
            mockito::Matcher::UrlEncoded("username".into(), "alice".into()),
            mockito::Matcher::UrlEncoded("password".into(), "secret".into()),
        ]))
        .with_status(200)
        .with_header("content-type", "application/json")
        .with_body(r#"{"access_token":"tok-A","expires_in":3600}"#)
        .expect(1)
        .create_async()
        .await;

    let resource_mock = server
        .mock("GET", "/items")
        .match_header("authorization", "Bearer tok-A")
        .with_status(200)
        .with_body(r#"[{"id":1}]"#)
        .expect(2)
        .create_async()
        .await;

    let user_env = unique_env("USER");
    let pass_env = unique_env("PASS");
    std::env::set_var(&user_env, "alice");
    std::env::set_var(&pass_env, "secret");

    let cfg = JwtConfig {
        token_url: format!("{}/oauth/token", server.url()),
        grant_type: JwtGrantType::Password,
        body_format: JwtBodyFormat::Form,
        username_env: Some(user_env.clone()),
        password_env: Some(pass_env.clone()),
        client_id_env: None,
        client_secret_env: None,
        scope: None,
        access_token_field: "access_token".into(),
        expires_in_field: "expires_in".into(),
        refresh_token_field: "refresh_token".into(),
        refresh_threshold_secs: 60,
    };
    let mgr_http = reqwest::Client::new();
    let mgr = JwtTokenManager::new(cfg, mgr_http).unwrap();
    let client = build_client(server.url(), AuthMode::Jwt(Arc::clone(&mgr)));

    let _ = client.get_json("/items", None).await.unwrap();
    let _ = client.get_json("/items", None).await.unwrap();

    token_mock.assert_async().await;
    resource_mock.assert_async().await;

    std::env::remove_var(&user_env);
    std::env::remove_var(&pass_env);
}

#[tokio::test]
async fn expires_in_zero_triggers_refresh_token_grant() {
    let mut server = mockito::Server::new_async().await;
    // İlk fetch: password grant → access_token + refresh_token döner.
    let initial = server
        .mock("POST", "/oauth/token")
        .match_body(mockito::Matcher::UrlEncoded(
            "grant_type".into(),
            "password".into(),
        ))
        .with_status(200)
        .with_body(r#"{"access_token":"tok-1","refresh_token":"rt-1","expires_in":0}"#)
        .expect(1)
        .create_async()
        .await;
    // İkinci request öncesi: refresh_token grant.
    let refresh = server
        .mock("POST", "/oauth/token")
        .match_body(mockito::Matcher::AllOf(vec![
            mockito::Matcher::UrlEncoded("grant_type".into(), "refresh_token".into()),
            mockito::Matcher::UrlEncoded("refresh_token".into(), "rt-1".into()),
        ]))
        .with_status(200)
        .with_body(r#"{"access_token":"tok-2","refresh_token":"rt-2","expires_in":3600}"#)
        .expect(1)
        .create_async()
        .await;
    let r1 = server
        .mock("GET", "/items")
        .match_header("authorization", "Bearer tok-1")
        .with_status(200)
        .with_body(r#"[{"id":1}]"#)
        .expect(1)
        .create_async()
        .await;
    let r2 = server
        .mock("GET", "/items")
        .match_header("authorization", "Bearer tok-2")
        .with_status(200)
        .with_body(r#"[{"id":2}]"#)
        .expect(1)
        .create_async()
        .await;

    let user_env = unique_env("USER");
    let pass_env = unique_env("PASS");
    std::env::set_var(&user_env, "u");
    std::env::set_var(&pass_env, "p");
    let cfg = JwtConfig {
        token_url: format!("{}/oauth/token", server.url()),
        grant_type: JwtGrantType::Password,
        body_format: JwtBodyFormat::Form,
        username_env: Some(user_env.clone()),
        password_env: Some(pass_env.clone()),
        client_id_env: None,
        client_secret_env: None,
        scope: None,
        access_token_field: "access_token".into(),
        expires_in_field: "expires_in".into(),
        refresh_token_field: "refresh_token".into(),
        refresh_threshold_secs: 0,
    };
    let mgr = JwtTokenManager::new(cfg, reqwest::Client::new()).unwrap();
    let client = build_client(server.url(), AuthMode::Jwt(mgr));

    let _ = client.get_json("/items", None).await.unwrap();
    let _ = client.get_json("/items", None).await.unwrap();

    initial.assert_async().await;
    refresh.assert_async().await;
    r1.assert_async().await;
    r2.assert_async().await;
    std::env::remove_var(&user_env);
    std::env::remove_var(&pass_env);
}

#[tokio::test]
async fn no_refresh_token_falls_back_to_relogin() {
    let mut server = mockito::Server::new_async().await;
    // Her iki çağrıda da password grant — refresh_token dönmüyor,
    // expires_in=0 → cache anında geçersiz.
    let token = server
        .mock("POST", "/oauth/token")
        .match_body(mockito::Matcher::UrlEncoded(
            "grant_type".into(),
            "password".into(),
        ))
        .with_status(200)
        .with_body(r#"{"access_token":"tok","expires_in":0}"#)
        .expect(2)
        .create_async()
        .await;
    let r = server
        .mock("GET", "/items")
        .match_header("authorization", "Bearer tok")
        .with_status(200)
        .with_body(r#"[]"#)
        .expect(2)
        .create_async()
        .await;

    let user_env = unique_env("USER");
    let pass_env = unique_env("PASS");
    std::env::set_var(&user_env, "u");
    std::env::set_var(&pass_env, "p");
    let cfg = JwtConfig {
        token_url: format!("{}/oauth/token", server.url()),
        grant_type: JwtGrantType::Password,
        body_format: JwtBodyFormat::Form,
        username_env: Some(user_env.clone()),
        password_env: Some(pass_env.clone()),
        client_id_env: None,
        client_secret_env: None,
        scope: None,
        access_token_field: "access_token".into(),
        expires_in_field: "expires_in".into(),
        refresh_token_field: "refresh_token".into(),
        refresh_threshold_secs: 0,
    };
    let mgr = JwtTokenManager::new(cfg, reqwest::Client::new()).unwrap();
    let client = build_client(server.url(), AuthMode::Jwt(mgr));

    let _ = client.get_json("/items", None).await.unwrap();
    let _ = client.get_json("/items", None).await.unwrap();

    token.assert_async().await;
    r.assert_async().await;
    std::env::remove_var(&user_env);
    std::env::remove_var(&pass_env);
}

#[tokio::test]
async fn json_body_format_with_custom_field_names() {
    // Non-OAuth2 login API: JSON body, response field "token".
    let mut server = mockito::Server::new_async().await;
    let login = server
        .mock("POST", "/auth/login")
        .match_header("content-type", "application/json")
        .match_body(mockito::Matcher::PartialJsonString(
            r#"{"username":"alice","password":"secret"}"#.into(),
        ))
        .with_status(200)
        .with_body(r#"{"token":"abc123"}"#)
        .expect(1)
        .create_async()
        .await;
    let r = server
        .mock("GET", "/me")
        .match_header("authorization", "Bearer abc123")
        .with_status(200)
        .with_body(r#"{"id":1}"#)
        .create_async()
        .await;

    let user_env = unique_env("USER");
    let pass_env = unique_env("PASS");
    std::env::set_var(&user_env, "alice");
    std::env::set_var(&pass_env, "secret");
    let cfg = JwtConfig {
        token_url: format!("{}/auth/login", server.url()),
        grant_type: JwtGrantType::Password,
        body_format: JwtBodyFormat::Json,
        username_env: Some(user_env.clone()),
        password_env: Some(pass_env.clone()),
        client_id_env: None,
        client_secret_env: None,
        scope: None,
        access_token_field: "token".into(),
        expires_in_field: "expires_in".into(),
        refresh_token_field: "refresh_token".into(),
        refresh_threshold_secs: 60,
    };
    let mgr = JwtTokenManager::new(cfg, reqwest::Client::new()).unwrap();
    let client = build_client(server.url(), AuthMode::Jwt(mgr));

    let _ = client.get_json("/me", None).await.unwrap();

    login.assert_async().await;
    r.assert_async().await;
    std::env::remove_var(&user_env);
    std::env::remove_var(&pass_env);
}

#[tokio::test]
async fn missing_username_env_fails_at_build_time() {
    // username_env set edilmemiş → JwtTokenManager::new build aşamasında fail.
    let cfg = JwtConfig {
        token_url: "http://example.invalid/token".into(),
        grant_type: JwtGrantType::Password,
        body_format: JwtBodyFormat::Form,
        username_env: Some("RUSTRINO_NONEXISTENT_VAR_QQ".into()),
        password_env: None,
        client_id_env: None,
        client_secret_env: None,
        scope: None,
        access_token_field: "access_token".into(),
        expires_in_field: "expires_in".into(),
        refresh_token_field: "refresh_token".into(),
        refresh_threshold_secs: 60,
    };
    std::env::remove_var("RUSTRINO_NONEXISTENT_VAR_QQ");
    let res = JwtTokenManager::new(cfg, reqwest::Client::new());
    assert!(res.is_err());
    assert!(format!("{:#}", res.unwrap_err()).contains("RUSTRINO_NONEXISTENT_VAR_QQ"));
}
