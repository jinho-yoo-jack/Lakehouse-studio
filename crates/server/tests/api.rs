use axum::{
    body::Body,
    http::{HeaderValue, Request, StatusCode, Version},
};
use http_body_util::BodyExt;
use lakehouse_core::{Connection, ExecutionEvent, ExecutionPlan};
use lakehouse_server::{
    api::{router, ApiOptions},
    application::Application,
    ports::{ExecutionFuture, RunExecutor},
    repositories::SqliteRepositories,
    store::Store,
};
use serde_json::{json, Value};
use std::sync::{atomic::AtomicBool, Arc};
use tower::ServiceExt;

struct NeverExecutor;
impl RunExecutor for NeverExecutor {
    fn execute<'a>(
        &'a self,
        _plan: ExecutionPlan,
        _connections: Vec<Connection>,
        _events: tokio::sync::mpsc::UnboundedSender<ExecutionEvent>,
        _cancel: Arc<AtomicBool>,
    ) -> ExecutionFuture<'a> {
        Box::pin(async { Err("test executor must not be called for CRUD".into()) })
    }
}
fn app() -> axum::Router {
    let repositories = Arc::new(SqliteRepositories::new(Store::open(":memory:").unwrap()));
    let service = Arc::new(Application::new(
        repositories.clone(),
        repositories.clone(),
        repositories,
        Arc::new(NeverExecutor),
        1,
    ));
    router(service, ApiOptions::default())
}
fn request(method: &str, path: &str, body: Value) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap()
}
async fn json_body(response: axum::response::Response) -> Value {
    serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap()
}

#[tokio::test]
async fn api_saves_and_loads_workflow_with_revision_conflicts() {
    let router = app();
    let draft = json!({"id":"demo","name":"샘플","description":"", "revision":0,"nodes":[],"edges":[],"settings":{"sparkConnectionId":""}});
    let response = router
        .clone()
        .oneshot(request("POST", "/api/workflows", draft))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let mut saved = json_body(response).await;
    assert_eq!(saved["revision"], 1);
    let response = router
        .clone()
        .oneshot(request("GET", "/api/workflows/demo", Value::Null))
        .await
        .unwrap();
    assert_eq!(json_body(response).await["name"], "샘플");
    saved["name"] = json!("변경됨");
    let response = router
        .clone()
        .oneshot(request("PUT", "/api/workflows/demo", saved.clone()))
        .await
        .unwrap();
    assert_eq!(json_body(response).await["revision"], 2);
    let response = router
        .oneshot(request("PUT", "/api/workflows/demo", saved))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn api_compiles_a_strategy_pipeline_without_running_it() {
    let router = app();
    let connection = json!({"id":"spark","name":"Local Spark","kind":"spark","endpoint":"sc://127.0.0.1:15002","config":{},"secretRefs":{}});
    let response = router
        .clone()
        .oneshot(request("POST", "/api/connections", connection))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let workflow = json!({"id":"preview","name":"실행 계획 테스트","revision":0,"nodes":[
        {"id":"start","kind":"manual_trigger","label":"수동","position":{"x":0,"y":0},"config":{}},
        {"id":"source","kind":"sample_source","label":"샘플","position":{"x":100,"y":0},"config":{"start":0,"end":10,"partitions":2}},
        {"id":"preview","kind":"preview","label":"결과","position":{"x":200,"y":0},"config":{"limit":5}}
    ],"edges":[{"id":"a","source":"start","target":"source"},{"id":"b","source":"source","target":"preview"}],"settings":{"sparkConnectionId":"spark"}});
    let response = router
        .clone()
        .oneshot(request("POST", "/api/validate", workflow.clone()))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(json_body(response).await["valid"], true);
    let response = router
        .oneshot(request("POST", "/api/compile", workflow))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let plan = json_body(response).await;
    assert_eq!(plan["requiresWrite"], false);
    assert!(plan["steps"]
        .as_array()
        .unwrap()
        .iter()
        .any(|s| s["operation"]["strategy"] == "sample_source"));
}

#[tokio::test]
async fn configured_api_token_is_required_and_cross_origin_is_rejected() {
    let repos = Arc::new(SqliteRepositories::new(Store::open(":memory:").unwrap()));
    let service = Arc::new(Application::new(
        repos.clone(),
        repos.clone(),
        repos,
        Arc::new(NeverExecutor),
        1,
    ));
    let router = router(
        service,
        ApiOptions {
            api_token: Some("synthetic-test-token".into()),
            web_dir: None,
        },
    );
    let response = router
        .clone()
        .oneshot(request("GET", "/api/workflows", Value::Null))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let mut allowed = request("GET", "/api/workflows", Value::Null);
    allowed.headers_mut().insert(
        "authorization",
        "Bearer synthetic-test-token".parse().unwrap(),
    );
    assert_eq!(
        router.clone().oneshot(allowed).await.unwrap().status(),
        StatusCode::OK
    );
    let mut hostile = request("POST", "/api/runs", Value::Null);
    hostile.headers_mut().insert(
        "authorization",
        "Bearer synthetic-test-token".parse().unwrap(),
    );
    hostile
        .headers_mut()
        .insert("host", "127.0.0.1:8787".parse().unwrap());
    hostile
        .headers_mut()
        .insert("origin", "https://hostile.example".parse().unwrap());
    assert_eq!(
        router.clone().oneshot(hostile).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        router
            .oneshot(request("GET", "/api/health", Value::Null))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
}

#[tokio::test]
async fn tokenless_api_rejects_dns_rebound_host_names() {
    let router = app();
    for path in ["/api/connections", "/api/health"] {
        let mut read = request("GET", path, Value::Null);
        read.headers_mut()
            .insert("host", "rebind.attacker.example:8787".parse().unwrap());
        assert_eq!(
            router.clone().oneshot(read).await.unwrap().status(),
            StatusCode::FORBIDDEN,
            "a same-origin read after DNS rebinding carries no Origin header: {path}"
        );
    }
    let mut write = request(
        "POST",
        "/api/connections",
        json!({"id":"spark","name":"Spark","kind":"spark","endpoint":"sc://attacker.example:15002","config":{},"secretRefs":{}}),
    );
    write
        .headers_mut()
        .insert("host", "rebind.attacker.example:8787".parse().unwrap());
    write.headers_mut().insert(
        "origin",
        "http://rebind.attacker.example:8787".parse().unwrap(),
    );
    assert_eq!(
        router.clone().oneshot(write).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    for host in ["127.0.0.1:8787", "localhost:8787", "[::1]:8787"] {
        let mut local = request("GET", "/api/connections", Value::Null);
        local.headers_mut().insert("host", host.parse().unwrap());
        local
            .headers_mut()
            .insert("origin", format!("http://{host}").parse().unwrap());
        assert_eq!(
            router.clone().oneshot(local).await.unwrap().status(),
            StatusCode::OK,
            "{host}"
        );
    }
    let repos = Arc::new(SqliteRepositories::new(Store::open(":memory:").unwrap()));
    let tokened = router_with_token(repos);
    let mut named = request("GET", "/api/connections", Value::Null);
    named
        .headers_mut()
        .insert("host", "studio.internal.example".parse().unwrap());
    named.headers_mut().insert(
        "authorization",
        "Bearer synthetic-test-token".parse().unwrap(),
    );
    assert_eq!(
        tokened.oneshot(named).await.unwrap().status(),
        StatusCode::OK,
        "token-protected deployments may be served under a non-loopback host name"
    );
}

#[tokio::test]
async fn tokenless_api_preserves_loopback_hosts_and_vite_origins() {
    let router = app();
    for (host, origin) in [
        ("127.0.0.1:8787", None),
        ("127.0.0.2:8787", None),
        ("LOCALHOST:8787", None),
        ("[::1]:8787", None),
        ("localhost", Some("http://localhost")),
        ("localhost:8787", Some("http://127.0.0.1:5173")),
        ("127.0.0.1:8787", Some("http://[::1]:5173")),
        ("[::1]:8787", Some("http://localhost:5173")),
    ] {
        let mut local = request("GET", "/api/connections", Value::Null);
        local.headers_mut().insert("host", host.parse().unwrap());
        if let Some(origin) = origin {
            local
                .headers_mut()
                .insert("origin", origin.parse().unwrap());
        }
        assert_eq!(
            router.clone().oneshot(local).await.unwrap().status(),
            StatusCode::OK,
            "host={host}, origin={origin:?}"
        );
    }
}

#[tokio::test]
async fn api_rejects_malformed_or_ambiguous_host_headers() {
    let router = app();
    for hosts in [
        &[""][..],
        &["localhost:8787/path"],
        &["localhost:8787?query"],
        &["localhost:8787#fragment"],
        &["user@localhost:8787"],
        &["localhost:"],
        &["localhost:not-a-port"],
        &["localhost:65536"],
        &["[not-an-ip]:8787"],
        &["localhost:8787,localhost:8787"],
        &["\u{ff}"],
        &["127.0.0.1:8787", "rebind.attacker.example:8787"],
        &["127.0.0.1:8787", "127.0.0.1:8787"],
    ] {
        let mut invalid = request("GET", "/api/connections", Value::Null);
        for host in hosts {
            invalid
                .headers_mut()
                .append("host", HeaderValue::from_bytes(host.as_bytes()).unwrap());
        }
        assert_eq!(
            router.clone().oneshot(invalid).await.unwrap().status(),
            StatusCode::FORBIDDEN,
            "hosts={hosts:?}"
        );
    }
}

#[tokio::test]
async fn tokenless_api_checks_http2_authority_without_a_host_header() {
    let router = app();
    for (authority, host, expected) in [
        ("rebind.attacker.example:8787", None, StatusCode::FORBIDDEN),
        (
            "rebind.attacker.example:8787",
            Some("localhost:8787"),
            StatusCode::FORBIDDEN,
        ),
        (
            "localhost:8787",
            Some("rebind.attacker.example:8787"),
            StatusCode::FORBIDDEN,
        ),
        ("user@localhost:8787", None, StatusCode::FORBIDDEN),
        ("localhost:8787", None, StatusCode::OK),
        ("[::1]:8787", None, StatusCode::OK),
        ("localhost:8787", Some("LOCALHOST:8787"), StatusCode::OK),
    ] {
        let mut probe = Request::builder()
            .version(Version::HTTP_2)
            .uri(format!("http://{authority}/api/connections"))
            .body(Body::empty())
            .unwrap();
        if let Some(host) = host {
            probe.headers_mut().insert("host", host.parse().unwrap());
        }
        if expected == StatusCode::OK {
            probe
                .headers_mut()
                .insert("origin", format!("http://{authority}").parse().unwrap());
        }
        assert_eq!(
            router.clone().oneshot(probe).await.unwrap().status(),
            expected,
            "authority={authority}, host={host:?}"
        );
    }
}

#[tokio::test]
async fn api_rejects_malformed_or_ambiguous_origin_headers() {
    let router = app();
    for origins in [
        &[""][..],
        &["null"],
        &["http://user@localhost:8787"],
        &["http://localhost:8787/path"],
        &["http://localhost:8787/"],
        &["http://localhost:8787?query"],
        &["http://localhost:8787#fragment"],
        &["http://localhost:8787 http://attacker.example"],
        &["http://localhost:5174"],
        &["http://localhost.attacker.example:5173"],
        &["ftp://localhost:8787"],
        &["\u{ff}"],
        &["http://localhost:8787", "http://attacker.example"],
        &["http://localhost:8787", "http://localhost:8787"],
    ] {
        let mut invalid = request("GET", "/api/connections", Value::Null);
        invalid
            .headers_mut()
            .insert("host", "localhost:8787".parse().unwrap());
        for origin in origins {
            invalid.headers_mut().append(
                "origin",
                HeaderValue::from_bytes(origin.as_bytes()).unwrap(),
            );
        }
        assert_eq!(
            router.clone().oneshot(invalid).await.unwrap().status(),
            StatusCode::FORBIDDEN,
            "origins={origins:?}"
        );
    }
}

#[tokio::test]
async fn token_protected_named_hosts_and_authorities_remain_supported() {
    let repos = Arc::new(SqliteRepositories::new(Store::open(":memory:").unwrap()));
    let router = router_with_token(repos);
    for (uri, host, origin) in [
        (
            "/api/connections",
            Some("studio.internal.example:8787"),
            "http://studio.internal.example:8787",
        ),
        (
            "/api/connections",
            Some("studio.internal.example"),
            "https://studio.internal.example",
        ),
        (
            "https://studio.internal.example/api/connections",
            None,
            "https://studio.internal.example",
        ),
    ] {
        let mut named = Request::builder()
            .version(Version::HTTP_2)
            .uri(uri)
            .header("authorization", "Bearer synthetic-test-token")
            .header("origin", origin)
            .body(Body::empty())
            .unwrap();
        if let Some(host) = host {
            named.headers_mut().insert("host", host.parse().unwrap());
        }
        assert_eq!(
            router.clone().oneshot(named).await.unwrap().status(),
            StatusCode::OK,
            "uri={uri}, host={host:?}, origin={origin}"
        );
    }
}

fn router_with_token(repos: Arc<SqliteRepositories>) -> axum::Router {
    let service = Arc::new(Application::new(
        repos.clone(),
        repos.clone(),
        repos,
        Arc::new(NeverExecutor),
        1,
    ));
    router(
        service,
        ApiOptions {
            api_token: Some("synthetic-test-token".into()),
            web_dir: None,
        },
    )
}
