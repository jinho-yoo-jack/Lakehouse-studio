use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use http_body_util::BodyExt;
use lakehouse_core::{Connection, ExecutionEvent, ExecutionPlan, Workflow};
use lakehouse_server::{
    api::{router, ApiOptions},
    application::Application,
    ports::{ConnectionRepository, ExecutionFuture, RunExecutor, WorkflowRepository},
    repositories::SqliteRepositories,
    store::Store,
};
use serde_json::{json, Value};
use std::sync::{atomic::AtomicBool, Arc};
use tower::ServiceExt;

struct UnavailableExecutor;
impl RunExecutor for UnavailableExecutor {
    fn execute<'a>(
        &'a self,
        _: ExecutionPlan,
        _: Vec<Connection>,
        _: tokio::sync::mpsc::UnboundedSender<ExecutionEvent>,
        _: Arc<AtomicBool>,
    ) -> ExecutionFuture<'a> {
        Box::pin(async { Err("controlled fixture: upstream unavailable".into()) })
    }
}
#[tokio::test]
async fn http_run_persists_real_executor_error_and_reuses_request_identity() {
    let repos = Arc::new(SqliteRepositories::new(Store::open(":memory:").unwrap()));
    ConnectionRepository::create(
        repos.as_ref(),
        &serde_json::from_value(
            json!({"id":"spark","name":"fixture","kind":"spark","endpoint":"sc://127.0.0.1:15002"}),
        )
        .unwrap(),
    )
    .unwrap();
    let workflow: Workflow = serde_json::from_value(json!({"id":"flow","name":"fixture","nodes":[
        {"id":"s","kind":"manual_trigger","label":"start","position":{"x":0,"y":0},"config":{}},
        {"id":"r","kind":"sample_source","label":"source","position":{"x":1,"y":0},"config":{"start":0,"end":5,"partitions":1}},
        {"id":"p","kind":"preview","label":"preview","position":{"x":2,"y":0},"config":{"limit":5}}
    ],"edges":[{"id":"e1","source":"s","target":"r"},{"id":"e2","source":"r","target":"p"}],"settings":{"sparkConnectionId":"spark"}})).unwrap();
    let saved = WorkflowRepository::create(repos.as_ref(), &workflow).unwrap();
    let app = Arc::new(Application::new(
        repos.clone(),
        repos.clone(),
        repos,
        Arc::new(UnavailableExecutor),
        1,
    ));
    let router = router(app.clone(), ApiOptions::default());
    let body = json!({"workflowId":"flow","revision":saved.revision,"idempotencyKey":"run-fixture","confirmWrites":false});
    let req = || {
        Request::builder()
            .method("POST")
            .uri("/api/runs")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    };
    let response = router.clone().oneshot(req()).await.unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let first: Value =
        serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let id = first["id"].as_str().unwrap();
    let finished = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            let run = app.runs.get(id).unwrap().unwrap();
            if run.finished_at.is_some() {
                break run;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(finished.status, "failed");
    assert_eq!(
        finished.error.as_deref(),
        Some("controlled fixture: upstream unavailable")
    );
    let repeated = router.clone().oneshot(req()).await.unwrap();
    let value: Value =
        serde_json::from_slice(&repeated.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(value["id"], id);
    let response = router
        .oneshot(
            Request::builder()
                .uri(format!("/api/runs/{id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}
