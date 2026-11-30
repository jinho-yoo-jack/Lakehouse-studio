use lakehouse_core::{Connection, ExecutionEvent, ExecutionOutcome, ExecutionPlan, Workflow};
use lakehouse_server::{
    application::Application,
    models::StartRun,
    ports::{ConnectionRepository, ExecutionFuture, RunExecutor, WorkflowRepository},
    repositories::SqliteRepositories,
    store::Store,
};
use serde_json::json;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};

struct RecordingExecutor {
    calls: Arc<AtomicUsize>,
}
impl RunExecutor for RecordingExecutor {
    fn execute<'a>(
        &'a self,
        _plan: ExecutionPlan,
        _connections: Vec<Connection>,
        events: tokio::sync::mpsc::UnboundedSender<ExecutionEvent>,
        _cancel: Arc<AtomicBool>,
    ) -> ExecutionFuture<'a> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            events
                .send(ExecutionEvent {
                    node_id: "preview".into(),
                    status: "succeeded".into(),
                    message: "controlled test executor, no external Spark".into(),
                    rows: Some(0),
                    output: None,
                })
                .unwrap();
            Ok(ExecutionOutcome::default())
        })
    }
}
fn fixture() -> (Arc<Application>, Workflow, Arc<AtomicUsize>) {
    let repo = Arc::new(SqliteRepositories::new(Store::open(":memory:").unwrap()));
    ConnectionRepository::create(
        repo.as_ref(),
        &serde_json::from_value(
            json!({"id":"spark","name":"test","kind":"spark","endpoint":"sc://127.0.0.1:15002"}),
        )
        .unwrap(),
    )
    .unwrap();
    let w: Workflow = serde_json::from_value(json!({"id":"w","name":"fixture","nodes":[
        {"id":"start","kind":"manual_trigger","label":"start","position":{"x":0,"y":0},"config":{}},
        {"id":"source","kind":"sample_source","label":"source","position":{"x":1,"y":0},"config":{"start":0,"end":10,"partitions":2}},
        {"id":"preview","kind":"preview","label":"preview","position":{"x":2,"y":0},"config":{"limit":5}}
    ],"edges":[{"id":"a","source":"start","target":"source"},{"id":"b","source":"source","target":"preview"}],"settings":{"sparkConnectionId":"spark"}})).unwrap();
    let saved = WorkflowRepository::create(repo.as_ref(), &w).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let app = Arc::new(Application::new(
        repo.clone(),
        repo.clone(),
        repo,
        Arc::new(RecordingExecutor {
            calls: calls.clone(),
        }),
        1,
    ));
    (app, saved, calls)
}
fn start(w: &Workflow, key: &str) -> StartRun {
    StartRun {
        workflow_id: w.id.clone(),
        revision: w.revision,
        idempotency_key: key.into(),
        confirm_writes: false,
    }
}

#[tokio::test]
async fn application_executes_once_and_persists_only_observed_events() {
    let (app, workflow, calls) = fixture();
    let first = app.start_run(start(&workflow, "retry-safe")).await.unwrap();
    let second = app.start_run(start(&workflow, "retry-safe")).await.unwrap();
    assert_eq!(first.id, second.id);
    let completed = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            let run = app.runs.get(&first.id).unwrap().unwrap();
            if run.finished_at.is_some() {
                break run;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(completed.status, "succeeded");
    assert_eq!(completed.events.len(), 1);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        completed.events[0].event.message,
        "controlled test executor, no external Spark"
    );
}

struct GatedExecutor {
    gate: Arc<tokio::sync::Notify>,
}
impl RunExecutor for GatedExecutor {
    fn execute<'a>(
        &'a self,
        _plan: ExecutionPlan,
        _connections: Vec<Connection>,
        _events: tokio::sync::mpsc::UnboundedSender<ExecutionEvent>,
        cancel: Arc<AtomicBool>,
    ) -> ExecutionFuture<'a> {
        Box::pin(async move {
            self.gate.notified().await;
            if cancel.load(Ordering::SeqCst) {
                Err("cancelled".into())
            } else {
                Ok(ExecutionOutcome::default())
            }
        })
    }
}

#[tokio::test]
async fn cancellation_is_a_request_until_executor_confirms_it() {
    let (base, workflow, _) = fixture();
    let gate = Arc::new(tokio::sync::Notify::new());
    let app = Arc::new(Application::new(
        base.workflows.clone(),
        base.connections.clone(),
        base.runs.clone(),
        Arc::new(GatedExecutor { gate: gate.clone() }),
        1,
    ));
    let run = app
        .start_run(start(&workflow, "cancel-test"))
        .await
        .unwrap();
    assert_eq!(app.cancel_run(&run.id).unwrap().status, "cancel_requested");
    gate.notify_one();
    let done = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            let current = app.runs.get(&run.id).unwrap().unwrap();
            if current.finished_at.is_some() {
                break current;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(done.status, "cancelled");
}
