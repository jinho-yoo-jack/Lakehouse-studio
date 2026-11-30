//! Synthetic executors test lifecycle contracts only, not external integrations.
use lakehouse_core::{Connection, ExecutionPlan, Operation, PlanStep};
use lakehouse_runner::*;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
};

fn spark() -> Connection {
    Connection {
        id: "spark".into(),
        name: "synthetic contract only".into(),
        kind: "spark".into(),
        endpoint: "sc://127.0.0.1:1".into(),
        config: BTreeMap::new(),
        secret_refs: BTreeMap::new(),
    }
}
fn plan() -> ExecutionPlan {
    ExecutionPlan {
        workflow_id: "synthetic-contract".into(),
        revision: 1,
        spark_connection_id: "spark".into(),
        catalog_connection_id: None,
        requires_write: false,
        steps: vec![PlanStep {
            node_id: "source".into(),
            label: "fixture".into(),
            operation: Operation::Source {
                strategy: "sample_source".into(),
                view: "src".into(),
                config: json!({"start":0,"end":2,"partitions":1}),
            },
        }],
        sql: vec![],
        warnings: vec![],
    }
}
struct SyntheticExecutor(Arc<AtomicUsize>);
impl Executor for SyntheticExecutor {
    fn execute(&mut self, _: &Operation) -> Result<StepOutput, String> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(StepOutput::default())
    }
    fn close(&mut self) -> Result<(), String> {
        Ok(())
    }
}
#[tokio::test(flavor = "current_thread")]
async fn unused_connections_do_not_resolve_unrelated_missing_secrets() {
    let mut unrelated = spark();
    unrelated.id = "unused".into();
    unrelated.secret_refs.insert(
        "spark.password".into(),
        "LH_SECRET_MISSING_UNUSED_RUNNER_FIXTURE_938120".into(),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let (tx, _) = tokio::sync::mpsc::unbounded_channel();
    execute_with_executor(
        plan(),
        vec![spark(), unrelated],
        tx,
        Arc::new(AtomicBool::new(false)),
        default_registry().unwrap(),
        SyntheticExecutor(calls.clone()),
    )
    .await
    .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}
#[tokio::test(flavor = "current_thread")]
async fn precancelled_work_never_runs_executor_or_resolves_secrets() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (tx, _) = tokio::sync::mpsc::unbounded_channel();
    assert_eq!(
        execute_with_executor(
            plan(),
            vec![],
            tx,
            Arc::new(AtomicBool::new(true)),
            default_registry().unwrap(),
            SyntheticExecutor(calls.clone())
        )
        .await
        .unwrap_err(),
        "cancelled"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn referenced_missing_secret_fails_before_any_executor_call() {
    let mut c = spark();
    c.secret_refs.insert(
        "spark.fixture.password".into(),
        "LH_SECRET_MISSING_REFERENCED_RUNNER_FIXTURE_938120".into(),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let (tx, _) = tokio::sync::mpsc::unbounded_channel();
    let error = execute_with_executor(
        plan(),
        vec![c],
        tx,
        Arc::new(AtomicBool::new(false)),
        default_registry().unwrap(),
        SyntheticExecutor(calls.clone()),
    )
    .await
    .unwrap_err();
    assert!(error.contains("missing or empty"));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn dropping_the_future_requests_cancel_but_waits_for_inflight_work() {
    struct BlockingSynthetic {
        started: Option<tokio::sync::oneshot::Sender<()>>,
        release: std::sync::mpsc::Receiver<()>,
        closed: Option<tokio::sync::oneshot::Sender<()>>,
    }
    impl Executor for BlockingSynthetic {
        fn execute(&mut self, _: &Operation) -> Result<StepOutput, String> {
            self.started.take().unwrap().send(()).unwrap();
            self.release
                .recv_timeout(std::time::Duration::from_secs(3))
                .unwrap();
            Ok(StepOutput::default())
        }
        fn close(&mut self) -> Result<(), String> {
            let _ = self.closed.take().unwrap().send(());
            Ok(())
        }
    }
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let mut p = plan();
    p.steps.push(PlanStep {
        node_id: "second".into(),
        label: "fixture".into(),
        operation: Operation::Source {
            strategy: "sample_source".into(),
            view: "src2".into(),
            config: json!({"start":0,"end":2,"partitions":1}),
        },
    });
    let flag = Arc::new(AtomicBool::new(false));
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let handle = tokio::spawn(execute_with_executor(
        p,
        vec![spark()],
        tx,
        flag.clone(),
        default_registry().unwrap(),
        BlockingSynthetic {
            started: Some(started_tx),
            release: release_rx,
            closed: Some(closed_tx),
        },
    ));
    started_rx.await.unwrap();
    handle.abort();
    assert!(handle.await.unwrap_err().is_cancelled());
    assert!(flag.load(Ordering::Acquire));
    release_tx.send(()).unwrap();
    closed_rx.await.unwrap();
    let events = std::iter::from_fn(|| rx.try_recv().ok()).collect::<Vec<_>>();
    assert!(events
        .iter()
        .any(|e| e.node_id == "source" && e.status == "succeeded"));
    assert!(events
        .iter()
        .any(|e| e.node_id == "second" && e.status == "skipped"));
}

struct CustomSource(Arc<AtomicUsize>);
impl SourceStrategy for CustomSource {
    fn validate(&self, _: &Value, _: &StrategyValidation<'_>) -> Result<(), String> {
        Ok(())
    }
    fn read(&self, _: &Value, _: &str, _: &mut dyn SourceContext) -> Result<(), String> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}
struct CustomSink(Arc<AtomicUsize>);
impl SinkStrategy for CustomSink {
    fn validate(&self, _: &Value, _: &StrategyValidation<'_>) -> Result<(), String> {
        Ok(())
    }
    fn write(&self, _: &Value, _: &str, _: &mut dyn SinkContext) -> Result<(), String> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err("synthetic custom sink failed".into())
    }
}
#[tokio::test(flavor = "current_thread")]
async fn additional_source_and_sink_dispatch_without_orchestrator_edits() {
    let source_calls = Arc::new(AtomicUsize::new(0));
    let sink_calls = Arc::new(AtomicUsize::new(0));
    let mut registry = StrategyRegistry::new();
    registry
        .register_source("new_source", Arc::new(CustomSource(source_calls.clone())))
        .unwrap();
    registry
        .register_sink("new_sink", Arc::new(CustomSink(sink_calls.clone())))
        .unwrap();
    assert!(registry
        .register_sink("new_sink", Arc::new(CustomSink(sink_calls.clone())))
        .is_err());
    assert!(registry.sink("unknown").is_err());
    let mut p = plan();
    p.requires_write = true;
    p.steps[0].operation = Operation::Source {
        strategy: "new_source".into(),
        view: "src".into(),
        config: Value::Null,
    };
    p.steps.push(PlanStep {
        node_id: "sink".into(),
        label: "synthetic".into(),
        operation: Operation::Sink {
            strategy: "new_sink".into(),
            source_view: "src".into(),
            config: Value::Null,
        },
    });
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let err = execute_with_registry(
        p,
        vec![spark()],
        tx,
        Arc::new(AtomicBool::new(false)),
        registry,
    )
    .await
    .unwrap_err();
    assert_eq!(err, "synthetic custom sink failed");
    assert_eq!(source_calls.load(Ordering::SeqCst), 1);
    assert_eq!(sink_calls.load(Ordering::SeqCst), 1);
    assert!(std::iter::from_fn(|| rx.try_recv().ok())
        .any(|e| e.node_id == "sink" && e.status == "failed"));
}
