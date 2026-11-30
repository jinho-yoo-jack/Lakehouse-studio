//! Real, server-side Spark Connect execution and bounded Trino verification.
#![forbid(unsafe_code)]

mod adapters;
pub mod builtins;
mod composition;
mod config;
mod engine;
mod secrets;
mod spark;
pub mod strategy;
mod transport;
mod trino;
mod validation;

pub use composition::default_registry;
pub use engine::{Executor, StepOutput};
use lakehouse_core::{Connection, ExecutionEvent, ExecutionOutcome, ExecutionPlan};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
pub use strategy::{
    SinkContext, SinkStrategy, SourceContext, SourceStrategy, StrategyRegistry, StrategyValidation,
};
use tokio::sync::mpsc::UnboundedSender;

/// Execute a core-compiled immutable plan. Callers must confirm writes before
/// submitting it. Never accept arbitrary client-supplied plans or SQL here.
/// Blocking SDK/HTTP work runs off Tokio's async workers. Dropping this future
/// requests cooperative cancellation, NOT rollback or proof of interruption.
pub async fn execute(
    plan: ExecutionPlan,
    connections: Vec<Connection>,
    events: UnboundedSender<ExecutionEvent>,
    cancel: Arc<AtomicBool>,
) -> Result<ExecutionOutcome, String> {
    execute_with_registry(plan, connections, events, cancel, default_registry()?).await
}

/// Execute with application-owned source/sink strategies (registered at startup).
pub async fn execute_with_registry(
    plan: ExecutionPlan,
    connections: Vec<Connection>,
    events: UnboundedSender<ExecutionEvent>,
    cancel: Arc<AtomicBool>,
    registry: StrategyRegistry,
) -> Result<ExecutionOutcome, String> {
    let mut guard = CancelOnDrop(Some(Arc::clone(&cancel)));
    let result = tokio::task::spawn_blocking(move || {
        if cancel.load(Ordering::Acquire) {
            return Err("cancelled".into());
        }
        validation::validate_plan(&plan, &connections, &registry)?;
        let connections = config::used_connections(&plan, &connections, &registry)?;
        let secrets = secrets::Secrets::resolve(&connections, |name| std::env::var(name).ok())?;
        let settings = config::spark_settings(&plan, &connections, &secrets)
            .map_err(|e| secrets.redact(&e))?;
        let endpoint = config::connection(&connections, &plan.spark_connection_id, &["spark"])?
            .endpoint
            .clone();
        let mut executor = adapters::RegistryExecutor {
            spark: spark::SparkAdapter::new(endpoint, settings),
            connections: &connections,
            secrets: &secrets,
            registry: &registry,
            cancel: &cancel,
        };
        engine::run_steps(&plan, &mut executor, &events, &cancel, &secrets)
    })
    .await
    .map_err(|_| {
        "runner worker terminated unexpectedly; write outcome may be unknown".to_string()
    })?;
    guard.0 = None;
    result
}

/// Inject an executor for contract tests or an alternate transport. This does
/// not assert that a synthetic executor contacted Spark or external storage.
pub async fn execute_with_executor<E: Executor + Send + 'static>(
    plan: ExecutionPlan,
    connections: Vec<Connection>,
    events: UnboundedSender<ExecutionEvent>,
    cancel: Arc<AtomicBool>,
    registry: StrategyRegistry,
    mut executor: E,
) -> Result<ExecutionOutcome, String> {
    let mut guard = CancelOnDrop(Some(Arc::clone(&cancel)));
    let result = tokio::task::spawn_blocking(move || {
        if cancel.load(Ordering::Acquire) {
            return Err("cancelled".into());
        }
        validation::validate_plan(&plan, &connections, &registry)?;
        let connections = config::used_connections(&plan, &connections, &registry)?;
        let secrets = secrets::Secrets::resolve(&connections, |name| std::env::var(name).ok())?;
        engine::run_steps(&plan, &mut executor, &events, &cancel, &secrets)
    })
    .await
    .map_err(|_| {
        "runner worker terminated unexpectedly; write outcome may be unknown".to_string()
    })?;
    guard.0 = None;
    result
}

struct CancelOnDrop(Option<Arc<AtomicBool>>);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if let Some(flag) = &self.0 {
            flag.store(true, Ordering::Release);
        }
    }
}
