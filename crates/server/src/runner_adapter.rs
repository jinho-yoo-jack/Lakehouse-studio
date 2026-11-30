use crate::ports::{ExecutionFuture, RunExecutor};
use lakehouse_core::{Connection, ExecutionEvent, ExecutionPlan};
use std::sync::{atomic::AtomicBool, Arc};
use tokio::sync::mpsc::UnboundedSender;

/// Application port adapter; connector implementations are injected at startup.
pub struct SparkRunExecutor {
    registry: lakehouse_runner::StrategyRegistry,
}
impl SparkRunExecutor {
    pub fn new(registry: lakehouse_runner::StrategyRegistry) -> Self {
        Self { registry }
    }
}
impl RunExecutor for SparkRunExecutor {
    fn execute<'a>(
        &'a self,
        plan: ExecutionPlan,
        connections: Vec<Connection>,
        events: UnboundedSender<ExecutionEvent>,
        cancel: Arc<AtomicBool>,
    ) -> ExecutionFuture<'a> {
        let registry = self.registry.clone();
        Box::pin(async move {
            lakehouse_runner::execute_with_registry(plan, connections, events, cancel, registry)
                .await
        })
    }
}
