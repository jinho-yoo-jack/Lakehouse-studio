use crate::models::{RunEvent, RunRecord};
use lakehouse_core::{Connection, ExecutionEvent, ExecutionOutcome, ExecutionPlan, Workflow};
use std::{
    future::Future,
    pin::Pin,
    sync::{atomic::AtomicBool, Arc},
};

pub type RepositoryResult<T> = Result<T, String>;

/// Consumer-owned persistence contract: no SQL/SQLite types cross this port.
pub trait WorkflowRepository: Send + Sync {
    fn list(&self) -> RepositoryResult<Vec<Workflow>>;
    fn get(&self, id: &str) -> RepositoryResult<Option<Workflow>>;
    fn create(&self, workflow: &Workflow) -> RepositoryResult<Workflow>;
    fn update(&self, workflow: &Workflow) -> RepositoryResult<Workflow>;
    fn delete(&self, id: &str) -> RepositoryResult<bool>;
}

pub trait ConnectionRepository: Send + Sync {
    fn list(&self) -> RepositoryResult<Vec<Connection>>;
    fn get(&self, id: &str) -> RepositoryResult<Option<Connection>>;
    fn create(&self, connection: &Connection) -> RepositoryResult<Connection>;
    fn update(&self, connection: &Connection) -> RepositoryResult<Connection>;
    fn delete(&self, id: &str) -> RepositoryResult<bool>;
}

#[derive(Debug, Clone)]
pub enum RunUpdate {
    Started,
    Event(RunEvent),
    CancelRequested,
    Finished {
        status: String,
        result: Option<ExecutionOutcome>,
        error: Option<String>,
    },
}

pub trait ExecutionRepository: Send + Sync {
    fn list(&self, workflow_id: Option<&str>) -> RepositoryResult<Vec<RunRecord>>;
    fn get(&self, id: &str) -> RepositoryResult<Option<RunRecord>>;
    fn by_key(&self, key: &str) -> RepositoryResult<Option<RunRecord>>;
    fn reserve(&self, workflow: &Workflow, key: &str) -> RepositoryResult<(RunRecord, bool)>;
    fn apply(&self, id: &str, update: RunUpdate) -> RepositoryResult<RunRecord>;
    fn interrupt_unfinished(&self) -> RepositoryResult<usize>;
}

pub type ExecutionFuture<'a> =
    Pin<Box<dyn Future<Output = Result<ExecutionOutcome, String>> + Send + 'a>>;

/// External execution port; production adapter and controlled tests share it.
pub trait RunExecutor: Send + Sync {
    fn execute<'a>(
        &'a self,
        plan: ExecutionPlan,
        connections: Vec<Connection>,
        events: tokio::sync::mpsc::UnboundedSender<ExecutionEvent>,
        cancel: Arc<AtomicBool>,
    ) -> ExecutionFuture<'a>;
}
