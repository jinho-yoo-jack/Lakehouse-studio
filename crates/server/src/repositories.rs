use crate::{
    models::RunRecord,
    ports::{
        ConnectionRepository, ExecutionRepository, RepositoryResult, RunUpdate, WorkflowRepository,
    },
    store::Store,
};
use lakehouse_core::{Connection, Workflow};
use std::sync::Mutex;

pub struct SqliteRepositories {
    store: Mutex<Store>,
}
impl SqliteRepositories {
    pub fn new(store: Store) -> Self {
        Self {
            store: Mutex::new(store),
        }
    }
    fn with_store<T>(
        &self,
        f: impl FnOnce(&mut Store) -> RepositoryResult<T>,
    ) -> RepositoryResult<T> {
        let mut store = self
            .store
            .lock()
            .map_err(|_| "repository_unavailable".to_string())?;
        f(&mut store)
    }
}
impl WorkflowRepository for SqliteRepositories {
    fn list(&self) -> RepositoryResult<Vec<Workflow>> {
        self.with_store(|s| s.list_workflows())
    }
    fn get(&self, id: &str) -> RepositoryResult<Option<Workflow>> {
        self.with_store(|s| s.get_workflow(id))
    }
    fn create(&self, w: &Workflow) -> RepositoryResult<Workflow> {
        self.with_store(|s| s.create_workflow(w))
    }
    fn update(&self, w: &Workflow) -> RepositoryResult<Workflow> {
        self.with_store(|s| s.update_workflow(w))
    }
    fn delete(&self, id: &str) -> RepositoryResult<bool> {
        self.with_store(|s| s.delete_workflow(id))
    }
}

impl ConnectionRepository for SqliteRepositories {
    fn list(&self) -> RepositoryResult<Vec<Connection>> {
        self.with_store(|s| s.list_connections())
    }
    fn get(&self, id: &str) -> RepositoryResult<Option<Connection>> {
        self.with_store(|s| s.get_connection(id))
    }
    fn create(&self, connection: &Connection) -> RepositoryResult<Connection> {
        self.with_store(|s| s.create_connection(connection))
    }
    fn update(&self, connection: &Connection) -> RepositoryResult<Connection> {
        self.with_store(|s| s.update_connection(connection))
    }
    fn delete(&self, id: &str) -> RepositoryResult<bool> {
        self.with_store(|s| s.delete_connection(id))
    }
}

impl ExecutionRepository for SqliteRepositories {
    fn list(&self, workflow_id: Option<&str>) -> RepositoryResult<Vec<RunRecord>> {
        self.with_store(|s| s.list_runs(workflow_id))
    }
    fn get(&self, id: &str) -> RepositoryResult<Option<RunRecord>> {
        self.with_store(|s| s.get_run(id))
    }
    fn by_key(&self, key: &str) -> RepositoryResult<Option<RunRecord>> {
        self.with_store(|s| s.get_run_by_key(key))
    }
    fn reserve(&self, workflow: &Workflow, key: &str) -> RepositoryResult<(RunRecord, bool)> {
        self.with_store(|s| s.create_run(workflow, key))
    }
    fn apply(&self, id: &str, update: RunUpdate) -> RepositoryResult<RunRecord> {
        self.with_store(|s| s.apply_run(id, update))
    }
    fn interrupt_unfinished(&self) -> RepositoryResult<usize> {
        self.with_store(|s| s.interrupt_unfinished())
    }
}
