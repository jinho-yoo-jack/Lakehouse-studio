use lakehouse_core::{ExecutionEvent, ExecutionOutcome};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunRecord {
    pub id: String,
    pub workflow_id: String,
    pub workflow_name: String,
    pub revision: u64,
    pub status: String,
    pub created_at: String,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub events: Vec<RunEvent>,
    pub result: Option<ExecutionOutcome>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunEvent {
    pub at: String,
    #[serde(flatten)]
    pub event: ExecutionEvent,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StartRun {
    pub workflow_id: String,
    pub revision: u64,
    pub idempotency_key: String,
    #[serde(default)]
    pub confirm_writes: bool,
}
