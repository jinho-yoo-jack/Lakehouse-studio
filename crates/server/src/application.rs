use crate::ports::{ConnectionRepository, ExecutionRepository, RunExecutor, WorkflowRepository};
use crate::{
    application_error::ApplicationError,
    models::{RunEvent, RunRecord, StartRun},
    ports::RunUpdate,
};

use std::{
    collections::HashMap,
    sync::{atomic::AtomicBool, Arc, Mutex},
};
use tokio::sync::Semaphore;

pub struct Application {
    pub definitions: Arc<lakehouse_core::DefinitionRegistry>,
    pub workflows: Arc<dyn WorkflowRepository>,
    pub connections: Arc<dyn ConnectionRepository>,
    pub runs: Arc<dyn ExecutionRepository>,
    pub executor: Arc<dyn RunExecutor>,
    pub(crate) slots: Arc<Semaphore>,
    pub(crate) active: Arc<Mutex<HashMap<String, Arc<AtomicBool>>>>,
}
impl Application {
    pub fn new(
        workflows: Arc<dyn WorkflowRepository>,
        connections: Arc<dyn ConnectionRepository>,
        runs: Arc<dyn ExecutionRepository>,
        executor: Arc<dyn RunExecutor>,
        max_parallel: usize,
    ) -> Self {
        Self {
            definitions: Arc::new(lakehouse_core::default_registry()),
            workflows,
            connections,
            runs,
            executor,
            slots: Arc::new(Semaphore::new(max_parallel.max(1))),
            active: Arc::new(Mutex::new(HashMap::new())),
        }
    }
    pub fn with_definitions(mut self, definitions: lakehouse_core::DefinitionRegistry) -> Self {
        self.definitions = Arc::new(definitions);
        self
    }
    pub fn cancel_run(&self, id: &str) -> Result<RunRecord, ApplicationError> {
        let record = self.runs.get(id)?.ok_or_else(ApplicationError::missing)?;
        if matches!(
            record.status.as_str(),
            "succeeded" | "failed" | "cancelled" | "interrupted"
        ) {
            return Ok(record);
        }
        let active = self
            .active
            .lock()
            .map_err(|_| ApplicationError::internal())?;
        let flag = active.get(id).ok_or_else(ApplicationError::conflict)?;
        let record = self.runs.apply(id, RunUpdate::CancelRequested)?;
        flag.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(record)
    }
    pub async fn start_run(
        self: &Arc<Self>,
        request: StartRun,
    ) -> Result<RunRecord, ApplicationError> {
        if request.idempotency_key.is_empty()
            || request.idempotency_key.len() > 128
            || !request
                .idempotency_key
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        {
            return Err(ApplicationError::bad("실행 요청 키가 올바르지 않습니다."));
        }
        let mut active = self
            .active
            .lock()
            .map_err(|_| ApplicationError::internal())?;
        if let Some(existing) = self.runs.by_key(&request.idempotency_key)? {
            if existing.workflow_id != request.workflow_id || existing.revision != request.revision
            {
                return Err(ApplicationError::conflict());
            }
            return Ok(existing);
        }
        let workflow = self
            .workflows
            .get(&request.workflow_id)?
            .ok_or_else(ApplicationError::missing)?;
        if workflow.revision != request.revision {
            return Err(ApplicationError::conflict());
        }
        let connections = self.connections.list()?;
        let plan =
            lakehouse_core::compile_with_registry(&workflow, &connections, &self.definitions)
                .map_err(|issues| ApplicationError {
                    code: "validation_failed",
                    message: "실행 전에 파이프라인 설정을 확인하세요.".into(),
                    details: Some(serde_json::json!(issues)),
                })?;
        if plan.requires_write && !request.confirm_writes {
            return Err(ApplicationError {
                code: "write_confirmation_required",
                message: "실제 대상 테이블을 변경합니다. 쓰기 실행을 확인하세요.".into(),
                details: None,
            });
        }
        let permit = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| ApplicationError {
                code: "capacity_exceeded",
                message: "동시 실행 제한입니다. 실행이 끝난 뒤 다시 시도하세요.".into(),
                details: None,
            })?;
        let (record, created) = self.runs.reserve(&workflow, &request.idempotency_key)?;
        if !created {
            return Ok(record);
        }
        let cancelled = Arc::new(AtomicBool::new(false));
        active.insert(record.id.clone(), cancelled.clone());
        drop(active);
        let app = self.clone();
        let run_id = record.id.clone();
        tokio::spawn(async move {
            let _permit = permit;
            if app.runs.apply(&run_id, RunUpdate::Started).is_err() {
                tracing::error!(run_id = %run_id, "could not record run start; external execution was not attempted");
                if let Ok(mut active) = app.active.lock() {
                    active.remove(&run_id);
                }
                return;
            }
            let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
            let run_repository = app.runs.clone();
            let event_run_id = run_id.clone();
            let event_writer = tokio::spawn(async move {
                while let Some(event) = receiver.recv().await {
                    run_repository.apply(
                        &event_run_id,
                        RunUpdate::Event(RunEvent {
                            at: chrono::Utc::now().to_rfc3339(),
                            event,
                        }),
                    )?;
                }
                Ok::<(), String>(())
            });
            let executor = app.executor.clone();
            let outcome = tokio::spawn(async move {
                executor.execute(plan, connections, sender, cancelled).await
            })
            .await;
            let recorded = event_writer.await;
            let outcome = match (outcome, recorded) {
                (_, Ok(Err(_)) | Err(_)) => {
                    Err("실행 기록을 보존하지 못했습니다. 원격 커밋 상태를 확인하세요.".to_string())
                }
                (Ok(result), Ok(Ok(()))) => result,
                (Err(_), Ok(Ok(()))) => Err(
                    "실행 작업이 비정상 종료되었습니다. 원격 커밋 상태를 확인하세요.".to_string(),
                ),
            };
            let update = match outcome {
                Ok(result) => RunUpdate::Finished {
                    status: "succeeded".into(),
                    result: Some(result),
                    error: None,
                },
                Err(error) if error == "cancelled" => RunUpdate::Finished {
                    status: "cancelled".into(),
                    result: None,
                    error: Some("실행기가 취소를 확인했습니다.".into()),
                },
                Err(error) => RunUpdate::Finished {
                    status: "failed".into(),
                    result: None,
                    error: Some(error),
                },
            };
            if app.runs.apply(&run_id, update).is_err() {
                tracing::error!(run_id = %run_id, "could not persist final execution state");
            }
            if let Ok(mut active) = app.active.lock() {
                active.remove(&run_id);
            }
        });
        Ok(record)
    }
}
