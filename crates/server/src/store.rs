use crate::models::RunRecord;
use crate::ports::RunUpdate;
use lakehouse_core::{Connection as ConnectionDefinition, Workflow};
use rusqlite::{params, Connection, OptionalExtension};
use std::path::Path;

pub struct Store {
    connection: Connection,
}

impl Store {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, String> {
        let connection = Connection::open(path).map_err(|e| e.to_string())?;
        connection.execute_batch("PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON; CREATE TABLE IF NOT EXISTS workflows (id TEXT PRIMARY KEY, payload TEXT NOT NULL); CREATE TABLE IF NOT EXISTS runs(id TEXT PRIMARY KEY, workflow_id TEXT NOT NULL, idempotency_key TEXT NOT NULL UNIQUE, created_at TEXT NOT NULL, workflow_payload TEXT NOT NULL, payload TEXT NOT NULL);").map_err(|e| e.to_string())?;
        connection.execute_batch("CREATE TABLE IF NOT EXISTS connections(id TEXT PRIMARY KEY, payload TEXT NOT NULL);").map_err(|e| e.to_string())?;
        connection.execute_batch("CREATE TABLE IF NOT EXISTS app_metadata(key TEXT PRIMARY KEY, value TEXT NOT NULL);").map_err(|e| e.to_string())?;
        connection
            .busy_timeout(std::time::Duration::from_secs(5))
            .map_err(|e| e.to_string())?;
        Ok(Self { connection })
    }
    pub fn has_seed_marker(&self) -> Result<bool, String> {
        self.connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM app_metadata WHERE key='seed-v1')",
                [],
                |row| row.get(0),
            )
            .map_err(|e| e.to_string())
    }
    pub fn mark_seeded(&mut self) -> Result<(), String> {
        self.connection
            .execute(
                "INSERT OR IGNORE INTO app_metadata(key,value) VALUES('seed-v1','true')",
                [],
            )
            .map_err(|e| e.to_string())?;
        Ok(())
    }
    pub fn create_workflow(&mut self, workflow: &Workflow) -> Result<Workflow, String> {
        if self.get_workflow(&workflow.id)?.is_some() {
            return Err("conflict".into());
        }
        let mut saved = workflow.clone();
        saved.revision = 1;
        self.connection
            .execute(
                "INSERT INTO workflows(id,payload) VALUES (?1,?2)",
                params![
                    saved.id,
                    serde_json::to_string(&saved).map_err(|e| e.to_string())?
                ],
            )
            .map_err(|e| e.to_string())?;
        Ok(saved)
    }
    pub fn get_workflow(&self, id: &str) -> Result<Option<Workflow>, String> {
        let json: Option<String> = self
            .connection
            .query_row("SELECT payload FROM workflows WHERE id=?1", [id], |row| {
                row.get(0)
            })
            .optional()
            .map_err(|e| e.to_string())?;
        json.map(|v| serde_json::from_str(&v).map_err(|e| e.to_string()))
            .transpose()
    }
    pub fn update_workflow(&mut self, workflow: &Workflow) -> Result<Workflow, String> {
        let current = self.get_workflow(&workflow.id)?.ok_or("not_found")?;
        if current.revision != workflow.revision {
            return Err("conflict".into());
        }
        let mut updated = workflow.clone();
        updated.revision = current.revision.checked_add(1).ok_or("revision_overflow")?;
        self.connection
            .execute(
                "UPDATE workflows SET payload=?2 WHERE id=?1",
                params![
                    updated.id,
                    serde_json::to_string(&updated).map_err(|e| e.to_string())?
                ],
            )
            .map_err(|e| e.to_string())?;
        Ok(updated)
    }
    pub fn create_run(
        &mut self,
        workflow: &Workflow,
        key: &str,
    ) -> Result<(RunRecord, bool), String> {
        if let Some(existing) = self.get_run_by_key(key)? {
            if existing.workflow_id != workflow.id || existing.revision != workflow.revision {
                return Err("conflict".into());
            }
            return Ok((existing, false));
        }
        let run = RunRecord {
            id: uuid::Uuid::new_v4().to_string(),
            workflow_id: workflow.id.clone(),
            workflow_name: workflow.name.clone(),
            revision: workflow.revision,
            status: "queued".into(),
            created_at: chrono::Utc::now().to_rfc3339(),
            started_at: None,
            finished_at: None,
            events: vec![],
            result: None,
            error: None,
        };
        self.connection.execute("INSERT INTO runs(id,workflow_id,idempotency_key,created_at,workflow_payload,payload) VALUES(?1,?2,?3,?4,?5,?6)", params![run.id, run.workflow_id, key, run.created_at, serde_json::to_string(workflow).map_err(|e| e.to_string())?, serde_json::to_string(&run).map_err(|e| e.to_string())?]).map_err(|e| e.to_string())?;
        Ok((run, true))
    }
    pub fn get_run_by_key(&self, key: &str) -> Result<Option<RunRecord>, String> {
        let json: Option<String> = self
            .connection
            .query_row(
                "SELECT payload FROM runs WHERE idempotency_key=?1",
                [key],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| e.to_string())?;
        json.map(|v| serde_json::from_str(&v).map_err(|e| e.to_string()))
            .transpose()
    }
    pub fn list_workflows(&self) -> Result<Vec<Workflow>, String> {
        self.list_payloads("SELECT payload FROM workflows ORDER BY id", [])
    }
    pub fn get_run(&self, id: &str) -> Result<Option<RunRecord>, String> {
        let json: Option<String> = self
            .connection
            .query_row("SELECT payload FROM runs WHERE id=?1", [id], |r| r.get(0))
            .optional()
            .map_err(|e| e.to_string())?;
        json.map(|v| serde_json::from_str(&v).map_err(|e| e.to_string()))
            .transpose()
    }
    pub fn delete_workflow(&mut self, id: &str) -> Result<bool, String> {
        self.connection
            .execute("DELETE FROM workflows WHERE id=?1", [id])
            .map(|n| n > 0)
            .map_err(|e| e.to_string())
    }
    pub fn list_connections(&self) -> Result<Vec<ConnectionDefinition>, String> {
        self.list_payloads("SELECT payload FROM connections ORDER BY id", [])
    }
    pub fn get_connection(&self, id: &str) -> Result<Option<ConnectionDefinition>, String> {
        let json: Option<String> = self
            .connection
            .query_row("SELECT payload FROM connections WHERE id=?1", [id], |r| {
                r.get(0)
            })
            .optional()
            .map_err(|e| e.to_string())?;
        json.map(|v| serde_json::from_str(&v).map_err(|e| e.to_string()))
            .transpose()
    }
    pub fn create_connection(
        &mut self,
        item: &ConnectionDefinition,
    ) -> Result<ConnectionDefinition, String> {
        if self.get_connection(&item.id)?.is_some() {
            return Err("conflict".into());
        }
        self.connection
            .execute(
                "INSERT INTO connections(id,payload) VALUES(?1,?2)",
                params![
                    item.id,
                    serde_json::to_string(item).map_err(|e| e.to_string())?
                ],
            )
            .map_err(|e| e.to_string())?;
        Ok(item.clone())
    }
    pub fn update_connection(
        &mut self,
        item: &ConnectionDefinition,
    ) -> Result<ConnectionDefinition, String> {
        let n = self
            .connection
            .execute(
                "UPDATE connections SET payload=?2 WHERE id=?1",
                params![
                    item.id,
                    serde_json::to_string(item).map_err(|e| e.to_string())?
                ],
            )
            .map_err(|e| e.to_string())?;
        if n == 0 {
            return Err("not_found".into());
        }
        Ok(item.clone())
    }
    pub fn delete_connection(&mut self, id: &str) -> Result<bool, String> {
        self.connection
            .execute("DELETE FROM connections WHERE id=?1", [id])
            .map(|n| n > 0)
            .map_err(|e| e.to_string())
    }
    pub fn list_runs(&self, workflow_id: Option<&str>) -> Result<Vec<RunRecord>, String> {
        self.list_payloads("SELECT payload FROM runs WHERE (?1 IS NULL OR workflow_id=?1) ORDER BY created_at DESC LIMIT 200", [workflow_id])
    }
    pub fn interrupt_unfinished(&mut self) -> Result<usize, String> {
        let runs: Vec<RunRecord> = self.list_payloads("SELECT payload FROM runs WHERE json_extract(payload,'$.status') IN ('queued','running','cancel_requested')", [])?;
        let count = runs.len();
        for run in runs {
            self.apply_run(
                &run.id,
                RunUpdate::Finished {
                    status: "interrupted".into(),
                    result: None,
                    error: Some(
                        "서버 재시작으로 중단되었습니다. 원격 커밋 상태를 확인한 뒤 재실행하세요."
                            .into(),
                    ),
                },
            )?;
        }
        Ok(count)
    }
    pub fn apply_run(&mut self, id: &str, update: RunUpdate) -> Result<RunRecord, String> {
        let mut run = self.get_run(id)?.ok_or("not_found")?;
        let terminal = matches!(
            run.status.as_str(),
            "succeeded" | "failed" | "cancelled" | "interrupted"
        );
        match update {
            RunUpdate::CancelRequested => {
                if terminal {
                    return Ok(run);
                }
                run.status = "cancel_requested".into();
            }
            RunUpdate::Started => {
                if terminal || run.started_at.is_some() {
                    return Err("invalid_transition".into());
                }
                run.started_at = Some(chrono::Utc::now().to_rfc3339());
                if run.status != "cancel_requested" {
                    run.status = "running".into();
                }
            }
            RunUpdate::Event(event) => {
                if terminal {
                    return Err("invalid_transition".into());
                }
                if run.events.len() >= 2000 {
                    return Err("event_limit".into());
                }
                run.events.push(event);
            }
            RunUpdate::Finished {
                status,
                result,
                error,
            } => {
                if terminal
                    || !matches!(
                        status.as_str(),
                        "succeeded" | "failed" | "cancelled" | "interrupted"
                    )
                {
                    return Err("invalid_transition".into());
                }
                run.status = status;
                run.result = result;
                run.error = error;
                run.finished_at = Some(chrono::Utc::now().to_rfc3339());
            }
        }
        self.connection
            .execute(
                "UPDATE runs SET payload=?2 WHERE id=?1",
                params![id, serde_json::to_string(&run).map_err(|e| e.to_string())?],
            )
            .map_err(|e| e.to_string())?;
        Ok(run)
    }
    fn list_payloads<T: serde::de::DeserializeOwned>(
        &self,
        sql: &str,
        values: impl rusqlite::Params,
    ) -> Result<Vec<T>, String> {
        let mut stmt = self.connection.prepare(sql).map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map(values, |row| row.get::<_, String>(0))
            .map_err(|e| e.to_string())?;
        rows.map(|row| {
            row.map_err(|e| e.to_string())
                .and_then(|json| serde_json::from_str(&json).map_err(|e| e.to_string()))
        })
        .collect()
    }
}
