use crate::transport::SingleShotClient as SparkConnectClient;
use lakehouse_core::PreviewData;
use spark_connect_core::runtime::block_on;
use spark_connect_proto as proto;
use std::collections::BTreeMap;
use std::{future::Future, io::Cursor, time::Duration};

pub(crate) struct SparkAdapter {
    endpoint: String,
    settings: BTreeMap<String, String>,
    client: Option<SparkConnectClient>,
}

fn bounded<T>(
    timeout: Duration,
    future: impl Future<Output = Result<T, String>>,
) -> Result<T, String> {
    // Must run on spawn_blocking, never on an async worker. Timeout means an
    // UNKNOWN write outcome, not cancellation/rollback, and never triggers retry.
    block_on(async {
        tokio::time::timeout(timeout, future).await
            .map_err(|_| "Spark RPC timed out; a submitted write may have committed; do not retry automatically".to_string())?
    })
}

impl SparkAdapter {
    pub(crate) fn new(endpoint: String, settings: BTreeMap<String, String>) -> Self {
        Self {
            endpoint,
            settings,
            client: None,
        }
    }

    fn ensure_session(&mut self) -> Result<&SparkConnectClient, String> {
        if self.client.is_none() {
            let client = make_client(&self.endpoint)?;
            // Generated 4.2 RPC client: no retry or ambient authentication layer.
            self.client = Some(client);
            let client = self.client.as_ref().ok_or("Spark client unavailable")?;
            bounded(Duration::from_secs(10), async {
                // connect() is lazy: force an RPC before reporting an engine stage.
                client
                    .get_configs(&["spark.sql.shuffle.partitions"])
                    .await
                    .map_err(|e| format!("Spark Connect is unreachable or unavailable: {e}"))?;
                for (key, value) in &self.settings {
                    client.set_config(key, value).await.map_err(|e| format!("Spark session configuration failed (install Iceberg JARs/extensions on the server): {e}"))?;
                }
                Ok(())
            })?;
        }
        self.client
            .as_ref()
            .ok_or_else(|| "Spark client unavailable".into())
    }

    fn execute_plan(
        &mut self,
        plan: proto::Plan,
        preview_limit: Option<u32>,
    ) -> Result<PreviewData, String> {
        let client = self.ensure_session()?;
        let request = proto::ExecutePlanRequest {
            session_id: client.session_id().to_string(),
            user_context: Some(proto::UserContext::default()),
            plan: Some(plan),
            ..Default::default()
        };
        bounded(Duration::from_secs(120), async {
            let mut stream = client
                .execute_plan(request)
                .await
                .map_err(|e| format!("Spark execution failed (not retried): {e}"))?;
            let mut preview = PreviewData {
                columns: vec![],
                rows: vec![],
            };
            let mut bytes = 0usize;
            while let Some(response) = stream.message().await.map_err(|e| format!("Spark execution stream failed; write outcome may be unknown (not retried): {e}"))? {
                if let Some(schema) = response.schema {
                    if let Some(proto::data_type::Kind::Struct(schema)) = schema.kind {
                        preview.columns = schema.fields.into_iter().map(|f| f.name).collect();
                    }
                }
                if let Some(proto::execute_plan_response::ResponseType::ArrowBatch(batch)) = response.response_type {
                    bytes = bytes.checked_add(batch.data.len()).ok_or("Spark result size overflow")?;
                    if bytes > 16 * 1024 * 1024 { return Err("Spark preview/command response exceeds 16 MiB; select fewer/smaller columns".into()); }
                    if let Some(limit) = preview_limit { decode_batch(&batch.data, &mut preview, limit)?; }
                    // Writes are drained to completion, never collected as data.
                }
            }
            Ok(preview)
        })
    }

    pub(crate) fn create_view(
        &mut self,
        view: &str,
        relation: proto::Relation,
    ) -> Result<(), String> {
        crate::validation::identifier(view)?;
        self.command(proto::Command {
            command_type: Some(proto::command::CommandType::CreateDataframeView(
                proto::CreateDataFrameViewCommand {
                    input: Some(relation),
                    name: view.into(),
                    is_global: false,
                    replace: false,
                },
            )),
        })
    }

    pub(crate) fn command(&mut self, command: proto::Command) -> Result<(), String> {
        self.execute_plan(
            proto::Plan {
                op_type: Some(proto::plan::OpType::Command(command)),
            },
            None,
        )
        .map(|_| ())
    }

    pub(crate) fn preview(&mut self, view: &str, limit: u32) -> Result<PreviewData, String> {
        crate::validation::identifier(view)?;
        if !(1..=100).contains(&limit) {
            return Err("preview limit must be 1..100".into());
        }
        let relation = spark_connect::plan::limit(
            spark_connect::plan::sql(format!("SELECT * FROM `{view}`")),
            limit as i32,
        )
        .to_proto();
        self.execute_plan(
            proto::Plan {
                op_type: Some(proto::plan::OpType::Root(relation)),
            },
            Some(limit),
        )
    }

    pub(crate) fn close(&mut self) -> Result<(), String> {
        if let Some(client) = self.client.take() {
            bounded(Duration::from_secs(5), async {
                client
                    .release_session()
                    .await
                    .map_err(|e| format!("Spark session release: {e}"))
            })?;
        }
        Ok(())
    }
}

fn make_client(endpoint: &str) -> Result<SparkConnectClient, String> {
    bounded(Duration::from_secs(10), async {
        SparkConnectClient::new(endpoint).map_err(|e| format!("Spark connection failed: {e}"))
    })
}

impl Drop for SparkAdapter {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

fn decode_batch(data: &[u8], preview: &mut PreviewData, limit: u32) -> Result<(), String> {
    if data.is_empty() {
        return Ok(());
    }
    let reader = arrow::ipc::reader::StreamReader::try_new(Cursor::new(data), None)
        .map_err(|e| format!("Spark Arrow response: {e}"))?;
    let columns = reader
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect::<Vec<_>>();
    if columns.len() > 1000 {
        return Err("preview exceeds 1000 columns".into());
    }
    if columns
        .iter()
        .collect::<std::collections::HashSet<_>>()
        .len()
        != columns.len()
    {
        return Err("preview columns must have unique aliases".into());
    }
    if !preview.columns.is_empty() && preview.columns != columns {
        return Err("Spark preview schema changed during collection".into());
    }
    preview.columns = columns;
    for batch in reader {
        let batch = batch.map_err(|e| format!("Spark Arrow response: {e}"))?;
        if preview.rows.len() + batch.num_rows() > limit.min(100) as usize {
            return Err("Spark returned more rows than the preview limit".into());
        }
        let mut writer = arrow::json::WriterBuilder::new()
            .with_explicit_nulls(true)
            .build::<_, arrow::json::writer::JsonArray>(Vec::new());
        writer
            .write(&batch)
            .map_err(|e| format!("Spark preview JSON conversion: {e}"))?;
        writer
            .finish()
            .map_err(|e| format!("Spark preview JSON conversion: {e}"))?;
        let objects: Vec<serde_json::Value> = serde_json::from_slice(&writer.into_inner())
            .map_err(|_| "Spark preview JSON conversion failed")?;
        for row in objects {
            preview.rows.push(
                preview
                    .columns
                    .iter()
                    .map(|c| row.get(c).cloned().unwrap_or(serde_json::Value::Null))
                    .collect(),
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ambient_credentials_are_ignored_in_an_isolated_child() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "spark::tests::synthetic_ambient_child",
                "--nocapture",
            ])
            .env_clear()
            .env("LH_RUNNER_SYNTHETIC_AMBIENT_PROBE", "yes")
            .env(
                "SPARK_CONNECT_AUTHENTICATE_TOKEN",
                "synthetic-ambient-never-send",
            )
            .env("SPARK_CONNECT_USER_AGENT", "synthetic-ambient-never-send")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stdout)
        );
    }

    #[test]
    fn synthetic_ambient_child() {
        if std::env::var("LH_RUNNER_SYNTHETIC_AMBIENT_PROBE").as_deref() != Ok("yes") {
            return;
        }
        // Lazy channel only: no DNS or network request to this reserved name.
        assert!(
            make_client("sc://spark.fixture.invalid:15002").is_ok(),
            "ambient auth was consulted for an unauthenticated connection"
        );
    }
}
