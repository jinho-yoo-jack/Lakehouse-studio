use crate::secrets::Secrets;
use lakehouse_core::{ExecutionEvent, ExecutionOutcome, ExecutionPlan, Operation, PreviewData};
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::mpsc::UnboundedSender;

#[derive(Default)]
pub struct StepOutput {
    pub preview: Option<PreviewData>,
    pub count: Option<u64>,
}

pub trait Executor {
    fn execute(&mut self, operation: &Operation) -> Result<StepOutput, String>;
    fn close(&mut self) -> Result<(), String>;
}

pub(crate) fn run_steps(
    plan: &ExecutionPlan,
    connector: &mut impl Executor,
    events: &UnboundedSender<ExecutionEvent>,
    cancel: &AtomicBool,
    secrets: &Secrets,
) -> Result<ExecutionOutcome, String> {
    let send = |node: &str,
                status: &str,
                message: &str,
                rows: Option<u64>,
                mut output: Option<serde_json::Value>| {
        if let Some(v) = &mut output {
            secrets.redact_json(v);
        }
        let _ = events.send(ExecutionEvent {
            node_id: secrets.redact(node),
            status: status.into(),
            message: secrets.redact(message),
            rows,
            output,
        });
    };
    let result = (|| {
        let mut outcome = ExecutionOutcome::default();
        for (index, step) in plan.steps.iter().enumerate() {
            if cancel.load(Ordering::Acquire) {
                for pending in &plan.steps[index..] {
                    send(&pending.node_id, "skipped", "Cancellation observed before this stage; earlier writes are not rolled back", None, None);
                }
                return Err("cancelled".into());
            }
            send(&step.node_id, "running", "Stage started", None, None);
            let output = match connector.execute(&step.operation) {
                Ok(output) => output,
                Err(error) => {
                    let cancelled = error == "cancelled";
                    send(
                        &step.node_id,
                        if cancelled { "skipped" } else { "failed" },
                        &error,
                        None,
                        None,
                    );
                    return Err(secrets.redact(&error));
                }
            };
            let mut rows = None;
            let mut event_output = None;
            let message = match &step.operation {
                Operation::Trigger => "Manual trigger observed",
                Operation::Preview { limit, .. } => {
                    let mut preview = output.preview.ok_or("preview adapter returned no result")?;
                    if preview.rows.len() > (*limit as usize).min(100) {
                        return Err("preview adapter exceeded its row bound".into());
                    }
                    for c in &mut preview.columns {
                        *c = secrets.redact(c);
                    }
                    for row in &mut preview.rows {
                        for v in row {
                            secrets.redact_json(v);
                        }
                    }
                    rows = Some(preview.rows.len() as u64);
                    event_output = serde_json::to_value(&preview).ok();
                    outcome.preview = Some(preview);
                    "Bounded Spark preview collected"
                }
                Operation::TrinoCheck { min_rows, .. } => {
                    let count = output.count.ok_or("Trino adapter returned no count")?;
                    let passed = count >= *min_rows;
                    rows = Some(count);
                    outcome.checks.push(lakehouse_core::CheckResult {
                        node_id: secrets.redact(&step.node_id),
                        row_count: count,
                        passed,
                    });
                    if !passed {
                        let error = format!(
                            "Trino row-count check failed: {count} rows, minimum {min_rows}"
                        );
                        send(&step.node_id, "failed", &error, rows, None);
                        return Err(secrets.redact(&error));
                    }
                    "Trino row-count check passed"
                }
                Operation::Sink { .. } => {
                    "Sink write completed; it is not automatically retried or rolled back"
                }
                Operation::Source { .. } | Operation::SqlView { .. } => {
                    "View registered in Spark; lazy definition, not a full source row scan"
                }
            };
            send(&step.node_id, "succeeded", message, rows, event_output);
        }
        // A cancellation request after the final completed stage is too late.
        Ok(outcome)
    })();
    let cleanup = connector.close().map_err(|e| {
        secrets.redact(&format!(
            "Session cleanup failed; completed writes are not rolled back: {e}"
        ))
    });
    match result {
        Err(e) => Err(e),
        Ok(outcome) => cleanup.map(|_| outcome),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::tests::plan;
    use lakehouse_core::PlanStep;
    use std::sync::atomic::Ordering;

    struct Synthetic<'a> {
        calls: usize,
        closed: bool,
        flag: &'a AtomicBool,
        fail: bool,
    }
    impl Executor for Synthetic<'_> {
        fn execute(&mut self, _: &Operation) -> Result<StepOutput, String> {
            self.calls += 1;
            self.flag.store(true, Ordering::Release);
            if self.fail {
                Err("upstream unavailable".into())
            } else {
                Ok(StepOutput::default())
            }
        }
        fn close(&mut self) -> Result<(), String> {
            self.closed = true;
            Ok(())
        }
    }
    fn steps(n: usize) -> ExecutionPlan {
        let mut p = plan();
        p.steps = (0..n)
            .map(|i| PlanStep {
                node_id: i.to_string(),
                label: "fixture".into(),
                operation: Operation::Sink {
                    strategy: "synthetic_sink".into(),
                    source_view: "source".into(),
                    config: serde_json::Value::Null,
                },
            })
            .collect();
        p
    }
    #[test]
    fn cancellation_is_observed_between_stages_not_after_last_commit() {
        for (n, expected) in [
            (2, Err("cancelled".into())),
            (1, Ok(ExecutionOutcome::default())),
        ] {
            let flag = AtomicBool::new(false);
            let mut backend = Synthetic {
                calls: 0,
                closed: false,
                flag: &flag,
                fail: false,
            };
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let result = run_steps(&steps(n), &mut backend, &tx, &flag, &Secrets::default());
            assert_eq!(result, expected);
            assert_eq!(backend.calls, 1);
            assert!(backend.closed);
            let events = std::iter::from_fn(|| rx.try_recv().ok()).collect::<Vec<_>>();
            assert_eq!(events[0].status, "running");
            assert_eq!(events[1].status, "succeeded");
            if n == 2 {
                assert_eq!(events[2].status, "skipped");
            }
        }
    }
    #[test]
    fn upstream_failure_after_cancel_request_is_failed_and_never_retried() {
        let flag = AtomicBool::new(false);
        let mut backend = Synthetic {
            calls: 0,
            closed: false,
            flag: &flag,
            fail: true,
        };
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        assert_eq!(
            run_steps(&steps(2), &mut backend, &tx, &flag, &Secrets::default()).unwrap_err(),
            "upstream unavailable"
        );
        assert_eq!(backend.calls, 1);
        assert!(backend.closed);
        assert_eq!(rx.try_recv().unwrap().status, "running");
        assert_eq!(rx.try_recv().unwrap().status, "failed");
    }

    #[test]
    fn preview_output_is_redacted_in_events_and_outcome() {
        struct SyntheticPreview;
        impl Executor for SyntheticPreview {
            fn execute(&mut self, _: &Operation) -> Result<StepOutput, String> {
                Ok(StepOutput {
                    preview: Some(PreviewData {
                        columns: vec!["fixture-secret".into()],
                        rows: vec![vec![serde_json::json!({"nested":"fixture-secret"})]],
                    }),
                    count: None,
                })
            }
            fn close(&mut self) -> Result<(), String> {
                Ok(())
            }
        }
        let mut c = crate::config::tests::conn(
            "db",
            "postgres",
            "jdbc:postgresql://localhost/fixture",
            &[],
        );
        c.secret_refs
            .insert("password".into(), "LH_SECRET_TEST_PREVIEW".into());
        let secrets = Secrets::resolve(&[c], |_| Some("fixture-secret".into())).unwrap();
        let mut p = steps(1);
        p.steps[0].operation = Operation::Preview {
            source_view: "source".into(),
            limit: 10,
        };
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let result = run_steps(
            &p,
            &mut SyntheticPreview,
            &tx,
            &AtomicBool::new(false),
            &secrets,
        )
        .unwrap();
        assert!(!serde_json::to_string(&result)
            .unwrap()
            .contains("fixture-secret"));
        for event in std::iter::from_fn(|| rx.try_recv().ok()) {
            assert!(!serde_json::to_string(&event)
                .unwrap()
                .contains("fixture-secret"));
        }
    }
}
