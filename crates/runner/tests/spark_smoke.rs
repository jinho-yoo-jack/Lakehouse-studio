//! Requires the separately managed, local Spark 4.2 Connect fixture.
//! These are REAL Spark executions, not synthetic transport responses.
use lakehouse_core::*;
use serde_json::json;
use std::{
    collections::BTreeMap,
    sync::{atomic::AtomicBool, Arc},
};

fn plan() -> ExecutionPlan {
    ExecutionPlan {
        workflow_id: "local-spark-smoke".into(),
        revision: 1,
        spark_connection_id: "spark".into(),
        catalog_connection_id: None,
        requires_write: false,
        steps: vec![
            PlanStep {
                node_id: "range".into(),
                label: "Spark-generated sample".into(),
                operation: Operation::Source {
                    strategy: "sample_source".into(),
                    view: "smoke_range".into(),
                    config: json!({"start":0,"end":10,"partitions":2}),
                },
            },
            PlanStep {
                node_id: "filter".into(),
                label: "filter".into(),
                operation: Operation::SqlView {
                    sql: "SELECT * FROM `smoke_range` WHERE `id` >= 5".into(),
                    view: "smoke_filter".into(),
                },
            },
            PlanStep {
                node_id: "aggregate".into(),
                label: "aggregate".into(),
                operation: Operation::SqlView {
                    sql: "SELECT SUM(`id`) AS total, COUNT(*) AS n FROM `smoke_filter`".into(),
                    view: "smoke_aggregate".into(),
                },
            },
            PlanStep {
                node_id: "preview".into(),
                label: "preview".into(),
                operation: Operation::Preview {
                    source_view: "smoke_aggregate".into(),
                    limit: 20,
                },
            },
        ],
        sql: vec![],
        warnings: vec![],
    }
}
fn connection(endpoint: &str) -> Connection {
    Connection {
        id: "spark".into(),
        name: "local fixture".into(),
        kind: "spark".into(),
        endpoint: endpoint.into(),
        config: BTreeMap::new(),
        secret_refs: BTreeMap::new(),
    }
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "requires separately managed Spark Connect on loopback:15002"]
async fn real_spark_range_filter_aggregate_preview() {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let outcome = lakehouse_runner::execute(
        plan(),
        vec![connection("sc://127.0.0.1:15002")],
        tx,
        Arc::new(AtomicBool::new(false)),
    )
    .await
    .unwrap();
    let preview = outcome.preview.unwrap();
    assert_eq!(preview.columns, ["total", "n"]);
    assert_eq!(
        preview.rows,
        vec![vec![json!((5..10).sum::<i64>()), json!(5)]]
    );
    let events = std::iter::from_fn(|| rx.try_recv().ok()).collect::<Vec<_>>();
    assert_eq!(events.iter().filter(|e| e.status == "succeeded").count(), 4);
    assert!(events
        .iter()
        .filter(|e| e.node_id != "preview")
        .all(|e| e.rows.is_none()));
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "requires separately managed Spark Connect on loopback:15002"]
async fn real_spark_compiled_join_has_one_key_column() {
    for join_type in ["inner", "left"] {
        let workflow: Workflow = serde_json::from_value(json!({
            "id": format!("local-spark-{join_type}-join"),
            "name": "Spark-generated join regression",
            "description": "",
            "revision": 1,
            "nodes": [
                {"id":"start","kind":"manual_trigger","label":"start","position":{"x":0,"y":0},"config":{}},
                {"id":"a","kind":"sample_source","label":"left range","position":{"x":200,"y":0},"config":{"start":0,"end":10,"partitions":1}},
                {"id":"b","kind":"sample_source","label":"right range","position":{"x":200,"y":200},"config":{"start":5,"end":15,"partitions":1}},
                {"id":"j","kind":"join","label":"join","position":{"x":400,"y":0},"config":{"joinType":join_type,"on":[{"left":"id","right":"id"}]}},
                {"id":"p","kind":"preview","label":"preview","position":{"x":600,"y":0},"config":{"limit":20}}
            ],
            "edges": [
                {"id":"e1","source":"start","target":"a"},
                {"id":"e2","source":"start","target":"b"},
                {"id":"e3","source":"a","target":"j","targetHandle":"left"},
                {"id":"e4","source":"b","target":"j","targetHandle":"right"},
                {"id":"e5","source":"j","target":"p"}
            ],
            "settings": {"sparkConnectionId":"spark"}
        })).unwrap();
        let connections = vec![connection("sc://127.0.0.1:15002")];
        let plan = compile(&workflow, &connections).unwrap();
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let outcome =
            lakehouse_runner::execute(plan, connections, tx, Arc::new(AtomicBool::new(false)))
                .await
                .unwrap();
        let preview = outcome.preview.unwrap();
        assert_eq!(preview.columns, ["id"], "{join_type}");
        let mut ids = preview
            .rows
            .iter()
            .map(|row| {
                assert_eq!(row.len(), 1);
                row[0].as_i64().unwrap()
            })
            .collect::<Vec<_>>();
        ids.sort_unstable();
        let expected = if join_type == "inner" { 5..10 } else { 0..10 };
        assert_eq!(ids, expected.collect::<Vec<i64>>(), "{join_type}");
    }
}

#[tokio::test(flavor = "current_thread")]
async fn unreachable_spark_is_failed_not_mock_success() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("sc://{}", listener.local_addr().unwrap());
    drop(listener);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let error = lakehouse_runner::execute(
        plan(),
        vec![connection(&endpoint)],
        tx,
        Arc::new(AtomicBool::new(false)),
    )
    .await
    .unwrap_err();
    assert!(error.contains("Spark"), "{error}");
    assert!(std::iter::from_fn(|| rx.try_recv().ok()).any(|e| e.status == "failed"));
}
