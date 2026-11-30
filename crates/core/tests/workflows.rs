use lakehouse_core::*;
use serde_json::{json, Value};
use std::collections::BTreeMap;

fn node(id: &str, kind: &str, config: Value) -> Node {
    Node {
        id: id.into(),
        kind: kind.into(),
        label: id.into(),
        position: Position::default(),
        config,
    }
}
fn edge(source: &str, target: &str, handle: Option<&str>) -> Edge {
    Edge {
        id: format!("{source}-{target}-{}", handle.unwrap_or("input")),
        source: source.into(),
        target: target.into(),
        target_handle: handle.map(str::to_owned),
    }
}
fn connection(id: &str, kind: &str, endpoint: &str) -> Connection {
    Connection {
        id: id.into(),
        name: id.into(),
        kind: kind.into(),
        endpoint: endpoint.into(),
        config: BTreeMap::new(),
        secret_refs: BTreeMap::new(),
    }
}
fn connections() -> Vec<Connection> {
    vec![connection("spark", "spark", "sc://localhost:15002")]
}
fn workflow() -> Workflow {
    Workflow {
        id: "workflow".into(),
        name: "Sample".into(),
        description: String::new(),
        revision: 7,
        settings: WorkflowSettings {
            spark_connection_id: "spark".into(),
            catalog_connection_id: None,
        },
        nodes: vec![
            node("trigger", "manual_trigger", json!({})),
            node(
                "source",
                "sample_source",
                json!({"start":0,"end":100,"partitions":4}),
            ),
            node("preview", "preview", json!({"limit":20})),
        ],
        edges: vec![
            edge("trigger", "source", None),
            edge("source", "preview", None),
        ],
    }
}
fn insert_step(w: &mut Workflow, n: Node) {
    w.edges.retain(|e| e.target != "preview");
    w.edges.push(edge("source", &n.id, None));
    w.edges.push(edge(&n.id, "preview", None));
    w.nodes.push(n);
}
fn invalid(w: &Workflow, c: &[Connection], code: &str) {
    let result = validate(w, c);
    assert!(!result.valid, "unexpected valid workflow");
    assert!(
        result.errors.iter().any(|e| e.code == code),
        "expected {code}, got {:?}",
        result.errors
    );
    assert_eq!(compile(w, c).unwrap_err(), result.errors);
}
fn sql_view(plan: &ExecutionPlan, id: &str) -> String {
    match &plan
        .steps
        .iter()
        .find(|s| s.node_id == id)
        .unwrap()
        .operation
    {
        Operation::SqlView { sql, .. } => sql.clone(),
        other => panic!("expected SQL view, got {other:?}"),
    }
}

#[test]
fn compiles_sample_range_to_bounded_preview() {
    let w = workflow();
    assert!(validate(&w, &connections()).valid);
    let plan = compile(&w, &connections()).unwrap();
    assert_eq!(plan.workflow_id, "workflow");
    assert_eq!(plan.revision, 7);
    assert_eq!(plan.spark_connection_id, "spark");
    assert!(!plan.requires_write);
    assert_eq!(
        plan.steps
            .iter()
            .map(|s| s.node_id.as_str())
            .collect::<Vec<_>>(),
        ["trigger", "source", "preview"]
    );
    assert!(
        matches!(&plan.steps[1].operation, Operation::Source { strategy, config, .. } if strategy == "sample_source" && config == &json!({"start":0,"end":100,"partitions":4}))
    );
    let view = match &plan.steps[1].operation {
        Operation::Source { view, .. } => view,
        _ => unreachable!(),
    };
    assert!(
        matches!(&plan.steps[2].operation, Operation::Preview { source_view, limit:20 } if source_view == view)
    );
    assert!(plan.warnings.iter().any(|s| s.contains("Spark-generated")));
}

#[test]
fn rejects_malformed_graphs_before_compilation() {
    let mut w = workflow();
    w.edges.push(edge("preview", "source", None));
    invalid(&w, &connections(), "cycle");
    let mut w = workflow();
    w.nodes.push(node(
        "orphan",
        "sample_source",
        json!({"start":0,"end":10,"partitions":1}),
    ));
    invalid(&w, &connections(), "orphan");
    let mut w = workflow();
    w.edges[1].target_handle = Some("right".into());
    invalid(&w, &connections(), "wrong_port");
    let mut w = workflow();
    w.nodes.push(w.nodes[0].clone());
    invalid(&w, &connections(), "duplicate_node");
    let mut w = workflow();
    w.edges.push(w.edges[0].clone());
    invalid(&w, &connections(), "duplicate_edge");
    let mut w = workflow();
    w.edges[1].source = "missing".into();
    invalid(&w, &connections(), "missing_node");
    let mut w = workflow();
    w.nodes[0].kind = "sample_source".into();
    w.nodes[0].config = json!({"start":0,"end":10,"partitions":1});
    invalid(&w, &connections(), "trigger_count");
    let mut w = workflow();
    w.edges.push(edge("trigger", "preview", None));
    invalid(&w, &connections(), "invalid_input");
    let mut w = workflow();
    w.nodes.pop();
    w.edges.pop();
    invalid(&w, &connections(), "terminal_required");
    let mut w = workflow();
    w.nodes.push(node(
        "dead_end",
        "sample_source",
        json!({"start":0,"end":10,"partitions":1}),
    ));
    w.edges.push(edge("trigger", "dead_end", None));
    invalid(&w, &connections(), "dead_end");
    let mut w = workflow();
    w.nodes[1].id.clear();
    invalid(&w, &connections(), "invalid_id");
}

#[test]
fn branch_order_is_independent_of_json_array_order() {
    let mut w = workflow();
    w.nodes.push(node(
        "other",
        "sample_source",
        json!({"start":0,"end":10,"partitions":1}),
    ));
    w.nodes
        .push(node("other_preview", "preview", json!({"limit":5})));
    w.edges.push(edge("trigger", "other", None));
    w.edges.push(edge("other", "other_preview", None));
    let plan = compile(&w, &connections()).unwrap();
    w.nodes.reverse();
    w.edges.reverse();
    assert_eq!(compile(&w, &connections()).unwrap(), plan);
}

#[test]
fn enforces_exact_configs_and_numeric_bounds() {
    for config in [
        json!({"limit":0}),
        json!({"limit":101}),
        json!({"limit":1.5}),
        json!({"limit":20,"sql":"DROP TABLE x"}),
        json!(null),
    ] {
        let mut w = workflow();
        w.nodes[2].config = config;
        invalid(&w, &connections(), "invalid_config");
    }
    for config in [
        json!({"start":0,"end":0,"partitions":1}),
        json!({"start":10,"end":0,"partitions":1}),
        json!({"start":0,"end":100,"partitions":0}),
        json!({"start":0,"end":100,"partitions":1025}),
        json!({"start":i64::MIN,"end":i64::MAX,"partitions":1}),
        json!({"start":0,"end":100,"partitions":1,"sql":"SELECT 1"}),
    ] {
        let mut w = workflow();
        w.nodes[1].config = config;
        invalid(&w, &connections(), "invalid_config");
    }
    let mut w = workflow();
    w.nodes[0].config = json!({"code":"evil"});
    invalid(&w, &connections(), "invalid_config");
    let mut w = workflow();
    w.nodes[1].kind = "raw_sql".into();
    invalid(&w, &connections(), "unknown_strategy");
    for limit in [1, 100] {
        let mut w = workflow();
        w.nodes[2].config = json!({"limit":limit});
        assert!(validate(&w, &connections()).valid);
    }
}

#[test]
fn compiles_filter_scalars_without_sql_interpolation() {
    let text = "O'Reilly\\%_\n한; DROP TABLE users --";
    let hex: String = text.bytes().map(|b| format!("{b:02x}")).collect();
    for (operator, value, expression) in [
        (
            "eq",
            json!(text),
            format!("`id` = decode(unhex('{hex}'), 'UTF-8')"),
        ),
        ("ne", json!(true), "`id` <> TRUE".into()),
        ("gt", json!(3), "`id` > 3".into()),
        ("gte", json!(-2), "`id` >= -2".into()),
        ("lt", json!(1.25), "`id` < 1.25".into()),
        ("lte", json!(false), "`id` <= FALSE".into()),
        ("eq", Value::Null, "`id` IS NULL".into()),
        ("ne", Value::Null, "`id` IS NOT NULL".into()),
        ("is_null", Value::Null, "`id` IS NULL".into()),
        ("is_not_null", Value::Null, "`id` IS NOT NULL".into()),
        (
            "contains",
            json!(text),
            format!("instr(`id`, decode(unhex('{hex}'), 'UTF-8')) > 0"),
        ),
    ] {
        let mut w = workflow();
        insert_step(
            &mut w,
            node(
                "filter",
                "filter",
                json!({"column":"id","operator":operator,"value":value}),
            ),
        );
        let plan = compile(&w, &connections()).unwrap();
        let sql = sql_view(&plan, "filter");
        assert!(sql.ends_with(&format!("WHERE {expression}")), "{sql}");
        assert!(!sql.contains("DROP TABLE"));
        assert!(plan.sql.iter().any(|s| s.contains(&sql)));
    }
    for (column, operator, value) in [
        ("id;DROP", "eq", json!(1)),
        ("a.b", "eq", json!(1)),
        ("id", "raw", json!(1)),
        ("id", "eq", json!([1])),
        ("id", "eq", json!({"sql":"bad"})),
        ("id", "contains", json!(1)),
        ("id", "gt", Value::Null),
        ("id", "eq", json!("\u{0}")),
    ] {
        let mut w = workflow();
        insert_step(
            &mut w,
            node(
                "filter",
                "filter",
                json!({"column":column,"operator":operator,"value":value}),
            ),
        );
        invalid(&w, &connections(), "invalid_config");
    }
}

#[test]
fn compiles_projected_grouped_aggregation() {
    let mut w = workflow();
    insert_step(
        &mut w,
        node(
            "select",
            "select",
            json!({"columns":[{"source":"id","alias":"amount"}]}),
        ),
    );
    w.edges.retain(|e| e.target != "preview");
    w.edges
        .extend([edge("select", "agg", None), edge("agg", "preview", None)]);
    w.nodes.push(node("agg", "aggregate", json!({"groupBy":["amount"],"aggregations":[{"column":"*","function":"count","alias":"n"},{"column":"amount","function":"sum","alias":"total"},{"column":"amount","function":"avg","alias":"mean"},{"column":"amount","function":"min","alias":"lowest"},{"column":"amount","function":"max","alias":"highest"}]})));
    let plan = compile(&w, &connections()).unwrap();
    assert!(sql_view(&plan, "select").starts_with("SELECT `id` AS `amount` FROM "));
    let sql = sql_view(&plan, "agg");
    assert!(sql.starts_with("SELECT `amount`, COUNT(*) AS `n`, SUM(`amount`) AS `total`, AVG(`amount`) AS `mean`, MIN(`amount`) AS `lowest`, MAX(`amount`) AS `highest` FROM "), "{sql}");
    assert!(sql.ends_with("GROUP BY `amount`"));
    w.nodes.last_mut().unwrap().config["groupBy"] = json!([]);
    assert!(!sql_view(&compile(&w, &connections()).unwrap(), "agg").contains("GROUP BY"));
    for config in [
        json!({"columns":[]}),
        json!({"columns":[{"source":"id","alias":"x`"}]}),
        json!({"columns":[{"source":"a.b","alias":"x"}]}),
        json!({"columns":[{"source":"id","alias":"X"},{"source":"id","alias":"x"}]}),
    ] {
        let mut w = workflow();
        insert_step(&mut w, node("select", "select", config));
        invalid(&w, &connections(), "invalid_config");
    }
    for config in [
        json!({"groupBy":[],"aggregations":[]}),
        json!({"groupBy":[],"aggregations":[{"column":"*","function":"sum","alias":"total"}]}),
        json!({"groupBy":[],"aggregations":[{"column":"id","function":"sum(id);--","alias":"total"}]}),
        json!({"groupBy":["id"],"aggregations":[{"column":"*","function":"count","alias":"id"}]}),
    ] {
        let mut w = workflow();
        insert_step(&mut w, node("agg", "aggregate", config));
        invalid(&w, &connections(), "invalid_config");
    }
}

fn joined_workflow() -> Workflow {
    let mut w = workflow();
    w.nodes.push(node(
        "second'`;--",
        "sample_source",
        json!({"start":0,"end":20,"partitions":1}),
    ));
    w.nodes.push(node(
        "join",
        "join",
        json!({"joinType":"left","on":[{"left":"id","right":"id"}]}),
    ));
    w.edges.retain(|e| e.target != "preview");
    w.edges.extend([
        edge("trigger", "second'`;--", None),
        edge("source", "join", Some("left")),
        edge("second'`;--", "join", Some("right")),
        edge("join", "preview", None),
    ]);
    w
}

#[test]
fn joins_use_explicit_ports_and_safe_internal_views() {
    for join_type in ["inner", "left"] {
        let mut w = joined_workflow();
        w.nodes.last_mut().unwrap().config["joinType"] = json!(join_type);
        let plan = compile(&w, &connections()).unwrap();
        let sql = sql_view(&plan, "join");
        assert!(
            sql.contains(&format!("AS l {} JOIN", join_type.to_ascii_uppercase())),
            "{sql}"
        );
        assert!(sql.ends_with("AS r USING (`id`)"), "{sql}");
        assert!(!sql.contains("second'`;--"));
        w.nodes.reverse();
        w.edges.reverse();
        assert_eq!(compile(&w, &connections()).unwrap(), plan);
    }
    for handle in [None, Some("left"), Some("injected")] {
        let mut w = joined_workflow();
        w.edges
            .iter_mut()
            .find(|e| e.target_handle.as_deref() == Some("right"))
            .unwrap()
            .target_handle = handle.map(str::to_owned);
        invalid(
            &w,
            &connections(),
            if handle == Some("left") {
                "invalid_input"
            } else {
                "wrong_port"
            },
        );
    }
    for config in [
        json!({"joinType":"cross","on":[{"left":"id","right":"id"}]}),
        json!({"joinType":"inner","on":[]}),
        json!({"joinType":"left","on":[{"left":"l.id","right":"id"}]}),
    ] {
        let mut w = joined_workflow();
        w.nodes.last_mut().unwrap().config = config;
        invalid(&w, &connections(), "invalid_config");
    }
}

#[test]
fn resolves_only_named_connections_without_loading_secrets() {
    let w = workflow();
    invalid(&w, &[], "missing_connection");
    let mut c = connections();
    c[0].kind = "trino".into();
    invalid(&w, &c, "wrong_connection_kind");
    let mut c = connections();
    c.push(c[0].clone());
    invalid(&w, &c, "duplicate_connection");
    let mut c = connections();
    c[0].config
        .insert("spark.sql.shuffle.partitions".into(), "4".into());
    c[0].secret_refs.insert(
        "spark.example.token".into(),
        "LH_SECRET_INTENTIONALLY_UNSET".into(),
    );
    assert!(validate(&w, &c).valid);
    for reference in [
        "raw_password",
        "LH_SECRET_",
        "LH_SECRET_X;evil",
        "LH_SECRET_X\n",
        "LH_SECRET_X=secret",
    ] {
        c[0].secret_refs
            .insert("spark.example.token".into(), reference.into());
        invalid(&w, &c, "invalid_connection");
    }
    let mut c = connections();
    c[0].config
        .insert("spark.example.password".into(), "DO_NOT_LEAK".into());
    invalid(&w, &c, "invalid_connection");
    assert!(!serde_json::to_string(&validate(&w, &c))
        .unwrap()
        .contains("DO_NOT_LEAK"));
    let mut c = connections();
    c[0].endpoint = "sc://user:DO_NOT_LEAK@localhost:15002".into();
    invalid(&w, &c, "invalid_connection");
    let mut c = connections();
    c.push(connection("unused", "postgres", "not a URL"));
    assert!(validate(&w, &c).valid);
}

struct CustomSource;
struct CustomSink;
fn metadata(kind: &str, category: &str) -> NodeTypeInfo {
    NodeTypeInfo {
        kind: kind.into(),
        title: kind.into(),
        description: "Trusted test strategy".into(),
        category: category.into(),
    }
}
fn valid_result() -> ValidationResult {
    ValidationResult {
        valid: true,
        errors: vec![],
        warnings: vec![],
    }
}
impl SourceDefinition for CustomSource {
    fn kind(&self) -> &'static str {
        "custom_source"
    }
    fn metadata(&self) -> NodeTypeInfo {
        metadata(self.kind(), "source")
    }
    fn validate(&self, _node: &Node, _context: &DefinitionContext<'_>) -> ValidationResult {
        valid_result()
    }
    fn compile(
        &self,
        node: &Node,
        _view: &str,
        _context: &DefinitionContext<'_>,
    ) -> Result<DefinitionPlan, Vec<ValidationIssue>> {
        Ok(DefinitionPlan {
            config: node.config.clone(),
            sql: vec![],
        })
    }
}
impl SinkDefinition for CustomSink {
    fn kind(&self) -> &'static str {
        "custom_sink"
    }
    fn metadata(&self) -> NodeTypeInfo {
        metadata(self.kind(), "sink")
    }
    fn validate(&self, _node: &Node, _context: &DefinitionContext<'_>) -> ValidationResult {
        valid_result()
    }
    fn compile(
        &self,
        node: &Node,
        _source_view: &str,
        _context: &DefinitionContext<'_>,
    ) -> Result<DefinitionPlan, Vec<ValidationIssue>> {
        Ok(DefinitionPlan {
            config: node.config.clone(),
            sql: vec![],
        })
    }
}

#[test]
fn compiles_custom_source_and_sink_through_registry_injection() {
    let mut registry = DefinitionRegistry::new();
    registry.register_source(CustomSource).unwrap();
    registry.register_sink(CustomSink).unwrap();
    let mut w = workflow();
    w.nodes[1].kind = "custom_source".into();
    w.nodes[1].config = json!({"version":1});
    w.nodes[2].kind = "custom_sink".into();
    w.nodes[2].config = json!({"destination":"local"});
    let result = validate_with_registry(&w, &connections(), &registry);
    assert!(result.valid, "{:?}", result.errors);
    let plan = compile_with_registry(&w, &connections(), &registry).unwrap();
    let serialized = serde_json::to_value(&plan).unwrap();
    assert_eq!(serialized["steps"][1]["operation"]["kind"], "source");
    assert_eq!(
        serialized["steps"][1]["operation"]["strategy"],
        "custom_source"
    );
    assert_eq!(serialized["steps"][2]["operation"]["kind"], "sink");
    assert_eq!(
        serialized["steps"][2]["operation"]["strategy"],
        "custom_sink"
    );
    assert!(plan.requires_write);
    assert!(!validate(&w, &connections()).valid);
}

#[test]
fn registry_rejects_duplicates_and_reports_unknown_strategies() {
    let mut registry = default_registry();
    registry.register_source(CustomSource).unwrap();
    registry.register_sink(CustomSink).unwrap();
    assert_eq!(registry.register_source(CustomSource), Err(RegistryError));
    assert_eq!(registry.register_sink(CustomSink), Err(RegistryError));
    let kinds: Vec<_> = node_types_with_registry(&registry)
        .into_iter()
        .map(|n| n.kind)
        .collect();
    assert!(kinds.contains(&"custom_source".into()));
    assert!(kinds.contains(&"custom_sink".into()));
    assert!(kinds.contains(&"sample_source".into()));
    assert!(kinds.contains(&"join".into()));
    let mut w = workflow();
    w.nodes[1].kind = "unknown_source".into();
    let result = validate_with_registry(&w, &connections(), &registry);
    assert!(result.errors.iter().any(|e| e.code == "unknown_strategy"));
}

fn jdbc_connections() -> Vec<Connection> {
    let mut c = connections();
    let mut db = connection("db", "postgres", "jdbc:postgresql://localhost:5432/source");
    db.config.insert("user".into(), "reader".into());
    db.secret_refs.insert(
        "password".into(),
        "LH_SECRET_NOT_RESOLVED_BY_COMPILER".into(),
    );
    c.push(db);
    c
}

#[test]
fn jdbc_strategy_validates_partitions_identifiers_and_references() {
    let mut w = workflow();
    w.nodes[1].kind = "jdbc_source".into();
    let base = json!({"connectionId":"db","table":"public.orders"});
    w.nodes[1].config = base.clone();
    let c = jdbc_connections();
    let plan = compile(&w, &c).unwrap();
    assert!(
        matches!(&plan.steps[1].operation, Operation::Source { strategy, config, .. } if strategy == "jdbc_source" && config == &base)
    );
    w.nodes[1].config = json!({"connectionId":"db","table":"public.orders","partitionColumn":"id","lowerBound":0,"upperBound":1000,"numPartitions":4});
    assert!(validate(&w, &c).valid);
    for (key, value) in [
        ("numPartitions", json!(0)),
        ("numPartitions", json!(1025)),
        ("upperBound", json!(0)),
        ("lowerBound", json!(1.5)),
        ("partitionColumn", json!("id;--")),
        ("table", json!("(SELECT * FROM orders)")),
        ("table", json!("catalog.schema.table")),
    ] {
        let mut bad = w.clone();
        bad.nodes[1].config[key] = value;
        invalid(&bad, &c, "invalid_config");
    }
    for key in [
        "partitionColumn",
        "lowerBound",
        "upperBound",
        "numPartitions",
    ] {
        let mut bad = w.clone();
        bad.nodes[1].config.as_object_mut().unwrap().remove(key);
        invalid(&bad, &c, "invalid_config");
    }
    invalid(&w, &connections(), "missing_connection");
    let mut bad = c.clone();
    bad[1].kind = "s3".into();
    invalid(&w, &bad, "wrong_connection_kind");
    let mut bad = c.clone();
    bad[1].secret_refs.clear();
    invalid(&w, &bad, "invalid_connection");
    let mut mysql = c.clone();
    mysql[1].kind = "mysql".into();
    mysql[1].endpoint = "jdbc:mysql://localhost:3306/source".into();
    assert!(validate(&w, &mysql).valid);
}

fn lake_connections() -> Vec<Connection> {
    let mut c = connections();
    let mut catalog = connection("catalog", "iceberg_rest", "http://localhost:8181/catalog");
    catalog.config = BTreeMap::from([
        ("catalogName".into(), "lake".into()),
        ("warehouse".into(), "warehouse-name".into()),
        ("storageConnectionId".into(), "ceph".into()),
    ]);
    let mut storage = connection("ceph", "s3", "http://localhost:9000");
    storage.config = BTreeMap::from([
        ("region".into(), "us-east-1".into()),
        ("pathStyleAccess".into(), "true".into()),
    ]);
    storage.secret_refs = BTreeMap::from([
        ("accessKeyId".into(), "LH_SECRET_S3_ACCESS_KEY".into()),
        ("secretAccessKey".into(), "LH_SECRET_S3_SECRET_KEY".into()),
    ]);
    c.extend([catalog, storage]);
    c
}
fn sink_workflow(mode: &str) -> Workflow {
    let mut w = workflow();
    w.settings.catalog_connection_id = Some("catalog".into());
    w.nodes[2].kind = "iceberg_sink".into();
    w.nodes[2].config = json!({"table":"lake.default.orders","mode":mode,"keys":["id"]});
    w
}

#[test]
fn iceberg_strategy_compiles_only_confirmable_safe_write_modes() {
    let c = lake_connections();
    for (mode, prefix) in [
        (
            "create",
            "CREATE TABLE `lake`.`default`.`orders` USING iceberg AS SELECT",
        ),
        ("append", "INSERT INTO `lake`.`default`.`orders` SELECT"),
        ("merge", "MERGE INTO `lake`.`default`.`orders` AS t USING"),
    ] {
        let w = sink_workflow(mode);
        let plan = compile(&w, &c).unwrap();
        assert!(plan.requires_write);
        assert!(
            matches!(&plan.steps[2].operation, Operation::Sink { strategy, config, .. } if strategy == "iceberg_sink" && config == &w.nodes[2].config)
        );
        assert!(
            plan.sql.last().unwrap().starts_with(prefix),
            "{:?}",
            plan.sql
        );
        if mode == "merge" {
            assert!(plan.sql.last().unwrap().contains(
                "ON t.`id` = s.`id` WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
            ));
        }
    }
    for (key, value) in [
        ("mode", json!("overwrite")),
        ("mode", json!("delete")),
        ("table", json!("other.default.orders")),
        ("table", json!("lake.default.orders;--")),
        ("keys", json!([])),
        ("keys", json!(["id", "ID"])),
        ("keys", json!(["id=1"])),
    ] {
        let mut w = sink_workflow("merge");
        w.nodes[2].config[key] = value;
        assert!(!validate(&w, &c).valid, "{:?}", w.nodes[2].config);
        assert!(compile(&w, &c).is_err());
    }
    let mut w = sink_workflow("append");
    w.settings.catalog_connection_id = None;
    invalid(&w, &c, "missing_connection");
    let w = sink_workflow("append");
    invalid(&w, &connections(), "missing_connection");
    let mut bad = c.clone();
    bad[1].kind = "s3".into();
    invalid(&w, &bad, "wrong_connection_kind");
    let mut bad = c.clone();
    bad[2].kind = "trino".into();
    invalid(&w, &bad, "wrong_connection_kind");
    let mut bad = c.clone();
    bad[2].secret_refs.remove("accessKeyId");
    invalid(&w, &bad, "invalid_connection");
}

#[test]
fn trino_check_compiles_only_count_of_the_upstream_sink_table() {
    let mut c = lake_connections();
    let mut trino = connection("trino", "trino", "https://trino.example:8443");
    trino.config = BTreeMap::from([
        ("user".into(), "lakehouse".into()),
        ("catalog".into(), "lake".into()),
        ("schema".into(), "default".into()),
    ]);
    c.push(trino);
    let mut w = sink_workflow("append");
    w.nodes.push(node(
        "check",
        "trino_check",
        json!({"connectionId":"trino","table":"lake.default.orders","minRows":1}),
    ));
    w.edges.push(edge("preview", "check", None));
    let plan = compile(&w, &c).unwrap();
    assert!(
        matches!(&plan.steps.last().unwrap().operation, Operation::TrinoCheck { connection_id, table, min_rows: 1 } if connection_id == "trino" && table == "lake.default.orders")
    );
    assert_eq!(
        plan.sql.last().unwrap(),
        "SELECT COUNT(*) AS row_count FROM \"lake\".\"default\".\"orders\""
    );
    let mut bad = w.clone();
    bad.nodes.last_mut().unwrap().config["table"] = json!("lake.default.other");
    invalid(&bad, &c, "invalid_check");
    let mut bad = w.clone();
    bad.edges.last_mut().unwrap().source = "source".into();
    invalid(&bad, &c, "invalid_input");
    let mut bad = c.clone();
    bad.last_mut().unwrap().kind = "spark".into();
    invalid(&w, &bad, "wrong_connection_kind");
    invalid(&w, &lake_connections(), "missing_connection");
    for (key, value) in [
        ("table", json!("lake.default.orders;--")),
        ("minRows", json!(-1)),
        ("minRows", json!(1.5)),
        ("query", json!("SELECT 1")),
    ] {
        let mut bad = w.clone();
        bad.nodes.last_mut().unwrap().config[key] = value;
        invalid(&bad, &c, "invalid_config");
    }
    assert_eq!(node_types().len(), 10);
}

#[test]
fn rejects_embedded_or_malformed_connection_secrets() {
    let mut w = workflow();
    w.nodes[1].kind = "jdbc_source".into();
    w.nodes[1].config = json!({"connectionId":"db","table":"orders"});
    for endpoint in [
        "jdbc:postgresql://localhost:5432/db?password=DO_NOT_LEAK",
        "jdbc:postgresql://localhost:5432/db?pass%77ord=DO_NOT_LEAK",
        "jdbc:postgresql://localhost:5432/db?user=reader",
        "jdbc:postgresql://user:DO_NOT_LEAK@localhost:5432/db",
    ] {
        let mut c = jdbc_connections();
        c[1].endpoint = endpoint.into();
        invalid(&w, &c, "invalid_connection");
        assert!(!serde_json::to_string(&validate(&w, &c))
            .unwrap()
            .contains("DO_NOT_LEAK"));
    }
    let mut c = connections();
    c[0].endpoint = "sc://localhost:15002/;token=DO_NOT_LEAK".into();
    invalid(&workflow(), &c, "invalid_connection");
    let mut c = connections();
    c[0].secret_refs
        .insert("password".into(), "LH_SECRET_VALID".into());
    invalid(&workflow(), &c, "invalid_connection");
    let mut c = jdbc_connections();
    c[1].endpoint = "jdbc:postgresql://localhost:5432/db?sslmode=require".into();
    invalid(&w, &c, "invalid_connection");
}

#[test]
fn join_output_never_contains_guaranteed_duplicate_columns() {
    let mut w = joined_workflow();
    w.nodes.last_mut().unwrap().config["on"] = json!([{"left":"id","right":"ID"}]);
    let sql = sql_view(&compile(&w, &connections()).unwrap(), "join");
    assert!(sql.starts_with("SELECT * FROM "), "{sql}");
    assert!(sql.ends_with("AS r USING (`id`)"), "{sql}");
    let mut w = joined_workflow();
    w.nodes.last_mut().unwrap().config["on"] = json!([{"left":"id","right":"other_id"}]);
    let sql = sql_view(&compile(&w, &connections()).unwrap(), "join");
    assert!(sql.starts_with("SELECT l.*, r.* FROM "), "{sql}");
    assert!(sql.ends_with("AS r ON l.`id` = r.`other_id`"), "{sql}");
    let mut w = joined_workflow();
    w.nodes.last_mut().unwrap().config["on"] =
        json!([{"left":"id","right":"id"},{"left":"customer","right":"customer_id"}]);
    invalid(&w, &connections(), "ambiguous_join_columns");
}

#[test]
fn jdbc_endpoints_accept_only_plain_host_port_and_database() {
    let mut w = workflow();
    w.nodes[1].kind = "jdbc_source".into();
    w.nodes[1].config = json!({"connectionId":"db","table":"orders"});
    for (kind, endpoint) in [
        (
            "mysql",
            "jdbc:mysql://(host=127.0.0.1,port=3306,allowLoadLocalInfile=true)/db",
        ),
        (
            "mysql",
            "jdbc:mysql://address=(host=127.0.0.1)(port=3306)(autoDeserialize=true)/db",
        ),
        (
            "mysql",
            "jdbc:mysql://127.0.0.1:3306/db?allowLoadLocalInfile=true",
        ),
        ("mysql", "jdbc:mysql://db1:3306,db2:3306/db"),
        (
            "postgres",
            "jdbc:postgresql://localhost:5432/db?socketFactory=synthetic.Factory",
        ),
        ("postgres", "jdbc:postgresql://localhost:99999/db"),
        ("postgres", "jdbc:postgresql://localhost:5432/db(x=1)"),
    ] {
        let mut c = jdbc_connections();
        c[1].kind = kind.into();
        c[1].endpoint = endpoint.into();
        invalid(&w, &c, "invalid_connection");
    }
    for (kind, endpoint) in [
        ("mysql", "jdbc:mysql://127.0.0.1:3306/db"),
        ("postgres", "jdbc:postgresql://[::1]:5432/warehouse"),
        ("postgres", "jdbc:postgresql://db.internal/source_db"),
    ] {
        let mut c = jdbc_connections();
        c[1].kind = kind.into();
        c[1].endpoint = endpoint.into();
        assert!(validate(&w, &c).valid, "{endpoint}");
    }
}

struct NamedSink(&'static str);
impl SinkDefinition for NamedSink {
    fn kind(&self) -> &'static str {
        self.0
    }
    fn metadata(&self) -> NodeTypeInfo {
        metadata(self.kind(), "sink")
    }
    fn validate(&self, node: &Node, context: &DefinitionContext<'_>) -> ValidationResult {
        CustomSink.validate(node, context)
    }
    fn compile(
        &self,
        node: &Node,
        view: &str,
        context: &DefinitionContext<'_>,
    ) -> Result<DefinitionPlan, Vec<ValidationIssue>> {
        CustomSink.compile(node, view, context)
    }
}

#[test]
fn sink_extension_is_independent_and_cannot_shadow_other_roles() {
    let mut registry = default_registry();
    registry.register_sink(CustomSink).unwrap();
    for reserved in [
        "sample_source",
        "filter",
        "manual_trigger",
        "invalid;id",
        "",
    ] {
        assert_eq!(
            registry.register_sink(NamedSink(reserved)),
            Err(RegistryError)
        );
    }
    let mut w = workflow();
    w.nodes[2].kind = "custom_sink".into();
    let plan = compile_with_registry(&w, &connections(), &registry).unwrap();
    assert!(
        matches!(&plan.steps[1].operation, Operation::Source { strategy, .. } if strategy == "sample_source")
    );
    assert!(
        matches!(&plan.steps[2].operation, Operation::Sink { strategy, .. } if strategy == "custom_sink")
    );
}

struct FailingSource(bool);
fn strategy_error() -> Vec<ValidationIssue> {
    vec![ValidationIssue {
        node_id: Some("source".into()),
        code: "strategy_failed".into(),
        message: "Deliberate contract-test failure".into(),
    }]
}
impl SourceDefinition for FailingSource {
    fn kind(&self) -> &'static str {
        "failing_source"
    }
    fn metadata(&self) -> NodeTypeInfo {
        metadata(self.kind(), "source")
    }
    fn validate(&self, _node: &Node, _context: &DefinitionContext<'_>) -> ValidationResult {
        if self.0 {
            valid_result()
        } else {
            ValidationResult {
                valid: false,
                errors: strategy_error(),
                warnings: vec![],
            }
        }
    }
    fn compile(
        &self,
        _node: &Node,
        _view: &str,
        _context: &DefinitionContext<'_>,
    ) -> Result<DefinitionPlan, Vec<ValidationIssue>> {
        Err(strategy_error())
    }
}

#[test]
fn strategy_validation_and_compilation_errors_propagate_unchanged() {
    for passes_validation in [false, true] {
        let mut registry = default_registry();
        registry
            .register_source(FailingSource(passes_validation))
            .unwrap();
        let mut w = workflow();
        w.nodes[1].kind = "failing_source".into();
        assert_eq!(
            validate_with_registry(&w, &connections(), &registry).valid,
            passes_validation
        );
        assert_eq!(
            compile_with_registry(&w, &connections(), &registry).unwrap_err(),
            strategy_error()
        );
    }
}
