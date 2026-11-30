use crate::sql::{literal, quote};
use crate::{
    config::Config,
    strategies::{default_registry, DefinitionContext, DefinitionRegistry},
    validation::{issue, prepare, NodeConfig},
    Connection, ExecutionPlan, Operation, PlanStep, ValidationIssue, Workflow,
};

pub(crate) fn view(id: &str) -> String {
    let mut value = String::from("lh_");
    for byte in id.bytes() {
        value.push_str(&format!("{byte:02x}"));
    }
    value
}

/// Produce a deterministic, structured plan. This function never executes it.
pub fn compile(
    workflow: &Workflow,
    connections: &[Connection],
) -> Result<ExecutionPlan, Vec<ValidationIssue>> {
    compile_with_registry(workflow, connections, &default_registry())
}

pub fn compile_with_registry(
    workflow: &Workflow,
    connections: &[Connection],
    registry: &DefinitionRegistry,
) -> Result<ExecutionPlan, Vec<ValidationIssue>> {
    let prepared = prepare(workflow, connections, registry)?;
    let mut steps = vec![];
    let mut sql = vec![];
    let mut requires_write = false;
    let context = DefinitionContext {
        workflow,
        connections,
    };
    for id in &prepared.order {
        let (node, config) = &prepared.nodes[id];
        let input = || {
            workflow
                .edges
                .iter()
                .find(|e| e.target == *id)
                .map(|e| view(&e.source))
                .ok_or_else(|| vec![issue(Some(id), "invalid_graph", "Input is missing.")])
        };
        let operation = match config {
            NodeConfig::Source => {
                let source = registry.source(&node.kind).ok_or_else(|| {
                    vec![issue(
                        Some(id),
                        "unknown_strategy",
                        "Source strategy is not registered.",
                    )]
                })?;
                let compiled = source.compile(node, &view(id), &context)?;
                sql.extend(compiled.sql);
                Operation::Source {
                    strategy: node.kind.clone(),
                    view: view(id),
                    config: compiled.config,
                }
            }
            NodeConfig::Sink => {
                let sink = registry.sink(&node.kind).ok_or_else(|| {
                    vec![issue(
                        Some(id),
                        "unknown_strategy",
                        "Sink strategy is not registered.",
                    )]
                })?;
                let source_view = input()?;
                let compiled = sink.compile(node, &source_view, &context)?;
                sql.extend(compiled.sql);
                requires_write = true;
                Operation::Sink {
                    strategy: node.kind.clone(),
                    source_view,
                    config: compiled.config,
                }
            }
            NodeConfig::Transform(config) => match config {
                Config::ManualTrigger {} => Operation::Trigger,
                Config::Preview { limit } => Operation::Preview {
                    source_view: input()?,
                    limit: *limit,
                },
                Config::TrinoCheck {
                    connection_id,
                    table,
                    min_rows,
                } => Operation::TrinoCheck {
                    connection_id: connection_id.clone(),
                    table: table.clone(),
                    min_rows: *min_rows,
                },
                Config::Join { join_type, on } => {
                    let port = |handle| {
                        workflow
                            .edges
                            .iter()
                            .find(|e| e.target == *id && e.target_handle.as_deref() == Some(handle))
                            .map(|e| quote(&view(&e.source)))
                            .ok_or_else(|| {
                                vec![issue(Some(id), "wrong_port", "Join port is missing.")]
                            })
                    };
                    let shared_keys = on
                        .iter()
                        .all(|key| key.left.eq_ignore_ascii_case(&key.right));
                    let (projection, condition) = if shared_keys {
                        let keys = on.iter().map(|key| quote(&key.left)).collect::<Vec<_>>();
                        ("*", format!("USING ({})", keys.join(", ")))
                    } else {
                        let predicates = on
                            .iter()
                            .map(|key| format!("l.{} = r.{}", quote(&key.left), quote(&key.right)))
                            .collect::<Vec<_>>()
                            .join(" AND ");
                        ("l.*, r.*", format!("ON {predicates}"))
                    };
                    Operation::SqlView {
                        sql: format!(
                            "SELECT {projection} FROM {} AS l {} JOIN {} AS r {condition}",
                            port("left")?,
                            join_type.to_ascii_uppercase(),
                            port("right")?
                        ),
                        view: view(id),
                    }
                }
                Config::Select { columns } => Operation::SqlView {
                    sql: format!(
                        "SELECT {} FROM {}",
                        columns
                            .iter()
                            .map(|c| format!("{} AS {}", quote(&c.source), quote(&c.alias)))
                            .collect::<Vec<_>>()
                            .join(", "),
                        quote(&input()?)
                    ),
                    view: view(id),
                },
                Config::Aggregate {
                    group_by,
                    aggregations,
                } => {
                    let groups = group_by.iter().map(|s| quote(s)).collect::<Vec<_>>();
                    let mut columns = groups.clone();
                    columns.extend(aggregations.iter().map(|a| {
                        format!(
                            "{}({}) AS {}",
                            a.function.to_ascii_uppercase(),
                            if a.column == "*" {
                                "*".into()
                            } else {
                                quote(&a.column)
                            },
                            quote(&a.alias)
                        )
                    }));
                    let group_clause = if groups.is_empty() {
                        String::new()
                    } else {
                        format!(" GROUP BY {}", groups.join(", "))
                    };
                    Operation::SqlView {
                        sql: format!(
                            "SELECT {} FROM {}{group_clause}",
                            columns.join(", "),
                            quote(&input()?)
                        ),
                        view: view(id),
                    }
                }
                Config::Filter {
                    column,
                    operator,
                    value,
                } => {
                    let column = quote(column);
                    let predicate = match operator.as_str() {
                        "is_null" => format!("{column} IS NULL"),
                        "is_not_null" => format!("{column} IS NOT NULL"),
                        "eq" if value.is_null() => format!("{column} IS NULL"),
                        "ne" if value.is_null() => format!("{column} IS NOT NULL"),
                        "contains" => format!("instr({column}, {}) > 0", literal(value)),
                        _ => {
                            let op = match operator.as_str() {
                                "eq" => "=",
                                "ne" => "<>",
                                "gt" => ">",
                                "gte" => ">=",
                                "lt" => "<",
                                "lte" => "<=",
                                _ => {
                                    return Err(vec![issue(
                                        Some(id),
                                        "invalid_config",
                                        "Unknown filter operator.",
                                    )])
                                }
                            };
                            format!("{column} {op} {}", literal(value))
                        }
                    };
                    Operation::SqlView {
                        sql: format!("SELECT * FROM {} WHERE {predicate}", quote(&input()?)),
                        view: view(id),
                    }
                }
            },
        };
        match &operation {
            Operation::SqlView { sql: query, view } => sql.push(format!(
                "CREATE OR REPLACE TEMP VIEW {} AS {query}",
                quote(view)
            )),

            Operation::Preview { source_view, limit } => sql.push(format!(
                "SELECT * FROM {} LIMIT {limit}",
                quote(source_view)
            )),
            Operation::TrinoCheck { table, .. } => sql.push(format!(
                "SELECT COUNT(*) AS row_count FROM {}",
                table
                    .split('.')
                    .map(|part| format!("\"{part}\""))
                    .collect::<Vec<_>>()
                    .join(".")
            )),
            _ => {}
        }
        steps.push(PlanStep {
            node_id: node.id.clone(),
            label: node.label.clone(),
            operation,
        });
    }
    Ok(ExecutionPlan {
        workflow_id: workflow.id.clone(),
        revision: workflow.revision,
        spark_connection_id: workflow.settings.spark_connection_id.clone(),
        catalog_connection_id: workflow.settings.catalog_connection_id.clone(),
        requires_write,
        steps,
        sql,
        warnings: prepared.warnings.into_iter().map(|i| i.message).collect(),
    })
}
