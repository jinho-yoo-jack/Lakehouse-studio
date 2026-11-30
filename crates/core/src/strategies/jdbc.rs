use crate::{
    config::{identifier, path},
    connections::resolve,
    graph::bounded_id,
    validation::issue,
    DefinitionContext, DefinitionPlan, Node, NodeTypeInfo, SourceDefinition, ValidationIssue,
    ValidationResult,
};
use serde::Deserialize;

pub struct JdbcSourceDefinition;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct JdbcConfig {
    connection_id: String,
    table: String,
    partition_column: Option<String>,
    lower_bound: Option<i64>,
    upper_bound: Option<i64>,
    num_partitions: Option<u32>,
}

fn parse(node: &Node) -> Result<JdbcConfig, Vec<ValidationIssue>> {
    let config = serde_json::from_value::<JdbcConfig>(node.config.clone())
        .ok()
        .filter(|c| {
            let partition = match (
                &c.partition_column,
                c.lower_bound,
                c.upper_bound,
                c.num_partitions,
            ) {
                (None, None, None, None) => [
                    "partitionColumn",
                    "lowerBound",
                    "upperBound",
                    "numPartitions",
                ]
                .iter()
                .all(|key| node.config.get(key).is_none()),
                (Some(column), Some(lower), Some(upper), Some(partitions)) => {
                    identifier(column) && lower < upper && (1..=1024).contains(&partitions)
                }
                _ => false,
            };
            bounded_id(&c.connection_id) && path(&c.table, 1, 2) && partition
        });
    config.ok_or_else(|| vec![issue(Some(&node.id), "invalid_config", "JDBC needs an identifier-only table/schema and either no partition options or all four with ordered signed bounds and 1..1024 partitions.")])
}

fn checked(node: &Node, context: &DefinitionContext<'_>) -> Result<(), Vec<ValidationIssue>> {
    let config = parse(node)?;
    let connection = resolve(
        context.connections,
        &config.connection_id,
        &["postgres", "mysql"],
        Some(&node.id),
    )
    .map_err(|e| vec![e])?;
    let valid = connection.config.get("user").is_some_and(|s| !s.is_empty())
        && connection.secret_refs.contains_key("password")
        && connection
            .config
            .keys()
            .all(|k| matches!(k.as_str(), "user" | "driver"))
        && connection.secret_refs.keys().all(|k| k == "password")
        && connection
            .config
            .get("driver")
            .is_none_or(|s| path(s, 2, 16));
    if valid {
        Ok(())
    } else {
        Err(vec![issue(Some(&node.id), "invalid_connection", "JDBC connection requires user and a password secret reference; only user/driver settings are supported.")])
    }
}

impl SourceDefinition for JdbcSourceDefinition {
    fn kind(&self) -> &'static str {
        "jdbc_source"
    }
    fn metadata(&self) -> NodeTypeInfo {
        super::info(
            self.kind(),
            "RDB 테이블",
            "PostgreSQL·MySQL 데이터를 병렬로 읽습니다.",
            "source",
        )
    }
    fn validate(&self, node: &Node, context: &DefinitionContext<'_>) -> ValidationResult {
        let errors = checked(node, context).err().unwrap_or_default();
        ValidationResult {
            valid: errors.is_empty(),
            errors,
            warnings: vec![],
        }
    }
    fn compile(
        &self,
        node: &Node,
        _view: &str,
        context: &DefinitionContext<'_>,
    ) -> Result<DefinitionPlan, Vec<ValidationIssue>> {
        checked(node, context)?;
        Ok(DefinitionPlan {
            config: node.config.clone(),
            sql: vec![],
        })
    }
}
