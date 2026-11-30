use crate::Node;
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Debug, Deserialize)]
#[serde(
    tag = "kind",
    content = "config",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub(crate) enum Config {
    ManualTrigger {},

    Filter {
        column: String,
        operator: String,
        value: Value,
    },
    Select {
        columns: Vec<Selection>,
    },
    Join {
        join_type: String,
        on: Vec<JoinKey>,
    },
    Aggregate {
        group_by: Vec<String>,
        aggregations: Vec<Aggregation>,
    },
    Preview {
        limit: u32,
    },
    TrinoCheck {
        connection_id: String,
        table: String,
        min_rows: u64,
    },
}

pub(crate) fn parse(node: &Node) -> Result<Config, ()> {
    let config = serde_json::from_value(json!({"kind": node.kind, "config": node.config}))
        .map_err(|_| ())?;
    check(&config)?;
    Ok(config)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Selection {
    pub source: String,
    pub alias: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct JoinKey {
    pub left: String,
    pub right: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Aggregation {
    pub column: String,
    pub function: String,
    pub alias: String,
}

pub(crate) fn unique<'a>(values: impl IntoIterator<Item = &'a str>) -> bool {
    let mut seen = std::collections::BTreeSet::new();
    values
        .into_iter()
        .all(|s| seen.insert(s.to_ascii_lowercase()))
}

fn check(config: &Config) -> Result<(), ()> {
    let valid = match config {
        Config::ManualTrigger {} => true,

        Config::Preview { limit } => (1..=100).contains(limit),
        Config::TrinoCheck {
            connection_id,
            table,
            ..
        } => crate::graph::bounded_id(connection_id) && path(table, 3, 3),
        Config::Join { join_type, on } => {
            matches!(join_type.as_str(), "inner" | "left")
                && (1..=256).contains(&on.len())
                && on
                    .iter()
                    .all(|key| identifier(&key.left) && identifier(&key.right))
        }
        Config::Select { columns } => {
            (1..=256).contains(&columns.len())
                && columns
                    .iter()
                    .all(|c| identifier(&c.source) && identifier(&c.alias))
                && unique(columns.iter().map(|c| c.alias.as_str()))
        }
        Config::Aggregate {
            group_by,
            aggregations,
        } => {
            group_by.len() <= 256
                && group_by.iter().all(|s| identifier(s))
                && (1..=256).contains(&aggregations.len())
                && aggregations.iter().all(|a| {
                    identifier(&a.alias)
                        && (identifier(&a.column) || (a.column == "*" && a.function == "count"))
                        && matches!(a.function.as_str(), "sum" | "count" | "min" | "max" | "avg")
                })
                && unique(
                    group_by
                        .iter()
                        .map(String::as_str)
                        .chain(aggregations.iter().map(|a| a.alias.as_str())),
                )
        }
        Config::Filter {
            column,
            operator,
            value,
        } => {
            identifier(column)
                && scalar(value)
                && match operator.as_str() {
                    "eq" | "ne" => true,
                    "gt" | "gte" | "lt" | "lte" => !value.is_null(),
                    "contains" => value.is_string(),
                    "is_null" | "is_not_null" => value.is_null(),
                    _ => false,
                }
        }
    };
    if valid {
        Ok(())
    } else {
        Err(())
    }
}

pub(crate) fn identifier(value: &str) -> bool {
    let mut bytes = value.bytes();
    !value.is_empty()
        && value.len() <= 128
        && bytes
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn scalar(value: &Value) -> bool {
    match value {
        Value::String(s) => {
            s.len() <= 4096
                && !s
                    .chars()
                    .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => true,
        _ => false,
    }
}

pub(crate) fn path(value: &str, min: usize, max: usize) -> bool {
    let parts: Vec<_> = value.split('.').collect();
    (min..=max).contains(&parts.len()) && parts.iter().all(|s| identifier(s))
}
