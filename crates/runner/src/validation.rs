use crate::config::{connection, required};
use lakehouse_core::{Connection, ExecutionPlan, Operation};
use std::collections::HashSet;

pub(crate) fn identifier(value: &str) -> Result<(), String> {
    let mut chars = value.bytes();
    if value.len() > 256
        || !chars
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        || !chars.all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err("unsafe SQL identifier".into());
    }
    Ok(())
}

pub(crate) fn path(value: &str, min: usize, max: usize, quote: char) -> Result<String, String> {
    let parts = value.split('.').collect::<Vec<_>>();
    if !(min..=max).contains(&parts.len()) {
        return Err("incorrect qualified table identifier".into());
    }
    for p in &parts {
        identifier(p)?;
    }
    Ok(parts
        .iter()
        .map(|p| format!("{quote}{p}{quote}"))
        .collect::<Vec<_>>()
        .join("."))
}

pub(crate) fn http_url(value: &str) -> Result<url::Url, String> {
    let url = url::Url::parse(value).map_err(|_| "invalid HTTP endpoint")?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err("HTTP endpoint must have no credentials, query, or fragment".into());
    }
    Ok(url)
}

fn select_only(sql: &str) -> Result<(), String> {
    // Defense in depth only: SqlView is accepted exclusively from core::compile,
    // never from an HTTP-provided plan. Quoted literals may contain punctuation.
    if !sql.trim_start().to_ascii_uppercase().starts_with("SELECT ") || sql.len() > 100_000 {
        return Err("SqlView requires a compiler-generated SELECT".into());
    }
    let mut quote = None;
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        if let Some(q) = quote {
            if c == '\\' && q == '\'' {
                chars.next();
            } else if c == q {
                if chars.peek() == Some(&q) {
                    chars.next();
                } else {
                    quote = None;
                }
            }
        } else if matches!(c, '\'' | '"' | '`') {
            quote = Some(c);
        } else if c == ';'
            || (c == '-' && chars.peek() == Some(&'-'))
            || (c == '/' && chars.peek() == Some(&'*'))
        {
            return Err("multiple statements and comments are not permitted".into());
        }
    }
    if quote.is_some() {
        return Err("unclosed SQL literal".into());
    }
    Ok(())
}

pub(crate) fn validate_plan(
    plan: &ExecutionPlan,
    connections: &[Connection],
    registry: &crate::strategy::StrategyRegistry,
) -> Result<(), String> {
    let mut ids = HashSet::new();
    for c in connections {
        if !ids.insert(&c.id) {
            return Err("duplicate connection id".into());
        }
        for k in c.config.keys() {
            let k = k.to_ascii_lowercase().replace(['-', '_', '.'], "");
            if ["password", "token", "secret", "accesskey", "credential"]
                .iter()
                .any(|s| k.contains(s))
            {
                return Err("sensitive config requires secretRefs".into());
            }
        }
    }
    let spark = connection(connections, &plan.spark_connection_id, &["spark"])?;
    let url = url::Url::parse(&spark.endpoint).map_err(|_| "invalid Spark endpoint")?;
    if url.scheme() != "sc"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || !matches!(url.path(), "" | "/")
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err("Spark requires sc://host:port without embedded credentials/options".into());
    }
    for key in spark.config.keys().chain(spark.secret_refs.keys()) {
        if !key.starts_with("spark.")
            || matches!(
                key.as_str(),
                "spark.sql.extensions" | "spark.jars" | "spark.jars.packages" | "spark.master"
            )
        {
            return Err("only dynamic spark.* session settings are allowed; install JARs/extensions on the server".into());
        }
    }
    let _catalog_name = if let Some(id) = &plan.catalog_connection_id {
        let c = connection(connections, id, &["iceberg_rest"])?;
        http_url(&c.endpoint)?;
        let name = required(c, "catalogName")?;
        identifier(name)?;
        required(c, "warehouse")?;
        let storage = connection(connections, required(c, "storageConnectionId")?, &["s3"])?;
        http_url(&storage.endpoint)?;
        required(storage, "region")?;
        if !matches!(required(storage, "pathStyleAccess")?, "true" | "false") {
            return Err("pathStyleAccess must be true or false".into());
        }
        Some(name)
    } else {
        None
    };
    if plan.steps.is_empty() || plan.steps.len() > 1000 {
        return Err("plan must have 1..1000 steps".into());
    }
    let mut views = HashSet::new();
    let mut nodes = HashSet::new();
    let mut writes = false;
    let context = crate::strategy::StrategyValidation {
        connections,
        catalog_connection_id: plan.catalog_connection_id.as_deref(),
    };
    for step in &plan.steps {
        if !nodes.insert(&step.node_id) {
            return Err("duplicate plan node id".into());
        }
        match &step.operation {
            Operation::Trigger => (),
            Operation::Source {
                strategy,
                config,
                view,
            } => {
                registry.source(strategy)?.validate(config, &context)?;
                identifier(view)?;
                if !views.insert(view.as_str()) {
                    return Err("duplicate view".into());
                }
            }
            Operation::SqlView { sql, view } => {
                select_only(sql)?;
                identifier(view)?;
                if !views.insert(view.as_str()) {
                    return Err("duplicate view".into());
                }
            }
            Operation::Preview { source_view, limit } => {
                identifier(source_view)?;
                if !(1..=100).contains(limit) || !views.contains(source_view.as_str()) {
                    return Err("preview requires an existing view and limit 1..100".into());
                }
            }
            Operation::Sink {
                strategy,
                config,
                source_view,
            } => {
                identifier(source_view)?;
                if !views.contains(source_view.as_str()) {
                    return Err("sink requires an existing view".into());
                }
                registry.sink(strategy)?.validate(config, &context)?;
                writes = true;
            }
            Operation::TrinoCheck {
                connection_id,
                table,
                ..
            } => {
                let c = connection(connections, connection_id, &["trino"])?;
                http_url(&c.endpoint)?;
                required(c, "user")?;
                path(table, 3, 3, '"')?;
            }
        }
    }
    if writes != plan.requires_write {
        return Err("plan requiresWrite disagrees with write operations".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::tests::{conn, plan};
    use lakehouse_core::{Operation, PlanStep};
    #[test]
    fn refuses_unbounded_previews_unsafe_identifiers_and_unconfirmed_writes() {
        let cs = vec![conn("spark", "spark", "sc://127.0.0.1:15002", &[])];
        for op in [
            Operation::Preview {
                source_view: "source".into(),
                limit: 101,
            },
            Operation::Preview {
                source_view: "source;DROP TABLE x".into(),
                limit: 10,
            },
            Operation::Source {
                strategy: "sample_source".into(),
                config: serde_json::json!({"start":0,"end":10,"partitions":0}),
                view: "source".into(),
            },
            Operation::SqlView {
                sql: "DROP TABLE lake.x.y".into(),
                view: "source".into(),
            },
            Operation::Sink {
                strategy: "iceberg_sink".into(),
                source_view: "source".into(),
                config: serde_json::json!({"table":"lake.x.y","mode":"append","keys":[]}),
            },
        ] {
            let mut p = plan();
            p.catalog_connection_id = None;
            p.steps.push(PlanStep {
                node_id: "bad".into(),
                label: "bad".into(),
                operation: op,
            });
            assert!(
                validate_plan(&p, &cs, &crate::default_registry().unwrap()).is_err(),
                "unsafe operation accepted: {:?}",
                p.steps
            );
        }
    }
}
