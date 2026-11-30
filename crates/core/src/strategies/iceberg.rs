use crate::{
    config::{identifier, path, unique},
    connections::resolve,
    sql::{quote, quote_path},
    validation::issue,
    DefinitionContext, DefinitionPlan, Node, NodeTypeInfo, SinkDefinition, ValidationIssue,
    ValidationResult,
};
use serde::Deserialize;

pub struct IcebergSinkDefinition;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IcebergConfig {
    table: String,
    mode: String,
    keys: Vec<String>,
}

fn parse(node: &Node) -> Result<IcebergConfig, Vec<ValidationIssue>> {
    serde_json::from_value::<IcebergConfig>(node.config.clone()).ok().filter(|c| path(&c.table, 3, 3) && matches!(c.mode.as_str(), "create" | "append" | "merge") && c.keys.len() <= 256 && (c.mode != "merge" || !c.keys.is_empty()) && c.keys.iter().all(|s| identifier(s)) && unique(c.keys.iter().map(String::as_str)))
        .ok_or_else(|| vec![issue(Some(&node.id), "invalid_config", "Iceberg requires catalog.namespace.table, create/append/merge mode and unique identifier keys; merge needs at least one key.")])
}

fn checked(
    node: &Node,
    context: &DefinitionContext<'_>,
) -> Result<IcebergConfig, Vec<ValidationIssue>> {
    let config = parse(node)?;
    let catalog_id = context
        .workflow
        .settings
        .catalog_connection_id
        .as_deref()
        .ok_or_else(|| {
            vec![issue(
                Some(&node.id),
                "missing_connection",
                "Iceberg sink requires catalogConnectionId.",
            )]
        })?;
    let catalog = resolve(
        context.connections,
        catalog_id,
        &["iceberg_rest"],
        Some(&node.id),
    )
    .map_err(|e| vec![e])?;
    let valid_catalog = catalog
        .config
        .get("catalogName")
        .is_some_and(|s| identifier(s) && config.table.split('.').next() == Some(s))
        && catalog
            .config
            .get("warehouse")
            .is_some_and(|s| !s.is_empty())
        && catalog.config.keys().all(|k| {
            matches!(
                k.as_str(),
                "catalogName" | "warehouse" | "storageConnectionId"
            )
        })
        && catalog.secret_refs.keys().all(|k| k == "token");
    if !valid_catalog {
        return Err(vec![issue(
            Some(&node.id),
            "invalid_connection",
            "Catalog name must match the table and warehouse must be configured.",
        )]);
    }
    let storage_id = catalog.config.get("storageConnectionId").ok_or_else(|| {
        vec![issue(
            Some(&node.id),
            "missing_connection",
            "Catalog requires storageConnectionId.",
        )]
    })?;
    let storage =
        resolve(context.connections, storage_id, &["s3"], Some(&node.id)).map_err(|e| vec![e])?;
    let valid_storage = storage.config.get("region").is_some_and(|s| !s.is_empty())
        && storage
            .config
            .get("pathStyleAccess")
            .is_some_and(|s| matches!(s.as_str(), "true" | "false"))
        && storage
            .config
            .keys()
            .all(|k| matches!(k.as_str(), "region" | "pathStyleAccess"))
        && ["accessKeyId", "secretAccessKey"]
            .iter()
            .all(|key| storage.secret_refs.contains_key(*key))
        && storage
            .secret_refs
            .keys()
            .all(|k| matches!(k.as_str(), "accessKeyId" | "secretAccessKey"));
    if !valid_storage {
        return Err(vec![issue(Some(&node.id), "invalid_connection", "S3 requires region, boolean pathStyleAccess and accessKeyId/secretAccessKey secret references.")]);
    }
    Ok(config)
}

impl SinkDefinition for IcebergSinkDefinition {
    fn kind(&self) -> &'static str {
        "iceberg_sink"
    }
    fn metadata(&self) -> NodeTypeInfo {
        super::info(
            self.kind(),
            "Iceberg 저장",
            "테이블을 생성하거나 데이터를 추가·병합합니다.",
            "sink",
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
        source_view: &str,
        context: &DefinitionContext<'_>,
    ) -> Result<DefinitionPlan, Vec<ValidationIssue>> {
        let config = checked(node, context)?;
        let table = quote_path(&config.table);
        let source = quote(source_view);
        let sql = match config.mode.as_str() {
            "create" => format!("CREATE TABLE {table} USING iceberg AS SELECT * FROM {source}"),
            "append" => format!("INSERT INTO {table} SELECT * FROM {source}"),
            "merge" => {
                let on = config
                    .keys
                    .iter()
                    .map(|key| format!("t.{} = s.{}", quote(key), quote(key)))
                    .collect::<Vec<_>>()
                    .join(" AND ");
                format!("MERGE INTO {table} AS t USING {source} AS s ON {on} WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
            }
            _ => {
                return Err(vec![issue(
                    Some(&node.id),
                    "invalid_config",
                    "Unsupported write mode.",
                )])
            }
        };
        Ok(DefinitionPlan {
            config: node.config.clone(),
            sql: vec![sql],
        })
    }
    fn output_table(&self, node: &Node) -> Option<String> {
        parse(node).ok().map(|c| c.table)
    }
}
