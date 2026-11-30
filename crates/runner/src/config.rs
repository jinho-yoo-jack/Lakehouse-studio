use crate::secrets::Secrets;
use lakehouse_core::{Connection, ExecutionPlan};
use std::collections::BTreeMap;

pub(crate) fn used_connections(
    plan: &ExecutionPlan,
    connections: &[Connection],
    registry: &crate::strategy::StrategyRegistry,
) -> Result<Vec<Connection>, String> {
    use lakehouse_core::Operation;
    let mut ids = std::collections::BTreeSet::from([plan.spark_connection_id.clone()]);
    if let Some(id) = &plan.catalog_connection_id {
        ids.insert(id.clone());
        let catalog = connection(connections, id, &["iceberg_rest"])?;
        ids.insert(required(catalog, "storageConnectionId")?.into());
    }
    for step in &plan.steps {
        match &step.operation {
            Operation::Source {
                strategy, config, ..
            } => ids.extend(registry.source(strategy)?.connection_ids(config)?),
            Operation::Sink {
                strategy, config, ..
            } => ids.extend(registry.sink(strategy)?.connection_ids(config)?),
            Operation::TrinoCheck { connection_id, .. } => {
                ids.insert(connection_id.clone());
            }
            _ => (),
        }
    }
    ids.iter()
        .map(|id| {
            connections
                .iter()
                .find(|c| &c.id == id)
                .cloned()
                .ok_or_else(|| "strategy references a missing connection".into())
        })
        .collect()
}

pub(crate) fn connection<'a>(
    connections: &'a [Connection],
    id: &str,
    kinds: &[&str],
) -> Result<&'a Connection, String> {
    connections
        .iter()
        .find(|c| c.id == id && kinds.contains(&c.kind.as_str()))
        .ok_or_else(|| "required connection is missing or has an incorrect kind".into())
}

pub(crate) fn required<'a>(c: &'a Connection, key: &str) -> Result<&'a str, String> {
    c.config
        .get(key)
        .map(String::as_str)
        .filter(|v| !v.is_empty())
        .ok_or_else(|| format!("connection requires config field {key}"))
}

pub(crate) fn spark_settings(
    plan: &ExecutionPlan,
    connections: &[Connection],
    secrets: &Secrets,
) -> Result<BTreeMap<String, String>, String> {
    let spark = connection(connections, &plan.spark_connection_id, &["spark"])?;
    let mut settings = spark.config.clone();
    for key in spark.secret_refs.keys() {
        if let Some(value) = secrets.get(spark, key) {
            settings.insert(key.clone(), value.into());
        }
    }
    if let Some(id) = &plan.catalog_connection_id {
        let catalog = connection(connections, id, &["iceberg_rest"])?;
        let name = required(catalog, "catalogName")?;
        let prefix = format!("spark.sql.catalog.{name}");
        settings.insert(
            prefix.clone(),
            "org.apache.iceberg.spark.SparkCatalog".into(),
        );
        for (key, value) in [
            ("type", "rest"),
            ("uri", &catalog.endpoint),
            ("warehouse", required(catalog, "warehouse")?),
            ("io-impl", "org.apache.iceberg.aws.s3.S3FileIO"),
        ] {
            settings.insert(format!("{prefix}.{key}"), value.into());
        }
        if let Some(token) = secrets.get(catalog, "token") {
            settings.insert(format!("{prefix}.token"), token.into());
        }
        let storage = connection(
            connections,
            required(catalog, "storageConnectionId")?,
            &["s3"],
        )?;
        for (key, value) in [
            ("s3.endpoint", storage.endpoint.as_str()),
            ("client.region", required(storage, "region")?),
            (
                "s3.path-style-access",
                required(storage, "pathStyleAccess")?,
            ),
        ] {
            settings.insert(format!("{prefix}.{key}"), value.into());
        }
        for (key, target) in [
            ("accessKeyId", "s3.access-key-id"),
            ("secretAccessKey", "s3.secret-access-key"),
        ] {
            let value = secrets.get(storage, key).ok_or_else(|| {
                format!("S3 requires secretRefs.{key}; ambient credentials are not used")
            })?;
            settings.insert(format!("{prefix}.{target}"), value.into());
        }
    }
    Ok(settings)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    pub(crate) fn conn(id: &str, kind: &str, endpoint: &str, pairs: &[(&str, &str)]) -> Connection {
        Connection {
            id: id.into(),
            name: id.into(),
            kind: kind.into(),
            endpoint: endpoint.into(),
            config: pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            secret_refs: BTreeMap::new(),
        }
    }
    pub(crate) fn plan() -> ExecutionPlan {
        ExecutionPlan {
            workflow_id: "fixture".into(),
            revision: 1,
            spark_connection_id: "spark".into(),
            catalog_connection_id: Some("catalog".into()),
            requires_write: false,
            steps: vec![],
            sql: vec![],
            warnings: vec![],
        }
    }
    #[test]
    fn maps_lakekeeper_and_ceph_s3fileio_without_static_extensions() {
        let spark = conn(
            "spark",
            "spark",
            "sc://127.0.0.1:15002",
            &[("spark.sql.shuffle.partitions", "2")],
        );
        let mut catalog = conn(
            "catalog",
            "iceberg_rest",
            "http://localhost:8181/catalog",
            &[
                ("catalogName", "lake"),
                ("warehouse", "fixture-warehouse"),
                ("storageConnectionId", "ceph"),
            ],
        );
        catalog
            .secret_refs
            .insert("token".into(), "LH_SECRET_TEST_TOKEN".into());
        let mut storage = conn(
            "ceph",
            "s3",
            "http://localhost:9000",
            &[("region", "us-east-1"), ("pathStyleAccess", "true")],
        );
        storage
            .secret_refs
            .insert("accessKeyId".into(), "LH_SECRET_TEST_ACCESS".into());
        storage
            .secret_refs
            .insert("secretAccessKey".into(), "LH_SECRET_TEST_SECRET".into());
        let cs = vec![spark, catalog, storage];
        let secrets = Secrets::resolve(&cs, |name| Some(format!("synthetic-{name}"))).unwrap();
        let settings = spark_settings(&plan(), &cs, &secrets).unwrap();
        assert_eq!(
            settings.get("spark.sql.catalog.lake").map(String::as_str),
            Some("org.apache.iceberg.spark.SparkCatalog")
        );
        assert_eq!(settings["spark.sql.catalog.lake.type"], "rest");
        assert_eq!(
            settings["spark.sql.catalog.lake.uri"],
            "http://localhost:8181/catalog"
        );
        assert_eq!(
            settings["spark.sql.catalog.lake.warehouse"],
            "fixture-warehouse"
        );
        assert_eq!(
            settings["spark.sql.catalog.lake.io-impl"],
            "org.apache.iceberg.aws.s3.S3FileIO"
        );
        assert_eq!(
            settings["spark.sql.catalog.lake.s3.endpoint"],
            "http://localhost:9000"
        );
        assert_eq!(
            settings["spark.sql.catalog.lake.s3.access-key-id"],
            "synthetic-LH_SECRET_TEST_ACCESS"
        );
        assert_eq!(
            settings["spark.sql.catalog.lake.s3.secret-access-key"],
            "synthetic-LH_SECRET_TEST_SECRET"
        );
        assert_eq!(
            settings["spark.sql.catalog.lake.token"],
            "synthetic-LH_SECRET_TEST_TOKEN"
        );
        assert_eq!(
            settings["spark.sql.catalog.lake.client.region"],
            "us-east-1"
        );
        assert_eq!(
            settings["spark.sql.catalog.lake.s3.path-style-access"],
            "true"
        );
        assert!(!settings.contains_key("spark.sql.extensions"));
    }
}
