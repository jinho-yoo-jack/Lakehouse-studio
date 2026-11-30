use crate::{
    config::{connection, required},
    strategy::{SinkContext, SinkStrategy, SourceContext, SourceStrategy, StrategyValidation},
    validation::{identifier, path},
};
use serde::Deserialize;
use serde_json::Value;
use spark_connect_proto as proto;

pub struct SampleSource;
pub struct JdbcSource;
pub struct IcebergSink;

fn parse<T: serde::de::DeserializeOwned>(value: &Value) -> Result<T, String> {
    serde_json::from_value(value.clone())
        .map_err(|_| "invalid strategy configuration fields/types".into())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SampleConfig {
    start: i64,
    end: i64,
    partitions: u32,
}
impl SampleConfig {
    fn parse(value: &Value) -> Result<Self, String> {
        let c: Self = parse(value)?;
        if c.start >= c.end || c.partitions == 0 || c.partitions > 1024 {
            return Err("range requires start < end and 1..1024 partitions".into());
        }
        Ok(c)
    }
}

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
impl JdbcConfig {
    fn parse(value: &Value) -> Result<Self, String> {
        let c: Self = parse(value)?;
        path(&c.table, 1, 2, '`')?;
        match (
            &c.partition_column,
            c.lower_bound,
            c.upper_bound,
            c.num_partitions,
        ) {
            (None, None, None, None) => (),
            (Some(column), Some(lower), Some(upper), Some(n))
                if lower < upper && (1..=1024).contains(&n) =>
            {
                identifier(column)?
            }
            _ => return Err(
                "JDBC partition column/bounds/count must be supplied together with valid bounds"
                    .into(),
            ),
        }
        Ok(c)
    }
}

fn validate_jdbc(c: &lakehouse_core::Connection) -> Result<(), String> {
    if !lakehouse_core::valid_jdbc_endpoint(&c.kind, &c.endpoint) {
        return Err(
            "JDBC URL must contain only a plain host, optional port, and database name".into(),
        );
    }
    required(c, "user")?;
    if !c.secret_refs.contains_key("password") {
        return Err("JDBC requires secretRefs.password".into());
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IcebergConfig {
    table: String,
    mode: String,
    #[serde(default)]
    keys: Vec<String>,
}
impl IcebergConfig {
    fn parse(value: &Value) -> Result<Self, String> {
        let c: Self = parse(value)?;
        path(&c.table, 3, 3, '`')?;
        if !matches!(c.mode.as_str(), "create" | "append" | "merge")
            || (c.mode == "merge" && c.keys.is_empty())
        {
            return Err("Iceberg supports create/append/merge only; merge requires keys".into());
        }
        let mut unique = std::collections::HashSet::new();
        for key in &c.keys {
            identifier(key)?;
            if !unique.insert(key) {
                return Err("duplicate merge key".into());
            }
        }
        Ok(c)
    }
}

impl SourceStrategy for SampleSource {
    fn validate(&self, config: &Value, _: &StrategyValidation<'_>) -> Result<(), String> {
        SampleConfig::parse(config).map(|_| ())
    }
    fn read(
        &self,
        config: &Value,
        view: &str,
        context: &mut dyn SourceContext,
    ) -> Result<(), String> {
        identifier(view)?;
        let c = SampleConfig::parse(config)?;
        context.create_view(
            view,
            spark_connect::plan::range_with_partitions(c.start, c.end, 1, c.partitions as i32)
                .to_proto(),
        )
    }
}
impl SourceStrategy for JdbcSource {
    fn connection_ids(&self, config: &Value) -> Result<Vec<String>, String> {
        Ok(vec![JdbcConfig::parse(config)?.connection_id])
    }
    fn validate(&self, config: &Value, context: &StrategyValidation<'_>) -> Result<(), String> {
        let c = JdbcConfig::parse(config)?;
        validate_jdbc(connection(
            context.connections,
            &c.connection_id,
            &["postgres", "mysql"],
        )?)
    }
    fn read(
        &self,
        config: &Value,
        view: &str,
        context: &mut dyn SourceContext,
    ) -> Result<(), String> {
        identifier(view)?;
        let cfg = JdbcConfig::parse(config)?;
        let c = context.connection(&cfg.connection_id)?;
        validate_jdbc(c)?;
        let password = context
            .secret(&cfg.connection_id, "password")
            .ok_or("JDBC password secret is missing")?;
        let driver =
            c.config
                .get("driver")
                .map(String::as_str)
                .unwrap_or(if c.kind == "postgres" {
                    "org.postgresql.Driver"
                } else {
                    "com.mysql.cj.jdbc.Driver"
                });
        let mut options = std::collections::HashMap::from([
            ("url".into(), c.endpoint.clone()),
            ("dbtable".into(), cfg.table),
            ("user".into(), required(c, "user")?.into()),
            ("password".into(), password.into()),
            ("driver".into(), driver.into()),
        ]);
        if let (Some(col), Some(lo), Some(hi), Some(n)) = (
            cfg.partition_column,
            cfg.lower_bound,
            cfg.upper_bound,
            cfg.num_partitions,
        ) {
            options.extend([
                ("partitionColumn".into(), col),
                ("lowerBound".into(), lo.to_string()),
                ("upperBound".into(), hi.to_string()),
                ("numPartitions".into(), n.to_string()),
            ]);
        }
        let plan = spark_connect::plan::LogicalPlan::Read {
            read_type: spark_connect::readwriter::ReadType::DataSource {
                format: Some("jdbc".into()),
                schema: None,
                options,
                paths: vec![],
                predicates: vec![],
                source_name: None,
            },
            is_streaming: false,
        };
        context.create_view(view, plan.to_proto())
    }
}
impl SinkStrategy for IcebergSink {
    fn validate(&self, config: &Value, context: &StrategyValidation<'_>) -> Result<(), String> {
        let c = IcebergConfig::parse(config)?;
        let catalog = connection(
            context.connections,
            context
                .catalog_connection_id
                .ok_or("Iceberg sink requires catalogConnectionId")?,
            &["iceberg_rest"],
        )?;
        if Some(required(catalog, "catalogName")?) != c.table.split('.').next() {
            return Err("Iceberg table catalog does not match catalogName".into());
        }
        Ok(())
    }
    fn write(
        &self,
        config: &Value,
        source_view: &str,
        context: &mut dyn SinkContext,
    ) -> Result<(), String> {
        identifier(source_view)?;
        let c = IcebergConfig::parse(config)?;
        let table = path(&c.table, 3, 3, '`')?;
        let command_type = if c.mode == "merge" {
            let on = c
                .keys
                .iter()
                .map(|k| format!("t.`{k}` = s.`{k}`"))
                .collect::<Vec<_>>()
                .join(" AND ");
            let sql = format!("MERGE INTO {table} AS t USING `{source_view}` AS s ON {on} WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *");
            proto::command::CommandType::SqlCommand(proto::SqlCommand {
                input: Some(spark_connect::plan::sql(sql).to_proto()),
                ..Default::default()
            })
        } else {
            proto::command::CommandType::WriteOperationV2(proto::WriteOperationV2 {
                input: Some(
                    spark_connect::plan::sql(format!("SELECT * FROM `{source_view}`")).to_proto(),
                ),
                table_name: table,
                provider: (c.mode == "create").then(|| "iceberg".into()),
                mode: if c.mode == "create" {
                    proto::write_operation_v2::Mode::Create as i32
                } else {
                    proto::write_operation_v2::Mode::Append as i32
                },
                ..Default::default()
            })
        };
        context.command(proto::Command {
            command_type: Some(command_type),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::tests::conn;
    use lakehouse_core::Connection;
    use serde_json::json;
    struct Synthetic {
        db: Connection,
        views: Vec<proto::Relation>,
        commands: Vec<proto::Command>,
    }
    impl SourceContext for Synthetic {
        fn connection(&self, _: &str) -> Result<&Connection, String> {
            Ok(&self.db)
        }
        fn secret(&self, _: &str, _: &str) -> Option<&str> {
            Some("synthetic-password")
        }
        fn create_view(&mut self, _: &str, relation: proto::Relation) -> Result<(), String> {
            self.views.push(relation);
            Ok(())
        }
    }
    impl SinkContext for Synthetic {
        fn command(&mut self, command: proto::Command) -> Result<(), String> {
            self.commands.push(command);
            Ok(())
        }
    }
    #[test]
    fn builtins_build_server_side_range_jdbc_and_non_overwriting_iceberg_commands() {
        let mut ctx = Synthetic {
            db: conn(
                "db",
                "postgres",
                "jdbc:postgresql://localhost/fixture",
                &[("user", "fixture")],
            ),
            views: vec![],
            commands: vec![],
        };
        ctx.db
            .secret_refs
            .insert("password".into(), "LH_SECRET_FIXTURE".into());
        SampleSource
            .read(&json!({"start":2,"end":8,"partitions":2}), "src", &mut ctx)
            .unwrap();
        assert_eq!(ctx.views.len(), 1);
        assert!(
            matches!(&ctx.views[0].rel_type, Some(proto::relation::RelType::Range(r)) if r.start == Some(2) && r.end == 8 && r.num_partitions == Some(2))
        );
        JdbcSource.read(&json!({"connectionId":"db","table":"public.orders","partitionColumn":"id","lowerBound":0,"upperBound":100,"numPartitions":2}), "jdbc", &mut ctx).unwrap();
        let Some(proto::relation::RelType::Read(read)) = &ctx.views[1].rel_type else {
            panic!("expected read plan")
        };
        let Some(proto::read::ReadType::DataSource(ds)) = &read.read_type else {
            panic!("expected data source")
        };
        assert_eq!(ds.format.as_deref(), Some("jdbc"));
        assert_eq!(ds.options["password"], "synthetic-password");
        assert_eq!(ds.options["partitionColumn"], "id");
        assert_eq!(ds.options["driver"], "org.postgresql.Driver");
        for mode in ["create", "append", "merge"] {
            IcebergSink
                .write(
                    &json!({"table":"lake.default.orders","mode":mode,"keys":["id"]}),
                    "src",
                    &mut ctx,
                )
                .unwrap();
        }
        assert_eq!(ctx.commands.len(), 3);
        assert!(
            matches!(&ctx.commands[0].command_type, Some(proto::command::CommandType::WriteOperationV2(w)) if w.mode == proto::write_operation_v2::Mode::Create as i32)
        );
        assert!(
            matches!(&ctx.commands[1].command_type, Some(proto::command::CommandType::WriteOperationV2(w)) if w.mode == proto::write_operation_v2::Mode::Append as i32)
        );
        assert!(matches!(
            &ctx.commands[2].command_type,
            Some(proto::command::CommandType::SqlCommand(_))
        ));
        assert!(SampleSource
            .read(&json!({"start":0,"end":8,"partitions":0}), "src", &mut ctx)
            .is_err());
        assert!(JdbcSource
            .read(
                &json!({"connectionId":"db","table":"public.orders","numPartitions":2}),
                "jdbc",
                &mut ctx
            )
            .is_err());
        assert!(IcebergSink
            .write(
                &json!({"table":"lake.default.orders","mode":"overwrite"}),
                "src",
                &mut ctx
            )
            .is_err());
    }

    #[test]
    fn jdbc_rejects_driver_address_property_and_multi_host_syntax() {
        let mut db = conn(
            "db",
            "mysql",
            "jdbc:mysql://(host=127.0.0.1,port=3306,allowLoadLocalInfile=true)/db",
            &[("user", "reader")],
        );
        db.secret_refs
            .insert("password".into(), "LH_SECRET_DB_PASSWORD".into());
        assert!(validate_jdbc(&db).is_err());
        db.endpoint = "jdbc:mysql://db1:3306,db2:3306/db".into();
        assert!(validate_jdbc(&db).is_err());
        db.endpoint = "jdbc:mysql://127.0.0.1:3306/db".into();
        assert!(validate_jdbc(&db).is_ok());
    }
}
