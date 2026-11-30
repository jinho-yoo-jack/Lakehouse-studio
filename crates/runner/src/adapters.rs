use crate::{
    engine::{Executor, StepOutput},
    secrets::Secrets,
    spark::SparkAdapter,
    strategy::{SinkContext, SourceContext, StrategyRegistry},
};
use lakehouse_core::{Connection, Operation};
use spark_connect_proto::{Command, Relation};
use std::{sync::atomic::AtomicBool, time::Duration};

pub(crate) struct RegistryExecutor<'a> {
    pub spark: SparkAdapter,
    pub connections: &'a [Connection],
    pub secrets: &'a Secrets,
    pub registry: &'a StrategyRegistry,
    pub cancel: &'a AtomicBool,
}

impl SourceContext for RegistryExecutor<'_> {
    fn connection(&self, id: &str) -> Result<&Connection, String> {
        self.connections
            .iter()
            .find(|c| c.id == id)
            .ok_or_else(|| "strategy connection is missing".into())
    }
    fn secret(&self, connection_id: &str, key: &str) -> Option<&str> {
        self.connection(connection_id)
            .ok()
            .and_then(|c| self.secrets.get(c, key))
    }
    fn create_view(&mut self, view: &str, relation: Relation) -> Result<(), String> {
        self.spark.create_view(view, relation)
    }
}
impl SinkContext for RegistryExecutor<'_> {
    fn command(&mut self, command: Command) -> Result<(), String> {
        self.spark.command(command)
    }
}
impl Executor for RegistryExecutor<'_> {
    fn execute(&mut self, operation: &Operation) -> Result<StepOutput, String> {
        let mut output = StepOutput::default();
        match operation {
            Operation::Trigger => (),
            Operation::Source {
                strategy,
                view,
                config,
            } => self.registry.source(strategy)?.read(config, view, self)?,
            Operation::Sink {
                strategy,
                source_view,
                config,
            } => self
                .registry
                .sink(strategy)?
                .write(config, source_view, self)?,
            Operation::SqlView { sql, view } => self
                .spark
                .create_view(view, spark_connect::plan::sql(sql).to_proto())?,
            Operation::Preview { source_view, limit } => {
                output.preview = Some(self.spark.preview(source_view, *limit)?)
            }
            Operation::TrinoCheck {
                connection_id,
                table,
                ..
            } => {
                let c = crate::config::connection(self.connections, connection_id, &["trino"])?;
                output.count = Some(crate::trino::count(
                    c,
                    table,
                    self.secrets,
                    self.cancel,
                    Duration::from_secs(60),
                )?);
            }
        }
        Ok(output)
    }
    fn close(&mut self) -> Result<(), String> {
        self.spark.close()
    }
}
