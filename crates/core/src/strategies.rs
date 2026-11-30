//! Trusted Rust extension points for source acquisition and final sink storage.
//! Strategies only define/compile plans here; execution belongs to the runner.
use crate::{Connection, Node, NodeTypeInfo, ValidationIssue, ValidationResult, Workflow};
use serde_json::Value;
use std::collections::BTreeMap;
mod iceberg;
mod jdbc;
mod sample;
pub use iceberg::IcebergSinkDefinition;
pub use jdbc::JdbcSourceDefinition;
pub use sample::SampleSourceDefinition;

pub fn default_registry() -> DefinitionRegistry {
    let mut registry = DefinitionRegistry::new();
    registry
        .sources
        .insert("sample_source".into(), Box::new(SampleSourceDefinition));
    registry
        .sources
        .insert("jdbc_source".into(), Box::new(JdbcSourceDefinition));
    registry
        .sinks
        .insert("iceberg_sink".into(), Box::new(IcebergSinkDefinition));
    registry
}

pub(crate) fn info(kind: &str, title: &str, description: &str, category: &str) -> NodeTypeInfo {
    NodeTypeInfo {
        kind: kind.into(),
        title: title.into(),
        description: description.into(),
        category: category.into(),
    }
}

pub struct DefinitionContext<'a> {
    pub workflow: &'a Workflow,
    pub connections: &'a [Connection],
}

pub struct DefinitionPlan {
    /// Same public config shape as the workflow node; never resolved credentials.
    pub config: Value,
    /// Plan-preview SQL, not execution evidence. JDBC reads may have no SQL text.
    pub sql: Vec<String>,
}

/// Pure, deterministic source planning. Implementations must not perform I/O or
/// resolve secrets. User JSON cannot register a strategy; registration is trusted Rust.
pub trait SourceDefinition: Send + Sync {
    fn kind(&self) -> &'static str;
    fn metadata(&self) -> NodeTypeInfo;
    fn validate(&self, node: &Node, context: &DefinitionContext<'_>) -> ValidationResult;
    fn compile(
        &self,
        node: &Node,
        view: &str,
        context: &DefinitionContext<'_>,
    ) -> Result<DefinitionPlan, Vec<ValidationIssue>>;
}

/// Pure sink planning, separate from source acquisition (interface segregation).
/// Every sink is a write requiring confirmation, including custom implementations.
pub trait SinkDefinition: Send + Sync {
    fn kind(&self) -> &'static str;
    fn metadata(&self) -> NodeTypeInfo;
    fn validate(&self, node: &Node, context: &DefinitionContext<'_>) -> ValidationResult;
    fn compile(
        &self,
        node: &Node,
        source_view: &str,
        context: &DefinitionContext<'_>,
    ) -> Result<DefinitionPlan, Vec<ValidationIssue>>;
    /// A table-producing sink may allow a subsequent structured row-count check.
    fn output_table(&self, _node: &Node) -> Option<String> {
        None
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("invalid or duplicate strategy identifier")]
pub struct RegistryError;

#[derive(Default)]
pub struct DefinitionRegistry {
    sources: BTreeMap<String, Box<dyn SourceDefinition>>,
    sinks: BTreeMap<String, Box<dyn SinkDefinition>>,
}

impl DefinitionRegistry {
    /// An empty registry. Use [`default_registry`] for the built-in composition.
    pub fn new() -> Self {
        Self::default()
    }
    pub fn register_source(
        &mut self,
        strategy: impl SourceDefinition + 'static,
    ) -> Result<(), RegistryError> {
        self.check_registration(strategy.kind(), &strategy.metadata())?;
        self.sources
            .insert(strategy.kind().into(), Box::new(strategy));
        Ok(())
    }
    pub fn register_sink(
        &mut self,
        strategy: impl SinkDefinition + 'static,
    ) -> Result<(), RegistryError> {
        self.check_registration(strategy.kind(), &strategy.metadata())?;
        self.sinks
            .insert(strategy.kind().into(), Box::new(strategy));
        Ok(())
    }
    pub fn source(&self, kind: &str) -> Option<&dyn SourceDefinition> {
        self.sources.get(kind).map(Box::as_ref)
    }
    pub fn sink(&self, kind: &str) -> Option<&dyn SinkDefinition> {
        self.sinks.get(kind).map(Box::as_ref)
    }
    pub fn metadata(&self) -> Vec<NodeTypeInfo> {
        self.sources
            .values()
            .map(|s| s.metadata())
            .chain(self.sinks.values().map(|s| s.metadata()))
            .collect()
    }
    fn check_registration(&self, kind: &str, metadata: &NodeTypeInfo) -> Result<(), RegistryError> {
        if !crate::config::identifier(kind)
            || metadata.kind != kind
            || self.sources.contains_key(kind)
            || self.sinks.contains_key(kind)
            || crate::node_types::TRANSFORMS
                .iter()
                .any(|(reserved, ..)| *reserved == kind)
        {
            Err(RegistryError)
        } else {
            Ok(())
        }
    }
}
