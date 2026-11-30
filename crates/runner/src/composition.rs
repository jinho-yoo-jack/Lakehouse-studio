use crate::strategy::StrategyRegistry;
use std::sync::Arc;

/// The only built-in strategy registration site. Custom registries may be
/// assembled without modifying the executor or its operation dispatch.
pub fn default_registry() -> Result<StrategyRegistry, String> {
    let mut registry = StrategyRegistry::new();
    registry.register_source("sample_source", Arc::new(crate::builtins::SampleSource))?;
    registry.register_source("jdbc_source", Arc::new(crate::builtins::JdbcSource))?;
    registry.register_sink("iceberg_sink", Arc::new(crate::builtins::IcebergSink))?;
    Ok(registry)
}
