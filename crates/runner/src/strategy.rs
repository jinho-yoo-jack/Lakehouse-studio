//! Object-safe extension contracts. Strategies are trusted application code,
//! registered at startup, never user-supplied code or dynamic libraries.
use lakehouse_core::Connection;
use serde_json::Value;
use spark_connect_proto::{Command, Relation};
use std::{collections::BTreeMap, sync::Arc};

/// Read-only configuration boundary used before opening an engine connection.
pub struct StrategyValidation<'a> {
    pub connections: &'a [Connection],
    pub catalog_connection_id: Option<&'a str>,
}

/// Narrow Spark port: strategies build plans; the adapter owns transport,
/// timeouts, secret lookup, and resource release.
pub trait SourceContext {
    fn connection(&self, id: &str) -> Result<&Connection, String>;
    fn secret(&self, connection_id: &str, key: &str) -> Option<&str>;
    fn create_view(&mut self, view: &str, relation: Relation) -> Result<(), String>;
}

pub trait SinkContext {
    fn command(&mut self, command: Command) -> Result<(), String>;
}

pub trait SourceStrategy: Send + Sync {
    /// Declare connection dependencies before any secret resolution or I/O.
    fn connection_ids(&self, _config: &Value) -> Result<Vec<String>, String> {
        Ok(vec![])
    }
    fn validate(&self, config: &Value, context: &StrategyValidation<'_>) -> Result<(), String>;
    fn read(
        &self,
        config: &Value,
        view: &str,
        context: &mut dyn SourceContext,
    ) -> Result<(), String>;
}

pub trait SinkStrategy: Send + Sync {
    /// Catalog/storage dependencies in workflow settings are included separately.
    fn connection_ids(&self, _config: &Value) -> Result<Vec<String>, String> {
        Ok(vec![])
    }
    fn validate(&self, config: &Value, context: &StrategyValidation<'_>) -> Result<(), String>;
    fn write(
        &self,
        config: &Value,
        source_view: &str,
        context: &mut dyn SinkContext,
    ) -> Result<(), String>;
}

#[derive(Clone, Default)]
pub struct StrategyRegistry {
    sources: BTreeMap<String, Arc<dyn SourceStrategy>>,
    sinks: BTreeMap<String, Arc<dyn SinkStrategy>>,
}
impl StrategyRegistry {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn register_source(
        &mut self,
        id: impl Into<String>,
        strategy: Arc<dyn SourceStrategy>,
    ) -> Result<(), String> {
        let id = id.into();
        crate::validation::identifier(&id)?;
        if self.sources.contains_key(&id) || self.sinks.contains_key(&id) {
            return Err("duplicate strategy id".into());
        }
        self.sources.insert(id, strategy);
        Ok(())
    }
    pub fn register_sink(
        &mut self,
        id: impl Into<String>,
        strategy: Arc<dyn SinkStrategy>,
    ) -> Result<(), String> {
        let id = id.into();
        crate::validation::identifier(&id)?;
        if self.sources.contains_key(&id) || self.sinks.contains_key(&id) {
            return Err("duplicate strategy id".into());
        }
        self.sinks.insert(id, strategy);
        Ok(())
    }
    pub fn source(&self, id: &str) -> Result<&dyn SourceStrategy, String> {
        self.sources
            .get(id)
            .map(AsRef::as_ref)
            .ok_or_else(|| "unknown source strategy".into())
    }
    pub fn sink(&self, id: &str) -> Result<&dyn SinkStrategy, String> {
        self.sinks
            .get(id)
            .map(AsRef::as_ref)
            .ok_or_else(|| "unknown sink strategy".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    struct Custom;
    impl SourceStrategy for Custom {
        fn validate(&self, _: &Value, _: &StrategyValidation<'_>) -> Result<(), String> {
            Ok(())
        }
        fn read(
            &self,
            _: &Value,
            view: &str,
            context: &mut dyn SourceContext,
        ) -> Result<(), String> {
            context.create_view(view, spark_connect::plan::range(10, 13, 1).to_proto())
        }
    }
    struct Synthetic {
        seen: bool,
    }
    impl SourceContext for Synthetic {
        fn connection(&self, _: &str) -> Result<&Connection, String> {
            Err("no fixture connection".into())
        }
        fn secret(&self, _: &str, _: &str) -> Option<&str> {
            None
        }
        fn create_view(&mut self, view: &str, _: Relation) -> Result<(), String> {
            assert_eq!(view, "custom_view");
            self.seen = true;
            Ok(())
        }
    }
    #[test]
    fn custom_source_registers_without_connector_switch_and_duplicate_is_rejected() {
        let mut registry = StrategyRegistry::new();
        registry
            .register_source("custom_source", Arc::new(Custom))
            .unwrap();
        let mut context = Synthetic { seen: false };
        registry
            .source("custom_source")
            .unwrap()
            .read(&Value::Null, "custom_view", &mut context)
            .unwrap();
        assert!(context.seen);
        assert!(registry
            .register_source("custom_source", Arc::new(Custom))
            .is_err());
        assert!(registry.source("unknown").is_err());
    }
}
