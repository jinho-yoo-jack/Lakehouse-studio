use crate::{
    config::{self, Config},
    strategies::{default_registry, DefinitionContext, DefinitionRegistry},
    Connection, Node, ValidationIssue, ValidationResult, Workflow,
};
use std::collections::BTreeMap;

pub(crate) enum NodeConfig {
    Source,
    Sink,
    Transform(Config),
}

pub(crate) struct Prepared<'a> {
    pub nodes: BTreeMap<&'a str, (&'a Node, NodeConfig)>,
    pub order: Vec<&'a str>,
    pub warnings: Vec<ValidationIssue>,
}

pub(crate) fn issue(node: Option<&str>, code: &str, message: &str) -> ValidationIssue {
    ValidationIssue {
        node_id: node.map(str::to_owned),
        code: code.into(),
        message: message.into(),
    }
}

pub(crate) fn prepare<'a>(
    workflow: &'a Workflow,
    connections: &[Connection],
    registry: &DefinitionRegistry,
) -> Result<Prepared<'a>, Vec<ValidationIssue>> {
    let (order, mut errors) = match crate::graph::order(workflow, registry) {
        Ok(order) => (order, vec![]),
        Err(errors) => (vec![], errors),
    };
    let mut nodes = BTreeMap::new();
    let mut warnings = vec![];
    let mut connection_ids = std::collections::BTreeSet::new();
    if connections
        .iter()
        .any(|c| !connection_ids.insert(c.id.as_str()))
    {
        errors.push(issue(
            None,
            "duplicate_connection",
            "Connection IDs must be unique.",
        ));
    }
    if let Err(error) = crate::connections::resolve(
        connections,
        &workflow.settings.spark_connection_id,
        &["spark"],
        None,
    ) {
        errors.push(error);
    }
    let context = DefinitionContext {
        workflow,
        connections,
    };
    for node in &workflow.nodes {
        let definition = if let Some(source) = registry.source(&node.kind) {
            Some((NodeConfig::Source, source.validate(node, &context)))
        } else {
            registry
                .sink(&node.kind)
                .map(|sink| (NodeConfig::Sink, sink.validate(node, &context)))
        };
        if let Some((config, result)) = definition {
            if !result.valid && result.errors.is_empty() {
                errors.push(issue(
                    Some(&node.id),
                    "invalid_config",
                    "Strategy rejected configuration.",
                ));
            }
            errors.extend(result.errors);
            warnings.extend(result.warnings);
            nodes.insert(node.id.as_str(), (node, config));
            continue;
        }
        if !crate::node_types::TRANSFORMS
            .iter()
            .any(|(kind, ..)| *kind == node.kind)
        {
            errors.push(issue(
                Some(&node.id),
                "unknown_strategy",
                "Unknown node type or unregistered source/sink strategy.",
            ));
            continue;
        }
        match config::parse(node) {
            Ok(config) => {
                if let Config::Join { on, .. } = &config {
                    let shared_keys = on
                        .iter()
                        .all(|key| key.left.eq_ignore_ascii_case(&key.right));
                    if !shared_keys
                        && on.iter().any(|left| {
                            on.iter()
                                .any(|right| left.left.eq_ignore_ascii_case(&right.right))
                        })
                    {
                        errors.push(issue(
                            Some(&node.id),
                            "ambiguous_join_columns",
                            "Mixed join keys would produce duplicate column names; rename input columns before joining.",
                        ));
                    }
                }
                if let Config::TrinoCheck {
                    connection_id,
                    table,
                    ..
                } = &config
                {
                    if let Err(error) = crate::verification::validate_check(
                        node,
                        connection_id,
                        table,
                        workflow,
                        connections,
                        registry,
                    ) {
                        errors.push(error);
                    }
                }
                nodes.insert(node.id.as_str(), (node, NodeConfig::Transform(config)));
            }
            Err(()) => errors.push(issue(
                Some(&node.id),
                "invalid_config",
                "Unsupported node kind or invalid configuration.",
            )),
        }
    }
    if !errors.is_empty() {
        return Err(errors);
    }
    warnings.sort_by(|a, b| a.node_id.cmp(&b.node_id));
    Ok(Prepared {
        nodes,
        order,
        warnings,
    })
}

/// Validate a workflow without contacting engines or resolving secret references.
pub fn validate(workflow: &Workflow, connections: &[Connection]) -> ValidationResult {
    validate_with_registry(workflow, connections, &default_registry())
}

pub fn validate_with_registry(
    workflow: &Workflow,
    connections: &[Connection],
    registry: &DefinitionRegistry,
) -> ValidationResult {
    match prepare(workflow, connections, registry) {
        Ok(prepared) => ValidationResult {
            valid: true,
            errors: vec![],
            warnings: prepared.warnings,
        },
        Err(errors) => ValidationResult {
            valid: false,
            errors,
            warnings: vec![],
        },
    }
}
