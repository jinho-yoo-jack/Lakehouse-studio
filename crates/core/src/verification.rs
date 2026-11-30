use crate::{
    config::identifier, connections::resolve, validation::issue, Connection, DefinitionRegistry,
    Node, ValidationIssue, Workflow,
};

pub(crate) fn validate_check(
    node: &Node,
    connection_id: &str,
    table: &str,
    workflow: &Workflow,
    connections: &[Connection],
    registry: &DefinitionRegistry,
) -> Result<(), ValidationIssue> {
    let connection = resolve(connections, connection_id, &["trino"], Some(&node.id))?;
    if !connection.config.get("user").is_some_and(|s| !s.is_empty())
        || !connection
            .config
            .get("catalog")
            .is_some_and(|s| identifier(s))
        || !connection
            .config
            .get("schema")
            .is_some_and(|s| identifier(s))
        || !connection
            .config
            .keys()
            .all(|k| matches!(k.as_str(), "user" | "catalog" | "schema"))
        || !connection.secret_refs.keys().all(|k| k == "password")
    {
        return Err(issue(Some(&node.id), "invalid_connection", "Trino requires user, identifier catalog/schema and optional password secret reference."));
    }
    let upstream = workflow
        .edges
        .iter()
        .find(|e| e.target == node.id)
        .and_then(|e| workflow.nodes.iter().find(|n| n.id == e.source));
    let output_table =
        upstream.and_then(|n| registry.sink(&n.kind).and_then(|s| s.output_table(n)));
    if output_table.as_deref() != Some(table) {
        return Err(issue(
            Some(&node.id),
            "invalid_check",
            "Trino check must count the table declared by its direct upstream sink.",
        ));
    }
    Ok(())
}
