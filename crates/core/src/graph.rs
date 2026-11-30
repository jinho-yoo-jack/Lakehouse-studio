use crate::{validation::issue, DefinitionRegistry, ValidationIssue, Workflow};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) fn bounded_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 128 && !id.chars().any(char::is_control)
}

pub(crate) fn order<'a>(
    workflow: &'a Workflow,
    registry: &DefinitionRegistry,
) -> Result<Vec<&'a str>, Vec<ValidationIssue>> {
    let mut errors = vec![];
    let mut nodes = BTreeMap::new();
    if workflow.nodes.len() > 1024 || workflow.edges.len() > 4096 {
        return Err(vec![issue(
            None,
            "graph_limit",
            "Graph exceeds 1024 nodes or 4096 edges.",
        )]);
    }
    for node in &workflow.nodes {
        if !bounded_id(&node.id) {
            errors.push(issue(
                Some(&node.id),
                "invalid_id",
                "Node IDs must contain 1..128 bytes without control characters.",
            ));
        }
        if nodes.insert(node.id.as_str(), node).is_some() {
            errors.push(issue(
                Some(&node.id),
                "duplicate_node",
                "Node IDs must be unique.",
            ));
        }
    }
    let triggers: Vec<_> = nodes
        .values()
        .filter(|n| n.kind == "manual_trigger")
        .collect();
    if triggers.len() != 1 {
        errors.push(issue(
            None,
            "trigger_count",
            "Exactly one manual trigger is required.",
        ));
    }
    let terminal =
        |kind: &str| matches!(kind, "preview" | "trino_check") || registry.sink(kind).is_some();
    if !nodes.values().any(|n| terminal(&n.kind)) {
        errors.push(issue(
            None,
            "terminal_required",
            "At least one preview, registered sink or Trino check is required.",
        ));
    }
    let mut edge_ids = BTreeSet::new();
    let mut links = BTreeSet::new();
    let mut incoming: BTreeMap<&str, Vec<_>> = nodes.keys().map(|id| (*id, vec![])).collect();
    let mut outgoing: BTreeMap<&str, Vec<_>> = nodes.keys().map(|id| (*id, vec![])).collect();
    for edge in &workflow.edges {
        if !bounded_id(&edge.id) {
            errors.push(issue(
                None,
                "invalid_id",
                "Edge IDs must contain 1..128 bytes without control characters.",
            ));
        }
        if !edge_ids.insert(&edge.id)
            || !links.insert((&edge.source, &edge.target, &edge.target_handle))
        {
            errors.push(issue(
                Some(&edge.target),
                "duplicate_edge",
                "Edge IDs and connections must be unique.",
            ));
        }
        let (Some(source), Some(target)) = (
            nodes.get(edge.source.as_str()),
            nodes.get(edge.target.as_str()),
        ) else {
            errors.push(issue(
                None,
                "missing_node",
                "An edge references a missing node.",
            ));
            continue;
        };
        if let Some(edges) = incoming.get_mut(target.id.as_str()) {
            edges.push(edge);
        }
        if let Some(edges) = outgoing.get_mut(source.id.as_str()) {
            edges.push(edge);
        }
        let port_ok = if target.kind == "join" {
            matches!(edge.target_handle.as_deref(), Some("left" | "right"))
        } else {
            edge.target_handle.is_none()
        };
        if !port_ok {
            errors.push(issue(
                Some(&target.id),
                "wrong_port",
                "Only join inputs accept ports: left or right.",
            ));
        }
        let source_kind = source.kind.as_str();
        let target_kind = target.kind.as_str();
        let allowed = match target_kind {
            "manual_trigger" => false,
            _ if registry.source(target_kind).is_some() => source_kind == "manual_trigger",
            "trino_check" => registry
                .sink(source_kind)
                .is_some_and(|sink| sink.output_table(source).is_some()),
            _ => {
                !matches!(source_kind, "manual_trigger" | "preview" | "trino_check")
                    && registry.sink(source_kind).is_none()
            }
        };
        if !allowed {
            errors.push(issue(Some(&target.id), "invalid_input", "Incompatible node input: sources follow triggers; checks follow sinks; transforms consume data."));
        }
    }
    for (id, node) in &nodes {
        let edges = &incoming[id];
        let valid_inputs = match node.kind.as_str() {
            "manual_trigger" => edges.is_empty(),
            "join" => {
                edges.len() == 2
                    && edges
                        .iter()
                        .filter(|e| e.target_handle.as_deref() == Some("left"))
                        .count()
                        == 1
                    && edges
                        .iter()
                        .filter(|e| e.target_handle.as_deref() == Some("right"))
                        .count()
                        == 1
            }
            _ => edges.len() == 1,
        };
        if !valid_inputs {
            errors.push(issue(
                Some(id),
                "invalid_input",
                "Node input cardinality is invalid.",
            ));
        }
        if outgoing[id].is_empty() && !terminal(&node.kind) {
            errors.push(issue(
                Some(id),
                "dead_end",
                "Every branch must end at a preview, sink or check.",
            ));
        }
    }
    let mut reached = BTreeSet::new();
    let mut pending: Vec<&str> = triggers.iter().map(|n| n.id.as_str()).collect();
    while let Some(id) = pending.pop() {
        if reached.insert(id) {
            pending.extend(outgoing[id].iter().map(|e| e.target.as_str()));
        }
    }
    for id in nodes.keys().filter(|id| !reached.contains(**id)) {
        errors.push(issue(
            Some(id),
            "orphan",
            "Node is unreachable from the manual trigger.",
        ));
    }
    let mut indegree: BTreeMap<&str, usize> = incoming
        .iter()
        .map(|(id, edges)| (*id, edges.len()))
        .collect();
    let mut ready: BTreeSet<&str> = indegree
        .iter()
        .filter(|(_, n)| **n == 0)
        .map(|(id, _)| *id)
        .collect();
    let mut order = vec![];
    while let Some(id) = ready.pop_first() {
        order.push(id);
        for edge in &outgoing[id] {
            if let Some(n) = indegree.get_mut(edge.target.as_str()) {
                *n -= 1;
                if *n == 0 {
                    ready.insert(&edge.target);
                }
            }
        }
    }
    if order.len() != nodes.len() {
        errors.push(issue(None, "cycle", "Workflow contains a directed cycle."));
    }
    if errors.is_empty() {
        Ok(order)
    } else {
        Err(errors)
    }
}
