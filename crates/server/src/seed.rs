use crate::store::Store;

pub fn bootstrap(store: &mut Store, spark_endpoint: &str) -> Result<(), String> {
    if store.has_seed_marker()? {
        return Ok(());
    }
    if !store.list_workflows()?.is_empty() || !store.list_connections()?.is_empty() {
        return store.mark_seeded();
    }
    let mut connections: Vec<lakehouse_core::Connection> =
        serde_json::from_str(include_str!("../../../examples/connections.json"))
            .map_err(|e| e.to_string())?;
    for connection in &mut connections {
        if connection.id == "spark-local" {
            connection.endpoint = spark_endpoint.into();
        }
        crate::security::check_connection(connection).map_err(|e| e.message)?;
    }
    let workflows: Vec<lakehouse_core::Workflow> = [
        include_str!("../../../examples/orders-to-iceberg.json"),
        include_str!("../../../examples/spark-preview.json"),
    ]
    .iter()
    .map(|text| serde_json::from_str(text).map_err(|e| e.to_string()))
    .collect::<Result<_, _>>()?;
    for workflow in &workflows {
        let validation = lakehouse_core::validate(workflow, &connections);
        if !validation.valid {
            return Err(format!("Invalid embedded example: {:?}", validation.errors));
        }
    }
    for connection in &connections {
        store.create_connection(connection)?;
    }
    for workflow in &workflows {
        store.create_workflow(workflow)?;
    }
    store.mark_seeded()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn seed_definitions_are_valid_and_never_overwrite_user_edits() {
        let mut store = Store::open(":memory:").unwrap();
        bootstrap(&mut store, "sc://127.0.0.1:15002").unwrap();
        let mut workflow = store
            .get_workflow("spark-preview")
            .unwrap()
            .expect("preview example must be available");
        let connections = store.list_connections().unwrap();
        assert!(lakehouse_core::validate(&workflow, &connections).valid);
        let orders = store.get_workflow("orders-to-iceberg").unwrap().unwrap();
        assert!(lakehouse_core::validate(&orders, &connections).valid);
        workflow.name = "내가 편집한 이름".into();
        store.update_workflow(&workflow).unwrap();
        bootstrap(&mut store, "sc://different-host:15002").unwrap();
        assert_eq!(
            store.get_workflow("spark-preview").unwrap().unwrap().name,
            "내가 편집한 이름"
        );
        store.delete_workflow("spark-preview").unwrap();
        bootstrap(&mut store, "sc://127.0.0.1:15002").unwrap();
        assert!(store.get_workflow("spark-preview").unwrap().is_none());
    }
}
