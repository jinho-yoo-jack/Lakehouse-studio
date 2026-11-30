use lakehouse_core::{Workflow, WorkflowSettings};
use lakehouse_server::store::Store;

fn workflow() -> Workflow {
    Workflow {
        id: "test-pipeline".into(),
        name: "테스트 파이프라인".into(),
        description: String::new(),
        revision: 0,
        nodes: vec![],
        edges: vec![],
        settings: WorkflowSettings::default(),
    }
}

#[test]
fn workflow_is_durable_across_database_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.db");
    let original = workflow();
    {
        let mut store = Store::open(&path).unwrap();
        store.create_workflow(&original).unwrap();
    }
    let store = Store::open(&path).unwrap();
    let loaded = store.get_workflow(&original.id).unwrap();
    assert!(
        loaded.is_some(),
        "saved workflow must survive reopening SQLite"
    );
    assert_eq!(loaded.unwrap().name, original.name);
}

#[test]
fn stale_workflow_revision_cannot_overwrite_a_newer_save() {
    let mut store = Store::open(":memory:").unwrap();
    let saved = store.create_workflow(&workflow()).unwrap();
    let mut edited = saved.clone();
    edited.name = "최신 이름".into();
    let updated = store.update_workflow(&edited).unwrap();
    assert_eq!(updated.revision, 2, "save must advance the revision");
    assert!(
        store.update_workflow(&saved).is_err(),
        "stale clients must conflict"
    );
    assert_eq!(
        store.get_workflow(&saved.id).unwrap().unwrap().name,
        "최신 이름"
    );
}

#[test]
fn repeated_run_request_returns_the_same_durable_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.db");
    let mut store = Store::open(&path).unwrap();
    let saved = store.create_workflow(&workflow()).unwrap();
    let (first, created) = store.create_run(&saved, "request-a").unwrap();
    assert!(created);
    drop(store);
    let mut store = Store::open(&path).unwrap();
    let (again, created) = store.create_run(&saved, "request-a").unwrap();
    assert_eq!(
        first.id, again.id,
        "request retries must not start another write job"
    );
    assert!(!created);
    let mut different_revision = saved;
    different_revision.revision += 1;
    assert!(store.create_run(&different_revision, "request-a").is_err());
}
