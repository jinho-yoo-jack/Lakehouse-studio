use lakehouse_core::{Workflow, WorkflowSettings};
use lakehouse_server::{ports::WorkflowRepository, repositories::SqliteRepositories, store::Store};

fn draft(id: &str) -> Workflow {
    Workflow {
        id: id.into(),
        name: id.into(),
        description: String::new(),
        revision: 0,
        nodes: vec![],
        edges: vec![],
        settings: WorkflowSettings::default(),
    }
}

#[test]
fn workflow_port_lists_and_deletes_saved_drafts() {
    let repo: Box<dyn WorkflowRepository> =
        Box::new(SqliteRepositories::new(Store::open(":memory:").unwrap()));
    repo.create(&draft("a")).unwrap();
    repo.create(&draft("b")).unwrap();
    assert_eq!(repo.list().unwrap().len(), 2);
    assert!(repo.delete("a").unwrap());
    assert!(!repo.delete("a").unwrap());
    assert!(repo.get("a").unwrap().is_none());
    assert_eq!(repo.list().unwrap().len(), 1);
}

#[test]
fn connection_port_persists_reference_only_configuration() {
    use lakehouse_server::ports::ConnectionRepository;
    let repo: Box<dyn ConnectionRepository> =
        Box::new(SqliteRepositories::new(Store::open(":memory:").unwrap()));
    let mut connection = lakehouse_core::Connection {
        id: "pg".into(),
        name: "PostgreSQL".into(),
        kind: "postgres".into(),
        endpoint: "jdbc:postgresql://localhost:5432/test".into(),
        config: Default::default(),
        secret_refs: [("password".into(), "LH_SECRET_TEST_PASSWORD".into())].into(),
    };
    repo.create(&connection).unwrap();
    assert_eq!(repo.get("pg").unwrap(), Some(connection.clone()));
    assert!(repo.create(&connection).is_err());
    connection.name = "Changed".into();
    repo.update(&connection).unwrap();
    assert_eq!(repo.list().unwrap()[0].name, "Changed");
    assert!(repo.delete("pg").unwrap());
    assert!(repo.get("pg").unwrap().is_none());
}

#[test]
fn run_port_records_lifecycle_and_events_without_faking_cancellation() {
    use lakehouse_server::{
        models::RunEvent,
        ports::{ExecutionRepository, RunUpdate},
    };
    let repo = SqliteRepositories::new(Store::open(":memory:").unwrap());
    let saved = WorkflowRepository::create(&repo, &draft("run-test")).unwrap();
    let (run, _) = repo.reserve(&saved, "event-run").unwrap();
    let started = repo.apply(&run.id, RunUpdate::Started).unwrap();
    assert_eq!(started.status, "running");
    let event = RunEvent {
        at: "2026-11-28T00:00:00Z".into(),
        event: lakehouse_core::ExecutionEvent {
            node_id: "source".into(),
            status: "succeeded".into(),
            message: "source view prepared".into(),
            rows: None,
            output: None,
        },
    };
    repo.apply(&run.id, RunUpdate::Event(event)).unwrap();
    let requested = repo.apply(&run.id, RunUpdate::CancelRequested).unwrap();
    assert_eq!(requested.status, "cancel_requested");
    let done = repo
        .apply(
            &run.id,
            RunUpdate::Finished {
                status: "succeeded".into(),
                result: Some(Default::default()),
                error: None,
            },
        )
        .unwrap();
    assert_eq!(
        done.status, "succeeded",
        "a late cancellation does not undo a completed write"
    );
    assert_eq!(done.events.len(), 1);
    assert!(done.finished_at.is_some());
    assert_eq!(
        ExecutionRepository::list(&repo, Some("run-test"))
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        repo.apply(&run.id, RunUpdate::CancelRequested)
            .unwrap()
            .status,
        "succeeded"
    );
}

#[test]
fn restart_interrupts_unfinished_runs_but_preserves_completed_history() {
    use lakehouse_server::ports::{ExecutionRepository, RunUpdate};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.db");
    let repo = SqliteRepositories::new(Store::open(&path).unwrap());
    let saved = WorkflowRepository::create(&repo, &draft("restart")).unwrap();
    let (running, _) = repo.reserve(&saved, "unfinished").unwrap();
    let (done, _) = repo.reserve(&saved, "completed").unwrap();
    repo.apply(&running.id, RunUpdate::Started).unwrap();
    repo.apply(
        &done.id,
        RunUpdate::Finished {
            status: "succeeded".into(),
            result: Some(Default::default()),
            error: None,
        },
    )
    .unwrap();
    drop(repo);
    let repo = SqliteRepositories::new(Store::open(&path).unwrap());
    assert_eq!(repo.interrupt_unfinished().unwrap(), 1);
    assert_eq!(
        ExecutionRepository::get(&repo, &running.id)
            .unwrap()
            .unwrap()
            .status,
        "interrupted"
    );
    assert_eq!(
        ExecutionRepository::get(&repo, &done.id)
            .unwrap()
            .unwrap()
            .status,
        "succeeded"
    );
    assert_eq!(repo.interrupt_unfinished().unwrap(), 0);
}
