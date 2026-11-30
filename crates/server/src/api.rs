use crate::models::{RunRecord, StartRun};
use crate::{application::Application, error::ApiError, security::check_connection};
use axum::{
    extract::{DefaultBodyLimit, Path, Query, State},
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use lakehouse_core::{Connection, ExecutionPlan, NodeTypeInfo, ValidationResult, Workflow};
use serde_json::{json, Value};
use std::{path::PathBuf, sync::Arc};

#[derive(Clone, Default)]
pub struct ApiOptions {
    pub api_token: Option<String>,
    pub web_dir: Option<PathBuf>,
}

pub fn router(app: Arc<Application>, options: ApiOptions) -> Router {
    let mut routes = Router::new()
        .route(
            "/api/health",
            get(|| async { Json(json!({"status":"ok","version":env!("CARGO_PKG_VERSION")})) }),
        )
        .route("/api/node-types", get(node_types))
        .route("/api/workflows", get(list_workflows).post(create_workflow))
        .route(
            "/api/workflows/{id}",
            get(get_workflow)
                .put(update_workflow)
                .delete(delete_workflow),
        )
        .route(
            "/api/connections",
            get(list_connections).post(create_connection),
        )
        .route(
            "/api/connections/{id}",
            get(get_connection)
                .put(update_connection)
                .delete(delete_connection),
        )
        .route("/api/validate", post(validate_workflow))
        .route("/api/compile", post(compile_workflow))
        .route("/api/runs", get(list_runs).post(start_run))
        .route("/api/runs/{id}", get(get_run))
        .route("/api/runs/{id}/cancel", post(cancel_run))
        .route(
            "/api/{*path}",
            axum::routing::any(|| async {
                (StatusCode::NOT_FOUND, Json(json!({"error":"not_found"})))
            }),
        )
        .layer(DefaultBodyLimit::max(1_048_576))
        .with_state(app);
    if let Some(directory) = options.web_dir {
        let fallback = tower_http::services::ServeFile::new(directory.join("index.html"));
        routes = routes.fallback_service(
            tower_http::services::ServeDir::new(directory).not_found_service(fallback),
        );
    }
    routes.layer(axum::middleware::from_fn_with_state(
        options.api_token,
        crate::http_security::protect,
    ))
}

async fn list_workflows(
    State(app): State<Arc<Application>>,
) -> Result<Json<Vec<Workflow>>, ApiError> {
    Ok(Json(app.workflows.list()?))
}
async fn get_workflow(
    State(app): State<Arc<Application>>,
    Path(id): Path<String>,
) -> Result<Json<Workflow>, ApiError> {
    Ok(Json(app.workflows.get(&id)?.ok_or_else(ApiError::missing)?))
}
async fn create_workflow(
    State(app): State<Arc<Application>>,
    Json(workflow): Json<Workflow>,
) -> Result<(StatusCode, Json<Workflow>), ApiError> {
    check_workflow(&workflow)?;
    Ok((StatusCode::CREATED, Json(app.workflows.create(&workflow)?)))
}
async fn update_workflow(
    State(app): State<Arc<Application>>,
    Path(id): Path<String>,
    Json(workflow): Json<Workflow>,
) -> Result<Json<Workflow>, ApiError> {
    if id != workflow.id {
        return Err(ApiError::bad("경로와 워크플로 ID가 다릅니다."));
    }
    check_workflow(&workflow)?;
    Ok(Json(app.workflows.update(&workflow)?))
}
async fn delete_workflow(
    State(app): State<Arc<Application>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    if !app.workflows.delete(&id)? {
        return Err(ApiError::missing());
    }
    Ok(StatusCode::NO_CONTENT)
}
fn check_workflow(workflow: &Workflow) -> Result<(), ApiError> {
    if workflow.id.is_empty()
        || workflow.id.len() > 128
        || !workflow
            .id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(ApiError::bad("워크플로 ID 형식이 올바르지 않습니다."));
    }
    if workflow.name.trim().is_empty()
        || workflow.name.len() > 512
        || workflow.description.len() > 8192
    {
        return Err(ApiError::bad("이름 또는 설명 길이를 확인하세요."));
    }
    if workflow.nodes.len() > 200 || workflow.edges.len() > 600 {
        return Err(ApiError::bad("노드 또는 연결 수 제한을 초과했습니다."));
    }
    Ok(())
}

async fn node_types(State(app): State<Arc<Application>>) -> Json<Vec<NodeTypeInfo>> {
    Json(lakehouse_core::node_types_with_registry(&app.definitions))
}
async fn list_connections(
    State(app): State<Arc<Application>>,
) -> Result<Json<Vec<Connection>>, ApiError> {
    Ok(Json(app.connections.list()?))
}
async fn get_connection(
    State(app): State<Arc<Application>>,
    Path(id): Path<String>,
) -> Result<Json<Connection>, ApiError> {
    Ok(Json(
        app.connections.get(&id)?.ok_or_else(ApiError::missing)?,
    ))
}
async fn create_connection(
    State(app): State<Arc<Application>>,
    Json(item): Json<Connection>,
) -> Result<(StatusCode, Json<Connection>), ApiError> {
    check_connection(&item)?;
    Ok((StatusCode::CREATED, Json(app.connections.create(&item)?)))
}
async fn update_connection(
    State(app): State<Arc<Application>>,
    Path(id): Path<String>,
    Json(item): Json<Connection>,
) -> Result<Json<Connection>, ApiError> {
    if id != item.id {
        return Err(ApiError::bad("경로와 연결 ID가 다릅니다."));
    }
    check_connection(&item)?;
    Ok(Json(app.connections.update(&item)?))
}
async fn delete_connection(
    State(app): State<Arc<Application>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    if !app.connections.delete(&id)? {
        return Err(ApiError::missing());
    }
    Ok(StatusCode::NO_CONTENT)
}
async fn validate_workflow(
    State(app): State<Arc<Application>>,
    Json(workflow): Json<Workflow>,
) -> Result<Json<ValidationResult>, ApiError> {
    check_workflow(&workflow)?;
    Ok(Json(lakehouse_core::validate_with_registry(
        &workflow,
        &app.connections.list()?,
        &app.definitions,
    )))
}
async fn compile_workflow(
    State(app): State<Arc<Application>>,
    Json(workflow): Json<Workflow>,
) -> Result<Json<ExecutionPlan>, ApiError> {
    check_workflow(&workflow)?;
    lakehouse_core::compile_with_registry(&workflow, &app.connections.list()?, &app.definitions)
        .map(Json)
        .map_err(|issues| ApiError {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            code: "validation_failed",
            message: "파이프라인 설정을 확인하세요.".into(),
            details: Some(serde_json::to_value(issues).unwrap_or(Value::Null)),
        })
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct RunQuery {
    workflow_id: Option<String>,
}
async fn list_runs(
    State(app): State<Arc<Application>>,
    Query(query): Query<RunQuery>,
) -> Result<Json<Vec<RunRecord>>, ApiError> {
    Ok(Json(app.runs.list(query.workflow_id.as_deref())?))
}
async fn get_run(
    State(app): State<Arc<Application>>,
    Path(id): Path<String>,
) -> Result<Json<RunRecord>, ApiError> {
    Ok(Json(app.runs.get(&id)?.ok_or_else(ApiError::missing)?))
}
async fn start_run(
    State(app): State<Arc<Application>>,
    Json(request): Json<StartRun>,
) -> Result<(StatusCode, Json<RunRecord>), ApiError> {
    Ok((StatusCode::ACCEPTED, Json(app.start_run(request).await?)))
}
async fn cancel_run(
    State(app): State<Arc<Application>>,
    Path(id): Path<String>,
) -> Result<Json<RunRecord>, ApiError> {
    Ok(Json(app.cancel_run(&id)?))
}
