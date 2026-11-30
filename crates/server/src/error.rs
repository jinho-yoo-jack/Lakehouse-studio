use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::{json, Value};

#[derive(Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub code: &'static str,
    pub message: String,
    pub details: Option<Value>,
}
impl ApiError {
    pub fn bad(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: "invalid_request",
            message: message.into(),
            details: None,
        }
    }
    pub fn missing() -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            code: "not_found",
            message: "항목을 찾을 수 없습니다.".into(),
            details: None,
        }
    }
    pub fn conflict() -> Self {
        Self {
            status: StatusCode::CONFLICT,
            code: "conflict",
            message: "이미 존재하거나 저장된 버전이 변경되었습니다. 다시 불러오세요.".into(),
            details: None,
        }
    }
    pub fn internal() -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "internal_error",
            message: "상태를 저장하거나 조회하지 못했습니다.".into(),
            details: None,
        }
    }
}
impl From<String> for ApiError {
    fn from(value: String) -> Self {
        match value.as_str() {
            "not_found" => Self::missing(),
            "conflict" => Self::conflict(),
            "invalid_transition" => Self::conflict(),
            _ => {
                tracing::error!(error = %value, "repository operation failed");
                Self::internal()
            }
        }
    }
}
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(json!({"error":self.code,"message":self.message,"details":self.details})),
        )
            .into_response()
    }
}

impl From<crate::application_error::ApplicationError> for ApiError {
    fn from(value: crate::application_error::ApplicationError) -> Self {
        let status = match value.code {
            "invalid_request" => StatusCode::BAD_REQUEST,
            "not_found" => StatusCode::NOT_FOUND,
            "conflict" | "write_confirmation_required" => StatusCode::CONFLICT,
            "capacity_exceeded" => StatusCode::TOO_MANY_REQUESTS,
            "validation_failed" => StatusCode::UNPROCESSABLE_ENTITY,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        Self {
            status,
            code: value.code,
            message: value.message,
            details: value.details,
        }
    }
}
