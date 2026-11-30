use serde_json::Value;

/// Application failure independent of HTTP or a particular persistence adapter.
#[derive(Debug)]
pub struct ApplicationError {
    pub code: &'static str,
    pub message: String,
    pub details: Option<Value>,
}
impl ApplicationError {
    pub fn bad(message: impl Into<String>) -> Self {
        Self {
            code: "invalid_request",
            message: message.into(),
            details: None,
        }
    }
    pub fn missing() -> Self {
        Self {
            code: "not_found",
            message: "항목을 찾을 수 없습니다.".into(),
            details: None,
        }
    }
    pub fn conflict() -> Self {
        Self {
            code: "conflict",
            message: "저장된 버전 또는 실행 요청이 충돌합니다.".into(),
            details: None,
        }
    }
    pub fn internal() -> Self {
        Self {
            code: "internal_error",
            message: "애플리케이션 상태를 처리하지 못했습니다.".into(),
            details: None,
        }
    }
}
impl From<String> for ApplicationError {
    fn from(value: String) -> Self {
        match value.as_str() {
            "not_found" => Self::missing(),
            "conflict" | "invalid_transition" => Self::conflict(),
            _ => {
                tracing::error!("repository operation failed in application service");
                Self::internal()
            }
        }
    }
}
