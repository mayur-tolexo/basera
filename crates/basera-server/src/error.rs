use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use basera_api::ApiError;
use basera_store::StoreError;

#[derive(Debug)]
pub struct ApiErr(pub StatusCode, pub ApiError, NotRun, Fields);

/// Fields the error's body carries beside `code`, `message` and `details`, such as the results
/// a display call got before its deadline.
#[derive(Debug, Default)]
pub struct Fields(Option<Box<serde_json::Map<String, serde_json::Value>>>);

/// Whether the call was refused before anything of it ran.
#[derive(Debug, Default, Clone, Copy)]
pub struct NotRun(bool);

impl ApiErr {
    pub fn new(status: StatusCode, code: &str, message: impl Into<String>) -> Self {
        Self(
            status,
            ApiError {
                code: code.into(),
                message: message.into(),
                details: vec![],
            },
            NotRun::default(),
            Fields::default(),
        )
    }

    /// Adds `fields` (an object) to the body; the standard fields keep their values.
    pub fn with_fields(mut self, fields: serde_json::Value) -> Self {
        if let serde_json::Value::Object(m) = fields {
            self.3 = Fields(Some(Box::new(m)));
        }
        self
    }

    /// The extra field `name`, if the error carries it.
    pub fn field(&self, name: &str) -> Option<&serde_json::Value> {
        self.3.0.as_ref()?.get(name)
    }

    /// Says so to a cluster router, which may then send the call where the agent is: a call that
    /// failed after it started is never sent twice.
    pub fn before_running(mut self) -> Self {
        self.2 = NotRun(true);
        self
    }

    pub fn with_details(mut self, details: Vec<String>) -> Self {
        self.1.details = details;
        self
    }

    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid_request", message)
    }

    pub fn forbidden(code: &str, message: impl Into<String>) -> Self {
        Self::new(StatusCode::FORBIDDEN, code, message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, "not_found", message)
    }

    pub fn invalid(message: impl Into<String>, details: Vec<String>) -> Self {
        Self::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "validation_failed",
            message,
        )
        .with_details(details)
    }

    pub fn internal(e: impl std::fmt::Display) -> Self {
        tracing::error!(error = %e, "internal error");
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal_error",
            "internal error",
        )
    }
}

impl From<StoreError> for ApiErr {
    fn from(e: StoreError) -> Self {
        match e {
            StoreError::NotFound(m) => Self::not_found(format!("{m} not found")),
            StoreError::Conflict(m) => Self::new(StatusCode::CONFLICT, "conflict", m),
            // Only status checks reject, and their only rule today is the lifecycle.
            StoreError::Rejected(m) => Self::new(StatusCode::CONFLICT, "illegal_transition", m),
            other => Self::internal(other),
        }
    }
}

impl From<tokio::task::JoinError> for ApiErr {
    fn from(e: tokio::task::JoinError) -> Self {
        Self::internal(e)
    }
}

impl IntoResponse for ApiErr {
    fn into_response(self) -> Response {
        let mut resp = match self.3.0 {
            None => (self.0, Json(self.1)).into_response(),
            Some(extra) => {
                let mut body = serde_json::to_value(&self.1).unwrap_or_default();
                if let Some(b) = body.as_object_mut() {
                    for (k, v) in *extra {
                        b.entry(k).or_insert(v);
                    }
                }
                (self.0, Json(body)).into_response()
            }
        };
        if self.2.0 {
            resp.headers_mut().insert(
                basera_core::cluster::NOT_RUN,
                axum::http::HeaderValue::from_static("true"),
            );
        }
        resp
    }
}
