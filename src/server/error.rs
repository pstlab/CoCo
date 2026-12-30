use crate::{CoCoError, db::DatabaseError, kb::KnowledgeBaseError, planner::PlannerError};
use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde_json::json;
use tracing::error;

pub enum ServerError {
    CoCo(CoCoError),
    Forbidden,
}

impl From<CoCoError> for ServerError {
    fn from(err: CoCoError) -> Self {
        Self::CoCo(err)
    }
}

impl IntoResponse for ServerError {
    fn into_response(self) -> Response {
        match self {
            Self::CoCo(err) => err.into_response(),
            Self::Forbidden => (StatusCode::FORBIDDEN, Json(json!({ "error": "Forbidden" }))).into_response(),
        }
    }
}

impl IntoResponse for CoCoError {
    fn into_response(self) -> Response {
        let status = match &self {
            CoCoError::JsonParse(_) | CoCoError::InvalidValue(_) => StatusCode::BAD_REQUEST,
            CoCoError::KnowledgeBase(err) => match err {
                KnowledgeBaseError::ClassNotFound(_) | KnowledgeBaseError::RuleNotFound(_) | KnowledgeBaseError::ObjectNotFound(_) => StatusCode::NOT_FOUND,
                KnowledgeBaseError::ClassAlreadyExists(_) | KnowledgeBaseError::RuleAlreadyExists(_) | KnowledgeBaseError::ObjectAlreadyExists(_) => StatusCode::CONFLICT,
                KnowledgeBaseError::InvalidInput(_) => StatusCode::BAD_REQUEST,
                KnowledgeBaseError::ClipsError(_) => StatusCode::UNPROCESSABLE_ENTITY,
                KnowledgeBaseError::ChannelClosed => StatusCode::INTERNAL_SERVER_ERROR,
            },
            CoCoError::Planner(err) => match err {
                PlannerError::DomainNotFound(_) | PlannerError::PlannerNotFound(_) => StatusCode::NOT_FOUND,
                PlannerError::DomainAlreadyExists(_) => StatusCode::CONFLICT,
                PlannerError::UnknownKind(_) => StatusCode::BAD_REQUEST,
                PlannerError::InvalidDomain(_) | PlannerError::InvalidProblem(_) => StatusCode::UNPROCESSABLE_ENTITY,
                PlannerError::Timeout => StatusCode::GATEWAY_TIMEOUT,
                PlannerError::Inconsistent | PlannerError::Cancelled | PlannerError::Execution(_) | PlannerError::ChannelClosed => StatusCode::INTERNAL_SERVER_ERROR,
            },
            CoCoError::Database(err) => match err {
                DatabaseError::NotFound(_) => StatusCode::NOT_FOUND,
                DatabaseError::AlreadyExists(_) => StatusCode::CONFLICT,
                DatabaseError::Connection(_) | DatabaseError::Query(_) | DatabaseError::Serialization(_) => StatusCode::INTERNAL_SERVER_ERROR,
            },
            CoCoError::Module(_) => StatusCode::INTERNAL_SERVER_ERROR,
            CoCoError::Io(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };

        if status.is_server_error() {
            error!("Internal server error: {self}");
        }

        (status, Json(json!({ "error": self.to_string() }))).into_response()
    }
}
