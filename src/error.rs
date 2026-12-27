use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ErrorClass {
    Retryable,
    QuotaExceeded,
    TokenExpired,
    Permanent,
    NeedsManual,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ThreadsApiError {
    pub class: ErrorClass,
    pub http_status: Option<u16>,
    pub code: Option<i64>,
    pub subcode: Option<i64>,
    pub message: String,
}

impl ThreadsApiError {
    pub fn classify(
        http_status: u16,
        code: Option<i64>,
        subcode: Option<i64>,
        message: String,
    ) -> Self {
        let lower = message.to_lowercase();
        let class = if http_status == 401 || code == Some(190) {
            ErrorClass::TokenExpired
        } else if lower.contains("quota") {
            ErrorClass::QuotaExceeded
        } else if matches!(code, Some(4 | 17 | 32 | 613))
            || http_status == 429
            || http_status >= 500
        {
            ErrorClass::Retryable
        } else if lower.contains("rate limit") {
            ErrorClass::QuotaExceeded
        } else if http_status == 400 || matches!(code, Some(10 | 200)) {
            ErrorClass::Permanent
        } else {
            ErrorClass::NeedsManual
        };
        Self {
            class,
            http_status: Some(http_status),
            code,
            subcode,
            message,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error("database operation failed")]
    Database(#[from] sea_orm::DbErr),
    #[error("invalid input: {0}")]
    Validation(String),
    #[error("not found")]
    NotFound,
    #[error("unauthorized")]
    Unauthorized,
    #[error("forbidden")]
    Forbidden,
    #[error("internal operation failed")]
    Internal,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_api_errors_to_the_five_retry_classes() {
        assert_eq!(
            ThreadsApiError::classify(401, None, None, "unauthorized".into()).class,
            ErrorClass::TokenExpired
        );
        assert_eq!(
            ThreadsApiError::classify(400, Some(100), None, "invalid".into()).class,
            ErrorClass::Permanent
        );
        assert_eq!(
            ThreadsApiError::classify(503, None, None, "server".into()).class,
            ErrorClass::Retryable
        );
        assert_eq!(
            ThreadsApiError::classify(400, None, None, "quota exceeded".into()).class,
            ErrorClass::QuotaExceeded
        );
        assert_eq!(
            ThreadsApiError::classify(429, None, None, "too many requests".into()).class,
            ErrorClass::Retryable
        );
        assert_eq!(
            ThreadsApiError::classify(409, None, None, "unknown status".into()).class,
            ErrorClass::NeedsManual
        );
    }

    #[test]
    fn token_expired_classification_uses_status_and_code_not_message_text() {
        assert_eq!(
            ThreadsApiError::classify(400, None, None, "container expired".into()).class,
            ErrorClass::Permanent
        );
        assert_eq!(
            ThreadsApiError::classify(400, None, None, "authorization code expired".into()).class,
            ErrorClass::Permanent
        );
        assert_eq!(
            ThreadsApiError::classify(400, Some(190), None, "OAuth token invalid".into()).class,
            ErrorClass::TokenExpired
        );
        assert_eq!(
            ThreadsApiError::classify(401, None, None, "unauthorized".into()).class,
            ErrorClass::TokenExpired
        );
    }
}
