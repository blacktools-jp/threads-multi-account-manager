use chrono::{DateTime, Duration, NaiveDateTime, Utc};

use crate::{
    crypto::{CryptoError, decrypt_text, encrypt_text},
    error::ErrorClass,
    repository::{AccountRecord, AccountRepository},
    threads_api::{LongToken, ThreadsApiClient, ThreadsError, ThreadsProfile},
};

const REQUIRED_SCOPES: &[&str] = &[
    "threads_basic",
    "threads_content_publish",
    "threads_manage_insights",
    "threads_read_replies",
    "threads_manage_replies",
];

#[derive(Debug, thiserror::Error)]
pub enum AccountServiceError {
    #[error("Threads API request failed")]
    Api(#[from] ThreadsError),
    #[error("account persistence failed")]
    Database(#[from] sea_orm::DbErr),
    #[error("token encryption operation failed")]
    Crypto(#[from] CryptoError),
    #[error("OAuth profile did not match the token owner")]
    ProfileMismatch,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefreshOutcome {
    pub account_id: String,
    pub refreshed: bool,
    pub expired: bool,
    pub error_code: Option<String>,
}

/// Scopes to persist for a freshly linked account.
///
/// Meta's real OAuth callback carries no `scope` parameter (verified in
/// production on 2026-12-11: the first linked account was stored with an
/// empty `granted_scopes` and the UI reported every scope as missing even
/// though profile and Insights reads worked). The authorization request
/// always asks for exactly `REQUIRED_SCOPES`, so an absent scope list is
/// recorded as that requested set (the only information available; a real
/// permission shortfall would still surface as an API error at call time). If Meta ever does return a scope list,
/// it is stored verbatim so a real shortfall still shows as 権限不足.
pub fn scopes_to_store(returned_scopes: &[String]) -> Vec<String> {
    if returned_scopes.is_empty() {
        REQUIRED_SCOPES
            .iter()
            .map(|scope| (*scope).to_owned())
            .collect()
    } else {
        returned_scopes.to_vec()
    }
}

pub fn missing_required_scopes(granted_scopes: &str) -> Vec<&'static str> {
    let granted: std::collections::HashSet<_> = granted_scopes
        .split(',')
        .map(str::trim)
        .filter(|scope| !scope.is_empty())
        .collect();
    REQUIRED_SCOPES
        .iter()
        .copied()
        .filter(|scope| !granted.contains(scope))
        .collect()
}

pub async fn exchange_and_store<A, R>(
    api: &A,
    repository: &R,
    encryption_key: &[u8; 32],
    code: &str,
    granted_scopes: &[String],
    now: DateTime<Utc>,
) -> Result<AccountRecord, AccountServiceError>
where
    A: ThreadsApiClient,
    R: AccountRepository,
{
    // Every stage logs its own failure (without codes, secrets, or tokens):
    // the first production callback failed with an empty app log because the
    // error was swallowed by the caller, which made the cause unknowable.
    let short_token = api
        .exchange_code(code)
        .await
        .map_err(|error| log_oauth_failure("exchange_code", error))?;
    let long_token = api
        .exchange_long_lived(&short_token.access_token)
        .await
        .map_err(|error| log_oauth_failure("exchange_long_lived", error))?;
    let profile = api
        .get_me(&long_token.access_token)
        .await
        .map_err(|error| log_oauth_failure("get_me", error))?;
    if profile.id != short_token.user_id {
        tracing::warn!(
            stage = "profile_mismatch",
            profile_id = %profile.id,
            token_user_id = %short_token.user_id,
            "oauth callback failed"
        );
        return Err(AccountServiceError::ProfileMismatch);
    }
    let account = account_record(encryption_key, profile, long_token, granted_scopes, now)
        .inspect_err(|_| {
            tracing::warn!(stage = "encrypt_token", "oauth callback failed");
        })?;
    repository
        .save_linked(&account)
        .await
        .inspect_err(|error| {
            tracing::warn!(
                stage = "save_account",
                error = %sanitised(&error.to_string()),
                "oauth callback failed"
            );
        })?;
    Ok(account)
}

/// Log one OAuth stage failure with Meta's status/code/message, then pass the
/// error through unchanged. Codes, secrets, and access tokens are never part
/// of `ThreadsError`; the message is still scrubbed of long opaque strings in
/// case Meta ever echoes one back.
fn log_oauth_failure(stage: &'static str, error: ThreadsError) -> ThreadsError {
    match &error {
        ThreadsError::Api(api_error) => tracing::warn!(
            stage,
            kind = "api",
            class = ?api_error.class,
            http_status = api_error.http_status,
            code = api_error.code,
            subcode = api_error.subcode,
            message = %sanitised(&api_error.message),
            "oauth callback failed"
        ),
        ThreadsError::Network => {
            tracing::warn!(stage, kind = "network", "oauth callback failed");
        }
        ThreadsError::InvalidResponse => {
            tracing::warn!(stage, kind = "invalid_response", "oauth callback failed");
        }
    }
    error
}

/// Scrub long opaque strings (tokens, secrets, codes) out of a message
/// before it reaches a log, and cap its length. Shared by every stage log.
pub(crate) fn sanitised(message: &str) -> String {
    message
        .split_whitespace()
        .map(|word| {
            let opaque = word.len() >= 24
                && word
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | '='));
            if opaque { "[redacted]" } else { word }
        })
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(300)
        .collect()
}

pub async fn refresh_expiring_accounts<A, R>(
    api: &A,
    repository: &R,
    encryption_key: &[u8; 32],
    now: DateTime<Utc>,
) -> Result<Vec<RefreshOutcome>, AccountServiceError>
where
    A: ThreadsApiClient,
    R: AccountRepository,
{
    let mut outcomes = Vec::new();
    let mut offset = 0;
    loop {
        let accounts = repository.list(200, offset).await?;
        if accounts.is_empty() {
            break;
        }
        offset += accounts.len() as u64;
        for account in accounts {
            if account.status != "active" || !is_due_for_refresh(&account, now) {
                continue;
            }
            let Ok(token) = decrypt_text(encryption_key, &account.encrypted_access_token) else {
                tracing::warn!(account_id = %account.id, "token decryption failed during refresh");
                outcomes.push(RefreshOutcome {
                    account_id: account.id,
                    refreshed: false,
                    expired: false,
                    error_code: Some("DECRYPT_FAILED".to_owned()),
                });
                continue;
            };
            match api.refresh_long_lived(&token).await {
                Ok(refreshed) => {
                    let encrypted = encrypt_text(encryption_key, &refreshed.access_token)?;
                    let expires_at = now + Duration::seconds(refreshed.expires_in);
                    repository
                        .update_token(
                            &account.id,
                            &encrypted,
                            &format_timestamp(now),
                            &format_timestamp(expires_at),
                        )
                        .await?;
                    outcomes.push(RefreshOutcome {
                        account_id: account.id,
                        refreshed: true,
                        expired: false,
                        error_code: None,
                    });
                }
                Err(ThreadsError::Api(error)) if error.class == ErrorClass::TokenExpired => {
                    repository
                        .update_status(&account.id, "token_expired")
                        .await?;
                    outcomes.push(RefreshOutcome {
                        account_id: account.id,
                        refreshed: false,
                        expired: true,
                        error_code: Some("TOKEN_EXPIRED".to_owned()),
                    });
                }
                Err(error) => {
                    let error_code = match error {
                        ThreadsError::Network => "RETRYABLE",
                        ThreadsError::InvalidResponse => "NEEDS_MANUAL",
                        ThreadsError::Api(api_error) => match api_error.class {
                            ErrorClass::Retryable => "RETRYABLE",
                            ErrorClass::QuotaExceeded => "QUOTA_EXCEEDED",
                            ErrorClass::TokenExpired => "TOKEN_EXPIRED",
                            ErrorClass::Permanent => "PERMANENT",
                            ErrorClass::NeedsManual => "NEEDS_MANUAL",
                        },
                    };
                    tracing::warn!(account_id = %account.id, error_code, "account token refresh failed; continuing with other accounts");
                    outcomes.push(RefreshOutcome {
                        account_id: account.id,
                        refreshed: false,
                        expired: false,
                        error_code: Some(error_code.to_owned()),
                    });
                }
            }
        }
    }
    Ok(outcomes)
}

fn account_record(
    encryption_key: &[u8; 32],
    profile: ThreadsProfile,
    token: LongToken,
    granted_scopes: &[String],
    now: DateTime<Utc>,
) -> Result<AccountRecord, CryptoError> {
    let expires_at = now + Duration::seconds(token.expires_in);
    Ok(AccountRecord {
        id: uuid::Uuid::new_v4().to_string(),
        threads_user_id: profile.id,
        username: profile.username,
        display_name: profile.name,
        profile_picture_url: profile.threads_profile_picture_url,
        encrypted_access_token: encrypt_text(encryption_key, &token.access_token)?,
        token_issued_at: format_timestamp(now),
        token_expires_at: format_timestamp(expires_at),
        granted_scopes: granted_scopes.join(","),
        status: "active".to_owned(),
        created_at: format_timestamp(now),
        updated_at: format_timestamp(now),
    })
}

fn is_due_for_refresh(account: &AccountRecord, now: DateTime<Utc>) -> bool {
    let Some(issued_at) = parse_timestamp(&account.token_issued_at) else {
        return false;
    };
    let Some(expires_at) = parse_timestamp(&account.token_expires_at) else {
        return false;
    };
    expires_at <= now + Duration::days(14) && issued_at <= now - Duration::hours(24)
}

fn parse_timestamp(value: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|value| value.with_timezone(&Utc))
        .or_else(|| {
            NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S")
                .ok()
                .map(|value| value.and_utc())
        })
}

fn format_timestamp(value: DateTime<Utc>) -> String {
    value.format("%Y-%m-%d %H:%M:%S").to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scope_gap_is_reported_without_treating_absent_scopes_as_granted() {
        assert_eq!(
            missing_required_scopes("threads_basic,threads_content_publish"),
            vec![
                "threads_manage_insights",
                "threads_read_replies",
                "threads_manage_replies"
            ]
        );
        assert!(missing_required_scopes("threads_basic,threads_content_publish,threads_manage_insights,threads_read_replies,threads_manage_replies").is_empty());
    }

    #[test]
    fn absent_callback_scope_stores_the_requested_set_and_returned_scope_is_kept() {
        // Real Meta callbacks omit `scope` entirely (2026-12-11 production).
        let stored = scopes_to_store(&[]);
        assert!(missing_required_scopes(&stored.join(",")).is_empty());
        // A scope list that does come back is never widened.
        let partial = vec!["threads_basic".to_owned()];
        assert_eq!(scopes_to_store(&partial), partial);
    }

    #[test]
    fn refresh_requires_both_expiry_window_and_twenty_four_hours_since_issue() {
        let now = Utc::now();
        let mut account = AccountRecord {
            id: "id".to_owned(),
            threads_user_id: "user".to_owned(),
            username: "name".to_owned(),
            display_name: None,
            profile_picture_url: None,
            encrypted_access_token: "opaque".to_owned(),
            token_issued_at: format_timestamp(now - Duration::hours(25)),
            token_expires_at: format_timestamp(now + Duration::days(10)),
            granted_scopes: String::new(),
            status: "active".to_owned(),
            created_at: format_timestamp(now),
            updated_at: format_timestamp(now),
        };
        assert!(is_due_for_refresh(&account, now));
        account.token_issued_at = format_timestamp(now - Duration::hours(23));
        assert!(!is_due_for_refresh(&account, now));
    }
}
