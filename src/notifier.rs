use chrono::{DateTime, Duration, Utc};
use reqwest::Client;
use sea_orm::{ConnectionTrait, DatabaseBackend, DatabaseConnection, DbErr, Statement};
use serde_json::json;
use std::time::Duration as StdDuration;

use crate::config::AppConfig;

#[derive(Debug, thiserror::Error)]
pub enum NotifierError {
    #[error("notification audit operation failed")]
    Database(#[from] DbErr),
    #[error("webhook delivery failed")]
    Delivery,
}

pub struct Notifier {
    db: DatabaseConnection,
    client: Client,
    discord_url: Option<String>,
    slack_url: Option<String>,
}

impl Notifier {
    pub fn new(db: DatabaseConnection, config: &AppConfig) -> Self {
        Self {
            db,
            client: Client::builder()
                .connect_timeout(StdDuration::from_secs(5))
                .timeout(StdDuration::from_secs(10))
                .build()
                .unwrap_or_else(|_| Client::new()),
            discord_url: config.discord_webhook_url.clone(),
            slack_url: config.slack_webhook_url.clone(),
        }
    }

    pub async fn notify(
        &self,
        account_id: &str,
        account_name: &str,
        kind: &str,
        target_id: &str,
        error_code: &str,
        now: DateTime<Utc>,
    ) -> Result<bool, NotifierError> {
        let suppression_window = if kind == "stock_empty" {
            Duration::days(1)
        } else {
            Duration::hours(1)
        };
        let throttle_id = if kind == "stock_empty" {
            target_id
        } else {
            account_id
        };
        let row = self.db.query_one(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "SELECT COUNT(*) AS count FROM audit_logs WHERE actor='scheduler' AND action=? AND target_type='notification' AND target_id=? AND created_at > ?",
            vec![kind.to_owned().into(), throttle_id.to_owned().into(), format_timestamp(now - suppression_window).into()],
        )).await?.ok_or(DbErr::RecordNotFound("notification throttle".to_owned()))?;
        let count: i64 = row.try_get("", "count")?;
        if count > 0 {
            return Ok(false);
        }
        let message =
            format!("Threads account {account_name} — {kind} — target {target_id} — {error_code}");
        let mut delivery_failed = false;
        if let Some(url) = &self.discord_url
            && self
                .client
                .post(url)
                .json(&json!({ "content": message }))
                .send()
                .await
                .and_then(reqwest::Response::error_for_status)
                .is_err()
        {
            delivery_failed = true;
        }
        if let Some(url) = &self.slack_url
            && self
                .client
                .post(url)
                .json(&json!({ "text": message }))
                .send()
                .await
                .and_then(reqwest::Response::error_for_status)
                .is_err()
        {
            delivery_failed = true;
        }
        if delivery_failed {
            return Err(NotifierError::Delivery);
        }
        let detail = json!({ "account_id": account_id, "account_name": account_name, "target_id": target_id, "error_code": error_code }).to_string();
        self.db.execute(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "INSERT INTO audit_logs (id, actor, action, target_type, target_id, detail_json, created_at) VALUES (?, 'scheduler', ?, 'notification', ?, ?, ?)",
            vec![uuid::Uuid::new_v4().to_string().into(), kind.to_owned().into(), throttle_id.to_owned().into(), detail.into(), format_timestamp(now).into()],
        )).await?;
        Ok(true)
    }
}

fn format_timestamp(value: DateTime<Utc>) -> String {
    value.format("%Y-%m-%d %H:%M:%S").to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::Database;
    use sea_orm_migration::MigratorTrait;
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers::method};

    use crate::migration::Migrator;

    #[tokio::test]
    async fn notifications_are_recorded_even_when_webhooks_are_unset_and_throttled() {
        use base64::{Engine, engine::general_purpose::STANDARD};

        let db = Database::connect("sqlite::memory:").await.expect("sqlite");
        Migrator::up(&db, None).await.expect("migration");
        let env = std::collections::HashMap::from([
            (
                "DATABASE_URL".to_owned(),
                "sqlite://memory.db?mode=rwc".to_owned(),
            ),
            ("MEDIA_DIR".to_owned(), "/tmp/media".to_owned()),
            (
                "PUBLIC_BASE_URL".to_owned(),
                "https://example.com".to_owned(),
            ),
            ("APP_ENCRYPTION_KEY".to_owned(), STANDARD.encode([7_u8; 32])),
            ("ADMIN_USERNAME".to_owned(), "owner".to_owned()),
            (
                "ADMIN_PASSWORD_HASH".to_owned(),
                "$argon2id$v=19$m=19456,t=2,p=1$dGVzdHNhbHRzYWx0$dGVzdGRpZ2VzdGRpZ2VzdA".to_owned(),
            ),
            ("SESSION_SECRET".to_owned(), "s".repeat(32)),
            ("THREADS_APP_ID".to_owned(), "1".to_owned()),
            ("THREADS_APP_SECRET".to_owned(), "secret-value".to_owned()),
            ("MCP_API_KEY".to_owned(), "k".repeat(32)),
        ]);
        let config = AppConfig::from_values(env).expect("config");
        let notifier = Notifier::new(db, &config);
        let now = Utc::now();
        assert!(
            notifier
                .notify("a", "tester", "token_expired", "p", "TOKEN_EXPIRED", now)
                .await
                .expect("notify")
        );
        assert!(
            !notifier
                .notify("a", "tester", "token_expired", "p2", "TOKEN_EXPIRED", now)
                .await
                .expect("throttle")
        );
        assert!(
            notifier
                .notify("a", "tester", "stock_empty", "rule-1", "STOCK_EMPTY", now)
                .await
                .expect("stock empty notify")
        );
        assert!(
            !notifier
                .notify(
                    "a",
                    "tester",
                    "stock_empty",
                    "rule-1",
                    "STOCK_EMPTY",
                    now + Duration::hours(23),
                )
                .await
                .expect("daily stock throttle")
        );
        assert!(
            notifier
                .notify(
                    "a",
                    "tester",
                    "stock_empty",
                    "rule-1",
                    "STOCK_EMPTY",
                    now + Duration::days(1),
                )
                .await
                .expect("stock notification after one day")
        );
    }

    #[tokio::test]
    #[ignore = "wiremock requires local TCP binding, denied by this VM sandbox"]
    async fn discord_failure_does_not_skip_slack_delivery() {
        use base64::{Engine, engine::general_purpose::STANDARD};
        use wiremock::matchers::{body_json, path};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/webhook"))
            .and(body_json(serde_json::json!({
                "content": "Threads account tester — token_expired — target post — TOKEN_EXPIRED"
            })))
            .respond_with(ResponseTemplate::new(500))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/slack"))
            .and(body_json(serde_json::json!({
                "text": "Threads account tester — token_expired — target post — TOKEN_EXPIRED"
            })))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;

        let db = Database::connect("sqlite::memory:").await.expect("sqlite");
        Migrator::up(&db, None).await.expect("migration");
        let mut env = std::collections::HashMap::from([
            (
                "DATABASE_URL".to_owned(),
                "sqlite://memory.db?mode=rwc".to_owned(),
            ),
            ("MEDIA_DIR".to_owned(), "/tmp/media".to_owned()),
            (
                "PUBLIC_BASE_URL".to_owned(),
                "https://example.com".to_owned(),
            ),
            ("APP_ENCRYPTION_KEY".to_owned(), STANDARD.encode([7_u8; 32])),
            ("ADMIN_USERNAME".to_owned(), "owner".to_owned()),
            (
                "ADMIN_PASSWORD_HASH".to_owned(),
                "$argon2id$v=19$m=19456,t=2,p=1$dGVzdHNhbHRzYWx0$dGVzdGRpZ2VzdGRpZ2VzdA".to_owned(),
            ),
            ("SESSION_SECRET".to_owned(), "s".repeat(32)),
            ("THREADS_APP_ID".to_owned(), "1".to_owned()),
            (
                "THREADS_APP_SECRET".to_owned(),
                "fixture-app-secret".to_owned(),
            ),
            ("MCP_API_KEY".to_owned(), "k".repeat(32)),
        ]);
        env.insert(
            "DISCORD_WEBHOOK_URL".to_owned(),
            format!("{}/webhook", server.uri()),
        );
        env.insert(
            "SLACK_WEBHOOK_URL".to_owned(),
            format!("{}/slack", server.uri()),
        );
        let config = AppConfig::from_values(env).expect("config");
        let notifier = Notifier::new(db, &config);
        assert!(matches!(
            notifier
                .notify(
                    "account-1",
                    "tester",
                    "token_expired",
                    "post",
                    "TOKEN_EXPIRED",
                    Utc::now(),
                )
                .await,
            Err(NotifierError::Delivery)
        ));
        server.verify().await;
    }
}
