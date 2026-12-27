use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
};

use chrono::{DateTime, Utc};
use rand::{RngCore, rngs::OsRng};
use sea_orm::{
    ConnectOptions, ConnectionTrait, Database, DatabaseBackend, DatabaseConnection, Statement,
};
use tokio::sync::Mutex;

use crate::{config::AppConfig, media::LocalMediaStorage, threads_api::HttpThreadsApiClient};

#[derive(Clone)]
pub struct AppState {
    pub db: DatabaseConnection,
    pub config: Option<Arc<AppConfig>>,
    pub api: Option<HttpThreadsApiClient>,
    pub media: Option<LocalMediaStorage>,
    pub oauth_states: Arc<Mutex<HashMap<String, OAuthState>>>,
    pub login_attempts: Arc<Mutex<HashMap<String, VecDeque<DateTime<Utc>>>>>,
    pub mcp_sessions: Arc<Mutex<HashMap<String, McpSession>>>,
}

#[derive(Debug, Clone)]
pub struct McpSession {
    pub protocol_version: String,
    pub initialized: bool,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct OAuthState {
    pub subject: String,
    pub expires_at: DateTime<Utc>,
}

impl AppState {
    pub fn new(db: DatabaseConnection) -> Self {
        Self {
            db,
            config: None,
            api: None,
            media: None,
            oauth_states: Arc::new(Mutex::new(HashMap::new())),
            login_attempts: Arc::new(Mutex::new(HashMap::new())),
            mcp_sessions: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn with_services(
        db: DatabaseConnection,
        config: AppConfig,
        api: HttpThreadsApiClient,
        media: LocalMediaStorage,
    ) -> Self {
        Self {
            db,
            config: Some(Arc::new(config)),
            api: Some(api),
            media: Some(media),
            oauth_states: Arc::new(Mutex::new(HashMap::new())),
            login_attempts: Arc::new(Mutex::new(HashMap::new())),
            mcp_sessions: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub async fn create_oauth_state(&self, subject: &str, now: DateTime<Utc>) -> String {
        let mut random = [0_u8; 32];
        OsRng.fill_bytes(&mut random);
        let state = random
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let mut states = self.oauth_states.lock().await;
        states.retain(|_, value| value.expires_at > now);
        states.insert(
            state.clone(),
            OAuthState {
                subject: subject.to_owned(),
                expires_at: now + chrono::Duration::minutes(10),
            },
        );
        state
    }

    pub async fn consume_oauth_state(
        &self,
        state: &str,
        subject: &str,
        now: DateTime<Utc>,
    ) -> bool {
        let value = self.oauth_states.lock().await.remove(state);
        value.is_some_and(|value| value.subject == subject && value.expires_at > now)
    }

    pub async fn database_healthy(&self) -> bool {
        self.db
            .query_one(Statement::from_string(
                DatabaseBackend::Sqlite,
                "SELECT 1 AS healthy".to_owned(),
            ))
            .await
            .is_ok_and(|row| row.is_some())
    }
}

pub async fn connect_database(url: &str, enable_wal: bool) -> anyhow::Result<DatabaseConnection> {
    let mut options = ConnectOptions::new(url);
    options.max_connections(1).sqlx_logging(false);
    let db = Database::connect(options).await?;
    db.execute(Statement::from_string(
        DatabaseBackend::Sqlite,
        "PRAGMA foreign_keys = ON".to_owned(),
    ))
    .await?;
    db.execute(Statement::from_string(
        DatabaseBackend::Sqlite,
        "PRAGMA busy_timeout = 5000".to_owned(),
    ))
    .await?;
    if enable_wal {
        db.execute(Statement::from_string(
            DatabaseBackend::Sqlite,
            "PRAGMA journal_mode = WAL".to_owned(),
        ))
        .await?;
        let row = db
            .query_one(Statement::from_string(
                DatabaseBackend::Sqlite,
                "PRAGMA journal_mode".to_owned(),
            ))
            .await?
            .ok_or_else(|| anyhow::anyhow!("SQLite journal mode query returned no row"))?;
        let mode: String = row.try_get("", "journal_mode")?;
        anyhow::ensure!(
            mode.eq_ignore_ascii_case("wal"),
            "SQLite WAL mode could not be enabled"
        );
    }
    let row = db
        .query_one(Statement::from_string(
            DatabaseBackend::Sqlite,
            "PRAGMA foreign_keys".to_owned(),
        ))
        .await?
        .ok_or_else(|| anyhow::anyhow!("SQLite foreign key query returned no row"))?;
    let enabled: i64 = row.try_get("", "foreign_keys")?;
    anyhow::ensure!(enabled == 1, "SQLite foreign key enforcement is disabled");
    Ok(db)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn file_database_enables_wal_and_foreign_keys() {
        let directory = tempfile::tempdir().expect("tempdir");
        let database_url = format!(
            "sqlite://{}?mode=rwc",
            directory.path().join("app.db").display()
        );
        let db = connect_database(&database_url, true)
            .await
            .expect("connection with WAL");
        let row = db
            .query_one(Statement::from_string(
                DatabaseBackend::Sqlite,
                "PRAGMA journal_mode".to_owned(),
            ))
            .await
            .expect("query")
            .expect("row");
        let journal: String = row.try_get("", "journal_mode").expect("mode");
        assert_eq!(journal.to_lowercase(), "wal");
        let row = db
            .query_one(Statement::from_string(
                DatabaseBackend::Sqlite,
                "PRAGMA foreign_keys".to_owned(),
            ))
            .await
            .expect("query")
            .expect("row");
        let foreign_keys: i64 = row.try_get("", "foreign_keys").expect("foreign keys");
        assert_eq!(foreign_keys, 1);
    }
}
