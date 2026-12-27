use async_trait::async_trait;
use sea_orm::{ConnectionTrait, DatabaseBackend, DatabaseConnection, DbErr, Statement, Value};

pub const MAX_PAGE_SIZE: u64 = 200;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountRecord {
    pub id: String,
    pub threads_user_id: String,
    pub username: String,
    pub display_name: Option<String>,
    pub profile_picture_url: Option<String>,
    pub encrypted_access_token: String,
    pub token_issued_at: String,
    pub token_expires_at: String,
    pub granted_scopes: String,
    pub status: String,
    pub created_at: String,
    pub updated_at: String,
}

#[async_trait]
pub trait AccountRepository: Send + Sync {
    async fn create(&self, account: &AccountRecord) -> Result<(), DbErr>;
    async fn save_linked(&self, account: &AccountRecord) -> Result<(), DbErr>;
    async fn find_by_id(&self, id: &str) -> Result<Option<AccountRecord>, DbErr>;
    async fn find_by_user_id(&self, user_id: &str) -> Result<Option<AccountRecord>, DbErr>;
    async fn list(&self, limit: u64, offset: u64) -> Result<Vec<AccountRecord>, DbErr>;
    async fn update_status(&self, id: &str, status: &str) -> Result<u64, DbErr>;
    async fn update_token(
        &self,
        id: &str,
        encrypted_access_token: &str,
        token_issued_at: &str,
        token_expires_at: &str,
    ) -> Result<u64, DbErr>;
    async fn delete(&self, id: &str) -> Result<u64, DbErr>;
}

#[derive(Clone)]
pub struct SqliteRepository {
    db: DatabaseConnection,
}

impl SqliteRepository {
    pub fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }

    fn statement(sql: &str, values: Vec<Value>) -> Statement {
        Statement::from_sql_and_values(DatabaseBackend::Sqlite, sql, values)
    }

    fn map_account(row: sea_orm::QueryResult) -> Result<AccountRecord, DbErr> {
        Ok(AccountRecord {
            id: row.try_get("", "id")?,
            threads_user_id: row.try_get("", "threads_user_id")?,
            username: row.try_get("", "username")?,
            display_name: row.try_get("", "display_name")?,
            profile_picture_url: row.try_get("", "profile_picture_url")?,
            encrypted_access_token: row.try_get("", "encrypted_access_token")?,
            token_issued_at: row.try_get("", "token_issued_at")?,
            token_expires_at: row.try_get("", "token_expires_at")?,
            granted_scopes: row.try_get("", "granted_scopes")?,
            status: row.try_get("", "status")?,
            created_at: row.try_get("", "created_at")?,
            updated_at: row.try_get("", "updated_at")?,
        })
    }
}

#[async_trait]
impl AccountRepository for SqliteRepository {
    async fn create(&self, account: &AccountRecord) -> Result<(), DbErr> {
        self.db.execute(Self::statement(
            "INSERT INTO accounts (id, threads_user_id, username, display_name, profile_picture_url, encrypted_access_token, token_issued_at, token_expires_at, granted_scopes, status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            vec![account.id.clone().into(), account.threads_user_id.clone().into(), account.username.clone().into(),
                 account.display_name.clone().into(), account.profile_picture_url.clone().into(),
                 account.encrypted_access_token.clone().into(), account.token_issued_at.clone().into(),
                 account.token_expires_at.clone().into(), account.granted_scopes.clone().into(), account.status.clone().into(),
                 account.created_at.clone().into(), account.updated_at.clone().into()],
        )).await?;
        Ok(())
    }

    async fn save_linked(&self, account: &AccountRecord) -> Result<(), DbErr> {
        self.db
            .execute(Self::statement(
                "INSERT INTO accounts (id, threads_user_id, username, display_name, profile_picture_url, encrypted_access_token, token_issued_at, token_expires_at, granted_scopes, status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(threads_user_id) DO UPDATE SET username = excluded.username, display_name = excluded.display_name, profile_picture_url = excluded.profile_picture_url, encrypted_access_token = excluded.encrypted_access_token, token_issued_at = excluded.token_issued_at, token_expires_at = excluded.token_expires_at, granted_scopes = excluded.granted_scopes, status = 'active', last_error = NULL, updated_at = excluded.updated_at",
                vec![
                    account.id.clone().into(), account.threads_user_id.clone().into(), account.username.clone().into(),
                    account.display_name.clone().into(), account.profile_picture_url.clone().into(),
                    account.encrypted_access_token.clone().into(), account.token_issued_at.clone().into(),
                    account.token_expires_at.clone().into(), account.granted_scopes.clone().into(), account.status.clone().into(),
                    account.created_at.clone().into(), account.updated_at.clone().into(),
                ],
            ))
            .await?;
        Ok(())
    }

    async fn find_by_user_id(&self, user_id: &str) -> Result<Option<AccountRecord>, DbErr> {
        self.db.query_one(Self::statement(
            "SELECT id, threads_user_id, username, display_name, profile_picture_url, encrypted_access_token, token_issued_at, token_expires_at, granted_scopes, status, created_at, updated_at FROM accounts WHERE threads_user_id = ?",
            vec![user_id.to_owned().into()],
        )).await?.map(Self::map_account).transpose()
    }

    async fn find_by_id(&self, id: &str) -> Result<Option<AccountRecord>, DbErr> {
        self.db
            .query_one(Self::statement(
                "SELECT id, threads_user_id, username, display_name, profile_picture_url, encrypted_access_token, token_issued_at, token_expires_at, granted_scopes, status, created_at, updated_at FROM accounts WHERE id = ?",
                vec![id.to_owned().into()],
            ))
            .await?
            .map(Self::map_account)
            .transpose()
    }

    async fn list(&self, limit: u64, offset: u64) -> Result<Vec<AccountRecord>, DbErr> {
        let limit = limit.clamp(1, MAX_PAGE_SIZE);
        let rows = self.db.query_all(Self::statement(
            "SELECT id, threads_user_id, username, display_name, profile_picture_url, encrypted_access_token, token_issued_at, token_expires_at, granted_scopes, status, created_at, updated_at FROM accounts ORDER BY created_at DESC, id ASC LIMIT ? OFFSET ?",
            vec![limit.into(), offset.into()],
        )).await?;
        rows.into_iter().map(Self::map_account).collect()
    }

    async fn update_status(&self, id: &str, status: &str) -> Result<u64, DbErr> {
        let result = self
            .db
            .execute(Self::statement(
                "UPDATE accounts SET status = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?",
                vec![status.to_owned().into(), id.to_owned().into()],
            ))
            .await?;
        Ok(result.rows_affected())
    }

    async fn update_token(
        &self,
        id: &str,
        encrypted_access_token: &str,
        token_issued_at: &str,
        token_expires_at: &str,
    ) -> Result<u64, DbErr> {
        let result = self
            .db
            .execute(Self::statement(
                "UPDATE accounts SET encrypted_access_token = ?, token_issued_at = ?, token_expires_at = ?, status = 'active', last_error = NULL, updated_at = CURRENT_TIMESTAMP WHERE id = ?",
                vec![
                    encrypted_access_token.to_owned().into(),
                    token_issued_at.to_owned().into(),
                    token_expires_at.to_owned().into(),
                    id.to_owned().into(),
                ],
            ))
            .await?;
        Ok(result.rows_affected())
    }

    async fn delete(&self, id: &str) -> Result<u64, DbErr> {
        let result = self
            .db
            .execute(Self::statement(
                "DELETE FROM accounts WHERE id = ?",
                vec![id.to_owned().into()],
            ))
            .await?;
        Ok(result.rows_affected())
    }
}

#[cfg(test)]
mod tests {
    use sea_orm::{ConnectionTrait, Database, DatabaseBackend, Statement};
    use sea_orm_migration::MigratorTrait;

    use super::*;
    use crate::migration::Migrator;

    fn account(id: usize) -> AccountRecord {
        AccountRecord {
            id: format!("id-{id}"),
            threads_user_id: format!("user-{id}"),
            username: format!("user{id}"),
            display_name: None,
            profile_picture_url: None,
            encrypted_access_token: "opaque-ciphertext".to_owned(),
            token_issued_at: "2026-01-01 00:00:00".to_owned(),
            token_expires_at: "2026-03-02 00:00:00".to_owned(),
            granted_scopes: "threads_basic".to_owned(),
            status: "active".to_owned(),
            created_at: format!("2026-01-0{id} 00:00:00"),
            updated_at: "2026-01-01 00:00:00".to_owned(),
        }
    }

    async fn repository() -> SqliteRepository {
        let db = Database::connect("sqlite::memory:").await.expect("sqlite");
        db.execute(Statement::from_string(
            DatabaseBackend::Sqlite,
            "PRAGMA foreign_keys = ON".to_owned(),
        ))
        .await
        .expect("foreign keys");
        Migrator::up(&db, None).await.expect("migration");
        SqliteRepository::new(db)
    }

    #[tokio::test]
    async fn account_repository_supports_crud_and_pagination() {
        let repository = repository().await;
        for index in 1..=3 {
            repository
                .create(&account(index))
                .await
                .expect("insert account");
        }
        assert_eq!(
            repository
                .find_by_user_id("user-2")
                .await
                .expect("lookup")
                .expect("record")
                .username,
            "user2"
        );
        assert_eq!(
            repository
                .list(1, 0)
                .await
                .expect("page one")
                .iter()
                .map(|a| a.id.as_str())
                .collect::<Vec<_>>(),
            ["id-3"]
        );
        assert_eq!(
            repository.list(1000, 1).await.expect("clamped page").len(),
            2
        );
        assert_eq!(
            repository
                .update_status("id-2", "revoked")
                .await
                .expect("update"),
            1
        );
        assert_eq!(
            repository
                .find_by_user_id("user-2")
                .await
                .expect("lookup")
                .expect("record")
                .status,
            "revoked"
        );
        assert_eq!(repository.delete("id-2").await.expect("delete"), 1);
        assert!(
            repository
                .find_by_user_id("user-2")
                .await
                .expect("lookup")
                .is_none()
        );
    }
}
