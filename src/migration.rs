use sea_orm_migration::prelude::*;

pub struct Migrator;

#[async_trait::async_trait]
impl MigratorTrait for Migrator {
    fn migrations() -> Vec<Box<dyn MigrationTrait>> {
        vec![
            Box::new(m20261210_000001_initial::Migration),
            Box::new(m20261210_000002_post_item_media_alt_text::Migration),
            Box::new(m20261211_000003_backfill_granted_scopes::Migration),
        ]
    }
}

mod m20261210_000001_initial {
    use sea_orm_migration::prelude::*;

    #[derive(DeriveMigrationName)]
    pub struct Migration;

    #[async_trait::async_trait]
    impl MigrationTrait for Migration {
        async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
            let statements = [
                "CREATE TABLE accounts (id TEXT PRIMARY KEY NOT NULL, threads_user_id TEXT NOT NULL UNIQUE, username TEXT NOT NULL, display_name TEXT NULL, profile_picture_url TEXT NULL, encrypted_access_token TEXT NOT NULL, token_issued_at DATETIME NOT NULL, token_expires_at DATETIME NOT NULL, granted_scopes TEXT NOT NULL, status TEXT NOT NULL, last_error TEXT NULL, created_at DATETIME NOT NULL, updated_at DATETIME NOT NULL)",
                "CREATE TABLE media_assets (id TEXT PRIMARY KEY NOT NULL, access_token TEXT NOT NULL UNIQUE, kind TEXT NOT NULL, original_filename TEXT NOT NULL, mime_type TEXT NOT NULL, byte_size INTEGER NOT NULL, storage_key TEXT NOT NULL, width INTEGER NULL, height INTEGER NULL, duration_sec REAL NULL, expires_at DATETIME NULL, created_at DATETIME NOT NULL)",
                "CREATE TABLE recurring_rules (id TEXT PRIMARY KEY NOT NULL, account_id TEXT NOT NULL, name TEXT NOT NULL, cron_expr TEXT NOT NULL, timezone TEXT NOT NULL, selection_mode TEXT NOT NULL, next_run_at DATETIME NOT NULL, last_run_at DATETIME NULL, enabled INTEGER NOT NULL DEFAULT 1, misfire_policy TEXT NOT NULL DEFAULT 'skip', created_at DATETIME NOT NULL, updated_at DATETIME NOT NULL, FOREIGN KEY(account_id) REFERENCES accounts(id))",
                "CREATE TABLE posts (id TEXT PRIMARY KEY NOT NULL, account_id TEXT NOT NULL, post_type TEXT NOT NULL, status TEXT NOT NULL, scheduled_at DATETIME NULL, published_at DATETIME NULL, locked_at DATETIME NULL, lock_owner TEXT NULL, retry_count INTEGER NOT NULL DEFAULT 0, next_retry_at DATETIME NULL, last_error_code TEXT NULL, last_error TEXT NULL, source TEXT NOT NULL, recurring_rule_id TEXT NULL, created_at DATETIME NOT NULL, updated_at DATETIME NOT NULL, FOREIGN KEY(account_id) REFERENCES accounts(id), FOREIGN KEY(recurring_rule_id) REFERENCES recurring_rules(id))",
                "CREATE TABLE post_items (id TEXT PRIMARY KEY NOT NULL, post_id TEXT NOT NULL, sequence_order INTEGER NOT NULL, text_body TEXT NOT NULL DEFAULT '', status TEXT NOT NULL, threads_container_id TEXT NULL, container_created_at DATETIME NULL, threads_post_id TEXT NULL, retry_count INTEGER NOT NULL DEFAULT 0, last_error_code TEXT NULL, last_error TEXT NULL, published_at DATETIME NULL, UNIQUE(post_id, sequence_order), FOREIGN KEY(post_id) REFERENCES posts(id) ON DELETE CASCADE)",
                "CREATE TABLE post_item_media (id TEXT PRIMARY KEY NOT NULL, post_item_id TEXT NOT NULL, media_asset_id TEXT NOT NULL, sort_order INTEGER NOT NULL, UNIQUE(post_item_id, sort_order), FOREIGN KEY(post_item_id) REFERENCES post_items(id) ON DELETE CASCADE, FOREIGN KEY(media_asset_id) REFERENCES media_assets(id))",
                "CREATE TABLE recurring_stock_items (id TEXT PRIMARY KEY NOT NULL, rule_id TEXT NOT NULL, text_body TEXT NOT NULL, used_count INTEGER NOT NULL DEFAULT 0, last_used_at DATETIME NULL, enabled INTEGER NOT NULL DEFAULT 1, created_at DATETIME NOT NULL, FOREIGN KEY(rule_id) REFERENCES recurring_rules(id) ON DELETE CASCADE)",
                "CREATE TABLE recurring_stock_media (id TEXT PRIMARY KEY NOT NULL, stock_item_id TEXT NOT NULL, media_asset_id TEXT NOT NULL, sort_order INTEGER NOT NULL, FOREIGN KEY(stock_item_id) REFERENCES recurring_stock_items(id) ON DELETE CASCADE, FOREIGN KEY(media_asset_id) REFERENCES media_assets(id))",
                "CREATE TABLE post_insights (id TEXT PRIMARY KEY NOT NULL, post_item_id TEXT NOT NULL, threads_post_id TEXT NOT NULL, views BIGINT NULL, likes BIGINT NULL, replies BIGINT NULL, reposts BIGINT NULL, quotes BIGINT NULL, shares BIGINT NULL, collected_at DATETIME NOT NULL, FOREIGN KEY(post_item_id) REFERENCES post_items(id) ON DELETE CASCADE)",
                "CREATE TABLE account_daily_metrics (id TEXT PRIMARY KEY NOT NULL, account_id TEXT NOT NULL, metric_date TEXT NOT NULL, followers_count BIGINT NULL, views BIGINT NULL, likes BIGINT NULL, replies BIGINT NULL, reposts BIGINT NULL, quotes BIGINT NULL, clicks BIGINT NULL, collected_at DATETIME NOT NULL, UNIQUE(account_id, metric_date), FOREIGN KEY(account_id) REFERENCES accounts(id) ON DELETE CASCADE)",
                "CREATE TABLE audit_logs (id TEXT PRIMARY KEY NOT NULL, actor TEXT NOT NULL, action TEXT NOT NULL, target_type TEXT NULL, target_id TEXT NULL, detail_json TEXT NULL, created_at DATETIME NOT NULL)",
                "CREATE TABLE jobs (id TEXT PRIMARY KEY NOT NULL, job_type TEXT NOT NULL, payload_json TEXT NOT NULL DEFAULT '{}', status TEXT NOT NULL, scheduled_at DATETIME NOT NULL, started_at DATETIME NULL, completed_at DATETIME NULL, attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT NULL, created_at DATETIME NOT NULL, updated_at DATETIME NOT NULL)",
                "CREATE INDEX idx_posts_account_id ON posts(account_id)",
                "CREATE INDEX idx_posts_status ON posts(status)",
                "CREATE INDEX idx_posts_scheduled_at ON posts(scheduled_at)",
                "CREATE INDEX idx_posts_status_scheduled ON posts(status, scheduled_at)",
                "CREATE INDEX idx_posts_status_retry ON posts(status, next_retry_at)",
                "CREATE INDEX idx_post_items_post_id ON post_items(post_id)",
                "CREATE INDEX idx_post_items_threads_post_id ON post_items(threads_post_id)",
                "CREATE INDEX idx_recurring_rules_account_id ON recurring_rules(account_id)",
                "CREATE INDEX idx_recurring_rules_next_run_at ON recurring_rules(next_run_at)",
                "CREATE INDEX idx_recurring_stock_rule_id ON recurring_stock_items(rule_id)",
                "CREATE INDEX idx_post_insights_post_item_id ON post_insights(post_item_id)",
                "CREATE INDEX idx_post_insights_threads_post_id ON post_insights(threads_post_id)",
                "CREATE INDEX idx_post_insights_collected_at ON post_insights(collected_at)",
                "CREATE INDEX idx_account_daily_account_id ON account_daily_metrics(account_id)",
                "CREATE INDEX idx_audit_logs_created_at ON audit_logs(created_at)",
                "CREATE INDEX idx_jobs_status_scheduled_at ON jobs(status, scheduled_at)",
                "CREATE INDEX idx_jobs_type_status ON jobs(job_type, status)",
                "CREATE INDEX idx_posts_status_locked_at ON posts(status, locked_at)",
                "CREATE INDEX idx_post_items_status_published_at ON post_items(status, published_at)",
                "CREATE INDEX idx_post_item_media_asset_id ON post_item_media(media_asset_id)",
                "CREATE INDEX idx_recurring_stock_media_asset_id ON recurring_stock_media(media_asset_id)",
                "CREATE INDEX idx_audit_logs_throttle ON audit_logs(actor, action, target_type, target_id, created_at)",
            ];
            for sql in statements {
                manager.get_connection().execute_unprepared(sql).await?;
            }
            Ok(())
        }

        async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
            for table in [
                "jobs",
                "audit_logs",
                "account_daily_metrics",
                "post_insights",
                "recurring_stock_media",
                "recurring_stock_items",
                "post_item_media",
                "post_items",
                "posts",
                "recurring_rules",
                "media_assets",
                "accounts",
            ] {
                manager
                    .get_connection()
                    .execute_unprepared(&format!("DROP TABLE IF EXISTS {table}"))
                    .await?;
            }
            Ok(())
        }
    }
}

mod m20261210_000002_post_item_media_alt_text {
    use sea_orm_migration::prelude::*;

    pub struct Migration;

    impl MigrationName for Migration {
        fn name(&self) -> &str {
            "m20261210_000002_post_item_media_alt_text"
        }
    }

    #[async_trait::async_trait]
    impl MigrationTrait for Migration {
        async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
            manager
                .get_connection()
                .execute_unprepared("ALTER TABLE post_item_media ADD COLUMN alt_text TEXT NULL")
                .await?;
            Ok(())
        }

        async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
            manager
                .get_connection()
                .execute_unprepared("ALTER TABLE post_item_media DROP COLUMN alt_text")
                .await?;
            Ok(())
        }
    }
}

mod m20261211_000003_backfill_granted_scopes {
    use sea_orm_migration::prelude::*;

    pub struct Migration;

    impl MigrationName for Migration {
        fn name(&self) -> &str {
            "m20261211_000003_backfill_granted_scopes"
        }
    }

    #[async_trait::async_trait]
    impl MigrationTrait for Migration {
        async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
            // Accounts linked before v0.1.4 stored an empty granted_scopes
            // because Meta's OAuth callback carries no `scope` parameter
            // (verified in production on 2026-12-11). The authorization
            // request always asks for exactly these five scopes, so an
            // active account with an empty list was granted that set.
            // Non-active rows (e.g. the synthetic demo seed) are left alone.
            manager
                .get_connection()
                .execute_unprepared(
                    "UPDATE accounts SET granted_scopes = 'threads_basic,threads_content_publish,threads_manage_insights,threads_read_replies,threads_manage_replies' WHERE granted_scopes = '' AND status = 'active'",
                )
                .await?;
            Ok(())
        }

        async fn down(&self, _manager: &SchemaManager) -> Result<(), DbErr> {
            // Data backfill only; which rows were originally empty is not
            // recoverable, and blanking real grants would be wrong.
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use sea_orm::{ConnectionTrait, Database, DatabaseBackend, Statement};
    use sea_orm_migration::MigratorTrait;

    use super::Migrator;

    #[tokio::test]
    async fn creates_twelve_spec_and_scheduler_tables_and_migration_round_trips() {
        let db = Database::connect("sqlite::memory:")
            .await
            .expect("in-memory sqlite");
        db.execute(Statement::from_string(
            DatabaseBackend::Sqlite,
            "PRAGMA foreign_keys = ON".to_owned(),
        ))
        .await
        .expect("foreign keys");
        Migrator::up(&db, None).await.expect("migration up");
        Migrator::up(&db, None)
            .await
            .expect("re-running migration is safe");
        let row = db.query_one(Statement::from_string(
            DatabaseBackend::Sqlite,
            "SELECT COUNT(*) AS count FROM sqlite_master WHERE type='table' AND name NOT LIKE 'seaql_migrations'".to_owned(),
        )).await.expect("query").expect("count row");
        let count: i64 = row.try_get("", "count").expect("count column");
        assert_eq!(count, 12);
        Migrator::down(&db, None).await.expect("migration down");
        let row = db
            .query_one(Statement::from_string(
                DatabaseBackend::Sqlite,
                "SELECT COUNT(*) AS count FROM sqlite_master WHERE type='table' AND name NOT LIKE 'seaql_migrations'".to_owned(),
            ))
            .await
            .expect("query after migration down")
            .expect("count row after migration down");
        let count: i64 = row
            .try_get("", "count")
            .expect("count column after migration down");
        assert_eq!(count, 0);
        Migrator::up(&db, None)
            .await
            .expect("migration up after down");
    }

    #[tokio::test]
    async fn backfill_fills_empty_scopes_for_active_accounts_only() {
        let db = Database::connect("sqlite::memory:")
            .await
            .expect("in-memory sqlite");
        Migrator::up(&db, Some(2))
            .await
            .expect("migrations before backfill");
        for (id, scopes, status) in [
            ("linked", "", "active"),
            ("partial", "threads_basic", "active"),
            ("demo", "", "revoked"),
        ] {
            db.execute(Statement::from_string(
                DatabaseBackend::Sqlite,
                format!("INSERT INTO accounts (id, threads_user_id, username, encrypted_access_token, token_issued_at, token_expires_at, granted_scopes, status, created_at, updated_at) VALUES ('{id}', 'u-{id}', '{id}', 'x', 'x', 'x', '{scopes}', '{status}', 'x', 'x')"),
            ))
            .await
            .expect("seed account");
        }
        Migrator::up(&db, None).await.expect("backfill migration");
        let rows = db
            .query_all(Statement::from_string(
                DatabaseBackend::Sqlite,
                "SELECT id, granted_scopes FROM accounts ORDER BY id".to_owned(),
            ))
            .await
            .expect("query accounts");
        let scopes: Vec<(String, String)> = rows
            .iter()
            .map(|row| {
                (
                    row.try_get("", "id").expect("id"),
                    row.try_get("", "granted_scopes").expect("scopes"),
                )
            })
            .collect();
        assert_eq!(
            scopes,
            vec![
                ("demo".to_owned(), String::new()),
                (
                    "linked".to_owned(),
                    "threads_basic,threads_content_publish,threads_manage_insights,threads_read_replies,threads_manage_replies".to_owned()
                ),
                ("partial".to_owned(), "threads_basic".to_owned()),
            ]
        );
    }

    #[tokio::test]
    async fn sqlite_enforces_foreign_keys() {
        let db = Database::connect("sqlite::memory:")
            .await
            .expect("in-memory sqlite");
        db.execute(Statement::from_string(
            DatabaseBackend::Sqlite,
            "PRAGMA foreign_keys = ON".to_owned(),
        ))
        .await
        .expect("foreign keys");
        Migrator::up(&db, None).await.expect("migration up");
        let result = db.execute(Statement::from_string(DatabaseBackend::Sqlite,
            "INSERT INTO posts(id, account_id, post_type, status, source, created_at, updated_at) VALUES ('p','missing','single','draft','web','now','now')".to_owned())).await;
        assert!(result.is_err());
    }
}
