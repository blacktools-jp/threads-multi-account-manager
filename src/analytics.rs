use chrono::{DateTime, Duration, NaiveDate, Utc};
use chrono_tz::Tz;
use futures::StreamExt;
use sea_orm::{ConnectionTrait, DatabaseBackend, DatabaseConnection, DbErr, Statement, Value};
use tokio::sync::Semaphore;

use crate::{
    crypto::decrypt_text,
    repository::{AccountRecord, AccountRepository, SqliteRepository},
    threads_api::{MediaInsights, ThreadsApiClient, UserInsights},
};

const INSIGHTS_SINCE_FLOOR: i64 = 1_712_991_600;

#[derive(Debug, thiserror::Error)]
pub enum AnalyticsError {
    #[error("analytics database operation failed")]
    Database(#[from] DbErr),
    #[error("analytics API request failed")]
    Api(#[from] crate::threads_api::ThreadsError),
    #[error("analytics token could not be decrypted")]
    Token,
}

#[derive(Clone)]
pub struct AnalyticsRepository {
    db: DatabaseConnection,
}

impl AnalyticsRepository {
    pub fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }

    fn statement(sql: &str, values: Vec<Value>) -> Statement {
        Statement::from_sql_and_values(DatabaseBackend::Sqlite, sql, values)
    }

    pub async fn insert_post_insights(
        &self,
        post_item_id: &str,
        media_id: &str,
        metrics: &MediaInsights,
        now: DateTime<Utc>,
    ) -> Result<(), DbErr> {
        self.db.execute(Self::statement(
            "INSERT INTO post_insights (id, post_item_id, threads_post_id, views, likes, replies, reposts, quotes, shares, collected_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            vec![uuid::Uuid::new_v4().to_string().into(), post_item_id.to_owned().into(), media_id.to_owned().into(),
                metrics.views.into(), metrics.likes.into(), metrics.replies.into(), metrics.reposts.into(), metrics.quotes.into(), metrics.shares.into(), format_timestamp(now).into()],
        )).await?;
        Ok(())
    }

    pub async fn upsert_daily_metrics(
        &self,
        account_id: &str,
        metric_date: NaiveDate,
        metrics: &UserInsights,
        now: DateTime<Utc>,
    ) -> Result<(), DbErr> {
        self.db.execute(Self::statement(
            "INSERT INTO account_daily_metrics (id, account_id, metric_date, followers_count, views, likes, replies, reposts, quotes, clicks, collected_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(account_id, metric_date) DO UPDATE SET views = excluded.views, likes = excluded.likes, replies = excluded.replies, reposts = excluded.reposts, quotes = excluded.quotes, clicks = excluded.clicks, collected_at = excluded.collected_at",
            vec![uuid::Uuid::new_v4().to_string().into(), account_id.to_owned().into(), metric_date.format("%Y-%m-%d").to_string().into(),
                metrics.followers_count.into(), metrics.views.into(), metrics.likes.into(), metrics.replies.into(), metrics.reposts.into(), metrics.quotes.into(), metrics.clicks.into(), format_timestamp(now).into()],
        )).await?;
        Ok(())
    }

    pub async fn upsert_followers_snapshot(
        &self,
        account_id: &str,
        metric_date: NaiveDate,
        followers_count: Option<i64>,
        now: DateTime<Utc>,
    ) -> Result<(), DbErr> {
        self.db.execute(Self::statement(
            "INSERT INTO account_daily_metrics (id, account_id, metric_date, followers_count, views, likes, replies, reposts, quotes, clicks, collected_at) VALUES (?, ?, ?, ?, NULL, NULL, NULL, NULL, NULL, NULL, ?) ON CONFLICT(account_id, metric_date) DO UPDATE SET followers_count = excluded.followers_count, collected_at = excluded.collected_at",
            vec![uuid::Uuid::new_v4().to_string().into(), account_id.to_owned().into(), metric_date.format("%Y-%m-%d").to_string().into(), followers_count.into(), format_timestamp(now).into()],
        )).await?;
        Ok(())
    }
}

pub fn engagement_rate(metrics: &MediaInsights) -> Option<f64> {
    let views = metrics.views?;
    if views == 0
        || [
            metrics.likes,
            metrics.replies,
            metrics.reposts,
            metrics.quotes,
        ]
        .iter()
        .all(Option::is_none)
    {
        return None;
    }
    let interactions: i64 = [
        metrics.likes,
        metrics.replies,
        metrics.reposts,
        metrics.quotes,
    ]
    .into_iter()
    .flatten()
    .sum();
    Some(interactions as f64 / views as f64)
}

#[derive(Clone)]
pub struct AnalyticsService<A> {
    db: DatabaseConnection,
    api: A,
    encryption_key: [u8; 32],
    concurrency: std::sync::Arc<Semaphore>,
}

impl<A: ThreadsApiClient> AnalyticsService<A> {
    pub fn new(db: DatabaseConnection, api: A, encryption_key: [u8; 32]) -> Self {
        Self {
            db,
            api,
            encryption_key,
            concurrency: std::sync::Arc::new(Semaphore::new(2)),
        }
    }

    pub async fn collect(&self, now: DateTime<Utc>, timezone: Tz) -> Result<(), AnalyticsError> {
        let account_repo = SqliteRepository::new(self.db.clone());
        let mut active_accounts = Vec::new();
        let mut offset = 0u64;
        loop {
            let page = account_repo.list(200, offset).await?;
            if page.is_empty() {
                break;
            }
            offset += page.len() as u64;
            active_accounts.extend(
                page.into_iter()
                    .filter(|account| account.status == "active"),
            );
        }
        let repository = AnalyticsRepository::new(self.db.clone());
        let semaphore = self.concurrency.clone();
        futures::stream::iter(active_accounts)
            .map(|account| {
                let semaphore = semaphore.clone();
                let repository = repository.clone();
                async move {
                    let Ok(_permit) = semaphore.acquire_owned().await else {
                        return;
                    };
                    if let Err(error) = self
                        .collect_account(&repository, &account, now, timezone)
                        .await
                    {
                        tracing::warn!(account_id = %account.id, error = %error, "analytics collection failed for account");
                    }
                }
            })
            .buffer_unordered(2)
            .collect::<Vec<_>>()
            .await;
        Ok(())
    }

    async fn collect_account(
        &self,
        repository: &AnalyticsRepository,
        account: &AccountRecord,
        now: DateTime<Utc>,
        timezone: Tz,
    ) -> Result<(), AnalyticsError> {
        let token = decrypt_text(&self.encryption_key, &account.encrypted_access_token)
            .map_err(|_| AnalyticsError::Token)?;
        let rows = self.db.query_all(AnalyticsRepository::statement(
            "SELECT i.id, i.threads_post_id FROM post_items i JOIN posts p ON p.id = i.post_id WHERE p.account_id = ? AND i.status = 'published' AND i.threads_post_id IS NOT NULL AND i.published_at >= ? AND (i.published_at > ? OR NOT EXISTS (SELECT 1 FROM post_insights s WHERE s.post_item_id = i.id AND s.collected_at >= ?)) ORDER BY i.published_at DESC LIMIT 500",
            vec![account.id.clone().into(), format_timestamp(now - Duration::days(30)).into(), format_timestamp(now - Duration::hours(24)).into(), format_timestamp(now - Duration::hours(24)).into()],
        )).await?;
        for row in rows {
            let item_id: String = row.try_get("", "id")?;
            let media_id: String = row.try_get("", "threads_post_id")?;
            match self.api.get_media_insights(&token, &media_id).await {
                Ok(metrics) => {
                    repository
                        .insert_post_insights(&item_id, &media_id, &metrics, now)
                        .await?;
                }
                Err(crate::threads_api::ThreadsError::Api(api_err))
                    if api_err.class == crate::error::ErrorClass::TokenExpired =>
                {
                    let _ = SqliteRepository::new(self.db.clone())
                        .update_status(&account.id, "token_expired")
                        .await;
                    return Err(crate::threads_api::ThreadsError::Api(api_err).into());
                }
                Err(error) => {
                    tracing::warn!(account_id = %account.id, media_id = %media_id, %error, "media insights fetch failed; continuing");
                }
            }
        }
        let local_today = now.with_timezone(&timezone).date_naive();
        let local_yesterday = local_today.pred_opt().unwrap_or_else(|| now.date_naive());
        let utc_yesterday = now
            .date_naive()
            .pred_opt()
            .unwrap_or_else(|| now.date_naive());
        let since = utc_yesterday
            .and_hms_opt(0, 0, 0)
            .map(|time| time.and_utc().timestamp())
            .unwrap_or(INSIGHTS_SINCE_FLOOR)
            .max(INSIGHTS_SINCE_FLOOR);
        let until = now
            .date_naive()
            .and_hms_opt(0, 0, 0)
            .map(|time| time.and_utc().timestamp())
            .unwrap_or(now.timestamp());
        if since < until {
            let metrics = self
                .api
                .get_user_insights(&token, &account.threads_user_id, since, until)
                .await?;
            let mut daily_metrics = metrics.clone();
            daily_metrics.followers_count = None;
            repository
                .upsert_daily_metrics(&account.id, local_yesterday, &daily_metrics, now)
                .await?;
            repository
                .upsert_followers_snapshot(&account.id, local_today, metrics.followers_count, now)
                .await?;
        }
        Ok(())
    }
}

fn format_timestamp(value: DateTime<Utc>) -> String {
    value.format("%Y-%m-%d %H:%M:%S").to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::threads_api::{
        ContainerState, CreateContainerRequest, HttpThreadsApiClient, LongToken, PublishingLimit,
        ShortToken, ThreadsError, ThreadsProfile,
    };
    use async_trait::async_trait;
    use chrono::TimeZone;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    #[test]
    fn engagement_rate_handles_zero_views_null_mix_and_all_null() {
        assert_eq!(
            engagement_rate(&MediaInsights {
                views: Some(0),
                likes: Some(2),
                ..Default::default()
            }),
            None
        );
        assert_eq!(
            engagement_rate(&MediaInsights {
                views: None,
                likes: Some(2),
                ..Default::default()
            }),
            None
        );
        assert_eq!(
            engagement_rate(&MediaInsights {
                views: Some(10),
                likes: Some(2),
                replies: None,
                reposts: Some(1),
                quotes: None,
                shares: Some(20)
            }),
            Some(0.3)
        );
        assert_eq!(
            engagement_rate(&MediaInsights {
                views: Some(10),
                ..Default::default()
            }),
            None
        );
    }

    struct AnalyticsFake {
        media_calls: Arc<AtomicUsize>,
        user_calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl ThreadsApiClient for AnalyticsFake {
        async fn build_authorize_url(&self, _: &str) -> String {
            String::new()
        }
        async fn exchange_code(
            &self,
            _: &str,
        ) -> Result<ShortToken, crate::threads_api::ThreadsError> {
            Err(ThreadsError::Network)
        }
        async fn exchange_long_lived(&self, _: &str) -> Result<LongToken, ThreadsError> {
            Err(ThreadsError::Network)
        }
        async fn refresh_long_lived(&self, _: &str) -> Result<LongToken, ThreadsError> {
            Err(ThreadsError::Network)
        }
        async fn get_me(&self, _: &str) -> Result<ThreadsProfile, ThreadsError> {
            Err(ThreadsError::Network)
        }
        async fn create_container(
            &self,
            _: &str,
            _: &str,
            _: CreateContainerRequest,
        ) -> Result<String, ThreadsError> {
            Err(ThreadsError::Network)
        }
        async fn get_container_status(
            &self,
            _: &str,
            _: &str,
        ) -> Result<ContainerState, ThreadsError> {
            Err(ThreadsError::Network)
        }
        async fn publish_container(
            &self,
            _: &str,
            _: &str,
            _: &str,
        ) -> Result<String, ThreadsError> {
            Err(ThreadsError::Network)
        }
        async fn get_publishing_limit(
            &self,
            _: &str,
            _: &str,
        ) -> Result<PublishingLimit, ThreadsError> {
            Err(ThreadsError::Network)
        }
        async fn get_media_insights(
            &self,
            _: &str,
            _: &str,
        ) -> Result<MediaInsights, ThreadsError> {
            self.media_calls.fetch_add(1, Ordering::SeqCst);
            Ok(MediaInsights::default())
        }
        async fn get_user_insights(
            &self,
            _: &str,
            _: &str,
            _: i64,
            _: i64,
        ) -> Result<UserInsights, ThreadsError> {
            self.user_calls.fetch_add(1, Ordering::SeqCst);
            Ok(UserInsights::default())
        }
    }

    #[tokio::test]
    async fn collection_skips_posts_older_than_thirty_days() {
        use crate::{crypto::encrypt_text, migration::Migrator};
        use sea_orm::{ConnectionTrait, Database, DatabaseBackend, Statement};
        use sea_orm_migration::MigratorTrait;

        let db = Database::connect("sqlite::memory:").await.expect("sqlite");
        Migrator::up(&db, None).await.expect("migration");
        let now = Utc.with_ymd_and_hms(2026, 12, 10, 12, 0, 0).unwrap();
        let encrypted = encrypt_text(&[9; 32], "test-token").expect("token encryption");
        db.execute(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "INSERT INTO accounts (id,threads_user_id,username,encrypted_access_token,token_issued_at,token_expires_at,granted_scopes,status,created_at,updated_at) VALUES ('a','u','user',?,'2026-01-01','2027-01-01','threads_basic','active','2026-01-01','2026-01-01')",
            vec![encrypted.into()],
        )).await.expect("account");
        for (post_id, item_id, age) in [("recent", "recent-item", 10), ("old", "old-item", 31)] {
            let published = format_timestamp(now - Duration::days(age));
            db.execute(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "INSERT INTO posts (id,account_id,post_type,status,source,created_at,updated_at) VALUES (?,'a','single','published','web',?,?)",
                vec![post_id.to_owned().into(), published.clone().into(), published.clone().into()],
            )).await.expect("post");
            db.execute(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "INSERT INTO post_items (id,post_id,sequence_order,text_body,status,threads_post_id,published_at) VALUES (?,?,0,'published','published',?,?)",
                vec![item_id.to_owned().into(), post_id.to_owned().into(), format!("media-{post_id}").into(), published.into()],
            )).await.expect("post item");
        }
        let media_calls = Arc::new(AtomicUsize::new(0));
        let user_calls = Arc::new(AtomicUsize::new(0));
        let service = AnalyticsService::new(
            db.clone(),
            AnalyticsFake {
                media_calls: media_calls.clone(),
                user_calls: user_calls.clone(),
            },
            [9; 32],
        );
        service
            .collect(now, chrono_tz::Asia::Tokyo)
            .await
            .expect("collect");
        assert_eq!(media_calls.load(Ordering::SeqCst), 1);
        assert_eq!(user_calls.load(Ordering::SeqCst), 1);
        let count = db
            .query_one(Statement::from_string(
                DatabaseBackend::Sqlite,
                "SELECT COUNT(*) AS count FROM post_insights WHERE post_item_id='old-item'"
                    .to_owned(),
            ))
            .await
            .expect("query")
            .expect("count");
        assert_eq!(count.try_get::<i64>("", "count").expect("count"), 0);
    }

    #[tokio::test]
    #[ignore = "wiremock requires local TCP binding, denied by this VM sandbox"]
    async fn collection_fetches_and_persists_post_and_daily_insights_over_http() {
        use crate::{crypto::encrypt_text, migration::Migrator};
        use sea_orm::{ConnectionTrait, Database, DatabaseBackend, Statement};
        use sea_orm_migration::MigratorTrait;
        use serde_json::json;
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{method, path, query_param},
        };

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1.0/media-recent/insights"))
            .and(query_param(
                "metric",
                "views,likes,replies,reposts,quotes,shares",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [
                    {"name":"views","values":[{"value":12}]},
                    {"name":"replies","values":[{"value":2}]}
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1.0/user-1/threads_insights"))
            .and(query_param(
                "metric",
                "views,likes,replies,reposts,quotes,clicks,followers_count",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [
                    {"name":"followers_count","values":[{"value":42}]},
                    {"name":"views","values":[{"value":30}]}
                ]
            })))
            .expect(1)
            .mount(&server)
            .await;

        let db = Database::connect("sqlite::memory:").await.expect("sqlite");
        Migrator::up(&db, None).await.expect("migration");
        let now = Utc.with_ymd_and_hms(2026, 12, 10, 12, 0, 0).unwrap();
        let encrypted = encrypt_text(&[9; 32], "fixture-token").expect("token encryption");
        db.execute(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "INSERT INTO accounts (id,threads_user_id,username,encrypted_access_token,token_issued_at,token_expires_at,granted_scopes,status,created_at,updated_at) VALUES ('account-1','user-1','tester',?,'2026-01-01','2027-01-01','threads_basic','active','2026-01-01','2026-01-01')",
            vec![encrypted.into()],
        ))
        .await
        .expect("account");
        let published_at = format_timestamp(now - Duration::hours(10));
        db.execute(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "INSERT INTO posts (id,account_id,post_type,status,source,created_at,updated_at) VALUES ('post-1','account-1','single','published','web',?,?)",
            vec![published_at.clone().into(), published_at.clone().into()],
        ))
        .await
        .expect("post");
        db.execute(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "INSERT INTO post_items (id,post_id,sequence_order,text_body,status,threads_post_id,published_at) VALUES ('item-1','post-1',0,'published','published','media-recent',?)",
            vec![published_at.into()],
        ))
        .await
        .expect("post item");

        let api = HttpThreadsApiClient::new(
            &format!("{}/v1.0", server.uri()),
            "https://threads.example/oauth/authorize",
            "fixture-app-id",
            "fixture-app-secret",
            "https://app.example/oauth/callback",
        )
        .expect("API client");
        AnalyticsService::new(db.clone(), api, [9; 32])
            .collect(now, chrono_tz::Asia::Tokyo)
            .await
            .expect("collect");

        let post = db
            .query_one(Statement::from_string(
                DatabaseBackend::Sqlite,
                "SELECT views, likes, replies FROM post_insights WHERE post_item_id='item-1'"
                    .to_owned(),
            ))
            .await
            .expect("query post insights")
            .expect("post insights");
        assert_eq!(post.try_get::<i64>("", "views").expect("views"), 12);
        assert_eq!(
            post.try_get::<Option<i64>>("", "likes").expect("likes"),
            None
        );
        let daily = db
            .query_one(Statement::from_string(
                DatabaseBackend::Sqlite,
                "SELECT followers_count, views FROM account_daily_metrics WHERE account_id='account-1' AND metric_date='2026-12-09'".to_owned(),
            ))
            .await
            .expect("query daily metrics")
            .expect("daily metrics");
        assert_eq!(
            daily
                .try_get::<Option<i64>>("", "followers_count")
                .expect("followers"),
            None
        );
        assert_eq!(daily.try_get::<i64>("", "views").expect("views"), 30);
        let snapshot = db.query_one(Statement::from_string(
            DatabaseBackend::Sqlite,
            "SELECT followers_count, views FROM account_daily_metrics WHERE account_id='account-1' AND metric_date='2026-12-10'".to_owned(),
        )).await.expect("query snapshot").expect("snapshot");
        assert_eq!(
            snapshot
                .try_get::<Option<i64>>("", "followers_count")
                .expect("followers"),
            Some(42)
        );
        assert_eq!(
            snapshot.try_get::<Option<i64>>("", "views").expect("views"),
            None
        );
        server.verify().await;
    }

    #[tokio::test]
    async fn daily_metric_upsert_preserves_nulls_and_updates_existing_day() {
        use crate::migration::Migrator;
        use sea_orm::Database;
        use sea_orm_migration::MigratorTrait;

        let db = Database::connect("sqlite::memory:").await.expect("sqlite");
        Migrator::up(&db, None).await.expect("migration");
        db.execute(Statement::from_string(DatabaseBackend::Sqlite, "INSERT INTO accounts (id, threads_user_id, username, encrypted_access_token, token_issued_at, token_expires_at, granted_scopes, status, created_at, updated_at) VALUES ('a','u','user','x','x','x','s','active','x','x')".to_owned())).await.expect("account");
        let repository = AnalyticsRepository::new(db.clone());
        let date = NaiveDate::from_ymd_opt(2026, 12, 9).unwrap();
        let first = UserInsights {
            followers_count: Some(30),
            views: Some(10),
            ..Default::default()
        };
        repository
            .upsert_daily_metrics("a", date, &first, Utc::now())
            .await
            .expect("upsert");
        let second = UserInsights {
            followers_count: Some(31),
            views: None,
            ..Default::default()
        };
        repository
            .upsert_daily_metrics("a", date, &second, Utc::now())
            .await
            .expect("upsert again");
        let row = db.query_one(Statement::from_string(DatabaseBackend::Sqlite, "SELECT followers_count, views FROM account_daily_metrics WHERE account_id='a' AND metric_date='2026-12-09'".to_owned())).await.expect("query").expect("row");
        assert_eq!(
            row.try_get::<Option<i64>>("", "followers_count")
                .expect("followers"),
            Some(30)
        );
        assert_eq!(
            row.try_get::<Option<i64>>("", "views").expect("views"),
            None
        );
    }

    #[tokio::test]
    async fn followers_snapshot_is_saved_on_local_today_row() {
        use crate::migration::Migrator;
        use sea_orm::Database;
        use sea_orm_migration::MigratorTrait;

        let db = Database::connect("sqlite::memory:").await.expect("sqlite");
        Migrator::up(&db, None).await.expect("migration");
        db.execute(Statement::from_string(DatabaseBackend::Sqlite, "INSERT INTO accounts (id, threads_user_id, username, encrypted_access_token, token_issued_at, token_expires_at, granted_scopes, status, created_at, updated_at) VALUES ('a','u','user','x','x','x','s','active','x','x')".to_owned())).await.expect("account");
        let repository = AnalyticsRepository::new(db.clone());
        let now = Utc.with_ymd_and_hms(2026, 12, 10, 12, 0, 0).unwrap();
        let yesterday = NaiveDate::from_ymd_opt(2026, 12, 9).unwrap();
        let today = NaiveDate::from_ymd_opt(2026, 12, 10).unwrap();
        repository
            .upsert_daily_metrics(
                "a",
                yesterday,
                &UserInsights {
                    views: Some(25),
                    ..Default::default()
                },
                now,
            )
            .await
            .expect("daily metrics");
        repository
            .upsert_followers_snapshot("a", today, Some(42), now)
            .await
            .expect("followers snapshot");
        repository
            .upsert_daily_metrics(
                "a",
                today,
                &UserInsights {
                    views: Some(30),
                    ..Default::default()
                },
                now + Duration::days(1),
            )
            .await
            .expect("next daily metrics update");

        let rows = db.query_all(Statement::from_string(
            DatabaseBackend::Sqlite,
            "SELECT metric_date, followers_count, views FROM account_daily_metrics ORDER BY metric_date".to_owned(),
        )).await.expect("query");
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows[0].try_get::<String>("", "metric_date").expect("date"),
            "2026-12-09"
        );
        assert_eq!(
            rows[0]
                .try_get::<Option<i64>>("", "followers_count")
                .expect("followers"),
            None
        );
        assert_eq!(
            rows[0].try_get::<Option<i64>>("", "views").expect("views"),
            Some(25)
        );
        assert_eq!(
            rows[1].try_get::<String>("", "metric_date").expect("date"),
            "2026-12-10"
        );
        assert_eq!(
            rows[1]
                .try_get::<Option<i64>>("", "followers_count")
                .expect("followers"),
            Some(42)
        );
        assert_eq!(
            rows[1].try_get::<Option<i64>>("", "views").expect("views"),
            Some(30)
        );
    }
}
