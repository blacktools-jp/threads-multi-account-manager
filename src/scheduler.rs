use chrono::{DateTime, Duration, NaiveDate, TimeZone, Utc};
use chrono_tz::Tz;
use sea_orm::{ConnectionTrait, DatabaseBackend, DatabaseConnection, DbErr, Statement, Value};
use tokio::{sync::watch, time::sleep};

use crate::{
    account_service::refresh_expiring_accounts,
    analytics::AnalyticsService,
    config::AppConfig,
    media::{LocalMediaStorage, MediaRepository},
    post_service::{PostService, PostServiceError},
    recurring::{GenerateOutcome, RecurringError, RecurringService},
    repository::{AccountRepository, SqliteRepository},
    threads_api::ThreadsApiClient,
};

const JOB_TYPES: &[&str] = &[
    "publish_due",
    "retry_due",
    "stuck_recovery",
    "token_refresh",
    "media_cleanup",
    "audit_cleanup",
    "recurring_generate",
    "insights_collect",
];

#[derive(Debug, thiserror::Error)]
pub enum SchedulerError {
    #[error("scheduler analytics collection failed")]
    Analytics(#[from] crate::analytics::AnalyticsError),
    #[error("scheduler database operation failed")]
    Database(#[from] DbErr),
    #[error("scheduler post operation failed")]
    Post(#[from] PostServiceError),
    #[error("scheduler recurring operation failed")]
    Recurring(#[from] RecurringError),
    #[error("scheduler account token refresh failed")]
    Account(#[from] crate::account_service::AccountServiceError),
    #[error("scheduler media cleanup failed")]
    Media(#[from] crate::media::MediaError),
    #[error("scheduler notification failed")]
    Notifier(#[from] crate::notifier::NotifierError),
}

#[derive(Clone)]
pub struct JobRepository {
    db: DatabaseConnection,
}

impl JobRepository {
    pub fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }

    fn statement(sql: &str, values: Vec<Value>) -> Statement {
        Statement::from_sql_and_values(DatabaseBackend::Sqlite, sql, values)
    }

    pub async fn ensure_jobs(&self, now: DateTime<Utc>, timezone: Tz) -> Result<(), DbErr> {
        self.db.execute(Self::statement(
            "UPDATE jobs SET status = 'pending', started_at = NULL, scheduled_at = ?, updated_at = ? WHERE status = 'running' AND started_at <= ?",
            vec![format_timestamp(now).into(), format_timestamp(now).into(), format_timestamp(now - Duration::minutes(15)).into()],
        )).await?;
        for job_type in JOB_TYPES {
            let row = self.db.query_one(Self::statement(
                "SELECT id FROM jobs WHERE job_type = ? AND status IN ('pending', 'running') LIMIT 1",
                vec![(*job_type).to_owned().into()],
            )).await?;
            if row.is_some() {
                continue;
            }
            let scheduled_at = initial_schedule(job_type, now, timezone);
            self.db.execute(Self::statement(
                "INSERT INTO jobs (id, job_type, payload_json, status, scheduled_at, created_at, updated_at) VALUES (?, ?, '{}', 'pending', ?, ?, ?)",
                vec![uuid::Uuid::new_v4().to_string().into(), (*job_type).to_owned().into(), format_timestamp(scheduled_at).into(), format_timestamp(now).into(), format_timestamp(now).into()],
            )).await?;
        }
        Ok(())
    }

    pub async fn claim(&self, job_type: &str, now: DateTime<Utc>) -> Result<Option<String>, DbErr> {
        let row = self.db.query_one(Self::statement(
            "SELECT id FROM jobs WHERE job_type = ? AND status = 'pending' AND scheduled_at <= ? ORDER BY scheduled_at LIMIT 1",
            vec![job_type.to_owned().into(), format_timestamp(now).into()],
        )).await?;
        let Some(row) = row else { return Ok(None) };
        let id: String = row.try_get("", "id")?;
        let result = self.db.execute(Self::statement(
            "UPDATE jobs SET status = 'running', started_at = ?, attempts = attempts + 1, updated_at = ? WHERE id = ? AND status = 'pending' AND scheduled_at <= ?",
            vec![format_timestamp(now).into(), format_timestamp(now).into(), id.clone().into(), format_timestamp(now).into()],
        )).await?;
        Ok((result.rows_affected() == 1).then_some(id))
    }

    pub async fn complete(
        &self,
        id: &str,
        now: DateTime<Utc>,
        next: DateTime<Utc>,
    ) -> Result<(), DbErr> {
        self.db.execute(Self::statement(
            "UPDATE jobs SET status = 'pending', scheduled_at = ?, started_at = NULL, completed_at = ?, attempts = 0, last_error = NULL, updated_at = ? WHERE id = ?",
            vec![format_timestamp(next).into(), format_timestamp(now).into(), format_timestamp(now).into(), id.to_owned().into()],
        )).await?;
        Ok(())
    }

    pub async fn fail(&self, id: &str, now: DateTime<Utc>, error_code: &str) -> Result<(), DbErr> {
        self.db.execute(Self::statement(
            "UPDATE jobs SET status = 'pending', scheduled_at = ?, started_at = NULL, last_error = ?, updated_at = ? WHERE id = ?",
            vec![format_timestamp(now + Duration::minutes(1)).into(), error_code.to_owned().into(), format_timestamp(now).into(), id.to_owned().into()],
        )).await?;
        Ok(())
    }
}

pub struct SchedulerService<A> {
    db: DatabaseConnection,
    api: A,
    posts: PostService<A>,
    recurring: RecurringService,
    media_storage: LocalMediaStorage,
    config: AppConfig,
}

impl<A: ThreadsApiClient + Clone> SchedulerService<A> {
    pub fn new(
        db: DatabaseConnection,
        api: A,
        media_storage: LocalMediaStorage,
        config: AppConfig,
    ) -> Self {
        let posts = PostService::new(
            db.clone(),
            api.clone(),
            config.encryption_key,
            config.public_base_url.clone(),
        );
        Self {
            db: db.clone(),
            api,
            posts,
            recurring: RecurringService::new(db),
            media_storage,
            config,
        }
    }

    pub async fn run(&self, mut shutdown: watch::Receiver<bool>) {
        let jobs = JobRepository::new(self.db.clone());
        let timezone = self.config.app_timezone;
        if let Err(error) = jobs.ensure_jobs(Utc::now(), timezone).await {
            tracing::error!(error = %error, "scheduler initialization failed");
            return;
        }
        loop {
            tokio::select! {
                _ = sleep(std::time::Duration::from_secs(15)) => {
                    if let Err(error) = self.run_due_jobs(Utc::now()).await {
                        tracing::error!(error = %error, "scheduler cycle failed");
                    }
                }
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() { break; }
                }
            }
        }
    }

    pub async fn run_due_jobs(&self, now: DateTime<Utc>) -> Result<(), SchedulerError> {
        let jobs = JobRepository::new(self.db.clone());
        jobs.ensure_jobs(now, self.config.app_timezone).await?;
        for kind in JOB_TYPES {
            let Some(id) = jobs.claim(kind, now).await? else {
                continue;
            };
            match self.execute(kind, now).await {
                Ok(()) => {
                    jobs.complete(&id, now, next_schedule(kind, now, self.config.app_timezone))
                        .await?
                }
                Err(error) => {
                    let code = match *kind {
                        "token_refresh" => "TOKEN_REFRESH_FAILED",
                        "media_cleanup" => "MEDIA_CLEANUP_FAILED",
                        "audit_cleanup" => "AUDIT_CLEANUP_FAILED",
                        "stuck_recovery" => "STUCK_RECOVERY_FAILED",
                        "recurring_generate" => "RECURRING_GENERATION_FAILED",
                        _ => "PUBLISH_JOB_FAILED",
                    };
                    tracing::error!(job = kind, error = %error, "scheduled job failed");
                    jobs.fail(&id, now, code).await?;
                }
            }
        }
        Ok(())
    }

    async fn execute(&self, kind: &str, now: DateTime<Utc>) -> Result<(), SchedulerError> {
        match kind {
            "publish_due" | "retry_due" => {
                let ids = self.posts.publish_due(now, 200).await?;
                self.notify_post_statuses(&ids, now).await?;
            }
            "stuck_recovery" => {
                self.posts.recover_stuck(now).await?;
            }
            "token_refresh" => {
                let repository = SqliteRepository::new(self.db.clone());
                let outcomes = refresh_expiring_accounts(
                    &self.api,
                    &repository,
                    &self.config.encryption_key,
                    now,
                )
                .await?;
                let notifier = crate::notifier::Notifier::new(self.db.clone(), &self.config);
                for outcome in outcomes.into_iter().filter(|outcome| outcome.expired) {
                    if let Some(account) = repository.find_by_id(&outcome.account_id).await?
                        && let Err(error) = notifier
                            .notify(
                                &account.id,
                                &account.username,
                                "token_expired",
                                &account.id,
                                "TOKEN_EXPIRED",
                                now,
                            )
                            .await
                    {
                        tracing::warn!(account_id = %account.id, %error, "token_expired notification failed");
                    }
                }
            }
            "media_cleanup" => {
                let repository = MediaRepository::new(self.db.clone());
                let cutoff = format_timestamp(now - Duration::days(30));
                let candidates = repository.cleanup_candidates_before(&cutoff).await?;
                for asset in candidates {
                    if repository
                        .delete_if_unreferenced(&asset.id, &cutoff)
                        .await?
                    {
                        match self.media_storage.delete(&asset.storage_key).await {
                            Ok(()) => {}
                            Err(crate::media::MediaError::Io(error))
                                if error.kind() == std::io::ErrorKind::NotFound => {}
                            Err(error) => {
                                tracing::warn!(storage_key = %asset.storage_key, %error, "orphan media file delete failed");
                            }
                        }
                    }
                }
            }
            "audit_cleanup" => {
                cleanup_audit_logs(&self.db, now).await?;
            }
            "recurring_generate" => {
                let notifier = crate::notifier::Notifier::new(self.db.clone(), &self.config);
                for outcome in self.recurring.generate_due(now, 200).await? {
                    if let GenerateOutcome::EmptyStock { rule_id } = outcome {
                        tracing::warn!(rule_id = %rule_id, "recurring stock is empty");
                        let row = self.db.query_one(Statement::from_sql_and_values(
                            DatabaseBackend::Sqlite,
                            "SELECT r.account_id, a.username FROM recurring_rules r JOIN accounts a ON a.id=r.account_id WHERE r.id=?",
                            vec![rule_id.clone().into()],
                        )).await?;
                        if let Some(row) = row {
                            let account_id: String = row.try_get("", "account_id")?;
                            let username: String = row.try_get("", "username")?;
                            if let Err(error) = notifier
                                .notify(
                                    &account_id,
                                    &username,
                                    "stock_empty",
                                    &rule_id,
                                    "STOCK_EMPTY",
                                    now,
                                )
                                .await
                            {
                                tracing::warn!(rule_id = %rule_id, %error, "stock_empty notification failed");
                            }
                        }
                    }
                }
            }
            "insights_collect" => {
                AnalyticsService::new(
                    self.db.clone(),
                    self.api.clone(),
                    self.config.encryption_key,
                )
                .collect(now, self.config.app_timezone)
                .await?;
            }
            _ => {}
        }
        Ok(())
    }

    async fn notify_post_statuses(
        &self,
        post_ids: &[String],
        now: DateTime<Utc>,
    ) -> Result<(), SchedulerError> {
        let notifier = crate::notifier::Notifier::new(self.db.clone(), &self.config);
        for post_id in post_ids {
            let row = self.db.query_one(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "SELECT p.status, p.last_error_code, p.account_id, a.username, a.status AS account_status FROM posts p JOIN accounts a ON a.id=p.account_id WHERE p.id=?",
                vec![post_id.clone().into()],
            )).await?;
            let Some(row) = row else { continue };
            let status: String = row.try_get("", "status")?;
            let error_code: Option<String> = row.try_get("", "last_error_code")?;
            let account_id: String = row.try_get("", "account_id")?;
            let username: String = row.try_get("", "username")?;
            let account_status: String = row.try_get("", "account_status")?;
            if account_status == "token_expired" && error_code.as_deref() == Some("TOKEN_EXPIRED") {
                if let Err(error) = notifier
                    .notify(
                        &account_id,
                        &username,
                        "token_expired",
                        post_id,
                        "TOKEN_EXPIRED",
                        now,
                    )
                    .await
                {
                    tracing::warn!(post_id = %post_id, %error, "token_expired notification failed");
                }
                continue;
            }
            if !matches!(
                status.as_str(),
                "failed" | "partial_failed" | "needs_attention"
            ) {
                continue;
            }
            let kind = match status.as_str() {
                "partial_failed" => "partial_failed",
                "needs_attention" => "needs_attention",
                _ => "publish_failed",
            };
            if let Err(error) = notifier
                .notify(
                    &account_id,
                    &username,
                    kind,
                    post_id,
                    error_code.as_deref().unwrap_or("UNKNOWN"),
                    now,
                )
                .await
            {
                tracing::warn!(post_id = %post_id, %error, "post status notification failed");
            }
        }
        Ok(())
    }
}

fn initial_schedule(job: &str, now: DateTime<Utc>, timezone: Tz) -> DateTime<Utc> {
    match job {
        "token_refresh" => next_daily_at(now, timezone, 3),
        "media_cleanup" => next_daily_at(now, timezone, 4),
        "audit_cleanup" => next_daily_at(now, timezone, 5),
        "stuck_recovery" => now + Duration::minutes(5),
        "insights_collect" => now + Duration::hours(6),
        _ => now,
    }
}

fn next_schedule(job: &str, now: DateTime<Utc>, timezone: Tz) -> DateTime<Utc> {
    match job {
        "token_refresh" => next_daily_at(now, timezone, 3),
        "media_cleanup" => next_daily_at(now, timezone, 4),
        "audit_cleanup" => next_daily_at(now, timezone, 5),
        "stuck_recovery" => now + Duration::minutes(5),
        "insights_collect" => now + Duration::hours(6),
        _ => now + Duration::minutes(1),
    }
}

fn next_daily_at(now: DateTime<Utc>, timezone: Tz, hour: u32) -> DateTime<Utc> {
    let local_now = now.with_timezone(&timezone);
    let mut date: NaiveDate = local_now.date_naive();
    for _ in 0..2 {
        let naive = date
            .and_hms_opt(hour, 0, 0)
            .unwrap_or(local_now.naive_local());
        if let Some(candidate) = timezone.from_local_datetime(&naive).single()
            && candidate > local_now
        {
            return candidate.with_timezone(&Utc);
        }
        date = date.succ_opt().unwrap_or(date);
    }
    now + Duration::days(1)
}

fn format_timestamp(value: DateTime<Utc>) -> String {
    value.format("%Y-%m-%d %H:%M:%S").to_string()
}

async fn cleanup_audit_logs(db: &DatabaseConnection, now: DateTime<Utc>) -> Result<u64, DbErr> {
    let result = db
        .execute(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "DELETE FROM audit_logs WHERE created_at < ?",
            vec![format_timestamp(now - Duration::days(180)).into()],
        ))
        .await?;
    Ok(result.rows_affected())
}

#[cfg(test)]
mod tests {
    use chrono::{Datelike, TimeZone, Timelike};
    use sea_orm::{ConnectionTrait, Database};
    use sea_orm_migration::MigratorTrait;

    use super::*;

    #[test]
    fn daily_jobs_use_configured_timezone_and_roll_forward() {
        let now = Utc.with_ymd_and_hms(2026, 12, 10, 18, 30, 0).unwrap();
        let next = next_daily_at(now, chrono_tz::Asia::Tokyo, 3);
        let local = next.with_timezone(&chrono_tz::Asia::Tokyo);
        // 18:30 UTC is 03:30 the next day in Tokyo, so today's 03:00 has
        // already passed and the next run is the following local day.
        assert_eq!(local.day(), 12);
        assert_eq!(local.hour(), 3);
        assert!(next > now);
    }

    #[tokio::test]
    async fn audit_cleanup_removes_rows_older_than_180_days() {
        let db = Database::connect("sqlite::memory:").await.expect("sqlite");
        crate::migration::Migrator::up(&db, None)
            .await
            .expect("migration");
        db.execute(Statement::from_string(
            DatabaseBackend::Sqlite,
            "INSERT INTO audit_logs (id,actor,action,created_at) VALUES ('old','scheduler','old','2026-06-12 23:59:59'),('recent','scheduler','recent','2026-06-13 00:00:00')".to_owned(),
        )).await.expect("seed audit logs");
        let now = Utc.with_ymd_and_hms(2026, 12, 10, 0, 0, 0).unwrap();
        let deleted = cleanup_audit_logs(&db, now).await.expect("cleanup");
        assert_eq!(deleted, 1);
        let row = db
            .query_one(Statement::from_string(
                DatabaseBackend::Sqlite,
                "SELECT COUNT(*) AS n FROM audit_logs".to_owned(),
            ))
            .await
            .expect("count")
            .expect("row");
        assert_eq!(row.try_get::<i64>("", "n").expect("count"), 1);
    }
}
