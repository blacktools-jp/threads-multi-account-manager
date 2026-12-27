use chrono::{DateTime, Duration, NaiveDateTime, Utc};
use futures::StreamExt;
use sea_orm::{
    ConnectionTrait, DatabaseBackend, DatabaseConnection, DbErr, Statement, TransactionTrait, Value,
};

use crate::{
    account_service::sanitised,
    crypto::decrypt_text,
    domain::validation::{PostInput, PostType, validate_post},
    error::ErrorClass,
    media::{MediaAsset, MediaError, MediaRepository},
    repository::{AccountRecord, AccountRepository},
    threads_api::{
        ContainerStatus, CreateContainerRequest, MediaType, ThreadsApiClient, ThreadsError,
    },
};

#[derive(Debug, thiserror::Error)]
pub enum PostServiceError {
    #[error("post validation failed: {0}")]
    Validation(String),
    #[error("post database operation failed")]
    Database(#[from] DbErr),
    #[error("post references missing media")]
    MissingMedia,
    #[error("post account is unavailable")]
    AccountUnavailable,
    #[error("post API request failed")]
    Api(#[from] ThreadsError),
    #[error("post media operation failed")]
    Media(#[from] MediaError),
    #[error("post token could not be decrypted")]
    Token,
    #[error("Threads reported a permanent media container error")]
    MediaContainer,
    #[error("published container state could not be confirmed")]
    PublishStateUnknown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostCreated {
    pub id: String,
    pub status: String,
}

#[derive(Clone)]
pub struct PostRepository {
    db: DatabaseConnection,
}

impl PostRepository {
    pub fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }

    fn statement(sql: &str, values: Vec<Value>) -> Statement {
        Statement::from_sql_and_values(DatabaseBackend::Sqlite, sql, values)
    }

    pub async fn create(
        &self,
        input: &PostInput,
        source: &str,
        now: DateTime<Utc>,
        account_active: bool,
        media_repository: &MediaRepository,
    ) -> Result<PostCreated, PostServiceError> {
        validate_post(input, account_active, now).map_err(|issues| {
            PostServiceError::Validation(
                issues
                    .into_iter()
                    .map(|issue| issue.to_string())
                    .collect::<Vec<_>>()
                    .join("; "),
            )
        })?;
        for item in &input.items {
            for media_id in &item.media_asset_ids {
                if media_repository.find_by_id(media_id).await?.is_none() {
                    return Err(PostServiceError::MissingMedia);
                }
            }
        }
        let post_id = uuid::Uuid::new_v4().to_string();
        let status = if input.scheduled_at.is_some() {
            "scheduled"
        } else {
            "draft"
        };
        let post_type = match input.post_type {
            PostType::Single => "single",
            PostType::Carousel => "carousel",
            PostType::Thread => "thread",
        };
        let txn = self.db.begin().await?;
        let stamp = format_timestamp(now);
        txn.execute(Self::statement(
            "INSERT INTO posts (id, account_id, post_type, status, scheduled_at, source, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            vec![post_id.clone().into(), input.account_id.clone().into(), post_type.into(), status.into(),
                input.scheduled_at.map(format_timestamp).into(), source.to_owned().into(), stamp.clone().into(), stamp.clone().into()],
        )).await?;
        for (index, item) in input.items.iter().enumerate() {
            let item_id = uuid::Uuid::new_v4().to_string();
            txn.execute(Self::statement(
                "INSERT INTO post_items (id, post_id, sequence_order, text_body, status) VALUES (?, ?, ?, ?, 'pending')",
                vec![item_id.clone().into(), post_id.clone().into(), (index as i64).into(), item.text.clone().into()],
            )).await?;
            for (sort_order, media_id) in item.media_asset_ids.iter().enumerate() {
                txn.execute(Self::statement(
                "INSERT INTO post_item_media (id, post_item_id, media_asset_id, sort_order, alt_text) VALUES (?, ?, ?, ?, ?)",
                vec![uuid::Uuid::new_v4().to_string().into(), item_id.clone().into(), media_id.clone().into(), (sort_order as i64).into(), item.media_alt_texts.get(sort_order).filter(|text| !text.trim().is_empty()).cloned().into()],
                )).await?;
            }
        }
        txn.commit().await?;
        Ok(PostCreated {
            id: post_id,
            status: status.to_owned(),
        })
    }

    pub async fn due_ids(&self, now: DateTime<Utc>, limit: u64) -> Result<Vec<String>, DbErr> {
        let rows = self.db.query_all(Self::statement(
            "SELECT p.id FROM posts p JOIN accounts a ON a.id = p.account_id WHERE a.status = 'active' AND p.status IN ('scheduled', 'partial_failed') AND p.scheduled_at <= ? AND (p.next_retry_at IS NULL OR p.next_retry_at <= ?) ORDER BY p.scheduled_at, p.id LIMIT ?",
            vec![format_timestamp(now).into(), format_timestamp(now).into(), limit.clamp(1, 200).into()],
        )).await?;
        rows.into_iter().map(|row| row.try_get("", "id")).collect()
    }

    pub async fn due_by_account(
        &self,
        now: DateTime<Utc>,
        limit: u64,
    ) -> Result<Vec<(String, String)>, DbErr> {
        let rows = self.db.query_all(Self::statement(
            "SELECT p.id,p.account_id FROM posts p JOIN accounts a ON a.id=p.account_id WHERE a.status='active' AND p.status IN ('scheduled','partial_failed') AND p.scheduled_at<=? AND (p.next_retry_at IS NULL OR p.next_retry_at<=?) ORDER BY p.scheduled_at,p.id LIMIT ?",
            vec![format_timestamp(now).into(), format_timestamp(now).into(), limit.clamp(1, 200).into()],
        )).await?;
        rows.into_iter()
            .map(|row| Ok((row.try_get("", "account_id")?, row.try_get("", "id")?)))
            .collect()
    }

    pub async fn stuck_ids(&self, before: DateTime<Utc>, limit: u64) -> Result<Vec<String>, DbErr> {
        let rows = self.db.query_all(Self::statement(
            "SELECT id FROM posts WHERE status = 'publishing' AND locked_at <= ? ORDER BY locked_at LIMIT ?",
            vec![format_timestamp(before).into(), limit.clamp(1, 200).into()],
        )).await?;
        rows.into_iter().map(|row| row.try_get("", "id")).collect()
    }

    pub async fn requeue_recovered(&self, id: &str, now: DateTime<Utc>) -> Result<(), DbErr> {
        self.db.execute(Self::statement(
            "UPDATE posts SET status = CASE WHEN EXISTS (SELECT 1 FROM post_items WHERE post_id = posts.id AND status = 'published') THEN 'partial_failed' ELSE 'scheduled' END, next_retry_at = ?, locked_at = NULL, lock_owner = NULL, updated_at = ? WHERE id = ? AND status = 'publishing'",
            vec![format_timestamp(now).into(), format_timestamp(now).into(), id.to_owned().into()],
        )).await?;
        Ok(())
    }

    pub async fn requeue_token_expired(
        &self,
        id: &str,
        now: DateTime<Utc>,
        error_code: &str,
    ) -> Result<(), DbErr> {
        self.db.execute(Self::statement(
            "UPDATE posts SET status = CASE WHEN EXISTS (SELECT 1 FROM post_items WHERE post_id = posts.id AND status = 'published') THEN 'partial_failed' ELSE 'scheduled' END, locked_at = NULL, lock_owner = NULL, last_error_code = ?, updated_at = ? WHERE id = ?",
            vec![error_code.to_owned().into(), format_timestamp(now).into(), id.to_owned().into()],
        )).await?;
        Ok(())
    }

    pub async fn extend_lock(&self, id: &str, now: DateTime<Utc>) -> Result<(), DbErr> {
        self.db.execute(Self::statement(
            "UPDATE posts SET locked_at = ?, updated_at = ? WHERE id = ? AND status = 'publishing'",
            vec![format_timestamp(now).into(), format_timestamp(now).into(), id.to_owned().into()],
        )).await?;
        Ok(())
    }

    pub async fn claim(&self, id: &str, now: DateTime<Utc>, boot_id: &str) -> Result<bool, DbErr> {
        let result = self.db.execute(Self::statement(
            "UPDATE posts SET status = 'publishing', locked_at = ?, lock_owner = ?, updated_at = ? WHERE id = ? AND status IN ('scheduled', 'partial_failed') AND scheduled_at <= ? AND (next_retry_at IS NULL OR next_retry_at <= ?) AND EXISTS (SELECT 1 FROM accounts WHERE accounts.id = posts.account_id AND accounts.status = 'active')",
            vec![format_timestamp(now).into(), boot_id.to_owned().into(), format_timestamp(now).into(), id.to_owned().into(), format_timestamp(now).into(), format_timestamp(now).into()],
        )).await?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn item_records(
        &self,
        post_id: &str,
        _media: &MediaRepository,
    ) -> Result<Vec<PostItemRecord>, PostServiceError> {
        let rows = self.db.query_all(Self::statement(
            "SELECT id, sequence_order, text_body, status, threads_container_id, container_created_at, threads_post_id, retry_count FROM post_items WHERE post_id = ? ORDER BY sequence_order",
            vec![post_id.to_owned().into()],
        )).await?;
        let media_rows = self.db.query_all(Self::statement(
            "SELECT pim.post_item_id, pim.alt_text, m.id, m.access_token, m.kind, m.original_filename, m.mime_type, m.byte_size, m.storage_key, m.width, m.height, m.duration_sec FROM post_item_media pim JOIN post_items pi ON pi.id = pim.post_item_id LEFT JOIN media_assets m ON m.id = pim.media_asset_id WHERE pi.post_id = ? ORDER BY pim.post_item_id, pim.sort_order",
            vec![post_id.to_owned().into()],
        )).await?;
        let mut media_by_item: std::collections::HashMap<
            String,
            (Vec<MediaAsset>, Vec<Option<String>>),
        > = std::collections::HashMap::new();
        for media_row in media_rows {
            let item_id: String = media_row.try_get("", "post_item_id")?;
            let asset_id: Option<String> = media_row.try_get("", "id")?;
            let Some(asset_id) = asset_id else {
                return Err(PostServiceError::MissingMedia);
            };
            let asset = MediaAsset {
                id: asset_id,
                access_token: media_row.try_get("", "access_token")?,
                kind: media_row.try_get("", "kind")?,
                original_filename: media_row.try_get("", "original_filename")?,
                mime_type: media_row.try_get("", "mime_type")?,
                byte_size: media_row.try_get::<i64>("", "byte_size")? as u64,
                storage_key: media_row.try_get("", "storage_key")?,
                width: media_row
                    .try_get::<Option<i64>>("", "width")?
                    .map(|value| value as u32),
                height: media_row
                    .try_get::<Option<i64>>("", "height")?
                    .map(|value| value as u32),
                duration_sec: media_row.try_get("", "duration_sec")?,
            };
            let alt_text: Option<String> = media_row.try_get("", "alt_text")?;
            let entry = media_by_item.entry(item_id).or_default();
            entry.0.push(asset);
            entry.1.push(alt_text);
        }
        let mut items = Vec::with_capacity(rows.len());
        for row in rows {
            let id: String = row.try_get("", "id")?;
            let (assets, alt_texts) = media_by_item.remove(&id).unwrap_or_default();
            items.push(PostItemRecord {
                id,
                sequence_order: row.try_get::<i64>("", "sequence_order")? as usize,
                text_body: row.try_get("", "text_body")?,
                status: row.try_get("", "status")?,
                container_id: row.try_get("", "threads_container_id")?,
                container_created_at: row.try_get("", "container_created_at")?,
                published_media_id: row.try_get("", "threads_post_id")?,
                retry_count: row.try_get::<i64>("", "retry_count")? as u32,
                assets,
                alt_texts,
            });
        }
        Ok(items)
    }

    pub async fn update_item_container(
        &self,
        item_id: &str,
        container_id: &str,
        now: DateTime<Utc>,
    ) -> Result<(), DbErr> {
        self.db.execute(Self::statement(
            "UPDATE post_items SET status = 'container_created', threads_container_id = ?, container_created_at = ? WHERE id = ?",
            vec![container_id.to_owned().into(), format_timestamp(now).into(), item_id.to_owned().into()],
        )).await?;
        Ok(())
    }

    pub async fn mark_publish_requested(&self, item_id: &str) -> Result<(), DbErr> {
        self.db
            .execute(Self::statement(
                "UPDATE post_items SET status = 'publish_requested' WHERE id = ?",
                vec![item_id.to_owned().into()],
            ))
            .await?;
        Ok(())
    }

    pub async fn mark_item_published(
        &self,
        item_id: &str,
        media_id: &str,
        now: DateTime<Utc>,
    ) -> Result<(), DbErr> {
        self.db.execute(Self::statement(
            "UPDATE post_items SET status = 'published', threads_post_id = ?, published_at = ?, last_error_code = NULL, last_error = NULL WHERE id = ?",
            vec![media_id.to_owned().into(), format_timestamp(now).into(), item_id.to_owned().into()],
        )).await?;
        Ok(())
    }

    pub async fn finish_post(
        &self,
        id: &str,
        status: &str,
        now: DateTime<Utc>,
        error_code: Option<&str>,
    ) -> Result<(), DbErr> {
        self.db.execute(Self::statement(
            "UPDATE posts SET status = ?, published_at = CASE WHEN ? = 'published' THEN ? ELSE published_at END, locked_at = NULL, lock_owner = NULL, next_retry_at = NULL, last_error_code = ?, updated_at = ? WHERE id = ?",
            vec![status.to_owned().into(), status.to_owned().into(), format_timestamp(now).into(), error_code.map(str::to_owned).into(), format_timestamp(now).into(), id.to_owned().into()],
        )).await?;
        Ok(())
    }

    pub async fn schedule_retry(
        &self,
        id: &str,
        now: DateTime<Utc>,
        minutes: i64,
        error_code: &str,
        consume_retry: bool,
    ) -> Result<(), DbErr> {
        self.db.execute(Self::statement(
            "UPDATE posts SET status = CASE WHEN EXISTS (SELECT 1 FROM post_items WHERE post_id = posts.id AND status = 'published') THEN 'partial_failed' ELSE 'scheduled' END, retry_count = retry_count + ?, next_retry_at = ?, locked_at = NULL, lock_owner = NULL, last_error_code = ?, updated_at = ? WHERE id = ?",
            vec![i64::from(consume_retry).into(), format_timestamp(now + Duration::minutes(minutes)).into(), error_code.to_owned().into(), format_timestamp(now).into(), id.to_owned().into()],
        )).await?;
        Ok(())
    }

    pub async fn mark_needs_attention(
        &self,
        id: &str,
        now: DateTime<Utc>,
        error_code: &str,
    ) -> Result<(), DbErr> {
        self.finish_post(id, "needs_attention", now, Some(error_code))
            .await
    }

    pub async fn local_quota_usage(
        &self,
        account_id: &str,
        since: DateTime<Utc>,
    ) -> Result<(i64, i64), DbErr> {
        let row = self.db.query_one(Self::statement(
            "SELECT COALESCE(SUM(CASE WHEN i.sequence_order = 0 THEN 1 ELSE 0 END), 0) AS posts_used, COALESCE(SUM(CASE WHEN i.sequence_order > 0 THEN 1 ELSE 0 END), 0) AS replies_used FROM post_items i JOIN posts p ON p.id = i.post_id WHERE p.account_id = ? AND i.status = 'published' AND i.published_at >= ?",
            vec![account_id.to_owned().into(), format_timestamp(since).into()],
        )).await?.ok_or(DbErr::RecordNotFound("quota aggregate".to_owned()))?;
        Ok((
            row.try_get("", "posts_used")?,
            row.try_get("", "replies_used")?,
        ))
    }

    pub async fn retry_count(&self, id: &str) -> Result<u32, DbErr> {
        let row = self
            .db
            .query_one(Self::statement(
                "SELECT retry_count FROM posts WHERE id = ?",
                vec![id.to_owned().into()],
            ))
            .await?
            .ok_or(DbErr::RecordNotFound("post".to_owned()))?;
        Ok(row.try_get::<i64>("", "retry_count")? as u32)
    }

    pub async fn item_status(
        &self,
        item_id: &str,
        status: &str,
        error_code: &str,
    ) -> Result<(), DbErr> {
        self.db.execute(Self::statement(
            "UPDATE post_items SET status = ?, last_error_code = ?, last_error = ? WHERE id = ?",
            vec![status.to_owned().into(), error_code.to_owned().into(), error_code.to_owned().into(), item_id.to_owned().into()],
        )).await?;
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct PostItemRecord {
    pub id: String,
    pub sequence_order: usize,
    pub text_body: String,
    pub status: String,
    pub container_id: Option<String>,
    pub container_created_at: Option<String>,
    pub published_media_id: Option<String>,
    pub retry_count: u32,
    pub assets: Vec<MediaAsset>,
    pub alt_texts: Vec<Option<String>>,
}

enum ExistingContainerResult {
    Finished,
    Published(String),
    Recreate,
}

pub struct PostService<A> {
    db: DatabaseConnection,
    api: A,
    encryption_key: [u8; 32],
    public_base_url: String,
    process_id: String,
}

impl<A: ThreadsApiClient> PostService<A> {
    pub fn new(
        db: DatabaseConnection,
        api: A,
        encryption_key: [u8; 32],
        public_base_url: String,
    ) -> Self {
        Self {
            db,
            api,
            encryption_key,
            public_base_url,
            process_id: uuid::Uuid::new_v4().to_string(),
        }
    }

    pub async fn create_post<R: AccountRepository>(
        &self,
        accounts: &R,
        media: &MediaRepository,
        input: &PostInput,
        source: &str,
        now: DateTime<Utc>,
    ) -> Result<PostCreated, PostServiceError> {
        let account = accounts
            .find_by_id(&input.account_id)
            .await?
            .ok_or(PostServiceError::AccountUnavailable)?;
        PostRepository::new(self.db.clone())
            .create(input, source, now, account.status == "active", media)
            .await
    }

    pub async fn publish_due(
        &self,
        now: DateTime<Utc>,
        limit: u64,
    ) -> Result<Vec<String>, PostServiceError> {
        let repository = PostRepository::new(self.db.clone());
        let due = repository.due_by_account(now, limit).await?;
        let mut groups = std::collections::BTreeMap::<String, Vec<String>>::new();
        for (account_id, post_id) in due {
            groups.entry(account_id).or_default().push(post_id);
        }
        let results = futures::stream::iter(groups.into_values())
            .map(|ids| {
                let repository = repository.clone();
                async move { self.publish_account_posts(&repository, &ids, now).await }
            })
            .buffer_unordered(4)
            .collect::<Vec<_>>()
            .await;
        let mut processed = Vec::new();
        for result in results {
            processed.extend(result?);
        }
        Ok(processed)
    }

    async fn publish_account_posts(
        &self,
        repository: &PostRepository,
        ids: &[String],
        now: DateTime<Utc>,
    ) -> Result<Vec<String>, PostServiceError> {
        let media = MediaRepository::new(self.db.clone());
        let accounts = crate::repository::SqliteRepository::new(self.db.clone());
        let mut processed = Vec::new();
        for id in ids {
            if !repository.claim(id, now, &self.process_id).await? {
                continue;
            }
            processed.push(id.clone());
            if let Err(error) = self
                .publish_post(repository, &media, &accounts, id, now)
                .await
            {
                self.handle_error(repository, &accounts, id, now, error)
                    .await?;
            }
        }
        Ok(processed)
    }

    pub async fn recover_stuck(&self, now: DateTime<Utc>) -> Result<Vec<String>, PostServiceError> {
        let repository = PostRepository::new(self.db.clone());
        let media = MediaRepository::new(self.db.clone());
        let accounts = crate::repository::SqliteRepository::new(self.db.clone());
        let ids = repository
            .stuck_ids(now - Duration::minutes(15), 200)
            .await?;
        let mut recovered = Vec::new();
        for id in ids {
            let account_id: String = self
                .db
                .query_one(PostRepository::statement(
                    "SELECT account_id FROM posts WHERE id = ?",
                    vec![id.clone().into()],
                ))
                .await?
                .ok_or(DbErr::RecordNotFound("post".to_owned()))?
                .try_get("", "account_id")?;
            let Some(account) = accounts.find_by_id(&account_id).await? else {
                repository
                    .mark_needs_attention(&id, now, "ACCOUNT_NOT_FOUND")
                    .await?;
                continue;
            };
            let token = match decrypt_text(&self.encryption_key, &account.encrypted_access_token) {
                Ok(token) => token,
                Err(_) => {
                    repository
                        .mark_needs_attention(&id, now, "TOKEN_DECRYPTION_FAILED")
                        .await?;
                    continue;
                }
            };
            let items = repository.item_records(&id, &media).await?;
            let mut uncertain = false;
            for item in &items {
                if item.status != "publish_requested" {
                    continue;
                }
                let Some(container_id) = &item.container_id else {
                    uncertain = true;
                    break;
                };
                match self
                    .api
                    .get_container_status(&token, container_id)
                    .await
                    .inspect_err(|error| {
                        log_publish_api_failure("container_status_recover_stuck", &id, error)
                    }) {
                    Ok(state) => match state.status {
                        ContainerStatus::Published => {
                            if let Some(media_id) = state.published_media_id {
                                repository
                                    .mark_item_published(&item.id, &media_id, now)
                                    .await?;
                            } else {
                                uncertain = true;
                                break;
                            }
                        }
                        ContainerStatus::Finished
                        | ContainerStatus::InProgress
                        | ContainerStatus::Error
                        | ContainerStatus::Expired => {}
                        ContainerStatus::Unknown(_) => {
                            uncertain = true;
                            break;
                        }
                    },
                    Err(_) => {
                        uncertain = true;
                        break;
                    }
                }
            }
            if uncertain {
                repository
                    .mark_needs_attention(&id, now, "PUBLISH_STATE_UNKNOWN")
                    .await?;
            } else {
                repository.requeue_recovered(&id, now).await?;
                recovered.push(id);
            }
        }
        Ok(recovered)
    }

    async fn publish_post<R: AccountRepository>(
        &self,
        repository: &PostRepository,
        media_repository: &MediaRepository,
        accounts: &R,
        post_id: &str,
        now: DateTime<Utc>,
    ) -> Result<(), PostServiceError> {
        let account_id: String = self
            .db
            .query_one(PostRepository::statement(
                "SELECT account_id FROM posts WHERE id = ?",
                vec![post_id.to_owned().into()],
            ))
            .await?
            .ok_or(DbErr::RecordNotFound("post".to_owned()))?
            .try_get("", "account_id")?;
        let account = accounts
            .find_by_id(&account_id)
            .await?
            .ok_or(PostServiceError::AccountUnavailable)?;
        if account.status != "active" {
            repository
                .requeue_token_expired(post_id, now, "TOKEN_EXPIRED")
                .await?;
            return Ok(());
        }
        let token = decrypt_text(&self.encryption_key, &account.encrypted_access_token)
            .map_err(|_| PostServiceError::Token)?;
        let items = repository.item_records(post_id, media_repository).await?;
        if items.is_empty() {
            repository
                .finish_post(post_id, "failed", now, Some("POST_EMPTY"))
                .await?;
            return Ok(());
        }
        let needed_posts = items
            .iter()
            .filter(|item| item.sequence_order == 0 && item.status != "published")
            .count() as i64;
        let needed_replies = items
            .iter()
            .filter(|item| item.sequence_order > 0 && item.status != "published")
            .count() as i64;
        let (posts_used, replies_used) = repository
            .local_quota_usage(&account.id, now - Duration::hours(24))
            .await?;
        if (needed_posts > 0 && posts_used + needed_posts > 225)
            || (needed_replies > 0 && replies_used + needed_replies > 900)
        {
            repository
                .schedule_retry(post_id, now, 1, "LOCAL_QUOTA_90_PERCENT", false)
                .await?;
            return Ok(());
        }
        let limits = self
            .api
            .get_publishing_limit(&token, &account.threads_user_id)
            .await
            .inspect_err(|error| log_publish_api_failure("publishing_limit", post_id, error))?;
        // No secrets here: this is the only live evidence of Meta's actual
        // rate-limit counters, so keep every reading in the log.
        tracing::info!(
            post_id,
            account_id = %account.id,
            quota_usage = limits.quota_usage,
            quota_total = limits.quota_total,
            reply_quota_usage = limits.reply_quota_usage,
            reply_quota_total = limits.reply_quota_total,
            needed_posts,
            needed_replies,
            "publishing limit checked"
        );
        if limits.quota_total.saturating_sub(limits.quota_usage) < needed_posts
            || limits
                .reply_quota_total
                .saturating_sub(limits.reply_quota_usage)
                < needed_replies
        {
            repository
                .schedule_retry(post_id, now, 1, "PUBLISHING_LIMIT", false)
                .await?;
            return Ok(());
        }
        let mut reply_to_id = None;
        for item in &items {
            if item.status == "published" {
                reply_to_id = item.published_media_id.clone();
                if item.sequence_order > 0 && reply_to_id.is_none() {
                    return Err(ThreadsError::InvalidResponse.into());
                }
                continue;
            }
            if item.sequence_order > 0 && reply_to_id.is_none() {
                return Err(ThreadsError::InvalidResponse.into());
            }
            let published_id = self
                .publish_item(
                    repository,
                    post_id,
                    item,
                    &token,
                    &account,
                    reply_to_id.as_deref(),
                    now,
                )
                .await?;
            reply_to_id = Some(published_id);
        }
        repository
            .finish_post(post_id, "published", now, None)
            .await?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn publish_item(
        &self,
        repository: &PostRepository,
        post_id: &str,
        item: &PostItemRecord,
        token: &str,
        account: &AccountRecord,
        reply_to_id: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<String, PostServiceError> {
        let _ = repository.extend_lock(post_id, Utc::now()).await;
        let mut container_id = item.container_id.clone();
        let mut is_published_request = item.status == "publish_requested";
        if is_published_request {
            let existing_id = container_id
                .as_deref()
                .ok_or(ThreadsError::InvalidResponse)?;
            let state = self
                .api
                .get_container_status(token, existing_id)
                .await
                .inspect_err(|error| {
                    log_publish_api_failure("container_status_publish_requested", post_id, error)
                })
                .map_err(PostServiceError::from)
                .map_err(publish_requested_state_error)?;
            match state.status {
                ContainerStatus::Published => {
                    if let Some(media_id) = state.published_media_id {
                        repository
                            .mark_item_published(&item.id, &media_id, now)
                            .await?;
                        return Ok(media_id);
                    }
                    // Meta's container status carries no media id, so this
                    // is the normal shape of an already-published container:
                    // hand it to a human instead of publishing a second time.
                    return Err(PostServiceError::PublishStateUnknown);
                }
                ContainerStatus::Finished => {}
                ContainerStatus::InProgress => {
                    match self
                        .wait_until_finished_or_published(
                            repository,
                            post_id,
                            token,
                            existing_id,
                            item.assets.iter().any(|asset| asset.kind == "video"),
                        )
                        .await
                        .map_err(publish_requested_state_error)?
                    {
                        ExistingContainerResult::Published(media_id) => {
                            repository
                                .mark_item_published(&item.id, &media_id, now)
                                .await?;
                            return Ok(media_id);
                        }
                        ExistingContainerResult::Finished => {}
                        ExistingContainerResult::Recreate => {
                            container_id = None;
                            is_published_request = false;
                        }
                    }
                }
                ContainerStatus::Error | ContainerStatus::Expired => {
                    container_id = None;
                    is_published_request = false;
                }
                ContainerStatus::Unknown(_) => {
                    return Err(ThreadsError::InvalidResponse.into());
                }
            }
        } else if let (Some(existing_id), Some(created_at)) =
            (&container_id, &item.container_created_at)
        {
            if timestamp_age(created_at, now).is_some_and(|age| age >= Duration::hours(24)) {
                container_id = None;
            } else {
                let state = self
                    .api
                    .get_container_status(token, existing_id)
                    .await
                    .inspect_err(|error| {
                        log_publish_api_failure("container_status_existing", post_id, error)
                    })?;
                match state.status {
                    ContainerStatus::Published => {
                        if let Some(media_id) = state.published_media_id {
                            repository
                                .mark_item_published(&item.id, &media_id, now)
                                .await?;
                            return Ok(media_id);
                        }
                        // Same as above: PUBLISHED with no media id must
                        // never fall through to another publish call.
                        return Err(PostServiceError::PublishStateUnknown);
                    }
                    ContainerStatus::Finished => {}
                    ContainerStatus::InProgress => {
                        let video = item.assets.iter().any(|asset| asset.kind == "video");
                        self.wait_until_finished(repository, post_id, token, existing_id, video)
                            .await?
                    }
                    ContainerStatus::Error | ContainerStatus::Expired => {
                        return Err(PostServiceError::MediaContainer);
                    }
                    ContainerStatus::Unknown(_) => return Err(ThreadsError::InvalidResponse.into()),
                }
            }
        }
        if container_id.is_none() {
            container_id = Some(
                self.create_item_container(
                    repository,
                    post_id,
                    item,
                    token,
                    account,
                    reply_to_id,
                    now,
                )
                .await?,
            );
            is_published_request = false;
        }
        let container_id = container_id.ok_or(ThreadsError::InvalidResponse)?;
        if !is_published_request {
            repository.mark_publish_requested(&item.id).await?;
        }
        let media_id = self
            .api
            .publish_container(token, &account.threads_user_id, &container_id)
            .await
            .inspect_err(|error| log_publish_api_failure("publish_container", post_id, error))?;
        repository
            .mark_item_published(&item.id, &media_id, now)
            .await?;
        Ok(media_id)
    }

    #[allow(clippy::too_many_arguments)]
    async fn create_item_container(
        &self,
        repository: &PostRepository,
        post_id: &str,
        item: &PostItemRecord,
        token: &str,
        account: &AccountRecord,
        reply_to_id: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<String, PostServiceError> {
        let parent = if item.assets.len() > 1 {
            let mut children = Vec::with_capacity(item.assets.len());
            for (asset_index, asset) in item.assets.iter().enumerate() {
                let child = self
                    .api
                    .create_container(
                        token,
                        &account.threads_user_id,
                        media_request(
                            asset,
                            None,
                            None,
                            &self.public_base_url,
                            true,
                            item.alt_texts.get(asset_index).and_then(Option::as_deref),
                        )?,
                    )
                    .await
                    .inspect_err(|error| {
                        log_publish_api_failure("create_child_container", post_id, error)
                    })?;
                self.wait_until_finished(repository, post_id, token, &child, asset.kind == "video")
                    .await?;
                children.push(child);
            }
            self.api
                .create_container(
                    token,
                    &account.threads_user_id,
                    CreateContainerRequest {
                        media_type: MediaType::Carousel,
                        text: non_empty(&item.text_body),
                        image_url: None,
                        video_url: None,
                        children: Some(children),
                        is_carousel_item: false,
                        reply_to_id: reply_to_id.map(str::to_owned),
                        alt_text: None,
                    },
                )
                .await
                .inspect_err(|error| {
                    log_publish_api_failure("create_carousel_container", post_id, error)
                })?
        } else if let Some(asset) = item.assets.first() {
            self.api
                .create_container(
                    token,
                    &account.threads_user_id,
                    media_request(
                        asset,
                        non_empty(&item.text_body),
                        reply_to_id,
                        &self.public_base_url,
                        false,
                        item.alt_texts.first().and_then(Option::as_deref),
                    )?,
                )
                .await
                .inspect_err(|error| {
                    log_publish_api_failure("create_media_container", post_id, error)
                })?
        } else {
            self.api
                .create_container(
                    token,
                    &account.threads_user_id,
                    CreateContainerRequest {
                        media_type: MediaType::Text,
                        text: non_empty(&item.text_body),
                        image_url: None,
                        video_url: None,
                        children: None,
                        is_carousel_item: false,
                        reply_to_id: reply_to_id.map(str::to_owned),
                        alt_text: None,
                    },
                )
                .await
                .inspect_err(|error| {
                    log_publish_api_failure("create_text_container", post_id, error)
                })?
        };
        repository
            .update_item_container(&item.id, &parent, now)
            .await?;
        let video = item.assets.iter().any(|asset| asset.kind == "video");
        self.wait_until_finished(repository, post_id, token, &parent, video)
            .await?;
        Ok(parent)
    }

    async fn wait_until_finished(
        &self,
        repository: &PostRepository,
        post_id: &str,
        token: &str,
        id: &str,
        video: bool,
    ) -> Result<(), PostServiceError> {
        let (interval, attempts) = container_polling_policy(video);
        for attempt in 0..attempts {
            let _ = repository.extend_lock(post_id, Utc::now()).await;
            let state = self
                .api
                .get_container_status(token, id)
                .await
                .inspect_err(|error| {
                    log_publish_api_failure("container_status_wait", post_id, error)
                })?;
            match container_poll_result(&state.status, attempt + 1 == attempts)? {
                true => return Ok(()),
                false => tokio::time::sleep(interval).await,
            }
        }
        unreachable!("the final in-progress response returns a timeout")
    }

    async fn wait_until_finished_or_published(
        &self,
        repository: &PostRepository,
        post_id: &str,
        token: &str,
        id: &str,
        video: bool,
    ) -> Result<ExistingContainerResult, PostServiceError> {
        let (interval, attempts) = container_polling_policy(video);
        for attempt in 0..attempts {
            let _ = repository.extend_lock(post_id, Utc::now()).await;
            let state = self
                .api
                .get_container_status(token, id)
                .await
                .inspect_err(|error| {
                    log_publish_api_failure("container_status_wait_or_published", post_id, error)
                })?;
            match state.status {
                ContainerStatus::Published => {
                    // No media id in Meta's status response: manual
                    // attention, never another publish call.
                    return state
                        .published_media_id
                        .map(ExistingContainerResult::Published)
                        .ok_or(PostServiceError::PublishStateUnknown);
                }
                ContainerStatus::Finished => return Ok(ExistingContainerResult::Finished),
                ContainerStatus::InProgress if attempt + 1 == attempts => {
                    return Err(ThreadsError::Network.into());
                }
                ContainerStatus::InProgress => tokio::time::sleep(interval).await,
                ContainerStatus::Error | ContainerStatus::Expired => {
                    return Ok(ExistingContainerResult::Recreate);
                }
                ContainerStatus::Unknown(_) => {
                    return Err(ThreadsError::InvalidResponse.into());
                }
            }
        }
        unreachable!("the final in-progress response returns a timeout")
    }

    async fn handle_error<R: AccountRepository>(
        &self,
        repository: &PostRepository,
        accounts: &R,
        post_id: &str,
        now: DateTime<Utc>,
        error: PostServiceError,
    ) -> Result<(), PostServiceError> {
        let class = post_error_class(&error);
        let error_code = match &error {
            PostServiceError::MediaContainer => "MEDIA_ERROR",
            _ => match class {
                ErrorClass::Retryable => "RETRYABLE",
                ErrorClass::QuotaExceeded => "QUOTA_EXCEEDED",
                ErrorClass::TokenExpired => "TOKEN_EXPIRED",
                ErrorClass::Permanent => "PERMANENT",
                ErrorClass::NeedsManual => "NEEDS_MANUAL",
            },
        };
        log_post_failure(post_id, class, error_code, &error);
        match class {
            ErrorClass::Retryable => {
                let retry_count = repository.retry_count(post_id).await?;
                if retry_count >= 3 {
                    repository
                        .finish_post(post_id, "failed", now, Some(error_code))
                        .await?;
                } else {
                    let backoff = [1, 5, 15][retry_count as usize];
                    repository
                        .schedule_retry(post_id, now, backoff, error_code, true)
                        .await?;
                }
            }
            ErrorClass::QuotaExceeded => {
                repository
                    .schedule_retry(post_id, now, 1, error_code, false)
                    .await?
            }
            ErrorClass::TokenExpired => {
                let account_id: String = self
                    .db
                    .query_one(PostRepository::statement(
                        "SELECT account_id FROM posts WHERE id = ?",
                        vec![post_id.to_owned().into()],
                    ))
                    .await?
                    .ok_or(DbErr::RecordNotFound("post".to_owned()))?
                    .try_get("", "account_id")?;
                accounts.update_status(&account_id, "token_expired").await?;
                repository
                    .requeue_token_expired(post_id, now, error_code)
                    .await?;
            }
            ErrorClass::Permanent => {
                repository
                    .finish_post(post_id, "failed", now, Some(error_code))
                    .await?
            }
            ErrorClass::NeedsManual => {
                repository
                    .mark_needs_attention(post_id, now, error_code)
                    .await?
            }
        }
        Ok(())
    }
}

fn media_request(
    asset: &MediaAsset,
    text: Option<String>,
    reply_to_id: Option<&str>,
    public_base_url: &str,
    carousel_child: bool,
    alt_text: Option<&str>,
) -> Result<CreateContainerRequest, PostServiceError> {
    let url = format!(
        "{}/media/{}",
        public_base_url.trim_end_matches('/'),
        asset.access_token
    );
    let (media_type, image_url, video_url) = match asset.kind.as_str() {
        "image" => (MediaType::Image, Some(url), None),
        "video" => (MediaType::Video, None, Some(url)),
        _ => return Err(MediaError::UnsupportedFormat.into()),
    };
    let alt_text = if asset.kind == "image" {
        alt_text.map(str::to_owned)
    } else {
        None
    };
    Ok(CreateContainerRequest {
        media_type,
        text,
        image_url,
        video_url,
        children: None,
        is_carousel_item: carousel_child,
        reply_to_id: reply_to_id.map(str::to_owned),
        alt_text,
    })
}

fn container_polling_policy(video: bool) -> (std::time::Duration, usize) {
    if video {
        (std::time::Duration::from_secs(15), 20)
    } else {
        (std::time::Duration::from_secs(5), 24)
    }
}

fn post_error_class(error: &PostServiceError) -> ErrorClass {
    match error {
        PostServiceError::MediaContainer => ErrorClass::Permanent,
        PostServiceError::Api(ThreadsError::Api(api)) => api.class,
        PostServiceError::Api(ThreadsError::Network) => ErrorClass::Retryable,
        PostServiceError::Api(ThreadsError::InvalidResponse) => ErrorClass::NeedsManual,
        PostServiceError::PublishStateUnknown => ErrorClass::NeedsManual,
        PostServiceError::Token => ErrorClass::TokenExpired,
        PostServiceError::Database(_) => ErrorClass::Retryable,
        _ => ErrorClass::Permanent,
    }
}

fn publish_requested_state_error(error: PostServiceError) -> PostServiceError {
    if matches!(
        &error,
        PostServiceError::Api(ThreadsError::Api(api))
            if api.class == ErrorClass::TokenExpired
    ) {
        error
    } else {
        PostServiceError::PublishStateUnknown
    }
}

fn container_poll_result(
    status: &ContainerStatus,
    final_attempt: bool,
) -> Result<bool, PostServiceError> {
    match status {
        ContainerStatus::Finished => Ok(true),
        ContainerStatus::InProgress if final_attempt => Err(ThreadsError::Network.into()),
        ContainerStatus::InProgress => Ok(false),
        // Callers of this wait go on to publish the container, and Meta's
        // status response has no media id to record instead. PUBLISHED here
        // therefore always needs a human; treating it as "finished" (the old
        // behaviour when an id was present) would publish a second time.
        ContainerStatus::Published => Err(PostServiceError::PublishStateUnknown),
        ContainerStatus::Error | ContainerStatus::Expired => Err(PostServiceError::MediaContainer),
        ContainerStatus::Unknown(_) => Err(ThreadsError::InvalidResponse.into()),
    }
}

/// Log one publish-stage API failure with Meta's status/code/message. The
/// first production post failed with an empty app log and an empty DB
/// `last_error`, so the failing stage had to be reconstructed from item
/// state; every API call in the publish path now names its stage. Tokens,
/// secrets, and codes are never part of `ThreadsError`, and the message is
/// still scrubbed of long opaque strings.
fn log_publish_api_failure(stage: &'static str, post_id: &str, error: &ThreadsError) {
    match error {
        ThreadsError::Api(api_error) => tracing::error!(
            stage,
            post_id,
            kind = "api",
            class = ?api_error.class,
            http_status = api_error.http_status,
            code = api_error.code,
            subcode = api_error.subcode,
            message = %sanitised(&api_error.message),
            "post publish stage failed"
        ),
        ThreadsError::Network => {
            tracing::error!(
                stage,
                post_id,
                kind = "network",
                "post publish stage failed"
            );
        }
        ThreadsError::InvalidResponse => {
            tracing::error!(
                stage,
                post_id,
                kind = "invalid_response",
                "post publish stage failed"
            );
        }
    }
}

/// Log the classified outcome of a failed publish attempt, including Meta's
/// status/code/message when the error still carries them (stage logs above
/// cover the cases where conversion to `PublishStateUnknown` drops them).
fn log_post_failure(
    post_id: &str,
    class: ErrorClass,
    error_code: &'static str,
    error: &PostServiceError,
) {
    match error {
        PostServiceError::Api(ThreadsError::Api(api_error)) => tracing::error!(
            post_id,
            class = ?class,
            error_code,
            kind = "api",
            http_status = api_error.http_status,
            code = api_error.code,
            subcode = api_error.subcode,
            message = %sanitised(&api_error.message),
            "post publish failed"
        ),
        _ => tracing::error!(
            post_id,
            class = ?class,
            error_code,
            error = %sanitised(&error.to_string()),
            "post publish failed"
        ),
    }
}

fn non_empty(text: &str) -> Option<String> {
    (!text.trim().is_empty()).then(|| text.to_owned())
}

fn format_timestamp(value: DateTime<Utc>) -> String {
    value.format("%Y-%m-%d %H:%M:%S").to_string()
}

fn timestamp_age(value: &str, now: DateTime<Utc>) -> Option<Duration> {
    DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|value| now - value.with_timezone(&Utc))
        .or_else(|| {
            NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S")
                .ok()
                .map(|value| now - value.and_utc())
        })
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    use async_trait::async_trait;
    use chrono::TimeZone;
    use sea_orm::{Database, DatabaseBackend, Statement};
    use sea_orm_migration::MigratorTrait;

    use super::*;
    use crate::{
        crypto::encrypt_text,
        domain::validation::ItemInput,
        migration::Migrator,
        repository::{AccountRecord, SqliteRepository},
        threads_api::{
            ContainerState, LongToken, MediaInsights, PublishingLimit, ThreadsProfile, UserInsights,
        },
    };

    #[test]
    fn polling_policy_and_terminal_container_errors_follow_spec() {
        assert_eq!(
            container_polling_policy(false),
            (std::time::Duration::from_secs(5), 24)
        );
        assert_eq!(
            container_polling_policy(true),
            (std::time::Duration::from_secs(15), 20)
        );
        let timeout = container_poll_result(&ContainerStatus::InProgress, true)
            .expect_err("last in-progress poll times out");
        assert_eq!(post_error_class(&timeout), ErrorClass::Retryable);
        for status in [ContainerStatus::Error, ContainerStatus::Expired] {
            let error = container_poll_result(&status, false)
                .expect_err("media container status is terminal");
            assert_eq!(post_error_class(&error), ErrorClass::Permanent);
        }
        // Meta's container status has no media id, and this wait's callers go
        // on to publish: PUBLISHED must stop for a human, not read as ready.
        let published = container_poll_result(&ContainerStatus::Published, false)
            .expect_err("published container in the pre-publish wait");
        assert!(matches!(published, PostServiceError::PublishStateUnknown));
        assert_eq!(post_error_class(&published), ErrorClass::NeedsManual);
    }

    #[test]
    fn image_container_request_carries_per_media_alt_text() {
        let asset = MediaAsset {
            id: "asset".to_owned(),
            access_token: "access".to_owned(),
            kind: "image".to_owned(),
            original_filename: "image.png".to_owned(),
            mime_type: "image/png".to_owned(),
            byte_size: 10,
            storage_key: "image.png".to_owned(),
            width: Some(320),
            height: Some(320),
            duration_sec: None,
        };
        let request = media_request(
            &asset,
            None,
            None,
            "https://app.example",
            false,
            Some("A blue flower"),
        )
        .expect("container request");
        assert_eq!(request.alt_text.as_deref(), Some("A blue flower"));
    }

    #[tokio::test]
    async fn post_repository_keeps_alt_text_with_its_media_asset() {
        let db = setup_db().await;
        let now = Utc.with_ymd_and_hms(2026, 12, 10, 1, 0, 0).unwrap();
        setup_account(&db, now).await;
        db.execute(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "INSERT INTO media_assets (id,access_token,kind,original_filename,mime_type,byte_size,storage_key,created_at) VALUES ('image-1','token-1','image','image.png','image/png',10,'image.png',?)",
            vec![format_timestamp(now).into()],
        )).await.expect("image asset");
        let input = PostInput {
            account_id: "account-1".to_owned(),
            post_type: PostType::Single,
            items: vec![ItemInput {
                text: String::new(),
                media_asset_ids: vec!["image-1".to_owned()],
                media_alt_texts: vec!["A blue flower".to_owned()],
            }],
            scheduled_at: None,
        };
        let media = MediaRepository::new(db.clone());
        let post = PostRepository::new(db.clone())
            .create(&input, "web", now, true, &media)
            .await
            .expect("create post");
        let items = PostRepository::new(db.clone())
            .item_records(&post.id, &media)
            .await
            .expect("load post items");
        assert_eq!(items[0].alt_texts, vec![Some("A blue flower".to_owned())]);
    }

    struct FakeApi {
        publish_count: Arc<AtomicUsize>,
        container_count: Arc<AtomicUsize>,
        fail_publish_call: Option<usize>,
        published_state: bool,
        recovered_media_id: Option<String>,
        container_status_override: Option<ContainerStatus>,
        container_status_sequence: Mutex<VecDeque<ContainerStatus>>,
        container_status_error: Option<(usize, u16, Option<i64>)>,
        status_call_count: AtomicUsize,
    }

    #[async_trait]
    impl ThreadsApiClient for FakeApi {
        async fn build_authorize_url(&self, _state: &str) -> String {
            String::new()
        }
        async fn exchange_code(
            &self,
            _code: &str,
        ) -> Result<crate::threads_api::ShortToken, ThreadsError> {
            Err(ThreadsError::Network)
        }
        async fn exchange_long_lived(&self, _short: &str) -> Result<LongToken, ThreadsError> {
            Err(ThreadsError::Network)
        }
        async fn refresh_long_lived(&self, _token: &str) -> Result<LongToken, ThreadsError> {
            Err(ThreadsError::Network)
        }
        async fn get_me(&self, _token: &str) -> Result<ThreadsProfile, ThreadsError> {
            Err(ThreadsError::Network)
        }
        async fn create_container(
            &self,
            _token: &str,
            _user_id: &str,
            _request: CreateContainerRequest,
        ) -> Result<String, ThreadsError> {
            Ok(format!(
                "container-{}",
                self.container_count.fetch_add(1, Ordering::SeqCst) + 1
            ))
        }
        async fn get_container_status(
            &self,
            _token: &str,
            _id: &str,
        ) -> Result<ContainerState, ThreadsError> {
            let call = self.status_call_count.fetch_add(1, Ordering::SeqCst) + 1;
            if let Some((error_call, http_status, code)) = self.container_status_error
                && call == error_call
            {
                return Err(ThreadsError::Api(crate::error::ThreadsApiError::classify(
                    http_status,
                    code,
                    None,
                    "container state unavailable".to_owned(),
                )));
            }
            let sequence_status = self
                .container_status_sequence
                .lock()
                .expect("status sequence lock")
                .pop_front();
            Ok(ContainerState {
                status: sequence_status
                    .or_else(|| self.container_status_override.clone())
                    .unwrap_or({
                        if self.published_state {
                            ContainerStatus::Published
                        } else {
                            ContainerStatus::Finished
                        }
                    }),
                error_message: None,
                published_media_id: self.recovered_media_id.clone(),
            })
        }
        async fn publish_container(
            &self,
            _token: &str,
            _user_id: &str,
            _container_id: &str,
        ) -> Result<String, ThreadsError> {
            let call = self.publish_count.fetch_add(1, Ordering::SeqCst) + 1;
            if self.fail_publish_call == Some(call) {
                Err(ThreadsError::Network)
            } else {
                Ok(format!("media-{call}"))
            }
        }
        async fn get_publishing_limit(
            &self,
            _token: &str,
            _user_id: &str,
        ) -> Result<PublishingLimit, ThreadsError> {
            Ok(PublishingLimit {
                quota_usage: 0,
                quota_total: 250,
                reply_quota_usage: 0,
                reply_quota_total: 1000,
            })
        }
        async fn get_media_insights(
            &self,
            _token: &str,
            _media_id: &str,
        ) -> Result<MediaInsights, ThreadsError> {
            Err(ThreadsError::Network)
        }
        async fn get_user_insights(
            &self,
            _token: &str,
            _user_id: &str,
            _since: i64,
            _until: i64,
        ) -> Result<UserInsights, ThreadsError> {
            Err(ThreadsError::Network)
        }
    }

    async fn setup_account(db: &DatabaseConnection, now: DateTime<Utc>) -> AccountRecord {
        let account = AccountRecord {
            id: "account-1".to_owned(),
            threads_user_id: "threads-user-1".to_owned(),
            username: "tester".to_owned(),
            display_name: None,
            profile_picture_url: None,
            encrypted_access_token: encrypt_text(&[5; 32], "valid-token").expect("encrypt"),
            token_issued_at: format_timestamp(now - Duration::days(1)),
            token_expires_at: format_timestamp(now + Duration::days(30)),
            granted_scopes: "threads_basic".to_owned(),
            status: "active".to_owned(),
            created_at: format_timestamp(now),
            updated_at: format_timestamp(now),
        };
        SqliteRepository::new(db.clone())
            .create(&account)
            .await
            .expect("account");
        account
    }

    async fn setup_db() -> DatabaseConnection {
        let db = Database::connect("sqlite::memory:").await.expect("sqlite");
        db.execute(Statement::from_string(
            DatabaseBackend::Sqlite,
            "PRAGMA foreign_keys = ON".to_owned(),
        ))
        .await
        .expect("foreign keys");
        Migrator::up(&db, None).await.expect("migration");
        db
    }

    fn single_input(account_id: &str) -> PostInput {
        PostInput {
            account_id: account_id.to_owned(),
            post_type: PostType::Single,
            items: vec![ItemInput {
                text: "hello".to_owned(),
                media_asset_ids: Vec::new(),
                media_alt_texts: Vec::new(),
            }],
            scheduled_at: None,
        }
    }

    async fn make_due(db: &DatabaseConnection, post_id: &str, now: DateTime<Utc>) {
        db.execute(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "UPDATE posts SET status='scheduled', scheduled_at=? WHERE id=?",
            vec![
                format_timestamp(now - Duration::minutes(1)).into(),
                post_id.to_owned().into(),
            ],
        ))
        .await
        .expect("make due");
    }

    fn fake_api_with_statuses(
        statuses: impl IntoIterator<Item = ContainerStatus>,
        recovered_media_id: Option<String>,
        container_status_error: Option<(usize, u16, Option<i64>)>,
    ) -> FakeApi {
        FakeApi {
            publish_count: Arc::new(AtomicUsize::new(0)),
            container_count: Arc::new(AtomicUsize::new(0)),
            fail_publish_call: None,
            published_state: false,
            recovered_media_id,
            container_status_override: None,
            container_status_sequence: Mutex::new(statuses.into_iter().collect()),
            container_status_error,
            status_call_count: AtomicUsize::new(0),
        }
    }

    async fn create_aged_publish_requested_post(
        db: &DatabaseConnection,
        service: &PostService<FakeApi>,
        now: DateTime<Utc>,
        container_id: Option<&str>,
    ) -> String {
        setup_account(db, now).await;
        let created = service
            .create_post(
                &SqliteRepository::new(db.clone()),
                &MediaRepository::new(db.clone()),
                &single_input("account-1"),
                "web",
                now,
            )
            .await
            .expect("post");
        make_due(db, &created.id, now).await;
        db.execute(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "UPDATE post_items SET status='publish_requested',threads_container_id=?,container_created_at=? WHERE post_id=?",
            vec![
                container_id.map(str::to_owned).into(),
                format_timestamp(now - Duration::hours(25)).into(),
                created.id.clone().into(),
            ],
        ))
        .await
        .expect("aged publish requested state");
        created.id
    }

    #[tokio::test]
    async fn published_container_without_confirmed_media_id_never_publishes_twice() {
        let db = setup_db().await;
        let now = Utc.with_ymd_and_hms(2026, 12, 10, 1, 0, 0).unwrap();
        setup_account(&db, now).await;
        let service = PostService::new(
            db.clone(),
            FakeApi {
                publish_count: Arc::new(AtomicUsize::new(0)),
                container_count: Arc::new(AtomicUsize::new(0)),
                fail_publish_call: None,
                published_state: true,
                recovered_media_id: None,
                container_status_override: None,
                container_status_sequence: Mutex::new(VecDeque::new()),
                container_status_error: None,
                status_call_count: AtomicUsize::new(0),
            },
            [5; 32],
            "https://app.example".to_owned(),
        );
        let media = MediaRepository::new(db.clone());
        let created = service
            .create_post(
                &SqliteRepository::new(db.clone()),
                &media,
                &single_input("account-1"),
                "web",
                now,
            )
            .await
            .expect("post");
        make_due(&db, &created.id, now).await;
        db.execute(Statement::from_sql_and_values(DatabaseBackend::Sqlite,
            "UPDATE post_items SET status='publish_requested', threads_container_id='previous-container', container_created_at=? WHERE post_id=?",
            vec![format_timestamp(now).into(), created.id.clone().into()])).await.expect("publish requested state");
        service.publish_due(now, 10).await.expect("publish due");
        let row = db
            .query_one(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "SELECT status FROM posts WHERE id=?",
                vec![created.id.into()],
            ))
            .await
            .expect("query")
            .expect("post");
        let status: String = row.try_get("", "status").expect("status");
        assert_eq!(status, "needs_attention");
        assert_eq!(service.api.publish_count.load(Ordering::SeqCst), 0);
        assert_eq!(service.api.container_count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn published_container_created_without_media_id_needs_attention_without_republish() {
        // The 2026-12-11 production shape: Meta's container status returns
        // only status/error_message, so a retried container_created item that
        // turns out PUBLISHED has no media id to record. It must land in
        // needs_attention with zero publish and zero new-container calls.
        let db = setup_db().await;
        let now = Utc.with_ymd_and_hms(2026, 12, 11, 0, 0, 0).unwrap();
        setup_account(&db, now).await;
        let service = PostService::new(
            db.clone(),
            FakeApi {
                publish_count: Arc::new(AtomicUsize::new(0)),
                container_count: Arc::new(AtomicUsize::new(0)),
                fail_publish_call: None,
                published_state: true,
                recovered_media_id: None,
                container_status_override: None,
                container_status_sequence: Mutex::new(VecDeque::new()),
                container_status_error: None,
                status_call_count: AtomicUsize::new(0),
            },
            [5; 32],
            "https://app.example".to_owned(),
        );
        let created = service
            .create_post(
                &SqliteRepository::new(db.clone()),
                &MediaRepository::new(db.clone()),
                &single_input("account-1"),
                "web",
                now,
            )
            .await
            .expect("post");
        make_due(&db, &created.id, now).await;
        db.execute(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "UPDATE post_items SET status='container_created',threads_container_id='existing-container',container_created_at=? WHERE post_id=?",
            vec![format_timestamp(now).into(), created.id.clone().into()],
        ))
        .await
        .expect("container created state");

        service
            .publish_due(now, 10)
            .await
            .expect("manual attention");

        let row = db
            .query_one(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "SELECT p.status,p.last_error_code,i.status AS item_status,i.threads_post_id FROM posts p JOIN post_items i ON i.post_id=p.id WHERE p.id=?",
                vec![created.id.into()],
            ))
            .await
            .expect("query")
            .expect("post");
        assert_eq!(
            row.try_get::<String>("", "status").expect("status"),
            "needs_attention"
        );
        assert_eq!(
            row.try_get::<Option<String>>("", "last_error_code")
                .expect("error code")
                .as_deref(),
            Some("NEEDS_MANUAL")
        );
        assert_eq!(
            row.try_get::<String>("", "item_status")
                .expect("item status"),
            "container_created"
        );
        assert_eq!(
            row.try_get::<Option<String>>("", "threads_post_id")
                .expect("media id"),
            None
        );
        assert_eq!(service.api.publish_count.load(Ordering::SeqCst), 0);
        assert_eq!(service.api.container_count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn confirmed_published_media_id_recovers_without_republishing() {
        let db = setup_db().await;
        let now = Utc.with_ymd_and_hms(2026, 12, 10, 1, 0, 0).unwrap();
        setup_account(&db, now).await;
        let service = PostService::new(
            db.clone(),
            FakeApi {
                publish_count: Arc::new(AtomicUsize::new(0)),
                container_count: Arc::new(AtomicUsize::new(0)),
                fail_publish_call: None,
                published_state: true,
                recovered_media_id: Some("confirmed-media-id".to_owned()),
                container_status_override: None,
                container_status_sequence: Mutex::new(VecDeque::new()),
                container_status_error: None,
                status_call_count: AtomicUsize::new(0),
            },
            [5; 32],
            "https://app.example".to_owned(),
        );
        let created = service
            .create_post(
                &SqliteRepository::new(db.clone()),
                &MediaRepository::new(db.clone()),
                &single_input("account-1"),
                "web",
                now,
            )
            .await
            .expect("post");
        make_due(&db, &created.id, now).await;
        db.execute(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "UPDATE post_items SET status='publish_requested',threads_container_id='previous-container',container_created_at=? WHERE post_id=?",
            vec![format_timestamp(now).into(), created.id.clone().into()],
        ))
        .await
        .expect("publish requested state");

        service.publish_due(now, 10).await.expect("recover");
        let row = db
            .query_one(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "SELECT p.status,i.threads_post_id FROM posts p JOIN post_items i ON i.post_id=p.id WHERE p.id=?",
                vec![created.id.into()],
            ))
            .await
            .expect("query")
            .expect("post");
        assert_eq!(
            row.try_get::<String>("", "status").expect("status"),
            "published"
        );
        assert_eq!(
            row.try_get::<String>("", "threads_post_id")
                .expect("media id"),
            "confirmed-media-id"
        );
        assert_eq!(service.api.publish_count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn expired_publish_requested_container_is_checked_before_recovery_or_publish() {
        for (container_status, recovered_media_id, expected_publish_count, expected_media_id) in [
            (
                ContainerStatus::Published,
                Some("recovered-after-24h".to_owned()),
                0,
                "recovered-after-24h",
            ),
            (ContainerStatus::Finished, None, 1, "media-1"),
        ] {
            let db = setup_db().await;
            let now = Utc.with_ymd_and_hms(2026, 12, 10, 1, 0, 0).unwrap();
            setup_account(&db, now).await;
            let service = PostService::new(
                db.clone(),
                FakeApi {
                    publish_count: Arc::new(AtomicUsize::new(0)),
                    container_count: Arc::new(AtomicUsize::new(0)),
                    fail_publish_call: None,
                    published_state: false,
                    recovered_media_id,
                    container_status_override: Some(container_status.clone()),
                    container_status_sequence: Mutex::new(VecDeque::new()),
                    container_status_error: None,
                    status_call_count: AtomicUsize::new(0),
                },
                [5; 32],
                "https://app.example".to_owned(),
            );
            let created = service
                .create_post(
                    &SqliteRepository::new(db.clone()),
                    &MediaRepository::new(db.clone()),
                    &single_input("account-1"),
                    "web",
                    now,
                )
                .await
                .expect("post");
            make_due(&db, &created.id, now).await;
            db.execute(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "UPDATE post_items SET status='publish_requested',threads_container_id='old-container',container_created_at=? WHERE post_id=?",
                vec![
                    format_timestamp(now - Duration::hours(25)).into(),
                    created.id.clone().into(),
                ],
            ))
            .await
            .expect("aged publish requested state");

            service.publish_due(now, 10).await.expect("recover/publish");

            let row = db
                .query_one(Statement::from_sql_and_values(
                    DatabaseBackend::Sqlite,
                    "SELECT p.status,i.threads_post_id FROM posts p JOIN post_items i ON i.post_id=p.id WHERE p.id=?",
                    vec![created.id.into()],
                ))
                .await
                .expect("query")
                .expect("post");
            assert_eq!(
                row.try_get::<String>("", "status").expect("status"),
                "published"
            );
            assert_eq!(
                row.try_get::<String>("", "threads_post_id")
                    .expect("media id"),
                expected_media_id
            );
            assert_eq!(
                service.api.publish_count.load(Ordering::SeqCst),
                expected_publish_count
            );
            assert_eq!(service.api.container_count.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn in_progress_publish_requested_container_is_polled_to_finished_or_published() {
        for (poll_status, recovered_media_id, expected_publish_count, expected_media_id) in [
            (ContainerStatus::Finished, None, 1, "media-1"),
            (
                ContainerStatus::Published,
                Some("polled-published-id".to_owned()),
                0,
                "polled-published-id",
            ),
        ] {
            let db = setup_db().await;
            let now = Utc.with_ymd_and_hms(2026, 12, 10, 1, 0, 0).unwrap();
            let service = PostService::new(
                db.clone(),
                fake_api_with_statuses(
                    [ContainerStatus::InProgress, poll_status],
                    recovered_media_id,
                    None,
                ),
                [5; 32],
                "https://app.example".to_owned(),
            );
            let post_id =
                create_aged_publish_requested_post(&db, &service, now, Some("existing-container"))
                    .await;

            service
                .publish_due(now, 10)
                .await
                .expect("poll and publish");

            let row = db
                .query_one(Statement::from_sql_and_values(
                    DatabaseBackend::Sqlite,
                    "SELECT p.status,i.threads_post_id FROM posts p JOIN post_items i ON i.post_id=p.id WHERE p.id=?",
                    vec![post_id.into()],
                ))
                .await
                .expect("query")
                .expect("post");
            assert_eq!(
                row.try_get::<String>("", "status").expect("status"),
                "published"
            );
            assert_eq!(
                row.try_get::<String>("", "threads_post_id")
                    .expect("media id"),
                expected_media_id
            );
            assert_eq!(
                service.api.publish_count.load(Ordering::SeqCst),
                expected_publish_count
            );
            assert_eq!(service.api.container_count.load(Ordering::SeqCst), 0);
            assert_eq!(service.api.status_call_count.load(Ordering::SeqCst), 2);
        }
    }

    #[tokio::test]
    async fn error_or_expired_publish_requested_container_is_recreated() {
        for terminal_status in [ContainerStatus::Error, ContainerStatus::Expired] {
            let db = setup_db().await;
            let now = Utc.with_ymd_and_hms(2026, 12, 10, 1, 0, 0).unwrap();
            let service = PostService::new(
                db.clone(),
                fake_api_with_statuses([terminal_status, ContainerStatus::Finished], None, None),
                [5; 32],
                "https://app.example".to_owned(),
            );
            let post_id =
                create_aged_publish_requested_post(&db, &service, now, Some("terminal-container"))
                    .await;

            service
                .publish_due(now, 10)
                .await
                .expect("recreate and publish");

            let row = db
                .query_one(Statement::from_sql_and_values(
                    DatabaseBackend::Sqlite,
                    "SELECT p.status,i.threads_post_id,i.threads_container_id FROM posts p JOIN post_items i ON i.post_id=p.id WHERE p.id=?",
                    vec![post_id.into()],
                ))
                .await
                .expect("query")
                .expect("post");
            assert_eq!(
                row.try_get::<String>("", "status").expect("status"),
                "published"
            );
            assert_eq!(
                row.try_get::<String>("", "threads_post_id")
                    .expect("media id"),
                "media-1"
            );
            assert_eq!(
                row.try_get::<String>("", "threads_container_id")
                    .expect("container id"),
                "container-1"
            );
            assert_eq!(service.api.container_count.load(Ordering::SeqCst), 1);
            assert_eq!(service.api.publish_count.load(Ordering::SeqCst), 1);
            assert_eq!(service.api.status_call_count.load(Ordering::SeqCst), 2);
        }
    }

    #[tokio::test]
    async fn missing_or_unknown_publish_requested_container_needs_attention_without_publish() {
        for (container_id, status_sequence) in [
            (None, Vec::new()),
            (
                Some("unknown-container"),
                vec![ContainerStatus::Unknown("FUTURE_STATE".to_owned())],
            ),
        ] {
            let db = setup_db().await;
            let now = Utc.with_ymd_and_hms(2026, 12, 10, 1, 0, 0).unwrap();
            let service = PostService::new(
                db.clone(),
                fake_api_with_statuses(status_sequence, None, None),
                [5; 32],
                "https://app.example".to_owned(),
            );
            let post_id =
                create_aged_publish_requested_post(&db, &service, now, container_id).await;

            service
                .publish_due(now, 10)
                .await
                .expect("manual attention");

            let row = db
                .query_one(Statement::from_sql_and_values(
                    DatabaseBackend::Sqlite,
                    "SELECT status,last_error_code FROM posts WHERE id=?",
                    vec![post_id.into()],
                ))
                .await
                .expect("query")
                .expect("post");
            assert_eq!(
                row.try_get::<String>("", "status").expect("status"),
                "needs_attention"
            );
            assert_eq!(
                row.try_get::<Option<String>>("", "last_error_code")
                    .expect("error code")
                    .as_deref(),
                Some("NEEDS_MANUAL")
            );
            assert_eq!(service.api.publish_count.load(Ordering::SeqCst), 0);
            assert_eq!(service.api.container_count.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn publish_requested_container_status_api_error_needs_attention_without_republish() {
        let db = setup_db().await;
        let now = Utc.with_ymd_and_hms(2026, 12, 10, 1, 0, 0).unwrap();
        let service = PostService::new(
            db.clone(),
            fake_api_with_statuses([], None, Some((1, 400, None))),
            [5; 32],
            "https://app.example".to_owned(),
        );
        let post_id =
            create_aged_publish_requested_post(&db, &service, now, Some("unavailable-container"))
                .await;

        service
            .publish_due(now, 10)
            .await
            .expect("manual attention");

        let row = db
            .query_one(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "SELECT status,last_error_code FROM posts WHERE id=?",
                vec![post_id.into()],
            ))
            .await
            .expect("query")
            .expect("post");
        assert_eq!(
            row.try_get::<String>("", "status").expect("status"),
            "needs_attention"
        );
        assert_eq!(
            row.try_get::<Option<String>>("", "last_error_code")
                .expect("error code")
                .as_deref(),
            Some("NEEDS_MANUAL")
        );
        assert_eq!(service.api.status_call_count.load(Ordering::SeqCst), 1);
        assert_eq!(service.api.publish_count.load(Ordering::SeqCst), 0);
        assert_eq!(service.api.container_count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn publish_requested_container_status_token_expired_uses_token_expired_transition() {
        for (error_call, statuses, http_status, code) in [
            (1, Vec::new(), 401, None),
            (2, vec![ContainerStatus::InProgress], 400, Some(190)),
        ] {
            let db = setup_db().await;
            let now = Utc.with_ymd_and_hms(2026, 12, 10, 1, 0, 0).unwrap();
            let service = PostService::new(
                db.clone(),
                fake_api_with_statuses(statuses, None, Some((error_call, http_status, code))),
                [5; 32],
                "https://app.example".to_owned(),
            );
            let post_id = create_aged_publish_requested_post(
                &db,
                &service,
                now,
                Some("expired-token-container"),
            )
            .await;

            service
                .publish_due(now, 10)
                .await
                .expect("handle token expiry");

            let row = db
                .query_one(Statement::from_sql_and_values(
                    DatabaseBackend::Sqlite,
                    "SELECT p.status,p.last_error_code,a.status AS account_status,i.status AS item_status FROM posts p JOIN accounts a ON a.id=p.account_id JOIN post_items i ON i.post_id=p.id WHERE p.id=?",
                    vec![post_id.into()],
                ))
                .await
                .expect("query")
                .expect("post");
            assert_eq!(
                row.try_get::<String>("", "status").expect("post status"),
                "scheduled"
            );
            assert_eq!(
                row.try_get::<Option<String>>("", "last_error_code")
                    .expect("error code")
                    .as_deref(),
                Some("TOKEN_EXPIRED")
            );
            assert_eq!(
                row.try_get::<String>("", "account_status")
                    .expect("account status"),
                "token_expired"
            );
            assert_eq!(
                row.try_get::<String>("", "item_status")
                    .expect("item status"),
                "publish_requested"
            );
            assert_eq!(
                service.api.status_call_count.load(Ordering::SeqCst),
                error_call
            );
            assert_eq!(service.api.publish_count.load(Ordering::SeqCst), 0);
            assert_eq!(service.api.container_count.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn expired_container_is_recreated_and_local_quota_threshold_skips_publish() {
        let db = setup_db().await;
        let now = Utc.with_ymd_and_hms(2026, 12, 10, 1, 0, 0).unwrap();
        setup_account(&db, now).await;
        let service = PostService::new(
            db.clone(),
            FakeApi {
                publish_count: Arc::new(AtomicUsize::new(0)),
                container_count: Arc::new(AtomicUsize::new(0)),
                fail_publish_call: None,
                published_state: false,
                recovered_media_id: None,
                container_status_override: None,
                container_status_sequence: Mutex::new(VecDeque::new()),
                container_status_error: None,
                status_call_count: AtomicUsize::new(0),
            },
            [5; 32],
            "https://app.example".to_owned(),
        );
        let created = service
            .create_post(
                &SqliteRepository::new(db.clone()),
                &MediaRepository::new(db.clone()),
                &single_input("account-1"),
                "web",
                now,
            )
            .await
            .expect("post");
        make_due(&db, &created.id, now).await;
        db.execute(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "UPDATE post_items SET status='container_created',threads_container_id='expired-container',container_created_at=? WHERE post_id=?",
            vec![format_timestamp(now - Duration::hours(25)).into(), created.id.clone().into()],
        ))
        .await
        .expect("expired container");
        service.publish_due(now, 10).await.expect("republish");
        assert_eq!(service.api.container_count.load(Ordering::SeqCst), 1);
        assert_eq!(service.api.publish_count.load(Ordering::SeqCst), 1);

        for index in 0..225 {
            let post_id = format!("quota-post-{index}");
            db.execute(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "INSERT INTO posts (id,account_id,post_type,status,source,created_at,updated_at) VALUES (?, 'account-1','single','published','web',?,?)",
                vec![post_id.clone().into(), format_timestamp(now).into(), format_timestamp(now).into()],
            ))
            .await
            .expect("published post");
            db.execute(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "INSERT INTO post_items (id,post_id,sequence_order,text_body,status,published_at) VALUES (?, ?, 0, 'old post','published',?)",
                vec![format!("quota-item-{index}").into(), post_id.into(), format_timestamp(now).into()],
            ))
            .await
            .expect("published item");
        }
        let quota_blocked = service
            .create_post(
                &SqliteRepository::new(db.clone()),
                &MediaRepository::new(db.clone()),
                &single_input("account-1"),
                "web",
                now,
            )
            .await
            .expect("post");
        make_due(&db, &quota_blocked.id, now).await;
        let before = service.api.publish_count.load(Ordering::SeqCst);
        service.publish_due(now, 10).await.expect("quota check");
        assert_eq!(service.api.publish_count.load(Ordering::SeqCst), before);
        let row = db
            .query_one(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "SELECT last_error_code,retry_count FROM posts WHERE id=?",
                vec![quota_blocked.id.into()],
            ))
            .await
            .expect("query")
            .expect("post");
        assert_eq!(
            row.try_get::<Option<String>>("", "last_error_code")
                .expect("error"),
            Some("LOCAL_QUOTA_90_PERCENT".to_owned())
        );
        assert_eq!(
            row.try_get::<i64>("", "retry_count").expect("retry count"),
            0
        );
    }

    #[tokio::test]
    async fn api_error_and_expired_container_statuses_fail_permanently() {
        for terminal_status in [ContainerStatus::Error, ContainerStatus::Expired] {
            let db = setup_db().await;
            let now = Utc.with_ymd_and_hms(2026, 12, 10, 1, 0, 0).unwrap();
            setup_account(&db, now).await;
            let service = PostService::new(
                db.clone(),
                FakeApi {
                    publish_count: Arc::new(AtomicUsize::new(0)),
                    container_count: Arc::new(AtomicUsize::new(0)),
                    fail_publish_call: None,
                    published_state: false,
                    recovered_media_id: None,
                    container_status_override: Some(terminal_status),
                    container_status_sequence: Mutex::new(VecDeque::new()),
                    container_status_error: None,
                    status_call_count: AtomicUsize::new(0),
                },
                [5; 32],
                "https://app.example".to_owned(),
            );
            let post = service
                .create_post(
                    &SqliteRepository::new(db.clone()),
                    &MediaRepository::new(db.clone()),
                    &single_input("account-1"),
                    "web",
                    now,
                )
                .await
                .expect("post");
            make_due(&db, &post.id, now).await;
            db.execute(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "UPDATE post_items SET status='container_created',threads_container_id='terminal-container',container_created_at=? WHERE post_id=?",
                vec![format_timestamp(now).into(), post.id.clone().into()],
            )).await.expect("existing container");

            service
                .publish_due(now, 10)
                .await
                .expect("publish processing");
            let row = db
                .query_one(Statement::from_sql_and_values(
                    DatabaseBackend::Sqlite,
                    "SELECT status,last_error_code FROM posts WHERE id=?",
                    vec![post.id.into()],
                ))
                .await
                .expect("query")
                .expect("post row");
            assert_eq!(
                row.try_get::<String>("", "status").expect("status"),
                "failed"
            );
            assert_eq!(
                row.try_get::<Option<String>>("", "last_error_code")
                    .expect("error"),
                Some("MEDIA_ERROR".to_owned())
            );
        }
    }

    #[tokio::test]
    async fn one_account_publish_failure_does_not_block_another_account() {
        let db = setup_db().await;
        let now = Utc.with_ymd_and_hms(2026, 12, 10, 1, 0, 0).unwrap();
        let first = setup_account(&db, now).await;
        let second = AccountRecord {
            id: "account-2".to_owned(),
            threads_user_id: "threads-user-2".to_owned(),
            username: "tester-two".to_owned(),
            display_name: None,
            profile_picture_url: None,
            encrypted_access_token: encrypt_text(&[5; 32], "valid-token-two").expect("encrypt"),
            token_issued_at: format_timestamp(now - Duration::days(1)),
            token_expires_at: format_timestamp(now + Duration::days(30)),
            granted_scopes: "threads_basic".to_owned(),
            status: "active".to_owned(),
            created_at: format_timestamp(now),
            updated_at: format_timestamp(now),
        };
        SqliteRepository::new(db.clone())
            .create(&second)
            .await
            .expect("second account");
        let service = PostService::new(
            db.clone(),
            FakeApi {
                publish_count: Arc::new(AtomicUsize::new(0)),
                container_count: Arc::new(AtomicUsize::new(0)),
                fail_publish_call: Some(1),
                published_state: false,
                recovered_media_id: None,
                container_status_override: None,
                container_status_sequence: Mutex::new(VecDeque::new()),
                container_status_error: None,
                status_call_count: AtomicUsize::new(0),
            },
            [5; 32],
            "https://app.example".to_owned(),
        );
        let accounts = SqliteRepository::new(db.clone());
        let media = MediaRepository::new(db.clone());
        let first_post = service
            .create_post(&accounts, &media, &single_input(&first.id), "web", now)
            .await
            .expect("first post");
        let second_post = service
            .create_post(&accounts, &media, &single_input(&second.id), "web", now)
            .await
            .expect("second post");
        make_due(&db, &first_post.id, now).await;
        make_due(&db, &second_post.id, now).await;

        let processed = service
            .publish_due(now, 10)
            .await
            .expect("parallel publish");
        assert_eq!(processed.len(), 2);
        let statuses = db
            .query_all(Statement::from_string(
                DatabaseBackend::Sqlite,
                "SELECT status FROM posts ORDER BY account_id",
            ))
            .await
            .expect("statuses")
            .into_iter()
            .map(|row| row.try_get::<String>("", "status").expect("status"))
            .collect::<Vec<_>>();
        assert_eq!(
            statuses
                .iter()
                .filter(|status| *status == "published")
                .count(),
            1
        );
        assert_eq!(
            statuses
                .iter()
                .filter(|status| *status == "scheduled")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn thread_retry_resumes_at_failed_item_without_republishing_first_item() {
        let db = setup_db().await;
        let now = Utc.with_ymd_and_hms(2026, 12, 10, 1, 0, 0).unwrap();
        setup_account(&db, now).await;
        let api = FakeApi {
            publish_count: Arc::new(AtomicUsize::new(0)),
            container_count: Arc::new(AtomicUsize::new(0)),
            fail_publish_call: Some(2),
            published_state: false,
            recovered_media_id: None,
            container_status_override: None,
            container_status_sequence: Mutex::new(VecDeque::new()),
            container_status_error: None,
            status_call_count: AtomicUsize::new(0),
        };
        let publish_count = api.publish_count.clone();
        let service = PostService::new(db.clone(), api, [5; 32], "https://app.example".to_owned());
        let media = MediaRepository::new(db.clone());
        let input = PostInput {
            account_id: "account-1".to_owned(),
            post_type: PostType::Thread,
            items: vec![
                ItemInput {
                    text: "root".to_owned(),
                    media_asset_ids: Vec::new(),
                    media_alt_texts: Vec::new(),
                },
                ItemInput {
                    text: "reply".to_owned(),
                    media_asset_ids: Vec::new(),
                    media_alt_texts: Vec::new(),
                },
            ],
            scheduled_at: None,
        };
        let created = service
            .create_post(
                &SqliteRepository::new(db.clone()),
                &media,
                &input,
                "web",
                now,
            )
            .await
            .expect("post");
        make_due(&db, &created.id, now).await;
        service.publish_due(now, 10).await.expect("first attempt");
        let row = db
            .query_one(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "SELECT status FROM posts WHERE id=?",
                vec![created.id.clone().into()],
            ))
            .await
            .expect("query")
            .expect("post");
        let status: String = row.try_get("", "status").expect("status");
        assert_eq!(status, "partial_failed");
        service
            .publish_due(now + Duration::minutes(2), 10)
            .await
            .expect("retry");
        assert_eq!(publish_count.load(Ordering::SeqCst), 3);
        let row = db
            .query_one(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "SELECT status FROM posts WHERE id=?",
                vec![created.id.into()],
            ))
            .await
            .expect("query")
            .expect("post");
        let status: String = row.try_get("", "status").expect("status");
        assert_eq!(status, "published");
    }
}
