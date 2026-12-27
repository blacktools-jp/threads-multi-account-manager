use std::str::FromStr;

use chrono::{DateTime, Duration, TimeZone, Utc};
use chrono_tz::Tz;
use cron::Schedule;
use rand::seq::SliceRandom;
use sea_orm::{
    ConnectionTrait, DatabaseBackend, DatabaseConnection, DbErr, Statement, TransactionTrait, Value,
};

use crate::domain::validation::{ItemInput, PostInput, PostType, validate_post};

#[derive(Debug, thiserror::Error)]
pub enum RecurringError {
    #[error("cron expression must contain five valid fields")]
    InvalidCron,
    #[error("timezone is invalid")]
    InvalidTimezone,
    #[error("recurring rule account is unavailable")]
    AccountUnavailable,
    #[error("recurring stock validation failed: {0}")]
    Validation(String),
    #[error("database operation failed")]
    Database(#[from] DbErr),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecurringRuleInput {
    pub account_id: String,
    pub name: String,
    pub cron_expr: String,
    pub timezone: String,
    pub selection_mode: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GenerateOutcome {
    Generated {
        rule_id: String,
        post_id: String,
    },
    EmptyStock {
        rule_id: String,
    },
    MisfireSkipped {
        rule_id: String,
        next_run_at: DateTime<Utc>,
    },
}

pub fn next_cron_time(
    expression: &str,
    timezone: Tz,
    after: DateTime<Utc>,
) -> Result<DateTime<Utc>, RecurringError> {
    let fields: Vec<_> = expression.split_whitespace().collect();
    if fields.len() != 5 {
        return Err(RecurringError::InvalidCron);
    }
    let weekdays = normalize_weekdays(fields[4])?;
    let complete = format!(
        "0 {} {} {} {} {} *",
        fields[0], fields[1], fields[2], fields[3], weekdays
    );
    let schedule = Schedule::from_str(&complete).map_err(|_| RecurringError::InvalidCron)?;
    let local = timezone.from_utc_datetime(&after.naive_utc());
    let next = schedule
        .after(&local)
        .next()
        .ok_or(RecurringError::InvalidCron)?;
    Ok(next.with_timezone(&Utc))
}

fn normalize_weekdays(expression: &str) -> Result<String, RecurringError> {
    let mut output = Vec::new();
    for part in expression.split(',') {
        let (range, step) = part
            .split_once('/')
            .map_or((part, None), |(range, step)| (range, Some(step)));
        let step_value = step
            .map(|step| step.parse::<u32>().map_err(|_| RecurringError::InvalidCron))
            .transpose()?;
        if range == "*" || range == "?" {
            output.push(match step_value {
                Some(step) => format!("1-7/{step}"),
                None => "*".to_owned(),
            });
            continue;
        }
        if range.bytes().any(|byte| byte.is_ascii_alphabetic()) {
            if step_value.is_some() {
                return Err(RecurringError::InvalidCron);
            }
            output.push(range.to_owned());
            continue;
        }
        let (start, end) = range.split_once('-').map_or_else(
            || {
                range
                    .parse::<u32>()
                    .map(|value| (value, value))
                    .map_err(|_| RecurringError::InvalidCron)
            },
            |(start, end)| {
                Ok((
                    start
                        .parse::<u32>()
                        .map_err(|_| RecurringError::InvalidCron)?,
                    end.parse::<u32>()
                        .map_err(|_| RecurringError::InvalidCron)?,
                ))
            },
        )?;
        if start > 7 || end > 7 || start > end {
            return Err(RecurringError::InvalidCron);
        }
        let step = step_value.unwrap_or(1);
        if step == 0 {
            return Err(RecurringError::InvalidCron);
        }
        let values = (start..=end)
            .step_by(step as usize)
            .map(|value| {
                if value == 0 || value == 7 {
                    1
                } else {
                    value + 1
                }
            })
            .collect::<std::collections::BTreeSet<_>>();
        output.extend(values.into_iter().map(|value| value.to_string()));
    }
    Ok(output.join(","))
}

#[derive(Clone)]
pub struct RecurringService {
    db: DatabaseConnection,
}

impl RecurringService {
    pub fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }

    fn statement(sql: &str, values: Vec<Value>) -> Statement {
        Statement::from_sql_and_values(DatabaseBackend::Sqlite, sql, values)
    }

    pub async fn create_rule(
        &self,
        input: &RecurringRuleInput,
        now: DateTime<Utc>,
    ) -> Result<String, RecurringError> {
        let timezone =
            Tz::from_str(&input.timezone).map_err(|_| RecurringError::InvalidTimezone)?;
        let next = next_cron_time(&input.cron_expr, timezone, now)?;
        if !matches!(input.selection_mode.as_str(), "sequential" | "random") {
            return Err(RecurringError::InvalidCron);
        }
        let account = self
            .db
            .query_one(Self::statement(
                "SELECT status FROM accounts WHERE id=?",
                vec![input.account_id.clone().into()],
            ))
            .await?;
        if !account.is_some_and(|row| {
            row.try_get::<String>("", "status")
                .is_ok_and(|status| status == "active")
        }) {
            return Err(RecurringError::AccountUnavailable);
        }
        let id = uuid::Uuid::new_v4().to_string();
        let stamp = format_timestamp(now);
        self.db.execute(Self::statement(
            "INSERT INTO recurring_rules (id, account_id, name, cron_expr, timezone, selection_mode, next_run_at, enabled, misfire_policy, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, 1, 'skip', ?, ?)",
            vec![id.clone().into(), input.account_id.clone().into(), input.name.clone().into(), input.cron_expr.clone().into(), input.timezone.clone().into(), input.selection_mode.clone().into(), format_timestamp(next).into(), stamp.clone().into(), stamp.into()],
        )).await?;
        Ok(id)
    }

    pub async fn add_stock_item(
        &self,
        rule_id: &str,
        text: &str,
        media_asset_ids: &[String],
        now: DateTime<Utc>,
    ) -> Result<String, RecurringError> {
        let account = self
            .db
            .query_one(Self::statement(
                "SELECT a.id,a.status FROM recurring_rules r JOIN accounts a ON a.id=r.account_id WHERE r.id=? AND r.enabled=1",
                vec![rule_id.to_owned().into()],
            ))
            .await?
            .ok_or(RecurringError::AccountUnavailable)?;
        let account_id: String = account.try_get("", "id")?;
        let active = account
            .try_get::<String>("", "status")
            .is_ok_and(|status| status == "active");
        let post_type = if media_asset_ids.len() > 1 {
            PostType::Carousel
        } else {
            PostType::Single
        };
        validate_post(
            &PostInput {
                account_id,
                post_type,
                items: vec![ItemInput {
                    text: text.to_owned(),
                    media_asset_ids: media_asset_ids.to_vec(),
                    media_alt_texts: Vec::new(),
                }],
                scheduled_at: None,
            },
            active,
            now,
        )
        .map_err(|issues| {
            RecurringError::Validation(
                issues
                    .into_iter()
                    .map(|issue| issue.to_string())
                    .collect::<Vec<_>>()
                    .join("; "),
            )
        })?;
        let id = uuid::Uuid::new_v4().to_string();
        let txn = self.db.begin().await?;
        txn.execute(Self::statement(
            "INSERT INTO recurring_stock_items (id, rule_id, text_body, created_at) VALUES (?, ?, ?, ?)",
            vec![id.clone().into(), rule_id.to_owned().into(), text.to_owned().into(), format_timestamp(now).into()],
        )).await?;
        for (order, media_id) in media_asset_ids.iter().enumerate() {
            txn.execute(Self::statement(
                "INSERT INTO recurring_stock_media (id, stock_item_id, media_asset_id, sort_order) VALUES (?, ?, ?, ?)",
                vec![uuid::Uuid::new_v4().to_string().into(), id.clone().into(), media_id.clone().into(), (order as i64).into()],
            )).await?;
        }
        txn.commit().await?;
        Ok(id)
    }

    pub async fn generate_due(
        &self,
        now: DateTime<Utc>,
        limit: u64,
    ) -> Result<Vec<GenerateOutcome>, RecurringError> {
        let rows = self.db.query_all(Self::statement(
            "SELECT r.id, r.account_id, r.cron_expr, r.timezone, r.selection_mode, r.next_run_at FROM recurring_rules r JOIN accounts a ON a.id = r.account_id WHERE r.enabled = 1 AND a.status = 'active' AND r.next_run_at <= ? ORDER BY r.next_run_at, r.id LIMIT ?",
            vec![format_timestamp(now).into(), limit.clamp(1, 200).into()],
        )).await?;
        let mut outcomes = Vec::new();
        for row in rows {
            let rule_id: String = row.try_get("", "id")?;
            let account_id: String = row.try_get("", "account_id")?;
            let expression: String = row.try_get("", "cron_expr")?;
            let timezone: String = row.try_get("", "timezone")?;
            let selection_mode: String = row.try_get("", "selection_mode")?;
            let old_next: String = row.try_get("", "next_run_at")?;
            let Ok(tz) = Tz::from_str(&timezone) else {
                tracing::warn!(rule_id = %rule_id, timezone = %timezone, "invalid recurring rule timezone; skipping");
                continue;
            };
            let Ok(next) = next_cron_time(&expression, tz, now) else {
                tracing::warn!(rule_id = %rule_id, cron_expr = %expression, "invalid recurring rule cron expression; skipping");
                continue;
            };
            let Some(old_time) = parse_timestamp(&old_next) else {
                tracing::warn!(rule_id = %rule_id, next_run_at = %old_next, "invalid recurring rule next_run_at; skipping");
                continue;
            };
            let txn = self.db.begin().await?;
            let claim = txn.execute(Self::statement(
                "UPDATE recurring_rules SET next_run_at = ?, last_run_at = ?, updated_at = ? WHERE id = ? AND enabled = 1 AND next_run_at = ?",
                vec![format_timestamp(next).into(), format_timestamp(now).into(), format_timestamp(now).into(), rule_id.clone().into(), old_next.into()],
            )).await?;
            if claim.rows_affected() != 1 {
                txn.rollback().await?;
                continue;
            }
            if old_time < now - Duration::minutes(1) {
                txn.commit().await?;
                outcomes.push(GenerateOutcome::MisfireSkipped {
                    rule_id,
                    next_run_at: next,
                });
                continue;
            }
            let stock_limit: i64 = if selection_mode == "random" { 200 } else { 1 };
            let mut stock = txn.query_all(Self::statement(
                "SELECT id, text_body FROM recurring_stock_items WHERE rule_id = ? AND enabled = 1 ORDER BY used_count, created_at, id LIMIT ?",
                vec![rule_id.clone().into(), stock_limit.into()],
            )).await?;
            if stock.is_empty() {
                txn.commit().await?;
                outcomes.push(GenerateOutcome::EmptyStock { rule_id });
                continue;
            }
            let selected = if selection_mode == "random" {
                let mut candidates = std::mem::take(&mut stock);
                if candidates.len() > 1
                    && let Some(last) = txn.query_one(Self::statement(
                        "SELECT id FROM recurring_stock_items WHERE rule_id = ? AND enabled = 1 AND last_used_at IS NOT NULL ORDER BY last_used_at DESC LIMIT 1",
                        vec![rule_id.clone().into()],
                    )).await? {
                    let last_id: String = last.try_get("", "id")?;
                    candidates.retain(|row| row.try_get::<String>("", "id").is_ok_and(|id| id != last_id));
                }
                candidates.shuffle(&mut rand::thread_rng());
                candidates
                    .into_iter()
                    .next()
                    .ok_or(DbErr::RecordNotFound("stock".to_owned()))?
            } else {
                stock.remove(0)
            };
            let stock_id: String = selected.try_get("", "id")?;
            let text: String = selected.try_get("", "text_body")?;
            let media_rows = txn.query_all(Self::statement(
                "SELECT media_asset_id FROM recurring_stock_media WHERE stock_item_id = ? ORDER BY sort_order",
                vec![stock_id.clone().into()],
            )).await?;
            let post_type = if media_rows.len() > 1 {
                "carousel"
            } else {
                "single"
            };
            let post_id = uuid::Uuid::new_v4().to_string();
            let item_id = uuid::Uuid::new_v4().to_string();
            let stamp = format_timestamp(now);
            txn.execute(Self::statement(
                "INSERT INTO posts (id, account_id, post_type, status, scheduled_at, source, recurring_rule_id, created_at, updated_at) VALUES (?, ?, ?, 'scheduled', ?, 'recurring', ?, ?, ?)",
                vec![post_id.clone().into(), account_id.into(), post_type.into(), stamp.clone().into(), rule_id.clone().into(), stamp.clone().into(), stamp.clone().into()],
            )).await?;
            txn.execute(Self::statement(
                "INSERT INTO post_items (id, post_id, sequence_order, text_body, status) VALUES (?, ?, 0, ?, 'pending')",
                vec![item_id.clone().into(), post_id.clone().into(), text.into()],
            )).await?;
            for (order, media_row) in media_rows.into_iter().enumerate() {
                let media_id: String = media_row.try_get("", "media_asset_id")?;
                txn.execute(Self::statement(
                    "INSERT INTO post_item_media (id, post_item_id, media_asset_id, sort_order) VALUES (?, ?, ?, ?)",
                    vec![uuid::Uuid::new_v4().to_string().into(), item_id.clone().into(), media_id.into(), (order as i64).into()],
                )).await?;
            }
            txn.execute(Self::statement(
                "UPDATE recurring_stock_items SET used_count = used_count + 1, last_used_at = ? WHERE id = ?",
                vec![stamp.into(), stock_id.into()],
            )).await?;
            txn.commit().await?;
            outcomes.push(GenerateOutcome::Generated { rule_id, post_id });
        }
        Ok(outcomes)
    }
}

fn parse_timestamp(value: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|value| value.with_timezone(&Utc))
        .or_else(|| {
            chrono::NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S")
                .ok()
                .map(|value| value.and_utc())
        })
}

fn format_timestamp(value: DateTime<Utc>) -> String {
    value.format("%Y-%m-%d %H:%M:%S").to_string()
}

#[cfg(test)]
mod tests {
    use chrono::{Datelike, TimeZone, Timelike};
    use sea_orm::{Database, Statement};
    use sea_orm_migration::MigratorTrait;

    use super::*;
    use crate::migration::Migrator;

    #[test]
    fn five_field_cron_normalizes_sunday_aliases_and_calculates_next_run() {
        let after = Utc.with_ymd_and_hms(2026, 12, 10, 0, 0, 0).unwrap();
        let next =
            next_cron_time("0 9 * * 0,7", chrono_tz::Asia::Tokyo, after).expect("valid cron");
        assert_eq!(next.weekday().num_days_from_sunday(), 0);
        assert!(next > after);
        assert!(next_cron_time("0 9 * * 0-2", chrono_tz::Asia::Tokyo, after).is_ok());
        assert!(next_cron_time("0 9 * * 8", chrono_tz::Asia::Tokyo, after).is_err());
    }

    #[test]
    fn next_run_is_timezone_aware_across_dst_transition() {
        let after = Utc.with_ymd_and_hms(2026, 3, 7, 12, 0, 0).unwrap();
        let next = next_cron_time("30 2 * * *", chrono_tz::America::New_York, after).expect("cron");
        let local = next.with_timezone(&chrono_tz::America::New_York);
        assert_eq!(
            local.date_naive(),
            chrono::NaiveDate::from_ymd_opt(2026, 3, 9).unwrap()
        );
        assert_eq!(local.hour(), 2);
    }

    #[tokio::test]
    async fn recurring_stock_generation_is_atomic_and_misfires_skip_old_runs() {
        let db = Database::connect("sqlite::memory:").await.expect("sqlite");
        db.execute(Statement::from_string(
            DatabaseBackend::Sqlite,
            "PRAGMA foreign_keys = ON".to_owned(),
        ))
        .await
        .expect("foreign keys");
        Migrator::up(&db, None).await.expect("migration");
        let now = Utc.with_ymd_and_hms(2026, 12, 10, 1, 0, 0).unwrap();
        db.execute(Statement::from_sql_and_values(DatabaseBackend::Sqlite,
            "INSERT INTO accounts (id, threads_user_id, username, encrypted_access_token, token_issued_at, token_expires_at, granted_scopes, status, created_at, updated_at) VALUES ('a','u','user','opaque','2026-01-01','2026-02-01','threads_basic','active','2026-01-01','2026-01-01')", vec![])).await.expect("account");
        let service = RecurringService::new(db.clone());
        let rule = service
            .create_rule(
                &RecurringRuleInput {
                    account_id: "a".to_owned(),
                    name: "daily".to_owned(),
                    cron_expr: "* * * * *".to_owned(),
                    timezone: "Asia/Tokyo".to_owned(),
                    selection_mode: "sequential".to_owned(),
                },
                now,
            )
            .await
            .expect("rule");
        service
            .add_stock_item(&rule, "stock text", &[], now)
            .await
            .expect("stock");
        db.execute(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "UPDATE recurring_rules SET next_run_at=? WHERE id=?",
            vec![format_timestamp(now).into(), rule.clone().into()],
        ))
        .await
        .expect("due now");
        let result = service.generate_due(now, 10).await.expect("generate");
        assert!(matches!(
            result.as_slice(),
            [GenerateOutcome::Generated { .. }]
        ));
        let used: i64 = db
            .query_one(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "SELECT used_count FROM recurring_stock_items WHERE rule_id=?",
                vec![rule.clone().into()],
            ))
            .await
            .expect("query")
            .expect("row")
            .try_get("", "used_count")
            .expect("count");
        assert_eq!(used, 1);

        let empty_rule = service
            .create_rule(
                &RecurringRuleInput {
                    account_id: "a".to_owned(),
                    name: "empty".to_owned(),
                    cron_expr: "* * * * *".to_owned(),
                    timezone: "Asia/Tokyo".to_owned(),
                    selection_mode: "random".to_owned(),
                },
                now,
            )
            .await
            .expect("empty rule");
        db.execute(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "UPDATE recurring_rules SET next_run_at=? WHERE id=?",
            vec![
                format_timestamp(now - Duration::minutes(5)).into(),
                empty_rule.clone().into(),
            ],
        ))
        .await
        .expect("misfire");
        let result = service.generate_due(now, 10).await.expect("skip misfire");
        assert!(result.iter().any(|outcome| matches!(outcome, GenerateOutcome::MisfireSkipped { rule_id, .. } if rule_id == &empty_rule)));
        db.execute(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "UPDATE recurring_rules SET next_run_at=? WHERE id=?",
            vec![format_timestamp(now).into(), empty_rule.clone().into()],
        ))
        .await
        .expect("empty rule due now");
        let result = service
            .generate_due(now, 10)
            .await
            .expect("empty stock check");
        assert!(result.iter().any(
            |outcome| matches!(outcome, GenerateOutcome::EmptyStock { rule_id } if rule_id == &empty_rule)
        ));
        let post_count: i64 = db
            .query_one(Statement::from_string(
                DatabaseBackend::Sqlite,
                "SELECT COUNT(*) AS n FROM posts".to_owned(),
            ))
            .await
            .expect("query")
            .expect("row")
            .try_get("", "n")
            .expect("count");
        assert_eq!(post_count, 1);
    }
}
