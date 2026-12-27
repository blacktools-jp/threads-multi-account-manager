use std::{
    path::{Path, PathBuf},
    process::Stdio,
};

use chrono::{DateTime, Utc};
use sea_orm::ConnectionTrait;
use tokio::process::Command;

#[derive(Debug, thiserror::Error)]
pub enum BackupError {
    #[error("backup configuration is incomplete")]
    Configuration,
    #[error("backup database operation failed")]
    Database(#[from] sea_orm::DbErr),
    #[error("backup filesystem operation failed")]
    Io(#[from] std::io::Error),
    #[error("backup archive command failed")]
    Archive,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupArtifact {
    pub database: PathBuf,
    pub media_archive: PathBuf,
}

pub async fn backup_from_env() -> Result<BackupArtifact, BackupError> {
    let database_url = std::env::var("DATABASE_URL").map_err(|_| BackupError::Configuration)?;
    let media_dir = std::env::var("MEDIA_DIR").map_err(|_| BackupError::Configuration)?;
    backup(
        &database_url,
        Path::new(&media_dir),
        Path::new("/backups"),
        Utc::now(),
    )
    .await
}

pub async fn backup(
    database_url: &str,
    media_dir: &Path,
    backup_dir: &Path,
    now: DateTime<Utc>,
) -> Result<BackupArtifact, BackupError> {
    let database_path = sqlite_path(database_url).ok_or(BackupError::Configuration)?;
    if !database_path.is_file() || !media_dir.is_dir() {
        return Err(BackupError::Configuration);
    }
    tokio::fs::create_dir_all(backup_dir).await?;
    let stamp = now.format("%Y%m%dT%H%M%SZ");
    let database = backup_dir.join(format!("threads-db-{stamp}.sqlite"));
    let media_archive = backup_dir.join(format!("threads-media-{stamp}.tar.gz"));
    if tokio::fs::try_exists(&database).await? || tokio::fs::try_exists(&media_archive).await? {
        return Err(BackupError::Configuration);
    }

    let connection = crate::state::connect_database(database_url, false)
        .await
        .map_err(|_| BackupError::Configuration)?;
    connection
        .execute(sea_orm::Statement::from_sql_and_values(
            sea_orm::DatabaseBackend::Sqlite,
            "VACUUM INTO ?",
            vec![database.to_string_lossy().into_owned().into()],
        ))
        .await?;
    drop(connection);

    let archive = tokio::time::timeout(
        std::time::Duration::from_secs(300),
        Command::new("tar")
            .arg("-czf")
            .arg(&media_archive)
            .arg("--exclude=./.upload-*")
            .arg("-C")
            .arg(media_dir)
            .arg(".")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .status(),
    )
    .await;
    match archive {
        Ok(Ok(status)) if status.success() => {}
        _ => {
            let _ = tokio::fs::remove_file(&database).await;
            let _ = tokio::fs::remove_file(&media_archive).await;
            return Err(BackupError::Archive);
        }
    }
    prune_old_backups(backup_dir, 7).await?;
    Ok(BackupArtifact {
        database,
        media_archive,
    })
}

fn sqlite_path(database_url: &str) -> Option<PathBuf> {
    let path = database_url.strip_prefix("sqlite://")?.split('?').next()?;
    if path.is_empty() || path == "/" {
        return None;
    }
    let escaped = path.replace('+', "%2B");
    let decoded = url::form_urlencoded::parse(format!("path={escaped}").as_bytes())
        .next()?
        .1
        .into_owned();
    Some(PathBuf::from(decoded))
}

async fn prune_old_backups(directory: &Path, keep: usize) -> Result<(), BackupError> {
    let mut entries = tokio::fs::read_dir(directory).await?;
    let mut databases = Vec::new();
    while let Some(entry) = entries.next_entry().await? {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if let Some(stamp) = name
            .strip_prefix("threads-db-")
            .and_then(|name| name.strip_suffix(".sqlite"))
        {
            databases.push((stamp.to_owned(), entry.path()));
        }
    }
    databases.sort_by(|left, right| left.0.cmp(&right.0));
    let remove_count = databases.len().saturating_sub(keep);
    for (stamp, database) in databases.into_iter().take(remove_count) {
        tokio::fs::remove_file(database).await?;
        let media = directory.join(format!("threads-media-{stamp}.tar.gz"));
        if tokio::fs::try_exists(&media).await? {
            tokio::fs::remove_file(media).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use sea_orm::{ConnectionTrait, Database, DatabaseBackend, Statement};
    use sea_orm_migration::MigratorTrait;

    #[tokio::test]
    async fn backup_snapshot_and_media_archive_restore_as_a_consistent_pair() {
        let source = tempfile::tempdir().expect("source");
        let media = source.path().join("media");
        let backups = source.path().join("backups");
        tokio::fs::create_dir_all(&media)
            .await
            .expect("media directory");
        tokio::fs::write(media.join("sample.media"), b"media bytes")
            .await
            .expect("media asset");
        let source_database = source.path().join("source.sqlite");
        let source_url = format!("sqlite://{}?mode=rwc", source_database.display());
        let db = Database::connect(&source_url).await.expect("database");
        crate::migration::Migrator::up(&db, None)
            .await
            .expect("migration");
        db.execute(Statement::from_string(
            DatabaseBackend::Sqlite,
            "INSERT INTO audit_logs (id,actor,action,created_at) VALUES ('sample','web_owner','seed','2026-12-10')".to_owned(),
        ))
        .await
        .expect("source data");
        drop(db);

        let artifact = backup(
            &source_url,
            &media,
            &backups,
            Utc.with_ymd_and_hms(2026, 12, 10, 12, 0, 0).unwrap(),
        )
        .await
        .expect("backup");
        let restored_database =
            Database::connect(format!("sqlite://{}?mode=ro", artifact.database.display()))
                .await
                .expect("restored database opens");
        let row = restored_database
            .query_one(Statement::from_string(
                DatabaseBackend::Sqlite,
                "SELECT COUNT(*) AS count FROM audit_logs WHERE id='sample'".to_owned(),
            ))
            .await
            .expect("query restored database")
            .expect("row");
        assert_eq!(row.try_get::<i64>("", "count").expect("count"), 1);

        let restored_media = source.path().join("restored-media");
        tokio::fs::create_dir_all(&restored_media)
            .await
            .expect("restore directory");
        let status = Command::new("tar")
            .arg("-xzf")
            .arg(&artifact.media_archive)
            .arg("-C")
            .arg(&restored_media)
            .status()
            .await
            .expect("extract archive");
        assert!(status.success());
        assert_eq!(
            tokio::fs::read(restored_media.join("sample.media"))
                .await
                .expect("restored media"),
            b"media bytes"
        );
    }
}
