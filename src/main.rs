use std::net::SocketAddr;

use sea_orm::{ConnectionTrait, DatabaseBackend, Statement};
use sea_orm_migration::MigratorTrait;
use threads_multi_account_manager::{
    backup, config, crypto, media::LocalMediaStorage, migration, scheduler::SchedulerService,
    state, threads_api::HttpThreadsApiClient, web,
};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_tracing();
    let command = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "serve".to_owned());
    match command.as_str() {
        "serve" => serve().await,
        "migrate" => migrate().await,
        "seed-demo" => seed_demo().await,
        "backup" => backup().await,
        "healthcheck" => healthcheck().await,
        "hash-password" => hash_password().await,
        _ => anyhow::bail!(
            "usage: threads-multi-account-manager [serve|migrate|seed-demo|backup|healthcheck|hash-password]"
        ),
    }
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .json()
        .with_timer(UtcTimer)
        .with_env_filter(filter)
        .try_init();
}

struct UtcTimer;

impl tracing_subscriber::fmt::time::FormatTime for UtcTimer {
    fn format_time(
        &self,
        writer: &mut tracing_subscriber::fmt::format::Writer<'_>,
    ) -> std::fmt::Result {
        write!(
            writer,
            "{}",
            chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
        )
    }
}

async fn serve() -> anyhow::Result<()> {
    let config = config::AppConfig::from_env()?;
    config.prepare_media_dir()?;
    crypto::self_test(&config.encryption_key)?;
    let db = state::connect_database(&config.database_url, true).await?;
    migration::Migrator::up(&db, None).await?;
    let api = HttpThreadsApiClient::new(
        &config.threads_api_base,
        &config.threads_oauth_base,
        config.threads_app_id.clone(),
        config.threads_app_secret.clone(),
        format!("{}/oauth/callback", config.public_base_url),
    )?;
    let media = LocalMediaStorage::new(
        config.media_dir.clone(),
        config.media_video_max_mb,
        config.ffprobe_timeout_sec,
        config.ffprobe_max_concurrency,
    );
    media.probe_available().await?;
    let app = web::router(state::AppState::with_services(
        db.clone(),
        config.clone(),
        api.clone(),
        media.clone(),
    ));
    let address: SocketAddr = "0.0.0.0:8080".parse()?;
    let listener = TcpListener::bind(address).await?;
    let scheduler = SchedulerService::new(db, api, media, config);
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let scheduler_task = tokio::spawn(async move { scheduler.run(shutdown_rx).await });
    tracing::info!(address = %address, version = env!("CARGO_PKG_VERSION"), "server started");
    let result = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
        #[cfg(unix)]
        {
            let mut terminate =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("register SIGTERM handler");
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {},
                _ = terminate.recv() => {},
            }
        }
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
        let _ = shutdown_tx.send(true);
    })
    .await;
    let _ = scheduler_task.await;
    result?;
    Ok(())
}

async fn migrate() -> anyhow::Result<()> {
    let config = config::AppConfig::from_env()?;
    let db = state::connect_database(&config.database_url, true).await?;
    migration::Migrator::up(&db, None).await?;
    Ok(())
}

async fn seed_demo() -> anyhow::Result<()> {
    let config = config::AppConfig::from_env()?;
    anyhow::ensure!(config.allow_demo_seed, "ALLOW_DEMO_SEED must be true");
    let db = state::connect_database(&config.database_url, true).await?;
    migration::Migrator::up(&db, None).await?;
    let now = chrono::Utc::now().format("%Y-%m-%d %H:%M:%S").to_string();
    let encrypted_demo_token =
        crypto::encrypt_text(&config.encryption_key, "DEMO_ONLY_NO_ACCESS_TOKEN")?;
    db.execute(Statement::from_sql_and_values(
        DatabaseBackend::Sqlite,
        "INSERT OR IGNORE INTO accounts (id,threads_user_id,username,display_name,encrypted_access_token,token_issued_at,token_expires_at,granted_scopes,status,last_error,created_at,updated_at) VALUES ('demo-account','demo-user','demo_account','Demo data only',? ,?,?, '', 'revoked','Synthetic seed account; not connected to Threads',?,?)",
        vec![encrypted_demo_token.into(), now.clone().into(), now.clone().into(), now.clone().into(), now.clone().into()],
    )).await?;
    db.execute(Statement::from_sql_and_values(
        DatabaseBackend::Sqlite,
        "INSERT OR IGNORE INTO posts (id,account_id,post_type,status,source,created_at,updated_at) VALUES ('demo-post-draft','demo-account','single','draft','web',?,?)",
        vec![now.clone().into(), now.clone().into()],
    )).await?;
    db.execute(Statement::from_sql_and_values(
        DatabaseBackend::Sqlite,
        "INSERT OR IGNORE INTO post_items (id,post_id,sequence_order,text_body,status) VALUES ('demo-post-item','demo-post-draft',0,'This is synthetic demo content.','pending')",
        vec![],
    )).await?;
    let local_date = chrono::Utc::now()
        .with_timezone(&config.app_timezone)
        .date_naive()
        .format("%Y-%m-%d")
        .to_string();
    db.execute(Statement::from_sql_and_values(
        DatabaseBackend::Sqlite,
        "INSERT OR IGNORE INTO account_daily_metrics (id,account_id,metric_date,followers_count,views,likes,replies,reposts,quotes,clicks,collected_at) VALUES ('demo-daily','demo-account',?,120,450,38,4,3,1,22,?)",
        vec![local_date.into(), now.into()],
    )).await?;
    tracing::info!("synthetic demo account, draft, and analytics row seeded");
    Ok(())
}

async fn backup() -> anyhow::Result<()> {
    let artifact = backup::backup_from_env().await?;
    tracing::info!(
        database_snapshot = %artifact.database.display(),
        media_archive = %artifact.media_archive.display(),
        "backup completed"
    );
    Ok(())
}

async fn healthcheck() -> anyhow::Result<()> {
    let config = config::AppConfig::from_env()?;
    let db = state::connect_database(&config.database_url, false).await?;
    let row = db
        .query_one(Statement::from_string(
            DatabaseBackend::Sqlite,
            "SELECT 1 AS healthy".to_owned(),
        ))
        .await?;
    anyhow::ensure!(row.is_some(), "database health check failed");
    Ok(())
}

async fn hash_password() -> anyhow::Result<()> {
    let password = tokio::task::spawn_blocking(read_password_without_echo).await??;
    anyhow::ensure!(!password.is_empty(), "password must not be empty");
    let hash = crypto::create_password_hash(&password)?;
    println!("{hash}");
    Ok(())
}

fn read_password_without_echo() -> anyhow::Result<String> {
    #[cfg(unix)]
    use std::io::IsTerminal;
    use std::io::{self, Write};

    let stdin = io::stdin();
    #[cfg(unix)]
    let mut echo_state = None;
    #[cfg(unix)]
    if stdin.is_terminal() {
        use std::os::fd::AsRawFd;
        // SAFETY: termios is initialized by tcgetattr before it is read or changed.
        unsafe {
            let mut original: libc::termios = std::mem::zeroed();
            let fd = stdin.as_raw_fd();
            anyhow::ensure!(
                libc::tcgetattr(fd, &mut original) == 0,
                "could not read terminal settings"
            );
            let mut hidden = original;
            hidden.c_lflag &= !libc::ECHO;
            anyhow::ensure!(
                libc::tcsetattr(fd, libc::TCSANOW, &hidden) == 0,
                "could not hide terminal input"
            );
            echo_state = Some((fd, original));
        }
    }

    print!("Password: ");
    io::stdout().flush()?;
    let mut password = String::new();
    let read_result = stdin.read_line(&mut password);
    #[cfg(unix)]
    if let Some((fd, original)) = echo_state {
        // SAFETY: this restores the exact terminal state saved above.
        unsafe { libc::tcsetattr(fd, libc::TCSANOW, &original) };
        println!();
    }
    read_result?;
    Ok(password.trim_end_matches(['\r', '\n']).to_owned())
}
