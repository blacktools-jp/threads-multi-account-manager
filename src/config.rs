use std::{collections::HashMap, path::PathBuf, str::FromStr};

use base64::{Engine, engine::general_purpose::STANDARD};
use chrono_tz::Tz;
use url::Url;

#[derive(Clone)]
pub struct AppConfig {
    pub database_url: String,
    pub media_dir: PathBuf,
    pub public_base_url: String,
    pub encryption_key: [u8; 32],
    pub admin_username: String,
    pub admin_password_hash: String,
    pub session_secret: Vec<u8>,
    pub threads_app_id: String,
    pub threads_app_secret: String,
    pub threads_api_base: String,
    pub threads_oauth_base: String,
    pub mcp_api_key: String,
    pub mcp_allow_immediate_publish: bool,
    pub app_cookie_secure: bool,
    pub app_timezone: Tz,
    pub discord_webhook_url: Option<String>,
    pub slack_webhook_url: Option<String>,
    pub allow_demo_seed: bool,
    pub log_level: String,
    pub media_video_max_mb: u64,
    pub ffprobe_timeout_sec: u64,
    pub ffprobe_max_concurrency: usize,
}

impl AppConfig {
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_values(std::env::vars())
    }

    pub fn from_values<I, K, V>(values: I) -> Result<Self, ConfigError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let env: HashMap<String, String> = values
            .into_iter()
            .map(|(key, value)| (key.into(), value.into()))
            .collect();
        let mut errors = Vec::new();

        let database_url = required(&env, "DATABASE_URL", &mut errors);
        if let Some(value) = &database_url
            && !(value.starts_with("sqlite://") && value.contains("mode=rwc"))
        {
            errors.push("DATABASE_URL must use sqlite://<path>?mode=rwc".to_owned());
        }
        let media_dir = required(&env, "MEDIA_DIR", &mut errors).map(PathBuf::from);
        let public_base_url = required(&env, "PUBLIC_BASE_URL", &mut errors);
        if let Some(value) = &public_base_url {
            match Url::parse(value) {
                Ok(url) if url.scheme() == "https" && !value.ends_with('/') => {}
                _ => errors.push(
                    "PUBLIC_BASE_URL must be an https URL without a trailing slash".to_owned(),
                ),
            }
        }
        let encryption_key = required(&env, "APP_ENCRYPTION_KEY", &mut errors).and_then(|value| {
            match STANDARD.decode(value) {
                Ok(bytes) if bytes.len() == 32 => {
                    let mut key = [0_u8; 32];
                    key.copy_from_slice(&bytes);
                    Some(key)
                }
                _ => {
                    errors.push(
                        "APP_ENCRYPTION_KEY must be valid Base64 encoding exactly 32 bytes"
                            .to_owned(),
                    );
                    None
                }
            }
        });
        let admin_username = required(&env, "ADMIN_USERNAME", &mut errors);
        if let Some(value) = &admin_username
            && !(1..=64).contains(&value.chars().count())
        {
            errors.push("ADMIN_USERNAME must contain 1 to 64 characters".to_owned());
        }
        let admin_password_hash = required(&env, "ADMIN_PASSWORD_HASH", &mut errors);
        if let Some(value) = &admin_password_hash {
            match argon2::password_hash::PasswordHash::new(value) {
                Ok(hash) if hash.algorithm.as_str() == "argon2id" => {}
                _ => errors.push("ADMIN_PASSWORD_HASH must be an Argon2id PHC string".to_owned()),
            }
        }
        let session_secret =
            required(&env, "SESSION_SECRET", &mut errors).map(|value| value.into_bytes());
        if let Some(value) = &session_secret
            && value.len() < 32
        {
            errors.push("SESSION_SECRET must contain at least 32 bytes".to_owned());
        }
        let threads_app_id = required(&env, "THREADS_APP_ID", &mut errors);
        let threads_app_secret = required(&env, "THREADS_APP_SECRET", &mut errors);
        let threads_api_base = optional(&env, "THREADS_API_BASE", "https://graph.threads.net/v1.0");
        if !valid_http_url(&threads_api_base) {
            errors.push("THREADS_API_BASE must be an http(s) URL".to_owned());
        }
        let threads_oauth_base = optional(
            &env,
            "THREADS_OAUTH_BASE",
            "https://threads.net/oauth/authorize",
        );
        if !valid_http_url(&threads_oauth_base) {
            errors.push("THREADS_OAUTH_BASE must be an http(s) URL".to_owned());
        }
        let mcp_api_key = required(&env, "MCP_API_KEY", &mut errors);
        if let Some(value) = &mcp_api_key
            && value.len() < 32
        {
            errors.push("MCP_API_KEY must contain at least 32 characters".to_owned());
        }

        let mcp_allow_immediate_publish =
            parse_bool(&env, "MCP_ALLOW_IMMEDIATE_PUBLISH", false, &mut errors);
        let app_cookie_secure = parse_bool(&env, "APP_COOKIE_SECURE", true, &mut errors);
        let timezone_text = optional(&env, "APP_TIMEZONE", "Asia/Tokyo");
        let app_timezone = Tz::from_str(&timezone_text)
            .map_err(|_| {
                errors.push("APP_TIMEZONE must be a valid IANA timezone".to_owned());
            })
            .ok();
        let discord_webhook_url = env
            .get("DISCORD_WEBHOOK_URL")
            .filter(|value| !value.is_empty())
            .cloned();
        let slack_webhook_url = env
            .get("SLACK_WEBHOOK_URL")
            .filter(|value| !value.is_empty())
            .cloned();
        for (name, value) in [
            ("DISCORD_WEBHOOK_URL", &discord_webhook_url),
            ("SLACK_WEBHOOK_URL", &slack_webhook_url),
        ] {
            if value.as_deref().is_some_and(|url| !valid_http_url(url)) {
                errors.push(format!("{name} must be an http(s) URL"));
            }
        }
        let allow_demo_seed = parse_bool(&env, "ALLOW_DEMO_SEED", false, &mut errors);
        let log_level = optional(&env, "LOG_LEVEL", "info");
        if !matches!(
            log_level.as_str(),
            "trace" | "debug" | "info" | "warn" | "error"
        ) {
            errors.push("LOG_LEVEL must be trace, debug, info, warn, or error".to_owned());
        }
        let media_video_max_mb =
            parse_number(&env, "MEDIA_VIDEO_MAX_MB", 200, 16..=1024, &mut errors);
        let ffprobe_timeout_sec =
            parse_number(&env, "FFPROBE_TIMEOUT_SEC", 10, 5..=30, &mut errors);
        let ffprobe_max_concurrency =
            parse_number(&env, "FFPROBE_MAX_CONCURRENCY", 2, 1..=4, &mut errors) as usize;

        if !errors.is_empty() {
            return Err(ConfigError(errors));
        }
        Ok(Self {
            database_url: database_url.expect("validated required value"),
            media_dir: media_dir.expect("validated required value"),
            public_base_url: public_base_url.expect("validated required value"),
            encryption_key: encryption_key.expect("validated encryption key"),
            admin_username: admin_username.expect("validated required value"),
            admin_password_hash: admin_password_hash.expect("validated required value"),
            session_secret: session_secret.expect("validated required value"),
            threads_app_id: threads_app_id.expect("validated required value"),
            threads_app_secret: threads_app_secret.expect("validated required value"),
            threads_api_base: threads_api_base.trim_end_matches('/').to_owned(),
            threads_oauth_base,
            mcp_api_key: mcp_api_key.expect("validated required value"),
            mcp_allow_immediate_publish,
            app_cookie_secure,
            app_timezone: app_timezone.expect("validated timezone"),
            discord_webhook_url,
            slack_webhook_url,
            allow_demo_seed,
            log_level,
            media_video_max_mb,
            ffprobe_timeout_sec,
            ffprobe_max_concurrency,
        })
    }

    pub fn prepare_media_dir(&self) -> std::io::Result<()> {
        std::fs::create_dir_all(&self.media_dir)?;
        let test_file = self
            .media_dir
            .join(format!(".startup-check-{}", uuid::Uuid::new_v4()));
        std::fs::write(&test_file, b"ok")?;
        std::fs::remove_file(test_file)
    }
}

fn required(env: &HashMap<String, String>, name: &str, errors: &mut Vec<String>) -> Option<String> {
    match env.get(name).filter(|value| !value.trim().is_empty()) {
        Some(value) => Some(value.clone()),
        None => {
            errors.push(format!("{name} is required"));
            None
        }
    }
}

fn optional(env: &HashMap<String, String>, name: &str, default: &str) -> String {
    env.get(name).cloned().unwrap_or_else(|| default.to_owned())
}

fn parse_bool(
    env: &HashMap<String, String>,
    name: &str,
    default: bool,
    errors: &mut Vec<String>,
) -> bool {
    match env.get(name).map(String::as_str) {
        None => default,
        Some("true") => true,
        Some("false") => false,
        Some(_) => {
            errors.push(format!("{name} must be true or false"));
            default
        }
    }
}

fn parse_number(
    env: &HashMap<String, String>,
    name: &str,
    default: u64,
    range: std::ops::RangeInclusive<u64>,
    errors: &mut Vec<String>,
) -> u64 {
    match env.get(name) {
        None => default,
        Some(value) => match value.parse::<u64>() {
            Ok(number) if range.contains(&number) => number,
            _ => {
                errors.push(format!(
                    "{name} must be between {} and {}",
                    range.start(),
                    range.end()
                ));
                default
            }
        },
    }
}

fn valid_http_url(value: &str) -> bool {
    Url::parse(value).is_ok_and(|url| matches!(url.scheme(), "http" | "https"))
}

#[derive(Debug, thiserror::Error)]
#[error("invalid configuration: {}", .0.join("; "))]
pub struct ConfigError(Vec<String>);

impl ConfigError {
    pub fn items(&self) -> &[String] {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_env() -> HashMap<String, String> {
        HashMap::from([
            (
                "DATABASE_URL".to_owned(),
                "sqlite://data.db?mode=rwc".to_owned(),
            ),
            ("MEDIA_DIR".to_owned(), "/tmp/threads-media".to_owned()),
            (
                "PUBLIC_BASE_URL".to_owned(),
                "https://threads.example".to_owned(),
            ),
            ("APP_ENCRYPTION_KEY".to_owned(), STANDARD.encode([7_u8; 32])),
            ("ADMIN_USERNAME".to_owned(), "owner".to_owned()),
            (
                "ADMIN_PASSWORD_HASH".to_owned(),
                "$argon2id$v=19$m=19456,t=2,p=1$dGVzdHNhbHRzYWx0$dGVzdGRpZ2VzdGRpZ2VzdA".to_owned(),
            ),
            ("SESSION_SECRET".to_owned(), "s".repeat(32)),
            ("THREADS_APP_ID".to_owned(), "12345".to_owned()),
            (
                "THREADS_APP_SECRET".to_owned(),
                "not-a-real-secret".to_owned(),
            ),
            ("MCP_API_KEY".to_owned(), "k".repeat(32)),
        ])
    }

    #[test]
    fn reports_each_missing_required_name_without_values() {
        let mut env = valid_env();
        env.remove("THREADS_APP_SECRET");
        env.remove("APP_ENCRYPTION_KEY");
        let error = AppConfig::from_values(env)
            .err()
            .expect("missing values must fail");
        let message = error.to_string();
        assert!(message.contains("THREADS_APP_SECRET"));
        assert!(message.contains("APP_ENCRYPTION_KEY"));
        assert!(!message.contains("not-a-real-secret"));
    }

    #[test]
    fn rejects_out_of_range_video_settings_by_name() {
        let mut env = valid_env();
        env.insert("MEDIA_VIDEO_MAX_MB".to_owned(), "15".to_owned());
        env.insert("FFPROBE_TIMEOUT_SEC".to_owned(), "31".to_owned());
        let error = AppConfig::from_values(env)
            .err()
            .expect("invalid bounds must fail");
        assert!(error.to_string().contains("MEDIA_VIDEO_MAX_MB"));
        assert!(error.to_string().contains("FFPROBE_TIMEOUT_SEC"));
    }

    #[test]
    fn accepts_defaults_and_defaults_safe_immediate_publish_off() {
        let config = AppConfig::from_values(valid_env()).expect("configuration should be valid");
        assert_eq!(config.media_video_max_mb, 200);
        assert_eq!(config.ffprobe_timeout_sec, 10);
        assert_eq!(config.ffprobe_max_concurrency, 2);
        assert!(!config.mcp_allow_immediate_publish);
        assert!(config.app_cookie_secure);
    }
}
