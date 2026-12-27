use axum::{
    body::to_bytes,
    extract::{Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, header},
    response::{IntoResponse, Response},
};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use sea_orm::{ConnectionTrait, DatabaseBackend, Statement, TransactionTrait, Value};
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};
use url::Url;

use crate::{
    analytics::engagement_rate,
    config::AppConfig,
    crypto::constant_time_eq,
    domain::validation::{ItemInput, PostInput, PostType, validate_post},
    media::MediaRepository,
    post_service::PostService,
    repository::SqliteRepository,
    state::{AppState, McpSession},
};

const SUPPORTED_PROTOCOLS: &[&str] = &["2025-03-26", "2025-06-18", "2025-11-25"];
const SESSION_TTL: ChronoDuration = ChronoDuration::minutes(30);
const MAX_REQUEST_BYTES: usize = 1024 * 1024;

pub async fn endpoint(State(state): State<AppState>, request: Request) -> Response {
    let Some(config) = state.config.as_deref() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let (parts, body) = request.into_parts();
    if !authorized(&parts.headers, &config.mcp_api_key) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if !origin_allowed(&parts.headers, config) {
        return StatusCode::FORBIDDEN.into_response();
    }

    if parts.method == Method::DELETE {
        let Some(session_id) = session_header(&parts.headers) else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        let removed = state
            .mcp_sessions
            .lock()
            .await
            .remove(&session_id)
            .is_some();
        return if removed {
            StatusCode::OK.into_response()
        } else {
            StatusCode::NOT_FOUND.into_response()
        };
    }
    if parts.method != Method::POST {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    }
    if !is_json_content_type(&parts.headers) {
        return StatusCode::UNSUPPORTED_MEDIA_TYPE.into_response();
    }
    let accept = match acceptable_response(&parts.headers) {
        Some(accept) => accept,
        None => return StatusCode::NOT_ACCEPTABLE.into_response(),
    };
    let bytes = match to_bytes(body, MAX_REQUEST_BYTES).await {
        Ok(bytes) => bytes,
        Err(_) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
    };
    let request: JsonValue = match serde_json::from_slice(&bytes) {
        Ok(value) => value,
        Err(_) => return StatusCode::BAD_REQUEST.into_response(),
    };
    if request.get("jsonrpc").and_then(JsonValue::as_str) != Some("2.0") {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let method = request
        .get("method")
        .and_then(JsonValue::as_str)
        .unwrap_or_default();
    let id = request.get("id").cloned();
    let params = request.get("params").cloned().unwrap_or_else(|| json!({}));

    if method == "initialize" {
        if id.as_ref().is_none_or(JsonValue::is_null) || session_header(&parts.headers).is_some() {
            return StatusCode::BAD_REQUEST.into_response();
        }
        let Some(client_version) = params.get("protocolVersion").and_then(JsonValue::as_str) else {
            return rpc_response(
                id,
                RpcResult::Error(RpcError::invalid_params("protocolVersion is required")),
                None,
                accept,
            );
        };
        let protocol_version = if SUPPORTED_PROTOCOLS.contains(&client_version) {
            client_version.to_owned()
        } else {
            SUPPORTED_PROTOCOLS
                .last()
                .expect("supported protocols")
                .to_string()
        };
        let session_id = uuid::Uuid::new_v4().to_string();
        let now = Utc::now();
        let mut sessions = state.mcp_sessions.lock().await;
        sessions.retain(|_, session| session.expires_at > now);
        if sessions.len() >= 128 {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        sessions.insert(
            session_id.clone(),
            McpSession {
                protocol_version: protocol_version.clone(),
                initialized: false,
                expires_at: now + SESSION_TTL,
            },
        );
        drop(sessions);
        let result = json!({
            "protocolVersion": protocol_version,
            "capabilities": {"tools": {"listChanged": false}},
            "serverInfo": {"name": "threads-multi-account-manager", "version": env!("CARGO_PKG_VERSION")}
        });
        return rpc_response(
            id,
            RpcResult::Result(result),
            Some((&session_id, &protocol_version)),
            accept,
        );
    }

    let Some(session_id) = session_header(&parts.headers) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let now = Utc::now();
    let mut sessions = state.mcp_sessions.lock().await;
    sessions.retain(|_, session| session.expires_at > now);
    let Some(session) = sessions.get_mut(&session_id) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if let Some(header_version) = parts
        .headers
        .get("mcp-protocol-version")
        .and_then(|value| value.to_str().ok())
        && header_version != session.protocol_version
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    session.expires_at = now + SESSION_TTL;
    let protocol_version = session.protocol_version.clone();
    if method == "notifications/initialized" {
        session.initialized = true;
        return session_response(StatusCode::ACCEPTED, &session_id, &protocol_version);
    }
    if method.starts_with("notifications/") || id.is_none() {
        return session_response(StatusCode::ACCEPTED, &session_id, &protocol_version);
    }
    if !session.initialized && method != "ping" {
        drop(sessions);
        return rpc_response(
            id,
            RpcResult::Error(RpcError {
                code: -32002,
                message: "Server not initialized".to_owned(),
            }),
            Some((&session_id, &protocol_version)),
            accept,
        );
    }
    drop(sessions);

    let result = match method {
        "ping" => RpcResult::Result(json!({})),
        "tools/list" => RpcResult::Result(json!({"tools": tool_definitions()})),
        "tools/call" => {
            let name = params.get("name").and_then(JsonValue::as_str);
            let arguments = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            match name {
                Some(name) => match execute_tool(&state, config, name, arguments).await {
                    Ok(value) => RpcResult::Result(json!({
                        "content": [{"type": "text", "text": value.to_string()}],
                        "structuredContent": value,
                        "isError": false
                    })),
                    Err(ToolError::Invalid(message)) => {
                        RpcResult::Error(RpcError::invalid_params(&message))
                    }
                    Err(ToolError::Disabled(message)) => RpcResult::Error(RpcError {
                        code: -32000,
                        message,
                    }),
                    Err(ToolError::Failed) => RpcResult::Result(json!({
                        "content": [{"type": "text", "text": "The requested tool could not be completed."}],
                        "isError": true
                    })),
                },
                None => RpcResult::Error(RpcError::invalid_params("tool name is required")),
            }
        }
        _ => RpcResult::Error(RpcError {
            code: -32601,
            message: "Method not found".to_owned(),
        }),
    };
    rpc_response(id, result, Some((&session_id, &protocol_version)), accept)
}

fn authorized(headers: &HeaderMap, expected: &str) -> bool {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .is_some_and(|token| constant_time_eq(token.as_bytes(), expected.as_bytes()))
}

fn origin_allowed(headers: &HeaderMap, config: &AppConfig) -> bool {
    let Some(origin) = headers.get(header::ORIGIN) else {
        return true;
    };
    let Ok(origin) = origin.to_str() else {
        return false;
    };
    let Ok(origin) = Url::parse(origin) else {
        return false;
    };
    let Ok(expected) = Url::parse(&config.public_base_url) else {
        return false;
    };
    origin.scheme() == expected.scheme()
        && origin.host_str() == expected.host_str()
        && origin.port_or_known_default() == expected.port_or_known_default()
}

fn session_header(headers: &HeaderMap) -> Option<String> {
    headers
        .get("mcp-session-id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

fn is_json_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .split(';')
                .next()
                .is_some_and(|value| value.trim().eq_ignore_ascii_case("application/json"))
        })
}

#[derive(Clone, Copy)]
enum ResponseAccept {
    Json,
    EventStream,
}

fn acceptable_response(headers: &HeaderMap) -> Option<ResponseAccept> {
    let value = headers.get(header::ACCEPT)?.to_str().ok()?;
    let mut json_supported = false;
    let mut event_stream_supported = false;
    for item in value.split(',').map(str::trim) {
        let media_type = item.split(';').next().unwrap_or_default().trim();
        json_supported |=
            media_type.eq_ignore_ascii_case("application/json") || media_type == "*/*";
        event_stream_supported |= media_type.eq_ignore_ascii_case("text/event-stream");
    }
    if json_supported {
        Some(ResponseAccept::Json)
    } else if event_stream_supported {
        Some(ResponseAccept::EventStream)
    } else {
        None
    }
}

enum RpcResult {
    Result(JsonValue),
    Error(RpcError),
}

#[derive(serde::Serialize)]
struct RpcError {
    code: i64,
    message: String,
}

impl RpcError {
    fn invalid_params(message: &str) -> Self {
        Self {
            code: -32602,
            message: message.to_owned(),
        }
    }
}

fn rpc_response(
    id: Option<JsonValue>,
    result: RpcResult,
    session: Option<(&str, &str)>,
    accept: ResponseAccept,
) -> Response {
    let id = id.unwrap_or(JsonValue::Null);
    let body = match result {
        RpcResult::Result(value) => json!({"jsonrpc":"2.0","id":id,"result":value}),
        RpcResult::Error(error) => json!({"jsonrpc":"2.0","id":id,"error":error}),
    };
    let (content_type, body) = match accept {
        ResponseAccept::Json => ("application/json", body.to_string()),
        ResponseAccept::EventStream => (
            "text/event-stream",
            format!("event: message\ndata: {}\n\n", body),
        ),
    };
    let mut response = (StatusCode::OK, body).into_response();
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    if let Some((session_id, version)) = session {
        if let Ok(value) = HeaderValue::from_str(session_id) {
            response.headers_mut().insert("mcp-session-id", value);
        }
        if let Ok(value) = HeaderValue::from_str(version) {
            response.headers_mut().insert("mcp-protocol-version", value);
        }
    }
    response
}

fn session_response(status: StatusCode, session_id: &str, version: &str) -> Response {
    let mut response = status.into_response();
    if let Ok(value) = HeaderValue::from_str(session_id) {
        response.headers_mut().insert("mcp-session-id", value);
    }
    if let Ok(value) = HeaderValue::from_str(version) {
        response.headers_mut().insert("mcp-protocol-version", value);
    }
    response
}

#[derive(Debug, thiserror::Error)]
enum ToolError {
    #[error("invalid tool arguments: {0}")]
    Invalid(String),
    #[error("tool is disabled: {0}")]
    Disabled(String),
    #[error("tool operation failed")]
    Failed,
}

async fn execute_tool(
    state: &AppState,
    config: &AppConfig,
    name: &str,
    arguments: JsonValue,
) -> Result<JsonValue, ToolError> {
    match name {
        "list_accounts" => list_accounts(state).await,
        "create_post" => create_post(state, config, arguments).await,
        "list_posts" => list_posts(state, arguments).await,
        "delete_post" => delete_post(state, arguments).await,
        "get_analytics" => get_analytics(state, config, arguments).await,
        "add_recurring_stock" => add_recurring_stock(state, arguments).await,
        "list_recurring_rules" => list_recurring_rules(state, arguments).await,
        _ => Err(ToolError::Invalid("unknown tool".to_owned())),
    }
}

async fn list_accounts(state: &AppState) -> Result<JsonValue, ToolError> {
    let since = (Utc::now() - ChronoDuration::hours(24))
        .format("%Y-%m-%d %H:%M:%S")
        .to_string();
    let rows = state
        .db
        .query_all(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "SELECT a.id,a.username,a.status,a.token_expires_at,COALESCE(SUM(CASE WHEN i.sequence_order=0 THEN 1 ELSE 0 END),0) AS posts_last_24h,COALESCE(SUM(CASE WHEN i.sequence_order>0 THEN 1 ELSE 0 END),0) AS reply_last_24h FROM accounts a LEFT JOIN posts p ON p.account_id=a.id LEFT JOIN post_items i ON i.post_id=p.id AND i.status='published' AND i.published_at>=? GROUP BY a.id ORDER BY a.username,a.id",
            vec![since.into()],
        ))
        .await
        .map_err(|_| ToolError::Failed)?;
    let accounts = rows
        .into_iter()
        .map(|row| {
            Ok(json!({
                "id": row.try_get::<String>("", "id").map_err(|_| ToolError::Failed)?,
                "username": row.try_get::<String>("", "username").map_err(|_| ToolError::Failed)?,
                "status": row.try_get::<String>("", "status").map_err(|_| ToolError::Failed)?,
                "token_expires_at": row.try_get::<String>("", "token_expires_at").map_err(|_| ToolError::Failed)?,
                "posts_last_24h": row.try_get::<i64>("", "posts_last_24h").map_err(|_| ToolError::Failed)?,
                "reply_last_24h": row.try_get::<i64>("", "reply_last_24h").map_err(|_| ToolError::Failed)?,
            }))
        })
        .collect::<Result<Vec<_>, ToolError>>()?;
    Ok(json!(accounts))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreatePostArgs {
    account_id: String,
    items: Vec<CreatePostItem>,
    mode: String,
    scheduled_at: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreatePostItem {
    text: String,
    #[serde(default)]
    media_asset_ids: Vec<String>,
}

async fn create_post(
    state: &AppState,
    config: &AppConfig,
    arguments: JsonValue,
) -> Result<JsonValue, ToolError> {
    let arguments: CreatePostArgs = parse_arguments(arguments)?;
    let now = Utc::now();
    let scheduled_at = match arguments.mode.as_str() {
        "draft" | "immediate" => None,
        "scheduled" => Some(parse_datetime(
            arguments
                .scheduled_at
                .as_deref()
                .ok_or_else(|| ToolError::Invalid("scheduled_at is required".to_owned()))?,
        )?),
        _ => return Err(ToolError::Invalid("mode is invalid".to_owned())),
    };
    if arguments.mode == "immediate" && !config.mcp_allow_immediate_publish {
        return Err(ToolError::Disabled(
            "Immediate publishing is disabled by MCP_ALLOW_IMMEDIATE_PUBLISH.".to_owned(),
        ));
    }
    if arguments.items.is_empty() {
        return Err(ToolError::Invalid("items must not be empty".to_owned()));
    }
    if arguments.items.len() > 100 {
        return Err(ToolError::Invalid(
            "items must contain at most 100 entries".to_owned(),
        ));
    }
    let post_type = if arguments.items.len() > 1 {
        PostType::Thread
    } else if arguments.items[0].media_asset_ids.len() > 1 {
        PostType::Carousel
    } else {
        PostType::Single
    };
    let input = PostInput {
        account_id: arguments.account_id,
        post_type,
        items: arguments
            .items
            .into_iter()
            .map(|item| ItemInput {
                text: item.text,
                media_asset_ids: item.media_asset_ids,
                media_alt_texts: Vec::new(),
            })
            .collect(),
        scheduled_at,
    };
    let api = state.api.clone().ok_or(ToolError::Failed)?;
    let service = PostService::new(
        state.db.clone(),
        api,
        config.encryption_key,
        config.public_base_url.clone(),
    );
    let accounts = SqliteRepository::new(state.db.clone());
    let media = MediaRepository::new(state.db.clone());
    let created = service
        .create_post(&accounts, &media, &input, "mcp", now)
        .await
        .map_err(|error| match error {
            crate::post_service::PostServiceError::Validation(message) => {
                ToolError::Invalid(message)
            }
            crate::post_service::PostServiceError::AccountUnavailable => {
                ToolError::Invalid("account_id is unavailable".to_owned())
            }
            _ => ToolError::Failed,
        })?;
    let status = if arguments.mode == "immediate" {
        state
            .db
            .execute(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "UPDATE posts SET status='scheduled', scheduled_at=?, updated_at=? WHERE id=? AND status='draft'",
                vec![timestamp(now).into(), timestamp(now).into(), created.id.clone().into()],
            ))
            .await
            .map_err(|_| ToolError::Failed)?;
        "scheduled"
    } else {
        created.status.as_str()
    };
    write_audit(
        state,
        "create_post",
        "post",
        &created.id,
        json!({"status":status,"source":"mcp"}),
        now,
    )
    .await?;
    Ok(json!({"post_id":created.id,"status":status}))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListPostsArgs {
    account_id: Option<String>,
    status: Option<String>,
    limit: Option<u64>,
    offset: Option<u64>,
}

async fn list_posts(state: &AppState, arguments: JsonValue) -> Result<JsonValue, ToolError> {
    let arguments: ListPostsArgs = parse_arguments(arguments)?;
    let mut predicates = Vec::new();
    let mut values = Vec::<Value>::new();
    if let Some(account_id) = arguments.account_id {
        predicates.push("account_id=?");
        values.push(account_id.into());
    }
    if let Some(status) = arguments.status {
        if !valid_post_status(&status) {
            return Err(ToolError::Invalid("status is invalid".to_owned()));
        }
        predicates.push("status=?");
        values.push(status.into());
    }
    let where_clause = if predicates.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", predicates.join(" AND "))
    };
    let total_row = state
        .db
        .query_one(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            format!("SELECT COUNT(*) AS total FROM posts{where_clause}"),
            values.clone(),
        ))
        .await
        .map_err(|_| ToolError::Failed)?
        .ok_or(ToolError::Failed)?;
    let total: i64 = total_row
        .try_get("", "total")
        .map_err(|_| ToolError::Failed)?;
    values.push(arguments.limit.unwrap_or(20).clamp(1, 100).into());
    values.push(arguments.offset.unwrap_or(0).into());
    let rows = state
        .db
        .query_all(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            format!("SELECT id,account_id,post_type,status,scheduled_at,published_at,created_at,(SELECT COUNT(*) FROM post_items i WHERE i.post_id=posts.id) AS item_count,(SELECT text_body FROM post_items i WHERE i.post_id=posts.id ORDER BY sequence_order LIMIT 1) AS preview FROM posts{where_clause} ORDER BY created_at DESC,id LIMIT ? OFFSET ?"),
            values,
        ))
        .await
        .map_err(|_| ToolError::Failed)?;
    let posts = rows
        .into_iter()
        .map(|row| {
            Ok(json!({
                "id": row.try_get::<String>("", "id").map_err(|_| ToolError::Failed)?,
                "account_id": row.try_get::<String>("", "account_id").map_err(|_| ToolError::Failed)?,
                "post_type": row.try_get::<String>("", "post_type").map_err(|_| ToolError::Failed)?,
                "status": row.try_get::<String>("", "status").map_err(|_| ToolError::Failed)?,
                "scheduled_at": row.try_get::<Option<String>>("", "scheduled_at").map_err(|_| ToolError::Failed)?,
                "published_at": row.try_get::<Option<String>>("", "published_at").map_err(|_| ToolError::Failed)?,
                "created_at": row.try_get::<String>("", "created_at").map_err(|_| ToolError::Failed)?,
                "item_count": row.try_get::<i64>("", "item_count").map_err(|_| ToolError::Failed)?,
                "preview": row.try_get::<Option<String>>("", "preview").map_err(|_| ToolError::Failed)?,
            }))
        })
        .collect::<Result<Vec<_>, ToolError>>()?;
    Ok(json!({"posts":posts,"total":total}))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeletePostArgs {
    post_id: String,
}

async fn delete_post(state: &AppState, arguments: JsonValue) -> Result<JsonValue, ToolError> {
    let arguments: DeletePostArgs = parse_arguments(arguments)?;
    let now = Utc::now();
    let txn = state.db.begin().await.map_err(|_| ToolError::Failed)?;
    let row = txn
        .query_one(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "SELECT status FROM posts WHERE id=?",
            vec![arguments.post_id.clone().into()],
        ))
        .await
        .map_err(|_| ToolError::Failed)?
        .ok_or_else(|| ToolError::Invalid("post_id was not found".to_owned()))?;
    let status: String = row.try_get("", "status").map_err(|_| ToolError::Failed)?;
    if !matches!(status.as_str(), "draft" | "scheduled") {
        return Err(ToolError::Invalid(
            "only draft or scheduled posts can be deleted".to_owned(),
        ));
    }
    txn.execute(Statement::from_sql_and_values(
        DatabaseBackend::Sqlite,
        "DELETE FROM posts WHERE id=?",
        vec![arguments.post_id.clone().into()],
    ))
    .await
    .map_err(|_| ToolError::Failed)?;
    insert_audit_txn(
        &txn,
        "delete_post",
        "post",
        &arguments.post_id,
        json!({"previous_status":status}),
        now,
    )
    .await?;
    txn.commit().await.map_err(|_| ToolError::Failed)?;
    Ok(json!({"deleted":true}))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AnalyticsArgs {
    account_id: String,
    days: Option<u32>,
}

async fn get_analytics(
    state: &AppState,
    config: &AppConfig,
    arguments: JsonValue,
) -> Result<JsonValue, ToolError> {
    let arguments: AnalyticsArgs = parse_arguments(arguments)?;
    let days = arguments.days.unwrap_or(28).clamp(1, 90);
    let today = Utc::now().with_timezone(&config.app_timezone).date_naive();
    let start = today - ChronoDuration::days(i64::from(days));
    let rows = state
        .db
        .query_all(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "SELECT metric_date,followers_count,views,likes,replies,reposts,quotes,clicks FROM account_daily_metrics WHERE account_id=? AND metric_date>=? ORDER BY metric_date",
            vec![arguments.account_id.clone().into(), start.format("%Y-%m-%d").to_string().into()],
        ))
        .await
        .map_err(|_| ToolError::Failed)?;
    let daily = rows
        .into_iter()
        .map(|row| {
            Ok(json!({
                "date":row.try_get::<String>("", "metric_date").map_err(|_| ToolError::Failed)?,
                "followers_count":row.try_get::<Option<i64>>("", "followers_count").map_err(|_| ToolError::Failed)?,
                "views":row.try_get::<Option<i64>>("", "views").map_err(|_| ToolError::Failed)?,
                "likes":row.try_get::<Option<i64>>("", "likes").map_err(|_| ToolError::Failed)?,
                "replies":row.try_get::<Option<i64>>("", "replies").map_err(|_| ToolError::Failed)?,
                "reposts":row.try_get::<Option<i64>>("", "reposts").map_err(|_| ToolError::Failed)?,
                "quotes":row.try_get::<Option<i64>>("", "quotes").map_err(|_| ToolError::Failed)?,
                "clicks":row.try_get::<Option<i64>>("", "clicks").map_err(|_| ToolError::Failed)?,
            }))
        })
        .collect::<Result<Vec<_>, ToolError>>()?;
    let since = timestamp((Utc::now() - ChronoDuration::days(i64::from(days))).to_owned());
    let rows = state
        .db
        .query_all(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "SELECT i.threads_post_id,MAX(s.views) AS views,MAX(s.likes) AS likes,MAX(s.replies) AS replies,MAX(s.reposts) AS reposts,MAX(s.quotes) AS quotes,MAX(s.shares) AS shares FROM post_items i JOIN posts p ON p.id=i.post_id JOIN post_insights s ON s.post_item_id=i.id WHERE p.account_id=? AND i.status='published' AND i.published_at>=? GROUP BY i.id ORDER BY COALESCE(MAX(s.views),0) DESC LIMIT 10",
            vec![arguments.account_id.into(), since.into()],
        ))
        .await
        .map_err(|_| ToolError::Failed)?;
    let top_posts = rows
        .into_iter()
        .map(|row| {
            let metrics = crate::threads_api::MediaInsights {
                views: row.try_get("", "views").map_err(|_| ToolError::Failed)?,
                likes: row.try_get("", "likes").map_err(|_| ToolError::Failed)?,
                replies: row.try_get("", "replies").map_err(|_| ToolError::Failed)?,
                reposts: row.try_get("", "reposts").map_err(|_| ToolError::Failed)?,
                quotes: row.try_get("", "quotes").map_err(|_| ToolError::Failed)?,
                shares: row.try_get("", "shares").map_err(|_| ToolError::Failed)?,
            };
            Ok(json!({
                "threads_post_id": row.try_get::<String>("", "threads_post_id").map_err(|_| ToolError::Failed)?,
                "views":metrics.views,
                "likes":metrics.likes,
                "replies":metrics.replies,
                "reposts":metrics.reposts,
                "quotes":metrics.quotes,
                "shares":metrics.shares,
                "engagement_rate":engagement_rate(&metrics),
            }))
        })
        .collect::<Result<Vec<_>, ToolError>>()?;
    Ok(json!({"daily":daily,"top_posts":top_posts}))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AddStockArgs {
    rule_id: String,
    items: Vec<CreatePostItem>,
}

async fn add_recurring_stock(
    state: &AppState,
    arguments: JsonValue,
) -> Result<JsonValue, ToolError> {
    let arguments: AddStockArgs = parse_arguments(arguments)?;
    if arguments.items.is_empty() {
        return Err(ToolError::Invalid("items must not be empty".to_owned()));
    }
    if arguments.items.len() > 100 {
        return Err(ToolError::Invalid(
            "items must contain at most 100 entries".to_owned(),
        ));
    }
    let now = Utc::now();
    let txn = state.db.begin().await.map_err(|_| ToolError::Failed)?;
    let rule = txn
        .query_one(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "SELECT r.account_id,a.status FROM recurring_rules r JOIN accounts a ON a.id=r.account_id WHERE r.id=? AND r.enabled=1",
            vec![arguments.rule_id.clone().into()],
        ))
        .await
        .map_err(|_| ToolError::Failed)?
        .ok_or_else(|| ToolError::Invalid("rule_id was not found or is disabled".to_owned()))?;
    let account_id: String = rule
        .try_get("", "account_id")
        .map_err(|_| ToolError::Failed)?;
    let account_active = rule
        .try_get::<String>("", "status")
        .map_err(|_| ToolError::Failed)?
        == "active";
    for item in &arguments.items {
        let post_type = if item.media_asset_ids.len() > 1 {
            PostType::Carousel
        } else {
            PostType::Single
        };
        validate_post(
            &PostInput {
                account_id: account_id.clone(),
                post_type,
                items: vec![ItemInput {
                    text: item.text.clone(),
                    media_asset_ids: item.media_asset_ids.clone(),
                    media_alt_texts: Vec::new(),
                }],
                scheduled_at: None,
            },
            account_active,
            now,
        )
        .map_err(|issues| {
            ToolError::Invalid(
                issues
                    .into_iter()
                    .map(|issue| issue.to_string())
                    .collect::<Vec<_>>()
                    .join("; "),
            )
        })?;
        for id in &item.media_asset_ids {
            let exists = txn
                .query_one(Statement::from_sql_and_values(
                    DatabaseBackend::Sqlite,
                    "SELECT 1 FROM media_assets WHERE id=?",
                    vec![id.clone().into()],
                ))
                .await
                .map_err(|_| ToolError::Failed)?;
            if exists.is_none() {
                return Err(ToolError::Invalid(
                    "media_asset_ids contains an unknown id".to_owned(),
                ));
            }
        }
    }
    let mut added = 0;
    for item in arguments.items {
        let stock_id = uuid::Uuid::new_v4().to_string();
        txn.execute(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "INSERT INTO recurring_stock_items (id,rule_id,text_body,created_at) VALUES (?,?,?,?)",
            vec![
                stock_id.clone().into(),
                arguments.rule_id.clone().into(),
                item.text.into(),
                timestamp(now).into(),
            ],
        ))
        .await
        .map_err(|_| ToolError::Failed)?;
        for (index, media_id) in item.media_asset_ids.into_iter().enumerate() {
            txn.execute(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "INSERT INTO recurring_stock_media (id,stock_item_id,media_asset_id,sort_order) VALUES (?,?,?,?)",
                vec![uuid::Uuid::new_v4().to_string().into(), stock_id.clone().into(), media_id.into(), (index as i64).into()],
            ))
            .await
            .map_err(|_| ToolError::Failed)?;
        }
        added += 1;
    }
    insert_audit_txn(
        &txn,
        "add_recurring_stock",
        "recurring_rule",
        &arguments.rule_id,
        json!({"added":added}),
        now,
    )
    .await?;
    txn.commit().await.map_err(|_| ToolError::Failed)?;
    Ok(json!({"added":added}))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListRulesArgs {
    account_id: Option<String>,
}

async fn list_recurring_rules(
    state: &AppState,
    arguments: JsonValue,
) -> Result<JsonValue, ToolError> {
    let arguments: ListRulesArgs = parse_arguments(arguments)?;
    let (query, values) = if let Some(account_id) = arguments.account_id {
        (
            "SELECT r.id,r.name,r.next_run_at,(SELECT COUNT(*) FROM recurring_stock_items s WHERE s.rule_id=r.id AND s.enabled=1) AS stock_remaining FROM recurring_rules r WHERE r.account_id=? AND r.enabled=1 ORDER BY r.next_run_at,r.id",
            vec![account_id.into()],
        )
    } else {
        (
            "SELECT r.id,r.name,r.next_run_at,(SELECT COUNT(*) FROM recurring_stock_items s WHERE s.rule_id=r.id AND s.enabled=1) AS stock_remaining FROM recurring_rules r WHERE r.enabled=1 ORDER BY r.next_run_at,r.id",
            Vec::new(),
        )
    };
    let rows = state
        .db
        .query_all(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            query,
            values,
        ))
        .await
        .map_err(|_| ToolError::Failed)?;
    let rules = rows
        .into_iter()
        .map(|row| {
            Ok(json!({
                "id":row.try_get::<String>("", "id").map_err(|_| ToolError::Failed)?,
                "name":row.try_get::<String>("", "name").map_err(|_| ToolError::Failed)?,
                "next_run_at":row.try_get::<String>("", "next_run_at").map_err(|_| ToolError::Failed)?,
                "stock_remaining":row.try_get::<i64>("", "stock_remaining").map_err(|_| ToolError::Failed)?,
            }))
        })
        .collect::<Result<Vec<_>, ToolError>>()?;
    Ok(json!(rules))
}

fn tool_definitions() -> Vec<JsonValue> {
    vec![
        tool(
            "list_accounts",
            "List linked Threads accounts and local publishing counts.",
            json!({"type":"object","properties":{},"additionalProperties":false}),
            vec![],
        ),
        tool(
            "create_post",
            "Create a draft, scheduled post, or (when enabled) immediate post.",
            json!({
                "type":"object",
                "properties":{
                    "account_id":{"type":"string"},
                    "items":{
                        "type":"array","minItems":1,
                        "items":{
                            "type":"object",
                            "properties":{
                                "text":{"type":"string"},
                                "media_asset_ids":{"type":"array","items":{"type":"string"}}
                            },
                            "required":["text"],"additionalProperties":false
                        }
                    },
                    "mode":{"type":"string","enum":["draft","scheduled","immediate"]},
                    "scheduled_at":{"type":"string","format":"date-time"}
                },
                "required":["account_id","items","mode"],"additionalProperties":false
            }),
            vec!["account_id", "items", "mode"],
        ),
        tool(
            "list_posts",
            "List posts with optional account and status filters.",
            json!({"type":"object","properties":{"account_id":{"type":"string"},"status":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":100},"offset":{"type":"integer","minimum":0}},"additionalProperties":false}),
            vec![],
        ),
        tool(
            "delete_post",
            "Delete a draft or scheduled post.",
            json!({"type":"object","properties":{"post_id":{"type":"string"}},"required":["post_id"],"additionalProperties":false}),
            vec!["post_id"],
        ),
        tool(
            "get_analytics",
            "Read daily account metrics and top posts.",
            json!({"type":"object","properties":{"account_id":{"type":"string"},"days":{"type":"integer","minimum":1,"maximum":90}},"required":["account_id"],"additionalProperties":false}),
            vec!["account_id"],
        ),
        tool(
            "add_recurring_stock",
            "Add validated stock items to a recurring rule.",
            json!({
                "type":"object",
                "properties":{
                    "rule_id":{"type":"string"},
                    "items":{
                        "type":"array","minItems":1,
                        "items":{
                            "type":"object",
                            "properties":{
                                "text":{"type":"string"},
                                "media_asset_ids":{"type":"array","items":{"type":"string"}}
                            },
                            "required":["text"],"additionalProperties":false
                        }
                    }
                },
                "required":["rule_id","items"],"additionalProperties":false
            }),
            vec!["rule_id", "items"],
        ),
        tool(
            "list_recurring_rules",
            "List active recurring rules and remaining stock count.",
            json!({"type":"object","properties":{"account_id":{"type":"string"}},"additionalProperties":false}),
            vec![],
        ),
    ]
}

fn tool(name: &str, description: &str, input_schema: JsonValue, required: Vec<&str>) -> JsonValue {
    let mut input_schema = input_schema;
    if let Some(object) = input_schema.as_object_mut()
        && !required.is_empty()
    {
        object.insert("required".to_owned(), json!(required));
    }
    json!({"name":name,"description":description,"inputSchema":input_schema})
}

async fn write_audit(
    state: &AppState,
    action: &str,
    target_type: &str,
    target_id: &str,
    detail: JsonValue,
    now: DateTime<Utc>,
) -> Result<(), ToolError> {
    state
        .db
        .execute(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "INSERT INTO audit_logs (id,actor,action,target_type,target_id,detail_json,created_at) VALUES (?,'mcp',?,?,?,?,?)",
            vec![uuid::Uuid::new_v4().to_string().into(), action.to_owned().into(), target_type.to_owned().into(), target_id.to_owned().into(), detail.to_string().into(), timestamp(now).into()],
        ))
        .await
        .map_err(|_| ToolError::Failed)?;
    Ok(())
}

async fn insert_audit_txn(
    txn: &sea_orm::DatabaseTransaction,
    action: &str,
    target_type: &str,
    target_id: &str,
    detail: JsonValue,
    now: DateTime<Utc>,
) -> Result<(), ToolError> {
    txn.execute(Statement::from_sql_and_values(
        DatabaseBackend::Sqlite,
        "INSERT INTO audit_logs (id,actor,action,target_type,target_id,detail_json,created_at) VALUES (?,'mcp',?,?,?,?,?)",
        vec![uuid::Uuid::new_v4().to_string().into(), action.to_owned().into(), target_type.to_owned().into(), target_id.to_owned().into(), detail.to_string().into(), timestamp(now).into()],
    ))
    .await
    .map_err(|_| ToolError::Failed)?;
    Ok(())
}

fn parse_arguments<T: for<'de> Deserialize<'de>>(value: JsonValue) -> Result<T, ToolError> {
    serde_json::from_value(value)
        .map_err(|_| ToolError::Invalid("arguments do not match the tool schema".to_owned()))
}

fn parse_datetime(value: &str) -> Result<DateTime<Utc>, ToolError> {
    DateTime::parse_from_rfc3339(value)
        .map(|value| value.with_timezone(&Utc))
        .map_err(|_| ToolError::Invalid("scheduled_at must be an ISO8601 timestamp".to_owned()))
}

fn timestamp(value: DateTime<Utc>) -> String {
    value.format("%Y-%m-%d %H:%M:%S").to_string()
}

fn valid_post_status(status: &str) -> bool {
    matches!(
        status,
        "draft"
            | "scheduled"
            | "publishing"
            | "published"
            | "partial_failed"
            | "failed"
            | "needs_attention"
    )
}

#[cfg(test)]
mod tests {
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use base64::Engine;
    use sea_orm::{Database, Statement};
    use sea_orm_migration::MigratorTrait;
    use std::collections::HashMap;
    use tower::ServiceExt;

    use super::*;
    use crate::{
        media::LocalMediaStorage, migration::Migrator, threads_api::HttpThreadsApiClient, web,
    };

    fn config() -> AppConfig {
        let values = HashMap::from([
            (
                "DATABASE_URL".to_owned(),
                "sqlite://data.db?mode=rwc".to_owned(),
            ),
            ("MEDIA_DIR".to_owned(), "/tmp/mcp-media".to_owned()),
            (
                "PUBLIC_BASE_URL".to_owned(),
                "https://app.example".to_owned(),
            ),
            (
                "APP_ENCRYPTION_KEY".to_owned(),
                base64::engine::general_purpose::STANDARD.encode([7_u8; 32]),
            ),
            ("ADMIN_USERNAME".to_owned(), "owner".to_owned()),
            (
                "ADMIN_PASSWORD_HASH".to_owned(),
                "$argon2id$v=19$m=19456,t=2,p=1$dGVzdHNhbHRzYWx0$dGVzdGRpZ2VzdGRpZ2VzdA".to_owned(),
            ),
            ("SESSION_SECRET".to_owned(), "s".repeat(32)),
            ("THREADS_APP_ID".to_owned(), "app-id".to_owned()),
            ("THREADS_APP_SECRET".to_owned(), "app-secret".to_owned()),
            ("MCP_API_KEY".to_owned(), "m".repeat(32)),
        ]);
        AppConfig::from_values(values).expect("config")
    }

    async fn test_app_with_db() -> (axum::Router, sea_orm::DatabaseConnection) {
        let config = config();
        let db = Database::connect("sqlite::memory:").await.expect("sqlite");
        Migrator::up(&db, None).await.expect("migration");
        db.execute(Statement::from_string(DatabaseBackend::Sqlite, "INSERT INTO accounts (id,threads_user_id,username,encrypted_access_token,token_issued_at,token_expires_at,granted_scopes,status,created_at,updated_at) VALUES ('account','user','owner','opaque','2026-01-01','2026-02-01','threads_basic','active','2026-01-01','2026-01-01')".to_owned())).await.expect("account");
        let api = HttpThreadsApiClient::new(
            "https://graph.example/v1.0",
            "https://threads.example/oauth/authorize",
            "app-id",
            "app-secret",
            "https://app.example/oauth/callback",
        )
        .expect("api");
        let media = LocalMediaStorage::new(std::path::PathBuf::from("/tmp/mcp-media"), 200, 10, 2);
        (
            web::router(AppState::with_services(db.clone(), config, api, media)),
            db,
        )
    }

    async fn test_app() -> axum::Router {
        test_app_with_db().await.0
    }

    fn request(path: &str, method: Method, body: &str, session: Option<&str>) -> Request<Body> {
        let mut builder = Request::builder()
            .method(method)
            .uri(path)
            .header("authorization", format!("Bearer {}", "m".repeat(32)))
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .header("origin", "https://app.example");
        if let Some(session) = session {
            builder = builder.header("mcp-session-id", session);
        }
        builder.body(Body::from(body.to_owned())).expect("request")
    }

    async fn initialize(app: &axum::Router) -> String {
        let response = app.clone().oneshot(request("/mcp", Method::POST, r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}"#, None)).await.expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        response
            .headers()
            .get("mcp-session-id")
            .expect("session")
            .to_str()
            .expect("header")
            .to_owned()
    }

    #[tokio::test]
    async fn mcp_auth_origin_and_session_protocol_are_enforced() {
        let app = test_app().await;
        let unauthorized = app
            .clone()
            .oneshot(
                Request::post("/mcp")
                    .header("content-type", "application/json")
                    .header("accept", "application/json")
                    .body(Body::from("{}"))
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);

        let session = initialize(&app).await;
        let list = app
            .clone()
            .oneshot(request(
                "/mcp",
                Method::POST,
                r#"{"jsonrpc":"2.0","id":2,"method":"notifications/initialized"}"#,
                Some(&session),
            ))
            .await
            .expect("response");
        assert_eq!(list.status(), StatusCode::ACCEPTED);
        let list = app
            .clone()
            .oneshot(request(
                "/mcp",
                Method::POST,
                r#"{"jsonrpc":"2.0","id":3,"method":"tools/list"}"#,
                Some(&session),
            ))
            .await
            .expect("response");
        assert_eq!(list.status(), StatusCode::OK);
        let bytes = to_bytes(list.into_body(), 8192).await.expect("body");
        let payload: JsonValue = serde_json::from_slice(&bytes).expect("json");
        assert_eq!(
            payload["result"]["tools"].as_array().expect("tools").len(),
            7
        );
    }

    #[tokio::test]
    async fn mcp_origin_must_match_and_disabled_immediate_is_rejected() {
        let app = test_app().await;
        let bad_origin = Request::post("/mcp")
            .header("authorization", format!("Bearer {}", "m".repeat(32)))
            .header("origin", "https://evil.example")
            .header("content-type", "application/json")
            .header("accept", "application/json")
            .body(Body::from("{}"))
            .expect("request");
        let response = app.clone().oneshot(bad_origin).await.expect("response");
        assert_eq!(response.status(), StatusCode::FORBIDDEN);

        let session = initialize(&app).await;
        let _ = app
            .clone()
            .oneshot(request(
                "/mcp",
                Method::POST,
                r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
                Some(&session),
            ))
            .await
            .expect("response");
        let call = app.oneshot(request("/mcp", Method::POST, r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"create_post","arguments":{"account_id":"account","items":[{"text":"hi"}],"mode":"immediate"}}}"#, Some(&session))).await.expect("response");
        let bytes = to_bytes(call.into_body(), 8192).await.expect("body");
        let payload: JsonValue = serde_json::from_slice(&bytes).expect("json");
        assert_eq!(payload["error"]["code"], -32000);
    }

    #[tokio::test]
    async fn mcp_draft_delete_analytics_and_audit_tools_work() {
        let (app, db) = test_app_with_db().await;
        let session = initialize(&app).await;
        let _ = app
            .clone()
            .oneshot(request(
                "/mcp",
                Method::POST,
                r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
                Some(&session),
            ))
            .await
            .expect("initialized");

        let created = app
            .clone()
            .oneshot(request(
                "/mcp",
                Method::POST,
                r#"{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"create_post","arguments":{"account_id":"account","items":[{"text":"draft from MCP"}],"mode":"draft"}}}"#,
                Some(&session),
            ))
            .await
            .expect("create");
        let created: JsonValue =
            serde_json::from_slice(&to_bytes(created.into_body(), 8192).await.expect("body"))
                .expect("JSON response");
        let post_id = created["result"]["structuredContent"]["post_id"]
            .as_str()
            .expect("created post id")
            .to_owned();
        assert_eq!(created["result"]["structuredContent"]["status"], "draft");

        let listed = app
            .clone()
            .oneshot(request(
                "/mcp",
                Method::POST,
                r#"{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"list_posts","arguments":{"account_id":"account","limit":20}}}"#,
                Some(&session),
            ))
            .await
            .expect("list posts");
        let listed: JsonValue =
            serde_json::from_slice(&to_bytes(listed.into_body(), 8192).await.expect("body"))
                .expect("JSON response");
        assert_eq!(listed["result"]["structuredContent"]["total"], 1);

        let analytics = app
            .clone()
            .oneshot(request(
                "/mcp",
                Method::POST,
                r#"{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"get_analytics","arguments":{"account_id":"account","days":28}}}"#,
                Some(&session),
            ))
            .await
            .expect("analytics");
        let analytics: JsonValue =
            serde_json::from_slice(&to_bytes(analytics.into_body(), 8192).await.expect("body"))
                .expect("JSON response");
        assert!(
            analytics["result"]["structuredContent"]["daily"]
                .as_array()
                .expect("daily")
                .is_empty()
        );

        let deleted = app
            .oneshot(request(
                "/mcp",
                Method::POST,
                &format!(r#"{{"jsonrpc":"2.0","id":13,"method":"tools/call","params":{{"name":"delete_post","arguments":{{"post_id":"{post_id}"}}}}}}"#),
                Some(&session),
            ))
            .await
            .expect("delete");
        let deleted: JsonValue =
            serde_json::from_slice(&to_bytes(deleted.into_body(), 8192).await.expect("body"))
                .expect("JSON response");
        assert_eq!(deleted["result"]["structuredContent"]["deleted"], true);
        let row = db
            .query_one(Statement::from_string(
                DatabaseBackend::Sqlite,
                "SELECT COUNT(*) AS count FROM audit_logs WHERE actor='mcp'",
            ))
            .await
            .expect("audit query")
            .expect("audit row");
        assert_eq!(row.try_get::<i64>("", "count").expect("count"), 2);
    }

    #[tokio::test]
    async fn add_recurring_stock_with_media_does_not_deadlock_on_single_connection_pool() {
        let db = crate::state::connect_database("sqlite::memory:", false)
            .await
            .expect("sqlite");
        Migrator::up(&db, None).await.expect("migrations");
        let now = "2026-12-10 00:00:00";
        db.execute(Statement::from_string(
            DatabaseBackend::Sqlite,
            format!("INSERT INTO accounts (id,threads_user_id,username,encrypted_access_token,token_issued_at,token_expires_at,granted_scopes,status,created_at,updated_at) VALUES ('acc-1','tu-1','alice','enc','{now}','2027-02-01 00:00:00','threads_basic','active','{now}','{now}')"),
        ))
        .await
        .expect("account");
        db.execute(Statement::from_string(
            DatabaseBackend::Sqlite,
            format!("INSERT INTO recurring_rules (id,account_id,name,cron_expr,timezone,selection_mode,next_run_at,enabled,misfire_policy,created_at,updated_at) VALUES ('rule-1','acc-1','daily','0 9 * * *','Asia/Tokyo','sequential','{now}',1,'skip','{now}','{now}')"),
        ))
        .await
        .expect("rule");
        db.execute(Statement::from_string(
            DatabaseBackend::Sqlite,
            format!("INSERT INTO media_assets (id,access_token,kind,original_filename,mime_type,byte_size,storage_key,width,height,created_at) VALUES ('media-1','tok-1','image','a.png','image/png',1024,'k1.png',600,600,'{now}')"),
        ))
        .await
        .expect("media");

        let api = HttpThreadsApiClient::new(
            "https://graph.example/v1.0",
            "https://threads.example/oauth/authorize",
            "app-id",
            "app-secret",
            "https://app.example/oauth/callback",
        )
        .expect("api");
        let media = LocalMediaStorage::new(std::path::PathBuf::from("/tmp/mcp-media"), 200, 10, 2);
        let app = web::router(AppState::with_services(db, config(), api, media));
        let init = app
            .clone()
            .oneshot(request(
                "/mcp",
                Method::POST,
                r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25"}}"#,
                None,
            ))
            .await
            .expect("init");
        let session = init
            .headers()
            .get("mcp-session-id")
            .expect("session header")
            .to_str()
            .expect("session")
            .to_owned();
        let _ = app
            .clone()
            .oneshot(request(
                "/mcp",
                Method::POST,
                r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
                Some(&session),
            ))
            .await
            .expect("initialized");

        let response = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            app.oneshot(request(
                "/mcp",
                Method::POST,
                r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"add_recurring_stock","arguments":{"rule_id":"rule-1","items":[{"text":"hello","media_asset_ids":["media-1"]}]}}}"#,
                Some(&session),
            )),
        )
        .await
        .expect("must not deadlock")
        .expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        let body: JsonValue =
            serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.expect("body"))
                .expect("json");
        assert_eq!(body["result"]["structuredContent"]["added"], 1);
    }
}
