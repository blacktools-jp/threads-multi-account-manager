use std::{collections::VecDeque, net::SocketAddr};

use askama::Template;
use axum::{
    Extension, Json, Router,
    body::Body,
    extract::{ConnectInfo, Form, Multipart, Path, Query, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::{Html, IntoResponse, Redirect, Response},
    routing::{get, post},
};
use chrono::{DateTime, Duration, Utc};
use sea_orm::{ConnectionTrait, DatabaseBackend, Statement, TransactionTrait};
use serde::{Deserialize, Serialize};
use tokio_util::io::{ReaderStream, StreamReader};

use crate::{
    account_service::{exchange_and_store, missing_required_scopes, scopes_to_store},
    auth::{
        SESSION_COOKIE_NAME, SESSION_TTL_SECONDS, new_csrf_token, sign_session, verify_csrf,
        verify_password, verify_session,
    },
    config::AppConfig,
    domain::validation::{ItemInput, PostInput, PostType},
    media::{MediaError, MediaRepository},
    post_service::PostRepository,
    recurring::{RecurringRuleInput, RecurringService},
    repository::{AccountRepository, SqliteRepository},
    state::AppState,
    threads_api::ThreadsApiClient,
};

const APP_VERSION: &str = env!("CARGO_PKG_VERSION");

pub fn router(state: AppState) -> Router {
    let protected: Router<AppState> = Router::new()
        .route("/", get(dashboard))
        .route("/logout", post(logout))
        .route("/accounts", get(accounts_page))
        .route("/accounts/new", get(start_oauth))
        .route("/posts", get(posts_page).post(create_post))
        .route("/posts/new", get(new_post_page))
        .route("/posts/{id}", get(post_detail))
        .route("/posts/{id}/retry", post(retry_post))
        .route("/posts/{id}/cancel", post(cancel_post))
        .route("/posts/{id}/resolve", post(resolve_post))
        .route(
            "/media",
            post(upload_media).layer(axum::extract::DefaultBodyLimit::disable()),
        )
        .route("/recurring", get(recurring_page).post(create_recurring))
        .route("/recurring/{id}", get(recurring_detail))
        .route("/analytics", get(analytics_page))
        .route("/analytics/post-insights.json", get(post_insights_json))
        .route("/analytics/accounts/{id}", get(account_analytics))
        .route("/errors", get(errors_page))
        .route_layer(middleware::from_fn_with_state(state.clone(), require_owner));

    Router::new()
        .route("/healthz", get(healthz))
        .route("/login", get(login_page).post(login))
        .route("/oauth/callback", get(oauth_callback))
        .route("/media/{token}", get(serve_media))
        .route(
            "/mcp",
            axum::routing::post(crate::mcp::endpoint)
                .delete(crate::mcp::endpoint)
                .layer(axum::extract::DefaultBodyLimit::max(1024 * 1024)),
        )
        .merge(protected)
        .layer(middleware::from_fn(security_headers))
        .with_state(state)
}

async fn security_headers(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    headers
        .entry("x-content-type-options")
        .or_insert(HeaderValue::from_static("nosniff"));
    headers
        .entry("x-frame-options")
        .or_insert(HeaderValue::from_static("DENY"));
    headers
        .entry("referrer-policy")
        .or_insert(HeaderValue::from_static("strict-origin-when-cross-origin"));
    headers.entry("content-security-policy").or_insert(
        HeaderValue::from_static(
            "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data: https:; frame-ancestors 'none'; base-uri 'self'",
        ),
    );
    response
}

#[derive(Serialize)]
struct HealthResponse {
    status: &'static str,
    version: &'static str,
}

async fn healthz(State(state): State<AppState>) -> Result<Json<HealthResponse>, StatusCode> {
    if !state.database_healthy().await {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    Ok(Json(HealthResponse {
        status: "ok",
        version: APP_VERSION,
    }))
}

#[derive(Template)]
#[template(
    source = "<!doctype html><html lang=\"ja\"><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"><title>{{ title }}</title><style>body{margin:0;background:#f7f8fa;color:#1b1b1b;font-family:system-ui,sans-serif;line-height:1.6}header,footer{background:#fff;border-bottom:1px solid #c9cdd2;padding:1rem max(calc((100vw - 72rem)/2),1rem)}footer{border-top:1px solid #c9cdd2;border-bottom:0;margin-top:3rem}main{max-width:72rem;margin:2rem auto;padding:0 1rem}h1{font-size:2rem}a{color:#0756a4}button{background:#0756a4;color:white;border:0;border-radius:4px;padding:.65rem 1rem;font:inherit;cursor:pointer}button:disabled{opacity:.6;cursor:not-allowed}:focus-visible{outline:3px solid #d97706;outline-offset:2px}input,select,textarea{font:inherit;padding:.5rem;border:1px solid #6b7075;border-radius:4px;max-width:100%}.card{background:white;border:1px solid #c9cdd2;border-radius:6px;padding:1rem;margin:1rem 0}table{border-collapse:collapse;width:100%;background:white}th,td{padding:.6rem;border:1px solid #c9cdd2;text-align:left}nav{display:flex;gap:1rem;flex-wrap:wrap}label{display:block;margin:.75rem 0}</style></head><body><header><strong>Threads Multi Account Manager</strong> <nav aria-label=\"メインナビゲーション\"><a href=\"/\">ダッシュボード</a><a href=\"/accounts\">アカウント</a><a href=\"/posts\">投稿</a><a href=\"/recurring\">定期投稿</a><a href=\"/analytics\">分析</a><a href=\"/errors\">エラー</a></nav></header><main><h1>{{ title }}</h1><section data-testid=\"{{ test_id }}\">{{ body|safe }}</section></main><footer data-testid=\"app-version\">v{{ version }}</footer><script>document.addEventListener('submit',e=>{const f=e.target;if(!(f instanceof HTMLFormElement)||f.dataset.async==='true')return;if(f.dataset.confirm&&!window.confirm(f.dataset.confirm)){e.preventDefault();return;}f.querySelectorAll('button[type=\"submit\"],button:not([type])').forEach(b=>{b.disabled=true;});});</script></body></html>",
    ext = "html"
)]
struct PageTemplate<'a> {
    title: &'a str,
    test_id: &'a str,
    body: &'a str,
    version: &'static str,
}

#[derive(Template)]
#[template(
    source = "<!doctype html><html lang=\"ja\"><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"><title>ログイン</title><style>body{font-family:system-ui,sans-serif;background:#f7f8fa;color:#1b1b1b}main{max-width:32rem;margin:10vh auto;background:white;padding:2rem;border:1px solid #c9cdd2;border-radius:6px}label{display:block;margin:1rem 0}input{font:inherit;padding:.5rem;width:95%}button{padding:.6rem 1rem;background:#0756a4;color:white;border:0}button:disabled{opacity:.6;cursor:not-allowed}:focus-visible{outline:3px solid #d97706;outline-offset:2px}</style></head><body><main data-testid=\"login-page\"><h1>ログイン</h1>{% if error %}<p role=\"alert\">ユーザー名またはパスワードを確認してください。</p>{% endif %}<form method=\"post\" action=\"/login\"><input type=\"hidden\" name=\"csrf\" value=\"{{ csrf }}\"><label>ユーザー名<input name=\"username\" autocomplete=\"username\" required maxlength=\"64\"></label><label>パスワード<input type=\"password\" name=\"password\" autocomplete=\"current-password\" required></label><button type=\"submit\">ログイン</button></form><footer data-testid=\"app-version\">v{{ version }}</footer></main></body></html>",
    ext = "html"
)]
struct LoginTemplate<'a> {
    csrf: &'a str,
    version: &'static str,
    error: bool,
}

#[derive(Debug, Clone)]
struct Owner(String);

async fn require_owner(
    State(state): State<AppState>,
    mut request: Request,
    next: Next,
) -> Response {
    let Some(config) = state.config.as_ref() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let Some(token) = cookie(request.headers(), SESSION_COOKIE_NAME) else {
        return Redirect::to("/login").into_response();
    };
    match verify_session(&token, &config.session_secret, Utc::now().timestamp()) {
        Ok(subject) if subject == config.admin_username => {
            request.extensions_mut().insert(Owner(subject));
            next.run(request).await
        }
        _ => Redirect::to("/login").into_response(),
    }
}

async fn login_page(State(state): State<AppState>) -> Response {
    let Some(config) = state.config else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let csrf = new_csrf_token();
    let template = LoginTemplate {
        csrf: &csrf,
        version: APP_VERSION,
        error: false,
    };
    let mut response = template
        .render()
        .map(Html)
        .unwrap_or_else(|_| Html("ログイン画面を表示できません".to_owned()))
        .into_response();
    set_cookie(&mut response, "threads_csrf", &csrf, false, false, &config);
    response
}

#[derive(Deserialize)]
struct LoginForm {
    username: String,
    password: String,
    csrf: String,
}

async fn login(
    State(state): State<AppState>,
    headers: HeaderMap,
    ConnectInfo(client): ConnectInfo<SocketAddr>,
    Form(form): Form<LoginForm>,
) -> Response {
    let Some(config) = state.config.as_ref() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    if !csrf_matches(&headers, &form.csrf) {
        return StatusCode::FORBIDDEN.into_response();
    }
    // Forwarding headers are client-controlled unless a trusted proxy chain is
    // explicitly configured. Use the socket peer as the rate-limit identity.
    let ip = client.ip().to_string();
    if record_login_attempt(&state, &ip, Utc::now()).await {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    }
    let valid_user =
        crate::crypto::constant_time_eq(form.username.as_bytes(), config.admin_username.as_bytes());
    let valid_pass = verify_password(&form.password, &config.admin_password_hash);
    if !(valid_user && valid_pass) {
        let csrf = new_csrf_token();
        let template = LoginTemplate {
            csrf: &csrf,
            version: APP_VERSION,
            error: true,
        };
        let mut response = (
            StatusCode::UNAUTHORIZED,
            Html(template.render().unwrap_or_default()),
        )
            .into_response();
        set_cookie(&mut response, "threads_csrf", &csrf, false, false, config);
        return response;
    }
    state.login_attempts.lock().await.remove(&ip);
    let expires = Utc::now().timestamp() + SESSION_TTL_SECONDS;
    let Ok(session) = sign_session(&config.admin_username, expires, &config.session_secret) else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let csrf = new_csrf_token();
    let mut response = Redirect::to("/").into_response();
    set_cookie(
        &mut response,
        SESSION_COOKIE_NAME,
        &session,
        true,
        true,
        config,
    );
    set_cookie(&mut response, "threads_csrf", &csrf, false, false, config);
    response
}

async fn record_login_attempt(state: &AppState, ip: &str, now: DateTime<Utc>) -> bool {
    let mut attempts = state.login_attempts.lock().await;
    let cutoff = now - Duration::minutes(10);
    attempts.retain(|_, queue| {
        while queue.front().is_some_and(|at| *at <= cutoff) {
            queue.pop_front();
        }
        !queue.is_empty()
    });
    if !attempts.contains_key(ip) && attempts.len() >= 10_000 {
        return true;
    }
    let queue = attempts.entry(ip.to_owned()).or_insert_with(VecDeque::new);
    if queue.len() >= 5 {
        return true;
    }
    queue.push_back(now);
    false
}

#[derive(Deserialize)]
struct CsrfForm {
    csrf: String,
}

async fn logout(
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<CsrfForm>,
) -> Response {
    let Some(config) = state.config.as_ref() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    if !csrf_matches(&headers, &form.csrf) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let mut response = Redirect::to("/login").into_response();
    clear_cookie(&mut response, SESSION_COOKIE_NAME, true, config);
    clear_cookie(&mut response, "threads_csrf", false, config);
    response
}

async fn dashboard(
    State(state): State<AppState>,
    Extension(owner): Extension<Owner>,
    headers: HeaderMap,
) -> Response {
    let accounts = scalar_count(&state.db, "SELECT COUNT(*) AS n FROM accounts")
        .await
        .unwrap_or_default();
    let scheduled = scalar_count(
        &state.db,
        "SELECT COUNT(*) AS n FROM posts WHERE status='scheduled'",
    )
    .await
    .unwrap_or_default();
    let csrf = escape_html(&cookie(&headers, "threads_csrf").unwrap_or_default());
    page(
        "ダッシュボード",
        "dashboard",
        &format!(
            "<div class=\"card\" data-testid=\"account-summary\">連携アカウント: {accounts}</div><div class=\"card\" data-testid=\"post-summary\">予約投稿: {scheduled}</div><p>ログイン中: {}</p><form method=\"post\" action=\"/logout\"><input type=\"hidden\" name=\"csrf\" value=\"{csrf}\"><button>ログアウト</button></form>",
            escape_html(&owner.0)
        ),
    )
}

async fn accounts_page(State(state): State<AppState>) -> Response {
    let repository = SqliteRepository::new(state.db.clone());
    let accounts = match repository.list(200, 0).await {
        Ok(accounts) => accounts,
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    let rows = accounts
        .into_iter()
        .map(|account| {
            let missing = missing_required_scopes(&account.granted_scopes);
            let permission = if missing.is_empty() {
                "権限OK".to_owned()
            } else {
                format!("権限不足: {}", missing.join(", "))
            };
            format!(
                "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
                escape_html(&account.username),
                escape_html(&account.status),
                escape_html(&account.token_expires_at),
                escape_html(&permission),
                escape_html(&account.id)
            )
        })
        .collect::<String>();
    page(
        "アカウント",
        "accounts-page",
        &format!(
            "<p><a href=\"/accounts/new\">Threadsアカウントを連携</a></p><table><thead><tr><th>ユーザー名</th><th>状態</th><th>有効期限</th><th>権限</th><th>ID</th></tr></thead><tbody>{rows}</tbody></table>"
        ),
    )
}

async fn start_oauth(
    State(state): State<AppState>,
    Extension(owner): Extension<Owner>,
) -> Response {
    let Some(ref api) = state.api else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let state_value = state.create_oauth_state(&owner.0, Utc::now()).await;
    Redirect::to(&api.build_authorize_url(&state_value).await).into_response()
}

#[derive(Deserialize)]
struct OAuthCallbackQuery {
    code: Option<String>,
    state: Option<String>,
    scope: Option<String>,
    error: Option<String>,
}

async fn oauth_callback(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<OAuthCallbackQuery>,
) -> Response {
    let Some(config) = state.config.as_ref() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let Some(api) = state.api.as_ref() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let Some(session) = cookie(&headers, SESSION_COOKIE_NAME) else {
        return Redirect::to("/login").into_response();
    };
    let Ok(subject) = verify_session(&session, &config.session_secret, Utc::now().timestamp())
    else {
        return Redirect::to("/login").into_response();
    };
    let Some(state_value) = query.state.as_deref() else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if !state
        .consume_oauth_state(state_value, &subject, Utc::now())
        .await
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    if query.error.is_some() {
        return page(
            "連携エラー",
            "oauth-error",
            "Threadsの認可が完了しませんでした。管理者としてログインして再試行してください。",
        );
    }
    let Some(code) = query.code.as_deref() else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let scopes = query
        .scope
        .as_deref()
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|scope| !scope.is_empty())
        .map(str::to_owned)
        .collect::<Vec<_>>();
    // Meta's callback omits `scope` in practice; see `scopes_to_store`.
    let scopes = scopes_to_store(&scopes);
    match exchange_and_store(
        api,
        &SqliteRepository::new(state.db.clone()),
        &config.encryption_key,
        code,
        &scopes,
        Utc::now(),
    )
    .await
    {
        Ok(account) => page(
            "アカウント連携完了",
            "oauth-complete",
            &format!(
                "<p>連携したアカウント: <strong>{}</strong></p><a href=\"/accounts\">アカウント一覧へ戻る</a>",
                escape_html(&account.username)
            ),
        ),
        Err(_) => page(
            "連携エラー",
            "oauth-error",
            "アカウントを保存できませんでした。ログと認証情報にトークンは表示されません。",
        ),
    }
}

async fn posts_page(State(state): State<AppState>) -> Response {
    let rows = match state.db.query_all(Statement::from_string(DatabaseBackend::Sqlite,
        "SELECT p.id,p.post_type,p.status,p.scheduled_at,a.username FROM posts p JOIN accounts a ON a.id=p.account_id ORDER BY p.created_at DESC LIMIT 100".to_owned())).await {
        Ok(rows) => rows,
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    let mut html = String::from(
        "<p><a href=\"/posts/new\">投稿を作成</a></p><table><thead><tr><th>アカウント</th><th>種類</th><th>状態</th><th>公開予定</th></tr></thead><tbody>",
    );
    for row in rows {
        let (Ok(id), Ok(post_type), Ok(status), Ok(scheduled), Ok(username)) = (
            row.try_get::<String>("", "id"),
            row.try_get::<String>("", "post_type"),
            row.try_get::<String>("", "status"),
            row.try_get::<Option<String>>("", "scheduled_at"),
            row.try_get::<String>("", "username"),
        ) else {
            continue;
        };
        html.push_str(&format!(
            "<tr><td>{}</td><td><a href=\"/posts/{}\">{}</a></td><td>{}</td><td>{}</td></tr>",
            escape_html(&username),
            escape_html(&id),
            escape_html(&post_type),
            escape_html(&status),
            escape_html(scheduled.as_deref().unwrap_or("下書き"))
        ));
    }
    html.push_str("</tbody></table>");
    page("投稿", "posts-page", &html)
}

async fn new_post_page(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let accounts = SqliteRepository::new(state.db.clone())
        .list(200, 0)
        .await
        .unwrap_or_default();
    let options = accounts
        .into_iter()
        .filter(|account| account.status == "active")
        .map(|account| {
            format!(
                "<option value=\"{}\">{}</option>",
                escape_html(&account.id),
                escape_html(&account.username)
            )
        })
        .collect::<String>();
    let csrf = cookie(&headers, "threads_csrf").unwrap_or_default();
    let body = format!(
        r#"<form method="post" action="/posts" id="post-form"><input type="hidden" name="csrf" value="{}"><label>アカウント<select name="account_id" required>{options}</select></label><label>投稿形式<select name="post_type" id="post-type"><option value="single">単発</option><option value="carousel">カルーセル</option><option value="thread">ツリー</option></select></label><div id="post-items"><fieldset class="post-item"><legend>項目 1</legend><label>本文<textarea class="post-text"></textarea></label><p class="text-warning" aria-live="polite" hidden>450文字を超えています（警告のみ。投稿は拒否されません）。</p><label>メディア素材ID（カンマ区切り）<input class="post-media" placeholder="素材IDを入力"></label><label>alt_text（素材ごとに1行。任意）<textarea class="post-alt-text"></textarea></label></fieldset></div><button type="button" id="add-post-item">ツリー項目を追加</button><input type="hidden" name="items_json" id="items-json"><label>公開予定（RFC3339、空欄で下書き）<input name="scheduled_at" placeholder="2026-12-10T12:00:00Z"></label><button type="submit">保存</button></form><p>本文は素材がある場合は空欄にできます。カルーセルでは1項目に2〜20個の素材IDを指定します。ツリーでは項目を追加してください。</p><form method="post" action="/media" enctype="multipart/form-data" data-testid="media-upload" data-async="true" id="media-upload-form"><input type="hidden" name="csrf" value="{}"><label>画像または動画<input type="file" name="file" accept="image/jpeg,image/png,video/mp4,video/quicktime" required></label><button type="submit">素材をアップロード</button><p id="media-upload-status" role="status" aria-live="polite"></p></form><script>(()=>{{const list=document.getElementById('post-items');const update=()=>{{[...list.querySelectorAll('.post-item')].forEach((item,index)=>{{item.querySelector('legend').textContent='項目 '+(index+1);}});}};list.addEventListener('input',event=>{{if(event.target.matches('.post-text')){{const warning=event.target.closest('.post-item')?.querySelector('.text-warning');if(warning)warning.hidden=[...event.target.value].length<=450;}}}});document.getElementById('add-post-item').addEventListener('click',()=>{{const item=document.createElement('fieldset');item.className='post-item';item.innerHTML='<legend></legend><label>本文<textarea class="post-text"></textarea></label><p class="text-warning" aria-live="polite" hidden>450文字を超えています（警告のみ。投稿は拒否されません）。</p><label>メディア素材ID（カンマ区切り）<input class="post-media"></label><label>alt_text（素材ごとに1行。任意）<textarea class="post-alt-text"></textarea></label>';list.append(item);update();}});document.getElementById('post-form').addEventListener('submit',()=>{{const items=[...list.querySelectorAll('.post-item')].map(item=>{{const ids=item.querySelector('.post-media').value.split(',').map(value=>value.trim()).filter(Boolean);const altValue=item.querySelector('.post-alt-text').value;const altTexts=altValue===''?[]:altValue.split(/\r?\n/).map(value=>value.trim());while(altTexts.length<ids.length)altTexts.push('');return {{text:item.querySelector('.post-text').value,media_asset_ids:ids,media_alt_texts:altTexts.slice(0,ids.length)}};}});document.getElementById('items-json').value=JSON.stringify(items);}});const uploadForm=document.getElementById('media-upload-form');const uploadStatus=document.getElementById('media-upload-status');uploadForm.addEventListener('submit',async event=>{{event.preventDefault();const btn=uploadForm.querySelector('button[type="submit"]');if(btn)btn.disabled=true;uploadStatus.textContent='アップロード中...';try{{const res=await fetch('/media',{{method:'POST',body:new FormData(uploadForm)}});if(!res.ok){{uploadStatus.textContent='アップロードに失敗しました (HTTP '+res.status+')';return;}}const data=await res.json();const lastMedia=list.querySelector('.post-item:last-child .post-media');if(lastMedia&&data.id){{lastMedia.value=lastMedia.value.trim()?lastMedia.value.trim()+','+data.id:data.id;}}uploadStatus.textContent='アップロード完了: '+data.id;uploadForm.reset();}}catch(_){{uploadStatus.textContent='通信エラーが発生しました';}}finally{{if(btn)btn.disabled=false;}}}});update();}})();</script>"#,
        escape_html(&csrf),
        escape_html(&csrf)
    );
    page("投稿を作成", "post-create-page", &body)
}

#[derive(Deserialize)]
struct NewPostForm {
    csrf: String,
    account_id: String,
    post_type: String,
    items_json: String,
    scheduled_at: Option<String>,
}

#[derive(Deserialize)]
struct NewPostItemForm {
    text: String,
    #[serde(default)]
    media_asset_ids: Vec<String>,
    #[serde(default)]
    media_alt_texts: Vec<String>,
}

async fn create_post(
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<NewPostForm>,
) -> Response {
    if !csrf_matches(&headers, &form.csrf) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let account = match SqliteRepository::new(state.db.clone())
        .find_by_id(&form.account_id)
        .await
    {
        Ok(Some(account)) => account,
        _ => return StatusCode::BAD_REQUEST.into_response(),
    };
    let scheduled_at = match form
        .scheduled_at
        .as_deref()
        .filter(|value| !value.trim().is_empty())
    {
        Some(value) => match DateTime::parse_from_rfc3339(value) {
            Ok(value) => Some(value.with_timezone(&Utc)),
            Err(_) => return StatusCode::BAD_REQUEST.into_response(),
        },
        None => None,
    };
    let post_type = match form.post_type.as_str() {
        "single" => PostType::Single,
        "carousel" => PostType::Carousel,
        "thread" => PostType::Thread,
        _ => return StatusCode::BAD_REQUEST.into_response(),
    };
    let items: Vec<NewPostItemForm> = match serde_json::from_str(&form.items_json) {
        Ok(items) => items,
        Err(_) => return StatusCode::BAD_REQUEST.into_response(),
    };
    let input = PostInput {
        account_id: form.account_id,
        post_type,
        items: items
            .into_iter()
            .map(|item| ItemInput {
                text: item.text,
                media_asset_ids: item.media_asset_ids,
                media_alt_texts: item.media_alt_texts,
            })
            .collect(),
        scheduled_at,
    };
    match PostRepository::new(state.db.clone())
        .create(
            &input,
            "web",
            Utc::now(),
            account.status == "active",
            &MediaRepository::new(state.db.clone()),
        )
        .await
    {
        Ok(post) => Redirect::to(&format!("/posts/{}", post.id)).into_response(),
        Err(crate::post_service::PostServiceError::Validation(message)) => page(
            "入力を確認してください",
            "post-validation-error",
            &format!(
                "<p role=\"alert\">{}</p><a href=\"/posts/new\">戻る</a>",
                escape_html(&message)
            ),
        ),
        Err(_) => StatusCode::BAD_REQUEST.into_response(),
    }
}

async fn post_detail(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let row = state.db.query_one(Statement::from_sql_and_values(DatabaseBackend::Sqlite,
        "SELECT p.status,p.post_type,p.scheduled_at,p.last_error_code,a.username FROM posts p JOIN accounts a ON a.id=p.account_id WHERE p.id=?", vec![id.clone().into()])).await;
    let Ok(Some(row)) = row else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let status: String = row.try_get("", "status").unwrap_or_default();
    let post_type: String = row.try_get("", "post_type").unwrap_or_default();
    let username: String = row.try_get("", "username").unwrap_or_default();
    let schedule: Option<String> = row.try_get("", "scheduled_at").unwrap_or(None);
    let error: Option<String> = row.try_get("", "last_error_code").unwrap_or(None);
    let csrf = escape_html(&cookie(&headers, "threads_csrf").unwrap_or_default());
    let has_video = state.db.query_one(Statement::from_sql_and_values(
        DatabaseBackend::Sqlite,
        "SELECT EXISTS(SELECT 1 FROM post_items i JOIN post_item_media pim ON pim.post_item_id=i.id JOIN media_assets m ON m.id=pim.media_asset_id WHERE i.post_id=? AND m.kind='video') AS present",
        vec![id.clone().into()],
    )).await.ok().flatten().and_then(|row| row.try_get::<i64>("", "present").ok()).unwrap_or_default() != 0;
    let item_rows = state.db.query_all(Statement::from_sql_and_values(DatabaseBackend::Sqlite, "SELECT sequence_order,text_body,status,threads_post_id FROM post_items WHERE post_id=? ORDER BY sequence_order", vec![id.clone().into()])).await.unwrap_or_default();
    let mut items = String::new();
    for item in item_rows {
        let order: i64 = item.try_get("", "sequence_order").unwrap_or_default();
        let text: String = item.try_get("", "text_body").unwrap_or_default();
        let item_status: String = item.try_get("", "status").unwrap_or_default();
        let media_id: Option<String> = item.try_get("", "threads_post_id").unwrap_or(None);
        items.push_str(&format!(
            "<li>{}: {} — {} {}</li>",
            order + 1,
            escape_html(&text),
            escape_html(&item_status),
            media_id.as_deref().map(escape_html).unwrap_or_default()
        ));
    }
    let actions = if matches!(status.as_str(), "failed" | "partial_failed") {
        format!(
            "<form method=\"post\" action=\"/posts/{}/retry\"><input type=\"hidden\" name=\"csrf\" value=\"{}\"><button>失敗箇所から再試行</button></form>",
            escape_html(&id),
            csrf
        )
    } else if status == "needs_attention" {
        format!(
            "<form method=\"post\" action=\"/posts/{}/resolve\"><input type=\"hidden\" name=\"csrf\" value=\"{}\"><label>ThreadsメディアID（公開済みにする場合）<input name=\"media_id\"></label><button name=\"action\" value=\"published\">公開済みにする</button><button name=\"action\" value=\"retry\">失敗として再投稿する</button></form>",
            escape_html(&id),
            csrf
        )
    } else {
        String::new()
    };
    let video_guidance = if status == "failed"
        && has_video
        && error.as_deref() == Some("MEDIA_ERROR")
    {
        "<p role=\"alert\">動画の恒久エラーが発生しました。動画を再書き出し（再エクスポート）して再度お試しください。</p>"
    } else {
        ""
    };
    let cancel_form = if matches!(status.as_str(), "draft" | "scheduled") {
        format!(
            "<form method=\"post\" action=\"/posts/{}/cancel\" data-confirm=\"この予約投稿を取り消しますか？\"><input type=\"hidden\" name=\"csrf\" value=\"{}\"><button type=\"submit\">予約を取り消す</button></form>",
            escape_html(&id),
            csrf
        )
    } else {
        String::new()
    };
    page(
        "投稿詳細",
        "post-detail-page",
        &format!(
            "<div class=\"card\"><p>アカウント: {}</p><p>種類: {}</p><p>状態: {}</p><p>予定: {}</p><p>エラー: {}</p>{video_guidance}<ol>{items}</ol>{actions}{cancel_form}</div>",
            escape_html(&username),
            escape_html(&post_type),
            escape_html(&status),
            escape_html(schedule.as_deref().unwrap_or("—")),
            escape_html(error.as_deref().unwrap_or("—")),
        ),
    )
}

async fn retry_post(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Form(form): Form<CsrfForm>,
) -> Response {
    if !csrf_matches(&headers, &form.csrf) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if id.chars().any(|ch| ch.is_control() || ch == '/') {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let now = Utc::now().format("%Y-%m-%d %H:%M:%S").to_string();
    let Ok(txn) = state.db.begin().await else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let result = txn.execute(Statement::from_sql_and_values(DatabaseBackend::Sqlite,
        "UPDATE posts SET status='scheduled', next_retry_at=?, locked_at=NULL, lock_owner=NULL, updated_at=? WHERE id=? AND status IN ('failed','partial_failed')",
        vec![now.clone().into(), now.into(), id.clone().into()])).await;
    if result.is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    if txn.execute(Statement::from_sql_and_values(DatabaseBackend::Sqlite,
        "UPDATE post_items SET status='pending', threads_container_id=NULL, container_created_at=NULL WHERE post_id=? AND status='failed'", vec![id.clone().into()])).await.is_err()
    {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    if txn.commit().await.is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    Redirect::to(&format!("/posts/{id}")).into_response()
}

async fn cancel_post(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Form(form): Form<CsrfForm>,
) -> Response {
    if !csrf_matches(&headers, &form.csrf) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let result = state
        .db
        .execute(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "DELETE FROM posts WHERE id=? AND status IN ('draft','scheduled')",
            vec![id.clone().into()],
        ))
        .await;
    if result.is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    Redirect::to("/posts").into_response()
}

#[derive(Deserialize)]
struct ResolveForm {
    csrf: String,
    action: String,
    media_id: Option<String>,
}

async fn resolve_post(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Form(form): Form<ResolveForm>,
) -> Response {
    if !csrf_matches(&headers, &form.csrf) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if id.chars().any(|ch| ch.is_control() || ch == '/') {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let Ok(txn) = state.db.begin().await else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let next_post_status = if form.action == "published" {
        let Some(media_id) = form.media_id.filter(|value| !value.trim().is_empty()) else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        let updated = txn.execute(Statement::from_sql_and_values(DatabaseBackend::Sqlite,
            "UPDATE post_items SET status='published', threads_post_id=?, published_at=CURRENT_TIMESTAMP WHERE id=(SELECT id FROM post_items WHERE post_id=? AND status='publish_requested' ORDER BY sequence_order DESC LIMIT 1)",
            vec![media_id.into(), id.clone().into()])).await;
        if updated.is_err() {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
        let remaining = match txn
            .query_one(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "SELECT COUNT(*) AS count FROM post_items WHERE post_id=? AND status != 'published'",
                vec![id.clone().into()],
            ))
            .await
        {
            Ok(Some(row)) => row.try_get::<i64>("", "count").unwrap_or(1),
            _ => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        };
        if remaining == 0 {
            "published"
        } else {
            "scheduled"
        }
    } else if form.action == "retry" {
        if txn.execute(Statement::from_sql_and_values(DatabaseBackend::Sqlite,
            "UPDATE post_items SET status='pending', threads_container_id=NULL, container_created_at=NULL WHERE post_id=? AND status IN ('failed','publish_requested')", vec![id.clone().into()])).await.is_err()
        {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
        "scheduled"
    } else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let post_update = if next_post_status == "published" {
        txn.execute(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "UPDATE posts SET status='published', published_at=CURRENT_TIMESTAMP, next_retry_at=NULL, locked_at=NULL, lock_owner=NULL, last_error_code=NULL, updated_at=CURRENT_TIMESTAMP WHERE id=? AND status='needs_attention'",
            vec![id.clone().into()],
        ))
        .await
    } else {
        txn.execute(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "UPDATE posts SET status='scheduled', next_retry_at=CURRENT_TIMESTAMP, locked_at=NULL, lock_owner=NULL, updated_at=CURRENT_TIMESTAMP WHERE id=? AND status='needs_attention'",
            vec![id.clone().into()],
        ))
        .await
    };
    if post_update.is_err() || txn.commit().await.is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    Redirect::to(&format!("/posts/{id}")).into_response()
}

async fn upload_media(
    State(state): State<AppState>,
    headers: HeaderMap,
    mut multipart: Multipart,
) -> Response {
    let Some(config) = state.config.as_ref() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let Some(storage) = state.media.as_ref() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let mut csrf_valid = headers
        .get("x-csrf-token")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|csrf| csrf_matches(&headers, csrf));
    let mut uploaded = None;
    loop {
        let field = match multipart.next_field().await {
            Ok(Some(field)) => field,
            Ok(None) => break,
            Err(_) => return StatusCode::BAD_REQUEST.into_response(),
        };
        if field.name() == Some("csrf") {
            let mut field = field;
            let mut buf = Vec::with_capacity(128);
            loop {
                match field.chunk().await {
                    Ok(Some(chunk)) => {
                        if buf.len() + chunk.len() > 256 {
                            return StatusCode::PAYLOAD_TOO_LARGE.into_response();
                        }
                        buf.extend_from_slice(&chunk);
                    }
                    Ok(None) => break,
                    Err(_) => return StatusCode::BAD_REQUEST.into_response(),
                }
            }
            let Ok(submitted) = String::from_utf8(buf) else {
                return StatusCode::BAD_REQUEST.into_response();
            };
            csrf_valid = csrf_matches(&headers, &submitted);
            if !csrf_valid {
                return StatusCode::FORBIDDEN.into_response();
            }
            continue;
        }
        if field.name() != Some("file") {
            continue;
        }
        if !csrf_valid {
            return StatusCode::FORBIDDEN.into_response();
        }
        let filename = field.file_name().unwrap_or("upload").to_owned();
        let looks_video = filename.to_ascii_lowercase().ends_with(".mp4")
            || filename.to_ascii_lowercase().ends_with(".mov");
        if looks_video {
            let stream = futures::stream::unfold(field, |mut field| async move {
                match field.chunk().await {
                    Ok(Some(bytes)) => Some((Ok::<_, std::io::Error>(bytes), field)),
                    Ok(None) => None,
                    Err(_) => Some((Err(std::io::Error::other("multipart upload failed")), field)),
                }
            });
            let reader = StreamReader::new(stream);
            let max_bytes = config.media_video_max_mb.saturating_mul(1024 * 1024);
            let request_bytes = headers
                .get(header::CONTENT_LENGTH)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok());
            if video_request_exceeds_limit(request_bytes, max_bytes) {
                return StatusCode::PAYLOAD_TOO_LARGE.into_response();
            }
            match storage.store_video(&filename, max_bytes, reader).await {
                Ok(asset) => uploaded = Some(asset),
                Err(MediaError::Busy) => return StatusCode::TOO_MANY_REQUESTS.into_response(),
                Err(MediaError::DiskInsufficient) => {
                    return (StatusCode::INSUFFICIENT_STORAGE, "DISK_INSUFFICIENT").into_response();
                }
                Err(MediaError::TooLarge) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
                Err(_) => return StatusCode::BAD_REQUEST.into_response(),
            }
        } else {
            let mut field = field;
            let mut bytes = Vec::new();
            loop {
                match field.chunk().await {
                    Ok(Some(chunk)) if bytes.len() + chunk.len() <= 8 * 1024 * 1024 => {
                        bytes.extend_from_slice(&chunk)
                    }
                    Ok(Some(_)) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
                    Ok(None) => break,
                    Err(_) => return StatusCode::BAD_REQUEST.into_response(),
                }
            }
            match storage.store_image(&filename, &bytes).await {
                Ok(asset) => uploaded = Some(asset),
                Err(MediaError::Busy) => return StatusCode::TOO_MANY_REQUESTS.into_response(),
                Err(MediaError::DiskInsufficient) => {
                    return (StatusCode::INSUFFICIENT_STORAGE, "DISK_INSUFFICIENT").into_response();
                }
                Err(MediaError::TooLarge) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
                Err(_) => return StatusCode::UNSUPPORTED_MEDIA_TYPE.into_response(),
            }
        }
        break;
    }
    let Some(asset) = uploaded else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let repository = MediaRepository::new(state.db.clone());
    if repository.create(&asset).await.is_err() {
        let _ = storage.delete(&asset.storage_key).await;
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    Json(serde_json::json!({"id":asset.id,"kind":asset.kind,"mime_type":asset.mime_type,"byte_size":asset.byte_size,"width":asset.width,"height":asset.height,"duration_sec":asset.duration_sec})).into_response()
}

async fn serve_media(State(state): State<AppState>, Path(token): Path<String>) -> Response {
    let repository = MediaRepository::new(state.db.clone());
    let asset = match repository.find_by_access_token(&token).await {
        Ok(Some(asset)) => asset,
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    let Some(storage) = state.media else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let Ok(path) = storage.path_for_key(&asset.storage_key) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let file = match tokio::fs::File::open(path).await {
        Ok(file) => file,
        Err(_) => return StatusCode::NOT_FOUND.into_response(),
    };
    let mut response = Body::from_stream(ReaderStream::new(file)).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_str(&asset.mime_type)
            .unwrap_or(HeaderValue::from_static("application/octet-stream")),
    );
    response.headers_mut().insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    response.headers_mut().insert(
        "content-security-policy",
        HeaderValue::from_static("default-src 'none'; sandbox"),
    );
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=86400"),
    );
    response
}

async fn recurring_page(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let rows = state.db.query_all(Statement::from_string(DatabaseBackend::Sqlite,
        "SELECT r.id,r.name,r.cron_expr,r.next_run_at,r.enabled,a.username,(SELECT COUNT(*) FROM recurring_stock_items s WHERE s.rule_id=r.id AND s.enabled=1) AS stock_count FROM recurring_rules r JOIN accounts a ON a.id=r.account_id ORDER BY r.next_run_at".to_owned())).await.unwrap_or_default();
    let mut body = String::from(
        "<p><a href=\"#create-rule\">定期ルールを追加</a></p><table><thead><tr><th>アカウント</th><th>ルール</th><th>cron</th><th>次回</th><th>ストック</th></tr></thead><tbody>",
    );
    for row in rows {
        let account: String = row.try_get("", "username").unwrap_or_default();
        let id: String = row.try_get("", "id").unwrap_or_default();
        let name: String = row.try_get("", "name").unwrap_or_default();
        let cron: String = row.try_get("", "cron_expr").unwrap_or_default();
        let next: String = row.try_get("", "next_run_at").unwrap_or_default();
        let stock: i64 = row.try_get("", "stock_count").unwrap_or_default();
        body.push_str(&format!("<tr><td>{}</td><td><a href=\"/recurring/{}\">{}</a></td><td>{}</td><td>{}</td><td>{}</td></tr>", escape_html(&account), escape_html(&id), escape_html(&name), escape_html(&cron), escape_html(&next), stock));
    }
    body.push_str("</tbody></table>");
    let csrf = escape_html(&cookie(&headers, "threads_csrf").unwrap_or_default());
    body.push_str(&format!("<div class=\"card\" id=\"create-rule\"><h2>ルールを追加</h2><form method=\"post\"><input type=\"hidden\" name=\"csrf\" value=\"{csrf}\"><label>アカウントID<input name=\"account_id\" required></label><label>名前<input name=\"name\" required></label><label>5フィールド cron<input name=\"cron_expr\" placeholder=\"0 9 * * 1-5\" required></label><label>Timezone<input name=\"timezone\" value=\"Asia/Tokyo\" required></label><label>選択方式<select name=\"selection_mode\"><option>sequential</option><option>random</option></select></label><label>初期ストック本文<input name=\"stock_text\"></label><button>作成</button></form></div>"));
    page("定期投稿", "recurring-page", &body)
}

#[derive(Deserialize)]
struct RecurringForm {
    csrf: String,
    account_id: String,
    name: String,
    cron_expr: String,
    timezone: String,
    selection_mode: String,
    stock_text: Option<String>,
}

async fn create_recurring(
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<RecurringForm>,
) -> Response {
    if !csrf_matches(&headers, &form.csrf) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let service = RecurringService::new(state.db.clone());
    let rule = match service
        .create_rule(
            &RecurringRuleInput {
                account_id: form.account_id,
                name: form.name,
                cron_expr: form.cron_expr,
                timezone: form.timezone,
                selection_mode: form.selection_mode,
            },
            Utc::now(),
        )
        .await
    {
        Ok(rule) => rule,
        Err(error) => {
            return page(
                "ルールを確認してください",
                "recurring-error",
                &format!("<p>{}</p>", escape_html(&error.to_string())),
            );
        }
    };
    if let Some(text) = form.stock_text.filter(|text| !text.trim().is_empty())
        && service
            .add_stock_item(&rule, &text, &[], Utc::now())
            .await
            .is_err()
    {
        let _ = state
            .db
            .execute(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "DELETE FROM recurring_rules WHERE id=?",
                vec![rule.into()],
            ))
            .await;
        return page(
            "ストックを確認してください",
            "recurring-error",
            "本文または素材の内容が投稿条件を満たしていません。",
        );
    }
    Redirect::to("/recurring").into_response()
}

async fn recurring_detail(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let row = state
        .db
        .query_one(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "SELECT id,name,cron_expr,timezone,next_run_at,enabled FROM recurring_rules WHERE id=?",
            vec![id.clone().into()],
        ))
        .await;
    let Ok(Some(row)) = row else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let name: String = row.try_get("", "name").unwrap_or_default();
    let cron: String = row.try_get("", "cron_expr").unwrap_or_default();
    let timezone: String = row.try_get("", "timezone").unwrap_or_default();
    let next: String = row.try_get("", "next_run_at").unwrap_or_default();
    page(
        "定期ルール詳細",
        "recurring-detail-page",
        &format!(
            "<p>{}</p><p>{}</p><p>{}</p><p>次回: {}</p>",
            escape_html(&name),
            escape_html(&cron),
            escape_html(&timezone),
            escape_html(&next)
        ),
    )
}

async fn analytics_page(State(state): State<AppState>) -> Response {
    let rows = state.db.query_all(Statement::from_string(DatabaseBackend::Sqlite,
        "SELECT a.id,a.username,d.metric_date,d.followers_count,d.views,d.likes,d.replies,d.reposts,d.quotes,d.clicks FROM account_daily_metrics d JOIN accounts a ON a.id=d.account_id ORDER BY d.metric_date DESC LIMIT 100".to_owned())).await.unwrap_or_default();
    let mut body = String::from(
        "<table data-chart-ready=\"true\"><thead><tr><th>アカウント</th><th>日付</th><th>フォロワー</th><th>表示</th><th>いいね</th><th>返信</th><th>リポスト</th><th>引用</th><th>クリック</th></tr></thead><tbody>",
    );
    for row in rows {
        let username: String = row.try_get("", "username").unwrap_or_default();
        let account: String = row.try_get("", "id").unwrap_or_default();
        let date: String = row.try_get("", "metric_date").unwrap_or_default();
        let values = [
            "followers_count",
            "views",
            "likes",
            "replies",
            "reposts",
            "quotes",
            "clicks",
        ]
        .map(|key| {
            row.try_get::<Option<i64>>("", key)
                .ok()
                .flatten()
                .map(|value| value.to_string())
                .unwrap_or_else(|| "—".to_owned())
        });
        body.push_str(&format!("<tr><td><a href=\"/analytics/accounts/{}\">{}</a></td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>", escape_html(&account), escape_html(&username), escape_html(&date), values[0],values[1],values[2],values[3],values[4],values[5],values[6]));
    }
    body.push_str("</tbody></table>");
    page("分析", "analytics-page", &body)
}

async fn account_analytics(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let daily_rows = match state.db.query_all(Statement::from_sql_and_values(
        DatabaseBackend::Sqlite,
        "SELECT metric_date,followers_count,views,likes,replies,reposts,quotes,clicks FROM account_daily_metrics WHERE account_id=? ORDER BY metric_date DESC LIMIT 30",
        vec![id.clone().into()],
    )).await {
        Ok(rows) => rows,
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    let mut views = daily_rows
        .iter()
        .filter_map(|row| row.try_get::<Option<i64>>("", "views").ok().flatten())
        .collect::<Vec<_>>();
    views.reverse();
    let chart = if views.is_empty() {
        "<p data-chart-ready=\"true\" data-testid=\"analytics-chart\">表示できる日次データはありません。</p>".to_owned()
    } else {
        let max = views.iter().copied().max().unwrap_or(1).max(1) as f64;
        let last = views.len().saturating_sub(1).max(1) as f64;
        let points = views
            .iter()
            .enumerate()
            .map(|(index, value)| {
                let x = 10.0 + 580.0 * index as f64 / last;
                let y = 170.0 - 150.0 * (*value as f64 / max);
                format!("{x:.1},{y:.1}")
            })
            .collect::<Vec<_>>()
            .join(" ");
        format!(
            "<svg viewBox=\"0 0 600 190\" role=\"img\" aria-label=\"日次表示数\" data-chart-ready=\"true\" data-testid=\"analytics-chart\"><polyline points=\"{points}\" fill=\"none\" stroke=\"#0756a4\" stroke-width=\"3\"/><text x=\"10\" y=\"188\">日次 views</text></svg>"
        )
    };
    let mut daily = String::from(
        "<table><thead><tr><th>日付</th><th>フォロワー</th><th>表示</th><th>いいね</th><th>返信</th><th>リポスト</th><th>引用</th><th>クリック</th></tr></thead><tbody>",
    );
    for row in &daily_rows {
        let date: String = row.try_get("", "metric_date").unwrap_or_default();
        let values = [
            "followers_count",
            "views",
            "likes",
            "replies",
            "reposts",
            "quotes",
            "clicks",
        ]
        .map(|key| {
            row.try_get::<Option<i64>>("", key)
                .ok()
                .flatten()
                .map(|value| value.to_string())
                .unwrap_or_else(|| "—".to_owned())
        });
        daily.push_str(&format!("<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>", escape_html(&date), values[0], values[1], values[2], values[3], values[4], values[5], values[6]));
    }
    daily.push_str("</tbody></table>");

    let top_rows = match state.db.query_all(Statement::from_sql_and_values(
        DatabaseBackend::Sqlite,
        "SELECT i.text_body,i.published_at,s.views,s.likes,s.replies,s.reposts,s.quotes FROM post_insights s JOIN post_items i ON i.id=s.post_item_id JOIN posts p ON p.id=i.post_id WHERE p.account_id=? AND s.id=(SELECT latest.id FROM post_insights latest WHERE latest.post_item_id=s.post_item_id ORDER BY latest.collected_at DESC,latest.id DESC LIMIT 1) ORDER BY s.views DESC LIMIT 10",
        vec![id.into()],
    )).await {
        Ok(rows) => rows,
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    let mut top_posts = String::from(
        "<table><thead><tr><th>公開日時</th><th>本文</th><th>表示</th><th>いいね</th><th>返信</th><th>リポスト</th><th>引用</th></tr></thead><tbody>",
    );
    for row in top_rows {
        let text: String = row.try_get("", "text_body").unwrap_or_default();
        let published: Option<String> = row.try_get("", "published_at").unwrap_or(None);
        let values = ["views", "likes", "replies", "reposts", "quotes"].map(|key| {
            row.try_get::<Option<i64>>("", key)
                .ok()
                .flatten()
                .map(|value| value.to_string())
                .unwrap_or_else(|| "—".to_owned())
        });
        top_posts.push_str(&format!("<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>", escape_html(published.as_deref().unwrap_or("—")), escape_html(&text), values[0], values[1], values[2], values[3], values[4]));
    }
    top_posts.push_str("</tbody></table>");
    page(
        "アカウント分析",
        "account-analytics-page",
        &format!("<h2>日次推移</h2>{chart}{daily}<h2>投稿別ランキング（表示数順）</h2>{top_posts}"),
    )
}

#[derive(Deserialize)]
struct PostInsightsQuery {
    account_id: Option<String>,
}

#[derive(Serialize)]
struct PostInsightsResponse {
    generated_at: String,
    count: usize,
    posts: Vec<PostInsightRow>,
}

/// One row per post item with its latest stored Insights measurement.
/// Timestamps are the stored UTC strings (`YYYY-MM-DD HH:MM:SS`). Metric
/// fields and `insights_collected_at` are null when the item has never been
/// measured, so "not measured yet" stays distinct from a measured 0.
#[derive(Serialize)]
struct PostInsightRow {
    post_id: String,
    post_item_id: String,
    sequence_order: i64,
    threads_post_id: Option<String>,
    account_id: String,
    username: String,
    post_type: String,
    status: String,
    item_status: String,
    scheduled_at: Option<String>,
    published_at: Option<String>,
    text: String,
    views: Option<i64>,
    likes: Option<i64>,
    replies: Option<i64>,
    reposts: Option<i64>,
    quotes: Option<i64>,
    shares: Option<i64>,
    insights_collected_at: Option<String>,
}

/// Read-only export of every post item and its latest Insights, for PDCA
/// analysis. The HTML ranking and MCP `get_analytics` only show the top 10
/// by views, which would leave the rest of a posting cycle unmeasured
/// forever; this route has no limit. It sits behind the same owner session
/// as the rest of the admin UI and never writes.
async fn post_insights_json(
    State(state): State<AppState>,
    Query(query): Query<PostInsightsQuery>,
) -> Result<Json<PostInsightsResponse>, StatusCode> {
    let rows = state
        .db
        .query_all(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "SELECT p.id AS post_id,i.id AS post_item_id,i.sequence_order,i.threads_post_id,p.account_id,a.username,p.post_type,p.status,i.status AS item_status,p.scheduled_at,i.published_at,i.text_body,s.views,s.likes,s.replies,s.reposts,s.quotes,s.shares,s.collected_at AS insights_collected_at FROM post_items i JOIN posts p ON p.id=i.post_id JOIN accounts a ON a.id=p.account_id LEFT JOIN post_insights s ON s.id=(SELECT latest.id FROM post_insights latest WHERE latest.post_item_id=i.id ORDER BY latest.collected_at DESC,latest.id DESC LIMIT 1) WHERE (? IS NULL OR p.account_id=?) ORDER BY a.username,p.created_at,p.id,i.sequence_order",
            vec![query.account_id.clone().into(), query.account_id.into()],
        ))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let mut posts = Vec::with_capacity(rows.len());
    for row in rows {
        let field = |key: &str| {
            row.try_get::<String>("", key)
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
        };
        let optional = |key: &str| {
            row.try_get::<Option<String>>("", key)
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
        };
        let metric = |key: &str| {
            row.try_get::<Option<i64>>("", key)
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
        };
        posts.push(PostInsightRow {
            post_id: field("post_id")?,
            post_item_id: field("post_item_id")?,
            sequence_order: row
                .try_get::<i64>("", "sequence_order")
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
            threads_post_id: optional("threads_post_id")?,
            account_id: field("account_id")?,
            username: field("username")?,
            post_type: field("post_type")?,
            status: field("status")?,
            item_status: field("item_status")?,
            scheduled_at: optional("scheduled_at")?,
            published_at: optional("published_at")?,
            text: field("text_body")?,
            views: metric("views")?,
            likes: metric("likes")?,
            replies: metric("replies")?,
            reposts: metric("reposts")?,
            quotes: metric("quotes")?,
            shares: metric("shares")?,
            insights_collected_at: optional("insights_collected_at")?,
        });
    }
    Ok(Json(PostInsightsResponse {
        generated_at: Utc::now().format("%Y-%m-%d %H:%M:%S").to_string(),
        count: posts.len(),
        posts,
    }))
}

async fn errors_page(State(state): State<AppState>) -> Response {
    let rows = state.db.query_all(Statement::from_string(DatabaseBackend::Sqlite,
        "SELECT id,actor,action,target_type,target_id,detail_json,created_at FROM audit_logs ORDER BY created_at DESC LIMIT 100".to_owned())).await.unwrap_or_default();
    let mut body = String::from(
        "<table><thead><tr><th>日時</th><th>Actor</th><th>操作</th><th>対象</th><th>詳細</th></tr></thead><tbody>",
    );
    for row in rows {
        let created: String = row.try_get("", "created_at").unwrap_or_default();
        let actor: String = row.try_get("", "actor").unwrap_or_default();
        let action: String = row.try_get("", "action").unwrap_or_default();
        let target: Option<String> = row.try_get("", "target_id").unwrap_or(None);
        let detail: Option<String> = row.try_get("", "detail_json").unwrap_or(None);
        body.push_str(&format!(
            "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
            escape_html(&created),
            escape_html(&actor),
            escape_html(&action),
            escape_html(target.as_deref().unwrap_or("—")),
            escape_html(detail.as_deref().unwrap_or("—"))
        ));
    }
    body.push_str("</tbody></table>");
    let failed_rows = state.db.query_all(Statement::from_string(DatabaseBackend::Sqlite,
        "SELECT p.id,p.post_type,p.status,p.last_error_code,p.updated_at,a.username FROM posts p JOIN accounts a ON a.id=p.account_id WHERE p.status IN ('failed','partial_failed','needs_attention') ORDER BY p.updated_at DESC LIMIT 100".to_owned())).await.unwrap_or_default();
    body.push_str("<h2>失敗・要確認の投稿</h2><table><thead><tr><th>日時</th><th>アカウント</th><th>種類</th><th>状態</th><th>エラー</th></tr></thead><tbody>");
    for row in failed_rows {
        let id: String = row.try_get("", "id").unwrap_or_default();
        let post_type: String = row.try_get("", "post_type").unwrap_or_default();
        let status: String = row.try_get("", "status").unwrap_or_default();
        let error: Option<String> = row.try_get("", "last_error_code").unwrap_or(None);
        let updated: String = row.try_get("", "updated_at").unwrap_or_default();
        let username: String = row.try_get("", "username").unwrap_or_default();
        body.push_str(&format!("<tr><td>{}</td><td>{}</td><td><a href=\"/posts/{}\">{}</a></td><td>{}</td><td>{}</td></tr>", escape_html(&updated), escape_html(&username), escape_html(&id), escape_html(&post_type), escape_html(&status), escape_html(error.as_deref().unwrap_or("—"))));
    }
    body.push_str("</tbody></table>");
    page("エラー監視", "errors-page", &body)
}

fn page(title: &str, test_id: &str, body: &str) -> Response {
    let template = PageTemplate {
        title,
        test_id,
        body,
        version: APP_VERSION,
    };
    match template.render() {
        Ok(html) => Html(html).into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

fn csrf_matches(headers: &HeaderMap, submitted: &str) -> bool {
    cookie(headers, "threads_csrf").is_some_and(|expected| verify_csrf(&expected, submitted))
}

const MULTIPART_OVERHEAD_ALLOWANCE: u64 = 64 * 1024;

fn video_request_exceeds_limit(request_bytes: Option<u64>, max_file_bytes: u64) -> bool {
    request_bytes
        .is_some_and(|bytes| bytes > max_file_bytes.saturating_add(MULTIPART_OVERHEAD_ALLOWANCE))
}

fn cookie(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(header::COOKIE)?
        .to_str()
        .ok()?
        .split(';')
        .filter_map(|part| part.trim().split_once('='))
        .find_map(|(key, value)| (key == name).then(|| value.to_owned()))
}

fn set_cookie(
    response: &mut Response,
    name: &str,
    value: &str,
    http_only: bool,
    session: bool,
    config: &AppConfig,
) {
    let secure = if config.app_cookie_secure {
        "; Secure"
    } else {
        ""
    };
    let http_only = if http_only { "; HttpOnly" } else { "" };
    let max_age = if session {
        format!("; Max-Age={SESSION_TTL_SECONDS}")
    } else {
        String::new()
    };
    let cookie = format!("{name}={value}; Path=/; SameSite=Lax{max_age}{http_only}{secure}");
    if let Ok(value) = HeaderValue::from_str(&cookie) {
        response.headers_mut().append(header::SET_COOKIE, value);
    }
}

fn clear_cookie(response: &mut Response, name: &str, http_only: bool, config: &AppConfig) {
    let secure = if config.app_cookie_secure {
        "; Secure"
    } else {
        ""
    };
    let http_only = if http_only { "; HttpOnly" } else { "" };
    let cookie = format!("{name}=; Path=/; Max-Age=0; SameSite=Lax{http_only}{secure}");
    if let Ok(value) = HeaderValue::from_str(&cookie) {
        response.headers_mut().append(header::SET_COOKIE, value);
    }
}

async fn scalar_count(db: &sea_orm::DatabaseConnection, sql: &str) -> Result<i64, sea_orm::DbErr> {
    let row = db
        .query_one(Statement::from_string(
            DatabaseBackend::Sqlite,
            sql.to_owned(),
        ))
        .await?
        .ok_or(sea_orm::DbErr::RecordNotFound("count".to_owned()))?;
    row.try_get("", "n")
}

fn escape_html(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

#[cfg(test)]
mod tests {
    use axum::{
        body::{Body, to_bytes},
        extract::ConnectInfo,
        http::Request,
    };
    use base64::{Engine, engine::general_purpose::STANDARD};
    use sea_orm::Database;
    use sea_orm_migration::MigratorTrait;
    use std::{collections::HashMap, net::SocketAddr};
    use tower::ServiceExt;

    use super::*;
    use crate::migration::Migrator;

    async fn configured_app(cookie_secure: bool) -> Router {
        configured_app_with_db(cookie_secure).await.0
    }

    async fn configured_app_with_db(cookie_secure: bool) -> (Router, sea_orm::DatabaseConnection) {
        let values = HashMap::from([
            (
                "DATABASE_URL".to_owned(),
                "sqlite://data.db?mode=rwc".to_owned(),
            ),
            (
                "MEDIA_DIR".to_owned(),
                "/tmp/threads-web-test-media".to_owned(),
            ),
            (
                "PUBLIC_BASE_URL".to_owned(),
                "https://app.example".to_owned(),
            ),
            ("APP_ENCRYPTION_KEY".to_owned(), STANDARD.encode([7_u8; 32])),
            ("ADMIN_USERNAME".to_owned(), "owner".to_owned()),
            (
                "ADMIN_PASSWORD_HASH".to_owned(),
                "$argon2id$v=19$m=19456,t=2,p=1$dGVzdHNhbHRzYWx0$dGVzdGRpZ2VzdGRpZ2VzdA".to_owned(),
            ),
            ("SESSION_SECRET".to_owned(), "s".repeat(32)),
            ("THREADS_APP_ID".to_owned(), "app-id".to_owned()),
            ("THREADS_APP_SECRET".to_owned(), "app-secret".to_owned()),
            ("MCP_API_KEY".to_owned(), "m".repeat(32)),
            ("APP_COOKIE_SECURE".to_owned(), cookie_secure.to_string()),
        ]);
        let config = AppConfig::from_values(values).expect("config");
        let db = Database::connect("sqlite::memory:").await.expect("sqlite");
        Migrator::up(&db, None).await.expect("migration");
        let api = crate::threads_api::HttpThreadsApiClient::new(
            "https://graph.example/v1.0",
            "https://threads.example/oauth/authorize",
            "app-id",
            "app-secret",
            "https://app.example/oauth/callback",
        )
        .expect("API client");
        let media = crate::media::LocalMediaStorage::new(
            std::path::PathBuf::from("/tmp/threads-web-test-media"),
            200,
            10,
            2,
        );
        (
            router(AppState::with_services(db.clone(), config, api, media)),
            db,
        )
    }

    fn login_request(cookie_value: &str, csrf: &str) -> Request<Body> {
        login_request_with_xff(cookie_value, csrf, None)
    }

    fn login_request_with_xff(
        cookie_value: &str,
        csrf: &str,
        forwarded_for: Option<&str>,
    ) -> Request<Body> {
        let mut request = Request::post("/login")
            .header("content-type", "application/x-www-form-urlencoded")
            .header("cookie", format!("threads_csrf={cookie_value}"))
            .body(Body::from(format!(
                "username=wrong&password=wrong&csrf={csrf}"
            )))
            .expect("request");
        if let Some(forwarded_for) = forwarded_for {
            request.headers_mut().insert(
                "x-forwarded-for",
                HeaderValue::from_str(forwarded_for).expect("X-Forwarded-For"),
            );
        }
        request.extensions_mut().insert(ConnectInfo(
            "127.0.0.1:43210"
                .parse::<SocketAddr>()
                .expect("socket address"),
        ));
        request
    }

    #[tokio::test]
    async fn health_returns_ok_with_application_version() {
        let db = Database::connect("sqlite::memory:").await.expect("sqlite");
        Migrator::up(&db, None).await.expect("migration");
        let response = router(AppState::new(db))
            .oneshot(
                Request::get("/healthz")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), 1024).await.expect("body");
        let body: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
        assert_eq!(body["status"], "ok");
        assert_eq!(body["version"], APP_VERSION);
    }

    #[test]
    fn html_escaping_covers_user_supplied_markup() {
        assert_eq!(
            escape_html("<script>alert('x')</script>"),
            "&lt;script&gt;alert(&#39;x&#39;)&lt;/script&gt;"
        );
    }

    #[tokio::test]
    async fn owner_redirect_csrf_rate_limit_and_cookie_secure_setting_work() {
        let app = configured_app(true).await;
        let unauthenticated = app
            .clone()
            .oneshot(Request::get("/").body(Body::empty()).expect("request"))
            .await
            .expect("response");
        assert_eq!(unauthenticated.status(), StatusCode::SEE_OTHER);

        let login_page = app
            .clone()
            .oneshot(Request::get("/login").body(Body::empty()).expect("request"))
            .await
            .expect("response");
        let cookie = login_page
            .headers()
            .get(header::SET_COOKIE)
            .expect("CSRF cookie")
            .to_str()
            .expect("cookie header");
        assert!(cookie.contains("Secure"));

        let csrf_failure = app
            .clone()
            .oneshot(login_request("expected", "different"))
            .await
            .expect("response");
        assert_eq!(csrf_failure.status(), StatusCode::FORBIDDEN);

        for attempt in 0..5 {
            let response = app
                .clone()
                .oneshot(login_request_with_xff(
                    "token",
                    "token",
                    Some(&format!("198.51.100.{}", attempt + 1)),
                ))
                .await
                .expect("response");
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
            assert!(
                response
                    .headers()
                    .get(header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|ct| ct.starts_with("text/html"))
            );
            assert_eq!(
                response
                    .headers()
                    .get("x-frame-options")
                    .and_then(|v| v.to_str().ok()),
                Some("DENY")
            );
            assert_eq!(
                response
                    .headers()
                    .get("x-content-type-options")
                    .and_then(|v| v.to_str().ok()),
                Some("nosniff")
            );
            assert!(response.headers().contains_key("content-security-policy"));
        }
        let limited = app
            .clone()
            .oneshot(login_request_with_xff(
                "token",
                "token",
                Some("203.0.113.250"),
            ))
            .await
            .expect("response");
        assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);

        let insecure_app = configured_app(false).await;
        let insecure_login = insecure_app
            .oneshot(Request::get("/login").body(Body::empty()).expect("request"))
            .await
            .expect("response");
        assert!(
            !insecure_login
                .headers()
                .get(header::SET_COOKIE)
                .expect("CSRF cookie")
                .to_str()
                .expect("cookie header")
                .contains("Secure")
        );
    }

    #[tokio::test]
    async fn post_insights_json_requires_owner_and_returns_every_item() {
        let (app, db) = configured_app_with_db(true).await;
        for sql in [
            "INSERT INTO accounts (id,threads_user_id,username,encrypted_access_token,token_issued_at,token_expires_at,granted_scopes,status,created_at,updated_at) VALUES ('a','u-a','alice','x','2026-01-01','2027-01-01','threads_basic','active','2026-01-01','2026-01-01'),('b','u-b','bob','x','2026-01-01','2027-01-01','threads_basic','active','2026-01-01','2026-01-01')",
            // A second account, so the account_id filter has something to exclude.
            "INSERT INTO posts (id,account_id,post_type,status,source,created_at,updated_at) VALUES ('q0','b','single','published','web','2026-12-01 00:00:00','2026-12-01 00:00:00')",
            "INSERT INTO post_items (id,post_id,sequence_order,text_body,status,threads_post_id,published_at) VALUES ('q0-item','q0',0,'bob post','published','media-q0','2026-12-01 01:00:00')",
            // Published but never measured, and a scheduled post: both must
            // appear with null metrics rather than vanish or read as 0.
            "INSERT INTO posts (id,account_id,post_type,status,scheduled_at,source,created_at,updated_at) VALUES ('p12','a','single','published',NULL,'web','2026-12-13 00:00:00','2026-12-13 00:00:00'),('p13','a','single','scheduled','2026-12-20 22:40:00','web','2026-12-13 00:01:00','2026-12-13 00:01:00')",
            "INSERT INTO post_items (id,post_id,sequence_order,text_body,status,threads_post_id,published_at) VALUES ('p12-item','p12',0,'unmeasured','published','media-p12','2026-12-13 01:00:00'),('p13-item','p13',0,'later','pending',NULL,NULL)",
        ] {
            db.execute_unprepared(sql).await.expect("seed");
        }
        // Twelve measured posts: more than the top-10 ranking ever shows.
        for index in 0..12 {
            let post = format!("p{index:02}");
            db.execute_unprepared(&format!(
                "INSERT INTO posts (id,account_id,post_type,status,source,created_at,updated_at) VALUES ('{post}','a','single','published','web','2026-12-02 00:{index:02}:00','2026-12-02 00:{index:02}:00')"
            ))
            .await
            .expect("post");
            db.execute_unprepared(&format!(
                "INSERT INTO post_items (id,post_id,sequence_order,text_body,status,threads_post_id,published_at) VALUES ('{post}-item','{post}',0,'post {index}','published','media-{post}','2026-12-02 01:{index:02}:00')"
            ))
            .await
            .expect("post item");
            db.execute_unprepared(&format!(
                "INSERT INTO post_insights (id,post_item_id,threads_post_id,views,likes,replies,reposts,quotes,shares,collected_at) VALUES ('ins-{post}','{post}-item','media-{post}',{},{},1,0,NULL,2,'2026-12-11 06:00:00')",
                index * 10,
                index
            ))
            .await
            .expect("insights");
        }
        for sql in [
            // An older, larger measurement must not win over the latest one.
            "INSERT INTO post_insights (id,post_item_id,threads_post_id,views,likes,replies,reposts,quotes,shares,collected_at) VALUES ('ins-p11-old','p11-item','media-p11',9999,99,9,9,9,9,'2026-12-10 06:00:00')",
            // A chain reply is its own row, keyed by sequence_order.
            "INSERT INTO post_items (id,post_id,sequence_order,text_body,status,threads_post_id,published_at) VALUES ('p00-reply','p00',1,'reply','published','media-p00-reply','2026-12-02 01:01:00')",
        ] {
            db.execute_unprepared(sql).await.expect("seed");
        }

        let unauthenticated = app
            .clone()
            .oneshot(
                Request::get("/analytics/post-insights.json")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(unauthenticated.status(), StatusCode::SEE_OTHER);

        let session = sign_session(
            "owner",
            Utc::now().timestamp() + 3600,
            "s".repeat(32).as_bytes(),
        )
        .expect("session");
        let fetch = |uri: &'static str| {
            let app = app.clone();
            let session = session.clone();
            async move {
                let response = app
                    .oneshot(
                        Request::get(uri)
                            .header("cookie", format!("{SESSION_COOKIE_NAME}={session}"))
                            .body(Body::empty())
                            .expect("request"),
                    )
                    .await
                    .expect("response");
                assert_eq!(response.status(), StatusCode::OK);
                let bytes = to_bytes(response.into_body(), 1024 * 1024)
                    .await
                    .expect("body");
                serde_json::from_slice::<serde_json::Value>(&bytes).expect("json")
            }
        };

        let all = fetch("/analytics/post-insights.json").await;
        assert_eq!(all["count"], 16);
        let rows = all["posts"].as_array().expect("posts");
        let row = |post_id: &str, sequence: i64| {
            rows.iter()
                .find(|row| row["post_id"] == post_id && row["sequence_order"] == sequence)
                .unwrap_or_else(|| panic!("missing {post_id}#{sequence}"))
        };
        // The 11th and 12th posts by views are present, with the latest
        // measurement and its collection time.
        assert_eq!(row("p10", 0)["views"], 100);
        assert_eq!(row("p11", 0)["views"], 110);
        assert_eq!(
            row("p11", 0)["insights_collected_at"],
            "2026-12-11 06:00:00"
        );
        assert_eq!(row("p11", 0)["threads_post_id"], "media-p11");
        assert_eq!(row("p11", 0)["username"], "alice");
        assert_eq!(row("p11", 0)["shares"], 2);
        assert!(
            row("p11", 0)["quotes"].is_null(),
            "unreturned metric stays null"
        );
        // A measured 0 is not null, and unmeasured is not 0.
        assert_eq!(row("p00", 0)["views"], 0);
        assert!(row("p12", 0)["views"].is_null());
        assert!(row("p12", 0)["insights_collected_at"].is_null());
        assert_eq!(row("p12", 0)["status"], "published");
        assert_eq!(row("p13", 0)["status"], "scheduled");
        assert_eq!(row("p13", 0)["scheduled_at"], "2026-12-20 22:40:00");
        assert!(row("p13", 0)["threads_post_id"].is_null());
        assert_eq!(row("p00", 1)["text"], "reply");

        let filtered = fetch("/analytics/post-insights.json?account_id=a").await;
        assert_eq!(filtered["count"], 15);
        let unknown = fetch("/analytics/post-insights.json?account_id=nope").await;
        assert_eq!(unknown["count"], 0);
    }

    #[test]
    fn declared_oversized_video_request_is_rejected_before_streaming() {
        let limit = 200 * 1024 * 1024;
        assert!(!video_request_exceeds_limit(None, limit));
        assert!(!video_request_exceeds_limit(
            Some(limit + MULTIPART_OVERHEAD_ALLOWANCE),
            limit
        ));
        assert!(video_request_exceeds_limit(
            Some(limit + MULTIPART_OVERHEAD_ALLOWANCE + 1),
            limit
        ));
    }
}
