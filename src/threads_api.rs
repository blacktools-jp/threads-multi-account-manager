use std::time::Duration;

use async_trait::async_trait;
use reqwest::{Client, RequestBuilder, StatusCode};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use url::Url;

use crate::error::ThreadsApiError;

const REQUIRED_SCOPES: &str = "threads_basic,threads_content_publish,threads_manage_insights,threads_read_replies,threads_manage_replies";
/// Meta documents only `status` and `error_message` for a media container.
/// Requesting a nonexistent `published_media_id` field is what made the
/// first production text post fail PERMANENT on 2026-12-11: the container
/// was created, then this status call was rejected before publish was ever
/// requested (SPEC spike S-4 was still unverified when the field was added).
const CONTAINER_STATUS_FIELDS: &str = "status,error_message";
const MEDIA_METRICS: &str = "views,likes,replies,reposts,quotes,shares";
const USER_METRICS: &str = "views,likes,replies,reposts,quotes,clicks,followers_count";

/// Meta returns the Threads user id as a JSON number in the OAuth token
/// response (`user_id`) while Graph profile ids are strings. Accept both
/// shapes and normalise to a string; a plain `String` field made every real
/// code exchange fail deserialisation after Meta had already consumed the
/// single-use authorization code.
fn deserialize_id<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Id {
        Text(String),
        Number(u64),
    }
    match Id::deserialize(deserializer)? {
        Id::Text(value) => Ok(value),
        Id::Number(value) => Ok(value.to_string()),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShortToken {
    pub access_token: String,
    #[serde(deserialize_with = "deserialize_id")]
    pub user_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LongToken {
    pub access_token: String,
    pub expires_in: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ThreadsProfile {
    #[serde(deserialize_with = "deserialize_id")]
    pub id: String,
    pub username: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub threads_profile_picture_url: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum MediaType {
    Text,
    Image,
    Video,
    Carousel,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CreateContainerRequest {
    pub media_type: MediaType,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub image_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub video_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub children: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub is_carousel_item: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply_to_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub alt_text: Option<String>,
}

fn is_false(value: &bool) -> bool {
    !value
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ContainerStatus {
    InProgress,
    Finished,
    Published,
    Error,
    Expired,
    Unknown(String),
}

impl ContainerStatus {
    fn from_api(value: &str) -> Self {
        match value {
            "IN_PROGRESS" => Self::InProgress,
            "FINISHED" => Self::Finished,
            "PUBLISHED" => Self::Published,
            "ERROR" => Self::Error,
            "EXPIRED" => Self::Expired,
            other => Self::Unknown(other.to_owned()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContainerState {
    pub status: ContainerStatus,
    pub error_message: Option<String>,
    /// Always `None` from the HTTP client: Meta's container status response
    /// has no media id (see `CONTAINER_STATUS_FIELDS`). Kept so callers must
    /// decide explicitly what PUBLISHED-without-an-id means (manual
    /// attention, never a republish) instead of assuming an id exists.
    pub published_media_id: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct PublishingLimit {
    pub quota_usage: i64,
    pub quota_total: i64,
    pub reply_quota_usage: i64,
    pub reply_quota_total: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct MediaInsights {
    pub views: Option<i64>,
    pub likes: Option<i64>,
    pub replies: Option<i64>,
    pub reposts: Option<i64>,
    pub quotes: Option<i64>,
    pub shares: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct UserInsights {
    pub views: Option<i64>,
    pub likes: Option<i64>,
    pub replies: Option<i64>,
    pub reposts: Option<i64>,
    pub quotes: Option<i64>,
    pub clicks: Option<i64>,
    pub followers_count: Option<i64>,
    pub follower_demographics: Option<Value>,
}

#[derive(Debug, thiserror::Error)]
pub enum ThreadsError {
    #[error("Threads API network request failed")]
    Network,
    #[error("Threads API returned an error")]
    Api(ThreadsApiError),
    #[error("Threads API returned an invalid response")]
    InvalidResponse,
}

#[async_trait]
pub trait ThreadsApiClient: Send + Sync {
    async fn build_authorize_url(&self, state: &str) -> String;
    async fn exchange_code(&self, code: &str) -> Result<ShortToken, ThreadsError>;
    async fn exchange_long_lived(&self, short: &str) -> Result<LongToken, ThreadsError>;
    async fn refresh_long_lived(&self, token: &str) -> Result<LongToken, ThreadsError>;
    async fn get_me(&self, token: &str) -> Result<ThreadsProfile, ThreadsError>;
    async fn create_container(
        &self,
        token: &str,
        user_id: &str,
        request: CreateContainerRequest,
    ) -> Result<String, ThreadsError>;
    async fn get_container_status(
        &self,
        token: &str,
        container_id: &str,
    ) -> Result<ContainerState, ThreadsError>;
    async fn publish_container(
        &self,
        token: &str,
        user_id: &str,
        container_id: &str,
    ) -> Result<String, ThreadsError>;
    async fn get_publishing_limit(
        &self,
        token: &str,
        user_id: &str,
    ) -> Result<PublishingLimit, ThreadsError>;
    async fn get_media_insights(
        &self,
        token: &str,
        media_id: &str,
    ) -> Result<MediaInsights, ThreadsError>;
    async fn get_user_insights(
        &self,
        token: &str,
        user_id: &str,
        since: i64,
        until: i64,
    ) -> Result<UserInsights, ThreadsError>;
}

#[derive(Clone)]
pub struct HttpThreadsApiClient {
    client: Client,
    api_base: Url,
    oauth_base: Url,
    api_origin: Url,
    app_id: String,
    app_secret: String,
    redirect_uri: String,
}

impl HttpThreadsApiClient {
    pub fn new(
        api_base: &str,
        oauth_base: &str,
        app_id: impl Into<String>,
        app_secret: impl Into<String>,
        redirect_uri: impl Into<String>,
    ) -> Result<Self, ThreadsError> {
        let api_base = Url::parse(api_base).map_err(|_| ThreadsError::InvalidResponse)?;
        let oauth_base = Url::parse(oauth_base).map_err(|_| ThreadsError::InvalidResponse)?;
        let mut api_origin = api_base.clone();
        api_origin.set_path("/");
        api_origin.set_query(None);
        api_origin.set_fragment(None);
        let client = Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|_| ThreadsError::Network)?;
        Ok(Self {
            client,
            api_base,
            oauth_base,
            api_origin,
            app_id: app_id.into(),
            app_secret: app_secret.into(),
            redirect_uri: redirect_uri.into(),
        })
    }

    fn endpoint(&self, relative_path: &str) -> String {
        format!(
            "{}/{}",
            self.api_base.as_str().trim_end_matches('/'),
            relative_path.trim_start_matches('/')
        )
    }

    fn root_endpoint(&self, path: &str) -> String {
        format!("{}{}", self.api_origin.as_str().trim_end_matches('/'), path)
    }

    async fn json(&self, request: RequestBuilder) -> Result<Value, ThreadsError> {
        let response = request.send().await.map_err(|_| ThreadsError::Network)?;
        let status = response.status();
        let body = response
            .text()
            .await
            .map_err(|_| ThreadsError::InvalidResponse)?;
        let value: Value = match serde_json::from_str(&body) {
            Ok(value) => value,
            Err(_) => {
                if !status.is_success() {
                    let snippet: String = body.chars().take(256).collect();
                    return Err(ThreadsError::Api(ThreadsApiError::classify(
                        status.as_u16(),
                        None,
                        None,
                        snippet,
                    )));
                }
                return Err(ThreadsError::InvalidResponse);
            }
        };
        let api_error = value.get("error");
        if !status.is_success() || api_error.is_some() {
            return Err(ThreadsError::Api(api_error_from_value(
                status, api_error, &value,
            )));
        }
        Ok(value)
    }

    fn token_query(&self, url: String, token: &str) -> RequestBuilder {
        self.client.get(url).query(&[("access_token", token)])
    }
}

#[async_trait]
impl ThreadsApiClient for HttpThreadsApiClient {
    async fn build_authorize_url(&self, state: &str) -> String {
        let mut url = self.oauth_base.clone();
        url.query_pairs_mut()
            .append_pair("client_id", &self.app_id)
            .append_pair("redirect_uri", &self.redirect_uri)
            .append_pair("scope", REQUIRED_SCOPES)
            .append_pair("response_type", "code")
            .append_pair("state", state);
        url.into()
    }

    async fn exchange_code(&self, code: &str) -> Result<ShortToken, ThreadsError> {
        let url = self.root_endpoint("/oauth/access_token");
        let value = self
            .json(self.client.post(url).form(&[
                ("client_id", self.app_id.as_str()),
                ("client_secret", self.app_secret.as_str()),
                ("grant_type", "authorization_code"),
                ("redirect_uri", self.redirect_uri.as_str()),
                ("code", code),
            ]))
            .await?;
        serde_json::from_value(value).map_err(|_| ThreadsError::InvalidResponse)
    }

    async fn exchange_long_lived(&self, short: &str) -> Result<LongToken, ThreadsError> {
        let url = self.root_endpoint("/access_token");
        let value = self
            .json(self.client.get(url).query(&[
                ("grant_type", "th_exchange_token"),
                ("client_secret", self.app_secret.as_str()),
                ("access_token", short),
            ]))
            .await?;
        serde_json::from_value(value).map_err(|_| ThreadsError::InvalidResponse)
    }

    async fn refresh_long_lived(&self, token: &str) -> Result<LongToken, ThreadsError> {
        let url = self.root_endpoint("/refresh_access_token");
        let value = self
            .json(
                self.client
                    .get(url)
                    .query(&[("grant_type", "th_refresh_token"), ("access_token", token)]),
            )
            .await?;
        serde_json::from_value(value).map_err(|_| ThreadsError::InvalidResponse)
    }

    async fn get_me(&self, token: &str) -> Result<ThreadsProfile, ThreadsError> {
        let value = self
            .json(
                self.token_query(self.endpoint("me"), token)
                    .query(&[("fields", "id,username,name,threads_profile_picture_url")]),
            )
            .await?;
        serde_json::from_value(value).map_err(|_| ThreadsError::InvalidResponse)
    }

    async fn create_container(
        &self,
        token: &str,
        user_id: &str,
        request: CreateContainerRequest,
    ) -> Result<String, ThreadsError> {
        let url = self.endpoint(&format!("{user_id}/threads"));
        let fields = serde_json::to_value(request).map_err(|_| ThreadsError::InvalidResponse)?;
        let value = self
            .json(
                self.client
                    .post(url)
                    .query(&[("access_token", token)])
                    .json(&fields),
            )
            .await?;
        value
            .get("id")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or(ThreadsError::InvalidResponse)
    }

    async fn get_container_status(
        &self,
        token: &str,
        container_id: &str,
    ) -> Result<ContainerState, ThreadsError> {
        let url = self.endpoint(container_id);
        let value = self
            .json(
                self.token_query(url, token)
                    .query(&[("fields", CONTAINER_STATUS_FIELDS)]),
            )
            .await?;
        let status = value
            .get("status")
            .and_then(Value::as_str)
            .ok_or(ThreadsError::InvalidResponse)?;
        Ok(ContainerState {
            status: ContainerStatus::from_api(status),
            error_message: value
                .get("error_message")
                .and_then(Value::as_str)
                .map(str::to_owned),
            published_media_id: None,
        })
    }

    async fn publish_container(
        &self,
        token: &str,
        user_id: &str,
        container_id: &str,
    ) -> Result<String, ThreadsError> {
        let url = self.endpoint(&format!("{user_id}/threads_publish"));
        let value = self
            .json(
                self.client
                    .post(url)
                    .query(&[("access_token", token), ("creation_id", container_id)]),
            )
            .await?;
        value
            .get("id")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or(ThreadsError::InvalidResponse)
    }

    async fn get_publishing_limit(
        &self,
        token: &str,
        user_id: &str,
    ) -> Result<PublishingLimit, ThreadsError> {
        let url = self.endpoint(&format!("{user_id}/threads_publishing_limit"));
        let value = self
            .json(self.token_query(url, token).query(&[(
                "fields",
                "quota_usage,config,reply_quota_usage,reply_config",
            )]))
            .await?;
        let data = value
            .get("data")
            .and_then(Value::as_array)
            .and_then(|entries| entries.first())
            .unwrap_or(&value);
        let config = data.get("config").unwrap_or(data);
        let reply_config = data.get("reply_config").unwrap_or(data);
        Ok(PublishingLimit {
            quota_usage: number(data, "quota_usage")?,
            quota_total: number(config, "quota_total")?,
            reply_quota_usage: number(data, "reply_quota_usage")?,
            reply_quota_total: number(reply_config, "quota_total")
                .or_else(|_| number(reply_config, "reply_quota_total"))?,
        })
    }

    async fn get_media_insights(
        &self,
        token: &str,
        media_id: &str,
    ) -> Result<MediaInsights, ThreadsError> {
        let url = self.endpoint(&format!("{media_id}/insights"));
        let value = self
            .json(
                self.token_query(url, token)
                    .query(&[("metric", MEDIA_METRICS)]),
            )
            .await?;
        let metrics = parse_metrics(&value)?;
        Ok(MediaInsights {
            views: metrics.get("views").copied(),
            likes: metrics.get("likes").copied(),
            replies: metrics.get("replies").copied(),
            reposts: metrics.get("reposts").copied(),
            quotes: metrics.get("quotes").copied(),
            shares: metrics.get("shares").copied(),
        })
    }

    async fn get_user_insights(
        &self,
        token: &str,
        user_id: &str,
        since: i64,
        until: i64,
    ) -> Result<UserInsights, ThreadsError> {
        let url = self.endpoint(&format!("{user_id}/threads_insights"));
        let value = self
            .json(self.token_query(url, token).query(&[
                ("metric", USER_METRICS),
                ("since", &since.to_string()),
                ("until", &until.to_string()),
            ]))
            .await?;
        let metrics = parse_metrics(&value)?;
        let demographics = value
            .get("data")
            .and_then(Value::as_array)
            .and_then(|entries| {
                entries.iter().find(|entry| {
                    entry.get("name").and_then(Value::as_str) == Some("follower_demographics")
                })
            })
            .and_then(|entry| entry.get("values"))
            .and_then(Value::as_array)
            .and_then(|values| values.first())
            .and_then(|entry| entry.get("value"))
            .cloned();
        Ok(UserInsights {
            views: metrics.get("views").copied(),
            likes: metrics.get("likes").copied(),
            replies: metrics.get("replies").copied(),
            reposts: metrics.get("reposts").copied(),
            quotes: metrics.get("quotes").copied(),
            clicks: metrics.get("clicks").copied(),
            followers_count: metrics.get("followers_count").copied(),
            follower_demographics: demographics,
        })
    }
}

fn number(value: &Value, key: &str) -> Result<i64, ThreadsError> {
    value
        .get(key)
        .and_then(Value::as_i64)
        .ok_or(ThreadsError::InvalidResponse)
}

fn parse_metrics(value: &Value) -> Result<std::collections::HashMap<String, i64>, ThreadsError> {
    let data = value
        .get("data")
        .and_then(Value::as_array)
        .ok_or(ThreadsError::InvalidResponse)?;
    let mut metrics = std::collections::HashMap::new();
    for entry in data {
        let Some(name) = entry.get("name").and_then(Value::as_str) else {
            continue;
        };
        let metric = entry
            .get("values")
            .and_then(Value::as_array)
            .and_then(|values| values.first())
            .and_then(|sample| sample.get("value"))
            .and_then(Value::as_i64);
        if let Some(metric) = metric {
            metrics.insert(name.to_owned(), metric);
        }
    }
    Ok(metrics)
}

fn api_error_from_value(
    status: StatusCode,
    error: Option<&Value>,
    whole: &Value,
) -> ThreadsApiError {
    let code = error
        .and_then(|value| value.get("code"))
        .and_then(Value::as_i64);
    let subcode = error
        .and_then(|value| value.get("error_subcode"))
        .and_then(Value::as_i64);
    let message = error
        .and_then(|value| value.get("message"))
        .and_then(Value::as_str)
        .or_else(|| whole.get("message").and_then(Value::as_str))
        .unwrap_or("Threads API request failed")
        .to_owned();
    ThreadsApiError::classify(status.as_u16(), code, subcode, message)
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use url::Url;
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{method, path, query_param},
    };

    use super::*;

    fn client(server: &MockServer) -> HttpThreadsApiClient {
        HttpThreadsApiClient::new(
            &format!("{}/v1.0", server.uri()),
            "https://threads.example/oauth/authorize",
            "app-id",
            "app-secret-value",
            "https://app.example/oauth/callback",
        )
        .expect("client")
    }

    #[test]
    fn oauth_token_user_id_accepts_meta_number_and_string() {
        // Real Meta shape: user_id is a JSON number, token_type is extra.
        let numeric: ShortToken = serde_json::from_value(
            json!({"access_token":"short","token_type":"bearer","user_id":12345678901234567_u64}),
        )
        .expect("numeric user_id");
        assert_eq!(numeric.user_id, "12345678901234567");
        let text: ShortToken =
            serde_json::from_value(json!({"access_token":"short","user_id":"42"}))
                .expect("string user_id");
        assert_eq!(text.user_id, "42");
        let profile: ThreadsProfile =
            serde_json::from_value(json!({"id":12345678901234567_u64,"username":"tester"}))
                .expect("numeric profile id");
        assert_eq!(profile.id, numeric.user_id);
    }

    #[test]
    fn container_status_requests_only_documented_meta_fields() {
        // Regression (2026-12-11 production): `published_media_id` is not a
        // Meta container field; requesting it rejected the status call and
        // failed the post PERMANENT after the container had been created.
        assert_eq!(CONTAINER_STATUS_FIELDS, "status,error_message");
        assert!(!CONTAINER_STATUS_FIELDS.contains("published_media_id"));
    }

    #[test]
    fn unknown_status_and_missing_metrics_remain_explicit() {
        assert_eq!(
            ContainerStatus::from_api("FUTURE_STATE"),
            ContainerStatus::Unknown("FUTURE_STATE".to_owned())
        );
        let metrics = parse_metrics(
            &json!({"data":[{"name":"views","values":[{"value":0}]},{"name":"likes","values":[]}]}),
        )
        .expect("metrics");
        assert_eq!(metrics.get("views"), Some(&0));
        assert!(!metrics.contains_key("likes"));
    }

    #[test]
    fn error_display_does_not_include_secret_material() {
        let error = ThreadsError::Api(ThreadsApiError::classify(
            401,
            Some(190),
            None,
            "expired app-secret-value access-token-value".to_owned(),
        ));
        let displayed = error.to_string();
        assert!(!displayed.contains("app-secret-value"));
        assert!(!displayed.contains("access-token-value"));
    }

    #[tokio::test]
    async fn authorize_url_encodes_state_and_required_scopes() {
        let api = HttpThreadsApiClient::new(
            "https://graph.threads.net/v1.0",
            "https://threads.example/oauth/authorize",
            "app-id",
            "app-secret",
            "https://app.example/oauth/callback",
        )
        .expect("client");
        let url = api.build_authorize_url("state value").await;
        let url = Url::parse(&url).expect("url");
        let query: std::collections::HashMap<_, _> = url.query_pairs().into_owned().collect();
        assert_eq!(query.get("state").map(String::as_str), Some("state value"));
        assert!(query["scope"].contains("threads_manage_replies"));
        assert_eq!(query.get("response_type").map(String::as_str), Some("code"));
    }

    #[tokio::test]
    #[ignore = "wiremock requires local TCP binding, denied by this VM sandbox"]
    async fn oauth_exchange_refresh_and_me_use_expected_endpoints() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/oauth/access_token"))
            .and(wiremock::matchers::body_string_contains(
                "grant_type=authorization_code",
            ))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"access_token":"short","user_id":"42"})),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/access_token"))
            .and(query_param("grant_type", "th_exchange_token"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"access_token":"long","expires_in":5184000})),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/refresh_access_token"))
            .and(query_param("grant_type", "th_refresh_token"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"access_token":"refreshed","expires_in":5184000})),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET")).and(path("/v1.0/me"))
            .and(query_param("fields", "id,username,name,threads_profile_picture_url"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"id":"42","username":"tester","name":"Test","threads_profile_picture_url":"https://img.example/p.jpg"})))
            .mount(&server).await;

        let api = client(&server);
        assert_eq!(
            api.exchange_code("code")
                .await
                .expect("code exchange")
                .user_id,
            "42"
        );
        assert_eq!(
            api.exchange_long_lived("short")
                .await
                .expect("long exchange")
                .expires_in,
            5184000
        );
        assert_eq!(
            api.refresh_long_lived("long")
                .await
                .expect("refresh")
                .access_token,
            "refreshed"
        );
        assert_eq!(
            api.get_me("token").await.expect("profile").username,
            "tester"
        );
    }

    #[tokio::test]
    #[ignore = "wiremock requires local TCP binding, denied by this VM sandbox"]
    async fn publishing_methods_preserve_unknown_states_and_map_quota_errors() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1.0/42/threads"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"id":"container"})))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1.0/container"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"status":"NEW_META_STATE"})),
            )
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1.0/42/threads_publish"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"id":"published"})))
            .mount(&server)
            .await;
        Mock::given(method("GET")).and(path("/v1.0/42/threads_publishing_limit"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":[{"quota_usage":5,"config":{"quota_total":250},"reply_quota_usage":10,"reply_config":{"quota_total":1000}}]})))
            .mount(&server).await;

        let api = client(&server);
        let request = CreateContainerRequest {
            media_type: MediaType::Text,
            text: Some("hello".to_owned()),
            image_url: None,
            video_url: None,
            children: None,
            is_carousel_item: false,
            reply_to_id: None,
            alt_text: None,
        };
        assert_eq!(
            api.create_container("token", "42", request)
                .await
                .expect("container"),
            "container"
        );
        assert_eq!(
            api.get_container_status("token", "container")
                .await
                .expect("state")
                .status,
            ContainerStatus::Unknown("NEW_META_STATE".to_owned())
        );
        assert_eq!(
            api.publish_container("token", "42", "container")
                .await
                .expect("publish"),
            "published"
        );
        assert_eq!(
            api.get_publishing_limit("token", "42")
                .await
                .expect("quota")
                .reply_quota_total,
            1000
        );

        Mock::given(method("GET"))
            .and(path("/v1.0/42/threads_publishing_limit"))
            .respond_with(
                ResponseTemplate::new(400)
                    .set_body_json(json!({"error":{"message":"quota exceeded"}})),
            )
            .mount(&server)
            .await;
        assert!(
            matches!(api.get_publishing_limit("token", "42").await, Err(ThreadsError::Api(ref error)) if error.class == crate::error::ErrorClass::QuotaExceeded)
        );
    }

    #[tokio::test]
    #[ignore = "wiremock requires local TCP binding, denied by this VM sandbox"]
    async fn insights_keep_missing_metrics_null_and_token_values_are_not_in_errors() {
        let server = MockServer::start().await;
        Mock::given(method("GET")).and(path("/v1.0/media/insights"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":[{"name":"views","values":[{"value":0}]},{"name":"likes","values":[]}]})))
            .mount(&server).await;
        Mock::given(method("GET")).and(path("/v1.0/42/threads_insights"))
            .and(query_param("since", "1712991600"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data":[{"name":"followers_count","values":[{"value":12}]},{"name":"follower_demographics","values":[{"value":{"city":["Tokyo"]}}]}]})))
            .mount(&server).await;
        Mock::given(method("GET"))
            .and(path("/v1.0/fail"))
            .respond_with(
                ResponseTemplate::new(401)
                    .set_body_json(json!({"error":{"message":"expired","code":190}})),
            )
            .mount(&server)
            .await;
        let api = client(&server);
        let media = api
            .get_media_insights("secret-token", "media")
            .await
            .expect("media insights");
        assert_eq!(media.views, Some(0));
        assert_eq!(media.likes, None);
        let user = api
            .get_user_insights("secret-token", "42", 1712991600, 1713078000)
            .await
            .expect("user insights");
        assert_eq!(user.followers_count, Some(12));
        assert!(user.follower_demographics.is_some());
        assert!(
            matches!(api.get_container_status("secret-token", "fail").await, Err(ThreadsError::Api(ref error)) if error.class == crate::error::ErrorClass::TokenExpired)
        );
    }
}
