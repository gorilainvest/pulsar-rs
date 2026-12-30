//! OAuth2 Authenticator

use std::{
    fmt::{Display, Formatter},
    fs,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};

use async_trait::async_trait;
use data_url::DataUrl;
use nom::lib::std::ops::Add;
use oauth2::{
    basic::{BasicClient, BasicErrorResponseType, BasicTokenResponse},
    reqwest::{self, StatusCode},
    AsyncHttpClient,
    AuthType::RequestBody,
    AuthUrl, ClientId, ClientSecret, HttpRequest, RequestTokenError, Scope, TokenResponse,
    TokenUrl,
};
use serde::Deserialize;
use url::Url;

use crate::{authentication::Authentication, error::AuthenticationError};

#[derive(Deserialize, Debug, Clone)]
struct OAuth2PrivateParams {
    client_id: String,
    client_secret: String,
    #[allow(dead_code)]
    client_email: Option<String>,
    issuer_url: Option<String>,
}

#[derive(Deserialize, Debug, Clone)]
pub struct OAuth2Params {
    pub issuer_url: String,
    pub credentials_url: String,
    pub audience: Option<String>,
    pub scope: Option<String>,
}

/// The part of the OpenID Connect discovery document that the client uses.
#[derive(Deserialize)]
struct ProviderMetadata {
    issuer: String,
    token_endpoint: Option<TokenUrl>,
}

impl ProviderMetadata {
    /// Reads `<issuer>/.well-known/openid-configuration`.
    async fn discover(
        issuer_url: &str,
        client: &reqwest::Client,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let issuer = Url::parse(issuer_url)?;
        let base = issuer.as_str();
        let discovery_url = Url::parse(&format!(
            "{}/.well-known/openid-configuration",
            base.strip_suffix('/').unwrap_or(base)
        ))?;

        let response = client
            .get(discovery_url)
            .header(reqwest::header::ACCEPT, "application/json")
            .send()
            .await?;
        let body = response.error_for_status()?.bytes().await?;
        let metadata: ProviderMetadata = serde_json::from_slice(&body)?;

        // compared as URLs, where `https://host` and `https://host/` are equal
        if Url::parse(&metadata.issuer)? != issuer {
            return Err(Box::from(format!(
                "unexpected issuer [{}], expected [{issuer}]",
                metadata.issuer
            )));
        }
        Ok(metadata)
    }
}

impl Display for OAuth2Params {
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "OAuth2Params({}, {}, {:?}, {:?})",
            self.issuer_url, self.credentials_url, self.audience, self.scope
        )
    }
}

/// The client counts at most this time for the life of a token. Some servers send the largest number
/// that they can, which is too large for an `Instant`.
const LONGEST_USE: Duration = Duration::from_secs(365 * 24 * 60 * 60);

/// The pause between two attempts to renew a token that is still valid.
const RENEWAL_PAUSE: Duration = Duration::from_secs(30);

pub struct CachedToken {
    token_secret: Vec<u8>,
    expiring_at: Instant,
    expired_at: Instant,
}

impl From<BasicTokenResponse> for CachedToken {
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    fn from(resp: BasicTokenResponse) -> Self {
        let now = Instant::now();
        // Without it, the token can expire at any time, and the broker refuses an expired one for
        // good. So each login gets a new token, as in the Java client.
        let valid_for = resp.expires_in().unwrap_or_default().min(LONGEST_USE);
        CachedToken {
            expiring_at: now.add(valid_for.mul_f32(0.9)),
            expired_at: now.add(valid_for),
            token_secret: resp.access_token().secret().clone().into_bytes(),
        }
    }
}

impl CachedToken {
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    fn is_expiring(&self) -> bool {
        Instant::now() >= self.expiring_at
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    fn is_expired(&self) -> bool {
        Instant::now() >= self.expired_at
    }
}

pub struct OAuth2Authentication {
    params: OAuth2Params,
    private_params: Option<OAuth2PrivateParams>,
    token_url: Option<TokenUrl>,
    token: Option<CachedToken>,
}

impl OAuth2Authentication {
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn client_credentials(params: OAuth2Params) -> Box<dyn Authentication> {
        Box::new(OAuth2Authentication {
            params,
            private_params: None,
            token_url: None,
            token: None,
        })
    }

    fn credentials_hint(&self) -> String {
        match Url::parse(self.params.credentials_url.as_str()) {
            Ok(url) => match url.scheme() {
                "file" => format!("file:{}", url.path()),
                scheme => format!("{scheme}:<redacted>"),
            },
            Err(_) => String::from("<invalid credentials_url>"),
        }
    }
}

impl OAuth2Params {
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    fn read_private_params(&self) -> Result<OAuth2PrivateParams, Box<dyn std::error::Error>> {
        let credentials_url = Url::parse(self.credentials_url.as_str())?;
        match credentials_url.scheme() {
            "file" => {
                let path = credentials_url.path();
                Ok(serde_json::from_str(fs::read_to_string(path)?.as_str())?)
            }
            "data" => {
                let data_url = match DataUrl::process(self.credentials_url.as_str()) {
                    Ok(data_url) => data_url,
                    Err(err) => {
                        return Err(Box::from(format!(
                            "invalid data url [{}]: {:?}",
                            self.credentials_url.as_str(),
                            err
                        )));
                    }
                };
                let body = match data_url.decode_to_vec() {
                    Ok((body, _)) => body,
                    Err(err) => {
                        return Err(Box::from(format!(
                            "invalid data url [{}]: {:?}",
                            self.credentials_url.as_str(),
                            err
                        )));
                    }
                };

                Ok(serde_json::from_slice(&body)?)
            }
            _ => Err(Box::from(format!(
                "invalid credential url [{}]",
                self.credentials_url.as_str()
            ))),
        }
    }
}

#[async_trait]
impl Authentication for OAuth2Authentication {
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    fn auth_method_name(&self) -> String {
        String::from("token")
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    async fn initialize(&mut self) -> Result<(), AuthenticationError> {
        match self.params.read_private_params() {
            Ok(private_params) => self.private_params = Some(private_params),
            Err(e) => {
                return Err(AuthenticationError::Custom(format!(
                    "failed to read OAuth2 credentials from {}: {e}",
                    self.credentials_hint()
                )));
            }
        }
        if let Err(e) = self.token_url().await {
            return Err(AuthenticationError::Custom(format!(
                "failed to discover OAuth2 token endpoint for issuer [{}]: {e}",
                self.params.issuer_url
            )));
        }
        Ok(())
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    async fn auth_data(&mut self) -> Result<Vec<u8>, AuthenticationError> {
        if self.private_params.is_none() {
            return Err(AuthenticationError::Custom("not initialized".to_string()));
        }
        let mut need_token = false;
        let mut none_or_expired = true;
        if let Some(token) = self.token.as_ref() {
            none_or_expired = token.is_expired();
            if none_or_expired || token.is_expiring() {
                need_token = true;
            }
        } else {
            need_token = true;
        }
        if need_token {
            if let Some(token) = &mut self.token {
                // If the login server is silent, this call ends at its time limit. The next ones
                // then use the old token while it is valid, instead of waiting for the server too.
                token.expiring_at = Instant::now() + RENEWAL_PAUSE;
            }
            match self.fetch_token().await {
                Ok(token) => {
                    self.token = Some(token.into());
                }
                Err(e) => {
                    if none_or_expired {
                        // invalidate the expired token
                        self.token = None;
                        if let Some(auth_err) = e.downcast_ref::<AuthenticationError>() {
                            return Err(auth_err.clone());
                        }
                        return Err(AuthenticationError::Custom(format!(
                            "failed to fetch OAuth2 access token for issuer [{}] (audience={:?}, scope={:?}): {e}",
                            self.params.issuer_url,
                            self.params.audience,
                            self.params.scope
                        )));
                    } else {
                        warn!(
                            "failed to refresh OAuth2 token for issuer [{}] (audience={:?}, scope={:?}): {e}. Using existing non-expired token",
                            self.params.issuer_url,
                            self.params.audience,
                            self.params.scope
                        );
                    }
                }
            }
        }
        Ok(self.token.as_ref().unwrap().token_secret.clone())
    }
}

impl OAuth2Authentication {
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    async fn token_url(&mut self) -> Result<TokenUrl, Box<dyn std::error::Error>> {
        match &self.token_url {
            Some(url) => Ok(url.clone()),
            None => {
                let client = reqwest::Client::new();
                let metadata = ProviderMetadata::discover(&self.params.issuer_url, &client).await?;
                if let Some(token_endpoint) = metadata.token_endpoint {
                    self.token_url = Some(token_endpoint.clone());
                    Ok(token_endpoint)
                } else {
                    Err(Box::from("token url not exists"))
                }
            }
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    async fn fetch_token(&mut self) -> Result<BasicTokenResponse, Box<dyn std::error::Error>> {
        let token_url = self.token_url().await.map_err(|e| {
            AuthenticationError::Retriable(format!(
                "failed to discover OAuth2 token endpoint for issuer [{}]: {e}",
                self.params.issuer_url
            ))
        })?;

        let private_params = self
            .private_params
            .as_ref()
            .expect("oauth2 provider is uninitialized");

        let issuer_url = if let Some(url) = private_params.issuer_url.as_ref() {
            url.as_str()
        } else {
            self.params.issuer_url.as_str()
        };

        let client = BasicClient::new(ClientId::new(private_params.client_id.clone()))
            .set_client_secret(ClientSecret::new(private_params.client_secret.clone()))
            .set_auth_uri(AuthUrl::from_url(Url::parse(issuer_url)?))
            .set_token_uri(token_url)
            .set_auth_type(RequestBody);

        let mut request = client.exchange_client_credentials();

        if let Some(audience) = &self.params.audience {
            request = request.add_extra_param("audience", audience.clone());
        }

        if let Some(scope) = &self.params.scope {
            request = request.add_scope(Scope::new(scope.clone()));
        }

        let client = reqwest::Client::new();
        // kept here, because the errors of `request_async` do not have it
        let status = Arc::new(OnceLock::new());
        let send = |request: HttpRequest| {
            let (client, status) = (client.clone(), status.clone());
            async move {
                let response = client.call(request).await;
                if let Ok(response) = &response {
                    let _ = status.set(response.status());
                }
                response
            }
        };
        let token = request.request_async(&send).await.map_err(|e| {
            let status = status.get();
            let is_refusal = match (&e, status) {
                (RequestTokenError::ServerResponse(answer), Some(status)) => {
                    is_refusal(*status, answer.error())
                }
                _ => false,
            };
            let reason = match e {
                // the rest is the whole answer, which can have the token
                RequestTokenError::Parse(e, _) => format!("unexpected answer: {e}"),
                e => format!("{e:?}"),
            };
            let error_message = format!(
                "token endpoint request failed for issuer [{}] (audience={:?}, scope={:?}, status={status:?}): {reason}",
                self.params.issuer_url, self.params.audience, self.params.scope
            );
            if is_refusal {
                AuthenticationError::Custom(error_message)
            } else {
                AuthenticationError::Retriable(error_message)
            }
        })?;
        debug!("Got a new oauth2 token for [{}]", self.params);
        Ok(token)
    }
}

/// Whether the login server refuses the request itself, for example the client or its secret, so
/// that the same request fails again. Everything else can be temporary, also a 401 without a code of
/// OAuth2: it can come from a gateway in front of the server, which can use `error` for the text of
/// the status.
fn is_refusal(status: StatusCode, error: &BasicErrorResponseType) -> bool {
    let refused = match error {
        // not in the standard for this request, but the answer of Auth0 to a wrong secret
        BasicErrorResponseType::Extension(code) => code == "access_denied",
        _ => true,
    };
    refused && status.is_client_error() && status != StatusCode::TOO_MANY_REQUESTS
}

#[cfg(test)]
mod tests {
    use oauth2::{reqwest, TokenUrl};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    use crate::{
        authentication::{
            oauth2::{OAuth2Authentication, OAuth2Params, OAuth2PrivateParams, ProviderMetadata},
            Authentication,
        },
        error::{AuthenticationError, ConnectionError},
    };

    #[test]
    fn parse_data_url() {
        let params = OAuth2Params {
            issuer_url: "".to_string(),
            credentials_url: "data:application/json;base64,eyJjbGllbnRfaWQiOiJjbGllbnQtaWQiLCJjbGllbnRfc2VjcmV0IjoiY2xpZW50LXNlY3JldCJ9Cg==".to_string(),
            audience: None,
            scope: None,
        };
        let private_params = params.read_private_params().unwrap();
        assert_eq!(private_params.client_id, "client-id");
        assert_eq!(private_params.client_secret, "client-secret");
        assert_eq!(private_params.client_email, None);
        assert_eq!(private_params.issuer_url, None);
    }

    /// Discovers `<server><path>` on a local server that answers one request with `status` and
    /// `body`, where `{server}` is the address of the server. Returns the requested path and the
    /// token endpoint.
    async fn discover(
        path: &str,
        status: &str,
        body: &str,
    ) -> (String, Result<Option<String>, String>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = format!("http://{}", listener.local_addr().unwrap());
        let body = body.replace("{server}", &server);
        let response = format!(
            "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        let serve = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            socket.write_all(response.as_bytes()).await.unwrap();
            let request = String::from_utf8(request).unwrap();
            request.split_whitespace().nth(1).unwrap().to_owned()
        };

        let issuer_url = format!("{server}{path}");
        let client = reqwest::Client::new();
        let (requested, metadata) =
            tokio::join!(serve, ProviderMetadata::discover(&issuer_url, &client));
        let token_endpoint = metadata
            .map(|m| m.token_endpoint.map(|url| url.replace(&server, "")))
            .map_err(|e| e.to_string());
        (requested, token_endpoint)
    }

    #[tokio::test]
    async fn discovers_the_token_endpoint() {
        const PATH: &str = "/.well-known/openid-configuration";
        let found = Ok(Some("/oauth/token".to_string()));

        // the trailing slash of the issuer makes no difference
        for issuer in ["", "/"] {
            for reported in ["{server}", "{server}/"] {
                let body = format!(
                    r#"{{"issuer":"{reported}","token_endpoint":"{{server}}/oauth/token","jwks_uri":"{{server}}/jwks"}}"#
                );
                let result = discover(issuer, "200 OK", &body).await;
                assert_eq!(result, (PATH.to_string(), found.clone()));
            }
        }

        let body = r#"{"issuer":"{server}/realm","token_endpoint":"{server}/oauth/token"}"#;
        let result = discover("/realm", "200 OK", body).await;
        assert_eq!(result, (format!("/realm{PATH}"), found));

        let (_, result) = discover("/", "200 OK", r#"{"issuer":"{server}/"}"#).await;
        assert_eq!(result, Ok(None));
    }

    /// An OAuth2 server, which also collects the target and the form of each request. `token` gets
    /// the number of the request for a token, from 0, and returns the status and the body of the
    /// answer.
    async fn serve_logins(
        listener: TcpListener,
        requests: &mut Vec<(String, String)>,
        token: impl Fn(usize) -> (&'static str, &'static str),
    ) {
        let server = format!("http://{}", listener.local_addr().unwrap());
        let discovery =
            format!(r#"{{"issuer":"{server}","token_endpoint":"{server}/oauth/token"}}"#);
        let mut tokens = 0;
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = String::new();
            while !request.ends_with("\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap().into());
            }
            let length = request
                .lines()
                .find_map(|l| l.strip_prefix("content-length: "))
                .map_or(0, |l| l.parse().unwrap());
            let mut form = vec![0; length];
            socket.read_exact(&mut form).await.unwrap();

            let target = request.split(" HTTP").next().unwrap().to_string();
            let (status, body) = if target.starts_with("GET") {
                ("200 OK", discovery.as_str())
            } else {
                tokens += 1;
                token(tokens - 1)
            };
            requests.push((target, String::from_utf8(form).unwrap()));
            let response = format!(
                "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        }
    }

    /// Expires at once, so that each connection needs a new token.
    const TOKEN: (&str, &str) = (
        "200 OK",
        r#"{"access_token":"the-token","token_type":"bearer","expires_in":0}"#,
    );

    fn login_at(listener: &TcpListener) -> OAuth2Params {
        OAuth2Params {
            issuer_url: format!("http://{}", listener.local_addr().unwrap()),
            credentials_url: "data:application/json;base64,eyJjbGllbnRfaWQiOiJpZCIsImNsaWVudF9zZWNyZXQiOiJzZWNyZXQifQ==".to_string(),
            audience: Some("pulsar".to_string()),
            scope: None,
        }
    }

    #[tokio::test]
    async fn logs_in_at_the_discovered_token_endpoint() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut auth = OAuth2Authentication::client_credentials(login_at(&listener));

        let mut requests = Vec::new();
        let logins = async {
            auth.initialize().await.unwrap();
            for _ in 0..3 {
                assert_eq!(auth.auth_data().await.unwrap(), b"the-token");
            }
        };
        tokio::select! {
            () = serve_logins(listener, &mut requests, |number| match number {
                0 => TOKEN,
                // it does not say how long the token is valid
                _ => ("200 OK", r#"{"access_token":"the-token","token_type":"bearer"}"#),
            }) => {}
            () = logins => {}
        }

        let targets: Vec<_> = requests.iter().map(|(target, _)| target.as_str()).collect();
        assert_eq!(
            targets,
            [
                "GET /.well-known/openid-configuration",
                "POST /oauth/token",
                "POST /oauth/token",
                "POST /oauth/token"
            ],
            "the endpoint is discovered once, and every token comes from it"
        );
        let mut form: Vec<_> = requests[1].1.split('&').collect();
        form.sort_unstable();
        assert_eq!(
            form,
            [
                "audience=pulsar",
                "client_id=id",
                "client_secret=secret",
                "grant_type=client_credentials"
            ]
        );
    }

    #[tokio::test]
    async fn rejects_an_invalid_discovery_document() {
        let body = r#"{"issuer":"https://other.example/","token_endpoint":"{server}/token"}"#;
        let (_, result) = discover("/", "200 OK", body).await;
        assert!(result.unwrap_err().contains("unexpected issuer"));

        let (_, result) = discover("/", "200 OK", "<html>").await;
        assert!(result.is_err());

        let body = r#"{"issuer":"{server}/","token_endpoint":"{server}/token"}"#;
        let (_, result) = discover("/", "500 Internal Server Error", body).await;
        assert!(result.unwrap_err().contains("500"));
    }

    /// The server accepts the connection and stays silent, so that nothing but a time limit ends
    /// the wait.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_login_server_that_never_answers_does_not_block_the_creation_of_a_client() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let build = crate::Pulsar::builder("pulsar://127.0.0.1:6650", crate::TokioExecutor)
            .with_auth_provider(OAuth2Authentication::client_credentials(login_at(
                &listener,
            )))
            .with_connection_retry_options(crate::ConnectionRetryOptions {
                connection_timeout: std::time::Duration::from_millis(500),
                max_retries: 0,
                ..Default::default()
            })
            .with_operation_retry_options(crate::OperationRetryOptions {
                operation_timeout: std::time::Duration::from_millis(500),
                ..Default::default()
            })
            .build();
        let built = tokio::time::timeout(std::time::Duration::from_secs(5), build).await;
        assert!(built.expect("still waiting for the login server").is_err());
    }

    #[tokio::test]
    async fn a_refused_login_is_final_and_a_problem_of_the_login_server_is_not() {
        let refusal = r#"{"error":"invalid_client"}"#;
        let problem = r#"{"error":"temporarily_unavailable"}"#;
        let gateway = r#"{"status":404,"error":"Not Found","path":"/oauth/token"}"#;
        let wrong_secret = r#"{"error":"access_denied"}"#;
        let no_token_type = r#"{"access_token":"the-token"}"#;
        for (status, body, retriable) in [
            ("503 Service Unavailable", problem, true),
            ("503 Service Unavailable", "<html>", true),
            ("503 Service Unavailable", "", true),
            ("500 Internal Server Error", problem, true),
            ("429 Too Many Requests", problem, true),
            // the status alone says that it can pass, also with a code that is final for a 4xx
            ("429 Too Many Requests", refusal, true),
            ("503 Service Unavailable", refusal, true),
            ("404 Not Found", "<html>", true),
            ("404 Not Found", gateway, true),
            ("400 Bad Request", problem, true),
            ("403 Forbidden", "", true),
            ("200 OK", "<html>", true),
            ("200 OK", no_token_type, true),
            ("400 Bad Request", refusal, false),
            ("401 Unauthorized", refusal, false),
            ("401 Unauthorized", wrong_secret, false),
            ("401 Unauthorized", "<html>", true),
            ("403 Forbidden", refusal, false),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut auth = OAuth2Authentication::client_credentials(login_at(&listener));
            let login = async {
                auth.initialize().await.unwrap();
                auth.auth_data().await.unwrap_err()
            };
            let mut requests = Vec::new();
            let error = tokio::select! {
                () = serve_logins(listener, &mut requests, |_| (status, body)) => unreachable!(),
                error = login => error,
            };
            let error = ConnectionError::from(error);
            assert_eq!(
                error.establish_retryable(),
                retriable,
                "{status} {body}: {error}"
            );
            // the error goes to the log, also as the bytes of the answer
            let the_token = format!("{:?}", b"the-token");
            let secrets = ["the-token", the_token.trim_matches(['[', ']'])];
            assert!(
                !secrets.iter().any(|s| error.to_string().contains(s)),
                "{error}"
            );
        }
    }

    /// The broker closes the connection of a consumer, which then needs a new token. Returns the
    /// consumer and the broker.
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn consumer_that_needs_a_new_token(
        token: impl Fn(usize) -> (&'static str, &'static str) + Send + Sync + 'static,
    ) -> (
        crate::Consumer<Vec<u8>, crate::TokioExecutor>,
        crate::test_utils::FakeBroker,
    ) {
        use crate::test_utils::{Answer, FakeBroker};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let login = OAuth2Authentication::client_credentials(login_at(&listener));
        tokio::spawn(async move { serve_logins(listener, &mut Vec::new(), token).await });
        let broker = FakeBroker::start(|connection, command| match command.flow {
            Some(_) if connection == 0 => Answer::CloseConnection,
            _ => Answer::Usual,
        })
        .await;
        let client = crate::Pulsar::builder(&broker.url, crate::TokioExecutor)
            .with_auth_provider(login)
            .with_operation_retry_options(crate::OperationRetryOptions {
                retry_delay: std::time::Duration::from_millis(100),
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        let consumer = client.consumer().with_topic("topic");
        let consumer = consumer.with_subscription("sub").build().await.unwrap();
        (consumer, broker)
    }

    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_consumer_outlives_a_short_problem_of_the_login_server() {
        let (_consumer, broker) = consumer_that_needs_a_new_token(|number| match number {
            1 => ("503 Service Unavailable", r#"{"error":"server_error"}"#),
            2 => ("503 Service Unavailable", "<html>"),
            3 => ("401 Unauthorized", r#"{"error":"invalid_client"}"#),
            _ => TOKEN,
        })
        .await;
        let subscribed_again = async {
            while broker.commands(|c| c.subscribe.clone()).len() < 2 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(10), subscribed_again)
            .await
            .expect("the consumer did not come back");
    }

    /// It is time to renew the token, but the old one is valid for another hour. The first login can
    /// end at its limit, but the next one must not wait for the silent login server too.
    #[tokio::test]
    #[cfg(any(
        feature = "tokio-runtime",
        feature = "tokio-rustls-runtime-aws-lc-rs",
        feature = "tokio-rustls-runtime-ring"
    ))]
    async fn a_silent_login_server_does_not_block_a_client_with_a_valid_token() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let params = login_at(&listener);
        let now = std::time::Instant::now();
        let auth = OAuth2Authentication {
            private_params: Some(params.read_private_params().unwrap()),
            token_url: Some(TokenUrl::new(format!("{}/oauth/token", params.issuer_url)).unwrap()),
            token: Some(super::CachedToken {
                token_secret: b"the-token".to_vec(),
                expiring_at: now,
                expired_at: now + std::time::Duration::from_secs(3600),
            }),
            params,
        };
        let auth = crate::authentication::SharedAuthentication::new(
            Box::new(auth),
            std::time::Duration::from_millis(500),
            crate::TokioExecutor,
        );
        let _ = auth.auth_data().await;
        let login = auth.auth_data().await;
        let login = login.expect("the client does not use its valid token");
        assert_eq!(login.data, b"the-token");
    }

    /// The token expires during the pause after a renewal that did not work.
    #[tokio::test]
    async fn a_token_that_expires_during_the_pause_is_not_used() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let params = login_at(&listener);
        // nobody listens there any more
        drop(listener);
        let now = std::time::Instant::now();
        let mut auth = OAuth2Authentication {
            private_params: Some(params.read_private_params().unwrap()),
            token_url: Some(TokenUrl::new(format!("{}/oauth/token", params.issuer_url)).unwrap()),
            token: Some(super::CachedToken {
                token_secret: b"the-token".to_vec(),
                expiring_at: now,
                expired_at: now + std::time::Duration::from_secs(3600),
            }),
            params,
        };
        assert_eq!(auth.auth_data().await.unwrap(), b"the-token");

        auth.token.as_mut().unwrap().expired_at = now;
        assert!(auth.auth_data().await.is_err());
    }

    /// As `AuthenticationOAuth2` of Java 4.0, the client asks for a new token after 90 % of the time.
    /// If it gets none, it goes on with the old one until that expires.
    #[tokio::test]
    async fn a_token_is_used_again_until_it_is_time_to_renew_it() {
        const HOUR: (&str, &str) = (
            "200 OK",
            r#"{"access_token":"the-token","token_type":"bearer","expires_in":3600}"#,
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut auth = OAuth2Authentication {
            params: login_at(&listener),
            private_params: None,
            token_url: None,
            token: None,
        };
        let mut requests = Vec::new();
        let logins = async {
            auth.initialize().await.unwrap();
            for _ in 0..3 {
                assert_eq!(auth.auth_data().await.unwrap(), b"the-token");
            }
            // 55 minutes later
            let token = auth.token.as_mut().unwrap();
            token.expiring_at -= std::time::Duration::from_secs(55 * 60);
            token.expired_at -= std::time::Duration::from_secs(55 * 60);
            let old = auth.auth_data().await;
            assert_eq!(old.expect("the old token is still valid"), b"the-token");
        };
        tokio::select! {
            () = serve_logins(listener, &mut requests, |number| match number {
                0 => HOUR,
                _ => ("503 Service Unavailable", ""),
            }) => {}
            () = logins => {}
        }
        // the discovery, the first token, and the attempt to renew it
        assert_eq!(requests.len(), 3, "{requests:?}");
    }

    /// Some servers send the largest number that they can for a token that does not expire.
    #[test]
    fn a_token_that_is_valid_for_a_very_long_time_does_not_panic() {
        let answer = format!(
            r#"{{"access_token":"the-token","token_type":"bearer","expires_in":{}}}"#,
            i64::MAX
        );
        let answer: super::BasicTokenResponse = serde_json::from_str(&answer).unwrap();
        assert!(!super::CachedToken::from(answer).is_expiring());
    }

    #[tokio::test]
    async fn auth_data_returns_retriable_error() {
        let params = OAuth2Params {
            issuer_url: "http://issuer.example".to_string(),
            credentials_url: "data:application/json;base64,eyJjbGllbnRfaWQiOiJpZCIsImNsaWVudF9zZWNyZXQiOiJzZWNyZXQifQ==".to_string(),
            audience: None,
            scope: None,
        };

        let private_params = OAuth2PrivateParams {
            client_id: "id".to_string(),
            client_secret: "secret".to_string(),
            client_email: None,
            issuer_url: None,
        };

        let assert_retriable_error = |err| match err {
            AuthenticationError::Retriable(_) => {
                let err: ConnectionError = err.into();
                assert!(err.establish_retryable());
            }
            other => panic!("expected retriable error, got {other:?}"),
        };

        let mut auth = OAuth2Authentication {
            params: params.clone(),
            private_params: Some(private_params.clone()),
            token_url: None, // token_url is not set to trigger discovery
            token: None,
        };
        assert_retriable_error(auth.auth_data().await.unwrap_err());

        let token_url = TokenUrl::new("http://127.0.0.1:1/token".to_string()).unwrap();

        let mut auth = OAuth2Authentication {
            params,
            private_params: Some(private_params),
            token_url: Some(token_url),
            token: None,
        };
        assert_retriable_error(auth.auth_data().await.unwrap_err());
    }
}
