//! HTTP transport: `POST {url}/{endpoint}` with JSON, the way Marquez and every OpenLineage
//! backend expect it.

use super::auth::{Auth, Grant, TokenProvider, read_capped};
use crate::config::{self, lenient_f64};
use crate::error::{MAX_EXCERPT, excerpt};
use crate::{Error, Event, Result, Transport};
use reqwest::header::{
    AUTHORIZATION, CONTENT_ENCODING, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue, RETRY_AFTER,
};
use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::io::Write;
use std::time::Duration;

/// Statuses retried when the configuration names no `status_forcelist`.
const RETRY_STATUSES: [u16; 6] = [408, 429, 500, 502, 503, 504];

/// Posts events to an OpenLineage HTTP endpoint.
///
/// ```
/// # fn main() -> rustlineage::Result<()> {
/// use rustlineage::HttpTransport;
/// let http = HttpTransport::builder("https://lineage.example.com").api_key("secret").gzip().build()?;
/// # Ok(()) }
/// ```
pub struct HttpTransport {
    http: reqwest::Client,
    url: reqwest::Url,
    auth: Auth,
    gzip: bool,
    headers: HeaderMap,
    retry_statuses: Vec<u16>,
}

impl std::fmt::Debug for HttpTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpTransport")
            .field("url", &config::redact_url(self.url.as_str()))
            .field("auth", &self.auth.is_some())
            .field("gzip", &self.gzip)
            .field("headers", &self.headers.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl HttpTransport {
    /// Start building a transport for the backend at `url`.
    pub fn builder(url: impl Into<String>) -> HttpTransportBuilder {
        HttpTransportBuilder {
            url: url.into(),
            endpoint: "api/v1/lineage".into(),
            timeout: Duration::from_secs(5),
            auth: Auth::None,
            gzip: false,
            headers: Vec::new(),
            ca_cert: None,
            identity: None,
            retry_statuses: RETRY_STATUSES.to_vec(),
        }
    }
}

#[async_trait::async_trait]
impl Transport for HttpTransport {
    async fn send(&self, event: &Event) -> Result<()> {
        let mut body = super::to_json(event)?;
        let mut request = self
            .http
            .post(self.url.clone())
            .header(CONTENT_TYPE, "application/json");
        if let Some(token) = self.auth.bearer(&self.http).await? {
            request = request.header(AUTHORIZATION, format!("Bearer {}", token.expose_secret()));
        }
        if self.gzip {
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::new(3));
            encoder.write_all(&body)?;
            body = encoder.finish()?;
            request = request.header(CONTENT_ENCODING, "gzip");
        }
        let request = request.headers(self.headers.clone()).body(body);
        let mut response = request.send().await.map_err(|e| {
            let host = self.url.host_str().unwrap_or_default();
            Error::retryable(format!(
                "cannot reach the lineage backend at {host}: {}",
                chain(&e.without_url())
            ))
        })?;
        let status = response.status().as_u16();
        if response.status().is_success() {
            return Ok(());
        }
        let retry_after = response
            .headers()
            .get(RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(parse_retry_after);
        let body = read_capped(&mut response, MAX_EXCERPT).await;
        Err(Error::Http {
            status,
            body: excerpt(&body, &self.auth.secrets()),
            retryable: self.retry_statuses.contains(&status),
            retry_after,
        })
    }
}

fn chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        source = cause.source();
    }
    text
}

/// `Retry-After` as seconds or an HTTP date.
fn parse_retry_after(value: &str) -> Option<Duration> {
    if let Ok(seconds) = value.trim().parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    let at = jiff::fmt::rfc2822::DateTimeParser::new()
        .parse_timestamp(value)
        .ok()?;
    Some(Duration::try_from(at.duration_since(jiff::Timestamp::now())).unwrap_or(Duration::ZERO))
}

/// Builds an [`HttpTransport`].
///
/// ```
/// # fn main() -> rustlineage::Result<()> {
/// use rustlineage::HttpTransport;
/// use std::time::Duration;
///
/// let http = HttpTransport::builder("https://lineage.example.com")
///     .endpoint("api/v1/lineage")
///     .timeout(Duration::from_secs(10))
///     .oauth2("client-id", "client-secret", "https://idp.example.com/oauth2/token")
///     .header("X-Tenant", "acme")
///     .gzip()
///     .build()?;
/// # Ok(()) }
/// ```
pub struct HttpTransportBuilder {
    url: String,
    endpoint: String,
    timeout: Duration,
    auth: Auth,
    gzip: bool,
    headers: Vec<(String, SecretString)>,
    ca_cert: Option<Vec<u8>>,
    identity: Option<Vec<u8>>,
    retry_statuses: Vec<u16>,
}

impl std::fmt::Debug for HttpTransportBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpTransportBuilder")
            .field("url", &config::redact_url(&self.url))
            .field("endpoint", &self.endpoint)
            .field("auth", &self.auth.is_some())
            .finish_non_exhaustive()
    }
}

impl HttpTransportBuilder {
    /// Path joined to the URL (default `api/v1/lineage`).
    pub fn endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.endpoint = endpoint.into();
        self
    }

    /// Timeout of one request (default 5 s).
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Send `Authorization: Bearer {key}`.
    pub fn api_key(self, key: impl Into<String>) -> Self {
        self.api_key_secret(SecretString::from(key.into()))
    }

    pub(crate) fn api_key_secret(mut self, key: SecretString) -> Self {
        self.auth = Auth::ApiKey(key);
        self
    }

    /// Exchange `api_key` for a JWT at `token_endpoint`, refreshed before it expires.
    pub fn jwt(mut self, api_key: impl Into<String>, token_endpoint: impl Into<String>) -> Self {
        let grant = Grant::Jwt {
            api_key: SecretString::from(api_key.into()),
            grant_type: "urn:ietf:params:oauth:grant-type:jwt-bearer".into(),
            response_type: "token".into(),
        };
        self.auth = Auth::Token(Box::new(TokenProvider::new(token_endpoint.into(), grant)));
        self
    }

    /// OAuth2 client credentials at `token_endpoint`, refreshed before they expire.
    pub fn oauth2(
        mut self,
        client_id: impl Into<String>,
        client_secret: impl Into<String>,
        token_endpoint: impl Into<String>,
    ) -> Self {
        let grant = Grant::OAuth2 {
            client_id: client_id.into(),
            client_secret: SecretString::from(client_secret.into()),
            scope: None,
            in_body: false,
        };
        self.auth = Auth::Token(Box::new(TokenProvider::new(token_endpoint.into(), grant)));
        self
    }

    /// Compress request bodies with gzip.
    pub fn gzip(mut self) -> Self {
        self.gzip = true;
        self
    }

    /// An extra header; it may override `Content-Type` and `Authorization`. Values are
    /// treated as secrets.
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers
            .push((name.into(), SecretString::from(value.into())));
        self
    }

    /// Trust this PEM certificate authority in addition to the system's roots.
    pub fn ca_cert_pem(mut self, pem: impl Into<Vec<u8>>) -> Self {
        self.ca_cert = Some(pem.into());
        self
    }

    /// Present this PEM certificate and private key (concatenated) to the backend.
    pub fn client_identity_pem(mut self, pem: impl Into<Vec<u8>>) -> Self {
        self.identity = Some(pem.into());
        self
    }

    /// The transport.
    ///
    /// # Errors
    ///
    /// [`Error::Config`](crate::Error::Config) when the URL is not an absolute http(s) URL with a
    /// host, a certificate or key does not parse, or a custom header is invalid.
    pub fn build(self) -> Result<HttpTransport> {
        let base = reqwest::Url::parse(&self.url)
            .ok()
            .filter(|u| u.has_host() && matches!(u.scheme(), "http" | "https"))
            .ok_or_else(|| {
                Error::config(
                    "code",
                    "url",
                    "expected an http:// or https:// URL with a host",
                )
            })?;
        let url = base
            .join(&self.endpoint)
            .map_err(|e| Error::config("code", "endpoint", e.to_string()))?;
        let mut http = reqwest::Client::builder()
            .timeout(self.timeout)
            .user_agent(concat!("rustlineage/", env!("CARGO_PKG_VERSION")))
            // A redirected POST turns into a GET and the event is lost; report the 3xx instead.
            .redirect(reqwest::redirect::Policy::none());
        if let Some(pem) = &self.ca_cert {
            let certs = reqwest::Certificate::from_pem_bundle(pem)
                .map_err(|e| Error::config("code", "sslContext.caCertPath", e.to_string()))?;
            if certs.is_empty() {
                return Err(Error::config(
                    "code",
                    "sslContext.caCertPath",
                    "holds no PEM certificate (-----BEGIN CERTIFICATE-----)",
                ));
            }
            for cert in certs {
                http = http.add_root_certificate(cert);
            }
        }
        if let Some(pem) = &self.identity {
            let identity = reqwest::Identity::from_pem(pem)
                .map_err(|e| Error::config("code", "sslContext.clientCertPath", e.to_string()))?;
            http = http.identity(identity);
        }
        let mut headers = HeaderMap::new();
        for (name, value) in &self.headers {
            let name = HeaderName::try_from(name.as_str()).map_err(|_| {
                Error::config(
                    "code",
                    "custom_headers",
                    format!("invalid header name {name:?}"),
                )
            })?;
            let mut value = HeaderValue::try_from(value.expose_secret()).map_err(|_| {
                Error::config(
                    "code",
                    "custom_headers",
                    format!("invalid value for header {name}"),
                )
            })?;
            value.set_sensitive(true);
            headers.insert(name, value);
        }
        let loopback = matches!(url.host(), Some(url::Host::Ipv4(ip)) if ip.is_loopback())
            || matches!(url.host(), Some(url::Host::Ipv6(ip)) if ip.is_loopback())
            || url.host_str() == Some("localhost");
        if url.scheme() == "http" && !loopback && (self.auth.is_some() || !headers.is_empty()) {
            tracing::warn!(
                host = url.host_str().unwrap_or_default(),
                "sending lineage credentials over plain HTTP; use https://"
            );
        }
        Ok(HttpTransport {
            http: http
                .build()
                .map_err(|e| Error::config("code", "transport", e.to_string()))?,
            url,
            auth: self.auth,
            gzip: self.gzip,
            headers,
            retry_statuses: self.retry_statuses,
        })
    }
}

/// The `http` transport section of `openlineage.yml`.
#[derive(Deserialize)]
struct HttpConfig {
    url: String,
    #[serde(default)]
    endpoint: Option<String>,
    #[serde(default, deserialize_with = "lenient_f64")]
    timeout: Option<f64>,
    #[serde(default)]
    verify: Option<bool>,
    #[serde(default)]
    auth: Option<AuthConfig>,
    #[serde(default)]
    compression: Option<String>,
    #[serde(default)]
    custom_headers: BTreeMap<String, serde_json::Value>,
    #[serde(default)]
    retry: Option<serde_json::Value>,
    #[serde(default, alias = "ssl_context", alias = "sslcontext")]
    #[serde(rename = "sslContext")]
    ssl_context: Option<SslContext>,
    #[serde(default)]
    max_queue_size: Option<serde_json::Value>,
    #[serde(default)]
    max_concurrent_requests: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct SslContext {
    #[serde(default, alias = "ca_cert_path", alias = "cacertpath")]
    #[serde(rename = "caCertPath")]
    ca_cert_path: Option<String>,
    #[serde(default, alias = "client_cert_path", alias = "clientcertpath")]
    #[serde(rename = "clientCertPath")]
    client_cert_path: Option<String>,
    #[serde(default, alias = "client_key_path", alias = "clientkeypath")]
    #[serde(rename = "clientKeyPath")]
    client_key_path: Option<String>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum AuthConfig {
    ApiKey {
        #[serde(default, alias = "apikey", alias = "api_key", rename = "apiKey")]
        api_key: Option<String>,
    },
    Jwt {
        #[serde(default, alias = "apikey", alias = "api_key", rename = "apiKey")]
        api_key: Option<String>,
        #[serde(
            alias = "token_endpoint",
            alias = "tokenendpoint",
            rename = "tokenEndpoint"
        )]
        token_endpoint: String,
        #[serde(
            default,
            alias = "token_fields",
            alias = "tokenfields",
            rename = "tokenFields"
        )]
        token_fields: Option<Vec<String>>,
        #[serde(
            default,
            alias = "expires_in_field",
            alias = "expiresinfield",
            rename = "expiresInField"
        )]
        expires_in_field: Option<String>,
        #[serde(
            default,
            alias = "grant_type",
            alias = "granttype",
            rename = "grantType"
        )]
        grant_type: Option<String>,
        #[serde(
            default,
            alias = "response_type",
            alias = "responsetype",
            rename = "responseType"
        )]
        response_type: Option<String>,
        #[serde(default, deserialize_with = "lenient_f64")]
        #[serde(
            alias = "token_refresh_buffer",
            alias = "tokenrefreshbuffer",
            rename = "tokenRefreshBuffer"
        )]
        token_refresh_buffer: Option<f64>,
    },
    Oauth2 {
        #[serde(alias = "client_id", alias = "clientid", rename = "clientId")]
        client_id: String,
        #[serde(
            alias = "client_secret",
            alias = "clientsecret",
            rename = "clientSecret"
        )]
        client_secret: String,
        #[serde(
            alias = "token_endpoint",
            alias = "tokenendpoint",
            rename = "tokenEndpoint"
        )]
        token_endpoint: String,
        #[serde(default)]
        scope: Option<String>,
        #[serde(
            default,
            alias = "client_auth_method",
            alias = "clientauthmethod",
            rename = "clientAuthMethod"
        )]
        client_auth_method: Option<String>,
    },
}

/// The retry part of an `http` section, mapped onto the client's policy.
#[derive(Deserialize, Default)]
pub(crate) struct RetryConfig {
    #[serde(default, deserialize_with = "lenient_f64")]
    pub(crate) total: Option<f64>,
    #[serde(default, deserialize_with = "lenient_f64")]
    pub(crate) backoff_factor: Option<f64>,
    #[serde(default)]
    pub(crate) status_forcelist: Option<Vec<u16>>,
}

/// Build the transport from an `http` (or `async_http`) section.
pub(crate) fn from_config(
    value: &serde_json::Value,
    origin: &str,
    key: &str,
) -> Result<(HttpTransport, Option<RetryConfig>)> {
    let cfg: HttpConfig = config::parse(value, origin, key)?;
    if cfg.verify == Some(false) {
        return Err(Error::config(
            origin,
            &format!("{key}.verify"),
            "turning TLS verification off is not supported; trust a private CA with sslContext.caCertPath",
        ));
    }
    let mut builder = HttpTransport::builder(&cfg.url);
    if let Some(endpoint) = cfg.endpoint {
        builder = builder.endpoint(endpoint);
    }
    if let Some(timeout) = cfg.timeout.filter(|t| *t > 0.0) {
        builder = builder.timeout(Duration::from_secs_f64(timeout));
    }
    match cfg.compression.as_deref() {
        None => {}
        Some("gzip") => builder = builder.gzip(),
        Some(other) => {
            return Err(Error::config(
                origin,
                &format!("{key}.compression"),
                format!("unknown compression {other:?}; expected \"gzip\""),
            ));
        }
    }
    for (name, value) in cfg.custom_headers {
        let value = match value {
            serde_json::Value::String(s) => s,
            other => other.to_string(),
        };
        builder = builder.header(name, value);
    }
    builder.auth = match cfg.auth {
        None => Auth::None,
        Some(AuthConfig::ApiKey { api_key }) => match api_key.filter(|k| !k.is_empty()) {
            Some(key) => Auth::ApiKey(SecretString::from(key)),
            None => Auth::None,
        },
        Some(AuthConfig::Jwt {
            api_key,
            token_endpoint,
            token_fields,
            expires_in_field,
            grant_type,
            response_type,
            token_refresh_buffer,
        }) => {
            let grant = Grant::Jwt {
                api_key: SecretString::from(api_key.unwrap_or_default()),
                grant_type: grant_type
                    .unwrap_or_else(|| "urn:ietf:params:oauth:grant-type:jwt-bearer".into()),
                response_type: response_type.unwrap_or_else(|| "token".into()),
            };
            let mut provider = TokenProvider::new(token_endpoint, grant);
            provider.token_fields = token_fields.unwrap_or(provider.token_fields);
            provider.expires_in_field = expires_in_field.unwrap_or(provider.expires_in_field);
            if let Some(buffer) = token_refresh_buffer.filter(|b| *b >= 0.0) {
                provider.refresh_buffer = Duration::from_secs_f64(buffer);
            }
            Auth::Token(Box::new(provider))
        }
        Some(AuthConfig::Oauth2 {
            client_id,
            client_secret,
            token_endpoint,
            scope,
            client_auth_method,
        }) => {
            let in_body = match client_auth_method.as_deref() {
                None | Some("client_secret_basic") => false,
                Some("client_secret_post") => true,
                Some(other) => {
                    return Err(Error::config(
                        origin,
                        &format!("{key}.auth.clientAuthMethod"),
                        format!(
                            "unknown method {other:?}; expected client_secret_basic or client_secret_post"
                        ),
                    ));
                }
            };
            let grant = Grant::OAuth2 {
                client_id,
                client_secret: SecretString::from(client_secret),
                scope,
                in_body,
            };
            Auth::Token(Box::new(TokenProvider::new(token_endpoint, grant)))
        }
    };
    if let Some(ssl) = cfg.ssl_context {
        if let Some(path) = ssl.ca_cert_path {
            builder = builder.ca_cert_pem(read(
                origin,
                &format!("{key}.sslContext.caCertPath"),
                &path,
            )?);
        }
        match (ssl.client_cert_path, ssl.client_key_path) {
            (Some(cert), Some(pkey)) => {
                let mut pem = read(origin, &format!("{key}.sslContext.clientCertPath"), &cert)?;
                pem.extend(read(
                    origin,
                    &format!("{key}.sslContext.clientKeyPath"),
                    &pkey,
                )?);
                builder = builder.client_identity_pem(pem);
            }
            (None, None) => {}
            _ => {
                return Err(Error::config(
                    origin,
                    &format!("{key}.sslContext"),
                    "clientCertPath and clientKeyPath go together",
                ));
            }
        }
    }
    let retry = match cfg.retry {
        Some(value) => Some(config::parse::<RetryConfig>(
            &value,
            origin,
            &format!("{key}.retry"),
        )?),
        None => None,
    };
    if let Some(forcelist) = retry.as_ref().and_then(|r| r.status_forcelist.clone()) {
        builder.retry_statuses = [408, 429].into_iter().chain(forcelist).collect();
    }
    let _ = (cfg.max_queue_size, cfg.max_concurrent_requests);
    let transport = builder.build().map_err(|e| match e {
        Error::Config {
            key: k, message, ..
        } => Error::config(origin, &format!("{key}.{k}"), message),
        other => other,
    })?;
    Ok((transport, retry))
}

fn read(origin: &str, key: &str, path: &str) -> Result<Vec<u8>> {
    std::fs::read(path).map_err(|e| Error::config(origin, key, format!("cannot read {path}: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_after_seconds_and_dates() {
        assert_eq!(parse_retry_after("7"), Some(Duration::from_secs(7)));
        assert_eq!(
            parse_retry_after("Wed, 21 Oct 2015 07:28:00 GMT"),
            Some(Duration::ZERO)
        );
        assert_eq!(parse_retry_after("soon"), None);
    }

    #[test]
    fn endpoint_joins_like_python_urljoin() {
        let t = HttpTransport::builder("http://localhost:5000")
            .build()
            .unwrap();
        assert_eq!(t.url.as_str(), "http://localhost:5000/api/v1/lineage");
        let t = HttpTransport::builder("https://h.example/base/")
            .endpoint("events")
            .build()
            .unwrap();
        assert_eq!(t.url.as_str(), "https://h.example/base/events");
    }
}
