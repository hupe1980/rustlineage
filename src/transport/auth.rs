//! HTTP authentication: a static API key, or a token from a JWT or OAuth2 token endpoint.

use crate::error::excerpt;
use crate::{Error, Result};
use secrecy::{ExposeSecret, SecretString};
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::Instant;

/// Bytes read from a token endpoint at most.
const MAX_TOKEN_RESPONSE: usize = 64 * 1024;

#[derive(Debug, Default)]
pub(crate) enum Auth {
    #[default]
    None,
    ApiKey(SecretString),
    Token(Box<TokenProvider>),
}

impl Auth {
    /// The bearer token to send, fetching or refreshing it when needed.
    pub(crate) async fn bearer(&self, http: &reqwest::Client) -> Result<Option<SecretString>> {
        match self {
            Self::None => Ok(None),
            Self::ApiKey(key) => Ok(Some(key.clone())),
            Self::Token(provider) => provider.token(http).await.map(Some),
        }
    }

    pub(crate) fn is_some(&self) -> bool {
        !matches!(self, Self::None)
    }

    /// Long-lived secrets to scrub from any text we keep.
    pub(crate) fn secrets(&self) -> Vec<&str> {
        match self {
            Self::None => vec![],
            Self::ApiKey(key) => vec![key.expose_secret()],
            Self::Token(provider) => match &provider.grant {
                Grant::Jwt { api_key, .. } => vec![api_key.expose_secret()],
                Grant::OAuth2 { client_secret, .. } => vec![client_secret.expose_secret()],
            },
        }
    }
}

#[derive(Debug)]
pub(crate) enum Grant {
    /// Exchange an API key for a JWT (form `grant_type`, `response_type`, `apikey`).
    Jwt {
        api_key: SecretString,
        grant_type: String,
        response_type: String,
    },
    /// OAuth2 client credentials.
    OAuth2 {
        client_id: String,
        client_secret: SecretString,
        scope: Option<String>,
        in_body: bool,
    },
}

#[derive(Debug)]
pub(crate) struct TokenProvider {
    pub(crate) endpoint: String,
    pub(crate) grant: Grant,
    pub(crate) token_fields: Vec<String>,
    pub(crate) expires_in_field: String,
    pub(crate) refresh_buffer: Duration,
    cache: Mutex<Option<(SecretString, Instant)>>,
}

impl TokenProvider {
    pub(crate) fn new(endpoint: String, grant: Grant) -> Self {
        Self {
            endpoint,
            grant,
            token_fields: vec!["token".into(), "access_token".into()],
            expires_in_field: "expires_in".into(),
            refresh_buffer: Duration::from_secs(120),
            cache: Mutex::new(None),
        }
    }

    async fn token(&self, http: &reqwest::Client) -> Result<SecretString> {
        let mut cache = self.cache.lock().await;
        if let Some((token, refresh_at)) = &*cache
            && Instant::now() < *refresh_at
        {
            return Ok(token.clone());
        }
        let (token, lifetime) = self.fetch(http).await?;
        let refresh_at = Instant::now() + lifetime.saturating_sub(self.refresh_buffer);
        *cache = Some((token.clone(), refresh_at));
        Ok(token)
    }

    async fn fetch(&self, http: &reqwest::Client) -> Result<(SecretString, Duration)> {
        let request = http.post(&self.endpoint).timeout(Duration::from_secs(10));
        let request = match &self.grant {
            Grant::Jwt {
                api_key,
                grant_type,
                response_type,
            } => request.form(&[
                ("grant_type", grant_type.as_str()),
                ("response_type", response_type.as_str()),
                ("apikey", api_key.expose_secret()),
            ]),
            Grant::OAuth2 {
                client_id,
                client_secret,
                scope,
                in_body,
            } => {
                let mut form = vec![("grant_type", "client_credentials")];
                if let Some(scope) = scope {
                    form.push(("scope", scope));
                }
                if *in_body {
                    form.push(("client_id", client_id));
                    form.push(("client_secret", client_secret.expose_secret()));
                    request.form(&form)
                } else {
                    request
                        .basic_auth(client_id, Some(client_secret.expose_secret()))
                        .form(&form)
                }
            }
        };
        let secrets = match &self.grant {
            Grant::Jwt { api_key, .. } => [api_key.expose_secret()],
            Grant::OAuth2 { client_secret, .. } => [client_secret.expose_secret()],
        };
        let mut response = request.send().await.map_err(|e| {
            Error::retryable(format!(
                "cannot reach the token endpoint: {}",
                e.without_url()
            ))
        })?;
        let status = response.status();
        let body = read_capped(&mut response, MAX_TOKEN_RESPONSE).await;
        if !status.is_success() {
            return Err(Error::Transport {
                message: format!(
                    "token endpoint answered HTTP {}: {}",
                    status.as_u16(),
                    excerpt(&body, &secrets)
                ),
                retryable: status.is_server_error() || status.as_u16() == 429,
                retry_after: None,
            });
        }
        let json: serde_json::Value = serde_json::from_slice(&body).map_err(|_| {
            Error::permanent("token endpoint answered with something other than JSON")
        })?;
        let token = self
            .token_fields
            .iter()
            .find_map(|field| json.get(field).and_then(|v| v.as_str()))
            .ok_or_else(|| {
                Error::permanent(format!(
                    "token endpoint response has none of {:?}",
                    self.token_fields
                ))
            })?;
        let lifetime = match json.get(&self.expires_in_field) {
            Some(serde_json::Value::Number(n)) => n.as_f64(),
            Some(serde_json::Value::String(s)) => s.parse().ok(),
            _ => None,
        }
        .filter(|s| s.is_finite() && *s > 0.0)
        .map_or(Duration::from_secs(300), Duration::from_secs_f64);
        Ok((SecretString::from(token.to_owned()), lifetime))
    }
}

/// At most `limit` bytes of the body.
pub(crate) async fn read_capped(response: &mut reqwest::Response, limit: usize) -> Vec<u8> {
    let mut body = Vec::new();
    while body.len() <= limit {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                body.extend_from_slice(&chunk[..chunk.len().min(limit + 1 - body.len())])
            }
            _ => break,
        }
    }
    body
}
