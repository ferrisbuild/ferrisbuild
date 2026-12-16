//! Authentication strategies for [`crate::SandboxClient`].

use std::fmt;
use std::time::{Duration, Instant};

use reqwest::StatusCode;
use serde_json::Value;
use tokio::sync::Mutex;

/// How [`crate::SandboxClient`] authenticates against FerrisBuild's HTTP API.
#[derive(Clone, Default)]
pub enum Auth {
    /// Open API without an `Authorization` header.
    #[default]
    None,
    /// Static bearer token sent verbatim on every request.
    Bearer(String),
    /// OAuth 2.0 `client_credentials` flow with token caching and single `401`
    /// refresh.
    ClientCredentials {
        token_url: String,
        client_id: String,
        client_secret: String,
    },
}

impl fmt::Debug for Auth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => f.write_str("Auth::None"),
            Self::Bearer(_) => f.write_str("Auth::Bearer([REDACTED])"),
            Self::ClientCredentials {
                token_url,
                client_id,
                ..
            } => f
                .debug_struct("Auth::ClientCredentials")
                .field("token_url", token_url)
                .field("client_id", client_id)
                .field("client_secret", &"[REDACTED]")
                .finish(),
        }
    }
}

/// Manages bearer token acquisition, caching, and single-retry `401` refresh.
pub(crate) struct TokenSource {
    auth: Auth,
    cached: Mutex<Option<(String, Instant)>>,
}

impl TokenSource {
    pub(crate) fn new(auth: Auth) -> Self {
        Self {
            auth,
            cached: Mutex::new(None),
        }
    }

    /// Sends `request` with the configured authentication; for
    /// [`Auth::ClientCredentials`], a `401` invalidates the cached token and
    /// retries once with a fresh one.
    pub(crate) async fn send(
        &self,
        http: &reqwest::Client,
        request: reqwest::RequestBuilder,
    ) -> anyhow::Result<reqwest::Response> {
        let again = request.try_clone();
        let used = self.token(http).await?;
        let response = apply_bearer(request, used.as_deref()).send().await?;
        if response.status() != StatusCode::UNAUTHORIZED {
            return Ok(response);
        }
        if !matches!(self.auth, Auth::ClientCredentials { .. }) {
            return Ok(response);
        }
        let (Some(used), Some(again)) = (used, again) else {
            return Ok(response);
        };
        {
            let mut cached = self.cached.lock().await;
            if cached.as_ref().is_some_and(|(token, _)| *token == used) {
                *cached = None;
            }
        }
        let fresh = self.token(http).await?;
        Ok(apply_bearer(again, fresh.as_deref()).send().await?)
    }

    async fn token(&self, http: &reqwest::Client) -> anyhow::Result<Option<String>> {
        match &self.auth {
            Auth::None => Ok(None),
            Auth::Bearer(token) => Ok(Some(token.clone())),
            Auth::ClientCredentials {
                token_url,
                client_id,
                client_secret,
            } => {
                let mut cached = self.cached.lock().await;
                if let Some((token, until)) = cached.as_ref() {
                    if Instant::now() < *until {
                        return Ok(Some(token.clone()));
                    }
                }
                let response = http
                    .post(token_url)
                    .form(&[
                        ("grant_type", "client_credentials"),
                        ("client_id", client_id.as_str()),
                        ("client_secret", client_secret.as_str()),
                    ])
                    .send()
                    .await?;
                anyhow::ensure!(
                    response.status().is_success(),
                    "token: {}",
                    response.status()
                );
                let body: Value = serde_json::from_slice(&response.bytes().await?)?;
                let token = body["access_token"]
                    .as_str()
                    .ok_or_else(|| anyhow::anyhow!("token: no access_token"))?
                    .to_string();
                let lifetime = body["expires_in"].as_u64().unwrap_or(60).saturating_sub(30);
                *cached = Some((
                    token.clone(),
                    Instant::now() + Duration::from_secs(lifetime),
                ));
                Ok(Some(token))
            }
        }
    }
}

fn apply_bearer(request: reqwest::RequestBuilder, token: Option<&str>) -> reqwest::RequestBuilder {
    match token {
        Some(token) => request.bearer_auth(token),
        None => request,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_debug_redacts_secrets() {
        let bearer = format!("{:?}", Auth::Bearer("ghp_secret_value".into()));
        assert!(!bearer.contains("ghp_secret_value"));
        assert!(bearer.contains("[REDACTED]"));

        let oidc = format!(
            "{:?}",
            Auth::ClientCredentials {
                token_url: "https://idp.example/token".into(),
                client_id: "runner".into(),
                client_secret: "very_secret".into(),
            }
        );
        assert!(!oidc.contains("very_secret"));
        assert!(oidc.contains("runner"));
        assert!(oidc.contains("[REDACTED]"));
    }
}
