//! Serves the BES UI bundle embedded in the binary.
//!
//! Content-hashed files under `assets/` are cached forever; everything else,
//! including the `index.html` fallback for client-side routes, is revalidated
//! on every load. Paths under `/api/` never fall back to the SPA.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{header, HeaderMap, HeaderValue, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::Router;
use include_dir::Dir;
use once_cell::sync::Lazy;

const API_PREFIX: &str = "/api/";
const HASHED_ASSETS_PREFIX: &str = "assets/";
const INDEX_HTML: &str = "index.html";
const IMMUTABLE_CACHE_CONTROL: &str = "public, max-age=31536000, immutable";
const REVALIDATE_CACHE_CONTROL: &str = "no-cache";

/// Placeholder in `ui/index.html` that the server replaces with the runtime
/// configuration the SPA reads at startup (the Keycloak login settings).
const ENV_CONFIG_MARKER: &str = r#"<script id="env-config" type="application/json">{}</script>"#;

/// Predicate reporting whether anonymous read-only public BES is enabled.
pub type PublicBesFn = Arc<dyn Fn() -> bool + Send + Sync>;

/// The static OIDC portion of `env-config`, read once from the environment.
static OIDC_ENV_CONFIG: Lazy<serde_json::Value> =
    Lazy::new(|| env_config(|name| rbe_core::env::var(name).ok(), false));

/// Hostnames served in anonymous public-only BES mode (`FERRIS_PUBLIC_BES_HOSTS`),
/// where internal OIDC login settings (`OIDC_ISSUER`, `OIDC_CLIENT_ID`) are omitted
/// from `index.html`.
static PUBLIC_BES_HOSTS: Lazy<Vec<String>> = Lazy::new(|| {
    parse_public_bes_hosts(&rbe_core::env::var("FERRIS_PUBLIC_BES_HOSTS").unwrap_or_default())
});

fn parse_public_bes_hosts(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(normalize_host)
        .filter(|host| !host.is_empty())
        .collect()
}

fn normalize_host(host: &str) -> String {
    let trimmed = host.trim();
    let without_port = trimmed.split(':').next().unwrap_or(trimmed);
    without_port.trim().to_ascii_lowercase()
}

fn is_public_bes_host(host_header: Option<&str>, public_hosts: &[String]) -> bool {
    let Some(host) = host_header.map(normalize_host).filter(|h| !h.is_empty()) else {
        return false;
    };
    public_hosts.iter().any(|allowed| allowed == &host)
}

/// The login settings of the SPA, as `var` reads them: the issuer of
/// [`rbe_core::oidc::issuer`] as `OIDC_ISSUER`, the SPA's client
/// (`FERRIS_OIDC_UI_CLIENT`, or `RBE_KEYCLOAK_UI_CLIENT` for one more release)
/// as `OIDC_CLIENT_ID`, and `"PUBLIC_BES": true` when anonymous read-only
/// public BES tenants are configured. Without an issuer or public BES they are
/// empty, and the SPA runs without login.
fn env_config(var: impl Fn(&str) -> Option<String>, public_bes: bool) -> serde_json::Value {
    let var = |name: &str| var(name).filter(|value| !value.is_empty());
    let mut map = serde_json::Map::new();
    if let Some(issuer) = rbe_core::oidc::issuer(var) {
        let client = var("FERRIS_OIDC_UI_CLIENT")
            .or_else(|| var("RBE_KEYCLOAK_UI_CLIENT"))
            .unwrap_or_else(|| "ferris-rbe-ui".to_string());
        map.insert("OIDC_ISSUER".to_string(), serde_json::json!(issuer.url));
        map.insert("OIDC_CLIENT_ID".to_string(), serde_json::json!(client));
    }
    if public_bes {
        map.insert("PUBLIC_BES".to_string(), serde_json::json!(true));
    }
    serde_json::Value::Object(map)
}

fn env_config_script(public_bes: bool, public_only_host: bool) -> String {
    let mut payload = if public_only_host {
        serde_json::Value::Object(serde_json::Map::new())
    } else {
        OIDC_ENV_CONFIG.clone()
    };
    if public_bes {
        if let serde_json::Value::Object(map) = &mut payload {
            map.insert("PUBLIC_BES".to_string(), serde_json::json!(true));
        }
    }
    format!(
        r#"<script id="env-config" type="application/json">{}</script>"#,
        payload
    )
}

/// `index.html` with the runtime configuration injected. Content that is not
/// valid UTF-8 is served unchanged.
fn render_index(contents: &[u8], public_bes: bool, public_only_host: bool) -> Vec<u8> {
    let script = env_config_script(public_bes, public_only_host);
    std::str::from_utf8(contents)
        .map(|html| html.replace(ENV_CONFIG_MARKER, &script).into_bytes())
        .unwrap_or_else(|_| contents.to_vec())
}

/// Serves `assets` for every path `router` does not handle, falling back to
/// `index.html` so client-side routes resolve.
pub fn with_embedded_ui(router: Router, assets: &'static Dir<'static>) -> Router {
    with_embedded_ui_config(router, assets, Arc::new(|| false))
}

/// [`with_embedded_ui`] with dynamic `PUBLIC_BES` injection into `env-config`.
pub fn with_embedded_ui_config(
    router: Router,
    assets: &'static Dir<'static>,
    public_bes: PublicBesFn,
) -> Router {
    router.fallback(move |headers: HeaderMap, uri: Uri| {
        let public_bes = public_bes();
        let host = headers
            .get(header::HOST)
            .and_then(|value| value.to_str().ok());
        let public_only_host = is_public_bes_host(host, &PUBLIC_BES_HOSTS);
        async move { serve(assets, uri.path(), public_bes, public_only_host) }
    })
}

/// The embedded file for `path`, or `index.html` when no file matches;
/// `404` for API paths and when the bundle has no `index.html`.
fn serve(
    assets: &'static Dir<'static>,
    path: &str,
    public_bes: bool,
    public_only_host: bool,
) -> Response {
    if path.starts_with(API_PREFIX) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let relative = path.trim_start_matches('/');
    let exact = if relative.is_empty() {
        None
    } else {
        assets.get_file(relative)
    };
    let (file, immutable) = match exact {
        Some(file) => (file, relative.starts_with(HASHED_ASSETS_PREFIX)),
        None => match assets.get_file(INDEX_HTML) {
            Some(index) => (index, false),
            None => return StatusCode::NOT_FOUND.into_response(),
        },
    };
    let mime = mime_guess::from_path(file.path()).first_or_octet_stream();
    let content_type = HeaderValue::from_str(mime.as_ref())
        .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream"));
    let cache_control = if immutable {
        IMMUTABLE_CACHE_CONTROL
    } else {
        REVALIDATE_CACHE_CONTROL
    };
    let is_index = file.path() == std::path::Path::new(INDEX_HTML);
    let body = if is_index {
        render_index(file.contents(), public_bes, public_only_host)
    } else {
        file.contents().to_vec()
    };
    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .header(
            header::CACHE_CONTROL,
            HeaderValue::from_static(cache_control),
        );
    if is_index {
        builder = builder.header(header::VARY, HeaderValue::from_static("Host"));
    }
    builder
        .body(Body::from(body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::Request;
    use axum::routing::get;
    use include_dir::{DirEntry, File};
    use tower::ServiceExt;

    static ASSETS: Dir<'static> = Dir::new(
        "dist",
        &[
            DirEntry::File(File::new("index.html", b"<html>spa</html>")),
            DirEntry::File(File::new("assets/app-abc123.js", b"console.log(1)")),
        ],
    );

    static INDEX_WITH_MARKER: Dir<'static> = Dir::new(
        "dist",
        &[DirEntry::File(File::new(
            "index.html",
            b"<html><head><script id=\"env-config\" type=\"application/json\">{}</script></head><body></body></html>",
        ))],
    );

    fn app() -> Router {
        with_embedded_ui(
            Router::new().route("/api/health", get(|| async { "ok" })),
            &ASSETS,
        )
    }

    async fn get_path(path: &str) -> Response {
        app()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn hashed_assets_are_served_immutable_with_their_mime() {
        let response = get_path("/assets/app-abc123.js").await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(response.headers()[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .contains("javascript"));
        assert!(response.headers()[header::CACHE_CONTROL]
            .to_str()
            .unwrap()
            .contains("immutable"));
    }

    #[tokio::test]
    async fn client_side_routes_fall_back_to_index() {
        for path in ["/", "/builds/abc", "/targets"] {
            let response = get_path(path).await;
            assert_eq!(response.status(), StatusCode::OK, "{path}");
            assert_eq!(response.headers()[header::CONTENT_TYPE], "text/html");
            assert_eq!(response.headers()[header::CACHE_CONTROL], "no-cache");
        }
    }

    #[tokio::test]
    async fn unknown_api_paths_are_not_swallowed_by_the_spa() {
        assert_eq!(get_path("/api/health").await.status(), StatusCode::OK);
        assert_eq!(get_path("/api/nope").await.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn index_html_carries_the_runtime_config() {
        let app = with_embedded_ui(Router::new(), &INDEX_WITH_MARKER);
        let response = app
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let html = String::from_utf8_lossy(&body);
        assert!(html.contains(&env_config_script(false, false)));

        let public_app =
            with_embedded_ui_config(Router::new(), &INDEX_WITH_MARKER, Arc::new(|| true));
        let response = public_app
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let html = String::from_utf8_lossy(&body);
        assert!(html.contains(r#""PUBLIC_BES":true"#), "{html}");
    }

    #[test]
    fn any_issuer_goes_out_with_the_spas_client() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |name: &str| {
                pairs
                    .iter()
                    .find(|(key, _)| *key == name)
                    .map(|(_, value)| value.to_string())
            }
        };
        assert_eq!(
            env_config(
                env(&[
                    (
                        "FERRIS_OIDC_ISSUER",
                        "https://tenant.okta.com/oauth2/default"
                    ),
                    ("FERRIS_OIDC_UI_CLIENT", "ferris"),
                    ("RBE_KEYCLOAK_UI_CLIENT", "old"),
                ]),
                false,
            ),
            serde_json::json!({
                "OIDC_ISSUER": "https://tenant.okta.com/oauth2/default",
                "OIDC_CLIENT_ID": "ferris",
            })
        );
        assert_eq!(
            env_config(
                env(&[("FERRIS_OIDC_ISSUER", "https://kc.example.com/realms/acme")]),
                true,
            ),
            serde_json::json!({
                "OIDC_ISSUER": "https://kc.example.com/realms/acme",
                "OIDC_CLIENT_ID": "ferris-rbe-ui",
                "PUBLIC_BES": true,
            })
        );
    }

    #[test]
    fn login_settings_need_both_the_keycloak_url_and_realm() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |name: &str| {
                pairs
                    .iter()
                    .find(|(key, _)| *key == name)
                    .map(|(_, value)| value.to_string())
            }
        };
        assert_eq!(env_config(env(&[]), false), serde_json::json!({}));
        assert_eq!(
            env_config(env(&[]), true),
            serde_json::json!({"PUBLIC_BES": true})
        );
        assert_eq!(
            env_config(
                env(&[("RBE_KEYCLOAK_URL", "https://kc.example.com")]),
                false
            ),
            serde_json::json!({})
        );
        assert_eq!(
            env_config(
                env(&[
                    ("RBE_KEYCLOAK_URL", "https://kc.example.com"),
                    ("RBE_KEYCLOAK_REALM", "ferris"),
                ]),
                false,
            ),
            serde_json::json!({
                "OIDC_ISSUER": "https://kc.example.com/realms/ferris",
                "OIDC_CLIENT_ID": "ferris-rbe-ui",
            })
        );
    }

    #[test]
    fn public_bes_hosts_omit_oidc_login_settings() {
        let hosts = parse_public_bes_hosts("app.ferris.build, Example.ORG:443");
        assert!(is_public_bes_host(Some("app.ferris.build"), &hosts));
        assert!(is_public_bes_host(Some("app.ferris.build:443"), &hosts));
        assert!(is_public_bes_host(Some("APP.FERRIS.BUILD"), &hosts));
        assert!(is_public_bes_host(Some("example.org"), &hosts));
        assert!(!is_public_bes_host(Some("internal.example.com"), &hosts));
        assert!(!is_public_bes_host(None, &hosts));

        let public_script = env_config_script(true, true);
        assert_eq!(
            public_script,
            r#"<script id="env-config" type="application/json">{"PUBLIC_BES":true}</script>"#
        );
        assert!(!public_script.contains("OIDC_ISSUER"));
        assert!(!public_script.contains("OIDC_CLIENT_ID"));
    }
}
