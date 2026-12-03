//! The console at `ui/`: `ui/dist`, embedded at compile time.
//!
//! The files hold no data and need no token; every request the console makes goes through the
//! same API and the same token as any client. A file is served by its exact name or not at all,
//! with a policy that allows this origin only and forbids framing.

use axum::Router;
use axum::extract::Path;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::get;

mod bundle {
    include!(concat!(env!("OUT_DIR"), "/ui_bundle.rs"));
}

/// What the console may load and where it may send: this origin, and nothing else.
pub const CONTENT_SECURITY_POLICY: &str = "default-src 'self'; script-src 'self'; \
     style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; font-src 'self'; \
     object-src 'none'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'";

/// Shown by a build without the console. With `RUSTLINEAGE_REQUIRE_UI=1` (release builds) a missing
/// bundle fails the build instead; see `build.rs`.
const NOT_BUILT: &str = "<!doctype html><meta charset=utf-8><title>OpenLineage</title>\
<body style=\"font:15px/1.5 -apple-system,system-ui,sans-serif;max-width:36rem;margin:15vh auto;padding:0 1rem\">\
<h1 style=\"font-weight:600\">The console is not built</h1>\
<p>This server was compiled without it. Build it, then rebuild the server:</p>\
<pre style=\"background:#f2f2f7;padding:12px;border-radius:8px\">just ui\ncargo build --features cli</pre>\
<p>The API works without it: <a href=\"../api/v1/openapi.json\">api/v1/openapi.json</a>.</p></body>";

/// The `ui/` routes, relative to wherever the router is mounted.
pub(super) fn routes<S: Clone + Send + Sync + 'static>() -> Router<S> {
    Router::new()
        // Relative, so it lands on `…/ui/` under any prefix.
        .route("/ui", get(|| async { Redirect::permanent("ui/") }))
        .route("/ui/", get(index))
        .route("/ui/{file}", get(file))
}

/// Whether a request path is one of the console's files (which need no token).
pub fn is_console_file(path: &str) -> bool {
    path == "/ui" || (path.starts_with("/ui/") && !path[4..].contains('/'))
}

async fn index() -> Response {
    serve(
        "index.html",
        find("index.html").unwrap_or(NOT_BUILT.as_bytes()),
    )
}

async fn file(Path(name): Path<String>) -> Response {
    match find(&name) {
        Some(bytes) => serve(&name, bytes),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

fn find(name: &str) -> Option<&'static [u8]> {
    bundle::BUNDLE
        .iter()
        .find(|(file, _)| *file == name)
        .map(|(_, bytes)| *bytes)
}

fn serve(name: &str, bytes: &'static [u8]) -> Response {
    let header = HeaderValue::from_static;
    (
        [
            (
                header::CONTENT_SECURITY_POLICY,
                header(CONTENT_SECURITY_POLICY),
            ),
            (header::CONTENT_TYPE, header(content_type(name))),
            (header::CACHE_CONTROL, header(cache_control(name))),
            (header::X_CONTENT_TYPE_OPTIONS, header("nosniff")),
            (header::REFERRER_POLICY, header("no-referrer")),
        ],
        bytes,
    )
        .into_response()
}

/// `index.html` is revalidated every time, so it always names the current build's files; every
/// other file carries a content hash in its name, so it can be cached for good.
fn cache_control(name: &str) -> &'static str {
    if name == "index.html" {
        "no-cache"
    } else {
        "public, max-age=31536000, immutable"
    }
}

fn content_type(name: &str) -> &'static str {
    match name.rsplit('.').next() {
        Some("html") => "text/html; charset=utf-8",
        Some("js") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("svg") => "image/svg+xml",
        Some("png") => "image/png",
        Some("woff2") => "font/woff2",
        _ => "application/octet-stream",
    }
}
