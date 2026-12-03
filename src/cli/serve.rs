//! `rustlineage serve`.

use super::style::{BOLD, DIM, paint};
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use rustlineage::server::{Durability, JsonlStore, Lineage};
use std::future::IntoFuture;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

#[derive(clap::Args)]
pub struct Args {
    /// Address to listen on. Anything but loopback should come with a token.
    #[arg(long, default_value = "127.0.0.1:5000")]
    addr: SocketAddr,
    /// Keep events in this JSON lines file (created if missing); without it, events live in memory.
    #[arg(long, value_name = "FILE")]
    store: Option<PathBuf>,
    /// Sync the store to disk after every event (survives power loss, slower).
    #[arg(long, requires = "store")]
    sync: bool,
    /// Start with a small example pipeline, to try the console without a producer.
    #[arg(long, conflicts_with = "store")]
    demo: bool,
    /// Require `Authorization: Bearer <TOKEN>` on every route but /healthz, / and the console's files.
    #[arg(long, env = "RUSTLINEAGE_TOKEN", hide_env_values = true)]
    token: Option<String>,
}

pub async fn run(args: Args) -> super::Result {
    let lineage = match &args.store {
        Some(path) => {
            let durability = if args.sync {
                Durability::Sync
            } else {
                Durability::Write
            };
            let store = JsonlStore::open(path)
                .map_err(|e| format!("cannot open the store {}: {e}", path.display()))?
                .durability(durability);
            Lineage::open(store).await?
        }
        None => Lineage::in_memory(),
    };
    if args.demo {
        super::demo::load(&lineage).await?;
    }
    // The address itself opens the console.
    let mut router = lineage.router().route(
        "/",
        axum::routing::get(|| async { axum::response::Redirect::temporary("/ui/") }),
    );
    match args.token.filter(|t| !t.is_empty()) {
        Some(token) => {
            let token: Arc<str> = token.into();
            router = router.layer(middleware::from_fn_with_state(token, require_token));
        }
        None => {
            if let Some(warning) = exposure_warning(args.addr) {
                tracing::warn!("{warning}");
            }
        }
    }
    let listener = tokio::net::TcpListener::bind(args.addr)
        .await
        .map_err(|e| format!("cannot listen on {}: {e}", args.addr))?;
    let addr = listener.local_addr()?;
    let stored = match &args.store {
        Some(path) => format!("stored in {}", path.display()),
        None => "in memory: gone when this stops (use --store FILE to keep it)".to_owned(),
    };
    let namespaces = lineage.namespaces();
    anstream::eprintln!(
        "{} {}\n  {} · {}, {}\n  console:  {}\n  send to:  {}",
        paint(BOLD, "OpenLineage server on"),
        paint(BOLD, format!("http://{addr}")),
        if args.demo {
            "demo data, in memory".to_owned()
        } else {
            stored
        },
        count(namespaces.iter().map(|n| n.jobs).sum(), "job"),
        count(namespaces.iter().map(|n| n.datasets).sum(), "dataset"),
        paint(BOLD, format!("http://{addr}/ui/")),
        paint(DIM, format!("OPENLINEAGE_URL=http://{addr}")),
    );
    let (stopping, mut stopped) = tokio::sync::watch::channel(false);
    let server = axum::serve(listener, router).with_graceful_shutdown(async move {
        let _ = tokio::signal::ctrl_c().await;
        tracing::info!("shutting down");
        let _ = stopping.send(true);
    });
    // Live streams never end on their own: give them a moment, then stop.
    tokio::select! {
        result = server.into_future() => result?,
        _ = async {
            let _ = stopped.changed().await;
            tokio::time::sleep(Duration::from_secs(2)).await;
        } => {}
    }
    Ok(())
}

async fn require_token(State(token): State<Arc<str>>, request: Request, next: Next) -> Response {
    // Liveness and the console's files carry no data; the console sends the token itself.
    let path = request.uri().path();
    if path == "/healthz" || path == "/" || rustlineage::server::ui::is_console_file(path) {
        return next.run(request).await;
    }
    let given = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or_default();
    if same(given.trim().as_bytes(), token.as_bytes()) {
        next.run(request).await
    } else {
        let body = axum::Json(serde_json::json!({ "error": "a valid token is required" }));
        (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer")],
            body,
        )
            .into_response()
    }
}

fn count(n: usize, noun: &str) -> String {
    format!("{n} {noun}{}", if n == 1 { "" } else { "s" })
}

/// The warning for listening without a token where other machines can reach it.
fn exposure_warning(addr: SocketAddr) -> Option<String> {
    (!addr.ip().is_loopback()).then(|| {
        format!(
            "listening on {addr} without a token: anyone who can reach it can read and write lineage (set --token)"
        )
    })
}

/// Compare without stopping at the first difference, so timing does not reveal the token.
fn same(given: &[u8], token: &[u8]) -> bool {
    given.len() == token.len() && given.iter().zip(token).fold(0, |acc, (a, b)| acc | (a ^ b)) == 0
}

#[cfg(test)]
mod tests {
    #[test]
    fn tokens_compare_whole() {
        assert!(super::same(b"secret", b"secret"));
        assert!(!super::same(b"secreT", b"secret"));
        assert!(!super::same(b"secret!", b"secret"));
        assert!(!super::same(b"", b"secret"));
    }

    #[test]
    fn listening_beyond_loopback_without_a_token_warns() {
        let warning = |a: &str| super::exposure_warning(a.parse().unwrap());
        assert_eq!(warning("127.0.0.1:5000"), None);
        assert_eq!(warning("[::1]:5000"), None);
        assert!(
            warning("0.0.0.0:5000")
                .unwrap()
                .contains("anyone who can reach it")
        );
        assert!(warning("192.168.1.2:5000").is_some());
    }

    #[test]
    fn the_defaults_are_loopback_5000_and_memory() {
        use clap::Parser;
        #[derive(Parser)]
        struct Cli {
            #[command(flatten)]
            serve: super::Args,
        }
        let cli = Cli::try_parse_from(["serve"]).unwrap();
        assert_eq!(cli.serve.addr, "127.0.0.1:5000".parse().unwrap());
        assert!(cli.serve.store.is_none());
    }
}
