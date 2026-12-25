#![forbid(unsafe_code)]
#![cfg_attr(docsrs, feature(doc_cfg))]

//! OpenLineage for Rust: the lineage model, an async client and an embeddable server.
//!
//! [OpenLineage](https://openlineage.io) is the open standard for reporting what data pipelines
//! do: each run of a job says what it read and what it wrote. This crate speaks event schema 2-0-2
//! with the facets of OpenLineage 1.56.0, and reads `openlineage.yml` like the Python and Java
//! clients.
//!
//! The model is always available and needs only `serde`, `serde_json`, `jiff`, `uuid` and
//! `thiserror`; the `client` feature (on by default) adds transports and delivery, the `server`
//! feature an embeddable lineage server, and `ui` its web console.
//!
//! # The model
//!
//! Events are plain values. Typed facets go in with [`Run::with`], [`Job::with`] and
//! [`Dataset::with`], which fill each facet's `_schemaURL`; [`Event::with_producer`] fills
//! `_producer`. Facets this crate does not know stay in the [`Facets`] map untouched.
//!
//! ```
//! use rustlineage::facets::{Schema, Sql};
//! use rustlineage::{Dataset, Event, Job, RunEvent};
//! use uuid::Uuid;
//!
//! let job = Job::new("analytics", "daily_sales").with(Sql::new("insert into agg select ..."));
//! let event: Event = RunEvent::complete(Uuid::now_v7(), job)
//!     .input(Dataset::postgres("db:5432", "shop.public.sales"))
//!     .output(Dataset::s3("lake", "agg/daily_sales").with(Schema::from_fields([("day", "DATE")])))
//!     .with_producer("https://github.com/acme/etl")
//!     .into();
//!
//! event.validate()?; // every problem, with its JSON path
//! let json = serde_json::to_string(&event)?;
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! # The client
//!
//! ```no_run
//! # #[cfg(feature = "client")]
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! # async fn etl() -> Result<(), std::io::Error> { Ok(()) }
//! use rustlineage::Client;
//!
//! // openlineage.yml, OPENLINEAGE__… or OPENLINEAGE_URL, like every other OpenLineage client.
//! let client = Client::from_env()?;
//!
//! client
//!     .run("analytics", "daily_sales")
//!     .input(rustlineage::Dataset::postgres("db:5432", "shop.public.sales"))
//!     .scope(async |_run| etl().await) // START, then COMPLETE or FAIL with the error
//!     .await?; // the body's own result: lineage errors are logged, never returned
//!
//! client.shutdown(std::time::Duration::from_secs(5)).await;
//! # Ok(()) }
//! ```
//!
//! [`testing::client`] records events instead of sending them, and checks them against the
//! official schemas in `cargo test`.
//!
//! # The server
//!
//! ```
//! # #[cfg(feature = "server")] {
//! let lineage = rustlineage::server::Lineage::in_memory();
//! let app = axum::Router::new().nest("/lineage", lineage.router()); // ingest and queries; the console too with `ui`
//! # }
//! ```
//!
//! See [`server`] for stores, limits and the HTTP API; `cargo install rustlineage --features cli`
//! installs it as the `rustlineage` binary.
//!
//! # Features
//!
//! | Feature | Default | Adds |
//! |---|---|---|
//! | `client` | yes | [`Client`], configuration, HTTP, file, console and composite transports |
//! | `kafka` | no | [`KafkaTransport`] |
//! | `testing` | no | [`testing`]: a recording client that checks events against the official schemas; with `server`, an in-process server |
//! | `server` | no | [`server`]: an embeddable lineage server (store, index, axum router); needs no client |
//! | `ui` | no | the web console on the [`server`] router, at `ui/` |
//! | `cli` | no | the `rustlineage` binary: `serve`, `graph`, `tail`, `check`; turns on `client`, `server` and `ui` |
//!
//! `kafka` and `testing` turn on `client`.
//!
//! Guides, the console and the HTTP API: <https://hupe1980.github.io/rustlineage>.

pub mod model;
mod uri;

pub use model::facets;
pub use model::{
    Dataset, DatasetEvent, Event, EventType, Facet, FacetError, Facets, Job, JobEvent, Problem,
    Problems, Run, RunEvent,
};

#[cfg(feature = "client")]
mod client;
#[cfg(feature = "client")]
mod config;
#[cfg(feature = "client")]
mod error;
#[cfg(feature = "testing")]
pub mod testing;
#[cfg(feature = "client")]
pub mod transport;

#[cfg(feature = "client")]
pub use async_trait::async_trait;
#[cfg(feature = "client")]
pub use client::{
    ActiveRun, Client, ClientBuilder, DEFAULT_PRODUCER, DEFAULT_QUEUE_CAPACITY, FlushReport,
    Prepared, RetryPolicy, RunBuilder, Skip, Stats,
};
#[cfg(feature = "client")]
pub use config::ConfigSource;
#[cfg(feature = "client")]
pub use error::{Error, Result};
#[cfg(feature = "client")]
pub use secrecy::SecretString;
#[cfg(feature = "client")]
pub use transport::{
    CompositeTransport, ConsoleTransport, Destination, FileTransport, HttpTransport,
    HttpTransportBuilder, Transport,
};
#[cfg(feature = "kafka")]
pub use transport::{KafkaTransport, KafkaTransportBuilder};

#[cfg(feature = "server")]
pub mod server;
