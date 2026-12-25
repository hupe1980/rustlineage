//! The HTTP face of [`Lineage`]: Marquez-compatible ingest, the read API, the live stream.

use super::{BatchStatus, Error, GraphQuery, Ingested, Lineage, Page, StoredEvent};
use axum::body::{Body, Bytes};
use axum::extract::rejection::{PathRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::Stream;
use serde::Deserialize;
use serde_json::json;
use std::collections::VecDeque;
use std::convert::Infallible;
use std::io::Read;
use std::sync::Arc;
use tokio::sync::broadcast::error::RecvError;
use uuid::Uuid;

const OPENAPI: &str = include_str!("openapi.json");

impl Lineage {
    /// The HTTP API, ready to serve or to merge into your own router.
    ///
    /// | Route | |
    /// |---|---|
    /// | `POST /api/v1/lineage` | ingest one event (JSON, plain or gzip): 201, 200 for a duplicate |
    /// | `POST /api/v1/lineage/batch` | ingest a JSON array of events: 200 with a report, 400 when none was accepted |
    /// | `GET /api/v1/lineage?type=&namespace=&name=` | the lineage graph (`depth`, `direction`, `columns`) |
    /// | `GET /api/v1/namespaces` | namespaces with counts |
    /// | `GET /api/v1/namespaces/{ns}/jobs[/{name}]` | jobs, paged (`offset`, `limit`) |
    /// | `GET /api/v1/namespaces/{ns}/datasets[/{name}]` | datasets, paged |
    /// | `GET /api/v1/runs/{id}` | one run |
    /// | `GET /api/v1/search?q=` | jobs and datasets by name (`limit`) |
    /// | `GET /api/v1/events?after=` | recent events, oldest first |
    /// | `GET /api/v1/stream` | live events as server-sent events, resumable with `Last-Event-ID` |
    /// | `GET /api/v1/openapi.json` | this API as OpenAPI 3.1 |
    /// | `GET /healthz` | liveness |
    ///
    /// With the `ui` feature, the console is at `ui/` too.
    ///
    /// Names in paths are percent-encoded: `s3://lake` is `s3%3A%2F%2Flake`.
    ///
    /// ```
    /// let lineage = rustlineage::server::Lineage::in_memory();
    /// let app = axum::Router::new().nest("/lineage", lineage.router());
    /// ```
    pub fn router(&self) -> Router {
        let router = Router::new();
        #[cfg(feature = "ui")]
        let router = router.merge(super::ui::routes());
        router
            .route("/api/v1/lineage", get(graph).post(ingest))
            .route("/api/v1/lineage/batch", post(ingest_batch))
            .route("/api/v1/namespaces", get(namespaces))
            .route("/api/v1/namespaces/{namespace}/jobs", get(jobs))
            .route("/api/v1/namespaces/{namespace}/jobs/{name}", get(job))
            .route("/api/v1/namespaces/{namespace}/datasets", get(datasets))
            .route(
                "/api/v1/namespaces/{namespace}/datasets/{name}",
                get(dataset),
            )
            .route("/api/v1/runs/{id}", get(run))
            .route("/api/v1/search", get(search))
            .route("/api/v1/events", get(events))
            .route("/api/v1/stream", get(stream))
            .route("/api/v1/openapi.json", get(openapi))
            .route("/healthz", get(|| async { "ok" }))
            .fallback(|| async { Error::NotFound("no such route".into()) })
            .with_state(self.clone())
    }
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let status = match &self {
            Error::Json(_) | Error::Invalid(_) | Error::BadRequest(_) => StatusCode::BAD_REQUEST,
            Error::TooLarge(_) => StatusCode::PAYLOAD_TOO_LARGE,
            Error::Unsupported(_) => StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Error::NotFound(_) => StatusCode::NOT_FOUND,
            Error::Store(error) => {
                tracing::error!(%error, "the store failed");
                StatusCode::SERVICE_UNAVAILABLE
            }
        };
        let body = match &self {
            Error::Invalid(problems) => json!({
                "error": "the event breaks the OpenLineage spec",
                "problems": problems.iter().map(|p| json!({"path": p.path, "message": p.message})).collect::<Vec<_>>(),
            }),
            other => json!({ "error": other.to_string() }),
        };
        (status, Json(body)).into_response()
    }
}

impl From<QueryRejection> for Error {
    fn from(rejection: QueryRejection) -> Self {
        Error::BadRequest(rejection.body_text())
    }
}

impl From<PathRejection> for Error {
    fn from(rejection: PathRejection) -> Self {
        Error::BadRequest(rejection.body_text())
    }
}

async fn ingest(State(lineage): State<Lineage>, headers: HeaderMap, body: Body) -> Response {
    let ingested = match read_body(&lineage, &headers, body).await {
        Ok(json) => lineage.ingest_json(&json).await,
        Err(error) => Err(error),
    };
    match ingested {
        Ok(Ingested::Stored(seq)) => {
            (StatusCode::CREATED, Json(json!({ "seq": seq }))).into_response()
        }
        Ok(Ingested::Duplicate) => {
            (StatusCode::OK, Json(json!({ "duplicate": true }))).into_response()
        }
        Err(error) => error.into_response(),
    }
}

async fn ingest_batch(
    State(lineage): State<Lineage>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, Error> {
    let json = read_body(&lineage, &headers, body).await?;
    let report = lineage.ingest_batch(&json).await?;
    let status = match report.status {
        BatchStatus::Failure => StatusCode::BAD_REQUEST,
        _ => StatusCode::OK,
    };
    Ok((status, Json(report)).into_response())
}

/// The request's JSON, decompressed, within the body limit.
async fn read_body(lineage: &Lineage, headers: &HeaderMap, body: Body) -> Result<Bytes, Error> {
    let limit = lineage.limits().max_body;
    let too_large = || Error::TooLarge(format!("the body is over the {limit} byte limit"));
    let text = |name| {
        headers
            .get(name)
            .and_then(|v: &HeaderValue| v.to_str().ok())
    };
    if let Some(kind) = text(header::CONTENT_TYPE)
        && !kind.to_ascii_lowercase().contains("json")
    {
        return Err(Error::Unsupported(format!("expected JSON, got {kind:?}")));
    }
    let declared = text(header::CONTENT_LENGTH).and_then(|v| v.parse::<usize>().ok());
    if declared.is_some_and(|length| length > limit) {
        return Err(too_large());
    }
    let bytes = axum::body::to_bytes(body, limit)
        .await
        .map_err(|_| too_large())?;
    match text(header::CONTENT_ENCODING)
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        None | Some("identity") => Ok(bytes),
        Some("gzip") => {
            let mut out = Vec::new();
            flate2::read::GzDecoder::new(&bytes[..])
                .take(limit as u64 + 1)
                .read_to_end(&mut out)
                .map_err(|e| Error::BadRequest(format!("bad gzip body: {e}")))?;
            if out.len() > limit {
                return Err(too_large());
            }
            Ok(Bytes::from(out))
        }
        Some(other) => Err(Error::Unsupported(format!(
            "unsupported content encoding {other:?}"
        ))),
    }
}

async fn graph(
    State(lineage): State<Lineage>,
    query: Result<Query<GraphQuery>, QueryRejection>,
) -> Result<Response, Error> {
    let Query(query) = query?;
    let graph = lineage.graph(&query).ok_or_else(|| {
        Error::NotFound(
            format!("no {:?} {}/{}", query.kind, query.namespace, query.name).to_lowercase(),
        )
    })?;
    Ok(Json(graph).into_response())
}

async fn namespaces(State(lineage): State<Lineage>) -> Response {
    Json(json!({ "namespaces": lineage.namespaces() })).into_response()
}

async fn jobs(
    State(lineage): State<Lineage>,
    namespace: Result<Path<String>, PathRejection>,
    page: Result<Query<Page>, QueryRejection>,
) -> Result<Response, Error> {
    Ok(Json(lineage.jobs(&namespace?.0, page?.0)).into_response())
}

async fn job(
    State(lineage): State<Lineage>,
    path: Result<Path<(String, String)>, PathRejection>,
) -> Result<Response, Error> {
    let Path((namespace, name)) = path?;
    let job = lineage
        .job(&namespace, &name)
        .ok_or_else(|| Error::NotFound(format!("no job {namespace}/{name}")))?;
    Ok(Json(job).into_response())
}

async fn datasets(
    State(lineage): State<Lineage>,
    namespace: Result<Path<String>, PathRejection>,
    page: Result<Query<Page>, QueryRejection>,
) -> Result<Response, Error> {
    Ok(Json(lineage.datasets(&namespace?.0, page?.0)).into_response())
}

async fn dataset(
    State(lineage): State<Lineage>,
    path: Result<Path<(String, String)>, PathRejection>,
) -> Result<Response, Error> {
    let Path((namespace, name)) = path?;
    let dataset = lineage
        .dataset(&namespace, &name)
        .ok_or_else(|| Error::NotFound(format!("no dataset {namespace}/{name}")))?;
    Ok(Json(dataset).into_response())
}

async fn run(
    State(lineage): State<Lineage>,
    id: Result<Path<Uuid>, PathRejection>,
) -> Result<Response, Error> {
    let Path(id) = id?;
    let run = lineage
        .run(id)
        .ok_or_else(|| Error::NotFound(format!("no run {id}")))?;
    Ok(Json(run).into_response())
}

#[derive(Deserialize)]
struct Search {
    #[serde(default)]
    q: String,
    #[serde(default)]
    limit: Option<usize>,
}

async fn search(
    State(lineage): State<Lineage>,
    query: Result<Query<Search>, QueryRejection>,
) -> Result<Response, Error> {
    let Query(query) = query?;
    let hits = lineage.search(&query.q, query.limit.unwrap_or(super::DEFAULT_SEARCH_HITS));
    Ok(Json(json!({ "hits": hits })).into_response())
}

#[derive(Deserialize)]
struct After {
    #[serde(default)]
    after: Option<u64>,
    #[serde(default)]
    limit: Option<usize>,
}

async fn events(
    State(lineage): State<Lineage>,
    query: Result<Query<After>, QueryRejection>,
) -> Result<Response, Error> {
    let Query(query) = query?;
    let events = lineage.events(
        query.after.unwrap_or(0),
        query.limit.unwrap_or(super::DEFAULT_PAGE_SIZE),
    );
    // The stored JSON goes out as stored, without a parse and re-serialise.
    let mut body = String::from("[");
    for (i, event) in events.iter().enumerate() {
        if i > 0 {
            body.push(',');
        }
        body.push_str(&format!(
            "{{\"seq\":{},\"event\":{}}}",
            event.seq, event.json
        ));
    }
    body.push(']');
    Ok(([(header::CONTENT_TYPE, "application/json")], body).into_response())
}

struct Subscription {
    lineage: Lineage,
    live: tokio::sync::broadcast::Receiver<Arc<StoredEvent>>,
    backlog: VecDeque<Arc<StoredEvent>>,
    last: u64,
}

async fn stream(
    State(lineage): State<Lineage>,
    headers: HeaderMap,
    query: Result<Query<After>, QueryRejection>,
) -> Result<Sse<impl Stream<Item = Result<SseEvent, Infallible>>>, Error> {
    let Query(query) = query?;
    let resume = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse().ok())
        .or(query.after);
    // Subscribe before reading the backlog, so nothing falls in between; overlap is skipped by seq.
    let live = lineage.subscribe();
    // Past the end of what is known, the server has started over since: so does the follower.
    let resume = resume.map(|after| if after > lineage.newest() { 0 } else { after });
    let backlog = resume.map_or_else(VecDeque::new, |after| {
        lineage.recent(after, usize::MAX).into()
    });
    let state = Subscription {
        lineage,
        live,
        backlog,
        last: resume.unwrap_or(0),
    };
    let events = futures_util::stream::unfold(state, |mut s| async move {
        loop {
            if let Some(event) = s.backlog.pop_front() {
                let missed = event.seq.saturating_sub(s.last + 1);
                if missed > 0 && s.last > 0 {
                    s.backlog.push_front(event);
                    let note = SseEvent::default().event("lagged").data(missed.to_string());
                    s.last += missed;
                    return Some((Ok(note), s));
                }
                s.last = event.seq;
                return Some((Ok(sse(&event)), s));
            }
            match s.live.recv().await {
                Ok(event) if event.seq <= s.last => {}
                Ok(event) => {
                    s.last = event.seq;
                    return Some((Ok(sse(&event)), s));
                }
                // Fell behind the live buffer: catch up from the recent events.
                Err(RecvError::Lagged(_)) => {
                    s.backlog = s.lineage.recent(s.last, usize::MAX).into()
                }
                Err(RecvError::Closed) => return None,
            }
        }
    });
    Ok(Sse::new(events).keep_alive(KeepAlive::default()))
}

fn sse(event: &StoredEvent) -> SseEvent {
    SseEvent::default()
        .id(event.seq.to_string())
        .event("lineage")
        .data(&*event.json)
}

async fn openapi() -> Response {
    ([(header::CONTENT_TYPE, "application/json")], OPENAPI).into_response()
}
