//! The HTTP API and the web UI.
//!
//! Reads are open; requests that change state need `Authorization: Bearer <token>`.

use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Path, Query, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::{Stream, StreamExt};
use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_stream::wrappers::WatchStream;

use crate::coordinator::{Coordinator, Error, Until};
use crate::host::Backend;
use crate::model::{ItemId, JobRequest, LeaseRequest, PriorityRequest, RenewRequest};

const INDEX: &str = include_str!("web/index.html");

/// Longest wait one `/wait` request may ask for.
const MAX_WAIT_SECS: u64 = 300;

/// Bytes sent per log chunk.
const LOG_READ: usize = 64 * 1024;

struct AppState<B> {
    coord: Coordinator<B>,
    token: String,
}

type Shared<B> = Arc<AppState<B>>;

/// Who may read state through the API.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reads {
    /// Anyone who can reach the server.
    Open,
    /// Only requests that carry the token, like writes.
    Token,
}

/// Builds the router for `coord`. Writes always need `token`; reads need it
/// when `reads` is [`Reads::Token`]. The page itself is always served, since
/// it holds no data.
pub fn router<B: Backend>(coord: Coordinator<B>, token: String, reads: Reads) -> Router {
    let state: Shared<B> = Arc::new(AppState { coord, token });
    let auth = || middleware::from_fn_with_state(Arc::clone(&state), require_token::<B>);
    let writes = Router::new()
        .route("/api/jobs", post(submit_job::<B>))
        .route("/api/leases", post(submit_lease::<B>))
        .route("/api/items/{id}/cancel", post(cancel::<B>))
        .route("/api/items/{id}/priority", post(priority::<B>))
        .route("/api/leases/{id}/renew", post(renew::<B>))
        .route("/api/leases/{id}/release", post(release::<B>))
        .route("/api/reload", post(reload::<B>))
        .route_layer(auth());
    let mut read_routes = Router::new()
        .route("/api/status", get(status::<B>))
        .route("/api/events", get(events::<B>))
        .route("/api/items", get(items::<B>))
        .route("/api/items/{id}", get(item::<B>))
        .route("/api/items/{id}/events", get(item_events::<B>))
        .route("/api/items/{id}/wait", get(wait::<B>))
        .route("/api/items/{id}/log", get(log::<B>));
    if reads == Reads::Token {
        read_routes = read_routes.route_layer(auth());
    }
    Router::new()
        .route("/", get(|| async { Html(INDEX) }))
        .merge(read_routes)
        .merge(writes)
        .with_state(state)
}

/// A coordinator error as an HTTP response.
struct ApiError(Error);

impl From<Error> for ApiError {
    fn from(e: Error) -> Self {
        Self(e)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let code = match &self.0 {
            Error::NotFound(_) => StatusCode::NOT_FOUND,
            Error::Conflict(_) => StatusCode::CONFLICT,
            Error::Invalid(_) | Error::Config(_) => StatusCode::BAD_REQUEST,
            Error::Host(_) => StatusCode::BAD_GATEWAY,
            Error::Store(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        let body = serde_json::json!({ "error": self.0.to_string() });
        (code, Json(body)).into_response()
    }
}

type ApiResult<T> = Result<Json<T>, ApiError>;

async fn require_token<B: Backend>(
    State(state): State<Shared<B>>,
    headers: HeaderMap,
    request: Request,
    next: Next,
) -> Response {
    // EventSource cannot set headers, so a `token` query parameter also works.
    let from_query = request.uri().query().and_then(|q| {
        q.split('&')
            .find_map(|pair| pair.strip_prefix("token="))
            .map(str::to_owned)
    });
    let given = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::to_owned)
        .or(from_query)
        .unwrap_or_default();
    if constant_time_eq(given.as_bytes(), state.token.as_bytes()) {
        next.run(request).await
    } else {
        let body = serde_json::json!({ "error": "missing or wrong token" });
        (StatusCode::UNAUTHORIZED, Json(body)).into_response()
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0, |acc, (x, y)| acc | (x ^ y)) == 0
}

async fn status<B: Backend>(State(s): State<Shared<B>>) -> ApiResult<crate::model::Status> {
    Ok(Json(s.coord.status()?))
}

async fn events<B: Backend>(
    State(s): State<Shared<B>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let coord = s.coord.clone();
    // A watch stream skips intermediate versions, so the pause below also
    // merges bursts of changes into one update.
    let stream = WatchStream::new(coord.changes()).then(move |_| {
        let coord = coord.clone();
        async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            let event = match coord.status() {
                Ok(status) => Event::default()
                    .event("status")
                    .json_data(status)
                    .unwrap_or_else(|_| Event::default().comment("encoding failed")),
                Err(e) => Event::default().event("error").data(e.to_string()),
            };
            Ok(event)
        }
    });
    Sse::new(stream).keep_alive(KeepAlive::default())
}

#[derive(Deserialize)]
struct ItemsQuery {
    #[serde(default = "default_limit")]
    limit: u32,
}

fn default_limit() -> u32 {
    50
}

async fn items<B: Backend>(
    State(s): State<Shared<B>>,
    Query(q): Query<ItemsQuery>,
) -> ApiResult<Vec<crate::model::Item>> {
    Ok(Json(s.coord.items(q.limit.min(1000))?))
}

async fn item<B: Backend>(
    State(s): State<Shared<B>>,
    Path(id): Path<ItemId>,
) -> ApiResult<crate::model::Item> {
    Ok(Json(s.coord.item(id)?))
}

async fn item_events<B: Backend>(
    State(s): State<Shared<B>>,
    Path(id): Path<ItemId>,
) -> ApiResult<Vec<(i64, String)>> {
    s.coord.item(id)?;
    Ok(Json(s.coord.events(id)?))
}

#[derive(Deserialize)]
struct WaitQuery {
    until: Until,
    #[serde(default = "default_wait")]
    timeout: u64,
}

fn default_wait() -> u64 {
    60
}

async fn wait<B: Backend>(
    State(s): State<Shared<B>>,
    Path(id): Path<ItemId>,
    Query(q): Query<WaitQuery>,
) -> ApiResult<crate::model::Item> {
    let timeout = Duration::from_secs(q.timeout.min(MAX_WAIT_SECS));
    Ok(Json(s.coord.wait(id, q.until, timeout).await?))
}

#[derive(Deserialize)]
struct LogQuery {
    #[serde(default)]
    offset: u64,
    #[serde(default)]
    follow: bool,
}

async fn log<B: Backend>(
    State(s): State<Shared<B>>,
    Path(id): Path<ItemId>,
    Query(q): Query<LogQuery>,
) -> Result<Response, ApiError> {
    s.coord.item(id)?;
    let path = s.coord.log_path(id);
    let body = if q.follow {
        Body::from_stream(follow_log(s.coord.clone(), id, path, q.offset))
    } else {
        let bytes = read_from(&path, q.offset, usize::MAX)
            .await
            .unwrap_or_default();
        Body::from(bytes)
    };
    Ok((
        [
            (header::CONTENT_TYPE, "text/plain; charset=utf-8"),
            (header::CACHE_CONTROL, "no-cache"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        body,
    )
        .into_response())
}

/// Reads up to `max` bytes of `path` from `offset`; a missing file reads as empty.
async fn read_from(path: &std::path::Path, offset: u64, max: usize) -> std::io::Result<Vec<u8>> {
    let mut file = match tokio::fs::File::open(path).await {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    file.seek(std::io::SeekFrom::Start(offset)).await?;
    let mut buf = Vec::new();
    file.take(max as u64).read_to_end(&mut buf).await?;
    Ok(buf)
}

/// Streams a log from `offset` until the item ends and the log is drained.
fn follow_log<B: Backend>(
    coord: Coordinator<B>,
    id: ItemId,
    path: PathBuf,
    offset: u64,
) -> impl Stream<Item = std::io::Result<Vec<u8>>> {
    let ticks = coord.log_ticks();
    let changes = coord.changes();
    futures_util::stream::unfold(
        (coord, path, offset, ticks, changes),
        move |(coord, path, mut offset, mut ticks, mut changes)| async move {
            loop {
                // Check for the end before reading: the follower writes the
                // last bytes before it marks the item ended.
                let ended = coord.item(id).map_or(true, |i| i.state.is_terminal());
                match read_from(&path, offset, LOG_READ).await {
                    Ok(bytes) if !bytes.is_empty() => {
                        offset += bytes.len() as u64;
                        return Some((Ok(bytes), (coord, path, offset, ticks, changes)));
                    }
                    Ok(_) if ended => return None,
                    Ok(_) => {}
                    Err(e) => return Some((Err(e), (coord, path, offset, ticks, changes))),
                }
                tokio::select! {
                    _ = ticks.changed() => {}
                    _ = changes.changed() => {}
                    () = tokio::time::sleep(Duration::from_secs(2)) => {}
                }
            }
        },
    )
}

async fn submit_job<B: Backend>(
    State(s): State<Shared<B>>,
    Json(req): Json<JobRequest>,
) -> ApiResult<crate::model::Item> {
    Ok(Json(s.coord.submit_job(req)?))
}

async fn submit_lease<B: Backend>(
    State(s): State<Shared<B>>,
    Json(req): Json<LeaseRequest>,
) -> ApiResult<crate::model::Item> {
    Ok(Json(s.coord.submit_lease(req)?))
}

async fn cancel<B: Backend>(
    State(s): State<Shared<B>>,
    Path(id): Path<ItemId>,
) -> ApiResult<crate::model::Item> {
    Ok(Json(s.coord.cancel(id).await?))
}

async fn priority<B: Backend>(
    State(s): State<Shared<B>>,
    Path(id): Path<ItemId>,
    Json(req): Json<PriorityRequest>,
) -> ApiResult<crate::model::Item> {
    Ok(Json(s.coord.set_priority(id, req.priority)?))
}

async fn renew<B: Backend>(
    State(s): State<Shared<B>>,
    Path(id): Path<ItemId>,
    Json(req): Json<RenewRequest>,
) -> ApiResult<crate::model::Item> {
    Ok(Json(s.coord.renew(id, req.secs).await?))
}

async fn release<B: Backend>(
    State(s): State<Shared<B>>,
    Path(id): Path<ItemId>,
) -> ApiResult<crate::model::Item> {
    Ok(Json(s.coord.release(id).await?))
}

async fn reload<B: Backend>(State(s): State<Shared<B>>) -> ApiResult<crate::model::ReloadReport> {
    Ok(Json(s.coord.reload()?))
}
