//! The HTTP API and the web UI.
//!
//! Requests that change state need `Authorization: Bearer <token>`; reads
//! need it too unless the server runs with [`Reads::Open`]. The UI's files,
//! built from `web/` into `web/dist`, are compiled into the binary.

use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::ws::WebSocketUpgrade;
use axum::extract::{FromRequestParts, Path, Query, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::{Stream, StreamExt};
use include_dir::{Dir, include_dir};
use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_stream::wrappers::WatchStream;

use crate::coordinator::{Coordinator, Error, Until};
use crate::host::Backend;
use crate::model::{ItemId, JobRequest, LeaseRequest, PriorityRequest, RenewRequest};
use crate::shell::{self, ShellSettings};

/// The built UI. `web/dist` is committed, so a build needs no Node.
static DIST: Dir<'_> = include_dir!("$CARGO_MANIFEST_DIR/web/dist");

/// Longest wait one `/wait` request may ask for.
const MAX_WAIT_SECS: u64 = 300;

/// Bytes sent per log chunk.
const LOG_READ: usize = 64 * 1024;

struct AppState<B> {
    coord: Coordinator<B>,
    token: String,
    shell: Option<ShellSettings>,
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

/// How the API serves requests.
#[derive(Clone, Debug)]
pub struct Settings {
    /// Needed for writes, for the shell, and for reads under [`Reads::Token`].
    pub token: String,
    pub reads: Reads,
    /// Serve the remote shell at `/api/shell`; `None` leaves the route out.
    pub shell: Option<ShellSettings>,
}

impl Settings {
    /// Reads need the token and the shell is off.
    #[must_use]
    pub fn new(token: String) -> Self {
        Self {
            token,
            reads: Reads::Token,
            shell: None,
        }
    }
}

/// Builds the router for `coord`. The UI's files are always served, since
/// they hold no data.
pub fn router<B: Backend>(coord: Coordinator<B>, settings: Settings) -> Router {
    let Settings {
        token,
        reads,
        shell,
    } = settings;
    let shell_on = shell.is_some();
    let state: Shared<B> = Arc::new(AppState {
        coord,
        token,
        shell,
    });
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
        .route("/api/items/{id}/log", get(log::<B>))
        .route("/api/history", get(history::<B>))
        .route("/api/log", get(event_log::<B>));
    if reads == Reads::Token {
        read_routes = read_routes.route_layer(auth());
    }
    let mut app = Router::new().merge(read_routes).merge(writes);
    if shell_on {
        // The shell needs the token whatever `reads` says.
        app = app.merge(
            Router::new()
                .route("/api/shell", get(shell_socket::<B>))
                .route_layer(auth()),
        );
    }
    app.fallback(get(asset)).with_state(state)
}

/// Serves a file of the built UI: `/` is `index.html`, and the hashed files
/// under `/assets/` never change.
async fn asset(uri: axum::http::Uri) -> Response {
    let path = match uri.path().trim_start_matches('/') {
        "" => "index.html",
        p => p,
    };
    let Some(file) = DIST.get_file(path) else {
        let body = serde_json::json!({ "error": "not found" });
        return (StatusCode::NOT_FOUND, Json(body)).into_response();
    };
    let cache = if path.starts_with("assets/") {
        "public, max-age=31536000, immutable"
    } else {
        "no-cache"
    };
    (
        [
            (header::CONTENT_TYPE, content_type(path)),
            (header::CACHE_CONTROL, cache),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (header::CONTENT_SECURITY_POLICY, CSP),
        ],
        file.contents(),
    )
        .into_response()
}

/// Scripts and styles come only from the binary, and no other site may frame
/// the page, whose buttons cancel work and open shells.
const CSP: &str = "default-src 'self'; style-src 'self' 'unsafe-inline'; \
    connect-src 'self' ws: wss:; img-src 'self'; frame-ancestors 'none'";

fn content_type(path: &str) -> &'static str {
    match path.rsplit_once('.').map_or("", |(_, ext)| ext) {
        "html" => "text/html; charset=utf-8",
        "js" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "ico" => "image/x-icon",
        "woff2" => "font/woff2",
        "json" => "application/json",
        _ => "application/octet-stream",
    }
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

fn full_status<B: Backend>(s: &AppState<B>) -> Result<crate::model::Status, Error> {
    let mut status = s.coord.status()?;
    status.shell = s.shell.is_some();
    Ok(status)
}

async fn status<B: Backend>(State(s): State<Shared<B>>) -> ApiResult<crate::model::Status> {
    Ok(Json(full_status(&s)?))
}

async fn history<B: Backend>(State(s): State<Shared<B>>) -> Json<Vec<crate::model::GpuHistory>> {
    Json(s.coord.history())
}

async fn event_log<B: Backend>(
    State(s): State<Shared<B>>,
    Query(q): Query<ItemsQuery>,
) -> ApiResult<Vec<crate::model::LogEntry>> {
    Ok(Json(s.coord.log(q.limit.min(1000))?))
}

#[derive(Deserialize)]
struct ShellQuery {
    host: String,
}

/// Upgrades to a shell session on a configured host. The token was checked
/// by the middleware; this checks the origin and the host first.
async fn shell_socket<B: Backend>(
    State(s): State<Shared<B>>,
    Query(q): Query<ShellQuery>,
    request: Request,
) -> Response {
    let refuse = |code: StatusCode, error: String| {
        (code, Json(serde_json::json!({ "error": error }))).into_response()
    };
    let Some(settings) = s.shell.clone() else {
        return refuse(StatusCode::NOT_FOUND, "the shell is off".into());
    };
    let (mut parts, _) = request.into_parts();
    if !shell::origin_allowed(&parts.headers) {
        return refuse(
            StatusCode::FORBIDDEN,
            "the Origin header must match the page's origin".into(),
        );
    }
    let Some(host) = s.coord.config().host(&q.host).cloned() else {
        return refuse(StatusCode::NOT_FOUND, format!("no host {:?}", q.host));
    };
    let client = shell::client_name(&parts);
    match WebSocketUpgrade::from_request_parts(&mut parts, &()).await {
        Ok(ws) => {
            let coord = s.coord.clone();
            ws.on_upgrade(move |socket| shell::session(coord, settings, socket, host, client))
        }
        Err(e) => e.into_response(),
    }
}

async fn events<B: Backend>(
    State(s): State<Shared<B>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let coord = s.coord.clone();
    let state = Arc::clone(&s);
    // A watch stream skips intermediate versions, so the pause below also
    // merges bursts of changes into one update.
    let stream = WatchStream::new(coord.changes()).then(move |_| {
        let state = Arc::clone(&state);
        async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            let event = match full_status(&state) {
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
