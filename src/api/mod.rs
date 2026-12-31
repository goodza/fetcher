use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::extract::{Path as AxumPath, Request, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;
use tokio::sync::watch;
use tokio_util::io::ReaderStream;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

mod media;

const DEFAULT_LISTEN_ADDR: &str = "127.0.0.1:8090";
const MAX_TOKEN_BYTES: usize = 8_192;
const MIN_TOKEN_LEN: usize = 32;
const MAX_REQUEST_BODY: usize = 4 * 1024;
const MAX_JOBS: usize = 64;
const JOB_RETENTION: Duration = Duration::from_secs(60 * 60);
const CLEANUP_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum JobStatus {
    Queued,
    Downloading,
    Ready,
    Failed,
}

impl JobStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Downloading => "downloading",
            Self::Ready => "ready",
            Self::Failed => "failed",
        }
    }
}

#[derive(Clone)]
struct FileEntry {
    name: String,
    path: PathBuf,
    size: u64,
    content_type: &'static str,
}

struct Job {
    status: JobStatus,
    error: Option<String>,
    expires_at: Option<u64>,
    work_dir: PathBuf,
    files: Vec<FileEntry>,
    cancel: CancellationToken,
    done: Option<watch::Receiver<bool>>,
}

struct ApiState {
    _instance_lock: std::fs::File,
    token: Vec<u8>,
    jobs: Mutex<HashMap<Uuid, Job>>,
    queue: crate::DownloadQueue,
    base_dir: PathBuf,
    http: reqwest::Client,
}

struct Config {
    token: Vec<u8>,
    listen_addr: SocketAddr,
    base_dir: PathBuf,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateDownloadRequest {
    url: String,
    #[serde(default)]
    kind: Option<media::MediaKind>,
    #[serde(default)]
    language: Option<String>,
}

#[derive(Serialize)]
struct CreatedResponse {
    id: String,
    status: &'static str,
    status_url: String,
}

#[derive(Serialize)]
struct FileResponse {
    name: String,
    size: u64,
    content_type: &'static str,
    download_url: String,
}

#[derive(Serialize)]
struct JobResponse {
    id: String,
    status: &'static str,
    error: Option<String>,
    expires_at: Option<u64>,
    files: Vec<FileResponse>,
}

pub(crate) async fn start(queue: crate::DownloadQueue) -> Result<(), String> {
    let Some(config) = Config::from_env()? else {
        log::info!("Media API disabled: set MEDIA_API_TOKEN_FILE or MEDIA_API_TOKEN");
        return Ok(());
    };
    create_private_dir(&config.base_dir).await?;
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(120))
        .connect_timeout(Duration::from_secs(10))
        .build()
        .map_err(|e| format!("Cannot create media API HTTP client: {e}"))?;
    let listener = tokio::net::TcpListener::bind(config.listen_addr)
        .await
        .map_err(|e| format!("Cannot bind media API on {}: {e}", config.listen_addr))?;
    let actual_addr = listener.local_addr().unwrap_or(config.listen_addr);
    let (base_dir, lock) =
        tokio::task::spawn_blocking(move || instance_directory(&config.base_dir))
            .await
            .map_err(|error| format!("Media API storage task failed: {error}"))?
            .map_err(|error| format!("Cannot initialize media API storage: {error}"))?;
    let state = Arc::new(ApiState {
        _instance_lock: lock,
        token: config.token,
        jobs: Mutex::new(HashMap::new()),
        queue,
        base_dir,
        http,
    });
    let app = router(Arc::clone(&state));
    tokio::spawn(cleanup_loop(Arc::clone(&state)));
    tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, app).await {
            log::error!("Media API server stopped: {error}");
        }
    });
    log::info!(
        "Media API listening on http://{actual_addr} (loopback plain HTTP; terminate HTTPS at the reverse proxy)"
    );
    Ok(())
}

fn router(state: Arc<ApiState>) -> Router {
    Router::new()
        .route("/api/v1/downloads", post(create_download))
        .route(
            "/api/v1/downloads/{id}",
            get(get_download).delete(delete_download),
        )
        .route(
            "/api/v1/downloads/{id}/files/{index}",
            get(get_download_file),
        )
        .layer(middleware::from_fn_with_state(state.clone(), require_auth))
        .with_state(state)
}

async fn require_auth(
    State(state): State<Arc<ApiState>>,
    request: Request,
    next: Next,
) -> Response {
    if !authorized(&state, request.headers()) {
        return unauthorized_response();
    }
    next.run(request).await
}

fn authorized(state: &ApiState, headers: &HeaderMap) -> bool {
    let Some(value) = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    let Some((scheme, token)) = value.split_once(' ') else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case("Bearer") {
        return false;
    }
    let provided = token.as_bytes();
    provided.len() == state.token.len() && bool::from(provided.ct_eq(state.token.as_slice()))
}

fn unauthorized_response() -> Response {
    let mut response = error_response(StatusCode::UNAUTHORIZED, "unauthorized");
    response
        .headers_mut()
        .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    response
}

fn error_response(status: StatusCode, code: &'static str) -> Response {
    (status, Json(serde_json::json!({ "error": code }))).into_response()
}

async fn create_download(State(state): State<Arc<ApiState>>, request: Request) -> Response {
    let is_json = request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("application/json"));
    if !is_json {
        return error_response(StatusCode::UNSUPPORTED_MEDIA_TYPE, "unsupported_media_type");
    }
    let bytes = match axum::body::to_bytes(request.into_body(), MAX_REQUEST_BODY).await {
        Ok(bytes) => bytes,
        Err(_) => return error_response(StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large"),
    };
    let request: CreateDownloadRequest = match serde_json::from_slice(&bytes) {
        Ok(request) => request,
        Err(_) => return error_response(StatusCode::BAD_REQUEST, "invalid_json"),
    };
    let validated =
        match media::validate_request(&request.url, request.kind, request.language.as_deref()) {
            Ok(validated) => validated,
            Err(error) => {
                return error_response(StatusCode::UNPROCESSABLE_ENTITY, error.code());
            }
        };

    prune_expired(&state).await;
    let id = Uuid::new_v4();
    let work_dir = state.base_dir.join(id.to_string());
    if let Err(error) = tokio::fs::create_dir(&work_dir).await {
        log::error!("Media API could not create job directory: {error}");
        return error_response(StatusCode::INTERNAL_SERVER_ERROR, "internal_error");
    }
    let cancel = CancellationToken::new();
    let task_cancel = cancel.clone();
    let (done_tx, done_rx) = watch::channel(false);
    let job = Job {
        status: JobStatus::Queued,
        error: None,
        expires_at: None,
        work_dir: work_dir.clone(),
        files: Vec::new(),
        cancel,
        done: Some(done_rx),
    };
    if !insert_job(&state, id, job) {
        let _ = tokio::fs::remove_dir_all(&work_dir).await;
        return error_response(StatusCode::SERVICE_UNAVAILABLE, "too_many_jobs");
    }

    let task_state = Arc::clone(&state);
    tokio::spawn(async move {
        crate::cancel::scope(task_cancel, media::run_job(task_state, id, validated)).await;
        let _ = done_tx.send(true);
    });

    let status_url = format!("/api/v1/downloads/{id}");
    let body = CreatedResponse {
        id: id.to_string(),
        status: JobStatus::Queued.as_str(),
        status_url: status_url.clone(),
    };
    let mut response = (StatusCode::ACCEPTED, Json(body)).into_response();
    if let Ok(location) = HeaderValue::from_str(&status_url) {
        response.headers_mut().insert(header::LOCATION, location);
    }
    response
}

async fn get_download(
    State(state): State<Arc<ApiState>>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    prune_expired(&state).await;
    let Ok(id) = Uuid::parse_str(&id) else {
        return error_response(StatusCode::NOT_FOUND, "unknown_job");
    };
    let response = {
        let jobs = state
            .jobs
            .lock()
            .expect("media API job store lock poisoned");
        let Some(job) = jobs.get(&id) else {
            return error_response(StatusCode::NOT_FOUND, "unknown_job");
        };
        let files = job
            .files
            .iter()
            .enumerate()
            .map(|(index, file)| FileResponse {
                name: file.name.clone(),
                size: file.size,
                content_type: file.content_type,
                download_url: format!("/api/v1/downloads/{id}/files/{index}"),
            })
            .collect();
        JobResponse {
            id: id.to_string(),
            status: job.status.as_str(),
            error: job.error.clone(),
            expires_at: job.expires_at,
            files,
        }
    };
    (StatusCode::OK, Json(response)).into_response()
}

async fn get_download_file(
    State(state): State<Arc<ApiState>>,
    AxumPath((id, index)): AxumPath<(String, String)>,
) -> Response {
    prune_expired(&state).await;
    let Ok(id) = Uuid::parse_str(&id) else {
        return error_response(StatusCode::NOT_FOUND, "file_not_found");
    };
    let Ok(index) = index.parse::<usize>() else {
        return error_response(StatusCode::NOT_FOUND, "file_not_found");
    };
    let entry = {
        let jobs = state
            .jobs
            .lock()
            .expect("media API job store lock poisoned");
        let Some(job) = jobs.get(&id) else {
            return error_response(StatusCode::NOT_FOUND, "file_not_found");
        };
        if job.status != JobStatus::Ready {
            return error_response(StatusCode::NOT_FOUND, "file_not_found");
        }
        let Some(file) = job.files.get(index) else {
            return error_response(StatusCode::NOT_FOUND, "file_not_found");
        };
        file.clone()
    };
    let file = match tokio::fs::File::open(&entry.path).await {
        Ok(file) => file,
        Err(_) => return error_response(StatusCode::NOT_FOUND, "file_not_found"),
    };

    let stream = ReaderStream::new(file);
    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = StatusCode::OK;
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(entry.content_type),
    );
    if let Ok(length) = HeaderValue::from_str(&entry.size.to_string()) {
        headers.insert(header::CONTENT_LENGTH, length);
    }
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    let disposition = format!("attachment; filename=\"{}\"", entry.name);
    if let Ok(disposition) = HeaderValue::from_str(&disposition) {
        headers.insert(header::CONTENT_DISPOSITION, disposition);
    }
    response
}

async fn delete_download(
    State(state): State<Arc<ApiState>>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    prune_expired(&state).await;
    let Ok(id) = Uuid::parse_str(&id) else {
        return error_response(StatusCode::NOT_FOUND, "unknown_job");
    };
    let job = {
        let mut jobs = state
            .jobs
            .lock()
            .expect("media API job store lock poisoned");
        jobs.remove(&id)
    };
    let Some(job) = job else {
        return error_response(StatusCode::NOT_FOUND, "unknown_job");
    };
    job.cancel.cancel();
    if let Some(mut done) = job.done {
        if !*done.borrow() {
            while done.changed().await.is_ok() {
                if *done.borrow() {
                    break;
                }
            }
        }
    }
    let _ = tokio::fs::remove_dir_all(&job.work_dir).await;
    log::info!("Media API job {id} deleted");
    StatusCode::NO_CONTENT.into_response()
}

async fn cleanup_loop(state: Arc<ApiState>) {
    let mut interval = tokio::time::interval(CLEANUP_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        prune_expired(&state).await;
    }
}

fn insert_job(state: &ApiState, id: Uuid, job: Job) -> bool {
    let mut jobs = state
        .jobs
        .lock()
        .expect("media API job store lock poisoned");
    if jobs.len() >= MAX_JOBS {
        return false;
    }
    jobs.insert(id, job);
    true
}

async fn prune_expired(state: &ApiState) {
    let now = now_secs();
    let expired: Vec<Job> = {
        let mut jobs = state
            .jobs
            .lock()
            .expect("media API job store lock poisoned");
        let ids: Vec<Uuid> = jobs
            .iter()
            .filter(|(_, job)| job.expires_at.is_some_and(|expires| expires <= now))
            .map(|(id, _)| *id)
            .collect();
        ids.into_iter().filter_map(|id| jobs.remove(&id)).collect()
    };
    for job in expired {
        let _ = tokio::fs::remove_dir_all(&job.work_dir).await;
    }
}

fn update_job<F>(state: &ApiState, id: Uuid, update: F) -> bool
where
    F: FnOnce(&mut Job),
{
    let mut jobs = state
        .jobs
        .lock()
        .expect("media API job store lock poisoned");
    let Some(job) = jobs.get_mut(&id) else {
        return false;
    };
    update(job);
    true
}

fn mark_job_downloading(state: &ApiState, id: Uuid) -> bool {
    update_job(state, id, |job| {
        job.status = JobStatus::Downloading;
    })
}

fn mark_job_ready(state: &ApiState, id: Uuid, files: Vec<FileEntry>) -> bool {
    update_job(state, id, |job| {
        job.status = JobStatus::Ready;
        job.error = None;
        job.files = files;
        job.expires_at = Some(now_secs() + JOB_RETENTION.as_secs());
    })
}

fn mark_job_failed(state: &ApiState, id: Uuid, error: String) -> bool {
    update_job(state, id, |job| {
        job.status = JobStatus::Failed;
        job.error = Some(error);
        job.files.clear();
        job.expires_at = Some(now_secs() + JOB_RETENTION.as_secs());
    })
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or_default()
}

// Job records are in memory. Publish each instance only after locking it,
// so a concurrent startup cannot remove a live instance's files.
fn instance_directory(root: &Path) -> std::io::Result<(PathBuf, std::fs::File)> {
    use std::fs::{self, File, TryLockError};
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(id) = name
            .to_str()
            .and_then(|name| name.strip_prefix("instance-"))
        else {
            continue;
        };
        if Uuid::parse_str(id).is_err() || !entry.file_type()?.is_dir() {
            continue;
        }
        let path = entry.path();
        let lock = match File::options()
            .read(true)
            .write(true)
            .open(path.join(".lock"))
        {
            Ok(lock) => lock,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                log::warn!("Cannot inspect API instance: {error}");
                continue;
            }
        };
        match lock.try_lock() {
            Ok(()) => {
                if let Err(error) = fs::remove_dir_all(&path) {
                    log::warn!("Cannot remove stale API instance: {error}");
                }
            }
            Err(TryLockError::WouldBlock) => {}
            Err(TryLockError::Error(error)) => log::warn!("Cannot lock API instance: {error}"),
        }
    }
    let staging = tempfile::tempdir_in(root)?;
    let lock = File::create_new(staging.path().join(".lock"))?;
    lock.try_lock()?;
    let path = root.join(format!("instance-{}", Uuid::new_v4()));
    fs::rename(staging.path(), &path)?;
    let _ = staging.keep();
    Ok((path, lock))
}

async fn create_private_dir(path: &Path) -> Result<(), String> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        #[cfg(unix)]
        {
            use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
            let mut builder = std::fs::DirBuilder::new();
            builder.recursive(true).mode(0o700);
            builder
                .create(&path)
                .map_err(|error| format!("Cannot create {}: {error}", path.display()))?;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700))
                .map_err(|error| format!("Cannot secure {}: {error}", path.display()))?;
        }
        #[cfg(not(unix))]
        {
            std::fs::create_dir_all(&path)
                .map_err(|error| format!("Cannot create {}: {error}", path.display()))?;
        }
        Ok::<(), String>(())
    })
    .await
    .map_err(|error| format!("Media API directory setup task failed: {error}"))?
}

impl Config {
    fn from_env() -> Result<Option<Self>, String> {
        let token = if let Some(path) = environment_value("MEDIA_API_TOKEN_FILE") {
            let bytes = read_limited(Path::new(&path), MAX_TOKEN_BYTES)?;
            Some(parse_token(bytes)?)
        } else if let Some(token) = std::env::var("MEDIA_API_TOKEN")
            .ok()
            .filter(|token| !token.is_empty())
        {
            Some(parse_token(token.into_bytes())?)
        } else {
            None
        };
        let Some(token) = token else {
            return Ok(None);
        };
        let listen = environment_value("MEDIA_API_LISTEN_ADDR")
            .unwrap_or_else(|| DEFAULT_LISTEN_ADDR.to_string());
        let listen_addr: SocketAddr = listen.parse().map_err(|error| {
            format!("MEDIA_API_LISTEN_ADDR must be an IP address and port: {error}")
        })?;
        if !listen_addr.ip().is_loopback() {
            return Err("MEDIA_API_LISTEN_ADDR must bind a loopback address".into());
        }
        Ok(Some(Self {
            token,
            listen_addr,
            base_dir: std::env::temp_dir().join("fetcher-media-api"),
        }))
    }
}

fn environment_value(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn read_limited(path: &Path, limit: usize) -> Result<Vec<u8>, String> {
    use std::io::Read;
    let file = std::fs::File::open(path)
        .map_err(|error| format!("Cannot open token file {}: {error}", path.display()))?;
    let mut bytes = Vec::new();
    file.take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| format!("Cannot read token file: {error}"))?;
    if bytes.len() > limit {
        return Err("Media API token file is too large".into());
    }
    Ok(bytes)
}

fn parse_token(mut bytes: Vec<u8>) -> Result<Vec<u8>, String> {
    while matches!(bytes.last(), Some(b'\r' | b'\n')) {
        bytes.pop();
    }
    if bytes.len() < MIN_TOKEN_LEN || !bytes.iter().all(|byte| byte.is_ascii_graphic()) {
        return Err(format!(
            "Media API token must be at least {MIN_TOKEN_LEN} ASCII graphic characters"
        ));
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use axum::http::{Method, Request as HttpRequest};
    use serde_json::Value;
    use tower::ServiceExt;

    const TOKEN: &str = "test-token-012345678901234567890123456789";

    fn test_state() -> (Arc<ApiState>, PathBuf) {
        let base_dir =
            std::env::temp_dir().join(format!("fetcher-media-api-test-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&base_dir).unwrap();
        let state = Arc::new(ApiState {
            _instance_lock: tempfile::tempfile().unwrap(),
            token: TOKEN.as_bytes().to_vec(),
            jobs: Mutex::new(HashMap::new()),
            queue: crate::new_download_queue(1),
            base_dir: base_dir.clone(),
            http: reqwest::Client::new(),
        });
        (state, base_dir)
    }

    fn api_request(
        method: Method,
        uri: &str,
        token: Option<&str>,
        content_type: Option<&str>,
        body: &str,
    ) -> HttpRequest<Body> {
        let mut builder = HttpRequest::builder().method(method).uri(uri);
        if let Some(token) = token {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        if let Some(content_type) = content_type {
            builder = builder.header(header::CONTENT_TYPE, content_type);
        }
        builder.body(Body::from(body.to_string())).unwrap()
    }

    fn json_post(url: &str) -> HttpRequest<Body> {
        api_request(
            Method::POST,
            "/api/v1/downloads",
            Some(TOKEN),
            Some("application/json"),
            &serde_json::json!({ "url": url }).to_string(),
        )
    }

    async fn response_json(response: Response) -> Value {
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        serde_json::from_slice(&body).unwrap()
    }

    fn insert_ready_job(state: &ApiState, bytes: &[u8]) -> Uuid {
        let id = Uuid::new_v4();
        let work_dir = state.base_dir.join(id.to_string());
        std::fs::create_dir_all(&work_dir).unwrap();
        let path = work_dir.join("video.mp4");
        std::fs::write(&path, bytes).unwrap();
        state.jobs.lock().unwrap().insert(
            id,
            Job {
                status: JobStatus::Ready,
                error: None,
                expires_at: Some(now_secs() + JOB_RETENTION.as_secs()),
                work_dir,
                files: vec![FileEntry {
                    name: "video.mp4".into(),
                    path,
                    size: bytes.len() as u64,
                    content_type: "video/mp4",
                }],
                cancel: CancellationToken::new(),
                done: None,
            },
        );
        id
    }

    fn dummy_job(base_dir: &Path, id: Uuid) -> Job {
        Job {
            status: JobStatus::Queued,
            error: None,
            expires_at: None,
            work_dir: base_dir.join(id.to_string()),
            files: Vec::new(),
            cancel: CancellationToken::new(),
            done: None,
        }
    }

    #[test]
    fn token_validation_requires_graphic_characters_and_minimum_length() {
        assert!(parse_token(b"short".to_vec()).is_err());
        assert!(parse_token(b"token with spaces 012345678901234567890123456789".to_vec()).is_err());
        let mut newline_terminated = "a".repeat(MIN_TOKEN_LEN).into_bytes();
        newline_terminated.extend_from_slice(b"\r\n");
        assert_eq!(
            parse_token(newline_terminated).unwrap(),
            "a".repeat(MIN_TOKEN_LEN).into_bytes()
        );
    }

    #[tokio::test]
    async fn all_routes_require_the_bearer_token() {
        let (state, base_dir) = test_state();
        let app = router(Arc::clone(&state));

        let response = app
            .clone()
            .oneshot(api_request(
                Method::GET,
                "/api/v1/downloads/00000000-0000-0000-0000-000000000000",
                None,
                None,
                "",
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            response.headers().get(header::WWW_AUTHENTICATE).unwrap(),
            "Bearer"
        );

        let response = app
            .clone()
            .oneshot(api_request(
                Method::GET,
                "/api/v1/downloads/00000000-0000-0000-0000-000000000000",
                Some("wrong-token-012345678901234567890123456789"),
                None,
                "",
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

        let response = app
            .oneshot(api_request(
                Method::GET,
                "/api/v1/downloads/00000000-0000-0000-0000-000000000000",
                Some(TOKEN),
                None,
                "",
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_eq!(response_json(response).await["error"], "unknown_job");
        let _ = std::fs::remove_dir_all(base_dir);
    }

    #[test]
    fn startup_reclaims_only_abandoned_instances() {
        let root = tempfile::tempdir().unwrap();
        let unrelated = root.path().join("unrelated");
        std::fs::create_dir(&unrelated).unwrap();
        let (first, lock) = instance_directory(root.path()).unwrap();
        let media = first.join("video.mp4");
        std::fs::write(&media, b"fixture").unwrap();
        let (second, _live) = instance_directory(root.path()).unwrap();
        assert!(media.exists());
        drop(lock);
        let _restart = instance_directory(root.path()).unwrap();
        assert!(!first.exists());
        assert!(second.exists());
        assert!(unrelated.exists());
    }

    #[test]
    fn watch_links_keep_only_the_video_id() {
        for query in ["v=abc123&t=30s", "list=foo&v=abc123&si=share#t=10"] {
            let url = format!("https://www.youtube.com/watch?{query}");
            let request = media::validate_request(&url, None, None).unwrap();
            assert_eq!(request.url, "https://www.youtube.com/watch?v=abc123");
        }
        for query in [
            "v=abc123 extra",
            "v=abc123&v=other",
            "nov=abc123",
            "v=abc123!",
        ] {
            let url = format!("https://www.youtube.com/watch?{query}");
            assert!(media::validate_request(&url, None, None).is_err());
        }
    }

    #[test]
    fn request_validation_resolves_kinds_and_rejects_bad_inputs() {
        use media::{validate_request, MediaKind, ValidationError};

        let video = validate_request("https://youtu.be/abc123?si=share", None, None).unwrap();
        assert_eq!(video.kind, MediaKind::Video);
        assert_eq!(video.url, "https://youtu.be/abc123");

        let audio = validate_request(
            "https://www.youtube.com/watch?v=abc123",
            Some(MediaKind::Audio),
            None,
        )
        .unwrap();
        assert_eq!(audio.kind, MediaKind::Audio);

        let subtitle = validate_request(
            "https://www.youtube.com/shorts/abc123",
            Some(MediaKind::Subtitles),
            Some("en"),
        )
        .unwrap();
        assert_eq!(subtitle.kind, MediaKind::Subtitles);
        assert_eq!(subtitle.language.as_deref(), Some("en"));

        let photo = validate_request(
            "https://www.instagram.com/p/Dc8rXEpmoDK/?igsh=test",
            None,
            None,
        )
        .unwrap();
        assert_eq!(photo.kind, MediaKind::Post);
        for kind in [MediaKind::Post, MediaKind::Photos, MediaKind::Video] {
            assert_eq!(
                validate_request(
                    "https://www.instagram.com/p/DhkyF5aiPpP/?img_index=2",
                    Some(kind),
                    None
                )
                .unwrap()
                .kind,
                kind
            );
        }

        let profile = validate_request(
            "https://www.instagram.com/kolka_elf",
            Some(MediaKind::ProfileBoth),
            None,
        )
        .unwrap();
        assert_eq!(profile.kind, MediaKind::ProfileBoth);

        assert_eq!(
            validate_request("https://www.instagram.com/kolka_elf", None, None)
                .err()
                .unwrap()
                .code(),
            ValidationError::KindRequired.code()
        );
        assert_eq!(
            validate_request(
                "https://www.youtube.com/watch?v=abc123",
                Some(MediaKind::Subtitles),
                None,
            )
            .err()
            .unwrap()
            .code(),
            ValidationError::LanguageRequired.code()
        );
        assert_eq!(
            validate_request(
                "https://www.youtube.com/watch?v=abc123",
                Some(MediaKind::Video),
                Some("en"),
            )
            .err()
            .unwrap()
            .code(),
            ValidationError::InvalidLanguage.code()
        );
        assert_eq!(
            validate_request(
                "https://www.youtube.com/watch?v=abc123",
                Some(MediaKind::Subtitles),
                Some("../en"),
            )
            .err()
            .unwrap()
            .code(),
            ValidationError::InvalidLanguage.code()
        );
        assert_eq!(
            validate_request(
                "https://x.com/user/status/123",
                Some(MediaKind::Audio),
                None
            )
            .err()
            .unwrap()
            .code(),
            ValidationError::UnsupportedKind.code()
        );
        assert_eq!(
            validate_request("https://example.test/video", None, None)
                .err()
                .unwrap()
                .code(),
            ValidationError::UnsupportedUrl.code()
        );
        assert_eq!(
            validate_request("watch https://youtu.be/abc123", None, None)
                .err()
                .unwrap()
                .code(),
            ValidationError::UnsupportedUrl.code()
        );
    }

    #[tokio::test]
    async fn rejects_bad_http_payloads_with_json_errors() {
        let (state, base_dir) = test_state();
        let app = router(state);

        let response = app
            .clone()
            .oneshot(api_request(
                Method::POST,
                "/api/v1/downloads",
                Some(TOKEN),
                Some("text/plain"),
                "{}",
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
        assert_eq!(
            response_json(response).await["error"],
            "unsupported_media_type"
        );

        let response = app
            .clone()
            .oneshot(api_request(
                Method::POST,
                "/api/v1/downloads",
                Some(TOKEN),
                Some("application/json"),
                "{",
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(response_json(response).await["error"], "invalid_json");

        let response = app
            .clone()
            .oneshot(api_request(
                Method::POST,
                "/api/v1/downloads",
                Some(TOKEN),
                Some("application/json"),
                &serde_json::json!({"url": "https://youtu.be/abc123", "extra": true}).to_string(),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let oversized = format!(
            "{{\"url\":\"https://youtu.be/abc123\",\"pad\":\"{}\"}}",
            "x".repeat(MAX_REQUEST_BODY)
        );
        let response = app
            .clone()
            .oneshot(api_request(
                Method::POST,
                "/api/v1/downloads",
                Some(TOKEN),
                Some("application/json"),
                &oversized,
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(response_json(response).await["error"], "payload_too_large");

        let response = app
            .clone()
            .oneshot(json_post("https://example.test/video"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(response_json(response).await["error"], "unsupported_url");

        let response = app
            .oneshot(json_post("https://www.instagram.com/kolka_elf"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(response_json(response).await["error"], "kind_required");
        let _ = std::fs::remove_dir_all(base_dir);
    }

    #[tokio::test]
    async fn creates_a_queued_job_and_deletes_it() {
        let (state, base_dir) = test_state();
        let app = router(Arc::clone(&state));
        let permit = state.queue.semaphore.clone().acquire_owned().await.unwrap();

        let response = app
            .clone()
            .oneshot(json_post("https://youtu.be/abc123"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let location = response
            .headers()
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let body = response_json(response).await;
        let id = body["id"].as_str().unwrap().to_string();
        assert_eq!(body["status"], "queued");
        assert_eq!(body["status_url"], location);
        assert_eq!(location, format!("/api/v1/downloads/{id}"));

        let status = app
            .clone()
            .oneshot(api_request(Method::GET, &location, Some(TOKEN), None, ""))
            .await
            .unwrap();
        assert_eq!(status.status(), StatusCode::OK);
        assert_eq!(response_json(status).await["status"], "queued");

        let deleted = app
            .clone()
            .oneshot(api_request(
                Method::DELETE,
                &location,
                Some(TOKEN),
                None,
                "",
            ))
            .await
            .unwrap();
        assert_eq!(deleted.status(), StatusCode::NO_CONTENT);

        let missing = app
            .oneshot(api_request(Method::GET, &location, Some(TOKEN), None, ""))
            .await
            .unwrap();
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        drop(permit);
        let _ = std::fs::remove_dir_all(base_dir);
    }

    #[tokio::test]
    async fn serves_ready_files_with_download_headers_and_cleans_up() {
        let (state, base_dir) = test_state();
        let id = insert_ready_job(&state, b"video-bytes");
        let app = router(Arc::clone(&state));

        let status = app
            .clone()
            .oneshot(api_request(
                Method::GET,
                &format!("/api/v1/downloads/{id}"),
                Some(TOKEN),
                None,
                "",
            ))
            .await
            .unwrap();
        assert_eq!(status.status(), StatusCode::OK);
        let body = response_json(status).await;
        assert_eq!(body["status"], "ready");
        assert_eq!(body["files"][0]["name"], "video.mp4");
        assert_eq!(body["files"][0]["size"], 11);
        assert_eq!(body["files"][0]["content_type"], "video/mp4");
        assert_eq!(
            body["files"][0]["download_url"],
            format!("/api/v1/downloads/{id}/files/0")
        );

        let file = app
            .clone()
            .oneshot(api_request(
                Method::GET,
                &format!("/api/v1/downloads/{id}/files/0"),
                Some(TOKEN),
                None,
                "",
            ))
            .await
            .unwrap();
        assert_eq!(file.status(), StatusCode::OK);
        assert_eq!(
            file.headers().get(header::CONTENT_TYPE).unwrap(),
            "video/mp4"
        );
        assert_eq!(file.headers().get(header::CONTENT_LENGTH).unwrap(), "11");
        assert_eq!(
            file.headers().get(header::CONTENT_DISPOSITION).unwrap(),
            "attachment; filename=\"video.mp4\""
        );
        assert_eq!(
            file.headers().get(header::CACHE_CONTROL).unwrap(),
            "no-store"
        );
        assert_eq!(
            to_bytes(file.into_body(), 1024).await.unwrap().as_ref(),
            b"video-bytes"
        );

        let missing_file = app
            .clone()
            .oneshot(api_request(
                Method::GET,
                &format!("/api/v1/downloads/{id}/files/1"),
                Some(TOKEN),
                None,
                "",
            ))
            .await
            .unwrap();
        assert_eq!(missing_file.status(), StatusCode::NOT_FOUND);

        let deleted = app
            .clone()
            .oneshot(api_request(
                Method::DELETE,
                &format!("/api/v1/downloads/{id}"),
                Some(TOKEN),
                None,
                "",
            ))
            .await
            .unwrap();
        assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
        assert!(!base_dir.join(id.to_string()).exists());

        let missing_job = app
            .oneshot(api_request(
                Method::GET,
                &format!("/api/v1/downloads/{id}"),
                Some(TOKEN),
                None,
                "",
            ))
            .await
            .unwrap();
        assert_eq!(missing_job.status(), StatusCode::NOT_FOUND);
        let _ = std::fs::remove_dir_all(base_dir);
    }

    #[tokio::test]
    async fn expired_jobs_are_pruned() {
        let (state, base_dir) = test_state();
        let id = Uuid::new_v4();
        let work_dir = state.base_dir.join(id.to_string());
        std::fs::create_dir_all(&work_dir).unwrap();
        state.jobs.lock().unwrap().insert(
            id,
            Job {
                status: JobStatus::Failed,
                error: Some("failed".into()),
                expires_at: Some(now_secs().saturating_sub(1)),
                work_dir: work_dir.clone(),
                files: Vec::new(),
                cancel: CancellationToken::new(),
                done: None,
            },
        );
        let app = router(Arc::clone(&state));
        let response = app
            .oneshot(api_request(
                Method::GET,
                &format!("/api/v1/downloads/{id}"),
                Some(TOKEN),
                None,
                "",
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert!(!work_dir.exists());
        assert!(state.jobs.lock().unwrap().is_empty());
        let _ = std::fs::remove_dir_all(base_dir);
    }

    #[tokio::test]
    async fn job_limit_returns_service_unavailable() {
        let (state, base_dir) = test_state();
        {
            let mut jobs = state.jobs.lock().unwrap();
            for _ in 0..MAX_JOBS {
                let id = Uuid::new_v4();
                jobs.insert(id, dummy_job(&base_dir, id));
            }
        }
        let app = router(Arc::clone(&state));
        let response = app
            .oneshot(json_post("https://youtu.be/abc123"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response_json(response).await["error"], "too_many_jobs");
        let _ = std::fs::remove_dir_all(base_dir);
    }

    #[cfg(unix)]
    mod process_cancellation {
        use super::*;
        use std::ffi::OsString;
        use std::io::{BufRead, BufReader, Read, Write};
        use std::net::{TcpListener, TcpStream};
        use std::os::unix::fs::PermissionsExt;
        use std::path::{Path, PathBuf};
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};
        use std::sync::{Arc as StdArc, Mutex as StdMutex};
        use std::thread;
        use tower::ServiceExt;

        static ENV_LOCK: StdMutex<()> = StdMutex::new(());

        struct EnvVarGuard {
            key: &'static str,
            old: Option<OsString>,
        }

        impl EnvVarGuard {
            fn set(key: &'static str, value: impl AsRef<std::ffi::OsStr>) -> Self {
                let old = std::env::var_os(key);
                std::env::set_var(key, value);
                Self { key, old }
            }

            fn remove(key: &'static str) -> Self {
                let old = std::env::var_os(key);
                std::env::remove_var(key);
                Self { key, old }
            }
        }

        impl Drop for EnvVarGuard {
            fn drop(&mut self) {
                match &self.old {
                    Some(value) => std::env::set_var(self.key, value),
                    None => std::env::remove_var(self.key),
                }
            }
        }

        struct TempDir(PathBuf);

        impl TempDir {
            fn new(label: &str) -> Self {
                let path = std::env::temp_dir()
                    .join(format!("fetcher-api-cancel-{label}-{}", Uuid::new_v4()));
                std::fs::create_dir_all(&path).unwrap();
                Self(path)
            }
        }

        impl Drop for TempDir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        fn shell_quote(path: &Path) -> String {
            format!("'{}'", path.display().to_string().replace('\'', "'\\''"))
        }

        fn write_script(path: &Path, body: &str) {
            std::fs::write(path, body).unwrap();
            let mut permissions = std::fs::metadata(path).unwrap().permissions();
            permissions.set_mode(0o755);
            std::fs::set_permissions(path, permissions).unwrap();
        }

        fn blocking_script(pid_file: &Path, child_file: &Path) -> String {
            format!(
                "#!/bin/sh\necho $$ > {}\nsleep 60 &\necho $! > {}\nwait\n",
                shell_quote(pid_file),
                shell_quote(child_file)
            )
        }

        fn prepend_path(bin: &Path) -> EnvVarGuard {
            let old = std::env::var_os("PATH").unwrap_or_default();
            let mut paths = vec![bin.to_path_buf()];
            paths.extend(std::env::split_paths(&old));
            EnvVarGuard::set("PATH", std::env::join_paths(paths).unwrap())
        }

        async fn wait_for_value(path: &Path) -> String {
            for _ in 0..300 {
                if let Ok(contents) = tokio::fs::read_to_string(path).await {
                    let value = contents.trim();
                    if !value.is_empty() {
                        return value.to_string();
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("timed out waiting for {}", path.display());
        }

        fn process_running(pid: u32) -> bool {
            if pid == 0 {
                return false;
            }
            if unsafe { libc::kill(pid as i32, 0) } != 0 {
                return false;
            }
            if let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) {
                if let Some(end) = stat.rfind(')') {
                    if let Some(state) = stat[end + 1..].split_whitespace().next() {
                        if matches!(state, "Z" | "X") {
                            return false;
                        }
                    }
                }
            }
            true
        }

        async fn wait_terminated(pid: u32) {
            for _ in 0..300 {
                if !process_running(pid) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("process {pid} was not terminated");
        }

        fn post_body(url: &str, kind: Option<&str>) -> String {
            let mut body = serde_json::json!({ "url": url });
            if let Some(kind) = kind {
                body["kind"] = serde_json::Value::String(kind.to_string());
            }
            body.to_string()
        }

        async fn create_job(app: &axum::Router, url: &str, kind: Option<&str>) -> (String, String) {
            let request = api_request(
                Method::POST,
                "/api/v1/downloads",
                Some(TOKEN),
                Some("application/json"),
                &post_body(url, kind),
            );
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::ACCEPTED);
            let location = response
                .headers()
                .get(header::LOCATION)
                .unwrap()
                .to_str()
                .unwrap()
                .to_string();
            let body = response_json(response).await;
            let id = body["id"].as_str().unwrap().to_string();
            (id, location)
        }

        async fn delete_job(app: &axum::Router, location: &str) -> Response {
            app.clone()
                .oneshot(api_request(Method::DELETE, location, Some(TOKEN), None, ""))
                .await
                .unwrap()
        }

        #[tokio::test]
        async fn delete_cancels_active_yt_dlp_group_and_releases_permit() {
            let _lock = ENV_LOCK.lock().unwrap_or_else(|error| error.into_inner());
            let dir = TempDir::new("ytdlp");
            let bin = dir.0.join("bin");
            std::fs::create_dir(&bin).unwrap();
            let pid_file = dir.0.join("yt-dlp.pid");
            let child_file = dir.0.join("yt-dlp-child.pid");
            write_script(
                &bin.join("yt-dlp"),
                &blocking_script(&pid_file, &child_file),
            );
            let _path = prepend_path(&bin);
            let _refresh = EnvVarGuard::remove("COOKIE_REFRESH_URL");
            let _refresh_token = EnvVarGuard::remove("COOKIE_REFRESH_TOKEN_FILE");
            let (state, base_dir) = test_state();
            let app = router(Arc::clone(&state));

            let (id, location) = create_job(&app, "https://youtu.be/abc123", None).await;
            let pid = wait_for_value(&pid_file).await.parse::<u32>().unwrap();
            let child = wait_for_value(&child_file).await.parse::<u32>().unwrap();
            assert!(process_running(pid));
            assert!(process_running(child));
            assert_eq!(state.queue.semaphore.available_permits(), 0);

            let deleted = delete_job(&app, &location).await;
            assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
            wait_terminated(pid).await;
            wait_terminated(child).await;
            assert_eq!(state.queue.semaphore.available_permits(), 1);
            assert!(!base_dir.join(&id).exists());
            assert!(state.jobs.lock().unwrap().is_empty());
            let _ = std::fs::remove_dir_all(base_dir);
        }

        // Share the process tests' PATH lock and fake tools. No real media
        // or Telegram connection is needed, even for an oversized input.
        #[tokio::test]
        async fn split_cleanup_after_partial_encoding_and_failed_second_upload() {
            let _lock = ENV_LOCK.lock().unwrap_or_else(|error| error.into_inner());
            let bin = TempDir::new("split-tools");
            let dir = TempDir::new("split-media");
            let source = dir.0.join("audio.mp3");
            std::fs::File::create(&source)
                .unwrap()
                .set_len(crate::MAX_LOCAL_UPLOAD_SIZE + 1)
                .unwrap();
            let _path = prepend_path(&bin.0);
            write_script(&bin.0.join("ffprobe"), "#!/bin/sh\necho 60\n");
            let encoder = r#"#!/bin/sh
for pattern do :; done
printf data > "$(printf "$pattern" 0)"
"#;
            write_script(&bin.0.join("ffmpeg"), &format!("{encoder}exit 1\n"));
            let error = crate::split_media(&source, "mp3", crate::MAX_LOCAL_UPLOAD_SIZE)
                .await
                .unwrap_err();
            assert_eq!(error, "ffmpeg split failed");
            assert_eq!(std::fs::read_dir(&dir.0).unwrap().count(), 1);

            write_script(
                &bin.0.join("ffmpeg"),
                &format!("{encoder}printf data > \"$(printf \"$pattern\" 1)\"\n"),
            );
            // The mock closes after the first successful upload.
            let (url, server) = crate::media_status_tests::mock_api(1);
            let bot = crate::Bot::new("123:test").set_api_url(url);
            let error = crate::send_audio(
                &bot,
                crate::ChatId(123),
                &source,
                "test",
                None,
                "https://youtu.be/abc123",
            )
            .await
            .unwrap_err();
            assert!(error.contains("document chunk 2"), "{error}");
            assert_eq!(server.join().unwrap().len(), 1);
            assert!(source.exists());
            assert_eq!(std::fs::read_dir(&dir.0).unwrap().count(), 1);
        }

        #[tokio::test]
        async fn delete_cancels_ffprobe_and_ffmpeg_groups() {
            let _lock = ENV_LOCK.lock().unwrap_or_else(|error| error.into_inner());
            for stage in ["ffprobe", "ffmpeg"] {
                let dir = TempDir::new(stage);
                let bin = dir.0.join("bin");
                std::fs::create_dir(&bin).unwrap();
                let pid_file = dir.0.join("blocked.pid");
                let child_file = dir.0.join("blocked-child.pid");
                write_script(&bin.join("yt-dlp"), "#!/bin/sh\nexit 0\n");
                if stage == "ffprobe" {
                    write_script(
                        &bin.join("ffprobe"),
                        &blocking_script(&pid_file, &child_file),
                    );
                } else {
                    write_script(
                        &bin.join("ffprobe"),
                        "#!/bin/sh\nprintf 'h264\\n'\nexit 0\n",
                    );
                    write_script(
                        &bin.join("ffmpeg"),
                        &blocking_script(&pid_file, &child_file),
                    );
                }
                let path_guard = prepend_path(&bin);
                let _refresh = EnvVarGuard::remove("COOKIE_REFRESH_URL");
                let _refresh_token = EnvVarGuard::remove("COOKIE_REFRESH_TOKEN_FILE");
                let (state, base_dir) = test_state();
                let app = router(Arc::clone(&state));

                let (id, location) = create_job(&app, "https://youtu.be/ff123", None).await;
                let pid = wait_for_value(&pid_file).await.parse::<u32>().unwrap();
                let child = wait_for_value(&child_file).await.parse::<u32>().unwrap();
                assert!(process_running(pid), "{stage} leader not running");
                assert!(process_running(child), "{stage} descendant not running");
                assert_eq!(state.queue.semaphore.available_permits(), 0);

                let deleted = delete_job(&app, &location).await;
                assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
                wait_terminated(pid).await;
                wait_terminated(child).await;
                assert_eq!(state.queue.semaphore.available_permits(), 1);
                assert!(!base_dir.join(&id).exists());
                let _ = std::fs::remove_dir_all(base_dir);
                drop(path_guard);
            }
        }

        fn fake_driver_script(
            port_file: &Path,
            pid_file: &Path,
            child_file: &Path,
            detached: bool,
        ) -> String {
            if detached {
                format!(
                    "#!/bin/sh\nport=\"${{1#--port=}}\"\nprintf '%s\\n' \"$port\" > {}\necho $$ > {}\nsetsid sh -c 'echo $$ > {}; exec sleep 60' &\nwhile true; do sleep 1; done\n",
                    shell_quote(port_file),
                    shell_quote(pid_file),
                    shell_quote(child_file)
                )
            } else {
                format!(
                    "#!/bin/sh\nport=\"${{1#--port=}}\"\nprintf '%s\\n' \"$port\" > {}\necho $$ > {}\nsleep 60 &\necho $! > {}\nwait\n",
                    shell_quote(port_file),
                    shell_quote(pid_file),
                    shell_quote(child_file)
                )
            }
        }

        struct FakeWebDriver {
            stop: StdArc<AtomicBool>,
            handle: Option<thread::JoinHandle<()>>,
        }

        impl FakeWebDriver {
            fn start(
                listener: TcpListener,
                detached_child_file: PathBuf,
                execute_count: StdArc<AtomicUsize>,
                delete_seen: StdArc<AtomicBool>,
            ) -> Self {
                listener.set_nonblocking(true).unwrap();
                let stop = StdArc::new(AtomicBool::new(false));
                let thread_stop = StdArc::clone(&stop);
                let thread_execute = StdArc::clone(&execute_count);
                let thread_delete = StdArc::clone(&delete_seen);
                let handle = thread::spawn(move || {
                    while !thread_stop.load(AtomicOrdering::SeqCst) {
                        match listener.accept() {
                            Ok((stream, _)) => handle_webdriver_request(
                                stream,
                                &detached_child_file,
                                &thread_execute,
                                &thread_delete,
                            ),
                            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                                thread::sleep(Duration::from_millis(5));
                            }
                            Err(_) => break,
                        }
                    }
                });
                Self {
                    stop,
                    handle: Some(handle),
                }
            }
        }

        impl Drop for FakeWebDriver {
            fn drop(&mut self) {
                self.stop.store(true, AtomicOrdering::SeqCst);
                if let Some(handle) = self.handle.take() {
                    let _ = handle.join();
                }
            }
        }

        fn handle_webdriver_request(
            mut stream: TcpStream,
            detached_child_file: &Path,
            execute_count: &AtomicUsize,
            delete_seen: &AtomicBool,
        ) {
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut request_line = String::new();
            if reader.read_line(&mut request_line).unwrap_or(0) == 0 {
                return;
            }
            let mut parts = request_line.split_whitespace();
            let method = parts.next().unwrap_or("");
            let path = parts.next().unwrap_or("");
            let mut content_length = 0_usize;
            loop {
                let mut header = String::new();
                if reader.read_line(&mut header).unwrap_or(0) == 0 || header == "\r\n" {
                    break;
                }
                if let Some(value) = header.to_ascii_lowercase().strip_prefix("content-length:") {
                    content_length = value.trim().parse().unwrap_or(0);
                }
            }
            if content_length > 0 {
                let mut body = vec![0_u8; content_length];
                let _ = reader.read_exact(&mut body);
            }
            let response_body = if method == "GET" && path == "/status" {
                r#"{"value":{"ready":true}}"#
            } else if method == "POST" && path == "/session" {
                r#"{"value":{"sessionId":"detached-session"}}"#
            } else if method == "POST" && path.ends_with("/execute/sync") {
                execute_count.fetch_add(1, AtomicOrdering::SeqCst);
                r#"{"value":{"urls":[],"height":1000,"text":"","pageUrl":"https://www.instagram.com/example/reels/"}}"#
            } else if method == "DELETE" && path == "/session/detached-session" {
                delete_seen.store(true, AtomicOrdering::SeqCst);
                if let Ok(contents) = std::fs::read_to_string(detached_child_file) {
                    if let Ok(pid) = contents.trim().parse::<i32>() {
                        if pid > 0 {
                            unsafe {
                                libc::kill(pid, libc::SIGKILL);
                            }
                        }
                    }
                }
                r#"{"value":null}"#
            } else {
                r#"{"value":null}"#
            };
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                response_body.len(),
                response_body
            );
            let _ = stream.write_all(response.as_bytes());
        }

        #[tokio::test]
        async fn delete_cancels_profile_job_during_driver_startup() {
            let _lock = ENV_LOCK.lock().unwrap_or_else(|error| error.into_inner());
            let dir = TempDir::new("driver-startup");
            let port_file = dir.0.join("port");
            let pid_file = dir.0.join("driver.pid");
            let child_file = dir.0.join("browser.pid");
            let driver = dir.0.join("chromedriver");
            write_script(
                &driver,
                &fake_driver_script(&port_file, &pid_file, &child_file, false),
            );
            let _driver_env = EnvVarGuard::set("CHROMEDRIVER", &driver);
            let _refresh = EnvVarGuard::remove("COOKIE_REFRESH_URL");
            let _refresh_token = EnvVarGuard::remove("COOKIE_REFRESH_TOKEN_FILE");
            let (state, base_dir) = test_state();
            let app = router(Arc::clone(&state));

            let (id, location) = create_job(
                &app,
                "https://www.instagram.com/kolka_elf",
                Some("profile_reels"),
            )
            .await;
            let _port = wait_for_value(&port_file).await;
            let pid = wait_for_value(&pid_file).await.parse::<u32>().unwrap();
            let child = wait_for_value(&child_file).await.parse::<u32>().unwrap();
            assert!(process_running(pid));
            assert!(process_running(child));

            let deleted = delete_job(&app, &location).await;
            assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
            wait_terminated(pid).await;
            wait_terminated(child).await;
            assert_eq!(state.queue.semaphore.available_permits(), 1);
            assert!(!base_dir.join(&id).exists());
            let _ = std::fs::remove_dir_all(base_dir);
        }

        #[tokio::test]
        async fn delete_cancels_active_profile_scrape_and_deletes_detached_session() {
            let _lock = ENV_LOCK.lock().unwrap_or_else(|error| error.into_inner());
            let dir = TempDir::new("driver-scrape");
            let port_file = dir.0.join("port");
            let pid_file = dir.0.join("driver.pid");
            let child_file = dir.0.join("browser.pid");
            let driver = dir.0.join("chromedriver");
            write_script(
                &driver,
                &fake_driver_script(&port_file, &pid_file, &child_file, true),
            );
            let _driver_env = EnvVarGuard::set("CHROMEDRIVER", &driver);
            let _refresh = EnvVarGuard::remove("COOKIE_REFRESH_URL");
            let _refresh_token = EnvVarGuard::remove("COOKIE_REFRESH_TOKEN_FILE");
            let (state, base_dir) = test_state();
            let app = router(Arc::clone(&state));

            let (id, location) = create_job(
                &app,
                "https://www.instagram.com/kolka_elf",
                Some("profile_reels"),
            )
            .await;
            let port: u16 = wait_for_value(&port_file).await.parse().unwrap();
            let listener = TcpListener::bind(("127.0.0.1", port)).unwrap();
            let driver_pid = wait_for_value(&pid_file).await.parse::<u32>().unwrap();
            let child = wait_for_value(&child_file).await.parse::<u32>().unwrap();
            let execute_count = StdArc::new(AtomicUsize::new(0));
            let delete_seen = StdArc::new(AtomicBool::new(false));
            let server = FakeWebDriver::start(
                listener,
                child_file.clone(),
                StdArc::clone(&execute_count),
                StdArc::clone(&delete_seen),
            );
            for _ in 0..200 {
                if execute_count.load(AtomicOrdering::SeqCst) > 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(
                execute_count.load(AtomicOrdering::SeqCst) > 0,
                "profile scraper never reached active scrolling"
            );
            assert!(process_running(driver_pid));
            assert!(process_running(child));

            let deleted = delete_job(&app, &location).await;
            assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
            wait_terminated(driver_pid).await;
            wait_terminated(child).await;
            assert!(
                delete_seen.load(AtomicOrdering::SeqCst),
                "active WebDriver session was not deleted during cleanup"
            );
            assert_eq!(state.queue.semaphore.available_permits(), 1);
            assert!(!base_dir.join(&id).exists());
            drop(server);
            let _ = std::fs::remove_dir_all(base_dir);
        }
    }
}
