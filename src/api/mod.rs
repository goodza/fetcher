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
    cancel: watch::Sender<bool>,
}

struct ApiState {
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
    let state = Arc::new(ApiState {
        token: config.token,
        jobs: Mutex::new(HashMap::new()),
        queue,
        base_dir: config.base_dir,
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
    let (cancel, cancel_rx) = watch::channel(false);
    let job = Job {
        status: JobStatus::Queued,
        error: None,
        expires_at: None,
        work_dir: work_dir.clone(),
        files: Vec::new(),
        cancel,
    };
    if !insert_job(&state, id, job) {
        let _ = tokio::fs::remove_dir_all(&work_dir).await;
        return error_response(StatusCode::SERVICE_UNAVAILABLE, "too_many_jobs");
    }

    let task_state = Arc::clone(&state);
    tokio::spawn(async move {
        tokio::select! {
            _ = media::run_job(task_state, id, validated) => {}
            _ = wait_for_cancel(cancel_rx) => {
                log::info!("Media API job {id} cancelled");
                let _ = tokio::fs::remove_dir_all(&work_dir).await;
            }
        }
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

async fn wait_for_cancel(mut receiver: watch::Receiver<bool>) {
    if *receiver.borrow() {
        return;
    }
    while receiver.changed().await.is_ok() {
        if *receiver.borrow() {
            return;
        }
    }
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
    let _ = job.cancel.send(true);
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
        let (cancel, _receiver) = watch::channel(false);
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
                cancel,
            },
        );
        id
    }

    fn dummy_job(base_dir: &Path, id: Uuid) -> Job {
        let (cancel, _receiver) = watch::channel(false);
        Job {
            status: JobStatus::Queued,
            error: None,
            expires_at: None,
            work_dir: base_dir.join(id.to_string()),
            files: Vec::new(),
            cancel,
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
        assert_eq!(photo.kind, MediaKind::Photos);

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
        let (cancel, _receiver) = watch::channel(false);
        state.jobs.lock().unwrap().insert(
            id,
            Job {
                status: JobStatus::Failed,
                error: Some("failed".into()),
                expires_at: Some(now_secs().saturating_sub(1)),
                work_dir: work_dir.clone(),
                files: Vec::new(),
                cancel,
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
}
