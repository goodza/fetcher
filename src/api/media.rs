use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::Deserialize;
use uuid::Uuid;

use super::{mark_job_downloading, mark_job_failed, mark_job_ready, ApiState, FileEntry};

const INSTAGRAM_AUTH_ALERT: &str = "ERROR Fetcher media API: Instagram authentication failed. Check the Firefox login and refresh Instagram cookies.";

const AUTH_ALERT_COOLDOWN: Duration = Duration::from_secs(15 * 60);

// Reserve before delivery so concurrent requests and webhook failures cannot
// cause a burst. Never hold the lock over network I/O.
fn reserve_auth_alert(last: &Mutex<Option<Instant>>, now: Instant) -> bool {
    let mut last = last.lock().unwrap_or_else(|e| e.into_inner());
    if last.is_some_and(|time| now.saturating_duration_since(time) < AUTH_ALERT_COOLDOWN) {
        return false;
    }
    *last = Some(now);
    true
}

async fn alert_instagram_auth() {
    static LAST_ALERT: Mutex<Option<Instant>> = Mutex::new(None);
    let Ok(url) = std::env::var("ALERT_URL") else {
        return;
    };
    if url.trim().is_empty()
        || crate::cancel::is_cancelled()
        || !reserve_auth_alert(&LAST_ALERT, Instant::now())
    {
        return;
    }
    if let (log::Level::Warn, summary) = crate::deliver_alert(&url, INSTAGRAM_AUTH_ALERT).await {
        log::warn!("{summary}");
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum MediaKind {
    Video,
    Audio,
    Subtitles,
    Post,
    Photos,
    ProfileReels,
    ProfilePhotos,
    ProfileBoth,
}

impl MediaKind {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Video => "video",
            Self::Audio => "audio",
            Self::Subtitles => "subtitles",
            Self::Post => "post",
            Self::Photos => "photos",
            Self::ProfileReels => "profile_reels",
            Self::ProfilePhotos => "profile_photos",
            Self::ProfileBoth => "profile_both",
        }
    }
}

pub(super) struct ValidatedRequest {
    pub(super) url: String,
    pub(super) kind: MediaKind,
    pub(super) language: Option<String>,
}

#[derive(Debug)]
pub(super) enum ValidationError {
    UnsupportedUrl,
    UnsupportedKind,
    KindRequired,
    LanguageRequired,
    InvalidLanguage,
}

impl ValidationError {
    pub(super) fn code(&self) -> &'static str {
        match self {
            Self::UnsupportedUrl => "unsupported_url",
            Self::UnsupportedKind => "unsupported_kind",
            Self::KindRequired => "kind_required",
            Self::LanguageRequired => "language_required",
            Self::InvalidLanguage => "invalid_language",
        }
    }
}

// Keep only the video ID, independent of the order of share and playlist parameters.
fn canonical_watch_url(input: &str) -> Result<String, ValidationError> {
    let mut url = reqwest::Url::parse(input).map_err(|_| ValidationError::UnsupportedUrl)?;
    let mut ids = url.query_pairs().filter(|(key, _)| key == "v");
    let (_, id) = ids.next().ok_or(ValidationError::UnsupportedUrl)?;
    if ids.next().is_some()
        || id.is_empty()
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
    {
        return Err(ValidationError::UnsupportedUrl);
    }
    let query = format!("v={id}");
    url.set_query(Some(&query));
    url.set_fragment(None);
    Ok(url.into())
}

pub(super) fn validate_request(
    url: &str,
    requested_kind: Option<MediaKind>,
    language: Option<&str>,
) -> Result<ValidatedRequest, ValidationError> {
    let trimmed = url.trim();
    let link = crate::find_download_link(trimmed).ok_or(ValidationError::UnsupportedUrl)?;
    let remainder = trimmed
        .strip_prefix(link.url)
        .ok_or(ValidationError::UnsupportedUrl)?;
    if trimmed.chars().any(char::is_whitespace) {
        return Err(ValidationError::UnsupportedUrl);
    }
    let url = if matches!(link.kind, crate::DownloadKind::YouTubeVideo)
        && link
            .url
            .split_once('?')
            .is_some_and(|(base, _)| base.ends_with("/watch"))
    {
        canonical_watch_url(trimmed)?
    } else if remainder.is_empty() || remainder.starts_with(['?', '#']) {
        link.url.to_owned()
    } else {
        return Err(ValidationError::UnsupportedUrl);
    };

    use crate::DownloadKind;
    let kind = match (link.kind, requested_kind) {
        (
            DownloadKind::InstagramReel
            | DownloadKind::XVideo
            | DownloadKind::YouTubeShort
            | DownloadKind::YouTubeVideo,
            None,
        ) => MediaKind::Video,
        (DownloadKind::InstagramPost, None | Some(MediaKind::Post)) => MediaKind::Post,
        (DownloadKind::InstagramPost, Some(MediaKind::Video)) => MediaKind::Video,
        (DownloadKind::InstagramProfile, None) => return Err(ValidationError::KindRequired),
        (
            DownloadKind::InstagramReel
            | DownloadKind::XVideo
            | DownloadKind::YouTubeShort
            | DownloadKind::YouTubeVideo,
            Some(MediaKind::Video),
        ) => MediaKind::Video,
        (DownloadKind::YouTubeShort | DownloadKind::YouTubeVideo, Some(MediaKind::Audio)) => {
            MediaKind::Audio
        }
        (DownloadKind::YouTubeShort | DownloadKind::YouTubeVideo, Some(MediaKind::Subtitles)) => {
            MediaKind::Subtitles
        }
        (DownloadKind::InstagramPost, Some(MediaKind::Photos)) => MediaKind::Photos,
        (DownloadKind::InstagramProfile, Some(MediaKind::ProfileReels)) => MediaKind::ProfileReels,
        (DownloadKind::InstagramProfile, Some(MediaKind::ProfilePhotos)) => {
            MediaKind::ProfilePhotos
        }
        (DownloadKind::InstagramProfile, Some(MediaKind::ProfileBoth)) => MediaKind::ProfileBoth,
        _ => return Err(ValidationError::UnsupportedKind),
    };

    let language = match kind {
        MediaKind::Subtitles => {
            let Some(language) = language.map(str::trim).filter(|value| !value.is_empty()) else {
                return Err(ValidationError::LanguageRequired);
            };
            if !crate::youtube_subtitles::valid_language(language) {
                return Err(ValidationError::InvalidLanguage);
            }
            Some(language.to_string())
        }
        _ => {
            if language.is_some() {
                return Err(ValidationError::InvalidLanguage);
            }
            None
        }
    };

    Ok(ValidatedRequest {
        url,
        kind,
        language,
    })
}

struct ProducedFile {
    path: PathBuf,
    name: String,
    content_type: &'static str,
}

pub(super) async fn run_job(state: Arc<ApiState>, id: Uuid, request: ValidatedRequest) {
    let work_dir = state.base_dir.join(id.to_string());
    match run_job_inner(&state, id, &request, &work_dir).await {
        Ok(_files) if crate::cancel::is_cancelled() => {
            let _ = tokio::fs::remove_dir_all(&work_dir).await;
            log::info!("Media API job {id} cancelled");
        }
        Ok(files) => {
            let mut entries = Vec::with_capacity(files.len());
            for file in files {
                let size = match tokio::fs::metadata(&file.path).await {
                    Ok(metadata) => metadata.len(),
                    Err(error) => {
                        fail_job(
                            &state,
                            id,
                            &work_dir,
                            format!("Produced media file is unavailable: {error}"),
                        )
                        .await;
                        return;
                    }
                };
                entries.push(FileEntry {
                    name: file.name,
                    path: file.path,
                    size,
                    content_type: file.content_type,
                });
            }
            if crate::cancel::is_cancelled() {
                let _ = tokio::fs::remove_dir_all(&work_dir).await;
                log::info!("Media API job {id} cancelled");
                return;
            }
            if mark_job_ready(&state, id, entries) {
                log::info!("Media API job {id} ready ({})", request.kind.as_str());
            }
        }
        Err(_error) if crate::cancel::is_cancelled() => {
            let _ = tokio::fs::remove_dir_all(&work_dir).await;
            let _ = mark_job_failed(&state, id, "Download cancelled".into());
            log::info!("Media API job {id} cancelled");
        }
        Err(error) => {
            let safe_error = sanitize_error(&error);
            log::warn!("Media API job {id} failed: {safe_error}");
            fail_job(&state, id, &work_dir, safe_error).await;
        }
    }
}

async fn run_job_inner(
    state: &ApiState,
    id: Uuid,
    request: &ValidatedRequest,
    work_dir: &Path,
) -> Result<Vec<ProducedFile>, String> {
    if crate::cancel::is_cancelled() {
        return Err("Download cancelled".into());
    }
    let permit = tokio::select! {
        biased;
        _ = crate::cancel::cancelled() => return Err("Download cancelled".into()),
        permit = state.queue.semaphore.clone().acquire_owned() => {
            permit.map_err(|_| "Download queue is unavailable".to_string())?
        }
    };
    if crate::cancel::is_cancelled() {
        return Err("Download cancelled".into());
    }
    if !mark_job_downloading(state, id) {
        return Ok(Vec::new());
    }
    crate::append_download_log(request.kind.as_str(), "api", &request.url).await;
    let files = execute_kind(state, request, work_dir).await;
    drop(permit);
    files
}

async fn fail_job(state: &ApiState, id: Uuid, work_dir: &Path, error: String) {
    let _ = tokio::fs::remove_dir_all(work_dir).await;
    let _ = mark_job_failed(state, id, error);
}

async fn execute_kind(
    state: &ApiState,
    request: &ValidatedRequest,
    work_dir: &Path,
) -> Result<Vec<ProducedFile>, String> {
    match request.kind {
        MediaKind::Post | MediaKind::Photos => {
            instagram_post_files(&state.http, request, work_dir).await
        }
        MediaKind::Video if crate::instagram_post_shortcode(&request.url).is_some() => {
            instagram_post_files(&state.http, request, work_dir).await
        }
        MediaKind::Video => video_file(request, work_dir).await,
        MediaKind::Audio => audio_file(request, work_dir).await,
        MediaKind::Subtitles => subtitle_file(request, work_dir).await,
        MediaKind::ProfileReels | MediaKind::ProfilePhotos | MediaKind::ProfileBoth => {
            instagram_profile_files(state, request, work_dir).await
        }
    }
}

async fn video_file(
    request: &ValidatedRequest,
    work_dir: &Path,
) -> Result<Vec<ProducedFile>, String> {
    let link_kind = crate::find_download_link(&request.url)
        .ok_or_else(|| "Unsupported media URL".to_string())?
        .kind;
    let source = work_dir.join(format!("source.{}", link_kind.output_extension()));
    download_file(
        &request.url,
        &source,
        link_kind.format_args(),
        link_kind.metadata_args(),
    )
    .await?;
    let prepared = crate::prepare_video_for_telegram(&source, link_kind).await?;
    let final_path = work_dir.join("video.mp4");
    tokio::fs::rename(&prepared, &final_path)
        .await
        .map_err(|error| format!("Cannot finalize video file: {error}"))?;
    let _ = tokio::fs::remove_file(&source).await;
    Ok(vec![ProducedFile {
        path: final_path,
        name: "video.mp4".into(),
        content_type: "video/mp4",
    }])
}

async fn audio_file(
    request: &ValidatedRequest,
    work_dir: &Path,
) -> Result<Vec<ProducedFile>, String> {
    let output = work_dir.join("audio.mp3");
    let kind = crate::DownloadKind::YouTubeAudio;
    download_file(
        &request.url,
        &output,
        kind.format_args(),
        kind.metadata_args(),
    )
    .await?;
    Ok(vec![ProducedFile {
        path: output,
        name: "audio.mp3".into(),
        content_type: "audio/mpeg",
    }])
}

async fn subtitle_file(
    request: &ValidatedRequest,
    work_dir: &Path,
) -> Result<Vec<ProducedFile>, String> {
    let language = request
        .language
        .as_deref()
        .ok_or_else(|| "Subtitle language is required".to_string())?;
    let tracks = crate::youtube_subtitles::available_tracks(&request.url).await?;
    let track = select_subtitle_track(&tracks, language)
        .ok_or_else(|| "Requested subtitle language is not available".to_string())?;
    let downloaded = crate::youtube_subtitles::download(&request.url, &track, work_dir).await?;
    let nested_dir = downloaded.parent().map(Path::to_path_buf);
    let filename = crate::subtitle_ui::subtitle_filename(&track);
    let final_path = work_dir.join(&filename);
    tokio::fs::rename(&downloaded, &final_path)
        .await
        .map_err(|error| format!("Cannot finalize subtitle file: {error}"))?;
    if let Some(nested_dir) = nested_dir {
        if nested_dir != work_dir {
            let _ = tokio::fs::remove_dir_all(nested_dir).await;
        }
    }
    Ok(vec![ProducedFile {
        path: final_path,
        name: filename,
        content_type: "application/x-subrip",
    }])
}

fn select_subtitle_track(
    tracks: &[crate::youtube_subtitles::SubtitleTrack],
    language: &str,
) -> Option<crate::youtube_subtitles::SubtitleTrack> {
    tracks
        .iter()
        .find(|track| track.language.eq_ignore_ascii_case(language))
        .or_else(|| {
            tracks.iter().find(|track| {
                track
                    .language
                    .strip_suffix("-orig")
                    .is_some_and(|base| base.eq_ignore_ascii_case(language))
            })
        })
        .cloned()
}

async fn instagram_post_files(
    client: &reqwest::Client,
    request: &ValidatedRequest,
    work_dir: &Path,
) -> Result<Vec<ProducedFile>, String> {
    let items = crate::instagram_post::fetch(client, &request.url, alert_instagram_auth()).await?;
    let mut files = Vec::new();
    for item in items {
        if (request.kind == MediaKind::Photos && item.video)
            || (request.kind == MediaKind::Video && !item.video)
        {
            continue;
        }
        let name = item.filename(files.len() + 1);
        let path = work_dir.join(&name);
        item.download(client, &path, None).await?;
        files.push(ProducedFile {
            path,
            name,
            content_type: if item.video {
                "video/mp4"
            } else {
                "image/jpeg"
            },
        });
    }
    if files.is_empty() {
        return Err(if request.kind == MediaKind::Video {
            "No videos were found in this Instagram post"
        } else {
            crate::NO_INSTAGRAM_POST_PHOTOS
        }
        .into());
    }
    Ok(files)
}

async fn instagram_profile_files(
    state: &ApiState,
    request: &ValidatedRequest,
    work_dir: &Path,
) -> Result<Vec<ProducedFile>, String> {
    let username = crate::instagram_profile_username(&request.url)
        .ok_or_else(|| "Cannot determine the Instagram username".to_string())?;
    let include_reels = matches!(
        request.kind,
        MediaKind::ProfileReels | MediaKind::ProfileBoth
    );
    let include_photos = matches!(
        request.kind,
        MediaKind::ProfilePhotos | MediaKind::ProfileBoth
    );
    let downloading_both = matches!(request.kind, MediaKind::ProfileBoth);
    let media =
        crate::gather_instagram_profile_media_urls(username, include_reels, include_photos).await;
    if media
        .as_ref()
        .is_err_and(|error| error == crate::INSTAGRAM_LOGIN_REDIRECT)
    {
        alert_instagram_auth().await;
    }
    let media = media?;
    let mut files = Vec::new();

    if include_reels {
        if media.reels.is_empty() && !downloading_both {
            return Err("No Reels were found on this Instagram profile".into());
        }
        if !media.reels.is_empty() {
            let mut videos = Vec::with_capacity(media.reels.len());
            for (index, reel_url) in media.reels.iter().enumerate() {
                let path = work_dir.join(format!("reel-{index:05}.mp4"));
                let kind = crate::DownloadKind::InstagramReel;
                download_file(reel_url, &path, kind.format_args(), kind.metadata_args()).await?;
                videos.push(path);
            }
            let combined = work_dir.join("combined-reels.mp4");
            crate::concatenate_videos(&videos, &combined).await?;
            let prepared =
                crate::prepare_video_for_telegram(&combined, crate::DownloadKind::InstagramReel)
                    .await?;
            let final_path = work_dir.join("reels.mp4");
            tokio::fs::rename(&prepared, &final_path)
                .await
                .map_err(|error| format!("Cannot finalize profile Reels video: {error}"))?;
            for video in &videos {
                let _ = tokio::fs::remove_file(video).await;
            }
            let _ = tokio::fs::remove_file(&combined).await;
            files.push(ProducedFile {
                path: final_path,
                name: "reels.mp4".into(),
                content_type: "video/mp4",
            });
        }
    }

    if include_photos {
        if media.posts.is_empty() && !downloading_both {
            return Err(crate::NO_INSTAGRAM_PROFILE_PHOTO_POSTS.into());
        }
        if !media.posts.is_empty() {
            let mut photo_count = 0_usize;
            let mut last_error = None;
            let mut failed_posts = 0_usize;
            for post_url in &media.posts {
                match crate::fetch_instagram_post_photo_urls(&state.http, post_url).await {
                    Ok((_shortcode, photo_urls)) => {
                        for photo_url in &photo_urls {
                            let name = format!("photo-{:03}.jpg", photo_count + 1);
                            let path = work_dir.join(&name);
                            crate::instagram_post::Item {
                                url: photo_url.clone(),
                                video: false,
                            }
                            .download(&state.http, &path, None)
                            .await?;
                            files.push(ProducedFile {
                                path,
                                name,
                                content_type: "image/jpeg",
                            });
                            photo_count += 1;
                        }
                    }
                    Err(error) if error == crate::NO_INSTAGRAM_POST_PHOTOS => {
                        log::info!("Media API skipped an Instagram profile post with no photos");
                    }
                    Err(error) => {
                        log::warn!(
                            "Media API skipped an Instagram profile post: {}",
                            sanitize_error(&error)
                        );
                        last_error = Some(error);
                        failed_posts += 1;
                    }
                }
            }
            if photo_count == 0 {
                if let Some(error) = last_error {
                    return Err(error);
                }
                if downloading_both {
                    if media.reels.is_empty() {
                        return Err(crate::EMPTY_INSTAGRAM_PROFILE.into());
                    }
                } else {
                    return Err(crate::NO_INSTAGRAM_PROFILE_PHOTO_POSTS.into());
                }
            }
            if failed_posts > 0 {
                return Err(format!(
                    "Profile photo download was incomplete: downloaded {photo_count} photos, but {failed_posts} posts could not be processed ({})",
                    last_error.unwrap_or_else(|| "unknown error".into())
                ));
            }
        }
    }

    if downloading_both && files.is_empty() {
        return Err(crate::EMPTY_INSTAGRAM_PROFILE.into());
    }
    Ok(files)
}

fn instagram_login_error(stderr: &[u8]) -> bool {
    let text = String::from_utf8_lossy(stderr).to_ascii_lowercase();
    const MARKERS: &[&str] = &[
        "login_required",
        "login required",
        "login is required",
        "redirected to the login page",
        "log in to",
        "challenge_required",
        "checkpoint_required",
        "cookies are no longer valid",
    ];
    text.lines().any(|line| {
        line.trim_start()
            .strip_prefix("error: [instagram]")
            .is_some_and(|message| MARKERS.iter().any(|marker| message.contains(marker)))
    })
}

async fn download_file(
    url: &str,
    output: &Path,
    format_args: &[&str],
    metadata_args: &[&str],
) -> Result<(), String> {
    if crate::cancel::is_cancelled() {
        return Err("Download cancelled".into());
    }
    let use_cookies = crate::should_use_cookies(url);
    if use_cookies {
        crate::cookie_refresh::refresh_if_configured().await;
    }
    if crate::cancel::is_cancelled() {
        return Err("Download cancelled".into());
    }
    let instagram = crate::instagram_reel_shortcode(url).is_some();
    let (status, login_error) = crate::cookie_refresh::run_with_retry(use_cookies, || async {
        let mut command = download_command(url, output, format_args, metadata_args, use_cookies);
        if instagram {
            let result = crate::process::run_output(&mut command, None)
                .await
                .map_err(|error| format!("Failed to run yt-dlp: {error}"))?;
            return Ok((
                result.status,
                (result.status, instagram_login_error(&result.stderr)),
            ));
        }
        let status = crate::process::run_status(&mut command)
            .await
            .map_err(|error| format!("Failed to run yt-dlp: {error}"))?;
        Ok::<_, String>((status, (status, false)))
    })
    .await?;
    if !status.success() {
        if login_error {
            alert_instagram_auth().await;
        }
        return Err("yt-dlp exited with an error".into());
    }
    Ok(())
}

fn download_command(
    url: &str,
    output: &Path,
    format_args: &[&str],
    metadata_args: &[&str],
    use_cookies: bool,
) -> tokio::process::Command {
    let mut command = tokio::process::Command::new("yt-dlp");
    command
        .args(format_args)
        .args(metadata_args)
        .args([
            "--no-progress",
            "--js-runtimes",
            "node",
            "--remote-components",
            "ejs:github",
            "-o",
        ])
        .arg(output.as_os_str());
    if use_cookies {
        crate::add_cookie_args(&mut command);
    }
    command
        .arg("--")
        .arg(url)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    command
}

fn sanitize_error(error: &str) -> String {
    let mut sanitized = String::new();
    for word in error.split_whitespace() {
        if !sanitized.is_empty() {
            sanitized.push(' ');
        }
        if word.contains("http://") || word.contains("https://") {
            sanitized.push_str("[url]");
        } else {
            sanitized.extend(word.chars().filter(|character| !character.is_control()));
        }
        if sanitized.len() >= 300 {
            break;
        }
    }
    sanitized.chars().take(300).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_alert_reservation_is_atomic_and_expires() {
        let last = Mutex::new(None);
        let now = Instant::now();
        std::thread::scope(|scope| {
            let callers: Vec<_> = (0..16)
                .map(|_| scope.spawn(|| reserve_auth_alert(&last, now)))
                .collect();
            assert_eq!(
                callers
                    .into_iter()
                    .map(|t| t.join().unwrap())
                    .filter(|won| *won)
                    .count(),
                1
            );
        });
        assert!(!reserve_auth_alert(
            &last,
            now + AUTH_ALERT_COOLDOWN - Duration::from_millis(1)
        ));
        assert!(reserve_auth_alert(&last, now + AUTH_ALERT_COOLDOWN));
    }

    #[tokio::test]
    async fn instagram_auth_webhook_contains_only_fixed_guidance() {
        let (url, server) = crate::media_status_tests::mock_api(1);
        let (level, _) = crate::deliver_alert(url.as_str(), INSTAGRAM_AUTH_ALERT).await;
        assert_eq!(level, log::Level::Info);
        let requests = server.join().unwrap();
        let body: serde_json::Value = serde_json::from_slice(&requests[0].1).unwrap();
        assert_eq!(
            body,
            serde_json::json!({"msg": INSTAGRAM_AUTH_ALERT, "url": ""})
        );
    }

    #[test]
    fn reel_alerts_require_login_evidence() {
        assert!(instagram_login_error(b"ERROR: [Instagram] Login required"));
        assert!(instagram_login_error(
            b"ERROR: [instagram] id: checkpoint_required"
        ));
        assert!(!instagram_login_error(b"ERROR: checkpoint_required"));
        assert!(!instagram_login_error(
            b"WARNING: [Instagram] login required\nERROR: [Instagram] unavailable"
        ));
        assert!(!instagram_login_error(
            b"ERROR: [youtube] Log in to continue"
        ));
        assert!(!instagram_login_error(
            b"ERROR: HTTP Error 429: Too Many Requests"
        ));
        assert!(!instagram_login_error(b"ERROR: Video unavailable"));
    }

    #[tokio::test]
    #[ignore = "requires live Instagram cookies and the six-video post"]
    async fn live_instagram_video_carousel() {
        let request = validate_request(
            "https://www.instagram.com/p/DhkyF5aiPpP/?img_index=2",
            None,
            None,
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let files = instagram_post_files(&reqwest::Client::new(), &request, dir.path())
            .await
            .unwrap();
        assert_eq!(files.len(), 6);
        for (index, file) in files.iter().enumerate() {
            assert_eq!(file.name, format!("video-{:02}.mp4", index + 1));
            assert_eq!(file.content_type, "video/mp4");
            let bytes = std::fs::read(&file.path).unwrap();
            assert_eq!(&bytes[4..8], b"ftyp");
            println!("{} {} bytes", file.name, bytes.len());
        }
    }

    #[test]
    fn download_command_places_cookie_args_before_url_separator() {
        let output = Path::new("/tmp/fetcher-download-output.mp4");
        for (use_cookies, expect_cookie_flag) in [(true, true), (false, false)] {
            let command = download_command(
                "https://www.youtube.com/shorts/example",
                output,
                &["-f", "best"],
                &["--embed-metadata", "--parse-metadata", "channel:artist"],
                use_cookies,
            );
            let args: Vec<String> = command
                .as_std()
                .get_args()
                .map(|arg| arg.to_string_lossy().into_owned())
                .collect();
            let separator = args
                .iter()
                .position(|arg| arg == "--")
                .expect("yt-dlp command must contain -- URL separator");
            assert_eq!(separator + 2, args.len(), "only URL follows --: {args:?}");
            assert_eq!(
                args.last().unwrap(),
                "https://www.youtube.com/shorts/example"
            );
            assert!(
                args[..separator]
                    .windows(2)
                    .any(|pair| pair == ["-o", "/tmp/fetcher-download-output.mp4"]),
                "output flag missing before --: {args:?}"
            );
            for expected in ["-f", "best", "--embed-metadata", "--parse-metadata"] {
                assert!(
                    args[..separator].iter().any(|arg| arg == expected),
                    "missing {expected} before --: {args:?}"
                );
            }
            let cookie_positions: Vec<usize> = args[..separator]
                .iter()
                .enumerate()
                .filter_map(|(index, arg)| {
                    (arg == "--cookies" || arg == "--cookies-from-browser").then_some(index)
                })
                .collect();
            if expect_cookie_flag {
                assert_eq!(cookie_positions.len(), 1, "cookie flag missing: {args:?}");
            } else {
                assert!(
                    cookie_positions.is_empty(),
                    "unexpected cookie flag: {args:?}"
                );
            }
            assert!(!args[..separator]
                .iter()
                .any(|arg| arg.contains("www.youtube.com/shorts/example")));
        }
    }

    #[test]
    fn error_sanitizer_redacts_embedded_urls_and_truncates() {
        let error = format!(
            "request failed for url (https://cdn.example/video.mp4?token=secret) {}",
            "x".repeat(400)
        );
        let sanitized = sanitize_error(&error);
        assert!(sanitized.contains("[url]"));
        assert!(!sanitized.contains("cdn.example"));
        assert!(!sanitized.contains("secret"));
        assert!(sanitized.chars().count() <= 300);
    }

    #[test]
    fn subtitle_selection_prefers_exact_then_original_alias() {
        use crate::youtube_subtitles::SubtitleTrack;
        let tracks = vec![
            SubtitleTrack {
                language: "en-orig".into(),
                name: "English".into(),
                automatic: true,
            },
            SubtitleTrack {
                language: "fr".into(),
                name: "French".into(),
                automatic: false,
            },
        ];
        assert_eq!(select_subtitle_track(&tracks, "fr").unwrap().language, "fr");
        assert_eq!(
            select_subtitle_track(&tracks, "en").unwrap().language,
            "en-orig"
        );
        assert!(select_subtitle_track(&tracks, "de").is_none());
    }
}
