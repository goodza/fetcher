use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, LazyLock, Mutex,
};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use regex::Regex;
use teloxide::prelude::*;
use teloxide::types::{
    InlineKeyboardButton, InlineKeyboardMarkup, InlineQueryResult, InlineQueryResultArticle,
    InputFile, InputMedia, InputMediaPhoto, InputMediaVideo, InputMessageContent,
    InputMessageContentText, MessageId,
};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};
use tokio::time::Instant;
use uuid::Uuid;

mod api;
mod cancel;
mod cookie_refresh;
mod instagram_post;
mod process;
mod subtitle_ui;
mod youtube_subtitles;

const DOWNLOAD_MENU_TTL: Duration = Duration::from_secs(30 * 60);
const MAX_DOWNLOAD_MENUS: usize = 1_024;
const REEL_TRANSITION_SECONDS: f64 = 0.5;
pub(crate) const NO_INSTAGRAM_PROFILE_PHOTO_POSTS: &str =
    "No photo posts were found on this Instagram profile";
const INSTAGRAM_LOGIN_REDIRECT: &str =
    "Instagram opened the login page; refresh the Instagram cookies.txt session";
pub(crate) const NO_INSTAGRAM_POST_PHOTOS: &str = "No photos were found in this Instagram post; it may be unavailable, private, video-only, or require fresh cookies";
pub(crate) const EMPTY_INSTAGRAM_PROFILE: &str =
    "This Instagram profile has no downloadable Reels or photos";

pub(crate) struct DownloadQueueState {
    pub(crate) semaphore: Arc<Semaphore>,
    waiting: AtomicUsize,
}

pub(crate) type DownloadQueue = Arc<DownloadQueueState>;

fn new_download_queue(max_concurrent: usize) -> DownloadQueue {
    Arc::new(DownloadQueueState {
        semaphore: Arc::new(Semaphore::new(max_concurrent)),
        waiting: AtomicUsize::new(0),
    })
}

fn parse_max_concurrent_downloads(value: &str) -> Result<usize, String> {
    match value.parse::<usize>() {
        Ok(0) => Err("must be greater than zero".into()),
        Ok(value) => Ok(value),
        Err(error) => Err(format!("must be a positive integer: {error}")),
    }
}

struct WaitingDownload {
    queue: DownloadQueue,
}

impl Drop for WaitingDownload {
    fn drop(&mut self) {
        self.queue.waiting.fetch_sub(1, Ordering::SeqCst);
    }
}

#[derive(Clone)]
struct DownloadMenu {
    url: String,
    created_at: Instant,
    chat_id: Option<ChatId>,
    subtitles: Vec<youtube_subtitles::SubtitleTrack>,
}

type DownloadStore = Arc<Mutex<HashMap<String, DownloadMenu>>>;

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();
    if std::env::var("RUST_LOG").is_err() {
        std::env::set_var("RUST_LOG", "info");
    }
    pretty_env_logger::init_timed();
    log::info!("Starting fetcher bot v{}...", env!("CARGO_PKG_VERSION"));
    cookie_refresh::refresh_if_configured().await;
    check_cookies().await;

    let token = std::env::var("TG_TOKEN").expect("TG_TOKEN must be set");
    let max_concurrent_downloads =
        std::env::var("MAX_CONCURRENT_DOWNLOADS").expect("MAX_CONCURRENT_DOWNLOADS must be set");
    let max_concurrent_downloads = parse_max_concurrent_downloads(&max_concurrent_downloads)
        .expect("MAX_CONCURRENT_DOWNLOADS must be a positive integer");
    let api_url = std::env::var("TELOXIDE_API_URL")
        .unwrap_or_else(|_| "https://api.telegram.org".to_string());
    let api_url = reqwest::Url::parse(&api_url).expect("TELOXIDE_API_URL must be a valid URL");
    let request_timeout = if is_local_bot_api_url(&api_url) {
        Duration::from_secs(30 * 60)
    } else {
        Duration::from_secs(120)
    };
    let client = reqwest::Client::builder()
        .timeout(request_timeout)
        .connect_timeout(Duration::from_secs(10))
        .build()
        .expect("Failed to build HTTP client");
    log::info!("Using Telegram Bot API at {api_url}");
    let bot = Bot::with_client(token, client).set_api_url(api_url);
    let queue = new_download_queue(max_concurrent_downloads);
    api::start(Arc::clone(&queue))
        .await
        .expect("Failed to start media API");
    let downloads: DownloadStore = Arc::new(Mutex::new(HashMap::new()));
    let handler = dptree::entry()
        .branch(Update::filter_message().endpoint(handle_message))
        .branch(Update::filter_inline_query().endpoint(handle_inline_query))
        .branch(Update::filter_callback_query().endpoint(handle_callback_query));

    Dispatcher::builder(bot, handler)
        .dependencies(dptree::deps![queue, downloads])
        .enable_ctrlc_handler()
        .build()
        .dispatch()
        .await;
}

#[derive(Clone, Copy)]
pub(crate) enum DownloadKind {
    InstagramReel,
    InstagramPost,
    InstagramProfile,
    InstagramProfileReels,
    InstagramProfilePhotos,
    InstagramProfileBoth,
    XVideo,
    YouTubeShort,
    YouTubeVideo,
    YouTubeAudio,
}

impl DownloadKind {
    fn is_inline_video(self) -> bool {
        matches!(
            self,
            Self::InstagramReel | Self::XVideo | Self::YouTubeShort | Self::YouTubeVideo
        )
    }

    fn preserves_vp9(self) -> bool {
        matches!(self, Self::InstagramReel | Self::YouTubeShort)
    }

    fn for_menu_url(self, url: &str) -> Self {
        // The shared YouTube video button only stores the menu ID.
        if matches!(self, Self::YouTubeVideo) && YT_SHORTS_RE.is_match(url) {
            Self::YouTubeShort
        } else {
            self
        }
    }

    fn is_youtube(self) -> bool {
        matches!(
            self,
            Self::YouTubeShort | Self::YouTubeVideo | Self::YouTubeAudio
        )
    }

    fn is_instagram_profile_download(self) -> bool {
        matches!(
            self,
            Self::InstagramProfileReels | Self::InstagramProfilePhotos | Self::InstagramProfileBoth
        )
    }

    pub(crate) fn log_kind(self) -> &'static str {
        match self {
            Self::InstagramReel => "instagram",
            Self::InstagramPost => "instagram_post",
            Self::InstagramProfile => "instagram_profile",
            Self::InstagramProfileReels => "instagram_profile_reels",
            Self::InstagramProfilePhotos => "instagram_profile_photos",
            Self::InstagramProfileBoth => "instagram_profile_both",
            Self::XVideo => "x",
            Self::YouTubeShort => "youtube_shorts",
            Self::YouTubeVideo => "youtube_video",
            Self::YouTubeAudio => "youtube",
        }
    }

    fn downloading_message(self) -> &'static str {
        match self {
            Self::InstagramReel => "Downloading reel...",
            Self::InstagramPost => "Downloading Instagram post...",
            Self::InstagramProfile => "Scrolling profile Reels...",
            Self::InstagramProfileReels => "Scrolling profile Reels...",
            Self::InstagramProfilePhotos => "Scrolling profile photos...",
            Self::InstagramProfileBoth => "Scrolling profile media...",
            Self::XVideo => "Downloading X video...",
            Self::YouTubeShort | Self::YouTubeVideo => "Downloading video...",
            Self::YouTubeAudio => "Downloading audio...",
        }
    }

    fn title_fallback(self) -> &'static str {
        match self {
            Self::YouTubeAudio => "audio",
            Self::InstagramPost | Self::InstagramProfilePhotos => "photo",
            _ => "video",
        }
    }

    pub(crate) fn output_extension(self) -> &'static str {
        match self {
            Self::YouTubeAudio => "mp3",
            Self::InstagramPost | Self::InstagramProfilePhotos => "jpg",
            _ => "mp4",
        }
    }

    fn caption_field(self) -> Option<&'static str> {
        match self {
            Self::YouTubeAudio => Some("channel"),
            _ => None,
        }
    }

    pub(crate) fn format_args(self) -> &'static [&'static str] {
        match self {
            Self::XVideo => &[
                "-f",
                "best[ext=mp4][height<=720]/best[height<=720]/mp4",
                "--concat-playlist",
                "always",
            ],
            // Prefer actual H.264/AAC codecs, not just MP4 (which may contain AV1).
            // Keep other codecs as fallbacks when compatible streams are absent.
            Self::YouTubeVideo => &[
                "-f",
                "bestvideo[vcodec^=avc1]+bestaudio[acodec^=mp4a]/best[vcodec^=avc1][acodec^=mp4a]/bestvideo[vcodec^=avc1]+bestaudio/bestvideo+bestaudio/best",
                "--merge-output-format",
                "mp4",
            ],
            Self::YouTubeShort => &[
                "-f",
                concat!(
                    "bv[vcodec~='^vp0?9']+ba[acodec^=mp4a]/",
                    "bv[vcodec~='^vp0?9']+ba/b[vcodec~='^vp0?9']/",
                    "bv[vcodec^=avc1]+ba[acodec^=mp4a]/b[vcodec^=avc1][acodec^=mp4a]/",
                    "bv[vcodec^=avc1]+ba/b[vcodec^=avc1]/bv+ba/b",
                ),
                "--format-sort-force",
                "-S",
                "res,proto",
                "--merge-output-format",
                "mp4",
            ],
            Self::YouTubeAudio => &["-x", "--audio-format", "mp3"],
            // Instagram labels VP9 as vp09.* or vp9. Prefer a complete MP4
            // over a silent DASH stream when no separate audio is available.
            Self::InstagramReel => &[
                "-f",
                concat!(
                    "bv[width=1080][height=1920][vcodec~='^vp0?9']+ba/",
                    "b[width=1080][height=1920][vcodec~='^vp0?9']/",
                    "b[ext=mp4]/",
                    "bv[width=1080][height=1920][vcodec~='^vp0?9']",
                ),
                "--merge-output-format",
                "mp4",
            ],
            Self::InstagramPost | Self::InstagramProfilePhotos => &[],
            _ => &["-f", "b[ext=mp4]"],
        }
    }

    pub(crate) fn metadata_args(self) -> &'static [&'static str] {
        if self.is_youtube() {
            &["--embed-metadata", "--parse-metadata", "channel:artist"]
        } else {
            &[]
        }
    }

    fn sending_message(self) -> &'static str {
        match self {
            Self::YouTubeAudio => "Sending audio...",
            Self::InstagramPost => "Sending post...",
            Self::InstagramProfilePhotos => "Sending photos...",
            _ => "Sending video...",
        }
    }
}

pub(crate) struct DownloadLink<'a> {
    pub(crate) kind: DownloadKind,
    pub(crate) url: &'a str,
}

static IG_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"https?://(?:www\.)?instagram\.com/(?:[A-Za-z0-9._]+/)?(?:reel|reels)/([A-Za-z0-9_-]+)/?",
    )
    .unwrap()
});
static IG_POST_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"https?://(?:www\.)?instagram\.com/(?:[A-Za-z0-9._]+/)?p/([A-Za-z0-9_-]+)/?(?:[?#][^\s]*)?")
        .unwrap()
});
static IG_PROFILE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"https?://(?:www\.)?instagram\.com/([A-Za-z0-9._]+)/?").unwrap());
static X_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"https?://(?:(?:www\.|mobile\.)?x\.com)/(?:[A-Za-z0-9_]+|i)/status/\d+(?:[/?#][^\s]*)?",
    )
    .unwrap()
});
static YT_SHORTS_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"https?://(?:(?:www\.|m\.)?youtube\.com/shorts/[A-Za-z0-9_-]+)").unwrap()
});
static YT_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"https?://(?:(?:www\.|m\.)?youtube\.com/(?:watch\?[^\s]*v=[A-Za-z0-9_-]+|live/[A-Za-z0-9_-]+(?:[?#][^\s]*)?)|youtu\.be/[A-Za-z0-9_-]+)")
        .unwrap()
});
static HTTP_LINK_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"https?://[^\s]+").unwrap());

fn contains_http_link(text: &str) -> bool {
    HTTP_LINK_RE.is_match(text)
}

pub(crate) fn find_download_link(text: &str) -> Option<DownloadLink<'_>> {
    if let Some(m) = IG_RE.find(text) {
        Some(DownloadLink {
            kind: DownloadKind::InstagramReel,
            url: m.as_str(),
        })
    } else if let Some(m) = IG_POST_RE.find(text) {
        Some(DownloadLink {
            kind: DownloadKind::InstagramPost,
            url: m.as_str(),
        })
    } else if let Some(captures) = IG_PROFILE_RE.captures(text) {
        let username = captures.get(1)?.as_str();
        if matches!(
            username.to_ascii_lowercase().as_str(),
            "reel" | "reels" | "p" | "stories" | "explore"
        ) {
            return None;
        }
        Some(DownloadLink {
            kind: DownloadKind::InstagramProfile,
            url: captures.get(0)?.as_str(),
        })
    } else if let Some(m) = X_RE.find(text) {
        Some(DownloadLink {
            kind: DownloadKind::XVideo,
            url: m.as_str(),
        })
    } else if let Some(m) = YT_SHORTS_RE.find(text) {
        Some(DownloadLink {
            kind: DownloadKind::YouTubeShort,
            url: m.as_str(),
        })
    } else {
        YT_RE.find(text).map(|m| DownloadLink {
            kind: DownloadKind::YouTubeVideo,
            url: m.as_str(),
        })
    }
}

fn parse_youtube_download_callback(data: &str) -> Option<(DownloadKind, &str)> {
    data.strip_prefix("ytv:")
        .map(|id| (DownloadKind::YouTubeVideo, id))
        .or_else(|| {
            data.strip_prefix("yta:")
                .map(|id| (DownloadKind::YouTubeAudio, id))
        })
}

fn parse_instagram_profile_download_callback(data: &str) -> Option<(DownloadKind, &str)> {
    data.strip_prefix("igpr:")
        .map(|id| (DownloadKind::InstagramProfileReels, id))
        .or_else(|| {
            data.strip_prefix("igpp:")
                .map(|id| (DownloadKind::InstagramProfilePhotos, id))
        })
        .or_else(|| {
            data.strip_prefix("igpb:")
                .map(|id| (DownloadKind::InstagramProfileBoth, id))
        })
}

fn parse_download_callback(data: &str) -> Option<(DownloadKind, &str)> {
    parse_youtube_download_callback(data)
        .or_else(|| parse_instagram_profile_download_callback(data))
}

fn should_restore_instagram_profile_menu(kind: DownloadKind, error: &str) -> bool {
    matches!(kind, DownloadKind::InstagramProfilePhotos)
        && error == NO_INSTAGRAM_PROFILE_PHOTO_POSTS
}

fn should_show_empty_instagram_profile(kind: DownloadKind, error: &str) -> bool {
    matches!(kind, DownloadKind::InstagramProfileBoth) && error == EMPTY_INSTAGRAM_PROFILE
}

fn register_waiting_download(queue: &DownloadQueue) -> (usize, WaitingDownload) {
    let position = queue.waiting.fetch_add(1, Ordering::SeqCst) + 1;
    (
        position,
        WaitingDownload {
            queue: Arc::clone(queue),
        },
    )
}

async fn acquire_download_permit(
    queue: &DownloadQueue,
    bot: &Bot,
    chat_id: ChatId,
    status_msg_id: MessageId,
) -> OwnedSemaphorePermit {
    match Arc::clone(&queue.semaphore).try_acquire_owned() {
        Ok(permit) => permit,
        Err(TryAcquireError::NoPermits) => {
            let (position, waiting) = register_waiting_download(queue);
            let acquire = Arc::clone(&queue.semaphore).acquire_owned();
            tokio::pin!(acquire);

            let queued_text = format!("Queued… Position: {position}");
            let queued_message = async {
                bot.edit_message_text(chat_id, status_msg_id, queued_text)
                    .await
            };
            tokio::pin!(queued_message);

            // Poll the semaphore acquisition first so Tokio registers this waiter
            // before the Telegram status update can yield to a newer request.
            let permit = tokio::select! {
                biased;
                result = &mut acquire => result,
                _ = &mut queued_message => acquire.await,
            }
            .expect("download queue semaphore unexpectedly closed");

            drop(waiting);
            permit
        }
        Err(TryAcquireError::Closed) => {
            panic!("download queue semaphore unexpectedly closed")
        }
    }
}

fn prune_download_menus(downloads: &mut HashMap<String, DownloadMenu>, now: Instant) {
    downloads.retain(|_, menu| now.saturating_duration_since(menu.created_at) < DOWNLOAD_MENU_TTL);
}

fn insert_download_menu(
    downloads: &mut HashMap<String, DownloadMenu>,
    id: String,
    url: String,
    now: Instant,
) {
    prune_download_menus(downloads, now);

    while downloads.len() >= MAX_DOWNLOAD_MENUS {
        let Some(oldest_id) = downloads
            .iter()
            .min_by_key(|(_, menu)| menu.created_at)
            .map(|(id, _)| id.clone())
        else {
            break;
        };
        downloads.remove(&oldest_id);
    }

    downloads.insert(
        id,
        DownloadMenu {
            url,
            created_at: now,
            chat_id: None,
            subtitles: Vec::new(),
        },
    );
}

fn take_download_url(
    downloads: &mut HashMap<String, DownloadMenu>,
    id: &str,
    now: Instant,
) -> Option<String> {
    prune_download_menus(downloads, now);
    downloads.remove(id).map(|menu| menu.url)
}

async fn handle_inline_query(
    bot: Bot,
    q: InlineQuery,
    _queue: DownloadQueue,
) -> ResponseResult<()> {
    let results = if let Some(link) = find_download_link(&q.query) {
        if link.kind.is_youtube() {
            vec![inline_article(
                "send-youtube-to-chat",
                "Open bot chat to choose video or audio",
                format!(
                    "Send this YouTube link to the bot chat to choose video, audio or available subtitles:\n{}",
                    link.url
                ),
                "Inline queries answer instantly; downloads run in bot chat.",
            )]
        } else if matches!(link.kind, DownloadKind::InstagramProfile) {
            vec![inline_article(
                "send-instagram-profile-to-chat",
                "Open bot chat to choose profile media",
                format!(
                    "Send this Instagram profile link to the bot chat to choose all Reels, all photos, or both:\n{}",
                    link.url
                ),
                "Profile downloads run in bot chat after you choose what to download.",
            )]
        } else if link.kind.is_inline_video() || matches!(link.kind, DownloadKind::InstagramPost) {
            vec![inline_article(
                "send-video-to-chat",
                "Open bot chat to download",
                format!(
                    "Send this link to the bot chat to download it:\n{}",
                    link.url
                ),
                "Inline queries answer instantly; downloads run in bot chat.",
            )]
        } else {
            vec![inline_article(
                "audio-not-supported",
                "Open bot chat to download",
                link.url.to_string(),
                "Downloads run in bot chat.",
            )]
        }
    } else if contains_http_link(&q.query) {
        vec![inline_article(
            "unsupported-link",
            "Unsupported link",
            "This link is not supported.",
            "Supported: Instagram posts, profiles or Reels, X videos, and YouTube videos or Shorts.",
        )]
    } else {
        vec![inline_article(
            "help",
            "Paste an Instagram or video link",
            "Paste an Instagram post, profile or Reel, X video, or YouTube link after the bot username.",
            "Example: @fetcher_bot https://www.instagram.com/example/",
        )]
    };

    bot.answer_inline_query(q.id, results)
        .cache_time(0)
        .is_personal(true)
        .await?;
    Ok(())
}

fn inline_article(
    id: &str,
    title: &str,
    message_text: impl Into<String>,
    description: &str,
) -> InlineQueryResult {
    InlineQueryResult::Article(
        InlineQueryResultArticle::new(
            id.to_string(),
            title,
            InputMessageContent::Text(InputMessageContentText::new(message_text)),
        )
        .description(description),
    )
}

async fn send_youtube_menu(
    bot: &Bot,
    chat_id: ChatId,
    url: &str,
    downloads: &DownloadStore,
    queue: &DownloadQueue,
) -> ResponseResult<()> {
    let checking = bot
        .send_message(chat_id, "Checking available subtitles...")
        .await?;
    let probe = {
        let _permit = acquire_download_permit(queue, bot, chat_id, checking.id).await;
        youtube_subtitles::available_tracks(url).await
    };
    let tracks = match probe {
        Ok(tracks) => tracks,
        Err(error) => {
            log::warn!("YouTube subtitle availability check failed: {error}");
            Vec::new()
        }
    };
    let has_subtitles = !tracks.is_empty();
    let id = Uuid::new_v4().to_string();
    {
        let mut downloads = downloads.lock().expect("download store lock poisoned");
        insert_download_menu(&mut downloads, id.clone(), url.to_string(), Instant::now());
        let menu = downloads.get_mut(&id).expect("menu just inserted");
        menu.chat_id = Some(chat_id);
        menu.subtitles = tracks;
    }

    let result = bot
        .edit_message_text(chat_id, checking.id, subtitle_ui::menu_text(has_subtitles))
        .reply_markup(subtitle_ui::youtube_menu_keyboard(&id, has_subtitles))
        .await;

    if result.is_err() {
        let mut downloads = downloads.lock().expect("download store lock poisoned");
        downloads.remove(&id);
    }
    result?;

    Ok(())
}

async fn send_instagram_profile_menu(
    bot: &Bot,
    chat_id: ChatId,
    url: &str,
    downloads: &DownloadStore,
) -> ResponseResult<()> {
    let id = Uuid::new_v4().to_string();
    {
        let mut downloads = downloads.lock().expect("download store lock poisoned");
        insert_download_menu(&mut downloads, id.clone(), url.to_string(), Instant::now());
    }

    let keyboard = instagram_profile_menu_keyboard(&id);

    let result = bot
        .send_message(
            chat_id,
            "What would you like to download from this profile?",
        )
        .reply_markup(keyboard)
        .await;

    if result.is_err() {
        let mut downloads = downloads.lock().expect("download store lock poisoned");
        downloads.remove(&id);
    }
    result?;

    Ok(())
}

fn instagram_profile_menu_keyboard(id: &str) -> InlineKeyboardMarkup {
    InlineKeyboardMarkup::new(vec![
        vec![
            InlineKeyboardButton::callback("All reels", format!("igpr:{id}")),
            InlineKeyboardButton::callback("All photos", format!("igpp:{id}")),
        ],
        vec![InlineKeyboardButton::callback("Both", format!("igpb:{id}"))],
    ])
}

async fn restore_instagram_profile_menu(
    bot: &Bot,
    chat_id: ChatId,
    message_id: MessageId,
    url: &str,
    downloads: &DownloadStore,
) -> ResponseResult<()> {
    let id = Uuid::new_v4().to_string();
    {
        let mut downloads = downloads.lock().expect("download store lock poisoned");
        insert_download_menu(&mut downloads, id.clone(), url.to_string(), Instant::now());
    }

    let result = bot
        .edit_message_text(
            chat_id,
            message_id,
            format!(
                "{NO_INSTAGRAM_PROFILE_PHOTO_POSTS}.\n\nWhat would you like to download instead?"
            ),
        )
        .reply_markup(instagram_profile_menu_keyboard(&id))
        .await;

    if result.is_err() {
        let mut downloads = downloads.lock().expect("download store lock poisoned");
        downloads.remove(&id);
    }
    result?;

    Ok(())
}

async fn download_and_send_media(
    bot: &Bot,
    chat_id: ChatId,
    status_msg_id: MessageId,
    kind: DownloadKind,
    url: &str,
) -> Result<(), String> {
    if matches!(kind, DownloadKind::InstagramPost) {
        let result = download_instagram_post_and_send(bot, chat_id, status_msg_id, url).await;
        if result.is_ok() {
            bot.delete_message(chat_id, status_msg_id).await.ok();
        }
        return result;
    }

    if kind.is_instagram_profile_download() {
        let result =
            download_instagram_profile_and_send(bot, chat_id, status_msg_id, kind, url).await;
        if result.is_ok() {
            bot.delete_message(chat_id, status_msg_id).await.ok();
        }
        return result;
    }

    let tmp_path =
        std::env::temp_dir().join(format!("{}.{}", Uuid::new_v4(), kind.output_extension()));

    let result = async {
        let title = fetch_metadata_field(url, "title")
            .await
            .unwrap_or_else(|| kind.title_fallback().into());
        let channel = if let Some(field) = kind.caption_field() {
            fetch_metadata_field(url, field).await
        } else {
            None
        };

        download_with_progress(
            url,
            &tmp_path,
            kind.format_args(),
            kind.metadata_args(),
            bot,
            chat_id,
            status_msg_id,
        )
        .await?;

        if kind.is_inline_video() {
            send_video(
                bot,
                chat_id,
                kind,
                &tmp_path,
                &title,
                url,
                Some(status_msg_id),
            )
            .await
        } else {
            bot.edit_message_text(chat_id, status_msg_id, kind.sending_message())
                .await
                .ok();
            send_audio(bot, chat_id, &tmp_path, &title, channel.as_deref(), url).await
        }
    }
    .await;

    let _ = tokio::fs::remove_file(&tmp_path).await;

    if result.is_ok() {
        bot.delete_message(chat_id, status_msg_id).await.ok();
    }

    result
}

pub(crate) fn instagram_profile_username(url: &str) -> Option<&str> {
    IG_PROFILE_RE
        .captures(url)
        .and_then(|captures| captures.get(1))
        .map(|username| username.as_str())
}

async fn webdriver_json(
    client: &reqwest::Client,
    method: reqwest::Method,
    url: &str,
    body: Option<serde_json::Value>,
    operation: &str,
) -> Result<serde_json::Value, String> {
    let mut request = client.request(method, url);
    if let Some(body) = body {
        request = request.json(&body);
    }
    let response = cancel::run(request.send())
        .await
        .map_err(|_| format!("Browser {operation} cancelled"))?
        .map_err(|e| format!("Browser {operation} failed: {e}"))?;
    let status = response.status();
    let body = cancel::run(response.text())
        .await
        .map_err(|_| format!("Cannot read browser {operation} response: cancelled"))?
        .map_err(|e| format!("Cannot read browser {operation} response: {e}"))?;

    if !status.is_success() {
        return Err(format!(
            "Browser {operation} returned HTTP {status}: {body}"
        ));
    }

    let response: serde_json::Value = serde_json::from_str(&body)
        .map_err(|e| format!("Browser {operation} returned invalid JSON: {e}"))?;
    if let Some(error) = response
        .pointer("/value/error")
        .and_then(serde_json::Value::as_str)
    {
        let message = response
            .pointer("/value/message")
            .and_then(serde_json::Value::as_str)
            .unwrap_or(error);
        return Err(format!("Browser {operation} failed: {message}"));
    }
    Ok(response)
}

async fn cleanup_webdriver_session(
    client: &reqwest::Client,
    webdriver_url: &str,
    session_id: &str,
) {
    const CLEANUP_TIMEOUT: Duration = Duration::from_secs(5);
    let request = client.delete(format!("{webdriver_url}/session/{session_id}"));
    let future = async {
        let response = request.send().await?;
        let _ = response.bytes().await?;
        Ok::<(), reqwest::Error>(())
    };
    let _ = tokio::time::timeout(CLEANUP_TIMEOUT, future).await;
}

fn instagram_webdriver_cookies() -> Vec<serde_json::Value> {
    let Some(cookie_file) = cookie_file_path() else {
        return Vec::new();
    };
    let Ok(contents) = std::fs::read_to_string(cookie_file) else {
        return Vec::new();
    };

    contents
        .lines()
        .filter_map(|raw_line| {
            let line = raw_line.strip_prefix("#HttpOnly_").unwrap_or(raw_line);
            if line.is_empty() || line.starts_with('#') {
                return None;
            }
            let fields: Vec<_> = line.split('\t').collect();
            if fields.len() < 7 || !fields[0].ends_with("instagram.com") {
                return None;
            }

            let mut cookie = serde_json::json!({
                "name": fields[5],
                "value": fields[6],
                "path": fields[2],
                "domain": fields[0],
                "secure": fields[3].eq_ignore_ascii_case("TRUE"),
            });
            if let Ok(expiry) = fields[4].parse::<u64>() {
                if expiry > 0 {
                    cookie["expiry"] = serde_json::json!(expiry);
                }
            }
            Some(cookie)
        })
        .collect()
}

fn instagram_reel_shortcode(url: &str) -> Option<&str> {
    IG_RE
        .captures(url)
        .and_then(|captures| captures.get(1))
        .map(|shortcode| shortcode.as_str())
}

fn instagram_post_shortcode(url: &str) -> Option<&str> {
    IG_POST_RE
        .captures(url)
        .and_then(|captures| captures.get(1))
        .map(|shortcode| shortcode.as_str())
}

fn instagram_cookie_header() -> Option<String> {
    let contents = std::fs::read_to_string(cookie_file_path()?).ok()?;
    let mut cookies = HashMap::new();

    for raw_line in contents.lines() {
        let line = raw_line.strip_prefix("#HttpOnly_").unwrap_or(raw_line);
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let fields: Vec<_> = line.split('\t').collect();
        if fields.len() < 7 || !fields[0].ends_with("instagram.com") {
            continue;
        }
        cookies.insert(fields[5], fields[6]);
    }

    let mut cookies: Vec<_> = cookies.into_iter().collect();
    cookies.sort_unstable_by_key(|(name, _)| *name);
    (!cookies.is_empty()).then(|| {
        cookies
            .into_iter()
            .map(|(name, value)| format!("{name}={value}"))
            .collect::<Vec<_>>()
            .join("; ")
    })
}

fn best_instagram_photo_url(node: &serde_json::Value) -> Option<&str> {
    if node
        .get("is_video")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
        || node.get("media_type").and_then(serde_json::Value::as_u64) == Some(2)
        || node
            .get("video_versions")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|videos| !videos.is_empty())
    {
        return None;
    }

    node.get("image_versions2")
        .and_then(|versions| versions.get("candidates"))
        .and_then(serde_json::Value::as_array)
        .and_then(|candidates| {
            candidates
                .iter()
                .filter(|candidate| {
                    candidate
                        .get("url")
                        .and_then(serde_json::Value::as_str)
                        .is_some()
                })
                .max_by_key(|candidate| {
                    candidate
                        .get("width")
                        .and_then(serde_json::Value::as_u64)
                        .unwrap_or_default()
                        .saturating_mul(
                            candidate
                                .get("height")
                                .and_then(serde_json::Value::as_u64)
                                .unwrap_or_default(),
                        )
                })
        })
        .and_then(|candidate| candidate.get("url"))
        .and_then(serde_json::Value::as_str)
        .or_else(|| {
            node.get("display_resources")
                .and_then(serde_json::Value::as_array)
                .and_then(|resources| {
                    resources.iter().max_by_key(|resource| {
                        let width = resource
                            .get("config_width")
                            .and_then(serde_json::Value::as_u64)
                            .unwrap_or_default();
                        let height = resource
                            .get("config_height")
                            .and_then(serde_json::Value::as_u64)
                            .unwrap_or_default();
                        width.saturating_mul(height)
                    })
                })
                .and_then(|resource| resource.get("src"))
                .and_then(serde_json::Value::as_str)
                .or_else(|| node.get("display_url").and_then(serde_json::Value::as_str))
        })
}

fn collect_instagram_post_photos(
    value: &serde_json::Value,
    shortcode: &str,
    photos: &mut Vec<String>,
    seen: &mut HashSet<String>,
) {
    match value {
        serde_json::Value::Object(object) => {
            let is_target = ["shortcode", "code"]
                .iter()
                .any(|key| object.get(*key).and_then(serde_json::Value::as_str) == Some(shortcode));
            if is_target {
                if let Some(edges) = object
                    .get("edge_sidecar_to_children")
                    .and_then(|sidecar| sidecar.get("edges"))
                    .and_then(serde_json::Value::as_array)
                {
                    for node in edges.iter().filter_map(|edge| edge.get("node")) {
                        if let Some(url) = best_instagram_photo_url(node) {
                            if seen.insert(url.to_string()) {
                                photos.push(url.to_string());
                            }
                        }
                    }
                } else if let Some(items) = object
                    .get("carousel_media")
                    .and_then(serde_json::Value::as_array)
                {
                    for node in items {
                        if let Some(url) = best_instagram_photo_url(node) {
                            if seen.insert(url.to_string()) {
                                photos.push(url.to_string());
                            }
                        }
                    }
                } else if let Some(url) = best_instagram_photo_url(value) {
                    if seen.insert(url.to_string()) {
                        photos.push(url.to_string());
                    }
                }
            }

            for child in object.values() {
                collect_instagram_post_photos(child, shortcode, photos, seen);
            }
        }
        serde_json::Value::Array(values) => {
            for child in values {
                collect_instagram_post_photos(child, shortcode, photos, seen);
            }
        }
        serde_json::Value::String(encoded)
            if encoded.contains(shortcode)
                && (encoded.starts_with('{') || encoded.starts_with('[')) =>
        {
            if let Ok(decoded) = serde_json::from_str(encoded) {
                collect_instagram_post_photos(&decoded, shortcode, photos, seen);
            }
        }
        _ => {}
    }
}

fn extract_instagram_post_photo_urls(html: &str, shortcode: &str) -> Vec<String> {
    const SERVER_PAYLOAD_MARKER: &str = ".handle(";

    let mut photos = Vec::new();
    let mut seen = HashSet::new();
    let mut cursor = 0;

    while let Some(relative) = html[cursor..].find(SERVER_PAYLOAD_MARKER) {
        let start = cursor + relative + SERVER_PAYLOAD_MARKER.len();
        let mut values =
            serde_json::Deserializer::from_str(&html[start..]).into_iter::<serde_json::Value>();
        if let Some(Ok(value)) = values.next() {
            collect_instagram_post_photos(&value, shortcode, &mut photos, &mut seen);
        }
        cursor = start;
    }

    // Modern pages deliver Relay data as JSON script elements instead of ServerJS calls.
    static JSON_SCRIPT_RE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
            r#"(?is)<script\b[^>]*\btype\s*=\s*["']application/json["'][^>]*>(.*?)</script\s*>"#,
        )
        .unwrap()
    });
    for script in JSON_SCRIPT_RE.captures_iter(html) {
        if let Ok(value) = serde_json::from_str(&script[1]) {
            collect_instagram_post_photos(&value, shortcode, &mut photos, &mut seen);
        }
    }

    photos
}

fn instagram_photo_from_yt_dlp(info: &serde_json::Value, shortcode: &str) -> Option<String> {
    // Only use thumbnails as photos for a single, format-less post. A video's
    // thumbnail (or a playlist cover) must never be sent as the requested photo.
    if info.get("id").and_then(serde_json::Value::as_str) != Some(shortcode)
        || info.get("entries").is_some()
        || info
            .get("url")
            .and_then(serde_json::Value::as_str)
            .is_some()
        || info
            .get("formats")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|formats| !formats.is_empty())
        || info
            .get("duration")
            .and_then(serde_json::Value::as_f64)
            .is_some_and(|duration| duration > 0.0)
    {
        return None;
    }
    // yt-dlp orders thumbnails from worst to best. Preserve that order when
    // Instagram does not supply explicit dimensions (as on single-photo posts).
    info.get("thumbnails")?
        .as_array()?
        .iter()
        .filter_map(|thumbnail| {
            let url = thumbnail.get("url")?.as_str()?;
            let parsed = reqwest::Url::parse(url).ok()?;
            if !matches!(parsed.scheme(), "http" | "https") {
                return None;
            }
            let area = thumbnail
                .get("width")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or_default()
                .saturating_mul(
                    thumbnail
                        .get("height")
                        .and_then(serde_json::Value::as_u64)
                        .unwrap_or_default(),
                );
            Some((area, url))
        })
        .max_by_key(|(area, _)| *area)
        .map(|(_, url)| url.to_string())
}

async fn fetch_instagram_photo_with_yt_dlp(url: &str, shortcode: &str) -> Option<String> {
    let output = cookie_refresh::run_output(
        || {
            let mut cmd = tokio::process::Command::new("yt-dlp");
            cmd.args([
                "--ignore-config",
                "--dump-single-json",
                "--skip-download",
                "--ignore-no-formats-error",
                "--no-playlist",
                "--socket-timeout",
                "20",
                "--retries",
                "1",
                "--extractor-retries",
                "1",
            ]);
            // Public photo extraction works without a browser session. Use the
            // configured jar if present, but do not require a local browser.
            if cookie_file_path().is_some() {
                add_cookie_args(&mut cmd);
            }
            cmd.arg("--").arg(url);
            cmd
        },
        cookie_file_path().is_some(),
        Some(Duration::from_secs(90)),
    )
    .await
    .ok()?;
    if !output.status.success() {
        return None;
    }
    let info = serde_json::from_slice(&output.stdout).ok()?;
    instagram_photo_from_yt_dlp(&info, shortcode)
}

pub(crate) async fn fetch_instagram_post_photo_urls(
    client: &reqwest::Client,
    url: &str,
) -> Result<(String, Vec<String>), String> {
    cookie_refresh::refresh_if_configured().await;
    let shortcode = instagram_post_shortcode(url)
        .ok_or_else(|| "Cannot determine the Instagram post shortcode".to_string())?;
    if let Some(photo) = fetch_instagram_photo_with_yt_dlp(url, shortcode).await {
        return Ok((shortcode.to_string(), vec![photo]));
    }
    let cookies = instagram_cookie_header();
    for page_url in [
        format!("https://www.instagram.com/p/{shortcode}/embed/captioned/"),
        format!("https://www.instagram.com/p/{shortcode}/"),
    ] {
        let mut request = client
            .get(page_url)
            .header(reqwest::header::USER_AGENT, "Mozilla/5.0")
            .header(reqwest::header::REFERER, "https://www.instagram.com/");
        if let Some(cookies) = &cookies {
            request = request.header(reqwest::header::COOKIE, cookies);
        }

        let response = cancel::run(request.send())
            .await
            .map_err(|_| "Download cancelled".to_string())?
            .map_err(|e| format!("Cannot open Instagram post: {e}"))?;
        let status = response.status();
        if !status.is_success() {
            return Err(format!("Instagram post returned HTTP {status}"));
        }
        let html = cancel::run(response.text())
            .await
            .map_err(|_| "Download cancelled".to_string())?
            .map_err(|e| format!("Cannot read Instagram post: {e}"))?;
        let photos = extract_instagram_post_photo_urls(&html, shortcode);
        if !photos.is_empty() {
            return Ok((shortcode.to_string(), photos));
        }
    }

    Err(NO_INSTAGRAM_POST_PHOTOS.into())
}

fn instagram_send_error(error: &teloxide::RequestError) -> &'static str {
    use teloxide::{ApiError, RequestError};
    // Raw errors may include a bot token, response body or chat ID.
    match error {
        RequestError::RetryAfter(_) => "rate limit retries exhausted",
        RequestError::Api(ApiError::BotBlocked) => "bot blocked",
        RequestError::Api(ApiError::ChatNotFound) => "chat unavailable",
        RequestError::Api(ApiError::RequestEntityTooLarge) => "slide too large to send intact",
        RequestError::Api(_) => "media rejected",
        RequestError::Network(_) => "network error",
        RequestError::Io(_) => "upload I/O error",
        RequestError::InvalidJson { .. } => "invalid response",
        RequestError::MigrateToChatId(_) => "chat migrated",
    }
}

async fn send_instagram_carousel(
    bot: &Bot,
    chat_id: ChatId,
    paths: &[PathBuf],
    sent: &mut usize,
    caption: &str,
    limit: u64,
) -> Result<(), String> {
    // Check every slide before uploading so a single oversized file can't
    // leave the recipient with only the beginning of the post.
    let mut sizes = Vec::with_capacity(paths.len());
    for (index, path) in paths.iter().enumerate() {
        let size = tokio::fs::metadata(path)
            .await
            .map_err(|e| format!("Cannot read Instagram item {}: {e}", index + 1))?
            .len();
        if size > limit {
            return Err(format!(
                "Instagram item {} exceeds the Telegram upload limit ({limit} bytes) and cannot be sent intact.",
                index + 1
            ));
        }
        sizes.push(size);
    }

    // Cache probes across flood waits and album size retries.
    let mut slides = Vec::with_capacity(paths.len());
    for path in paths {
        let video = if path.extension().is_some_and(|ext| ext == "mp4") {
            match probe_reel_media(path).await {
                Ok(info) => Some(info),
                Err(_) => {
                    log::warn!("Could not probe Instagram item {}", slides.len() + 1);
                    None
                }
            }
        } else {
            None
        };
        slides.push((path.as_path(), video));
    }

    let mut start = 0;
    while start < paths.len() {
        let mut end = start + 1;
        let mut remaining = limit - sizes[start];
        while end < paths.len() && end - start < 10 && sizes[end] <= remaining {
            remaining -= sizes[end];
            end += 1;
        }
        loop {
            match send_instagram_batch(bot, chat_id, &slides[start..end], *sent, caption).await {
                Ok(()) => break,
                // Multipart overhead can still put a request over the server limit.
                Err(error) if end - start > 1 && is_request_entity_too_large(&error) => {
                    end = start + (end - start) / 2;
                }
                Err(error) => {
                    let first = start + 1;
                    let range = if first == end {
                        format!("item {first}")
                    } else {
                        format!("items {first}–{end}")
                    };
                    return Err(format!(
                        "Telegram failed to send Instagram {range}: {}",
                        instagram_send_error(&error)
                    ));
                }
            }
        }
        *sent += end - start;
        start = end;
    }
    Ok(())
}

async fn send_instagram_batch(
    bot: &Bot,
    chat_id: ChatId,
    slides: &[(&Path, Option<ReelMediaInfo>)],
    first_index: usize,
    caption: &str,
) -> Result<(), teloxide::RequestError> {
    const MAX_ATTEMPTS: usize = 4;

    for attempt in 1..=MAX_ATTEMPTS {
        let is_video = |path: &Path| path.extension().is_some_and(|ext| ext == "mp4");
        let input = |path: &Path, index: usize| {
            let name = if is_video(path) {
                format!("instagram-video-{index}.mp4")
            } else {
                format!("instagram-photo-{index}.jpg")
            };
            InputFile::file(path).file_name(name)
        };
        let result = if let [(path, info)] = slides {
            let file = input(path, first_index + 1);
            if is_video(path) {
                let mut request = bot
                    .send_video(chat_id, file)
                    .caption(caption)
                    .supports_streaming(true);
                if let Some(info) = info {
                    request = request
                        .width(info.width as u32)
                        .height(info.height as u32)
                        .duration(info.duration.ceil() as u32);
                }
                request.await.map(|_| ())
            } else {
                bot.send_photo(chat_id, file)
                    .caption(caption)
                    .await
                    .map(|_| ())
            }
        } else {
            let media = slides.iter().enumerate().map(|(offset, (path, info))| {
                let file = input(path, first_index + offset + 1);
                if is_video(path) {
                    let mut video = InputMediaVideo::new(file).supports_streaming(true);
                    if let Some(info) = info {
                        video.width = info.width.try_into().ok();
                        video.height = info.height.try_into().ok();
                        video.duration = (info.duration.ceil() as u64).try_into().ok();
                    }
                    InputMedia::Video(if offset == 0 {
                        video.caption(caption)
                    } else {
                        video
                    })
                } else {
                    let photo = InputMediaPhoto::new(file);
                    InputMedia::Photo(if offset == 0 {
                        photo.caption(caption)
                    } else {
                        photo
                    })
                }
            });
            bot.send_media_group(chat_id, media).await.map(|_| ())
        };

        match result {
            Ok(()) => return Ok(()),
            Err(teloxide::RequestError::RetryAfter(delay)) if attempt < MAX_ATTEMPTS => {
                let wait = delay.duration() + Duration::from_secs(1);
                log::warn!("Telegram rate-limited an Instagram media batch; retrying in {wait:?}");
                tokio::time::sleep(wait).await;
            }
            Err(error) => return Err(error),
        }
    }

    unreachable!("the Instagram media send loop always returns")
}

async fn download_instagram_post_and_send(
    bot: &Bot,
    chat_id: ChatId,
    status_msg_id: MessageId,
    url: &str,
) -> Result<(), String> {
    let work_dir = std::env::temp_dir().join(format!("instagram-post-{}", Uuid::new_v4()));
    tokio::fs::create_dir(&work_dir)
        .await
        .map_err(|e| format!("Cannot create temporary directory: {e}"))?;

    let result = async {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(120))
            .connect_timeout(Duration::from_secs(10))
            .build()
            .map_err(|e| format!("Cannot create Instagram client: {e}"))?;
        let items = instagram_post::fetch(&client, url, std::future::ready(())).await?;
        let limit = telegram_upload_limit(bot);
        let mut paths = Vec::with_capacity(items.len());
        for (index, item) in items.iter().enumerate() {
            bot.edit_message_text(
                chat_id,
                status_msg_id,
                format!("Downloading item {}/{}...", index + 1, items.len()),
            )
            .await
            .ok();
            let path = work_dir.join(item.filename(index + 1));
            item.download(&client, &path, Some(limit))
                .await
                .map_err(|e| format!("Instagram item {}: {e}", index + 1))?;
            paths.push(path);
        }
        bot.edit_message_text(chat_id, status_msg_id, "Sending post...")
            .await
            .ok();
        send_instagram_carousel(bot, chat_id, &paths, &mut 0, url, limit).await
    }
    .await;

    let _ = tokio::fs::remove_dir_all(&work_dir).await;
    result
}

#[derive(Clone, Copy)]
enum InstagramProfilePage {
    Reels,
    Photos,
}

impl InstagramProfilePage {
    fn page_url(self, username: &str) -> String {
        match self {
            Self::Reels => format!("https://www.instagram.com/{username}/reels/"),
            Self::Photos => format!("https://www.instagram.com/{username}/"),
        }
    }

    fn operation(self) -> &'static str {
        match self {
            Self::Reels => "reading and scrolling the Instagram Reels page",
            Self::Photos => "reading and scrolling the Instagram profile page",
        }
    }

    fn media_name(self) -> &'static str {
        match self {
            Self::Reels => "Reel",
            Self::Photos => "photo post",
        }
    }

    fn canonical_url(self, found_url: &str) -> Option<(String, String)> {
        match self {
            Self::Reels => instagram_reel_shortcode(found_url).map(|shortcode| {
                (
                    shortcode.to_string(),
                    format!("https://www.instagram.com/reel/{shortcode}/"),
                )
            }),
            Self::Photos => instagram_post_shortcode(found_url).map(|shortcode| {
                (
                    shortcode.to_string(),
                    format!("https://www.instagram.com/p/{shortcode}/"),
                )
            }),
        }
    }
}

#[derive(Default)]
pub(crate) struct InstagramProfileMediaUrls {
    pub(crate) reels: Vec<String>,
    pub(crate) posts: Vec<String>,
}

async fn initialize_instagram_webdriver_session(
    client: &reqwest::Client,
    webdriver_url: &str,
    session_id: &str,
) -> Result<(), String> {
    let session_url = format!("{webdriver_url}/session/{session_id}");

    webdriver_json(
        client,
        reqwest::Method::POST,
        &format!("{session_url}/url"),
        Some(serde_json::json!({"url": "https://www.instagram.com/"})),
        "opening Instagram",
    )
    .await?;

    cookie_refresh::refresh_if_configured().await;
    for cookie in instagram_webdriver_cookies() {
        if let Err(error) = webdriver_json(
            client,
            reqwest::Method::POST,
            &format!("{session_url}/cookie"),
            Some(serde_json::json!({"cookie": cookie})),
            "loading an Instagram cookie",
        )
        .await
        {
            log::warn!("{error}");
        }
    }

    Ok(())
}

async fn scrape_instagram_profile_urls(
    client: &reqwest::Client,
    webdriver_url: &str,
    session_id: &str,
    username: &str,
    page: InstagramProfilePage,
) -> Result<Vec<String>, String> {
    let session_url = format!("{webdriver_url}/session/{session_id}");

    webdriver_json(
        client,
        reqwest::Method::POST,
        &format!("{session_url}/url"),
        Some(serde_json::json!({"url": page.page_url(username)})),
        "opening the Instagram profile page",
    )
    .await?;

    let execute_url = format!("{session_url}/execute/sync");
    let mut seen_shortcodes = HashSet::new();
    let mut urls = Vec::new();
    let mut last_height = 0_u64;
    let mut unchanged_rounds = 0_u8;
    let mut reached_end = false;

    // Instagram virtualizes long grids, so collect links before every scroll
    // instead of parsing only the final DOM.
    for _ in 0..600 {
        let response = webdriver_json(
            client,
            reqwest::Method::POST,
            &execute_url,
            Some(serde_json::json!({
                "script": r#"
                    const urls = Array.from(document.querySelectorAll('a[href]'))
                        .map(anchor => anchor.href);
                    const height = Math.max(
                        document.body?.scrollHeight || 0,
                        document.documentElement?.scrollHeight || 0
                    );
                    const text = document.body?.innerText || '';
                    const pageUrl = location.href;
                    window.scrollTo(0, height);
                    return {urls, height, text: text.slice(0, 4000), pageUrl};
                "#,
                "args": [],
            })),
            page.operation(),
        )
        .await?;
        let value = response
            .get("value")
            .ok_or_else(|| "Browser returned no page data".to_string())?;
        let page_url = value
            .get("pageUrl")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default();
        if page_url.contains("/accounts/login") {
            return Err(INSTAGRAM_LOGIN_REDIRECT.into());
        }

        let before = urls.len();
        if let Some(found_urls) = value.get("urls").and_then(serde_json::Value::as_array) {
            for found_url in found_urls.iter().filter_map(serde_json::Value::as_str) {
                let Some((shortcode, canonical_url)) = page.canonical_url(found_url) else {
                    continue;
                };
                if seen_shortcodes.insert(shortcode) {
                    urls.push(canonical_url);
                }
            }
        }

        let height = value
            .get("height")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or_default();
        if urls.len() == before && height == last_height {
            unchanged_rounds += 1;
        } else {
            unchanged_rounds = 0;
        }
        if unchanged_rounds >= 6 {
            reached_end = true;
            break;
        }
        last_height = height;
        cancel::run(tokio::time::sleep(Duration::from_millis(1500)))
            .await
            .map_err(|_| "Browser scrolling cancelled".to_string())?;
    }

    if !reached_end {
        Err(format!(
            "Instagram scrolling did not reach a stable bottom; refusing to return a possibly incomplete {} list",
            page.media_name()
        ))
    } else {
        Ok(urls)
    }
}

pub(crate) async fn gather_instagram_profile_media_urls(
    username: &str,
    include_reels: bool,
    include_photos: bool,
) -> Result<InstagramProfileMediaUrls, String> {
    if cancel::is_cancelled() {
        return Err("Download cancelled".into());
    }
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0))
        .map_err(|e| format!("Cannot reserve a ChromeDriver port: {e}"))?;
    let port = listener
        .local_addr()
        .map_err(|e| format!("Cannot read the ChromeDriver port: {e}"))?
        .port();
    drop(listener);

    let chromedriver = std::env::var("CHROMEDRIVER").unwrap_or_else(|_| "chromedriver".to_string());
    let mut driver_command = tokio::process::Command::new(chromedriver);
    driver_command
        .arg(format!("--port={port}"))
        .arg("--allowed-ips=127.0.0.1")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    let mut driver = process::GroupedChild::spawn(&mut driver_command)
        .map_err(|e| format!("Cannot start ChromeDriver: {e}"))?;

    let webdriver_url = format!("http://127.0.0.1:{port}");
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(120))
        .build()
        .map_err(|e| format!("Cannot create browser-control client: {e}"))?;

    let mut session_id: Option<String> = None;
    let result = async {
        let mut ready = false;
        for _ in 0..50 {
            match cancel::run(client.get(format!("{webdriver_url}/status")).send()).await {
                Err(_) => return Err("ChromeDriver startup cancelled".into()),
                Ok(Ok(response)) if response.status().is_success() => {
                    ready = true;
                    break;
                }
                Ok(_) => {}
            }
            cancel::run(tokio::time::sleep(Duration::from_millis(100)))
                .await
                .map_err(|_| "ChromeDriver startup cancelled".to_string())?;
        }
        if !ready {
            return Err("ChromeDriver did not become ready".into());
        }

        let mut chrome_args = vec![
            "--headless=new".to_string(),
            "--no-sandbox".to_string(),
            "--disable-dev-shm-usage".to_string(),
            "--disable-blink-features=AutomationControlled".to_string(),
            "--window-size=1280,1000".to_string(),
            "--lang=en-US".to_string(),
        ];
        if let Ok(extra_args) = std::env::var("INSTAGRAM_CHROME_ARGS") {
            chrome_args.extend(extra_args.split_whitespace().map(str::to_string));
        }
        let mut chrome_options = serde_json::json!({"args": chrome_args});
        if let Ok(binary) = std::env::var("CHROME_BINARY") {
            chrome_options["binary"] = serde_json::Value::String(binary);
        }

        let session = webdriver_json(
            &client,
            reqwest::Method::POST,
            &format!("{webdriver_url}/session"),
            Some(serde_json::json!({
                "capabilities": {
                    "alwaysMatch": {
                        "browserName": "chrome",
                        "pageLoadStrategy": "eager",
                        "goog:chromeOptions": chrome_options,
                    }
                }
            })),
            "session creation",
        )
        .await?;
        let created_session_id = session
            .pointer("/value/sessionId")
            .or_else(|| session.get("sessionId"))
            .and_then(serde_json::Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| "ChromeDriver returned no session ID".to_string())?;
        session_id = Some(created_session_id);
        let active_session_id = session_id.as_deref().expect("session id just stored");

        initialize_instagram_webdriver_session(&client, &webdriver_url, active_session_id).await?;

        let reels = if include_reels {
            scrape_instagram_profile_urls(
                &client,
                &webdriver_url,
                active_session_id,
                username,
                InstagramProfilePage::Reels,
            )
            .await?
        } else {
            Vec::new()
        };
        let posts = if include_photos {
            scrape_instagram_profile_urls(
                &client,
                &webdriver_url,
                active_session_id,
                username,
                InstagramProfilePage::Photos,
            )
            .await?
        } else {
            Vec::new()
        };

        Ok(InstagramProfileMediaUrls { reels, posts })
    }
    .await;

    if let Some(session_id) = session_id.as_deref() {
        cleanup_webdriver_session(&client, &webdriver_url, session_id).await;
    }
    let _ = driver.kill_and_wait().await;
    result
}

#[derive(Debug)]
struct ReelMediaInfo {
    duration: f64,
    width: u64,
    height: u64,
    has_audio: bool,
}

fn json_f64(value: Option<&serde_json::Value>) -> Option<f64> {
    value.and_then(|value| {
        value
            .as_f64()
            .or_else(|| value.as_str().and_then(|value| value.parse().ok()))
    })
}

async fn probe_reel_media(path: &Path) -> Result<ReelMediaInfo, String> {
    let mut command = tokio::process::Command::new("ffprobe");
    command
        .args([
            "-v",
            "error",
            "-show_entries",
            "format=duration:stream=codec_type,width,height,duration",
            "-of",
            "json",
        ])
        .arg(path);
    let output = process::run_output(&mut command, None)
        .await
        .map_err(|e| format!("Failed to inspect downloaded Reel: {e}"))?;

    if !output.status.success() {
        let details = String::from_utf8_lossy(&output.stderr).trim().to_string();
        return Err(format!("Cannot inspect downloaded Reel: {details}"));
    }

    let metadata: serde_json::Value = serde_json::from_slice(&output.stdout)
        .map_err(|e| format!("Cannot read downloaded Reel metadata: {e}"))?;
    let streams = metadata["streams"]
        .as_array()
        .ok_or_else(|| "Downloaded Reel metadata has no streams".to_string())?;
    let video = streams
        .iter()
        .find(|stream| stream["codec_type"].as_str() == Some("video"))
        .ok_or_else(|| "Downloaded Reel has no video stream".to_string())?;
    let duration = json_f64(metadata["format"].get("duration"))
        .or_else(|| json_f64(video.get("duration")))
        .filter(|duration| duration.is_finite() && *duration > 0.0)
        .ok_or_else(|| "Cannot determine downloaded Reel duration".to_string())?;
    let width = video["width"]
        .as_u64()
        .filter(|width| *width > 0)
        .ok_or_else(|| "Cannot determine downloaded Reel width".to_string())?;
    let height = video["height"]
        .as_u64()
        .filter(|height| *height > 0)
        .ok_or_else(|| "Cannot determine downloaded Reel height".to_string())?;

    Ok(ReelMediaInfo {
        duration,
        width,
        height,
        has_audio: streams
            .iter()
            .any(|stream| stream["codec_type"].as_str() == Some("audio")),
    })
}

fn reel_transition_filter(media: &[ReelMediaInfo]) -> Result<String, String> {
    let first = media
        .first()
        .ok_or_else(|| "No downloaded Reels to concatenate".to_string())?;
    let width = first.width - first.width % 2;
    let height = first.height - first.height % 2;
    if width == 0 || height == 0 {
        return Err("Downloaded Reel has invalid dimensions".into());
    }

    let shortest = media
        .iter()
        .map(|item| item.duration)
        .fold(f64::INFINITY, f64::min);
    let transition = REEL_TRANSITION_SECONDS.min(shortest / 2.0);
    let mut filters = Vec::with_capacity(media.len() * 4);

    for (index, item) in media.iter().enumerate() {
        filters.push(format!(
            "[{index}:v:0]settb=AVTB,setpts=PTS-STARTPTS,fps=30,scale={width}:{height}:force_original_aspect_ratio=decrease,pad={width}:{height}:(ow-iw)/2:(oh-ih)/2:color=black,setsar=1,format=yuv420p[v{index}]"
        ));
        if item.has_audio {
            filters.push(format!(
                "[{index}:a:0]aresample=48000,aformat=sample_fmts=fltp:channel_layouts=stereo,atrim=duration={:.6},asetpts=PTS-STARTPTS[a{index}]",
                item.duration
            ));
        } else {
            filters.push(format!(
                "anullsrc=r=48000:cl=stereo:d={:.6},asetpts=PTS-STARTPTS[a{index}]",
                item.duration
            ));
        }
    }

    let mut video_label = "v0".to_string();
    let mut audio_label = "a0".to_string();
    let mut elapsed = first.duration;
    for index in 1..media.len() {
        let last = index + 1 == media.len();
        let next_video = if last {
            "vout".to_string()
        } else {
            format!("vx{index}")
        };
        let next_audio = if last {
            "aout".to_string()
        } else {
            format!("ax{index}")
        };
        let offset = elapsed - transition;
        filters.push(format!(
            "[{video_label}][v{index}]xfade=transition=circleopen:duration={transition:.6}:offset={offset:.6}[{next_video}]"
        ));
        filters.push(format!(
            "[{audio_label}][a{index}]acrossfade=d={transition:.6}:c1=tri:c2=tri[{next_audio}]"
        ));
        video_label = next_video;
        audio_label = next_audio;
        elapsed += media[index].duration - transition;
    }

    Ok(filters.join(";"))
}

pub(crate) async fn concatenate_videos(inputs: &[PathBuf], output: &Path) -> Result<(), String> {
    if inputs.len() == 1 {
        cancel::run(tokio::fs::copy(&inputs[0], output))
            .await
            .map_err(|_| "Download cancelled".to_string())?
            .map_err(|e| format!("Cannot copy the downloaded Reel: {e}"))?;
        return Ok(());
    }

    let mut media = Vec::with_capacity(inputs.len());
    for input in inputs {
        media.push(probe_reel_media(input).await?);
    }
    let filter = reel_transition_filter(&media)?;

    let mut command = tokio::process::Command::new("ffmpeg");
    command.arg("-y");
    for input in inputs {
        command.arg("-i").arg(input);
    }
    command
        .arg("-filter_complex")
        .arg(filter)
        .args([
            "-map",
            "[vout]",
            "-map",
            "[aout]",
            "-c:v",
            "libx264",
            "-preset",
            "medium",
            "-crf",
            "20",
            "-c:a",
            "aac",
            "-b:a",
            "192k",
            "-movflags",
            "+faststart",
            "-shortest",
        ])
        .arg(output);
    let result = process::run_output(&mut command, None)
        .await
        .map_err(|e| format!("Failed to run ffmpeg: {e}"))?;

    if !result.status.success() {
        let details = String::from_utf8_lossy(&result.stderr)
            .lines()
            .last()
            .unwrap_or("ffmpeg exited with an error")
            .to_string();
        return Err(format!("ffmpeg Reel transition failed: {details}"));
    }

    Ok(())
}

async fn download_instagram_profile_and_send(
    bot: &Bot,
    chat_id: ChatId,
    status_msg_id: MessageId,
    kind: DownloadKind,
    url: &str,
) -> Result<(), String> {
    let username = instagram_profile_username(url)
        .ok_or_else(|| "Cannot determine the Instagram username".to_string())?;
    let include_reels = matches!(
        kind,
        DownloadKind::InstagramProfileReels | DownloadKind::InstagramProfileBoth
    );
    let include_photos = matches!(
        kind,
        DownloadKind::InstagramProfilePhotos | DownloadKind::InstagramProfileBoth
    );
    let work_dir = std::env::temp_dir().join(format!("instagram-profile-{}", Uuid::new_v4()));
    tokio::fs::create_dir(&work_dir)
        .await
        .map_err(|e| format!("Cannot create temporary directory: {e}"))?;

    let result = async {
        bot.edit_message_text(chat_id, status_msg_id, kind.downloading_message())
            .await
            .ok();
        let media =
            gather_instagram_profile_media_urls(username, include_reels, include_photos).await?;
        let downloading_both = matches!(kind, DownloadKind::InstagramProfileBoth);

        if include_reels && media.reels.is_empty() && !downloading_both {
            return Err("No Reels were found on this Instagram profile".into());
        }
        if include_photos && media.posts.is_empty() && !downloading_both {
            return Err(NO_INSTAGRAM_PROFILE_PHOTO_POSTS.into());
        }
        if media.reels.is_empty() && media.posts.is_empty() {
            return Err(EMPTY_INSTAGRAM_PROFILE.into());
        }

        if include_reels && !media.reels.is_empty() {
            let mut videos = Vec::with_capacity(media.reels.len());

            for (index, reel_url) in media.reels.iter().enumerate() {
                bot.edit_message_text(
                    chat_id,
                    status_msg_id,
                    format!("Downloading Reel {}/{}...", index + 1, media.reels.len()),
                )
                .await
                .ok();
                let path = work_dir.join(format!("reel-{index:05}.mp4"));
                download_with_progress(
                    reel_url,
                    &path,
                    DownloadKind::InstagramReel.format_args(),
                    DownloadKind::InstagramReel.metadata_args(),
                    bot,
                    chat_id,
                    status_msg_id,
                )
                .await?;
                videos.push(path);
            }

            bot.edit_message_text(
                chat_id,
                status_msg_id,
                format!("Adding circle transitions to {} Reels...", videos.len()),
            )
            .await
            .ok();
            let output = work_dir.join("reels.mp4");
            concatenate_videos(&videos, &output).await?;

            bot.edit_message_text(chat_id, status_msg_id, "Sending Reels...")
                .await
                .ok();
            send_video(bot, chat_id, DownloadKind::InstagramReel, &output, &format!("{username} reels"), url, None).await?;
        }

        if include_photos && !media.posts.is_empty() {
            let client = reqwest::Client::builder()
                .timeout(Duration::from_secs(120))
                .connect_timeout(Duration::from_secs(10))
                .build()
                .map_err(|e| format!("Cannot create Instagram client: {e}"))?;
            let mut sent_photos = 0_usize;
            let mut last_error = None;
            let mut failed_posts = 0_usize;

            let limit = telegram_upload_limit(bot);
            'posts: for (post_index, post_url) in media.posts.iter().enumerate() {
                bot.edit_message_text(
                    chat_id,
                    status_msg_id,
                    format!(
                        "Reading photo post {}/{}...",
                        post_index + 1,
                        media.posts.len()
                    ),
                )
                .await
                .ok();
                let (shortcode, photo_urls) =
                    match fetch_instagram_post_photo_urls(&client, post_url).await {
                        Ok(post) => post,
                        Err(error) if error == NO_INSTAGRAM_POST_PHOTOS => {
                            log::info!("Instagram profile post {post_url} contains no photos");
                            continue;
                        }
                        Err(error) => {
                            log::warn!("Skipping Instagram profile post {post_url}: {error}");
                            last_error = Some(format!("Post {}: {error}", post_index + 1));
                            failed_posts += 1;
                            continue;
                        }
                    };
                let mut paths = Vec::with_capacity(photo_urls.len());

                for (photo_index, photo_url) in photo_urls.iter().enumerate() {
                    bot.edit_message_text(
                        chat_id,
                        status_msg_id,
                        format!(
                            "Downloading photo {} from post {}/{}...",
                            photo_index + 1,
                            post_index + 1,
                            media.posts.len()
                        ),
                    )
                    .await
                    .ok();
                    let path = work_dir.join(format!(
                        "photo-{post_index:05}-{shortcode}-{photo_index:02}.jpg"
                    ));
                    let item = instagram_post::Item { url: photo_url.clone(), video: false };
                    if let Err(error) = item.download(&client, &path, Some(limit)).await {
                        failed_posts += 1;
                        last_error = Some(format!("Post {}, photo {}: {error}", post_index + 1, photo_index + 1));
                        continue 'posts;
                    }
                    paths.push(path);
                }

                bot.edit_message_text(chat_id, status_msg_id, "Sending photos...")
                    .await
                    .ok();
                if let Err(error) = send_instagram_carousel(
                    bot, chat_id, &paths, &mut sent_photos, post_url, limit,
                ).await {
                    return Err(format!(
                        "Profile stopped at post {}/{} after sending {sent_photos} photos: {error}",
                        post_index + 1, media.posts.len()
                    ));
                }
            }

            if sent_photos == 0 {
                if let Some(error) = last_error {
                    return Err(error);
                }
                if downloading_both {
                    if media.reels.is_empty() {
                        return Err(EMPTY_INSTAGRAM_PROFILE.into());
                    }
                } else {
                    return Err(NO_INSTAGRAM_PROFILE_PHOTO_POSTS.into());
                }
            }
            if failed_posts > 0 {
                return Err(format!(
                    "Profile photo download was incomplete: sent {sent_photos} photos, but {failed_posts} posts could not be processed ({})",
                    last_error.unwrap_or_else(|| "unknown error".into())
                ));
            }
        }

        Ok(())
    }
    .await;

    let _ = tokio::fs::remove_dir_all(&work_dir).await;
    result
}

async fn handle_callback_query(
    bot: Bot,
    q: CallbackQuery,
    queue: DownloadQueue,
    downloads: DownloadStore,
) -> ResponseResult<()> {
    let Some(data) = q.data.as_deref() else {
        return Ok(());
    };
    if let Some(choice) = subtitle_ui::parse_callback(data) {
        return subtitle_ui::handle_callback(&bot, &q, choice, &queue, &downloads).await;
    }
    let Some((kind, id)) = parse_download_callback(data) else {
        return Ok(());
    };

    let menu_name = if kind.is_youtube() {
        "YouTube"
    } else {
        "Instagram profile"
    };

    let Some(message) = q.regular_message() else {
        bot.answer_callback_query(q.id)
            .text(format!(
                "Cannot access this menu message. Send the {menu_name} link again."
            ))
            .show_alert(true)
            .await?;
        return Ok(());
    };
    let chat_id = message.chat.id;
    let mut status_msg_id = message.id;

    let url = {
        let mut downloads = downloads.lock().expect("download store lock poisoned");
        if kind.is_youtube() {
            prune_download_menus(&mut downloads, Instant::now());
            downloads
                .get(id)
                .filter(|menu| menu.chat_id == Some(chat_id))
                .map(|menu| menu.url.clone())
        } else {
            take_download_url(&mut downloads, id, Instant::now())
        }
    };
    let Some(url) = url else {
        bot.answer_callback_query(q.id)
            .text(format!(
                "This download menu expired. Send the {menu_name} link again."
            ))
            .show_alert(true)
            .await?;
        return Ok(());
    };

    let kind = kind.for_menu_url(&url);
    bot.answer_callback_query(q.id.clone()).await?;
    if kind.is_youtube() {
        // Keep the menu so subtitles and media can be downloaded independently.
        status_msg_id = bot
            .send_message(chat_id, kind.downloading_message())
            .await?
            .id;
    } else {
        bot.edit_message_reply_markup(chat_id, status_msg_id)
            .reply_markup(InlineKeyboardMarkup::new(
                Vec::<Vec<InlineKeyboardButton>>::new(),
            ))
            .await
            .ok();
    }

    let result = {
        let _permit = acquire_download_permit(&queue, &bot, chat_id, status_msg_id).await;

        log_callback_download_link(kind.log_kind(), &url, &q).await;

        bot.edit_message_text(chat_id, status_msg_id, kind.downloading_message())
            .await
            .ok();

        download_and_send_media(&bot, chat_id, status_msg_id, kind, &url).await
    };

    if let Err(e) = result {
        if should_restore_instagram_profile_menu(kind, &e) {
            restore_instagram_profile_menu(&bot, chat_id, status_msg_id, &url, &downloads).await?;
            return Ok(());
        }
        if should_show_empty_instagram_profile(kind, &e) {
            bot.edit_message_text(
                chat_id,
                status_msg_id,
                format!("{EMPTY_INSTAGRAM_PROFILE}."),
            )
            .await?;
            return Ok(());
        }

        notify_error(&format!(
            "ERROR fetcher {} download failed: {e} ({url})",
            kind.log_kind()
        ))
        .await;
        bot.edit_message_text(chat_id, status_msg_id, format!("Download failed: {e}"))
            .await?;
    }

    Ok(())
}

async fn handle_message(
    bot: Bot,
    msg: Message,
    queue: DownloadQueue,
    downloads: DownloadStore,
) -> ResponseResult<()> {
    let text = match msg.text() {
        Some(t) => t,
        None => return Ok(()),
    };

    if let Some(user) = msg.from.as_ref() {
        log::info!("Message from user id: {}", user.id);
    }

    let Some(link) = find_download_link(text) else {
        if contains_http_link(text) {
            bot.send_message(
                msg.chat.id,
                "Unsupported link. Supported: Instagram posts, profiles or Reels, X videos, and YouTube videos or Shorts.",
            )
            .await?;
        }
        return Ok(());
    };

    if link.kind.is_youtube() {
        send_youtube_menu(&bot, msg.chat.id, link.url, &downloads, &queue).await?;
        return Ok(());
    }

    if matches!(link.kind, DownloadKind::InstagramProfile) {
        send_instagram_profile_menu(&bot, msg.chat.id, link.url, &downloads).await?;
        return Ok(());
    }

    let status_msg = bot
        .send_message(msg.chat.id, link.kind.downloading_message())
        .await?;

    let result = {
        let _permit = acquire_download_permit(&queue, &bot, msg.chat.id, status_msg.id).await;

        log_download_link(link.kind.log_kind(), link.url, &msg).await;

        bot.edit_message_text(msg.chat.id, status_msg.id, link.kind.downloading_message())
            .await
            .ok();

        download_and_send_media(&bot, msg.chat.id, status_msg.id, link.kind, link.url).await
    };

    if let Err(e) = result {
        notify_error(&format!(
            "ERROR fetcher {} download failed: {e} ({})",
            link.kind.log_kind(),
            link.url
        ))
        .await;
        bot.edit_message_text(msg.chat.id, status_msg.id, format!("Download failed: {e}"))
            .await?;
    }

    Ok(())
}

async fn log_download_link(kind: &str, url: &str, msg: &Message) {
    let user_id = msg
        .from
        .as_ref()
        .map(|user| user.id.0.to_string())
        .unwrap_or_else(|| "unknown".into());
    append_download_log(kind, &user_id, url).await;
}

async fn log_callback_download_link(kind: &str, url: &str, q: &CallbackQuery) {
    append_download_log(&format!("callback_{kind}"), &q.from.id.to_string(), url).await;
}

async fn notify_error(message: &str) {
    let url = match std::env::var("ALERT_URL") {
        Ok(url) if !url.trim().is_empty() => url,
        _ => {
            log::warn!("ALERT_URL is not set; skipping error notification");
            return;
        }
    };

    post_alert(&url, message).await;
}

async fn post_alert(url: &str, message: &str) {
    let (level, summary) = deliver_alert(url, message).await;
    log::log!(level, "{summary}");
}

async fn deliver_alert(url: &str, message: &str) -> (log::Level, String) {
    let body = serde_json::json!({ "msg": message, "url": "" });
    let client = match reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
    {
        Ok(client) => client,
        Err(_) => {
            return (
                log::Level::Warn,
                "Failed to build alert webhook client".into(),
            );
        }
    };

    let result = client.post(url).json(&body).send().await;
    alert_log_summary(result)
}

fn alert_log_summary(result: reqwest::Result<reqwest::Response>) -> (log::Level, String) {
    // Both responses and reqwest errors can carry the secret webhook URL.
    match result {
        Ok(response) if response.status().is_success() => {
            (log::Level::Info, "Error notification delivered".into())
        }
        Ok(response) => (
            log::Level::Warn,
            format!("Alert webhook returned HTTP {}", response.status().as_u16()),
        ),
        Err(_) => (log::Level::Warn, "Failed to send error notification".into()),
    }
}

fn download_log_line(kind: &str, user_id: &str, url: &str) -> String {
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or_default();
    format!("{ts}\t{kind}\tuser={user_id}\t{url}\n")
}

pub(crate) async fn append_download_log(kind: &str, user_id: &str, url: &str) {
    let line = download_log_line(kind, user_id, url);

    let result = tokio::task::spawn_blocking(move || {
        #[cfg(not(test))]
        let path = Path::new("download_links.log");
        // API and Telegram tests must never touch the working directory's history.
        #[cfg(test)]
        let dir = tempfile::tempdir()?;
        #[cfg(test)]
        let path = &dir.path().join("download_links.log");
        write_download_log(path, &line)
    })
    .await;
    match result {
        Ok(Ok(())) => {}
        Ok(Err(e)) => log::warn!("Failed to append download_links.log: {e}"),
        Err(_) => log::warn!("Download log task failed"),
    }
}

fn write_download_log(path: &Path, line: &str) -> std::io::Result<()> {
    use std::io::Write;

    let mut options = std::fs::OpenOptions::new();
    options.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        // Never follow a replacement symlink or block delivery waiting for a FIFO reader.
        options
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_NOCTTY);
    }
    let mut file = options.open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        // Validate and chmod the same descriptor we append to, even across log rotation.
        let metadata = file.metadata()?;
        // SAFETY: geteuid has no preconditions.
        let uid = unsafe { libc::geteuid() };
        if !metadata.is_file() || metadata.nlink() != 1 || metadata.uid() != uid {
            return Err(std::io::Error::other("unsafe download log target"));
        }
        if metadata.mode() & 0o7777 != 0o600 {
            file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
            if file.metadata()?.mode() & 0o7777 != 0o600 {
                return Err(std::io::Error::other(
                    "download log permissions are not private",
                ));
            }
        }
    }
    file.write_all(line.as_bytes())
}

fn cookie_browser() -> &'static str {
    let brave_paths = if cfg!(target_os = "linux") {
        vec![dirs::config_dir().map(|d| d.join("BraveSoftware/Brave-Browser"))]
    } else if cfg!(target_os = "macos") {
        vec![dirs::data_dir().map(|d| d.join("BraveSoftware/Brave-Browser"))]
    } else {
        vec![dirs::data_local_dir().map(|d| d.join("BraveSoftware/Brave-Browser"))]
    };

    for path in brave_paths.into_iter().flatten() {
        if path.exists() {
            return "brave";
        }
    }

    "chrome"
}

pub(crate) fn add_cookie_args(cmd: &mut tokio::process::Command) {
    cmd.env_remove("NODE_APP_INSTANCE")
        .env_remove("NODE_CHANNEL_FD")
        .env_remove("NODE_CHANNEL_SERIALIZATION_MODE");

    if let Some(path) = cookie_file_path() {
        cmd.arg("--cookies").arg(path);
    } else {
        cmd.args(["--cookies-from-browser", cookie_browser()]);
    }
}

pub(crate) fn should_use_cookies(url: &str) -> bool {
    !X_RE.is_match(url)
}

fn cookie_file_path() -> Option<PathBuf> {
    let cwd_path = PathBuf::from("cookies.txt");
    if cwd_path.exists() {
        return std::fs::canonicalize(cwd_path).ok();
    }

    let exe_path = std::env::current_exe().ok()?;
    let exe_dir = exe_path.parent()?;
    let exe_cookie_path = exe_dir.join("cookies.txt");
    if exe_cookie_path.exists() {
        std::fs::canonicalize(exe_cookie_path).ok()
    } else {
        None
    }
}

async fn check_cookies() {
    const CHECK_URL: &str = "https://www.youtube.com/watch?v=Sv5ZZB-M59Q";

    match cookie_file_path() {
        Some(path) => log::info!("Checking yt-dlp cookies from {}", path.display()),
        None => log::info!("Checking yt-dlp cookies from browser: {}", cookie_browser()),
    }

    cookie_refresh::refresh_if_configured().await;
    let result = cookie_refresh::run_output(
        || {
            let mut cmd = tokio::process::Command::new("yt-dlp");
            cmd.args([
                "--print",
                "title",
                "--no-download",
                "--js-runtimes",
                "node",
                "--remote-components",
                "ejs:github",
                "--verbose",
            ]);
            add_cookie_args(&mut cmd);
            cmd.arg("--").arg(CHECK_URL);
            cmd
        },
        true,
        None,
    )
    .await;

    match result {
        Ok(output) if output.status.success() => {
            let title = String::from_utf8_lossy(&output.stdout).trim().to_string();
            log::info!("yt-dlp cookie check OK: {title}");
        }
        Ok(output) => {
            let stderr = String::from_utf8_lossy(&output.stderr);
            for line in stderr.lines().filter(|line| {
                line.contains("JS runtimes")
                    || line.contains("jsc:")
                    || line.contains("cookies")
                    || line.contains("WARNING")
                    || line.contains("ERROR")
            }) {
                log::warn!("yt-dlp cookie check detail: {line}");
            }
            let details = stderr
                .lines()
                .last()
                .unwrap_or("yt-dlp exited with an error");
            log::error!("yt-dlp cookie check failed: {details}");
            notify_error(&format!(
                "ERROR fetcher yt-dlp cookie check failed: {details}"
            ))
            .await;
        }
        Err(e) => {
            log::error!("yt-dlp cookie check failed to run: {e}");
            notify_error(&format!(
                "ERROR fetcher yt-dlp cookie check failed to run: {e}"
            ))
            .await;
        }
    }
}

async fn download_with_progress(
    url: &str,
    output: &Path,
    format_args: &[&str],
    metadata_args: &[&str],
    bot: &Bot,
    chat_id: ChatId,
    msg_id: MessageId,
) -> Result<(), String> {
    let use_cookies = should_use_cookies(url);
    if use_cookies {
        cookie_refresh::refresh_if_configured().await;
    }
    let status = cookie_refresh::run_with_retry(use_cookies, || async {
        let status = download_progress_attempt(
            url,
            output,
            format_args,
            metadata_args,
            bot,
            chat_id,
            msg_id,
        )
        .await?;
        Ok::<_, String>((status, status))
    })
    .await?;
    if !status.success() {
        return Err("yt-dlp exited with an error".into());
    }
    Ok(())
}

/// Abort on cancellation as well as on early errors; a detached stderr reader
/// must never edit a later attempt's progress message.
struct ProgressStderrTask(tokio::task::JoinHandle<()>);
impl Drop for ProgressStderrTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn download_progress_attempt(
    url: &str,
    output: &Path,
    format_args: &[&str],
    metadata_args: &[&str],
    bot: &Bot,
    chat_id: ChatId,
    msg_id: MessageId,
) -> Result<std::process::ExitStatus, String> {
    let mut cmd = tokio::process::Command::new("yt-dlp");
    cmd.args(format_args).args(metadata_args).args([
        "--newline",
        "--js-runtimes",
        "node",
        "--remote-components",
        "ejs:github",
        "-o",
        output.to_str().unwrap(),
    ]);
    // X guest-token extraction works without authentication. Stale browser
    // cookies can instead make its GraphQL endpoint reject the request.
    if should_use_cookies(url) {
        add_cookie_args(&mut cmd);
    }
    cmd.arg("--").arg(url);
    download_progress_command(cmd, bot, chat_id, msg_id).await
}

async fn download_progress_command(
    mut cmd: tokio::process::Command,
    bot: &Bot,
    chat_id: ChatId,
    msg_id: MessageId,
) -> Result<std::process::ExitStatus, String> {
    cmd.stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());

    let mut child =
        process::GroupedChild::spawn(&mut cmd).map_err(|e| format!("Failed to run yt-dlp: {e}"))?;

    let extract_notified = Arc::new(AtomicBool::new(false));

    let stderr = child.take_stderr().unwrap();
    let stderr_bot = bot.clone();
    let stderr_extract_notified = Arc::clone(&extract_notified);
    let mut stderr_task = ProgressStderrTask(tokio::spawn(async move {
        let mut reader = BufReader::new(stderr).lines();
        while let Ok(Some(line)) = reader.next_line().await {
            log::warn!("[yt-dlp stderr] {}", line);
            if line.contains("[ExtractAudio]")
                && !stderr_extract_notified.swap(true, Ordering::Relaxed)
            {
                stderr_bot
                    .edit_message_text(chat_id, msg_id, "Extracting audio...")
                    .await
                    .ok();
            }
        }
    }));

    let stdout = child.take_stdout().unwrap();
    let mut reader = BufReader::new(stdout).lines();

    let progress_re = Regex::new(r"\[download\]\s+(\d+\.?\d*%\s+.*)").unwrap();
    let extract_re = Regex::new(r"\[(?:ExtractAudio|ffmpeg)\]\s+(.+)$").unwrap();
    let mut last_update = Instant::now();
    let mut last_text = String::new();
    let update_interval = Duration::from_secs(3);

    loop {
        let line = tokio::select! {
            biased;
            _ = cancel::cancelled() => {
                child.terminate().await;
                stderr_task.0.abort();
                return Err("yt-dlp cancelled".into());
            }
            line = reader.next_line() => line,
        };
        let Ok(Some(line)) = line else {
            break;
        };
        log::info!("[yt-dlp] {}", line);
        if let Some(caps) = progress_re.captures(&line) {
            let progress = caps.get(1).unwrap().as_str().to_string();
            if last_update.elapsed() >= update_interval && progress != last_text {
                let display = format!("Downloading...\n{progress}");
                bot.edit_message_text(chat_id, msg_id, &display).await.ok();
                last_text = progress;
                last_update = Instant::now();
            }
        } else if let Some(caps) = extract_re.captures(&line) {
            let text = caps.get(1).unwrap().as_str().to_string();
            if line.contains("[ExtractAudio]") && !extract_notified.swap(true, Ordering::Relaxed) {
                bot.edit_message_text(chat_id, msg_id, "Extracting audio...")
                    .await
                    .ok();
                last_text = text;
                last_update = Instant::now();
            } else if last_update.elapsed() >= update_interval && text != last_text {
                let display = format!("Converting...\n{text}");
                bot.edit_message_text(chat_id, msg_id, &display).await.ok();
                last_text = text;
                last_update = Instant::now();
            }
        }
    }

    let status = child
        .wait()
        .await
        .map_err(|e| format!("yt-dlp error: {e}"))?;

    // Drain normal stderr, but do not let a stalled Telegram edit (or inherited
    // pipe) keep the task alive into a retry. Await abort before another attempt.
    if tokio::time::timeout(Duration::from_secs(2), &mut stderr_task.0)
        .await
        .is_err()
    {
        stderr_task.0.abort();
        let _ = (&mut stderr_task.0).await;
    }
    Ok(status)
}

async fn fetch_metadata_field(url: &str, field: &str) -> Option<String> {
    let use_cookies = should_use_cookies(url);
    if use_cookies {
        cookie_refresh::refresh_if_configured().await;
    }
    let output = cookie_refresh::run_output(
        || {
            let mut cmd = tokio::process::Command::new("yt-dlp");
            cmd.args([
                "--print",
                field,
                "--no-download",
                "--js-runtimes",
                "node",
                "--remote-components",
                "ejs:github",
            ]);
            if use_cookies {
                add_cookie_args(&mut cmd);
            }
            cmd.arg("--").arg(url);
            cmd
        },
        use_cookies,
        None,
    )
    .await
    .ok()?;
    if !output.status.success() {
        return None;
    }
    let title = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if title.is_empty() {
        None
    } else {
        Some(title)
    }
}

const MAX_CLOUD_UPLOAD_SIZE: u64 = 49 * 1024 * 1024;
const MAX_LOCAL_UPLOAD_SIZE: u64 = 2_000_000_000;
const MAX_VIDEO_THUMBNAIL_SIZE: u64 = 200_000;

fn is_local_bot_api_url(api_url: &reqwest::Url) -> bool {
    api_url.host_str() != Some("api.telegram.org")
}

fn telegram_upload_limit(bot: &Bot) -> u64 {
    if is_local_bot_api_url(&bot.api_url()) {
        MAX_LOCAL_UPLOAD_SIZE
    } else {
        MAX_CLOUD_UPLOAD_SIZE
    }
}

fn is_request_entity_too_large(error: &teloxide::RequestError) -> bool {
    matches!(
        error,
        teloxide::RequestError::Api(teloxide::ApiError::RequestEntityTooLarge)
    )
}

async fn send_video_with_document_fallback(
    bot: &Bot,
    chat_id: ChatId,
    kind: DownloadKind,
    path: &Path,
    file_name: String,
    caption: &str,
) -> Result<(), teloxide::RequestError> {
    let video = InputFile::file(path).file_name(file_name.clone());
    let previews = generate_video_previews(path).await;
    let mut request = bot
        .send_video(chat_id, video)
        .caption(caption)
        .supports_streaming(true);
    // Telegram may report VP9 as a zero-duration 320x320 video. Probe the
    // actual upload so split files get their own duration.
    if kind.preserves_vp9() {
        match probe_reel_media(path).await {
            Ok(info) => {
                request = request
                    .width(info.width as u32)
                    .height(info.height as u32)
                    .duration(info.duration.ceil() as u32);
            }
            Err(error) => log::warn!("Could not set video upload metadata: {error}"),
        }
    }
    if let Some((thumbnail, cover)) = previews {
        request = request
            .thumbnail(InputFile::memory(thumbnail).file_name("thumbnail.jpg"))
            .cover(InputFile::memory(cover).file_name("cover.jpg"));
    }
    let result = request.await;

    match result {
        Ok(_) => Ok(()),
        Err(error) if is_request_entity_too_large(&error) => {
            log::info!("Telegram rejected video upload as too large; retrying as document");
            let document = InputFile::file(path).file_name(file_name);
            bot.send_document(chat_id, document)
                .caption(caption)
                .await
                .map(|_| ())
        }
        Err(error) => Err(error),
    }
}

async fn probe_stream_codec(path: &Path, stream: &str) -> Result<Option<String>, String> {
    let mut command = tokio::process::Command::new("ffprobe");
    command
        .args([
            "-v",
            "error",
            "-select_streams",
            stream,
            "-show_entries",
            "stream=codec_name",
            "-of",
            "default=noprint_wrappers=1:nokey=1",
        ])
        .arg(path);
    let output = process::run_output(&mut command, None)
        .await
        .map_err(|e| format!("Failed to run ffprobe: {e}"))?;

    if !output.status.success() {
        let details = String::from_utf8_lossy(&output.stderr)
            .lines()
            .last()
            .unwrap_or("ffprobe exited with an error")
            .to_string();
        return Err(format!("Cannot inspect downloaded video: {details}"));
    }

    let codec = String::from_utf8_lossy(&output.stdout).trim().to_string();
    Ok((!codec.is_empty()).then_some(codec))
}

pub(crate) async fn prepare_video_for_telegram(
    path: &Path,
    kind: DownloadKind,
) -> Result<PathBuf, String> {
    let video_codec = probe_stream_codec(path, "v:0")
        .await?
        .ok_or_else(|| "Downloaded file has no video stream".to_string())?;
    let audio_codec = probe_stream_codec(path, "a:0").await?;
    let output = path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(format!("telegram-{}.mp4", Uuid::new_v4()));

    let copy_video = video_codec == "h264" || (video_codec == "vp9" && kind.preserves_vp9());
    let mut cmd = tokio::process::Command::new("ffmpeg");
    cmd.args(["-y", "-i"])
        .arg(path)
        .args(["-map", "0:v:0", "-map", "0:a?", "-c:v"])
        .arg(if copy_video { "copy" } else { "libx264" });
    if !copy_video {
        cmd.args([
            "-preset",
            "medium",
            "-crf",
            "23",
            "-vf",
            "scale=trunc(iw/2)*2:trunc(ih/2)*2,format=yuv420p",
        ]);
    }
    if audio_codec.as_deref().is_some_and(|codec| codec != "aac") {
        cmd.args(["-c:a", "aac", "-b:a", "128k"]);
    } else {
        cmd.args(["-c:a", "copy"]);
    }
    cmd.args(["-movflags", "+faststart"]).arg(&output);
    let result = process::run_output(&mut cmd, None)
        .await
        .map_err(|e| format!("Failed to run ffmpeg: {e}"))?;

    if !result.status.success() {
        let _ = tokio::fs::remove_file(&output).await;
        let details = String::from_utf8_lossy(&result.stderr)
            .lines()
            .last()
            .unwrap_or("ffmpeg exited with an error")
            .to_string();
        return Err(format!(
            "Cannot prepare Telegram-compatible video: {details}"
        ));
    }

    log::info!(
        "Prepared MP4 for Telegram (video={video_codec}, audio={})",
        audio_codec.as_deref().unwrap_or("none")
    );
    Ok(output)
}

async fn generate_video_previews(path: &Path) -> Option<(Vec<u8>, Vec<u8>)> {
    let dir = tempfile::tempdir().ok()?;
    let thumbnail = dir.path().join("thumbnail.jpg");
    let cover = dir.path().join("cover.jpg");
    // Downscale before buffering frames for selection. Both JPEGs show the
    // same frame, but only the thumbnail must fit Telegram's 320px limit.
    let mut command = tokio::process::Command::new("ffmpeg");
    command.args(["-v", "error", "-i"]).arg(path).args([
        "-filter_complex",
        concat!(
            "[0:v:0]scale='min(iw,1280)':'min(ih,1280)':force_original_aspect_ratio=decrease:flags=lanczos,",
            "thumbnail=30,split[cover][small];",
            "[small]scale='min(iw,320)':'min(ih,320)':force_original_aspect_ratio=decrease:flags=lanczos[thumb]",
        ),
    ]);
    for (stream, output) in [("[cover]", &cover), ("[thumb]", &thumbnail)] {
        command
            .args([
                "-map",
                stream,
                "-frames:v",
                "1",
                "-q:v",
                "2",
                "-update",
                "1",
            ])
            .arg(output);
    }
    match process::run_output(&mut command, None).await {
        Ok(output) if output.status.success() => {}
        Ok(output) => {
            log::warn!(
                "Could not generate video previews: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            return None;
        }
        Err(error) => {
            log::warn!("Could not run ffmpeg for video previews: {error}");
            return None;
        }
    }
    let thumb = tokio::fs::read(thumbnail).await.ok()?;
    let cover = tokio::fs::read(cover).await.ok()?;
    if thumb.is_empty() || thumb.len() as u64 >= MAX_VIDEO_THUMBNAIL_SIZE || cover.is_empty() {
        log::warn!("Invalid video preview size");
        return None;
    }
    Some((thumb, cover))
}

async fn send_audio(
    bot: &Bot,
    chat_id: ChatId,
    path: &Path,
    title: &str,
    channel: Option<&str>,
    url: &str,
) -> Result<(), String> {
    let metadata = tokio::fs::metadata(path)
        .await
        .map_err(|e| format!("Cannot read downloaded file: {e}"))?;

    if metadata.len() <= MAX_CLOUD_UPLOAD_SIZE {
        let file = InputFile::file(path).file_name(format!("{title}.mp3"));
        let caption = media_caption(channel, url);
        let mut request = bot.send_audio(chat_id, file).title(title).caption(caption);
        if let Some(channel) = channel {
            request = request.performer(channel);
        }
        request
            .await
            .map_err(|e| format!("Telegram API error: {e}"))?;
        return Ok(());
    }

    let upload_limit = telegram_upload_limit(bot);
    if metadata.len() <= upload_limit {
        log::info!(
            "Sending oversized audio as document ({:.1}MB)",
            metadata.len() as f64 / 1024.0 / 1024.0
        );
        let file = InputFile::file(path).file_name(format!("{title}.mp3"));
        let request = bot
            .send_document(chat_id, file)
            .caption(media_caption(channel, url));
        request
            .await
            .map_err(|e| format!("Telegram API error sending document: {e}"))?;
        return Ok(());
    }

    let (_segments, chunks) = split_media(path, "mp3", upload_limit).await?;
    for (i, chunk) in chunks.iter().enumerate() {
        log::info!("Sending audio chunk {}/{}", i + 1, chunks.len());
        let label = if chunks.len() > 1 {
            format!("{title} (part {})", i + 1)
        } else {
            title.to_string()
        };
        let file = InputFile::file(chunk).file_name(format!("{label}.mp3"));
        let request = bot
            .send_document(chat_id, file)
            .caption(media_caption(channel, url));
        request
            .await
            .map_err(|e| format!("Telegram API error on document chunk {}: {e}", i + 1))?;
    }

    Ok(())
}

fn media_caption(context: Option<&str>, url: &str) -> String {
    match context.map(str::trim).filter(|context| !context.is_empty()) {
        Some(context) => format!("{context}\n{url}"),
        None => url.to_string(),
    }
}

async fn send_video(
    bot: &Bot,
    chat_id: ChatId,
    kind: DownloadKind,
    path: &Path,
    title: &str,
    url: &str,
    status_msg_id: Option<MessageId>,
) -> Result<(), String> {
    if let Some(msg_id) = status_msg_id {
        let status = if kind.preserves_vp9() {
            "Preparing video…"
        } else {
            "Converting…"
        };
        bot.edit_message_text(chat_id, msg_id, status).await.ok();
    }
    log::info!("Preparing video for Telegram: {}", path.display());
    let prepared = prepare_video_for_telegram(path, kind).await?;
    if let Some(msg_id) = status_msg_id {
        bot.edit_message_text(chat_id, msg_id, "Sending video...")
            .await
            .ok();
    }
    let result = send_prepared_video(bot, chat_id, kind, &prepared, title, url).await;
    let _ = tokio::fs::remove_file(prepared).await;
    result
}

async fn send_prepared_video(
    bot: &Bot,
    chat_id: ChatId,
    kind: DownloadKind,
    path: &Path,
    title: &str,
    url: &str,
) -> Result<(), String> {
    let metadata = tokio::fs::metadata(path)
        .await
        .map_err(|e| format!("Cannot read prepared video: {e}"))?;
    let upload_limit = telegram_upload_limit(bot);

    if metadata.len() <= upload_limit {
        log::info!(
            "Sending streamable video with preview ({:.1}MB)",
            metadata.len() as f64 / 1024.0 / 1024.0
        );
        send_video_with_document_fallback(bot, chat_id, kind, path, format!("{title}.mp4"), url)
            .await
            .map_err(|error| format!("Telegram API error sending video: {error}"))?;
        return Ok(());
    }

    let (_segments, chunks) = split_media(path, "mp4", upload_limit).await?;
    for (i, chunk) in chunks.iter().enumerate() {
        log::info!("Sending video chunk {}/{}", i + 1, chunks.len());
        let label = if chunks.len() > 1 {
            format!("{title} (part {})", i + 1)
        } else {
            title.to_string()
        };
        send_video_with_document_fallback(bot, chat_id, kind, chunk, format!("{label}.mp4"), url)
            .await
            .map_err(|error| format!("Telegram API error on video chunk {}: {error}", i + 1))?;
    }
    Ok(())
}

// Keep the directory guard alive through the last upload. Dropping it also
// removes partial segments on encoder failure, send errors or cancellation.
async fn split_media(
    path: &Path,
    ext: &str,
    max_size: u64,
) -> Result<(tempfile::TempDir, Vec<PathBuf>), String> {
    let file_size = tokio::fs::metadata(path)
        .await
        .map_err(|e| format!("Cannot read file: {e}"))?
        .len();

    let num_chunks = chunk_count(file_size, max_size);

    // Get total duration via ffprobe
    let mut probe_command = tokio::process::Command::new("ffprobe");
    probe_command.args([
        "-v",
        "error",
        "-show_entries",
        "format=duration",
        "-of",
        "default=noprint_wrappers=1:nokey=1",
        path.to_str().unwrap(),
    ]);
    let probe = process::run_output(&mut probe_command, None)
        .await
        .map_err(|e| format!("Failed to run ffprobe: {e}"))?;

    let duration_str = String::from_utf8_lossy(&probe.stdout).trim().to_string();
    let total_duration: f64 = duration_str
        .parse()
        .map_err(|_| format!("Failed to parse duration: {duration_str}"))?;

    let chunk_duration = total_duration / num_chunks as f64;
    let segments = tempfile::Builder::new()
        .prefix("fetcher-split-")
        .tempdir_in(path.parent().unwrap())
        .map_err(|e| format!("Cannot create segment directory: {e}"))?;
    let dir = segments.path();
    let pattern = dir.join(format!("part-%03d.{ext}"));

    log::info!(
        "Splitting {:.1}MB file into {} chunks of ~{:.0}s each",
        file_size as f64 / 1024.0 / 1024.0,
        num_chunks,
        chunk_duration
    );

    let mut split_command = tokio::process::Command::new("ffmpeg");
    split_command.args([
        "-i",
        path.to_str().unwrap(),
        "-f",
        "segment",
        "-segment_time",
        &format!("{chunk_duration:.2}"),
        "-c",
        "copy",
        "-reset_timestamps",
        "1",
    ]);
    if ext == "mp4" {
        split_command.args(["-segment_format_options", "movflags=+faststart"]);
    }
    split_command.arg(&pattern);
    let status = process::run_status(&mut split_command)
        .await
        .map_err(|e| format!("Failed to run ffmpeg: {e}"))?;

    if !status.success() {
        return Err("ffmpeg split failed".into());
    }

    // Collect generated chunk files
    let mut chunks = Vec::new();
    for i in 0u32.. {
        let chunk_path = dir.join(format!("part-{i:03}.{ext}"));
        if chunk_path.exists() {
            chunks.push(chunk_path);
        } else {
            break;
        }
    }

    if chunks.is_empty() {
        return Err("No chunks produced by ffmpeg".into());
    }

    validate_chunk_sizes(&chunks, max_size).await?;
    Ok((segments, chunks))
}

fn chunk_count(file_size: u64, max_size: u64) -> u64 {
    file_size.div_ceil(max_size).max(1)
}

async fn validate_chunk_sizes(chunks: &[PathBuf], max_size: u64) -> Result<(), String> {
    for chunk in chunks {
        let size = tokio::fs::metadata(chunk)
            .await
            .map_err(|e| format!("Cannot read split chunk {}: {e}", chunk.display()))?
            .len();

        if size > max_size {
            return Err(format!(
                "Split chunk {} is too large ({:.1}MB)",
                chunk.display(),
                size as f64 / 1024.0 / 1024.0
            ));
        }
    }

    Ok(())
}

#[cfg(test)]
mod media_status_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    mod download_log {
        use super::*;
        use std::fs;
        use std::os::unix::fs::{symlink, PermissionsExt};

        fn mode(path: &Path) -> u32 {
            fs::metadata(path).unwrap().permissions().mode() & 0o7777
        }

        #[test]
        fn creates_private_log_and_repairs_existing_history_before_append() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("download_links.log");
            let telegram = download_log_line("callback_audio", "42", "https://example.invalid/a");
            let api = download_log_line("video", "api", "https://example.invalid/b");
            write_download_log(&path, &telegram).unwrap();
            assert_eq!(mode(&path), 0o600);

            fs::set_permissions(&path, fs::Permissions::from_mode(0o664)).unwrap();
            write_download_log(&path, &api).unwrap();
            assert_eq!(mode(&path), 0o600);
            let history = fs::read_to_string(path).unwrap();
            assert_eq!(history, telegram + &api);
            let fields: Vec<_> = history
                .lines()
                .map(|line| {
                    let (timestamp, rest) = line.split_once('\t').unwrap();
                    timestamp.parse::<u64>().unwrap();
                    rest
                })
                .collect();
            assert_eq!(
                fields,
                [
                    "callback_audio\tuser=42\thttps://example.invalid/a",
                    "video\tuser=api\thttps://example.invalid/b",
                ]
            );
        }

        #[test]
        fn rejects_linked_targets_without_chmod_or_append() {
            let dir = tempfile::tempdir().unwrap();
            let target = dir.path().join("unrelated");
            let path = dir.path().join("download_links.log");
            fs::write(&target, "dummy").unwrap();
            fs::set_permissions(&target, fs::Permissions::from_mode(0o664)).unwrap();
            symlink(&target, &path).unwrap();
            assert!(write_download_log(&path, "entry").is_err());
            fs::remove_file(&path).unwrap();
            fs::hard_link(&target, &path).unwrap();
            assert!(write_download_log(&path, "entry").is_err());
            assert_eq!(mode(&target), 0o664);
            assert_eq!(fs::read_to_string(target).unwrap(), "dummy");
        }

        #[test]
        fn dangling_symlink_does_not_create_target() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("download_links.log");
            let missing = dir.path().join("missing");
            symlink(&missing, &path).unwrap();
            assert!(write_download_log(&path, "entry").is_err());
            assert!(!missing.exists());
        }
    }

    #[test]
    fn alert_logs_omit_webhook_url_on_success_and_http_failure() {
        use reqwest::ResponseBuilderExt;

        for (status, level, summary) in [
            (204, log::Level::Info, "Error notification delivered"),
            (503, log::Level::Warn, "Alert webhook returned HTTP 503"),
        ] {
            let response = axum::http::Response::builder()
                .status(status)
                .url("https://example.invalid/secret-webhook".parse().unwrap())
                .body("")
                .unwrap();
            assert_eq!(
                alert_log_summary(Ok(response.into())),
                (level, summary.into())
            );
        }
    }

    #[test]
    fn alert_logs_omit_url_embedded_in_request_error() {
        let error = reqwest::Client::new()
            .post("invalid URL")
            .build()
            .unwrap_err()
            .with_url("https://example.invalid/secret-webhook".parse().unwrap());
        assert!(error.to_string().contains("secret-webhook"));
        assert_eq!(
            alert_log_summary(Err(error)),
            (log::Level::Warn, "Failed to send error notification".into())
        );
    }

    #[test]
    fn finds_instagram_profile_link() {
        let link = find_download_link("https://www.instagram.com/kolka_elf")
            .expect("Instagram profile link should be detected");

        assert!(matches!(link.kind, DownloadKind::InstagramProfile));
        assert_eq!(link.url, "https://www.instagram.com/kolka_elf");
        assert_eq!(instagram_profile_username(link.url), Some("kolka_elf"));
    }

    #[test]
    fn finds_username_prefixed_instagram_reel_link() {
        let link = find_download_link("https://www.instagram.com/kolka_elf/reel/DbHN_ovssLw/")
            .expect("username-prefixed Instagram reel link should be detected");

        assert!(matches!(link.kind, DownloadKind::InstagramReel));
        assert_eq!(
            link.url,
            "https://www.instagram.com/kolka_elf/reel/DbHN_ovssLw/"
        );
        assert_eq!(instagram_reel_shortcode(link.url), Some("DbHN_ovssLw"));
        assert_eq!(
            instagram_reel_shortcode("https://www.instagram.com/reels/DbHN_ovssLw/"),
            Some("DbHN_ovssLw")
        );
    }

    #[test]
    fn finds_instagram_photo_post_with_share_query() {
        let link =
            find_download_link("https://www.instagram.com/p/Dc8rXEpmoDK/?stkn=Z2w2aTdwcGpqdmpv")
                .expect("Instagram post link should be detected");

        assert!(matches!(link.kind, DownloadKind::InstagramPost));
        assert_eq!(instagram_post_shortcode(link.url), Some("Dc8rXEpmoDK"));
        assert_eq!(
            link.url,
            "https://www.instagram.com/p/Dc8rXEpmoDK/?stkn=Z2w2aTdwcGpqdmpv"
        );
    }

    #[test]
    fn extracts_ordered_largest_photos_from_instagram_carousel_payload() {
        let post = serde_json::json!({
            "shortcode": "POST123",
            "edge_sidecar_to_children": {
                "edges": [
                    {"node": {
                        "is_video": false,
                        "display_url": "https://cdn.example/fallback-1.jpg",
                        "display_resources": [
                            {"src": "https://cdn.example/small-1.jpg", "config_width": 320, "config_height": 320},
                            {"src": "https://cdn.example/large-1.jpg", "config_width": 1080, "config_height": 1440}
                        ]
                    }},
                    {"node": {
                        "is_video": true,
                        "display_url": "https://cdn.example/video-cover.jpg"
                    }},
                    {"node": {
                        "is_video": false,
                        "display_url": "https://cdn.example/photo-2.jpg"
                    }}
                ]
            }
        });
        let payload = serde_json::json!({"define": [["PostData", [], post.to_string(), 1]]});
        let html = format!("<script>s.handle({payload});</script>");

        assert_eq!(
            extract_instagram_post_photo_urls(&html, "POST123"),
            vec![
                "https://cdn.example/large-1.jpg",
                "https://cdn.example/photo-2.jpg"
            ]
        );
    }

    #[test]
    fn extracts_single_instagram_photo() {
        let payload = serde_json::json!({
            "shortcode": "SINGLE123",
            "is_video": false,
            "display_resources": [
                {"src": "https://cdn.example/single.jpg", "config_width": 1080, "config_height": 1350}
            ]
        });
        let html = format!("<script>s.handle({payload});</script>");

        assert_eq!(
            extract_instagram_post_photo_urls(&html, "SINGLE123"),
            vec!["https://cdn.example/single.jpg"]
        );
    }

    #[test]
    fn yt_dlp_photo_uses_best_thumbnail_even_without_dimensions() {
        let info = serde_json::json!({"id": "PHOTO", "formats": [], "thumbnails": [
            {"url": "https://cdn.example/small.jpg"},
            {"url": "https://cdn.example/original.jpg"}
        ]});
        assert_eq!(
            instagram_photo_from_yt_dlp(&info, "PHOTO"),
            Some("https://cdn.example/original.jpg".into())
        );
        assert!(instagram_photo_from_yt_dlp(&info, "OTHER").is_none());
        let info = serde_json::json!({"id": "PHOTO", "thumbnails": [
            {"url": "https://cdn.example/full.jpg", "width": 1088, "height": 1440},
            {"url": "https://cdn.example/small.jpg", "width": 150, "height": 150},
            {"url": "file:///etc/passwd"}
        ]});
        assert_eq!(
            instagram_photo_from_yt_dlp(&info, "PHOTO"),
            Some("https://cdn.example/full.jpg".into())
        );
    }

    #[test]
    fn yt_dlp_video_and_playlist_thumbnails_are_not_photos() {
        for extra in [
            serde_json::json!({"formats": [{"url": "https://cdn.example/video.mp4"}]}),
            serde_json::json!({"url": "https://cdn.example/video.mp4"}),
            serde_json::json!({"duration": 12.0}),
            serde_json::json!({"entries": []}),
        ] {
            let mut info = serde_json::json!({"id": "PHOTO", "thumbnails": [{"url": "https://cdn.example/cover.jpg"}]});
            info.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            assert!(instagram_photo_from_yt_dlp(&info, "PHOTO").is_none());
        }
    }

    #[tokio::test]
    #[ignore = "requires live Instagram access and yt-dlp"]
    async fn live_yt_dlp_single_instagram_photo() {
        let photo = fetch_instagram_photo_with_yt_dlp(
            "https://www.instagram.com/p/Dfgv53mT_8K/?obrf=MXN2cHI1Z2RocDRxYw==",
            "Dfgv53mT_8K",
        )
        .await
        .expect("yt-dlp should extract the original photo");
        let response = reqwest::Client::new()
            .get(photo)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        assert!(response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("image/"));
        assert!(!response.bytes().await.unwrap().is_empty());
    }

    #[test]
    fn finds_single_photo_post_with_obrf_share_query() {
        let url = "https://www.instagram.com/p/Dfgv53mT_8K/?obrf=MXN2cHI1Z2RocDRxYw==";
        let link = find_download_link(url).expect("photo post should be detected");
        assert!(matches!(link.kind, DownloadKind::InstagramPost));
        assert_eq!(link.url, url);
        assert_eq!(instagram_post_shortcode(link.url), Some("Dfgv53mT_8K"));
    }

    #[test]
    fn extracts_single_photo_from_modern_relay_script() {
        let post = serde_json::json!({
            "code": "Dfgv53mT_8K",
            "media_type": 1,
            "image_versions2": {"candidates": [
                {"url": "https://cdn.example/small.jpg", "width": 320, "height": 400},
                {"url": "https://cdn.example/full.jpg?a=1&b=2", "width": 1080, "height": 1350}
            ]}
        });
        let payload = serde_json::json!({"data": {"items": [post, {
            "code": "UNRELATED", "media_type": 1,
            "display_url": "https://cdn.example/unrelated.jpg"
        }]}});
        let html = format!("<script type=\"application/json\" data-sjs>{payload}</script>");
        assert_eq!(
            extract_instagram_post_photo_urls(&html, "Dfgv53mT_8K"),
            vec!["https://cdn.example/full.jpg?a=1&b=2"]
        );
    }

    #[test]
    fn modern_carousel_skips_video_covers_and_deduplicates_photos() {
        let photo = serde_json::json!({"media_type": 1, "image_versions2": {
            "candidates": [{"url": "https://cdn.example/photo.jpg", "width": 1080, "height": 1080}]
        }});
        let post = serde_json::json!({
            "code": "CAROUSEL", "media_type": 8,
            "display_url": "https://cdn.example/cover.jpg",
            "carousel_media": [
                {"media_type": 2, "display_url": "https://cdn.example/video.jpg"},
                photo,
                {"media_type": 1, "display_url": "https://cdn.example/second.jpg"}
            ]
        });
        let html = format!(
            "<script>s.handle({post});</script><script type='application/json'>{post}</script>"
        );
        assert_eq!(
            extract_instagram_post_photo_urls(&html, "CAROUSEL"),
            vec![
                "https://cdn.example/photo.jpg",
                "https://cdn.example/second.jpg"
            ]
        );
    }

    #[test]
    fn video_only_post_does_not_return_thumbnail() {
        for post in [
            serde_json::json!({"code": "VIDEO", "media_type": 2, "display_url": "cover.jpg"}),
            serde_json::json!({"shortcode": "VIDEO", "is_video": true, "display_url": "cover.jpg"}),
            serde_json::json!({"code": "VIDEO", "video_versions": [{"url": "video.mp4"}], "display_url": "cover.jpg"}),
        ] {
            let html = format!("<script type='application/json'>{post}</script>");
            assert!(extract_instagram_post_photo_urls(&html, "VIDEO").is_empty());
        }
    }

    #[test]
    fn instagram_reel_route_is_not_treated_as_a_profile() {
        assert!(find_download_link("https://www.instagram.com/reel/").is_none());
    }

    #[test]
    fn finds_x_video_status_link() {
        let link = find_download_link(
            "watch https://x.com/example_user/status/1800000000000000000?s=46&t=test",
        )
        .expect("x.com status link should be detected");

        assert!(matches!(link.kind, DownloadKind::XVideo));
        assert_eq!(
            link.url,
            "https://x.com/example_user/status/1800000000000000000?s=46&t=test"
        );
    }

    #[test]
    fn x_video_download_args_concat_playlist_entries() {
        assert_eq!(
            DownloadKind::XVideo.format_args(),
            &[
                "-f",
                "best[ext=mp4][height<=720]/best[height<=720]/mp4",
                "--concat-playlist",
                "always"
            ]
        );
    }

    #[test]
    fn instagram_reels_prefer_portrait_vp9_with_audio_and_keep_mp4_fallback() {
        let args = DownloadKind::InstagramReel.format_args();
        assert_eq!(args[0], "-f");
        assert_eq!(&args[2..], &["--merge-output-format", "mp4"]);
        let portrait = "[width=1080][height=1920][vcodec~='^vp0?9']";
        assert_eq!(
            args[1],
            format!("bv{portrait}+ba/b{portrait}/b[ext=mp4]/bv{portrait}")
        );
    }

    #[test]
    fn x_video_uses_guest_token_instead_of_cookies() {
        assert!(!should_use_cookies(
            "https://x.com/vtchakarova/status/2075991968006439402"
        ));
        assert!(should_use_cookies(
            "https://www.youtube.com/watch?v=Sv5ZZB-M59Q"
        ));
    }

    #[test]
    fn youtube_video_prefers_h264_aac_with_fallback() {
        let kind = DownloadKind::YouTubeVideo;
        assert_eq!(
            kind.format_args(),
            &[
                "-f",
                "bestvideo[vcodec^=avc1]+bestaudio[acodec^=mp4a]/best[vcodec^=avc1][acodec^=mp4a]/bestvideo[vcodec^=avc1]+bestaudio/bestvideo+bestaudio/best",
                "--merge-output-format",
                "mp4"
            ]
        );
    }

    #[test]
    fn youtube_menu_preserves_shorts_video_policy_only_for_video() {
        let short = "https://www.youtube.com/shorts/UmKnWP6WSOA";
        let (video, _) = parse_youtube_download_callback("ytv:test").unwrap();
        let kind = video.for_menu_url(short);
        assert!(matches!(kind, DownloadKind::YouTubeShort));
        let args = kind.format_args();
        assert!(args[1].starts_with("bv[vcodec~='^vp0?9']+ba[acodec^=mp4a]/"));
        assert!(args[1].contains("bv[vcodec^=avc1]"));
        assert!(args.contains(&"res,proto"));
        assert!(matches!(
            video.for_menu_url("https://youtube.com/watch?v=UmKnWP6WSOA"),
            DownloadKind::YouTubeVideo
        ));
        assert!(matches!(
            DownloadKind::YouTubeAudio.for_menu_url(short),
            DownloadKind::YouTubeAudio
        ));
    }

    #[test]
    fn youtube_download_args_embed_channel_as_artist_metadata() {
        assert_eq!(
            DownloadKind::YouTubeVideo.metadata_args(),
            &["--embed-metadata", "--parse-metadata", "channel:artist"]
        );
        assert_eq!(
            DownloadKind::YouTubeAudio.metadata_args(),
            &["--embed-metadata", "--parse-metadata", "channel:artist"]
        );
        assert!(DownloadKind::InstagramReel.metadata_args().is_empty());
        assert!(DownloadKind::XVideo.metadata_args().is_empty());
    }

    #[test]
    fn youtube_audio_uses_channel_as_audio_caption() {
        assert_eq!(DownloadKind::YouTubeAudio.caption_field(), Some("channel"));
        assert_eq!(DownloadKind::YouTubeVideo.caption_field(), None);
        assert_eq!(DownloadKind::InstagramReel.caption_field(), None);
    }

    #[test]
    fn media_caption_keeps_the_submitted_link() {
        let url = "https://youtu.be/Sv5ZZB-M59Q";

        assert_eq!(media_caption(None, url), url);
        assert_eq!(
            media_caption(Some("Example channel"), url),
            format!("Example channel\n{url}")
        );
        assert_eq!(media_caption(Some("  "), url), url);
    }

    #[test]
    fn builds_circleopen_reel_transitions_with_matching_audio_fades() {
        let filter = reel_transition_filter(&[
            ReelMediaInfo {
                duration: 10.0,
                width: 1080,
                height: 1920,
                has_audio: true,
            },
            ReelMediaInfo {
                duration: 6.0,
                width: 720,
                height: 1280,
                has_audio: false,
            },
            ReelMediaInfo {
                duration: 8.0,
                width: 1080,
                height: 1920,
                has_audio: true,
            },
        ])
        .unwrap();

        assert!(filter.contains("xfade=transition=circleopen:duration=0.500000:offset=9.500000"));
        assert!(filter.contains("xfade=transition=circleopen:duration=0.500000:offset=15.000000"));
        assert!(filter.contains("anullsrc=r=48000:cl=stereo:d=6.000000"));
        assert!(filter.contains("acrossfade=d=0.500000:c1=tri:c2=tri[aout]"));
        assert!(filter.contains("scale=1080:1920"));
    }

    #[test]
    fn youtube_watch_link_defaults_to_video_menu() {
        let link = find_download_link("watch https://www.youtube.com/watch?v=Sv5ZZB-M59Q")
            .expect("youtube watch link should be detected");

        assert!(matches!(link.kind, DownloadKind::YouTubeVideo));
        assert!(link.kind.is_youtube());
    }

    #[test]
    fn youtube_live_link_defaults_to_video_menu() {
        let link = find_download_link(
            "stream https://www.youtube.com/live/xskUOJfevBU?is=08Tgh2OuqZm5P4pC",
        )
        .expect("youtube live link should be detected");

        assert!(matches!(link.kind, DownloadKind::YouTubeVideo));
        assert!(link.kind.is_youtube());
        assert_eq!(
            link.url,
            "https://www.youtube.com/live/xskUOJfevBU?is=08Tgh2OuqZm5P4pC"
        );
    }

    #[test]
    fn detects_unsupported_http_links() {
        assert!(contains_http_link(
            "download https://www.tiktok.com/@user/video/123"
        ));
        assert!(contains_http_link("try http://example.com/video"));
        assert!(!contains_http_link("hello, no link here"));
    }

    #[test]
    fn parses_youtube_download_callback_choice() {
        let (kind, id) = parse_youtube_download_callback("yta:abc123").unwrap();
        assert!(matches!(kind, DownloadKind::YouTubeAudio));
        assert_eq!(id, "abc123");

        let (kind, id) = parse_youtube_download_callback("ytv:abc123").unwrap();
        assert!(matches!(kind, DownloadKind::YouTubeVideo));
        assert_eq!(id, "abc123");
        assert!(parse_youtube_download_callback("ytv720:abc123").is_none());
        assert!(parse_youtube_download_callback("ig:abc123").is_none());
    }

    #[test]
    fn parses_instagram_profile_download_callback_choices() {
        let (kind, id) = parse_download_callback("igpr:abc123").unwrap();
        assert!(matches!(kind, DownloadKind::InstagramProfileReels));
        assert_eq!(id, "abc123");

        let (kind, id) = parse_download_callback("igpp:abc123").unwrap();
        assert!(matches!(kind, DownloadKind::InstagramProfilePhotos));
        assert_eq!(id, "abc123");

        let (kind, id) = parse_download_callback("igpb:abc123").unwrap();
        assert!(matches!(kind, DownloadKind::InstagramProfileBoth));
        assert_eq!(id, "abc123");

        assert!(parse_download_callback("igp:abc123").is_none());
    }

    #[test]
    fn restores_profile_menu_when_all_photos_finds_no_posts() {
        assert!(should_restore_instagram_profile_menu(
            DownloadKind::InstagramProfilePhotos,
            NO_INSTAGRAM_PROFILE_PHOTO_POSTS
        ));
        assert!(!should_restore_instagram_profile_menu(
            DownloadKind::InstagramProfileReels,
            NO_INSTAGRAM_PROFILE_PHOTO_POSTS
        ));
        assert!(!should_restore_instagram_profile_menu(
            DownloadKind::InstagramProfilePhotos,
            "Another error"
        ));

        assert!(should_show_empty_instagram_profile(
            DownloadKind::InstagramProfileBoth,
            EMPTY_INSTAGRAM_PROFILE
        ));
        assert!(!should_show_empty_instagram_profile(
            DownloadKind::InstagramProfilePhotos,
            EMPTY_INSTAGRAM_PROFILE
        ));
    }

    #[test]
    fn canonicalizes_instagram_profile_grid_links() {
        assert_eq!(
            InstagramProfilePage::Reels
                .canonical_url("https://www.instagram.com/example/reel/REEL_123/?utm_source=test"),
            Some((
                "REEL_123".into(),
                "https://www.instagram.com/reel/REEL_123/".into()
            ))
        );
        assert_eq!(
            InstagramProfilePage::Photos
                .canonical_url("https://www.instagram.com/p/PHOTO_123/?img_index=2"),
            Some((
                "PHOTO_123".into(),
                "https://www.instagram.com/p/PHOTO_123/".into()
            ))
        );
        assert!(InstagramProfilePage::Photos
            .canonical_url("https://www.instagram.com/reel/REEL_123/")
            .is_none());
    }

    #[test]
    fn download_menu_store_expires_abandoned_menus() {
        let now = Instant::now();
        let mut downloads = HashMap::new();
        downloads.insert(
            "expired".into(),
            DownloadMenu {
                url: "https://youtu.be/expired".into(),
                created_at: now - DOWNLOAD_MENU_TTL,
                chat_id: None,
                subtitles: Vec::new(),
            },
        );

        assert_eq!(take_download_url(&mut downloads, "expired", now), None);
        assert!(downloads.is_empty());
    }

    #[test]
    fn download_menu_store_is_capped() {
        let now = Instant::now();
        let mut downloads = HashMap::new();

        for index in 0..=MAX_DOWNLOAD_MENUS {
            insert_download_menu(
                &mut downloads,
                format!("menu-{index}"),
                format!("https://youtu.be/{index}"),
                now,
            );
        }

        assert_eq!(downloads.len(), MAX_DOWNLOAD_MENUS);
        assert!(downloads.contains_key(&format!("menu-{MAX_DOWNLOAD_MENUS}")));
    }

    #[test]
    fn chunk_count_uses_ceiling_without_extra_exact_multiple() {
        assert_eq!(chunk_count(0, MAX_CLOUD_UPLOAD_SIZE), 1);
        assert_eq!(chunk_count(1, MAX_CLOUD_UPLOAD_SIZE), 1);
        assert_eq!(chunk_count(MAX_CLOUD_UPLOAD_SIZE, MAX_CLOUD_UPLOAD_SIZE), 1);
        assert_eq!(
            chunk_count(MAX_CLOUD_UPLOAD_SIZE + 1, MAX_CLOUD_UPLOAD_SIZE),
            2
        );
        assert_eq!(
            chunk_count(MAX_CLOUD_UPLOAD_SIZE * 2, MAX_CLOUD_UPLOAD_SIZE),
            2
        );
    }

    #[test]
    fn local_bot_api_uses_two_gigabyte_upload_limit() {
        let local = reqwest::Url::parse("http://127.0.0.1:8081").unwrap();
        let docker = reqwest::Url::parse("http://telegram-bot-api:8081").unwrap();
        let cloud = reqwest::Url::parse("https://api.telegram.org").unwrap();
        let local_bot = Bot::new("test-token").set_api_url(local.clone());
        let cloud_bot = Bot::new("test-token").set_api_url(cloud.clone());

        assert!(is_local_bot_api_url(&local));
        assert!(is_local_bot_api_url(&docker));
        assert!(!is_local_bot_api_url(&cloud));
        assert_eq!(telegram_upload_limit(&local_bot), 2_000_000_000);
        assert_eq!(telegram_upload_limit(&cloud_bot), MAX_CLOUD_UPLOAD_SIZE);
    }

    #[test]
    fn recognizes_request_entity_too_large_for_document_fallback() {
        let too_large = teloxide::RequestError::Api(teloxide::ApiError::RequestEntityTooLarge);
        let other = teloxide::RequestError::Api(teloxide::ApiError::ChatNotFound);

        assert!(is_request_entity_too_large(&too_large));
        assert!(!is_request_entity_too_large(&other));
    }

    #[test]
    fn download_queue_limits_concurrency() {
        let queue = new_download_queue(2);
        let first = Arc::clone(&queue.semaphore).try_acquire_owned().unwrap();
        let second = Arc::clone(&queue.semaphore).try_acquire_owned().unwrap();

        assert!(matches!(
            Arc::clone(&queue.semaphore).try_acquire_owned(),
            Err(TryAcquireError::NoPermits)
        ));

        drop(first);
        assert!(Arc::clone(&queue.semaphore).try_acquire_owned().is_ok());
        drop(second);
    }

    #[test]
    fn parses_positive_max_concurrent_downloads() {
        assert_eq!(parse_max_concurrent_downloads("1"), Ok(1));
        assert_eq!(parse_max_concurrent_downloads("4"), Ok(4));
        assert!(parse_max_concurrent_downloads("0").is_err());
        assert!(parse_max_concurrent_downloads("invalid").is_err());
    }

    #[test]
    fn waiting_position_is_released_when_waiter_is_dropped() {
        let queue = new_download_queue(2);
        let (first_position, first_waiter) = register_waiting_download(&queue);
        let (second_position, _second_waiter) = register_waiting_download(&queue);

        assert_eq!(first_position, 1);
        assert_eq!(second_position, 2);

        drop(first_waiter);
        let (replacement_position, _replacement_waiter) = register_waiting_download(&queue);
        assert_eq!(replacement_position, 2);
    }

    #[tokio::test]
    async fn download_queue_admits_waiters_in_fifo_order() {
        let queue = new_download_queue(1);
        let active = Arc::clone(&queue.semaphore).acquire_owned().await.unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();

        let first_semaphore = Arc::clone(&queue.semaphore);
        let first_tx = tx.clone();
        let first = tokio::spawn(async move {
            let _permit = first_semaphore.acquire_owned().await.unwrap();
            first_tx.send(1).unwrap();
        });
        tokio::task::yield_now().await;

        let second_semaphore = Arc::clone(&queue.semaphore);
        let second = tokio::spawn(async move {
            let _permit = second_semaphore.acquire_owned().await.unwrap();
            tx.send(2).unwrap();
        });
        tokio::task::yield_now().await;

        drop(active);

        assert_eq!(rx.recv().await, Some(1));
        assert_eq!(rx.recv().await, Some(2));
        first.await.unwrap();
        second.await.unwrap();
    }
}
