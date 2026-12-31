---
id: fetcher-media-api
type: submodule-design
status: active
title: Private HTTPS media download API
parent: fetcher-bot
depends-on: [fetcher-cookie-bridge]
---

# Private media API

## Responsibility and boundary

Offer a private, bearer-authenticated JSON API inside the `fetcher` executable for requesting supported media and downloading the resulting files directly. It shares the Telegram bot's URL rules, concurrency queue, cookie refresh/retry, and media helpers, but it does not use Telegram for delivery and does not add a database or separate service.

The Rust process serves plain HTTP on a loopback listener only; an external reverse proxy on the deploy host terminates HTTPS. The shared nginx configuration is runtime state and is not rewritten by repository deployment automation. A missing API token disables the API and preserves existing bot behaviour.

## HTTP contract

All `/api/v1/*` routes require `Authorization: Bearer <token>`. Missing or wrong tokens return `401` with `WWW-Authenticate: Bearer` and a JSON error body. Tokens are issued manually by the operator and handed privately to the client; there is no issuance endpoint, self-service flow, or automatic token generation on startup. Tokens come from `MEDIA_API_TOKEN_FILE` (preferred) or `MEDIA_API_TOKEN`, must contain at least 32 ASCII graphic characters, and are compared in constant time. `MEDIA_API_LISTEN_ADDR` defaults to `127.0.0.1:8090`; non-loopback addresses are rejected. Tokens, authorization headers, response bodies, and raw yt-dlp stderr are never logged.

Request and response bodies use JSON; request bodies are bounded to 4 KiB and browser CORS is not enabled.

- `POST /api/v1/downloads` accepts `{"url":"...","kind":"...","language":"..."}`. `kind` is `video`, `audio`, `subtitles`, `post`, `photos`, `profile_reels`, `profile_photos`, or `profile_both`; `language` is required for subtitles and rejected for other kinds.
- The URL must be one supported link (trailing query/fragment from share links is tolerated), not arbitrary text. YouTube watch links keep a single video ID and discard timestamps and other share parameters. Instagram post links default to `post` (all slides in order) and accept `video` or `photos` to filter by type. Other unambiguous links default to `video`; Instagram profile links require an explicit profile kind.
- Success is `202 Accepted` with `{"id","status":"queued","status_url"}` and a `Location` header. Errors are `400 invalid_json`, `413 payload_too_large`, `415 unsupported_media_type`, `422 unsupported_url|unsupported_kind|kind_required|language_required|invalid_language`, and `503 too_many_jobs`.
- `GET /api/v1/downloads/{id}` returns `{"id","status","error","expires_at","files":[{"name","size","content_type","download_url"}]}` with statuses `queued`, `downloading`, `ready`, or `failed`; unknown, expired, and deleted ids return `404 unknown_job`.
- `GET /api/v1/downloads/{id}/files/{index}` streams a ready file with `Content-Length`, matching `Content-Type`, `Content-Disposition: attachment`, and `Cache-Control: no-store`; otherwise `404 file_not_found`.
- `DELETE /api/v1/downloads/{id}` cancels active work or removes a terminal job and its files, returning `204`, or `404 unknown_job`. Cancelling active work terminates its yt-dlp/ffprobe/ffmpeg process groups and ChromeDriver/browser session (including detached descendants) before the shared permit is released and `204` is returned.

## Jobs and media production

The in-memory store holds at most 64 jobs. Acceptance creates a UUID temp directory under a mode-700 base directory; work waits for the bot's shared download permit, so `MAX_CONCURRENT_DOWNLOADS` bounds combined Telegram and API downloads. Ready and failed jobs expire after one hour and a background sweeper removes their directories; deletion and failure also remove them. Each instance holds an exclusive file lock in its own directory. Restarting loses job records. API startup removes unlocked instance directories and skips live instances and legacy unmarked directories.

Media production reuses the root helpers and platform rules owned by `fetcher-bot`: video/audio use the same yt-dlp formats, metadata, cookies, and single retry; videos are prepared as fast-start MP4 with AAC audio when present and H.264 video or preserved VP9 for YouTube Shorts and individual Instagram Reels without Telegram size splitting; audio is MP3; subtitles resolve the requested language against native manual/automatic tracks and become an SRT; Instagram posts use authenticated media extraction and return individual slides as `video-NN.mp4` or `photo-NN.jpg`. Profiles retain photo and Reel extraction and concatenation rules. Successful outputs are named `video.mp4`, `audio.mp3`, `subtitles.<lang>.srt`, `photo-NN.jpg`/`photo-NNN.jpg`, and `reels.mp4`. Errors stored in job status are truncated and URL-redacted.

## Configuration and verification

The media API reports persistent Instagram login failures through Fetcher's existing `ALERT_URL` webhook. For posts the alert precedes public photo fallback, which can still succeed. Reel downloads use the final yt-dlp attempt and profile discovery detects login redirects. The alert contains a fixed message without cookies, chat identifiers, URLs or upstream error bodies. Only Instagram extractor error lines count as yt-dlp login evidence. All media API jobs share a 15-minute in-process cooldown reserved before webhook delivery, including failed attempts. Log only delivery errors for these alerts, using a status code or fixed category. Hermes auto-fetch stays silent on failure.

The general HTTP API downloads Instagram slides and profile photos without a Telegram byte limit. Large files can consume temporary disk space beyond either bot endpoint's upload limit.

`MEDIA_API_TOKEN_FILE`, `MEDIA_API_TOKEN`, and `MEDIA_API_LISTEN_ADDR` configure the API. If an API token is configured, listener bind and configuration failures stop startup; otherwise startup continues with the API disabled. Each started API download appends its kind and URL to `download_links.log` with user `api`, matching bot troubleshooting logging.

Router and helper unit tests cover bearer auth, request validation, body limits, job cap/expiry/delete, streamed file headers, sanitized errors, yt-dlp argument ordering before `-- URL`, and offline cancellation using fake yt-dlp/ffprobe/ffmpeg/ChromeDriver commands; cancellation tests verify descendant termination, WebDriver session deletion, job-directory cleanup, and shared-permit release without starting Telegram or live tools. Live platform extraction and real proxy/TLS checks remain outside the automated suite.
