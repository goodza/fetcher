//! Real ffmpeg + isolated HTTP tests. Never contact Telegram.
use super::*;
use std::io::{BufRead, Read, Write};

// Cancellation tests install blocking stand-ins for ffprobe and ffmpeg on PATH.
pub(crate) static MEDIA_TOOL_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn fixture(dir: &Path, video: &str, audio: &str) -> PathBuf {
    let input = dir.join("input.mkv");
    write_fixture(&input, video, audio);
    input
}

fn write_fixture(input: &Path, video: &str, audio: &str) {
    let output = std::process::Command::new("ffmpeg")
        .args([
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "color=c=blue:s=160x120:r=10",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:sample_rate=48000",
            "-t",
            "0.3",
            "-c:v",
            video,
            "-c:a",
            audio,
        ])
        .arg(input)
        .output()
        .expect("ffmpeg must be installed");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

type MockApi = (
    reqwest::Url,
    std::thread::JoinHandle<Vec<(String, Vec<u8>)>>,
);

// Capture editMessageText and sendVideo requests without real bot credentials.
pub(super) fn mock_api(count: usize) -> MockApi {
    mock_api_with_size_rejection(count, None)
}

fn mock_api_with_size_rejection(count: usize, reject_request: Option<usize>) -> MockApi {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let handle = std::thread::spawn(move || {
        let mut requests = Vec::new();
        for _ in 0..count {
            let deadline = Instant::now() + Duration::from_secs(20);
            let mut stream = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(Instant::now() < deadline, "mock API request timed out");
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    Err(e) => panic!("mock API accept: {e}"),
                }
            };
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            let mut reader = std::io::BufReader::new(stream.try_clone().unwrap());
            let mut first = String::new();
            reader.read_line(&mut first).unwrap();
            let mut length = 0;
            let mut chunked = false;
            loop {
                let mut line = String::new();
                assert!(
                    reader.read_line(&mut line).unwrap() > 0,
                    "HTTP headers ended early"
                );
                if line == "\r\n" {
                    break;
                }
                let line = line.to_ascii_lowercase();
                if let Some(value) = line.strip_prefix("content-length:") {
                    length = value.trim().parse::<usize>().unwrap();
                }
                chunked |= line.starts_with("transfer-encoding:") && line.contains("chunked");
            }
            let mut body = Vec::new();
            if chunked {
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    let size =
                        usize::from_str_radix(line.trim().split(';').next().unwrap(), 16).unwrap();
                    if size == 0 {
                        break;
                    }
                    let offset = body.len();
                    body.resize(offset + size, 0);
                    reader.read_exact(&mut body[offset..]).unwrap();
                    let mut crlf = [0; 2];
                    reader.read_exact(&mut crlf).unwrap();
                }
            } else {
                body.resize(length, 0);
                reader.read_exact(&mut body).unwrap();
            }
            requests.push((first.split_whitespace().nth(1).unwrap().to_string(), body));
            let response = if reject_request == Some(requests.len()) {
                r#"{"ok":false,"error_code":413,"description":"Request Entity Too Large"}"#
            } else if first.contains("/SendMediaGroup") {
                r#"{"ok":true,"result":[]}"#
            } else if first.contains("/AnswerCallbackQuery") || first.contains("/DeleteMessage") {
                r#"{"ok":true,"result":true}"#
            } else {
                r#"{"ok":true,"result":{"message_id":42,"date":1,"chat":{"id":123,"type":"private"},"text":"ok"}}"#
            };
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", response.len(), response).unwrap();
        }
        requests
    });
    (url, handle)
}

#[tokio::test]
#[ignore = "requires ffmpeg and ffprobe"]
async fn portrait_video_has_separate_high_resolution_cover() {
    let _lock = MEDIA_TOOL_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("portrait.mp4");
    assert!(std::process::Command::new("ffmpeg")
        .args([
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=1080x1920",
            "-frames:v",
            "1"
        ])
        .arg(&path)
        .status()
        .unwrap()
        .success());
    let (thumb, cover) = generate_video_previews(&path).await.unwrap();
    assert!(thumb.len() < 200_000);
    for (bytes, expected) in [(thumb, "180x320"), (cover, "720x1280")] {
        let jpeg = dir.path().join("preview.jpg");
        std::fs::write(&jpeg, bytes).unwrap();
        let probe = std::process::Command::new("ffprobe")
            .args([
                "-v",
                "error",
                "-show_entries",
                "stream=width,height",
                "-of",
                "csv=p=0:s=x",
            ])
            .arg(jpeg)
            .output()
            .unwrap();
        assert_eq!(String::from_utf8_lossy(&probe.stdout).trim(), expected);
    }
}

#[tokio::test]
#[ignore = "requires ffmpeg with libvpx-vp9 and ffprobe"]
async fn vp9_reel_and_short_keep_video_and_send_explicit_metadata() {
    let _lock = MEDIA_TOOL_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let input = fixture(dir.path(), "libvpx-vp9", "aac");
    let other = prepare_video_for_telegram(&input, DownloadKind::YouTubeVideo)
        .await
        .unwrap();
    assert_eq!(
        probe_stream_codec(&other, "v:0").await.unwrap().as_deref(),
        Some("h264")
    );

    for kind in [DownloadKind::InstagramReel, DownloadKind::YouTubeShort] {
        let video = prepare_video_for_telegram(&input, kind).await.unwrap();
        assert_eq!(
            probe_stream_codec(&video, "v:0").await.unwrap().as_deref(),
            Some("vp9")
        );
        let (url, server) = mock_api(1);
        let bot = Bot::new("123:test").set_api_url(url);
        send_prepared_video(&bot, ChatId(123), kind, &video, "test", "video")
            .await
            .unwrap();
        let requests = server.join().unwrap();
        assert!(requests[0].0.ends_with("/SendVideo"));
        let body = String::from_utf8_lossy(&requests[0].1);
        for (field, value) in [
            ("width", "160"),
            ("height", "120"),
            ("duration", "1"),
            ("supports_streaming", "true"),
            ("thumbnail", "attach://"),
            ("cover", "attach://"),
        ] {
            assert!(
                body.contains(&format!("name=\"{field}\"\r\n\r\n{value}")),
                "missing {field}"
            );
        }
    }
}

#[tokio::test]
#[ignore = "requires ffmpeg and ffprobe"]
async fn real_video_conversion_and_status_sequence() {
    let _lock = MEDIA_TOOL_LOCK.lock().await;
    for (video, audio) in [("libx264", "aac"), ("mpeg4", "libmp3lame")] {
        let dir = std::env::temp_dir().join(format!("fetcher-status-test-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let input = fixture(&dir, video, audio);
        let prepared = prepare_video_for_telegram(&input, DownloadKind::YouTubeShort)
            .await
            .unwrap();
        assert_eq!(
            probe_stream_codec(&prepared, "v:0")
                .await
                .unwrap()
                .as_deref(),
            Some("h264")
        );
        assert_eq!(
            probe_stream_codec(&prepared, "a:0")
                .await
                .unwrap()
                .as_deref(),
            Some("aac")
        );
        std::fs::remove_file(prepared).unwrap();

        let (url, server) = mock_api(3);
        let bot = Bot::new("123:test").set_api_url(url);
        send_video(
            &bot,
            ChatId(123),
            DownloadKind::YouTubeShort,
            &input,
            "test",
            "https://youtube.com/shorts/test",
            Some(MessageId(42)),
        )
        .await
        .unwrap();
        let requests = server.join().unwrap();
        assert!(
            requests[0].0.ends_with("/EditMessageText"),
            "{}",
            requests[0].0
        );
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&requests[0].1).unwrap()["text"],
            "Preparing video…"
        );
        assert!(requests[1].0.ends_with("/EditMessageText"));
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&requests[1].1).unwrap()["text"],
            "Sending video..."
        );
        assert!(requests[2].0.ends_with("/SendVideo"));
        let files: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        assert_eq!(
            files,
            vec![input],
            "prepared video and thumbnail must be removed"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
#[ignore = "requires ffprobe"]
async fn conversion_error_does_not_announce_sending() {
    let _lock = MEDIA_TOOL_LOCK.lock().await;
    let (url, server) = mock_api(1);
    let bot = Bot::new("123:test").set_api_url(url);
    let missing = std::env::temp_dir().join(format!("missing-{}.mp4", Uuid::new_v4()));
    let result = send_video(
        &bot,
        ChatId(123),
        DownloadKind::YouTubeShort,
        &missing,
        "test",
        "https://youtube.com/shorts/test",
        Some(MessageId(42)),
    )
    .await;
    assert!(result.is_err());
    let requests = server.join().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&requests[0].1).unwrap()["text"],
        "Preparing video…"
    );
}

#[tokio::test]
async fn instagram_video_carousel_is_one_album_with_one_caption() {
    let _lock = MEDIA_TOOL_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let paths: Vec<_> = (1..=6)
        .map(|i| {
            let path = dir.path().join(format!("video-{i}.mp4"));
            std::fs::write(&path, format!("clip {i}")).unwrap();
            path
        })
        .collect();
    let (url, server) = mock_api(1);
    let bot = Bot::new("test").set_api_url(url);
    send_instagram_carousel(&bot, ChatId(123), &paths, &mut 0, "test-caption", 100)
        .await
        .unwrap();
    let requests = server.join().unwrap();
    assert!(requests[0].0.ends_with("/SendMediaGroup"));
    let body = String::from_utf8_lossy(&requests[0].1);
    assert_eq!(body.matches(r#""type":"video""#).count(), 6);
    assert_eq!(body.matches(r#""supports_streaming":true"#).count(), 6);
    assert_eq!(body.matches("test-caption").count(), 1);
    for i in 1..=6 {
        assert!(body.contains(&format!("instagram-video-{i}.mp4")));
    }
}

#[tokio::test]
async fn carousel_splits_between_whole_slides_and_keeps_numbering() {
    let _lock = MEDIA_TOOL_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let paths: Vec<_> = (1..=11)
        .map(|i| {
            let ext = if i == 2 { "jpg" } else { "mp4" };
            let path = dir.path().join(format!("{i}.{ext}"));
            std::fs::write(&path, format!("clip-{i:02}")).unwrap();
            path
        })
        .collect();
    let (url, server) = mock_api(4);
    let bot = Bot::new("test").set_api_url(url);
    // Two seven-byte slides fit exactly. The third must be sent alone.
    send_instagram_carousel(&bot, ChatId(123), &paths[..3], &mut 0, "source-link", 14)
        .await
        .unwrap();
    send_instagram_carousel(&bot, ChatId(123), &paths, &mut 0, "source-link", 100)
        .await
        .unwrap();
    let requests = server.join().unwrap();
    for ((method, body), range) in requests.iter().zip([1..=2, 3..=3, 1..=10, 11..=11]) {
        let body = String::from_utf8_lossy(body);
        assert_eq!(body.matches("source-link").count(), 1);
        assert_eq!(body.matches("clip-").count(), range.clone().count());
        if range.start() == range.end() {
            assert!(method.ends_with("/SendVideo"));
        } else {
            assert!(method.ends_with("/SendMediaGroup"));
        }
        for i in range {
            let name = if i == 2 {
                "instagram-photo-2.jpg".to_string()
            } else {
                format!("instagram-video-{i}.mp4")
            };
            assert!(body.contains(&name));
            assert!(body.contains(&format!("clip-{i:02}")));
        }
    }
}

#[tokio::test]
async fn rejected_album_retries_as_whole_videos() {
    let _lock = MEDIA_TOOL_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let paths = [dir.path().join("first.mp4"), dir.path().join("second.mp4")];
    std::fs::write(&paths[0], b"first clip").unwrap();
    std::fs::write(&paths[1], b"second clip").unwrap();
    let (url, server) = mock_api_with_size_rejection(3, Some(1));
    let bot = Bot::new("test").set_api_url(url);
    send_instagram_carousel(&bot, ChatId(123), &paths, &mut 0, "source-link", 100)
        .await
        .unwrap();
    let requests = server.join().unwrap();
    assert!(requests[0].0.ends_with("/SendMediaGroup"));
    for (request, clip) in requests[1..].iter().zip(["first clip", "second clip"]) {
        assert!(request.0.ends_with("/SendVideo"));
        assert!(String::from_utf8_lossy(&request.1).contains(clip));
    }
}

#[tokio::test]
async fn oversized_slide_fails_before_upload_without_cutting_video() {
    let dir = tempfile::tempdir().unwrap();
    let paths = [dir.path().join("photo.jpg"), dir.path().join("video.mp4")];
    std::fs::write(&paths[0], b"pic").unwrap();
    std::fs::write(&paths[1], b"whole video").unwrap();
    let bot = Bot::new("test").set_api_url("http://127.0.0.1:1".parse().unwrap());
    let error = send_instagram_carousel(&bot, ChatId(123), &paths, &mut 0, "caption", 10)
        .await
        .unwrap_err();
    assert!(error.contains("item 2 exceeds"));
    assert_eq!(std::fs::read(&paths[1]).unwrap(), b"whole video");
}

#[tokio::test]
async fn failed_profile_batch_counts_only_confirmed_photos_and_stops() {
    let dir = tempfile::tempdir().unwrap();
    let paths: Vec<_> = (1..=3)
        .map(|i| {
            let path = dir.path().join(format!("{i}.jpg"));
            std::fs::write(&path, b"photo").unwrap();
            path
        })
        .collect();
    let (url, server) = mock_api_with_size_rejection(2, Some(2));
    let bot = Bot::new("test").set_api_url(url);
    let mut sent = 7;
    let error = send_instagram_carousel(&bot, ChatId(123), &paths, &mut sent, "caption", 5)
        .await
        .unwrap_err();
    assert_eq!(sent, 8);
    assert!(error.contains("item 2: slide too large"));
    let requests = server.join().unwrap();
    assert!(String::from_utf8_lossy(&requests[1].1).contains("instagram-photo-9.jpg"));
}

#[tokio::test]
#[ignore = "requires ffmpeg and ffprobe"]
async fn carousel_probes_single_and_grouped_video_metadata() {
    let _lock = MEDIA_TOOL_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let video = dir.path().join("clip.mp4");
    write_fixture(&video, "mpeg4", "aac");
    let photo = dir.path().join("photo.jpg");
    std::fs::write(&photo, b"photo").unwrap();
    let paths = [video, photo];
    let (url, server) = mock_api(2);
    let bot = Bot::new("test").set_api_url(url);
    for count in 1..=2 {
        send_instagram_carousel(
            &bot,
            ChatId(123),
            &paths[..count],
            &mut 0,
            "caption",
            MAX_CLOUD_UPLOAD_SIZE,
        )
        .await
        .unwrap();
    }
    let requests = server.join().unwrap();
    let single = String::from_utf8_lossy(&requests[0].1);
    let group = String::from_utf8_lossy(&requests[1].1);
    for (field, value) in [
        ("width", "160"),
        ("height", "120"),
        ("duration", "1"),
        ("supports_streaming", "true"),
    ] {
        assert!(
            single.contains(&format!("name=\"{field}\"\r\n\r\n{value}")),
            "{field}"
        );
        assert!(group.contains(&format!("\"{field}\":{value}")), "{field}");
    }
}
