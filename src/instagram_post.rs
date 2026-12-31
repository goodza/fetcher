use std::path::Path;
use std::time::Instant;

use reqwest::{header, Client};
use serde_json::Value;
use tokio::io::AsyncWriteExt;

use crate::{cancel, cookie_refresh, instagram_cookie_header, instagram_post_shortcode};

pub struct Item {
    pub url: String,
    pub video: bool,
}

impl Item {
    pub fn filename(&self, index: usize) -> String {
        if self.video {
            format!("video-{index:02}.mp4")
        } else {
            format!("photo-{index:02}.jpg")
        }
    }

    pub async fn download(
        &self,
        client: &Client,
        path: &Path,
        max_bytes: Option<u64>,
    ) -> Result<(), String> {
        // Signed CDN URLs need no session cookies. Keep them out of error messages.
        cancel::run(async {
            let mut response = client
                .get(&self.url)
                .header(header::REFERER, "https://www.instagram.com/")
                .send()
                .await
                .map_err(|_| "Cannot download Instagram media")?;
            if !response.status().is_success() {
                return Err(format!(
                    "Instagram media returned HTTP {}",
                    response.status()
                ));
            }
            if response
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|mime| {
                    mime.starts_with("text/") || mime.starts_with("application/json")
                })
            {
                return Err("Instagram returned a page instead of media".into());
            }
            let check_size = |size: u64| {
                if let Some(limit) = max_bytes.filter(|&limit| size > limit) {
                    return Err(format!(
                        "Media exceeds the upload limit ({limit} bytes) and cannot be sent intact."
                    ));
                }
                Ok(())
            };
            if let Some(length) = response.content_length() {
                check_size(length)?;
            }
            let mut file = tokio::fs::File::create(path)
                .await
                .map_err(|e| e.to_string())?;
            let mut size = 0;
            while let Some(chunk) = response
                .chunk()
                .await
                .map_err(|_| "Cannot read Instagram media")?
            {
                size += chunk.len() as u64;
                check_size(size)?;
                file.write_all(&chunk).await.map_err(|e| e.to_string())?;
            }
            if size == 0 {
                return Err("Instagram returned empty media".into());
            }
            file.flush().await.map_err(|e| e.to_string())
        })
        .await
        .map_err(|_| "Download cancelled")?
    }
}

// Instagram shortcodes encode the numeric media ID using a URL-safe base64 alphabet.
fn media_id(code: &str) -> Option<u64> {
    let mut id = 0u64;
    for byte in code.bytes() {
        let digit = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'-' => 62,
            b'_' => 63,
            _ => return None,
        };
        id = id.checked_mul(64)?.checked_add(digit.into())?;
    }
    (id != 0).then_some(id)
}

fn parse_item(node: &Value) -> Option<Item> {
    let (url, video) = match node["media_type"].as_u64()? {
        1 => (crate::best_instagram_photo_url(node)?, false),
        2 => {
            let version = node["video_versions"]
                .as_array()?
                .iter()
                .filter(|v| {
                    v["url"]
                        .as_str()
                        .is_some_and(|url| url.starts_with("https://"))
                })
                .max_by_key(|v| {
                    v["width"]
                        .as_u64()
                        .unwrap_or_default()
                        .saturating_mul(v["height"].as_u64().unwrap_or_default())
                })?;
            (version["url"].as_str()?, true)
        }
        _ => return None,
    };
    Some(Item {
        url: url.into(),
        video,
    })
}

fn parse_post(data: &Value, code: &str) -> Result<Vec<Item>, String> {
    let post = &data["items"][0];
    if post["code"] != code {
        return Err("Instagram returned a different post".into());
    }
    let nodes = if post["media_type"] == 8 {
        let children = post["carousel_media"]
            .as_array()
            .ok_or("Missing Instagram carousel")?;
        if children.is_empty()
            || post["carousel_media_count"]
                .as_u64()
                .is_some_and(|n| n != children.len() as u64)
        {
            return Err("Incomplete Instagram carousel".into());
        }
        children.as_slice()
    } else {
        std::slice::from_ref(post)
    };
    nodes
        .iter()
        .enumerate()
        .map(|(i, node)| {
            parse_item(node).ok_or_else(|| format!("Missing Instagram media for item {}", i + 1))
        })
        .collect()
}

#[derive(Debug, PartialEq)]
enum InfoError {
    Authentication,
    Unavailable,
}

fn decode_info(status: reqwest::StatusCode, path: &str, body: &[u8]) -> Result<Value, InfoError> {
    if status == reqwest::StatusCode::UNAUTHORIZED
        || ["/accounts/login", "/challenge", "/checkpoint"]
            .iter()
            .any(|prefix| path.starts_with(prefix))
    {
        return Err(InfoError::Authentication);
    }
    if status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS {
        return Err(InfoError::Unavailable);
    }
    let data: Value = serde_json::from_slice(body).map_err(|_| InfoError::Unavailable)?;
    if ["message", "error_type"].iter().any(|key| {
        matches!(
            data[*key].as_str(),
            Some(
                "login_required" | "challenge_required" | "checkpoint_required" | "user_logged_out"
            )
        )
    }) || data["require_login"] == true
    {
        return Err(InfoError::Authentication);
    }
    if !status.is_success() || data["items"].as_array().is_none_or(Vec::is_empty) {
        return Err(InfoError::Unavailable);
    }
    Ok(data)
}

async fn info(client: &Client, id: u64) -> Result<Value, InfoError> {
    let cookies = instagram_cookie_header().ok_or(InfoError::Authentication)?;
    if !cookies.split("; ").any(|pair| {
        pair.strip_prefix("sessionid=")
            .is_some_and(|id| !id.is_empty())
    }) {
        return Err(InfoError::Authentication);
    }
    let response = client
        .get(format!("https://www.instagram.com/api/v1/media/{id}/info/"))
        .header(header::USER_AGENT, "Mozilla/5.0")
        .header(header::COOKIE, cookies)
        .header("X-IG-App-ID", "936619743392459")
        .send()
        .await
        .map_err(|_| InfoError::Unavailable)?;
    let status = response.status();
    let path = response.url().path().to_owned();
    let body = response.bytes().await.map_err(|_| InfoError::Unavailable)?;
    decode_info(status, &path, &body)
}

pub async fn fetch(
    client: &Client,
    url: &str,
    on_auth_failure: impl std::future::Future<Output = ()>,
) -> Result<Vec<Item>, String> {
    let code = instagram_post_shortcode(url).ok_or("Invalid Instagram post URL")?;
    cookie_refresh::refresh_if_configured().await;
    if let Some(id) = media_id(code) {
        let data = cancel::run(async {
            let started = Instant::now();
            let result = info(client, id).await;
            if result.is_err() && cookie_refresh::refresh_after_error(started).await {
                return info(client, id).await;
            }
            result
        })
        .await
        .map_err(|_| "Download cancelled")?;
        match data {
            Ok(data) => return parse_post(&data, code),
            Err(InfoError::Authentication) => {
                cancel::run(on_auth_failure)
                    .await
                    .map_err(|_| "Download cancelled")?;
            }
            Err(InfoError::Unavailable) => {}
        }
    }
    let (_, photos) = crate::fetch_instagram_post_photo_urls(client, url).await.map_err(|error| {
        if error == crate::NO_INSTAGRAM_POST_PHOTOS {
            "Cannot retrieve Instagram post media. Check the Instagram session in Firefox and refresh cookies.".to_string()
        } else {
            error
        }
    })?;
    Ok(photos
        .into_iter()
        .map(|url| Item { url, video: false })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    async fn download_response(
        response: &str,
        path: &Path,
        limit: Option<u64>,
    ) -> Result<(), String> {
        use tokio::io::{AsyncBufReadExt, BufReader};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let item = Item {
            url: format!("http://{}/?secret", listener.local_addr().unwrap()),
            video: true,
        };
        let serve = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut lines = BufReader::new(&mut socket).lines();
            while !lines.next_line().await.unwrap().unwrap().is_empty() {}
            socket
                .write_all(format!("HTTP/1.1 200 OK\r\n{response}").as_bytes())
                .await
                .unwrap();
        };
        let client = Client::builder().no_proxy().build().unwrap();
        tokio::join!(serve, item.download(&client, path, limit)).1
    }

    #[tokio::test]
    async fn rejects_oversized_content_length_before_creating_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("video.mp4");
        let error = download_response("Content-Length: 6\r\n\r\n", &path, Some(5))
            .await
            .unwrap_err();
        assert!(error.contains("exceeds"));
        assert!(!error.contains("secret"));
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn streamed_limit_is_cumulative_inclusive_and_optional() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("video.mp4");
        let response = "Transfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n3\r\ndef\r\n0\r\n\r\n";
        let error = download_response(response, &path, Some(5))
            .await
            .unwrap_err();
        assert!(error.contains("exceeds"));
        assert!(std::fs::metadata(&path).unwrap().len() <= 5);
        for limit in [Some(6), None] {
            download_response(response, &path, limit).await.unwrap();
            assert_eq!(std::fs::read(&path).unwrap(), b"abcdef");
        }
    }

    #[test]
    fn distinguish_login_failures_from_other_media_errors() {
        use reqwest::StatusCode as Status;
        let login = br#"{"message":"login_required","status":"fail"}"#;
        for (status, path, body) in [
            (Status::UNAUTHORIZED, "/", &b""[..]),
            (Status::OK, "/accounts/login/", b"<html>"),
            (Status::FORBIDDEN, "/", login),
            (Status::OK, "/", br#"{"error_type":"challenge_required"}"#),
        ] {
            assert_eq!(
                decode_info(status, path, body),
                Err(InfoError::Authentication)
            );
        }
        for status in [Status::TOO_MANY_REQUESTS, Status::BAD_GATEWAY] {
            assert_eq!(decode_info(status, "/", login), Err(InfoError::Unavailable));
        }
        assert_eq!(
            decode_info(Status::FORBIDDEN, "/", br#"{"message":"private"}"#),
            Err(InfoError::Unavailable)
        );
        assert!(decode_info(Status::OK, "/", br#"{"items":[{"code":"X"}]}"#).is_ok());
    }

    #[test]
    fn shortcode_conversion() {
        assert_eq!(media_id("DhkyF5aiPpP"), Some(4063593071366437455));
        assert_eq!(media_id("-_"), Some(62 * 64 + 63));
        for code in ["", "invalid!", "___________"] {
            assert_eq!(media_id(code), None);
        }
    }

    #[test]
    fn ordered_mixed_post_uses_best_video_and_rejects_missing_children() {
        let mut data = json!({"items":[{"code":"X","media_type":8,"carousel_media_count":2,
            "carousel_media":[
                {"media_type":1,"display_url":"https://cdn/photo"},
                {"media_type":2,"display_url":"https://cdn/cover","video_versions":[
                    {"url":"https://cdn/large","width":720,"height":960},
                    {"url":"https://cdn/small","width":320,"height":480}
                ]}
            ]
        }]});
        let items = parse_post(&data, "X").unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].url, "https://cdn/photo");
        assert_eq!(items[0].filename(1), "photo-01.jpg");
        assert_eq!(items[1].url, "https://cdn/large");
        assert_eq!(items[1].filename(2), "video-02.mp4");
        assert!(parse_post(&data, "Y").is_err());
        data["items"][0]["carousel_media"][1]["video_versions"] = json!([]);
        assert!(parse_post(&data, "X").is_err());
        data["items"][0]["carousel_media"]
            .as_array_mut()
            .unwrap()
            .pop();
        assert!(parse_post(&data, "X").is_err());
    }
}
