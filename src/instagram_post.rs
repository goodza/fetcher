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

    pub async fn download(&self, client: &Client, path: &Path) -> Result<(), String> {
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
            let mut file = tokio::fs::File::create(path)
                .await
                .map_err(|e| e.to_string())?;
            let mut size = 0;
            while let Some(chunk) = response
                .chunk()
                .await
                .map_err(|_| "Cannot read Instagram media")?
            {
                file.write_all(&chunk).await.map_err(|e| e.to_string())?;
                size += chunk.len();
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

async fn info(client: &Client, id: u64) -> Option<Value> {
    let cookies = instagram_cookie_header()?;
    if !cookies
        .split("; ")
        .any(|pair| pair.starts_with("sessionid="))
    {
        return None;
    }
    let response = client
        .get(format!("https://www.instagram.com/api/v1/media/{id}/info/"))
        .header(header::USER_AGENT, "Mozilla/5.0")
        .header(header::COOKIE, cookies)
        .header("X-IG-App-ID", "936619743392459")
        .send()
        .await
        .ok()?
        .error_for_status()
        .ok()?;
    let data: Value = serde_json::from_slice(&response.bytes().await.ok()?).ok()?;
    data["items"].as_array()?.first()?;
    Some(data)
}

pub async fn fetch(client: &Client, url: &str) -> Result<Vec<Item>, String> {
    let code = instagram_post_shortcode(url).ok_or("Invalid Instagram post URL")?;
    cookie_refresh::refresh_if_configured().await;
    if let Some(id) = media_id(code) {
        let data = cancel::run(async {
            let started = Instant::now();
            let result = info(client, id).await;
            if result.is_none() && cookie_refresh::refresh_after_error(started).await {
                return info(client, id).await;
            }
            result
        })
        .await
        .map_err(|_| "Download cancelled")?;
        if let Some(data) = data {
            return parse_post(&data, code);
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
