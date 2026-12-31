# Fetcher 0.1.4

Rust Telegram media downloader. Requires Rust 1.96 or newer for the locked
dependencies (`rustup update stable` to update). Run `cargo test --locked`, then
`cargo build --release --locked`. Pushing `main` runs the deployment workflow
and restarts the production bot on the private deploy target (SSH details live
in the `HOST_*` repository secrets; they are never committed).

The deployment workflow performs the one-time cloud logout only when
`TELOXIDE_API_URL` selects the Compose service at `http://127.0.0.1:8081`
or `http://localhost:8081`. The default cloud endpoint skips migration.

## Instagram posts

Send an Instagram `/p/<shortcode>/` link to download the whole post, including
when a share link specifies `?img_index=2`. Fetcher uses the authenticated
Instagram media API with the existing cookie jar and Firefox refresh service.
It selects the largest available photo or highest-resolution video for each
slide and sends them in order in Telegram albums of up to ten items.
Each album stays within the configured Telegram upload limit by starting a
new message between slides. Videos stay intact. If a single slide exceeds
the limit, Fetcher reports its position before uploading the post.

Video posts require a valid Instagram session. If the media API is unavailable,
Fetcher can still retrieve photos through yt-dlp thumbnail metadata, embedded
post data or the canonical page. This fallback excludes video covers.

## Private media API

Set a bearer token and optional loopback listen address in the deploy target's
`.env`:

```dotenv
MEDIA_API_TOKEN_FILE=$HOME/fetcher/.media-api-token
MEDIA_API_LISTEN_ADDR=127.0.0.1:8090
```

Tokens are issued manually by the operator. The service does not provide a
token-issuance endpoint, self-service flow, or automatic token generation on
startup; it only reads the configured token file (preferred) or
`MEDIA_API_TOKEN`. Generate a random token manually on a trusted machine, for
example:

```sh
openssl rand -base64 32 > ~/fetcher/.media-api-token
chmod 600 ~/fetcher/.media-api-token
```

Hand the token to the client privately (for example, through an encrypted
channel or password manager), never in chat, URLs, source control, or logs.
Never generate or expose a real token while testing. Rotate a token by
replacing the protected file or environment value and restarting fetcher.
Without a token the API stays disabled and the Telegram bot behaves as before.
The API refuses non-loopback bind addresses.

The process serves plain HTTP on loopback; terminate HTTPS in the existing
nginx reverse proxy, for example on a dedicated port using the host's existing
certificate:

```nginx
server {
  listen 8443 ssl;  # pick an unused dedicated HTTPS port
  server_name <api-host>;
  ssl_certificate /etc/letsencrypt/live/<api-host>/fullchain.pem;
  ssl_certificate_key /etc/letsencrypt/live/<api-host>/privkey.pem;

  location /api/v1/ {
    proxy_pass http://127.0.0.1:8090;
    proxy_http_version 1.1;
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_buffering off;
    proxy_read_timeout 3600s;
    proxy_send_timeout 3600s;
  }

  location / { return 404; }
}
```

Requests are asynchronous jobs:

1. `POST /api/v1/downloads` with `Authorization: Bearer <token>` and JSON
   `{"url":"https://...","kind":"video"}`. Supported kinds are `video`,
   `audio`, `subtitles` (requires `language`), `post`, `photos`, `profile_reels`,
   `profile_photos`, and `profile_both`. Omit `kind` for unambiguous
   Instagram/X/YouTube video links. For Instagram posts, omit `kind` or use
   `post` for all slides, `video` for videos only or `photos` for images only.
2. Poll `GET /api/v1/downloads/{id}` until `status` is `ready` or `failed`.
   Ready results list file names, sizes, content types, and `download_url`s.
3. Download each file from `GET /api/v1/downloads/{id}/files/{index}` (the
   bearer token is required) or cancel/delete with
   `DELETE /api/v1/downloads/{id}`.

Files expire one hour after completion. Job records are lost on restart.
At API startup, fetcher reclaims abandoned instance directories under
`$TMPDIR/fetcher-media-api` (normally `/tmp/fetcher-media-api`). It skips
locked instances. Legacy UUID job directories have no ownership lock and
must be reviewed separately after older processes have stopped.

```sh
API=https://<api-host>
TOKEN=$(tr -d '\r\n' < ~/fetcher/.media-api-token)

created=$(curl -fsS -X POST "$API/api/v1/downloads" \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"url":"https://youtu.be/Sv5ZZB-M59Q","kind":"audio"}')
id=$(printf '%s' "$created" | jq -r .id)

curl -fsS -H "Authorization: Bearer $TOKEN" "$API/api/v1/downloads/$id"
curl -fsS -H "Authorization: Bearer $TOKEN" \
  -o audio.mp3 "$API/api/v1/downloads/$id/files/0"
```

## Firefox cookie bridge

The PC runs a dependency-free Python webhook under PM2. It snapshots the live
Firefox SQLite DB **with WAL**, then exports Netscape cookies for Instagram,
YouTube and Google authentication. Other Google apps, expired cookies,
Firefox containers/partitioned cookies and YouTube `ST-*` header bloat are excluded.
This copies existing sessions; it does not log in or renew an expired session.
Sign in again in Firefox when a platform invalidates its session.

Topology:

```
fetcher on deploy target -> 127.0.0.1:19121/refresh (FRPC STCP visitor)
                -> existing FRPS :7000 -> FRPC on PC
                -> 127.0.0.1:19121 (Python webhook) -> Firefox DB + WAL
```

No new public port. STCP uses a private shared key and encrypted transport;
the webhook additionally requires a random Bearer token from a mode-600 file.
Both HTTP listeners bind loopback. Requests/responses and cookie values must
never be logged, checked into Git, or pasted into chat.

### PC service

```sh
python3 cookie_bridge/service.py \
  --profile "$HOME/snap/firefox/common/.mozilla/firefox/<profile>" \
  --token-file "$HOME/.config/fetcher-cookie-bridge/webhook.token"
```

Deployed PC PM2 apps: `fetcher-cookie-bridge`, `fetcher-cookie-tunnel`.
PM2 is installed at `~/.local/share/fetcher-pm2/node_modules/pm2/bin/pm2`:

```sh
node ~/.local/share/fetcher-pm2/node_modules/pm2/bin/pm2 status
node ~/.local/share/fetcher-pm2/node_modules/pm2/bin/pm2 logs fetcher-cookie-bridge --lines 20 --nostream
systemctl --user status fetcher-pm2.service
```

`fetcher-pm2.service` resurrects the saved PM2 list at user-manager startup;
user lingering is enabled. Protected runtime configs are in
`~/.config/fetcher-cookie-bridge/` (not in this repository).
`pc-frpc.toml` connects to the existing FRPS and defines an STCP proxy named
`fetcher-firefox-cookies`, pointing to local port 19121. The remote visitor uses
that exact server name and STCP key, binding only `127.0.0.1:19121`.
Do not change existing FRPC clients or FRPS allowPorts for this tunnel.

### Deploy target configuration

Set these in `~/fetcher/.env` on the server, retaining all existing entries:

```dotenv
COOKIE_REFRESH_URL=http://127.0.0.1:19121/refresh
COOKIE_REFRESH_TOKEN_FILE=$HOME/fetcher/.cookie-refresh-token
```

Fetcher refreshes before cookie-using work and its startup cookie check.
Concurrent requests share one refresh; successful refreshes are cached for ten
minutes, failures back off for one minute. Refresh failures retain the last good
`cookies.txt`, so the PC being offline does not immediately break downloads.
The response is bounded and validated before an atomic mode-600 replacement.
Before reusing that ten-minute cache, fetcher checks that the local jar still
contains unexpired Instagram and YouTube/Google login cookies. If yt-dlp has
removed rejected credentials, the next operation requests fresh PC cookies through
the same tunnel immediately. This recovery shares the forced-refresh limit of
one attempt per minute, so repeated rejection cannot hammer the PC webhook.

If a cookie-using yt-dlp operation exits with an error, fetcher requests a forced
refresh, bypassing the ten-minute success cache, and retries that operation
**once** after a successful refresh. This covers downloads, metadata, startup
checks, and YouTube subtitle discovery/download. Concurrent failures reuse a
refresh completed after their first attempt began. Forced refreshes are limited
to one per minute, including persistent extraction failures; unavailable PC or
rejected cookies preserve the old jar. X downloads remain cookie-free. Process
startup, FFmpeg preparation, and Telegram upload errors do not trigger refresh.
A second yt-dlp failure is returned normally: no infinite retry loop.

Unset `COOKIE_REFRESH_URL` to disable automatic refresh entirely.

The PM2 app `fetcher-cookie-tunnel` on the deploy target runs the STCP visitor with protected
config `~/.config/fetcher-cookie-bridge/visitor.toml`; it is included in `pm2 save`.
The bot retains its existing PM2 app name `fetcher`.

Manual forced refresh (does not restart the bot):

```sh
ssh <deploy-target> 'python3 ~/fetcher/cookie_bridge/refresh.py'
```

Failure preserves the old file. A successful export proves transport/file
replacement, **not** that a platform accepts the session: verify a real media
request separately. Repeated login/challenge/network errors are not necessarily
stale cookies; do not hammer the webhook to solve unrelated extraction failures.

### Tests

```sh
python3 -m unittest discover -s cookie_bridge -v
cargo fmt --check
cargo test --locked
cargo check --locked
```

Python tests cover live-WAL export, domain/expiry/container filtering, malformed
rows, missing auth cookies, HTTP authorization, truncated/partial responses,
Netscape scope flags, and atomic client replacement with old-file preservation
on failure. Rust tests exercise the bot's refresh client and integration. Tests use isolated fake cookie fixtures, not a live bot
poller. Runtime credentials, cookies and generated PM2/FRPC configs stay outside
Git.
