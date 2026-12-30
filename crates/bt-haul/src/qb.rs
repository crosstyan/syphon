use std::time::Duration;

use anyhow::{Context, Result, bail};
use reqwest::{Client, Response, StatusCode};
use serde::Deserialize;
use tracing::{debug, info, warn};

const QB_AUTH_ATTEMPTS: usize = 3;
const QB_RECHECK_MAX_POLL_ERRORS: usize = 5;

#[derive(Debug, Clone)]
pub struct QbClient {
    base_url: String,
    user: String,
    pass: String,
    client: Client,
}

#[derive(Debug, Deserialize)]
pub struct QbTorrentInfo {
    pub hash: String,
    pub state: String,
    pub progress: f64,
    pub amount_left: i64,
    pub dlspeed: i64,
    pub upspeed: i64,
    #[serde(default)]
    pub uploaded: i64,
    #[serde(default)]
    pub downloaded: i64,
    #[serde(default)]
    pub total_size: i64,
    #[serde(default)]
    pub ratio: f64,
}

impl QbClient {
    pub fn new(base_url: String, user: String, pass: String) -> Result<Self> {
        let client = Client::builder()
            .no_proxy()
            .cookie_store(true)
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .build()
            .context("failed to build qB WebUI HTTP client")?;
        Ok(Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            user,
            pass,
            client,
        })
    }

    pub async fn login(&self) -> Result<()> {
        let url = format!("{}/api/v2/auth/login", self.base_url);
        for attempt in 1..=QB_AUTH_ATTEMPTS {
            let resp = match self
                .client
                .post(&url)
                .form(&[("username", &self.user), ("password", &self.pass)])
                .send()
                .await
            {
                Ok(r) => r,
                Err(e) if attempt < QB_AUTH_ATTEMPTS => {
                    warn!(attempt, error = %e, "qB login transport error; retrying");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
                Err(e) => return Err(e).with_context(|| format!("qB login request failed: {url}")),
            };
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            if !status.is_success() || body.trim() == "Fails." {
                bail!("qB WebUI login failed: status={status} body={body:?}");
            }
            debug!("logged into home qBittorrent WebUI");
            return Ok(());
        }
        unreachable!("login retry loop always returns on final attempt")
    }

    async fn send_authed<F>(&self, op: &'static str, mut build_req: F) -> Result<Response>
    where
        F: FnMut(&Client) -> reqwest::RequestBuilder,
    {
        for attempt in 1..=QB_AUTH_ATTEMPTS {
            let resp = match build_req(&self.client).send().await {
                Ok(r) => r,
                Err(e) if attempt < QB_AUTH_ATTEMPTS => {
                    warn!(op, attempt, error = %e, "qB request failed; retrying");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
                Err(e) => return Err(e).with_context(|| format!("qB {op} request failed")),
            };

            let status = resp.status();
            if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN)
                && attempt < QB_AUTH_ATTEMPTS
            {
                info!(
                    op,
                    status = %status,
                    attempt,
                    "qB session cookie expired (401/403); re-authenticating"
                );
                self.login().await?;
                continue;
            }
            return Ok(resp);
        }
        unreachable!("send_authed retry loop always returns on final attempt")
    }

    /// Fetch live piece states: 0 = not downloaded, 1 = downloading, 2 = downloaded.
    pub async fn piece_states(&self, hash: &str) -> Result<Vec<u8>> {
        let url = format!("{}/api/v2/torrents/pieceStates?hash={hash}", self.base_url);
        let resp = self.send_authed("pieceStates", |c| c.get(&url)).await?;
        if !resp.status().is_success() {
            bail!("qB pieceStates returned HTTP {}", resp.status());
        }
        let states: Vec<u8> = resp
            .json()
            .await
            .context("failed to decode qB pieceStates JSON")?;
        Ok(states)
    }

    pub async fn torrent_info(&self, hash: &str) -> Result<Option<QbTorrentInfo>> {
        let url = format!("{}/api/v2/torrents/info?hashes={hash}", self.base_url);
        let resp = self.send_authed("info", |c| c.get(&url)).await?;
        if !resp.status().is_success() {
            bail!("qB info returned HTTP {}", resp.status());
        }
        let mut list: Vec<QbTorrentInfo> = resp.json().await.context("invalid qB info JSON")?;
        Ok(list.pop())
    }

    /// Stop/pause torrent (tries qB 5.x `/stop`, falls back to qB 4.x `/pause`).
    pub async fn stop_torrent(&self, hash: &str) -> Result<()> {
        let stop_url = format!("{}/api/v2/torrents/stop", self.base_url);
        let resp = self
            .send_authed("stop", |c| c.post(&stop_url).form(&[("hashes", hash)]))
            .await?;
        if resp.status().is_success() {
            return Ok(());
        }
        if resp.status() == StatusCode::NOT_FOUND {
            let pause_url = format!("{}/api/v2/torrents/pause", self.base_url);
            let r2 = self
                .send_authed("pause", |c| c.post(&pause_url).form(&[("hashes", hash)]))
                .await?;
            if r2.status().is_success() {
                return Ok(());
            }
            bail!("qB pause fallback returned HTTP {}", r2.status());
        }
        bail!("qB stop returned HTTP {}", resp.status());
    }

    /// Start/resume torrent (tries qB 5.x `/start`, falls back to qB 4.x `/resume`).
    pub async fn start_torrent(&self, hash: &str) -> Result<()> {
        let start_url = format!("{}/api/v2/torrents/start", self.base_url);
        let resp = self
            .send_authed("start", |c| c.post(&start_url).form(&[("hashes", hash)]))
            .await?;
        if resp.status().is_success() {
            return Ok(());
        }
        if resp.status() == StatusCode::NOT_FOUND {
            let resume_url = format!("{}/api/v2/torrents/resume", self.base_url);
            let r2 = self
                .send_authed("resume", |c| c.post(&resume_url).form(&[("hashes", hash)]))
                .await?;
            if r2.status().is_success() {
                return Ok(());
            }
            bail!("qB resume fallback returned HTTP {}", r2.status());
        }
        bail!("qB start returned HTTP {}", resp.status());
    }

    pub async fn recheck_torrent(&self, hash: &str) -> Result<()> {
        let url = format!("{}/api/v2/torrents/recheck", self.base_url);
        let resp = self
            .send_authed("recheck", |c| c.post(&url).form(&[("hashes", hash)]))
            .await?;
        if !resp.status().is_success() {
            bail!("qB recheck returned HTTP {}", resp.status());
        }
        Ok(())
    }

    pub async fn finalize_recheck(&self, hash: &str) -> Result<QbTorrentInfo> {
        self.finalize_recheck_with_intervals(
            hash,
            Duration::from_secs(2),
            Duration::from_secs(3),
            Duration::from_secs(5),
        )
        .await
    }

    async fn finalize_recheck_with_intervals(
        &self,
        hash: &str,
        post_stop_delay: Duration,
        post_recheck_delay: Duration,
        poll_interval: Duration,
    ) -> Result<QbTorrentInfo> {
        // Proactively refresh SID after long multi-hour hauls (in addition to reactive 401/403 re-login).
        self.login().await?;

        info!(hash, "pausing home qB torrent before final recheck");
        self.stop_torrent(hash).await?;
        tokio::time::sleep(post_stop_delay).await;

        info!(hash, "triggering final force recheck on home qB");
        self.recheck_torrent(hash).await?;
        tokio::time::sleep(post_recheck_delay).await;

        let mut consecutive_poll_errors = 0usize;
        loop {
            let info = match self.torrent_info(hash).await {
                Ok(Some(info)) => {
                    consecutive_poll_errors = 0;
                    info
                }
                Ok(None) => bail!("torrent disappeared from home qB during recheck"),
                Err(e) => {
                    consecutive_poll_errors += 1;
                    if consecutive_poll_errors >= QB_RECHECK_MAX_POLL_ERRORS {
                        return Err(e).context("qB recheck status polling failed repeatedly");
                    }
                    warn!(
                        attempt = consecutive_poll_errors,
                        error = %e,
                        "transient qB recheck status poll error; retrying"
                    );
                    tokio::time::sleep(poll_interval).await;
                    continue;
                }
            };
            info!(
                state = %info.state,
                progress_pct = format!("{:.2}", info.progress * 100.0),
                amount_left = info.amount_left,
                "home qB recheck progress"
            );
            if !info.state.starts_with("checking") {
                return Ok(info);
            }
            tokio::time::sleep(poll_interval).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn relogins_automatically_on_403_expired_sid_during_stop_and_finalize() {
        let _ = rustls::crypto::CryptoProvider::install_default(rustls_rustcrypto::provider());

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let login_calls = Arc::new(AtomicUsize::new(0));
        let info_calls = Arc::new(AtomicUsize::new(0));
        let login_srv = login_calls.clone();
        let info_srv = info_calls.clone();

        let srv = tokio::spawn(async move {
            let mut valid_sid = String::new();
            let mut stop_seen_with_expired = false;
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = [0u8; 4096];
                let Ok(n) = stream.read(&mut buf).await else {
                    continue;
                };
                if n == 0 {
                    continue;
                }
                let req = String::from_utf8_lossy(&buf[..n]);
                let first_line = req.lines().next().unwrap_or("");
                let cookie_line = req
                    .lines()
                    .find(|l| l.to_ascii_lowercase().starts_with("cookie:"))
                    .unwrap_or("");

                let resp = if first_line.starts_with("POST /api/v2/auth/login") {
                    let count = login_srv.fetch_add(1, Ordering::SeqCst) + 1;
                    valid_sid = format!("sid{count}");
                    format!(
                        "HTTP/1.1 200 OK\r\nSet-Cookie: SID={valid_sid}; Path=/\r\nContent-Length: 3\r\nConnection: close\r\n\r\nOk."
                    )
                } else if !cookie_line.contains(&format!("SID={valid_sid}")) {
                    "HTTP/1.1 403 Forbidden\r\nContent-Length: 9\r\nConnection: close\r\n\r\nForbidden"
                        .to_string()
                } else if first_line.starts_with("POST /api/v2/torrents/stop") {
                    if !stop_seen_with_expired {
                        // Simulate SID expiring after initial login!
                        stop_seen_with_expired = true;
                        valid_sid = "expired-force-relogin".to_string();
                        "HTTP/1.1 403 Forbidden\r\nContent-Length: 9\r\nConnection: close\r\n\r\nForbidden"
                            .to_string()
                    } else {
                        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_string()
                    }
                } else if first_line.starts_with("POST /api/v2/torrents/recheck") {
                    // Simulate SID expiring again right before the first /info poll!
                    valid_sid = "expired-mid-recheck".to_string();
                    "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string()
                } else if first_line.starts_with("GET /api/v2/torrents/info") {
                    let k = info_srv.fetch_add(1, Ordering::SeqCst);
                    let body = if k == 0 {
                        r#"[{"hash":"abc","state":"checkingUP","progress":0.5,"amount_left":100,"dlspeed":0,"upspeed":0}]"#
                    } else {
                        r#"[{"hash":"abc","state":"stoppedUP","progress":1.0,"amount_left":0,"dlspeed":0,"upspeed":0}]"#
                    };
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    )
                } else {
                    "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        .to_string()
                };

                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.shutdown().await;
            }
        });

        let qb = QbClient::new(format!("http://{addr}"), "admin".into(), "changeme-example".into()).unwrap();
        qb.login().await.unwrap();
        // Reactive 403 re-login on direct stop_torrent:
        qb.stop_torrent("abc").await.unwrap();
        // Proactive + reactive mid-recheck 403 re-login during finalize_recheck:
        let final_info = qb
            .finalize_recheck_with_intervals(
                "abc",
                Duration::from_millis(10),
                Duration::from_millis(10),
                Duration::from_millis(10),
            )
            .await
            .unwrap();

        assert_eq!(final_info.state, "stoppedUP");
        assert!((final_info.progress - 1.0).abs() < f64::EPSILON);
        assert_eq!(final_info.amount_left, 0);
        // 1 initial + 1 reactive on stop_torrent 403 + 1 proactive on finalize + 1 reactive mid-recheck 403 = 4
        assert_eq!(login_calls.load(Ordering::SeqCst), 4);

        srv.abort();
    }
}
