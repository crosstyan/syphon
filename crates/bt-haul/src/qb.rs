use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use bt_common::torrent::TorrentMeta;
use reqwest::{Client, Response, StatusCode};
use serde::Deserialize;
use tracing::{debug, info, warn};

use crate::writer::is_padding_file;

const QB_AUTH_ATTEMPTS: usize = 3;
const QB_RECHECK_MAX_POLL_ERRORS: usize = 5;

#[derive(Debug, Clone)]
pub struct QbClient {
    base_url: String,
    user: String,
    pass: String,
    client: Client,
}

#[derive(Debug, Clone, Deserialize)]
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

#[derive(Debug, Clone, Deserialize)]
pub struct QbTorrentFile {
    #[serde(default)]
    pub index: Option<usize>,
    pub name: String,
    #[serde(default)]
    pub size: u64,
    #[serde(default)]
    pub progress: f64,
    #[serde(default)]
    pub priority: i32,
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

    /// Fetch per-file paths/progress for `hash` (`/api/v2/torrents/files`).
    pub async fn torrent_files(&self, hash: &str) -> Result<Vec<QbTorrentFile>> {
        let url = format!("{}/api/v2/torrents/files?hash={hash}", self.base_url);
        let resp = self.send_authed("files", |c| c.get(&url)).await?;
        if !resp.status().is_success() {
            bail!("qB files returned HTTP {}", resp.status());
        }
        let files: Vec<QbTorrentFile> = resp
            .json()
            .await
            .context("failed to decode qB torrent files JSON")?;
        Ok(files)
    }

    /// Ensure neither qBittorrent's WebUI file list nor local disk under `dest_root` uses `.!qB`
    /// incomplete file paths that would split bytes across parallel files.
    pub async fn ensure_no_incomplete_qb_paths(
        &self,
        hash: &str,
        meta: &TorrentMeta,
        dest_root: &Path,
    ) -> Result<()> {
        let qb_files = match self.torrent_files(hash).await {
            Ok(files) => files,
            Err(e) => {
                warn!(
                    error = %e,
                    "could not query qB /api/v2/torrents/files; falling back to local .!qB disk check"
                );
                Vec::new()
            }
        };
        let offending = detect_incomplete_qb_paths(meta, dest_root, &qb_files);
        if !offending.is_empty() {
            let preview: Vec<&str> = offending.iter().take(3).map(String::as_str).collect();
            let extra = offending.len().saturating_sub(preview.len());
            let suffix = if extra > 0 {
                format!(" (+{extra} more)")
            } else {
                String::new()
            };
            bail!(
                "qBittorrent incomplete file extension (`.!qB`) detected on {}{suffix}; \
                 disable 'Append .!qB extension to incomplete files' in qBittorrent Downloads settings \
                 (so qB renames `.!qB` files to canonical torrent paths) before running bt-haul",
                preview.join(", ")
            );
        }
        Ok(())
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

        let transition_grace = (poll_interval * 8).clamp(
            Duration::from_millis(80),
            Duration::from_secs(45),
        );
        let poll_started = Instant::now();
        let mut saw_checking = false;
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

            if is_checking_or_queued(&info.state) {
                saw_checking = true;
                tokio::time::sleep(poll_interval).await;
                continue;
            }

            let is_complete = info.amount_left == 0
                && (info.progress - 1.0).abs() < 1e-6
                && !matches!(info.state.as_str(), "error" | "missingFiles");

            // If qB hasn't yet entered queuedForChecking/checking* and still reports incomplete
            // bytes (e.g. flushing disk queue in stoppedDL), wait within transition_grace.
            if !saw_checking
                && !is_complete
                && !matches!(info.state.as_str(), "error" | "missingFiles")
                && poll_started.elapsed() < transition_grace
            {
                debug!(
                    state = %info.state,
                    amount_left = info.amount_left,
                    "waiting for home qB to transition into checking state"
                );
                tokio::time::sleep(poll_interval).await;
                continue;
            }

            if !is_complete {
                bail!(
                    "home qB final recheck finished incomplete: state={} progress={:.4}% amount_left={} B \
                     (run 'bt-haul verify-local' to audit local files vs state journal)",
                    info.state,
                    info.progress * 100.0,
                    info.amount_left
                );
            }

            return Ok(info);
        }
    }
}

fn is_checking_or_queued(state: &str) -> bool {
    state.starts_with("checking")
        || state.eq_ignore_ascii_case("queuedForChecking")
        || state.eq_ignore_ascii_case("allocating")
}

/// Return any `.!qB` incomplete paths reported by qB's `/api/v2/torrents/files` or present on disk.
pub fn detect_incomplete_qb_paths(
    meta: &TorrentMeta,
    dest_root: &Path,
    qb_files: &[QbTorrentFile],
) -> Vec<String> {
    let mut found = Vec::new();
    for f in qb_files {
        if f.name.ends_with(".!qB") && !found.contains(&f.name) {
            found.push(f.name.clone());
        }
    }

    for (file_idx, entry) in meta.files.iter().enumerate() {
        if is_padding_file(entry) {
            continue;
        }
        let expected = meta.file_disk_path(dest_root, file_idx);
        let qb_disk = append_qb_ext(&expected);
        if qb_disk.exists() {
            let disp = qb_disk.display().to_string();
            if !found.contains(&disp) {
                found.push(disp);
            }
        }
    }

    found
}

fn append_qb_ext(path: &Path) -> PathBuf {
    let mut os: OsString = path.as_os_str().to_os_string();
    os.push(".!qB");
    PathBuf::from(os)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use bt_common::torrent::TorrentFile;
    use tempfile::tempdir;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn relogins_automatically_on_403_expired_sid_and_waits_through_queued_checking() {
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
                        stop_seen_with_expired = true;
                        valid_sid = "expired-force-relogin".to_string();
                        "HTTP/1.1 403 Forbidden\r\nContent-Length: 9\r\nConnection: close\r\n\r\nForbidden"
                            .to_string()
                    } else {
                        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            .to_string()
                    }
                } else if first_line.starts_with("POST /api/v2/torrents/recheck") {
                    valid_sid = "expired-mid-recheck".to_string();
                    "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string()
                } else if first_line.starts_with("GET /api/v2/torrents/info") {
                    let k = info_srv.fetch_add(1, Ordering::SeqCst);
                    // Simulate: (0) slow transition still in stoppedDL -> (1) queuedForChecking -> (2) checkingUP -> (3) stoppedUP complete
                    let body = match k {
                        0 => {
                            r#"[{"hash":"abc","state":"stoppedDL","progress":0.4,"amount_left":600,"dlspeed":0,"upspeed":0}]"#
                        }
                        1 => {
                            r#"[{"hash":"abc","state":"queuedForChecking","progress":0.4,"amount_left":600,"dlspeed":0,"upspeed":0}]"#
                        }
                        2 => {
                            r#"[{"hash":"abc","state":"checkingUP","progress":0.7,"amount_left":300,"dlspeed":0,"upspeed":0}]"#
                        }
                        _ => {
                            r#"[{"hash":"abc","state":"stoppedUP","progress":1.0,"amount_left":0,"dlspeed":0,"upspeed":0}]"#
                        }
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

        let qb = QbClient::new(format!("http://{addr}"), "admin".into(), "secret".into()).unwrap();
        qb.login().await.unwrap();
        qb.stop_torrent("abc").await.unwrap();
        let final_info = qb
            .finalize_recheck_with_intervals(
                "abc",
                Duration::from_millis(10),
                Duration::from_millis(10),
                Duration::from_millis(15),
            )
            .await
            .unwrap();

        assert_eq!(final_info.state, "stoppedUP");
        assert!((final_info.progress - 1.0).abs() < f64::EPSILON);
        assert_eq!(final_info.amount_left, 0);
        assert_eq!(info_calls.load(Ordering::SeqCst), 4);
        assert_eq!(login_calls.load(Ordering::SeqCst), 4);

        srv.abort();
    }

    #[tokio::test]
    async fn finalize_recheck_fails_when_amount_left_nonzero() {
        let _ = rustls::crypto::CryptoProvider::install_default(rustls_rustcrypto::provider());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let info_calls = Arc::new(AtomicUsize::new(0));
        let info_srv = info_calls.clone();

        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = [0u8; 2048];
                let Ok(n) = stream.read(&mut buf).await else {
                    continue;
                };
                if n == 0 {
                    continue;
                }
                let req = String::from_utf8_lossy(&buf[..n]);
                let first_line = req.lines().next().unwrap_or("");
                let resp = if first_line.starts_with("POST /api/v2/auth/login") {
                    "HTTP/1.1 200 OK\r\nSet-Cookie: SID=ok; Path=/\r\nContent-Length: 3\r\nConnection: close\r\n\r\nOk.".to_string()
                } else if first_line.starts_with("GET /api/v2/torrents/info") {
                    let k = info_srv.fetch_add(1, Ordering::SeqCst);
                    let body = if k == 0 {
                        r#"[{"hash":"abc","state":"checkingDL","progress":0.5,"amount_left":500,"dlspeed":0,"upspeed":0}]"#
                    } else {
                        r#"[{"hash":"abc","state":"stoppedDL","progress":0.95,"amount_left":50,"dlspeed":0,"upspeed":0}]"#
                    };
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    )
                } else {
                    "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string()
                };
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.shutdown().await;
            }
        });

        let qb = QbClient::new(format!("http://{addr}"), "admin".into(), String::new()).unwrap();
        let err = qb
            .finalize_recheck_with_intervals(
                "abc",
                Duration::from_millis(5),
                Duration::from_millis(5),
                Duration::from_millis(10),
            )
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("amount_left=50"));

        srv.abort();
    }

    #[test]
    fn detects_incomplete_qb_paths_from_api_and_disk() {
        let dir = tempdir().unwrap();
        let meta = TorrentMeta {
            name: "bundle".into(),
            is_multi_file: true,
            is_private: false,
            infohash_bytes: [0u8; 20],
            infohash_hex: "00".repeat(20),
            piece_length: 8,
            total_size: 16,
            piece_hashes: vec![[0u8; 20]; 2],
            files: vec![
                TorrentFile {
                    rel_path: PathBuf::from("a.bin"),
                    offset: 0,
                    length: 8,
                    is_padding: false,
                },
                TorrentFile {
                    rel_path: PathBuf::from("sub/b.bin"),
                    offset: 8,
                    length: 8,
                    is_padding: false,
                },
            ],
        };

        std::fs::create_dir_all(dir.path().join("bundle/sub")).unwrap();
        std::fs::write(dir.path().join("bundle/sub/b.bin.!qB"), b"partial").unwrap();

        let api_files = vec![QbTorrentFile {
            index: Some(0),
            name: "bundle/a.bin.!qB".into(),
            size: 8,
            progress: 0.5,
            priority: 1,
        }];
        let found = detect_incomplete_qb_paths(&meta, dir.path(), &api_files);
        assert_eq!(found.len(), 2);
        assert!(found[0].ends_with("a.bin.!qB"));
        assert!(found[1].ends_with("b.bin.!qB"));
    }
}
