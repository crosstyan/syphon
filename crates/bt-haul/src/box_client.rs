use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use bt_common::api::{
    AckRequest, AckResponse, HealthResponse, LeaseRequest, LeaseResponse, PurgeResponse,
    StatusResponse,
};
use futures::StreamExt;
use reqwest::header::{AUTHORIZATION, RANGE};
use reqwest::{Client, Proxy, StatusCode};
use serde::de::DeserializeOwned;
use tokio::time::timeout;
use tracing::{debug, warn};

const CHUNK_STALL_TIMEOUT: Duration = Duration::from_secs(45);
const MAX_PULL_ATTEMPTS: usize = 5;
const CTRL_MAX_ATTEMPTS: usize = 4;
const STARTUP_HEALTH_ATTEMPTS: usize = 5;
const CTRL_RETRY_BACKOFF_SECS: [u64; 4] = [1, 2, 3, 5];

#[derive(Debug, Clone)]
pub struct BoxEndpointSpec {
    pub name: String,
    pub base_url: String,
    pub proxy: Option<String>,
    pub token: Option<String>,
}

impl BoxEndpointSpec {
    /// Parse `--box name=http://host:port` or `--box name=http://host:port@socks5h://...`
    /// (`@none` or `@direct` disables the default proxy for that box).
    pub fn parse(raw: &str, default_proxy: Option<&str>, default_token: Option<&str>) -> Result<Self> {
        let (name, rest) = raw
            .split_once('=')
            .ok_or_else(|| anyhow!("invalid --box {raw:?}; expected name=http://host:port[@proxy]"))?;
        let (url, proxy) = if let Some((u, p)) = rest.split_once('@') {
            let p_opt = if p.is_empty() || p.eq_ignore_ascii_case("none") || p.eq_ignore_ascii_case("direct") {
                None
            } else {
                Some(p.to_string())
            };
            (u, p_opt)
        } else {
            let p_opt = default_proxy.and_then(|p| {
                if p.is_empty() || p.eq_ignore_ascii_case("none") || p.eq_ignore_ascii_case("direct") {
                    None
                } else {
                    Some(p.to_string())
                }
            });
            (rest, p_opt)
        };

        if name.trim().is_empty() || !url.starts_with("http") {
            bail!("invalid --box {raw:?}; expected name=http://...");
        }

        Ok(Self {
            name: name.trim().to_string(),
            base_url: url.trim_end_matches('/').to_string(),
            proxy,
            token: default_token.map(ToString::to_string),
        })
    }
}

#[derive(Clone)]
pub struct BoxClient {
    name: String,
    base_url: String,
    token: Option<String>,
    ctrl_client: Client,
    stream_client: Client,
}

impl BoxClient {
    pub fn new(spec: &BoxEndpointSpec) -> Result<Self> {
        let mut ctrl_builder = Client::builder()
            .connect_timeout(Duration::from_secs(30))
            .timeout(Duration::from_secs(45))
            .tcp_keepalive(Duration::from_secs(30));
        let mut stream_builder = Client::builder()
            .connect_timeout(Duration::from_secs(20))
            .tcp_keepalive(Duration::from_secs(30));

        if let Some(proxy_url) = &spec.proxy {
            let p1 = Proxy::all(proxy_url)
                .with_context(|| format!("invalid proxy URL {proxy_url:?} for box {}", spec.name))?
                .no_proxy(None);
            let p2 = Proxy::all(proxy_url)?.no_proxy(None);
            ctrl_builder = ctrl_builder.proxy(p1);
            stream_builder = stream_builder.proxy(p2);
        } else {
            ctrl_builder = ctrl_builder.no_proxy();
            stream_builder = stream_builder.no_proxy();
        }

        Ok(Self {
            name: spec.name.clone(),
            base_url: spec.base_url.clone(),
            token: spec.token.clone(),
            ctrl_client: ctrl_builder.build().context("failed to build control client")?,
            stream_client: stream_builder.build().context("failed to build stream client")?,
        })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    fn apply_auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        if let Some(tok) = &self.token {
            req.header(AUTHORIZATION, format!("Bearer {tok}"))
        } else {
            req
        }
    }

    async fn send_ctrl_json<T, F>(
        &self,
        op: &'static str,
        max_attempts: usize,
        mut build_req: F,
    ) -> Result<T>
    where
        T: DeserializeOwned,
        F: FnMut() -> reqwest::RequestBuilder,
    {
        let attempts = max_attempts.max(1);
        for attempt in 1..=attempts {
            let backoff =
                CTRL_RETRY_BACKOFF_SECS[(attempt - 1).min(CTRL_RETRY_BACKOFF_SECS.len() - 1)];
            let resp = match build_req().send().await {
                Ok(r) => r,
                Err(e) => {
                    if attempt < attempts {
                        warn!(
                            box_id = %self.name,
                            op,
                            attempt,
                            max_attempts = attempts,
                            backoff_sec = backoff,
                            error = %e,
                            "transient control RPC failure; retrying"
                        );
                        tokio::time::sleep(Duration::from_secs(backoff)).await;
                        continue;
                    }
                    return Err(e).with_context(|| {
                        format!("[{}] {op} failed after {attempts} attempts", self.name)
                    });
                }
            };

            let status = resp.status();
            if matches!(
                status,
                StatusCode::BAD_GATEWAY
                    | StatusCode::SERVICE_UNAVAILABLE
                    | StatusCode::GATEWAY_TIMEOUT
            ) && attempt < attempts
            {
                warn!(
                    box_id = %self.name,
                    op,
                    attempt,
                    max_attempts = attempts,
                    backoff_sec = backoff,
                    status = %status,
                    "transient control HTTP status; retrying"
                );
                tokio::time::sleep(Duration::from_secs(backoff)).await;
                continue;
            }
            if !status.is_success() {
                let text = resp.text().await.unwrap_or_default();
                if text.is_empty() {
                    bail!("[{}] {op} returned HTTP {status}", self.name);
                }
                bail!("[{}] {op} HTTP {status}: {text}", self.name);
            }

            match resp.json::<T>().await {
                Ok(parsed) => return Ok(parsed),
                Err(e) => {
                    if !e.is_decode() && attempt < attempts {
                        warn!(
                            box_id = %self.name,
                            op,
                            attempt,
                            max_attempts = attempts,
                            backoff_sec = backoff,
                            error = %e,
                            "transient control response read failure; retrying"
                        );
                        tokio::time::sleep(Duration::from_secs(backoff)).await;
                        continue;
                    }
                    return Err(e).with_context(|| format!("[{}] invalid {op} JSON", self.name));
                }
            }
        }
        unreachable!("retry loop always returns on final attempt")
    }

    pub async fn health(&self) -> Result<HealthResponse> {
        let url = format!("{}/health", self.base_url);
        self.send_ctrl_json("GET /health", CTRL_MAX_ATTEMPTS, || {
            self.apply_auth(self.ctrl_client.get(&url))
        })
        .await
    }

    pub async fn health_startup(&self) -> Result<HealthResponse> {
        let url = format!("{}/health", self.base_url);
        self.send_ctrl_json("GET /health", STARTUP_HEALTH_ATTEMPTS, || {
            self.apply_auth(self.ctrl_client.get(&url))
        })
        .await
    }

    pub async fn status(&self) -> Result<StatusResponse> {
        let url = format!("{}/status", self.base_url);
        self.send_ctrl_json("GET /status", CTRL_MAX_ATTEMPTS, || {
            self.apply_auth(self.ctrl_client.get(&url))
        })
        .await
    }

    pub async fn upload_torrent(&self, torrent_bytes: Vec<u8>) -> Result<HealthResponse> {
        let url = format!("{}/torrent", self.base_url);
        self.send_ctrl_json("POST /torrent", CTRL_MAX_ATTEMPTS, || {
            self.apply_auth(self.ctrl_client.post(&url))
                .body(torrent_bytes.clone())
        })
        .await
    }

    pub async fn lease(&self, add: Vec<u32>, cancel: Vec<u32>) -> Result<LeaseResponse> {
        self.lease_with_mode(add, cancel, false).await
    }

    pub async fn lease_seed(&self, add: Vec<u32>) -> Result<LeaseResponse> {
        self.lease_with_mode(add, Vec::new(), true).await
    }

    async fn lease_with_mode(
        &self,
        add: Vec<u32>,
        cancel: Vec<u32>,
        seed_only: bool,
    ) -> Result<LeaseResponse> {
        let url = format!("{}/lease", self.base_url);
        let req = LeaseRequest {
            add,
            cancel,
            seed_only,
        };
        self.send_ctrl_json("POST /lease", CTRL_MAX_ATTEMPTS, || {
            self.apply_auth(self.ctrl_client.post(&url)).json(&req)
        })
        .await
    }

    pub async fn ack(&self, pieces: Vec<u32>) -> Result<AckResponse> {
        self.ack_with_purge(pieces, false).await
    }

    pub async fn ack_with_purge(&self, pieces: Vec<u32>, purge: bool) -> Result<AckResponse> {
        let url = format!("{}/ack", self.base_url);
        let req = AckRequest { pieces, purge };
        self.send_ctrl_json("POST /ack", CTRL_MAX_ATTEMPTS, || {
            self.apply_auth(self.ctrl_client.post(&url)).json(&req)
        })
        .await
    }

    pub async fn purge(&self) -> Result<PurgeResponse> {
        let url = format!("{}/purge", self.base_url);
        self.send_ctrl_json("POST /purge", CTRL_MAX_ATTEMPTS, || {
            self.apply_auth(self.ctrl_client.post(&url))
        })
        .await
    }

    /// Download exact `expected_len` bytes of `piece` with per-chunk stall timeout and
    /// byte-accurate HTTP `Range` resume on transient mid-stream drops.
    pub async fn fetch_piece(&self, piece: u32, expected_len: u64) -> Result<Vec<u8>> {
        let expected_usize = usize::try_from(expected_len)?;
        let mut buf = Vec::with_capacity(expected_usize);
        let url = format!("{}/piece/{piece}", self.base_url);

        for attempt in 1..=MAX_PULL_ATTEMPTS {
            let got = buf.len() as u64;
            if got == expected_len {
                return Ok(buf);
            }

            let mut req = self.apply_auth(self.stream_client.get(&url));
            if got > 0 {
                req = req.header(RANGE, format!("bytes={got}-{}", expected_len - 1));
            }

            let resp = match req.send().await {
                Ok(r) => r,
                Err(e) => {
                    warn!(
                        box_id = %self.name,
                        piece,
                        attempt,
                        got,
                        error = %e,
                        "GET /piece send failed; retrying"
                    );
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                }
            };

            let status = resp.status();
            if status == StatusCode::NOT_FOUND {
                bail!("[{}] piece {piece} no longer ready (404)", self.name);
            }
            if got == 0 && status != StatusCode::OK {
                bail!("[{}] GET /piece/{piece} returned HTTP {status}", self.name);
            }
            if got > 0 && status != StatusCode::PARTIAL_CONTENT {
                // Server returned 200 full body instead of 206; reset buffer to avoid corruption.
                if status == StatusCode::OK {
                    buf.clear();
                } else {
                    bail!(
                        "[{}] Range GET /piece/{piece} returned HTTP {status}",
                        self.name
                    );
                }
            }

            let mut stream = resp.bytes_stream();
            let mut stream_err = None;
            loop {
                match timeout(CHUNK_STALL_TIMEOUT, stream.next()).await {
                    Ok(Some(Ok(chunk))) => {
                        if buf.len() + chunk.len() > expected_usize {
                            bail!(
                                "[{}] piece {piece} overflowed expected_len={expected_len}",
                                self.name
                            );
                        }
                        buf.extend_from_slice(&chunk);
                    }
                    Ok(Some(Err(e))) => {
                        stream_err = Some(format!("stream error: {e}"));
                        break;
                    }
                    Ok(None) => break,
                    Err(_) => {
                        stream_err = Some(format!(
                            "chunk stall timeout ({}s)",
                            CHUNK_STALL_TIMEOUT.as_secs()
                        ));
                        break;
                    }
                }
            }

            if buf.len() == expected_usize {
                return Ok(buf);
            }

            debug!(
                box_id = %self.name,
                piece,
                attempt,
                got = buf.len(),
                expected = expected_usize,
                reason = stream_err.as_deref().unwrap_or("short EOF"),
                "short piece read; will resume via Range"
            );
            tokio::time::sleep(Duration::from_secs(1)).await;
        }

        bail!(
            "[{}] failed to fetch piece {piece} after {MAX_PULL_ATTEMPTS} attempts (got {}/{expected_usize} bytes)",
            self.name,
            buf.len()
        )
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
    async fn health_startup_retries_transient_connection_drops() {
        let _ = rustls::crypto::CryptoProvider::install_default(rustls_rustcrypto::provider());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_srv = accepts.clone();

        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let n = accepts_srv.fetch_add(1, Ordering::SeqCst);
                if n < 2 {
                    // Simulate relay closing the TCP stream before sending any HTTP response.
                    drop(stream);
                    continue;
                }
                let mut req_buf = [0u8; 1024];
                let _ = stream.read(&mut req_buf).await;
                let body = r#"{"ok":true,"loaded":false,"infohash":null,"num_pieces":0,"piece_length":0,"total_size":0}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.shutdown().await;
                break;
            }
        });

        let spec = BoxEndpointSpec::parse(&format!("flaky=http://{addr}@none"), None, None).unwrap();
        let client = BoxClient::new(&spec).unwrap();
        let health = client.health_startup().await.unwrap();
        assert!(health.ok);
        assert!(!health.loaded);
        assert_eq!(accepts.load(Ordering::SeqCst), 3);

        srv.await.unwrap();
    }
}
