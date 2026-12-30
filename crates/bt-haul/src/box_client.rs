use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use bt_common::api::{
    AckRequest, AckResponse, HealthResponse, LeaseRequest, LeaseResponse, PurgeResponse,
    StatusResponse,
};
use futures::StreamExt;
use reqwest::header::{AUTHORIZATION, CONTENT_RANGE, RANGE};
use reqwest::{Client, Proxy, StatusCode};
use serde::de::DeserializeOwned;
use tokio::time::timeout;
use tracing::{debug, warn};

use crate::error::HaulError;

const DEFAULT_CHUNK_STALL_TIMEOUT: Duration = Duration::from_secs(45);
const DEFAULT_MAX_PULL_ATTEMPTS: usize = 5;
const DEFAULT_CTRL_MAX_ATTEMPTS: usize = 4;
const DEFAULT_STARTUP_HEALTH_ATTEMPTS: usize = 5;
const DEFAULT_RETRY_BACKOFF_SECS: [u64; 4] = [1, 2, 3, 5];

#[derive(Debug, Clone)]
pub struct BoxClientTuning {
    pub ctrl_connect_timeout: Duration,
    pub ctrl_timeout: Duration,
    pub stream_connect_timeout: Duration,
    pub chunk_stall_timeout: Duration,
    pub ctrl_max_attempts: usize,
    pub startup_health_attempts: usize,
    pub max_pull_attempts: usize,
    pub retry_backoffs: Vec<Duration>,
    pub pull_retry_delay: Duration,
}

impl Default for BoxClientTuning {
    fn default() -> Self {
        Self {
            ctrl_connect_timeout: Duration::from_secs(30),
            ctrl_timeout: Duration::from_secs(45),
            stream_connect_timeout: Duration::from_secs(20),
            chunk_stall_timeout: DEFAULT_CHUNK_STALL_TIMEOUT,
            ctrl_max_attempts: DEFAULT_CTRL_MAX_ATTEMPTS,
            startup_health_attempts: DEFAULT_STARTUP_HEALTH_ATTEMPTS,
            max_pull_attempts: DEFAULT_MAX_PULL_ATTEMPTS,
            retry_backoffs: DEFAULT_RETRY_BACKOFF_SECS
                .into_iter()
                .map(Duration::from_secs)
                .collect(),
            pull_retry_delay: Duration::from_secs(1),
        }
    }
}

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
    pub fn parse(
        raw: &str,
        default_proxy: Option<&str>,
        default_token: Option<&str>,
    ) -> Result<Self> {
        let (name, rest) = raw.split_once('=').ok_or_else(|| {
            anyhow!("invalid --box {raw:?}; expected name=http://host:port[@proxy]")
        })?;
        let (url, proxy) = if let Some((u, p)) = rest.split_once('@') {
            let p_opt = if p.is_empty()
                || p.eq_ignore_ascii_case("none")
                || p.eq_ignore_ascii_case("direct")
            {
                None
            } else {
                Some(p.to_string())
            };
            (u, p_opt)
        } else {
            let p_opt = default_proxy.and_then(|p| {
                if p.is_empty()
                    || p.eq_ignore_ascii_case("none")
                    || p.eq_ignore_ascii_case("direct")
                {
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
    tuning: BoxClientTuning,
}

impl BoxClient {
    pub fn new(spec: &BoxEndpointSpec) -> Result<Self> {
        Self::new_with_tuning(spec, BoxClientTuning::default())
    }

    pub fn new_with_tuning(spec: &BoxEndpointSpec, tuning: BoxClientTuning) -> Result<Self> {
        let mut ctrl_builder = Client::builder()
            .connect_timeout(tuning.ctrl_connect_timeout)
            .timeout(tuning.ctrl_timeout)
            .tcp_keepalive(Duration::from_secs(30));
        let mut stream_builder = Client::builder()
            .connect_timeout(tuning.stream_connect_timeout)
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
            ctrl_client: ctrl_builder
                .build()
                .context("failed to build control client")?,
            stream_client: stream_builder
                .build()
                .context("failed to build stream client")?,
            tuning,
        })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    fn backoff_for_attempt(&self, attempt: usize) -> Duration {
        if self.tuning.retry_backoffs.is_empty() {
            return Duration::from_millis(50);
        }
        let idx = attempt
            .saturating_sub(1)
            .min(self.tuning.retry_backoffs.len() - 1);
        self.tuning.retry_backoffs[idx]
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
    ) -> Result<T, HaulError>
    where
        T: DeserializeOwned,
        F: FnMut() -> reqwest::RequestBuilder,
    {
        let attempts = max_attempts.max(1);
        for attempt in 1..=attempts {
            let backoff = self.backoff_for_attempt(attempt);
            let resp = match build_req().send().await {
                Ok(r) => r,
                Err(e) => {
                    if attempt < attempts {
                        warn!(
                            box_id = %self.name,
                            op,
                            attempt,
                            max_attempts = attempts,
                            backoff_ms = backoff.as_millis() as u64,
                            error = %e,
                            "transient control RPC failure; retrying"
                        );
                        tokio::time::sleep(backoff).await;
                        continue;
                    }
                    return Err(HaulError::Transport {
                        box_name: self.name.clone(),
                        op: op.to_string(),
                        detail: format!("failed after {attempts} attempts: {e}"),
                    });
                }
            };

            let status = resp.status();
            if is_transient_http_status(status) && attempt < attempts {
                warn!(
                    box_id = %self.name,
                    op,
                    attempt,
                    max_attempts = attempts,
                    backoff_ms = backoff.as_millis() as u64,
                    status = %status,
                    "transient control HTTP status; retrying"
                );
                tokio::time::sleep(backoff).await;
                continue;
            }
            if !status.is_success() {
                let text = resp.text().await.unwrap_or_default();
                return Err(HaulError::HttpStatus {
                    box_name: self.name.clone(),
                    op: op.to_string(),
                    status: status.as_u16(),
                    body: text,
                });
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
                            backoff_ms = backoff.as_millis() as u64,
                            error = %e,
                            "transient control response read failure; retrying"
                        );
                        tokio::time::sleep(backoff).await;
                        continue;
                    }
                    return Err(HaulError::Transport {
                        box_name: self.name.clone(),
                        op: op.to_string(),
                        detail: format!("invalid JSON response: {e}"),
                    });
                }
            }
        }
        unreachable!("retry loop always returns on final attempt")
    }

    pub async fn health(&self) -> Result<HealthResponse, HaulError> {
        let url = format!("{}/health", self.base_url);
        self.send_ctrl_json("GET /health", self.tuning.ctrl_max_attempts, || {
            self.apply_auth(self.ctrl_client.get(&url))
        })
        .await
    }

    pub async fn health_startup(&self) -> Result<HealthResponse, HaulError> {
        let url = format!("{}/health", self.base_url);
        self.send_ctrl_json("GET /health", self.tuning.startup_health_attempts, || {
            self.apply_auth(self.ctrl_client.get(&url))
        })
        .await
    }

    pub async fn status(&self) -> Result<StatusResponse, HaulError> {
        let url = format!("{}/status", self.base_url);
        self.send_ctrl_json("GET /status", self.tuning.ctrl_max_attempts, || {
            self.apply_auth(self.ctrl_client.get(&url))
        })
        .await
    }

    pub async fn upload_torrent(&self, torrent_bytes: Vec<u8>) -> Result<HealthResponse, HaulError> {
        let url = format!("{}/torrent", self.base_url);
        self.send_ctrl_json("POST /torrent", self.tuning.ctrl_max_attempts, || {
            self.apply_auth(self.ctrl_client.post(&url))
                .body(torrent_bytes.clone())
        })
        .await
    }

    pub async fn lease(&self, add: Vec<u32>, cancel: Vec<u32>) -> Result<LeaseResponse, HaulError> {
        self.lease_with_mode(add, cancel, false).await
    }

    pub async fn lease_seed(&self, add: Vec<u32>) -> Result<LeaseResponse, HaulError> {
        self.lease_with_mode(add, Vec::new(), true).await
    }

    pub async fn lease_seed_replace(
        &self,
        add: Vec<u32>,
        cancel: Vec<u32>,
    ) -> Result<LeaseResponse, HaulError> {
        self.lease_with_mode(add, cancel, true).await
    }

    async fn lease_with_mode(
        &self,
        add: Vec<u32>,
        cancel: Vec<u32>,
        seed_only: bool,
    ) -> Result<LeaseResponse, HaulError> {
        let url = format!("{}/lease", self.base_url);
        let req = LeaseRequest {
            add,
            cancel,
            seed_only,
        };
        self.send_ctrl_json("POST /lease", self.tuning.ctrl_max_attempts, || {
            self.apply_auth(self.ctrl_client.post(&url)).json(&req)
        })
        .await
    }

    pub async fn ack(&self, pieces: Vec<u32>) -> Result<AckResponse, HaulError> {
        self.ack_with_purge(pieces, false).await
    }

    pub async fn ack_with_purge(
        &self,
        pieces: Vec<u32>,
        purge: bool,
    ) -> Result<AckResponse, HaulError> {
        let url = format!("{}/ack", self.base_url);
        let req = AckRequest { pieces, purge };
        self.send_ctrl_json("POST /ack", self.tuning.ctrl_max_attempts, || {
            self.apply_auth(self.ctrl_client.post(&url)).json(&req)
        })
        .await
    }

    pub async fn purge(&self) -> Result<PurgeResponse, HaulError> {
        let url = format!("{}/purge", self.base_url);
        self.send_ctrl_json("POST /purge", self.tuning.ctrl_max_attempts, || {
            self.apply_auth(self.ctrl_client.post(&url))
        })
        .await
    }

    /// Download exact `expected_len` bytes of `piece` with per-chunk stall timeout, transient
    /// 502/503/504 retry, and byte-accurate HTTP `Range` resume on mid-stream drops.
    pub async fn fetch_piece(&self, piece: u32, expected_len: u64) -> Result<Vec<u8>, HaulError> {
        let op = format!("GET /piece/{piece}");
        let expected_usize = usize::try_from(expected_len).map_err(|_| HaulError::Transport {
            box_name: self.name.clone(),
            op: op.clone(),
            detail: format!("expected_len {expected_len} overflows usize"),
        })?;
        let mut buf = Vec::with_capacity(expected_usize);
        let url = format!("{}/piece/{piece}", self.base_url);
        let max_attempts = self.tuning.max_pull_attempts.max(1);
        let mut last_reason = String::from("short EOF");

        for attempt in 1..=max_attempts {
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
                    last_reason = format!("send error: {e}");
                    warn!(
                        box_id = %self.name,
                        piece,
                        attempt,
                        max_attempts,
                        got,
                        error = %e,
                        "GET /piece send failed; retrying"
                    );
                    if attempt < max_attempts {
                        tokio::time::sleep(self.backoff_for_attempt(attempt)).await;
                    }
                    continue;
                }
            };

            let status = resp.status();
            if status == StatusCode::NOT_FOUND {
                return Err(HaulError::PieceNotFound {
                    box_name: self.name.clone(),
                    piece,
                });
            }

            if is_transient_http_status(status) {
                let backoff = self.backoff_for_attempt(attempt);
                if attempt < max_attempts {
                    warn!(
                        box_id = %self.name,
                        piece,
                        attempt,
                        max_attempts,
                        got,
                        status = %status,
                        backoff_ms = backoff.as_millis() as u64,
                        "transient HTTP status during piece pull; retrying with preserved Range offset"
                    );
                    tokio::time::sleep(backoff).await;
                    continue;
                }
                let body = resp.text().await.unwrap_or_default();
                return Err(HaulError::HttpStatus {
                    box_name: self.name.clone(),
                    op,
                    status: status.as_u16(),
                    body,
                });
            }

            if got == 0 && status != StatusCode::OK {
                let body = resp.text().await.unwrap_or_default();
                return Err(HaulError::HttpStatus {
                    box_name: self.name.clone(),
                    op,
                    status: status.as_u16(),
                    body,
                });
            }

            if got > 0 {
                if status == StatusCode::PARTIAL_CONTENT {
                    if let Some(cr) = resp
                        .headers()
                        .get(CONTENT_RANGE)
                        .and_then(|v| v.to_str().ok())
                    {
                        let expected_prefix = format!("bytes {got}-");
                        if !cr.starts_with(&expected_prefix) {
                            return Err(HaulError::Transport {
                                box_name: self.name.clone(),
                                op,
                                detail: format!(
                                    "unexpected Content-Range {cr:?} for Range offset {got}"
                                ),
                            });
                        }
                    }
                } else if status == StatusCode::OK {
                    // Server returned 200 full body instead of 206; reset buffer to avoid corruption.
                    buf.clear();
                } else {
                    let body = resp.text().await.unwrap_or_default();
                    return Err(HaulError::HttpStatus {
                        box_name: self.name.clone(),
                        op: format!("Range {op}"),
                        status: status.as_u16(),
                        body,
                    });
                }
            }

            let mut stream = resp.bytes_stream();
            let mut stream_err = None;
            loop {
                match timeout(self.tuning.chunk_stall_timeout, stream.next()).await {
                    Ok(Some(Ok(chunk))) => {
                        if buf.len() + chunk.len() > expected_usize {
                            return Err(HaulError::Transport {
                                box_name: self.name.clone(),
                                op,
                                detail: format!(
                                    "piece {piece} overflowed expected_len={expected_len}"
                                ),
                            });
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
                            "chunk stall timeout ({}ms)",
                            self.tuning.chunk_stall_timeout.as_millis()
                        ));
                        break;
                    }
                }
            }

            if buf.len() == expected_usize {
                return Ok(buf);
            }

            last_reason = stream_err.unwrap_or_else(|| "short EOF".to_string());
            debug!(
                box_id = %self.name,
                piece,
                attempt,
                got = buf.len(),
                expected = expected_usize,
                reason = %last_reason,
                "short piece read; will resume via Range"
            );
            if attempt < max_attempts {
                tokio::time::sleep(self.tuning.pull_retry_delay).await;
            }
        }

        Err(HaulError::Transport {
            box_name: self.name.clone(),
            op,
            detail: format!(
                "failed to fetch piece {piece} after {max_attempts} attempts (got {}/{expected_usize} bytes; last={last_reason})",
                buf.len()
            ),
        })
    }
}

fn is_transient_http_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::BAD_GATEWAY
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::GATEWAY_TIMEOUT
            | StatusCode::TOO_MANY_REQUESTS
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    fn fast_tuning() -> BoxClientTuning {
        BoxClientTuning {
            ctrl_connect_timeout: Duration::from_secs(2),
            ctrl_timeout: Duration::from_secs(2),
            stream_connect_timeout: Duration::from_secs(2),
            chunk_stall_timeout: Duration::from_millis(60),
            ctrl_max_attempts: 3,
            startup_health_attempts: 4,
            max_pull_attempts: 4,
            retry_backoffs: vec![Duration::from_millis(10)],
            pull_retry_delay: Duration::from_millis(10),
        }
    }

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
        let client = BoxClient::new_with_tuning(&spec, fast_tuning()).unwrap();
        let health = client.health_startup().await.unwrap();
        assert!(health.ok);
        assert!(!health.loaded);
        assert_eq!(accepts.load(Ordering::SeqCst), 3);

        srv.await.unwrap();
    }

    #[tokio::test]
    async fn fetch_piece_retries_502_503_504_preserving_partial_range_bytes() {
        let _ = rustls::crypto::CryptoProvider::install_default(rustls_rustcrypto::provider());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let payload = b"0123456789ABCDEF";
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_srv = calls.clone();

        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut req_buf = [0u8; 2048];
                let n = stream.read(&mut req_buf).await.unwrap_or(0);
                if n == 0 {
                    continue;
                }
                let req_str = String::from_utf8_lossy(&req_buf[..n]);
                let step = calls_srv.fetch_add(1, Ordering::SeqCst);
                match step {
                    0 => {
                        // Cut stream mid-transfer after 6 bytes (claiming 16).
                        let hdr = "HTTP/1.1 200 OK\r\nContent-Length: 16\r\nConnection: close\r\n\r\n";
                        let _ = stream.write_all(hdr.as_bytes()).await;
                        let _ = stream.write_all(&payload[..6]).await;
                        let _ = stream.shutdown().await;
                    }
                    1 => {
                        // Transient proxy 502 on the Range request; client must preserve the 6 bytes!
                        assert!(
                            req_str.to_ascii_lowercase().contains("range: bytes=6-15"),
                            "expected Range: bytes=6-15 on attempt 2, got:\n{req_str}"
                        );
                        let resp = "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 11\r\nConnection: close\r\n\r\nBad Gateway";
                        let _ = stream.write_all(resp.as_bytes()).await;
                        let _ = stream.shutdown().await;
                    }
                    2 => {
                        // Transient proxy 503; client must still preserve the 6 bytes!
                        assert!(
                            req_str.to_ascii_lowercase().contains("range: bytes=6-15"),
                            "expected Range: bytes=6-15 on attempt 3, got:\n{req_str}"
                        );
                        let resp = "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4\r\nConnection: close\r\n\r\nbusy";
                        let _ = stream.write_all(resp.as_bytes()).await;
                        let _ = stream.shutdown().await;
                    }
                    _ => {
                        // Final Range attempt succeeds with 206 Partial Content for bytes 6..=15.
                        assert!(
                            req_str.to_ascii_lowercase().contains("range: bytes=6-15"),
                            "expected Range: bytes=6-15 on attempt 4, got:\n{req_str}"
                        );
                        let hdr = "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 6-15/16\r\nContent-Length: 10\r\nConnection: close\r\n\r\n";
                        let _ = stream.write_all(hdr.as_bytes()).await;
                        let _ = stream.write_all(&payload[6..]).await;
                        let _ = stream.shutdown().await;
                        break;
                    }
                }
            }
        });

        let spec = BoxEndpointSpec::parse(&format!("range=http://{addr}@none"), None, None).unwrap();
        let client = BoxClient::new_with_tuning(&spec, fast_tuning()).unwrap();
        let fetched = client.fetch_piece(7, 16).await.unwrap();
        assert_eq!(fetched, payload);
        assert_eq!(calls.load(Ordering::SeqCst), 4);

        srv.await.unwrap();
    }

    #[tokio::test]
    async fn stall_timeout_on_piece_404_returns_transport_not_piece_not_found() {
        let _ = rustls::crypto::CryptoProvider::install_default(rustls_rustcrypto::provider());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let srv = tokio::spawn(async move {
            for _ in 0..2 {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut req_buf = [0u8; 1024];
                let _ = stream.read(&mut req_buf).await;
                let hdr = "HTTP/1.1 200 OK\r\nContent-Length: 5000\r\n\r\n";
                let _ = stream.write_all(hdr.as_bytes()).await;
                // Write exactly 404 bytes and then stall so both piece=404 and got=404 contain "404"!
                let _ = stream.write_all(&vec![0xAB; 404]).await;
                tokio::time::sleep(Duration::from_millis(120)).await;
            }
        });

        let mut tuning = fast_tuning();
        tuning.max_pull_attempts = 2;
        let spec = BoxEndpointSpec::parse(&format!("stall=http://{addr}@none"), None, None).unwrap();
        let client = BoxClient::new_with_tuning(&spec, tuning).unwrap();
        let err = client.fetch_piece(404, 5000).await.unwrap_err();
        assert!(
            matches!(err, HaulError::Transport { .. }),
            "expected HaulError::Transport, got {err:?}"
        );

        srv.abort();
    }
}
