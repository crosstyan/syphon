use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::extract::{Path as AxumPath, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use bytes::Bytes;
use futures::StreamExt;
use parking_lot::Mutex;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, SignatureScheme};
use sha1::{Digest as _, Sha1};
use syphon_broker::agent::{AgentConfig, run_agent};
use syphon_broker::cookie_tls;
use syphon_broker::hub::{HubConfig, serve_hub_on_listener};
use syphon_broker::protocol::{
    ClusterBroadcastResponse, ClusterResponse, HubHealthResponse, NodeHealthState, NodeMode,
};
use syphon_broker::proxy_tcp::{ProxyTcpConfig, connect_tcp_tunnel};
use syphon_broker::registry::{DirectPeerSpec, ProbePolicy};
use syphon_common::api::{
    AckRequest, AckResponse, HealthResponse, LeaseRequest, LeaseResponse, PurgeResponse,
    StatusResponse,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsConnector;
use tokio_util::sync::CancellationToken;

struct MockWindowdState {
    fail_probes: AtomicBool,
    token: Option<String>,
    loaded_infohash: Mutex<Option<String>>,
    leased: AtomicUsize,
    purged_calls: AtomicUsize,
    piece_data: Arc<Vec<u8>>,
    piece_sha1_hex: String,
}

impl MockWindowdState {
    fn new(piece_size: usize, token: Option<&str>) -> Arc<Self> {
        let mut data = vec![0u8; piece_size];
        for (i, b) in data.iter_mut().enumerate() {
            *b = ((i.wrapping_mul(131) ^ (i >> 7)) & 0xff) as u8;
        }
        let sha1_hex = hex::encode(Sha1::digest(&data));
        Arc::new(Self {
            fail_probes: AtomicBool::new(false),
            token: token.map(ToString::to_string),
            loaded_infohash: Mutex::new(None),
            leased: AtomicUsize::new(0),
            purged_calls: AtomicUsize::new(0),
            piece_data: Arc::new(data),
            piece_sha1_hex: sha1_hex,
        })
    }

    fn check_auth(&self, headers: &HeaderMap) -> Result<(), StatusCode> {
        let Some(expected) = self.token.as_deref() else {
            return Ok(());
        };
        let got = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if got == format!("Bearer {expected}") {
            Ok(())
        } else {
            Err(StatusCode::UNAUTHORIZED)
        }
    }
}

async fn spawn_mock_windowd(
    state: Arc<MockWindowdState>,
) -> (SocketAddr, CancellationToken, tokio::task::JoinHandle<()>) {
    let app = Router::new()
        .route("/health", get(mock_health))
        .route("/status", get(mock_status))
        .route(
            "/torrent",
            post(mock_post_torrent).delete(mock_delete_torrent),
        )
        .route("/lease", post(mock_lease))
        .route("/ack", post(mock_ack))
        .route("/purge", post(mock_purge))
        .route("/piece/{id}", get(mock_get_piece))
        .route("/custom", delete(mock_delete_torrent))
        .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let cancel = CancellationToken::new();
    let c = cancel.clone();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                c.cancelled().await;
            })
            .await;
    });
    (addr, cancel, handle)
}

async fn mock_health(State(st): State<Arc<MockWindowdState>>) -> Response {
    if st.fail_probes.load(Ordering::Acquire) {
        return (StatusCode::INTERNAL_SERVER_ERROR, "simulated fault").into_response();
    }
    let infohash = st.loaded_infohash.lock().clone();
    Json(HealthResponse {
        ok: true,
        loaded: infohash.is_some(),
        infohash,
        num_pieces: 16,
        piece_length: st.piece_data.len() as u64,
        total_size: (st.piece_data.len() as u64) * 16,
        engine_error: None,
    })
    .into_response()
}

async fn mock_status(State(st): State<Arc<MockWindowdState>>, headers: HeaderMap) -> Response {
    if st.fail_probes.load(Ordering::Acquire) {
        return (StatusCode::SERVICE_UNAVAILABLE, "simulated fault").into_response();
    }
    if let Err(code) = st.check_auth(&headers) {
        return (code, "unauthorized").into_response();
    }
    let infohash = st.loaded_infohash.lock().clone();
    Json(StatusResponse {
        loaded: infohash.is_some(),
        infohash,
        slots_total: 320,
        slots_free: 300,
        slots_downloading: 4,
        slots_ready: 16,
        slots_seeding: 0,
        lease_queued: st.leased.load(Ordering::Relaxed),
        ready_pieces: vec![0, 7],
        active_peers: 42,
        connecting_peers: 3,
        queued_peers: 10,
        seen_peers: 120,
        down_bps: 52_428_800,
        up_bps: 5_242_880,
        fetched_bytes: 1_073_741_824,
        uploaded_bytes: 268_435_456,
        lifetime_fetched_bytes: 2_147_483_648,
        lifetime_uploaded_bytes: 536_870_912,
        rss_bytes: 48 * 1024 * 1024,
        disk_free_bytes: 8 * 1024 * 1024 * 1024,
        uptime_sec: 123,
        engine_error: None,
    })
    .into_response()
}

async fn mock_post_torrent(
    State(st): State<Arc<MockWindowdState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(code) = st.check_auth(&headers) {
        return (code, "unauthorized").into_response();
    }
    if body.is_empty() {
        return (StatusCode::BAD_REQUEST, "empty").into_response();
    }
    let hash = hex::encode(Sha1::digest(&body));
    *st.loaded_infohash.lock() = Some(hash.clone());
    Json(HealthResponse {
        ok: true,
        loaded: true,
        infohash: Some(hash),
        num_pieces: 16,
        piece_length: st.piece_data.len() as u64,
        total_size: (st.piece_data.len() as u64) * 16,
        engine_error: None,
    })
    .into_response()
}

async fn mock_delete_torrent(
    State(st): State<Arc<MockWindowdState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(code) = st.check_auth(&headers) {
        return (code, "unauthorized").into_response();
    }
    *st.loaded_infohash.lock() = None;
    StatusCode::NO_CONTENT.into_response()
}

async fn mock_lease(
    State(st): State<Arc<MockWindowdState>>,
    headers: HeaderMap,
    Json(req): Json<LeaseRequest>,
) -> Response {
    if let Err(code) = st.check_auth(&headers) {
        return (code, "unauthorized").into_response();
    }
    let total = st.leased.fetch_add(req.add.len(), Ordering::Relaxed) + req.add.len();
    Json(LeaseResponse {
        leased_total: total,
        slots_free: 320usize.saturating_sub(total),
        slots_downloading: total,
        slots_ready: 2,
        slots_seeding: 0,
        lease_queued: 0,
    })
    .into_response()
}

async fn mock_ack(
    State(st): State<Arc<MockWindowdState>>,
    headers: HeaderMap,
    Json(req): Json<AckRequest>,
) -> Response {
    if let Err(code) = st.check_auth(&headers) {
        return (code, "unauthorized").into_response();
    }
    Json(AckResponse {
        acked: req.pieces.len(),
        deferred: 0,
        slots_free: 310,
        slots_downloading: 0,
        slots_ready: 10,
        slots_seeding: 0,
    })
    .into_response()
}

async fn mock_purge(State(st): State<Arc<MockWindowdState>>, headers: HeaderMap) -> Response {
    if let Err(code) = st.check_auth(&headers) {
        return (code, "unauthorized").into_response();
    }
    let n = st.purged_calls.fetch_add(1, Ordering::Relaxed) + 1;
    Json(PurgeResponse {
        purged: n * 4,
        slots_free: 320,
        slots_seeding: 0,
    })
    .into_response()
}

async fn mock_get_piece(
    State(st): State<Arc<MockWindowdState>>,
    headers: HeaderMap,
    AxumPath(piece_id): AxumPath<u32>,
) -> Response {
    if let Err(code) = st.check_auth(&headers) {
        return (code, "unauthorized").into_response();
    }
    if piece_id != 0 && piece_id != 7 {
        return (StatusCode::NOT_FOUND, "piece not ready").into_response();
    }
    let total = st.piece_data.len();
    let (status, start, end) =
        if let Some(r) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
            let spec = r.strip_prefix("bytes=").unwrap();
            let (s, e) = spec.split_once('-').unwrap();
            let start: usize = s.parse().unwrap();
            let end: usize = if e.is_empty() {
                total - 1
            } else {
                e.parse::<usize>().unwrap().min(total - 1)
            };
            (StatusCode::PARTIAL_CONTENT, start, end)
        } else {
            (StatusCode::OK, 0, total - 1)
        };

    let content_len = end - start + 1;
    let data = st.piece_data.clone();
    // Stream in 64 KiB chunks (never cloning the full piece at once)
    let stream = futures::stream::unfold(start, move |pos| {
        let data = data.clone();
        async move {
            if pos > end {
                return None;
            }
            let take = (end - pos + 1).min(64 * 1024);
            let chunk = Bytes::copy_from_slice(&data[pos..pos + take]);
            Some((Ok::<Bytes, std::io::Error>(chunk), pos + take))
        }
    });

    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_LENGTH, content_len.to_string())
        .header("X-Piece-SHA1", &st.piece_sha1_hex);
    if status == StatusCode::PARTIAL_CONTENT {
        builder = builder.header(
            header::CONTENT_RANGE,
            HeaderValue::from_str(&format!("bytes {start}-{end}/{total}")).unwrap(),
        );
    }
    builder.body(axum::body::Body::from_stream(stream)).unwrap()
}

fn build_mtls_reqwest_client(cookie: &str) -> reqwest::Client {
    cookie_tls::ensure_crypto_provider();
    let tls = cookie_tls::client_config(cookie).unwrap();
    reqwest::Client::builder()
        .no_proxy()
        .tls_backend_preconfigured(tls)
        .build()
        .unwrap()
}

async fn wait_until<F, Fut>(timeout_dur: Duration, mut cond: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + timeout_dur;
    loop {
        if cond().await {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "condition did not become true within {timeout_dur:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// Unauthenticated scanner verifier (accepts any server cert, sends NO client certificate).
#[derive(Debug)]
struct NoAuthScannerVerifier;

impl ServerCertVerifier for NoAuthScannerVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &rustls_rustcrypto::provider().signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &rustls_rustcrypto::provider().signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        rustls_rustcrypto::provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[tokio::test]
async fn cookie_mtls_accepts_matching_cookie_and_rejects_wrong_cookie_and_scanner() {
    cookie_tls::ensure_crypto_provider();
    assert!(cookie_tls::server_config("short").is_err());

    let hub_cookie = "erlang-cluster-cookie-secret-01";
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hub_addr = listener.local_addr().unwrap();
    let cancel = CancellationToken::new();

    let cfg = HubConfig {
        listen: hub_addr,
        cookie: Some(hub_cookie.to_string()),
        insecure_http: false,
        windowd_token: None,
        peers: Vec::new(),
        tcp_allow: HashMap::new(),
        probe_policy: ProbePolicy::default(),
    };
    let hub_cancel = cancel.clone();
    let hub_task = tokio::spawn(async move {
        serve_hub_on_listener(listener, cfg, hub_cancel)
            .await
            .unwrap();
    });

    // 1. Matching cookie succeeds over HTTPS mutual TLS.
    let good_client = build_mtls_reqwest_client(hub_cookie);
    let health: HubHealthResponse = good_client
        .get(format!("https://{hub_addr}/health"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(health.ok);

    let cluster: ClusterResponse = good_client
        .get(format!("https://{hub_addr}/cluster"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cluster.total_nodes, 0);

    // 2. Wrong cookie client is rejected at the TLS handshake before reaching any HTTP route.
    let wrong_client = build_mtls_reqwest_client("wrong-cluster-cookie-secret-99");
    let wrong_res = wrong_client
        .get(format!("https://{hub_addr}/cluster"))
        .send()
        .await;
    assert!(
        wrong_res.is_err(),
        "wrong cookie client must fail mTLS handshake"
    );

    // 3. Unauthenticated TLS scanner (no client cert, `curl -k` style) is rejected before HTTP.
    let provider = Arc::new(rustls_rustcrypto::provider());
    let scanner_tls = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(NoAuthScannerVerifier))
        .with_no_client_auth();
    let scanner_http = reqwest::Client::builder()
        .no_proxy()
        .tls_backend_preconfigured(scanner_tls.clone())
        .build()
        .unwrap();
    assert!(
        scanner_http
            .get(format!("https://{hub_addr}/health"))
            .send()
            .await
            .is_err(),
        "TLS scanner without client cert must be rejected"
    );

    // Double-check via raw tokio-rustls socket that reading/writing HTTP fails immediately.
    let tcp = TcpStream::connect(hub_addr).await.unwrap();
    let connector = TlsConnector::from(Arc::new(scanner_tls));
    let sn = ServerName::try_from("localhost").unwrap();
    if let Ok(mut tls_stream) = connector.connect(sn, tcp).await {
        let _ = tls_stream
            .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await;
        let mut buf = [0u8; 64];
        let rd = tls_stream.read(&mut buf).await;
        assert!(
            rd.is_err() || rd.unwrap() == 0,
            "unauthenticated TLS scanner must never receive HTTP response bytes"
        );
    }

    // 4. Plain-HTTP port scanner is rejected without any HTTP response.
    let mut raw_tcp = TcpStream::connect(hub_addr).await.unwrap();
    let _ = raw_tcp
        .write_all(b"GET /cluster HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await;
    let mut raw_buf = [0u8; 128];
    let n = raw_tcp.read(&mut raw_buf).await.unwrap_or(0);
    assert!(
        !String::from_utf8_lossy(&raw_buf[..n]).starts_with("HTTP/1.1"),
        "plain HTTP scanner must not get an HTTP response from cookie-mTLS hub"
    );

    cancel.cancel();
    hub_task.await.unwrap();
}

#[tokio::test]
async fn direct_peer_supervised_fsm_cluster_broadcast_and_range_piece_streaming() {
    let cookie = "direct-fleet-cookie-secret-42";
    let win_tok = "windowd-bearer-secret";

    // 2 MiB piece (32 x 64 KiB streamed chunks)
    let state_a = MockWindowdState::new(2 * 1024 * 1024, Some(win_tok));
    let state_b = MockWindowdState::new(2 * 1024 * 1024, Some(win_tok));
    let (addr_a, cancel_a, task_a) = spawn_mock_windowd(state_a.clone()).await;
    let (addr_b, cancel_b, task_b) = spawn_mock_windowd(state_b.clone()).await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hub_addr = listener.local_addr().unwrap();
    let hub_cancel = CancellationToken::new();

    let cfg = HubConfig {
        listen: hub_addr,
        cookie: Some(cookie.to_string()),
        insecure_http: false,
        windowd_token: Some(win_tok.to_string()),
        peers: vec![
            DirectPeerSpec::parse(&format!("peer-a=http://{addr_a}"), Some(win_tok)).unwrap(),
            DirectPeerSpec::parse(&format!("peer-b=http://{addr_b}"), Some(win_tok)).unwrap(),
        ],
        tcp_allow: HashMap::new(),
        probe_policy: ProbePolicy {
            probe_interval: Duration::from_millis(60),
            probe_timeout: Duration::from_millis(500),
            backoff_base: Duration::from_millis(40),
            backoff_max: Duration::from_millis(150),
            quarantine_threshold: 3,
            uplink_ping_interval: Duration::from_secs(5),
        },
    };
    let hc = hub_cancel.clone();
    let hub_task = tokio::spawn(async move {
        serve_hub_on_listener(listener, cfg, hc).await.unwrap();
    });

    let client = build_mtls_reqwest_client(cookie);
    let hub_base = format!("https://{hub_addr}");

    // Wait for both direct NodeActors to probe and reach `Up`.
    wait_until(Duration::from_secs(3), || {
        let client = client.clone();
        let url = format!("{hub_base}/cluster");
        async move {
            let Ok(resp) = client.get(&url).send().await else {
                return false;
            };
            let Ok(cluster) = resp.json::<ClusterResponse>().await else {
                return false;
            };
            cluster.online_nodes == 2
                && cluster.nodes.iter().all(|n| {
                    n.mode == NodeMode::Direct
                        && n.state == NodeHealthState::Up
                        && n.rtt_ms.is_some()
                        && n.status.is_some()
                })
        }
    })
    .await;

    // Simulate `peer-b` failing -> observe `Degraded` then `Quarantined` while `peer-a` stays `Up`.
    state_b.fail_probes.store(true, Ordering::Release);
    wait_until(Duration::from_secs(3), || {
        let client = client.clone();
        let url = format!("{hub_base}/cluster");
        async move {
            let cluster: ClusterResponse =
                client.get(&url).send().await.unwrap().json().await.unwrap();
            let a = cluster.nodes.iter().find(|n| n.name == "peer-a").unwrap();
            let b = cluster.nodes.iter().find(|n| n.name == "peer-b").unwrap();
            a.state == NodeHealthState::Up
                && b.state == NodeHealthState::Quarantined
                && !b.online
                && b.consecutive_failures >= 3
        }
    })
    .await;

    // Restore `peer-b` -> observe automatic exponential-backoff recovery back to `Up`.
    state_b.fail_probes.store(false, Ordering::Release);
    wait_until(Duration::from_secs(3), || {
        let client = client.clone();
        let url = format!("{hub_base}/cluster");
        async move {
            let cluster: ClusterResponse =
                client.get(&url).send().await.unwrap().json().await.unwrap();
            let b = cluster.nodes.iter().find(|n| n.name == "peer-b").unwrap();
            b.state == NodeHealthState::Up && b.online && b.consecutive_failures == 0
        }
    })
    .await;

    // Broadcast `POST /cluster/torrent` concurrently to all online nodes.
    let fake_torrent = Bytes::from_static(
        b"d8:announce21:http://tracker.local/4:infod4:name4:test12:piece lengthi2097152eee",
    );
    let expected_hash = hex::encode(Sha1::digest(&fake_torrent));
    let bcast: ClusterBroadcastResponse<HealthResponse> = client
        .post(format!("{hub_base}/cluster/torrent"))
        .body(fake_torrent)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(bcast.total_targeted, 2);
    assert_eq!(bcast.succeeded, 2);
    assert_eq!(bcast.failed, 0);
    assert_eq!(
        bcast.results["peer-a"]
            .result
            .as_ref()
            .unwrap()
            .infohash
            .as_deref(),
        Some(expected_hash.as_str())
    );

    // Broadcast `POST /cluster/purge`.
    let purge_bcast: ClusterBroadcastResponse<PurgeResponse> = client
        .post(format!("{hub_base}/cluster/purge"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(purge_bcast.succeeded, 2);
    assert_eq!(
        purge_bcast.results["peer-a"]
            .result
            .as_ref()
            .unwrap()
            .purged,
        4
    );

    // Drop-in `syphon-windowd` forwarding (`/nodes/peer-a/*`): lease, status, full piece, Range 206, ack, delete.
    let lease_resp: LeaseResponse = client
        .post(format!("{hub_base}/nodes/peer-a/lease"))
        .json(&LeaseRequest {
            add: vec![0, 1, 7],
            cancel: vec![],
            seed_only: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(lease_resp.leased_total, 3);

    // Full 2 MiB piece stream
    let full_resp = client
        .get(format!("{hub_base}/nodes/peer-a/piece/7"))
        .send()
        .await
        .unwrap();
    assert_eq!(full_resp.status(), reqwest::StatusCode::OK);
    assert_eq!(
        full_resp
            .headers()
            .get("x-piece-sha1")
            .unwrap()
            .to_str()
            .unwrap(),
        state_a.piece_sha1_hex
    );
    let full_bytes = full_resp.bytes().await.unwrap();
    assert_eq!(full_bytes.len(), 2 * 1024 * 1024);
    assert_eq!(
        hex::encode(Sha1::digest(&full_bytes)),
        state_a.piece_sha1_hex
    );

    // Partial Range (`206 Partial Content`) resume across multiple chunks
    let range_start = 131_072usize;
    let range_end = 786_431usize;
    let part_resp = client
        .get(format!("{hub_base}/nodes/peer-a/piece/7"))
        .header(
            reqwest::header::RANGE,
            format!("bytes={range_start}-{range_end}"),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(part_resp.status(), reqwest::StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        part_resp
            .headers()
            .get(reqwest::header::CONTENT_RANGE)
            .unwrap()
            .to_str()
            .unwrap(),
        format!("bytes {range_start}-{range_end}/{}", 2 * 1024 * 1024)
    );
    assert_eq!(
        part_resp
            .headers()
            .get("x-piece-sha1")
            .unwrap()
            .to_str()
            .unwrap(),
        state_a.piece_sha1_hex
    );
    let part_bytes = part_resp.bytes().await.unwrap();
    assert_eq!(
        &part_bytes[..],
        &state_a.piece_data[range_start..=range_end]
    );

    let ack_resp: AckResponse = client
        .post(format!("{hub_base}/nodes/peer-a/ack"))
        .json(&AckRequest {
            pieces: vec![7],
            purge: false,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ack_resp.acked, 1);

    let del_resp = client
        .delete(format!("{hub_base}/nodes/peer-a/torrent"))
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status(), reqwest::StatusCode::NO_CONTENT);

    hub_cancel.cancel();
    cancel_a.cancel();
    cancel_b.cancel();
    hub_task.await.unwrap();
    task_a.await.unwrap();
    task_b.await.unwrap();
}

#[tokio::test]
async fn reverse_agent_uplink_large_piece_streaming_and_reconnect_recovery() {
    let cookie = "reverse-uplink-cookie-secret-77";
    let local_win_tok = "loopback-only-token";

    // 4 MiB piece => 8x larger than the 512 KiB per-stream mux flow-control window,
    // exercising ~32 WindowUpdate credit rounds end-to-end with zero full-piece buffering.
    let worker_state = MockWindowdState::new(4 * 1024 * 1024, Some(local_win_tok));
    let (worker_win_addr, cancel_win, task_win) = spawn_mock_windowd(worker_state.clone()).await;

    let hub_listener_1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hub_addr = hub_listener_1.local_addr().unwrap();
    let hub1_cancel = CancellationToken::new();
    let hub_cfg = HubConfig {
        listen: hub_addr,
        cookie: Some(cookie.to_string()),
        insecure_http: false,
        windowd_token: None,
        peers: Vec::new(),
        tcp_allow: HashMap::new(),
        probe_policy: ProbePolicy {
            uplink_ping_interval: Duration::from_millis(100),
            ..ProbePolicy::default()
        },
    };
    let hc1 = hub1_cancel.clone();
    let hub_cfg_1 = hub_cfg.clone();
    let hub1_task = tokio::spawn(async move {
        serve_hub_on_listener(hub_listener_1, hub_cfg_1, hc1)
            .await
            .unwrap();
    });

    // Spawn supervised `syphon-broker agent` connecting outbound to `hub_addr` over cookie-mTLS.
    let agent_cancel = CancellationToken::new();
    let agent_cfg = AgentConfig {
        hub: hub_addr.to_string(),
        name: "worker-2".to_string(),
        local_windowd: format!("http://{worker_win_addr}"),
        cookie: Some(cookie.to_string()),
        insecure_http: false,
        windowd_token: Some(local_win_tok.to_string()),
        socks5: None,
        tcp_allow: HashMap::new(),
        heartbeat_interval: Duration::from_millis(120),
    };
    let ac = agent_cancel.clone();
    let agent_task = tokio::spawn(async move {
        run_agent(agent_cfg, ac).await.unwrap();
    });

    let client = build_mtls_reqwest_client(cookie);
    let hub_base = format!("https://{hub_addr}");

    // Wait for `worker-2` uplink registration + RTT measurement.
    wait_until(Duration::from_secs(3), || {
        let client = client.clone();
        let url = format!("{hub_base}/cluster");
        async move {
            let Ok(resp) = client.get(&url).send().await else {
                return false;
            };
            let Ok(cluster) = resp.json::<ClusterResponse>().await else {
                return false;
            };
            cluster.nodes.iter().any(|n| {
                n.name == "worker-2"
                    && n.mode == NodeMode::Uplink
                    && n.state == NodeHealthState::Up
                    && n.online
                    && n.rtt_ms.is_some()
                    && n.status.as_ref().is_some_and(|s| s.slots_total == 320)
            })
        }
    })
    .await;

    // Broadcast torrent through hub -> reverse uplink -> local loopback syphon-windowd.
    let bcast: ClusterBroadcastResponse<HealthResponse> = client
        .post(format!("{hub_base}/cluster/torrent"))
        .body(Bytes::from_static(b"reverse-uplink-torrent-bytes"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(bcast.succeeded, 1);
    assert!(bcast.results["worker-2"].ok);

    // Mid-stream client cancellation test: read 2 chunks then drop response stream abruptly.
    {
        let cancelled_resp = client
            .get(format!("{hub_base}/nodes/worker-2/piece/0"))
            .send()
            .await
            .unwrap();
        assert_eq!(cancelled_resp.status(), reqwest::StatusCode::OK);
        let mut s = cancelled_resp.bytes_stream();
        let first = s.next().await.unwrap().unwrap();
        assert!(!first.is_empty());
        drop(s);
    }

    // Stream full 4 MiB piece through reverse mux and verify exact SHA-1.
    let piece_resp = client
        .get(format!("{hub_base}/nodes/worker-2/piece/0"))
        .send()
        .await
        .unwrap();
    assert_eq!(piece_resp.status(), reqwest::StatusCode::OK);
    assert_eq!(
        piece_resp
            .headers()
            .get("x-piece-sha1")
            .unwrap()
            .to_str()
            .unwrap(),
        worker_state.piece_sha1_hex
    );
    let piece_bytes = piece_resp.bytes().await.unwrap();
    assert_eq!(piece_bytes.len(), 4 * 1024 * 1024);
    assert_eq!(
        hex::encode(Sha1::digest(&piece_bytes)),
        worker_state.piece_sha1_hex
    );

    // Stream `Range` 206 Partial Content through reverse mux.
    let r_start = 1_000_000usize;
    let r_end = 2_500_000usize;
    let range_resp = client
        .get(format!("{hub_base}/nodes/worker-2/piece/0"))
        .header(reqwest::header::RANGE, format!("bytes={r_start}-{r_end}"))
        .send()
        .await
        .unwrap();
    assert_eq!(range_resp.status(), reqwest::StatusCode::PARTIAL_CONTENT);
    let range_bytes = range_resp.bytes().await.unwrap();
    assert_eq!(&range_bytes[..], &worker_state.piece_data[r_start..=r_end]);

    // Simulate Hub restart on the same address -> verify Agent auto-reconnects and recovers!
    hub1_cancel.cancel();
    hub1_task.await.unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;

    let hub_listener_2 = TcpListener::bind(hub_addr).await.unwrap();
    let hub2_cancel = CancellationToken::new();
    let hc2 = hub2_cancel.clone();
    let hub2_task = tokio::spawn(async move {
        serve_hub_on_listener(hub_listener_2, hub_cfg, hc2)
            .await
            .unwrap();
    });

    wait_until(Duration::from_secs(5), || {
        let client = client.clone();
        let url = format!("{hub_base}/cluster");
        async move {
            let Ok(resp) = client.get(&url).send().await else {
                return false;
            };
            let Ok(cluster) = resp.json::<ClusterResponse>().await else {
                return false;
            };
            cluster
                .nodes
                .iter()
                .any(|n| n.name == "worker-2" && n.state == NodeHealthState::Up && n.online)
        }
    })
    .await;

    // Verify piece forwarding works immediately on the reconnected uplink session!
    let post_reconnect = client
        .get(format!("{hub_base}/nodes/worker-2/piece/0"))
        .header(reqwest::header::RANGE, "bytes=0-65535")
        .send()
        .await
        .unwrap();
    assert_eq!(
        post_reconnect.status(),
        reqwest::StatusCode::PARTIAL_CONTENT
    );
    assert_eq!(
        &post_reconnect.bytes().await.unwrap()[..],
        &worker_state.piece_data[0..65536]
    );

    // Stop agent -> verify hub transitions `worker-2` to `Quarantined` and returns 503.
    agent_cancel.cancel();
    agent_task.await.unwrap();

    wait_until(Duration::from_secs(3), || {
        let client = client.clone();
        let url = format!("{hub_base}/cluster");
        async move {
            let cluster: ClusterResponse =
                client.get(&url).send().await.unwrap().json().await.unwrap();
            cluster.nodes.iter().any(|n| {
                n.name == "worker-2" && n.state == NodeHealthState::Quarantined && !n.online
            })
        }
    })
    .await;

    let down_resp = client
        .get(format!("{hub_base}/nodes/worker-2/status"))
        .send()
        .await
        .unwrap();
    assert_eq!(down_resp.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);

    hub2_cancel.cancel();
    cancel_win.cancel();
    hub2_task.await.unwrap();
    task_win.await.unwrap();
}

#[tokio::test]
async fn proxy_tcp_bidirectional_forwarding_and_unauthorized_target_rejection() {
    let cookie = "proxy-tcp-cookie-secret-88";

    // Local mock SSH server: sends an immediate server-first banner (testing coalesced post-101
    // bytes) and then echoes arbitrary multi-megabyte streams until EOF.
    let ssh_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ssh_addr = ssh_listener.local_addr().unwrap();
    let ssh_cancel = CancellationToken::new();
    let sc = ssh_cancel.clone();
    let ssh_task = tokio::spawn(async move {
        loop {
            let accepted = tokio::select! {
                _ = sc.cancelled() => break,
                r = ssh_listener.accept() => r,
            };
            let Ok((mut sock, _)) = accepted else {
                break;
            };
            tokio::spawn(async move {
                if sock
                    .write_all(b"SSH-2.0-OpenSSH_10.3_Alpine\r\n")
                    .await
                    .is_err()
                {
                    return;
                }
                let (mut rd, mut wr) = sock.split();
                let _ = tokio::io::copy(&mut rd, &mut wr).await;
                let _ = wr.shutdown().await;
            });
        }
    });

    // Dummy local windowd for the agent
    let win_state = MockWindowdState::new(65536, None);
    let (win_addr, cancel_win, task_win) = spawn_mock_windowd(win_state).await;

    // Hub with cookie-mTLS
    let hub_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hub_addr = hub_listener.local_addr().unwrap();
    let hub_cancel = CancellationToken::new();
    let hub_cfg = HubConfig {
        listen: hub_addr,
        cookie: Some(cookie.to_string()),
        insecure_http: false,
        windowd_token: None,
        peers: Vec::new(),
        tcp_allow: HashMap::new(),
        probe_policy: ProbePolicy::default(),
    };
    let hc = hub_cancel.clone();
    let hub_task = tokio::spawn(async move {
        serve_hub_on_listener(hub_listener, hub_cfg, hc)
            .await
            .unwrap();
    });

    // Agent on `worker-2` allowlisting ONLY `ssh=127.0.0.1:<ssh_port>`
    let mut allow = HashMap::new();
    allow.insert("ssh".to_string(), ssh_addr.to_string());
    let agent_cancel = CancellationToken::new();
    let agent_cfg = AgentConfig {
        hub: hub_addr.to_string(),
        name: "worker-2".to_string(),
        local_windowd: format!("http://{win_addr}"),
        cookie: Some(cookie.to_string()),
        insecure_http: false,
        windowd_token: None,
        socks5: None,
        tcp_allow: allow,
        heartbeat_interval: Duration::from_secs(2),
    };
    let ac = agent_cancel.clone();
    let agent_task = tokio::spawn(async move {
        run_agent(agent_cfg, ac).await.unwrap();
    });

    let client = build_mtls_reqwest_client(cookie);
    wait_until(Duration::from_secs(3), || {
        let client = client.clone();
        let url = format!("https://{hub_addr}/cluster");
        async move {
            let Ok(r) = client.get(&url).send().await else {
                return false;
            };
            let Ok(c) = r.json::<ClusterResponse>().await else {
                return false;
            };
            c.nodes.iter().any(|n| {
                n.name == "worker-2" && n.online && n.tcp_targets == vec!["ssh".to_string()]
            })
        }
    })
    .await;

    // 1. Authorized `proxy-tcp` tunnel (`worker-2` -> `ssh`) bidirectional 1.5 MiB transfer (> 512 KiB window)
    let tunnel = connect_tcp_tunnel(&ProxyTcpConfig {
        hub: hub_addr.to_string(),
        node: "worker-2".to_string(),
        target: "ssh".to_string(),
        cookie: Some(cookie.to_string()),
        insecure_http: false,
        socks5: None,
    })
    .await
    .unwrap();

    let (mut tun_rd, mut tun_wr) = tokio::io::split(tunnel);
    let mut banner = vec![0u8; 29];
    tun_rd.read_exact(&mut banner).await.unwrap();
    assert_eq!(&banner, b"SSH-2.0-OpenSSH_10.3_Alpine\r\n");

    let mut payload = vec![0u8; 1536 * 1024];
    for (i, b) in payload.iter_mut().enumerate() {
        *b = ((i * 73 + 19) & 0xff) as u8;
    }
    let payload_send = payload.clone();
    let writer_job = tokio::spawn(async move {
        tun_wr.write_all(&payload_send).await.unwrap();
        tun_wr.shutdown().await.unwrap();
    });

    let mut echoed = Vec::with_capacity(payload.len());
    tun_rd.read_to_end(&mut echoed).await.unwrap();
    writer_job.await.unwrap();
    assert_eq!(echoed.len(), payload.len());
    assert_eq!(Sha1::digest(&echoed), Sha1::digest(&payload));

    // 2. Unauthorized target (`redis`) on `worker-2` is rejected with HTTP 403 Forbidden!
    let forbidden_err = connect_tcp_tunnel(&ProxyTcpConfig {
        hub: hub_addr.to_string(),
        node: "worker-2".to_string(),
        target: "redis".to_string(),
        cookie: Some(cookie.to_string()),
        insecure_http: false,
        socks5: None,
    })
    .await
    .map(|_| ())
    .expect_err("unlisted target must fail");
    assert!(
        forbidden_err.to_string().contains("403"),
        "expected HTTP 403 error, got: {forbidden_err:#}"
    );

    // 3. Unknown node is rejected with HTTP 404 Not Found!
    let missing_err = connect_tcp_tunnel(&ProxyTcpConfig {
        hub: hub_addr.to_string(),
        node: "ghost-box".to_string(),
        target: "ssh".to_string(),
        cookie: Some(cookie.to_string()),
        insecure_http: false,
        socks5: None,
    })
    .await
    .map(|_| ())
    .expect_err("unknown node must fail");
    assert!(
        missing_err.to_string().contains("404"),
        "expected HTTP 404 error, got: {missing_err:#}"
    );

    // 4. Wrong cookie is rejected at the mTLS handshake!
    assert!(
        connect_tcp_tunnel(&ProxyTcpConfig {
            hub: hub_addr.to_string(),
            node: "worker-2".to_string(),
            target: "ssh".to_string(),
            cookie: Some("attacker-wrong-cookie-00".to_string()),
            insecure_http: false,
            socks5: None,
        })
        .await
        .is_err()
    );

    agent_cancel.cancel();
    hub_cancel.cancel();
    ssh_cancel.cancel();
    cancel_win.cancel();
    agent_task.await.unwrap();
    hub_task.await.unwrap();
    ssh_task.await.unwrap();
    task_win.await.unwrap();
}

#[tokio::test]
async fn insecure_http_mode_enforces_bearer_cookie_and_hub_local_tcp_allow() {
    let cookie = "plain-http-bearer-cookie-secret";

    let echo_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let echo_addr = echo_listener.local_addr().unwrap();
    let echo_cancel = CancellationToken::new();
    let ec = echo_cancel.clone();
    let echo_task = tokio::spawn(async move {
        loop {
            let accepted = tokio::select! {
                _ = ec.cancelled() => break,
                r = echo_listener.accept() => r,
            };
            let Ok((mut s, _)) = accepted else {
                break;
            };
            tokio::spawn(async move {
                let (mut r, mut w) = s.split();
                let _ = tokio::io::copy(&mut r, &mut w).await;
                let _ = w.shutdown().await;
            });
        }
    });

    let mut hub_allow = HashMap::new();
    hub_allow.insert((None, "ssh".to_string()), echo_addr.to_string());

    let hub_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hub_addr = hub_listener.local_addr().unwrap();
    let hub_cancel = CancellationToken::new();
    let cfg = HubConfig {
        listen: hub_addr,
        cookie: Some(cookie.to_string()),
        insecure_http: true,
        windowd_token: None,
        peers: Vec::new(),
        tcp_allow: hub_allow,
        probe_policy: ProbePolicy::default(),
    };
    let hc = hub_cancel.clone();
    let hub_task = tokio::spawn(async move {
        serve_hub_on_listener(hub_listener, cfg, hc).await.unwrap();
    });

    let http = reqwest::Client::builder().no_proxy().build().unwrap();

    // Unauthenticated request rejected with 401
    let unauth = http
        .get(format!("http://{hub_addr}/cluster"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), reqwest::StatusCode::UNAUTHORIZED);

    // Correct Bearer cookie succeeds
    let auth = http
        .get(format!("http://{hub_addr}/cluster"))
        .header(reqwest::header::AUTHORIZATION, format!("Bearer {cookie}"))
        .send()
        .await
        .unwrap();
    assert_eq!(auth.status(), reqwest::StatusCode::OK);

    // Hub-local `--tcp-allow ssh=...` reachable via `--node hub --target ssh`
    let mut tun = connect_tcp_tunnel(&ProxyTcpConfig {
        hub: format!("http://{hub_addr}"),
        node: "hub".to_string(),
        target: "ssh".to_string(),
        cookie: Some(cookie.to_string()),
        insecure_http: true,
        socks5: None,
    })
    .await
    .unwrap();
    tun.write_all(b"ping-hub-local").await.unwrap();
    let mut out = [0u8; 14];
    tun.read_exact(&mut out).await.unwrap();
    assert_eq!(&out, b"ping-hub-local");

    hub_cancel.cancel();
    echo_cancel.cancel();
    hub_task.await.unwrap();
    echo_task.await.unwrap();
}
