use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use librqbit::{
    AddTorrent, AddTorrentOptions, ListenerMode, ListenerOptions, Session, SessionOptions,
};
use parking_lot::Mutex;
use sha1::{Digest, Sha1};
use syphon_common::api::{
    AckRequest, AckResponse, HealthResponse, LeaseRequest, LeaseResponse, StatusResponse,
};
use syphon_common::torrent::TorrentMeta;
use syphon_haul::box_client::{
    BoxClient, BoxClientTuning, BoxEndpointSpec, resolve_fleet_clients_with_tuning,
};
use syphon_haul::coordinator::{HaulConfig, run_haul};
use syphon_haul::state::StateJournal;
use syphon_haul::writer::DiskWriter;
use syphon_windowd::server::{AppState, build_router, serve_on_listener};
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

/// Build a valid v1 multi-file `.torrent` for `files` under `root_name`.
fn make_multifile_torrent(
    root_name: &str,
    files: &[(&[&str], &[u8])],
    piece_len: usize,
) -> Vec<u8> {
    let mut concat = Vec::new();
    for (_, data) in files {
        concat.extend_from_slice(data);
    }
    let mut pieces = Vec::new();
    for chunk in concat.chunks(piece_len) {
        pieces.extend_from_slice(&Sha1::digest(chunk));
    }

    let mut out = Vec::new();
    out.extend_from_slice(b"d4:infod5:filesl");
    for (parts, data) in files {
        out.extend_from_slice(format!("d6:lengthi{}e4:pathl", data.len()).as_bytes());
        for part in *parts {
            out.extend_from_slice(format!("{}:{part}", part.len()).as_bytes());
        }
        out.extend_from_slice(b"ee");
    }
    out.extend_from_slice(b"e4:name");
    out.extend_from_slice(format!("{}:{root_name}", root_name.len()).as_bytes());
    out.extend_from_slice(format!("12:piece lengthi{piece_len}e6:pieces").as_bytes());
    out.extend_from_slice(format!("{}:", pieces.len()).as_bytes());
    out.extend_from_slice(&pieces);
    out.extend_from_slice(b"ee");
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_local_seeder_to_windowd_to_haul_with_3x_slot_turnover() {
    let _ = rustls::crypto::CryptoProvider::install_default(rustls_rustcrypto::provider());

    let tmp = tempdir().unwrap();
    let seed_dir = tmp.path().join("seed");
    let cache_dir = tmp.path().join("cache");
    let state_dir = tmp.path().join("state");
    let dest_dir = tmp.path().join("dest");
    std::fs::create_dir_all(seed_dir.join("bundle/sub")).unwrap();
    std::fs::create_dir_all(&cache_dir).unwrap();
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::create_dir_all(&dest_dir).unwrap();

    // 2 files: 200 KiB + 160 KiB = 360 KiB, piece_len = 32 KiB => 12 pieces (11*32KiB + 8KiB last piece).
    let file_a: Vec<u8> = (0..(200 * 1024))
        .map(|i| ((i * 31 + 7) % 251) as u8)
        .collect();
    let file_b: Vec<u8> = (0..(160 * 1024))
        .map(|i| ((i * 17 + 13) % 241) as u8)
        .collect();
    std::fs::write(seed_dir.join("bundle/a.bin"), &file_a).unwrap();
    std::fs::write(seed_dir.join("bundle/sub/b.bin"), &file_b).unwrap();

    let torrent_bytes = make_multifile_torrent(
        "bundle",
        &[(&["a.bin"], &file_a), (&["sub", "b.bin"], &file_b)],
        32 * 1024,
    );
    let meta = Arc::new(TorrentMeta::from_bytes(&torrent_bytes).unwrap());
    assert_eq!(meta.num_pieces(), 12);
    assert_eq!(meta.piece_actual_length(11), Some(8 * 1024));

    let cancel = CancellationToken::new();

    // 1. Start local seeder session on 127.0.0.1:0
    let seeder_session = Session::new_with_opts(
        seed_dir.clone(),
        SessionOptions {
            dht: None,
            disable_trackers: true,
            fastresume: false,
            persistence: None,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
                enable_upnp_port_forwarding: false,
                ipv4_only: true,
                ..Default::default()
            }),
            cancellation_token: Some(cancel.clone()),
            disable_local_service_discovery: true,
            ipv4_only: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let seeder_handle = seeder_session
        .add_torrent(
            AddTorrent::from_bytes(torrent_bytes.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                output_folder: Some(seed_dir.join("bundle").to_string_lossy().into_owned()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(10),
        seeder_handle.wait_until_completed(),
    )
    .await
    .expect("seeder init timed out")
    .unwrap();
    let seeder_addr = seeder_session.listen_addr().expect("seeder listen addr");

    // 2. Start syphon-windowd with ONLY 4 slots for 12 pieces (forces 3x full slot eviction turnover!)
    let worker_session = Session::new_with_opts(
        cache_dir.clone(),
        SessionOptions {
            dht: None,
            disable_trackers: true,
            fastresume: false,
            persistence: None,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
                enable_upnp_port_forwarding: false,
                ipv4_only: true,
                ..Default::default()
            }),
            cancellation_token: Some(cancel.clone()),
            disable_local_service_discovery: true,
            ipv4_only: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let app_state = Arc::new(AppState::new(
        worker_session,
        4,
        true,
        false,
        cache_dir.clone(),
        state_dir.clone(),
        Some("test-secret".to_string()),
        16,
        vec![seeder_addr],
    ));

    let listener = tokio::net::TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .await
        .unwrap();
    let http_addr = listener.local_addr().unwrap();
    let srv_cancel = cancel.clone();
    let router = build_router(app_state);
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, router)
            .with_graceful_shutdown(async move { srv_cancel.cancelled().await })
            .await;
    });

    // 3. Run syphon-haul coordinator pulling from syphon-windowd (testing POST /torrent auto-upload too!)
    let spec = BoxEndpointSpec::parse(
        &format!("local=http://{http_addr}@none"),
        None,
        Some("test-secret"),
    )
    .unwrap();
    let client = BoxClient::new(&spec).unwrap();
    let journal =
        StateJournal::load_or_create(tmp.path().join("haul.json"), &meta.infohash_hex).unwrap();
    let writer = Arc::new(DiskWriter::new(meta.clone(), dest_dir.clone(), true));

    let initial_have = vec![false; meta.num_pieces() as usize];
    let summary = tokio::time::timeout(
        Duration::from_secs(45),
        run_haul(
            meta.clone(),
            torrent_bytes,
            &initial_have,
            journal,
            writer,
            vec![client.clone()],
            HaulConfig {
                lease_target: 6,
                workers_per_box: 2,
                poll_interval: Duration::from_millis(150),
                retry_cooldown: Duration::from_millis(50),
                limit_pieces: None,
                limit_bytes: None,
            },
            cancel.clone(),
        ),
    )
    .await
    .expect("e2e haul timed out")
    .expect("e2e haul failed");

    assert_eq!(summary.initial_missing, 12);
    assert_eq!(summary.pieces_verified_this_run, 12);
    assert_eq!(summary.remaining_missing, 0);
    assert_eq!(summary.failed_pieces, 0);
    assert_eq!(summary.bytes_verified_this_run, (360 * 1024) as u64);

    // 4. Verify exact byte-for-byte reconstructed files & all 4 cache slots reclaimed!
    assert_eq!(
        std::fs::read(dest_dir.join("bundle/a.bin")).unwrap(),
        file_a
    );
    assert_eq!(
        std::fs::read(dest_dir.join("bundle/sub/b.bin")).unwrap(),
        file_b
    );

    // With lazy-LRU seeding window enabled, the 4 most recently acked pieces stay resident in slots_seeding!
    let st = client.status().await.unwrap();
    assert_eq!(st.slots_total, 4);
    assert_eq!(st.slots_seeding, 4);
    assert_eq!(st.slots_free, 0);
    assert_eq!(st.slots_ready, 0);
    assert_eq!(st.slots_downloading, 0);

    // Explicit POST /purge evicts and hole-punches all seeding slots cleanly.
    let purged = client.purge().await.unwrap();
    assert_eq!(purged.purged, 4);
    assert_eq!(purged.slots_free, 4);
    assert_eq!(purged.slots_seeding, 0);

    let st2 = client.status().await.unwrap();
    assert_eq!(st2.slots_free, 4);
    assert_eq!(st2.slots_seeding, 0);

    cancel.cancel();
    let _ = server_task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn caps_retries_and_releases_lease_on_unwritable_piece_while_finishing_others() {
    let _ = rustls::crypto::CryptoProvider::install_default(rustls_rustcrypto::provider());

    let tmp = tempdir().unwrap();
    let seed_dir = tmp.path().join("seed");
    let cache_dir = tmp.path().join("cache");
    let state_dir = tmp.path().join("state");
    let dest_dir = tmp.path().join("dest");
    std::fs::create_dir_all(seed_dir.join("bundle")).unwrap();
    std::fs::create_dir_all(&cache_dir).unwrap();
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::create_dir_all(&dest_dir).unwrap();

    // 2 files x 64 KiB, piece_len = 32 KiB => pieces 0,1 in ok.bin; pieces 2,3 in blocked.bin.
    let file_ok: Vec<u8> = (0..(64 * 1024))
        .map(|i| ((i * 19 + 5) % 251) as u8)
        .collect();
    let file_bad: Vec<u8> = (0..(64 * 1024))
        .map(|i| ((i * 29 + 11) % 241) as u8)
        .collect();
    std::fs::write(seed_dir.join("bundle/ok.bin"), &file_ok).unwrap();
    std::fs::write(seed_dir.join("bundle/blocked.bin"), &file_bad).unwrap();

    // Pre-create dest/bundle/blocked.bin as a directory so opening it fails deterministically (EISDIR).
    // Leave dest/bundle/ok.bin missing so DiskWriter creates it automatically.
    std::fs::create_dir_all(dest_dir.join("bundle/blocked.bin")).unwrap();

    let torrent_bytes = make_multifile_torrent(
        "bundle",
        &[(&["ok.bin"], &file_ok), (&["blocked.bin"], &file_bad)],
        32 * 1024,
    );
    let meta = Arc::new(TorrentMeta::from_bytes(&torrent_bytes).unwrap());
    assert_eq!(meta.num_pieces(), 4);

    let cancel = CancellationToken::new();

    let seeder_session = Session::new_with_opts(
        seed_dir.clone(),
        SessionOptions {
            dht: None,
            disable_trackers: true,
            fastresume: false,
            persistence: None,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
                enable_upnp_port_forwarding: false,
                ipv4_only: true,
                ..Default::default()
            }),
            cancellation_token: Some(cancel.clone()),
            disable_local_service_discovery: true,
            ipv4_only: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let seeder_handle = seeder_session
        .add_torrent(
            AddTorrent::from_bytes(torrent_bytes.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                output_folder: Some(seed_dir.join("bundle").to_string_lossy().into_owned()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(10),
        seeder_handle.wait_until_completed(),
    )
    .await
    .expect("seeder init timed out")
    .unwrap();
    let seeder_addr = seeder_session.listen_addr().expect("seeder listen addr");

    let worker_session = Session::new_with_opts(
        cache_dir.clone(),
        SessionOptions {
            dht: None,
            disable_trackers: true,
            fastresume: false,
            persistence: None,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
                enable_upnp_port_forwarding: false,
                ipv4_only: true,
                ..Default::default()
            }),
            cancellation_token: Some(cancel.clone()),
            disable_local_service_discovery: true,
            ipv4_only: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let app_state = Arc::new(AppState::new(
        worker_session,
        4,
        true,
        false,
        cache_dir,
        state_dir,
        None,
        16,
        vec![seeder_addr],
    ));

    let listener = tokio::net::TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .await
        .unwrap();
    let http_addr = listener.local_addr().unwrap();
    let srv_cancel = cancel.clone();
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, build_router(app_state))
            .with_graceful_shutdown(async move { srv_cancel.cancelled().await })
            .await;
    });

    let spec =
        BoxEndpointSpec::parse(&format!("local=http://{http_addr}@none"), None, None).unwrap();
    let client = BoxClient::new(&spec).unwrap();
    let journal =
        StateJournal::load_or_create(tmp.path().join("haul.json"), &meta.infohash_hex).unwrap();
    let writer = Arc::new(DiskWriter::new(meta.clone(), dest_dir.clone(), true));

    let initial_have = vec![false; meta.num_pieces() as usize];
    let summary = tokio::time::timeout(
        Duration::from_secs(20),
        run_haul(
            meta.clone(),
            torrent_bytes,
            &initial_have,
            journal,
            writer,
            vec![client.clone()],
            HaulConfig {
                lease_target: 4,
                workers_per_box: 2,
                poll_interval: Duration::from_millis(50),
                retry_cooldown: Duration::from_millis(50),
                limit_pieces: None,
                limit_bytes: None,
            },
            cancel.clone(),
        ),
    )
    .await
    .expect("retry-cap test timed out (would hang without retry cap)")
    .expect("haul returned unexpected error");

    assert_eq!(summary.pieces_verified_this_run, 2);
    assert_eq!(summary.failed_pieces, 2);
    assert_eq!(summary.remaining_missing, 2);
    assert_eq!(
        std::fs::read(dest_dir.join("bundle/ok.bin")).unwrap(),
        file_ok
    );

    // Abandoned pieces (2,3) were purged; verified pieces (0,1) stay resident in slots_seeding until purged.
    let st = client.status().await.unwrap();
    assert_eq!(st.slots_free, 2);
    assert_eq!(st.slots_seeding, 2);
    assert_eq!(st.slots_ready, 0);
    assert_eq!(st.slots_downloading, 0);
    let purged = client.purge().await.unwrap();
    assert_eq!(purged.purged, 2);
    assert_eq!(purged.slots_free, 4);

    cancel.cancel();
    let _ = server_task.await;
}

fn fast_e2e_tuning() -> BoxClientTuning {
    BoxClientTuning {
        ctrl_connect_timeout: Duration::from_millis(250),
        ctrl_timeout: Duration::from_millis(300),
        stream_connect_timeout: Duration::from_millis(250),
        chunk_stall_timeout: Duration::from_millis(60),
        ctrl_max_attempts: 2,
        startup_health_attempts: 2,
        max_pull_attempts: 2,
        retry_backoffs: vec![Duration::from_millis(15)],
        pull_retry_delay: Duration::from_millis(15),
    }
}

async fn spawn_local_seeder_and_windowd(
    seed_dir: std::path::PathBuf,
    bundle_name: &str,
    cache_dir: std::path::PathBuf,
    state_dir: std::path::PathBuf,
    torrent_bytes: Vec<u8>,
    slots: usize,
    cancel: CancellationToken,
) -> (
    Arc<Session>,
    Arc<Session>,
    SocketAddr,
    tokio::task::JoinHandle<()>,
) {
    let seeder_session = Session::new_with_opts(
        seed_dir.clone(),
        SessionOptions {
            dht: None,
            disable_trackers: true,
            fastresume: false,
            persistence: None,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
                enable_upnp_port_forwarding: false,
                ipv4_only: true,
                ..Default::default()
            }),
            cancellation_token: Some(cancel.clone()),
            disable_local_service_discovery: true,
            ipv4_only: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let seeder_handle = seeder_session
        .add_torrent(
            AddTorrent::from_bytes(torrent_bytes),
            Some(AddTorrentOptions {
                overwrite: true,
                output_folder: Some(seed_dir.join(bundle_name).to_string_lossy().into_owned()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(10),
        seeder_handle.wait_until_completed(),
    )
    .await
    .expect("seeder init timed out")
    .unwrap();
    let seeder_addr = seeder_session.listen_addr().expect("seeder listen addr");

    let worker_session = Session::new_with_opts(
        cache_dir.clone(),
        SessionOptions {
            dht: None,
            disable_trackers: true,
            fastresume: false,
            persistence: None,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
                enable_upnp_port_forwarding: false,
                ipv4_only: true,
                ..Default::default()
            }),
            cancellation_token: Some(cancel.clone()),
            disable_local_service_discovery: true,
            ipv4_only: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let app_state = Arc::new(AppState::new(
        worker_session.clone(),
        slots,
        true,
        false,
        cache_dir,
        state_dir,
        None,
        16,
        vec![seeder_addr],
    ));

    let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .await
        .unwrap();
    let http_addr = listener.local_addr().unwrap();
    let srv_cancel = cancel;
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, build_router(app_state))
            .with_graceful_shutdown(async move { srv_cancel.cancelled().await })
            .await;
    });

    (seeder_session, worker_session, http_addr, server_task)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeout_on_piece_404_never_purges_remote_slot_and_fails_over_to_healthy_box() {
    let _ = rustls::crypto::CryptoProvider::install_default(rustls_rustcrypto::provider());

    let tmp = tempdir().unwrap();
    let seed_dir = tmp.path().join("seed");
    let cache_dir = tmp.path().join("cache");
    let state_dir = tmp.path().join("state");
    let dest_dir = tmp.path().join("dest");
    std::fs::create_dir_all(seed_dir.join("bundle")).unwrap();
    std::fs::create_dir_all(&cache_dir).unwrap();
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::create_dir_all(&dest_dir).unwrap();

    // 406 pieces x 1024 B so piece ID 404 is a real piece index!
    let piece_len = 1024usize;
    let num_pieces = 406usize;
    let payload: Vec<u8> = (0..(num_pieces * piece_len))
        .map(|i| ((i * 37 + 11) % 251) as u8)
        .collect();
    std::fs::write(seed_dir.join("bundle/data.bin"), &payload).unwrap();

    let torrent_bytes = make_multifile_torrent("bundle", &[(&["data.bin"], &payload)], piece_len);
    let meta = Arc::new(TorrentMeta::from_bytes(&torrent_bytes).unwrap());
    assert_eq!(meta.num_pieces(), 406);

    let cancel = CancellationToken::new();
    let (_seeder, _worker, healthy_addr, healthy_srv) = spawn_local_seeder_and_windowd(
        seed_dir,
        "bundle",
        cache_dir,
        state_dir,
        torrent_bytes.clone(),
        8,
        cancel.clone(),
    )
    .await;

    // Raw TCP mock server for `flaky_404_box` that claims piece 404 is Ready, stalls mid-stream
    // after sending 404 bytes (so both piece=404 and got=404 contain "404"), and records all /ack calls.
    let recorded_acks: Arc<Mutex<Vec<AckRequest>>> = Arc::new(Mutex::new(Vec::new()));
    let leased_on_flaky: Arc<Mutex<Vec<u32>>> = Arc::new(Mutex::new(vec![404]));
    let pull_attempts_404 = Arc::new(AtomicUsize::new(0));

    let flaky_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let flaky_addr = flaky_listener.local_addr().unwrap();
    let acks_srv = recorded_acks.clone();
    let leased_srv = leased_on_flaky.clone();
    let pulls_srv = pull_attempts_404.clone();
    let infohash = meta.infohash_hex.clone();
    let total_size = meta.total_size;

    let flaky_srv = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = flaky_listener.accept().await else {
                break;
            };
            let acks_conn = acks_srv.clone();
            let leased_conn = leased_srv.clone();
            let pulls_conn = pulls_srv.clone();
            let hash_conn = infohash.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 16 * 1024];
                let Ok(n) = stream.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                let raw = String::from_utf8_lossy(&buf[..n]);
                let first_line = raw.lines().next().unwrap_or("");
                let body_str = raw.split("\r\n\r\n").nth(1).unwrap_or("");

                if first_line.starts_with("GET /health") {
                    let h = HealthResponse {
                        ok: true,
                        loaded: true,
                        infohash: Some(hash_conn),
                        num_pieces: 406,
                        piece_length: 1024,
                        total_size,
                        engine_error: None,
                    };
                    let b = serde_json::to_string(&h).unwrap();
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}",
                        b.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                } else if first_line.starts_with("GET /status") {
                    let rdy = leased_conn.lock().clone();
                    let st = StatusResponse {
                        loaded: true,
                        infohash: Some(hash_conn),
                        slots_total: 8,
                        slots_free: 8usize.saturating_sub(rdy.len()),
                        slots_downloading: 0,
                        slots_ready: rdy.len(),
                        slots_seeding: 0,
                        lease_queued: 0,
                        ready_pieces: rdy,
                        active_peers: 1,
                        connecting_peers: 0,
                        queued_peers: 0,
                        seen_peers: 1,
                        down_bps: 1024,
                        up_bps: 0,
                        fetched_bytes: 1024,
                        uploaded_bytes: 0,
                        lifetime_fetched_bytes: 1024,
                        lifetime_uploaded_bytes: 0,
                        rss_bytes: 1024 * 1024,
                        disk_free_bytes: 1024 * 1024 * 1024,
                        uptime_sec: 100,
                        engine_error: None,
                    };
                    let b = serde_json::to_string(&st).unwrap();
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}",
                        b.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                } else if first_line.starts_with("POST /lease") {
                    if let Ok(req) = serde_json::from_str::<LeaseRequest>(body_str) {
                        let rdy_len = {
                            let mut l = leased_conn.lock();
                            l.retain(|p| !req.cancel.contains(p));
                            for p in req.add {
                                if !l.contains(&p) {
                                    l.push(p);
                                }
                            }
                            l.len()
                        };
                        let lr = LeaseResponse {
                            leased_total: rdy_len,
                            slots_free: 8usize.saturating_sub(rdy_len),
                            slots_downloading: 0,
                            slots_ready: rdy_len,
                            slots_seeding: 0,
                            lease_queued: 0,
                        };
                        let b = serde_json::to_string(&lr).unwrap();
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}",
                            b.len()
                        );
                        let _ = stream.write_all(resp.as_bytes()).await;
                    }
                } else if first_line.starts_with("POST /ack") {
                    if let Ok(req) = serde_json::from_str::<AckRequest>(body_str) {
                        let rdy_len = {
                            acks_conn.lock().push(req.clone());
                            let mut l = leased_conn.lock();
                            l.retain(|p| !req.pieces.contains(p));
                            l.len()
                        };
                        let ar = AckResponse {
                            acked: req.pieces.len(),
                            deferred: 0,
                            slots_free: 8usize.saturating_sub(rdy_len),
                            slots_downloading: 0,
                            slots_ready: rdy_len,
                            slots_seeding: 0,
                        };
                        let b = serde_json::to_string(&ar).unwrap();
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}",
                            b.len()
                        );
                        let _ = stream.write_all(resp.as_bytes()).await;
                    }
                } else if first_line.starts_with("GET /piece/") {
                    pulls_conn.fetch_add(1, Ordering::SeqCst);
                    let hdr = "HTTP/1.1 200 OK\r\nContent-Length: 1024\r\n\r\n";
                    let _ = stream.write_all(hdr.as_bytes()).await;
                    // Write 404 bytes and stall past chunk_stall_timeout (60ms)!
                    let _ = stream.write_all(&vec![0x55; 404]).await;
                    tokio::time::sleep(Duration::from_millis(160)).await;
                }
                let _ = stream.shutdown().await;
            });
        }
    });

    // Pre-populate all pieces except 404 so piece 404 is deterministically pulled from flaky_404_box first!
    let writer = Arc::new(DiskWriter::new(meta.clone(), dest_dir.clone(), true));
    let mut initial_have = vec![true; num_pieces];
    initial_have[404] = false;
    for (p, &has) in initial_have.iter().enumerate() {
        if has {
            let start = p * piece_len;
            writer
                .verify_and_write_piece(p as u32, &payload[start..start + piece_len])
                .unwrap();
        }
    }

    let flaky_client = BoxClient::new_with_tuning(
        &BoxEndpointSpec::parse(&format!("flaky404=http://{flaky_addr}@none"), None, None).unwrap(),
        fast_e2e_tuning(),
    )
    .unwrap();
    let healthy_client = BoxClient::new_with_tuning(
        &BoxEndpointSpec::parse(&format!("healthy=http://{healthy_addr}@none"), None, None)
            .unwrap(),
        fast_e2e_tuning(),
    )
    .unwrap();

    let journal =
        StateJournal::load_or_create(tmp.path().join("haul404.json"), &meta.infohash_hex).unwrap();
    let summary = tokio::time::timeout(
        Duration::from_secs(20),
        run_haul(
            meta.clone(),
            torrent_bytes,
            &initial_have,
            journal,
            writer.clone(),
            vec![flaky_client, healthy_client],
            HaulConfig {
                lease_target: 4,
                workers_per_box: 1,
                poll_interval: Duration::from_millis(40),
                retry_cooldown: Duration::from_millis(40),
                limit_pieces: None,
                limit_bytes: None,
            },
            cancel.clone(),
        ),
    )
    .await
    .expect("piece 404 failover test timed out")
    .expect("piece 404 failover haul failed");

    assert_eq!(summary.initial_missing, 1);
    assert_eq!(summary.pieces_verified_this_run, 1);
    assert_eq!(summary.remaining_missing, 0);
    assert_eq!(summary.failed_pieces, 0);
    assert!(
        pull_attempts_404.load(Ordering::SeqCst) >= 2,
        "expected flaky_404_box to attempt and stall on piece 404"
    );

    // Crucial invariant: timeout on piece 404 with got=404 bytes MUST NEVER trigger ack(purge=true)!
    {
        let acks = recorded_acks.lock();
        assert!(
            acks.iter().all(|a| !a.purge),
            "flaky_404_box falsely received purge=true ack on timeout: {acks:?}"
        );
    }

    assert!(writer.verify_existing_piece(404).unwrap());
    assert_eq!(
        std::fs::read(dest_dir.join("bundle/data.bin")).unwrap(),
        payload
    );

    cancel.cancel();
    flaky_srv.abort();
    let _ = healthy_srv.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partial_preflight_and_dead_box_over_64_leases_revokes_and_fails_over_with_zero_byte_files()
{
    let _ = rustls::crypto::CryptoProvider::install_default(rustls_rustcrypto::provider());

    let tmp = tempdir().unwrap();
    let seed_dir = tmp.path().join("seed");
    let cache_dir = tmp.path().join("cache");
    let state_dir = tmp.path().join("state");
    let dest_dir = tmp.path().join("dest");
    std::fs::create_dir_all(seed_dir.join("bundle/empty")).unwrap();
    std::fs::create_dir_all(seed_dir.join("bundle/data")).unwrap();
    std::fs::create_dir_all(seed_dir.join("bundle/tail")).unwrap();
    std::fs::create_dir_all(seed_dir.join("bundle/.pad")).unwrap();
    std::fs::create_dir_all(&cache_dir).unwrap();
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::create_dir_all(&dest_dir).unwrap();

    // 80 pieces x 4 KiB = 320 KiB (> ENDGAME_THRESHOLD_PIECES = 64!), plus 0-byte files & .pad/0.
    let piece_len = 4096usize;
    let num_pieces = 80usize;
    let payload: Vec<u8> = (0..(num_pieces * piece_len))
        .map(|i| ((i * 23 + 17) % 251) as u8)
        .collect();
    std::fs::write(seed_dir.join("bundle/empty/README.empty"), b"").unwrap();
    std::fs::write(seed_dir.join("bundle/data/payload.bin"), &payload).unwrap();
    std::fs::write(seed_dir.join("bundle/tail/sentinel.zero"), b"").unwrap();
    std::fs::write(seed_dir.join("bundle/.pad/0"), b"").unwrap();

    let torrent_bytes = make_multifile_torrent(
        "bundle",
        &[
            (&["empty", "README.empty"], b""),
            (&["data", "payload.bin"], &payload),
            (&["tail", "sentinel.zero"], b""),
            (&[".pad", "0"], b""),
        ],
        piece_len,
    );
    let meta = Arc::new(TorrentMeta::from_bytes(&torrent_bytes).unwrap());
    assert_eq!(meta.num_pieces(), 80);

    let cancel = CancellationToken::new();

    // Box 0: Completely offline during preflight (closed port).
    let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let offline_addr = dead_listener.local_addr().unwrap();
    drop(dead_listener);

    // Box 2: Healthy real syphon-windowd with ONLY 4 slots (so it can lease at most 4 pieces at once,
    // leaving 76 > 64 pieces for `dying_giant` to hoard before dying!).
    let (_seeder, _worker, steady_addr, steady_srv) = spawn_local_seeder_and_windowd(
        seed_dir,
        "bundle",
        cache_dir,
        state_dir,
        torrent_bytes.clone(),
        4,
        cancel.clone(),
    )
    .await;

    // Box 1 (`dying_giant`): 80 slots; succeeds preflight and hoards > 64 leases on its first
    // `POST /lease`, then immediately dies (closing its listener & dropping all subsequent connections).
    let giant_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let giant_addr = giant_listener.local_addr().unwrap();
    let hoarded_leases = Arc::new(AtomicUsize::new(0));
    let giant_dead = Arc::new(AtomicBool::new(false));
    let hoarded_srv = hoarded_leases.clone();
    let dead_srv = giant_dead.clone();
    let infohash = meta.infohash_hex.clone();
    let total_size = meta.total_size;

    let giant_srv = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = giant_listener.accept().await else {
                break;
            };
            if dead_srv.load(Ordering::SeqCst) {
                drop(stream);
                continue;
            }
            let mut buf = vec![0u8; 32 * 1024];
            let Ok(n) = stream.read(&mut buf).await else {
                continue;
            };
            if n == 0 {
                continue;
            }
            let raw = String::from_utf8_lossy(&buf[..n]);
            let first_line = raw.lines().next().unwrap_or("");
            let body_str = raw.split("\r\n\r\n").nth(1).unwrap_or("");

            if first_line.starts_with("GET /health") {
                let h = HealthResponse {
                    ok: true,
                    loaded: true,
                    infohash: Some(infohash.clone()),
                    num_pieces: 80,
                    piece_length: 4096,
                    total_size,
                    engine_error: None,
                };
                let b = serde_json::to_string(&h).unwrap();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}",
                    b.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            } else if first_line.starts_with("GET /status") {
                let st = StatusResponse {
                    loaded: true,
                    infohash: Some(infohash.clone()),
                    slots_total: 80,
                    slots_free: 80,
                    slots_downloading: 0,
                    slots_ready: 0,
                    slots_seeding: 0,
                    lease_queued: 0,
                    ready_pieces: Vec::new(),
                    active_peers: 1,
                    connecting_peers: 0,
                    queued_peers: 0,
                    seen_peers: 1,
                    down_bps: 100,
                    up_bps: 0,
                    fetched_bytes: 0,
                    uploaded_bytes: 0,
                    lifetime_fetched_bytes: 0,
                    lifetime_uploaded_bytes: 0,
                    rss_bytes: 1024,
                    disk_free_bytes: 1024 * 1024 * 1024,
                    uptime_sec: 10,
                    engine_error: None,
                };
                let b = serde_json::to_string(&st).unwrap();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}",
                    b.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            } else if first_line.starts_with("POST /lease")
                && let Ok(req) = serde_json::from_str::<LeaseRequest>(body_str)
            {
                let count = req.add.len();
                hoarded_srv.fetch_add(count, Ordering::SeqCst);
                let lr = LeaseResponse {
                    leased_total: count,
                    slots_free: 80usize.saturating_sub(count),
                    slots_downloading: count,
                    slots_ready: 0,
                    slots_seeding: 0,
                    lease_queued: 0,
                };
                let b = serde_json::to_string(&lr).unwrap();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}",
                    b.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.shutdown().await;
                // Die immediately after hoarding > 64 leases!
                dead_srv.store(true, Ordering::SeqCst);
                continue;
            }
            let _ = stream.shutdown().await;
        }
    });

    let client_offline = BoxClient::new_with_tuning(
        &BoxEndpointSpec::parse(&format!("offline=http://{offline_addr}@none"), None, None)
            .unwrap(),
        fast_e2e_tuning(),
    )
    .unwrap();
    let client_giant = BoxClient::new_with_tuning(
        &BoxEndpointSpec::parse(&format!("giant=http://{giant_addr}@none"), None, None).unwrap(),
        fast_e2e_tuning(),
    )
    .unwrap();
    let client_steady = BoxClient::new_with_tuning(
        &BoxEndpointSpec::parse(&format!("steady=http://{steady_addr}@none"), None, None).unwrap(),
        fast_e2e_tuning(),
    )
    .unwrap();

    let journal =
        StateJournal::load_or_create(tmp.path().join("haul-failover.json"), &meta.infohash_hex)
            .unwrap();
    let writer = Arc::new(DiskWriter::new(meta.clone(), dest_dir.clone(), true));
    let initial_have = vec![false; num_pieces];

    // Put `client_giant` BEFORE `client_steady` and `client_offline` first to test partial preflight
    // + giant hoarding > 64 leases + quarantine revocation + 20x slot turnover on `client_steady`!
    let summary = tokio::time::timeout(
        Duration::from_secs(30),
        run_haul(
            meta.clone(),
            torrent_bytes,
            &initial_have,
            journal,
            writer,
            vec![client_offline, client_giant, client_steady],
            HaulConfig {
                lease_target: 80,
                workers_per_box: 2,
                poll_interval: Duration::from_millis(40),
                retry_cooldown: Duration::from_millis(40),
                limit_pieces: None,
                limit_bytes: None,
            },
            cancel.clone(),
        ),
    )
    .await
    .expect("dead-box >64-lease failover timed out (endgame deadlock!)")
    .expect("dead-box >64-lease failover returned error");

    assert!(
        hoarded_leases.load(Ordering::SeqCst) > 64,
        "expected dying_giant to hoard > 64 leases, got {}",
        hoarded_leases.load(Ordering::SeqCst)
    );
    assert_eq!(summary.initial_missing, 80);
    assert_eq!(summary.pieces_verified_this_run, 80);
    assert_eq!(summary.remaining_missing, 0);
    assert_eq!(summary.failed_pieces, 0);

    // Verify full payload reconstruction AND 0-byte file materialization (excluding .pad/).
    assert_eq!(
        std::fs::read(dest_dir.join("bundle/data/payload.bin")).unwrap(),
        payload
    );
    assert_eq!(
        std::fs::metadata(dest_dir.join("bundle/empty/README.empty"))
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        std::fs::metadata(dest_dir.join("bundle/tail/sentinel.zero"))
            .unwrap()
            .len(),
        0
    );
    assert!(!dest_dir.join("bundle/.pad").exists());

    cancel.cancel();
    giant_srv.abort();
    let _ = steady_srv.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn limit_pieces_drains_inflight_and_cancels_remaining_remote_leases() {
    let _ = rustls::crypto::CryptoProvider::install_default(rustls_rustcrypto::provider());

    let tmp = tempdir().unwrap();
    let seed_dir = tmp.path().join("seed");
    let cache_dir = tmp.path().join("cache");
    let state_dir = tmp.path().join("state");
    let dest_dir = tmp.path().join("dest");
    std::fs::create_dir_all(seed_dir.join("bundle")).unwrap();
    std::fs::create_dir_all(&cache_dir).unwrap();
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::create_dir_all(&dest_dir).unwrap();

    // 16 pieces x 16 KiB = 256 KiB; windowd has 12 slots, limit_pieces = Some(3).
    let piece_len = 16 * 1024usize;
    let num_pieces = 16usize;
    let payload: Vec<u8> = (0..(num_pieces * piece_len))
        .map(|i| ((i * 41 + 3) % 251) as u8)
        .collect();
    std::fs::write(seed_dir.join("bundle/blob.bin"), &payload).unwrap();

    let torrent_bytes = make_multifile_torrent("bundle", &[(&["blob.bin"], &payload)], piece_len);
    let meta = Arc::new(TorrentMeta::from_bytes(&torrent_bytes).unwrap());
    assert_eq!(meta.num_pieces(), 16);

    let cancel = CancellationToken::new();
    let (_seeder, _worker, http_addr, srv_task) = spawn_local_seeder_and_windowd(
        seed_dir,
        "bundle",
        cache_dir,
        state_dir,
        torrent_bytes.clone(),
        12,
        cancel.clone(),
    )
    .await;

    let client = BoxClient::new_with_tuning(
        &BoxEndpointSpec::parse(&format!("local=http://{http_addr}@none"), None, None).unwrap(),
        fast_e2e_tuning(),
    )
    .unwrap();
    let journal_path = tmp.path().join("haul-limit.json");
    let journal = StateJournal::load_or_create(journal_path.clone(), &meta.infohash_hex).unwrap();
    let writer = Arc::new(DiskWriter::new(meta.clone(), dest_dir, true));
    let initial_have = vec![false; num_pieces];

    let summary = tokio::time::timeout(
        Duration::from_secs(20),
        run_haul(
            meta.clone(),
            torrent_bytes,
            &initial_have,
            journal,
            writer.clone(),
            vec![client.clone()],
            HaulConfig {
                lease_target: 12,
                workers_per_box: 2,
                poll_interval: Duration::from_millis(50),
                retry_cooldown: Duration::from_millis(50),
                limit_pieces: Some(3),
                limit_bytes: None,
            },
            cancel.clone(),
        ),
    )
    .await
    .expect("limit_pieces haul timed out")
    .expect("limit_pieces haul failed");

    assert!(summary.pieces_verified_this_run >= 3);
    assert!(summary.pieces_verified_this_run < num_pieces);

    // Every verified piece (including any drained in-flight task) must be persisted in StateJournal
    // and valid on disk!
    let reloaded = StateJournal::load_or_create(journal_path, &meta.infohash_hex).unwrap();
    assert_eq!(
        reloaded.verified_pieces().len(),
        summary.pieces_verified_this_run
    );
    for &p in reloaded.verified_pieces() {
        assert!(writer.verify_existing_piece(p).unwrap());
    }

    // All unpulled remote leases MUST be cancelled on exit: 0 downloading, 0 ready, 0 queued!
    let st = client.status().await.unwrap();
    assert_eq!(st.slots_downloading, 0);
    assert_eq!(st.slots_ready, 0);
    assert_eq!(st.lease_queued, 0);
    assert_eq!(st.slots_seeding, summary.pieces_verified_this_run);
    assert_eq!(st.slots_free, 12 - summary.pieces_verified_this_run);

    cancel.cancel();
    let _ = srv_task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn endgame_colease_steals_from_slow_box_and_cancels_cleanly_on_loser() {
    let _ = rustls::crypto::CryptoProvider::install_default(rustls_rustcrypto::provider());

    let tmp = tempdir().unwrap();
    let seed_dir = tmp.path().join("seed");
    let cache_dir = tmp.path().join("cache");
    let state_dir = tmp.path().join("state");
    let dest_dir = tmp.path().join("dest");
    std::fs::create_dir_all(seed_dir.join("bundle")).unwrap();
    std::fs::create_dir_all(&cache_dir).unwrap();
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::create_dir_all(&dest_dir).unwrap();

    // 8 pieces x 8 KiB; slow_box stays online (0 errors) with 0 peers / 0 ready pieces,
    // while fast_box (real syphon-windowd) finishes its initial 4 pieces, steals slow_box's 4 pieces
    // in endgame, and cancels them cleanly on slow_box via POST /lease(cancel)!
    let piece_len = 8 * 1024usize;
    let num_pieces = 8usize;
    let payload: Vec<u8> = (0..(num_pieces * piece_len))
        .map(|i| ((i * 53 + 9) % 251) as u8)
        .collect();
    std::fs::write(seed_dir.join("bundle/game.bin"), &payload).unwrap();

    let torrent_bytes = make_multifile_torrent("bundle", &[(&["game.bin"], &payload)], piece_len);
    let meta = Arc::new(TorrentMeta::from_bytes(&torrent_bytes).unwrap());

    let cancel = CancellationToken::new();
    let (_seeder, _worker, fast_addr, fast_srv) = spawn_local_seeder_and_windowd(
        seed_dir,
        "bundle",
        cache_dir,
        state_dir,
        torrent_bytes.clone(),
        4,
        cancel.clone(),
    )
    .await;

    let slow_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let slow_addr = slow_listener.local_addr().unwrap();
    let slow_active_leases: Arc<Mutex<Vec<u32>>> = Arc::new(Mutex::new(Vec::new()));
    let slow_cancels_seen = Arc::new(AtomicUsize::new(0));
    let leases_srv = slow_active_leases.clone();
    let cancels_srv = slow_cancels_seen.clone();
    let infohash = meta.infohash_hex.clone();
    let total_size = meta.total_size;

    let slow_srv = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = slow_listener.accept().await else {
                break;
            };
            let mut buf = vec![0u8; 16 * 1024];
            let Ok(n) = stream.read(&mut buf).await else {
                continue;
            };
            if n == 0 {
                continue;
            }
            let raw = String::from_utf8_lossy(&buf[..n]);
            let first_line = raw.lines().next().unwrap_or("");
            let body_str = raw.split("\r\n\r\n").nth(1).unwrap_or("");

            if first_line.starts_with("GET /health") {
                let h = HealthResponse {
                    ok: true,
                    loaded: true,
                    infohash: Some(infohash.clone()),
                    num_pieces: 8,
                    piece_length: 8192,
                    total_size,
                    engine_error: None,
                };
                let b = serde_json::to_string(&h).unwrap();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}",
                    b.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            } else if first_line.starts_with("GET /status") {
                let dl_len = leases_srv.lock().len();
                let st = StatusResponse {
                    loaded: true,
                    infohash: Some(infohash.clone()),
                    slots_total: 4,
                    slots_free: 4usize.saturating_sub(dl_len),
                    slots_downloading: dl_len,
                    slots_ready: 0,
                    slots_seeding: 0,
                    lease_queued: 0,
                    ready_pieces: Vec::new(),
                    active_peers: 0,
                    connecting_peers: 0,
                    queued_peers: 0,
                    seen_peers: 0,
                    down_bps: 0,
                    up_bps: 0,
                    fetched_bytes: 0,
                    uploaded_bytes: 0,
                    lifetime_fetched_bytes: 0,
                    lifetime_uploaded_bytes: 0,
                    rss_bytes: 1024,
                    disk_free_bytes: 1024 * 1024 * 1024,
                    uptime_sec: 50,
                    engine_error: None,
                };
                let b = serde_json::to_string(&st).unwrap();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}",
                    b.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            } else if first_line.starts_with("POST /lease")
                && let Ok(req) = serde_json::from_str::<LeaseRequest>(body_str)
            {
                let dl_len = {
                    let mut l = leases_srv.lock();
                    cancels_srv.fetch_add(req.cancel.len(), Ordering::SeqCst);
                    l.retain(|p| !req.cancel.contains(p));
                    for p in req.add {
                        if !l.contains(&p) {
                            l.push(p);
                        }
                    }
                    l.len()
                };
                let lr = LeaseResponse {
                    leased_total: dl_len,
                    slots_free: 4usize.saturating_sub(dl_len),
                    slots_downloading: dl_len,
                    slots_ready: 0,
                    slots_seeding: 0,
                    lease_queued: 0,
                };
                let b = serde_json::to_string(&lr).unwrap();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}",
                    b.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
            let _ = stream.shutdown().await;
        }
    });

    let slow_client = BoxClient::new_with_tuning(
        &BoxEndpointSpec::parse(&format!("slow=http://{slow_addr}@none"), None, None).unwrap(),
        fast_e2e_tuning(),
    )
    .unwrap();
    let fast_client = BoxClient::new_with_tuning(
        &BoxEndpointSpec::parse(&format!("fast=http://{fast_addr}@none"), None, None).unwrap(),
        fast_e2e_tuning(),
    )
    .unwrap();

    let journal =
        StateJournal::load_or_create(tmp.path().join("haul-endgame.json"), &meta.infohash_hex)
            .unwrap();
    let writer = Arc::new(DiskWriter::new(meta.clone(), dest_dir.clone(), true));
    let initial_have = vec![false; num_pieces];

    let summary = tokio::time::timeout(
        Duration::from_secs(20),
        run_haul(
            meta.clone(),
            torrent_bytes,
            &initial_have,
            journal,
            writer,
            vec![slow_client, fast_client],
            HaulConfig {
                lease_target: 4,
                workers_per_box: 2,
                poll_interval: Duration::from_millis(40),
                retry_cooldown: Duration::from_millis(40),
                limit_pieces: None,
                limit_bytes: None,
            },
            cancel.clone(),
        ),
    )
    .await
    .expect("endgame colease test timed out")
    .expect("endgame colease test failed");

    assert_eq!(summary.pieces_verified_this_run, 8);
    assert_eq!(summary.remaining_missing, 0);
    assert_eq!(summary.failed_pieces, 0);
    assert!(
        slow_cancels_seen.load(Ordering::SeqCst) > 0,
        "expected losing co-leased pieces on slow_box to be cancelled"
    );
    assert!(
        slow_active_leases.lock().is_empty(),
        "expected 0 leftover leases on slow_box after haul exit"
    );
    assert_eq!(
        std::fs::read(dest_dir.join("bundle/game.bin")).unwrap(),
        payload
    );

    cancel.cancel();
    slow_srv.abort();
    let _ = fast_srv.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn brokerless_cookie_mtls_recovers_errored_engine_and_purges_active_slots() {
    syphon_common::cookie_tls::ensure_crypto_provider();

    let tmp = tempdir().unwrap();
    let seed_dir = tmp.path().join("seed");
    let cache_dir = tmp.path().join("cache");
    let state_dir = tmp.path().join("state");
    let dest_dir = tmp.path().join("dest");
    std::fs::create_dir_all(seed_dir.join("bundle")).unwrap();
    std::fs::create_dir_all(&cache_dir).unwrap();
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::create_dir_all(&dest_dir).unwrap();

    let piece_len = 16 * 1024usize;
    let num_pieces = 8usize;
    let payload: Vec<u8> = (0..(num_pieces * piece_len))
        .map(|i| ((i * 43 + 19) % 251) as u8)
        .collect();
    std::fs::write(seed_dir.join("bundle/mtls.bin"), &payload).unwrap();

    let torrent_bytes = make_multifile_torrent("bundle", &[(&["mtls.bin"], &payload)], piece_len);
    let meta = Arc::new(TorrentMeta::from_bytes(&torrent_bytes).unwrap());

    let cancel = CancellationToken::new();
    let seeder_session = Session::new_with_opts(
        seed_dir.clone(),
        SessionOptions {
            dht: None,
            disable_trackers: true,
            fastresume: false,
            persistence: None,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
                enable_upnp_port_forwarding: false,
                ipv4_only: true,
                ..Default::default()
            }),
            cancellation_token: Some(cancel.clone()),
            disable_local_service_discovery: true,
            ipv4_only: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let seeder_handle = seeder_session
        .add_torrent(
            AddTorrent::from_bytes(torrent_bytes.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                output_folder: Some(seed_dir.join("bundle").to_string_lossy().into_owned()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    seeder_handle.wait_until_completed().await.unwrap();
    let seeder_addr = seeder_session.listen_addr().unwrap();

    let worker_session = Session::new_with_opts(
        cache_dir.clone(),
        SessionOptions {
            dht: None,
            disable_trackers: true,
            fastresume: false,
            persistence: None,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
                enable_upnp_port_forwarding: false,
                ipv4_only: true,
                ..Default::default()
            }),
            cancellation_token: Some(cancel.clone()),
            disable_local_service_discovery: true,
            ipv4_only: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let app_state = Arc::new(AppState::new(
        worker_session,
        4,
        true,
        false,
        cache_dir,
        state_dir,
        None,
        16,
        vec![seeder_addr],
    ));

    // Preload the torrent and deliberately inject a fatal engine error BEFORE syphon-haul connects!
    app_state
        .load_torrent_bytes(torrent_bytes.clone())
        .await
        .unwrap();
    {
        let g = app_state.torrent.read().await;
        g.as_ref()
            .unwrap()
            .handle
            .stop_with_error(anyhow::anyhow!("simulated transient disk hiccup"));
    }

    let cookie = "brokerless-fleet-cookie-secret-2026";
    let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .await
        .unwrap();
    let tls_addr = listener.local_addr().unwrap();
    let srv_cancel = cancel.clone();
    let router = build_router(app_state);
    let srv_task = tokio::spawn(async move {
        serve_on_listener(listener, router, Some(cookie), srv_cancel)
            .await
            .unwrap();
    });

    // Wrong cookie BoxClient must fail TLS handshake.
    let bad_spec = BoxEndpointSpec::parse_with_cookie(
        &format!("tlsbox=https://{tls_addr}@none"),
        None,
        None,
        Some("wrong-cookie-secret-0000"),
    )
    .unwrap();
    let bad_client = BoxClient::new_with_tuning(&bad_spec, fast_e2e_tuning()).unwrap();
    assert!(bad_client.health().await.is_err());

    // Matching cookie BoxClient observes `engine_error`, auto-recovers via POST /torrent in preflight,
    // and completes 100% of the haul over Ed25519 cookie-mTLS!
    let good_spec = BoxEndpointSpec::parse_with_cookie(
        &format!("tlsbox=https://{tls_addr}@none"),
        None,
        None,
        Some(cookie),
    )
    .unwrap();
    let client = BoxClient::new_with_tuning(&good_spec, fast_e2e_tuning()).unwrap();
    let pre_h = client.health().await.unwrap();
    assert!(!pre_h.ok && pre_h.engine_error.is_some());

    let journal =
        StateJournal::load_or_create(tmp.path().join("haul-mtls.json"), &meta.infohash_hex)
            .unwrap();
    let writer = Arc::new(DiskWriter::new(meta.clone(), dest_dir.clone(), true));
    let initial_have = vec![false; num_pieces];

    let summary = tokio::time::timeout(
        Duration::from_secs(20),
        run_haul(
            meta.clone(),
            torrent_bytes,
            &initial_have,
            journal,
            writer,
            vec![client.clone()],
            HaulConfig {
                lease_target: 4,
                workers_per_box: 2,
                poll_interval: Duration::from_millis(50),
                retry_cooldown: Duration::from_millis(50),
                limit_pieces: None,
                limit_bytes: None,
            },
            cancel.clone(),
        ),
    )
    .await
    .expect("brokerless cookie-mTLS haul timed out")
    .expect("brokerless cookie-mTLS haul failed");

    assert_eq!(summary.pieces_verified_this_run, 8);
    assert_eq!(summary.remaining_missing, 0);
    assert_eq!(
        std::fs::read(dest_dir.join("bundle/mtls.bin")).unwrap(),
        payload
    );

    // Lease active pieces and verify `purge_all()` (`PurgeRequest { include_active: true }`)
    // clears both active and seeding slots in a single RPC!
    client.lease_seed(vec![0, 1]).await.unwrap();
    let pr = client.purge_all().await.unwrap();
    assert!(pr.purged >= 2);
    assert_eq!(pr.slots_free, 4);
    assert_eq!(pr.slots_seeding, 0);

    cancel.cancel();
    srv_task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn broker_cluster_discovery_hauls_across_direct_mtls_and_reverse_uplink_nodes() {
    use std::collections::HashMap;
    use syphon_broker::agent::{AgentConfig, run_agent};
    use syphon_broker::hub::{HubConfig, serve_hub_on_listener};
    use syphon_broker::registry::{DirectPeerSpec, ProbePolicy};

    syphon_common::cookie_tls::ensure_crypto_provider();

    let tmp = tempdir().unwrap();
    let seed_dir = tmp.path().join("seed");
    let dest_dir = tmp.path().join("dest");
    std::fs::create_dir_all(seed_dir.join("bundle")).unwrap();
    std::fs::create_dir_all(&dest_dir).unwrap();

    let piece_len = 16 * 1024usize;
    let num_pieces = 10usize;
    let payload: Vec<u8> = (0..(num_pieces * piece_len))
        .map(|i| ((i * 61 + 13) % 251) as u8)
        .collect();
    std::fs::write(seed_dir.join("bundle/cluster.bin"), &payload).unwrap();

    let torrent_bytes =
        make_multifile_torrent("bundle", &[(&["cluster.bin"], &payload)], piece_len);
    let meta = Arc::new(TorrentMeta::from_bytes(&torrent_bytes).unwrap());

    let cancel = CancellationToken::new();
    let cookie = "cluster-broker-e2e-cookie-2026";

    // Shared local BitTorrent seeder
    let seeder_session = Session::new_with_opts(
        seed_dir.clone(),
        SessionOptions {
            dht: None,
            disable_trackers: true,
            fastresume: false,
            persistence: None,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
                enable_upnp_port_forwarding: false,
                ipv4_only: true,
                ..Default::default()
            }),
            cancellation_token: Some(cancel.clone()),
            disable_local_service_discovery: true,
            ipv4_only: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let seeder_handle = seeder_session
        .add_torrent(
            AddTorrent::from_bytes(torrent_bytes.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                output_folder: Some(seed_dir.join("bundle").to_string_lossy().into_owned()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    seeder_handle.wait_until_completed().await.unwrap();
    let seeder_addr = seeder_session.listen_addr().unwrap();

    // Node A ("hub-1"): direct cookie-mTLS syphon-windowd
    let cache_a = tmp.path().join("cache_a");
    let state_a = tmp.path().join("state_a");
    std::fs::create_dir_all(&cache_a).unwrap();
    std::fs::create_dir_all(&state_a).unwrap();
    let sess_a = Session::new_with_opts(
        cache_a.clone(),
        SessionOptions {
            dht: None,
            disable_trackers: true,
            fastresume: false,
            persistence: None,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
                enable_upnp_port_forwarding: false,
                ipv4_only: true,
                ..Default::default()
            }),
            cancellation_token: Some(cancel.clone()),
            disable_local_service_discovery: true,
            ipv4_only: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let app_a = Arc::new(AppState::new(
        sess_a,
        4,
        true,
        false,
        cache_a,
        state_a,
        None,
        16,
        vec![seeder_addr],
    ));
    let lis_a = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .await
        .unwrap();
    let addr_a = lis_a.local_addr().unwrap();
    let cancel_a = cancel.clone();
    let srv_a = tokio::spawn(async move {
        serve_on_listener(lis_a, build_router(app_a), Some(cookie), cancel_a)
            .await
            .unwrap();
    });

    // Node B ("worker-2"): loopback plain-HTTP syphon-windowd + reverse outbound `syphon-broker agent` uplink!
    let cache_b = tmp.path().join("cache_b");
    let state_b = tmp.path().join("state_b");
    std::fs::create_dir_all(&cache_b).unwrap();
    std::fs::create_dir_all(&state_b).unwrap();
    let sess_b = Session::new_with_opts(
        cache_b.clone(),
        SessionOptions {
            dht: None,
            disable_trackers: true,
            fastresume: false,
            persistence: None,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
                enable_upnp_port_forwarding: false,
                ipv4_only: true,
                ..Default::default()
            }),
            cancellation_token: Some(cancel.clone()),
            disable_local_service_discovery: true,
            ipv4_only: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let app_b = Arc::new(AppState::new(
        sess_b,
        4,
        true,
        false,
        cache_b,
        state_b,
        None,
        16,
        vec![seeder_addr],
    ));
    let lis_b = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .await
        .unwrap();
    let addr_b = lis_b.local_addr().unwrap();
    let cancel_b = cancel.clone();
    let srv_b = tokio::spawn(async move {
        serve_on_listener(lis_b, build_router(app_b), None, cancel_b)
            .await
            .unwrap();
    });

    // Start `syphon-broker hub` over cookie-mTLS `https://` supervising direct peer `hub-1`
    let hub_lis = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .await
        .unwrap();
    let hub_addr = hub_lis.local_addr().unwrap();
    let hub_cfg = HubConfig {
        listen: hub_addr,
        cookie: Some(cookie.to_string()),
        insecure_http: false,
        windowd_token: None,
        peers: vec![DirectPeerSpec::parse(&format!("hub-1=https://{addr_a}@none"), None).unwrap()],
        tcp_allow: HashMap::new(),
        probe_policy: ProbePolicy {
            probe_interval: Duration::from_millis(80),
            probe_timeout: Duration::from_secs(2),
            backoff_base: Duration::from_millis(50),
            backoff_max: Duration::from_millis(200),
            quarantine_threshold: 3,
            uplink_ping_interval: Duration::from_secs(5),
        },
    };
    let cancel_hub = cancel.clone();
    let hub_task = tokio::spawn(async move {
        serve_hub_on_listener(hub_lis, hub_cfg, cancel_hub)
            .await
            .unwrap();
    });

    // Connect reverse outbound `syphon-broker agent` for `worker-2` into `hub_addr`
    let agent_cfg = AgentConfig {
        hub: hub_addr.to_string(),
        name: "worker-2".to_string(),
        local_windowd: format!("http://{addr_b}"),
        cookie: Some(cookie.to_string()),
        insecure_http: false,
        windowd_token: None,
        socks5: None,
        tcp_allow: HashMap::new(),
        heartbeat_interval: Duration::from_millis(100),
    };
    let cancel_agent = cancel.clone();
    let agent_task = tokio::spawn(async move {
        let _ = run_agent(agent_cfg, cancel_agent).await;
    });

    // Wait until both `hub-1` (Direct) and `worker-2` (Uplink) report `online == true` via `syphon-haul --broker`!
    let broker_arg = format!("https://{hub_addr}@none");
    let clients = {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            if let Ok((Some(cluster), discovered)) = resolve_fleet_clients_with_tuning(
                &[],
                Some(&broker_arg),
                None,
                None,
                Some(cookie),
                fast_e2e_tuning(),
            )
            .await
                && cluster.online_nodes == 2
                && discovered.len() == 2
            {
                break discovered;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for 2 online broker nodes"
            );
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    };

    let mut names: Vec<&str> = clients.iter().map(BoxClient::name).collect();
    names.sort_unstable();
    assert_eq!(names, vec!["hub-1", "worker-2"]);

    let journal =
        StateJournal::load_or_create(tmp.path().join("haul-broker.json"), &meta.infohash_hex)
            .unwrap();
    let writer = Arc::new(DiskWriter::new(meta.clone(), dest_dir.clone(), true));
    let initial_have = vec![false; num_pieces];

    let summary = tokio::time::timeout(
        Duration::from_secs(25),
        run_haul(
            meta.clone(),
            torrent_bytes,
            &initial_have,
            journal,
            writer,
            clients,
            HaulConfig {
                lease_target: 4,
                workers_per_box: 2,
                poll_interval: Duration::from_millis(50),
                retry_cooldown: Duration::from_millis(50),
                limit_pieces: None,
                limit_bytes: None,
            },
            cancel.clone(),
        ),
    )
    .await
    .expect("syphon-haul --broker E2E timed out")
    .expect("syphon-haul --broker E2E failed");

    assert_eq!(summary.pieces_verified_this_run, 10);
    assert_eq!(summary.remaining_missing, 0);
    assert_eq!(
        std::fs::read(dest_dir.join("bundle/cluster.bin")).unwrap(),
        payload
    );

    cancel.cancel();
    let _ = agent_task.await;
    let _ = hub_task.await;
    let _ = srv_a.await;
    let _ = srv_b.await;
}
