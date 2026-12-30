use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use bt_common::torrent::TorrentMeta;
use bt_haul::box_client::{BoxClient, BoxEndpointSpec};
use bt_haul::coordinator::{HaulConfig, run_haul};
use bt_haul::state::StateJournal;
use bt_haul::writer::DiskWriter;
use bt_windowd::server::{AppState, build_router};
use librqbit::{
    AddTorrent, AddTorrentOptions, ListenerMode, ListenerOptions, Session, SessionOptions,
};
use sha1::{Digest, Sha1};
use tempfile::tempdir;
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
    tokio::time::timeout(Duration::from_secs(10), seeder_handle.wait_until_completed())
        .await
        .expect("seeder init timed out")
        .unwrap();
    let seeder_addr = seeder_session.listen_addr().expect("seeder listen addr");

    // 2. Start bt-windowd with ONLY 4 slots for 12 pieces (forces 3x full slot eviction turnover!)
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

    // 3. Run bt-haul coordinator pulling from bt-windowd (testing POST /torrent auto-upload too!)
    let spec = BoxEndpointSpec::parse(
        &format!("local=http://{http_addr}@none"),
        None,
        Some("test-secret"),
    )
    .unwrap();
    let client = BoxClient::new(&spec).unwrap();
    let journal = StateJournal::load_or_create(tmp.path().join("haul.json"), &meta.infohash_hex)
        .unwrap();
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
    assert_eq!(std::fs::read(dest_dir.join("bundle/a.bin")).unwrap(), file_a);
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
    let file_ok: Vec<u8> = (0..(64 * 1024)).map(|i| ((i * 19 + 5) % 251) as u8).collect();
    let file_bad: Vec<u8> = (0..(64 * 1024)).map(|i| ((i * 29 + 11) % 241) as u8).collect();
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
    tokio::time::timeout(Duration::from_secs(10), seeder_handle.wait_until_completed())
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

    let spec = BoxEndpointSpec::parse(&format!("local=http://{http_addr}@none"), None, None).unwrap();
    let client = BoxClient::new(&spec).unwrap();
    let journal = StateJournal::load_or_create(tmp.path().join("haul.json"), &meta.infohash_hex)
        .unwrap();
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
    assert_eq!(std::fs::read(dest_dir.join("bundle/ok.bin")).unwrap(), file_ok);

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
