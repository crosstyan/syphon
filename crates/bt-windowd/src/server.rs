use std::collections::HashMap;
use std::ffi::CString;
use std::net::SocketAddr;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{Path as AxumPath, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Json;
use bt_common::api::{
    AckRequest, AckResponse, HealthResponse, LeaseRequest, LeaseResponse, PurgeResponse,
    StatusResponse,
};
use bt_common::torrent::TorrentMeta;
use librqbit::storage::StorageFactoryExt;
use librqbit::{AddTorrent, AddTorrentOptions, ManagedTorrent, Session};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, RwLock, mpsc};
use tracing::{debug, info, warn};

use crate::slot_store::{SlotReadGuard, SlotStorageFactory, SlotStore};

const STREAM_CHUNK_BYTES: usize = 256 * 1024;
const ACCOUNTING_FLUSH_INTERVAL: Duration = Duration::from_secs(15);

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct AccountingEntry {
    prior_fetched_bytes: u64,
    prior_uploaded_bytes: u64,
    last_session_fetched: u64,
    last_session_uploaded: u64,
}

#[derive(Debug)]
pub struct AccountingBook {
    path: PathBuf,
    entries: HashMap<String, AccountingEntry>,
    last_saved: Instant,
}

impl AccountingBook {
    pub fn load(state_dir: &Path) -> Self {
        let path = state_dir.join("accounting.json");
        let entries = std::fs::read(&path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<HashMap<String, AccountingEntry>>(&bytes).ok())
            .unwrap_or_default();
        Self {
            path,
            entries,
            last_saved: Instant::now() - ACCOUNTING_FLUSH_INTERVAL,
        }
    }

    fn begin_session(&mut self, infohash: &str) {
        let e = self.entries.entry(infohash.to_string()).or_default();
        e.prior_fetched_bytes = e.prior_fetched_bytes.saturating_add(e.last_session_fetched);
        e.prior_uploaded_bytes = e
            .prior_uploaded_bytes
            .saturating_add(e.last_session_uploaded);
        e.last_session_fetched = 0;
        e.last_session_uploaded = 0;
        self.save_now();
    }

    fn record(&mut self, infohash: &str, session_fetched: u64, session_uploaded: u64) -> (u64, u64) {
        let e = self.entries.entry(infohash.to_string()).or_default();
        e.last_session_fetched = session_fetched;
        e.last_session_uploaded = session_uploaded;
        let lifetime_fetched = e.prior_fetched_bytes.saturating_add(session_fetched);
        let lifetime_uploaded = e.prior_uploaded_bytes.saturating_add(session_uploaded);
        if self.last_saved.elapsed() >= ACCOUNTING_FLUSH_INTERVAL {
            self.save_now();
        }
        (lifetime_fetched, lifetime_uploaded)
    }

    fn save_now(&mut self) {
        let tmp = self.path.with_extension("json.tmp");
        if let Ok(json) = serde_json::to_vec_pretty(&self.entries)
            && std::fs::write(&tmp, json).is_ok()
        {
            let _ = std::fs::rename(&tmp, &self.path);
            self.last_saved = Instant::now();
        }
    }
}

pub struct LoadedTorrent {
    pub meta: TorrentMeta,
    pub handle: Arc<ManagedTorrent>,
    pub store: SlotStore,
}

pub struct AppState {
    pub session: Arc<Session>,
    pub slots_total: usize,
    pub retain_acked: bool,
    pub allow_private: bool,
    pub cache_dir: PathBuf,
    pub state_dir: PathBuf,
    pub token: Option<String>,
    pub peer_limit: usize,
    pub initial_peers: Vec<SocketAddr>,
    pub started_at: Instant,
    pub torrent: RwLock<Option<LoadedTorrent>>,
    pub ctrl_mu: Mutex<()>,
    pub accounting: Mutex<AccountingBook>,
}

impl AppState {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        session: Arc<Session>,
        slots_total: usize,
        retain_acked: bool,
        allow_private: bool,
        cache_dir: PathBuf,
        state_dir: PathBuf,
        token: Option<String>,
        peer_limit: usize,
        initial_peers: Vec<SocketAddr>,
    ) -> Self {
        let accounting = AccountingBook::load(&state_dir);
        Self {
            session,
            slots_total,
            retain_acked,
            allow_private,
            cache_dir,
            state_dir,
            token,
            peer_limit,
            initial_peers,
            started_at: Instant::now(),
            torrent: RwLock::new(None),
            ctrl_mu: Mutex::new(()),
            accounting: Mutex::new(accounting),
        }
    }

    pub async fn load_torrent_bytes(&self, bytes: Vec<u8>) -> Result<HealthResponse> {
        let _guard = self.ctrl_mu.lock().await;
        let meta = TorrentMeta::from_bytes(&bytes).context("invalid .torrent payload")?;

        if meta.is_private && !self.allow_private {
            anyhow::bail!(
                "refusing private=1 torrent {} on distributed worker without --allow-private (multi-IP / split-passkey anti-cheat guard)",
                meta.infohash_hex
            );
        }

        if let Some(existing) = self.torrent.read().await.as_ref() {
            if existing.meta.infohash_hex == meta.infohash_hex {
                return Ok(health_from_meta(&existing.meta));
            }
            anyhow::bail!(
                "another torrent {} is already loaded (got {})",
                existing.meta.infohash_hex,
                meta.infohash_hex
            );
        }

        let cache_path = self
            .cache_dir
            .join(format!("cache-{}.slots", &meta.infohash_hex[..12]));
        let store = SlotStore::new_with_opts(cache_path, self.slots_total, &meta, self.retain_acked)?;
        let factory = SlotStorageFactory::new(store.clone()).boxed();

        let opts = AddTorrentOptions {
            paused: false,
            only_files: Some(Vec::new()),
            overwrite: true,
            storage_factory: Some(factory),
            peer_limit: Some(self.peer_limit),
            initial_peers: if self.initial_peers.is_empty() {
                None
            } else {
                Some(self.initial_peers.clone())
            },
            skip_initial_check: true,
            ..Default::default()
        };

        let resp = self
            .session
            .add_torrent(AddTorrent::from_bytes(bytes.clone()), Some(opts))
            .await
            .context("librqbit failed to add torrent")?;
        let handle = resp
            .into_handle()
            .ok_or_else(|| anyhow!("add_torrent did not return a handle"))?;

        handle
            .wait_until_initialized()
            .await
            .context("torrent initialization failed")?;

        // Persist active .torrent for operator visibility/restarts (best effort).
        let saved_path = self.state_dir.join("active.torrent");
        if let Err(e) = std::fs::write(&saved_path, &bytes) {
            warn!(path = %saved_path.display(), error = %e, "could not persist active.torrent");
        }

        let health = health_from_meta(&meta);
        self.accounting.lock().await.begin_session(&meta.infohash_hex);
        info!(
            infohash = %meta.infohash_hex,
            name = %meta.name,
            pieces = meta.num_pieces(),
            piece_len = meta.piece_length,
            slots = self.slots_total,
            retain_acked = self.retain_acked,
            "torrent loaded into slot store"
        );

        *self.torrent.write().await = Some(LoadedTorrent {
            meta,
            handle,
            store,
        });
        Ok(health)
    }

    fn check_auth(&self, headers: &HeaderMap) -> Result<(), StatusCode> {
        let Some(expected) = self.token.as_deref() else {
            return Ok(());
        };
        let auth = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let expected_header = format!("Bearer {expected}");
        if auth == expected_header {
            Ok(())
        } else {
            Err(StatusCode::UNAUTHORIZED)
        }
    }
}

pub fn build_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/health", get(handle_health))
        .route("/status", get(handle_status))
        .route("/torrent", post(handle_upload_torrent))
        .route("/lease", post(handle_lease))
        .route("/piece/{id}", get(handle_get_piece))
        .route("/ack", post(handle_ack))
        .route("/purge", post(handle_purge))
        .with_state(state)
}

fn health_from_meta(meta: &TorrentMeta) -> HealthResponse {
    HealthResponse {
        ok: true,
        loaded: true,
        infohash: Some(meta.infohash_hex.clone()),
        num_pieces: meta.num_pieces(),
        piece_length: meta.piece_length,
        total_size: meta.total_size,
    }
}

async fn handle_health(State(state): State<Arc<AppState>>) -> Response {
    let guard = state.torrent.read().await;
    let resp = match guard.as_ref() {
        Some(loaded) => health_from_meta(&loaded.meta),
        None => HealthResponse {
            ok: true,
            loaded: false,
            infohash: None,
            num_pieces: 0,
            piece_length: 0,
            total_size: 0,
        },
    };
    Json(resp).into_response()
}

async fn handle_status(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(code) = state.check_auth(&headers) {
        return (code, "unauthorized").into_response();
    }

    let rss_bytes = read_rss_bytes();
    let disk_free_bytes = statvfs_free_bytes(&state.cache_dir);
    let uptime_sec = state.started_at.elapsed().as_secs();

    let guard = state.torrent.read().await;
    let Some(loaded) = guard.as_ref() else {
        return Json(StatusResponse {
            loaded: false,
            infohash: None,
            slots_total: state.slots_total,
            slots_free: state.slots_total,
            slots_downloading: 0,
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
            rss_bytes,
            disk_free_bytes,
            uptime_sec,
        })
        .into_response();
    };

    // Drain any deferred reader-drop evictions against the torrent handle.
    let deferred = loaded.store.take_deferred_evicts();
    if !deferred.is_empty()
        && let Err(e) = loaded.handle.evict_pieces(&deferred)
    {
        warn!(error = %e, "failed to flush deferred evictions during status");
    }

    let (counts, ready_pieces) = loaded.store.counts_and_ready();
    let stats = loaded.handle.stats();
    let (
        active_peers,
        connecting_peers,
        queued_peers,
        seen_peers,
        down_bps,
        up_bps,
        fetched_bytes,
        uploaded_bytes,
    ) = if let Some(live) = stats.live {
        let ps = live.snapshot.peer_stats;
        (
            ps.live as usize,
            ps.connecting as usize,
            ps.queued as usize,
            ps.seen as usize,
            live.download_speed.as_bytes(),
            live.upload_speed.as_bytes(),
            live.snapshot.fetched_bytes,
            live.snapshot.uploaded_bytes,
        )
    } else {
        (0, 0, 0, 0, 0, 0, 0, stats.uploaded_bytes)
    };

    let (lifetime_fetched_bytes, lifetime_uploaded_bytes) = state
        .accounting
        .lock()
        .await
        .record(&loaded.meta.infohash_hex, fetched_bytes, uploaded_bytes);

    Json(StatusResponse {
        loaded: true,
        infohash: Some(loaded.meta.infohash_hex.clone()),
        slots_total: counts.slots_total,
        slots_free: counts.slots_free,
        slots_downloading: counts.slots_downloading,
        slots_ready: counts.slots_ready,
        slots_seeding: counts.slots_seeding,
        lease_queued: counts.lease_queued,
        ready_pieces,
        active_peers,
        connecting_peers,
        queued_peers,
        seen_peers,
        down_bps,
        up_bps,
        fetched_bytes,
        uploaded_bytes,
        lifetime_fetched_bytes,
        lifetime_uploaded_bytes,
        rss_bytes,
        disk_free_bytes,
        uptime_sec,
    })
    .into_response()
}

async fn handle_upload_torrent(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(code) = state.check_auth(&headers) {
        return (code, "unauthorized").into_response();
    }
    if body.is_empty() {
        return (StatusCode::BAD_REQUEST, "empty torrent body").into_response();
    }
    match state.load_torrent_bytes(body.to_vec()).await {
        Ok(health) => (StatusCode::OK, Json(health)).into_response(),
        Err(e) => {
            warn!(error = %e, "POST /torrent failed");
            (StatusCode::BAD_REQUEST, format!("{e:#}")).into_response()
        }
    }
}

async fn handle_lease(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<LeaseRequest>,
) -> Response {
    if let Err(code) = state.check_auth(&headers) {
        return (code, "unauthorized").into_response();
    }
    let _ctrl = state.ctrl_mu.lock().await;
    let guard = state.torrent.read().await;
    let Some(loaded) = guard.as_ref() else {
        return (StatusCode::CONFLICT, "no torrent loaded").into_response();
    };

    let (selected, cancelled_active, deferred_evicts, counts) =
        loaded.store.apply_lease(&req.add, &req.cancel, req.seed_only);

    let mut to_evict = cancelled_active;
    to_evict.extend(deferred_evicts);
    if !to_evict.is_empty()
        && let Err(e) = loaded.handle.evict_pieces(&to_evict)
    {
        warn!(error = %e, "evict_pieces during lease failed");
    }

    if let Err(e) = loaded.handle.update_selected_pieces(&selected) {
        warn!(error = %e, "update_selected_pieces failed");
        return (StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")).into_response();
    }

    debug!(
        added = req.add.len(),
        cancelled = req.cancel.len(),
        slots_free = counts.slots_free,
        slots_downloading = counts.slots_downloading,
        slots_ready = counts.slots_ready,
        lease_queued = counts.lease_queued,
        "updated piece lease"
    );

    Json(LeaseResponse {
        leased_total: counts.slots_downloading + counts.slots_ready + counts.lease_queued,
        slots_free: counts.slots_free,
        slots_downloading: counts.slots_downloading,
        slots_ready: counts.slots_ready,
        slots_seeding: counts.slots_seeding,
        lease_queued: counts.lease_queued,
    })
    .into_response()
}

async fn handle_ack(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<AckRequest>,
) -> Response {
    if let Err(code) = state.check_auth(&headers) {
        return (code, "unauthorized").into_response();
    }
    let _ctrl = state.ctrl_mu.lock().await;
    let guard = state.torrent.read().await;
    let Some(loaded) = guard.as_ref() else {
        return (StatusCode::CONFLICT, "no torrent loaded").into_response();
    };

    let (evicted_pieces, acked, deferred, selected, counts) =
        loaded.store.apply_ack(&req.pieces, req.purge);

    if !evicted_pieces.is_empty()
        && let Err(e) = loaded.handle.evict_pieces(&evicted_pieces)
    {
        warn!(error = %e, "evict_pieces during ack failed");
        return (StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")).into_response();
    }

    if let Err(e) = loaded.handle.update_selected_pieces(&selected) {
        warn!(error = %e, "update_selected_pieces after ack failed");
        return (StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")).into_response();
    }

    debug!(
        acked,
        evicted = evicted_pieces.len(),
        deferred,
        slots_free = counts.slots_free,
        slots_downloading = counts.slots_downloading,
        slots_ready = counts.slots_ready,
        slots_seeding = counts.slots_seeding,
        "acked pieces"
    );

    Json(AckResponse {
        acked,
        deferred,
        slots_free: counts.slots_free,
        slots_downloading: counts.slots_downloading,
        slots_ready: counts.slots_ready,
        slots_seeding: counts.slots_seeding,
    })
    .into_response()
}

async fn handle_purge(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(code) = state.check_auth(&headers) {
        return (code, "unauthorized").into_response();
    }
    let _ctrl = state.ctrl_mu.lock().await;
    let guard = state.torrent.read().await;
    let Some(loaded) = guard.as_ref() else {
        return (StatusCode::CONFLICT, "no torrent loaded").into_response();
    };

    let (evicted_pieces, selected, counts) = loaded.store.purge_seeding();
    let purged = evicted_pieces.len();

    if !evicted_pieces.is_empty()
        && let Err(e) = loaded.handle.evict_pieces(&evicted_pieces)
    {
        warn!(error = %e, "evict_pieces during purge failed");
        return (StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")).into_response();
    }

    if let Err(e) = loaded.handle.update_selected_pieces(&selected) {
        warn!(error = %e, "update_selected_pieces after purge failed");
        return (StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")).into_response();
    }

    info!(
        purged,
        slots_free = counts.slots_free,
        slots_seeding = counts.slots_seeding,
        "purged seeding slots"
    );

    Json(PurgeResponse {
        purged,
        slots_free: counts.slots_free,
        slots_seeding: counts.slots_seeding,
    })
    .into_response()
}

async fn handle_get_piece(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(piece_id): AxumPath<u32>,
) -> Response {
    if let Err(code) = state.check_auth(&headers) {
        return (code, "unauthorized").into_response();
    }

    let reader_guard: Arc<SlotReadGuard> = {
        let guard = state.torrent.read().await;
        let Some(loaded) = guard.as_ref() else {
            return (StatusCode::CONFLICT, "no torrent loaded").into_response();
        };
        match loaded.store.acquire_reader(piece_id) {
            Some(g) => Arc::new(g),
            None => return (StatusCode::NOT_FOUND, "piece not ready").into_response(),
        }
    };

    let total_len = reader_guard.actual_len();
    let (status, start, end) = if let Some(range_val) =
        headers.get(header::RANGE).and_then(|v| v.to_str().ok())
    {
        match parse_byte_range(range_val, total_len) {
            Some((s, e)) => (StatusCode::PARTIAL_CONTENT, s, e),
            None => {
                let mut resp = (StatusCode::RANGE_NOT_SATISFIABLE, "invalid range").into_response();
                if let Ok(hv) = HeaderValue::from_str(&format!("bytes */{total_len}")) {
                    resp.headers_mut().insert(header::CONTENT_RANGE, hv);
                }
                return resp;
            }
        }
    } else if total_len == 0 {
        (StatusCode::OK, 0, 0)
    } else {
        (StatusCode::OK, 0, total_len - 1)
    };

    let content_len = if total_len == 0 { 0 } else { end - start + 1 };
    let sha1_hex = reader_guard.expected_sha1_hex();

    let (tx, rx) = mpsc::channel::<std::io::Result<Bytes>>(4);
    let stream_guard = reader_guard.clone();
    tokio::task::spawn_blocking(move || {
        let mut pos = start;
        let mut rem = content_len;
        while rem > 0 {
            let take = usize::try_from(rem.min(STREAM_CHUNK_BYTES as u64)).unwrap();
            let mut buf = vec![0u8; take];
            if let Err(e) = stream_guard.read_at(pos, &mut buf) {
                let _ = tx.blocking_send(Err(std::io::Error::other(format!("{e:#}"))));
                return;
            }
            if tx.blocking_send(Ok(Bytes::from(buf))).is_err() {
                // Client disconnected early; SlotReadGuard will drop cleanly here.
                return;
            }
            pos += take as u64;
            rem -= take as u64;
        }
    });

    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    let mut resp = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_LENGTH, content_len.to_string())
        .header("X-Piece-SHA1", sha1_hex);

    if status == StatusCode::PARTIAL_CONTENT {
        resp = resp.header(
            header::CONTENT_RANGE,
            format!("bytes {start}-{end}/{total_len}"),
        );
    }

    resp.body(Body::from_stream(stream))
        .unwrap_or_else(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response())
}

fn parse_byte_range(header_val: &str, total_len: u64) -> Option<(u64, u64)> {
    if total_len == 0 {
        return None;
    }
    let spec = header_val.strip_prefix("bytes=")?;
    let (start_s, end_s) = spec.split_once('-')?;
    if start_s.is_empty() {
        // Suffix range: bytes=-N
        let suffix: u64 = end_s.parse().ok()?;
        if suffix == 0 {
            return None;
        }
        let start = total_len.saturating_sub(suffix);
        return Some((start, total_len - 1));
    }
    let start: u64 = start_s.parse().ok()?;
    if start >= total_len {
        return None;
    }
    let end = if end_s.is_empty() {
        total_len - 1
    } else {
        let e: u64 = end_s.parse().ok()?;
        e.min(total_len - 1)
    };
    if start > end {
        return None;
    }
    Some((start, end))
}

fn read_rss_bytes() -> u64 {
    let Ok(statm) = std::fs::read_to_string("/proc/self/statm") else {
        return 0;
    };
    let Some(resident_pages) = statm.split_whitespace().nth(1).and_then(|s| s.parse::<u64>().ok())
    else {
        return 0;
    };
    // SAFETY: sysconf(_SC_PAGESIZE) is thread-safe and standard POSIX.
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if page_size <= 0 {
        return 0;
    }
    resident_pages.saturating_mul(page_size as u64)
}

fn statvfs_free_bytes(path: &Path) -> u64 {
    let Ok(cpath) = CString::new(path.as_os_str().as_bytes()) else {
        return 0;
    };
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: valid NUL-terminated path and initialized statvfs buffer.
    if unsafe { libc::statvfs(cpath.as_ptr(), &mut stat) } != 0 {
        return 0;
    }
    (stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64)
}

#[cfg(test)]
mod tests {
    use super::parse_byte_range;

    #[test]
    fn parses_ranges_accurately() {
        assert_eq!(parse_byte_range("bytes=0-9", 100), Some((0, 9)));
        assert_eq!(parse_byte_range("bytes=50-", 100), Some((50, 99)));
        assert_eq!(parse_byte_range("bytes=90-500", 100), Some((90, 99)));
        assert_eq!(parse_byte_range("bytes=-10", 100), Some((90, 99)));
        assert_eq!(parse_byte_range("bytes=100-101", 100), None);
        assert_eq!(parse_byte_range("bytes=20-10", 100), None);
    }
}
