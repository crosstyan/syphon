use std::collections::HashMap;
use std::ffi::CString;
use std::io::Write;
use std::net::SocketAddr;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use axum::Json;
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Path as AxumPath, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use hyper::server::conn::http1;
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use librqbit::api::TorrentIdOrHash;
use librqbit::storage::StorageFactoryExt;
use librqbit::{AddTorrent, AddTorrentOptions, ManagedTorrent, Session};
use serde::{Deserialize, Serialize};
use syphon_common::api::{
    AckRequest, AckResponse, HealthResponse, LeaseRequest, LeaseResponse, PurgeRequest,
    PurgeResponse, StatusResponse,
};
use syphon_common::cookie_tls;
use syphon_common::torrent::TorrentMeta;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Notify, RwLock};
use tokio::task::JoinSet;
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::slot_store::{SlotReadGuard, SlotStorageFactory, SlotStore};

const STREAM_CHUNK_BYTES: usize = 256 * 1024;
const MAX_TORRENT_UPLOAD_BYTES: usize = 32 * 1024 * 1024;
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
pub const ACCOUNTING_FLUSH_INTERVAL: Duration = Duration::from_secs(15);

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
    generation: u64,
    flushed_generation: u64,
}

impl AccountingBook {
    pub fn load(state_dir: &Path) -> Self {
        let path = state_dir.join("accounting.json");
        let entries = std::fs::read(&path)
            .ok()
            .and_then(|bytes| {
                serde_json::from_slice::<HashMap<String, AccountingEntry>>(&bytes).ok()
            })
            .unwrap_or_default();
        Self {
            path,
            entries,
            generation: 0,
            flushed_generation: 0,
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
        self.generation = self.generation.wrapping_add(1);
    }

    fn record(
        &mut self,
        infohash: &str,
        session_fetched: u64,
        session_uploaded: u64,
    ) -> (u64, u64) {
        let e = self.entries.entry(infohash.to_string()).or_default();
        if e.last_session_fetched != session_fetched || e.last_session_uploaded != session_uploaded
        {
            e.last_session_fetched = session_fetched;
            e.last_session_uploaded = session_uploaded;
            self.generation = self.generation.wrapping_add(1);
        }
        let lifetime_fetched = e.prior_fetched_bytes.saturating_add(session_fetched);
        let lifetime_uploaded = e.prior_uploaded_bytes.saturating_add(session_uploaded);
        (lifetime_fetched, lifetime_uploaded)
    }

    fn snapshot_if_dirty(&self) -> Option<(PathBuf, HashMap<String, AccountingEntry>, u64)> {
        if self.generation == self.flushed_generation {
            return None;
        }
        Some((self.path.clone(), self.entries.clone(), self.generation))
    }

    fn mark_flushed(&mut self, generation: u64) {
        if self.flushed_generation != generation {
            self.flushed_generation = generation;
        }
    }
}

fn atomic_write_file_sync(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create parent dir {}", parent.display()))?;
    }
    let file_name = path.file_name().and_then(|s| s.to_str()).unwrap_or("state");
    let tmp = path.with_file_name(format!(".{file_name}.tmp"));
    let mut f = std::fs::File::create(&tmp)
        .with_context(|| format!("failed to create temp file {}", tmp.display()))?;
    f.write_all(bytes)
        .with_context(|| format!("failed to write temp file {}", tmp.display()))?;
    f.sync_all()
        .with_context(|| format!("failed to fsync temp file {}", tmp.display()))?;
    drop(f);
    std::fs::rename(&tmp, path)
        .with_context(|| format!("failed to rename {} -> {}", tmp.display(), path.display()))?;
    Ok(())
}

fn cleanup_stale_slot_files_sync(cache_dir: &Path, keep_file: Option<&Path>) {
    let Ok(entries) = std::fs::read_dir(cache_dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if Some(path.as_path()) == keep_file {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if name.starts_with("cache-") && name.ends_with(".slots") {
            if let Err(e) = std::fs::remove_file(&path) {
                warn!(path = %path.display(), error = %e, "failed to remove stale slot cache");
            } else {
                info!(path = %path.display(), "removed stale slot cache file");
            }
        }
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff = a.len() ^ b.len();
    let max_len = a.len().max(b.len());
    for i in 0..max_len {
        let x = a.get(i).copied().unwrap_or(0);
        let y = b.get(i).copied().unwrap_or(0);
        diff |= usize::from(x ^ y);
    }
    std::hint::black_box(diff) == 0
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
    pub accounting: parking_lot::Mutex<AccountingBook>,
    deferred_notify: Arc<Notify>,
    bg_started: AtomicBool,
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
            accounting: parking_lot::Mutex::new(accounting),
            deferred_notify: Arc::new(Notify::new()),
            bg_started: AtomicBool::new(false),
        }
    }

    pub fn ensure_background_tasks(self: &Arc<Self>) {
        if self.bg_started.swap(true, Ordering::AcqRel) {
            return;
        }
        let weak = Arc::downgrade(self);
        let notify = self.deferred_notify.clone();
        tokio::spawn(async move {
            let mut flush_tick = tokio::time::interval(ACCOUNTING_FLUSH_INTERVAL);
            flush_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = notify.notified() => {
                        let Some(state) = weak.upgrade() else { break; };
                        state.flush_deferred_evicts().await;
                    }
                    _ = flush_tick.tick() => {
                        let Some(state) = weak.upgrade() else { break; };
                        state.flush_accounting().await;
                    }
                }
            }
        });
    }

    pub async fn flush_accounting(&self) {
        let snap = self.accounting.lock().snapshot_if_dirty();
        let Some((path, entries, generation)) = snap else {
            return;
        };
        let write_res = tokio::task::spawn_blocking(move || -> Result<()> {
            let json = serde_json::to_vec_pretty(&entries)?;
            atomic_write_file_sync(&path, &json)
        })
        .await;
        match write_res {
            Ok(Ok(())) => {
                self.accounting.lock().mark_flushed(generation);
            }
            Ok(Err(e)) => warn!(error = %e, "failed to flush accounting.json"),
            Err(e) => warn!(error = %e, "accounting flush task panicked"),
        }
    }

    pub async fn flush_deferred_evicts(&self) {
        let _ctrl = self.ctrl_mu.lock().await;
        let guard = self.torrent.read().await;
        let Some(loaded) = guard.as_ref() else {
            return;
        };
        let Some((evicted, reclaim_slots)) = loaded.store.begin_deferred_flush() else {
            return;
        };
        if !evicted.is_empty()
            && let Err(e) = loaded.handle.evict_pieces(&evicted)
        {
            warn!(error = %e, "failed to evict deferred pieces in librqbit");
        }
        let store = loaded.store.clone();
        let Ok((selected, _counts)) =
            tokio::task::spawn_blocking(move || store.finish_reclaim(reclaim_slots)).await
        else {
            warn!("deferred slot scrub task join failed");
            return;
        };
        if loaded.handle.error().is_none()
            && let Err(e) = loaded.handle.update_selected_pieces(&selected)
        {
            warn!(error = %e, "failed to update selected pieces after deferred reclaim");
        }
    }

    async fn unload_current_locked(&self, remove_active_torrent: bool) {
        let prev = self.torrent.write().await.take();
        if let Some(loaded) = prev {
            let stats = loaded.handle.stats();
            let (fetched, uploaded) = if let Some(live) = stats.live {
                (live.snapshot.fetched_bytes, live.snapshot.uploaded_bytes)
            } else {
                (0, stats.uploaded_bytes)
            };
            self.accounting
                .lock()
                .record(&loaded.meta.infohash_hex, fetched, uploaded);

            let tid = loaded.handle.id();
            if let Err(e) = self.session.delete(TorrentIdOrHash::Id(tid), false).await {
                debug!(id = tid, error = %e, "session.delete during unload returned error");
            }
            let cache_path = loaded.store.cache_path().to_path_buf();
            drop(loaded);

            let cache_dir = self.cache_dir.clone();
            let state_dir = self.state_dir.clone();
            let _ = tokio::task::spawn_blocking(move || {
                let _ = std::fs::remove_file(&cache_path);
                cleanup_stale_slot_files_sync(&cache_dir, None);
                if remove_active_torrent {
                    let _ = std::fs::remove_file(state_dir.join("active.torrent"));
                }
            })
            .await;
        } else if remove_active_torrent {
            let cache_dir = self.cache_dir.clone();
            let state_dir = self.state_dir.clone();
            let _ = tokio::task::spawn_blocking(move || {
                cleanup_stale_slot_files_sync(&cache_dir, None);
                let _ = std::fs::remove_file(state_dir.join("active.torrent"));
            })
            .await;
        }
        self.flush_accounting().await;
    }

    pub async fn unload_torrent(&self) -> HealthResponse {
        let _guard = self.ctrl_mu.lock().await;
        self.unload_current_locked(true).await;
        info!("unloaded active torrent and removed slot cache");
        empty_health_response()
    }

    pub async fn load_torrent_bytes(&self, bytes: Vec<u8>) -> Result<HealthResponse> {
        let _guard = self.ctrl_mu.lock().await;
        let meta = TorrentMeta::from_bytes(&bytes).context("invalid .torrent payload")?;

        if meta.is_private && !self.allow_private {
            bail!(
                "refusing private=1 torrent {} on distributed worker without --allow-private (multi-IP / split-passkey anti-cheat guard)",
                meta.infohash_hex
            );
        }

        let replace_errored = {
            let guard = self.torrent.read().await;
            if let Some(existing) = guard.as_ref() {
                if let Some(err) = existing.handle.error() {
                    warn!(
                        old_infohash = %existing.meta.infohash_hex,
                        new_infohash = %meta.infohash_hex,
                        engine_error = %err,
                        "replacing errored torrent engine"
                    );
                    true
                } else if existing.meta.infohash_hex == meta.infohash_hex {
                    return Ok(health_from_meta(&existing.meta, None));
                } else {
                    bail!(
                        "another torrent {} is already loaded (got {}); DELETE /torrent first",
                        existing.meta.infohash_hex,
                        meta.infohash_hex
                    );
                }
            } else {
                false
            }
        };

        if replace_errored {
            self.unload_current_locked(false).await;
        }

        let cache_dir = self.cache_dir.clone();
        let state_dir = self.state_dir.clone();
        let slots_total = self.slots_total;
        let retain_acked = self.retain_acked;
        let notify = self.deferred_notify.clone();
        let meta_for_store = meta.clone();
        let bytes_for_save = bytes.clone();

        let store = tokio::task::spawn_blocking(move || -> Result<SlotStore> {
            let cache_path =
                cache_dir.join(format!("cache-{}.slots", &meta_for_store.infohash_hex[..12]));
            // Sweep any stale `cache-*.slots` files from earlier torrents before checking free disk.
            cleanup_stale_slot_files_sync(&cache_dir, Some(&cache_path));
            let _ = std::fs::remove_file(&cache_path);

            let effective_slots = slots_total.min(meta_for_store.num_pieces().max(1) as usize);
            let required_bytes = (effective_slots as u64)
                .checked_mul(meta_for_store.piece_length)
                .ok_or_else(|| anyhow!("slot cache size overflow"))?;
            let free_bytes = statvfs_free_bytes(&cache_dir);
            if free_bytes > 0 && free_bytes < required_bytes {
                bail!(
                    "insufficient disk space in {}: need {} bytes for {} slots (piece_length={}), only {} bytes free",
                    cache_dir.display(),
                    required_bytes,
                    effective_slots,
                    meta_for_store.piece_length,
                    free_bytes
                );
            }

            let store = SlotStore::new_with_notify(
                cache_path,
                slots_total,
                &meta_for_store,
                retain_acked,
                notify,
            )?;

            let saved_path = state_dir.join("active.torrent");
            if let Err(e) = atomic_write_file_sync(&saved_path, &bytes_for_save) {
                warn!(path = %saved_path.display(), error = %e, "could not persist active.torrent");
            }
            Ok(store)
        })
        .await
        .context("slot store init task failed")??;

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
            .add_torrent(AddTorrent::from_bytes(bytes), Some(opts))
            .await
            .context("librqbit failed to add torrent")?;
        let handle = resp
            .into_handle()
            .ok_or_else(|| anyhow!("add_torrent did not return a handle"))?;

        handle
            .wait_until_initialized()
            .await
            .context("torrent initialization failed")?;

        let engine_error = handle.error();
        let health = health_from_meta(&meta, engine_error);
        self.accounting.lock().begin_session(&meta.infohash_hex);
        self.flush_accounting().await;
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
        let Some(provided) = auth.strip_prefix("Bearer ") else {
            return Err(StatusCode::UNAUTHORIZED);
        };
        if constant_time_eq(provided.as_bytes(), expected.as_bytes()) {
            Ok(())
        } else {
            Err(StatusCode::UNAUTHORIZED)
        }
    }
}

pub fn build_router(state: Arc<AppState>) -> Router {
    state.ensure_background_tasks();
    Router::new()
        .route("/health", get(handle_health))
        .route("/status", get(handle_status))
        .route(
            "/torrent",
            post(handle_upload_torrent)
                .delete(handle_delete_torrent)
                .layer(DefaultBodyLimit::max(MAX_TORRENT_UPLOAD_BYTES)),
        )
        .route("/lease", post(handle_lease))
        .route("/piece/{id}", get(handle_get_piece))
        .route("/ack", post(handle_ack))
        .route("/purge", post(handle_purge))
        .with_state(state)
}

fn empty_health_response() -> HealthResponse {
    HealthResponse {
        ok: true,
        loaded: false,
        infohash: None,
        num_pieces: 0,
        piece_length: 0,
        total_size: 0,
        engine_error: None,
    }
}

fn health_from_meta(meta: &TorrentMeta, engine_error: Option<String>) -> HealthResponse {
    HealthResponse {
        ok: engine_error.is_none(),
        loaded: true,
        infohash: Some(meta.infohash_hex.clone()),
        num_pieces: meta.num_pieces(),
        piece_length: meta.piece_length,
        total_size: meta.total_size,
        engine_error,
    }
}

async fn handle_health(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(code) = state.check_auth(&headers) {
        return (code, "unauthorized").into_response();
    }
    let guard = state.torrent.read().await;
    let resp = match guard.as_ref() {
        Some(loaded) => health_from_meta(&loaded.meta, loaded.handle.error()),
        None => empty_health_response(),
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
            engine_error: None,
        })
        .into_response();
    };

    let engine_error = loaded.handle.error();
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

    let (lifetime_fetched_bytes, lifetime_uploaded_bytes) =
        state
            .accounting
            .lock()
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
        engine_error,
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

async fn handle_delete_torrent(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(code) = state.check_auth(&headers) {
        return (code, "unauthorized").into_response();
    }
    let resp = state.unload_torrent().await;
    (StatusCode::OK, Json(resp)).into_response()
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
    if let Some(err) = loaded.handle.error() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("torrent engine in error state: {err}"),
        )
            .into_response();
    }

    // Phase 1: remove cancelled/LRU-evicted entries from SlotStore::active (staging slots for scrub).
    let plan = loaded
        .store
        .begin_lease(&req.add, &req.cancel, req.seed_only);

    // Phase 2: evict/cancel in librqbit BEFORE scrubbing & reusing physical slots.
    if !plan.evicted_pieces.is_empty()
        && let Err(e) = loaded.handle.evict_pieces(&plan.evicted_pieces)
    {
        warn!(error = %e, "evict_pieces during lease failed");
    }

    // Phase 3: scrub reclaimed slots off the async reactor thread and promote queued pieces.
    let store = loaded.store.clone();
    let reclaim_slots = plan.reclaim_slots;
    let (selected, counts) =
        match tokio::task::spawn_blocking(move || store.finish_reclaim(reclaim_slots)).await {
            Ok(res) => res,
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("slot scrub task failed: {e}"),
                )
                    .into_response();
            }
        };

    // Phase 4: activate the newly promoted piece set in librqbit.
    if let Err(e) = loaded.handle.update_selected_pieces(&selected) {
        warn!(error = %e, "update_selected_pieces failed");
        let code = if loaded.handle.error().is_some() {
            StatusCode::SERVICE_UNAVAILABLE
        } else {
            StatusCode::INTERNAL_SERVER_ERROR
        };
        return (code, format!("{e:#}")).into_response();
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

    let plan = loaded.store.begin_ack(&req.pieces, req.purge);

    if !plan.evicted_pieces.is_empty()
        && let Err(e) = loaded.handle.evict_pieces(&plan.evicted_pieces)
    {
        warn!(error = %e, "evict_pieces during ack failed");
        return (StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")).into_response();
    }

    let store = loaded.store.clone();
    let reclaim_slots = plan.reclaim_slots;
    let (selected, counts) =
        match tokio::task::spawn_blocking(move || store.finish_reclaim(reclaim_slots)).await {
            Ok(res) => res,
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("slot scrub task failed: {e}"),
                )
                    .into_response();
            }
        };

    if loaded.handle.error().is_none()
        && let Err(e) = loaded.handle.update_selected_pieces(&selected)
    {
        warn!(error = %e, "update_selected_pieces after ack failed");
        return (StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")).into_response();
    }

    debug!(
        acked = plan.acked,
        evicted = plan.evicted_pieces.len(),
        deferred = plan.deferred,
        slots_free = counts.slots_free,
        slots_downloading = counts.slots_downloading,
        slots_ready = counts.slots_ready,
        slots_seeding = counts.slots_seeding,
        "acked pieces"
    );

    Json(AckResponse {
        acked: plan.acked,
        deferred: plan.deferred,
        slots_free: counts.slots_free,
        slots_downloading: counts.slots_downloading,
        slots_ready: counts.slots_ready,
        slots_seeding: counts.slots_seeding,
    })
    .into_response()
}

async fn handle_purge(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(code) = state.check_auth(&headers) {
        return (code, "unauthorized").into_response();
    }
    let req = if body.iter().all(|b| b.is_ascii_whitespace()) {
        PurgeRequest::default()
    } else {
        match serde_json::from_slice::<PurgeRequest>(&body) {
            Ok(r) => r,
            Err(e) => {
                return (StatusCode::BAD_REQUEST, format!("invalid purge body: {e}"))
                    .into_response();
            }
        }
    };

    let _ctrl = state.ctrl_mu.lock().await;
    let guard = state.torrent.read().await;
    let Some(loaded) = guard.as_ref() else {
        return (StatusCode::CONFLICT, "no torrent loaded").into_response();
    };

    let plan = loaded.store.begin_purge(req.include_active);

    if !plan.evicted_pieces.is_empty()
        && let Err(e) = loaded.handle.evict_pieces(&plan.evicted_pieces)
    {
        warn!(error = %e, "evict_pieces during purge failed");
        if loaded.handle.error().is_none() {
            return (StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")).into_response();
        }
    }

    let store = loaded.store.clone();
    let reclaim_slots = plan.reclaim_slots;
    let (selected, counts) =
        match tokio::task::spawn_blocking(move || store.finish_reclaim(reclaim_slots)).await {
            Ok(res) => res,
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("slot scrub task failed: {e}"),
                )
                    .into_response();
            }
        };

    if loaded.handle.error().is_none()
        && let Err(e) = loaded.handle.update_selected_pieces(&selected)
    {
        warn!(error = %e, "update_selected_pieces after purge failed");
        return (StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}")).into_response();
    }

    info!(
        purged = plan.purged,
        include_active = req.include_active,
        slots_free = counts.slots_free,
        slots_seeding = counts.slots_seeding,
        "purged slots"
    );

    Json(PurgeResponse {
        purged: plan.purged,
        slots_free: counts.slots_free,
        slots_seeding: counts.slots_seeding,
    })
    .into_response()
}

struct PieceStreamState {
    guard: Arc<SlotReadGuard>,
    pos: u64,
    rem: u64,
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

    // Stream via `try_unfold` performing short-lived per-256 KiB `spawn_blocking` `pread`s
    // so WAN socket backpressure never pins a blocking-pool OS thread.
    let init_state = PieceStreamState {
        guard: reader_guard,
        pos: start,
        rem: content_len,
    };
    let stream = futures::stream::try_unfold(init_state, |mut st| async move {
        if st.rem == 0 {
            return Ok::<_, std::io::Error>(None);
        }
        let take = usize::try_from(st.rem.min(STREAM_CHUNK_BYTES as u64)).unwrap();
        let pos = st.pos;
        let guard = st.guard.clone();
        let chunk = tokio::task::spawn_blocking(move || {
            let mut buf = vec![0u8; take];
            guard
                .read_at(pos, &mut buf)
                .map_err(|e| std::io::Error::other(format!("{e:#}")))?;
            Ok::<Bytes, std::io::Error>(Bytes::from(buf))
        })
        .await
        .map_err(|e| std::io::Error::other(format!("piece read task join error: {e}")))??;

        st.pos += take as u64;
        st.rem -= take as u64;
        Ok(Some((chunk, st)))
    });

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
    let Some(resident_pages) = statm
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u64>().ok())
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

pub(crate) fn statvfs_free_bytes(path: &Path) -> u64 {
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

/// Serve `syphon-windowd` on an already-bound `TcpListener`, either over plain HTTP or over
/// zero-CA cookie-mTLS (`tls_cookie = Some(cookie)`), shutting down gracefully when `cancel` fires.
pub async fn serve_on_listener(
    listener: TcpListener,
    router: Router,
    tls_cookie: Option<&str>,
    cancel: CancellationToken,
) -> Result<()> {
    let Some(cookie) = tls_cookie else {
        return axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                cancel.cancelled().await;
            })
            .await
            .context("HTTP server error");
    };

    let server_cfg = cookie_tls::server_config(cookie)?;
    let acceptor = TlsAcceptor::from(Arc::new(server_cfg));
    let mut conns = JoinSet::new();

    loop {
        while conns.try_join_next().is_some() {}

        let accepted = tokio::select! {
            _ = cancel.cancelled() => break,
            res = listener.accept() => res,
        };
        let (tcp_stream, peer_addr) = match accepted {
            Ok(pair) => pair,
            Err(e) => {
                warn!(error = %e, "TLS TCP accept error");
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        let _ = tcp_stream.set_nodelay(true);

        let router_conn = router.clone();
        let acceptor_conn = acceptor.clone();
        let conn_cancel = cancel.clone();
        conns.spawn(async move {
            let tls_stream =
                match timeout(TLS_HANDSHAKE_TIMEOUT, acceptor_conn.accept(tcp_stream)).await {
                    Ok(Ok(s)) => s,
                    Ok(Err(e)) => {
                        debug!(
                            peer = %peer_addr,
                            error = %e,
                            "rejected unauthorized/invalid cookie-mTLS client"
                        );
                        return;
                    }
                    Err(_) => {
                        debug!(peer = %peer_addr, "cookie-mTLS handshake timed out");
                        return;
                    }
                };

            let service = TowerToHyperService::new(router_conn);
            let conn = http1::Builder::new()
                .keep_alive(true)
                .preserve_header_case(true)
                .serve_connection(TokioIo::new(tls_stream), service);
            tokio::pin!(conn);
            tokio::select! {
                _ = conn_cancel.cancelled() => {
                    conn.as_mut().graceful_shutdown();
                    let _ = timeout(Duration::from_secs(2), &mut conn).await;
                }
                res = &mut conn => {
                    if let Err(e) = res {
                        debug!(peer = %peer_addr, error = %e, "TLS HTTP connection ended");
                    }
                }
            }
        });
    }

    let _ = timeout(Duration::from_secs(2), async {
        while conns.join_next().await.is_some() {}
    })
    .await;
    conns.abort_all();
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, SocketAddr};
    use std::sync::Arc;
    use std::time::Duration;

    use axum::http::StatusCode;
    use librqbit::{
        AddTorrent, AddTorrentOptions, ListenerMode, ListenerOptions, Session, SessionOptions,
    };
    use sha1::{Digest, Sha1};
    use syphon_common::api::{
        AckRequest, AckResponse, HealthResponse, LeaseRequest, LeaseResponse, PurgeRequest,
        PurgeResponse, StatusResponse,
    };
    use tempfile::tempdir;
    use tokio_util::sync::CancellationToken;

    use super::{AppState, build_router, constant_time_eq, parse_byte_range, serve_on_listener};

    fn make_single_file_torrent(name: &str, data: &[u8], piece_len: usize) -> Vec<u8> {
        let mut pieces = Vec::new();
        for chunk in data.chunks(piece_len) {
            pieces.extend_from_slice(&Sha1::digest(chunk));
        }
        let mut t = Vec::new();
        t.extend_from_slice(b"d4:infod6:lengthi");
        t.extend_from_slice(data.len().to_string().as_bytes());
        t.extend_from_slice(b"e4:name");
        t.extend_from_slice(format!("{}:{name}", name.len()).as_bytes());
        t.extend_from_slice(format!("12:piece lengthi{piece_len}e6:pieces").as_bytes());
        t.extend_from_slice(format!("{}:", pieces.len()).as_bytes());
        t.extend_from_slice(&pieces);
        t.extend_from_slice(b"ee");
        t
    }

    #[test]
    fn parses_ranges_accurately_and_ct_eq_works() {
        assert_eq!(parse_byte_range("bytes=0-9", 100), Some((0, 9)));
        assert_eq!(parse_byte_range("bytes=50-", 100), Some((50, 99)));
        assert_eq!(parse_byte_range("bytes=90-500", 100), Some((90, 99)));
        assert_eq!(parse_byte_range("bytes=-10", 100), Some((90, 99)));
        assert_eq!(parse_byte_range("bytes=100-101", 100), None);
        assert_eq!(parse_byte_range("bytes=20-10", 100), None);

        assert!(constant_time_eq(b"secret-123", b"secret-123"));
        assert!(!constant_time_eq(b"secret-123", b"secret-124"));
        assert!(!constant_time_eq(b"secret", b"secret-longer"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn auth_delete_purge_multi_chunk_stream_and_seeder_retention() {
        let _ = rustls::crypto::CryptoProvider::install_default(rustls_rustcrypto::provider());
        let tmp = tempdir().unwrap();
        let seed_dir = tmp.path().join("seed");
        let cache_dir = tmp.path().join("cache");
        let state_dir = tmp.path().join("state");
        std::fs::create_dir_all(&seed_dir).unwrap();
        std::fs::create_dir_all(&cache_dir).unwrap();
        std::fs::create_dir_all(&state_dir).unwrap();

        // 2 pieces of 600 KiB each (> 256 KiB STREAM_CHUNK_BYTES so try_unfold spans 3 chunks!)
        let piece_len = 600 * 1024;
        let data: Vec<u8> = (0..(piece_len * 2))
            .map(|i| ((i * 29 + 11) % 251) as u8)
            .collect();
        std::fs::write(seed_dir.join("big.bin"), &data).unwrap();
        let t_bytes = make_single_file_torrent("big.bin", &data, piece_len);

        // Pre-plant a stale `.slots` file to verify cleanup on load.
        let stale_slots = cache_dir.join("cache-deadbeefcafe.slots");
        std::fs::write(&stale_slots, b"stale").unwrap();

        let cancel = CancellationToken::new();

        // Start a 100% seeder session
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
                AddTorrent::from_bytes(t_bytes.clone()),
                Some(AddTorrentOptions {
                    overwrite: true,
                    output_folder: Some(seed_dir.to_string_lossy().into_owned()),
                    ..Default::default()
                }),
            )
            .await
            .unwrap()
            .into_handle()
            .unwrap();
        seeder_handle.wait_until_completed().await.unwrap();
        let seeder_addr = seeder_session.listen_addr().unwrap();

        // Start syphon-windowd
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

        let state = Arc::new(AppState::new(
            worker_session,
            2,
            true,
            false,
            cache_dir.clone(),
            state_dir.clone(),
            Some("tok-xyz".to_string()),
            16,
            vec![seeder_addr],
        ));
        let listener = tokio::net::TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let srv_cancel = cancel.clone();
        let router = build_router(state.clone());
        let srv_task = tokio::spawn(async move {
            let _ = axum::serve(listener, router)
                .with_graceful_shutdown(async move { srv_cancel.cancelled().await })
                .await;
        });

        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let base = format!("http://{addr}");

        // 1. Unauthenticated GET /health returns 401 when --token is set.
        let unauth = http.get(format!("{base}/health")).send().await.unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

        // 2. POST /torrent sweeps stale .slots and saves active.torrent.
        let health: HealthResponse = http
            .post(format!("{base}/torrent"))
            .bearer_auth("tok-xyz")
            .body(t_bytes.clone())
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(health.ok && health.loaded);
        assert_eq!(health.engine_error, None);
        assert!(!stale_slots.exists());
        assert!(state_dir.join("active.torrent").exists());

        // 3. Lease piece 0, wait for download,verify 100% seeder stays connected when slots_downloading == 0!
        let lr: LeaseResponse = http
            .post(format!("{base}/lease"))
            .bearer_auth("tok-xyz")
            .json(&LeaseRequest {
                add: vec![0],
                cancel: vec![],
                seed_only: false,
            })
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(lr.slots_downloading, 1);

        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let st: StatusResponse = http
                .get(format!("{base}/status"))
                .bearer_auth("tok-xyz")
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if st.ready_pieces.contains(&0) {
                // Give chunk requester loop a moment while slots_downloading == 0: seeder must stay live!
                tokio::time::sleep(Duration::from_millis(250)).await;
                let st2: StatusResponse = http
                    .get(format!("{base}/status"))
                    .bearer_auth("tok-xyz")
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                assert_eq!(
                    st2.active_peers, 1,
                    "seeder should remain connected while idle"
                );
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "piece 0 download timed out"
            );
            tokio::time::sleep(Duration::from_millis(30)).await;
        }

        // 4. Stream full 600 KiB piece (3 x 256 KiB try_unfold chunks) and Range slice.
        let full_bytes = http
            .get(format!("{base}/piece/0"))
            .bearer_auth("tok-xyz")
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(full_bytes.as_ref(), &data[..piece_len]);

        let range_resp = http
            .get(format!("{base}/piece/0"))
            .bearer_auth("tok-xyz")
            .header(reqwest::header::RANGE, "bytes=300000-300099")
            .send()
            .await
            .unwrap();
        assert_eq!(range_resp.status(), StatusCode::PARTIAL_CONTENT);
        let range_bytes = range_resp.bytes().await.unwrap();
        assert_eq!(range_bytes.as_ref(), &data[300_000..300_100]);

        // 5. Deferred eviction via background `deferred_notify` task (without unlocked `/status` drain):
        // Hold a SlotReadGuard on piece 0, ack with purge=true (deferred=1), drop guard, and verify
        // background task automatically reclaims the slot.
        let held_reader = {
            let g = state.torrent.read().await;
            g.as_ref().unwrap().store.acquire_reader(0).unwrap()
        };
        let ack_def: AckResponse = http
            .post(format!("{base}/ack"))
            .bearer_auth("tok-xyz")
            .json(&AckRequest {
                pieces: vec![0],
                purge: true,
            })
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(ack_def.deferred, 1);
        drop(held_reader);

        let reclaim_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let st: StatusResponse = http
                .get(format!("{base}/status"))
                .bearer_auth("tok-xyz")
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if st.slots_free == 2 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < reclaim_deadline,
                "background deferred eviction did not free slot"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // 6. Re-lease piece 0, ack without purge (Seeding), then test empty-body /purge vs include_active /purge.
        http.post(format!("{base}/lease"))
            .bearer_auth("tok-xyz")
            .json(&LeaseRequest {
                add: vec![0],
                cancel: vec![],
                seed_only: false,
            })
            .send()
            .await
            .unwrap();
        let redownload_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let st: StatusResponse = http
                .get(format!("{base}/status"))
                .bearer_auth("tok-xyz")
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if st.ready_pieces.contains(&0) {
                break;
            }
            assert!(tokio::time::Instant::now() < redownload_deadline);
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        let ack_resp: AckResponse = http
            .post(format!("{base}/ack"))
            .bearer_auth("tok-xyz")
            .json(&AckRequest {
                pieces: vec![0],
                purge: false,
            })
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(ack_resp.slots_seeding, 1);

        let pr_seeding: PurgeResponse = http
            .post(format!("{base}/purge"))
            .bearer_auth("tok-xyz")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(pr_seeding.purged, 1);
        assert_eq!(pr_seeding.slots_free, 2);

        // Lease pieces 0 & 1, then purge with include_active=true.
        http.post(format!("{base}/lease"))
            .bearer_auth("tok-xyz")
            .json(&LeaseRequest {
                add: vec![0, 1],
                cancel: vec![],
                seed_only: false,
            })
            .send()
            .await
            .unwrap();

        let pr_active: PurgeResponse = http
            .post(format!("{base}/purge"))
            .bearer_auth("tok-xyz")
            .json(&PurgeRequest {
                include_active: true,
            })
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(pr_active.purged, 2);
        assert_eq!(pr_active.slots_free, 2);

        // 7. Induce fatal engine error -> verify /health (ok=false), /status (engine_error),
        // /lease (503), and recovery via POST /torrent with the same infohash!
        {
            let g = state.torrent.read().await;
            g.as_ref()
                .unwrap()
                .handle
                .stop_with_error(anyhow::anyhow!("simulated ENOSPC fatal error"));
        }
        let err_health: HealthResponse = http
            .get(format!("{base}/health"))
            .bearer_auth("tok-xyz")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(!err_health.ok);
        assert!(
            err_health
                .engine_error
                .as_deref()
                .is_some_and(|s| s.contains("simulated ENOSPC"))
        );

        let lease_503 = http
            .post(format!("{base}/lease"))
            .bearer_auth("tok-xyz")
            .json(&LeaseRequest {
                add: vec![0],
                cancel: vec![],
                seed_only: false,
            })
            .send()
            .await
            .unwrap();
        assert_eq!(lease_503.status(), StatusCode::SERVICE_UNAVAILABLE);

        // Same-infohash POST /torrent recovers the errored engine!
        let recovered: HealthResponse = http
            .post(format!("{base}/torrent"))
            .bearer_auth("tok-xyz")
            .body(t_bytes.clone())
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(recovered.ok && recovered.loaded);
        assert_eq!(recovered.engine_error, None);

        // 8. Flush accounting and DELETE /torrent, then load a different torrent.
        state.flush_accounting().await;
        assert!(state_dir.join("accounting.json").exists());

        let del_health: HealthResponse = http
            .delete(format!("{base}/torrent"))
            .bearer_auth("tok-xyz")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(!del_health.loaded);
        assert!(!state_dir.join("active.torrent").exists());

        let t2_bytes = make_single_file_torrent("other.bin", &[7u8; 64 * 1024], 64 * 1024);
        let up2 = http
            .post(format!("{base}/torrent"))
            .bearer_auth("tok-xyz")
            .body(t2_bytes)
            .send()
            .await
            .unwrap();
        assert_eq!(up2.status(), StatusCode::OK);

        cancel.cancel();
        let _ = srv_task.await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cookie_mtls_listener_accepts_matching_cookie_and_rejects_unauthenticated_clients() {
        syphon_common::cookie_tls::ensure_crypto_provider();
        let tmp = tempdir().unwrap();
        let cache_dir = tmp.path().join("cache");
        let state_dir = tmp.path().join("state");
        std::fs::create_dir_all(&cache_dir).unwrap();
        std::fs::create_dir_all(&state_dir).unwrap();

        let cancel = CancellationToken::new();
        let session = Session::new_with_opts(
            cache_dir.clone(),
            SessionOptions {
                dht: None,
                disable_trackers: true,
                fastresume: false,
                persistence: None,
                listen: None,
                cancellation_token: Some(cancel.clone()),
                disable_local_service_discovery: true,
                ipv4_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let state = Arc::new(AppState::new(
            session,
            2,
            true,
            false,
            cache_dir,
            state_dir,
            None,
            16,
            vec![],
        ));
        let listener = tokio::net::TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let srv_cancel = cancel.clone();
        let router = build_router(state);
        let cookie = "windowd-mtls-cookie-secret-1234";
        let srv_task = tokio::spawn(async move {
            serve_on_listener(listener, router, Some(cookie), srv_cancel)
                .await
                .unwrap();
        });

        // 1. Plain HTTP scanner must fail before receiving any HTTP response.
        let plain_client = reqwest::Client::builder().no_proxy().build().unwrap();
        assert!(
            plain_client
                .get(format!("http://{addr}/health"))
                .send()
                .await
                .is_err()
        );

        // 2. Wrong cookie mTLS client must be rejected at TLS handshake.
        let bad_tls = syphon_common::cookie_tls::client_config("wrong-cookie-secret-9999").unwrap();
        let bad_client = reqwest::Client::builder()
            .no_proxy()
            .tls_backend_preconfigured(bad_tls)
            .build()
            .unwrap();
        assert!(
            bad_client
                .get(format!("https://{addr}/health"))
                .send()
                .await
                .is_err()
        );

        // 3. Matching cookie mTLS client succeeds cleanly!
        let good_tls = syphon_common::cookie_tls::client_config(cookie).unwrap();
        let good_client = reqwest::Client::builder()
            .no_proxy()
            .tls_backend_preconfigured(good_tls)
            .build()
            .unwrap();
        let h: HealthResponse = good_client
            .get(format!("https://{addr}/health"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(h.ok && !h.loaded);

        cancel.cancel();
        srv_task.await.unwrap();
    }
}
