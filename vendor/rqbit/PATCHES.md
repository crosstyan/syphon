# `vendor/rqbit` Sliding-Window & Zero-C `musl` Patch Summary

`vendor/rqbit` is derived from [`ikatson/rqbit`](https://github.com/ikatson/rqbit) (Copyright Igor Katson and contributors, licensed under the **Apache License, Version 2.0**).

Standard BitTorrent engines assume monotonic piece accumulation (`0% -> 100%`) backed by full-size destination files on disk. To run a high-throughput BitTorrent worker inside a fixed `3–5 GiB` sparse NVMe arena on `400 MiB` RAM nodes while hauling `200+ GiB` torrents, `vendor/rqbit` includes targeted modifications across **7 areas**:

## 1. Live Sliding-Window Piece Selection & Eviction
- **Files**: `crates/librqbit/src/torrent_state/{mod.rs,paused.rs,live/mod.rs}`, `crates/librqbit/src/{piece_tracker.rs,chunk_tracker.rs}`
- **Changes**:
  - Added `ManagedTorrent::update_selected_pieces(&HashSet<u32>)` and `ManagedTorrent::evict_pieces(&[u32])` for both `Live` and `Paused` states.
  - `evict_pieces_with_cancels` transitions completed or in-flight pieces back out of the `have` bitfield, decrements resident `have_bytes` / per-file byte counters cleanly, and allows the same piece index to be re-selected in future lease cycles.
  - Preserves strict lock ordering (`TorrentStateLocked` is released before iterating the `Peers` `DashMap`) to prevent deadlocks against `on_peer_died`.

## 2. Wire `Message::Cancel` & Request-Slot Wakeups
- **Files**: `crates/peer_binary_protocol/src/lib.rs`, `crates/librqbit/src/torrent_state/live/{mod.rs,peer/mod.rs}`
- **Changes**:
  - Implemented `Message::Cancel` serialization/deserialization on the peer wire protocol.
  - Deselecting or evicting an in-flight piece dispatches `Message::Cancel` for outstanding 16 KiB block requests to the owning peer and frees request slots immediately.
  - Incoming `Message::Cancel` messages prune queued upload requests before disk reads occur.
  - Replaced polling delays with `Arc<Notify>` (`request_slots_changed`) so peer tasks wake immediately when request slots open.

## 3. External Slot-Cache Initialization Fast-Path
- **Files**: `crates/librqbit/src/session.rs`, `crates/librqbit/src/storage/`
- **Changes**:
  - Extended `AddTorrentOptions` so custom `TorrentStorage` implementations (`syphon-windowd`'s `SlotStorage`) skip full-torrent initial file allocation and startup SHA-1 scans over unallocated pieces.

## 4. Swarm Seeder Retention Across Idle Lease Windows
- **Files**: `crates/librqbit/src/torrent_state/live/mod.rs`
- **Changes**:
  - Prevented `reconnect_all_not_needed_peers` and idle-completion pruning from disconnecting 100% seeders when the currently selected window temporarily drains (`hns.finished()`), preserving warm TCP/uTP peer pipelines and unchoke slots across consecutive `POST /lease` batches.

## 5. Monotonic Tracker Accounting Under Piece Eviction
- **Files**: `crates/librqbit/src/session.rs`
- **Changes**:
  - Decoupled tracker announce `downloaded` from resident `progress_bytes`: `TrackerCommsStats` reports monotonic `downloaded_and_checked_bytes` alongside full-torrent `total_bytes` and resident `left_bytes`, preventing negative-delta tracker announce anomalies when slots are evicted.

## 6. Anti-Cheat & PeerBanHelper Wire Compatibility
- **Files**: `crates/librqbit/src/torrent_state/live/mod.rs`, `crates/librqbit/src/peer_connection.rs`
- **Changes**:
  - Updated `should_transmit_have` to broadcast `HAVE` frames for every newly verified piece even when a connected peer's bitfield already claims that piece, avoiding false-positive bans from `PeerBanHelper` `ProgressCheatBlocker`.
  - Enabled configurable `peer_id` and extended-handshake `client_name_and_version` overrides.

## 7. Pure-Rust Zero-C Static-PIE `musl` Cryptography
- **Files**: `crates/sha1w/{Cargo.toml,src/lib.rs}`, `crates/librqbit/Cargo.toml`, `crates/librqbit_core/Cargo.toml`
- **Changes**:
  - Replaced C/assembly-backed TLS and hashing bindings (`openssl-sys`, `ring`, `aws-lc-sys`) with pure-Rust `sha1` / `sha2` (`sha1-rustcrypto`) and `rustls` + `rustls-rustcrypto`, enabling single-command static-PIE cross-compilation to `x86_64-unknown-linux-musl` without a C cross-toolchain.
  - Updated `librqbit` (`api.rs`, `torrent_state/stats.rs`, `torrent_state/live/mod.rs`) and workspace `Cargo.toml` manifests for warning-free Rust 1.101+ Clippy and Cargo dependency lint compliance.
