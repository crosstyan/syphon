# Syphon — Architecture & Protocol Design

**`syphon`** decouples **public BitTorrent swarm I/O** from **full-payload local storage** so a fleet of ultra-cheap, disk- and RAM-constrained datacenter VMs (`384–1024 MiB` RAM, `5–10 GiB` free NVMe) can collaboratively fetch and seed `100–500+ GiB` torrents while streaming verified pieces home over authenticated HTTP/TLS.

---

## 1. End-to-End Piece Lifecycle

```text
   Public BitTorrent Swarm (TCP + uTP + DHT + Trackers, port 6891)
          │                               ▲
          │ 16 KiB peer blocks            │ Zero-relay-cost swarm upload
          ▼                               │ (Seeding LRU + Ready slots)
┌──────────────────────────────────────────────────────────────────────────┐
│ syphon-windowd (static-PIE musl worker, ~12-16 MiB RSS, 1 worker thread) │
│                                                                          │
│   Free ──(POST /lease)──► Downloading ──(librqbit SHA-1)──► Ready        │
│    ▲                                                          │          │
│    │   fallocate(PUNCH_HOLE)                                  │          │
│    └── + FADV_DONTNEED ◄──(lazy LRU eviction)── Seeding ◄─────┘          │
│                                                    ▲    GET /piece/N     │
│   Fixed Sparse NVMe Arena: N slots * piece_length  │    POST /ack        │
└────────────────────────────────────────────────────┼─────────────────────┘
                                                     │
            Zero-CA Ed25519 Cookie-mTLS (TLSv1.3)    │  256 KiB chunked
          Direct (:65225) OR via syphon-broker (:65226) Range-resumable
                                                     ▼
┌──────────────────────────────────────────────────────────────────────────┐
│ syphon-haul (home coordinator & piece hauler)                            │
│                                                                          │
│  1. Per-box async actors + disjoint lease scheduler + work-stealing      │
│  2. Full-piece SHA-1 verification in RAM before touching local disk      │
│  3. DiskWriter: BEP-47 pad-skipping pwrite + bounded-LRU fdatasync       │
│  4. StateJournal: coalesced write-ahead temp+fsync+rename bitfield       │
│  5. Optional qBittorrent WebUI pause, .!qB guard, recheck & resume       │
└──────────────────────────────────────────────────────────────────────────┘
```

---

## 2. Fixed-Slot Sparse NVMe Arena (`syphon-windowd`)

Traditional BitTorrent clients map files directly onto the filesystem: even selecting a subset of files requires allocating boundary pieces and tracking variable-offset extents, and deselecting completed pieces does not reclaim disk blocks or allow clean re-leases.

`syphon-windowd` implements a custom `librqbit` `TorrentStorage` backend (`SlotStorage`) where **`1 physical slot == 1 torrent piece`**:

- **Strict Disk Cap**: An arena configured with `--slots K` on a torrent with `16 MiB` pieces consumes at most `K * 16 MiB` of physical filesystem blocks (e.g., `320 * 16 MiB = 5.0 GiB`), independent of whether the torrent itself is `20 GiB` or `500 GiB`.
- **Slot State Machine**:
  - `Free`: Unassigned and hole-punched on disk (`0` physical blocks allocated).
  - `Downloading`: Pinned to a leased `piece_id`; `librqbit` writes incoming 16 KiB blocks via `pwrite` into `slot_idx * piece_length` and runs SHA-1 verification upon piece completion.
  - `Ready`: SHA-1 verified on the worker and awaiting homeward retrieval (`GET /piece/{id}`) + acknowledgement (`POST /ack`). Pinned against LRU eviction so unpulled bytes are never lost.
  - `Seeding`: Home has verified, persisted, and `POST /ack`ed the piece. The piece remains advertised in the worker's BitTorrent `have` bitfield so swarm peers can upload from it using free datacenter egress, while its slot sits in an **evictable LRU ring**.
  - `Queued` (`lease_queued`): Overflow piece IDs accepted by `POST /lease` when all `K` slots are currently pinned (`Downloading` + `Ready`), promoted automatically as `POST /ack` transitions slots into `Seeding`/`Free`.
- **Block Reclamation & Page-Cache Bounds**:
  - Whenever a slot is recycled or purged (`POST /purge`), `SlotStorage` issues `fallocate(fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, offset, len)` (with zero-fill fallback on filesystems lacking hole-punch support) followed by `posix_fadvise(fd, offset, len, POSIX_FADV_DONTNEED)`.
  - Dropping kernel page-cache pages immediately after eviction and streaming keeps worker resident memory flat (`~12–16 MiB` RSS on Alpine `musl` with `--worker-threads 1`) on `400 MiB` VMs without triggering OOM pressure.
- **Crash-Safe Persistence**:
  - Active torrent metadata is persisted to `${SYPHON_STATE_DIR}/active.torrent` (default `/var/lib/syphon-windowd/active.torrent`) for automatic reload on daemon restart.
  - Monotonic cumulative download/upload byte counters are persisted atomically to `${SYPHON_STATE_DIR}/accounting.json` so fleet ratio ledgers survive worker restarts and torrent reloads.

---

## 3. Phased `librqbit` Eviction & Concurrency Model

Integrating dynamic piece eviction into an asynchronous BitTorrent engine requires careful lock ordering and streaming isolation (see [`vendor/rqbit/PATCHES.md`](../vendor/rqbit/PATCHES.md)):

1. **Two-Phase Eviction Outside Engine Locks**:
   - `syphon-windowd` separates slot metadata mutation from `ManagedTorrent::evict_pieces` / `update_selected_pieces` calls and disk hole-punching so internal `SlotStorage` mutexes and `librqbit`'s `TorrentStateLocked` write lock are never nested in conflicting orders.
   - Inside `librqbit`, `TorrentStateLocked` is always released before iterating the `Peers` `DashMap` to transmit wire `Message::Cancel` frames, matching `on_peer_died`'s `Peers -> TorrentStateLocked` lock hierarchy.
2. **Non-Blocking 256 KiB Piece Streaming (`GET /piece/{id}`)**:
   - `GET /piece/{id}` supports both full `200 OK` transfers and `Range: bytes=start-end` (`206 Partial Content`) responses with an `X-Piece-Sha1` header.
   - Piece payloads are read via `tokio::task::spawn_blocking` in **256 KiB chunks** per slot generation guard—never buffering a whole `16–64 MiB` piece in RAM and never holding a slot table lock across `.await` points.
   - If a slot is concurrently purged (`include_active=true`) mid-stream, the generation check aborts the chunk stream cleanly rather than serving torn bytes from a reassigned slot.
3. **Engine Error Surfacing & Self-Healing**:
   - `GET /status` inspects `ManagedTorrentState::Error` directly and exposes `engine_error: Option<String>`.
   - During preflight or lease heartbeats, `syphon-haul` detects `engine_error` (or unloaded state after an unexpected reboot) and automatically re-POSTs `/torrent` to recover the worker without operator intervention.

---

## 4. Coordinator, Durability & qBittorrent Handoff (`syphon-haul`)

`syphon-haul` runs on the destination host and orchestrates `1..N` workers concurrently:

- **Per-Box Async Actors & Endgame Work-Stealing**:
  - Each worker endpoint is driven by an independent Tokio actor polling `/status`, topping up disjoint piece leases toward `--lease-target`, and running `--workers-per-box` concurrent piece pullers.
  - Control RPCs and piece streams use typed `HaulError` classification (`Transport`, `HttpStatus`, `PieceNotFound`, `Sha1Mismatch`, `EngineError`).
  - `GET /piece/{id}` streams enforce per-chunk stall timeouts and resume interrupted transfers from the exact byte offset using `HTTP Range` (`bytes=<got>-<end>`), preserving already-received prefix bytes across transient `502`/`503`/`504` proxy or network drops.
  - If a worker exceeds consecutive failure thresholds, its actor revokes unverified piece leases back to the global missing pool so healthy workers steal and finish the tail pieces without stalling completion.
- **RAM SHA-1 Verification & Bounded-LRU `DiskWriter`**:
  - Every pulled piece is verified against its `.torrent` 20-byte SHA-1 digest **in memory before any local disk write**. Corrupted bytes cannot poison destination files.
  - `DiskWriter` maps verified piece buffers across multi-file boundaries (`pread`/`pwrite` via `FileExt`), automatically skipping synthetic BEP-47 `.pad/` files, and caches open file descriptors in a bounded LRU that `fdatasync`s dirty descriptors on eviction and run completion.
- **Coalesced Write-Ahead `StateJournal`**:
  - Completed piece indices are recorded in `syphon-haul-state.json` via write-temp + `fsync` + atomic `rename` + parent-directory `fsync`, coalescing concurrent actor completions so disk metadata flushes never serialize network throughput.
- **Safe qBittorrent Handoff (`--qb-url`)**:
  - When `--qb-url` is supplied, `syphon-haul` pauses the matching infohash in qBittorrent prior to writing, resolves qBittorrent's live `save_path` / file list, detects `.!qB` incomplete-extension paths so writes land on the exact files qBittorrent will recheck, triggers `recheck` (`--finalize-qb`) once 100% of pieces verify, polls until checking completes at `100%`, and optionally resumes seeding (`--resume-qb`).

---

## 5. Zero-CA Ed25519 Cookie-mTLS (`syphon_common::cookie_tls`)

Managing a traditional X.509 PKI (CA key offline storage, CSR signing, IP SAN rotation whenever a cheap VPS is replaced) is operational friction for ephemeral seedbox fleets. Conversely, plain HTTP Bearer tokens expose an HTTP attack surface to internet-wide port scanners and transmit secrets at Layer 7.

`syphon_common::cookie_tls` implements an **Erlang-cookie-inspired Zero-CA Mutual TLS** layer over `rustls` + pure-Rust `ed25519-dalek` / `rustls-rustcrypto`:

1. **Deterministic Root CA Derivation**:
   - Given a high-entropy shared secret `SYPHON_COOKIE` (or `SYPHON_TOKEN`), HKDF-SHA256 (`salt = "syphon-cookie-tls-v1"`, `info = "ed25519-root-ca-seed"`) deterministically derives a 32-byte Ed25519 signing seed and constructs a self-signed X.509v3 Root CA certificate in memory (`CN = syphon-cookie-ca-<12-hex-fingerprint>`).
2. **Ephemeral Per-Process Leaf Certificates**:
   - On startup, every daemon (`syphon-windowd --tls`, `syphon-broker hub`, `syphon-broker agent`) and CLI invocation (`syphon-haul`, `syphon-broker proxy-tcp`) generates a fresh random 32-byte Ed25519 leaf keypair in memory (`OsRng`) and signs an ephemeral X.509v3 leaf certificate (`serverAuth` + `clientAuth` EKUs) using the cookie-derived Root CA.
   - Zero `.crt` or `.key` files are ever written to disk, and nodes need no IP-specific SAN configuration.
3. **Handshake-Time Mutual Enforcement**:
   - Server listeners configure `rustls` with a strict client-certificate verifier anchored solely to the cookie-derived Root CA; clients verify server certificates against the same Root CA.
   - Unauthenticated scanners (`curl -k`) or callers holding the wrong cookie are rejected **during the TLSv1.3 handshake** (`tlsv13 alert certificate required` / signature failure) before a single HTTP request byte is parsed.
4. **Process-Table Secret Hygiene**:
   - All OpenRC (`deploy/*.initd`) and systemd (`deploy/*.service`) units pass `SYPHON_TOKEN` and `SYPHON_COOKIE` exclusively through root-only (`0600`) environment files—never on `argv` (`/proc/<pid>/cmdline` / `ps aux`).

---

## 6. `syphon-broker` Cluster Hub, Reverse Agent Mux & `proxy-tcp`

`syphon-broker` is an optional single-binary cluster supervisor (~`7–8 MiB` RSS) supporting mixed topologies:

- **Direct Supervised Peers (`--peer name=https://ip:65225`)**:
  - Periodically probes `/health` + `/status`, measures rolling RTT (`rtt_ms`), tracks consecutive failures with exponential backoff, and transitions unresponsive nodes through `Up -> Suspect -> Quarantined` while auto-healing when probes recover.
- **Zero-Inbound Reverse Worker Uplinks (`syphon-broker agent`)**:
  - NATed or firewall-locked workers bind `syphon-windowd` strictly on `127.0.0.1:65225` and dial **outbound** to `syphon-broker hub` (`POST /_uplink/connect` -> `HTTP/1.1 101 Switching Protocols` over cookie-mTLS, protocol `syphon-broker-mux/1`).
  - Over the upgraded TLS stream, `syphon_broker::mux` runs a lightweight binary frame multiplexer (`OpenHttp`, `OpenTcp`, `OpenAck`, `Data`, `WindowUpdate`, `End`, `Reset`, `Ping`, `Pong`, `StatusPush`) with **per-stream credit-based flow control** (`512 KiB` initial window, replenished via `WindowUpdate`), preventing a slow downstream home link from buffering unbounded piece data in hub RAM.
- **Single-URL Discovery for `syphon-haul --broker`**:
  - `syphon-haul --broker https://hub:65226` (or `SYPHON_BROKER`) queries `GET /cluster` once, discovers all online direct + reverse-uplink workers, and transparently routes per-node calls through `/nodes/{name}/{health,status,torrent,lease,piece/{id},ack,purge}`.
- **Allowlisted SSH / TCP Tunneling (`syphon-broker proxy-tcp`)**:
  - Agents and hubs can opt into explicit local forward targets (`--tcp-allow ssh=127.0.0.1:22`). Authorized workstations holding `SYPHON_COOKIE` can connect via `ssh -o ProxyCommand='syphon-broker proxy-tcp --hub ... --node worker-2 --target ssh'`. Any target not explicitly allowlisted is rejected with `HTTP 403 Forbidden` prior to `101 Switching Protocols`.

---

## 7. Optional WireGuard UDP-over-TCP Bridge (`syphon-wg-bridge` + `gen-wg-fleet.sh`)

When an operator prefers a full Layer-3 kernel WireGuard (`wg0`, `10.99.0.0/24`) mesh across networks where UDP is blocked or throttled—or needs to route the home WireGuard leg through a local SOCKS5 proxy:

- `syphon-wg-bridge` encapsulates outer-UDP WireGuard datagrams inside length-prefixed (`u16be`) TCP frames with `16 KiB` vectored batching and an authenticated **`WGB2` mutual `HMAC-SHA256` challenge-response handshake** (`SYPHON_WG_BRIDGE_TOKEN`) that rejects unauthorized TCP clients before touching local `wg0` UDP sockets.
- Inner packet encryption, replay protection, and peer authentication remain 100% inside Linux kernel WireGuard (`wg0`), including per-link `PresharedKey`s generated by `deploy/gen-wg-fleet.sh`.
- Home `wg0` uses `MTU = 1320` (`1320 + 32 WG overhead + 2 length prefix = 1354 B`, fitting cleanly inside a single outer TCP MSS without inner packet segmentation) and installs a `metric 9999` `blackhole 10.99.0.0/24` fallback route so overlay traffic fails closed if `wg0` ever drops.
