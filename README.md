# disk-window-seedbox

Distributed sliding-window BitTorrent seedbox engine and homeward piece hauler for disk- and RAM-constrained datacenter VPS fleets (`419–922 MiB` RAM, `5–8 GiB` free NVMe).

Instead of pulling BitTorrent traffic directly through a metered home proxy tunnel (or staging a 200+ GiB torrent on tiny VPS disks), `bt-haul` leases disjoint piece windows across `N` remote `bt-windowd` workers. Each worker downloads and SHA-1-verifies pieces from the public BitTorrent swarm into a fixed-size sparse NVMe slot arena (`fallocate(PUNCH_HOLE)` + `POSIX_FADV_DONTNEED`), streams verified `Ready` pieces home over authenticated TLS/HTTP (`Range`-resumable), and retains acknowledged slots in an evictable lazy-LRU seeding ring for zero-relay-cost swarm upload.

---

## Workspace & Crate Layout

| Path | Target | Role |
|---|---|---|
| `crates/bt-common` | lib | Shared wire API structs (`HealthResponse`, `StatusResponse`, `PurgeRequest`, `ClusterResponse`), hardened `.torrent` / BEP-47 padding / `.fastresume` parser, and zero-CA Ed25519 mutual TLS (`cookie_tls`). |
| `crates/bt-windowd` | `musl` worker | Fixed-slot NVMe BitTorrent worker (`1 slot == 1 piece`). Supports `--tls` zero-CA cookie-mTLS, per-256 KiB async piece streaming, `ManagedTorrentState::Error` surfacing + `/torrent` reload recovery, and `active.torrent` + `accounting.json` persistence. |
| `crates/bt-haul` | `glibc` host | Home coordinator & hauler. Per-box async actors, typed `HaulError`, dead-box lease revocation & endgame work-stealing, RAM SHA-1 verification before `pwrite`, bounded-LRU `fdatasync` writer, coalesced durable `StateJournal`, safe qBittorrent handoff, and `--broker` cluster discovery. |
| `crates/bt-broker` | `musl` + `glibc` | Optional Elixir/OTP-inspired cluster hub (`bt-broker hub`), reverse outbound mux agent (`bt-broker agent` so workers can bind `127.0.0.1:65225` with zero inbound ports), and `ssh -o ProxyCommand` tunnel (`bt-broker proxy-tcp`). |
| `crates/bt-wg-bridge` | `musl` + `glibc` | Optional outer-UDP WireGuard-over-TCP/SOCKS5 bridge (`WGB1` / `WGB2` mutual `HMAC-SHA256` handshake, 16 KiB frame batching) keeping inner crypto & sockets in Linux kernel `wg0`. |
| `vendor/rqbit` | lib | Vendored pure-Rust (zero-C) `librqbit` with live `update_selected_pieces` / `evict_pieces`, `Message::Cancel` upload pruning, 100%-seeder retention across idle windows, monotonic tracker byte accounting, and `-qB5240-` / PeerBanHelper compatibility. |
| `deploy/` | ops | Amber sources (`*.ab`) compiled to zero-bashism POSIX `#!/bin/sh` (`build-dist.sh`, `gen-wg-fleet.sh`), OpenRC `*.initd` (Alpine), systemd `*.service` (`bt-windowd.service`, `bt-broker.service`, `bt-wg-bridge.service` for Debian/host), and `*.example` templates. |

---

## Building Release Binaries (`dist/`)

Build all 6 release binaries (static-PIE `x86_64-unknown-linux-musl` worker binaries + host `glibc` binaries) into untracked `dist/`:

```sh
/bin/sh ./deploy/build-dist.sh
```

Produced artifacts in `dist/`:
- `dist/bt-windowd` (`x86_64-unknown-linux-musl`, static PIE — deploy to `/usr/local/bin/bt-windowd` on all fleet boxes)
- `dist/bt-broker-musl` / `dist/bt-broker` (static `musl` for Alpine boxes + host `glibc`)
- `dist/bt-wg-bridge-musl` / `dist/bt-wg-bridge` (static `musl` for Alpine hubs + host `glibc`)
- `dist/bt-haul` (host `glibc` coordinator CLI)

If editing `deploy/build-dist.ab` or `deploy/gen-wg-fleet.ab`, recompile to POSIX `sh` with the local Amber fork:

```sh
~/.local/bin/amber build --target posix --no-proc bshchk deploy/build-dist.ab deploy/build-dist.sh
~/.local/bin/amber build --target posix --no-proc bshchk deploy/gen-wg-fleet.ab deploy/gen-wg-fleet.sh
chmod 0755 deploy/build-dist.sh deploy/gen-wg-fleet.sh
```

---

## Active Fleet Inventory & Workstation Transport

> `legacy-hub` (`203.0.113.99`) is decommissioned and removed from all fleet scripts and service templates.

| Node | WAN IP | SSH | OS / Init | RAM | Recommended `BT_SLOTS` (`16 MiB` pieces) |
|---|---|---|---|---|---|
| `hub-1` | `198.51.100.10` | `:22` | Alpine 3.24 (OpenRC) | 419 MiB | `192` (`3.0 GiB` cap on `5.3 GiB` free `/`) |
| `worker-1` | `198.51.100.11` | `:22` | Alpine 3.24 (OpenRC) | 456 MiB | `320` (`5.0 GiB` cap on `8.2 GiB` free `/`) |
| `worker-2` | `198.51.100.12` | `:22` | Alpine 3.24 (OpenRC) | 456 MiB | `320` (`5.0 GiB` cap on `8.1 GiB` free `/`) |
| `worker-3` | `198.51.100.13` | `:22` | Alpine 3.24 (OpenRC) | 456 MiB | `320` (`5.0 GiB` cap on `8.1 GiB` free `/`) |
| `worker-4` | `203.0.113.14` | `:2222` | Debian 13 (systemd) | 922 MiB | `320` (`5.0 GiB` cap on `6.2 GiB` free `/`) |

**Workstation `socks-proxy` SOCKS5 egress ports**:
- `socks5h://127.0.0.1:1080` (`proxy-a`, ~245 ms RTT — default `--proxy` in `bt-haul`)
- `socks5h://127.0.0.1:1080` (`proxy-b`, ~998 ms RTT — alternate egress)
- Pass `--proxy none` (or append `@none` to an individual `--box` / `--broker` URL) for direct LAN/overlay connections.

---

## Operational Runbook

### 1. Shared Cluster Secret ("Erlang Cookie" Zero-CA mTLS)

Generate one 256-bit secret shared between `bt-windowd --tls`, `bt-haul`, and (if used) `bt-broker`, and store workstation defaults in `~/.config/bt-haul/cluster.env` (`chmod 0700 ~/.config/bt-haul && chmod 0600 ~/.config/bt-haul/cluster.env`):

```sh
# ~/.config/bt-haul/cluster.env (chmod 0600)
export BT_WINDOWD_TOKEN="$(openssl rand -hex 32)"
export BT_CLUSTER_COOKIE="$BT_WINDOWD_TOKEN"
export BT_HAUL_PROXY="socks5h://127.0.0.1:1080"
```

`bt_common::cookie_tls` deterministically derives an in-memory Ed25519 Root CA from the secret via HKDF-SHA256 and issues ephemeral per-process X.509v3 leaf certificates on startup. Clients without a valid cookie-signed client certificate are rejected during the TLS handshake before any HTTP bytes are parsed—requiring zero `.crt`/`.key` files on disk and no per-IP SAN management.

### 2. Topology A (Default): Brokerless Direct Cookie-mTLS

Run `bt-windowd --tls` directly on each of the 5 boxes (1 static binary per box, zero hub SPOF):
- **Alpine OpenRC (`hub-1`, `worker-1`, `worker-2`, `worker-3`)**: install `deploy/bt-windowd.initd` -> `/etc/init.d/bt-windowd` (`0755`) and `/etc/conf.d/bt-windowd` (`chmod 0600`, see `deploy/bt-windowd.confd.example`).
- **Debian systemd (`worker-4`)**: install `deploy/bt-windowd.service` -> `/etc/systemd/system/bt-windowd.service` and `/etc/default/bt-windowd` (`chmod 0600`, see `deploy/bt-windowd.default.example`).

```sh
BT_TLS="yes"                # (or BT_WINDOWD_TLS=true in /etc/default/bt-windowd)
BT_LISTEN="0.0.0.0:65225"
BT_SLOTS="320"              # 192 on hub-1
BT_WINDOWD_TOKEN="<shared-hex-secret>"
```

Source `~/.config/bt-haul/cluster.env` on the workstation and check fleet status (plus optional unified home qBittorrent + fleet ratio ledger):

```sh
. ~/.config/bt-haul/cluster.env

./dist/bt-haul status \
  --proxy socks5h://127.0.0.1:1080 \
  --box hub-1=https://198.51.100.10:65225 \
  --box worker-1=https://198.51.100.11:65225 \
  --box worker-2=https://198.51.100.12:65225 \
  --box worker-3=https://198.51.100.13:65225 \
  --box worker-4=https://203.0.113.14:65225 \
  --qb-url http://127.0.0.1:8080
```

Run a distributed haul with automatic home qBittorrent pause, `.!qB` incomplete-file safety check, durable local resume journal, final qB force-recheck, and post-check resume:

```sh
./dist/bt-haul run \
  --torrent /path/to/payload.torrent \
  --dest /mnt/hdd/downloads \
  --state bt-haul-state.json \
  --proxy socks5h://127.0.0.1:1080 \
  --box hub-1=https://198.51.100.10:65225 \
  --box worker-1=https://198.51.100.11:65225 \
  --box worker-2=https://198.51.100.12:65225 \
  --box worker-3=https://198.51.100.13:65225 \
  --box worker-4=https://203.0.113.14:65225 \
  --qb-url http://127.0.0.1:8080 \
  --finalize-qb --resume-qb
```

### 3. Topology B (Optional): `bt-broker` Cluster Hub & Reverse Agent Mux

Use `bt-broker` when you want single-URL fleet auto-discovery (`--broker`) or want inbound-restricted workers to bind `bt-windowd` strictly on `127.0.0.1:65225` and dial outbound to a hub (`hub-1` or `worker-4`):

```sh
# On hub (e.g. hub-1 :65226), supervising direct peers and/or accepting outbound agents:
BT_CLUSTER_COOKIE="$BT_WINDOWD_TOKEN" bt-broker hub \
  --listen 0.0.0.0:65226 \
  --peer hub-1=http://127.0.0.1:65225 \
  --peer worker-1=https://198.51.100.11:65225 \
  --peer worker-4=https://203.0.113.14:65225

# On an inbound-blocked worker (bt-windowd on 127.0.0.1:65225, outbound mux to hub):
BT_CLUSTER_COOKIE="$BT_WINDOWD_TOKEN" bt-broker agent \
  --hub 198.51.100.10:65226 \
  --name worker-2 \
  --local http://127.0.0.1:65225 \
  --tcp-allow ssh=127.0.0.1:22

# On home workstation — single-flag discovery & haul:
BT_CLUSTER_COOKIE="$BT_WINDOWD_TOKEN" ./dist/bt-haul status --broker https://198.51.100.10:65226
BT_CLUSTER_COOKIE="$BT_WINDOWD_TOKEN" ./dist/bt-haul run \
  --torrent /path/to/payload.torrent \
  --dest /mnt/hdd/downloads \
  --broker https://198.51.100.10:65226
```

### 4. Topology C (Optional): Kernel WireGuard Overlay (`gen-wg-fleet.sh` + `bt-wg-bridge`)

To generate rotated per-node keys, per-link `PresharedKey`s, `home` `MTU=1320` TCP-bridge config (with fail-closed blackhole fallback route), and `1420` MTU DC configs into untracked `deploy/wg-out/` (`0700`/`0600`):

```sh
HUB_NODE=hub-1 RELAY_VIA_HUB1="worker-1,worker-2" /bin/sh ./deploy/gen-wg-fleet.sh
```

### 5. Post-Haul Swarm Seeding & Slot Purge

```sh
# Assign disjoint swarm-seeding windows across the fleet (0 home relay bytes):
./dist/bt-haul seed --torrent /path/to/payload.torrent --broker https://198.51.100.10:65226

# Cancel active + queued leases and hole-punch all NVMe slots (include_active=true):
./dist/bt-haul seed --purge --broker https://198.51.100.10:65226
```

---

## Verification Suite

```sh
cargo test                                      # All 5 first-party crates (default-members)
cargo test --workspace --lib --bins --tests     # Full workspace including vendored librqbit
cargo clippy --workspace --all-targets          # Workspace-wide lints (incl. examples/tests)
for f in deploy/*.initd deploy/*.sh; do sh -n "$f"; done
```
