# syphon

[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

**`syphon`** is a distributed sliding-window BitTorrent seedbox engine and verified piece hauler for disk- and RAM-constrained VPS fleets (`384–1024 MiB` RAM, `5–10 GiB` free NVMe).

Instead of staging a `200+ GiB` torrent on expensive big-disk servers—or pulling noisy multi-peer BitTorrent traffic directly through a metered home proxy—`syphon-haul` leases disjoint piece windows across `N` tiny remote `syphon-windowd` workers. Each worker downloads and SHA-1-verifies pieces from the public BitTorrent swarm into a fixed-size sparse NVMe slot arena (`fallocate(PUNCH_HOLE)` + `POSIX_FADV_DONTNEED`), streams verified `Ready` pieces home over zero-CA Ed25519 mutual TLS (`Range`-resumable), and retains acknowledged slots in an evictable lazy-LRU seeding ring for zero-relay-cost swarm upload.

> Deep dive into the slot storage arena, phased `librqbit` eviction locks, zero-CA cookie-mTLS cryptography, and reverse-mux framing: **[`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)**.

---

## Architecture Overview

```mermaid
flowchart LR
    Swarm["Public BitTorrent Swarm<br/>(TCP / uTP / DHT :6891)"]
    subgraph Fleet["Remote Low-Disk VPS Fleet (Static-PIE musl)"]
        W1["hub-1 (198.51.100.10)<br/>syphon-windowd --tls (:65225)<br/>Optional syphon-broker hub (:65226)"]
        W2["worker-1 (198.51.100.11)<br/>syphon-windowd --tls (:65225)<br/>Sparse NVMe Slot Arena"]
        W3["worker-2 (NAT / Zero-Inbound)<br/>syphon-windowd (127.0.0.1:65225)<br/>+ syphon-broker agent (outbound mux)"]
    end
    subgraph Home["Home Host / NAS"]
        Haul["syphon-haul<br/>Disjoint Lease Scheduler<br/>RAM SHA-1 + LRU DiskWriter"]
        QB["qBittorrent (Optional)<br/>Auto-Pause / Finalize Recheck / Seed"]
    end

    Swarm <-->|"16 KiB blocks & LRU seeding"| W1
    Swarm <-->|"16 KiB blocks & LRU seeding"| W2
    Swarm <-->|"16 KiB blocks & LRU seeding"| W3
    W3 -->|"Outbound TLSv1.3 mux"| W1
    W1 <-->|"Cookie-mTLS HTTP Range"| Haul
    W2 <-->|"Cookie-mTLS HTTP Range"| Haul
    Haul -->|"Verified pwrite + fdatasync"| QB
```

### Key Highlights
- **Hard NVMe Disk Cap (`1 slot == 1 piece`)**: Pull a `250 GiB` multi-file torrent across nodes with only `5 GiB` of free disk (`320` slots × `16 MiB` pieces). Evicted slots immediately punch filesystem holes (`FALLOC_FL_PUNCH_HOLE`) and drop page cache (`POSIX_FADV_DONTNEED`).
- **Tiny Memory Footprint (`~12–16 MiB` RSS)**: Pure-Rust zero-C `x86_64-unknown-linux-musl` static-PIE worker binaries run single-threaded on `400 MiB` Alpine/Debian VMs while streaming pieces in `256 KiB` chunks.
- **Zero-CA "Erlang Cookie" Mutual TLS**: One shared 256-bit secret (`SYPHON_COOKIE` / `SYPHON_TOKEN`) deterministically derives an in-memory Ed25519 Root CA via HKDF-SHA256 and signs ephemeral per-process X.509v3 leaf certificates—zero `.crt`/`.key` files on disk, zero IP SAN management, and unauthenticated scanners (`curl -k`) are rejected at the TLSv1.3 handshake.
- **Flexible Topologies**: Run **brokerless** (1 `syphon-windowd` binary per worker, zero hub SPOF), **brokered** (`syphon-broker hub` for single-URL `--broker` discovery + `syphon-broker agent` reverse outbound mux for zero-inbound NAT workers + `proxy-tcp` SSH tunneling), or over an optional **kernel WireGuard** (`wg0`) overlay (`syphon-wg-bridge` + `deploy/gen-wg-fleet.sh`).
- **End-to-End Integrity & Crash Recovery**: `syphon-haul` verifies full-piece SHA-1 digests in RAM before writing, skips BEP-47 `.pad/` files, persists progress in a coalesced atomic `StateJournal` (`syphon-haul-state.json`), steals leases away from dead/stalled workers, and coordinates safe qBittorrent pause/recheck/resume handoffs.

---

## Workspace & Crate Layout

| Path | Target | Description |
|---|---|---|
| [`crates/syphon-common`](crates/syphon-common) | lib | Shared HTTP/cluster wire structs, hardened `.torrent` / BEP-47 padding / `.fastresume` parser, and zero-CA Ed25519 mutual TLS (`cookie_tls`). |
| [`crates/syphon-windowd`](crates/syphon-windowd) | `musl` worker | Fixed-slot sparse NVMe BitTorrent worker (`--tls` cookie-mTLS, 256 KiB chunked HTTP `Range` piece server, lazy-LRU seeding ring, `active.torrent` + `accounting.json` persistence). |
| [`crates/syphon-haul`](crates/syphon-haul) | host CLI | Distributed coordinator & hauler (`inspect`, `status`, `run`, `seed`, `verify-local`), per-box async actors, work-stealing, RAM SHA-1 verification, LRU `fdatasync` writer, and qBittorrent WebUI handoff. |
| [`crates/syphon-broker`](crates/syphon-broker) | `musl` + host | Optional OTP-style cluster hub (`syphon-broker hub`), zero-inbound reverse worker uplink (`syphon-broker agent`), and allowlisted `ssh -o ProxyCommand` tunnel (`syphon-broker proxy-tcp`). |
| [`crates/syphon-wg-bridge`](crates/syphon-wg-bridge) | `musl` + host | Optional WireGuard outer-UDP-over-TCP/SOCKS5 bridge (`WGB2` mutual `HMAC-SHA256` handshake, `16 KiB` batching) keeping inner crypto inside Linux kernel `wg0`. |
| [`vendor/rqbit`](vendor/rqbit) | lib | Vendored pure-Rust `librqbit` with 7 custom sliding-window eviction, `Message::Cancel`, seeder-retention, tracker-accounting, and zero-C `musl` patches (see [`vendor/rqbit/PATCHES.md`](vendor/rqbit/PATCHES.md)). |
| [`deploy/`](deploy) | ops | Amber (`*.ab`) sources compiled to zero-bashism POSIX `#!/bin/sh` (`build-dist.sh`, `gen-wg-fleet.sh`), Alpine OpenRC (`syphon-*.initd`), Debian/Ubuntu systemd (`syphon-*.service`), and `*.example` config templates. |

---

## Building Static `musl` & Host Binaries

Ensure the `x86_64-unknown-linux-musl` target is installed (`rustup target add x86_64-unknown-linux-musl`), then build all 6 release binaries into `dist/`:

```sh
/bin/sh ./deploy/build-dist.sh
```

Produced artifacts in `dist/` (gitignored):
- `dist/syphon-windowd` — static-PIE `x86_64-unknown-linux-musl` worker daemon (copy to `/usr/local/bin/syphon-windowd` on any Linux x86_64 node)
- `dist/syphon-broker-musl` / `dist/syphon-broker` — static `musl` + host `glibc` cluster hub / agent / TCP proxy
- `dist/syphon-wg-bridge-musl` / `dist/syphon-wg-bridge` — static `musl` + host `glibc` WireGuard UDP-over-TCP bridge
- `dist/syphon-haul` — host coordinator & piece hauler CLI

*(Optional)* If editing `deploy/build-dist.ab` or `deploy/gen-wg-fleet.ab`, recompile to POSIX `sh` with [Amber](https://amber-lang.com/):

```sh
amber build --target posix --no-proc bshchk deploy/build-dist.ab deploy/build-dist.sh
amber build --target posix --no-proc bshchk deploy/gen-wg-fleet.ab deploy/gen-wg-fleet.sh
chmod 0755 deploy/build-dist.sh deploy/gen-wg-fleet.sh
```

---

## Quickstart & Deployment Topologies

> All examples below use RFC 5737 documentation IPs (`198.51.100.10`–`198.51.100.13`) and dummy node names (`hub-1`, `worker-1`, `worker-2`, `worker-3`).

### 1. Generate a Shared Cluster Secret (`cluster.env`)

Create a local environment file from [`deploy/cluster.env.example`](deploy/cluster.env.example) outside the repository (`chmod 0700 ~/.config/syphon && chmod 0600 ~/.config/syphon/cluster.env`):

```sh
mkdir -p ~/.config/syphon && chmod 0700 ~/.config/syphon
cp deploy/cluster.env.example ~/.config/syphon/cluster.env
chmod 0600 ~/.config/syphon/cluster.env
```

Edit `~/.config/syphon/cluster.env` with a fresh 256-bit secret (`openssl rand -hex 32`) and your worker endpoints:

```sh
export SYPHON_TOKEN="$(openssl rand -hex 32)"
export SYPHON_COOKIE="$SYPHON_TOKEN"

# Optional SOCKS5/HTTP proxy for syphon-haul (defaults to "none" when unset)
# export SYPHON_PROXY="socks5h://127.0.0.1:1080"

export SYPHON_BROKER="https://198.51.100.10:65226"
export SYPHON_BOXES="--box hub-1=https://198.51.100.10:65225 --box worker-1=https://198.51.100.11:65225 --box worker-2=https://198.51.100.12:65225"
```

### 2. Deploy `syphon-windowd` Workers (Alpine OpenRC or Debian/Ubuntu systemd)

- **Alpine Linux (OpenRC)**:
  - Install `dist/syphon-windowd` -> `/usr/local/bin/syphon-windowd` (`0755`)
  - Install [`deploy/syphon-windowd.initd`](deploy/syphon-windowd.initd) -> `/etc/init.d/syphon-windowd` (`0755`)
  - Copy [`deploy/syphon-windowd.confd.example`](deploy/syphon-windowd.confd.example) -> `/etc/conf.d/syphon-windowd` (`chmod 0600`), set `SYPHON_TOKEN` and `SYPHON_SLOTS`, then enable:
    ```sh
    rc-update add syphon-windowd default && rc-service syphon-windowd start
    ```
- **Debian / Ubuntu (systemd)**:
  - Install `dist/syphon-windowd` -> `/usr/local/bin/syphon-windowd` (`0755`)
  - Install [`deploy/syphon-windowd.service`](deploy/syphon-windowd.service) -> `/etc/systemd/system/syphon-windowd.service`
  - Copy [`deploy/syphon-windowd.default.example`](deploy/syphon-windowd.default.example) -> `/etc/default/syphon-windowd` (`chmod 0600`), set `SYPHON_TOKEN` and `SYPHON_SLOTS`, then enable:
    ```sh
    systemctl daemon-reload && systemctl enable --now syphon-windowd
    ```

*(Both service templates export `SYPHON_TOKEN` / `SYPHON_COOKIE` via the service environment so secrets never appear in `ps aux`.)*

### 3. Topology A: Brokerless Direct Cookie-mTLS

Poll fleet health, slot occupancy, and optional unified home qBittorrent + fleet upload ratio:

```sh
. ~/.config/syphon/cluster.env

./dist/syphon-haul status $SYPHON_BOXES
# Optional: pass --proxy socks5h://127.0.0.1:1080 (or export SYPHON_PROXY) to route via SOCKS5,
# and --qb-url http://127.0.0.1:8080 to display the combined home + fleet ratio ledger.
```

Run a distributed haul with automatic home qBittorrent pause, `.!qB` path resolution, durable resume journal, final force-recheck, and post-check resume:

```sh
./dist/syphon-haul run \
  --torrent /path/to/payload.torrent \
  --dest /srv/downloads \
  --state syphon-haul-state.json \
  $SYPHON_BOXES \
  --qb-url http://127.0.0.1:8080 \
  --finalize-qb --resume-qb
```

### 4. Topology B (Optional): `syphon-broker` Cluster Hub & Zero-Inbound Reverse Agents

Use `syphon-broker` (see [`deploy/syphon-broker.confd.example`](deploy/syphon-broker.confd.example), [`deploy/syphon-broker.initd`](deploy/syphon-broker.initd), [`deploy/syphon-broker.service`](deploy/syphon-broker.service)) for single-flag `--broker` discovery or to connect inbound-blocked/NAT workers that keep `syphon-windowd` bound strictly to `127.0.0.1:65225`:

```sh
# 1. On hub-1 (198.51.100.10:65226), supervise local loopback + direct workers and accept agent uplinks:
SYPHON_COOKIE="$SYPHON_TOKEN" syphon-broker hub \
  --listen 0.0.0.0:65226 \
  --peer hub-1=http://127.0.0.1:65225 \
  --peer worker-1=https://198.51.100.11:65225

# 2. On inbound-restricted worker-2 (syphon-windowd listening on 127.0.0.1:65225 only):
SYPHON_COOKIE="$SYPHON_TOKEN" syphon-broker agent \
  --hub 198.51.100.10:65226 \
  --name worker-2 \
  --local http://127.0.0.1:65225 \
  --tcp-allow ssh=127.0.0.1:22

# 3. On home workstation — single-URL discovery, haul, and optional mTLS SSH ProxyCommand:
. ~/.config/syphon/cluster.env
./dist/syphon-haul status --broker "$SYPHON_BROKER"
./dist/syphon-haul run --torrent /path/to/payload.torrent --dest /srv/downloads --broker "$SYPHON_BROKER"

ssh -o ProxyCommand='syphon-broker proxy-tcp --hub 198.51.100.10:65226 --node worker-2 --target ssh' root@worker-2
```

### 5. Topology C (Optional): Kernel WireGuard Overlay (`gen-wg-fleet.sh` + `syphon-wg-bridge`)

Generate per-node WireGuard keys, per-link `PresharedKey`s, `1420` MTU VM configs, and a `1320` MTU `home` config (with fail-closed `metric 9999` blackhole fallback route) into gitignored `deploy/wg-out/` (`0700`/`0600`):

```sh
HUB1_PUB_IP=198.51.100.10 \
WORKER1_PUB_IP=198.51.100.11 \
WORKER2_PUB_IP=198.51.100.12 \
/bin/sh ./deploy/gen-wg-fleet.sh
```

### 6. Post-Haul Swarm Seeding & NVMe Slot Purge

```sh
# Assign disjoint swarm-seeding windows across the fleet (0 home relay bytes):
./dist/syphon-haul seed --torrent /path/to/payload.torrent --broker "$SYPHON_BROKER"

# Cancel active + queued leases and hole-punch all NVMe slots (include_active=true):
./dist/syphon-haul seed --purge --broker "$SYPHON_BROKER"
```

---

## Verification & CI Suite

```sh
cargo fmt -p syphon-common -p syphon-windowd -p syphon-haul -p syphon-broker -p syphon-wg-bridge -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --lib --bins --tests
cargo check -p syphon-windowd -p syphon-broker -p syphon-wg-bridge --target x86_64-unknown-linux-musl
for f in deploy/*.initd deploy/*.sh; do sh -n "$f"; done
shellcheck -s sh deploy/*.sh
```

---

## License

Licensed under the **Apache License, Version 2.0** ([`LICENSE`](LICENSE)). Includes modified [`librqbit`](https://github.com/ikatson/rqbit) components under Apache-2.0; see [`NOTICE`](NOTICE) and [`vendor/rqbit/PATCHES.md`](vendor/rqbit/PATCHES.md) for attribution and patch details.
