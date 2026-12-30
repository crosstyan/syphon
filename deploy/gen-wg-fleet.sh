#!/usr/bin/env bash
# Generate Unified WireGuard (wg0, 10.99.0.0/24, MTU 1420) keypairs and configs
# for legacy-hub (.1), hub-1 (.2), worker-1 (.3), worker-2 (.4), worker-3 (.5), and home (.10).
#
# Environment overrides:
#   OUT_DIR=./deploy/wg-out           Output directory (gitignored, chmod 0700)
#   WG_PORT=51820                     WireGuard UDP listen port
#   RELAY_VIA_HUB1="worker-1 worker-2"      Space/comma-separated spokes relayed via hub-1 (.2);
#                                     pass "" or "none" for all spokes direct to legacy-hub.
#                                     (Legacy RELAY_WORKER1_VIA_HUB1=0|1 honored if unset.)
#   LEGACY_HUB_PUB_IP=203.0.113.99
#   HUB1_PUB_IP=198.51.100.10
set -euo pipefail

if ! command -v wg >/dev/null 2>&1; then
  echo "error: 'wg' (wireguard-tools) is required on PATH" >&2
  exit 1
fi

OUT_DIR="${OUT_DIR:-./deploy/wg-out}"
WG_PORT="${WG_PORT:-51820}"
LEGACY_HUB_PUB_IP="${LEGACY_HUB_PUB_IP:-203.0.113.99}"
HUB1_PUB_IP="${HUB1_PUB_IP:-198.51.100.10}"

if [[ -z "${RELAY_VIA_HUB1+x}" ]]; then
  if [[ "${RELAY_WORKER1_VIA_HUB1:-}" == "0" ]]; then
    RELAY_VIA_HUB1=""
  elif [[ "${RELAY_WORKER1_VIA_HUB1:-}" == "1" ]]; then
    RELAY_VIA_HUB1="worker-1"
  else
    RELAY_VIA_HUB1="worker-1 worker-2"
  fi
fi

SPOKE_ORDER=(worker-1 worker-2 worker-3)
declare -A SPOKE_WG_IP=(
  [worker-1]="10.99.0.3"
  [worker-2]="10.99.0.4"
  [worker-3]="10.99.0.5"
)
declare -A SPOKE_PUB_IP=(
  [worker-1]="198.51.100.11"
  [worker-2]="198.51.100.12"
  [worker-3]="198.51.100.13"
)

declare -A IS_RELAYED=()
RELAYED_LIST=()
NORMALIZED_RELAY="${RELAY_VIA_HUB1//,/ }"
for tok in $NORMALIZED_RELAY; do
  [[ "$tok" == "none" ]] && continue
  if [[ -z "${SPOKE_WG_IP[$tok]+x}" ]]; then
    echo "error: invalid RELAY_VIA_HUB1 target '$tok' (allowed spokes: ${SPOKE_ORDER[*]})" >&2
    exit 1
  fi
  if [[ -n "${IS_RELAYED[$tok]+x}" ]]; then
    echo "error: duplicate RELAY_VIA_HUB1 target '$tok'" >&2
    exit 1
  fi
  IS_RELAYED[$tok]=1
  RELAYED_LIST+=("$tok")
done

RELAY_SUMMARY="${RELAYED_LIST[*]:-none}"

umask 077
mkdir -p "$OUT_DIR/keys" "$OUT_DIR/conf"
chmod 700 "$OUT_DIR" "$OUT_DIR/keys" "$OUT_DIR/conf"

NODES=(legacy-hub hub-1 worker-1 worker-2 worker-3 home)

# Idempotently generate keypairs (strictly reuse existing keys if OUT_DIR already populated).
for n in "${NODES[@]}"; do
  if [[ ! -f "$OUT_DIR/keys/$n.key" ]]; then
    wg genkey > "$OUT_DIR/keys/$n.key"
    chmod 600 "$OUT_DIR/keys/$n.key"
  fi
  wg pubkey < "$OUT_DIR/keys/$n.key" > "$OUT_DIR/keys/$n.pub"
  chmod 600 "$OUT_DIR/keys/$n.pub"
done

priv() { cat "$OUT_DIR/keys/$1.key"; }
pub()  { cat "$OUT_DIR/keys/$1.pub"; }

# ---------------------------------------------------------------------------
# 1. legacy-hub (10.99.0.1/24) — Primary WireGuard Hub
# ---------------------------------------------------------------------------
HUB1_ALLOWED_ON_LEGACY_HUB="10.99.0.2/32"
for spoke in "${RELAYED_LIST[@]}"; do
  HUB1_ALLOWED_ON_LEGACY_HUB+=", ${SPOKE_WG_IP[$spoke]}/32"
done

cat > "$OUT_DIR/conf/legacy-hub-wg0.conf" <<EOF
# legacy-hub hub (10.99.0.1/24) — RELAY_VIA_HUB1="${RELAY_SUMMARY}"
# Ensure sysctl: net.ipv4.ip_forward = 1
# Ensure nftables allows:
#   chain input:   udp dport ${WG_PORT} ip saddr { 198.51.100.10, 198.51.100.11, 198.51.100.12, 198.51.100.13 } accept
#   chain input:   iifname "wg0" accept
#   chain forward: iifname "wg0" oifname "wg0" accept
[Interface]
Address = 10.99.0.1/24
ListenPort = ${WG_PORT}
MTU = 1420
PrivateKey = $(priv legacy-hub)

# home (via local bt-wg-bridge server 127.0.0.1:51821 -> 127.0.0.1:${WG_PORT})
[Peer]
PublicKey = $(pub home)
AllowedIPs = 10.99.0.10/32

# hub-1 (198.51.100.10)
[Peer]
PublicKey = $(pub hub-1)
AllowedIPs = ${HUB1_ALLOWED_ON_LEGACY_HUB}
EOF

for spoke in "${SPOKE_ORDER[@]}"; do
  if [[ -z "${IS_RELAYED[$spoke]+x}" ]]; then
    cat >> "$OUT_DIR/conf/legacy-hub-wg0.conf" <<EOF

# ${spoke} (${SPOKE_PUB_IP[$spoke]})
[Peer]
PublicKey = $(pub "$spoke")
AllowedIPs = ${SPOKE_WG_IP[$spoke]}/32
EOF
  fi
done

# ---------------------------------------------------------------------------
# 2. hub-1 (10.99.0.2/24) — Spoke (and sub-relay for RELAY_VIA_HUB1 spokes)
# ---------------------------------------------------------------------------
{
  echo "# hub-1 (10.99.0.2/24) — RELAY_VIA_HUB1=\"${RELAY_SUMMARY}\""
  if [[ ${#RELAYED_LIST[@]} -gt 0 ]]; then
    echo "# Ensure sysctl: net.ipv4.ip_forward = 1"
  fi
  echo "[Interface]"
  echo "Address = 10.99.0.2/24"
  if [[ ${#RELAYED_LIST[@]} -gt 0 ]]; then
    echo "ListenPort = ${WG_PORT}"
  fi
  echo "MTU = 1420"
  echo "PrivateKey = $(priv hub-1)"
  echo ""
  echo "# legacy-hub hub (${LEGACY_HUB_PUB_IP})"
  echo "[Peer]"
  echo "PublicKey = $(pub legacy-hub)"
  echo "Endpoint = ${LEGACY_HUB_PUB_IP}:${WG_PORT}"
  echo "AllowedIPs = 10.99.0.0/24"
  echo "PersistentKeepalive = 25"
  for spoke in "${RELAYED_LIST[@]}"; do
    echo ""
    echo "# ${spoke} (${SPOKE_PUB_IP[$spoke]}) spoke relayed via hub-1"
    echo "[Peer]"
    echo "PublicKey = $(pub "$spoke")"
    echo "AllowedIPs = ${SPOKE_WG_IP[$spoke]}/32"
  done
} > "$OUT_DIR/conf/hub-1-wg0.conf"

# ---------------------------------------------------------------------------
# 3. Spokes (worker-1, worker-2, worker-3) — Direct to legacy-hub OR relayed via hub-1
# ---------------------------------------------------------------------------
for spoke in "${SPOKE_ORDER[@]}"; do
  if [[ -n "${IS_RELAYED[$spoke]+x}" ]]; then
    PEER_NAME="hub-1"
    PEER_PUB="$(pub hub-1)"
    PEER_EP="${HUB1_PUB_IP}:${WG_PORT}"
  else
    PEER_NAME="legacy-hub"
    PEER_PUB="$(pub legacy-hub)"
    PEER_EP="${LEGACY_HUB_PUB_IP}:${WG_PORT}"
  fi

  cat > "$OUT_DIR/conf/${spoke}-wg0.conf" <<EOF
# ${spoke} (${SPOKE_WG_IP[$spoke]}/24) -> peered with ${PEER_NAME} (${PEER_EP})
[Interface]
Address = ${SPOKE_WG_IP[$spoke]}/24
MTU = 1420
PrivateKey = $(priv "$spoke")

[Peer]
PublicKey = ${PEER_PUB}
Endpoint = ${PEER_EP}
AllowedIPs = 10.99.0.0/24
PersistentKeepalive = 25
EOF
done

# ---------------------------------------------------------------------------
# 4. home (10.99.0.10/24) — Strictly 10.99.0.0/24 via bt-wg-bridge client
# ---------------------------------------------------------------------------
cat > "$OUT_DIR/conf/home-wg0.conf" <<EOF
# home (10.99.0.10/24) -> local bt-wg-bridge client (127.0.0.1:${WG_PORT}) -> socks-proxy :1080 -> legacy-hub
# AllowedIPs is strictly 10.99.0.0/24 so host default route, socks-proxy, and local namespaces are untouched.
[Interface]
Address = 10.99.0.10/24
MTU = 1420
PrivateKey = $(priv home)

[Peer]
PublicKey = $(pub legacy-hub)
Endpoint = 127.0.0.1:${WG_PORT}
AllowedIPs = 10.99.0.0/24
PersistentKeepalive = 25
EOF

chmod 600 "$OUT_DIR/conf/"*.conf
echo "Generated Unified WireGuard fleet configs in $OUT_DIR/conf (RELAY_VIA_HUB1=\"${RELAY_SUMMARY}\"):"
ls -la "$OUT_DIR/conf"
