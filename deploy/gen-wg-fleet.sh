#!/bin/sh
# Written in [Amber](https://amber-lang.com/)
# version: nightly-2-g3fb745d

# POSIX sh dense array runtime for Amber (`--target ash|sh|dash|posix`).
# Representation:
#   - `<arr>` holds the integer element count N (`0`, `1`, ...).
#   - `<arr>__<i>_e` holds element `i` for `0 <= i < N` (provably disjoint from `<var>_<global_id>`).
#   - All operations iterate numerically without word-splitting, remaining 100% immune to `IFS`.

# shellcheck disable=SC2329
__amber_array_init() {
    __ai_dst=$1
    shift
    __ai_idx=0
    for __ai_val in "$@"; do
        eval "${__ai_dst}__${__ai_idx}_e=\$__ai_val"
        __ai_idx=$(( __ai_idx + 1 ))
    done
    eval "${__ai_dst}=\$__ai_idx"
}

# shellcheck disable=SC2329
__amber_array_from_args() {
    __amber_array_init "$@"
}

# shellcheck disable=SC2329
__amber_array_len() {
    eval "${1}=\${${2}:-0}"
}

# shellcheck disable=SC2329
__amber_array_push() {
    __ap_dst=$1
    __ap_val=$2
    __ap_len=0
    eval "__ap_len=\${${__ap_dst}:-0}"
    eval "${__ap_dst}__${__ap_len}_e=\$__ap_val; ${__ap_dst}=$(( __ap_len + 1 ))"
}

# shellcheck disable=SC2329
__amber_array_copy() {
    __ac_dst=$1
    __ac_src=$2
    if [ "$__ac_dst" = "$__ac_src" ]; then
        return 0
    fi
    __ac_len=0
    eval "__ac_len=\${${__ac_src}:-0}"
    __ac_idx=0
    while [ "$__ac_idx" -lt "$__ac_len" ]; do
        eval "${__ac_dst}__${__ac_idx}_e=\${${__ac_src}__${__ac_idx}_e-}"
        __ac_idx=$(( __ac_idx + 1 ))
    done
    eval "${__ac_dst}=\$__ac_len"
}

# shellcheck disable=SC2329
__amber_array_append() {
    __aa_dst=$1
    __aa_src=$2
    __aa_dlen=0
    __aa_slen=0
    eval "__aa_dlen=\${${__aa_dst}:-0}; __aa_slen=\${${__aa_src}:-0}"
    __aa_i=0
    while [ "$__aa_i" -lt "$__aa_slen" ]; do
        __aa_slot=$(( __aa_dlen + __aa_i ))
        eval "${__aa_dst}__${__aa_slot}_e=\${${__aa_src}__${__aa_i}_e-}"
        __aa_i=$(( __aa_i + 1 ))
    done
    eval "${__aa_dst}=$(( __aa_dlen + __aa_slen ))"
}

# shellcheck disable=SC2329
__amber_array_get() {
    __ag_out=$1
    __ag_arr=$2
    __ag_idx=$3
    __ag_loc=${4:-unknown}
    __ag_len=0
    eval "__ag_len=\${${__ag_arr}:-0}"
    if [ "$__ag_idx" -lt 0 ]; then
        __ag_idx=$(( __ag_len + __ag_idx ))
    fi
    if [ "$__ag_idx" -lt 0 ] || [ "$__ag_idx" -ge "$__ag_len" ]; then
        printf 'Index out of bounds (at %s)\n' "$__ag_loc" >&2
        exit 1
    fi
    eval "${__ag_out}=\${${__ag_arr}__${__ag_idx}_e-}"
}

# shellcheck disable=SC2329
__amber_array_set() {
    __as_arr=$1
    __as_idx=$2
    __as_val=$3
    __as_len=0
    eval "__as_len=\${${__as_arr}:-0}"
    if [ "$__as_idx" -lt 0 ]; then
        __as_idx=$(( __as_len + __as_idx ))
    fi
    if [ "$__as_idx" -lt 0 ]; then
        printf 'Index out of bounds\n' >&2
        exit 1
    fi
    if [ "$__as_idx" -ge "$__as_len" ]; then
        __as_i=$__as_len
        while [ "$__as_i" -lt "$__as_idx" ]; do
            eval "${__as_arr}__${__as_i}_e=''"
            __as_i=$(( __as_i + 1 ))
        done
        eval "${__as_arr}=$(( __as_idx + 1 ))"
    fi
    eval "${__as_arr}__${__as_idx}_e=\$__as_val"
}

# shellcheck disable=SC2329
__amber_array_slice() {
    __asl_dst=$1
    __asl_src=$2
    __asl_off=$3
    __asl_cnt=$4
    if [ "$__asl_dst" = "$__asl_src" ]; then
        __amber_array_copy __asl_tmp "$__asl_src"
        __asl_src=__asl_tmp
    fi
    __asl_len=0
    eval "__asl_len=\${${__asl_src}:-0}"
    if [ "$__asl_off" -lt 0 ]; then
        __asl_cnt=$(( __asl_cnt + __asl_off ))
        __asl_off=0
    fi
    __asl_idx=0
    if [ "$__asl_cnt" -gt 0 ] && [ "$__asl_off" -lt "$__asl_len" ]; then
        __asl_pos=$__asl_off
        __asl_end=$(( __asl_off + __asl_cnt ))
        if [ "$__asl_end" -gt "$__asl_len" ]; then
            __asl_end=$__asl_len
        fi
        while [ "$__asl_pos" -lt "$__asl_end" ]; do
            eval "${__asl_dst}__${__asl_idx}_e=\${${__asl_src}__${__asl_pos}_e-}"
            __asl_idx=$(( __asl_idx + 1 ))
            __asl_pos=$(( __asl_pos + 1 ))
        done
    fi
    eval "${__asl_dst}=\$__asl_idx"
}

# shellcheck disable=SC2329
__amber_array_str() {
    __ast_out=$1
    __ast_arr=$2
    __ast_len=0
    __ast_v=""
    eval "__ast_len=\${${__ast_arr}:-0}"
    __ast_res=""
    __ast_i=0
    while [ "$__ast_i" -lt "$__ast_len" ]; do
        eval "__ast_v=\${${__ast_arr}__${__ast_i}_e-}"
        if [ "$__ast_i" -eq 0 ]; then
            __ast_res=$__ast_v
        else
            __ast_res="${__ast_res} ${__ast_v}"
        fi
        __ast_i=$(( __ast_i + 1 ))
    done
    eval "${__ast_out}=\$__ast_res"
}

# shellcheck disable=SC2329
__amber_array_qargs() {
    __aq_out=$1
    __aq_arr=$2
    __aq_len=0
    eval "__aq_len=\${${__aq_arr}:-0}"
    __aq_res=""
    __aq_i=0
    while [ "$__aq_i" -lt "$__aq_len" ]; do
        __aq_tok="\"\${${__aq_arr}__${__aq_i}_e-}\""
        __aq_res="${__aq_res:+${__aq_res} }${__aq_tok}"
        __aq_i=$(( __aq_i + 1 ))
    done
    eval "${__aq_out}=\$__aq_res"
}
# array_find(array: [Text], value: Text)
array_find__0_v0() {
    __amber_array_copy "array_43" "${1}"
    : "${array_43-}"
    value_44="${2}"
    __ak_0=0
    : "${__ak_0-}"
    eval "__ak_0=\${array_43:-0}"
    __k_0=0
    : "${__k_0-}"
    element_45=""
    index_46=-1
    while [ "${__k_0}" -lt "${__ak_0}" ]; do
        index_46=$(( index_46 + 1 ))
        eval "element_45=\${array_43__${__k_0}_e-}"
        __k_0=$(( __k_0 + 1 ))
        if [ "${value_44}" = "${element_45}" ]; then
            ret_array_find__0_v0="${index_46}"
            return 0
        fi
    done
    ret_array_find__0_v0=-1
    return 0
}

# array_contains(array: [Text], value: Text)
array_contains__2_v0() {
    __amber_array_copy "array_41" "${1}"
    : "${array_41-}"
    value_42="${2}"
    array_find__0_v0 "array_41" "${value_42}"
    result_47="${ret_array_find__0_v0}"
    ret_array_contains__2_v0="$(( result_47 >= 0 ))"
    return 0
}

# replace(source: Text, search: Text, replace: Text)
replace__13_v0() {
    source_52="${1}"
    : "${source_52-}"
    search_53="${2}"
    : "${search_53-}"
    replace_54="${3}"
    : "${replace_54-}"
    # Here we use a command to avoid #646
    result_55=""
    __rep=$(awk 'BEGIN { s = ARGV[1]; p = ARGV[2]; r = ARGV[3]; if (p == "") { printf "%sX", s; exit 0 } out = ""; while ((i = index(s, p)) > 0) { out = out substr(s, 1, i - 1) r; s = substr(s, i + length(p)) } printf "%sX", out s }' "$source_52" "$search_53" "$replace_54"); result_55=${__rep%X} && __status=0 || __status=$?
    ret_replace__13_v0="${result_55}"
    return 0
}

# split(text: Text, delimiter: Text)
split__17_v0() {
    text_66="${1}"
    : "${text_66-}"
    delimiter_67="${2}"
    : "${delimiter_67-}"
    __amber_array_init "result_68"
    # zsh uses -A for array, bash uses -a, ksh is VERY bad at splitting anything
        if [ -n "$text_66" ]; then if [ -z "$delimiter_67" ]; then __amber_array_push "result_68" "$text_66"; elif [ "$delimiter_67" = " " ]; then __sp_rem=$text_66; while [ -n "$__sp_rem" ]; do __sp_rem=${__sp_rem#"${__sp_rem%%[! ]*}"}; [ -n "$__sp_rem" ] || break; case "$__sp_rem" in *" "*) __sp_part=${__sp_rem%%" "*}; __amber_array_push "result_68" "$__sp_part"; __sp_rem=${__sp_rem#*" "} ;; *) __amber_array_push "result_68" "$__sp_rem"; break ;; esac; done; else __sp_rem=$text_66; while :; do case "$__sp_rem" in *"$delimiter_67"*) __sp_part=${__sp_rem%%"$delimiter_67"*}; __amber_array_push "result_68" "$__sp_part"; __sp_rem=${__sp_rem#*"$delimiter_67"}; [ -n "$__sp_rem" ] || break ;; *) __amber_array_push "result_68" "$__sp_rem"; break ;; esac; done; fi; fi && __status=0 || __status=$?
    __amber_array_copy "ret_split__17_v0" "result_68"
    return 0
}

# split_words(text: Text)
split_words__19_v0() {
    text_65="${1}"
    split__17_v0 "${text_65}" " "
    __amber_array_copy "ret_split_words__19_v0" "ret_split__17_v0"
    return 0
}

# trim(text: Text)
trim__23_v0() {
    text_131="${1}"
    : "${text_131-}"
    result_132=""
    result_132="${text_131#"${text_131%%[![:space:]]*}"}" && __status=0 || __status=$?
    result_132="${result_132%"${result_132##*[![:space:]]}"}" && __status=0 || __status=$?
    ret_trim__23_v0="${result_132}"
    return 0
}

# dir_exists(path: Text)
dir_exists__50_v0() {
    path_79="${1}"
    [ -d "${path_79}" ] && __status=0 || __status=$?
    ret_dir_exists__50_v0="$(( __status == 0 ))"
    return 0
}

# file_exists(path: Text)
file_exists__51_v0() {
    path_101="${1}"
    [ -f "${path_101}" ] && __status=0 || __status=$?
    ret_file_exists__51_v0="$(( __status == 0 ))"
    return 0
}

# file_read(path: Text)
file_read__52_v0() {
    path_130="${1}"
    command_2="$(cat "${path_130}")"
    __status=$?
    if [ "${__status}" != 0 ]; then
        ret_file_read__52_v0=''
        return "${__status}"
    fi
    ret_file_read__52_v0="${command_2}"
    return 0
}

# file_write(path: Text, content: Text)
file_write__53_v0() {
    path_172="${1}"
    content_173="${2}"
    printf '%s
' "${content_173}" > "${path_172}" && __status=0 || __status=$?
    if [ "${__status}" != 0 ]; then
        return "${__status}"
    fi
    ret_file_write__53_v0="${content_173}"
    : "${ret_file_write__53_v0-}"
    return 0
}

# dir_create(path: Text)
dir_create__56_v0() {
    path_78="${1}"
    dir_exists__50_v0 "${path_78}"
    ret_dir_exists__50_v0__92_12="${ret_dir_exists__50_v0}"
    if [ "$(( ! ret_dir_exists__50_v0__92_12 ))" -ne 0 ]; then
        mkdir -p "${path_78}" && __status=0 || __status=$?
        if [ "${__status}" != 0 ]; then
            return "${__status}"
        fi
    fi
}

# file_chmod(path: Text, mode: Text)
file_chmod__60_v0() {
    path_102="${1}"
    mode_103="${2}"
    file_exists__51_v0 "${path_102}"
    ret_file_exists__51_v0__177_8="${ret_file_exists__51_v0}"
    if [ "${ret_file_exists__51_v0__177_8}" != 0 ]; then
        chmod "${mode_103}" "${path_102}" && __status=0 || __status=$?
        if [ "${__status}" != 0 ]; then
            return "${__status}"
        fi
        ret_file_chmod__60_v0=''
        : "${ret_file_chmod__60_v0-}"
        return 0
    fi
    echo "The file ${path_102} doesn't exist"'!'""
    return 1
}

# env_var_get(name: Text)
env_var_get__69_v0() {
    name_16="${1}"
    : "${name_16-}"
        command_5="$(case "$name_16" in ""|[!A-Za-z_]*|*[![:alnum:]_]*) exit 1 ;; *) eval "[ \"\${$name_16+x}\" = x ] && printf '%s
' \"\${$name_16-}\"" ;; esac)"
        __status=$?
        if [ "${__status}" != 0 ]; then
            ret_env_var_get__69_v0=''
            return "${__status}"
        fi
        ret_env_var_get__69_v0="${command_5}"
        return 0
}

# is_command(command: Text)
is_command__73_v0() {
    command_6="${1}"
    __ic_p=$(command -v "${command_6}" 2>/dev/null) && [ -n "$__ic_p" ] && { [ -x "$__ic_p" ] || case "$__ic_p" in */*) false ;; *) true ;; esac; } && __status=0 || __status=$?
    if [ "${__status}" != 0 ]; then
        ret_is_command__73_v0=0
        return 0
    fi
    ret_is_command__73_v0=1
    return 0
}

# Generate Unified WireGuard (wg0, 10.99.0.0/24) keypairs, per-link PresharedKeys,
# and node configs for the unified-wg fleet:
# hub-1 (.2), worker-1 (.3), worker-2 (.4), worker-3 (.5), worker-4 (.6), and home (.10).
# 
# Compile to zero-bashism POSIX sh with:
# amber build --target posix --no-proc bshchk deploy/gen-wg-fleet.ab deploy/gen-wg-fleet.sh
# 
# Environment overrides:
# OUT_DIR=./deploy/wg-out       Output directory (gitignored, chmod 0700)
# WG_PORT=51820                 WireGuard UDP listen port
# HUB_NODE=hub-1               Primary WG hub (hub-1 | worker-4 | worker-1 | worker-2 | worker-3)
# RELAY_VIA_HUB1=""           Optional space/comma-separated spokes relayed via hub-1
# when HUB_NODE != hub-1 (e.g. "worker-1 worker-2")
# VM_MTU=1420                   MTU on VM-to-VM UDP WireGuard interfaces
# HOME_MTU=1320                 MTU on home wg0 (1320 + 32 WG + 2 frame = 1354 B fits 1 TCP MSS)
# HOME_VIA_BRIDGE=1             1: home peers via local bt-wg-bridge (127.0.0.1:WG_PORT);
# 0: home peers directly to HUB_PUB_IP:WG_PORT
# HUB1_PUB_IP=198.51.100.10
# WORKER1_PUB_IP=198.51.100.11
# WORKER2_PUB_IP=198.51.100.12
# WORKER3_PUB_IP=198.51.100.13
# WORKER4_PUB_IP=203.0.113.14
# env_or(name: Text, fallback: Text)
env_or__108_v0() {
    name_14="${1}"
    fallback_15="${2}"
    env_var_get__69_v0 "${name_14}"
    __status=$?
    ret_env_var_get__69_v0__30_17="${ret_env_var_get__69_v0}"
    if [ "${__status}" != 0 ]; then
        ret_env_or__108_v0="${fallback_15}"
        return 0
    fi
    val_17="${ret_env_var_get__69_v0__30_17}"
    if [ "${val_17}" = "" ]; then
        ret_env_or__108_v0="${fallback_15}"
        return 0
    fi
    ret_env_or__108_v0="${val_17}"
    return 0
}

# die(msg: Text)
die__109_v0() {
    msg_8="${1}"
    printf '%s
' "error: ${msg_8}" >&2 && __status=0 || __status=$?
    exit 1
}

# vm_wg_ip(node: Text)
vm_wg_ip__110_v0() {
    node_105="${1}"
    if [ "${node_105}" = "hub-1" ]; then
        ret_vm_wg_ip__110_v0="10.99.0.2"
        return 0
    elif [ "${node_105}" = "worker-1" ]; then
        ret_vm_wg_ip__110_v0="10.99.0.3"
        return 0
    elif [ "${node_105}" = "worker-2" ]; then
        ret_vm_wg_ip__110_v0="10.99.0.4"
        return 0
    elif [ "${node_105}" = "worker-3" ]; then
        ret_vm_wg_ip__110_v0="10.99.0.5"
        return 0
    elif [ "${node_105}" = "worker-4" ]; then
        ret_vm_wg_ip__110_v0="10.99.0.6"
        return 0
    else
        ret_vm_wg_ip__110_v0=""
        return 0
    fi
}

# vm_pub_ip(node: Text, hub1_ip: Text, worker1_ip: Text, worker2_ip: Text, worker3_ip: Text, worker4_ip: Text)
vm_pub_ip__111_v0() {
    node_113="${1}"
    hub1_ip_114="${2}"
    worker1_ip_115="${3}"
    worker2_ip_116="${4}"
    worker3_ip_117="${5}"
    worker4_ip_118="${6}"
    if [ "${node_113}" = "hub-1" ]; then
        ret_vm_pub_ip__111_v0="${hub1_ip_114}"
        return 0
    elif [ "${node_113}" = "worker-1" ]; then
        ret_vm_pub_ip__111_v0="${worker1_ip_115}"
        return 0
    elif [ "${node_113}" = "worker-2" ]; then
        ret_vm_pub_ip__111_v0="${worker2_ip_116}"
        return 0
    elif [ "${node_113}" = "worker-3" ]; then
        ret_vm_pub_ip__111_v0="${worker3_ip_117}"
        return 0
    elif [ "${node_113}" = "worker-4" ]; then
        ret_vm_pub_ip__111_v0="${worker4_ip_118}"
        return 0
    else
        ret_vm_pub_ip__111_v0=""
        return 0
    fi
}

# ensure_keypair(keys_dir: Text, node: Text)
ensure_keypair__112_v0() {
    keys_dir_97="${1}"
    node_98="${2}"
    key_path_99="${keys_dir_97}/${node_98}.key"
    pub_path_100="${keys_dir_97}/${node_98}.pub"
    file_exists__51_v0 "${key_path_99}"
    ret_file_exists__51_v0__76_12="${ret_file_exists__51_v0}"
    if [ "$(( ! ret_file_exists__51_v0__76_12 ))" -ne 0 ]; then
        wg genkey > "${key_path_99}" && __status=0 || __status=$?
        if [ "${__status}" != 0 ]; then
            return "${__status}"
        fi
        file_chmod__60_v0 "${key_path_99}" "0600"
        __status=$?
        if [ "${__status}" != 0 ]; then
            return "${__status}"
        fi
    fi
    wg pubkey < "${key_path_99}" > "${pub_path_100}" && __status=0 || __status=$?
    if [ "${__status}" != 0 ]; then
        return "${__status}"
    fi
    file_chmod__60_v0 "${pub_path_100}" "0600"
    __status=$?
    if [ "${__status}" != 0 ]; then
        return "${__status}"
    fi
}

# read_priv(keys_dir: Text, node: Text)
read_priv__113_v0() {
    keys_dir_128="${1}"
    node_129="${2}"
    file_read__52_v0 "${keys_dir_128}/${node_129}.key"
    __status=$?
    ret_file_read__52_v0__85_17="${ret_file_read__52_v0}"
    if [ "${__status}" != 0 ]; then
        ret_read_priv__113_v0=''
        return "${__status}"
    fi
    trim__23_v0 "${ret_file_read__52_v0__85_17}"
    ret_read_priv__113_v0="${ret_trim__23_v0}"
    return 0
}

# read_pub(keys_dir: Text, node: Text)
read_pub__114_v0() {
    keys_dir_136="${1}"
    node_137="${2}"
    file_read__52_v0 "${keys_dir_136}/${node_137}.pub"
    __status=$?
    ret_file_read__52_v0__89_17="${ret_file_read__52_v0}"
    if [ "${__status}" != 0 ]; then
        ret_read_pub__114_v0=''
        return "${__status}"
    fi
    trim__23_v0 "${ret_file_read__52_v0__89_17}"
    ret_read_pub__114_v0="${ret_trim__23_v0}"
    return 0
}

# ensure_psk(keys_dir: Text, a: Text, b: Text)
ensure_psk__115_v0() {
    keys_dir_153="${1}"
    a_154="${2}"
    b_155="${3}"
    left_comp_6="${a_154}"
    right_comp_7="${b_155}"
    if awk 'BEGIN { exit !((ARGV[1] "") < (ARGV[2] "")) }' "${left_comp_6}" "${right_comp_7}"; then
        ternary_8="${a_154}-${b_155}"
    else
        ternary_8="${b_155}-${a_154}"
    fi
    pair_156="${ternary_8}"
    psk_path_157="${keys_dir_153}/psk-${pair_156}.psk"
    file_exists__51_v0 "${psk_path_157}"
    ret_file_exists__51_v0__95_12="${ret_file_exists__51_v0}"
    if [ "$(( ! ret_file_exists__51_v0__95_12 ))" -ne 0 ]; then
        wg genpsk > "${psk_path_157}" && __status=0 || __status=$?
        if [ "${__status}" != 0 ]; then
            return "${__status}"
        fi
        file_chmod__60_v0 "${psk_path_157}" "0600"
        __status=$?
        if [ "${__status}" != 0 ]; then
            return "${__status}"
        fi
    fi
    file_read__52_v0 "${psk_path_157}"
    __status=$?
    ret_file_read__52_v0__99_17="${ret_file_read__52_v0}"
    if [ "${__status}" != 0 ]; then
        ret_ensure_psk__115_v0=''
        return "${__status}"
    fi
    trim__23_v0 "${ret_file_read__52_v0__99_17}"
    ret_ensure_psk__115_v0="${ret_trim__23_v0}"
    return 0
}

# append_csv(existing: Text, item: Text)
append_csv__116_v0() {
    existing_145="${1}"
    item_146="${2}"
    if [ "${existing_145}" = "" ]; then
        ret_append_csv__116_v0="${item_146}"
        return 0
    fi
    ret_append_csv__116_v0="${existing_145}, ${item_146}"
    return 0
}

is_command__73_v0 "wg"
ret_is_command__73_v0__110_12="${ret_is_command__73_v0}"
if [ "$(( ! ret_is_command__73_v0__110_12 ))" -ne 0 ]; then
    die__109_v0 "'wg' (wireguard-tools) is required on PATH"
fi
env_or__108_v0 "OUT_DIR" "./deploy/wg-out"
out_dir_18="${ret_env_or__108_v0}"
env_or__108_v0 "WG_PORT" "51820"
wg_port_19="${ret_env_or__108_v0}"
env_or__108_v0 "HUB_NODE" "hub-1"
hub_node_20="${ret_env_or__108_v0}"
env_or__108_v0 "VM_MTU" "1420"
vm_mtu_21="${ret_env_or__108_v0}"
env_or__108_v0 "HOME_MTU" "1320"
home_mtu_22="${ret_env_or__108_v0}"
env_or__108_v0 "HOME_VIA_BRIDGE" "1"
home_via_bridge_23="${ret_env_or__108_v0}"
env_or__108_v0 "HUB1_PUB_IP" "198.51.100.10"
hub1_pub_ip_24="${ret_env_or__108_v0}"
env_or__108_v0 "WORKER1_PUB_IP" "198.51.100.11"
worker1_pub_ip_25="${ret_env_or__108_v0}"
env_or__108_v0 "WORKER2_PUB_IP" "198.51.100.12"
worker2_pub_ip_26="${ret_env_or__108_v0}"
env_or__108_v0 "WORKER3_PUB_IP" "198.51.100.13"
worker3_pub_ip_27="${ret_env_or__108_v0}"
env_or__108_v0 "WORKER4_PUB_IP" "203.0.113.14"
worker4_pub_ip_28="${ret_env_or__108_v0}"
if [ "${hub_node_20}" = "legacy-hub" ]; then
    die__109_v0 "HUB_NODE='legacy-hub' is decommissioned; choose one of: hub-1 worker-4 worker-1 worker-2 worker-3"
fi
__amber_array_init "vms_29" "hub-1" "worker-1" "worker-2" "worker-3" "worker-4"
: "${vms_29-}"
array_contains__2_v0 "vms_29" "${hub_node_20}"
ret_array_contains__2_v0__132_12="${ret_array_contains__2_v0}"
if [ "$(( ! ret_array_contains__2_v0__132_12 ))" -ne 0 ]; then
    die__109_v0 "invalid HUB_NODE='${hub_node_20}' (allowed VM hubs: hub-1 worker-4 worker-1 worker-2 worker-3)"
fi
# Parse optional RELAY_VIA_HUB1 spokes (only active when HUB_NODE != "hub-1").
env_or__108_v0 "RELAY_VIA_HUB1" ""
ret_env_or__108_v0__137_31="${ret_env_or__108_v0}"
replace__13_v0 "${ret_env_or__108_v0__137_31}" "," " "
raw_relay_56="${ret_replace__13_v0}"
__amber_array_init "relayed_spokes_57"
split_words__19_v0 "${raw_relay_56}"
__amber_array_copy "ret_split_words__19_v0__139_16" "ret_split_words__19_v0"
: "${ret_split_words__19_v0__139_16-}"
__ak_12=0
: "${__ak_12-}"
eval "__ak_12=\${ret_split_words__19_v0__139_16:-0}"
__k_12=0
: "${__k_12-}"
tok_69=""
while [ "${__k_12}" -lt "${__ak_12}" ]; do
    eval "tok_69=\${ret_split_words__19_v0__139_16__${__k_12}_e-}"
    __k_12=$(( __k_12 + 1 ))
    if { [ "${tok_69}" = "" ] || [ "${tok_69}" = "none" ]; }; then
        continue
    fi
    if [ "${tok_69}" = "legacy-hub" ]; then
        die__109_v0 "RELAY_VIA_HUB1 target 'legacy-hub' is decommissioned"
    fi
    array_contains__2_v0 "vms_29" "${tok_69}"
    ret_array_contains__2_v0__146_16="${ret_array_contains__2_v0}"
    if [ "$(( ! ret_array_contains__2_v0__146_16 ))" -ne 0 ]; then
        die__109_v0 "invalid RELAY_VIA_HUB1 target '${tok_69}'"
    fi
    if { [ "${tok_69}" = "hub-1" ] || [ "${tok_69}" = "${hub_node_20}" ]; }; then
        die__109_v0 "RELAY_VIA_HUB1 target '${tok_69}' cannot be 'hub-1' or HUB_NODE ('${hub_node_20}')"
    fi
    array_contains__2_v0 "relayed_spokes_57" "${tok_69}"
    ret_array_contains__2_v0__152_12="${ret_array_contains__2_v0}"
    if [ "${ret_array_contains__2_v0__152_12}" != 0 ]; then
        die__109_v0 "duplicate RELAY_VIA_HUB1 target '${tok_69}'"
    fi
    if [ "${hub_node_20}" != "hub-1" ]; then
        __amber_array_push "relayed_spokes_57" "${tok_69}"
    fi
done
relay_summary_70="none"
__amber_array_copy "__length_14" "relayed_spokes_57"
__al_32=0; __amber_array_len __al_32 "__length_14"
if [ "$(( __al_32 > 0 ))" -ne 0 ]; then
    rs_71=""
    __ak_15=0
    : "${__ak_15-}"
    eval "__ak_15=\${relayed_spokes_57:-0}"
    __k_15=0
    : "${__k_15-}"
    sp_72=""
    while [ "${__k_15}" -lt "${__ak_15}" ]; do
        eval "sp_72=\${relayed_spokes_57__${__k_15}_e-}"
        __k_15=$(( __k_15 + 1 ))
        if [ "${rs_71}" = "" ]; then
            ternary_16="${sp_72}"
        else
            ternary_16="${rs_71} ${sp_72}"
        fi
        rs_71="${ternary_16}"
    done
    relay_summary_70="${rs_71}"
fi
keys_dir_73="${out_dir_18}/keys"
conf_dir_74="${out_dir_18}/conf"
umask 077 && __status=0 || __status=$?
dir_create__56_v0 "${keys_dir_73}"
__status=$?
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
dir_create__56_v0 "${conf_dir_74}"
__status=$?
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
chmod 0700 "${out_dir_18}" "${keys_dir_73}" "${conf_dir_74}" && __status=0 || __status=$?
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
__amber_array_init "all_nodes_80" "hub-1" "worker-1" "worker-2" "worker-3" "worker-4" "home"
: "${all_nodes_80-}"
__ak_18=0
: "${__ak_18-}"
eval "__ak_18=\${all_nodes_80:-0}"
__k_18=0
: "${__k_18-}"
n_81=""
while [ "${__k_18}" -lt "${__ak_18}" ]; do
    eval "n_81=\${all_nodes_80__${__k_18}_e-}"
    __k_18=$(( __k_18 + 1 ))
    ensure_keypair__112_v0 "${keys_dir_73}" "${n_81}"
    __status=$?
    if [ "${__status}" != 0 ]; then
        exit "${__status}"
    fi
done
vm_wg_ip__110_v0 "${hub_node_20}"
hub_wg_ip_106="${ret_vm_wg_ip__110_v0}"
vm_pub_ip__111_v0 "${hub_node_20}" "${hub1_pub_ip_24}" "${worker1_pub_ip_25}" "${worker2_pub_ip_26}" "${worker3_pub_ip_27}" "${worker4_pub_ip_28}"
hub_pub_ip_119="${ret_vm_pub_ip__111_v0}"
read_priv__113_v0 "${keys_dir_73}" "${hub_node_20}"
__status=$?
ret_read_priv__113_v0__190_22="${ret_read_priv__113_v0}"
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
hub_priv_133="${ret_read_priv__113_v0__190_22}"
read_pub__114_v0 "${keys_dir_73}" "${hub_node_20}"
__status=$?
ret_read_pub__114_v0__191_21="${ret_read_pub__114_v0}"
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
hub_pub_138="${ret_read_pub__114_v0__191_21}"
forward_postup_139="sysctl -qw net.ipv4.ip_forward=1 net.ipv4.conf.all.send_redirects=0 net.ipv4.conf.%i.send_redirects=0"
# Build dynamic nftables allowlist of direct peer public IPs on HUB_NODE.
hub_peer_ips_140=""
__ak_19=0
: "${__ak_19-}"
eval "__ak_19=\${vms_29:-0}"
__k_19=0
: "${__k_19-}"
vm_141=""
while [ "${__k_19}" -lt "${__ak_19}" ]; do
    eval "vm_141=\${vms_29__${__k_19}_e-}"
    __k_19=$(( __k_19 + 1 ))
    if { [ "${vm_141}" = "${hub_node_20}" ] || { array_contains__2_v0 "relayed_spokes_57" "${vm_141}"; ret_array_contains__2_v0__197_30="${ret_array_contains__2_v0}"; [ "${ret_array_contains__2_v0__197_30}" != 0 ]; }; }; then
        continue
    fi
    vm_pub_ip__111_v0 "${vm_141}" "${hub1_pub_ip_24}" "${worker1_pub_ip_25}" "${worker2_pub_ip_26}" "${worker3_pub_ip_27}" "${worker4_pub_ip_28}"
    pip_142="${ret_vm_pub_ip__111_v0}"
    append_csv__116_v0 "${hub_peer_ips_140}" "${pip_142}"
    hub_peer_ips_140="${ret_append_csv__116_v0}"
done
# -----------------------------------------------------------------------
# 1. Primary Hub (${hub_node})
# -----------------------------------------------------------------------
read_pub__114_v0 "${keys_dir_73}" "home"
__status=$?
ret_read_pub__114_v0__214_22="${ret_read_pub__114_v0}"
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
home_pub_147="${ret_read_pub__114_v0__214_22}"
ensure_psk__115_v0 "${keys_dir_73}" "${hub_node_20}" "home"
__status=$?
ret_ensure_psk__115_v0__215_26="${ret_ensure_psk__115_v0}"
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
psk_hub_home_158="${ret_ensure_psk__115_v0__215_26}"
if [ "${home_via_bridge_23}" = "1" ]; then
    ternary_20="via local bt-wg-bridge server 127.0.0.1:51821 -> 127.0.0.1:${wg_port_19}"
else
    ternary_20="direct UDP peer"
fi
home_note_159="${ternary_20}"
hub_conf_160="# ${hub_node_20} hub (${hub_wg_ip_106}/24, pub ${hub_pub_ip_119}) — HUB_NODE=\"${hub_node_20}\" RELAY_VIA_HUB1=\"${relay_summary_70}\"
# Ensure nftables allows:
#   chain input:   iifname \"lo\" accept
#   chain input:   udp dport ${wg_port_19} ip saddr { ${hub_peer_ips_140} } accept
#   chain input:   iifname \"wg0\" accept
#   chain forward: iifname \"wg0\" oifname \"wg0\" accept
[Interface]
Address = ${hub_wg_ip_106}/24
ListenPort = ${wg_port_19}
MTU = ${vm_mtu_21}
PrivateKey = ${hub_priv_133}
PostUp = ${forward_postup_139}

# home (${home_note_159})
[Peer]
PublicKey = ${home_pub_147}
PresharedKey = ${psk_hub_home_158}
AllowedIPs = 10.99.0.10/32"
__ak_21=0
: "${__ak_21-}"
eval "__ak_21=\${vms_29:-0}"
__k_21=0
: "${__k_21-}"
vm_161=""
while [ "${__k_21}" -lt "${__ak_21}" ]; do
    eval "vm_161=\${vms_29__${__k_21}_e-}"
    __k_21=$(( __k_21 + 1 ))
    if { [ "${vm_161}" = "${hub_node_20}" ] || { array_contains__2_v0 "relayed_spokes_57" "${vm_161}"; ret_array_contains__2_v0__240_30="${ret_array_contains__2_v0}"; [ "${ret_array_contains__2_v0__240_30}" != 0 ]; }; }; then
        continue
    fi
    read_pub__114_v0 "${keys_dir_73}" "${vm_161}"
    __status=$?
    ret_read_pub__114_v0__243_26="${ret_read_pub__114_v0}"
    if [ "${__status}" != 0 ]; then
        exit "${__status}"
    fi
    peer_pub_162="${ret_read_pub__114_v0__243_26}"
    ensure_psk__115_v0 "${keys_dir_73}" "${hub_node_20}" "${vm_161}"
    __status=$?
    ret_ensure_psk__115_v0__244_26="${ret_ensure_psk__115_v0}"
    if [ "${__status}" != 0 ]; then
        exit "${__status}"
    fi
    peer_psk_163="${ret_ensure_psk__115_v0__244_26}"
    vm_wg_ip__110_v0 "${vm_161}"
    peer_wg_164="${ret_vm_wg_ip__110_v0}"
    vm_pub_ip__111_v0 "${vm_161}" "${hub1_pub_ip_24}" "${worker1_pub_ip_25}" "${worker2_pub_ip_26}" "${worker3_pub_ip_27}" "${worker4_pub_ip_28}"
    peer_pip_165="${ret_vm_pub_ip__111_v0}"
    allowed_166="${peer_wg_164}/32"
    if { [ "${vm_161}" = "hub-1" ] && { __amber_array_copy "__length_22" "relayed_spokes_57"; __al_33=0; __amber_array_len __al_33 "__length_22"; [ "$(( __al_33 > 0 ))" -ne 0 ]; }; }; then
        __ak_23=0
        : "${__ak_23-}"
        eval "__ak_23=\${relayed_spokes_57:-0}"
        __k_23=0
        : "${__k_23-}"
        rsp_167=""
        while [ "${__k_23}" -lt "${__ak_23}" ]; do
            eval "rsp_167=\${relayed_spokes_57__${__k_23}_e-}"
            __k_23=$(( __k_23 + 1 ))
            vm_wg_ip__110_v0 "${rsp_167}"
            rsp_wg_168="${ret_vm_wg_ip__110_v0}"
            allowed_166="${allowed_166}, ${rsp_wg_168}/32"
        done
    fi
    hub_conf_160="${hub_conf_160}

# ${vm_161} (${peer_pip_165})
[Peer]
PublicKey = ${peer_pub_162}
PresharedKey = ${peer_psk_163}
AllowedIPs = ${allowed_166}"
done
hub_conf_path_169="${conf_dir_74}/${hub_node_20}-wg0.conf"
file_write__53_v0 "${hub_conf_path_169}" "${hub_conf_160}"
__status=$?
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
file_chmod__60_v0 "${hub_conf_path_169}" "0600"
__status=$?
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
# -----------------------------------------------------------------------
# 2. Spokes (and hub-1 L3 sub-relay when HUB_NODE != hub-1)
# -----------------------------------------------------------------------
read_pub__114_v0 "${keys_dir_73}" "hub-1"
__status=$?
ret_read_pub__114_v0__277_24="${ret_read_pub__114_v0}"
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
hub1_pub_174="${ret_read_pub__114_v0__277_24}"
__ak_24=0
: "${__ak_24-}"
eval "__ak_24=\${vms_29:-0}"
__k_24=0
: "${__k_24-}"
vm_175=""
while [ "${__k_24}" -lt "${__ak_24}" ]; do
    eval "vm_175=\${vms_29__${__k_24}_e-}"
    __k_24=$(( __k_24 + 1 ))
    if [ "${vm_175}" = "${hub_node_20}" ]; then
        continue
    fi
    vm_wg_ip__110_v0 "${vm_175}"
    vm_wg_176="${ret_vm_wg_ip__110_v0}"
    read_priv__113_v0 "${keys_dir_73}" "${vm_175}"
    __status=$?
    ret_read_priv__113_v0__283_25="${ret_read_priv__113_v0}"
    if [ "${__status}" != 0 ]; then
        exit "${__status}"
    fi
    vm_priv_177="${ret_read_priv__113_v0__283_25}"
    if { [ "${vm_175}" = "hub-1" ] && { __amber_array_copy "__length_25" "relayed_spokes_57"; __al_34=0; __amber_array_len __al_34 "__length_25"; [ "$(( __al_34 > 0 ))" -ne 0 ]; }; }; then
        relay_ips_178="${hub_pub_ip_119}"
        __ak_26=0
        : "${__ak_26-}"
        eval "__ak_26=\${relayed_spokes_57:-0}"
        __k_26=0
        : "${__k_26-}"
        rsp_179=""
        while [ "${__k_26}" -lt "${__ak_26}" ]; do
            eval "rsp_179=\${relayed_spokes_57__${__k_26}_e-}"
            __k_26=$(( __k_26 + 1 ))
            vm_pub_ip__111_v0 "${rsp_179}" "${hub1_pub_ip_24}" "${worker1_pub_ip_25}" "${worker2_pub_ip_26}" "${worker3_pub_ip_27}" "${worker4_pub_ip_28}"
            rsp_pip_180="${ret_vm_pub_ip__111_v0}"
            append_csv__116_v0 "${relay_ips_178}" "${rsp_pip_180}"
            relay_ips_178="${ret_append_csv__116_v0}"
        done
        ensure_psk__115_v0 "${keys_dir_73}" "hub-1" "${hub_node_20}"
        __status=$?
        ret_ensure_psk__115_v0__298_36="${ret_ensure_psk__115_v0}"
        if [ "${__status}" != 0 ]; then
            exit "${__status}"
        fi
        psk_hub1_hub_181="${ret_ensure_psk__115_v0__298_36}"
        zconf_182="# hub-1 (${vm_wg_176}/24, pub ${hub1_pub_ip_24}) — L3 sub-relay for RELAY_VIA_HUB1=\"${relay_summary_70}\"
# Ensure nftables allows:
#   chain input:   udp dport ${wg_port_19} ip saddr { ${relay_ips_178} } accept
#   chain input:   iifname \"wg0\" accept
#   chain forward: iifname \"wg0\" oifname \"wg0\" accept
[Interface]
Address = ${vm_wg_176}/24
ListenPort = ${wg_port_19}
MTU = ${vm_mtu_21}
PrivateKey = ${vm_priv_177}
PostUp = ${forward_postup_139}

# ${hub_node_20} hub (${hub_pub_ip_119})
[Peer]
PublicKey = ${hub_pub_138}
PresharedKey = ${psk_hub1_hub_181}
Endpoint = ${hub_pub_ip_119}:${wg_port_19}
AllowedIPs = 10.99.0.0/24
PersistentKeepalive = 25"
        __ak_27=0
        : "${__ak_27-}"
        eval "__ak_27=\${relayed_spokes_57:-0}"
        __k_27=0
        : "${__k_27-}"
        rsp_183=""
        while [ "${__k_27}" -lt "${__ak_27}" ]; do
            eval "rsp_183=\${relayed_spokes_57__${__k_27}_e-}"
            __k_27=$(( __k_27 + 1 ))
            read_pub__114_v0 "${keys_dir_73}" "${rsp_183}"
            __status=$?
            ret_read_pub__114_v0__320_33="${ret_read_pub__114_v0}"
            if [ "${__status}" != 0 ]; then
                exit "${__status}"
            fi
            rsp_pub_184="${ret_read_pub__114_v0__320_33}"
            ensure_psk__115_v0 "${keys_dir_73}" "hub-1" "${rsp_183}"
            __status=$?
            ret_ensure_psk__115_v0__321_33="${ret_ensure_psk__115_v0}"
            if [ "${__status}" != 0 ]; then
                exit "${__status}"
            fi
            rsp_psk_185="${ret_ensure_psk__115_v0__321_33}"
            vm_wg_ip__110_v0 "${rsp_183}"
            rsp_wg_186="${ret_vm_wg_ip__110_v0}"
            vm_pub_ip__111_v0 "${rsp_183}" "${hub1_pub_ip_24}" "${worker1_pub_ip_25}" "${worker2_pub_ip_26}" "${worker3_pub_ip_27}" "${worker4_pub_ip_28}"
            rsp_pip_187="${ret_vm_pub_ip__111_v0}"
            zconf_182="${zconf_182}

# ${rsp_183} (${rsp_pip_187}) spoke relayed via hub-1
[Peer]
PublicKey = ${rsp_pub_184}
PresharedKey = ${rsp_psk_185}
AllowedIPs = ${rsp_wg_186}/32"
        done
        zpath_188="${conf_dir_74}/hub-1-wg0.conf"
        file_write__53_v0 "${zpath_188}" "${zconf_182}"
        __status=$?
        if [ "${__status}" != 0 ]; then
            exit "${__status}"
        fi
        file_chmod__60_v0 "${zpath_188}" "0600"
        __status=$?
        if [ "${__status}" != 0 ]; then
            exit "${__status}"
        fi
        continue
    fi
    array_contains__2_v0 "relayed_spokes_57" "${vm_175}"
    via_hub1_189="${ret_array_contains__2_v0}"
    if [ "${via_hub1_189}" != 0 ]; then
        ternary_28="hub-1"
    else
        ternary_28="${hub_node_20}"
    fi
    upstream_name_190="${ternary_28}"
    if [ "${via_hub1_189}" != 0 ]; then
        ternary_29="${hub1_pub_174}"
    else
        ternary_29="${hub_pub_138}"
    fi
    upstream_pub_191="${ternary_29}"
    if [ "${via_hub1_189}" != 0 ]; then
        ternary_30="${hub1_pub_ip_24}"
    else
        ternary_30="${hub_pub_ip_119}"
    fi
    upstream_ip_192="${ternary_30}"
    ensure_psk__115_v0 "${keys_dir_73}" "${vm_175}" "${upstream_name_190}"
    __status=$?
    ret_ensure_psk__115_v0__350_30="${ret_ensure_psk__115_v0}"
    if [ "${__status}" != 0 ]; then
        exit "${__status}"
    fi
    upstream_psk_193="${ret_ensure_psk__115_v0__350_30}"
    sconf_194="# ${vm_175} (${vm_wg_176}/24) -> peered with ${upstream_name_190} (${upstream_ip_192}:${wg_port_19})
[Interface]
Address = ${vm_wg_176}/24
MTU = ${vm_mtu_21}
PrivateKey = ${vm_priv_177}

[Peer]
PublicKey = ${upstream_pub_191}
PresharedKey = ${upstream_psk_193}
Endpoint = ${upstream_ip_192}:${wg_port_19}
AllowedIPs = 10.99.0.0/24
PersistentKeepalive = 25"
    spath_195="${conf_dir_74}/${vm_175}-wg0.conf"
    file_write__53_v0 "${spath_195}" "${sconf_194}"
    __status=$?
    if [ "${__status}" != 0 ]; then
        exit "${__status}"
    fi
    file_chmod__60_v0 "${spath_195}" "0600"
    __status=$?
    if [ "${__status}" != 0 ]; then
        exit "${__status}"
    fi
done
# -----------------------------------------------------------------------
# 3. home (10.99.0.10/24) — MTU 1320 + fail-closed blackhole fallback
# -----------------------------------------------------------------------
read_priv__113_v0 "${keys_dir_73}" "home"
__status=$?
ret_read_priv__113_v0__373_23="${ret_read_priv__113_v0}"
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
home_priv_196="${ret_read_priv__113_v0__373_23}"
if [ "${home_via_bridge_23}" = "1" ]; then
    ternary_31="127.0.0.1:${wg_port_19}"
else
    ternary_31="${hub_pub_ip_119}:${wg_port_19}"
fi
default_home_ep_197="${ternary_31}"
env_or__108_v0 "HOME_ENDPOINT" "${default_home_ep_197}"
home_ep_198="${ret_env_or__108_v0}"
home_conf_199="# home (10.99.0.10/24) -> ${home_ep_198} -> ${hub_node_20} hub (${hub_pub_ip_119})
# AllowedIPs is strictly 10.99.0.0/24 so host default route, socks-proxy, and local namespaces remain untouched.
# MTU = ${home_mtu_22} ensures framed WG packets (${home_mtu_22} + 32 WG + 2 frame) fit inside 1 outer TCP MSS.
# PostUp installs a persistent metric-9999 blackhole route so 10.99.0.0/24 fails closed if wg0 drops
# (remove manually with: ip route del blackhole 10.99.0.0/24 metric 9999).
[Interface]
Address = 10.99.0.10/24
MTU = ${home_mtu_22}
PrivateKey = ${home_priv_196}
PostUp = ip route replace blackhole 10.99.0.0/24 metric 9999

[Peer]
PublicKey = ${hub_pub_138}
PresharedKey = ${psk_hub_home_158}
Endpoint = ${home_ep_198}
AllowedIPs = 10.99.0.0/24
PersistentKeepalive = 25"
home_path_200="${conf_dir_74}/home-wg0.conf"
file_write__53_v0 "${home_path_200}" "${home_conf_199}"
__status=$?
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
file_chmod__60_v0 "${home_path_200}" "0600"
__status=$?
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
echo "Generated Unified WireGuard fleet configs in ${conf_dir_74} (HUB_NODE=\"${hub_node_20}\", RELAY_VIA_HUB1=\"${relay_summary_70}\"):"
ls -la "${conf_dir_74}" && __status=0 || __status=$?
