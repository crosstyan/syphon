#!/bin/sh
# Written in [Amber](https://amber-lang.com/)
# version: nightly-2-g3fb745d

# dir_exists(path: Text)
dir_exists__37_v0() {
    path_27="${1}"
    [ -d "${path_27}" ] && __status=0 || __status=$?
    ret_dir_exists__37_v0="$(( __status == 0 ))"
    return 0
}

# file_exists(path: Text)
file_exists__38_v0() {
    path_43="${1}"
    [ -f "${path_43}" ] && __status=0 || __status=$?
    ret_file_exists__38_v0="$(( __status == 0 ))"
    return 0
}

# dir_create(path: Text)
dir_create__43_v0() {
    path_26="${1}"
    dir_exists__37_v0 "${path_26}"
    ret_dir_exists__37_v0__92_12="${ret_dir_exists__37_v0}"
    if [ "$(( ! ret_dir_exists__37_v0__92_12 ))" -ne 0 ]; then
        mkdir -p "${path_26}" && __status=0 || __status=$?
        if [ "${__status}" != 0 ]; then
            return "${__status}"
        fi
    fi
}

# file_chmod(path: Text, mode: Text)
file_chmod__47_v0() {
    path_41="${1}"
    mode_42="${2}"
    file_exists__38_v0 "${path_41}"
    ret_file_exists__38_v0__177_8="${ret_file_exists__38_v0}"
    if [ "${ret_file_exists__38_v0__177_8}" != 0 ]; then
        chmod "${mode_42}" "${path_41}" && __status=0 || __status=$?
        if [ "${__status}" != 0 ]; then
            return "${__status}"
        fi
        ret_file_chmod__47_v0=''
        : "${ret_file_chmod__47_v0-}"
        return 0
    fi
    echo "The file ${path_41} doesn't exist"'!'""
    return 1
}

# env_var_get(name: Text)
env_var_get__69_v0() {
    name_18="${1}"
    : "${name_18-}"
        command_2="$(case "$name_18" in ""|[!A-Za-z_]*|*[![:alnum:]_]*) exit 1 ;; *) eval "[ \"\${$name_18+x}\" = x ] && printf '%s
' \"\${$name_18-}\"" ;; esac)"
        __status=$?
        if [ "${__status}" != 0 ]; then
            ret_env_var_get__69_v0=''
            return "${__status}"
        fi
        ret_env_var_get__69_v0="${command_2}"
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

# Build all 6 Syphon release binaries (static musl workers + host glibc tools) into dist/.
# Compile to zero-bashism POSIX sh with:
# amber build --target posix --no-proc bshchk deploy/build-dist.ab deploy/build-dist.sh
# env_or(name: Text, fallback: Text)
env_or__108_v0() {
    name_16="${1}"
    fallback_17="${2}"
    env_var_get__69_v0 "${name_16}"
    __status=$?
    ret_env_var_get__69_v0__9_17="${ret_env_var_get__69_v0}"
    if [ "${__status}" != 0 ]; then
        ret_env_or__108_v0="${fallback_17}"
        return 0
    fi
    val_19="${ret_env_var_get__69_v0__9_17}"
    if [ "${val_19}" = "" ]; then
        ret_env_or__108_v0="${fallback_17}"
        return 0
    fi
    ret_env_or__108_v0="${val_19}"
    return 0
}

# die(msg: Text)
die__109_v0() {
    msg_8="${1}"
    printf '%s
' "error: ${msg_8}" >&2 && __status=0 || __status=$?
    exit 1
}

# install_bin(src: Text, dst: Text)
install_bin__110_v0() {
    src_38="${1}"
    dst_39="${2}"
    tmp_40="${dst_39}.tmp"
    cp "${src_38}" "${tmp_40}" && __status=0 || __status=$?
    if [ "${__status}" != 0 ]; then
        return "${__status}"
    fi
    file_chmod__47_v0 "${tmp_40}" "0755"
    __status=$?
    if [ "${__status}" != 0 ]; then
        return "${__status}"
    fi
    mv -f "${tmp_40}" "${dst_39}" && __status=0 || __status=$?
    if [ "${__status}" != 0 ]; then
        return "${__status}"
    fi
}

is_command__73_v0 "cargo"
ret_is_command__73_v0__31_12="${ret_is_command__73_v0}"
if [ "$(( ! ret_is_command__73_v0__31_12 ))" -ne 0 ]; then
    die__109_v0 "'cargo' is required on PATH"
fi
command_4="$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)"
__status=$?
script_dir_9="${command_4}"
command_5="$(CDPATH='' cd -- "${script_dir_9}/.." && pwd)"
__status=$?
repo_root_10="${command_5}"
env_or__108_v0 "OUT_DIR" "${repo_root_10}/dist"
out_dir_20="${ret_env_or__108_v0}"
env_or__108_v0 "CARGO_TARGET_DIR" "${repo_root_10}/target"
target_dir_21="${ret_env_or__108_v0}"
env_or__108_v0 "MUSL_TARGET" "x86_64-unknown-linux-musl"
musl_target_22="${ret_env_or__108_v0}"
is_command__73_v0 "rustup"
ret_is_command__73_v0__41_8="${ret_is_command__73_v0}"
if [ "${ret_is_command__73_v0__41_8}" != 0 ]; then
    rustup target list --installed | grep -qx "${musl_target_22}" && __status=0 || __status=$?
    if [ "${__status}" != 0 ]; then
        die__109_v0 "Rust target '${musl_target_22}' is not installed (run: rustup target add ${musl_target_22})"
    fi
fi
dir_create__43_v0 "${out_dir_20}"
__status=$?
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
echo "==> Building static musl binaries (${musl_target_22}) into ${target_dir_21}"
cargo build --manifest-path "${repo_root_10}/Cargo.toml" --target-dir "${target_dir_21}" --release --target "${musl_target_22}" -p syphon-windowd -p syphon-wg-bridge -p syphon-broker && __status=0 || __status=$?
if [ "${__status}" != 0 ]; then
    die__109_v0 "musl release build failed"
fi
echo "==> Building host glibc binaries into ${target_dir_21}"
cargo build --manifest-path "${repo_root_10}/Cargo.toml" --target-dir "${target_dir_21}" --release -p syphon-haul -p syphon-wg-bridge -p syphon-broker && __status=0 || __status=$?
if [ "${__status}" != 0 ]; then
    die__109_v0 "host release build failed"
fi
install_bin__110_v0 "${target_dir_21}/${musl_target_22}/release/syphon-windowd" "${out_dir_20}/syphon-windowd"
__status=$?
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
install_bin__110_v0 "${target_dir_21}/${musl_target_22}/release/syphon-wg-bridge" "${out_dir_20}/syphon-wg-bridge-musl"
__status=$?
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
install_bin__110_v0 "${target_dir_21}/${musl_target_22}/release/syphon-broker" "${out_dir_20}/syphon-broker-musl"
__status=$?
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
install_bin__110_v0 "${target_dir_21}/release/syphon-wg-bridge" "${out_dir_20}/syphon-wg-bridge"
__status=$?
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
install_bin__110_v0 "${target_dir_21}/release/syphon-broker" "${out_dir_20}/syphon-broker"
__status=$?
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
install_bin__110_v0 "${target_dir_21}/release/syphon-haul" "${out_dir_20}/syphon-haul"
__status=$?
if [ "${__status}" != 0 ]; then
    exit "${__status}"
fi
echo "==> Installed 6 Syphon release binaries in ${out_dir_20}:"
ls -lh "${out_dir_20}/syphon-windowd" "${out_dir_20}/syphon-wg-bridge-musl" "${out_dir_20}/syphon-broker-musl" "${out_dir_20}/syphon-wg-bridge" "${out_dir_20}/syphon-broker" "${out_dir_20}/syphon-haul" && __status=0 || __status=$?
