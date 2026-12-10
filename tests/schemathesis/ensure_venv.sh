#!/usr/bin/env bash
# Prepare (or reuse) an immutable, hash-keyed Schemathesis Python virtual
# environment and print its directory path on stdout.
#
# Usage: bash tests/schemathesis/ensure_venv.sh <requirements-file> [fallback-venv-root]
set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 ]]; then
    echo "Usage: ensure_venv.sh <requirements-file> [fallback-venv-root]" >&2
    exit 2
fi

requirements_file=$1
fallback_root=${2:-"$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/.venv"}
lock_wait_attempts=${SCHEMATHESIS_VENV_LOCK_ATTEMPTS:-600}
lock_wait_sleep=${SCHEMATHESIS_VENV_LOCK_SLEEP:-0.5}

# Capture the caller's Python interpreter identity BEFORE creating or activating
# any venv so a toolchain Python upgrade selects a fresh venv key.
host_python_bin=$(command -v python3)
host_python_id=$(printf '%s %s' "$host_python_bin" "$("$host_python_bin" --version)")
if command -v sha256sum >/dev/null 2>&1; then
    venv_key=$({ printf '%s\n' "$host_python_id"; cat "$requirements_file"; } | sha256sum | awk '{print $1}')
else
    venv_key=$({ printf '%s\n' "$host_python_id"; cat "$requirements_file"; } | shasum -a 256 | awk '{print $1}')
fi

# Key the venv directory by the interpreter+requirements hash so concurrent
# worktrees never mutate a live venv in place. Protect first-time creation for
# a given key with a portable mkdir lock.
if [[ -n "${LEDGER_AI_CACHE_ROOT:-}" && -d "${LEDGER_AI_CACHE_ROOT}" && ! -L "${LEDGER_AI_CACHE_ROOT}" ]]; then
    venv_root="${LEDGER_AI_CACHE_ROOT}/schemathesis-venv"
else
    venv_root="$fallback_root"
fi
mkdir -p "$venv_root"
venv_dir="${venv_root}/${venv_key}"
ready_stamp="$venv_dir/.ledger-ready"

if [[ ! -f "$ready_stamp" || ! -x "$venv_dir/bin/python3" ]]; then
    venv_lock="${venv_root}/.${venv_key}.lock"
    lock_acquired=false
    for ((attempt = 0; attempt < lock_wait_attempts; attempt++)); do
        if mkdir "$venv_lock" 2>/dev/null; then
            printf '%s\n' "$$" >"$venv_lock/pid"
            lock_acquired=true
            break
        fi
        if [[ -f "$venv_lock/pid" ]]; then
            owner_pid=$(cat -- "$venv_lock/pid" 2>/dev/null || true)
            if [[ "$owner_pid" =~ ^[1-9][0-9]*$ ]] && ! kill -0 "$owner_pid" 2>/dev/null; then
                rm -f "$venv_lock/pid"
                rmdir "$venv_lock" 2>/dev/null || true
                continue
            fi
        fi
        sleep "$lock_wait_sleep"
    done
    if [[ "$lock_acquired" != true ]]; then
        echo "ERROR: timed out waiting for Schemathesis venv lock $venv_lock" >&2
        exit 1
    fi

    # Do NOT place the subshell on the left-hand side of `||`: Bash disables
    # errexit throughout any command list controlled by `||`/`&&`/`if`.
    build_status=0
    set +e
    (
        set -euo pipefail
        if [[ ! -f "$ready_stamp" || ! -x "$venv_dir/bin/python3" ]]; then
            echo "==> Creating Python venv ($venv_key)..." >&2
            rm -rf "$venv_dir" || exit $?
            "$host_python_bin" -m venv "$venv_dir" || exit $?
            # shellcheck disable=SC1091
            source "$venv_dir/bin/activate" || exit $?
            echo "==> Installing pinned Schemathesis dependencies..." >&2
            pip3 install -q -r "$requirements_file" || exit $?
            printf '%s\n' "$venv_key" >"$ready_stamp.$$" || exit $?
            mv -f -- "$ready_stamp.$$" "$ready_stamp" || exit $?
        fi
    )
    build_status=$?
    set -e

    rm -f "$venv_lock/pid"
    rmdir "$venv_lock" 2>/dev/null || true
    if (( build_status != 0 )); then
        exit "$build_status"
    fi
fi

printf '%s\n' "$venv_dir"
