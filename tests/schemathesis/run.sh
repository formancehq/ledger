#!/usr/bin/env bash
# Schemathesis API testing runner for Ledger V3.
#
# Builds and starts a single-node server (auth disabled by default),
# waits for readiness, runs Schemathesis tests, then tears down.
#
# Usage: bash tests/schemathesis/run.sh
# Env vars: HTTP_PORT, GRPC_PORT, RAFT_PORT, MAX_EXAMPLES, SCHEMATHESIS_WORKERS,
#   SCHEMATHESIS_SHRINK, REPO_ROOT, SCHEMATHESIS_OPENAPI_PATH
#   SCHEMATHESIS_WORKERS=N runs the endpoint suite across N concurrent workers
#   (default 1). Keep at 1 for the reproducible gate: >1 breaks the
#   deterministic generation (see test_api.py). The suite is fast at 1 worker.
#   SCHEMATHESIS_SHRINK=1 re-enables Hypothesis shrinking (minimal failing
#   examples) for local debugging. Off by default — see test_api.py --shrink.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="${REPO_ROOT:-$(cd "$SCRIPT_DIR/../.." && pwd)}"
SCHEMATHESIS_OPENAPI_PATH="${SCHEMATHESIS_OPENAPI_PATH:-$REPO_ROOT/openapi.yml}"

HTTP_PORT=${HTTP_PORT:-9099}
GRPC_PORT=${GRPC_PORT:-8899}
RAFT_PORT=${RAFT_PORT:-7779}
MAX_EXAMPLES=${MAX_EXAMPLES:-10}
SCHEMATHESIS_WORKERS=${SCHEMATHESIS_WORKERS:-1}

TMPDIR=$(mktemp -d)
# On exit, preserve the server log as an uploadable diagnostic BEFORE removing
# TMPDIR, so a failing run still ships server-side context. The filename matches
# the CI artifact glob (/tmp/schemathesis-*.txt).
# Every command is guarded with `|| true`: `set -e` is active inside the trap, so
# an unguarded non-zero status would abort the remaining cleanup. `wait` returns
# the SIGTERM status (143) of the server we just killed, and `kill` fails if the
# server already exited — either would otherwise skip the log copy (most valuable
# exactly when the server crashed) and corrupt the script's real exit status.
trap 'kill "${SERVER_PID:-}" 2>/dev/null || true; wait "${SERVER_PID:-}" 2>/dev/null || true; cp "$TMPDIR/server.log" /tmp/schemathesis-server.txt 2>/dev/null || true; rm -rf "$TMPDIR" || true' EXIT

echo "==> Building server..."
cd "$REPO_ROOT"
go build -o "$TMPDIR/ledger-server" .

echo "==> Starting server (single-node, bootstrap, no auth)..."
# This disposable store shares the host filesystem. Keep conformance results
# independent from the host's production disk-pressure threshold.
"$TMPDIR/ledger-server" run \
    --node-id 1 --cluster-id schemathesis-test --bootstrap \
    --bind-addr "127.0.0.1:$RAFT_PORT" \
    --wal-dir "$TMPDIR/wal" --data-dir "$TMPDIR/data" \
    --health-wal-threshold 1 --health-data-threshold 1 \
    --http-port "$HTTP_PORT" --grpc-port "$GRPC_PORT" \
    > "$TMPDIR/server.log" 2>&1 &
SERVER_PID=$!

echo "==> Waiting for server readiness..."
for i in $(seq 1 30); do
    if curl -sf "http://localhost:$HTTP_PORT/readyz" > /dev/null 2>&1; then
        echo "    Server ready."
        break
    fi
    if [ "$i" -eq 30 ]; then
        echo "ERROR: Server did not become ready within 30s" >&2
        echo "Server log:" >&2
        cat "$TMPDIR/server.log" >&2
        exit 1
    fi
    sleep 1
done

# Seed deterministic rows. Without this the list/detail operations return empty
# arrays, and `response_schema_conformance` validates nothing: an empty [] can
# satisfy ANY items schema, so the whole gate is vacuous on those routes. The
# ledger name matches the coercion in test_api.py, which rewrites any invalid
# ledgerName path parameter to "test-ledger".
echo "==> Seeding fixture data..."
API="http://localhost:$HTTP_PORT/v3"

seed() {
    local desc="$1"
    shift
    local code
    code=$(curl -s -o /dev/null -w '%{http_code}' "$@")
    case "$code" in
        2*) echo "    $desc -> $code" ;;
        *)
            echo "ERROR: seed step '$desc' returned $code" >&2
            echo "Server log:" >&2
            cat "$TMPDIR/server.log" >&2
            exit 1
            ;;
    esac
}

seed "create ledger" -X POST "$API/test-ledger"

# Sacrificial ledger for DELETE /v3/{ledgerName}. That operation is itself
# fuzzed, and test_api.py's before_call hook routes it here instead of the
# fixture ledger above — see the hook for why. It needs no data; existence is
# enough for the fuzzer's first delete attempt to get a 2xx.
seed "create delete-sacrifice ledger" -X POST "$API/delete-me-ledger"

seed "transaction 1" -X POST "$API/test-ledger/transactions" \
    -H 'Content-Type: application/json' \
    -d '{"postings":[{"source":"world","destination":"alice","amount":12345,"asset":"USD/2"}],"metadata":{"kind":"seed"},"reference":"seed-ref-1"}'

seed "transaction 2" -X POST "$API/test-ledger/transactions" \
    -H 'Content-Type: application/json' \
    -d '{"postings":[{"source":"world","destination":"bob","amount":500,"asset":"USD/2"}],"reference":"seed-ref-2"}'

# Populates reverted / revertedAt / revertedByTransactionId / revertsTransactionId,
# so the reversion half of TransactionResponse is exercised too. Sourced from
# "world" rather than "alice" for transaction 2 above: alice's balance must
# still hold the full posted amount for the revert (which reverses it exactly)
# to succeed, and a prior alice->bob spend leaves her short.
seed "revert transaction 1" -X POST "$API/test-ledger/transactions/1/revert"

# Capture the caller's Python interpreter identity BEFORE creating or activating
# any venv so a toolchain Python upgrade selects a fresh venv key.
host_python_bin=$(command -v python3)
host_python_id=$(printf '%s %s' "$host_python_bin" "$("$host_python_bin" --version)")
if command -v sha256sum >/dev/null 2>&1; then
    venv_key=$({ printf '%s\n' "$host_python_id"; cat "$SCRIPT_DIR/requirements.txt"; } | sha256sum | awk '{print $1}')
else
    venv_key=$({ printf '%s\n' "$host_python_id"; cat "$SCRIPT_DIR/requirements.txt"; } | shasum -a 256 | awk '{print $1}')
fi

# Key the venv directory by the interpreter+requirements hash so concurrent
# worktrees never mutate a live venv in place. Protect first-time creation for
# a given key with a portable mkdir lock.
if [[ -n "${LEDGER_AI_CACHE_ROOT:-}" && -d "${LEDGER_AI_CACHE_ROOT}" && ! -L "${LEDGER_AI_CACHE_ROOT}" ]]; then
    VENV_ROOT="${LEDGER_AI_CACHE_ROOT}/schemathesis-venv"
else
    VENV_ROOT="$SCRIPT_DIR/.venv"
fi
mkdir -p "$VENV_ROOT"
VENV_DIR="${VENV_ROOT}/${venv_key}"
ready_stamp="$VENV_DIR/.ledger-ready"
if [[ ! -f "$ready_stamp" || ! -x "$VENV_DIR/bin/python3" ]]; then
    venv_lock="${VENV_ROOT}/.${venv_key}.lock"
    lock_acquired=false
    for ((attempt = 0; attempt < 600; attempt++)); do
        if mkdir "$venv_lock" 2>/dev/null; then
            printf '%s\n' "$$" >"$venv_lock/pid"
            lock_acquired=true
            break
        fi
        if [[ -f "$venv_lock/pid" ]]; then
            owner_pid=$(<"$venv_lock/pid" 2>/dev/null || true)
            if [[ "$owner_pid" =~ ^[1-9][0-9]*$ ]] && ! kill -0 "$owner_pid" 2>/dev/null; then
                rm -f "$venv_lock/pid"
                rmdir "$venv_lock" 2>/dev/null || true
                continue
            fi
        fi
        sleep 0.5
    done
    if [[ "$lock_acquired" != true ]]; then
        echo "ERROR: timed out waiting for Schemathesis venv lock $venv_lock" >&2
        exit 1
    fi
    build_status=0
    (
        set -euo pipefail
        if [[ ! -f "$ready_stamp" || ! -x "$VENV_DIR/bin/python3" ]]; then
            echo "==> Creating Python venv ($venv_key)..."
            rm -rf "$VENV_DIR"
            "$host_python_bin" -m venv "$VENV_DIR"
            # shellcheck disable=SC1091
            source "$VENV_DIR/bin/activate"
            echo "==> Installing pinned Schemathesis dependencies..."
            pip3 install -q -r "$SCRIPT_DIR/requirements.txt"
            printf '%s\n' "$venv_key" >"$ready_stamp.$$"
            mv -f -- "$ready_stamp.$$" "$ready_stamp"
        fi
    ) || build_status=$?
    rm -f "$venv_lock/pid"
    rmdir "$venv_lock" 2>/dev/null || true
    if (( build_status != 0 )); then
        exit "$build_status"
    fi
fi
# shellcheck disable=SC1091
source "$VENV_DIR/bin/activate"

echo "==> Verifying Schemathesis reporting and CLI integration..."
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
    -s "$SCRIPT_DIR" -p 'test_*.py'

echo "==> Running Schemathesis tests..."
echo ""
SHRINK_FLAG=""
if [ -n "${SCHEMATHESIS_SHRINK:-}" ] && [ "${SCHEMATHESIS_SHRINK}" != "0" ]; then
    SHRINK_FLAG="--shrink"
fi
# Tee the full run (stdout+stderr) to an uploadable report. `set -o pipefail`
# (see `set` above) makes the pipeline inherit test_api.py's non-zero exit, so a
# conformity failure still fails the job. Filename matches the CI artifact glob.
SCHEMATHESIS_OPENAPI_PATH="$SCHEMATHESIS_OPENAPI_PATH" python3 "$SCRIPT_DIR/test_api.py" \
    --base-url "http://localhost:$HTTP_PORT" \
    --max-examples "$MAX_EXAMPLES" \
    --workers "$SCHEMATHESIS_WORKERS" \
    $SHRINK_FLAG 2>&1 | tee /tmp/schemathesis-report.txt
