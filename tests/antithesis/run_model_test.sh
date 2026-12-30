#!/usr/bin/env bash
#
# run_model_test.sh -- build and run the singleton_driver_model model-checker
# against a local ledger, then report any findings to stdout.
#
# Topology is selected with --nodes N (default 1):
#   * 1 node  -- a single bootstrapped node. Fast inner-loop check; no fault
#                injection, so transient gRPC errors are rare.
#   * N nodes -- an N-node Raft cluster (bootstrap node 1, join the rest) with a
#                rolling restart: one node at a time is killed and rejoined,
#                keeping quorum, while the driver round-robins across all nodes
#                and retries transients forever. This exercises leadership
#                changes / recovery -- a lost-committed-state or double-apply
#                bug surfaces as a model finding. Each killed node stays down
#                DEAD_TIME seconds on average with a low snapshot threshold, so
#                a long outage rejoins via a snapshot install -- exercising
#                snapshot transfer + follower restore -- and a short one via
#                log replay.
#
# A "finding" is a failed antithesis assertion (a hit Unreachable, or an
# Always/Sometimes whose condition was false), no verified model outcome, a
# server/driver panic, or (N>1) the cluster failing to recover to N voters after
# a restart.
#
# Usage:
#   ./run_model_test.sh [--nodes N | --cluster] [--restore] [DURATION_SECONDS]
#   NODES=3 ./run_model_test.sh 300
#
# Environment:
#   REPO              path to the ledger repo checkout (default: the repo root, two levels up from this script)
#   MODEL_HARNESS_REPO path providing the trusted model driver/oracle sources (default: REPO)
#   NODES             node count (default 1); --nodes / --cluster override it
#   GRPC_BASE         base gRPC port; raft = +100, http = +200 per band (default: random)
#   RESTART_INTERVAL  seconds to soak between restarts, N>1 only; 0 disables restarts (default: 15)
#   RECOVER_TIMEOUT   seconds to wait for N-voter recovery after a restart, N>1 only (default: 90)
#   RESTORE_INTERVAL  seconds between backup/restore cycles, --restore only (default: 45)
#   POLICY_INTERVAL   seconds between cluster policy changes, each a rolling restart onto a new
#                     setting and policy revision; 0 disables them (default: 60)
#   DEAD_TIME             mean seconds a killed node stays down, drawn uniformly from
#                         [DEAD_TIME/3, 2*DEAD_TIME-DEAD_TIME/3], N>1 only (default: 15)
#   COMPACTION_MARGIN     raft log entries between snapshots; low forces snapshot recovery (default: 200)
#   MAINTENANCE_INTERVAL  background WAL snapshot + checkpoint cadence (default: 10s)
#   MODEL_LEDGERS     logical ledgers (default: driver default)
#   MODEL_WORKERS     concurrent workers (default: driver default)
#   MODEL_DEBUG       set to enable driver debug logging
#   MODEL_FAIL_FAST   stop on the first finding (default on); 0/off runs the full duration; a substring stops only on a matching one
#   KEEP_WORKDIR      if set, don't delete the temp work dir on exit (for debugging)

set -uo pipefail

# --- Arguments ------------------------------------------------------------
NODES="${NODES:-1}"
RESTORE="${RESTORE:-0}"
DURATION=""
while [ $# -gt 0 ]; do
	case "$1" in
		--cluster)  NODES=3; shift ;;
		--nodes)    NODES="$2"; shift 2 ;;
		--nodes=*)  NODES="${1#*=}"; shift ;;
		--restore)  RESTORE=1; shift ;;
		-h|--help)  sed -n '2,42p' "$0"; exit 0 ;;
		*)          DURATION="$1"; shift ;;
	esac
done

case "$RESTORE" in ''|0|off|false|no) RESTORE=0 ;; *) RESTORE=1 ;; esac
# The restore cycle periodically backs the node up, restores the backup into a
# fresh checkpoint store, and relaunches the node on it while the
# driver keeps running -- its ordinary checks validate the restored state. Only
# single-node is wired: a whole-store swap keeps the served state equal to the checkpoint's
# output (a cluster rejoin would snapshot-install over it).
if [ "$RESTORE" = 1 ] && [ "$NODES" -ne 1 ]; then
	echo "ERROR: --restore is only supported with a single node (got --nodes $NODES)" >&2
	exit 2
fi

case "$NODES" in
	''|*[!0-9]*) echo "ERROR: --nodes must be a positive integer (got '$NODES')" >&2; exit 2 ;;
esac
[ "$NODES" -ge 1 ] || { echo "ERROR: --nodes must be >= 1" >&2; exit 2; }

# The driver fires the first restore within [interval, 1.5*interval] (jittered,
# see runRestoreCycle), so a restore run's duration must cover at least one full
# cycle or the run passes without exercising the restore path at all.
RESTORE_INTERVAL="${RESTORE_INTERVAL:-45}"

# Single-node iterates fast; a cluster needs longer to see restart cycles; a
# restore run needs at least one backup/restore cycle (2*interval covers the
# jittered first fire plus the cycle itself for any interval).
if [ -z "$DURATION" ]; then
	if [ "$RESTORE" = 1 ]; then
		DURATION=$(( RESTORE_INTERVAL * 2 + 30 ))
	elif [ "$NODES" -gt 1 ]; then
		DURATION=120
	else
		DURATION=30
	fi
fi

RESTART_INTERVAL="${RESTART_INTERVAL:-15}"
RECOVER_TIMEOUT="${RECOVER_TIMEOUT:-90}"
POLICY_INTERVAL="${POLICY_INTERVAL:-60}"
# A killed node stays down DEAD_TIME seconds on average (N>1). Combined with a
# low COMPACTION_MARGIN and a short MAINTENANCE_INTERVAL, the leader snapshots
# and compacts its Raft log past the dead node's last index during a long
# outage, so the node must rejoin via a snapshot install -- exercising the
# snapshot fetcher / follower restore path; a short outage rejoins by log
# replay. COMPACTION_MARGIN 200 matches the Antithesis runs.
DEAD_TIME="${DEAD_TIME:-15}"
COMPACTION_MARGIN="${COMPACTION_MARGIN:-200}"
MAINTENANCE_INTERVAL="${MAINTENANCE_INTERVAL:-10s}"
# WAL/data disk-usage guard (fraction). A blocked write is retried forever, so a
# host above the guard wedges the whole run; the guard is a production concern,
# not this runner's.
HEALTH_THRESHOLD="${HEALTH_THRESHOLD:-0.95}"
# Every node must share it before a backup with explicit S3 credentials starts.
BACKUP_CREDENTIALS_KEY="$(od -An -tx1 -N32 /dev/urandom | tr -d ' \n')"
CLUSTER_ID="model-test-cluster"
# Fail-fast (on by default): stop the run the moment a finding appears instead
# of running out the clock. Set to 0/off to run the full duration, or to a
# substring to stop only on a finding whose assertion message matches.
MODEL_FAIL_FAST="${MODEL_FAIL_FAST-1}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# This script lives at tests/antithesis/ inside the repo; default REPO to the
# repo root (two levels up). Override REPO=... to point at another checkout.
REPO="${REPO:-$(cd "$SCRIPT_DIR/../.." && pwd)}"
MODEL_HARNESS_REPO="${MODEL_HARNESS_REPO:-$REPO}"

# Randomized port bands per run: a leaked node/driver from a killed shell can
# never reach a new run's cluster (fixed ports would let an orphan corrupt a
# later run with concurrent traffic). grpc = base+i, raft = base+100+i,
# http = base+200+i, peer gRPC = base+400+i.
GRPC_BASE="${GRPC_BASE:-$(( 20000 + RANDOM % 10000 ))}"
RAFT_BASE=$(( GRPC_BASE + 100 ))
HTTP_BASE=$(( GRPC_BASE + 200 ))
MINIO_PORT=$(( GRPC_BASE + 300 ))
PEER_BASE=$(( GRPC_BASE + 400 ))
# Formance's digest-pinned MinIO mirror; it ships both minio and mc.
MINIO_IMAGE="ghcr.io/formancehq/minio:RELEASE.2025-10-15T17-29-55Z@sha256:69b55a1c1c5dc285ce04db96689f5b2102317fc77a50680a1874ca6efd1c87f9"

WORKDIR="$(mktemp -d "${TMPDIR:-/tmp}/model-test.XXXXXX")"
DRIVER_LOG="$WORKDIR/driver.log"
ASSERTIONS="$WORKDIR/assertions.json"
SERVER_BIN="$WORKDIR/ledger-server"
DRIVER_BIN="$WORKDIR/model-driver"
LEDGERCTL_BIN="$WORKDIR/ledgerctl"
DRIVER_PID=""
DRIVER_SUPERVISOR_PID=""
DRIVER_EXIT_RECORD="$WORKDIR/driver-exit"
DRIVER_EXIT_FAILED=0
DRIVER_EXIT_STATUS="unknown"
RECOVERY_FAILED=0
DRIVER_EXITED_EARLY=0
RESTORE_CYCLES=0
RESTORE_FAILED_CYCLES=0
POLICY_CYCLES=0
POLICY_FAILED_CYCLES=0

# --- Cluster policy (every node's flags) ------------------------------------
# The nodes start with the Antithesis cluster's filters and the server's other
# defaults. A policy request sets one setting at the revision the driver chose,
# then restarts every node onto them; the leader then commits the new policy.
# An empty setting leaves the flag, and so the server default, out.
POLICY_REQ="$WORKDIR/policy.req"
POLICY_RESP="$WORKDIR/policy.resp"
POLICY_REVISION=1
BLOOM_CATEGORIES="volumes metadata references ledgers boundaries transactions sink-configs numscript-versions numscript-contents ledger-metadata prepared-queries indexes"
for category in $BLOOM_CATEGORIES; do
	printf -v "BLOOM_KEYS_${category//-/_}" '%s' 0
	printf -v "BLOOM_RATE_${category//-/_}" '%s' 0.01
done
BLOOM_KEYS_volumes=1000000 BLOOM_KEYS_metadata=1000000 BLOOM_KEYS_references=1000000
POLICY_IDEMPOTENCY_TTL=""
POLICY_QUERY_CHECKPOINT_LIMIT=""
POLICY_METADATA_LIMITS=()
POLICY_ROTATION_THRESHOLD=""
POLICY_HASH_ALGORITHM=""
POLICY_BACKUP_HISTORY_LIMIT=""

# --- Restore cycle (single-node, --restore) -------------------------------
RESTORE_REQ="$WORKDIR/restore.req"
RESTORE_RESP="$WORKDIR/restore.resp"
RESTORED_DATA="$WORKDIR/restored-data"
MINIO_CONTAINER="model-minio-$$"
S3_BUCKET="backups"
S3_FLAGS=(
	--driver s3 --s3-bucket "$S3_BUCKET"
	--s3-endpoint "http://127.0.0.1:$MINIO_PORT" --s3-region us-east-1
	--s3-access-key-id minioadmin --s3-secret-access-key minioadmin
	--bucket-id "$CLUSTER_ID"
)

GRPC_PORTS=() RAFT_PORTS=() HTTP_PORTS=() PEER_PORTS=() NODE_DIRS=() SERVER_LOGS=() SERVER_PIDS=()
for i in $(seq 0 $(( NODES - 1 ))); do
	GRPC_PORTS+=( $(( GRPC_BASE + i )) )
	RAFT_PORTS+=( $(( RAFT_BASE + i )) )
	HTTP_PORTS+=( $(( HTTP_BASE + i )) )
	PEER_PORTS+=( $(( PEER_BASE + i )) )
	NODE_DIRS+=( "$WORKDIR/n$i" )
	SERVER_LOGS+=( "$WORKDIR/server-$i.log" )
	SERVER_PIDS+=( "" )
done

log() { echo "[run_model_test] $*"; }

cleanup() {
	# SIGTERM then SIGKILL so a driver/server that ignores or is slow to handle
	# the term signal cannot survive as an orphan polluting later runs.
	# Before the PID handshake completes, the supervisor owns child cleanup.
	if [ -z "$DRIVER_PID" ] && [ -n "$DRIVER_SUPERVISOR_PID" ]; then kill "$DRIVER_SUPERVISOR_PID" 2>/dev/null; fi
	[ -n "$DRIVER_PID" ] && kill "$DRIVER_PID" 2>/dev/null
	for pid in "${SERVER_PIDS[@]}"; do [ -n "$pid" ] && kill "$pid" 2>/dev/null; done
	sleep 1
	[ -n "$DRIVER_PID" ] && kill -9 "$DRIVER_PID" 2>/dev/null
	for pid in "${SERVER_PIDS[@]}"; do [ -n "$pid" ] && kill -9 "$pid" 2>/dev/null; done
	[ "$RESTORE" = 1 ] && stop_minio
	wait 2>/dev/null
	if [ -z "${KEEP_WORKDIR:-}" ]; then rm -rf "$WORKDIR"; else log "work dir kept at $WORKDIR"; fi
}
trap cleanup EXIT INT TERM

# --- MinIO (backup storage for --restore) ---------------------------------
start_minio() {
	docker rm -f "$MINIO_CONTAINER" >/dev/null 2>&1
	docker run -d --rm --name "$MINIO_CONTAINER" -p "127.0.0.1:$MINIO_PORT:9000" \
		-e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin \
		"$MINIO_IMAGE" server /data >/dev/null 2>&1 || return 1
	# Retry until MinIO is reachable, then create the bucket (idempotent). The
	# image's entrypoint launches minio, so override it to run mc from a shell.
	for _ in $(seq 1 30); do
		if docker run --rm --network host --entrypoint sh "$MINIO_IMAGE" -c \
			"mc alias set m http://127.0.0.1:$MINIO_PORT minioadmin minioadmin && mc mb --ignore-existing m/$S3_BUCKET" >/dev/null 2>&1; then
			return 0
		fi
		sleep 1
	done
	return 1
}
stop_minio() { docker rm -f "$MINIO_CONTAINER" >/dev/null 2>&1; }

# --- Restore orchestrator (single-node) -----------------------------------
# One cycle: checkpoint-backup the (quiesced) node, kill it, bootstrap the
# backup into a fresh store, then relaunch on it. The driver is
# paused across this and resumes against the restored node.
do_one_restore() {
	local srv="127.0.0.1:${GRPC_PORTS[0]}" out
	out="$("$LEDGERCTL_BIN" store backup --insecure --server "$srv" \
		"${S3_FLAGS[@]}" --sync --json --timeout 120s 2>&1)" \
		|| { log "restore: backup failed: $(printf '%s' "$out" | tail -1)"; return 1; }

	# A successful checkpoint can reuse every existing object. Require a
	# nonempty manifest, not a nonzero upload count.
	if command -v jq >/dev/null 2>&1; then
		local files
		if ! files="$(printf '%s' "$out" | jq -r '.totalFiles // 0' 2>/dev/null)" || [ -z "$files" ]; then
			log "restore: backup output is unreadable: $(printf '%s' "$out" | tail -1)"
			return 1
		fi
		if [ "$files" = 0 ]; then
			CYCLE_FAILURE="invariant: completed checkpoint backup reported no files: $(printf '%s' "$out" | head -c 300 | tr '\n' ' ')"
			log "restore: $CYCLE_FAILURE"
			return 1
		fi
	fi

	kill -9 "${SERVER_PIDS[0]}" 2>/dev/null; wait "${SERVER_PIDS[0]}" 2>/dev/null; SERVER_PIDS[0]=""

	# The relaunched node appends to the same log file; only leadership lines
	# past this offset count (see wait_leader).
	local log_offset
	log_offset=$(wc -c < "${SERVER_LOGS[0]}" 2>/dev/null || echo 0)

	rm -rf "$RESTORED_DATA"
	if ! "$LEDGERCTL_BIN" store bootstrap --data-dir "$RESTORED_DATA" "${S3_FLAGS[@]}" -y >>"$WORKDIR/restore.log" 2>&1; then
		log "restore: bootstrap failed; relaunching on original data"
		start_node 0 rejoin; wait_leader 0 "$log_offset"
		return 1
	fi

	# Swap the restored store in with a fresh WAL: on boot the RESTORED marker
	# makes the node self-bootstrap as a single voter from the rebuilt data.
	rm -rf "${NODE_DIRS[0]}/data" "${NODE_DIRS[0]}/wal"
	mv "$RESTORED_DATA" "${NODE_DIRS[0]}/data"
	start_node 0 bootstrap
	wait_leader 0 "$log_offset" || return 1
	log "restore: node back up on restored checkpoint store"
}

# service_restore_request handles one pending request, if any. Runs in the main
# shell (not a subshell) so start_node's SERVER_PIDS update is visible to cleanup.
service_restore_request() {
	[ "$RESTORE" = 1 ] || return 0
	# Atomic claim, mirroring the driver's withdraw-by-rename on lease expiry:
	# exactly one side gets the request.
	mv "$RESTORE_REQ" "$RESTORE_REQ.claimed" 2>/dev/null || return 0
	rm -f "$RESTORE_REQ.claimed"
	log "restore: cycle requested"
	CYCLE_FAILURE=err
	if do_one_restore; then
		RESTORE_CYCLES=$(( RESTORE_CYCLES + 1 ))
		printf 'ok\n' >"$RESTORE_RESP"
	else
		RESTORE_FAILED_CYCLES=$(( RESTORE_FAILED_CYCLES + 1 ))
		printf '%s\n' "$CYCLE_FAILURE" >"$RESTORE_RESP"
	fi
}

# apply_policy_setting SETTING VALUE... -- records one requested setting for
# the next node start, or fails on a malformed request.
apply_policy_setting() {
	local setting="$1" category
	shift
	case "$setting" in
		bloom-*)
			category="${setting#bloom-}"
			case " $BLOOM_CATEGORIES " in *" $category "*) ;; *) return 1 ;; esac
			[ "$#" -eq 2 ] || return 1
			printf -v "BLOOM_KEYS_${category//-/_}" '%s' "$1"
			printf -v "BLOOM_RATE_${category//-/_}" '%s' "$2"
			;;
		idempotency-ttl)
			[ "$#" -eq 1 ] || return 1
			POLICY_IDEMPOTENCY_TTL="$1"
			;;
		query-checkpoint-limit)
			[ "$#" -eq 1 ] || return 1
			POLICY_QUERY_CHECKPOINT_LIMIT="$1"
			;;
		metadata-limits)
			[ "$#" -eq 5 ] || return 1
			POLICY_METADATA_LIMITS=( "$@" )
			;;
		rotation-threshold)
			[ "$#" -eq 1 ] || return 1
			POLICY_ROTATION_THRESHOLD="$1"
			;;
		hash-algorithm)
			[ "$#" -eq 1 ] || return 1
			POLICY_HASH_ALGORITHM="$1"
			;;
		backup-history-limit)
			[ "$#" -eq 1 ] || return 1
			POLICY_BACKUP_HISTORY_LIMIT="$1"
			;;
		*) return 1 ;;
	esac
}

# service_policy_request handles one pending policy request, if any: it applies
# the setting at the requested revision and restarts every node onto it, one at
# a time so a quorum stays up. Runs in the main shell for the same reason as
# service_restore_request.
service_policy_request() {
	[ "$POLICY_INTERVAL" -gt 0 ] || return 0
	mv "$POLICY_REQ" "$POLICY_REQ.claimed" 2>/dev/null || return 0
	local kind revision setting values_line i log_offset ok=1
	local -a values=()
	read -r kind revision setting values_line < "$POLICY_REQ.claimed"
	read -r -a values <<< "${values_line:-}"
	rm -f "$POLICY_REQ.claimed" "$POLICY_RESP"
	if [ "$kind" != policy ] || ! [ "$revision" -gt "$POLICY_REVISION" ] 2>/dev/null || ! apply_policy_setting "$setting" "${values[@]}"; then
		printf 'invariant: malformed policy request\n' >"$POLICY_RESP"
		POLICY_FAILED_CYCLES=$(( POLICY_FAILED_CYCLES + 1 ))
		return 0
	fi
	POLICY_REVISION="$revision"
	log "policy: $setting ${values[*]} at revision $POLICY_REVISION; restarting every node"
	for (( i = 0; i < NODES; i++ )); do
		log_offset=$(wc -c < "${SERVER_LOGS[$i]}" 2>/dev/null || echo 0)
		kill -9 "${SERVER_PIDS[$i]}" 2>/dev/null; wait "${SERVER_PIDS[$i]}" 2>/dev/null; SERVER_PIDS[$i]=""
		start_node "$i" rejoin
		if [ "$NODES" -gt 1 ]; then
			{ wait_node_replicating "$i" "$RECOVER_TIMEOUT" && wait_healthy "$RECOVER_TIMEOUT"; } ||
				{ ok=0; RECOVERY_FAILED=1; break; }
		else
			wait_leader 0 "$log_offset" || { ok=0; break; }
		fi
	done
	if [ "$ok" = 1 ]; then
		POLICY_CYCLES=$(( POLICY_CYCLES + 1 ))
		printf 'ok\n' >"$POLICY_RESP"
	else
		log "policy: the cluster did not come back after the restart"
		POLICY_FAILED_CYCLES=$(( POLICY_FAILED_CYCLES + 1 ))
		printf 'err\n' >"$POLICY_RESP"
	fi
}

if [ ! -d "$REPO" ]; then
	echo "ERROR: REPO not found at $REPO (set REPO=...)" >&2
	exit 2
fi
if [ ! -d "$MODEL_HARNESS_REPO/tests/antithesis/workload" ]; then
	echo "ERROR: model harness not found under $MODEL_HARNESS_REPO (set MODEL_HARNESS_REPO=...)" >&2
	exit 2
fi

# --- Launch one node ------------------------------------------------------
# mode: bootstrap (new cluster) | join (learner via node 1's Raft transport,
# which serves peer discovery) | rejoin (restart from persisted state -- no
# --bootstrap, no --join).
start_node() {
	local i="$1" mode="$2" category keys rate
	local flags=( --cluster-policy-revision "$POLICY_REVISION" )
	[ -n "$POLICY_IDEMPOTENCY_TTL" ] && flags+=( --idempotency-ttl "$POLICY_IDEMPOTENCY_TTL" )
	[ -n "$POLICY_QUERY_CHECKPOINT_LIMIT" ] && flags+=( --query-checkpoint-limit "$POLICY_QUERY_CHECKPOINT_LIMIT" )
	[ "${#POLICY_METADATA_LIMITS[@]}" -eq 5 ] && flags+=(
		--metadata-max-entries "${POLICY_METADATA_LIMITS[0]}" --metadata-max-key-bytes "${POLICY_METADATA_LIMITS[1]}"
		--metadata-max-value-bytes "${POLICY_METADATA_LIMITS[2]}" --metadata-max-entity-bytes "${POLICY_METADATA_LIMITS[3]}"
		--metadata-max-command-bytes "${POLICY_METADATA_LIMITS[4]}" )
	[ -n "$POLICY_ROTATION_THRESHOLD" ] && flags+=( --cache-rotation-threshold "$POLICY_ROTATION_THRESHOLD" )
	[ -n "$POLICY_HASH_ALGORITHM" ] && flags+=( --hash-algorithm "$POLICY_HASH_ALGORITHM" )
	[ -n "$POLICY_BACKUP_HISTORY_LIMIT" ] && flags+=( --backup-history-limit "$POLICY_BACKUP_HISTORY_LIMIT" )
	case "$mode" in
		bootstrap) flags+=( --bootstrap ) ;;
		join)      flags+=( --join "127.0.0.1:${RAFT_PORTS[0]}" ) ;;
		rejoin)    ;;
	esac
	for category in $BLOOM_CATEGORIES; do
		keys="BLOOM_KEYS_${category//-/_}"; rate="BLOOM_RATE_${category//-/_}"
		[ "${!keys}" -gt 0 ] && flags+=( --bloom-"$category"-expected-keys "${!keys}" --bloom-"$category"-fp-rate "${!rate}" )
	done
	"$SERVER_BIN" run \
		--node-id "$(( i + 1 ))" \
		--cluster-id "$CLUSTER_ID" \
		--bind-addr "127.0.0.1:${RAFT_PORTS[$i]}" \
		--advertise-addr "127.0.0.1:${RAFT_PORTS[$i]}" \
		--grpc-port "${GRPC_PORTS[$i]}" \
		--grpc-peer-port "${PEER_PORTS[$i]}" \
		--http-port "${HTTP_PORTS[$i]}" \
		--wal-dir "${NODE_DIRS[$i]}/wal" \
		--data-dir "${NODE_DIRS[$i]}/data" \
		--raft-compaction-margin "$COMPACTION_MARGIN" \
		--maintenance-interval "$MAINTENANCE_INTERVAL" \
		--health-wal-threshold "$HEALTH_THRESHOLD" \
		--health-data-threshold "$HEALTH_THRESHOLD" \
		--backup-credentials-key "$BACKUP_CREDENTIALS_KEY" \
		${flags[@]+"${flags[@]}"} \
		>> "${SERVER_LOGS[$i]}" 2>&1 &
	SERVER_PIDS[$i]=$!
}

# Wait (bounded) for a node to log leader readiness, the point where its FSM
# has caught up and it admits writes; fail if it dies first. A caller
# relaunching a node passes the log's current byte size: server logs are
# appended across boots, so without the offset a readiness line from an
# earlier boot satisfies the check instantly.
wait_leader() {
	local i="$1" offset="${2:-0}"
	for _ in $(seq 1 60); do
		if tail -c +"$(( offset + 1 ))" "${SERVER_LOGS[$i]}" 2>/dev/null | grep -q "Leader ready"; then return 0; fi
		if ! kill -0 "${SERVER_PIDS[$i]}" 2>/dev/null; then
			echo "ERROR: node $(( i + 1 )) exited during startup:" >&2
			tail -20 "${SERVER_LOGS[$i]}" >&2
			return 1
		fi
		sleep 1
	done
	echo "ERROR: node $(( i + 1 )) did not acquire leadership within 60s:" >&2
	tail -20 "${SERVER_LOGS[$i]}" >&2
	return 1
}

# --- Cluster health (N>1) -------------------------------------------------
# Echoes "<leaderID> <voterCount>" from the first live node (node-id routing
# sends GetClusterState to the leader, so any live node yields the full set).
cluster_health() {
	local i out parsed
	for i in $(seq 0 $(( NODES - 1 ))); do
		[ -n "${SERVER_PIDS[$i]}" ] && kill -0 "${SERVER_PIDS[$i]}" 2>/dev/null || continue
		out="$("$LEDGERCTL_BIN" cluster status --insecure \
			--server "127.0.0.1:${GRPC_PORTS[$i]}" --json --timeout 3s 2>/dev/null)" || continue
		[ -n "$out" ] || continue
		if command -v jq >/dev/null 2>&1; then
			parsed="$(printf '%s' "$out" | jq -r '"\(.leader // 0) \([.nodes[]? | select(.suffrage=="Voter")] | length)"' 2>/dev/null)"
		else
			local leader voters
			leader="$(printf '%s' "$out" | grep -oE '"leader": [0-9]+' | head -1 | grep -oE '[0-9]+$')"
			voters="$(printf '%s' "$out" | grep -c '"suffrage": "Voter"')"
			parsed="${leader:-0} ${voters:-0}"
		fi
		if [ -n "$parsed" ] && [ "$parsed" != "0 0" ]; then printf '%s\n' "$parsed"; return 0; fi
	done
	printf '0 0\n'
}

# Wait until there is a leader and all NODES are voters, bounded by $1 seconds.
wait_healthy() {
	local timeout="${1:-$RECOVER_TIMEOUT}" deadline leader voters
	deadline=$(( $(date +%s) + timeout ))
	while [ "$(date +%s)" -lt "$deadline" ]; do
		read -r leader voters < <(cluster_health)
		if [ "${leader:-0}" != "0" ] && [ "${voters:-0}" -eq "$NODES" ]; then return 0; fi
		sleep 1
	done
	return 1
}

# Wait until node $1 serves requests and the leader replicates to it in
# steady state, bounded by $2 seconds. A killed node stays a voter, so
# wait_healthy alone can pass before its replacement has rejoined.
wait_node_replicating() {
	local i="$1" timeout="${2:-$RECOVER_TIMEOUT}" deadline out
	deadline=$(( $(date +%s) + timeout ))
	while [ "$(date +%s)" -lt "$deadline" ]; do
		out="$("$LEDGERCTL_BIN" cluster status --insecure \
			--server "127.0.0.1:${GRPC_PORTS[$i]}" --json --timeout 3s 2>/dev/null)" &&
			printf '%s' "$out" | jq -e --argjson id "$(( i + 1 ))" \
				'.nodes[]? | select(.id == $id) | .progress | .state == "Replicate" and .recentActive' \
				>/dev/null 2>&1 && return 0
		sleep 1
	done
	return 1
}

# The assertions that count as findings, by assertion class. Shared by the
# in-run fail-fast poll and the end-of-run report so the two cannot disagree.
#
# Always / AlwaysOrUnreachable / Unreachable are universal: one false
# evaluation is a failure, here and on the platform alike.
#
# Sometimes is existential -- satisfied by a single true evaluation anywhere in
# the run -- so an individual false is normal and is NOT a finding. Its failure
# mode is the opposite one, never satisfied at all, which the report checks
# separately over the coverage probes.
#
# The exception is the shared internal helpers, whose Sometimes assertions are
# invariants wearing the wrong primitive: `assert.Sometimes(IsTolerated(err),
# ...)` in internal/ledger.go claims every call either succeeds or fails
# transiently. On the platform, fault injection can legitimately break a single
# attempt; locally there is none and the gRPC interceptors retry transients to
# a definitive outcome, so the condition must hold on every call and a false is
# a genuine non-transient failure. They keep universal treatment until they are
# retyped to AlwaysOrUnreachable, which is what they actually assert.
# scripts/check-repo-invariants pins this list against those call sites.
STRICT_SOMETIMES='["should be able to create ledger","should always be able to get created ledger","should be able to get a random ledger"]'

failed_assertions() {
	[ -s "$ASSERTIONS" ] || return 0
	if command -v jq >/dev/null 2>&1; then
		jq -c --argjson strict "$STRICT_SOMETIMES" '
			select(.antithesis_assert.hit == true and .antithesis_assert.condition == false)
			| .antithesis_assert
			| select(.display_type != "Sometimes" or (.message as $m | $strict | index($m)))
			| {display_type, message, details}' "$ASSERTIONS" 2>/dev/null
		return 0
	fi

	# Without jq the class split is unavailable. Drop the coverage probes,
	# which are false by design, and treat every other false as a finding --
	# over-reporting a rare Sometimes beats missing a real invariant.
	grep -E '"hit":[[:space:]]*true' "$ASSERTIONS" 2>/dev/null \
		| grep -E '"condition":[[:space:]]*false' \
		| grep -v 'singleton_driver_model: coverage '
}

# True (0) when MODEL_FAIL_FAST is set and a finding is present in the output,
# optionally matching the MODEL_FAIL_FAST substring.
check_fail_fast() {
	case "$MODEL_FAIL_FAST" in ''|0|off|false|no) return 1 ;; esac
	[ -s "$ASSERTIONS" ] || return 1
	local ff
	ff="$(failed_assertions)"
	[ -n "$ff" ] || return 1
	if [ "$MODEL_FAIL_FAST" != "1" ]; then
		ff="$(printf '%s\n' "$ff" | grep -F "$MODEL_FAIL_FAST")"
	fi
	[ -n "$ff" ]
}

# True (0) only after the driver has processed a definitive server outcome
# through the model checker. Assertion registration and setup-only assertions
# are deliberately insufficient: they prove the process started, not that the
# conformance invariant ran.
has_verified_model_outcome() {
	[ -s "$ASSERTIONS" ] || return 1
	if command -v jq >/dev/null 2>&1; then
		jq -e 'select(.antithesis_assert.message == "singleton_driver_model: model outcome verified" and .antithesis_assert.hit == true and .antithesis_assert.condition == true)' \
			"$ASSERTIONS" >/dev/null 2>&1
		return
	fi

	grep -E '"message":[[:space:]]*"singleton_driver_model: model outcome verified"' "$ASSERTIONS" 2>/dev/null \
		| grep -E '"hit":[[:space:]]*true' \
		| grep -qE '"condition":[[:space:]]*true'
}

# ---------------------------------------------------------------------------
# Build (server + driver; ledgerctl only when a cluster needs health checks).
# ---------------------------------------------------------------------------
# --restore drives S3 backups (to MinIO), so the server and ledgerctl need the
# s3 build tag; the light default build stubs S3 out.
#
# Pebble's internal invariant checks (iterator bound violations, key ordering,
# ...) ride the `invariants` build tag — the Antithesis image gets them
# through -race, and a misuse they catch panics loudly there while an
# untagged build silently tolerates it. The local server is always built with
# the tag so both environments police the same store invariants; the cost is
# a few percent, not race-detector overhead.
# The server is deliberately NOT built with enable_antithesis_sdk. Only the
# driver is given ANTITHESIS_SDK_LOCAL_OUTPUT below, so server-side assertions
# have nowhere to go in this harness — arming it would buy no signal and cost
# throughput on a gate whose coverage probes depend on how much work the run
# completes.
server_tags="-tags invariants"
[ "$RESTORE" = 1 ] && server_tags="-tags invariants,s3"
build_cmd="go build $server_tags -o '$SERVER_BIN' . && "
if [ "$NODES" -gt 1 ] || [ "$RESTORE" = 1 ]; then
	build_cmd="${build_cmd}go build $server_tags -o '$LEDGERCTL_BIN' ./cmd/ledgerctl && "
fi
build_cmd="${build_cmd}cd '$MODEL_HARNESS_REPO/tests/antithesis/workload' && go build -tags enable_antithesis_sdk -o '$DRIVER_BIN' ./bin/cmds/model/singleton_driver_model"

# Build inside the nix dev shell for a reproducible toolchain — unless we are
# already in one (CI runs this as `nix develop .#ci --command just test-model-cluster`), in
# which case nesting another `nix develop` is redundant.
if [ -n "${IN_NIX_SHELL:-}" ]; then
	log "building (already in nix shell)..."
	build_runner=( bash -c "$build_cmd" )
else
	log "building (via nix develop)..."
	build_runner=( nix develop .#ci --command bash -c "$build_cmd" )
fi
if ! ( cd "$REPO" && "${build_runner[@]}" ) > "$WORKDIR/build.log" 2>&1; then
	echo "ERROR: build failed:" >&2
	cat "$WORKDIR/build.log" >&2
	exit 2
fi
log "build ok"

# ---------------------------------------------------------------------------
# Start the cluster: bootstrap node 1, then join the rest (if any).
# ---------------------------------------------------------------------------
log "bootstrapping node 1 (grpc :${GRPC_PORTS[0]})..."
start_node 0 bootstrap
log "waiting for node 1 leadership..."
wait_leader 0 || exit 2

if [ "$NODES" -gt 1 ]; then
	for (( i = 1; i < NODES; i++ )); do
		log "joining node $(( i + 1 )) (grpc :${GRPC_PORTS[$i]})..."
		start_node "$i" join
	done
	log "waiting for all $NODES nodes to become voters..."
	if ! wait_healthy 60; then
		echo "ERROR: cluster did not reach $NODES voters within 60s:" >&2
		for i in $(seq 0 $(( NODES - 1 ))); do tail -10 "${SERVER_LOGS[$i]}" >&2; done
		exit 2
	fi
	read -r leader voters < <(cluster_health)
	log "cluster ready: leader=$leader voters=$voters"
else
	log "server ready"
fi

# ---------------------------------------------------------------------------
# Restore setup (--restore): MinIO; each cycle publishes a complete checkpoint.
# ---------------------------------------------------------------------------
if [ "$RESTORE" = 1 ]; then
	log "starting MinIO (:$MINIO_PORT) for backup storage..."
	if ! start_minio; then echo "ERROR: MinIO did not start" >&2; exit 2; fi
	command -v jq >/dev/null 2>&1 || log "WARNING: jq not found; cannot verify checkpoint file count"
	log "restore cycle armed (interval ~${RESTORE_INTERVAL}s)"
fi

# ---------------------------------------------------------------------------
# Run the driver against all node(s).
# ---------------------------------------------------------------------------
ADDR_LIST="127.0.0.1:${GRPC_PORTS[0]}"
PEER_ADDR_LIST="127.0.0.1:${PEER_PORTS[0]}"
# A C-style loop, not `seq 1 $((NODES-1))`: BSD seq counts DOWN on an inverted
# range, so a single-node run would index a port that does not exist.
for (( i = 1; i < NODES; i++ )); do
	ADDR_LIST="$ADDR_LIST,127.0.0.1:${GRPC_PORTS[$i]}"
	PEER_ADDR_LIST="$PEER_ADDR_LIST,127.0.0.1:${PEER_PORTS[$i]}"
done

log "running driver for ${DURATION}s against $ADDR_LIST ..."
# MODEL_MAX_SECONDS makes the driver self-terminate even if this script never
# gets to signal it (defence-in-depth against orphaned drivers). A small buffer
# over DURATION lets the script-driven stop win in the normal case.
RESTORE_REQ_ENV="" RESTORE_RESP_ENV="" RESTORE_INTERVAL_ENV=""
if [ "$RESTORE" = 1 ]; then
	RESTORE_REQ_ENV="$RESTORE_REQ"; RESTORE_RESP_ENV="$RESTORE_RESP"; RESTORE_INTERVAL_ENV="$RESTORE_INTERVAL"
fi
POLICY_REQ_ENV="" POLICY_RESP_ENV="" POLICY_INTERVAL_ENV=""
if [ "$POLICY_INTERVAL" -gt 0 ]; then
	POLICY_REQ_ENV="$POLICY_REQ"; POLICY_RESP_ENV="$POLICY_RESP"; POLICY_INTERVAL_ENV="$POLICY_INTERVAL"
fi
# The supervisor records termination while the main shell may be blocked in a
# restart/recovery cycle beyond the requested duration. Keep the real child PID
# for cleanup; the FIFO makes this handoff blocking rather than a polling race.
deadline=$(( $(date +%s) + DURATION ))
driver_pid_pipe="$WORKDIR/driver-pid"
mkfifo "$driver_pid_pipe" || exit 2
# Open both ends before forking so a failed supervisor cannot strand the shell
# in open(2) before read's timeout takes effect. The driver does not inherit it.
exec 5<> "$driver_pid_pipe" || exit 2
(
	child=""
	trap '[ -n "$child" ] && kill "$child" 2>/dev/null; [ -n "$child" ] && kill -9 "$child" 2>/dev/null; wait 2>/dev/null; exit 130' INT TERM
	LEDGER_GRPC_ADDR="$ADDR_LIST" \
	LEDGER_PER_NODE_PEER_ADDR="$PEER_ADDR_LIST" \
	ANTITHESIS_SDK_LOCAL_OUTPUT="$ASSERTIONS" \
	MODEL_DEBUG="${MODEL_DEBUG:-}" \
	MODEL_DUMP_BATCHES="${MODEL_DUMP_BATCHES:-}" \
	MODEL_LEDGERS="${MODEL_LEDGERS:-}" \
	MODEL_WORKERS="${MODEL_WORKERS:-}" \
	MODEL_MAX_SECONDS="$(( DURATION + 15 ))" \
	MODEL_RESTORE_REQ="$RESTORE_REQ_ENV" \
	MODEL_RESTORE_RESP="$RESTORE_RESP_ENV" \
	MODEL_RESTORE_INTERVAL="$RESTORE_INTERVAL_ENV" \
	MODEL_POLICY_REQ="$POLICY_REQ_ENV" \
	MODEL_POLICY_RESP="$POLICY_RESP_ENV" \
	MODEL_POLICY_INTERVAL="$POLICY_INTERVAL_ENV" \
		"$DRIVER_BIN" 5>&- > "$DRIVER_LOG" 2>&1 &
	child=$!
	printf '%s\n' "$child" >&5
	exec 5>&-
	wait "$child"
	driver_status=$?
	printf '%s %s\n' "$(date +%s)" "$driver_status" > "$DRIVER_EXIT_RECORD.tmp"
	mv "$DRIVER_EXIT_RECORD.tmp" "$DRIVER_EXIT_RECORD"
) &
DRIVER_SUPERVISOR_PID=$!
if ! read -r -t 10 DRIVER_PID <&5; then
 DRIVER_PID=""
 echo "ERROR: model driver supervisor did not publish its child PID" >&2
 exit 2
fi
exec 5>&-
rm "$driver_pid_pipe"

# Monitor loop. For N>1, roll a restart every RESTART_INTERVAL (kill one node,
# rejoin, wait for full recovery before touching the next) -- quorum (N-1 of N)
# is preserved throughout. MODEL_FAIL_FAST stops the moment a finding appears.
restart_idx=0
cycle=0
next_restart=$(( $(date +%s) + RESTART_INTERVAL ))
while [ "$(date +%s)" -lt "$deadline" ]; do
	if [ -f "$DRIVER_EXIT_RECORD" ]; then break; fi
	if check_fail_fast; then log "fail-fast: model finding detected, stopping early"; break; fi

	if [ "$NODES" -gt 1 ] && [ "$RESTART_INTERVAL" -gt 0 ] && [ "$(date +%s)" -ge "$next_restart" ]; then
		i=$(( restart_idx % NODES )); restart_idx=$(( restart_idx + 1 )); cycle=$(( cycle + 1 ))
		read -r leader voters < <(cluster_health)
		role="follower"; [ "$leader" = "$(( i + 1 ))" ] && role="LEADER"
		log "cycle $cycle: killing node $(( i + 1 )) ($role); leader=$leader voters=$voters"
		kill -9 "${SERVER_PIDS[$i]}" 2>/dev/null
		wait "${SERVER_PIDS[$i]}" 2>/dev/null
		SERVER_PIDS[$i]=""
		# A long outage lets the leader compact its log past this node's last
		# index (the driver keeps writing on the surviving quorum), forcing a
		# snapshot install on rejoin; a short one rejoins by log replay.
		dead_min=$(( DEAD_TIME / 3 ))
		dead_for=$(( dead_min + RANDOM % (2 * (DEAD_TIME - dead_min) + 1) ))
		log "cycle $cycle: node $(( i + 1 )) down for ${dead_for}s"
		sleep "$dead_for"
		log "cycle $cycle: restarting node $(( i + 1 ))"
		start_node "$i" rejoin
		if wait_healthy "$RECOVER_TIMEOUT"; then
			read -r leader voters < <(cluster_health)
			log "cycle $cycle: recovered — leader=$leader voters=$voters"
		else
			log "cycle $cycle: CLUSTER DID NOT RECOVER to $NODES voters within ${RECOVER_TIMEOUT}s"
			RECOVERY_FAILED=1
			break
		fi
		next_restart=$(( $(date +%s) + RESTART_INTERVAL ))
		continue
	fi

	service_restore_request
	service_policy_request
	sleep 1
done

# Reap an already departed child before deciding whether to signal it. Its
# supervisor may still be publishing the exit record after wait returned.
if ! kill -0 "$DRIVER_PID" 2>/dev/null; then wait "$DRIVER_SUPERVISOR_PID"; fi

log "stopping driver..."
driver_stop_requested=0
if [ ! -f "$DRIVER_EXIT_RECORD" ]; then
	if kill "$DRIVER_PID" 2>/dev/null; then driver_stop_requested=1; fi
	for _ in $(seq 1 5); do kill -0 "$DRIVER_PID" 2>/dev/null || break; sleep 1; done
	if kill -9 "$DRIVER_PID" 2>/dev/null; then driver_stop_requested=1; fi
fi
wait "$DRIVER_SUPERVISOR_PID" || DRIVER_EXIT_FAILED=1
if read -r driver_exited_at DRIVER_EXIT_STATUS < "$DRIVER_EXIT_RECORD"; then
	if [ "$driver_exited_at" -lt "$deadline" ]; then DRIVER_EXITED_EARLY=1; fi
	# A nonzero spontaneous exit remains a failure even after the deadline.
	# TERM/KILL are expected only when this harness requested shutdown.
	if [ "$DRIVER_EXIT_STATUS" -ne 0 ]; then
		if [ "$driver_stop_requested" -eq 0 ] || { [ "$DRIVER_EXIT_STATUS" -ne 143 ] && [ "$DRIVER_EXIT_STATUS" -ne 137 ]; }; then DRIVER_EXIT_FAILED=1; fi
	fi
else
	DRIVER_EXIT_FAILED=1
fi
DRIVER_PID=""
DRIVER_SUPERVISOR_PID=""

# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------
echo
echo "================= model test report ================="
log "topology: $NODES node(s)"
[ "$NODES" -gt 1 ] && log "restart cycles completed: $cycle"
[ "$RESTORE" = 1 ] && log "restore cycles completed: $RESTORE_CYCLES ($RESTORE_FAILED_CYCLES failed)"
[ "$POLICY_INTERVAL" -gt 0 ] && log "cluster policy changes completed: $POLICY_CYCLES ($POLICY_FAILED_CYCLES failed)"

findings=0

# 1. Failed assertions from the driver model (see failed_assertions for how
# each assertion class is treated).
if [ -s "$ASSERTIONS" ]; then
	failed="$(failed_assertions)"
	if [ -n "$failed" ]; then
		echo "MODEL FINDINGS (failed assertions):"
		echo "$failed"
		findings=$((findings + $(printf '%s\n' "$failed" | grep -c .)))
	else
		echo "model findings: none"
	fi
else
	echo "WARNING: no assertion output produced at $ASSERTIONS"
	echo "         (driver may not have started -- check driver log below)"
fi

# 2. Driver panic / crash.
if grep -qE "panic:|fatal error:" "$DRIVER_LOG" 2>/dev/null; then
	echo
	echo "DRIVER CRASH:"
	grep -nE "panic:|fatal error:" "$DRIVER_LOG" | head -5
	sed -n '1,40p' "$DRIVER_LOG"
	findings=$((findings + 1))
fi

# 3. Server panic / crash on any node.
for i in $(seq 0 $(( NODES - 1 ))); do
	if grep -qE "panic:|fatal error:|Panicked:" "${SERVER_LOGS[$i]}" 2>/dev/null; then
		echo
		echo "SERVER CRASH (node $(( i + 1 ))):"
		grep -nE "panic:|fatal error:|Panicked:" "${SERVER_LOGS[$i]}" | head -5
		findings=$((findings + 1))
	fi
done

# 4. Cluster failed to recover after a restart (N>1).
if [ "$RECOVERY_FAILED" -ne 0 ]; then
	echo
	echo "CLUSTER RECOVERY FAILURE: did not return to $NODES voters after a restart"
	findings=$((findings + 1))
fi

# 5. Classify the supervised exit, not the time the restart loop noticed it.
# Recovery can finish after MODEL_MAX_SECONDS, when a clean watchdog exit is
# expected. A genuine early exit or unsuccessful late exit must still fail.
if [ "$DRIVER_EXITED_EARLY" -ne 0 ] && [ "$findings" -eq 0 ]; then
	echo
	echo "DRIVER EXITED EARLY: the model ran for less than the requested ${DURATION}s"
	echo "  (no assertion or crash recorded -- likely a setup/connection error; driver log:)"
	tail -20 "$DRIVER_LOG" 2>/dev/null
	findings=$((findings + 1))
fi

if [ "$DRIVER_EXIT_FAILED" -ne 0 ]; then
	echo
	echo "DRIVER EXIT FAILED: status $DRIVER_EXIT_STATUS (or missing supervisor record)"
	findings=$((findings + 1))
fi

# 6. A live process and the absence of failed assertions do not prove that the
# model checker processed an outcome. setupLedgers runs before Checker exists,
# so registration-only or setup-only output must not satisfy this gate. Avoid
# adding a second finding when an earlier failure already explains the run.
if ! has_verified_model_outcome && [ "$findings" -eq 0 ]; then
	echo
	echo "NO VERIFIED MODEL OUTCOMES: the driver completed no model-conformance check"
	echo "  (process liveness and setup assertions are not model-result evidence)"
	findings=$((findings + 1))
fi

# 7. --restore ran zero cycles: the restore path was never exercised, so a
# green run says nothing about checkpoint restore -- that vacuous pass is itself a
# failure. Skipped when a finding already stopped the run early (fail-fast
# legitimately preempts the first cycle).
if [ "$RESTORE" = 1 ] && [ "$RESTORE_CYCLES" -eq 0 ] && [ "$findings" -eq 0 ]; then
	echo
	echo "NO RESTORE CYCLES: --restore was requested but no backup/restore cycle completed"
	echo "  (duration ${DURATION}s vs first cycle within ~$(( RESTORE_INTERVAL * 3 / 2 ))s; increase the duration)"
	findings=$((findings + 1))
fi

# 8. A restore cycle failed mid-run (backup RPC, no checkpoint files, bootstrap, or the
# post-restore leader wait). The driver resumes so later cycles still run, but
# a broken restore path is a defect regardless of how many cycles succeeded.
if [ "$RESTORE" = 1 ] && [ "$RESTORE_FAILED_CYCLES" -gt 0 ]; then
	echo
	echo "RESTORE CYCLE FAILURES: $RESTORE_FAILED_CYCLES cycle(s) failed (see 'restore:' lines above)"
	findings=$((findings + 1))
fi

# 9. Report coverage probes that were registered but never satisfied. A
# Sometimes is existential, so its failure mode is "never true anywhere in the
# run". The required set is the registrations themselves (the driver emits every
# probe with hit:false before the first query), so nothing is duplicated here
# and the two cannot drift.
#
# The local run is one short linear trajectory with no guidance. Missing a rare
# probe there is useful coverage evidence, but not a deterministic correctness
# finding: requiring every probe makes CI depend on random generator choices.
# Antithesis explores a branching tree, steers toward unsatisfied probes, and is
# the authoritative exhaustive-coverage environment.
unsatisfied_coverage() {
	[ -s "$ASSERTIONS" ] || return 0
	command -v jq >/dev/null 2>&1 || return 0

	# The output carries non-assertion lines (the SDK version block), so the
	# message is matched only where one exists: an unguarded startswith aborts
	# jq, and with stderr silenced the gate would then pass vacuously.
	jq -r -s '
		[.[] | .antithesis_assert
		 | select(type == "object" and (.message | type) == "string")
		 | select(.message | startswith("singleton_driver_model: coverage "))] as $c
		| ([$c[] | select(.hit == false) | .message] | unique) as $registered
		| ([$c[] | select(.hit == true and .condition == true) | .message] | unique) as $satisfied
		| $registered - $satisfied
		| .[]' "$ASSERTIONS" 2>/dev/null
}

if [ "$findings" -eq 0 ]; then
	missing="$(unsatisfied_coverage)"
	if [ -n "$missing" ]; then
		echo
		echo "COVERAGE PROBES NOT SATISFIED IN THIS RUN: the oracle predicted no served page for"
		printf '  %s\n' "$missing"
		echo "  (diagnostic only for this unguided run; Antithesis enforces exhaustive coverage)"
	fi
fi

echo "-----------------------------------------------------"
if [ "$findings" -eq 0 ]; then
	echo "RESULT: PASS (no findings)"
	echo "====================================================="
	exit 0
fi
echo "RESULT: FAIL ($findings finding(s))"
echo "  driver log:  $DRIVER_LOG"
echo "  server logs: ${SERVER_LOGS[*]}"
echo "  assertions:  $ASSERTIONS"
echo "  (re-run with KEEP_WORKDIR=1 to preserve these)"
echo "====================================================="
exit 1
