#!/usr/bin/env bash
#
# restore-orchestrator.sh -- services the model driver's restore rendezvous in
# the Antithesis k8s environment, as a sidecar in the workload pod.
#
# The driver (singleton_driver_model) quiesces itself, writes MODEL_RESTORE_REQ
# on the shared volume, and waits for MODEL_RESTORE_RESP. One cycle here is a
# full disaster-recovery pass through the operator:
#
#   1. flushed checkpoint backup at the quiesce point (exec ledgerctl in a ledger pod)
#   2. tear the cluster down: delete the Cluster CR and every PVC
#   3. re-create the Cluster in restore mode (1 replica) with its original
#      backup credentials key Secret, exec `ledgerctl restore download` +
#      `restore finalize`
#   4. flip the Cluster back to normal mode: pod 0 self-bootstraps from the
#      restored store (RESTORED marker), the other replicas join fresh and
#      snapshot-install the restored state
#   5. answer ok/err; the driver resumes and its ordinary model checks validate
#      the restored checkpoint state
#
# The declarative parts (pod restarts, mode switches, membership) converge via
# the operator no matter what faults hit the ledger pods; the imperative execs
# are retried here. This sidecar itself is exempt from fault injection. On any
# failure the normal-mode Cluster spec is re-applied so the driver never
# resumes against a cluster stuck in restore mode.
#
# Each cycle captures a complete checkpoint after the driver quiesces.
#
# It also services the driver's policy rendezvous (MODEL_POLICY_REQ/RESP), when
# set: one request names a cluster policy setting and the revision to carry it,
# so the leader commits it while the driver keeps writing. Both rendezvous are
# served by one loop, so a policy change never overlaps a restore.
#
# In the background, it times every ledger pod stop, from the deletion request
# until the pod is gone, as hits of one assertion per stop-time bucket.
set -uo pipefail

NS="${NAMESPACE:-default}"
CLUSTER="${CLUSTER_NAME:-ledger}"
REPLICAS="${CLUSTER_REPLICAS:-3}"
REQ="${MODEL_RESTORE_REQ:?MODEL_RESTORE_REQ must be set}"
RESP="${MODEL_RESTORE_RESP:?MODEL_RESTORE_RESP must be set}"
POLICY_REQ="${MODEL_POLICY_REQ:-}"
POLICY_RESP="${MODEL_POLICY_RESP:-}"

STS="ledger-$CLUSTER"
POD_PREFIX="ledger-$CLUSTER"
NORMAL_SPEC=/tmp/cluster-normal.json
RESTORE_SPEC=/tmp/cluster-restore.json
# The operator's per-Cluster backup credentials key. Deleting the Cluster
# garbage-collects it, while the re-created Cluster keeps the key fingerprint
# annotation, so the operator reconciles nothing until the original key is back.
KEY_SECRET="$STS-backup-credentials-key"
KEY_DATA=/tmp/backup-credentials-key.b64
# Set while the live Cluster may differ from the cached specs; a restore then
# re-captures them before tearing anything down.
SPECS_STALE=0

S3_ARGS=(
	--s3-bucket backups --s3-endpoint "http://minio.$NS.svc:9000"
	--s3-region us-east-1 --s3-access-key-id minioadmin --s3-secret-access-key minioadmin
)
BACKUP_ARGS=(--driver s3 "${S3_ARGS[@]}" --sync)

log() { echo "[restore-orchestrator] $*"; }

k() { kubectl -n "$NS" "$@"; }

# Upper bounds, in seconds, of the ledger pod stop-time buckets. The last is
# the ledger's default --total-stop-timeout.
STOP_BUCKETS=(2 5 10 25)
# Ledger pods being deleted, one "UID REQUESTED NAME" line each, REQUESTED
# being when their deletion was requested.
STOP_PENDING=""

# stop_bucket SECONDS -- prints the assertion message of SECONDS' bucket.
stop_bucket() {
	local lo=0 hi
	for hi in "${STOP_BUCKETS[@]}"; do
		if [ "$1" -lt "$hi" ]; then
			printf 'ledger pod stop took %s-%ss\n' "$lo" "$hi"
			return
		fi
		lo="$hi"
	done
	printf 'ledger pod stop took %ss or more\n' "$lo"
}

# emit_assertion MESSAGE HIT DETAILS -- writes an always-true assertion to the
# Antithesis SDK fallback output, so its example count is how often MESSAGE
# was reached and it never fails a run. HIT=false only declares it.
emit_assertion() {
	[ -n "${ANTITHESIS_OUTPUT_DIR:-}" ] || return 0
	jq -nc --arg m "$1" --argjson hit "$2" --argjson d "$3" '{antithesis_assert: {
		id: $m, message: $m, assert_type: "always", display_type: "AlwaysOrUnreachable",
		hit: $hit, must_hit: false, condition: true, details: $d,
		location: {class: "", function: "poll_pod_stops", file: "tests/antithesis/workload/restore-orchestrator.sh",
			begin_line: 0, begin_column: 0}}}' >> "$ANTITHESIS_OUTPUT_DIR/sdk.jsonl"
}

declare_stop_buckets() {
	local lo=0 hi
	for hi in "${STOP_BUCKETS[@]}"; do
		emit_assertion "$(stop_bucket "$lo")" false '{}'
		lo="$hi"
	done
	emit_assertion "$(stop_bucket "$lo")" false '{}'
}

# poll_pod_stops NOW -- records each ledger pod that finished stopping since
# the last poll as one hit of its stop-time bucket: from the deletion request
# until the pod is gone, which is what a rollout or a teardown waits per pod.
# deletionTimestamp is the grace deadline, so the request is that minus the
# grace period.
poll_pod_stops() {
	local now="$1" out uid at pod line seconds deleting=""
	out=$(k get pods -o json | jq -r --arg prefix "$POD_PREFIX-" '.items[]
		| select((.metadata.name | startswith($prefix)) and .metadata.deletionTimestamp != null)
		| "\(.metadata.uid) \((.metadata.deletionTimestamp | fromdateiso8601) - (.metadata.deletionGracePeriodSeconds // 0)) \(.metadata.name)"') || return 0
	while read -r uid at pod; do
		[ -n "$uid" ] || continue
		if line=$(grep -m1 "^$uid " <<< "$STOP_PENDING"); then
			deleting+="$line"$'\n'
		else
			deleting+="$uid $at $pod"$'\n'
		fi
	done <<< "$out"
	while read -r uid at pod; do
		[ -n "$uid" ] || continue
		if grep -q "^$uid " <<< "$deleting"; then
			continue
		fi
		seconds=$(( now - at ))
		[ "$seconds" -ge 0 ] || seconds=0
		log "pod $pod stopped in ${seconds}s"
		emit_assertion "$(stop_bucket "$seconds")" true \
			"$(jq -nc --arg pod "$pod" --argjson s "$seconds" '{pod: $pod, seconds: $s}')"
	done <<< "$STOP_PENDING"
	STOP_PENDING="$deleting"
}

watch_pod_stops() {
	declare_stop_buckets
	while true; do
		poll_pod_stops "$(date +%s)"
		sleep 1
	done
}

# exec_ledgerctl POD ARGS... -- runs ledgerctl inside a ledger pod with the
# pod-local server address and cluster credentials (the operator-e2e idiom).
# Bounded by coreutils timeout rather than ledgerctl's --timeout: not every
# subcommand defines that flag (restore download does not), and a uniform
# client-side bound also covers a hung exec stream.
exec_ledgerctl() {
	local pod="$1"; shift
	k exec "$pod" -c ledger -- /bin/sh -c \
		"timeout 300 ./ledgerctl $* --server 127.0.0.1:8888 --insecure --auth-token \"\$CLUSTER_SECRET\""
}

# retry N CMD... -- runs CMD up to N times, 5s apart.
retry() {
	local n="$1" i=1; shift
	while true; do
		"$@" && return 0
		[ "$i" -ge "$n" ] && return 1
		i=$(( i + 1 ))
		sleep 5
	done
}

# backup_exec KIND -- runs a backup command against any live ledger pod (the
# RPC needs a reachable server; retrying across pods covers a dead one). The
# command's --json output is left in $BACKUP_OUT for callers that inspect it.
BACKUP_OUT=/tmp/last-backup.json
backup_exec() {
	local kind="$1" i
	for i in $(seq 0 $(( REPLICAS - 1 ))); do
		if exec_ledgerctl "$POD_PREFIX-$i" "$kind" "${BACKUP_ARGS[*]}" --json \
			> "$BACKUP_OUT" 2> "$BACKUP_OUT.err"; then
			return 0
		fi
		# ledgerctl reports its own errors on stdout.
		log "$kind via $POD_PREFIX-$i failed; trying next pod: $(tail -c 300 "$BACKUP_OUT" 2>/dev/null) $(tail -c 300 "$BACKUP_OUT.err" 2>/dev/null)"
	done
	return 1
}

wait_ready_replicas() {
	local want="$1" deadline=$(( $(date +%s) + ${2:-600} ))
	while [ "$(date +%s)" -lt "$deadline" ]; do
		[ "$(k get statefulset "$STS" -o jsonpath='{.status.readyReplicas}' 2>/dev/null)" = "$want" ] && return 0
		sleep 5
	done
	return 1
}

wait_pod_running() {
	local pod="$1" deadline=$(( $(date +%s) + ${2:-300} ))
	while [ "$(date +%s)" -lt "$deadline" ]; do
		[ "$(k get pod "$pod" -o jsonpath='{.status.phase}' 2>/dev/null)" = "Running" ] && return 0
		sleep 5
	done
	return 1
}

# capture_specs -- snapshots the live Cluster CR as the normal-mode spec and
# derives the restore-mode variant. Runs at startup and after every policy
# change; the CR is deleted and re-created from these on every restore cycle.
# The cached pair is replaced only once both specs are complete. It also
# caches the backup credentials key, which never changes for a Cluster.
capture_specs() {
	local key
	key=$(k get secret "$KEY_SECRET" -o jsonpath='{.data.backup-credentials-key}') || return 1
	[ -n "$key" ] || return 1
	k get cluster "$CLUSTER" -o json \
		| jq 'del(.status, .metadata.resourceVersion, .metadata.uid,
		          .metadata.generation, .metadata.creationTimestamp,
		          .metadata.managedFields)' > "$NORMAL_SPEC.tmp" || return 1
	jq -e '.spec | objects' "$NORMAL_SPEC.tmp" >/dev/null || return 1
	jq '.spec.restore = true | .spec.replicas = 1' "$NORMAL_SPEC.tmp" > "$RESTORE_SPEC.tmp" || return 1
	printf '%s' "$key" > "$KEY_DATA" || return 1
	mv "$NORMAL_SPEC.tmp" "$NORMAL_SPEC" && mv "$RESTORE_SPEC.tmp" "$RESTORE_SPEC"
}

# restore_key_secret -- re-creates the cached backup credentials key Secret,
# controlled by the live Cluster: the operator neither adopts an unowned
# Secret nor reconciles a Cluster whose recorded key is missing.
restore_key_secret() {
	local uid
	uid=$(k get cluster "$CLUSTER" -o jsonpath='{.metadata.uid}') || return 1
	[ -n "$uid" ] || return 1
	jq -n --arg name "$KEY_SECRET" --arg ns "$NS" --arg cluster "$CLUSTER" --arg uid "$uid" \
		--arg apiVersion "$(jq -r .apiVersion "$NORMAL_SPEC")" --rawfile key "$KEY_DATA" \
		'{apiVersion: "v1", kind: "Secret",
		  metadata: {name: $name, namespace: $ns, ownerReferences: [{
		    apiVersion: $apiVersion, kind: "Cluster", name: $cluster, uid: $uid,
		    controller: true}]},
		  data: {"backup-credentials-key": $key}}' \
		| k apply -f -
}

# teardown_cluster is idempotent and succeeds only once the CR, pods, and
# volume claims are verifiably gone — callers retry it until then. A lingering
# claim would hand the re-created pod its old store back, silently voiding the
# checkpoint coverage the cycle claims.
teardown_cluster() {
	k delete cluster "$CLUSTER" --ignore-not-found --wait=true --timeout=120s || return 1
	local i
	for i in $(seq 0 $(( REPLICAS - 1 ))); do
		k wait --for=delete "pod/$POD_PREFIX-$i" --timeout=120s 2>/dev/null || true
	done
	for i in $(seq 0 $(( REPLICAS - 1 ))); do
		k delete pvc "wal-$POD_PREFIX-$i" "data-$POD_PREFIX-$i" \
			--ignore-not-found --wait=true --timeout=120s || return 1
	done
	for i in $(seq 0 $(( REPLICAS - 1 ))); do
		[ -z "$(k get pvc "wal-$POD_PREFIX-$i" "data-$POD_PREFIX-$i" \
			--ignore-not-found -o name 2>/dev/null)" ] || return 1
	done
	# Still controlled by the deleted Cluster, the key Secret would conflict
	# with the re-created one.
	k wait --for=delete "secret/$KEY_SECRET" --timeout=120s 2>/dev/null || true
	[ -z "$(k get secret "$KEY_SECRET" --ignore-not-found -o name 2>/dev/null)" ] || return 1
}

# step_failure OUTPUT -- the CLI's own ERROR lines when it printed any (its
# trailing output is a rendered table or a progress bar), else the tail.
step_failure() {
	local errs
	errs=$(printf '%s' "$1" | grep 'ERROR' | tail -c 400)
	if [ -n "$errs" ]; then printf '%s' "$errs"; else printf '%s' "$1" | tail -c 200; fi
}

# The exec's response can be lost mid-step (network partition, bounded client)
# while the server-side operation completed. A lost download response is safe
# to recover from because the next download reports "already downloaded". A
# lost finalize response is different: after a server restart the in-memory
# staging flags are gone, so "no backup downloaded" is also the response for a
# finalization that never committed. Only the durable checkpoint + RESTORED
# marker prove that the intended restore reached its commit point.
download_step() {
	local out
	out=$(exec_ledgerctl "$POD_PREFIX-0" "restore download" "${S3_ARGS[*]}" 2>&1) && return 0
	case "$out" in *"already downloaded"*) return 0 ;; esac
	log "download attempt failed: $(step_failure "$out")"
	return 1
}

finalize_step() {
	local out
	out=$(exec_ledgerctl "$POD_PREFIX-0" "restore finalize --yes" 2>&1) && {
		restore_commit_proof || {
			log "restore finalize returned success without a durable checkpoint and RESTORED marker"
			return 1
		}
		return 0
	}
	case "$out" in
	*"no backup downloaded"*)
		if restore_commit_proof; then
			log "restore finalize response was lost after durable commit"
			return 0
		fi
		;;
	esac
	log "finalize attempt failed: $(step_failure "$out")"
	return 1
}

# restore_commit_proof verifies the server's durable finalization boundary.
# RESTORED is written only after checkpoints/0 is atomically published, and the
# restore-mode PVC is fresh for each cycle, so this proof belongs to the backup
# just downloaded rather than to a stale prior restore.
restore_commit_proof() {
	local marker
	marker=$(k exec "$POD_PREFIX-0" -c ledger -- /bin/sh -c \
		'test -s /data/app/RESTORED && test -d /data/app/checkpoints/0 && cat /data/app/RESTORED' \
		2>/dev/null) || return 1
	printf '%s\n' "$marker" | jq -e '.lastAppliedIndex > 0' >/dev/null 2>&1
}

# restore_from_backup -- one attempt at the post-teardown choreography:
# restore-mode cluster, download + finalize, flip back to the full cluster.
restore_from_backup() {
	k apply -f "$RESTORE_SPEC" || { log "applying restore-mode cluster failed"; return 1; }
	retry 5 restore_key_secret || { log "restoring the backup credentials key Secret failed"; return 1; }
	wait_pod_running "$POD_PREFIX-0" || { log "restore-mode pod never ran"; return 1; }

	retry 5 download_step || { log "restore download failed"; return 1; }
	retry 5 finalize_step || { log "restore finalize failed"; return 1; }

	k apply -f "$NORMAL_SPEC" || { log "applying normal-mode cluster failed"; return 1; }
	# The restore-mode pod does not roll on its own after the spec flip, so it
	# is bounced here. Graceful delete only: it keeps the pod object (and the
	# StatefulSet from creating the replacement) until the old container has
	# actually exited — a force delete drops the object immediately while the
	# kubelet is still killing the container, and the replacement then boots
	# into the old process's live Pebble lock ("resource temporarily
	# unavailable", exit 1) and gets flagged as an unexpected container exit.
	sleep 5
	k delete pod "$POD_PREFIX-0" --wait=true --timeout=120s 2>/dev/null || true
	wait_ready_replicas "$REPLICAS" || { log "cluster did not return to $REPLICAS ready replicas"; return 1; }
}

# do_one_restore has two phases with different failure semantics. Before the
# teardown a failure leaves the running cluster untouched, so the cycle just
# reports err and the driver carries on. From the teardown onward the driver's
# committed state exists ONLY in the backup — releasing the driver against a
# fresh empty cluster would make every model check diverge — so the restore is
# retried until it lands, however long that takes (the run's duration bounds
# it; the driver's lease expiry just parks it on transient retries meanwhile).
do_one_restore() {
	if [ "$SPECS_STALE" = 1 ]; then
		retry 10 capture_specs || { log "cached cluster spec is stale; not tearing down"; return 1; }
		SPECS_STALE=0
	fi

	# The model is quiesced, so this checkpoint captures its committed state.
	retry 3 backup_exec "store backup" || { log "checkpoint backup failed"; return 1; }

	# Object deduplication can make filesUploaded zero. Require an actual
	# checkpoint inventory before destroying the source cluster. Output that
	# does not parse can be a cut exec stream; a parsed completed result
	# without files breaks the CLI contract under any fault.
	local files
	if ! files=$(jq -r '.totalFiles // 0' "$BACKUP_OUT" 2>/dev/null) || [ -z "$files" ]; then
		log "checkpoint backup output is unreadable; failing cycle: $(head -c 300 "$BACKUP_OUT" 2>/dev/null)"
		return 1
	fi
	if [ "$files" = 0 ]; then
		CYCLE_FAILURE="invariant: completed checkpoint backup reported no files: $(head -c 300 "$BACKUP_OUT" | tr '\n' ' ')"
		log "$CYCLE_FAILURE"
		return 1
	fi

	# Point of no return: the quiesce-point backup above is verified, so the
	# data survives whatever happens to the cluster from here. The restore is
	# only entered on a verified-complete teardown — booting the restore-mode
	# pod with any old storage left would serve stale data as "restored".
	local attempt=1
	until teardown_cluster; do
		attempt=$(( attempt + 1 ))
		log "teardown incomplete; retrying until the old store is verifiably gone (attempt $attempt)"
		sleep 10
	done

	attempt=1
	until restore_from_backup; do
		attempt=$(( attempt + 1 ))
		log "restore attempt failed; the data now lives only in the backup — retrying (attempt $attempt)"
		# Clear whatever half-state the attempt left so the next one starts clean.
		until teardown_cluster; do sleep 10; done
		sleep 10
	done
	log "cluster back up on the restored checkpoint store"
}

# wait_sts_generation_above GEN -- waits for the operator to roll a new pod
# template into the StatefulSet, so a following rollout status observes the
# new revision instead of the finished old one.
wait_sts_generation_above() {
	local gen="$1" deadline=$(( $(date +%s) + 300 ))
	while [ "$(date +%s)" -lt "$deadline" ]; do
		[ "$(k get statefulset "$STS" -o jsonpath='{.metadata.generation}' 2>/dev/null)" -gt "$gen" ] 2>/dev/null && return 0
		sleep 2
	done
	return 1
}

# bloom_field CATEGORY -- the spec.bloom field of a Bloom filter flag name.
bloom_field() {
	case "$1" in
		volumes|metadata|references|ledgers|boundaries|transactions|indexes) printf '%s' "$1" ;;
		sink-configs) printf sinkConfigs ;;
		numscript-versions) printf numscriptVersions ;;
		numscript-contents) printf numscriptContents ;;
		ledger-metadata) printf ledgerMetadata ;;
		prepared-queries) printf preparedQueries ;;
		*) return 1 ;;
	esac
}

# policy_patch REVISION SETTING VALUE... -- prints the Cluster merge patch that
# sets one policy setting at REVISION, or fails on a malformed request.
policy_patch() {
	local revision="$1" setting="$2" field
	shift 2
	case "$setting" in
		bloom-*)
			[ "$#" -eq 2 ] && field=$(bloom_field "${setting#bloom-}") || return 1
			jq -nc --argjson v "$revision" --arg c "$field" --argjson k "$1" --arg r "$2" \
				'{spec: {clusterPolicyRevision: $v, bloom: {($c): {expectedKeys: $k, fpRate: $r}}}}'
			;;
		idempotency-ttl)
			[ "$#" -eq 1 ] || return 1
			jq -nc --argjson v "$revision" --arg d "$1" '{spec: {clusterPolicyRevision: $v, idempotencyTTL: $d}}'
			;;
		query-checkpoint-limit)
			[ "$#" -eq 1 ] || return 1
			jq -nc --argjson v "$revision" --argjson n "$1" '{spec: {clusterPolicyRevision: $v, queryCheckpointLimit: $n}}'
			;;
		metadata-limits)
			[ "$#" -eq 5 ] || return 1
			jq -nc --argjson v "$revision" --argjson e "$1" --argjson k "$2" --argjson l "$3" --argjson n "$4" --argjson c "$5" \
				'{spec: {clusterPolicyRevision: $v, metadataMaxEntries: $e, metadataMaxKeyBytes: $k,
				         metadataMaxValueBytes: $l, metadataMaxEntityBytes: $n, metadataMaxCommandBytes: $c}}'
			;;
		rotation-threshold)
			[ "$#" -eq 1 ] || return 1
			jq -nc --argjson v "$revision" --argjson n "$1" '{spec: {clusterPolicyRevision: $v, cache: {rotationThreshold: $n}}}'
			;;
		hash-algorithm)
			[ "$#" -eq 1 ] || return 1
			jq -nc --argjson v "$revision" --arg a "$1" '{spec: {clusterPolicyRevision: $v, hashAlgorithm: $a}}'
			;;
		backup-history-limit)
			[ "$#" -eq 1 ] || return 1
			jq -nc --argjson v "$revision" --argjson n "$1" '{spec: {clusterPolicyRevision: $v, backupHistoryLimit: $n}}'
			;;
		*) return 1 ;;
	esac
}

# do_one_policy PATCH -- applies one policy patch, waits for the operator's
# rolling restart, and re-captures the normal-mode spec so a later restore
# re-creates the Cluster with it.
do_one_policy() {
	local patch="$1" gen
	gen=$(k get statefulset "$STS" -o jsonpath='{.metadata.generation}') || return 1
	SPECS_STALE=1
	k patch cluster "$CLUSTER" --type merge -p "$patch" || { log "policy: patch refused"; return 1; }
	retry 10 capture_specs || { log "policy: cannot re-capture the cluster spec"; return 1; }
	SPECS_STALE=0
	wait_sts_generation_above "$gen" || { log "policy: operator never rolled the StatefulSet"; return 1; }
	k rollout status "statefulset/$STS" --timeout=900s || { log "policy: rolling restart did not finish"; return 1; }
}

# service_policy_request handles one pending policy request, if any.
service_policy_request() {
	[ -n "$POLICY_REQ" ] && [ -n "$POLICY_RESP" ] || return 1
	mv "$POLICY_REQ" "$POLICY_REQ.claimed" 2>/dev/null || return 1
	local kind revision setting values_line patch
	local -a values=()
	read -r kind revision setting values_line < "$POLICY_REQ.claimed"
	read -r -a values <<< "${values_line:-}"
	rm -f "$POLICY_REQ.claimed" "$POLICY_RESP"
	log "policy change requested: revision $revision $setting ${values[*]}"
	if [ "$kind" != policy ] || ! patch=$(policy_patch "$revision" "$setting" "${values[@]}"); then
		printf 'invariant: malformed policy request\n' > "$POLICY_RESP"
	elif do_one_policy "$patch"; then
		printf 'ok\n' > "$POLICY_RESP"
	else
		printf 'err\n' > "$POLICY_RESP"
	fi
}

main() {
	watch_pod_stops &

	log "waiting for $STS to reach $REPLICAS ready replicas"
	wait_ready_replicas "$REPLICAS" 1800 || log "WARNING: cluster not ready at startup; continuing"

	retry 10 capture_specs || { log "FATAL: cannot capture cluster spec"; exit 1; }

log "armed; watching $REQ"
while true; do
	# Atomic claim: the driver withdraws an expired request with a rename of
	# its own, so exactly one side wins — a request the driver has withdrawn
	# (it is no longer quiesced) can never start a cycle here.
	if ! mv "$REQ" "$REQ.claimed" 2>/dev/null; then
		service_policy_request || sleep 1
		continue
	fi
	rm -f "$REQ.claimed" "$RESP"
	log "restore cycle requested"
	CYCLE_FAILURE=err
	if do_one_restore; then
		printf 'ok\n' > "$RESP"
	else
		# Only pre-teardown steps report err (backup / checkpoint guard), and
		# those leave the running cluster untouched — the driver just logs
		# the err and continues against it. Post-teardown failures never
		# reach here: do_one_restore retries the restore until it lands.
		printf '%s\n' "$CYCLE_FAILURE" > "$RESP"
	fi
	done
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
	main
fi
