#!/usr/bin/env bash
# Invoked by Chainsaw in its own namespace. Each Pod has a stable DNS name and
# dedicated PVCs; deleting a Pod never deletes source-version data.
set -euo pipefail

namespace="$1"
: "${UPGRADE_KUBECONFIG:?}" "${UPGRADE_KUBE_CONTEXT:?}" "${UPGRADE_SOURCE_IMAGE:?}" "${UPGRADE_TARGET_IMAGE:?}"
phase_seconds="${UPGRADE_PHASE_SECONDS:-15}"
recover_seconds="${UPGRADE_RECOVER_SECONDS:-120}"
case "$phase_seconds:$recover_seconds" in *[!0-9:]*|:*|*:) echo "invalid upgrade timeout" >&2; exit 2 ;; esac
[ "$phase_seconds" -gt 0 ] && [ "$recover_seconds" -gt 0 ] || exit 2

k() { kubectl --kubeconfig "$UPGRADE_KUBECONFIG" --context "$UPGRADE_KUBE_CONTEXT" -n "$namespace" "$@"; }
pod_name() { printf 'ledger-upgrade-%s' "$1"; }
cli() {
	local i="$1"; shift
	k exec "$(pod_name "$i")" -c ledger -- /app/ledgerctl "$@" \
		--insecure --server 127.0.0.1:8888
}
# Run the candidate CLI through another voter's gRPC endpoint. The RC.5 CLI
# predates --idempotency-key, but the old voter's forwarding path still needs
# to be exercised after leadership transfers to the candidate.
cli_via() {
	local executor="$1" target="$2"; shift 2
	k exec "$(pod_name "$executor")" -c ledger -- /app/ledgerctl "$@" \
		--insecure --server "$(pod_name "$target").ledger-upgrade.$namespace.svc.cluster.local:8888"
}
status() {
	local id="$1" i output
	for i in 0 1 2; do
		output="$(cli "$i" cluster status --node-id "$id" --json --timeout 3s 2>/dev/null)" || continue
		jq -e '.raftStatus != null' <<<"$output" >/dev/null 2>&1 || continue
		printf '%s\n' "$output"
		return 0
	done
	return 1
}
cluster_health() {
	local output
	output="$(status 0)" || { echo '0 0'; return; }
	jq -r '"\(.leader // "0") \([.nodes[]? | select(.suffrage == "Voter")] | length)"' <<<"$output"
}
wait_consistent() {
	local maintenance="$1" deadline leader voters horizon state i ready
	deadline=$(( $(date +%s) + recover_seconds ))
	while [ "$(date +%s)" -lt "$deadline" ]; do
		read -r leader voters < <(cluster_health)
		if [ "$leader" != 0 ] && [ "$voters" -eq 3 ]; then
			state="$(status "$leader")" || { sleep 1; continue; }
			horizon="$(jq -r '.raftStatus.commit // 0' <<<"$state")"
			if [ "$horizon" != 0 ]; then
				ready=1
				for i in 1 2 3; do
					state="$(status "$i")" || { ready=0; break; }
					jq -e --argjson leader "$leader" --argjson node "$i" --argjson horizon "$horizon" --argjson maintenance "$maintenance" \
						'(.leader | tonumber) == $leader and (.localNode | tonumber) == $node and (.raftStatus.state == "Leader" or .raftStatus.state == "Follower") and (.raftStatus.lastPersistedIndex | tonumber) >= $horizon and ((.syncProgress.status // "normal") == "normal") and ((.maintenanceMode // false) == $maintenance)' \
						<<<"$state" >/dev/null || { ready=0; break; }
					k wait --for=condition=Ready "pod/$(pod_name "$((i-1))")" --timeout=3s >/dev/null 2>&1 || { ready=0; break; }
				done
				if [ "$ready" -eq 1 ]; then echo "all voters durable past commit $horizon; leader=$leader maintenance=$maintenance"; return 0; fi
			fi
		fi
		sleep 1
	done
	echo "cluster did not converge with maintenance=$maintenance" >&2
	return 1
}

create_pod() {
	local i="$1" image="$2" mode="$3" name id
	name="$(pod_name "$i")"; id="$((i+1))"
	jq -n --arg name "$name" --arg image "$image" --arg id "$id" --arg mode "$mode" --arg namespace "$namespace" '
	  ["run", "--node-id", $id, "--cluster-id", "chainsaw-binary-upgrade", "--bind-addr", "0.0.0.0:7777",
	   "--advertise-addr", ($name + ".ledger-upgrade." + $namespace + ".svc.cluster.local:7777"),
	   "--grpc-port", "8888", "--http-port", "8080", "--wal-dir", "/wal", "--data-dir", "/data",
	   "--health-wal-threshold", "0.95", "--health-data-threshold", "0.95"] as $base |
	  {apiVersion:"v1",kind:"Pod",metadata:{name:$name,labels:{app:"ledger-upgrade"}},
	   spec:{hostname:$name,subdomain:"ledger-upgrade",restartPolicy:"Never",
	     containers:[{name:"ledger",image:$image,imagePullPolicy:"Never",command:["/app/ledger-server"],
	       args:($base + (if $mode == "bootstrap" then ["--bootstrap"] elif $mode == "join" then
	         ["--join", ("ledger-upgrade-0.ledger-upgrade." + $namespace + ".svc.cluster.local:7777")] else [] end)),
	       ports:[{name:"raft",containerPort:7777},{name:"grpc",containerPort:8888},{name:"http",containerPort:8080}],
	       readinessProbe:{httpGet:{path:"/readyz",port:8080},periodSeconds:2,failureThreshold:30},
	       volumeMounts:[{name:"wal",mountPath:"/wal"},{name:"data",mountPath:"/data"}]}],
	     volumes:[{name:"wal",persistentVolumeClaim:{claimName:($name + "-wal")}},
	              {name:"data",persistentVolumeClaim:{claimName:($name + "-data")}}]}}' | k apply -f -
	k wait --for=condition=Ready "pod/$name" --timeout=180s
	[ "$(k get pod "$name" -o jsonpath='{.spec.containers[0].image}')" = "$image" ] || return 1
}
probe_write_rejection() {
	local i="$1" label="$2" output
	if output="$(cli "$i" ledgers create "blocked-$label-$i" 2>&1)"; then
		echo "ledger creation succeeded on node $((i+1)) during maintenance" >&2
		return 2
	fi
	grep -Eiq 'MAINTENANCE_MODE|maintenance mode' <<<"$output" || {
		echo "ledger creation did not return maintenance rejection: $output" >&2
		return 1
	}
	if output="$(cli "$i" transactions create --ledger "$ledger" --posting world,bank,1,USD \
		--reference "blocked-$label-$i" 2>&1)"; then
		echo "transaction succeeded on node $((i+1)) during maintenance" >&2
		return 2
	fi
	grep -Eiq 'MAINTENANCE_MODE|maintenance mode' <<<"$output" || {
		echo "transaction did not return maintenance rejection: $output" >&2
		return 1
	}
}
wait_write_rejection() {
	local i="$1" label="$2" deadline result
	deadline=$(( $(date +%s) + 30 ))
	while [ "$(date +%s)" -lt "$deadline" ]; do
		if probe_write_rejection "$i" "$label"; then
			return 0
		else
			result="$?"
		fi
		[ "$result" -ne 2 ] || return 2
		sleep 0.5
	done
	echo "no conclusive maintenance rejection from node $((i+1)) during $label" >&2
	return 1
}
probe_live_voters() {
	local replacing="$1" label="$2" i actual result confirmed=0 inconclusive=0
	for i in 0 1 2; do
		[ "$i" -eq "$replacing" ] && continue
		k wait --for=condition=Ready "pod/$(pod_name "$i")" --timeout=1s >/dev/null 2>&1 || continue
		if probe_write_rejection "$i" "$label"; then
			actual="$(account "$i")" || { inconclusive=1; continue; }
			[ "$actual" = "$before" ] || { echo "account changed on node $((i+1)) during replacement" >&2; return 2; }
			confirmed=$((confirmed+1))
		else
			result="$?"
			[ "$result" -ne 2 ] || return 2
			inconclusive=1
		fi
	done
	[ "$confirmed" -gt 0 ] && [ "$inconclusive" -eq 0 ]
}
wait_probe_live_voters() {
	local replacing="$1" label="$2" deadline result
	deadline=$(( $(date +%s) + 30 ))
	while [ "$(date +%s)" -lt "$deadline" ]; do
		if probe_live_voters "$replacing" "$label"; then
			return 0
		else
			result="$?"
		fi
		[ "$result" -ne 2 ] || return 2
		sleep 0.5
	done
	echo "no conclusive maintenance rejection from every ready live voter during $label" >&2
	return 1
}
replacement_probe_loop() {
	local replacing="$1" log="$2" attempt=0 result
	while :; do
		if probe_live_voters "$replacing" "replacement-$replacing-$attempt"; then
			printf 'confirmed maintenance rejection and unchanged data on every ready live voter at attempt %s\n' "$attempt" >> "$log"
		else
			result="$?"
			[ "$result" -ne 2 ] || return 2
		fi
		attempt=$((attempt+1))
		sleep 0.5
	done
}
assert_probe_alive() {
	kill -0 "$probe_pid" 2>/dev/null || { echo 'replacement probe stopped unexpectedly' >&2; wait "$probe_pid" || true; return 1; }
}
replace_pod() {
	local i="$1" name old_uid new_uid probe_log
	name="$(pod_name "$i")"
	old_uid="$(k get pod "$name" -o jsonpath='{.metadata.uid}')"
	echo "replacing $name with target image"
	probe_log="${UPGRADE_EVIDENCE_DIR:-/tmp}/replacement-$i-probes.log"
	k delete pod "$name" --wait=false
	replacement_probe_loop "$i" "$probe_log" &
	probe_pid="$!"
	k wait --for=delete "pod/$name" --timeout=120s
	assert_probe_alive
	# The target Pod is absent here; this is a confirmed probe in the deletion gap.
	wait_probe_live_voters "$i" "deleted-$i"
	create_pod "$i" "$UPGRADE_TARGET_IMAGE" rejoin
	assert_probe_alive
	new_uid="$(k get pod "$name" -o jsonpath='{.metadata.uid}')"
	[ -n "$new_uid" ] && [ "$new_uid" != "$old_uid" ] || { echo "pod UID unchanged: $name" >&2; return 1; }
	wait_consistent true
	assert_probe_alive
	kill "$probe_pid"
	# SIGTERM is the expected way to stop the continuous probe after catch-up.
	wait "$probe_pid" || true
	probe_pid=""
	[ -s "$probe_log" ] || { echo 'no confirmed maintenance rejection during replacement' >&2; return 1; }
}
account() { cli "$1" accounts get bank --ledger "$ledger" --json | jq -cS '{address,volumes,metadata}'; }
account_balance() {
	local i="$1" address="$2"
	cli "$i" accounts get "$address" --ledger "$ledger" --json |
		jq -r '[.volumes[]? | select(.asset == "USD") | .volumes.balance] | first // "0"'
}
check_data() {
	local expected="$1" i actual
	for i in 0 1 2; do
		actual="$(account "$i")" || return 1
		[ "$actual" = "$expected" ] || { echo "account mismatch on node $((i+1))" >&2; return 1; }
	done
}
check_maintenance() {
	local label="$1" deadline i
	deadline=$(( $(date +%s) + phase_seconds ))
	echo "testing maintenance window: $label"
	while [ "$(date +%s)" -lt "$deadline" ]; do
		wait_consistent true
		for i in 0 1 2; do
			wait_write_rejection "$i" "$label" || return 1
		done
		check_data "$before"
	done
}

on_exit() {
	local result="$?" i
	if [ -n "${activation_forward_pid:-}" ]; then
		kill "$activation_forward_pid" 2>/dev/null || true
		wait "$activation_forward_pid" 2>/dev/null || true
	fi
	if [ -n "${probe_pid:-}" ]; then
		kill "$probe_pid" 2>/dev/null || true
		wait "$probe_pid" 2>/dev/null || true
	fi
	if [ "$result" -ne 0 ]; then
		for i in 0 1 2; do
			k logs "$(pod_name "$i")" -c ledger >"${UPGRADE_EVIDENCE_DIR:-/tmp}/pod-$i.log" 2>&1 || true
		done
	fi
}
trap on_exit EXIT

wait_capability_activation() {
	local i="$1" capability_id="$2" deadline port output log
	log="$(mktemp "${UPGRADE_EVIDENCE_DIR:-/tmp}/activation-forward.XXXXXX")"
	kubectl --kubeconfig "$UPGRADE_KUBECONFIG" --context "$UPGRADE_KUBE_CONTEXT" \
		-n "$namespace" port-forward --address 127.0.0.1 "pod/$(pod_name "$i")" :8888 >"$log" 2>&1 &
	activation_forward_pid=$!
	deadline=$(( $(date +%s) + 120 ))
	while [ "$(date +%s)" -lt "$deadline" ]; do
		kill -0 "$activation_forward_pid" 2>/dev/null || {
			echo "activation port forward exited: $(cat "$log")" >&2; return 1;
		}
		port="$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9][0-9]*\) -> 8888$/\1/p' "$log" | head -1)"
		if [ -n "$port" ]; then
			output="$(grpcurl -plaintext -max-time 3 -d '{}' "127.0.0.1:$port" ledger.BucketService/Discovery 2>/dev/null)" || output=
			if jq -e --argjson id "$capability_id" 'any(.clusterPolicy.capabilityActivations[]?; .id == $id and .active == true)' <<<"$output" >/dev/null 2>&1; then
				kill "$activation_forward_pid" 2>/dev/null || true
				wait "$activation_forward_pid" 2>/dev/null || true
				activation_forward_pid=
				return 0
			fi
		fi
		sleep 2
	done
	echo "capability $capability_id activation did not commit within 120 seconds" >&2
	return 1
}

k apply -f - <<'EOF'
apiVersion: v1
kind: Service
metadata:
  name: ledger-upgrade
spec:
  clusterIP: None
  publishNotReadyAddresses: true
  selector:
    app: ledger-upgrade
  ports:
    - {name: raft, port: 7777}
    - {name: grpc, port: 8888}
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: ledger-upgrade-0-wal}
spec: {accessModes: [ReadWriteOnce], resources: {requests: {storage: 1Gi}}}
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: ledger-upgrade-0-data}
spec: {accessModes: [ReadWriteOnce], resources: {requests: {storage: 1Gi}}}
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: ledger-upgrade-1-wal}
spec: {accessModes: [ReadWriteOnce], resources: {requests: {storage: 1Gi}}}
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: ledger-upgrade-1-data}
spec: {accessModes: [ReadWriteOnce], resources: {requests: {storage: 1Gi}}}
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: ledger-upgrade-2-wal}
spec: {accessModes: [ReadWriteOnce], resources: {requests: {storage: 1Gi}}}
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: ledger-upgrade-2-data}
spec: {accessModes: [ReadWriteOnce], resources: {requests: {storage: 1Gi}}}
EOF

create_pod 0 "$UPGRADE_SOURCE_IMAGE" bootstrap
create_pod 1 "$UPGRADE_SOURCE_IMAGE" join
create_pod 2 "$UPGRADE_SOURCE_IMAGE" join
wait_consistent false
read -r original_leader voters < <(cluster_health)
ledger="upgrade-proof-$(date +%s)"
cli 0 ledgers create "$ledger" --idempotency-key "$ledger-create"
cli 0 transactions create --ledger "$ledger" \
	--posting world,bank,60,USD \
	--posting world,bank,40,USD --reference before-upgrade
wait_consistent false
before="$(account 0)"
jq -e '.address == "bank" and any(.volumes[]; .asset == "USD" and .volumes.balance == "100")' <<<"$before" >/dev/null
check_data "$before"

if [ "${UPGRADE_ROLLING_CAPABILITY:-}" = 1 ]; then
	# Keep the published RC.5 leader in place while a target voter joins.
	# Replacing Pods one at a time makes the mixed-version write window stable.
	followers=()
	for i in 0 1 2; do
		[ "$((i+1))" -eq "$original_leader" ] || followers+=("$i")
	done
	replace_rolling_pod() {
		local i="$1" name old_uid
		name="$(pod_name "$i")"
		old_uid="$(k get pod "$name" -o jsonpath='{.metadata.uid}')"
		k delete pod "$name" --wait=true
		create_pod "$i" "$UPGRADE_TARGET_IMAGE" rejoin
		[ "$(k get pod "$name" -o jsonpath='{.metadata.uid}')" != "$old_uid" ] || {
			echo "Pod $name was not replaced" >&2; return 1;
		}
		wait_consistent false
	}
	replace_rolling_pod "${followers[0]}"
	# The candidate CLI supplies a key while the RC.5 leader still applies the
	# old, unmarked revert semantics. Keep this request byte-for-byte stable for
	# its post-activation retry.
	historical_revert_key="$ledger-historical-revert"
	historical_revert="$(cli_via "${followers[0]}" "$((original_leader-1))" transactions revert 1 --ledger "$ledger" \
		--idempotency-key "$historical_revert_key" --yes --json --timeout 120s)"
	jq -e '.revertTransaction.id == 2 and
		[.revertTransaction.postings[] | {source, destination, amount, asset}] == [
		{"source":"bank","destination":"world","amount":60,"asset":"USD"},
		{"source":"bank","destination":"world","amount":40,"asset":"USD"}
		]' <<<"$historical_revert" >/dev/null
	wait_consistent false
	mixed_old_key="$ledger-mixed-old-leader"
	mixed_metadata_key="$ledger-mixed-metadata"
	mixed_new_key="$ledger-mixed-new-leader"
	after_activation_key="$ledger-after-activation"
	after_activation_metadata_key="$ledger-after-activation-metadata"
	tx_id="$(cli "${followers[0]}" transactions list --ledger "$ledger" --json |
		jq -er '.[] | select(.reference == "before-upgrade") | .id')"
	# Reads every voter through the candidate CLI, which decodes updatedAt.
	check_transaction() {
		local expected="" i actual
		for i in 0 1 2; do
			actual="$(cli_via "${followers[0]}" "$i" transactions get "$tx_id" --ledger "$ledger" --json |
				jq -cS .transaction)" || return 1
			[ -n "$expected" ] || expected="$actual"
			[ "$actual" = "$expected" ] || { echo "transaction mismatch on node $((i+1))" >&2; return 1; }
		done
		printf '%s\n' "$expected"
	}
	epoch() { jq -n --arg t "$1" '$t | capture("^(?<s>[^.Z]+)(\\.(?<f>[0-9]+))?Z$") | ((.s + "Z") | fromdate) + ("0." + (.f // "0") | tonumber)'; }
	assert_capability_audit() {
		local key="$1" expected="$2"
		# This bounded fixture fits one page of primary audit history on either binary.
		cli "${followers[0]}" audit list --page-size 1000 --json --timeout 120s |
			jq -e --arg key "$key" --argjson expected "$expected" \
				'length < 1000 and (map(select(.idempotency.key == $key)) |
				 length == 1 and (.[0].success != null) and .[0].orderCount == 1 and
				 ((.[0].requiredCapabilities // []) == $expected))' >/dev/null
	}
	[ "$(cluster_health | cut -d' ' -f1)" = "$original_leader" ] || {
		echo 'source leader changed before mixed-version write' >&2; exit 1;
	}
	cli "${followers[0]}" transactions create --ledger "$ledger" --posting world,bank,1,USD \
		--reference mixed-old-leader --idempotency-key "$mixed_old_key"
	wait_consistent false
	cli "${followers[0]}" transactions set-metadata "$tx_id" --ledger "$ledger" \
		--metadata phase=mixed --idempotency-key "$mixed_metadata_key"
	wait_consistent false
	tx="$(check_transaction)"
	jq -e '.metadata.phase == "mixed" and .updatedAt == .insertedAt' <<<"$tx" >/dev/null || {
		echo "unmarked metadata change moved updatedAt: $tx" >&2; exit 1;
	}
	assert_capability_audit "$mixed_metadata_key" '[]'
	cli "$((original_leader-1))" cluster transfer-leader "$((followers[0]+1))"
	wait_consistent false
	[ "$(cluster_health | cut -d' ' -f1)" = "$((followers[0]+1))" ] || {
		echo 'target voter did not become leader' >&2; exit 1;
	}
	# A candidate leader must reject an ID 3 revert while RC.5 members still
	# participate, and the rejection must be actionable to the public client.
	if rejection="$(cli "${followers[0]}" transactions revert 3 --ledger "$ledger" \
		--idempotency-key "$ledger-mixed-revert" --yes --timeout 30s 2>&1)"; then
		echo 'candidate accepted a revert while RC.5 members remained' >&2; exit 1
	fi
	grep -Fq 'required capability is unavailable during cluster upgrade' <<<"$rejection" || {
		echo "candidate revert rejection was not actionable: $rejection" >&2; exit 1;
	}
	# The old voter can retain the replaced Pod's DNS address briefly. Probe
	# forwarding with an idempotent read before issuing a non-idempotent write.
	deadline=$(( $(date +%s) + 120 ))
	until cli "$((original_leader-1))" cluster status --json --timeout 3s 2>/dev/null |
		jq -e --argjson leader "$((followers[0]+1))" '(.leader | tonumber) == $leader' >/dev/null 2>&1; do
		[ "$(date +%s)" -lt "$deadline" ] || { echo 'old voter did not regain forwarding connectivity' >&2; exit 1; }
		sleep 2
	done
	cli_via "${followers[0]}" "$((original_leader-1))" transactions create --ledger "$ledger" \
		--posting world,bank,1,USD --reference mixed-new-leader --idempotency-key "$mixed_new_key"
	wait_consistent false
	mixed="$(account 0)"
	jq -e 'any(.volumes[]; .asset == "USD" and .volumes.balance == "2")' <<<"$mixed" >/dev/null
	check_data "$mixed"
	assert_capability_audit "$historical_revert_key" '[]'
	assert_capability_audit "$mixed_old_key" '[]'
	assert_capability_audit "$mixed_new_key" '[]'
	replace_rolling_pod "${followers[1]}"
	replace_rolling_pod "$((original_leader-1))"
	# Raft convergence does not imply that capability activation has committed.
	# Probe the committed policy before issuing this non-idempotent write once.
	wait_capability_activation "${followers[0]}" 1
	wait_capability_activation "${followers[0]}" 2
	wait_capability_activation "${followers[0]}" 3
	wait_capability_activation "${followers[0]}" 5
	retried_revert="$(cli "${followers[0]}" transactions revert 1 --ledger "$ledger" \
		--idempotency-key "$historical_revert_key" --yes --json --timeout 120s)"
	jq -e --argjson original "$historical_revert" '
		.revertTransaction != null and
		.revertTransaction.id == $original.revertTransaction.id and
		.revertTransaction.postings == $original.revertTransaction.postings
		' <<<"$retried_revert" >/dev/null
	wait_consistent false
	check_data "$mixed"
	assert_capability_audit "$historical_revert_key" '[]'
	cli "${followers[0]}" transactions create --ledger "$ledger" \
		--posting world,bank,1,USD --reference after-activation \
		--idempotency-key "$after_activation_key" --timeout 120s
	wait_consistent false
	after="$(account 0)"
	jq -e 'any(.volumes[]; .asset == "USD" and .volumes.balance == "3")' <<<"$after" >/dev/null
	check_data "$after"
	assert_capability_audit "$after_activation_key" '[1]'
	# Transaction IDs are deterministic in this isolated ledger: initial=1,
	# historical revert=2, mixed writes=3/4, post-activation write=5.
	fresh_key="$ledger-fresh-chain"
	first_revert_key="$ledger-first-chain-revert"
	chained_revert_key="$ledger-chained-revert"
	cli "${followers[0]}" transactions create --ledger "$ledger" \
		--posting world,upgrade:intermediate,10,USD \
		--posting upgrade:intermediate,upgrade:destination,10,USD \
		--reference fresh-chain --idempotency-key "$fresh_key" --timeout 120s
	wait_consistent false
	[ "$(account_balance 0 upgrade:intermediate)" = 0 ]
	[ "$(account_balance 0 upgrade:destination)" = 10 ]
	cli "${followers[0]}" transactions revert 6 --ledger "$ledger" \
		--idempotency-key "$first_revert_key" --yes --timeout 120s
	wait_consistent false
	# Forward compensation would debit the empty intermediate account first.
	for i in 0 1 2; do
		[ "$(account_balance "$i" upgrade:intermediate)" = 0 ]
		[ "$(account_balance "$i" upgrade:destination)" = 0 ]
	done
	cli "${followers[0]}" transactions get 7 --ledger "$ledger" --json --timeout 120s |
		jq -e '.transaction.postings | length == 2 and
			.[0].source == "upgrade:destination" and .[0].destination == "upgrade:intermediate" and
			.[1].source == "upgrade:intermediate" and .[1].destination == "world"' >/dev/null
	cli "${followers[0]}" transactions revert 7 --ledger "$ledger" \
		--idempotency-key "$chained_revert_key" --yes --timeout 120s
	wait_consistent false
	chained="$(account 0)"
	jq -e 'any(.volumes[]; .asset == "USD" and .volumes.balance == "3")' <<<"$chained" >/dev/null
	check_data "$chained"
	for i in 0 1 2; do
		[ "$(account_balance "$i" upgrade:intermediate)" = 0 ]
		[ "$(account_balance "$i" upgrade:destination)" = 10 ]
	done
	assert_capability_audit "$first_revert_key" '[3,5]'
	assert_capability_audit "$chained_revert_key" '[3,5]'
	cli "${followers[0]}" transactions set-metadata "$tx_id" --ledger "$ledger" \
		--metadata phase=target --idempotency-key "$after_activation_metadata_key" --timeout 120s
	wait_consistent false
	tx="$(check_transaction)"
	jq -e '.metadata.phase == "target"' <<<"$tx" >/dev/null
	[ "$(jq -n --argjson u "$(epoch "$(jq -r .updatedAt <<<"$tx")")" --argjson i "$(epoch "$(jq -r .insertedAt <<<"$tx")")" '$u > $i')" = true ] || {
		echo "marked metadata change did not move updatedAt: $tx" >&2; exit 1;
	}
	assert_capability_audit "$after_activation_metadata_key" '[5]'
	for i in 0 1 2; do cli "$i" store check; done
	echo 'PASS: published RC.5 and candidate mixed-version writes, leadership transfer, activation, audit and retained data'
	exit 0
fi

cli "$((original_leader-1))" cluster maintenance enable
wait_consistent true
check_maintenance baseline
for i in 0 1 2; do
	[ "$((i+1))" -eq "$original_leader" ] && continue
	read -r current_leader _ < <(cluster_health)
	[ "$current_leader" = "$original_leader" ] || { echo "unexpected leader change" >&2; exit 1; }
	replace_pod "$i"
	check_maintenance "follower-$((i+1))"
	transferee="$((i+1))"
done
cli "$((original_leader-1))" cluster transfer-leader "$transferee"
wait_consistent true
read -r current_leader _ < <(cluster_health)
[ "$current_leader" = "$transferee" ] || { echo "leadership transfer failed" >&2; exit 1; }
check_maintenance transfer
replace_pod "$((original_leader-1))"
wait_consistent true
check_maintenance all-target
cli "$((transferee-1))" cluster maintenance disable
wait_consistent false
check_data "$before"
cli "$((transferee-1))" transactions create --ledger "$ledger" --posting world,bank,50,USD --reference after-upgrade
wait_consistent false
after="$(account 0)"
jq -e '.address == "bank" and any(.volumes[]; .asset == "USD" and .volumes.balance == "150")' <<<"$after" >/dev/null
check_data "$after"
for i in 0 1 2; do
	echo "checking audit and derived store on node $((i+1))"
	cli "$i" store check
done
wait_consistent false
echo "PASS: source data, mixed maintenance, leadership transfer, and post-upgrade data verified"
