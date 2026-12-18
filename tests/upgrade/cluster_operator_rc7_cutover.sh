#!/usr/bin/env bash
# Sourced by cluster_operator_upgrade.sh after the RC.7 operator has adopted
# a populated, still-running RC.6 source without changing its Pods or PVCs.
set -euo pipefail

[ "$UPGRADE_SOURCE_TAG" = v3.0.0-rc.6 ] && [ "$UPGRADE_TARGET_TAG" = v3.0.0-rc.7 ] || {
  echo 'fresh-storage cutover requires RC.6 -> RC.7' >&2; exit 2;
}
target_namespace="${namespace}-rc7"
restore_namespace="${namespace}-restore"
target_cluster_id="rc7-${namespace}"
source_cluster_id="$(k get cluster "$cluster" -o json | jq -er '.spec.clusterID | select(length > 0)')"
[ "$target_cluster_id" != "$source_cluster_id" ] || { echo 'cutover reused the source cluster ID' >&2; exit 1; }
source_sts_uid="$(k get statefulset "$statefulset" -o json | jq -r '.metadata.uid')"
source_pods="$(k get pods -o json | jq -r --arg prefix "$statefulset-" \
  '.items[] | select(.metadata.name | startswith($prefix)) | .metadata.name + " " + .metadata.uid' | sort)"

cutover_evidence="$UPGRADE_EVIDENCE_DIR/rc7-cutover.txt"
printf 'sourceClusterID=%s\nsourceStatefulSetUID=%s\nsourcePVCs:\n%s\nsourcePods:\n%s\nsourceAccount=%s\n' \
  "$source_cluster_id" "$source_sts_uid" "$before_pvcs" "$source_pods" "$before" > "$cutover_evidence"

# The forbidden ordinary image update must not change any source workload or
# volume, even though the RC.7 operator is already running.
patch="$(jq -n --arg repository "$UPGRADE_TARGET_REPOSITORY" --arg tag "$UPGRADE_TARGET_TAG" \
  '{spec:{image:{repository:$repository,tag:$tag,pullPolicy:"Never"}}}')"
k patch cluster "$cluster" --type=merge -p "$patch"
deadline=$(( $(date +%s) + 90 ))
until k get cluster "$cluster" -o json | jq -e '
  .metadata.generation as $generation |
  any(.status.conditions[]?; .type == "ConfigValid" and .status == "False" and
    .observedGeneration == $generation and (.message | contains("requires a fresh cluster")))' >/dev/null; do
  [ "$(date +%s)" -lt "$deadline" ] || { echo 'RC.6 -> RC.7 image update was not refused' >&2; exit 1; }
  sleep 2
done
[ "$(k get statefulset "$statefulset" -o json | jq -r '.metadata.uid')" = "$source_sts_uid" ] || {
  echo 'rejected image update replaced the source StatefulSet' >&2; exit 1;
}
[ "$(k get statefulset "$statefulset" -o json | jq -r '.spec.template.spec.containers[] | select(.name == "ledger") | .image')" = "$source_image" ] || {
  echo 'rejected image update changed the source image' >&2; exit 1;
}
[ "$(k get pods -o json | jq -r --arg prefix "$statefulset-" \
  '.items[] | select(.metadata.name | startswith($prefix)) | .metadata.name + " " + .metadata.uid' | sort)" = "$source_pods" ] || {
  echo 'rejected image update replaced a source Pod' >&2; exit 1;
}
[ "$(pvc_ids)" = "$before_pvcs" ] || { echo 'rejected image update changed source PVCs' >&2; exit 1; }
check_data "$before"
printf 'ordinaryImageUpgrade=refused; sourcePodsAndPVCs=unchanged\n' >> "$cutover_evidence"

# Restore the accepted source image before requesting the documented
# reversible suspension. The operator must stop every RC.6 voter first.
patch="$(jq -n --arg repository "$UPGRADE_SOURCE_REPOSITORY" --arg tag "$UPGRADE_SOURCE_TAG" \
  '{spec:{image:{repository:$repository,tag:$tag,pullPolicy:"Never"}}}')"
k patch cluster "$cluster" --type=merge -p "$patch"
deadline=$(( $(date +%s) + 90 ))
until k get cluster "$cluster" -o json | jq -e '
  .metadata.generation as $generation |
  any(.status.conditions[]?; .type == "ConfigValid" and .status == "True" and
    .observedGeneration == $generation)' >/dev/null; do
  [ "$(date +%s)" -lt "$deadline" ] || { echo 'source image did not recover after refusal' >&2; exit 1; }
  sleep 2
done
for ordinal in 0 1 2; do cli "$ordinal" store check; done
k patch cluster "$cluster" --type=merge -p '{"spec":{"disabled":true}}'
deadline=$(( $(date +%s) + 600 ))
until k get cluster "$cluster" -o json | jq -e '
  .metadata.generation as $generation |
  any(.status.conditions[]?; .type == "Suspended" and .status == "True" and
    .observedGeneration == $generation)' >/dev/null; do
  [ "$(date +%s)" -lt "$deadline" ] || { echo 'RC.6 source did not suspend' >&2; exit 1; }
  sleep 2
done
[ "$(k get pods -o json | jq --arg prefix "$statefulset-" \
  '[.items[] | select(.metadata.name | startswith($prefix))] | length')" -eq 0 ] || {
  echo 'RC.6 Pods remain after suspension' >&2; exit 1;
}
[ "$(k get statefulset "$statefulset" -o json | jq -r '.spec.replicas')" -eq 0 ] || {
  echo 'RC.6 StatefulSet still has replicas' >&2; exit 1;
}
[ "$(pvc_ids)" = "$before_pvcs" ] || { echo 'source PVCs changed during suspension' >&2; exit 1; }
printf 'sourceSuspended=true; sourcePods=0; sourcePVCs=retained\n' >> "$cutover_evidence"

# The new namespace prevents a same-name PVC from ever being adopted from the
# source. A distinct cluster ID and backup bucket isolate Raft and S3 state.
kubectl --kubeconfig "$UPGRADE_KUBECONFIG" --context "$UPGRADE_KUBE_CONTEXT" create namespace "$target_namespace"
k_target() { kubectl --kubeconfig "$UPGRADE_KUBECONFIG" --context "$UPGRADE_KUBE_CONTEXT" -n "$target_namespace" "$@"; }
jq -n --arg name "$cluster" --arg id "$target_cluster_id" \
  --arg repository "$UPGRADE_TARGET_REPOSITORY" --arg tag "$UPGRADE_TARGET_TAG" '
  {apiVersion:"ledger.formance.com/v1alpha1",kind:"Cluster",metadata:{name:$name},
   spec:{clusterID:$id,replicas:3,image:{repository:$repository,tag:$tag,pullPolicy:"Never"},
     extraEnv:[{name:"EXPERIMENTAL_STORE_CHECK",value:"true"}],
     persistence:{retentionPolicy:{whenScaled:"Retain",whenDeleted:"Retain"}}}}' | k_target apply -f -
deadline=$(( $(date +%s) + 120 ))
until k_target get statefulset "$statefulset" >/dev/null 2>&1; do
  [ "$(date +%s)" -lt "$deadline" ] || { echo 'operator did not create RC.7 target StatefulSet' >&2; exit 1; }
  sleep 2
done
k_target rollout status "statefulset/$statefulset" --timeout=10m
[ "$(k_target get cluster "$cluster" -o jsonpath='{.spec.clusterID}')" = "$target_cluster_id" ]
target_pvcs="$(
  for ordinal in 0 1 2; do
    for volume in data wal; do
      claim="$volume-$statefulset-$ordinal"
      uid="$(k_target get pvc "$claim" -o jsonpath='{.metadata.uid}')"
      source_uid="$(awk -v name="$claim" '$1 == name {print $2}' <<< "$before_pvcs")"
      [ -n "$uid" ] && [ -n "$source_uid" ] && [ "$uid" != "$source_uid" ] || {
        echo "target PVC $claim did not have a new identity" >&2; exit 1;
      }
      printf '%s %s\n' "$claim" "$uid"
    done
  done
)"
[ "$(pvc_ids)" = "$before_pvcs" ] || { echo 'target creation touched source PVCs' >&2; exit 1; }
for ordinal in 0 1 2; do
  pod_json="$(k_target get pod "$(pod "$ordinal")" -o json)"
  jq -e --arg image "$target_image" --arg id "$UPGRADE_TARGET_IMAGE_ID" '
    ([.spec.containers[] | select(.name == "ledger") | .image][0] == $image) and
    ([.status.containerStatuses[] | select(.name == "ledger") | .imageID][0] | contains($id)) and
    any(.status.conditions[]?; .type == "Ready" and .status == "True")' <<< "$pod_json" >/dev/null
done
target_cli() {
  local ordinal="$1"; shift
  k_target exec "$(pod "$ordinal")" -c ledger -- /bin/sh -c \
    'exec /app/ledgerctl "$@" --server 127.0.0.1:8888 --insecure --auth-token "$CLUSTER_SECRET"' sh "$@"
}
for ordinal in 0 1 2; do
  target_cli "$ordinal" ledgers list --json | jq -e --arg name "$ledger" 'has($name) | not' >/dev/null
done
target_cli 0 ledgers create "$ledger" --idempotency-key "cutover-$ledger"
target_cli 0 transactions create --ledger "$ledger" --posting world,bank,50,USD --reference after-cutover
target_account="$(target_cli 0 accounts get bank --ledger "$ledger" --json | jq -cS '{address,volumes,metadata}')"
jq -e '.address == "bank" and any(.volumes[]; .asset == "USD" and .volumes.balance == "50")' \
  <<< "$target_account" >/dev/null
for ordinal in 0 1 2; do
  [ "$(target_cli "$ordinal" accounts get bank --ledger "$ledger" --json | jq -cS '{address,volumes,metadata}')" = "$target_account" ] || {
    echo "RC.7 data differs on voter $((ordinal+1))" >&2; exit 1;
  }
  target_cli "$ordinal" store check
done
printf 'targetClusterID=%s\ntargetPVCs:\n%s\ntargetAccount=%s\n' \
  "$target_cluster_id" "$target_pvcs" "$target_account" >> "$cutover_evidence"

# Complete a checkpoint backup and restore it into another empty namespace,
# proving that the new backup format is usable after the cutover.
k_target run mc-rc7-cutover --rm -i --restart=Never \
  --image=ghcr.io/formancehq/minio:RELEASE.2025-10-15T17-29-55Z \
  --image-pull-policy=Never --command \
  --env=MC_HOST_minio=http://minioadmin:minioadmin@minio.minio.svc.cluster.local:9000 \
  -- mc mb --ignore-existing minio/rc7-cutover
k_target create secret generic backup-s3-credentials \
  --from-literal=access-key-id=minioadmin --from-literal=secret-access-key=minioadmin
jq -n --arg cluster "$cluster" '
  {apiVersion:"ledger.formance.com/v1alpha1",kind:"Backup",metadata:{name:"rc7-cutover"},
   spec:{clusterRef:$cluster,destination:{driver:"s3",s3:{bucket:"rc7-cutover",region:"us-east-1",
     endpoint:"http://minio.minio.svc.cluster.local:9000"},
     s3AccessKeyIdFrom:{name:"backup-s3-credentials",key:"access-key-id"},
     s3SecretAccessKeyFrom:{name:"backup-s3-credentials",key:"secret-access-key"}}}}' | k_target apply -f -
jq -n '{apiVersion:"ledger.formance.com/v1alpha1",kind:"BackupRun",
  metadata:{name:"rc7-cutover-run",labels:{"ledger.formance.com/backup":"rc7-cutover"}},
  spec:{backupRef:"rc7-cutover"}}' | k_target apply -f -
deadline=$(( $(date +%s) + 600 ))
while true; do
  backup_run="$(k_target get backuprun rc7-cutover-run -o json)"
  if jq -e '.status.phase == "Succeeded" and .status.result.lastLogSequence > 0' \
    <<< "$backup_run" >/dev/null; then
    break
  fi
  if jq -e '.status.phase == "Failed"' <<< "$backup_run" >/dev/null; then
    printf '%s\n' "$backup_run" > "$UPGRADE_EVIDENCE_DIR/rc7-backup-run.json"
    echo 'RC.7 backup failed' >&2
    exit 1
  fi
  [ "$(date +%s)" -lt "$deadline" ] || { echo 'RC.7 backup did not complete' >&2; exit 1; }
  sleep 2
done
printf '%s\n' "$backup_run" > "$UPGRADE_EVIDENCE_DIR/rc7-backup-run.json"
printf 'targetBackup=Succeeded\n' >> "$cutover_evidence"

kubectl --kubeconfig "$UPGRADE_KUBECONFIG" --context "$UPGRADE_KUBE_CONTEXT" create namespace "$restore_namespace"
k_restore() { kubectl --kubeconfig "$UPGRADE_KUBECONFIG" --context "$UPGRADE_KUBE_CONTEXT" -n "$restore_namespace" "$@"; }
jq -n --arg name "$cluster" --arg id "$target_cluster_id" \
  --arg repository "$UPGRADE_TARGET_REPOSITORY" --arg tag "$UPGRADE_TARGET_TAG" '
  {apiVersion:"ledger.formance.com/v1alpha1",kind:"Cluster",metadata:{name:$name},
   spec:{clusterID:$id,replicas:1,restore:true,
     extraEnv:[{name:"EXPERIMENTAL_STORE_CHECK",value:"true"}],
     image:{repository:$repository,tag:$tag,pullPolicy:"Never"}}}' | k_restore apply -f -
deadline=$(( $(date +%s) + 120 ))
until k_restore get pod "$(pod 0)" -o json 2>/dev/null | jq -e '
  .status.phase == "Running" and
  any(.status.containerStatuses[]?; .name == "ledger" and .state.running != null)' >/dev/null; do
  [ "$(date +%s)" -lt "$deadline" ] || { echo 'RC.7 restore container did not start' >&2; exit 1; }
  sleep 2
done
# Restore mode serves its RPC on localhost but does not expose /readyz.
# Readiness is established by the download RPC below, not the Pod condition.
restore_cli() {
  k_restore exec "$(pod 0)" -c ledger -- /bin/sh -c \
    'exec /app/ledgerctl "$@" --server 127.0.0.1:8888 --insecure --auth-token "$CLUSTER_SECRET"' sh "$@"
}
restore_cli restore download \
  --s3-bucket rc7-cutover --s3-endpoint http://minio.minio.svc.cluster.local:9000 \
  --s3-region us-east-1 --s3-access-key-id minioadmin --s3-secret-access-key minioadmin
restore_cli restore finalize --yes
k_restore patch cluster "$cluster" --type=merge -p '{"spec":{"restore":false}}'
deadline=$(( $(date +%s) + 120 ))
until k_restore get statefulset "$statefulset" -o json | jq -e '
  any(.spec.template.spec.containers[]; .name == "ledger" and
    ((.command | join(" ")) | contains("CLUSTER_FLAG=\"--restore\"") | not))' >/dev/null; do
  [ "$(date +%s)" -lt "$deadline" ] || { echo 'restore Cluster did not switch to normal template' >&2; exit 1; }
  sleep 2
done
k_restore delete pod "$(pod 0)" --wait=false
k_restore rollout status "statefulset/$statefulset" --timeout=5m
restored="$(restore_cli accounts get bank --ledger "$ledger" --json | jq -cS '{address,volumes,metadata}')"
[ "$restored" = "$target_account" ] || { echo 'RC.7 backup restore changed committed data' >&2; exit 1; }
restore_cli store check
[ "$(pvc_ids)" = "$before_pvcs" ] || { echo 'cutover altered source PVCs' >&2; exit 1; }
k get pods -l "app.kubernetes.io/instance=$cluster" -o json |
  jq -e '.items | length == 0' >/dev/null
printf 'restoredAccount=%s\nsourcePVCsAfterCutover:\n%s\nPASS: RC.6 source stopped; RC.7 started on new PVCs and backup restored\n' \
  "$restored" "$(pvc_ids)" >> "$cutover_evidence"
# The release workflow already uploads chainsaw.log. Include the identity and
# data assertions there without requiring a workflow-file permission change.
cat "$cutover_evidence"
