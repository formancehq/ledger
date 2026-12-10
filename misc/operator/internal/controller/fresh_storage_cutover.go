package controller

import (
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
)

// freshStorageVersions lists releases that cannot open storage written by
// earlier releases. v3.0.0-rc.7 rejects every RC.1–RC.6 store at startup, so
// its clusters start on new volumes. The operator never replaces or erases
// volumes itself: it refuses to move an existing StatefulSet across such a
// release and leaves the documented cutover to the operator of the cluster.
var freshStorageVersions = []string{"v3.0.0-rc.7"}

// validateFreshStorageCutover runs before any resource is modified, so a
// refused request leaves the source StatefulSet, Pods and PVCs serving.
func validateFreshStorageCutover(target string, sts *appsv1.StatefulSet) error {
	if sts == nil {
		return nil
	}
	source, err := ledgerImageTag(sts)
	if err != nil {
		if requiresIdentifiedUpgradeSource("", target, freshStorageVersions) {
			return fmt.Errorf("cannot verify that %s can open the existing volumes: %w", target, err)
		}

		return nil
	}
	if requiresStoppedUpgrade(source, target, freshStorageVersions) {
		return fmt.Errorf("%s -> %s crosses a fresh-storage cutover: the target cannot open the existing volumes; "+
			"keep %s running and follow the RC.7 fresh-storage cutover onto new volumes (docs/ops/upgrades.md)", source, target, source)
	}
	if requiresPinnedUpgradeTarget(source, target, freshStorageVersions) {
		return fmt.Errorf("cannot verify whether image tag %q crosses the fresh-storage cutover from %s; pin a canonical version tag", target, source)
	}
	if requiresIdentifiedUpgradeSource(source, target, freshStorageVersions) {
		return fmt.Errorf("cannot verify that running image tag %q was written after the fresh-storage cutover to %s; run a canonical version tag first", source, target)
	}

	return nil
}
