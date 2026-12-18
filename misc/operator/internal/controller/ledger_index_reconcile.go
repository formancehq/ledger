package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/google/uuid"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

type indexOwnershipUnavailableError struct{ canonical string }

func (e *indexOwnershipUnavailableError) Error() string {
	return fmt.Sprintf("ownership unavailable for existing index %s: registry row is not owned by this Ledger CR", e.canonical)
}

// handleIndexReconcile runs index reconciliation for a Ready ledger and folds
// the outcome into the IndexesSynced condition and the returned result.
// baseResult is returned when indexes are already in sync, preserving the
// caller's own requeue decision. When indexes are unmanaged (spec.Indexes ==
// nil) the condition is cleared and baseResult is returned unchanged.
func (r *LedgerReconciler) handleIndexReconcile(ctx context.Context, ledger *ledgerv1alpha1.Ledger, cluster *ledgerv1alpha1.Cluster, grpcPort int32, baseResult ctrl.Result) ctrl.Result {
	log := ctrl.LoggerFrom(ctx)

	if ledger.Spec.Indexes == nil {
		meta.RemoveStatusCondition(&ledger.Status.Conditions, conditionIndexesSynced)

		return baseResult
	}

	synced, err := r.reconcileIndexes(ctx, ledger, cluster, grpcPort)
	if err != nil {
		reason := "Error"
		if _, ok := errors.AsType[*indexOwnershipUnavailableError](err); ok {
			reason = "OwnershipUnavailable"
		}
		meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
			Type:               conditionIndexesSynced,
			Status:             metav1.ConditionFalse,
			Reason:             reason,
			Message:            err.Error(),
			ObservedGeneration: ledger.Generation,
		})
		log.Error(err, "index reconciliation failed", "name", ledger.Spec.Name)

		return ctrl.Result{RequeueAfter: ledgerRequeueDelay}
	}

	if !synced {
		meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
			Type:               conditionIndexesSynced,
			Status:             metav1.ConditionFalse,
			Reason:             "InProgress",
			Message:            "index set changed or ownership attribution pending; awaiting convergence",
			ObservedGeneration: ledger.Generation,
		})

		return ctrl.Result{RequeueAfter: ledgerRequeueDelay}
	}

	meta.SetStatusCondition(&ledger.Status.Conditions, metav1.Condition{
		Type:   conditionIndexesSynced,
		Status: metav1.ConditionTrue,
		Reason: "Synced",
		// "Synced" means the declared index set is present in the registry, NOT
		// that every index has finished building. Backfill is async and
		// per-replica (readiness lives in IndexStatus.current_version, not in
		// the registry the operator lists), so a query may still miss a
		// just-created index for a short window after this flips True.
		Message:            "declared index set present in registry; backfill may still be in progress",
		ObservedGeneration: ledger.Generation,
	})

	// Clear any stale message (e.g. a prior "waiting for Cluster for index
	// reconcile") now that the index set has converged.
	ledger.Status.Message = ""

	return baseResult
}

// reconcileIndexes converges the operator-owned index set on a managed ledger
// to spec.Indexes and records the owned set in status.appliedIndexes. It
// returns synced=true only when the ledger already matched the spec (no
// create/drop/schema change issued this pass). Callers must have verified
// spec.Indexes != nil.
//
// Each ledgerctl invocation runs under its own exec timeout (ledgerExecTimeout)
// since the reconcile issues several sequential commands.
func (r *LedgerReconciler) reconcileIndexes(ctx context.Context, ledger *ledgerv1alpha1.Ledger, cluster *ledgerv1alpha1.Cluster, grpcPort int32) (bool, error) {
	exec := func(invocation ledgerctlInvocation) (string, error) {
		execCtx, cancel := context.WithTimeout(ctx, ledgerExecTimeout)
		defer cancel()

		return r.ledgerctlExecOutput(execCtx, cluster, grpcPort, invocation)
	}

	return reconcileIndexesWithExec(ctx, ledger, exec)
}

func reconcileIndexesWithExec(ctx context.Context, ledger *ledgerv1alpha1.Ledger, exec func(ledgerctlInvocation) (string, error)) (bool, error) {
	log := ctrl.LoggerFrom(ctx)
	ledgerName := ledger.Spec.Name

	if ledger.UID == "" {
		return false, errors.New("index reconciliation requires a persisted Ledger UID")
	}
	creationPrefix := "ledger-operator/index/" + string(ledger.UID) + "/"
	var createdOK, droppedOK []managedIndex
	// Status is an observation reconstructed from the registry, never authority.
	var applied []string
	defer func() {
		ledger.Status.AppliedIndexes = nextAppliedIndexes(applied, indexDiff{toCreate: createdOK, toDrop: droppedOK})
	}()

	desired := desiredIndexes(ledger.Spec.Indexes)

	listIndexes := ledgerctlInvocation{
		Args:   []string{"indexes", "list", "--ledger", ledgerName, "--json", "--consistency", "linearizable"},
		Scopes: []string{"ledger:ReadIndexes"},
		// ListIndexes, then GetIndexStatus.
		PreIndexScopes: []string{"ledger:ReadLedger", "ledger:ReadOps"},
	}
	listOut, err := exec(listIndexes)
	if err != nil {
		return false, err
	}

	actual, err := parseActualIndexes(listOut)
	if err != nil {
		return false, err
	}

	listOwnedIndexes := listIndexes
	listOwnedIndexes.Args = append(slices.Clone(listIndexes.Args), "--controller-id", string(ledger.UID))
	attributedOut, err := exec(listOwnedIndexes)
	if err != nil && strings.Contains(err.Error(), "unknown flag: --controller-id") {
		// During an operator-first upgrade, wait for a CLI that can read and
		// stamp durable ownership before mutating any indexes.
		return false, nil
	}
	if err != nil {
		return false, err
	}
	attributed, err := parseActualIndexes(attributedOut)
	if err != nil {
		return false, err
	}
	for canonical := range attributed {
		applied = append(applied, canonical)
	}
	sort.Strings(applied)
	for _, mi := range desired {
		if actual[mi.canonical] && !attributed[mi.canonical] {
			return false, &indexOwnershipUnavailableError{canonical: mi.canonical}
		}
	}

	changed := false

	// Reconcile metadata schema first: a metadata index requires its field to
	// be declared in the schema, and a type change must redeclare it. Fetch
	// the schema once, lazily, only when a metadata index is desired.
	var schema *schemaStatus
	for _, mi := range desired {
		if mi.typeFlag != metadataTypeFlag {
			continue
		}

		if schema == nil {
			schemaOut, schemaErr := exec(ledgerctlInvocation{
				Args:   []string{"ledgers", "get-schema", "--json", "--", ledgerName},
				Scopes: []string{"ledger:ReadAccount"},
			})
			if schemaErr != nil {
				return false, schemaErr
			}

			schema, schemaErr = parseSchema(schemaOut)
			if schemaErr != nil {
				return false, schemaErr
			}
		}

		if metadataFieldNeedsUpdate(schema, mi) {
			if _, setErr := exec(ledgerctlInvocation{
				Args:   mi.setMetadataTypeArgs(ledgerName),
				Scopes: []string{"ledger:WriteMetadata"},
			}); setErr != nil {
				return false, setErr
			}

			log.Info("declared metadata field for index",
				"ledger", ledgerName, "target", mi.target, "key", mi.key, "type", mi.mdType)
			changed = true
		}
	}

	diff := diffIndexes(desired, actual, applied)

	for _, mi := range diff.toCreate {
		if _, createErr := exec(ledgerctlInvocation{
			Args:           append(mi.createArgs(ledgerName), "--controller-id", string(ledger.UID), "--idempotency-key", creationPrefix+uuid.NewString()),
			Scopes:         []string{"ledger:WriteIndexes"},
			PreIndexScopes: []string{"ledger:WriteLedger"},
		}); createErr != nil {
			return false, createErr
		}

		log.Info("created index", "ledger", ledgerName, "index", mi.canonical)
		createdOK = append(createdOK, mi)
		changed = true
	}

	var freshActual, freshAttributed map[string]bool
	if len(diff.toDrop) != 0 {
		freshOut, listErr := exec(listIndexes)
		if listErr != nil {
			return false, listErr
		}
		freshActual, err = parseActualIndexes(freshOut)
		if err != nil {
			return false, err
		}
		freshAttributedOut, listErr := exec(listOwnedIndexes)
		if listErr != nil {
			return false, listErr
		}
		freshAttributed, err = parseActualIndexes(freshAttributedOut)
		if err != nil {
			return false, err
		}
	}

	for _, mi := range diff.toDrop {
		if !freshAttributed[mi.canonical] {
			applied = slices.DeleteFunc(applied, func(canonical string) bool { return canonical == mi.canonical })

			return false, nil
		}
		// Attribution was checked against the current creation in Ledger. A manual
		// replacement after that check can race this unguarded drop; operator-managed
		// indexes must only be changed through the Kubernetes declaration.
		// Issue a drop command only for indexes still present; ones already
		// gone out-of-band need no command but must still be relinquished from
		// ownership below so a later external recreate is not mistaken as ours.
		if freshActual[mi.canonical] {
			if _, dropErr := exec(ledgerctlInvocation{
				Args:           mi.dropArgs(ledgerName),
				Scopes:         []string{"ledger:WriteIndexes"},
				PreIndexScopes: []string{"ledger:WriteLedger"},
			}); dropErr != nil && !isLedgerNotFound(dropErr) {
				return false, dropErr
			}

			log.Info("dropped index", "ledger", ledgerName, "index", mi.canonical)
			changed = true
		}

		droppedOK = append(droppedOK, mi)
	}

	// Status is rebuilt from current registry ownership on every pass.
	return !changed, nil
}
