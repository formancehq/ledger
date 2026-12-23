package check

import (
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// clusterPolicyVerifier folds the chain-bound AuditClusterPolicy entries into
// the policy in force at each audit sequence. Every policy-dependent value an
// entry carries is checked against that policy, and the stored policy row
// against the last audited one.
type clusterPolicyVerifier struct {
	// applied is nil until the first AuditClusterPolicy entry.
	applied       *commonpb.ClusterPolicy
	liveTruncated bool
}

func (v *clusterPolicyVerifier) report(sequence uint64, message string, callback func(*servicepb.CheckStoreEvent)) {
	callback(errorEvent(
		servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_CLUSTER_POLICY_MISMATCH,
		fmt.Sprintf("audit entry %d: %s", sequence, message),
		0, "", "", "",
	))
}

// observe checks one chain-verified entry against the policy in force, then
// installs the policy an AuditClusterPolicy entry carries.
func (v *clusterPolicyVerifier) observe(entry *auditpb.AuditEntry, items []*auditpb.AuditItem, callback func(*servicepb.CheckStoreEvent)) {
	sequence := entry.GetSequence()
	if outcome := entry.GetClusterPolicy(); outcome != nil {
		v.observePolicy(entry, outcome, items, callback)

		return
	}

	if entry.GetIdempotency().GetKey() != "" {
		ttl := v.applied.GetIdempotencyTtlMicros()
		if want := state.IdempotencyExpiresAt(entry.GetTimestamp().GetData(), ttl); entry.GetIdempotency().GetExpiresAt() != want {
			v.report(sequence, fmt.Sprintf("idempotency expires_at %d, policy TTL %dµs gives %d",
				entry.GetIdempotency().GetExpiresAt(), ttl, want), callback)
		}
	}

	// Before the first policy, the cited limits have no audited source.
	if v.applied == nil {
		return
	}
	if dimension, limit, ok := citedPolicyLimit(entry.GetFailure().GetDetails()); ok {
		want, known := policyLimit(v.applied, dimension)
		switch {
		case !known:
			v.report(sequence, fmt.Sprintf("rejection cites unknown limit dimension %q", dimension), callback)
		case limit != want:
			v.report(sequence, fmt.Sprintf("rejection cites %s limit %d, policy revision %d sets %d",
				dimension, limit, v.applied.GetRevision(), want), callback)
		}
	}
}

func (v *clusterPolicyVerifier) observePolicy(entry *auditpb.AuditEntry, outcome *auditpb.AuditClusterPolicy, items []*auditpb.AuditItem, callback func(*servicepb.CheckStoreEvent)) {
	sequence := entry.GetSequence()
	if entry.GetOrderCount() != 0 || len(items) != 0 || len(entry.GetLedgers()) != 0 ||
		entry.GetIdempotency().GetKey() != "" || len(entry.GetEffectsHash()) != 0 {
		v.report(sequence, "cluster policy entry carries orders, ledgers, idempotency or effects", callback)
	}

	policy, err := outcome.Policy()
	if err != nil {
		v.report(sequence, fmt.Sprintf("undecodable cluster policy: %v", err), callback)

		return
	}
	if policy.GetRevision() <= v.applied.GetRevision() {
		v.report(sequence, fmt.Sprintf("cluster policy revision %d does not exceed applied revision %d",
			policy.GetRevision(), v.applied.GetRevision()), callback)
	}
	v.applied = policy
}

// compare checks the stored policy row against the last audited policy.
func (v *clusterPolicyVerifier) compare(reader dal.PebbleGetter, callback func(*servicepb.CheckStoreEvent)) error {
	if v.liveTruncated {
		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_CLUSTER_POLICY_VERIFICATION_INCOMPLETE,
			"audit chain break: the stored cluster policy cannot be compared with the audited policy",
			0, "", "", "",
		))

		return nil
	}
	stored, err := query.ReadClusterPolicy(reader)
	if err != nil {
		return fmt.Errorf("reading stored cluster policy: %w", err)
	}
	switch {
	case stored == nil && v.applied == nil:
	case stored == nil:
		v.reportRow(fmt.Sprintf("stored cluster policy is missing; audited revision is %d", v.applied.GetRevision()), callback)
	case v.applied == nil:
		v.reportRow(fmt.Sprintf("stored cluster policy revision %d has no audit entry", stored.GetRevision()), callback)
	case !stored.EqualVT(v.applied):
		v.reportRow(fmt.Sprintf("stored cluster policy revision %d differs from audited revision %d",
			stored.GetRevision(), v.applied.GetRevision()), callback)
	}

	return nil
}

func (v *clusterPolicyVerifier) reportRow(message string, callback func(*servicepb.CheckStoreEvent)) {
	callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_CLUSTER_POLICY_MISMATCH, message, 0, "", "", ""))
}

const checkpointLimitDimension = "query_checkpoint"

// citedPolicyLimit returns the policy limit a rejection cites, if any.
func citedPolicyLimit(details *commonpb.FailureDetails) (string, uint64, bool) {
	switch kind := details.GetKind().(type) {
	case *commonpb.FailureDetails_MetadataLimitExceeded:
		return kind.MetadataLimitExceeded.GetDimension(), kind.MetadataLimitExceeded.GetLimit(), true
	case *commonpb.FailureDetails_AccountMetadataLimitExceeded:
		return kind.AccountMetadataLimitExceeded.GetDimension(), kind.AccountMetadataLimitExceeded.GetLimit(), true
	case *commonpb.FailureDetails_MetadataKeyLimitExceeded:
		return kind.MetadataKeyLimitExceeded.GetDimension(), kind.MetadataKeyLimitExceeded.GetLimit(), true
	case *commonpb.FailureDetails_AccountMetadataKeyLimitExceeded:
		return kind.AccountMetadataKeyLimitExceeded.GetDimension(), kind.AccountMetadataKeyLimitExceeded.GetLimit(), true
	case *commonpb.FailureDetails_CheckpointLimitReached:
		return checkpointLimitDimension, kind.CheckpointLimitReached.GetLimit(), true
	default:
		return "", 0, false
	}
}

func policyLimit(policy *commonpb.ClusterPolicy, dimension string) (uint64, bool) {
	limits := domain.MetadataLimitsFromPolicy(policy)
	switch dimension {
	case domain.MetadataLimitDimensionEntries:
		return limits.MaxEntriesPerEntity, true
	case domain.MetadataLimitDimensionKey:
		return limits.MaxKeyBytes, true
	case domain.MetadataLimitDimensionValue:
		return limits.MaxValueBytes, true
	case domain.MetadataLimitDimensionEntity:
		return limits.MaxTotalBytesPerEntity, true
	case domain.MetadataLimitDimensionCommand:
		return limits.MaxTotalBytesPerCommand, true
	case checkpointLimitDimension:
		return policy.GetQueryCheckpointLimit(), true
	default:
		return 0, false
	}
}
