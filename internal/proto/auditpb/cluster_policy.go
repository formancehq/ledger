package auditpb

import "github.com/formancehq/ledger/v3/internal/proto/commonpb"

// Policy decodes the stored cluster policy bytes.
func (x *AuditClusterPolicy) Policy() (*commonpb.ClusterPolicy, error) {
	policy := &commonpb.ClusterPolicy{}
	if err := policy.UnmarshalVT(x.GetSerializedPolicy()); err != nil {
		return nil, err
	}

	return policy, nil
}
