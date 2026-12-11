package indexes

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func TestAuditIndexStatusUsesLocalIncarnationAndCertificate(t *testing.T) {
	t.Parallel()
	current := &commonpb.Index{CreatedAt: &commonpb.Timestamp{Data: 42}}
	old := &commonpb.Timestamp{Data: 41}
	tests := map[string]struct {
		status *servicepb.AuditIndexStatus
		want   string
	}{
		"no status response": {want: "UNKNOWN"},
		"not started":        {status: &servicepb.AuditIndexStatus{}, want: "BUILDING"},
		"previous incarnation": {
			status: &servicepb.AuditIndexStatus{CreatedAt: old, Sequence: 20, AppliedIndex: 30},
			want:   "BUILDING",
		},
		"backfill": {
			status: &servicepb.AuditIndexStatus{CreatedAt: current.GetCreatedAt(), Sequence: 7},
			want:   "BUILDING (audit sequence 7)",
		},
		"first certificate": {
			status: &servicepb.AuditIndexStatus{CreatedAt: current.GetCreatedAt(), Sequence: 7, AppliedIndex: 12},
			want:   "READY",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.Contains(t, auditIndexStatus(current, tc.status), tc.want)
		})
	}
}
