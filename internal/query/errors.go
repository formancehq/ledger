package query

import (
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain"
	ledgerproto "github.com/formancehq/ledger/v3/internal/proto"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// The two errors below reject a malformed ExecutePreparedQuery request. They
// implement domain.Classifiable and nothing more, which is the whole point:
// the adapters need a kind to pick a status code, and neither failure needs a
// stable public identifier. A Reason is a versioned wire contract — once a
// client can pattern-match it, it can never be renamed — so a read-path
// argument check that no client branches on must not mint one. They reach the
// caller as the right status code with no ErrorInfo and no audit surface.
//
// Before EN-2081 both were bare errors.New values, which the gRPC sanitiser
// answered as codes.Unknown; classifying them turns a caller mistake into the
// 400 it always was.

// ErrPreparedQueryAggregateTarget rejects an AGGREGATE_VOLUMES execution of a
// prepared query whose target is not ACCOUNTS. Volume aggregation only has a
// meaning over accounts, and the target is fixed by the stored definition, so
// the caller must either execute it in LIST mode or aggregate another query.
type ErrPreparedQueryAggregateTarget struct {
	Target commonpb.QueryTarget
}

func (e *ErrPreparedQueryAggregateTarget) Error() string {
	return "AGGREGATE_VOLUMES mode is only valid for ACCOUNTS target queries, this query targets " + commonpb.TargetHumanName(e.Target)
}

func (*ErrPreparedQueryAggregateTarget) Kind() ledgerproto.ErrorKind {
	return ledgerproto.KindValidation
}

// ErrQueryModeUnsupported rejects a QueryMode this build does not implement —
// a caller sending an enum value from a newer protocol revision, or an
// out-of-range number. The request names something the server cannot execute,
// which is an argument error rather than a server fault.
type ErrQueryModeUnsupported struct {
	Mode commonpb.QueryMode
}

func (e *ErrQueryModeUnsupported) Error() string {
	return fmt.Sprintf("unsupported query mode: %v", e.Mode)
}

func (*ErrQueryModeUnsupported) Kind() ledgerproto.ErrorKind { return ledgerproto.KindValidation }

// ErrQueryModeReverseUnsupported rejects reverse on a mode that does not page:
// an aggregate has no order to invert.
type ErrQueryModeReverseUnsupported struct {
	Mode commonpb.QueryMode
}

func (e *ErrQueryModeReverseUnsupported) Error() string {
	return fmt.Sprintf("reverse is not supported in query mode %v", e.Mode)
}

func (*ErrQueryModeReverseUnsupported) Kind() ledgerproto.ErrorKind {
	return ledgerproto.KindValidation
}

var (
	_ domain.Classifiable = (*ErrPreparedQueryAggregateTarget)(nil)
	_ domain.Classifiable = (*ErrQueryModeUnsupported)(nil)
	_ domain.Classifiable = (*ErrQueryModeReverseUnsupported)(nil)
)
