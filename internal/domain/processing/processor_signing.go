package processing

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func processRegisterSigningKey(order *raftcmdpb.RegisterSigningKeyOrder, ctx *Context) (*commonpb.LogPayload, domain.Describable) {
	if err := domain.ValidateSigningKeyID(order.GetKeyId()); err != nil {
		return nil, err
	}

	// Parent key ID is optional ("" = root key). Only validate the shape
	// when it's set so registering a root key stays a single-field call.
	if parent := order.GetParentKeyId(); parent != "" {
		if err := domain.ValidateSigningKeyID(parent); err != nil {
			return nil, err
		}
	}
	if ctx.hasCapability(capabilities.StrictSigningKeyCreate) && ctx.Scope.HasSigningKey(order.GetKeyId()) {
		return nil, &domain.ErrSigningKeyAlreadyExists{KeyID: order.GetKeyId()}
	}

	ctx.Scope.AddSigningKey(order.GetKeyId(), order.GetPublicKey(), order.GetParentKeyId())

	return &commonpb.LogPayload{
		Type: &commonpb.LogPayload_RegisterSigningKey{
			RegisterSigningKey: &commonpb.RegisteredSigningKeyLog{
				KeyId:       order.GetKeyId(),
				PublicKey:   order.GetPublicKey(),
				ParentKeyId: order.GetParentKeyId(),
			},
		},
	}, nil
}

func processRevokeSigningKey(order *raftcmdpb.RevokeSigningKeyOrder, ctx *Context) (*commonpb.LogPayload, domain.Describable) {
	s := ctx.Scope
	if err := domain.ValidateSigningKeyID(order.GetKeyId()); err != nil {
		return nil, err
	}

	var cascaded []string

	var external bool
	if ctx.auditReplay && order.GetCascade() {
		if scope, ok := s.(interface{ ReplaySigningCascade(string) (bool, error) }); ok {
			handled, err := scope.ReplaySigningCascade(order.GetKeyId())
			if err != nil {
				return nil, domain.StoreFailure("replaying signing cascade", err)
			}
			external = handled
		}
	}

	if order.GetCascade() && !external {
		// BFS over the child relation to collect every descendant, guarded by a
		// visited set.
		//
		// The visited set is what makes the walk TERMINATE, and it is load-bearing
		// rather than defensive: nothing validates that the parent graph stays
		// acyclic. processRegisterSigningKey shape-checks the two key IDs and
		// nothing else — it never verifies that the parent exists — and
		// registration is an upsert, so "register a under b" followed by
		// "register b under a" is accepted end to end. Without the set a cascade
		// revoke of either alternates between them forever, with `cascaded`
		// growing unbounded. That hang would sit in the Raft apply path, so it
		// would wedge every replica at once and, the order being committed,
		// replay on every restart.
		//
		// It also dedups `cascaded`, and hence RevokedSigningKeyLog.cascaded_key_ids,
		// across the walk: a cyclic graph reaches the same key from several parents.
		//
		// Seeded with the revoke target so it can never appear in `cascaded` —
		// RemoveSigningKey below already covers it, and an acyclic walk never
		// yielded it either, so the log payload is unchanged for a well-formed
		// graph.
		visited := map[string]struct{}{order.GetKeyId(): {}}

		visit := func(child string) {
			if _, already := visited[child]; already {
				return
			}

			visited[child] = struct{}{}
			cascaded = append(cascaded, child)
		}
		// Discovery order is also the order in the log. Use the accumulated
		// descendants as the FIFO rather than keeping a second copy.
		visitSigningKeyChildren(s, order.GetKeyId(), visit)
		for i := 0; ; i++ {
			if i == len(cascaded) {
				break
			}
			visitSigningKeyChildren(s, cascaded[i], visit)
		}
	}

	// Remove the target key and all descendants (if cascade)
	if !external {
		s.RemoveSigningKey(order.GetKeyId())
		for _, id := range cascaded {
			s.RemoveSigningKey(id)
		}
	}

	return &commonpb.LogPayload{
		Type: &commonpb.LogPayload_RevokeSigningKey{
			RevokeSigningKey: &commonpb.RevokedSigningKeyLog{
				KeyId:          order.GetKeyId(),
				CascadedKeyIds: cascaded,
			},
		},
	}, nil
}

// Isolated replay can scan a disk-backed adjacency list without collecting
// all the siblings first. The live scope keeps its existing cache lookup.
func visitSigningKeyChildren(scope Scope, parent string, visit func(string)) {
	if streaming, ok := scope.(interface{ VisitSigningKeyChildren(string, func(string)) }); ok {
		streaming.VisitSigningKeyChildren(parent, visit)

		return
	}
	for _, child := range scope.GetSigningKeyChildren(parent) {
		visit(child)
	}
}

func processSetSigningConfig(order *raftcmdpb.SetSigningConfigOrder, ctx *Context) (*commonpb.LogPayload, domain.Describable) {
	ctx.Scope.SetRequireSignatures(order.GetRequireSignatures())

	return &commonpb.LogPayload{
		Type: &commonpb.LogPayload_SetSigningConfig{
			SetSigningConfig: &commonpb.SetSigningConfigLog{
				RequireSignatures: order.GetRequireSignatures(),
			},
		},
	}, nil
}
