package processing

import (
	"github.com/formancehq/ledger/v3/internal/domain"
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
	present := ctx.Scope.HasSigningKey(order.GetKeyId())
	if failure := domain.ObserveSystemRead(ctx.currentReadJournal(), domain.SigningKeyPresenceRead(order.GetKeyId()), "", present); failure != nil {
		return nil, failure
	}
	if present {
		return nil, &domain.ErrSigningKeyAlreadyExists{KeyID: order.GetKeyId()}
	}

	ctx.Scope.AddSigningKey(order.GetKeyId(), order.GetAlgorithm(), order.GetPublicKey(), order.GetParentKeyId())

	return &commonpb.LogPayload{
		Type: &commonpb.LogPayload_RegisterSigningKey{
			RegisterSigningKey: &commonpb.RegisteredSigningKeyLog{
				KeyId:       order.GetKeyId(),
				PublicKey:   order.GetPublicKey(),
				ParentKeyId: order.GetParentKeyId(),
				Algorithm:   order.GetAlgorithm(),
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

	if order.GetCascade() {
		cascaded = SigningKeyDescendants(order.GetKeyId(), s.GetSigningKeyChildren)
		if failure := domain.ObserveSigningKeyCascade(ctx.currentReadJournal(), order.GetKeyId(), cascaded); failure != nil {
			return nil, failure
		}
	}

	// Remove the target key and all descendants (if cascade)
	s.RemoveSigningKey(order.GetKeyId())

	for _, id := range cascaded {
		s.RemoveSigningKey(id)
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

// SigningKeyDescendants traverses the child relation in breadth-first order.
// Seed the visited set with the target because the registry permits cycles.
func SigningKeyDescendants(keyID string, children func(string) []string) []string {
	queue := []string{keyID}
	visited := map[string]struct{}{keyID: {}}
	var descendants []string

	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		for _, child := range children(current) {
			if _, already := visited[child]; already {
				continue
			}

			visited[child] = struct{}{}
			descendants = append(descendants, child)
			queue = append(queue, child)
		}
	}

	return descendants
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
