package actions

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"io"

	"github.com/formancehq/ledger/v3/internal/domain/crypto/signing"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// GenerateTestKeypair generates an Ed25519 keypair for testing.
func GenerateTestKeypair() (ed25519.PublicKey, ed25519.PrivateKey, error) {
	return ed25519.GenerateKey(rand.Reader)
}

// BatchSigner signs exact protobuf batch bytes and declares the algorithm used.
// This helper is for code inside the Ledger module: its Algorithm method uses
// an internal protobuf type. Ledger currently supports Ed25519 only. A future
// algorithm also requires this client library's compiled verifier, not just a
// server upgrade: SignBatchWithSigner rejects unsupported algorithms locally.
type BatchSigner = signing.PayloadSigner

// SignBatchWithSigner builds a signed request using an algorithm-bound signer.
// Its request and response types are internal to the Ledger module; external
// clients should use the published protobuf bindings and sign serialized bytes.
func SignBatchWithSigner(batch *servicepb.ApplyBatch, keyID string, signer BatchSigner) (*servicepb.ApplyRequest, error) {
	sb, err := signing.SignWith(batch, keyID, signer)
	if err != nil {
		return nil, fmt.Errorf("signing batch: %w", err)
	}

	return servicepb.SignedApplyRequest(sb), nil
}

// SignBatch signs an ApplyBatch (the atomic unit: ordered requests + idempotency
// key) and returns a signed ApplyRequest ready to pass to Apply. Signing the
// whole batch authenticates its composition and ordering.
func SignBatch(batch *servicepb.ApplyBatch, keyID string, privKey ed25519.PrivateKey) (*servicepb.ApplyRequest, error) {
	sb, err := signing.Sign(batch, keyID, privKey)
	if err != nil {
		return nil, fmt.Errorf("signing batch: %w", err)
	}

	return servicepb.SignedApplyRequest(sb), nil
}

// ListAllSigningKeys collects every signing key from the ListSigningKeys
// stream, following the x-next-cursor trailer chain so clusters with more
// keys than the server's default page still surface them all.
func ListAllSigningKeys(ctx context.Context, client servicepb.BucketServiceClient) ([]*commonpb.SigningKey, error) {
	var (
		keys   []*commonpb.SigningKey
		cursor string
	)

	for {
		stream, err := client.ListSigningKeys(ctx, &servicepb.ListSigningKeysRequest{
			Options: &commonpb.ListOptions{PageSize: listAllPageSize, Cursor: cursor},
		})
		if err != nil {
			return nil, err
		}

		for {
			key, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				break
			}
			if recvErr != nil {
				return nil, recvErr
			}
			keys = append(keys, key)
		}

		next := nextCursorFromTrailer(stream.Trailer())
		if next == "" {
			return keys, nil
		}

		cursor = next
	}
}
