package actions

import (
	"crypto/ed25519"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain/crypto/signing"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
)

func TestEd25519SigningActions(t *testing.T) {
	t.Parallel()
	privateKey := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	publicKey := privateKey.Public().(ed25519.PublicKey)

	registration := RegisterSigningKeyAction("key", publicKey).GetRegisterSigningKey()
	require.Equal(t, signaturepb.Algorithm_ALGORITHM_ED25519, registration.GetAlgorithm())
	require.Equal(t, []byte(publicKey), registration.GetPublicKey())

	request, err := SignBatch(&servicepb.ApplyBatch{IdempotencyKey: "batch"}, "key", privateKey)
	require.NoError(t, err)
	require.Equal(t, signaturepb.Algorithm_ALGORITHM_ED25519, request.GetSigned().GetAlgorithm())
	require.Equal(t, "key", request.GetSigned().GetKeyId())
	require.NoError(t, signing.Verify(request.GetSigned(), publicKey))
	decoded, err := signing.ExtractBatch(request.GetSigned())
	require.NoError(t, err)
	require.Equal(t, "batch", decoded.GetIdempotencyKey())
}
