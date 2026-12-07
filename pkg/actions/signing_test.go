package actions

import (
	"crypto/ed25519"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
)

type testBatchSigner struct{ key ed25519.PrivateKey }

func (s testBatchSigner) Algorithm() signaturepb.Algorithm {
	return signaturepb.Algorithm_ALGORITHM_ED25519
}

func (s testBatchSigner) Sign(payload []byte) ([]byte, error) {
	return ed25519.Sign(s.key, payload), nil
}

func TestAlgorithmBoundSigningActions(t *testing.T) {
	t.Parallel()
	key := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	publicKey := key.Public().(ed25519.PublicKey)
	registration := RegisterSigningKeyActionWithAlgorithm("key", 1, []byte("future-key"))
	require.Equal(t, signaturepb.Algorithm(1), registration.GetRegisterSigningKey().GetAlgorithm())
	require.Equal(t, []byte("future-key"), registration.GetRegisterSigningKey().GetPublicKey())
	require.Equal(t, signaturepb.Algorithm_ALGORITHM_ED25519, RegisterSigningKeyAction("key", publicKey).GetRegisterSigningKey().GetAlgorithm())

	request, err := SignBatchWithSigner(&servicepb.ApplyBatch{IdempotencyKey: "batch"}, "key", testBatchSigner{key})
	require.NoError(t, err)
	require.Equal(t, signaturepb.Algorithm_ALGORITHM_ED25519, request.GetSigned().GetAlgorithm())
	require.Equal(t, "key", request.GetSigned().GetKeyId())
}
