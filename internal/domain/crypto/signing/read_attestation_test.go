package signing

import (
	"crypto/ed25519"
	"crypto/rand"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
)

func newTestSigner(t *testing.T) *ResponseSigner {
	t.Helper()

	seed := make([]byte, ed25519.SeedSize)
	_, err := rand.Read(seed)
	require.NoError(t, err)

	return NewResponseSigner(seed)
}

func TestReadAttestation_SignAndVerify(t *testing.T) {
	t.Parallel()

	signer := newTestSigner(t)
	payload := []byte("serialized read attestation")

	envelope := signer.SignReadAttestation(payload)

	require.Equal(t, signer.KeyID(), envelope.GetKeyId())
	require.Equal(t, payload, envelope.GetPayload())
	require.NoError(t, VerifyReadAttestation(envelope, signer.PublicKey()))
}

func TestReadAttestation_RejectsAnotherKeyAndAlteredPayload(t *testing.T) {
	t.Parallel()

	signer := newTestSigner(t)
	envelope := signer.SignReadAttestation([]byte("results at log 42"))

	other := newTestSigner(t)
	require.ErrorContains(t, VerifyReadAttestation(envelope, other.PublicKey()), "verification failed")

	altered := envelope.CloneVT()
	altered.Payload = []byte("results at log 43")
	require.ErrorContains(t, VerifyReadAttestation(altered, signer.PublicKey()), "verification failed")

	require.ErrorContains(t, VerifyReadAttestation(nil, signer.PublicKey()), "missing")
	require.ErrorContains(t, VerifyReadAttestation(&signaturepb.SignedReadAttestation{Signature: envelope.GetSignature()}, signer.PublicKey()), "empty payload")
	require.ErrorContains(t, VerifyReadAttestation(&signaturepb.SignedReadAttestation{Payload: envelope.GetPayload(), Signature: []byte{1}}, signer.PublicKey()), "length")
}

// The response key signs Logs over their bare payload and read attestations
// over ReadAttestationContext + payload. Neither signature may verify as the
// other.
func TestReadAttestation_DomainSeparatedFromResponseLogs(t *testing.T) {
	t.Parallel()

	signer := newTestSigner(t)
	payload := []byte("attacker-chosen items")

	attestation := signer.SignReadAttestation(payload)
	asLog := &signaturepb.SignedLog{KeyId: attestation.GetKeyId(), Signature: attestation.GetSignature(), Payload: attestation.GetPayload()}
	require.ErrorContains(t, VerifyResponseSignature(asLog, signer.PublicKey()), "verification failed",
		"a read attestation signature must not verify as a response log signature")

	log := &commonpb.Log{Sequence: 7}
	signedLog := signer.SignLog(log)
	asAttestation := &signaturepb.SignedReadAttestation{KeyId: signedLog.GetKeyId(), Signature: signedLog.GetSignature(), Payload: signedLog.GetPayload()}
	require.ErrorContains(t, VerifyReadAttestation(asAttestation, signer.PublicKey()), "verification failed",
		"a response log signature must not verify as a read attestation")
}

// Prefixed attestation bytes can never be a Log payload, because no protobuf
// decoder accepts the prefix's first byte as a tag.
func TestReadAttestation_ContextIsNotAProtobufMessage(t *testing.T) {
	t.Parallel()

	for _, tail := range [][]byte{nil, {0x08, 0x01}, []byte("any payload")} {
		msg := readAttestationMessage(tail)

		var log commonpb.Log
		require.Error(t, log.UnmarshalVT(msg), "tail %q", tail)
	}
}
