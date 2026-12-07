package signing

import (
	"crypto/ed25519"
	"errors"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
)

var (
	ErrInvalidSignature          = errors.New("invalid signature")
	ErrMissingSignature          = errors.New("missing signature")
	ErrUnknownKeyID              = errors.New("unknown key ID")
	ErrUnsupportedAlgorithm      = errors.New("unsupported signing algorithm")
	ErrKeyAlgorithmMismatch      = errors.New("signing key algorithm does not match envelope")
	ErrResponseAlgorithmMismatch = errors.New("response algorithm does not match request")
)

// verifier is the complete validation contract for one public-key algorithm.
// Additions are compiled into every voter; no node-local plugin or configuration
// may affect verification of a committed proposal.
type verifier struct {
	validPublicKey func([]byte) bool
	validSignature func([]byte) bool
	verify         func(publicKey, payload, signature []byte) bool
}

func verifierFor(algorithm signaturepb.Algorithm) (verifier, bool) {
	switch algorithm {
	case signaturepb.Algorithm_ALGORITHM_ED25519:
		return verifier{
			validPublicKey: func(key []byte) bool { return len(key) == ed25519.PublicKeySize },
			validSignature: func(sig []byte) bool { return len(sig) == ed25519.SignatureSize },
			verify: func(publicKey, payload, signature []byte) bool {
				return ed25519.Verify(publicKey, payload, signature)
			},
		}, true
	default:
		return verifier{}, false
	}
}

// Supported reports algorithms with an implemented verifier. Zero is Ed25519
// so envelopes written by v3.0 remain valid without rewriting.
func Supported(algorithm signaturepb.Algorithm) bool {
	_, ok := verifierFor(algorithm)

	return ok
}

// ValidPublicKey checks an algorithm-specific public-key encoding. Unknown
// algorithms are never treated as Ed25519, even if they use 32-byte keys.
func ValidPublicKey(algorithm signaturepb.Algorithm, publicKey []byte) bool {
	v, ok := verifierFor(algorithm)

	return ok && v.validPublicKey(publicKey)
}

// ValidSignature checks the encoded signature length for a supported algorithm.
func ValidSignature(algorithm signaturepb.Algorithm, signature []byte) bool {
	v, ok := verifierFor(algorithm)

	return ok && v.validSignature(signature)
}

// Sign serializes an ApplyBatch and returns a SignedApplyBatch envelope
// carrying the exact bytes signed by the client. The returned envelope is
// opaque: the server verifies the signature against payload and then unmarshals
// payload — it never re-serializes the batch, so cross-language clients are safe
// regardless of their protobuf implementation's quirks. Signing the batch (not
// each request) authenticates its composition and ordering.
func Sign(batch *servicepb.ApplyBatch, keyID string, privateKey ed25519.PrivateKey) (*signaturepb.SignedApplyBatch, error) {
	return SignWith(batch, keyID, ed25519PayloadSigner{privateKey})
}

// PayloadSigner signs the exact serialized batch bytes and identifies the
// algorithm placed in the envelope. Implementations for new algorithms must
// be enabled by the verifier registry before they can be used.
type PayloadSigner interface {
	Algorithm() signaturepb.Algorithm
	Sign([]byte) ([]byte, error)
}

type ed25519PayloadSigner struct{ privateKey ed25519.PrivateKey }

func (s ed25519PayloadSigner) Algorithm() signaturepb.Algorithm {
	return signaturepb.Algorithm_ALGORITHM_ED25519
}

func (s ed25519PayloadSigner) Sign(payload []byte) ([]byte, error) {
	return ed25519.Sign(s.privateKey, payload), nil
}

// SignWith prepares an algorithm-bound client envelope. Only algorithms with
// an implemented verifier are accepted; a signer cannot activate one alone.
func SignWith(batch *servicepb.ApplyBatch, keyID string, signer PayloadSigner) (*signaturepb.SignedApplyBatch, error) {
	if signer == nil {
		return nil, fmt.Errorf("%w: nil signer", ErrUnsupportedAlgorithm)
	}
	algorithm := signer.Algorithm()
	if !Supported(algorithm) {
		return nil, fmt.Errorf("%w: %d", ErrUnsupportedAlgorithm, algorithm)
	}
	payload, err := batch.MarshalVT()
	if err != nil {
		return nil, fmt.Errorf("marshaling batch for signing: %w", err)
	}
	signature, err := signer.Sign(payload)
	if err != nil {
		return nil, fmt.Errorf("signing batch: %w", err)
	}
	if !ValidSignature(algorithm, signature) {
		return nil, fmt.Errorf("%w: invalid signature length %d", ErrInvalidSignature, len(signature))
	}

	return &signaturepb.SignedApplyBatch{
		KeyId:     keyID,
		Signature: signature,
		Payload:   payload,
		Algorithm: algorithm,
	}, nil
}

// Verify checks the signature on a SignedApplyBatch envelope.
// It verifies the exact bytes provided by the client; no re-serialization.
func Verify(sr *signaturepb.SignedApplyBatch, publicKey []byte) error {
	if sr == nil {
		return ErrMissingSignature
	}
	v, ok := verifierFor(sr.GetAlgorithm())
	if !ok {
		return fmt.Errorf("%w: %d", ErrUnsupportedAlgorithm, sr.GetAlgorithm())
	}

	if len(sr.GetPayload()) == 0 {
		return fmt.Errorf("%w: empty payload", ErrInvalidSignature)
	}

	if !v.validPublicKey(publicKey) {
		return fmt.Errorf("%w: invalid public key length %d", ErrInvalidSignature, len(publicKey))
	}

	if !v.validSignature(sr.GetSignature()) {
		return fmt.Errorf("%w: invalid signature length %d", ErrInvalidSignature, len(sr.GetSignature()))
	}

	if !v.verify(publicKey, sr.GetPayload(), sr.GetSignature()) {
		return ErrInvalidSignature
	}

	return nil
}

// ExtractBatch deserializes the envelope payload into a trusted ApplyBatch.
// Callers must call Verify first; ExtractBatch does not check the signature.
func ExtractBatch(sr *signaturepb.SignedApplyBatch) (*servicepb.ApplyBatch, error) {
	if sr == nil {
		return nil, ErrMissingSignature
	}

	if len(sr.GetPayload()) == 0 {
		return nil, fmt.Errorf("%w: empty payload", ErrInvalidSignature)
	}

	batch := &servicepb.ApplyBatch{}

	if err := batch.UnmarshalVT(sr.GetPayload()); err != nil {
		return nil, fmt.Errorf("unmarshaling payload: %w", err)
	}

	return batch, nil
}
