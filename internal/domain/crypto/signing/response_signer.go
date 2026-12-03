package signing

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
)

// ResponseSigner signs Log messages with an Ed25519 key for server-side response signing.
type ResponseSigner struct {
	keyID      string
	privateKey ed25519.PrivateKey
	publicKey  ed25519.PublicKey
}

// ResponseSigningKey is the server-side signing contract used by algorithm
// selection and Discovery. Only the Ed25519 implementation is configured today.
type ResponseSigningKey interface {
	Algorithm() signaturepb.Algorithm
	PublicKeyBytes() []byte
	KeyID() string
	SignLog(*commonpb.Log) *signaturepb.SignedLog
}

// NewResponseSigner creates a new ResponseSigner from a 32-byte Ed25519 seed.
func NewResponseSigner(seed []byte) *ResponseSigner {
	privateKey := ed25519.NewKeyFromSeed(seed)
	publicKey, _ := privateKey.Public().(ed25519.PublicKey)

	// Key ID is the SHA256 fingerprint of the public key (hex-encoded, first 16 chars)
	hash := sha256.Sum256(publicKey)
	keyID := hex.EncodeToString(hash[:8])

	return &ResponseSigner{
		keyID:      keyID,
		privateKey: privateKey,
		publicKey:  publicKey,
	}
}

// SignLog signs a Log message and returns a SignedLog envelope.
// It clones the log, clears response_signature (node-local),
// serializes it, signs the bytes, and returns the signature envelope.
func (s *ResponseSigner) SignLog(log *commonpb.Log) *signaturepb.SignedLog {
	// Clone and clear non-deterministic/node-local fields
	logCopy := log.CloneVT()
	logCopy.ResponseSignature = nil

	payload, err := logCopy.MarshalVT()
	if err != nil {
		return nil
	}

	return &signaturepb.SignedLog{
		KeyId:     s.keyID,
		Signature: ed25519.Sign(s.privateKey, payload),
		Payload:   payload,
		Algorithm: s.Algorithm(),
	}
}

func (s *ResponseSigner) Algorithm() signaturepb.Algorithm {
	return signaturepb.Algorithm_ALGORITHM_ED25519
}

func (s *ResponseSigner) PublicKeyBytes() []byte {
	return s.publicKey
}

// ReadAttestationContext prefixes the bytes signed for a read attestation
// (EN-1873). The same key signs response Logs over their bare payload, and a
// read attestation embeds client-supplied items, so the prefix separates the
// two: its first byte, 'f' (0x66), is field 12 with wire type 6, which no
// protobuf decoder accepts, so no signed Log payload can begin with it.
const ReadAttestationContext = "formance.ledger.read-attestation.v1\x00"

// SignReadAttestation signs a serialized ReadAttestation under
// ReadAttestationContext and returns the envelope that ships it.
func (s *ResponseSigner) SignReadAttestation(payload []byte) *signaturepb.SignedReadAttestation {
	return &signaturepb.SignedReadAttestation{
		KeyId:     s.keyID,
		Signature: ed25519.Sign(s.privateKey, readAttestationMessage(payload)),
		Payload:   payload,
	}
}

// PublicKey returns the Ed25519 public key.
func (s *ResponseSigner) PublicKey() ed25519.PublicKey {
	return s.publicKey
}

// KeyID returns the key identifier (SHA256 fingerprint).
func (s *ResponseSigner) KeyID() string {
	return s.keyID
}

// VerifyResponseSignature verifies a SignedLog envelope against a known public key.
func VerifyResponseSignature(sr *signaturepb.SignedLog, publicKey []byte) error {
	if sr == nil {
		return errors.New("missing response signature")
	}
	v, ok := verifierFor(sr.GetAlgorithm())
	if !ok {
		return fmt.Errorf("%w: %d", ErrUnsupportedAlgorithm, sr.GetAlgorithm())
	}

	if len(sr.GetPayload()) == 0 {
		return errors.New("empty payload in response signature")
	}

	if !v.validPublicKey(publicKey) {
		return fmt.Errorf("invalid response public key length %d", len(publicKey))
	}

	if !v.validSignature(sr.GetSignature()) {
		return fmt.Errorf("invalid response signature length %d", len(sr.GetSignature()))
	}

	if !v.verify(publicKey, sr.GetPayload(), sr.GetSignature()) {
		return errors.New("response signature verification failed")
	}

	return nil
}

// VerifyReadAttestation verifies a SignedReadAttestation envelope against a
// known public key. On success the payload is the authenticated, serialized
// ReadAttestation; callers decode it and compare it with what they consume.
func VerifyReadAttestation(sa *signaturepb.SignedReadAttestation, publicKey ed25519.PublicKey) error {
	if sa == nil {
		return errors.New("missing read attestation")
	}

	if len(sa.GetPayload()) == 0 {
		return errors.New("empty payload in read attestation")
	}

	if len(sa.GetSignature()) != ed25519.SignatureSize {
		return fmt.Errorf("invalid read attestation signature length %d", len(sa.GetSignature()))
	}

	if !ed25519.Verify(publicKey, readAttestationMessage(sa.GetPayload()), sa.GetSignature()) {
		return errors.New("read attestation signature verification failed")
	}

	return nil
}

// readAttestationMessage is the exact byte string a read attestation signs.
func readAttestationMessage(payload []byte) []byte {
	msg := make([]byte, 0, len(ReadAttestationContext)+len(payload))
	msg = append(msg, ReadAttestationContext...)

	return append(msg, payload...)
}

// VerifyResponseLog authenticates the log that the caller will consume, not
// merely its detached signature envelope. Compare decoded protobuf values so
// equivalent wire encodings from other clients do not require identical bytes.
func VerifyResponseLog(log *commonpb.Log, publicKey []byte) error {
	if err := VerifyResponseSignature(log.GetResponseSignature(), publicKey); err != nil {
		return err
	}

	var authenticated commonpb.Log
	if err := authenticated.UnmarshalVT(log.GetResponseSignature().GetPayload()); err != nil {
		return fmt.Errorf("decode signed response log: %w", err)
	}

	visible := log.CloneVT()
	visible.ResponseSignature = nil
	if !authenticated.EqualVT(visible) {
		return errors.New("visible response log does not match signed payload")
	}

	return nil
}

// LoadSeedFromFile reads an Ed25519 seed from a file.
// The file may contain 32 raw bytes or a 64-char hex-encoded string.
func LoadSeedFromFile(path string) ([]byte, error) {
	data, err := os.ReadFile(path) // #nosec G304 -- The local operator configures this signing key path.
	if err != nil {
		return nil, fmt.Errorf("reading seed file: %w", err)
	}

	// Try to interpret as hex-encoded seed
	seed := data

	trimmed := strings.TrimSpace(string(data))
	if decoded, err := hex.DecodeString(trimmed); err == nil && len(decoded) == ed25519.SeedSize {
		seed = decoded
	}

	if len(seed) != ed25519.SeedSize {
		return nil, fmt.Errorf("seed must be %d bytes, got %d", ed25519.SeedSize, len(seed))
	}

	return seed, nil
}

// LoadPublicKeyFromFile reads an Ed25519 public key from a file.
// The file may contain 32 raw bytes or a 64-char hex-encoded string.
func LoadPublicKeyFromFile(path string) (ed25519.PublicKey, error) {
	data, err := os.ReadFile(path) // #nosec G304 -- The local operator configures this signing key path.
	if err != nil {
		return nil, fmt.Errorf("reading public key file: %w", err)
	}

	key := data

	trimmed := strings.TrimSpace(string(data))
	if decoded, err := hex.DecodeString(trimmed); err == nil && len(decoded) == ed25519.PublicKeySize {
		key = decoded
	}

	if len(key) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("public key must be %d bytes, got %d", ed25519.PublicKeySize, len(key))
	}

	return ed25519.PublicKey(key), nil
}
