package backup

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// CredentialCipher protects the provider credentials carried by a backup
// Start order. The key is node configuration, never Raft or checkpoint state.
type CredentialCipher struct {
	aead cipher.AEAD
}

// NewCredentialCipher accepts a 32-byte key encoded as 64 hex characters.
// An empty value permits backups using ambient credentials, but explicit
// credentials cannot enter Raft until a key has been configured.
func NewCredentialCipher(hexKey string) (*CredentialCipher, error) {
	if hexKey == "" {
		return &CredentialCipher{}, nil
	}
	key, err := hex.DecodeString(hexKey)
	if err != nil || len(key) != 32 {
		return nil, errors.New("--backup-credentials-key must be 64 hexadecimal characters (32 bytes)")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("create backup credential cipher: %w", err)
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, fmt.Errorf("create backup credential AEAD: %w", err)
	}

	return &CredentialCipher{aead: aead}, nil
}

func credentialAAD(jobID uint64) []byte {
	var aad [8]byte
	binary.BigEndian.PutUint64(aad[:], jobID)

	return aad[:]
}

func (c *CredentialCipher) seal(jobID uint64, credentials *raftcmdpb.BackupCredentials) (*raftcmdpb.BackupCredentials, error) {
	if c == nil || c.aead == nil {
		return nil, errors.New("explicit backup credentials require --backup-credentials-key on every node")
	}
	if credentials.GetS3() == nil && credentials.GetAzure() == nil {
		return nil, errors.New("unsupported backup credentials provider")
	}
	plain, err := credentials.MarshalVT()
	if err != nil {
		return nil, fmt.Errorf("encode backup credentials: %w", err)
	}
	// NewGCMWithRandomNonce prepends a fresh 96-bit nonce to every ciphertext.
	sealed := append([]byte{1}, c.aead.Seal(nil, nil, plain, credentialAAD(jobID))...) // #nosec G407 -- NewGCMWithRandomNonce requires a zero-length nonce and generates a fresh random nonce internally.

	return &raftcmdpb.BackupCredentials{Provider: &raftcmdpb.BackupCredentials_Sealed{Sealed: sealed}}, nil
}

func (c *CredentialCipher) open(jobID uint64, credentials *raftcmdpb.BackupCredentials) (*raftcmdpb.BackupCredentials, error) {
	if credentials == nil || credentials.GetSealed() == nil {
		// Existing in-flight jobs from the previous version remain readable.
		return credentials, nil
	}
	if c == nil || c.aead == nil {
		return nil, errors.New("sealed backup credentials require --backup-credentials-key on this node")
	}
	sealed := credentials.GetSealed()
	if len(sealed) < 2 || sealed[0] != 1 {
		return nil, errors.New("unsupported sealed backup credentials version")
	}
	plain, err := c.aead.Open(nil, nil, sealed[1:], credentialAAD(jobID))
	if err != nil {
		return nil, errors.New("decrypt backup credentials: wrong key or corrupted envelope")
	}
	decoded := &raftcmdpb.BackupCredentials{}
	if err := decoded.UnmarshalVT(plain); err != nil {
		return nil, fmt.Errorf("decode decrypted backup credentials: %w", err)
	}
	if decoded.GetS3() == nil && decoded.GetAzure() == nil {
		return nil, errors.New("decrypted backup credentials have no provider")
	}

	return decoded, nil
}
