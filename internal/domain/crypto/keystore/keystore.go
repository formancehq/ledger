package keystore

import (
	"crypto/ed25519"
	"slices"
	"sync"

	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
)

// PublicKey identifies the algorithm along with the key bytes. The algorithm
// belongs to the key ID, not to the request envelope supplied by a caller.
type PublicKey struct {
	Algorithm signaturepb.Algorithm
	Bytes     []byte
}

// KeyStore holds public keys for signature verification.
// It is thread-safe and updated dynamically by the Raft FSM when signing key
// management orders are applied.
// It also tracks parent-child relationships between keys for cascade revocation.
type KeyStore struct {
	mu         sync.RWMutex
	publicKeys map[string]PublicKey
	parents    map[string]string // keyID -> parentKeyID
	// undecodableRows counts persisted signing-key rows recovery had to skip
	// because they did not decode. They hold no usable key, but their existence
	// proves the cluster is NOT a fresh one — which is a different question from
	// HasKeys, and the one the unsigned-bootstrap gate must ask.
	undecodableRows int
}

// NewKeyStore creates a new empty KeyStore.
func NewKeyStore() *KeyStore {
	return &KeyStore{
		publicKeys: make(map[string]PublicKey),
		parents:    make(map[string]string),
	}
}

// GetPublicKey is the legacy Ed25519 accessor. It returns nil for a missing
// key or a key registered under another algorithm; new admission uses GetKey.
func (ks *KeyStore) GetPublicKey(keyID string) ed25519.PublicKey {
	ks.mu.RLock()
	defer ks.mu.RUnlock()

	key, ok := ks.publicKeys[keyID]
	if !ok || key.Algorithm != signaturepb.Algorithm_ALGORITHM_ED25519 {
		return nil
	}

	return ed25519.PublicKey(key.Bytes)
}

// GetKey returns a registered key and its algorithm. A missing key is distinct
// from a present key whose bytes are malformed or empty.
func (ks *KeyStore) GetKey(keyID string) (PublicKey, bool) {
	ks.mu.RLock()
	defer ks.mu.RUnlock()
	key, ok := ks.publicKeys[keyID]

	return key, ok
}

// HasKey checks identity presence independently of the stored key bytes.
func (ks *KeyStore) HasKey(keyID string) bool {
	ks.mu.RLock()
	defer ks.mu.RUnlock()
	_, ok := ks.publicKeys[keyID]

	return ok
}

// AddPublicKey registers a public key with the given key ID and optional parent.
//
// An empty parentKeyID means root, and it CLEARS any previous parent rather than
// leaving the old edge in place. Historical unmarked orders can re-register
// an existing key ID, and this map is what the revocation cascade walks
// (state.WriteSet.GetSigningKeyChildren). Keeping the stale edge would make that
// cascade restart-dependent: every other representation of the parent drops it —
// the persisted row (state.SaveSigningKey writes a bare public key when the
// parent is empty), the store recovery rebuilds from those rows, the checker's replay (check.signingVerifier)
// — so an un-restarted replica would cascade the reassigned key while a restarted
// one would not, and the two would emit different
// RevokedSigningKeyLog.cascadedKeyIds for the same order. That breaks invariants
// #1 and #2 (identical cache state per applied index, deterministic FSM).
func (ks *KeyStore) AddPublicKey(keyID string, pubKey ed25519.PublicKey, parentKeyID string) {
	ks.AddKey(keyID, PublicKey{Algorithm: signaturepb.Algorithm_ALGORITHM_ED25519, Bytes: pubKey}, parentKeyID)
}

// AddKey records an algorithm-bound public key. Callers must validate the key
// before applying it; this store does not decide which algorithms are enabled.
func (ks *KeyStore) AddKey(keyID string, key PublicKey, parentKeyID string) {
	ks.mu.Lock()
	defer ks.mu.Unlock()

	ks.publicKeys[keyID] = key

	if parentKeyID == "" {
		delete(ks.parents, keyID)

		return
	}

	ks.parents[keyID] = parentKeyID
}

// RemovePublicKey removes the public key with the given key ID.
func (ks *KeyStore) RemovePublicKey(keyID string) {
	ks.mu.Lock()
	defer ks.mu.Unlock()

	delete(ks.publicKeys, keyID)
	delete(ks.parents, keyID)
}

// GetChildren returns all key IDs that have the given keyID as their parent.
func (ks *KeyStore) GetChildren(keyID string) []string {
	ks.mu.RLock()
	defer ks.mu.RUnlock()

	var children []string

	for childID, parentID := range ks.parents {
		if parentID == keyID {
			children = append(children, childID)
		}
	}

	// Sort for determinism: this feeds signing-key revocation cascades whose
	// RevokedSigningKeyLog.cascadedKeyIds (and BFS traversal order) are
	// chain-bound FSM output. A raw map range would let two replicas emit
	// different orderings for identical state (invariant #2). See EN-1521.
	slices.Sort(children)

	return children
}

// HasKeys returns true if at least one public key is registered.
func (ks *KeyStore) HasKeys() bool {
	ks.mu.RLock()
	defer ks.mu.RUnlock()

	return len(ks.publicKeys) > 0
}

// MarkUndecodableRows records how many persisted signing-key rows failed to
// decode during the recovery that is repopulating this store. Called after
// Reset, which clears the previous count.
func (ks *KeyStore) MarkUndecodableRows(count int) {
	ks.mu.Lock()
	defer ks.mu.Unlock()

	ks.undecodableRows = count
}

// HasUndecodableRows reports whether recovery skipped any signing-key row it
// could not decode.
//
// This is what distinguishes "no keys because this cluster never registered one"
// from "no keys because the rows on disk are corrupt", a distinction HasKeys
// cannot make and the unsigned-bootstrap exception depends on.
func (ks *KeyStore) HasUndecodableRows() bool {
	ks.mu.RLock()
	defer ks.mu.RUnlock()

	return ks.undecodableRows > 0
}

// Reset clears all keys. Used during snapshot restore.
func (ks *KeyStore) Reset() {
	ks.mu.Lock()
	defer ks.mu.Unlock()

	ks.publicKeys = make(map[string]PublicKey)
	ks.parents = make(map[string]string)
	// Cleared with the keys: the count describes the rows the NEXT load observes,
	// so carrying a stale one over would keep the bootstrap gate shut on a store
	// whose corrupt rows are gone.
	ks.undecodableRows = 0
}
