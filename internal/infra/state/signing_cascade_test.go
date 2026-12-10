package state

import (
	"crypto/ed25519"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/signing"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// signingKeypair returns a real Ed25519 keypair. The cascade decides who can
// still sign after a batch, so the assertions have to run against material a
// signature actually verifies under.
func signingKeypair(t *testing.T) (ed25519.PublicKey, ed25519.PrivateKey) {
	t.Helper()

	pub, priv, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)

	return pub, priv
}

func mustSigningKeyBytes(t *testing.T, keys *keystore.KeyStore, keyID string) []byte {
	t.Helper()
	key, ok := keys.GetKey(keyID)
	require.True(t, ok)
	require.Equal(t, signaturepb.Algorithm_ALGORITHM_ED25519, key.Algorithm)

	return key.Bytes
}

func registerOrder(keyID string, publicKey []byte, parentKeyID string) *raftcmdpb.Order {
	return &raftcmdpb.Order{
		Type: &raftcmdpb.Order_SystemScoped{
			SystemScoped: &raftcmdpb.SystemScopedOrder{
				Payload: &raftcmdpb.SystemScopedOrder_RegisterSigningKey{
					RegisterSigningKey: &raftcmdpb.RegisterSigningKeyOrder{
						KeyId:       keyID,
						PublicKey:   publicKey,
						ParentKeyId: parentKeyID,
					},
				},
			},
		},
	}
}

func revokeOrder(keyID string, cascade bool) *raftcmdpb.Order {
	return &raftcmdpb.Order{
		Type: &raftcmdpb.Order_SystemScoped{
			SystemScoped: &raftcmdpb.SystemScopedOrder{
				Payload: &raftcmdpb.SystemScopedOrder_RevokeSigningKey{
					RevokeSigningKey: &raftcmdpb.RevokeSigningKeyOrder{
						KeyId:   keyID,
						Cascade: cascade,
					},
				},
			},
		},
	}
}

// signingBatchRunner applies signing orders the way the FSM does: the real
// processor against a real WriteSet, then one Merge per batch. Going through
// Merge is the point — the defect was a disagreement between what the cascade
// read and what Merge replayed, so a test that only inspected staged updates
// could not see it.
type signingBatchRunner struct {
	t         *testing.T
	processor *processing.RequestProcessor
	machine   *Machine
	store     *dal.Store
	clock     uint64
}

func newSigningBatchRunner(t *testing.T) *signingBatchRunner {
	t.Helper()

	machine, store, _ := newTestMachine(t)

	processor, err := processing.NewRequestProcessor(nil, 0)
	require.NoError(t, err)

	return &signingBatchRunner{t: t, processor: processor, machine: machine, store: store, clock: 1700000000}
}

// commit applies one batch: every order in sequence against a single WriteSet,
// then Merge. It returns the emitted log payloads so cascaded_key_ids — which is
// chain-hashed and consumed verbatim by the restore path — can be asserted.
func (r *signingBatchRunner) commit(orders ...*raftcmdpb.Order) []*commonpb.LogPayload {
	r.t.Helper()

	r.clock++

	writeSet := NewWriteSet(r.machine)
	writeSet.Reset(&commonpb.Timestamp{Data: r.clock})

	// The production factory rather than the bare WriteSet: orders reach the
	// engine through the coverage gate, and signing orders declare no coverage.
	factory := NewScopeFactory(writeSet, nil, logging.Testing(), nil, 0)

	payloads := make([]*commonpb.LogPayload, 0, len(orders))

	for _, order := range orders {
		scope, err := factory.NewScope(order.GetTechnical().GetCoverageBits())
		require.NoError(r.t, err)

		payload, describable := r.processor.ProcessOrder(order, scope)
		require.Nil(r.t, describable)
		payloads = append(payloads, payload)
	}

	batch := r.store.OpenWriteSession()
	require.NoError(r.t, writeSet.Merge(batch, nil))
	require.NoError(r.t, batch.Commit())

	return payloads
}

func TestStrictSigningRegistrationPreservesCommittedKeyAcrossProposals(t *testing.T) {
	t.Parallel()
	runner := newSigningBatchRunner(t)
	first := registerOrder("same", []byte("original"), "parent")
	runner.commit(first)

	// Two proposals can be prepared concurrently, but Raft applies them in
	// sequence. The second proposal must inspect the first one's committed key.
	for range 2 {
		writeSet := NewWriteSet(runner.machine)
		writeSet.Reset(&commonpb.Timestamp{Data: 1700000001})
		factory := NewScopeFactory(writeSet, nil, logging.Testing(), nil, 0)
		duplicate := registerOrder("same", []byte("replacement"), "other")
		result, processErr := runner.processor.ProcessOrders([]*raftcmdpb.Order{duplicate}, factory, writeSet, []uint32{uint32(capabilities.StrictSigningKeyCreate)})
		require.Nil(t, result)
		var alreadyExists *domain.ErrSigningKeyAlreadyExists
		require.True(t, errors.As(processErr, &alreadyExists))
		require.Empty(t, writeSet.pendingSigningKeyUpdates)
		require.Equal(t, []byte("original"), mustSigningKeyBytes(t, runner.machine.keyStore, "same"))
		require.Equal(t, []string{"same"}, runner.machine.keyStore.GetChildren("parent"))
		require.Empty(t, runner.machine.keyStore.GetChildren("other"))
	}

	// The same gate catches a duplicate within one uncommitted proposal.
	writeSet := NewWriteSet(runner.machine)
	writeSet.Reset(&commonpb.Timestamp{Data: 1700000002})
	factory := NewScopeFactory(writeSet, nil, logging.Testing(), nil, 0)
	key := registerOrder("batch", []byte("first"), "parent")
	second := registerOrder("batch", []byte("second"), "other")
	result, processErr := runner.processor.ProcessOrders([]*raftcmdpb.Order{key, second}, factory, writeSet, []uint32{uint32(capabilities.StrictSigningKeyCreate)})
	require.Nil(t, result)
	var alreadyExists *domain.ErrSigningKeyAlreadyExists
	require.True(t, errors.As(processErr, &alreadyExists))
	require.Len(t, writeSet.pendingSigningKeyUpdates, 1)
}

// authenticates reports whether a batch signed by privKey under keyID would be
// admitted, reproducing the two steps admission takes in resolveBatch: look the
// key ID up in the live key store, then verify the envelope against the public
// key that lookup returned. A revoked key fails at the lookup, which is why the
// signature being cryptographically sound is not enough to get in.
func (r *signingBatchRunner) authenticates(keyID string, privKey ed25519.PrivateKey) bool {
	r.t.Helper()

	envelope, err := signing.Sign(&servicepb.ApplyBatch{IdempotencyKey: "cascade-probe"}, keyID, privKey)
	require.NoError(r.t, err)

	pubKey, ok := r.machine.keyStore.GetKey(keyID)
	if !ok {
		return false
	}

	return signing.Verify(envelope, pubKey.Bytes) == nil
}

// persistedKeyIDs reads the SubGlobSigningKey rows back out of Pebble. The live
// key store and the persisted rows are written by the same Merge loop and must
// agree; a restart rebuilds the store from these rows alone.
func (r *signingBatchRunner) persistedKeyIDs() []string {
	r.t.Helper()

	handle, err := r.store.NewReadHandle()
	require.NoError(r.t, err)

	defer func() { _ = handle.Close() }()

	rows, malformed, err := query.ReadSigningKeys(handle)
	require.NoError(r.t, err)
	require.Empty(r.t, malformed)

	ids := make([]string, 0, len(rows))
	for keyID := range rows {
		ids = append(ids, keyID)
	}

	return ids
}

// TestSigningCascadeReachesAReregisteredChild is the EN-2011 regression guard.
//
// Setup: P and C are committed, C parented to P. A single batch signed by P then
// carries, in order, a non-cascade revoke of C, a re-registration of C with fresh
// public key bytes — admission derives its parent from the batch signer, so it
// lands back under P — and a cascade revoke of P.
//
// The documented cascade contract is that revoking P removes P's whole descendant
// subtree. C is in that subtree when the cascade runs, because the registration
// supersedes the earlier removal, so C's replacement key must not survive the
// batch. Before the fix GetSigningKeyChildren excluded C on the strength of the
// removal alone and the cascade never reached it, leaving a working credential
// behind with an empty cascaded_key_ids to show for it.
func TestSigningCascadeReachesAReregisteredChild(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		split bool
	}{
		// The control the same three operations give when they are committed
		// separately — already correct before the fix, and the behaviour the single
		// batch has to match. The batch boundary must not decide who keeps a key.
		{name: "one batch", split: false},
		{name: "one batch per order", split: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			runner := newSigningBatchRunner(t)

			parentPub, parentPriv := signingKeypair(t)
			childPub, childPriv := signingKeypair(t)
			replacementPub, replacementPriv := signingKeypair(t)

			runner.commit(registerOrder("P", parentPub, ""))
			runner.commit(registerOrder("C", childPub, "P"))

			require.True(t, runner.authenticates("P", parentPriv), "P must be usable before the batch")
			require.True(t, runner.authenticates("C", childPriv), "C must be usable before the batch")

			orders := []*raftcmdpb.Order{
				revokeOrder("C", false),
				registerOrder("C", replacementPub, "P"),
				revokeOrder("P", true),
			}

			var payloads []*commonpb.LogPayload

			if tc.split {
				for _, order := range orders {
					payloads = append(payloads, runner.commit(order)...)
				}
			} else {
				payloads = runner.commit(orders...)
			}

			require.False(t, runner.authenticates("P", parentPriv),
				"the revoke target must no longer authenticate")
			require.False(t, runner.authenticates("C", replacementPriv),
				"C's replacement key must not survive a cascade revoke of its parent")
			require.False(t, runner.authenticates("C", childPriv),
				"and neither must the key the re-registration replaced")

			require.Empty(t, runner.persistedKeyIDs(),
				"the live key store and the persisted rows are written by one loop and must agree")

			cascaded := payloads[len(payloads)-1].GetRevokeSigningKey().GetCascadedKeyIds()
			require.Equal(t, []string{"C"}, cascaded,
				"cascaded_key_ids is chain-hashed and replayed verbatim on restore, so it must name C")
		})
	}
}

// restart boots a second Machine over the same store through the production
// recovery path, which repopulates the key store from the persisted signing rows
// and nothing else. It is what a replica that went down and came back sees.
func (r *signingBatchRunner) restart() *keystore.KeyStore {
	r.t.Helper()

	ctx := logging.TestingContext()
	logger := logging.FromContext(ctx)
	meterProvider := noop.NewMeterProvider()

	c, err := cache.New(1000, meterProvider.Meter("test"))
	require.NoError(r.t, err)

	registry := NewStateRegistry(c, attributes.New())
	recovered := keystore.NewKeyStore()

	machine, err := NewMachine(
		logger, registry, NewCacheSnapshotter(logger, registry, nil), r.store,
		dal.NewSentinelFactory(r.store, false), meterProvider, recovered,
		NewSharedState(), newNoopNotifier(r.t), nil, "test-cluster", 0, noopConfChangeHandler,
		NoopCapabilityPolicyCommitHandler,
	)
	require.NoError(r.t, err)
	require.NoError(r.t, NewRecovery(machine, r.store).RecoverState())

	return recovered
}

// TestSigningCascadeSurvivesRestart pins that a replica which rebuilt its key
// store from the persisted rows agrees with one that never restarted.
//
// The cascade reads the key store, so a divergence here would be invariant #1 and
// #2: two replicas emitting different cascaded_key_ids for the same order. The
// restarted store is built by the real recovery path rather than asserted about,
// because the two representations are written by different code — Merge writes the
// live store and the Pebble row side by side, and recovery reads only the row back.
func TestSigningCascadeSurvivesRestart(t *testing.T) {
	t.Parallel()

	runner := newSigningBatchRunner(t)

	parentPub, parentPriv := signingKeypair(t)
	childPub, _ := signingKeypair(t)
	replacementPub, replacementPriv := signingKeypair(t)
	survivorPub, survivorPriv := signingKeypair(t)

	runner.commit(registerOrder("P", parentPub, ""))
	runner.commit(registerOrder("C", childPub, "P"))
	runner.commit(registerOrder("survivor", survivorPub, ""))

	runner.commit(
		revokeOrder("C", false),
		registerOrder("C", replacementPub, "P"),
		revokeOrder("P", true),
	)

	require.ElementsMatch(t, []string{"survivor"}, runner.persistedKeyIDs())

	recovered := runner.restart()

	for _, keyID := range []string{"P", "C"} {
		require.False(t, recovered.HasKey(keyID),
			"a restarted replica must not resurrect %q", keyID)
		require.False(t, runner.machine.keyStore.HasKey(keyID),
			"and the un-restarted replica must agree")
	}

	require.Equal(t, []byte(survivorPub), mustSigningKeyBytes(t, recovered, "survivor"),
		"an unrelated root key survives the restart with its material intact")

	// The cascade walks the parent relation, so the two stores have to agree on
	// the edges too, not just on which keys exist.
	require.Empty(t, recovered.GetChildren("P"),
		"the revoked parent has no children left to cascade on a restarted replica")
	require.Equal(t, runner.machine.keyStore.GetChildren("P"), recovered.GetChildren("P"))
	require.Equal(t, runner.machine.keyStore.GetChildren("survivor"), recovered.GetChildren("survivor"))

	require.False(t, runner.authenticates("C", replacementPriv))
	require.False(t, runner.authenticates("P", parentPriv))
	require.True(t, runner.authenticates("survivor", survivorPriv),
		"an unrelated root key is untouched by the cascade")
}

// New keys can be registered under one another within a single batch. A
// cascade in that batch must follow the staged edges and emit each descendant
// in the order used by the audit chain.
func TestSigningCascadeFindsNewDescendantsInBatch(t *testing.T) {
	t.Parallel()

	runner := newSigningBatchRunner(t)
	parentPub, _ := signingKeypair(t)
	childPub, _ := signingKeypair(t)
	grandchildPub, _ := signingKeypair(t)
	runner.commit(registerOrder("P", parentPub, ""))

	payloads := runner.commit(
		registerOrder("C", childPub, "P"),
		registerOrder("G", grandchildPub, "C"),
		revokeOrder("P", true),
	)

	require.Equal(t, []string{"C", "G"}, payloads[len(payloads)-1].GetRevokeSigningKey().GetCascadedKeyIds())
	require.Empty(t, runner.persistedKeyIDs())
}

// Strict create rejects a duplicate registration, but a key revoked earlier
// in the batch can be registered again. The last accepted registration then
// determines which subtree the cascade reaches.
func TestSigningCascadeUsesEffectiveParentAfterInBatchRevocation(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name       string
		orders     func(first, last []byte) []*raftcmdpb.Order
		persisted  []string
		cascaded   []string
		childLives bool
	}{
		{
			name: "child moves outside revoked subtree",
			orders: func(_, last []byte) []*raftcmdpb.Order {
				return []*raftcmdpb.Order{revokeOrder("C", false), registerOrder("C", last, "other"), revokeOrder("P", true)}
			},
			persisted: []string{"other", "C"}, cascaded: []string{"sibling"}, childLives: true,
		},
		{
			name: "child moves under another descendant",
			orders: func(_, last []byte) []*raftcmdpb.Order {
				return []*raftcmdpb.Order{revokeOrder("C", false), registerOrder("C", last, "sibling"), revokeOrder("P", true)}
			},
			persisted: []string{"other"}, cascaded: []string{"sibling", "C"},
		},
		{
			name: "last accepted registration wins",
			orders: func(first, last []byte) []*raftcmdpb.Order {
				return []*raftcmdpb.Order{
					revokeOrder("C", false), registerOrder("C", first, "P"),
					revokeOrder("C", false), registerOrder("C", last, "other"),
					revokeOrder("P", true),
				}
			},
			persisted: []string{"other", "C"}, cascaded: []string{"sibling"}, childLives: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			runner := newSigningBatchRunner(t)
			parentPub, _ := signingKeypair(t)
			otherPub, _ := signingKeypair(t)
			siblingPub, _ := signingKeypair(t)
			childPub, _ := signingKeypair(t)
			firstPub, _ := signingKeypair(t)
			lastPub, lastPriv := signingKeypair(t)
			runner.commit(registerOrder("P", parentPub, ""))
			runner.commit(registerOrder("other", otherPub, ""))
			runner.commit(registerOrder("sibling", siblingPub, "P"))
			runner.commit(registerOrder("C", childPub, "P"))

			payloads := runner.commit(tc.orders(firstPub, lastPub)...)

			require.ElementsMatch(t, tc.persisted, runner.persistedKeyIDs())
			require.Equal(t, tc.cascaded, payloads[len(payloads)-1].GetRevokeSigningKey().GetCascadedKeyIds())
			require.Equal(t, tc.childLives, runner.authenticates("C", lastPriv))
		})
	}
}

// Parent IDs are shape-checked but need not exist yet, so distinct keys can
// form a cycle without re-registering an existing key. The cascade must visit
// each key once and terminate in the current strict-create format.
func TestSigningCascadeTerminatesOnForwardReferenceCycle(t *testing.T) {
	t.Parallel()

	runner := newSigningBatchRunner(t)
	aPub, _ := signingKeypair(t)
	bPub, _ := signingKeypair(t)
	runner.commit(registerOrder("a", aPub, "b"))
	runner.commit(registerOrder("b", bPub, "a"))

	payloads := runner.commit(revokeOrder("a", true))

	require.Equal(t, []string{"b"}, payloads[0].GetRevokeSigningKey().GetCascadedKeyIds())
	require.Empty(t, runner.persistedKeyIDs())
}

func TestSigningCascadeRollbackLeavesCommittedStateIntact(t *testing.T) {
	t.Parallel()

	runner := newSigningBatchRunner(t)

	parentPub, parentPriv := signingKeypair(t)
	childPub, childPriv := signingKeypair(t)
	replacementPub, replacementPriv := signingKeypair(t)

	runner.commit(registerOrder("P", parentPub, ""))
	runner.commit(registerOrder("C", childPub, "P"))

	// The EN-2011 batch, staged in full and then abandoned without a Merge.
	writeSet := NewWriteSet(runner.machine)
	writeSet.Reset(&commonpb.Timestamp{Data: 1700001000})

	factory := NewScopeFactory(writeSet, nil, logging.Testing(), nil, 0)

	for _, order := range []*raftcmdpb.Order{
		revokeOrder("C", false),
		registerOrder("C", replacementPub, "P"),
		revokeOrder("P", true),
	} {
		scope, err := factory.NewScope(order.GetTechnical().GetCoverageBits())
		require.NoError(t, err)

		_, describable := runner.processor.ProcessOrder(order, scope)
		require.Nil(t, describable)
	}

	require.NotEmpty(t, writeSet.pendingSigningKeyUpdates, "the batch staged updates")

	writeSet.Reset(&commonpb.Timestamp{Data: 1700002000})
	require.Empty(t, writeSet.pendingSigningKeyUpdates, "Reset drops the whole pending slice")

	require.True(t, runner.authenticates("P", parentPriv), "an abandoned batch revokes nothing")
	require.True(t, runner.authenticates("C", childPriv))
	require.False(t, runner.authenticates("C", replacementPriv),
		"and registers nothing either")
	require.ElementsMatch(t, []string{"P", "C"}, runner.persistedKeyIDs())

	// The next batch starts from the committed state, not the discarded one: the
	// plain cascade revoke of P must still find C under it.
	payloads := runner.commit(revokeOrder("P", true))

	require.Equal(t, []string{"C"}, payloads[0].GetRevokeSigningKey().GetCascadedKeyIds())
	require.Empty(t, runner.persistedKeyIDs())
}

// TestSigningCascadeFailedOrderStagesNothing pins that an order rejected by
// validation contributes no pending update.
//
// processRegisterSigningKey validates both key IDs before it touches the scope,
// so a rejected registration cannot leave a half-staged edge for a later cascade
// in the same batch to walk.
func TestSigningCascadeFailedOrderStagesNothing(t *testing.T) {
	t.Parallel()

	runner := newSigningBatchRunner(t)

	parentPub, _ := signingKeypair(t)
	childPub, _ := signingKeypair(t)
	replacementPub, _ := signingKeypair(t)

	runner.commit(registerOrder("P", parentPub, ""))
	runner.commit(registerOrder("C", childPub, "P"))

	writeSet := NewWriteSet(runner.machine)
	writeSet.Reset(&commonpb.Timestamp{Data: 1700001000})

	factory := NewScopeFactory(writeSet, nil, logging.Testing(), nil, 0)

	scope, err := factory.NewScope(nil)
	require.NoError(t, err)

	// A key ID the validator rejects — a control byte is outside the printable
	// ASCII range ValidateSigningKeyID requires — registered under the key about
	// to be cascade-revoked.
	_, describable := runner.processor.ProcessOrder(registerOrder("bad\x01id", replacementPub, "P"), scope)
	require.NotNil(t, describable, "the invalid key ID must be rejected")
	require.Empty(t, writeSet.pendingSigningKeyUpdates, "a rejected order stages nothing")

	payload, describable := runner.processor.ProcessOrder(revokeOrder("P", true), scope)
	require.Nil(t, describable)
	require.Equal(t, []string{"C"}, payload.GetRevokeSigningKey().GetCascadedKeyIds(),
		"the cascade sees the committed child and nothing from the rejected order")

	batch := runner.store.OpenWriteSession()
	require.NoError(t, writeSet.Merge(batch, nil))
	require.NoError(t, batch.Commit())

	require.Empty(t, runner.persistedKeyIDs())
}
