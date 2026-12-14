package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func metadataPreloadSeed(t *testing.T, key domain.MetadataKey, birth uint64) *raftcmdpb.AttributeCoverage {
	t.Helper()
	id := attributes.KeyIdentity(key.Bytes())
	raw, err := commonpb.NewStringValue("old status").MarshalVT()
	require.NoError(t, err)

	return &raftcmdpb.AttributeCoverage{
		Id:            &raftcmdpb.AttributeID{Id: id.ID.Bytes(), Tag: id.Tag},
		AttrCode:      uint32(dal.SubAttrMetadata),
		BirthSequence: birth,
		Value:         &raftcmdpb.AttributeValue{RawValue: raw},
	}
}

func TestAccountPreloadRejectsUnissuedBirthBeforeSeeding(t *testing.T) {
	t.Parallel()
	fsm, store, _ := newTestMachine(t)
	fsm.State.NextSequenceID = 11
	key := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: "ledger", Account: "ephemeral:a"}, Key: "status"}
	owner := attributes.KeyIdentity(key.AccountKey.Bytes())
	accountSeed := &raftcmdpb.AttributeCoverage{
		Id:       &raftcmdpb.AttributeID{Id: owner.ID.Bytes(), Tag: owner.Tag},
		AttrCode: uint32(dal.SubAttrAccountIncarnation),
		Value:    &raftcmdpb.AttributeValue{},
	}
	metadata := metadataPreloadSeed(t, key, 11)
	plan := &raftcmdpb.ExecutionPlan{
		LastPersistedIndex: fsm.Registry.Cache.BaseIndex.Gen0,
		Attributes:         []*raftcmdpb.AttributeCoverage{accountSeed, metadata},
	}
	batch := store.OpenWriteSession()
	defer func() { require.NoError(t, batch.Cancel()) }()

	// Exactly the next sequence is unissued, even if preceding seeds are valid.
	raw, err := (&commonpb.AccountIncarnation{BirthSequence: 10}).MarshalVT()
	require.NoError(t, err)
	accountSeed.Value.RawValue = raw
	err = fsm.Preload(plan, batch, 0)
	var invalid *domain.ErrInvalidExecutionPlan
	require.ErrorAs(t, err, &invalid)
	require.Contains(t, invalid.Reason_, "attribute birth 11 has not been issued")
	require.Zero(t, fsm.Registry.Cache.AccountMetadata.Size())
	require.Zero(t, fsm.Registry.Cache.AccountIncarnations.Size())

	// A future birth claimed by an incarnation row itself is also invalid.
	metadata.BirthSequence = 10
	raw, err = (&commonpb.AccountIncarnation{BirthSequence: 12}).MarshalVT()
	require.NoError(t, err)
	accountSeed.Value.RawValue = raw
	err = fsm.Preload(plan, batch, 0)
	require.ErrorAs(t, err, &invalid)
	require.Contains(t, invalid.Reason_, "incarnation birth 12 has not been issued")
	require.Zero(t, fsm.Registry.Cache.AccountMetadata.Size())
	require.Zero(t, fsm.Registry.Cache.AccountIncarnations.Size())
}

func TestAccountPreloadKeepsAnOldSeedUnreachableAfterReopening(t *testing.T) {
	t.Parallel()
	fsm, store, _ := newTestMachine(t)
	fsm.State.NextSequenceID = 161
	key := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: "ledger", Account: "ephemeral:a"}, Key: "status"}
	owner := attributes.KeyIdentity(key.AccountKey.Bytes())
	fsm.Registry.Cache.AccountIncarnations.Put(owner.ID, attributes.Entry[*commonpb.AccountIncarnation]{
		Tag: owner.Tag, Data: &commonpb.AccountIncarnation{BirthSequence: 160},
	})
	seed := metadataPreloadSeed(t, key, 100)
	plan := &raftcmdpb.ExecutionPlan{
		LastPersistedIndex: fsm.Registry.Cache.BaseIndex.Gen0,
		Attributes:         []*raftcmdpb.AttributeCoverage{seed},
	}
	batch := store.OpenWriteSession()
	defer func() { require.NoError(t, batch.Cancel()) }()
	require.NoError(t, fsm.Preload(plan, batch, 0))

	oldID := attributes.MakeIncarnationCacheKey(attributes.KeyIdentity(key.Bytes()), 100)
	entry, found := fsm.Registry.Cache.AccountMetadata.Get(oldID.ID)
	require.True(t, found)
	require.Equal(t, commonpb.NewStringValue("old status"), entry.Data)
	derived := NewDerivedRegistry(fsm.Registry)
	_, err := derived.AccountMetadata.Get(key)
	require.ErrorIs(t, err, domain.ErrNotFound)

	// The newest issued birth can be preloaded and read through the same key.
	seed.BirthSequence = 160
	seed.Value.RawValue, err = commonpb.NewStringValue("current status").MarshalVT()
	require.NoError(t, err)
	require.NoError(t, fsm.Preload(plan, batch, 0))
	current, err := derived.AccountMetadata.Get(key)
	require.NoError(t, err)
	require.Equal(t, commonpb.NewStringValue("current status"), current)
}

func TestPrepareAccountPreloadUsesZeroBirthAfterDecode(t *testing.T) {
	t.Parallel()
	fsm, _, _ := newTestMachine(t)
	key := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: "ledger", Account: "ephemeral:a"}, Key: "status"}
	plan := &raftcmdpb.ExecutionPlan{Attributes: []*raftcmdpb.AttributeCoverage{metadataPreloadSeed(t, key, 0)}}
	encoded, err := plan.MarshalVT()
	require.NoError(t, err)
	var decoded raftcmdpb.ExecutionPlan
	require.NoError(t, decoded.UnmarshalVT(encoded))
	seeds, err := fsm.prepareAccountPreload(decoded.GetAttributes())
	require.NoError(t, err)
	require.Len(t, seeds, 1)
	require.Equal(t, attributes.MakeIncarnationCacheKey(attributes.KeyIdentity(key.Bytes()), 0), seeds[0].cacheID)

	decoded.Attributes[0].Value = nil
	seeds, err = fsm.prepareAccountPreload(decoded.GetAttributes())
	require.NoError(t, err)
	require.Empty(t, seeds)
}
