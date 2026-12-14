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

func TestPrepareAccountPreloadValidatesBeforeSeeding(t *testing.T) {
	t.Parallel()
	fsm, _, _ := newTestMachine(t)
	key := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: "ledger", Account: "ephemeral:a"}, Key: "status"}
	accountID, accountTag := attributes.MakeKey(key.AccountKey.Bytes())
	metadataID, metadataTag := attributes.MakeKey(key.Bytes())
	incarnationRaw, err := (&commonpb.AccountIncarnation{BirthSequence: 10}).MarshalVT()
	require.NoError(t, err)
	metadataRaw, err := commonpb.NewStringValue("active").MarshalVT()
	require.NoError(t, err)
	incarnation := &raftcmdpb.AttributeCoverage{
		Id:       &raftcmdpb.AttributeID{Id: accountID.Bytes(), Tag: accountTag},
		AttrCode: uint32(dal.SubAttrAccountIncarnation),
		Value:    &raftcmdpb.AttributeValue{RawValue: incarnationRaw},
	}
	metadata := &raftcmdpb.AttributeCoverage{
		Id:       &raftcmdpb.AttributeID{Id: metadataID.Bytes(), Tag: metadataTag},
		AttrCode: uint32(dal.SubAttrMetadata), IncarnationEntry: 2,
		BirthSequence: new(uint64(10)),
		Value:         &raftcmdpb.AttributeValue{RawValue: metadataRaw},
	}
	seeds, err := fsm.prepareAccountPreload([]*raftcmdpb.AttributeCoverage{metadata, incarnation})
	require.NoError(t, err)
	require.Len(t, seeds, 2)
	require.Same(t, incarnation, seeds[0].plan, "incarnation seed must precede dependent metadata")
	require.True(t, seeds[1].account)
	require.Equal(t, attributes.MakeIncarnationCacheKey(attributes.KeyIdentity(key.AccountKey.Bytes()), 10, attributes.KeyIdentity(key.Bytes())), seeds[1].cacheID)

	metadata.BirthSequence = new(uint64(11))
	before := fsm.Registry.Cache.AccountMetadata.Size()
	_, err = fsm.prepareAccountPreload([]*raftcmdpb.AttributeCoverage{metadata, incarnation})
	require.ErrorContains(t, err, "source incarnation is ahead of apply")
	require.Equal(t, before, fsm.Registry.Cache.AccountMetadata.Size())

	// A previous lifetime's disk seed remains an authorized coverage key
	// but will not populate the reborn account.
	fsm.Registry.Cache.AccountIncarnations.Put(accountID, attributes.Entry[*commonpb.AccountIncarnation]{
		Tag: accountTag, Data: &commonpb.AccountIncarnation{BirthSequence: 12},
	})
	seeds, err = fsm.prepareAccountPreload([]*raftcmdpb.AttributeCoverage{metadata, incarnation})
	require.NoError(t, err)
	require.Len(t, seeds, 1)
	require.Same(t, incarnation, seeds[0].plan)
	metadata.Value = nil
	metadata.IncarnationEntry = 0
	metadata.BirthSequence = nil
	incarnation.Value = nil
	seeds, err = fsm.prepareAccountPreload([]*raftcmdpb.AttributeCoverage{metadata, incarnation})
	require.NoError(t, err)
	require.Empty(t, seeds)
}

func TestPrepareAccountPreloadDistinguishesZeroBirthFromMissingBirth(t *testing.T) {
	t.Parallel()
	fsm, _, _ := newTestMachine(t)
	account := domain.AccountKey{LedgerName: "ledger", Account: "ephemeral:a"}
	key := domain.MetadataKey{AccountKey: account, Key: "status"}
	accountID, accountTag := attributes.MakeKey(account.Bytes())
	metadataID, metadataTag := attributes.MakeKey(key.Bytes())
	incarnationRaw, err := (&commonpb.AccountIncarnation{}).MarshalVT()
	require.NoError(t, err)
	metadataRaw, err := commonpb.NewStringValue("active").MarshalVT()
	require.NoError(t, err)

	plan := &raftcmdpb.ExecutionPlan{Attributes: []*raftcmdpb.AttributeCoverage{
		{
			Id:       &raftcmdpb.AttributeID{Id: accountID.Bytes(), Tag: accountTag},
			AttrCode: uint32(dal.SubAttrAccountIncarnation),
			Value:    &raftcmdpb.AttributeValue{RawValue: incarnationRaw},
		},
		{
			Id:               &raftcmdpb.AttributeID{Id: metadataID.Bytes(), Tag: metadataTag},
			AttrCode:         uint32(dal.SubAttrMetadata),
			IncarnationEntry: 1,
			BirthSequence:    new(uint64(0)),
			Value:            &raftcmdpb.AttributeValue{RawValue: metadataRaw},
		},
	}}

	encoded, err := plan.MarshalVT()
	require.NoError(t, err)
	var decoded raftcmdpb.ExecutionPlan
	require.NoError(t, decoded.UnmarshalVT(encoded))
	seeds, err := fsm.prepareAccountPreload(decoded.GetAttributes())
	require.NoError(t, err)
	require.Len(t, seeds, 2)
	require.Equal(t, attributes.MakeIncarnationCacheKey(attributes.KeyIdentity(key.AccountKey.Bytes()), 0, attributes.KeyIdentity(key.Bytes())), seeds[1].cacheID)

	metadata := decoded.GetAttributes()[1]
	metadata.IncarnationEntry = 0
	_, err = fsm.prepareAccountPreload(decoded.GetAttributes())
	require.ErrorContains(t, err, "out of range")

	metadata.IncarnationEntry = 3
	_, err = fsm.prepareAccountPreload(decoded.GetAttributes())
	require.ErrorContains(t, err, "out of range")

	metadata.IncarnationEntry = 2
	_, err = fsm.prepareAccountPreload(decoded.GetAttributes())
	require.ErrorContains(t, err, "is not an account incarnation")

	metadata.IncarnationEntry = 1
	metadata.BirthSequence = nil
	_, err = fsm.prepareAccountPreload(decoded.GetAttributes())
	require.ErrorContains(t, err, "has no source incarnation")
}
