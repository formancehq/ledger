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
		AttrCode: uint32(dal.SubAttrMetadata), CanonicalKey: key.Bytes(),
		BirthSequence: 10, IncarnationPresent: true,
		Value: &raftcmdpb.AttributeValue{RawValue: metadataRaw},
	}
	seeds, err := fsm.prepareAccountPreload([]*raftcmdpb.AttributeCoverage{metadata, incarnation})
	require.NoError(t, err)
	require.Len(t, seeds, 2)
	require.Same(t, incarnation, seeds[0].plan, "incarnation seed must precede dependent metadata")
	require.True(t, seeds[1].account)
	require.Equal(t, attributes.MakeIncarnationCacheKey(key.Bytes(), 10), seeds[1].cacheID)

	metadata.BirthSequence = 11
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
	metadata.CanonicalKey = nil
	metadata.BirthSequence = 0
	metadata.IncarnationPresent = false
	incarnation.Value = nil
	seeds, err = fsm.prepareAccountPreload([]*raftcmdpb.AttributeCoverage{metadata, incarnation})
	require.NoError(t, err)
	require.Empty(t, seeds)
}
