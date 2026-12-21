package plan

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestBuildAccountMetadataBypassesOldBirthCache(t *testing.T) {
	t.Parallel()
	logger := logging.FromContext(logging.TestingContext())
	meter := noop.NewMeterProvider().Meter("test")
	store, err := dal.NewStore(t.TempDir(), logger, meter, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	attrs := attributes.New()
	c, err := cache.New(1000, meter)
	require.NoError(t, err)
	key := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "ephemeral:a"}, Key: "status"}
	canonicalID, _ := attributes.MakeKey(key.Bytes())
	oldID := attributes.KeyIdentity(key.Bytes())
	c.AccountMetadata.Gen1().Put(oldID.ID, attributes.Entry[attributes.AccountValue[*commonpb.MetadataValue]]{Tag: oldID.Tag, Data: attributes.AccountValue[*commonpb.MetadataValue]{Payload: commonpb.NewStringValue("stale"), Birth: kv.Some(uint64(7))}})

	needs := NewCoverage()
	needs.Add(dal.SubAttrMetadata, key.Bytes())
	needs.Add(dal.SubAttrAccountIncarnation, key.AccountKey.Bytes())
	builder := NewBuilder(node.NewIndexTracker(1), c, attrs, store, nil, logger, 0)
	build, err := builder.Build(needs, []WriteOperation{{Coverage: needs}})
	require.NoError(t, err)
	defer build.ReleaseLoaders()
	plan := metadataPlan(t, build.ExecutionPlan)
	require.Equal(t, canonicalID[:], plan.GetId().GetId())
	require.Zero(t, plan.GetValue().GetBirthSequence())
	require.Nil(t, plan.GetValue(), "absent incarnation must bypass the stale old cache")

	incarnation := &commonpb.AccountIncarnation{BirthSequence: 8}
	current := commonpb.NewStringValue("after reopening")
	batch := store.OpenWriteSession()
	_, err = attrs.AccountIncarnation.Set(batch, key.AccountKey.Bytes(), incarnation)
	require.NoError(t, err)
	_, err = attrs.Metadata.Set(batch, key.Bytes(), current)
	require.NoError(t, err)
	require.NoError(t, batch.Commit())

	incarnationID, incarnationTag := attributes.MakeKey(key.AccountKey.Bytes())
	c.AccountIncarnations.Put(incarnationID, attributes.Entry[*commonpb.AccountIncarnation]{
		Tag: incarnationTag, Data: incarnation,
	})
	build, err = builder.Build(needs, []WriteOperation{{Coverage: needs}})
	require.NoError(t, err)
	defer build.ReleaseLoaders()
	plan = metadataPlan(t, build.ExecutionPlan)
	require.Equal(t, canonicalID[:], plan.GetId().GetId())
	require.NotNil(t, plan.GetValue(), "a stale slot must cause a real reload")
	require.Equal(t, incarnation.GetBirthSequence(), plan.GetValue().GetBirthSequence())
	got := &commonpb.MetadataValue{}
	require.NoError(t, got.UnmarshalVT(plan.GetValue().GetRawValue()))
	require.Equal(t, current, got)
}

func TestBuildAccountSeedUsesDurableBirth(t *testing.T) {
	t.Parallel()
	logger := logging.FromContext(logging.TestingContext())
	meter := noop.NewMeterProvider().Meter("test")
	store, err := dal.NewStore(t.TempDir(), logger, meter, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	attrs := attributes.New()
	c, err := cache.New(1000, meter)
	require.NoError(t, err)
	key := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "ephemeral:a"}, Key: "status"}
	owner := key.AccountKey.Bytes()
	batch := store.OpenWriteSession()
	_, err = attrs.AccountIncarnation.Set(batch, owner, &commonpb.AccountIncarnation{})
	require.NoError(t, err)
	_, err = attrs.Metadata.Set(batch, key.Bytes(), commonpb.NewStringValue("from birth zero"))
	require.NoError(t, err)
	require.NoError(t, batch.Commit())

	// The re-fund is visible to admission's cache while the primary commit
	// still serves birth zero and its untouched metadata.
	id, tag := attributes.MakeKey(owner)
	c.AccountIncarnations.Put(id, attributes.Entry[*commonpb.AccountIncarnation]{
		Tag: tag, Data: &commonpb.AccountIncarnation{BirthSequence: 8},
	})
	needs := NewCoverage()
	needs.Add(dal.SubAttrMetadata, key.Bytes())
	needs.Add(dal.SubAttrAccountIncarnation, owner)
	builder := NewBuilder(node.NewIndexTracker(1), c, attrs, store, nil, logger, 0)
	build, err := builder.Build(needs, []WriteOperation{{Coverage: needs}})
	require.NoError(t, err)
	defer build.ReleaseLoaders()
	seed := metadataPlan(t, build.ExecutionPlan)
	require.Zero(t, seed.GetValue().GetBirthSequence())
	value := &commonpb.MetadataValue{}
	require.NoError(t, value.UnmarshalVT(seed.GetValue().GetRawValue()))
	require.Equal(t, commonpb.NewStringValue("from birth zero"), value)
}

func TestBuildRejectsPrimaryAccountAttributeWithoutIncarnation(t *testing.T) {
	t.Parallel()
	logger := logging.FromContext(logging.TestingContext())
	meter := noop.NewMeterProvider().Meter("test")
	store, err := dal.NewStore(t.TempDir(), logger, meter, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	attrs := attributes.New()
	c, err := cache.New(1000, meter)
	require.NoError(t, err)
	key := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "ephemeral:a"}, Key: "status"}
	batch := store.OpenWriteSession()
	_, err = attrs.Metadata.Set(batch, key.Bytes(), commonpb.NewStringValue("orphan"))
	require.NoError(t, err)
	require.NoError(t, batch.Commit())
	needs := NewCoverage()
	needs.Add(dal.SubAttrMetadata, key.Bytes())
	needs.Add(dal.SubAttrAccountIncarnation, key.AccountKey.Bytes())
	builder := NewBuilder(node.NewIndexTracker(1), c, attrs, store, nil, logger, 0)
	build, err := builder.Build(needs, []WriteOperation{{Coverage: needs}})
	if build != nil {
		build.ReleaseLoaders()
	}
	var orphan *ErrOrphanAccountAttribute
	require.True(t, errors.As(err, &orphan), "expected orphan precondition, got %v", err)
	require.Equal(t, dal.SubAttrMetadata, orphan.AttrCode)
}

func metadataPlan(t *testing.T, execution *raftcmdpb.ExecutionPlan) *raftcmdpb.AttributeCoverage {
	t.Helper()
	for _, plan := range execution.GetAttributes() {
		if plan.GetAttrCode() == uint32(dal.SubAttrMetadata) {
			return plan
		}
	}
	t.Fatal("metadata coverage missing")

	return nil
}
