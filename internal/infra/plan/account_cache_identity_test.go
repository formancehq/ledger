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
	oldID := attributes.MakeIncarnationCacheKey(attributes.KeyIdentity(key.AccountKey.Bytes()), 7, attributes.KeyIdentity(key.Bytes()))
	c.AccountMetadata.Gen1().Put(oldID.ID, attributes.Entry[*commonpb.MetadataValue]{Tag: oldID.Tag, Data: commonpb.NewStringValue("stale")})

	needs := NewCoverage()
	needs.Add(dal.SubAttrMetadata, key.Bytes())
	needs.Add(dal.SubAttrAccountIncarnation, key.AccountKey.Bytes())
	builder := NewBuilder(node.NewIndexTracker(1), c, attrs, store, nil, logger, 0)
	build, err := builder.Build(needs, []WriteOperation{{Coverage: needs}})
	require.NoError(t, err)
	defer build.ReleaseLoaders()
	plan := metadataPlan(t, build.ExecutionPlan)
	require.Equal(t, canonicalID[:], plan.GetId().GetId())
	require.Zero(t, plan.GetIncarnationEntry())
	require.Nil(t, plan.BirthSequence)
	require.Nil(t, plan.GetValue(), "absent incarnation must bypass the stale old cache")

	incarnationID, incarnationTag := attributes.MakeKey(key.AccountKey.Bytes())
	c.AccountIncarnations.Put(incarnationID, attributes.Entry[*commonpb.AccountIncarnation]{
		Tag: incarnationTag, Data: &commonpb.AccountIncarnation{BirthSequence: 8},
	})
	build, err = builder.Build(needs, []WriteOperation{{Coverage: needs}})
	require.NoError(t, err)
	defer build.ReleaseLoaders()
	plan = metadataPlan(t, build.ExecutionPlan)
	require.Nil(t, plan.BirthSequence)
	require.Zero(t, plan.GetBirthSequence())
	require.Nil(t, plan.GetValue(), "birth 7 cache slot cannot satisfy birth 8")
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
	_, err = attrs.AccountIncarnation.Set(batch, owner, &commonpb.AccountIncarnation{BirthSequence: 7})
	require.NoError(t, err)
	_, err = attrs.Metadata.Set(batch, key.Bytes(), commonpb.NewStringValue("from birth 7"))
	require.NoError(t, err)
	require.NoError(t, batch.Commit())

	// The re-fund is visible to admission's cache while the primary commit
	// still serves birth 7 and its untouched metadata.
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
	require.NotZero(t, seed.GetIncarnationEntry())
	incarnation := build.ExecutionPlan.GetAttributes()[seed.GetIncarnationEntry()-1]
	require.EqualValues(t, dal.SubAttrAccountIncarnation, incarnation.GetAttrCode())
	require.Equal(t, id.Bytes(), incarnation.GetId().GetId())
	require.Equal(t, tag, incarnation.GetId().GetTag())
	require.NotNil(t, seed.BirthSequence)
	require.Equal(t, uint64(7), seed.GetBirthSequence())
	value := &commonpb.MetadataValue{}
	require.NoError(t, value.UnmarshalVT(seed.GetValue().GetRawValue()))
	require.Equal(t, commonpb.NewStringValue("from birth 7"), value)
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
