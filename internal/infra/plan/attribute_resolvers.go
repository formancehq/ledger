package plan

import (
	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
	"github.com/formancehq/ledger/pkg/proto/v3/ledgerpb"

	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/bloom"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/preload"
	commonpb "github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// attrResolver is the non-generic view over one attribute type's
// resolve pipeline. Each attribute cache carries a different generic
// value type T, so the concrete implementation is
// protoAttrResolver[T]; the interface exists so the builder can hold
// them uniformly in a map keyed by attrCode.
type attrResolver interface {
	// Resolve walks the keys map (U128 id → CoverageEntry) through
	// resolveCoverage for this attribute's cache/loader/store bindings.
	// Both the id (map key) and the tag (entry field) are pre-computed
	// at Coverage.Add time — no re-hashing happens here. Returns the
	// batch of AttributeCoverage entries and the tracker keys the
	// caller must associate with Loader() for the CleanupToken.
	Resolve(
		keys map[attributes.U128]CoverageEntry,
		nextIndex, boundary, cacheEpoch uint64,
		source accountPreloadSource,
		logger logging.Logger,
		identities map[attributes.U128]accountCacheIdentity,
		getOwner func(dal.PebbleGetter, []byte) (*commonpb.AccountIncarnation, error),
	) (*resolveResult, error)

	// Loader returns the AttributeLoader tied to this resolver so the
	// builder can register it in the CleanupToken. Non-generic so the
	// registration is uniform across attribute types.
	Loader() preload.LoaderOps
}

// protoAttrResolver binds one attribute cache/loader/store triple for
// the resolve pipeline. One instance per dal.SubAttrX code lives in
// Builder.resolvers, populated at NewBuilder.
//
// bloom is a closure rather than a captured pointer: bloom.FilterSet is
// swappable across the ledger lifetime and the Builder.bloomFilter
// accessor takes a fresh snapshot per call to keep readiness and the
// filter pointer coherent (see #317). Storing a stale pointer here
// would defeat that.
type protoAttrResolver[T interface {
	MarshalVT() ([]byte, error)
}] struct {
	attrCode byte
	typeName string
	cache    *cache.AttributeCache[T]
	loader   *preload.AttributeLoader[T]
	getValue func(reader dal.PebbleGetter, canonicalKey []byte) (T, error)
	bloom    func() *bloom.Filter
}

func (r *protoAttrResolver[T]) Resolve(
	keys map[attributes.U128]CoverageEntry,
	nextIndex, boundary, cacheEpoch uint64,
	source accountPreloadSource,
	logger logging.Logger,
	identities map[attributes.U128]accountCacheIdentity,
	getOwner func(dal.PebbleGetter, []byte) (*commonpb.AccountIncarnation, error),
) (*resolveResult, error) {
	return resolveCoverage[T](
		keys, nextIndex, boundary, cacheEpoch,
		r.cache, r.loader, r.getValue, source,
		r.attrCode, nil, r.bloom(), logger, r.typeName, identities, getOwner,
	)
}

func (r *protoAttrResolver[T]) Loader() preload.LoaderOps { return r.loader }

// buildAttrResolvers returns the full registration set keyed by
// dal.SubAttrX for every attribute cache. Adding a new attribute
// cache means adding one entry here — no changes needed in Coverage,
// admission call sites, coverage_bits, or the builder loop.
func buildAttrResolvers(
	c *cache.Cache,
	attrs *attributes.Attributes,
	loaders *preload.Loaders,
	bloomLookup func(sub byte) *bloom.Filter,
) map[byte]attrResolver {
	// bloomLookup takes a snapshot per call (see Builder.bloomFilter);
	// wrap it in per-attrCode closures so each resolver captures its own
	// attribute code without threading it through the Resolve signature.
	filter := func(sub byte) func() *bloom.Filter {
		return func() *bloom.Filter { return bloomLookup(sub) }
	}

	return map[byte]attrResolver{
		dal.SubAttrLedger: &protoAttrResolver[*ledgerpb.LedgerInfo]{
			attrCode: dal.SubAttrLedger,
			typeName: "ledgers",
			cache:    c.Ledgers,
			loader:   loaders.Ledgers,
			getValue: attrs.Ledger.Get,
			bloom:    filter(dal.SubAttrLedger),
		},
		dal.SubAttrBoundary: &protoAttrResolver[*raftcmdpb.LedgerBoundaries]{
			attrCode: dal.SubAttrBoundary,
			typeName: "boundaries",
			cache:    c.Boundaries,
			loader:   loaders.Boundaries,
			getValue: attrs.Boundary.Get,
			bloom:    filter(dal.SubAttrBoundary),
		},
		dal.SubAttrVolume: &protoAttrResolver[*raftcmdpb.VolumePair]{
			attrCode: dal.SubAttrVolume,
			typeName: "volumes",
			cache:    c.Volumes,
			loader:   loaders.Volumes,
			getValue: attrs.Volume.Get,
			bloom:    filter(dal.SubAttrVolume),
		},
		dal.SubAttrReference: &protoAttrResolver[*commonpb.TransactionReferenceValue]{
			attrCode: dal.SubAttrReference,
			typeName: "references",
			cache:    c.References,
			loader:   loaders.References,
			getValue: attrs.References.Get,
			bloom:    filter(dal.SubAttrReference),
		},
		dal.SubAttrSinkConfig: &protoAttrResolver[*ledgerpb.SinkConfig]{
			attrCode: dal.SubAttrSinkConfig,
			typeName: "sink_configs",
			cache:    c.SinkConfigs,
			loader:   loaders.SinkConfigs,
			getValue: attrs.SinkConfig.Get,
			bloom:    filter(dal.SubAttrSinkConfig),
		},
		dal.SubAttrNumscriptVersion: &protoAttrResolver[*commonpb.NumscriptVersionValue]{
			attrCode: dal.SubAttrNumscriptVersion,
			typeName: "numscript_versions",
			cache:    c.NumscriptVersions,
			loader:   loaders.NumscriptVersions,
			getValue: attrs.NumscriptVersion.Get,
			bloom:    filter(dal.SubAttrNumscriptVersion),
		},
		dal.SubAttrNumscriptContent: &protoAttrResolver[*ledgerpb.NumscriptInfo]{
			attrCode: dal.SubAttrNumscriptContent,
			typeName: "numscript_contents",
			cache:    c.NumscriptContents,
			loader:   loaders.NumscriptContents,
			getValue: attrs.NumscriptContent.Get,
			bloom:    filter(dal.SubAttrNumscriptContent),
		},
		dal.SubAttrTransaction: &protoAttrResolver[*commonpb.TransactionState]{
			attrCode: dal.SubAttrTransaction,
			typeName: "transactions",
			cache:    c.Transactions,
			loader:   loaders.Transactions,
			getValue: attrs.Transaction.Get,
			bloom:    filter(dal.SubAttrTransaction),
		},
		dal.SubAttrMetadata: &protoAttrResolver[*ledgerpb.MetadataValue]{
			attrCode: dal.SubAttrMetadata,
			typeName: "metadata",
			cache:    c.AccountMetadata,
			loader:   loaders.AccountMetadata,
			getValue: attrs.Metadata.Get,
			bloom:    filter(dal.SubAttrMetadata),
		},
		dal.SubAttrPreparedQuery: &protoAttrResolver[*ledgerpb.PreparedQuery]{
			attrCode: dal.SubAttrPreparedQuery,
			typeName: "prepared_queries",
			cache:    c.PreparedQueries,
			loader:   loaders.PreparedQueries,
			getValue: attrs.PreparedQuery.Get,
			bloom:    filter(dal.SubAttrPreparedQuery),
		},
		dal.SubAttrLedgerMetadata: &protoAttrResolver[*ledgerpb.MetadataValue]{
			attrCode: dal.SubAttrLedgerMetadata,
			typeName: "ledger_metadata",
			cache:    c.LedgerMetadata,
			loader:   loaders.LedgerMetadata,
			getValue: attrs.LedgerMetadata.Get,
			bloom:    filter(dal.SubAttrLedgerMetadata),
		},
		dal.SubAttrIndex: &protoAttrResolver[*ledgerpb.Index]{
			attrCode: dal.SubAttrIndex,
			typeName: "indexes",
			cache:    c.Indexes,
			loader:   loaders.Indexes,
			getValue: attrs.Index.Get,
			bloom:    filter(dal.SubAttrIndex),
		},
		dal.SubAttrAccountIncarnation: &protoAttrResolver[*commonpb.AccountIncarnation]{
			attrCode: dal.SubAttrAccountIncarnation,
			typeName: "account_incarnations",
			cache:    c.AccountIncarnations,
			loader:   loaders.AccountIncarnations,
			getValue: attrs.AccountIncarnation.Get,
			bloom:    filter(dal.SubAttrAccountIncarnation),
		},
	}
}
