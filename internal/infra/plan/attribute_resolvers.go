package plan

import (
	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/bloom"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/preload"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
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

type cacheLookup func(at uint64, id attributes.U128, tag uint64, owner accountCacheIdentity) cache.CacheStatus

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
	attrCode   byte
	typeName   string
	checkCache cacheLookup
	loader     *preload.AttributeLoader[T]
	getValue   func(reader dal.PebbleGetter, canonicalKey []byte) (T, error)
	bloom      func() *bloom.Filter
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
		r.checkCache, r.loader, r.getValue, source,
		r.attrCode, nil, r.bloom(), logger, r.typeName, identities, getOwner,
	)
}

func (r *protoAttrResolver[T]) Loader() preload.LoaderOps { return r.loader }

func checkAttributeCache[V any](ac *cache.AttributeCache[V]) cacheLookup {
	return func(at uint64, id attributes.U128, _ uint64, _ accountCacheIdentity) cache.CacheStatus {
		return ac.CheckCache(at, id)
	}
}

func checkAccountCache[V any](ac *cache.AttributeCache[attributes.AccountValue[V]]) cacheLookup {
	return func(at uint64, id attributes.U128, tag uint64, owner accountCacheIdentity) cache.CacheStatus {
		entry, status := ac.CheckCacheEntry(at, id, func(candidate attributes.Entry[attributes.AccountValue[V]]) bool {
			return owner.present && (candidate.Tag != tag || candidate.Data.Birth == kv.Some(owner.birth))
		})
		if status == cache.CacheHit && entry.Tag != tag {
			return cache.CacheMiss
		}

		return status
	}
}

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
		dal.SubAttrLedger: &protoAttrResolver[*commonpb.LedgerInfo]{
			attrCode:   dal.SubAttrLedger,
			typeName:   "ledgers",
			checkCache: checkAttributeCache(c.Ledgers),
			loader:     loaders.Ledgers,
			getValue:   attrs.Ledger.Get,
			bloom:      filter(dal.SubAttrLedger),
		},
		dal.SubAttrBoundary: &protoAttrResolver[*raftcmdpb.LedgerBoundaries]{
			attrCode:   dal.SubAttrBoundary,
			typeName:   "boundaries",
			checkCache: checkAttributeCache(c.Boundaries),
			loader:     loaders.Boundaries,
			getValue:   attrs.Boundary.Get,
			bloom:      filter(dal.SubAttrBoundary),
		},
		dal.SubAttrVolume: &protoAttrResolver[*raftcmdpb.VolumePair]{
			attrCode:   dal.SubAttrVolume,
			typeName:   "volumes",
			checkCache: checkAccountCache(c.Volumes),
			loader:     loaders.Volumes,
			getValue:   attrs.Volume.Get,
			bloom:      filter(dal.SubAttrVolume),
		},
		dal.SubAttrReference: &protoAttrResolver[*commonpb.TransactionReferenceValue]{
			attrCode:   dal.SubAttrReference,
			typeName:   "references",
			checkCache: checkAttributeCache(c.References),
			loader:     loaders.References,
			getValue:   attrs.References.Get,
			bloom:      filter(dal.SubAttrReference),
		},
		dal.SubAttrSinkConfig: &protoAttrResolver[*commonpb.SinkConfig]{
			attrCode:   dal.SubAttrSinkConfig,
			typeName:   "sink_configs",
			checkCache: checkAttributeCache(c.SinkConfigs),
			loader:     loaders.SinkConfigs,
			getValue:   attrs.SinkConfig.Get,
			bloom:      filter(dal.SubAttrSinkConfig),
		},
		dal.SubAttrNumscriptVersion: &protoAttrResolver[*commonpb.NumscriptVersionValue]{
			attrCode:   dal.SubAttrNumscriptVersion,
			typeName:   "numscript_versions",
			checkCache: checkAttributeCache(c.NumscriptVersions),
			loader:     loaders.NumscriptVersions,
			getValue:   attrs.NumscriptVersion.Get,
			bloom:      filter(dal.SubAttrNumscriptVersion),
		},
		dal.SubAttrNumscriptContent: &protoAttrResolver[*commonpb.NumscriptInfo]{
			attrCode:   dal.SubAttrNumscriptContent,
			typeName:   "numscript_contents",
			checkCache: checkAttributeCache(c.NumscriptContents),
			loader:     loaders.NumscriptContents,
			getValue:   attrs.NumscriptContent.Get,
			bloom:      filter(dal.SubAttrNumscriptContent),
		},
		dal.SubAttrTransaction: &protoAttrResolver[*commonpb.TransactionState]{
			attrCode:   dal.SubAttrTransaction,
			typeName:   "transactions",
			checkCache: checkAttributeCache(c.Transactions),
			loader:     loaders.Transactions,
			getValue:   attrs.Transaction.Get,
			bloom:      filter(dal.SubAttrTransaction),
		},
		dal.SubAttrMetadata: &protoAttrResolver[*commonpb.MetadataValue]{
			attrCode:   dal.SubAttrMetadata,
			typeName:   "metadata",
			checkCache: checkAccountCache(c.AccountMetadata),
			loader:     loaders.AccountMetadata,
			getValue:   attrs.Metadata.Get,
			bloom:      filter(dal.SubAttrMetadata),
		},
		dal.SubAttrPreparedQuery: &protoAttrResolver[*commonpb.PreparedQuery]{
			attrCode:   dal.SubAttrPreparedQuery,
			typeName:   "prepared_queries",
			checkCache: checkAttributeCache(c.PreparedQueries),
			loader:     loaders.PreparedQueries,
			getValue:   attrs.PreparedQuery.Get,
			bloom:      filter(dal.SubAttrPreparedQuery),
		},
		dal.SubAttrLedgerMetadata: &protoAttrResolver[*commonpb.MetadataValue]{
			attrCode:   dal.SubAttrLedgerMetadata,
			typeName:   "ledger_metadata",
			checkCache: checkAttributeCache(c.LedgerMetadata),
			loader:     loaders.LedgerMetadata,
			getValue:   attrs.LedgerMetadata.Get,
			bloom:      filter(dal.SubAttrLedgerMetadata),
		},
		dal.SubAttrIndex: &protoAttrResolver[*commonpb.Index]{
			attrCode:   dal.SubAttrIndex,
			typeName:   "indexes",
			checkCache: checkAttributeCache(c.Indexes),
			loader:     loaders.Indexes,
			getValue:   attrs.Index.Get,
			bloom:      filter(dal.SubAttrIndex),
		},
		dal.SubAttrAccountIncarnation: &protoAttrResolver[*commonpb.AccountIncarnation]{
			attrCode:   dal.SubAttrAccountIncarnation,
			typeName:   "account_incarnations",
			checkCache: checkAttributeCache(c.AccountIncarnations),
			loader:     loaders.AccountIncarnations,
			getValue:   attrs.AccountIncarnation.Get,
			bloom:      filter(dal.SubAttrAccountIncarnation),
		},
	}
}
