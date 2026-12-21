package state

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func readAccountCandidate[K attributes.Key, P readable[R], C accountCacheValue[P], R any](
	account *AccountCacheEntry[K, P, C],
	overlay *attributes.DerivedKeyStore[K, P],
	key K,
	fallback bool,
) (processing.AccountCandidate[R], error) {
	var out processing.AccountCandidate[R]
	if !fallback {
		if _, deleted := overlay.DirtyDeletions()[key]; deleted {
			out.Found, out.Staged, out.Deleted = true, true, true

			return out, nil
		}
		if payload, found := overlay.DirtyValues()[key]; found {
			var zero P
			out.Found, out.Staged, out.Deleted = true, true, payload == zero
			if !out.Deleted {
				out.Payload = payload.AsReader()
			}

			return out, nil
		}
	}

	canonical := key.AppendBytes(nil)
	var entry attributes.Entry[C]
	var found bool
	var err error
	if fallback {
		id := attributes.KeyIdentity(canonical)
		entry, found = account.cache.Gen1().Get(id.ID)
		if found && entry.Tag != id.Tag {
			err = &attributes.ErrCollisionDetected{Bytes: canonical, OriginalTag: entry.Tag, NewTag: id.Tag}
		}
	} else {
		entry, _, found, err = account.store.Lookup(canonical)
		if err != nil {
			return out, err
		}
	}
	if found {
		payload := entry.Data.GetPayload()
		var zero P
		out.Found, out.Birth, out.Deleted = true, entry.Data.CacheBirth(), entry.Deleted || payload == zero
		if !out.Deleted {
			out.Payload = payload.AsReader()
		}
	}

	return out, err
}

func (b *WriteSet) AccountIncarnation(key domain.AccountKey) (commonpb.AccountIncarnationReader, error) {
	row, err := b.Derived.AccountIncarnations.Get(key)
	if err != nil {
		return nil, err
	}
	if row == nil {
		return nil, domain.ErrNotFound
	}

	return row.AsReader(), nil
}

func (b *WriteSet) VolumeCandidate(key domain.VolumeKey, fallback bool) (processing.AccountCandidate[raftcmdpb.VolumePairReader], error) {
	return readAccountCandidate(b.fsm.Registry.Volumes, b.Derived.Volumes, key, fallback)
}

func (b *WriteSet) AccountMetadataCandidate(key domain.MetadataKey, fallback bool) (processing.AccountCandidate[commonpb.MetadataValueReader], error) {
	return readAccountCandidate(b.fsm.Registry.AccountMetadata, b.Derived.AccountMetadata, key, fallback)
}

func (g *gatedScope) AccountIncarnation(key domain.AccountKey) (commonpb.AccountIncarnationReader, error) {
	if err := g.CheckCoverage(dal.SubAttrAccountIncarnation, key); err != nil {
		return nil, err
	}

	return g.WriteSet.AccountIncarnation(key)
}

func (g *gatedScope) VolumeCandidate(key domain.VolumeKey, fallback bool) (processing.AccountCandidate[raftcmdpb.VolumePairReader], error) {
	if err := g.CheckCoverage(dal.SubAttrVolume, key); err != nil {
		return processing.AccountCandidate[raftcmdpb.VolumePairReader]{}, err
	}

	return g.WriteSet.VolumeCandidate(key, fallback)
}

func (g *gatedScope) AccountMetadataCandidate(key domain.MetadataKey, fallback bool) (processing.AccountCandidate[commonpb.MetadataValueReader], error) {
	if err := g.CheckCoverage(dal.SubAttrMetadata, key); err != nil {
		return processing.AccountCandidate[commonpb.MetadataValueReader]{}, err
	}

	return g.WriteSet.AccountMetadataCandidate(key, fallback)
}
