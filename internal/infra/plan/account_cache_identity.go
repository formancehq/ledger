package plan

import (
	"errors"
	"fmt"
	"io"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// resolveAccountCacheIdentities observes each dependent account once before
// volume and metadata cache resolution. Coverage IDs stay canonical; only the
// cache/loader lookup uses the account's current birth token.
func (p *Builder) resolveAccountCacheIdentities(nextIndex uint64, needs *Coverage, source dal.PebbleGetter) (map[byte]map[attributes.U128]accountCacheIdentity, error) {
	identities := make(map[byte]map[attributes.U128]accountCacheIdentity, 2)
	accounts := make(map[domain.AccountKey]accountCacheIdentity)
	for _, kind := range []byte{dal.SubAttrVolume, dal.SubAttrMetadata} {
		keys := needs.Attributes[kind]
		if len(keys) == 0 {
			continue
		}
		out := make(map[attributes.U128]accountCacheIdentity, len(keys))
		for id, entry := range keys {
			account, err := accountForAttribute(kind, entry.Canonical)
			if err != nil {
				return nil, err
			}
			ownerID := attributes.KeyIdentity(account.Bytes())
			if _, ok := needs.Attributes[dal.SubAttrAccountIncarnation][ownerID.ID]; !ok {
				return nil, fmt.Errorf("account cache identity: missing incarnation coverage for %s/%s", account.LedgerName, account.Account)
			}
			identity, ok := accounts[account]
			if !ok {
				identity, err = p.accountIdentity(nextIndex, account, source)
				if err != nil {
					return nil, err
				}
				accounts[account] = identity
			}
			if identity.present {
				identity.cacheID = attributes.MakeIncarnationCacheKey(ownerID, identity.birth, attributes.IDWithTag{ID: id, Tag: entry.Tag})
			}
			identity.owner = account
			identity.ownerID = ownerID
			out[id] = identity
		}
		identities[kind] = out
	}

	return identities, nil
}

func accountForAttribute(kind byte, canonical []byte) (domain.AccountKey, error) {
	switch kind {
	case dal.SubAttrVolume:
		var key domain.VolumeKey
		if err := key.Unmarshal(canonical); err != nil {
			return domain.AccountKey{}, fmt.Errorf("decoding volume cache key: %w", err)
		}

		return key.AccountKey, nil
	case dal.SubAttrMetadata:
		var key domain.MetadataKey
		if err := key.Unmarshal(canonical); err != nil {
			return domain.AccountKey{}, fmt.Errorf("decoding metadata cache key: %w", err)
		}

		return key.AccountKey, nil
	default:
		return domain.AccountKey{}, fmt.Errorf("unsupported account cache kind 0x%x", kind)
	}
}

func (p *Builder) accountIdentity(nextIndex uint64, account domain.AccountKey, source dal.PebbleGetter) (accountCacheIdentity, error) {
	id, tag := attributes.MakeKey(account.Bytes())
	switch p.cache.AccountIncarnations.CheckCache(nextIndex, id) {
	case cache.CacheUnreachable:
		return accountCacheIdentity{}, ErrCacheHorizonExceeded
	case cache.CacheHit:
		entry, ok := p.cache.AccountIncarnations.Get(id)
		if !ok {
			// Rotation may have retired the entry after CheckCache.
			break
		}
		if entry.Tag != tag {
			return accountCacheIdentity{}, fmt.Errorf("account cache identity: incarnation cache tag mismatch for %s/%s", account.LedgerName, account.Account)
		}
		if entry.Deleted {
			return accountCacheIdentity{}, nil
		}
		if entry.Data == nil {
			return accountCacheIdentity{}, fmt.Errorf("account cache identity: nil incarnation for %s/%s", account.LedgerName, account.Account)
		}

		return accountCacheIdentity{birth: entry.Data.GetBirthSequence(), present: true}, nil
	case cache.CacheMiss:
	default:
		return accountCacheIdentity{}, errors.New("account cache identity: unknown cache status")
	}
	row, err := p.attrs.AccountIncarnation.Get(source, account.Bytes())
	if err != nil {
		return accountCacheIdentity{}, err
	}
	if row == nil {
		return accountCacheIdentity{}, nil
	}

	return accountCacheIdentity{birth: row.GetBirthSequence(), present: true}, nil
}

// accountPreloadSource pins the same durable view for disk-loaded owners and
// children. Opening lazily keeps a cache-hit-only plan off the primary store.
type accountPreloadSource struct {
	open func() (*dal.ReadHandle, error)
}

func (s accountPreloadSource) Get(key []byte) ([]byte, io.Closer, error) {
	holder, err := s.open()
	if err != nil {
		return nil, nil, err
	}

	return holder.Get(key)
}
