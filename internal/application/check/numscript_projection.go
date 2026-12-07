package check

import (
	"bytes"
	"context"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/pkg/semver"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const (
	replayPrefixNumscriptContent = 'n'
	replayPrefixNumscriptVersion = 'v'
)

// numscriptProjection derives content and latest pointers from the selected
// replay logs. The replica's library is only a comparison target.
type numscriptProjection struct{ replay *replayStore }

func (p numscriptProjection) setContent(key domain.NumscriptEntryKey, info *commonpb.NumscriptInfo) error {
	data, err := info.MarshalVT()
	if err != nil {
		return fmt.Errorf("encoding replay Numscript: %w", err)
	}

	return p.replay.db.Set(replayKey(replayPrefixNumscriptContent, key.Bytes()), data)
}

func (p numscriptProjection) setLatest(key domain.NumscriptVersionKey, version string) error {
	return p.replay.db.Set(replayKey(replayPrefixNumscriptVersion, key.Bytes()), []byte(version))
}

func (p numscriptProjection) observe(log *commonpb.Log) error {
	info := log.GetPayload().GetSavedNumscript().GetInfo()
	if info == nil {
		return nil
	}

	ck := domain.NumscriptEntryKey{LedgerName: info.GetLedger(), Name: info.GetName(), Version: info.GetVersion()}
	if err := p.setContent(ck, info); err != nil {
		return fmt.Errorf("writing replay Numscript content: %w", err)
	}

	// Saves may arrive out of version order. Latest advances only when
	// the newly observed version is greater.
	vk := domain.NumscriptVersionKey{LedgerName: info.GetLedger(), Name: info.GetName()}
	current, found, err := p.replay.db.Get(replayKey(replayPrefixNumscriptVersion, vk.Bytes()))
	if err != nil {
		return fmt.Errorf("reading replay Numscript version: %w", err)
	}
	if found && !numscriptVersionGreater(info.GetVersion(), string(current)) {
		return nil
	}

	if err := p.setLatest(vk, info.GetVersion()); err != nil {
		return fmt.Errorf("writing replay Numscript version: %w", err)
	}

	return nil
}

func decodeNumscriptContent(_ []byte, raw []byte) (*commonpb.NumscriptInfo, bool, error) {
	var info commonpb.NumscriptInfo
	if err := info.UnmarshalVT(raw); err != nil {
		return nil, false, fmt.Errorf("decoding replay Numscript content: %w", err)
	}

	return &info, true, nil
}

func decodeNumscriptVersion(_ []byte, raw []byte) (*commonpb.NumscriptVersionValue, bool, error) {
	return &commonpb.NumscriptVersionValue{Version: string(raw)}, true, nil
}

func (p numscriptProjection) compare(
	ctx context.Context,
	reader dal.PebbleReader,
	attrs *attributes.Attributes,
	callback func(*servicepb.CheckStoreEvent),
) error {
	mismatch := func(msg, ledger string) {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_NUMSCRIPT_MISMATCH, msg, 0, ledger, "", ""))
	}

	if err := mergeProjection(ctx, reader, attrs.NumscriptContent, p.replay, replayPrefixNumscriptContent, "numscript content", decodeNumscriptContent,
		func(raw []byte, stored, expected *commonpb.NumscriptInfo) error {
			var key domain.NumscriptEntryKey
			if err := key.Unmarshal(raw); err != nil {
				mismatch(fmt.Sprintf("stored numscript content has unparsable canonical key %x: %v", raw, err), "")

				return nil
			}
			if !bytes.Equal(raw, key.Bytes()) {
				mismatch(fmt.Sprintf("stored numscript content has noncanonical physical key %x", raw), key.LedgerName)

				return nil
			}

			switch {
			case stored == nil && expected != nil:
				mismatch(fmt.Sprintf("audit chain expects numscript content %q@%q for ledger %q but the store has no matching entry", key.Name, key.Version, key.LedgerName), key.LedgerName)
			case stored != nil && expected == nil:
				life, err := p.replay.ledgerLife(key.LedgerName)
				if err != nil {
					return err
				}
				if life&ledgerDeleted != 0 {
					mismatch(fmt.Sprintf("stored numscript content %q@%q for ledger %q survives a replayed DeleteLedger + completed cleanup", key.Name, key.Version, key.LedgerName), key.LedgerName)
				} else {
					mismatch(fmt.Sprintf("stored numscript content %q@%q for ledger %q has no matching SavedNumscript in the audit chain", key.Name, key.Version, key.LedgerName), key.LedgerName)
				}
			case stored != nil && !stored.EqualVT(expected):
				mismatch(fmt.Sprintf("numscript %q@%q for ledger %q: stored entry diverges from the audit-derived NumscriptInfo", key.Name, key.Version, key.LedgerName), key.LedgerName)
			}

			return nil
		}); err != nil {
		return err
	}

	return mergeProjection(ctx, reader, attrs.NumscriptVersion, p.replay, replayPrefixNumscriptVersion, "numscript version", decodeNumscriptVersion,
		func(raw []byte, stored, expected *commonpb.NumscriptVersionValue) error {
			var key domain.NumscriptVersionKey
			if err := key.Unmarshal(raw); err != nil {
				mismatch(fmt.Sprintf("stored numscript version pointer has unparsable canonical key %x: %v", raw, err), "")

				return nil
			}
			if !bytes.Equal(raw, key.Bytes()) {
				mismatch(fmt.Sprintf("stored numscript version pointer has noncanonical physical key %x", raw), key.LedgerName)

				return nil
			}

			switch {
			case stored == nil && expected != nil:
				mismatch(fmt.Sprintf("audit chain expects a numscript latest pointer for %q on ledger %q but the store has no matching entry", key.Name, key.LedgerName), key.LedgerName)
			case stored != nil && expected == nil:
				life, err := p.replay.ledgerLife(key.LedgerName)
				if err != nil {
					return err
				}
				if life&ledgerDeleted != 0 {
					mismatch(fmt.Sprintf("stored numscript latest pointer for %q on ledger %q survives a replayed DeleteLedger + completed cleanup", key.Name, key.LedgerName), key.LedgerName)
				} else {
					mismatch(fmt.Sprintf("stored numscript latest pointer for %q on ledger %q has no matching SavedNumscript in the audit chain", key.Name, key.LedgerName), key.LedgerName)
				}
			case stored != nil && stored.GetVersion() != expected.GetVersion():
				mismatch(fmt.Sprintf("numscript %q on ledger %q: stored latest pointer %q diverges from the audit-derived %q", key.Name, key.LedgerName, stored.GetVersion(), expected.GetVersion()), key.LedgerName)
			}

			return nil
		})
}

// numscriptVersionGreater reports whether a is a strictly greater full semver
// than b. A non-semver b is treated as smaller so a valid version always wins.
func numscriptVersionGreater(a, b string) bool {
	av, aerr := semver.Parse(a)
	bv, berr := semver.Parse(b)
	if aerr != nil {
		return false
	}

	if berr != nil {
		return true
	}

	return av.Compare(bv) > 0
}
