package state

import (
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// deleteAccountCurrentAttributes removes the complete primary volume and
// metadata namespaces for one account. The canonical separators make the
// ranges account-exact: address "a" does not include address "ab".
func deleteAccountCurrentAttributes(batch *dal.WriteSession, account domain.AccountKey) error {
	for _, kind := range []struct {
		sub byte
		sep byte
	}{
		{dal.SubAttrVolume, dal.CanonicalKeySepVolume},
		{dal.SubAttrMetadata, dal.CanonicalKeySepMetadata},
	} {
		prefix := []byte{dal.ZoneAttributes, kind.sub}
		prefix = account.AppendBytes(prefix)
		prefix = append(prefix, kind.sep)
		if err := batch.DeleteRange(prefix, dal.PrefixUpperBound(prefix), nil); err != nil {
			return fmt.Errorf("deleting account attributes kind 0x%02x: %w", kind.sub, err)
		}
	}

	return nil
}
