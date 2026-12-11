package readstore

import (
	"bytes"
	"fmt"
	"sort"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// AccountAssetCell is one account volume cell's index identity.
type AccountAssetCell struct {
	AssetBase string
	Precision uint8
	Color     string
}

type accountAssetBatchEvent struct {
	cell AccountAssetCell
	seq  uint64
	op   byte
}

func decodeAssetCell(group []byte) (AccountAssetCell, error) {
	i := bytes.IndexByte(group, 0)
	if i <= 0 || len(group) < i+2 {
		return AccountAssetCell{}, fmt.Errorf("malformed asset-by-account cell %x", group)
	}

	return AccountAssetCell{AssetBase: string(group[:i]), Precision: group[i+1], Color: string(group[i+2:])}, nil
}

func (wb *WriteBatch) recordAssetCellEvent(ledger, account, asset string, precision uint8, color string, seq uint64, op byte) {
	accounts := wb.assetCellEvents[ledger]
	if accounts == nil {
		accounts = make(map[string][]accountAssetBatchEvent)
		wb.assetCellEvents[ledger] = accounts
	}
	accounts[account] = append(accounts[account], accountAssetBatchEvent{AccountAssetCell{asset, precision, color}, seq, op})
}

// LiveAssetCells resolves the account's cells at pin, including uncommitted
// events in this batch. The overlay matters when a later log in one fold batch
// purges an account funded by an earlier log in that same batch.
func (wb *WriteBatch) LiveAssetCells(reader dal.PebbleReader, ledger, account string, pin uint64) (result []AccountAssetCell, err error) {
	prefix := AssetByAccountPrefix(dal.NewKeyBuilder(), ledger, account)
	it, err := reader.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: IncrementBytes(prefix)})
	if err != nil {
		return nil, err
	}
	defer func() {
		if closeErr := it.Close(); err == nil && closeErr != nil {
			err = closeErr
		}
	}()
	latest := make(map[AccountAssetCell]accountAssetBatchEvent)
	if !wb.deletedAssetLedgers[ledger] {
		for it.First(); it.Valid(); it.Next() {
			row, ok := parseIndexEventRow(it.Key(), len(prefix))
			if !ok {
				return nil, fmt.Errorf("malformed asset-by-account event key %x", it.Key())
			}
			if row.seq > pin {
				continue
			}
			cell, err := decodeAssetCell(row.group)
			if err != nil {
				return nil, err
			}
			latest[cell] = accountAssetBatchEvent{cell, row.seq, row.op}
		}
		if err := it.Error(); err != nil {
			return nil, err
		}
	}
	for _, event := range wb.assetCellEvents[ledger][account] {
		if event.seq > pin {
			continue
		}
		previous, ok := latest[event.cell]
		if !ok || event.seq > previous.seq || event.seq == previous.seq && event.op > previous.op {
			latest[event.cell] = event
		}
	}
	out := make([]AccountAssetCell, 0, len(latest))
	for cell, event := range latest {
		if event.op == IndexEventAdd {
			out = append(out, cell)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].AssetBase != out[j].AssetBase {
			return out[i].AssetBase < out[j].AssetBase
		}
		if out[i].Precision != out[j].Precision {
			return out[i].Precision < out[j].Precision
		}

		return out[i].Color < out[j].Color
	})

	return out, nil
}
