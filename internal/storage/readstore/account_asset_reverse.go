package readstore

import (
	"bytes"
	"fmt"
	"slices"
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

type assetCellPrune struct {
	through uint64
	all     bool // every committed event for this account is masked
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
		accounts = make(map[string]map[AccountAssetCell][]accountAssetBatchEvent)
		wb.assetCellEvents[ledger] = accounts
	}
	cells := accounts[account]
	if cells == nil {
		cells = make(map[AccountAssetCell][]accountAssetBatchEvent)
		accounts[account] = cells
	}
	cell := AccountAssetCell{asset, precision, color}
	event := accountAssetBatchEvent{cell, seq, op}
	events := cells[cell]
	// Live folding appends in sequence order. A historical backfill may write
	// older sequences afterwards, so keep each cell ordered for pinned lookup.
	if len(events) == 0 || events[len(events)-1].seq < seq || events[len(events)-1].seq == seq && events[len(events)-1].op < op {
		cells[cell] = append(events, event)

		return
	}
	position := sort.Search(len(events), func(i int) bool {
		return events[i].seq > seq || events[i].seq == seq && events[i].op >= op
	})
	if position < len(events) && events[position] == event {
		return
	}
	cells[cell] = slices.Insert(events, position, event)
}

// LiveAssetCells resolves the account's cells at pin, including uncommitted
// events in this batch. The overlay matters when a later log in one fold batch
// purges an account funded by an earlier log in that same batch. This is
// builder bookkeeping: PruneAssetCells discards closed reverse history, so
// historical queries must resolve the forward event index instead.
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
	pruned := wb.assetCellPrunes[ledger][account]
	if !wb.deletedAssetLedgers[ledger] && !pruned.all {
		for it.First(); it.Valid(); {
			first, ok := parseIndexEventRow(it.Key(), len(prefix))
			if !ok {
				return nil, fmt.Errorf("malformed asset-by-account event key %x", it.Key())
			}
			group := bytes.Clone(first.group)
			cell, err := decodeAssetCell(group)
			if err != nil {
				return nil, err
			}
			// Seek within a cell instead of walking its retained history. In
			// particular, startup catch-up runs before event GC can reclaim it.
			if first.seq <= pin {
				row, found, err := accountAssetCellRow(it, it.SeekLT(accountAssetCellPinBound(prefix, group, pin)), len(prefix), group)
				if err != nil {
					return nil, err
				}
				if !found {
					return nil, fmt.Errorf("invariant: asset-by-account cell %x has no event at or below pin %d after its first one", group, pin)
				}
				if row.seq > pruned.through {
					latest[cell] = accountAssetBatchEvent{cell, row.seq, row.op}
				}
			}
			it.SeekGE(accountAssetSkipKey(prefix, group))
		}
		if err := it.Error(); err != nil {
			return nil, err
		}
	}
	for cell, events := range wb.assetCellEvents[ledger][account] {
		// One binary search per distinct buffered cell; repeated closures do
		// not rescan all earlier events in the current catch-up batch.
		position := sort.Search(len(events), func(i int) bool { return events[i].seq > pin })
		if position == 0 {
			continue
		}
		event := events[position-1]
		previous, ok := latest[cell]
		if !ok || event.seq > previous.seq || event.seq == previous.seq && event.op > previous.op {
			latest[cell] = event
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

// PruneAssetCells removes builder-only reverse events through a terminal purge.
// Forward events retain historical query membership. Future events from a live
// fold ahead of backfill remain intact, both in Pebble and in the overlay.
func (wb *WriteBatch) PruneAssetCells(reader dal.PebbleReader, ledger, account string, seq uint64) (err error) {
	prefix := AssetByAccountPrefix(dal.NewKeyBuilder(), ledger, account)
	previous := wb.assetCellPrunes[ledger][account]
	cells := make(map[AccountAssetCell]struct{})
	all := true
	if !wb.deletedAssetLedgers[ledger] && !previous.all {
		it, openErr := reader.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: IncrementBytes(prefix)})
		if openErr != nil {
			return openErr
		}
		defer func() {
			if closeErr := it.Close(); err == nil && closeErr != nil {
				err = closeErr
			}
		}()
		for it.First(); it.Valid(); {
			first, ok := parseIndexEventRow(it.Key(), len(prefix))
			if !ok {
				return fmt.Errorf("malformed asset-by-account event key %x", it.Key())
			}
			group := bytes.Clone(first.group)
			cell, err := decodeAssetCell(group)
			if err != nil {
				return err
			}
			cells[cell] = struct{}{}
			row, found, err := accountAssetCellRow(it, it.SeekLT(accountAssetSkipKey(prefix, group)), len(prefix), group)
			if err != nil {
				return err
			}
			if !found {
				return fmt.Errorf("invariant: asset-by-account cell %x disappeared during pruning", group)
			}
			if row.seq > max(seq, previous.through) {
				all = false
			}
			it.SeekGE(accountAssetSkipKey(prefix, group))
		}
		if err := it.Error(); err != nil {
			return err
		}
	}
	for cell := range wb.assetCellEvents[ledger][account] {
		cells[cell] = struct{}{}
	}
	kb := dal.NewKeyBuilder()
	for cell := range cells {
		start := bytes.Clone(AssetByAccountEventKey(kb, ledger, account, cell.AssetBase, cell.Precision, cell.Color, 0, IndexEventDel))
		end := AssetByAccountEventKey(kb, ledger, account, cell.AssetBase, cell.Precision, cell.Color, seq, IndexEventAdd+1)
		if err := wb.batch.DeleteRangeNoSync(start, end); err != nil {
			return err
		}
		wb.count++
	}
	for cell, events := range wb.assetCellEvents[ledger][account] {
		position := sort.Search(len(events), func(i int) bool { return events[i].seq > seq })
		if position == len(events) {
			delete(wb.assetCellEvents[ledger][account], cell)
		} else {
			wb.assetCellEvents[ledger][account][cell] = slices.Clone(events[position:])
		}
	}
	accounts := wb.assetCellPrunes[ledger]
	if accounts == nil {
		accounts = make(map[string]assetCellPrune)
		wb.assetCellPrunes[ledger] = accounts
	}
	accounts[account] = assetCellPrune{through: max(seq, previous.through), all: all}

	return nil
}
