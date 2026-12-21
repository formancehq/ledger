package state

import (
	"errors"

	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

type ephemeralVolume struct {
	value                      *raftcmdpb.VolumePair
	persistence                commonpb.AccountTypePersistence
	persisted, transientExempt bool
}

type volumeDisposition uint8

const (
	volumeKept volumeDisposition = iota
	volumePurged
	volumeTransient
)

// orderVolumeTransition separates the logical final value from physical row
// presence. Its inputs and output are borrowed immutable values; staging owns
// all overlay mutation and keeps logical accounting before applying the purge.
type orderVolumeTransition struct {
	after       ephemeralVolume
	disposition volumeDisposition
}

func resolveOrderVolume(before ephemeralVolume, value *raftcmdpb.VolumePair, mode commonpb.AccountTypePersistence) orderVolumeTransition {
	after := ephemeralVolume{value: value, persistence: mode, persisted: true, transientExempt: before.transientExempt}
	if mode == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && before.persistence != mode {
		after.transientExempt = before.persisted && before.value != nil && !isVolumeZeroBalance(before.value)
	}
	disposition := volumeKept
	switch {
	case mode == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && !before.persisted:
		disposition = volumeTransient
		after.persisted = false
	case mode != commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL && isVolumeZeroBalance(value):
		disposition = volumePurged
		after.value, after.persisted, after.transientExempt = nil, false, false
	}

	return orderVolumeTransition{after: after, disposition: disposition}
}

type incarnationTransition struct {
	rows, live uint64
	closes     bool
}

// resolveIncarnationTransition calculates an account boundary without mutating
// the incarnation. Non-persisted transient balances delay closure until later
// orders settle them or proposal-wide validation rejects the batch.
func resolveIncarnationTransition(row *commonpb.AccountIncarnation, delta incarnationVolumeDelta, transientLive uint64) (incarnationTransition, error) {
	if delta.rows < 0 && uint64(-delta.rows) > row.GetVolumeCount() {
		return incarnationTransition{}, errors.New("account incarnation volume count underflow")
	}
	count := row.GetVolumeCount()
	if delta.rows < 0 {
		count -= uint64(-delta.rows)
	} else {
		count += uint64(delta.rows)
	}
	live, closes, err := accounttype.ResolveOrderBoundary(row.GetLiveVolumeCount(), delta.live, row.GetPersistence())
	if err != nil {
		return incarnationTransition{}, err
	}

	return incarnationTransition{rows: count, live: live, closes: closes && transientLive == 0}, nil
}
