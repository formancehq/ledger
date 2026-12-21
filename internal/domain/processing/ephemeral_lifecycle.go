package processing

import (
	"cmp"
	"errors"
	"slices"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// EphemeralState reads covered proposal state and stages lifecycle effects.
// Neither operation may publish parent-cache or durable mutations: a later
// order can still reject the proposal. The processor owns lifecycle decisions.
type EphemeralState interface {
	ReadEphemeralOrder(Scope, []EphemeralAccountRead) ([]EphemeralAccountInput, error)
	StageEphemeralAccount(EphemeralAccountEffect)
}

type EphemeralAccountRead struct {
	Key          domain.AccountKey
	Initial      bool
	KnownVolumes map[domain.VolumeKey]*raftcmdpb.VolumePair
}

type EphemeralAccountInput struct {
	Key         domain.AccountKey
	Incarnation *commonpb.AccountIncarnation
	FirstUsage  *commonpb.Timestamp
	Volumes     []EphemeralVolumeChange
	Metadata    []domain.MetadataKey
}

type EphemeralVolumeChange struct {
	Key    domain.VolumeKey
	Old    *raftcmdpb.VolumePair
	New    *raftcmdpb.VolumePair
	Purged bool
}

type EphemeralAccountEffect struct {
	Key         domain.AccountKey
	Incarnation *commonpb.AccountIncarnation
	Opened      bool
	Closed      bool
	Changes     []EphemeralVolumeChange
	// These maps are owned by processing for the proposal's lifetime. State
	// may retain them for final publication, but must not mutate them.
	Volumes  map[domain.VolumeKey]*raftcmdpb.VolumePair
	Metadata map[domain.MetadataKey]struct{}
}

// ephemeralLifecycle owns only proposal-local business state. Its adapter
// stages the decisions without publishing them outside the proposal overlay.
type ephemeralLifecycle struct {
	store    EphemeralState
	accounts map[domain.AccountKey]*ephemeralAccount
}

type ephemeralAccount struct {
	volumes  map[domain.VolumeKey]*raftcmdpb.VolumePair
	metadata map[domain.MetadataKey]struct{}
}

func (l *ephemeralLifecycle) finalize(scope Scope, log *commonpb.Log, types []accounttype.CompiledType) domain.Describable {
	apply := log.GetPayload().GetApply()
	ledgerLog := apply.GetLog()
	date := scope.GetDate().Mutate()
	accounts := make(map[domain.AccountKey]*commonpb.Timestamp)
	domain.VisitAccountWrites(ledgerLog.GetData(), date, func(address string, at *commonpb.Timestamp) {
		key := domain.AccountKey{LedgerName: apply.GetLedgerName(), Account: address}
		matched := accounttype.FindMatchingType(address, types)
		if l.accounts[key] == nil && (matched == nil || matched.GetPersistence() != commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL) {
			return
		}
		if previous := accounts[key]; previous == nil || at.GetData() < previous.GetData() {
			accounts[key] = at
		}
	})
	if len(accounts) == 0 {
		return nil
	}
	reads := make([]EphemeralAccountRead, 0, len(accounts))
	for key := range accounts {
		read := EphemeralAccountRead{Key: key, Initial: true}
		if account := l.accounts[key]; account != nil {
			read.Initial, read.KnownVolumes = false, account.volumes
		}
		reads = append(reads, read)
	}
	slices.SortFunc(reads, func(a, b EphemeralAccountRead) int {
		return cmp.Or(cmp.Compare(a.Key.LedgerName, b.Key.LedgerName), cmp.Compare(a.Key.Account, b.Key.Account))
	})
	inputs, err := l.store.ReadEphemeralOrder(scope, reads)
	if err != nil {
		return domain.StoreFailure("reading ephemeral order state", err)
	}
	for _, input := range inputs {
		key := input.Key
		account := l.accounts[key]
		if account == nil {
			account = &ephemeralAccount{volumes: make(map[domain.VolumeKey]*raftcmdpb.VolumePair), metadata: make(map[domain.MetadataKey]struct{})}
			if l.accounts == nil {
				l.accounts = make(map[domain.AccountKey]*ephemeralAccount)
			}
			l.accounts[key] = account
		}
		firstUsage := accounts[key]
		if input.FirstUsage != nil && input.FirstUsage.GetData() < firstUsage.GetData() {
			firstUsage = input.FirstUsage
		}
		persistence := commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
		if matched := accounttype.FindMatchingType(key.Account, types); matched != nil {
			persistence = matched.GetPersistence()
		}
		row := input.Incarnation
		opened := row == nil
		if opened {
			row = &commonpb.AccountIncarnation{BirthSequence: log.GetSequence()}
		} else {
			row = row.CloneVT()
		}
		row.Persistence = persistence
		if persistence != commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT || row.GetInsertedAt() != nil {
			if row.GetInsertedAt() == nil {
				row.InsertedAt = date.CloneVT()
			}
			row.UpdatedAt = date.CloneVT()
			if row.GetFirstUsage() == nil || firstUsage.GetData() < row.GetFirstUsage().GetData() {
				row.FirstUsage = firstUsage.CloneVT()
			}
		}
		for i := range input.Volumes {
			change := &input.Volumes[i]
			oldLive := change.Old != nil && !ephemeralVolumeZero(change.Old)
			newLive := !ephemeralVolumeZero(change.New)
			if oldLive != newLive {
				if newLive {
					row.LiveVolumeCount++
				} else {
					if row.GetLiveVolumeCount() == 0 {
						return domain.StoreFailure("updating ephemeral live count", errors.New("account incarnation live volume count underflow"))
					}
					row.LiveVolumeCount--
				}
			}
			cell := &commonpb.TouchedVolume{Account: key.Account, Asset: change.Key.Asset, Color: change.Key.Color}
			if !newLive && persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
				if change.Old == nil {
					ledgerLog.EphemeralVolumes = append(ledgerLog.EphemeralVolumes, cell)
				} else {
					ledgerLog.PurgedVolumes = append(ledgerLog.PurgedVolumes, cell)
					if row.GetVolumeCount() == 0 {
						return domain.StoreFailure("updating ephemeral volume count", errors.New("account incarnation volume count underflow"))
					}
					row.VolumeCount--
				}
				change.Purged = true
				account.volumes[change.Key] = nil
			} else {
				if change.Old == nil {
					row.VolumeCount++
					if persistence != commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT {
						ledgerLog.NewKeptVolumes = append(ledgerLog.NewKeptVolumes, cell)
					}
				}
				account.volumes[change.Key] = change.New
			}
		}
		for _, key := range input.Metadata {
			account.metadata[key] = struct{}{}
		}
		recordEphemeralMetadata(account, key, ledgerLog.GetData())
		closed := persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL && row.GetLiveVolumeCount() == 0
		l.store.StageEphemeralAccount(EphemeralAccountEffect{
			Key: key, Incarnation: row, Opened: opened, Closed: closed,
			Changes: input.Volumes, Volumes: account.volumes, Metadata: account.metadata,
		})
		if closed {
			ledgerLog.PurgedAccounts = append(ledgerLog.PurgedAccounts, key.Account)
			account.volumes = make(map[domain.VolumeKey]*raftcmdpb.VolumePair)
			account.metadata = make(map[domain.MetadataKey]struct{})
		}
	}
	sortEphemeralVolumes(ledgerLog.GetPurgedVolumes())
	sortEphemeralVolumes(ledgerLog.GetNewKeptVolumes())
	sortEphemeralVolumes(ledgerLog.GetEphemeralVolumes())

	return nil
}

func sortEphemeralVolumes(cells []*commonpb.TouchedVolume) {
	slices.SortFunc(cells, func(a, b *commonpb.TouchedVolume) int {
		return cmp.Or(cmp.Compare(a.GetAccount(), b.GetAccount()), cmp.Compare(a.GetAsset(), b.GetAsset()), cmp.Compare(a.GetColor(), b.GetColor()))
	})
}

func ephemeralVolumeZero(v *raftcmdpb.VolumePair) bool {
	in, out := v.GetInput(), v.GetOutput()
	if in == nil || out == nil {
		return in == nil && out == nil
	}

	return in.GetV0() == out.GetV0() && in.GetV1() == out.GetV1() && in.GetV2() == out.GetV2() && in.GetV3() == out.GetV3()
}

func recordEphemeralMetadata(account *ephemeralAccount, key domain.AccountKey, data *commonpb.LedgerLogPayload) {
	record := func(values map[string]*commonpb.MetadataValue) {
		for name := range values {
			account.metadata[domain.MetadataKey{AccountKey: key, Key: name}] = struct{}{}
		}
	}
	record(data.GetCreatedTransaction().GetAccountMetadata()[key.Account].GetValues())
	record(data.GetAccountMetadataUpdated().GetAccountMetadata()[key.Account].GetValues())
	if saved := data.GetSavedMetadata(); saved.GetTarget().GetAccount() != nil && saved.GetTarget().GetAccount().GetAddr() == key.Account {
		record(saved.GetMetadata())
	}
	if deleted := data.GetDeletedMetadata(); deleted.GetTarget().GetAccount() != nil && deleted.GetTarget().GetAccount().GetAddr() == key.Account {
		account.metadata[domain.MetadataKey{AccountKey: key, Key: deleted.GetKey()}] = struct{}{}
	}
}
