package processing

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func newScopeStore(mockStore *MockScope, force bool) *numscript.VMStore {
	return numscript.NewVMStore(&scopeValueSource{store: mockStore, ledgerName: "test"}, force)
}

func TestGetBalances_ForceMode(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	store := newScopeStore(mockStore, true)

	ctx := context.Background()
	for _, asset := range []string{"USD", "EUR"} {
		balance, err := store.GetBalance(ctx, "bank", "", asset, "")
		require.NoError(t, err)
		require.Positive(t, balance.Sign())
	}
}

func TestGetBalances_PreloadedVolumes(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	store := newScopeStore(mockStore, false)

	volumeKey := domain.NewVolumeKey("test", "bank", "USD", "")

	// Input=1000, Output=300, Balance=700
	expectGetVolume(mockStore, volumeKey, (&raftcmdpb.VolumePair{
		Input:  commonpb.NewUint256FromUint64(1000),
		Output: commonpb.NewUint256FromUint64(300),
	}).AsReader(), nil)

	balance, err := store.GetBalance(context.Background(), "bank", "", "USD", "")
	require.NoError(t, err)
	require.Equal(t, int64(700), balance.Int64())
}

func TestGetBalances_NotPreloaded(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	store := newScopeStore(mockStore, false)

	volumeKey := domain.NewVolumeKey("test", "bank", "USD", "")

	// Volume exists but has no input values (not preloaded)
	expectGetVolume(mockStore, volumeKey, (&raftcmdpb.VolumePair{}).AsReader(), nil)

	_, err := store.GetBalance(context.Background(), "bank", "", "USD", "")
	require.Error(t, err)
	require.Contains(t, err.Error(), "not preloaded")
}

// TestGetBalances_VolumeNotFound_TreatedAsZero pins the EN-1378 contract:
// a declared-but-absent volume key (Scope.GetVolume → domain.ErrNotFound)
// is treated as a fresh zero balance, not as an admission failure.
func TestGetBalances_VolumeNotFound_TreatedAsZero(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	store := newScopeStore(mockStore, false)

	volumeKey := domain.NewVolumeKey("test", "bank", "USD", "")

	expectGetVolume(mockStore, volumeKey, nil, domain.ErrNotFound)

	balance, err := store.GetBalance(context.Background(), "bank", "", "USD", "")
	require.NoError(t, err)
	require.Equal(t, "0", balance.String())
}

func TestGetAccountsMetadata_Basic(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	store := newScopeStore(mockStore, false)

	metaKey := domain.MetadataKey{
		AccountKey: domain.AccountKey{LedgerName: "test", Account: "users:001"},
		Key:        "status",
	}

	expectGetAccountMetadata(mockStore, metaKey, commonpb.NewStringValue("active").AsReader(), nil)

	value, ok, err := store.GetMetadata(context.Background(), "users:001", "", "status")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "active", value)
}

// TestGetAccountsMetadata_PresentEmptyString pins the fix for the empty-string
// presence bug: a stored StringValue("") is a valid, PRESENT metadata value.
// MetadataValueToString returns "" for both a present empty string and an
// absent/nil value, so presence must be driven by nil-ness alone — never by
// str=="". A present empty string must be present with value "",
// otherwise a valid meta() read of an empty string would be treated as absent.
func TestGetAccountsMetadata_PresentEmptyString(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	store := newScopeStore(mockStore, false)

	metaKey := domain.MetadataKey{
		AccountKey: domain.AccountKey{LedgerName: "test", Account: "users:001"},
		Key:        "note",
	}

	expectGetAccountMetadata(mockStore, metaKey, commonpb.NewStringValue("").AsReader(), nil)

	value, ok, err := store.GetMetadata(context.Background(), "users:001", "", "note")
	require.NoError(t, err)
	require.True(t, ok, "a present empty-string metadata value must be reported as present")
	require.Equal(t, "", value)
}

func TestGetAccountsMetadata_NotFound(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	store := newScopeStore(mockStore, false)

	metaKey := domain.MetadataKey{
		AccountKey: domain.AccountKey{LedgerName: "test", Account: "users:001"},
		Key:        "status",
	}

	expectGetAccountMetadata(mockStore, metaKey, nil, domain.ErrNotFound)

	_, ok, err := store.GetMetadata(context.Background(), "users:001", "", "status")
	require.NoError(t, err)
	require.False(t, ok, "absent metadata must not appear in the result")
}

// TestGetAccountsMetadata_PreservesVerbatimAcrossDeclaredType pins that
// Numscript sees the raw client bytes regardless of the field's declared type.
func TestGetAccountsMetadata_PreservesVerbatimAcrossDeclaredType(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	store := newScopeStore(mockStore, false)

	metaKey := domain.MetadataKey{
		AccountKey: domain.AccountKey{LedgerName: "test", Account: "users:001"},
		Key:        "age",
	}

	expectGetAccountMetadata(mockStore, metaKey, commonpb.NewStringValue("030").AsReader(), nil)

	value, ok, err := store.GetMetadata(context.Background(), "users:001", "", "age")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "030", value, "declared_type must not influence the value Numscript sees")
}
