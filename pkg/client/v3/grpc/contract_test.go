package grpc_test

import (
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	ledgergrpc "github.com/formancehq/ledger/pkg/client/v3/grpc"
)

func TestInternalCallerAttributionReasonIsAbsentFromPublicDescriptor(t *testing.T) {
	t.Parallel()

	reasons := ledgergrpc.File_common_proto.Enums().ByName("ErrorReason")
	require.NotNil(t, reasons)
	require.Nil(t, reasons.Values().ByName("ERROR_REASON_INVALID_CALLER_ATTRIBUTION"))
	// RC.7 assigns the former caller-attribution slot to Numscript execution errors.
	require.EqualValues(t, 72, ledgergrpc.ErrorReason_ERROR_REASON_NUMSCRIPT_EXECUTION_ERROR)
}

func TestPublicVolumesDoNotImplementServerAdapters(t *testing.T) {
	t.Parallel()

	require.NotImplements(t, (*sql.Scanner)(nil), &ledgergrpc.Volumes{})
	require.NotImplements(t, (*driver.Valuer)(nil), &ledgergrpc.Volumes{})
	for _, volumes := range []any{&ledgergrpc.Volumes{}, &ledgergrpc.VolumesWithBalance{}} {
		_, hasSchemaHook := reflect.TypeOf(volumes).MethodByName("JSONSchemaExtend")
		require.False(t, hasSchemaHook)
	}
}

func TestPublicMetadataConversionPreservesIntegerVariants(t *testing.T) {
	t.Parallel()

	typed, err := ledgergrpc.MetadataValueFromAny(map[string]any{"uintValue": "42"})
	require.NoError(t, err)
	require.IsType(t, &ledgergrpc.MetadataValue_UintValue{}, typed.GetType())
	require.Equal(t, uint64(42), typed.GetUintValue())

	exact, err := ledgergrpc.MetadataValueFromAny(json.Number("18446744073709551615"))
	require.NoError(t, err)
	require.Equal(t, ^uint64(0), exact.GetUintValue())

	_, err = ledgergrpc.MetadataValueFromAny(float64(0x1p64))
	require.ErrorContains(t, err, "overflows uint64")
}
