package servicepb

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/adapter/json"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestExplicitMetadataBulkDecodersPreserveGRPCType(t *testing.T) {
	t.Parallel()
	for _, action := range []string{"CREATE_TRANSACTION", "ADD_METADATA", "REVERT_TRANSACTION"} {
		t.Run(action, func(t *testing.T) {
			data := `{"id":1,"targetType":"ACCOUNT","targetId":"users:a","metadata":{"signed":{"intValue":"1"},"null":{"nullValue":{"original":"bad"}},"unset":{},"omit":null}}`
			var element BulkElement
			require.NoError(t, json.Unmarshal([]byte(fmt.Sprintf(`{"action":%q,"data":%s}`, action, data)), &element))
			var values map[string]*commonpb.MetadataValue
			switch action {
			case "CREATE_TRANSACTION":
				values = element.Action.GetCreateTransaction().GetMetadata()
			case "ADD_METADATA":
				values = element.Action.GetAddMetadata().GetMetadata()
			case "REVERT_TRANSACTION":
				values = element.Action.GetRevertTransaction().GetMetadata()
			}
			require.IsType(t, &commonpb.MetadataValue_IntValue{}, values["signed"].GetType())
			require.Equal(t, "bad", values["null"].GetNullValue().GetOriginal())
			require.Nil(t, values["unset"].GetType())
			require.NotContains(t, values, "omit")
		})
	}
}
