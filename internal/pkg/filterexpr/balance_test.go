package filterexpr

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestBalanceFilterSurface(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ text, json string }{
		{`balance[USD/2] > -12 and balance[USD/2] <= 20`, `{"$and":[{"$gt":{"balance[USD/2]":"-12"}},{"$lte":{"balance[USD/2]":"20"}}]}`},
		{`balance[USD/2] == 0`, `{"$match":{"balance[USD/2]":"0"}}`},
		{`balance[USD] == 0`, `{"$match":{"balance[USD]":"0"}}`},
		{`balance[USD/2] > -340282366920938463463374607431768211456`, `{"$gt":{"balance[USD/2]":"-340282366920938463463374607431768211456"}}`},
		{`balance[USD/2,"BLUE"] <= $limit`, `{"$lte":{"balance[USD/2,BLUE]":{"$param":"limit"}}}`},
		{`balance[USD/2] != 0`, `{"$or":[{"$lt":{"balance[USD/2]":"0"}},{"$gt":{"balance[USD/2]":"0"}}]}`},
	} {
		t.Run(tt.text, func(t *testing.T) {
			t.Parallel()
			text, err := Parse(tt.text, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS)
			require.NoError(t, err)
			structured, err := commonpb.DecodeQueryFilterJSON([]byte(tt.json), commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS)
			require.NoError(t, err)
			require.True(t, proto.Equal(text, structured), "%v != %v", text, structured)
			formatted, err := Parse(Format(text), commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS)
			require.NoError(t, err)
			require.True(t, proto.Equal(text, formatted))
			encoded, err := json.Marshal(text)
			require.NoError(t, err)
			decoded, err := commonpb.DecodeQueryFilterJSON(encoded, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS)
			require.NoError(t, err)
			require.True(t, proto.Equal(text, decoded), "serialized balance filter must preserve exact bounds and parameters")
		})
	}
}
