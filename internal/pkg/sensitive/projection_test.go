package sensitive

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestRegistryControlsAnnotatedScalar(t *testing.T) {
	t.Parallel()
	source := &commonpb.HttpSinkConfig{Endpoint: "https://user:secret@example.com"} // #nosec G101 -- Synthetic fixture value used to test redaction.
	before := proto.Clone(source)
	require.Equal(t, Marker, Redact(source, nil).GetEndpoint())
	require.Equal(t, Marker, Redact(source, Registry{"common.HttpSinkConfig.endpoint": nil}).GetEndpoint())
	called := false
	view := Redact(source, Registry{"common.HttpSinkConfig.endpoint": func(raw string) string {
		called = true
		require.Equal(t, source.GetEndpoint(), raw)

		return "safe"
	}})
	require.True(t, called)
	require.Equal(t, "safe", view.GetEndpoint())
	require.True(t, proto.Equal(before, source))
	require.NotSame(t, source, view)
}
