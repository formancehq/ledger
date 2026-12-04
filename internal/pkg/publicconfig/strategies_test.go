package publicconfig_test

import (
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/formancehq/ledger/v3/internal/application/events"
	"github.com/formancehq/ledger/v3/internal/application/mirror"
	"github.com/formancehq/ledger/v3/internal/pkg/publicconfig"
	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

var testRedactor = publicconfig.NewService(events.PublicRedactionStrategies(), mirror.PublicRedactionStrategies())

func Redact[T proto.Message](message T) T { return publicconfig.Redact(testRedactor, message) }

func TestServiceRequiresUnambiguousOwnerRegistration(t *testing.T) {
	t.Parallel()
	field := protoreflect.FullName("common.HttpSinkConfig.endpoint")
	strategy := func(string) string { return "masked" }
	require.Panics(t, func() {
		publicconfig.NewService(sensitive.Registry{field: strategy}, sensitive.Registry{field: strategy})
	})
	require.Panics(t, func() {
		publicconfig.NewService(sensitive.Registry{field: nil})
	})
	credentialURL := (&url.URL{Scheme: "https", User: url.UserPassword("user", "canary"), Host: "host", Path: "/path"}).String()
	source := &commonpb.HttpSinkConfig{Endpoint: credentialURL}
	require.Equal(t, sensitive.Marker, publicconfig.Redact(publicconfig.NewService(), source).GetEndpoint())
	require.Equal(t, sensitive.Marker, publicconfig.Redact[*commonpb.HttpSinkConfig](nil, source).GetEndpoint())
	require.Equal(t, credentialURL, source.GetEndpoint())
}

// Exercise real generated field declarations through the public projection.
func projectConnection(t *testing.T, name protoreflect.FullName, raw string) string {
	t.Helper()
	descriptor, err := protoregistry.GlobalFiles.FindDescriptorByName(name)
	require.NoError(t, err)
	field := descriptor.(protoreflect.FieldDescriptor)
	source := dynamicpb.NewMessage(field.ContainingMessage())
	source.Set(field, protoreflect.ValueOfString(raw))
	original := proto.Clone(source)
	view := Redact(source)
	require.True(t, proto.Equal(original, source))
	for _, marshal := range []func(proto.Message) ([]byte, error){proto.Marshal, protojson.Marshal} {
		data, err := marshal(view)
		require.NoError(t, err)
		require.NotContains(t, string(data), "canary")
	}

	return view.Get(field).String()
}

func TestRedactSelectsConnectionFormatByField(t *testing.T) {
	t.Parallel()
	raw := "host=db password=canary dbname=ledger"
	postgres := &commonpb.PostgresMirrorSourceConfig{Dsn: raw}
	require.Equal(t, sensitive.Marker, Redact(postgres).GetDsn())
	require.Equal(t, raw, postgres.GetDsn())
	for _, source := range []proto.Message{
		&commonpb.HttpSinkConfig{Endpoint: raw},
		&commonpb.HttpMirrorSourceConfig{BaseUrl: raw},
		&commonpb.OAuth2ClientCredentials{TokenEndpoint: raw},
		&commonpb.NatsSinkConfig{Url: raw},
		&commonpb.ClickHouseSinkConfig{Dsn: raw},
	} {
		original := proto.Clone(source)
		view := Redact(source).ProtoReflect()
		source.ProtoReflect().Range(func(field protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
			require.Equal(t, sensitive.Marker, view.Get(field).String())

			return true
		})
		require.True(t, proto.Equal(original, source))
	}
}

func TestRedactConnectionFormats(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name      string
		field     protoreflect.FullName
		raw, want string
	}{
		{"postgres socket", "common.PostgresMirrorSourceConfig.dsn", "postgresql:///ledger?host=%2Ftmp&password=canary&sslmode=disable", "postgresql:///ledger?host=%2Ftmp&password=xxxxx&sslmode=disable"},
		{"postgres port only socket", "common.PostgresMirrorSourceConfig.dsn", "postgres://:5433/db?host=/var/run/postgresql&password=canary", "postgres://:5433/db?host=%2Fvar%2Frun%2Fpostgresql&password=xxxxx"},
		{"postgres port only default host", "common.PostgresMirrorSourceConfig.dsn", "postgresql://alice:canary@:5433/db", "postgresql://alice:xxxxx@:5433/db"},
		{"NATS default host and port", "common.NatsSinkConfig.url", "nats://", "nats://"},
		{"NATS default host fragment", "common.NatsSinkConfig.url", "nats://#https://control", "nats://#https://control"},
		{"NATS largest port", "common.NatsSinkConfig.url", "nats://:65535", "nats://:65535"},
		{"NATS out of range port", "common.NatsSinkConfig.url", "nats://alice:canary@:65536", sensitive.Marker},
		{"NATS host largest port", "common.NatsSinkConfig.url", "nats://alice:canary@one:65535", "nats://alice:xxxxx@one:65535"},
		{"NATS host out of range port", "common.NatsSinkConfig.url", "nats://alice:canary@one:65536", sensitive.Marker},
		{"ClickHouse multi host boundary ports", "common.ClickHouseSinkConfig.dsn", "clickhouse://alice:canary@one:0,two:65535/ledger", "clickhouse://alice:xxxxx@one:0,two:65535/ledger"},
		{"ClickHouse multi host first port out of range", "common.ClickHouseSinkConfig.dsn", "clickhouse://alice:canary@one:65536,two:9000/ledger", sensitive.Marker},
		{"ClickHouse multi host last port out of range", "common.ClickHouseSinkConfig.dsn", "clickhouse://alice:canary@one:9000,two:65536/ledger", sensitive.Marker},
		{"ClickHouse host out of range port", "common.ClickHouseSinkConfig.dsn", "clickhouse://alice:canary@db:65536/ledger", sensitive.Marker},
		{"HTTP IPv6 out of range port", "common.HttpSinkConfig.endpoint", "https://alice:canary@[::1]:65536/path", sensitive.Marker},
		{"NATS port only", "common.NatsSinkConfig.url", "nats://:4222", "nats://:4222"},
		{"NATS port only password", "common.NatsSinkConfig.url", "nats://alice:canary@:4222", "nats://alice:xxxxx@:4222"},
		{"NATS port only token", "common.NatsSinkConfig.url", "nats://canary@:4222", "nats://xxxxx@:4222"},
		{"postgres username", "common.PostgresMirrorSourceConfig.dsn", "postgres://alice@db/ledger", "postgres://alice@db/ledger"},
		{"keyword duplicates and escapes", "common.PostgresMirrorSourceConfig.dsn", `host=db password='first canary' password=second\ canary sslpassword='third\'canary' dbname=ledger`, sensitive.Marker},
		{"keyword malformed", "common.PostgresMirrorSourceConfig.dsn", "host=db password='canary", sensitive.Marker},
		{"postgres opaque", "common.PostgresMirrorSourceConfig.dsn", "postgres:canary", sensitive.Marker},
		{"postgres opaque with assignment", "common.PostgresMirrorSourceConfig.dsn", "postgres:password=canary", sensitive.Marker},
		{"unsupported opaque with assignment", "common.PostgresMirrorSourceConfig.dsn", "https:password=canary", sensitive.Marker},
		{"postgres rejects HTTP", "common.PostgresMirrorSourceConfig.dsn", "https://alice:canary@db/ledger", sensitive.Marker},
		{"mixed NATS list", "common.NatsSinkConfig.url", "nats://canary@one,tls://alice:canary@two,wss://canary@three/path", "nats://xxxxx@one,tls://alice:xxxxx@two,wss://xxxxx@three/path"},
		{"partial NATS list", "common.NatsSinkConfig.url", "nats://canary@one,not a URL canary", "nats://xxxxx@one,[redacted]"},
		{"NATS rejects HTTP", "common.NatsSinkConfig.url", "https://canary@host", sensitive.Marker},
		{"ClickHouse HTTP", "common.ClickHouseSinkConfig.dsn", "HTTPS://canary@db:8443/ledger?compress=true", "https://xxxxx@db:8443/ledger?compress=true"},
		{"ClickHouse username", "common.ClickHouseSinkConfig.dsn", "clickhouse://alice@db:9000/ledger", "clickhouse://alice@db:9000/ledger"},
		{"ClickHouse proxy token", "common.ClickHouseSinkConfig.dsn", "clickhouse://one:9000,two:9000/db?http_proxy=https%3A%2F%2Fcanary%40proxy%2F&compress=true", "clickhouse://one:9000,two:9000/db?compress=true&http_proxy=https%3A%2F%2Fxxxxx%40proxy%2F"},
		{"unsupported proxy", "common.ClickHouseSinkConfig.dsn", "clickhouse://db/ledger?http_proxy=nats%3A%2F%2Fcanary%40proxy", "clickhouse://db/ledger?http_proxy=xxxxx"},
		{"HTTP uppercase", "common.HttpSinkConfig.endpoint", "HTTP://canary@host/path?region=eu&token=canary", "http://xxxxx@host/path?region=eu&token=xxxxx"},
		{"HTTP source", "common.HttpMirrorSourceConfig.base_url", "https://alice:canary@host/path?region=eu", "https://alice:xxxxx@host/path?region=eu"},
		{"OAuth endpoint", "common.OAuth2ClientCredentials.token_endpoint", "https://canary@host/token", "https://xxxxx@host/token"},
		{"HTTP rejects NATS", "common.HttpSinkConfig.endpoint", "nats://canary@host/path", sensitive.Marker},
		{"invalid port", "common.HttpSinkConfig.endpoint", "https://alice:canary@host:bad/path", sensitive.Marker},
		{"invalid escape", "common.HttpSinkConfig.endpoint", "https://alice:canary@host/%zz", sensitive.Marker},
		{"malformed query", "common.HttpSinkConfig.endpoint", "https://host/path?region=eu&token=canary%zz", "https://host/path?xxxxx"},
		{"duplicate credential queries", "common.HttpSinkConfig.endpoint", "https://host/path?access-token=canary&Token=canary&Token=canary&region=eu", "https://host/path?Token=xxxxx&Token=xxxxx&access-token=xxxxx&region=eu"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, projectConnection(t, tc.field, tc.raw))
		})
	}
}

func TestRedactUnknownConnectionField(t *testing.T) {
	t.Parallel()
	options := &descriptorpb.FieldOptions{}
	proto.SetExtension(options, commonpb.E_SensitiveUrl, true)
	file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name: new("unknown_connection.proto"), Package: new("future"), Syntax: new("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{{Name: new("Config"), Field: []*descriptorpb.FieldDescriptorProto{{
			Name: new("url"), Number: new(int32(1)), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(), Options: options,
		}}}},
	}, nil)
	require.NoError(t, err)
	source := dynamicpb.NewMessage(file.Messages().Get(0))
	field := source.Descriptor().Fields().Get(0)
	source.Set(field, protoreflect.ValueOfString("https://alice:canary@host/path?region=eu"))
	original := proto.Clone(source)
	require.Equal(t, sensitive.Marker, Redact(source).Get(field).String())
	require.True(t, proto.Equal(original, source))
}

func TestRedactDeclaredConnectionFields(t *testing.T) {
	t.Parallel()
	// Enumerate the schema independently of the registry: a new annotation must
	// acquire an explicit, reviewed format and a representative observable output.
	expected := map[protoreflect.FullName]struct{ raw, want string }{
		"common.PostgresMirrorSourceConfig.dsn":         {"postgres://reader:canary@db/ledger", "postgres://reader:xxxxx@db/ledger"},
		"common.NatsSinkConfig.url":                     {"nats://canary@host", "nats://xxxxx@host"},
		"common.ClickHouseSinkConfig.dsn":               {"clickhouse://alice:canary@host/db", "clickhouse://alice:xxxxx@host/db"},
		"common.HttpSinkConfig.endpoint":                {"https://canary@host/path", "https://xxxxx@host/path"},
		"common.HttpMirrorSourceConfig.base_url":        {"https://canary@host/path", "https://xxxxx@host/path"},
		"common.OAuth2ClientCredentials.token_endpoint": {"https://canary@host/token", "https://xxxxx@host/token"},
	}
	var seen []protoreflect.FullName
	var walk func(protoreflect.MessageDescriptors)
	walk = func(messages protoreflect.MessageDescriptors) {
		for i := range messages.Len() {
			message := messages.Get(i)
			for j := range message.Fields().Len() {
				field := message.Fields().Get(j)
				if proto.GetExtension(field.Options(), commonpb.E_SensitiveUrl).(bool) {
					sample, ok := expected[field.FullName()]
					require.True(t, ok, "unclassified sensitive_url field %s", field.FullName())
					require.Equal(t, sample.want, projectConnection(t, field.FullName(), sample.raw))
					seen = append(seen, field.FullName())
				}
			}
			walk(message.Messages())
		}
	}
	walk(commonpb.File_common_proto.Messages())
	require.Len(t, seen, len(expected))
}

func TestRedactBoundsNestedProxyURLs(t *testing.T) {
	t.Parallel()
	// Keep the contract's literal boundary independent of maxProxyDepth so an
	// accidental change to the production limit also fails this regression.
	for _, edges := range []int{8, 9, 13} {
		t.Run(strconv.Itoa(edges), func(t *testing.T) {
			t.Parallel()
			proxy := "https://canary@proxy/leaf?token=canary"
			for range edges - 1 {
				proxy = "https://proxy/path?http_proxy=" + url.QueryEscape(proxy)
			}
			source := &commonpb.ClickHouseSinkConfig{Dsn: "clickhouse://db/ledger?http_proxy=" + url.QueryEscape(proxy) + "&compress=true"}
			original := proto.Clone(source)
			projected := Redact(source)
			data, err := protojson.Marshal(projected)
			require.NoError(t, err)
			require.NotContains(t, string(data), "canary")
			require.True(t, proto.Equal(original, source))

			root, err := url.Parse(projected.GetDsn())
			require.NoError(t, err)
			require.Equal(t, "true", root.Query().Get("compress"))
			next := root.Query().Get("http_proxy")
			for depth := 1; depth <= min(edges, 8); depth++ {
				hop, err := url.Parse(next)
				require.NoError(t, err)
				require.Equal(t, "https", hop.Scheme, "depth %d", depth)
				require.Equal(t, "proxy", hop.Host, "depth %d", depth)
				if depth == edges {
					require.Equal(t, "/leaf", hop.Path)
					require.Equal(t, "xxxxx", hop.User.Username())
					require.Equal(t, "xxxxx", hop.Query().Get("token"))
					require.Empty(t, hop.Query().Get("http_proxy"))
				} else {
					require.Equal(t, "/path", hop.Path)
				}
				next = hop.Query().Get("http_proxy")
			}
			if edges > 8 {
				require.Equal(t, "xxxxx", next, "the ninth edge must be replaced wholesale")
			}
		})
	}
}

func BenchmarkRedactNATSServerList(b *testing.B) {
	for _, size := range []int{1, 16, 256} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			raw := strings.TrimSuffix(strings.Repeat("nats://alice:password@host:4222,", size), ",")
			source := &commonpb.NatsSinkConfig{Url: raw, Topic: "events"}
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				Redact(source)
			}
		})
	}
}
