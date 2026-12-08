package admission

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/health"
	"github.com/formancehq/ledger/v3/internal/proto"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func postgresURLOrder(raw string) *raftcmdpb.Order {
	return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: "mirror", Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{
			Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR,
			MirrorSource: &commonpb.MirrorSourceConfig{LedgerName: "source", Type: &commonpb.MirrorSourceConfig_Postgres{
				Postgres: &commonpb.PostgresMirrorSourceConfig{Dsn: raw},
			}},
		}},
	}}}
}

func sinkURLOrder(cfg *commonpb.SinkConfig) *raftcmdpb.Order {
	return &raftcmdpb.Order{Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
		Payload: &raftcmdpb.SystemScopedOrder_AddEventsSink{AddEventsSink: &raftcmdpb.AddEventsSinkOrder{Config: cfg}},
	}}}
}

func TestValidateOrderConnectionURLs(t *testing.T) {
	t.Parallel()
	postgres := postgresURLOrder
	nats := func(raw string) *raftcmdpb.Order {
		return sinkURLOrder(&commonpb.SinkConfig{Name: "events", Type: &commonpb.SinkConfig_Nats{Nats: &commonpb.NatsSinkConfig{Url: raw, Topic: "events"}}})
	}
	clickhouse := func(raw string) *raftcmdpb.Order {
		return sinkURLOrder(&commonpb.SinkConfig{Name: "events", Type: &commonpb.SinkConfig_Clickhouse{Clickhouse: &commonpb.ClickHouseSinkConfig{Dsn: raw}}})
	}
	for _, tc := range []struct {
		name, raw string
		order     func(string) *raftcmdpb.Order
		invalid   error
	}{
		{"PostgreSQL URL", "postgres://alice:canary@db/ledger?sslmode=require", postgres, nil},
		{"PostgreSQL long scheme", "postgresql://alice@db/ledger", postgres, nil},
		{"PostgreSQL socket", "postgresql:///ledger?host=%2Ftmp", postgres, nil},
		{"PostgreSQL port only socket", "postgres://:5433/db?host=/var/run/postgresql", postgres, nil},
		{"PostgreSQL port only default host", "postgresql://alice:canary@:5433/db", postgres, nil},
		{"PostgreSQL keyword", "host=db password=canary", postgres, validationCode("MIRROR_POSTGRES_URL_INVALID")},
		{"PostgreSQL empty", "", postgres, validationCode("MIRROR_POSTGRES_URL_INVALID")},
		{"PostgreSQL opaque", "postgres:password=canary", postgres, validationCode("MIRROR_POSTGRES_URL_INVALID")},
		{"PostgreSQL missing slashes", "postgres:/ledger", postgres, validationCode("MIRROR_POSTGRES_URL_INVALID")},
		{"mirror delimiter only in query", "postgres:/ledger?option=https://control", postgres, validationCode("MIRROR_POSTGRES_URL_INVALID")},
		{"mirror generic HTTPS shape", "https://canary@db", postgres, nil},
		{"mirror uppercase URL shape", "POSTGRES://db/ledger", postgres, nil},
		{"mirror future scheme", "custom+source://alice:canary@db/ledger", postgres, nil},
		{"PostgreSQL malformed", "postgres://alice:canary@db/%zz", postgres, validationCode("MIRROR_POSTGRES_URL_INVALID")},
		{"NATS list", "nats://canary@one:4222, tls://alice:canary@two:4222,ws://three:80,wss://four:443", nats, nil},
		{"NATS IPv6", "nats://[::1]:4222", nats, nil},
		{"NATS empty", "", nats, validationCode("SINK_NATS_URL_INVALID")},
		{"NATS bare host", "canary@one:4222", nats, validationCode("SINK_NATS_URL_INVALID")},
		{"NATS second bare host", "nats://one,two:4222", nats, validationCode("SINK_NATS_URL_INVALID")},
		{"NATS empty member", "nats://one,", nats, validationCode("SINK_NATS_URL_INVALID")},
		{"NATS cross format", "http://canary@one", nats, validationCode("SINK_NATS_URL_INVALID")},
		{"NATS default host and port", "nats://", nats, nil},
		{"NATS largest port", "nats://:65535", nats, nil},
		{"NATS port out of range", "nats://:65536", nats, validationCode("SINK_NATS_URL_INVALID")},
		{"NATS host largest port", "nats://one:65535", nats, nil},
		{"NATS host port out of range", "nats://one:65536", nats, validationCode("SINK_NATS_URL_INVALID")},
		{"NATS IPv6 port out of range", "nats://[::1]:65536", nats, validationCode("SINK_NATS_URL_INVALID")},
		{"NATS credential port out of range", "nats://alice:canary@:65536", nats, validationCode("SINK_NATS_URL_INVALID")},
		{"NATS list port out of range", "nats://one:4222,tls://:65536", nats, validationCode("SINK_NATS_URL_INVALID")},
		{"PostgreSQL port out of range", "postgres://:65536/db", postgres, validationCode("MIRROR_POSTGRES_URL_INVALID")},
		{"mirror host port out of range", "custom://db:65536/ledger", postgres, validationCode("MIRROR_POSTGRES_URL_INVALID")},
		{"NATS port only", "nats://:4222", nats, nil},
		{"NATS port only credentials", "nats://alice:canary@:4222", nats, nil},
		{"NATS malformed", "nats://alice:canary@one:bad", nats, validationCode("SINK_NATS_URL_INVALID")},
		{"ClickHouse native multi host", "clickhouse://alice:canary@one:9000,two:9000/ledger?compress=true", clickhouse, nil},
		{"ClickHouse HTTP proxy", "https://alice:canary@db/ledger?http_proxy=https%3A%2F%2Fcanary%40proxy", clickhouse, nil},
		{"ClickHouse HTTP", "http://db/ledger", clickhouse, nil},
		{"ClickHouse multi host boundary ports", "clickhouse://one:0,two:65535/ledger", clickhouse, nil},
		{"ClickHouse multi host first port out of range", "clickhouse://one:65536,two:9000/ledger", clickhouse, validationCode("SINK_CLICKHOUSE_URL_INVALID")},
		{"ClickHouse multi host last port out of range", "clickhouse://one:9000,two:65536/ledger", clickhouse, validationCode("SINK_CLICKHOUSE_URL_INVALID")},
		{"ClickHouse host largest port", "clickhouse://db:65535/ledger", clickhouse, nil},
		{"ClickHouse host port out of range", "clickhouse://db:65536/ledger", clickhouse, validationCode("SINK_CLICKHOUSE_URL_INVALID")},
		{"ClickHouse IPv6 port out of range", "clickhouse://[::1]:65536/ledger", clickhouse, validationCode("SINK_CLICKHOUSE_URL_INVALID")},
		{"ClickHouse empty", "", clickhouse, validationCode("SINK_CLICKHOUSE_URL_INVALID")},
		{"ClickHouse bare host", "db:9000", clickhouse, validationCode("SINK_CLICKHOUSE_URL_INVALID")},
		{"ClickHouse cross format", "postgres://canary@db", clickhouse, validationCode("SINK_CLICKHOUSE_URL_INVALID")},
		{"ClickHouse opaque", "clickhouse:canary", clickhouse, validationCode("SINK_CLICKHOUSE_URL_INVALID")},
		{"ClickHouse missing host", "clickhouse:///ledger", clickhouse, validationCode("SINK_CLICKHOUSE_URL_INVALID")},
		{"ClickHouse malformed", "clickhouse://alice:canary@db/%zz", clickhouse, validationCode("SINK_CLICKHOUSE_URL_INVALID")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			order := tc.order(tc.raw)
			original := order.CloneVT()
			err := validateOrder(order)
			if tc.invalid == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.invalid)
				require.NotContains(t, err.Error(), "canary")
			}
			require.True(t, original.EqualVT(order), "validation must not rewrite configuration")
		})
	}
}

func TestAdmissionRejectsNonURLConnectionsBeforeProposal(t *testing.T) {
	t.Parallel()
	publicMessages := map[string]string{
		"MIRROR_POSTGRES_URL_INVALID": "mirrorSource.postgres.dsn must be a hierarchical URL with an explicit scheme",
		"SINK_NATS_URL_INVALID":       "sink.nats.url must contain explicit nats://, tls://, ws:// or wss:// server URLs",
		"SINK_CLICKHOUSE_URL_INVALID": "sink.clickhouse.dsn must be a clickhouse://, http:// or https:// URL with a host",
	}
	for _, tc := range []struct {
		name    string
		request *servicepb.Request
		invalid error
	}{
		{"PostgreSQL", &servicepb.Request{Type: &servicepb.Request_CreateLedger{CreateLedger: &servicepb.CreateLedgerRequest{
			Name: "mirror", Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR,
			MirrorSource: &commonpb.MirrorSourceConfig{LedgerName: "source", Type: &commonpb.MirrorSourceConfig_Postgres{Postgres: &commonpb.PostgresMirrorSourceConfig{Dsn: "host=db password=canary"}}},
		}}}, validationCode("MIRROR_POSTGRES_URL_INVALID")},
		{"NATS", &servicepb.Request{Type: &servicepb.Request_AddEventsSink{AddEventsSink: &servicepb.AddEventsSinkRequest{Config: &commonpb.SinkConfig{
			Name: "events", Type: &commonpb.SinkConfig_Nats{Nats: &commonpb.NatsSinkConfig{Url: "nats://one,canary@two", Topic: "events"}},
		}}}}, validationCode("SINK_NATS_URL_INVALID")},
		{"NATS port out of range", &servicepb.Request{Type: &servicepb.Request_AddEventsSink{AddEventsSink: &servicepb.AddEventsSinkRequest{Config: &commonpb.SinkConfig{
			Name: "events", Type: &commonpb.SinkConfig_Nats{Nats: &commonpb.NatsSinkConfig{Url: "nats://alice:canary@:65536", Topic: "events"}},
		}}}}, validationCode("SINK_NATS_URL_INVALID")},
		{"NATS host port out of range", &servicepb.Request{Type: &servicepb.Request_AddEventsSink{AddEventsSink: &servicepb.AddEventsSinkRequest{Config: &commonpb.SinkConfig{
			Name: "events", Type: &commonpb.SinkConfig_Nats{Nats: &commonpb.NatsSinkConfig{Url: "nats://alice:canary@one:65536", Topic: "events"}}, // #nosec G101 -- Synthetic fixture values used to test parsing or redaction.
		}}}}, validationCode("SINK_NATS_URL_INVALID")},
		{"ClickHouse multi host port out of range", &servicepb.Request{Type: &servicepb.Request_AddEventsSink{AddEventsSink: &servicepb.AddEventsSinkRequest{Config: &commonpb.SinkConfig{
			Name: "events", Type: &commonpb.SinkConfig_Clickhouse{Clickhouse: &commonpb.ClickHouseSinkConfig{Dsn: "clickhouse://alice:canary@one:65536,two:9000/ledger"}},
		}}}}, validationCode("SINK_CLICKHOUSE_URL_INVALID")},
		{"ClickHouse host port out of range", &servicepb.Request{Type: &servicepb.Request_AddEventsSink{AddEventsSink: &servicepb.AddEventsSinkRequest{Config: &commonpb.SinkConfig{
			Name: "events", Type: &commonpb.SinkConfig_Clickhouse{Clickhouse: &commonpb.ClickHouseSinkConfig{Dsn: "clickhouse://alice:canary@db:65536/ledger"}},
		}}}}, validationCode("SINK_CLICKHOUSE_URL_INVALID")},
		{"ClickHouse", &servicepb.Request{Type: &servicepb.Request_AddEventsSink{AddEventsSink: &servicepb.AddEventsSinkRequest{Config: &commonpb.SinkConfig{
			Name: "events", Type: &commonpb.SinkConfig_Clickhouse{Clickhouse: &commonpb.ClickHouseSinkConfig{Dsn: "host=db password=canary"}},
		}}}}, validationCode("SINK_CLICKHOUSE_URL_INVALID")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			a, _ := createTestAdmission(t, createTestStore(t))
			mocks := gomock.NewController(t)
			a.proposer = NewMockProposer(mocks) // No proposal is allowed.
			gate := health.NewMockWriteGate(mocks)
			gate.EXPECT().CheckWritesAllowed().Return(nil)
			a.writeGate = gate
			_, err := a.Admit(attributedTestContext(context.Background()), servicepb.UnsignedApplyRequest("", tc.request))
			require.ErrorIs(t, err, tc.invalid)
			var field *proto.FieldError
			require.ErrorAs(t, err, &field)
			var business *domain.BusinessError
			require.ErrorAs(t, err, &business)
			message, facts, public := domain.PublicErrorDetails(business)
			require.True(t, public)
			require.Equal(t, domain.KindValidation, business.Kind())
			require.Equal(t, domain.ErrReasonValidation, business.Reason())
			require.Equal(t, publicMessages[field.Code], message)
			require.Equal(t, field.PublicMessage, message)
			require.Empty(t, facts)
			require.NotContains(t, err.Error(), "canary")
		})
	}
}
