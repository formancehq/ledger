package events

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/application/mirror"
	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/eventspb"
)

func TestOutboundEventRedactsCredentialBearingLogs(t *testing.T) {
	t.Parallel()
	redactor := sensitive.NewService(PublicRedactionStrategies(), mirror.PublicRedactionStrategies())

	tests := []struct {
		name   string
		log    *commonpb.Log
		secret string
	}{
		{
			name:   "postgres mirror",
			log:    &commonpb.Log{Sequence: 41, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{CreateLedger: &commonpb.CreatedLedgerLog{Name: "orders", MirrorSource: &commonpb.MirrorSourceConfig{LedgerName: "source", Type: &commonpb.MirrorSourceConfig_Postgres{Postgres: &commonpb.PostgresMirrorSourceConfig{Dsn: "postgres://user:pg-canary@db.example/ledger"}}}}}}}, // #nosec G101 -- Synthetic fixture values used to test parsing or redaction.
			secret: "pg-canary",
		},
		{ // #nosec G101 -- Synthetic fixture values used to test parsing or redaction.
			name:   "http mirror",
			log:    &commonpb.Log{Sequence: 42, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{CreateLedger: &commonpb.CreatedLedgerLog{Name: "orders", MirrorSource: &commonpb.MirrorSourceConfig{LedgerName: "source", Type: &commonpb.MirrorSourceConfig_Http{Http: &commonpb.HttpMirrorSourceConfig{BaseUrl: "https://user:url-canary@source.example/v2", Oauth2ClientCredentials: &commonpb.OAuth2ClientCredentials{ClientId: "client", ClientSecret: "oauth-canary", TokenEndpoint: "https://user:token-canary@auth.example/token"}}}}}}}}, // #nosec G101 -- Synthetic fixture values used to test parsing or redaction.
			secret: "oauth-canary",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			original := proto.Clone(tc.log)
			event := projectAuditEvent(redactor, &auditpb.AuditEntry{Sequence: 1}, nil, []*commonpb.Log{tc.log})
			require.Equal(t, commonpb.EventType_CREATED_LEDGER, logEventType(event.GetLogs()[0]))
			require.Equal(t, tc.log.GetPayload().GetCreateLedger().GetName(), event.GetLogs()[0].GetPayload().GetCreateLedger().GetName())
			mirror := event.GetLogs()[0].GetPayload().GetCreateLedger().GetMirrorSource()
			require.NotNil(t, mirror)
			require.Equal(t, "source", mirror.GetLedgerName())
			require.False(t, proto.Equal(tc.log.GetPayload().GetCreateLedger().GetMirrorSource(), mirror))
			if tc.name == "postgres mirror" {
				require.NotNil(t, mirror.GetPostgres())
				require.Contains(t, mirror.GetPostgres().GetDsn(), "db.example/ledger")
			} else {
				require.NotNil(t, mirror.GetHttp())
				require.Contains(t, mirror.GetHttp().GetBaseUrl(), "source.example/v2")
				require.Equal(t, "client", mirror.GetHttp().GetOauth2ClientCredentials().GetClientId())
			}
			for _, format := range []Format{FormatJSON, FormatProto} {
				data, err := serializeAuditEvent(event, format)
				require.NoError(t, err)
				require.NotContains(t, string(data), tc.secret)
				for _, canary := range []string{"pg-canary", "url-canary", "oauth-canary", "token-canary"} {
					require.False(t, bytes.Contains(data, []byte(canary)), "%s leaked in %s", canary, format)
				}
				var decoded eventspb.AuditEvent
				if format == FormatProto {
					require.NoError(t, decoded.UnmarshalVT(data))
					require.Equal(t, tc.log.GetSequence(), decoded.GetLogs()[0].GetSequence())
					require.True(t, proto.Equal(event.GetLogs()[0], decoded.GetLogs()[0]))
				}
			}
			require.True(t, proto.Equal(original, tc.log))
		})
	}
}
