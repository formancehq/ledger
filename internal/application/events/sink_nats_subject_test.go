//go:build nats

package events

import (
	"testing"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/stretchr/testify/require"
)

func TestNATSSinkAuditSubject(t *testing.T) {
	t.Parallel()
	sink := &NATSSink{topic: "events.prod"}
	require.Equal(t, "events.prod.audit", sink.subject())
	require.True(t, server.IsValidSubject(sink.subject()))
}
