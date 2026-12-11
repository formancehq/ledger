//go:build kafka

package events

import (
	"testing"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestCreateSink_Kafka_RejectsRequestSizeLimit(t *testing.T) {
	t.Parallel()

	m := &Manager{}
	cfg := &commonpb.SinkConfig{
		Name: "kafka-sink",
		Type: &commonpb.SinkConfig_Kafka{Kafka: &commonpb.KafkaSinkConfig{
			MaxMessageBytes: uint32(sarama.MaxRequestSize), // #nosec G115 -- Sarama's request limit is positive.
		}},
		Format: "json",
	}

	sink, err := m.createSink(t.Context(), cfg)
	require.ErrorContains(t, err, "kafka.maxMessageBytes must be less than")
	require.Nil(t, sink)
}

func TestCreateSink_Kafka_FailsWithoutBroker(t *testing.T) {
	t.Parallel()

	m := &Manager{}

	cfg := &commonpb.SinkConfig{
		Name: "kafka-sink",
		Type: &commonpb.SinkConfig_Kafka{
			Kafka: &commonpb.KafkaSinkConfig{
				Brokers: []string{"localhost:99999"},
				Topic:   "test-events",
			},
		},
		Format: "json",
	}

	sink, err := m.createSink(t.Context(), cfg)
	// Kafka connection will fail since there is no broker
	require.Error(t, err)
	require.Nil(t, sink)
}
