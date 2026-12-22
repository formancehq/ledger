//go:build kafka

package events_test

import (
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
	libtime "github.com/formancehq/go-libs/v5/pkg/types/time"

	"github.com/formancehq/ledger/v3/internal/application/events"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/eventspb"
	"github.com/formancehq/ledger/v3/internal/query"
)

func TestKafkaSinkIntegration_ConfigurableMaxMessageBytes(t *testing.T) {
	t.Parallel()

	brokers := sharedKafkaBrokers
	topic := uniqueTopic("ledger-large")
	admin, err := sarama.NewClusterAdmin(brokers, sarama.NewConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, admin.Close()) })
	topicLimit := "3145728"
	require.NoError(t, admin.CreateTopic(topic, &sarama.TopicDetail{
		NumPartitions:     1,
		ReplicationFactor: 1,
		ConfigEntries:     map[string]*string{"max.message.bytes": &topicLimit},
	}, false))

	cfg := events.KafkaSinkConfig{Brokers: brokers, Topic: topic, Format: events.FormatProto}
	defaultSink, err := events.NewKafkaSink(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, defaultSink.Close()) })

	large := &eventspb.AuditEvent{
		App: events.EventApp, Version: events.AuditEventVersion,
		Audit: &auditpb.AuditEntryView{Sequence: 1, Ledgers: []string{strings.Repeat("x", (1<<20)+1)}},
	}
	require.ErrorContains(t, defaultSink.Publish(t.Context(), []*eventspb.AuditEvent{large}), "Producer.MaxMessageBytes")

	cfg.MaxMessageBytes = 2 << 20
	sink, err := events.NewKafkaSink(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sink.Close()) })
	next := &eventspb.AuditEvent{
		App: events.EventApp, Version: events.AuditEventVersion,
		Audit: &auditpb.AuditEntryView{Sequence: 2},
	}
	require.NoError(t, sink.Publish(t.Context(), []*eventspb.AuditEvent{large, next}))
	msgs := consumeKafkaMessages(t, brokers, topic, 2, 10*time.Second)
	for i, expected := range []*eventspb.AuditEvent{large, next} {
		got := &eventspb.AuditEvent{}
		require.NoError(t, got.UnmarshalVT(msgs[i].Value))
		require.True(t, expected.EqualVT(got))
	}
}

// consumeKafkaMessages reads up to expectedCount messages from a Kafka topic within a timeout.
func consumeKafkaMessages(t *testing.T, brokers []string, topic string, expectedCount int, timeout time.Duration) []*sarama.ConsumerMessage {
	t.Helper()

	cfg := sarama.NewConfig()
	cfg.Consumer.Offsets.Initial = sarama.OffsetOldest

	consumer, err := sarama.NewConsumer(brokers, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = consumer.Close() })

	pc, err := consumer.ConsumePartition(topic, 0, sarama.OffsetOldest)
	require.NoError(t, err)
	t.Cleanup(func() { _ = pc.Close() })

	var msgs []*sarama.ConsumerMessage

	deadline := time.After(timeout)

	for len(msgs) < expectedCount {
		select {
		case msg := <-pc.Messages():
			msgs = append(msgs, msg)
		case <-deadline:
			require.Len(t, msgs, expectedCount, "expected %d Kafka messages within %v", expectedCount, timeout)

			return msgs
		}
	}

	return msgs
}

func TestKafkaSinkIntegration_PublishAndConsume(t *testing.T) {
	t.Parallel()

	brokers := sharedKafkaBrokers
	topic := uniqueTopic("ledger-events")

	store := newTestStore(t)
	proposer := &directProposer{store: store}
	logger := logging.Testing()

	registerLedger(t, store, "orders")

	now := libtime.Now()

	appendTestLogs(t, store,
		&commonpb.Log{
			Sequence: 1,
			Payload: &commonpb.LogPayload{
				Type: &commonpb.LogPayload_CreateLedger{
					CreateLedger: &commonpb.CreatedLedgerLog{
						Name: "orders", CreatedAt: commonpb.NewTimestamp(now),
					},
				},
			},
		},
		&commonpb.Log{
			Sequence: 2,
			Payload: &commonpb.LogPayload{
				Type: &commonpb.LogPayload_Apply{
					Apply: &commonpb.ApplyLedgerLog{
						LedgerName: "orders",
						Log: commonpb.NewLedgerLog(&commonpb.LedgerLogPayload{
							Payload: &commonpb.LedgerLogPayload_CreatedTransaction{
								CreatedTransaction: &commonpb.CreatedTransaction{
									Transaction: commonpb.NewTransaction().
										WithPostings(commonpb.NewPosting("world", "bank", "USD", big.NewInt(1000))).
										WithID(1).WithTimestamp(now),
								},
							},
						}).WithID(1).WithDate(now),
					},
				},
			},
		},
	)

	sink, err := events.NewKafkaSink(events.KafkaSinkConfig{
		Brokers: brokers,
		Topic:   topic,
		Format:  events.FormatJSON,
	})
	require.NoError(t, err)

	defer func() { _ = sink.Close() }()

	cfg := events.DefaultEmitterConfig()
	cfg.BatchSize = 10
	emitter := events.NewEmitter(store, sink, "kafka-sink", proposer, newPlanBuilder(t, store), logger, cfg, nil)
	emitter.Start()

	require.Eventually(t, func() bool {
		cursor, err := query.ReadSinkCursor(store, "kafka-sink")

		return err == nil && cursor >= 2
	}, 10*time.Second, 10*time.Millisecond, "emitter should process all logs")

	emitter.Stop()

	// Consume and verify events from Kafka
	msgs := consumeKafkaMessages(t, brokers, topic, 2, 10*time.Second)

	for i, msg := range msgs {
		requireAuditJSON(t, msg.Value, uint64(i+1), "orders")
		require.Equal(t, events.AuditEventVersion, headerValue(msg.Headers, "event_version"))
	}
}

func TestKafkaSinkIntegration_UsesOneBucketStreamKey(t *testing.T) {
	t.Parallel()

	brokers := sharedKafkaBrokers
	topic := uniqueTopic("ledger-keys")

	store := newTestStore(t)
	proposer := &directProposer{store: store}
	logger := logging.Testing()

	registerLedger(t, store, "payments")

	now := libtime.Now()

	appendTestLogs(t, store,
		&commonpb.Log{
			Sequence: 1,
			Payload: &commonpb.LogPayload{
				Type: &commonpb.LogPayload_Apply{
					Apply: &commonpb.ApplyLedgerLog{
						LedgerName: "payments",
						Log: commonpb.NewLedgerLog(&commonpb.LedgerLogPayload{
							Payload: &commonpb.LedgerLogPayload_CreatedTransaction{
								CreatedTransaction: &commonpb.CreatedTransaction{
									Transaction: commonpb.NewTransaction().
										WithPostings(commonpb.NewPosting("world", "merchant", "EUR", big.NewInt(500))).
										WithID(1).WithTimestamp(now),
								},
							},
						}).WithID(1).WithDate(now),
					},
				},
			},
		},
	)

	sink, err := events.NewKafkaSink(events.KafkaSinkConfig{
		Brokers: brokers,
		Topic:   topic,
		Format:  events.FormatJSON,
	})
	require.NoError(t, err)

	defer func() { _ = sink.Close() }()

	cfg := events.DefaultEmitterConfig()
	cfg.BatchSize = 10
	emitter := events.NewEmitter(store, sink, "kafka-key-sink", proposer, newPlanBuilder(t, store), logger, cfg, nil)
	emitter.Start()

	require.Eventually(t, func() bool {
		cursor, err := query.ReadSinkCursor(store, "kafka-key-sink")

		return err == nil && cursor >= 1
	}, 10*time.Second, 10*time.Millisecond, "emitter should process log")

	emitter.Stop()

	msgs := consumeKafkaMessages(t, brokers, topic, 1, 10*time.Second)

	// The same key keeps a bucket stream in one partition.
	require.Equal(t, events.EventApp, string(msgs[0].Key))
}

func TestKafkaSinkIntegration_ProtobufFormat(t *testing.T) {
	t.Parallel()

	brokers := sharedKafkaBrokers
	topic := uniqueTopic("ledger-proto")

	store := newTestStore(t)
	proposer := &directProposer{store: store}
	logger := logging.Testing()

	registerLedger(t, store, "payments")

	now := libtime.Now()

	appendTestLogs(t, store,
		&commonpb.Log{
			Sequence: 1,
			Payload: &commonpb.LogPayload{
				Type: &commonpb.LogPayload_Apply{
					Apply: &commonpb.ApplyLedgerLog{
						LedgerName: "payments",
						Log: commonpb.NewLedgerLog(&commonpb.LedgerLogPayload{
							Payload: &commonpb.LedgerLogPayload_CreatedTransaction{
								CreatedTransaction: &commonpb.CreatedTransaction{
									Transaction: commonpb.NewTransaction().
										WithPostings(commonpb.NewPosting("world", "merchant", "EUR", big.NewInt(500))).
										WithID(1).WithTimestamp(now),
								},
							},
						}).WithID(1).WithDate(now),
					},
				},
			},
		},
	)

	sink, err := events.NewKafkaSink(events.KafkaSinkConfig{
		Brokers: brokers,
		Topic:   topic,
		Format:  events.FormatProto,
	})
	require.NoError(t, err)

	defer func() { _ = sink.Close() }()

	cfg := events.DefaultEmitterConfig()
	cfg.BatchSize = 10
	emitter := events.NewEmitter(store, sink, "kafka-proto-sink", proposer, newPlanBuilder(t, store), logger, cfg, nil)
	emitter.Start()

	require.Eventually(t, func() bool {
		cursor, err := query.ReadSinkCursor(store, "kafka-proto-sink")

		return err == nil && cursor >= 1
	}, 10*time.Second, 10*time.Millisecond, "emitter should process log")

	emitter.Stop()

	msgs := consumeKafkaMessages(t, brokers, topic, 1, 10*time.Second)

	// Deserialize protobuf and verify
	var evt eventspb.AuditEvent
	require.NoError(t, evt.UnmarshalVT(msgs[0].Value))
	require.Equal(t, events.EventApp, evt.GetApp())
	require.Equal(t, events.AuditEventVersion, evt.GetVersion())
	require.Equal(t, "payments", evt.GetLogs()[0].GetPayload().GetApply().GetLedgerName())
	require.Equal(t, uint64(1), evt.GetAudit().GetSequence())
	require.Len(t, evt.GetLogs(), 1)
}

// headerValue extracts a header value from Kafka record headers by key.
func headerValue(headers []*sarama.RecordHeader, key string) string {
	for _, h := range headers {
		if string(h.Key) == key {
			return string(h.Value)
		}
	}

	return ""
}
