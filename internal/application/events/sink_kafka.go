//go:build kafka

package events

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/IBM/sarama"
	"github.com/xdg-go/scram"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/eventspb"
)

func init() {
	registerSinkFactory("kafka", func(_ context.Context, sc *commonpb.SinkConfig, format Format) (Sink, error) {
		s := sc.GetType().(*commonpb.SinkConfig_Kafka)

		return NewKafkaSink(KafkaSinkConfig{
			Brokers:         s.Kafka.GetBrokers(),
			Topic:           s.Kafka.GetTopic(),
			TLS:             s.Kafka.GetTls(),
			SASLMechanism:   s.Kafka.GetSaslMechanism(),
			SASLUsername:    s.Kafka.GetSaslUsername(),
			SASLPassword:    s.Kafka.GetSaslPassword(),
			MaxMessageBytes: s.Kafka.GetMaxMessageBytes(),
			Format:          format,
		})
	})
}

// KafkaSinkConfig holds configuration for the Kafka sink.
type KafkaSinkConfig struct {
	Brokers         []string
	Topic           string
	TLS             bool
	SASLMechanism   string
	SASLUsername    string
	SASLPassword    string
	MaxMessageBytes uint32
	Format          Format
}

// KafkaSink publishes events to Apache Kafka.
type KafkaSink struct {
	errors   sinkErrorSanitizer
	producer sarama.AsyncProducer
	topic    string
	format   Format

	closeMu sync.Mutex
	closed  bool
	closing chan struct{}
	active  sync.WaitGroup
	done    chan struct{}
}

// NewKafkaSink creates a new Kafka sink.
func NewKafkaSink(cfg KafkaSinkConfig) (_ *KafkaSink, retErr error) {
	sanitizer := newSinkErrorSanitizer(nil, cfg.SASLPassword)
	defer sanitizer.sanitizeReturned(&retErr)
	saramaCfg, err := newKafkaProducerConfig(cfg)
	if err != nil {
		return nil, err
	}

	producer, err := sarama.NewAsyncProducer(cfg.Brokers, saramaCfg)
	if err != nil {
		return nil, fmt.Errorf("creating Kafka producer: %w", err)
	}

	sink := &KafkaSink{
		errors:   sanitizer,
		producer: producer,
		topic:    cfg.Topic,
		format:   cfg.Format,
		closing:  make(chan struct{}),
		done:     make(chan struct{}),
	}

	go sink.dispatchDeliveries()

	return sink, nil
}

func (s *KafkaSink) Publish(ctx context.Context, events []*eventspb.AuditEvent) (retErr error) {
	defer s.errors.sanitizeReturned(&retErr)
	if !s.beginPublish() {
		return kafkaSinkClosedError()
	}
	defer s.active.Done()

	msgs := make([]*sarama.ProducerMessage, 0, len(events))
	deliveries := make([]chan *sarama.ProducerError, 0, len(events))

	for _, event := range events {
		data, err := serializeAuditEvent(event, s.format)
		if err != nil {
			return fmt.Errorf("serializing event seq=%d: %w", event.GetAudit().GetSequence(), err)
		}

		delivery := make(chan *sarama.ProducerError, 1)
		msgs = append(msgs, &sarama.ProducerMessage{
			Topic:    s.topic,
			Key:      sarama.StringEncoder(EventApp),
			Value:    sarama.ByteEncoder(data),
			Metadata: delivery,
			Headers: []sarama.RecordHeader{
				{Key: []byte("event_version"), Value: []byte(event.GetVersion())},
			},
		})
		deliveries = append(deliveries, delivery)
	}

	if err := s.sendMessages(ctx, msgs); err != nil {
		return err
	}

	var producerErrs sarama.ProducerErrors
	for _, delivery := range deliveries {
		select {
		case producerErr := <-delivery:
			if producerErr != nil {
				producerErrs = append(producerErrs, producerErr)
			}
		case <-ctx.Done():
			return ctx.Err()
		case <-s.closing:
			return kafkaSinkClosedError()
		}
	}

	if len(producerErrs) > 0 {
		messages := make([]string, 0, len(producerErrs))
		for _, failure := range producerErrs {
			messages = append(messages, fmt.Sprintf("delivering to topic %s: %v", failure.Msg.Topic, failure.Err))
		}

		return &sinkDiagnosticError{message: strings.Join(messages, "; "), cause: producerErrs}
	}

	return nil
}

func (s *KafkaSink) Close() (retErr error) {
	defer s.errors.sanitizeReturned(&retErr)
	shouldClose := false

	s.closeMu.Lock()
	if !s.closed {
		s.closed = true
		shouldClose = true
		close(s.closing)
	}
	s.closeMu.Unlock()

	s.active.Wait()
	if shouldClose {
		s.producer.AsyncClose()
	}

	<-s.done

	return nil
}

func (s *KafkaSink) beginPublish() bool {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()

	if s.closed {
		return false
	}

	s.active.Add(1)

	return true
}

func (s *KafkaSink) sendMessages(ctx context.Context, msgs []*sarama.ProducerMessage) error {
	for _, msg := range msgs {
		select {
		case s.producer.Input() <- msg:
		case <-ctx.Done():
			return ctx.Err()
		case <-s.closing:
			return kafkaSinkClosedError()
		}
	}

	return nil
}

func kafkaSinkClosedError() error {
	return errors.New("kafka sink is closed")
}

func (s *KafkaSink) dispatchDeliveries() {
	defer close(s.done)

	successes := s.producer.Successes()
	errorsCh := s.producer.Errors()

	for successes != nil || errorsCh != nil {
		select {
		case msg, ok := <-successes:
			if !ok {
				successes = nil

				continue
			}

			completeKafkaDelivery(msg, nil)
		case producerErr, ok := <-errorsCh:
			if !ok {
				errorsCh = nil

				continue
			}

			completeKafkaDelivery(producerErr.Msg, producerErr)
		}
	}
}

func completeKafkaDelivery(msg *sarama.ProducerMessage, producerErr *sarama.ProducerError) {
	if msg == nil {
		return
	}

	delivery, ok := msg.Metadata.(chan *sarama.ProducerError)
	if !ok {
		return
	}

	delivery <- producerErr
}

// newKafkaProducerConfig builds the sarama producer configuration for the sink.
//
// The emitter advances the sink cursor as soon as Publish returns, so a
// broker acknowledgement must mean the record is durable. The producer
// therefore waits for every in-sync replica (acks=all): with sarama's default
// acks=1, a partition leader failover before replication would drop records
// whose cursor had already advanced, and they would never be re-emitted.
// acks=all is necessary but not sufficient: the topic must also set
// min.insync.replicas >= 2 (the minimum ISR size for accepting a write) with
// unclean leader election disabled, otherwise a leader alone in the ISR can
// still acknowledge a record no other replica holds.
// The idempotent producer, which requires a single in-flight request per
// broker, keeps sarama's internal retries from duplicating or reordering
// records within a partition, preserving bucket stream ordering.
//
// The protocol version is pinned to Kafka 2.1, the minimum supported broker
// version documented in the events architecture page, rather than inherited
// from sarama's default, so a dependency bump cannot silently change it.
// Sarama still negotiates each request down to the versions a broker
// advertises.
func newKafkaProducerConfig(cfg KafkaSinkConfig) (*sarama.Config, error) {
	saramaCfg := sarama.NewConfig()
	saramaCfg.Version = sarama.V2_1_0_0
	saramaCfg.Producer.Return.Successes = true
	saramaCfg.Producer.Return.Errors = true
	saramaCfg.Producer.RequiredAcks = sarama.WaitForAll
	saramaCfg.Producer.Idempotent = true
	saramaCfg.Net.MaxOpenRequests = 1
	if cfg.MaxMessageBytes != 0 {
		if cfg.MaxMessageBytes >= uint32(sarama.MaxRequestSize) { // #nosec G115 -- Sarama's request limit is positive.
			return nil, fmt.Errorf("kafka.maxMessageBytes must be less than %d", sarama.MaxRequestSize)
		}
		saramaCfg.Producer.MaxMessageBytes = int(cfg.MaxMessageBytes) // #nosec G115 -- Checked against Sarama's int32 request limit.
	}

	if cfg.TLS {
		saramaCfg.Net.TLS.Enable = true
		saramaCfg.Net.TLS.Config = &tls.Config{
			MinVersion: tls.VersionTLS12,
		}
	}

	if err := configureSASL(saramaCfg, cfg); err != nil {
		return nil, err
	}

	if err := saramaCfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid Kafka producer configuration: %w", err)
	}

	return saramaCfg, nil
}

// configureSASL sets up SASL authentication on the sarama config if a mechanism is specified.
func configureSASL(saramaCfg *sarama.Config, cfg KafkaSinkConfig) error {
	if cfg.SASLMechanism == "" {
		return nil
	}

	saramaCfg.Net.SASL.Enable = true
	saramaCfg.Net.SASL.User = cfg.SASLUsername
	saramaCfg.Net.SASL.Password = cfg.SASLPassword

	switch strings.ToUpper(cfg.SASLMechanism) {
	case "PLAIN":
		saramaCfg.Net.SASL.Mechanism = sarama.SASLTypePlaintext
	case "SCRAM-SHA-256":
		saramaCfg.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA256
		saramaCfg.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
			return &scramClient{hashFcn: scram.SHA256}
		}
	case "SCRAM-SHA-512":
		saramaCfg.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA512
		saramaCfg.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
			return &scramClient{hashFcn: scram.SHA512}
		}
	default:
		return fmt.Errorf("unsupported SASL mechanism: %s (supported: PLAIN, SCRAM-SHA-256, SCRAM-SHA-512)", cfg.SASLMechanism)
	}

	return nil
}

// scramClient implements sarama.SCRAMClient using xdg-go/scram.
type scramClient struct {
	hashFcn scram.HashGeneratorFcn
	conv    *scram.ClientConversation
}

func (s *scramClient) Begin(userName, password, authzID string) error {
	client, err := s.hashFcn.NewClient(userName, password, authzID)
	if err != nil {
		return fmt.Errorf("creating SCRAM client: %w", err)
	}

	s.conv = client.NewConversation()

	return nil
}

func (s *scramClient) Step(challenge string) (string, error) {
	return s.conv.Step(challenge)
}

func (s *scramClient) Done() bool {
	return s.conv.Done()
}
