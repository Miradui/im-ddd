package kafka

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/hxf/im-ddd/pkg/config"
	pkgkafka "github.com/hxf/im-ddd/pkg/mq/kafka"
	"github.com/hxf/im-ddd/pkg/outbox"
	"github.com/hxf/im-ddd/services/message/internal/usecase/port/outbound"
)

// Compile-time port conformance assertion.
var _ outbound.OutboxNotifier = (*RelayAdapter)(nil)

// RelayAdapter bridges the transactional outbox store to Kafka via pkg/mq/kafka.Producer
// and pkg/outbox.RelayWorker, exposing Notify() for immediate post-commit wake-up.
type RelayAdapter struct {
	producer *pkgkafka.Producer
	worker   *outbox.RelayWorker
}

// NewRelayAdapter initializes a Kafka Producer and wires an outbox RelayWorker on top of store.
func NewRelayAdapter(
	kafkaCfg config.KafkaConfig,
	store outbox.Store,
	relayCfg outbox.RelayConfig,
	logger *slog.Logger,
) (*RelayAdapter, error) {
	// A lost response can cause redelivery, but must not pin the relay past
	// its MongoDB lease or prevent shutdown while a request is in flight.
	producer, err := pkgkafka.NewProducer(kafkaCfg, kgo.AllowIdempotentProduceCancellation())
	if err != nil {
		return nil, fmt.Errorf("kafka relay adapter: create producer: %w", err)
	}

	if relayCfg.Logger == nil {
		relayCfg.Logger = logger
	}
	publisher := outbox.NewKafkaPublisher(producer)
	worker, err := outbox.NewRelayWorker(store, publisher, relayCfg)
	if err != nil {
		producer.Close()
		return nil, fmt.Errorf("kafka relay adapter: create relay worker: %w", err)
	}

	return &RelayAdapter{
		producer: producer,
		worker:   worker,
	}, nil
}

// Notify wakes the outbox relay loop immediately after a MongoDB transaction commits.
func (a *RelayAdapter) Notify() {
	if a != nil && a.worker != nil {
		a.worker.Notify()
	}
}

// Run executes the outbox relay loop until ctx is canceled.
func (a *RelayAdapter) Run(ctx context.Context) error {
	return a.worker.Run(ctx)
}

// Ping checks Kafka broker connectivity for readiness probes.
func (a *RelayAdapter) Ping(ctx context.Context) error {
	return a.producer.Ping(ctx)
}

// Close flushes and closes the underlying Kafka producer.
func (a *RelayAdapter) Close() {
	if a != nil && a.producer != nil {
		a.producer.Close()
	}
}
