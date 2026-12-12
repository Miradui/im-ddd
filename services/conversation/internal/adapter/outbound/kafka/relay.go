package kafka

import (
	"context"
	"log/slog"
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
	pkgkafka "github.com/hxf/im-ddd/pkg/mq/kafka"
	"github.com/hxf/im-ddd/pkg/outbox"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/port/outbound"
)

// OutboxRelay wraps outbox.RelayWorker to deliver outbox_events to Kafka and expose outbound.OutboxNotifier.
type OutboxRelay struct {
	worker *outbox.RelayWorker
}

var _ outbound.OutboxNotifier = (*OutboxRelay)(nil)

// NewOutboxRelay constructs a Kafka-backed OutboxRelay.
func NewOutboxRelay(store outbox.Store, producer *pkgkafka.Producer, logger *slog.Logger) (*OutboxRelay, error) {
	worker, err := outbox.NewRelayWorker(store, outbox.NewKafkaPublisher(producer), outbox.RelayConfig{
		PollInterval: 50 * time.Millisecond,
		BatchSize:    100,
		MaxRetries:   5,
		BaseBackoff:  100 * time.Millisecond,
		MaxBackoff:   5 * time.Second,
		Clock:        ddd.SystemClock{},
		Logger:       logger,
	})
	if err != nil {
		return nil, err
	}
	return &OutboxRelay{worker: worker}, nil
}

// Notify wakes the relay worker immediately after a transaction commits outbox records.
func (r *OutboxRelay) Notify() {
	if r != nil && r.worker != nil {
		r.worker.Notify()
	}
}

// Run blocks until ctx is canceled, relaying pending outbox events to Kafka.
func (r *OutboxRelay) Run(ctx context.Context) error {
	return r.worker.Run(ctx)
}
