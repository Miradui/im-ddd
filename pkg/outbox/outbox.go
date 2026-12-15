package outbox

import (
	"context"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/hxf/im-ddd/pkg/mq/kafka"
	"github.com/hxf/im-ddd/pkg/obs"
)

// Status represents the lifecycle state of a transactional outbox record.
type Status int16

const (
	StatusPending    Status = 0
	StatusProcessing Status = 1
	StatusSent       Status = 2
	StatusFailed     Status = 3
)

// Record represents a generic, domain-agnostic transactional outbox entry.
type Record struct {
	EventID      string
	Topic        string
	PartitionKey string
	EventType    string
	Payload      []byte
	Status       Status
	RetryCount   int
	TraceID      string
	CreatedAt    time.Time
	SentAt       *time.Time
}

// Publisher delivers an outbox record to a downstream message broker.
type Publisher interface {
	Publish(ctx context.Context, rec Record) error
}

// PublisherFunc adapts a plain function to the Publisher interface.
type PublisherFunc func(ctx context.Context, rec Record) error

// Publish invokes f(ctx, rec).
func (f PublisherFunc) Publish(ctx context.Context, rec Record) error {
	return f(ctx, rec)
}

// Store defines persistence operations required by transactional outbox writers and relays.
type Store interface {
	Insert(ctx context.Context, rec Record) error
	ClaimPending(ctx context.Context, limit int) ([]Record, error)
	MarkSent(ctx context.Context, eventID string, sentAt time.Time) error
	MarkFailed(ctx context.Context, eventID string, retryable bool) error
}

// TransactionalStore is an optional interface implemented by stores (such as PostgreSQL
// using FOR UPDATE SKIP LOCKED) that scope ClaimPending + MarkSent/MarkFailed inside a DB transaction.
type TransactionalStore interface {
	WithinBatch(ctx context.Context, fn func(ctx context.Context) error) error
}

// KafkaPublisher adapts pkg/mq/kafka.Producer to the outbox.Publisher interface.
type KafkaPublisher struct {
	producer *kafka.Producer
}

// NewKafkaPublisher creates an outbox Publisher backed by a Kafka Producer.
func NewKafkaPublisher(producer *kafka.Producer) *KafkaPublisher {
	return &KafkaPublisher{producer: producer}
}

// Publish publishes the outbox record to Kafka, propagating rec.TraceID (or W3C traceparent) if present.
func (p *KafkaPublisher) Publish(ctx context.Context, rec Record) error {
	ctx, span := publishSpan(ctx, rec)
	err := p.producer.Publish(ctx, rec.Topic, rec.PartitionKey, rec.Payload)
	endPublish(span, err)
	return err
}

// Enqueue in claim order, but associate each acknowledgment with its input
// index: different Kafka partitions can complete in any order.
func (p *KafkaPublisher) publishBatch(ctx context.Context, records []Record) []error {
	results := make([]error, len(records))
	var wg sync.WaitGroup
	wg.Add(len(records))
	for i, rec := range records {
		pubCtx, span := publishSpan(ctx, rec)
		p.producer.PublishAsync(pubCtx, rec.Topic, rec.PartitionKey, rec.Payload, func(err error) {
			results[i] = err
			endPublish(span, err)
			wg.Done()
		})
	}
	// No further records will be enqueued until this batch is settled.
	// Even on cancellation we must join every callback before reading results.
	_ = p.producer.Flush(ctx)
	wg.Wait()
	return results
}

func publishSpan(ctx context.Context, rec Record) (context.Context, trace.Span) {
	if strings.HasPrefix(rec.TraceID, "00-") {
		ctx = obs.ExtractTraceparent(ctx, rec.TraceID)
	} else if rec.TraceID != "" && obs.TraceIDFromContext(ctx) == "" {
		ctx = obs.WithTraceID(ctx, rec.TraceID)
	}

	return obs.Tracer("outbox").Start(ctx, "outbox.publish",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.destination.name", rec.Topic),
			attribute.String("im.outbox.event_id", rec.EventID),
			attribute.String("im.outbox.event_type", rec.EventType),
		),
	)
}

func endPublish(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}
