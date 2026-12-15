package kafka

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/hxf/im-ddd/pkg/config"
	"github.com/hxf/im-ddd/pkg/obs"
)

// TraceIDHeaderKey is the standard Kafka record header key carrying trace propagation IDs.
const TraceIDHeaderKey = "x-trace-id"

// TraceparentHeaderKey is the standard W3C Trace Context header key carried in Kafka records.
const TraceparentHeaderKey = "traceparent"

// Producer wraps a franz-go client for synchronous, broker-acknowledged publishing
// with partition key routing and trace_id header propagation.
type Producer struct {
	client *kgo.Client
}

// NewProducer initializes a Kafka Producer configured with AllISRAcks durability.
func NewProducer(cfg config.KafkaConfig, extraOpts ...kgo.Opt) (*Producer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafka: empty brokers")
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.AllowAutoTopicCreation(),
	}
	if clientID := strings.TrimSpace(cfg.ClientID); clientID != "" {
		opts = append(opts, kgo.ClientID(clientID))
	}
	if cfg.DialTimeout > 0 {
		opts = append(opts, kgo.DialTimeout(cfg.DialTimeout))
	} else {
		opts = append(opts, kgo.DialTimeout(5*time.Second))
	}
	opts = append(opts, extraOpts...)

	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("kafka: create producer: %w", err)
	}
	return &Producer{client: client}, nil
}

// Publish synchronously sends a record to topic with partitionKey and waits for broker acknowledgment.
// If ctx carries a trace ID (via obs.WithTraceID), it is automatically injected into headers unless already present.
func (p *Producer) Publish(ctx context.Context, topic, partitionKey string, payload []byte, headers ...kgo.RecordHeader) error {
	rec, err := p.record(ctx, topic, partitionKey, payload, headers)
	if err != nil {
		return err
	}
	if err := p.client.ProduceSync(ctx, rec).FirstErr(); err != nil {
		return fmt.Errorf("kafka: produce topic=%q key=%q: %w", topic, partitionKey, err)
	}
	return nil
}

// PublishAsync enqueues in caller order. done runs exactly once, including
// validation failures, and must not block. Payload is borrowed until then.
func (p *Producer) PublishAsync(ctx context.Context, topic, partitionKey string, payload []byte, done func(error)) {
	rec, err := p.record(ctx, topic, partitionKey, payload, nil)
	if err != nil {
		done(err)
		return
	}
	p.client.Produce(ctx, rec, func(_ *kgo.Record, err error) { done(err) })
}

// Flush ends the producer's linger interval. Individual callbacks, not a
// successful flush, determine which records were acknowledged.
func (p *Producer) Flush(ctx context.Context) error {
	if p == nil || p.client == nil {
		return errors.New("kafka: nil producer")
	}
	return p.client.Flush(ctx)
}

func (p *Producer) record(ctx context.Context, topic, partitionKey string, payload []byte, headers []kgo.RecordHeader) (*kgo.Record, error) {
	if p == nil || p.client == nil {
		return nil, errors.New("kafka: nil producer")
	}
	if strings.TrimSpace(topic) == "" {
		return nil, errors.New("kafka: empty topic")
	}

	recHeaders := make([]kgo.RecordHeader, 0, len(headers)+2)
	hasTraceHeader := false
	hasTraceparentHeader := false
	for _, h := range headers {
		if strings.EqualFold(h.Key, TraceIDHeaderKey) {
			hasTraceHeader = true
		}
		if strings.EqualFold(h.Key, TraceparentHeaderKey) {
			hasTraceparentHeader = true
		}
		recHeaders = append(recHeaders, h)
	}
	if !hasTraceHeader {
		if traceID := obs.TraceIDFromContext(ctx); traceID != "" {
			recHeaders = append(recHeaders, kgo.RecordHeader{
				Key:   TraceIDHeaderKey,
				Value: []byte(traceID),
			})
		}
	}
	if !hasTraceparentHeader {
		if tp := obs.InjectTraceparent(ctx); tp != "" {
			recHeaders = append(recHeaders, kgo.RecordHeader{
				Key:   TraceparentHeaderKey,
				Value: []byte(tp),
			})
		}
	}

	rec := &kgo.Record{
		Topic:   topic,
		Value:   payload,
		Headers: recHeaders,
	}
	if partitionKey != "" {
		rec.Key = []byte(partitionKey)
	}

	return rec, nil
}

// Ping verifies broker connectivity.
func (p *Producer) Ping(ctx context.Context) error {
	if p == nil || p.client == nil {
		return errors.New("kafka: nil producer")
	}
	return p.client.Ping(ctx)
}

// Close flushes pending buffered records and closes the underlying client.
func (p *Producer) Close() {
	if p != nil && p.client != nil {
		p.client.Close()
	}
}
