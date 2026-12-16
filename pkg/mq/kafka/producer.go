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

// DefaultMaxProduceRecordBytes matches Kafka's default message.max.bytes and
// franz-go's default ProducerBatchMaxBytes (1,000,012 bytes).
const DefaultMaxProduceRecordBytes = 1_000_012

const (
	kafkaRecordBatchOverhead  = 61
	publishBatchDeltaHeadroom = 32
	w3cTraceIDBytes           = 32
	w3cTraceparentBytes       = 55
)

// ErrRecordTooLarge indicates a record would exceed DefaultMaxProduceRecordBytes
// once Kafka v2 RecordBatch framing and trace headers are accounted for.
var ErrRecordTooLarge = errors.New("kafka: record exceeds max produce batch bytes")

// EstimateRecordBatchBytes returns the Kafka v2 wire size (in bytes) of a
// single-record batch carrying key, value, and headers.
func EstimateRecordBatchBytes(key, value []byte, headers ...kgo.RecordHeader) int {
	keyLen := -1
	if key != nil {
		keyLen = len(key)
	}
	valLen := -1
	if value != nil {
		valLen = len(value)
	}
	headerSizes := make([][2]int, len(headers))
	for i, h := range headers {
		headerSizes[i] = [2]int{len(h.Key), len(h.Value)}
	}
	return estimateRecordBatchBytes(keyLen, valLen, headerSizes)
}

// ValidatePublishableRecord checks whether a single record with partitionKey, payload,
// and optional traceID/traceparent headers fits within DefaultMaxProduceRecordBytes.
// It reserves headroom for W3C traceparent and x-trace-id headers attached by the
// outbox relay and producer at publish time, plus multi-record batch delta varints.
func ValidatePublishableRecord(partitionKey string, payload []byte, traceID, traceparent string) error {
	keyLen := -1
	if partitionKey != "" {
		keyLen = len(partitionKey)
	}
	valLen := -1
	if payload != nil {
		valLen = len(payload)
	}
	headerSizes := [][2]int{
		{len(TraceIDHeaderKey), max(len(traceID), w3cTraceIDBytes)},
		{len(TraceparentHeaderKey), max(len(traceparent), w3cTraceparentBytes)},
	}
	total := estimateRecordBatchBytes(keyLen, valLen, headerSizes) + publishBatchDeltaHeadroom
	if total > DefaultMaxProduceRecordBytes {
		return fmt.Errorf("%w: estimated %d bytes exceeds limit %d", ErrRecordTooLarge, total, DefaultMaxProduceRecordBytes)
	}
	return nil
}

func estimateRecordBatchBytes(keyLen, valLen int, headerSizes [][2]int) int {
	// Record attributes (1) + timestampDelta varint (1) + offsetDelta varint (1).
	body := 3
	body += signedVarintLen(keyLen)
	if keyLen > 0 {
		body += keyLen
	}
	body += signedVarintLen(valLen)
	if valLen > 0 {
		body += valLen
	}
	body += signedVarintLen(len(headerSizes))
	for _, h := range headerSizes {
		body += signedVarintLen(h[0]) + h[0]
		body += signedVarintLen(h[1]) + h[1]
	}
	return kafkaRecordBatchOverhead + signedVarintLen(body) + body
}

func signedVarintLen(v int) int {
	u := uint64((int64(v) << 1) ^ (int64(v) >> 63))
	n := 1
	for u >= 0x80 {
		u >>= 7
		n++
	}
	return n
}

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
		if traceID := obs.TraceIDFromContext(ctx); traceID != "" && len(traceID) <= obs.MaxTraceIDBytes {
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
