package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/hxf/im-ddd/pkg/config"
	"github.com/hxf/im-ddd/pkg/obs"
)

// Record represents a consumed Kafka record decoupled from franz-go internals.
type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   map[string]string
	Timestamp time.Time
}

// HandlerFunc processes a single consumed Kafka record.
// Returning nil commits the record offset; returning an error stops advancing that partition
// and triggers retry/backoff according to the consumer loop.
type HandlerFunc func(ctx context.Context, rec Record) error

// ConsumerGroup wraps a franz-go consumer group for ordered per-partition processing
// with explicit offset commits and graceful shutdown.
type ConsumerGroup struct {
	client *kgo.Client
	logger *slog.Logger
}

// NewConsumerGroup creates a Kafka ConsumerGroup subscribing to cfg.Topics under cfg.ConsumerGroup.
func NewConsumerGroup(cfg config.KafkaConfig, logger *slog.Logger, extraOpts ...kgo.Opt) (*ConsumerGroup, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafka: empty brokers")
	}
	if strings.TrimSpace(cfg.ConsumerGroup) == "" {
		return nil, errors.New("kafka: empty consumer_group")
	}
	if len(cfg.Topics) == 0 {
		return nil, errors.New("kafka: empty topics")
	}
	if logger == nil {
		logger = slog.Default()
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.ConsumerGroup),
		kgo.ConsumeTopics(cfg.Topics...),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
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
		return nil, fmt.Errorf("kafka: create consumer group: %w", err)
	}
	return &ConsumerGroup{
		client: client,
		logger: logger,
	}, nil
}

// Run polls and processes records sequentially per partition to preserve partition ordering,
// commits offsets after handler success, and shuts down gracefully when ctx is canceled.
func (c *ConsumerGroup) Run(ctx context.Context, handler HandlerFunc) error {
	if c == nil || c.client == nil {
		return errors.New("kafka: nil consumer group")
	}
	if handler == nil {
		return errors.New("kafka: nil handler")
	}
	defer c.client.AllowRebalance()

	for {
		if ctx.Err() != nil {
			return nil
		}

		fetches := c.client.PollFetches(ctx)
		if fetches.IsClientClosed() {
			return nil
		}
		if ctx.Err() != nil {
			c.client.AllowRebalance()
			return nil
		}

		if errs := fetches.Errors(); len(errs) > 0 {
			for _, fe := range errs {
				if errors.Is(fe.Err, context.Canceled) {
					c.client.AllowRebalance()
					return nil
				}
				c.logger.Error("kafka fetch error",
					slog.String("topic", fe.Topic),
					slog.Int("partition", int(fe.Partition)),
					slog.Any("error", fe.Err),
				)
			}
		}

		var processed []*kgo.Record
		rewindOffsets := make(map[string]map[int32]kgo.EpochOffset)

		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			for _, raw := range p.Records {
				if ctx.Err() != nil {
					return
				}
				rec := toRecord(raw)
				recCtx := ctx
				if traceID := rec.Headers[TraceIDHeaderKey]; traceID != "" {
					recCtx = obs.WithTraceID(recCtx, traceID)
				}
				if tp := rec.Headers[TraceparentHeaderKey]; tp != "" {
					recCtx = obs.ExtractTraceparent(recCtx, tp)
				}
				recCtx, span := obs.Tracer("kafka-consumer").Start(recCtx, "kafka.consume "+rec.Topic,
					trace.WithSpanKind(trace.SpanKindConsumer),
					trace.WithAttributes(
						attribute.String("messaging.destination.name", rec.Topic),
						attribute.Int("messaging.kafka.partition", int(rec.Partition)),
						attribute.Int64("messaging.kafka.offset", rec.Offset),
					),
				)
				err := handler(recCtx, rec)
				if err != nil {
					span.RecordError(err)
					span.SetStatus(codes.Error, err.Error())
				}
				span.End()
				if err != nil {
					c.logger.Error("kafka record handler failed",
						slog.String("topic", rec.Topic),
						slog.Int("partition", int(rec.Partition)),
						slog.Int64("offset", rec.Offset),
						slog.Any("error", err),
					)
					if rewindOffsets[rec.Topic] == nil {
						rewindOffsets[rec.Topic] = make(map[int32]kgo.EpochOffset)
					}
					rewindOffsets[rec.Topic][rec.Partition] = kgo.EpochOffset{
						Epoch:  raw.LeaderEpoch,
						Offset: raw.Offset,
					}
					// Stop processing further records in this partition to preserve strict ordering.
					return
				}
				processed = append(processed, raw)
			}
		})

		if len(processed) > 0 {
			commitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := c.client.CommitRecords(commitCtx, processed...); err != nil {
				c.logger.Error("kafka commit records failed", slog.Any("error", err))
			}
			cancel()
		}

		if len(rewindOffsets) > 0 {
			c.client.SetOffsets(rewindOffsets)
		}

		c.client.AllowRebalance()

		if len(rewindOffsets) > 0 {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(500 * time.Millisecond):
			}
		}
	}
}

// Close commits any uncommitted offsets (if applicable) and closes the underlying Kafka client.
func (c *ConsumerGroup) Close() {
	if c != nil && c.client != nil {
		c.client.Close()
	}
}

func toRecord(raw *kgo.Record) Record {
	headers := make(map[string]string, len(raw.Headers))
	for _, h := range raw.Headers {
		headers[strings.ToLower(h.Key)] = string(h.Value)
	}
	return Record{
		Topic:     raw.Topic,
		Partition: raw.Partition,
		Offset:    raw.Offset,
		Key:       raw.Key,
		Value:     raw.Value,
		Headers:   headers,
		Timestamp: raw.Timestamp,
	}
}
