package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/hxf/im-ddd/pkg/config"
	"github.com/hxf/im-ddd/pkg/obs"
)

// Record represents a consumed Kafka record decoupled from franz-go internals.
type Record struct {
	Topic        string
	Partition    int32
	Offset       int64
	Key          []byte
	Value        []byte
	Headers      map[string]string
	Timestamp    time.Time
	Replayed     bool
	FinalAttempt bool // Last handler call before a transient failure is quarantined.
}

// HandlerFunc processes a single consumed Kafka record.
// With PartitionWorkers > 1 it may be called concurrently across physical partitions.
// Return nil after durable success, a classified invalid-record error for
// immediate quarantine, or any other error for bounded retry.
type HandlerFunc func(ctx context.Context, rec Record) error

// BatchHandlerFunc optionally processes a contiguous prefix of records from a single
// physical partition in one call, returning how many leading records succeeded durably.
// Any remaining records (starting at the returned count) fall back to single-record
// HandlerFunc processing with full retry, backoff, and DLQ quarantine semantics.
type BatchHandlerFunc func(ctx context.Context, records []Record) int

var outcomes = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "im_kafka_consumer_total", Help: "Kafka handler, quarantine and offset outcomes.",
}, []string{"group", "topic", "result"})

type partition struct {
	topic string
	id    int32
}

type retry struct {
	offset   int64
	attempts int
	until    time.Time
	reason   string // Non-empty once only the DLQ publish remains.
}

// ConsumerGroup wraps a franz-go consumer group for ordered per-partition processing
// with explicit offset commits and graceful shutdown.
type ConsumerGroup struct {
	client           *kgo.Client
	logger           *slog.Logger
	group            string
	topics           []string
	inbox            string
	backoff          []time.Duration
	batchWindow      time.Duration
	partitionWorkers int
	publish          func(context.Context, *kgo.Record) error
	mu               sync.Mutex // Poll preparation can overlap a revoke callback.
	retries          map[partition]retry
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

	c := &ConsumerGroup{
		logger: logger, group: cfg.ConsumerGroup, topics: slices.Clone(cfg.Topics),
		backoff:          []time.Duration{time.Second, 5 * time.Second, 30 * time.Second},
		partitionWorkers: cfg.PartitionWorkers,
		batchWindow:      20 * time.Second, retries: make(map[partition]retry),
	}
	topics := slices.Clone(cfg.Topics)
	if cfg.EnableReplay {
		c.inbox = ReplayTopic(c.group)
		topics = append(topics, c.inbox)
	}
	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.ConsumerGroup),
		kgo.ConsumeTopics(topics...),
		kgo.AllowAutoTopicCreation(),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// A lost reply may duplicate a DLQ record; never wait indefinitely
		// for certainty while holding the consumer's rebalance barrier.
		kgo.AllowIdempotentProduceCancellation(),
		kgo.ProducerBatchMaxBytes(RecoveryBatchBytes),
		kgo.FetchMaxWait(500 * time.Millisecond),
		kgo.RecordDeliveryTimeout(10 * time.Second),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsRevoked(c.revoke),
		kgo.OnPartitionsLost(c.revoke),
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
	c.client = client
	c.publish = func(ctx context.Context, r *kgo.Record) error { return client.ProduceSync(ctx, r).FirstErr() }
	return c, nil
}

func (c *ConsumerGroup) revoke(_ context.Context, client *kgo.Client, lost map[string][]int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for topic, ids := range lost {
		for _, id := range ids {
			delete(c.retries, partition{topic, id})
		}
	}
	client.ResumeFetchPartitions(lost)
}

// Sleeping in the handler would hold the group rebalance barrier and stall
// healthy partitions. Wake the poller only when a paused partition is due.
func (c *ConsumerGroup) pollContext(ctx context.Context) (context.Context, context.CancelFunc) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	var next time.Time
	for p, state := range c.retries {
		if state.until.IsZero() {
			continue
		}
		if !now.Before(state.until) {
			c.client.ResumeFetchPartitions(map[string][]int32{p.topic: {p.id}})
			state.until = time.Time{}
			c.retries[p] = state
		} else if next.IsZero() || state.until.Before(next) {
			next = state.until
		}
	}
	if !next.IsZero() {
		return context.WithDeadline(ctx, next)
	}
	return ctx, func() {}
}

// Run commits only a contiguous successful or broker-acknowledged DLQ prefix
// per physical partition. A restart may repeat work, never skip an unresolved record.
func (c *ConsumerGroup) Run(ctx context.Context, handler HandlerFunc) error {
	return c.RunWithBatch(ctx, nil, handler)
}

// RunWithBatch behaves like Run while allowing batchHandler to coalesce contiguous
// leading records on each physical partition before falling back to handler.
func (c *ConsumerGroup) RunWithBatch(ctx context.Context, batchHandler BatchHandlerFunc, handler HandlerFunc) error {
	if c == nil || c.client == nil {
		return errors.New("kafka: nil consumer group")
	}
	if handler == nil {
		return errors.New("kafka: nil handler")
	}
	defer c.client.AllowRebalance()

	for ctx.Err() == nil {
		pollCtx, cancel := c.pollContext(ctx)
		fetches := c.client.PollRecords(pollCtx, 256)
		polledAt := time.Now()
		cancel()
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return nil
		}
		for _, fe := range fetches.Errors() {
			if errors.Is(fe.Err, context.DeadlineExceeded) {
				continue
			}
			outcomes.WithLabelValues(c.group, fe.Topic, "fetch_error").Inc()
			c.logger.Error("kafka fetch error", "group", c.group, "topic", fe.Topic, "partition", fe.Partition, "error", fe.Err)
		}
		c.processBatchWith(ctx, fetches, polledAt, batchHandler, handler)
		c.client.AllowRebalance()
	}
	return nil
}

const maxPartitionBatchRun = 64

type partitionBatch struct {
	records []*kgo.Record
	last    *kgo.Record // Last record in the completed prefix.
	rewind  *kgo.Record // First unresolved record, including an unstarted suffix.
	pause   bool
	pending retry
}

// Each worker owns a whole physical partition. Only the poller accesses the
// retries map; BlockRebalanceOnPoll excludes revoke callbacks until it finishes.
func (c *ConsumerGroup) handleBatch(ctx context.Context, fetches kgo.Fetches, polledAt time.Time, handler HandlerFunc) map[partition]*partitionBatch {
	return c.handleBatchWith(ctx, fetches, polledAt, nil, handler)
}

func (c *ConsumerGroup) handleBatchWith(ctx context.Context, fetches kgo.Fetches, polledAt time.Time, batchHandler BatchHandlerFunc, handler HandlerFunc) map[partition]*partitionBatch {
	// Leave room inside the 60s rebalance timeout for one last handler,
	// quarantine and prefix commit. Unstarted suffixes are rewound, not paused.
	deadline := time.Now().Add(c.batchWindow)
	run := func(b *partitionBatch, records []*kgo.Record) {
		if b.rewind != nil {
			return
		}
		for i := 0; i < len(records); {
			raw := records[i]
			if ctx.Err() != nil {
				return
			}
			if time.Now().After(deadline) {
				b.rewind = raw
				return
			}
			if batchHandler != nil && len(records)-i > 1 && b.pending.attempts == 0 && raw.Topic != c.inbox {
				end := min(i+maxPartitionBatchRun, len(records))
				for end > i && records[end-1].Topic == c.inbox {
					end--
				}
				for j := i; j < end; j++ {
					if records[j].Topic == c.inbox {
						end = j
						break
					}
				}
				if end-i > 1 {
					rawRun := records[i:end]
					batchRecs := make([]Record, len(rawRun))
					for k, r := range rawRun {
						batchRecs[k] = toRecord(r)
					}
					startedAt := time.Now()
					handlerCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
					consumed := batchHandler(handlerCtx, batchRecs)
					cancel()
					endedAt := time.Now()
					if ctx.Err() != nil {
						return
					}
					if consumed > len(batchRecs) {
						consumed = len(batchRecs)
					}
					if consumed > 0 {
						recordBatchConsumeSpans(ctx, batchRecs[:consumed], polledAt, startedAt, endedAt)
						outcomes.WithLabelValues(c.group, rawRun[0].Topic, "success").Add(float64(consumed))
						b.last = rawRun[consumed-1]
						i += consumed
						continue
					}
				}
			}
			if !c.process(ctx, raw, &b.pending, polledAt, handler) {
				b.rewind, b.pause = raw, true
				return
			}
			b.last = raw
			i++
		}
	}

	parts := make(map[partition]*partitionBatch)
	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if len(p.Records) == 0 {
			return
		}
		key := partition{p.Topic, p.Partition}
		b := parts[key]
		if b == nil {
			b = &partitionBatch{pending: c.retries[key]}
			parts[key] = b
		}
		if c.partitionWorkers <= 1 {
			run(b, p.Records) // Preserve fetch order even for interleaved fragments.
		} else {
			b.records = append(b.records, p.Records...)
		}
	})
	if c.partitionWorkers > 1 && len(parts) != 0 {
		jobs := make(chan *partitionBatch, len(parts))
		for _, b := range parts {
			jobs <- b
		}
		close(jobs)
		var wg sync.WaitGroup
		for range min(c.partitionWorkers, len(parts)) {
			wg.Go(func() {
				for b := range jobs {
					run(b, b.records)
				}
			})
		}
		wg.Wait()
	}
	return parts
}

func (c *ConsumerGroup) processBatch(ctx context.Context, fetches kgo.Fetches, polledAt time.Time, handler HandlerFunc) {
	c.processBatchWith(ctx, fetches, polledAt, nil, handler)
}

func (c *ConsumerGroup) processBatchWith(ctx context.Context, fetches kgo.Fetches, polledAt time.Time, batchHandler BatchHandlerFunc, handler HandlerFunc) {
	var processed []*kgo.Record
	rewind := make(map[string]map[int32]kgo.EpochOffset)
	paused := make(map[string][]int32)
	for p, b := range c.handleBatchWith(ctx, fetches, polledAt, batchHandler, handler) {
		if b.pending.attempts == 0 {
			delete(c.retries, p)
		} else {
			c.retries[p] = b.pending
		}
		if b.last != nil {
			processed = append(processed, b.last)
		}
		if raw := b.rewind; raw != nil {
			if rewind[p.topic] == nil {
				rewind[p.topic] = make(map[int32]kgo.EpochOffset)
			}
			rewind[p.topic][p.id] = kgo.EpochOffset{Epoch: raw.LeaderEpoch, Offset: raw.Offset}
			if b.pause {
				paused[p.topic] = append(paused[p.topic], p.id)
			}
		}
	}
	if len(processed) > 0 {
		commitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := c.client.CommitRecords(commitCtx, processed...); err != nil {
			outcomes.WithLabelValues(c.group, "", "commit_error").Inc()
			c.logger.Error("kafka commit records failed", "group", c.group, "error", err)
		}
		cancel()
	}
	if len(rewind) > 0 && ctx.Err() == nil {
		c.client.PauseFetchPartitions(paused)
		c.client.SetOffsets(rewind)
	}
}

func (c *ConsumerGroup) process(ctx context.Context, raw *kgo.Record, pending *retry, polledAt time.Time, handler HandlerFunc) bool {
	p := partition{raw.Topic, raw.Partition}
	state := *pending
	if state.offset != raw.Offset {
		state = retry{offset: raw.Offset}
	}
	source := raw
	replay := raw.Topic == c.inbox
	var err error
	if replay {
		if original, decodeErr := replaySource(raw, c.group, c.topics); decodeErr != nil {
			err = decodeErr // Quarantine a bad inbox record under its physical topic.
		} else {
			source = original
		}
	}
	count := func(outcome string) { outcomes.WithLabelValues(c.group, raw.Topic, outcome).Inc() }
	if state.reason == "" {
		state.attempts++
		if err == nil {
			rec := toRecord(source)
			rec.Replayed = replay
			rec.FinalAttempt = state.attempts > len(c.backoff)
			handlerCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
			err = handle(handlerCtx, handler, rec, polledAt)
			cancel()
		}
		if err == nil {
			*pending = retry{}
			count("success")
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		reason := failureReason(err)
		if reason == "exhausted" && state.attempts <= len(c.backoff) {
			state.until = time.Now().Add(c.backoff[state.attempts-1])
			*pending = state
			count("retry")
			c.logger.Warn("kafka retry scheduled", "group", c.group, "topic", p.topic, "partition", p.id, "offset", raw.Offset, "attempts", state.attempts, "error_type", fmt.Sprintf("%T", err))
			return false
		}
		state.reason = reason
	}
	dlq := deadLetter(source, c.group, state.reason, state.attempts, replay)
	pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := c.publish(pubCtx, dlq); err != nil {
		state.until = time.Now().Add(5 * time.Second)
		*pending = state
		count("dlq_error")
		c.logger.Error("kafka DLQ unavailable", "group", c.group, "topic", p.topic, "partition", p.id, "offset", raw.Offset, "error_type", fmt.Sprintf("%T", err))
		return false
	}
	*pending = retry{}
	count("dead_letter")
	c.logger.Error("kafka record quarantined", "group", c.group, "topic", source.Topic, "partition", source.Partition, "offset", source.Offset, "reason", state.reason, "attempts", state.attempts, "replay", replay, "dlq_partition", dlq.Partition, "dlq_offset", dlq.Offset)
	return true
}

func recordBatchConsumeSpans(ctx context.Context, records []Record, polledAt, startedAt, endedAt time.Time) {
	pollToHandlerUs := startedAt.Sub(polledAt).Microseconds()
	batchSize := len(records)
	tracer := obs.Tracer("kafka-consumer")
	for _, rec := range records {
		recCtx := ctx
		if traceID := rec.Headers[TraceIDHeaderKey]; traceID != "" {
			recCtx = obs.WithTraceID(recCtx, traceID)
		}
		if tp := rec.Headers[TraceparentHeaderKey]; tp != "" {
			recCtx = obs.ExtractTraceparent(recCtx, tp)
		}
		_, span := tracer.Start(recCtx, "kafka.consume "+rec.Topic,
			trace.WithTimestamp(startedAt), trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(
				attribute.Int64("im.kafka.poll_to_handler_us", pollToHandlerUs),
				attribute.Int("im.kafka.batch_size", batchSize),
				attribute.String("messaging.destination.name", rec.Topic),
				attribute.Int("messaging.kafka.partition", int(rec.Partition)),
				attribute.Int64("messaging.kafka.offset", rec.Offset)))
		span.End(trace.WithTimestamp(endedAt))
	}
}

func handle(ctx context.Context, handler HandlerFunc, rec Record, polledAt time.Time) error {
	if traceID := rec.Headers[TraceIDHeaderKey]; traceID != "" {
		ctx = obs.WithTraceID(ctx, traceID)
	}
	if tp := rec.Headers[TraceparentHeaderKey]; tp != "" {
		ctx = obs.ExtractTraceparent(ctx, tp)
	}
	startedAt := time.Now()
	ctx, span := obs.Tracer("kafka-consumer").Start(ctx, "kafka.consume "+rec.Topic,
		trace.WithTimestamp(startedAt), trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(
			attribute.Int64("im.kafka.poll_to_handler_us", startedAt.Sub(polledAt).Microseconds()),
			attribute.String("messaging.destination.name", rec.Topic),
			attribute.Int("messaging.kafka.partition", int(rec.Partition)),
			attribute.Int64("messaging.kafka.offset", rec.Offset)))
	defer span.End()
	err := handler(ctx, rec)
	if err != nil {
		span.SetStatus(codes.Error, "handler failed")
	}
	return err
}

// Close closes the client without committing unresolved offsets.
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
