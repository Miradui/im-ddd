//go:build integration

package kafka

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/hxf/im-ddd/pkg/config"
)

func testBroker(t *testing.T) string {
	t.Helper()
	broker := os.Getenv("M5_KAFKA_BROKER")
	if broker == "" {
		t.Skip("set M5_KAFKA_BROKER to use a disposable Kafka cluster")
	}
	return broker
}

// Run against disposable Compose Kafka (auto-create, at least two partitions).
func TestKafkaRecovery(t *testing.T) {
	broker := testBroker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	topic := "m57-" + uuid.NewString()
	group := "cg-" + topic
	cfg := config.KafkaConfig{Brokers: []string{broker}, ConsumerGroup: group, Topics: []string{topic}, EnableReplay: true}
	producer, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.AllowAutoTopicCreation(), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	write := func(p int32, value string) {
		t.Helper()
		r := &kgo.Record{Topic: topic, Partition: p, Value: []byte(value), Key: []byte("key"), Headers: []kgo.RecordHeader{{Key: TraceIDHeaderKey, Value: []byte("trace")}}}
		if err := producer.ProduceSync(ctx, r).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	write(0, "ok")
	write(0, "bad")
	write(0, "transient")
	write(0, "tail")
	start := func(h HandlerFunc, init func(*ConsumerGroup)) (*ConsumerGroup, func()) {
		t.Helper()
		c, err := NewConsumerGroup(cfg, slog.Default(), kgo.FetchMaxWait(100*time.Millisecond))
		if err != nil {
			t.Fatal(err)
		}
		c.backoff = []time.Duration{100 * time.Millisecond, 200 * time.Millisecond}
		if init != nil {
			init(c)
		}
		child, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- c.Run(child, h) }()
		closeGroup := sync.OnceFunc(func() {
			stop()
			if err := <-done; err != nil {
				t.Error(err)
			}
			c.Close()
		})
		t.Cleanup(closeGroup)
		return c, closeGroup
	}
	wait := func(c *ConsumerGroup, name string, p int32, offset int64) {
		t.Helper()
		for c.client.CommittedOffsets()[name][p].Offset != offset {
			select {
			case <-ctx.Done():
				t.Fatalf("expected %s:%d at %d, got %v", name, p, offset, c.client.CommittedOffsets())
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	var first []string
	failed := make(chan struct{}, 1)
	c, stop := start(func(_ context.Context, r Record) error {
		first = append(first, string(r.Value))
		if string(r.Value) == "bad" {
			return ErrInvalidPayload
		}
		return nil
	}, func(c *ConsumerGroup) {
		c.publish = func(context.Context, *kgo.Record) error {
			select {
			case failed <- struct{}{}:
			default:
			}
			return errors.New("injected DLQ failure")
		}
	})
	select {
	case <-failed:
	case <-ctx.Done():
		t.Fatal("did not attempt quarantine")
	}
	write(1, "healthy")
	wait(c, topic, 1, 1)
	wait(c, topic, 0, 1)
	stop()
	if !slices.Equal(first, []string{"ok", "bad", "healthy"}) {
		t.Fatal(first)
	}

	var second []string
	var replayed []Record
	var transient int
	ack := make(chan *kgo.Record, 1)
	c, stop = start(func(_ context.Context, r Record) error {
		if r.Replayed {
			replayed = append(replayed, r)
			return nil
		}
		second = append(second, string(r.Value))
		switch string(r.Value) {
		case "bad":
			return errors.New("unavailable")
		case "transient":
			transient++
			if transient == 1 {
				return errors.New("retry")
			}
		}
		return nil
	}, func(c *ConsumerGroup) {
		publish := c.publish
		c.publish = func(ctx context.Context, r *kgo.Record) error {
			if err := publish(ctx, r); err != nil {
				return err
			}
			select {
			case ack <- r:
			default:
				t.Error("duplicate DLQ write")
			}
			return nil
		}
	})
	wait(c, topic, 0, 4)
	var written *kgo.Record
	select {
	case written = <-ack:
	case <-ctx.Done():
		t.Fatal("missing DLQ ack")
	}
	reader, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic + ".dlq": {written.Partition: kgo.NewOffset().At(written.Offset)}}))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	batch := reader.PollRecords(ctx, 1)
	if batch.Err() != nil || batch.NumRecords() != 1 {
		t.Fatal("missing DLQ record", batch.Err())
	}
	dlq := batch.Records()[0]
	f, err := InspectDeadLetter(dlq, group)
	if err != nil || f.Attempts != 3 || f.Reason != "exhausted" || f.Offset != 1 || f.Partition != 0 || f.Topic != topic {
		t.Fatal(f, err)
	}
	for range 2 {
		r, err := ReplayRecord(dlq, group)
		if err != nil {
			t.Fatal(err)
		}
		r.Partition = 1
		if err := producer.ProduceSync(ctx, r).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	wait(c, ReplayTopic(group), 1, 2)
	stop()
	if !slices.Equal(second, []string{"bad", "bad", "bad", "transient", "transient", "tail"}) || len(replayed) != 2 {
		t.Fatal(second, replayed)
	}
	for _, r := range replayed {
		if r.Topic != topic || r.Offset != 1 || r.Partition != 0 || string(r.Value) != "bad" || string(r.Key) != "key" || r.Headers[TraceIDHeaderKey] != "trace" {
			t.Fatal("incorrect replay identity")
		}
	}
}

func TestKafkaPartitionWorkers(t *testing.T) {
	broker := testBroker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	topic := "m62-" + uuid.NewString()
	producer, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.AllowAutoTopicCreation(), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	var records []*kgo.Record
	for p := range int32(2) {
		for range 3 {
			records = append(records, &kgo.Record{Topic: topic, Partition: p, Value: []byte("event")})
		}
	}
	if err := producer.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	c, err := NewConsumerGroup(config.KafkaConfig{
		Brokers: []string{broker}, ConsumerGroup: "cg-" + topic, Topics: []string{topic}, PartitionWorkers: 2,
	}, nil, kgo.FetchMaxWait(100*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	defer c.client.AllowRebalance()
	c.backoff = []time.Duration{100 * time.Millisecond}

	// Keep the rebalance barrier across polls to force multiple fragments per
	// partition in one batch, regardless of how the broker groups responses.
	var batch kgo.Fetches
	for batch.NumRecords() < len(records) {
		fs := c.client.PollRecords(ctx, 1)
		if err := fs.Err(); err != nil {
			t.Fatal(err)
		}
		batch = append(batch, fs...)
	}
	entered := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
	c.processBatch(ctx, batch, time.Now(), func(ctx context.Context, r Record) error {
		if r.Offset == 0 {
			close(entered[r.Partition])
			select {
			case <-entered[1-r.Partition]:
			case <-ctx.Done():
				t.Error("partition handlers did not overlap")
				return ctx.Err()
			}
		}
		if r.Partition == 0 {
			if r.Offset == 1 {
				return errors.New("transient failure")
			}
			if r.Offset > 1 {
				t.Error("handled unresolved suffix")
			}
		}
		return nil
	})
	if got := c.client.CommittedOffsets()[topic]; got[0].Offset != 1 || got[1].Offset != 3 {
		t.Fatal("wrong committed prefixes", got)
	}
	if got := c.client.PauseFetchPartitions(nil)[topic]; !slices.Equal(got, []int32{0}) {
		t.Fatal("wrong paused partitions", got)
	}
	c.client.AllowRebalance()

	var next atomic.Int64
	if err := c.Run(ctx, func(_ context.Context, r Record) error {
		if r.Partition != 0 || r.Offset != next.Add(1) || r.FinalAttempt != (r.Offset == 1) {
			t.Errorf("unexpected retry: partition=%d offset=%d final=%t", r.Partition, r.Offset, r.FinalAttempt)
		}
		if r.Offset == 2 {
			cancel()
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got := c.client.CommittedOffsets()[topic]; next.Load() != 2 || got[0].Offset != 3 || got[1].Offset != 3 {
		t.Fatalf("incomplete recovery: %v (%d calls)", got, next.Load())
	}
}

// Cancel after the produce request was written, before the response is read.
type cancelProduce struct {
	cancel context.CancelFunc
	wrote  atomic.Bool
}

func (h *cancelProduce) OnBrokerWrite(_ kgo.BrokerMetadata, key int16, n int, _, _ time.Duration, err error) {
	if key == 0 && err == nil && n > 0 {
		h.wrote.Store(true)
		h.cancel()
	}
}

func TestKafkaCancelInFlight(t *testing.T) {
	broker := testBroker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	h := &cancelProduce{cancel: cancel}
	topic := "m57-" + uuid.NewString()
	c, err := NewConsumerGroup(config.KafkaConfig{Brokers: []string{broker}, ConsumerGroup: "cg-" + topic, Topics: []string{topic}}, nil, kgo.WithHooks(h))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.client.OptValue(kgo.AllowIdempotentProduceCancellation) != true {
		t.Fatal("in-flight cancellation disabled")
	}
	done := make(chan error, 1)
	go func() { done <- c.publish(ctx, &kgo.Record{Topic: topic + ".dlq", Value: []byte("test")}) }()
	<-ctx.Done()
	if !h.wrote.Load() {
		t.Fatal("produce never reached broker")
	}
	select {
	case err := <-done:
		// ACK can win the cancellation race. Never infer non-delivery from a timeout.
		t.Logf("publish completed after cancellation: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("publish held consumer after cancellation")
	}
}

func TestKafkaLargeRecordAndRebalance(t *testing.T) {
	for _, tc := range []struct {
		name    string
		workers int
	}{{"serial", 1}, {"parallel", 2}} {
		t.Run(tc.name, func(t *testing.T) { testLargeRecordAndRebalance(t, tc.workers) })
	}
}

func testLargeRecordAndRebalance(t *testing.T, workers int) {
	broker := testBroker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	topic := "m57-" + uuid.NewString()
	cfg := config.KafkaConfig{Brokers: []string{broker}, ConsumerGroup: "cg-" + topic, Topics: []string{topic}, PartitionWorkers: workers}
	producer, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.AllowAutoTopicCreation(), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	// Only two populated partitions: the second member cannot be assigned
	// exclusively empty partitions even if the broker defaults to six.
	create := kmsg.NewCreateTopicsRequest()
	create.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: topic, NumPartitions: 2, ReplicationFactor: -1}}
	created, err := create.RequestWith(ctx, producer)
	if err != nil {
		t.Fatal(err)
	}
	if len(created.Topics) != 1 || created.Topics[0].ErrorCode != 0 {
		t.Fatalf("create two-partition topic: %+v", created.Topics)
	}
	const size = 999900
	const count = 12
	if err := producer.ProduceSync(ctx,
		&kgo.Record{Topic: topic, Partition: 0, Value: bytes.Repeat([]byte{0xff}, size)},
		&kgo.Record{Topic: topic, Partition: 1, Value: []byte("prefix")},
	).FirstErr(); err != nil {
		t.Fatal(err)
	}
	entered, blocked, joined := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var ready, waitForBalance, assigned sync.Once
	var moved int32
	var next [2]atomic.Int64
	var resumed [2]atomic.Bool
	var bigAck atomic.Bool
	consume := func(ctx context.Context, r Record) error {
		if n := next[r.Partition].Add(1) - 1; n != r.Offset {
			t.Errorf("partition %d: expected %d, got %d", r.Partition, n, r.Offset)
		}
		if len(r.Value) == size {
			return ErrInvalidPayload
		}
		return nil
	}
	start := func(first bool) *ConsumerGroup {
		opts := []kgo.Opt{kgo.HeartbeatInterval(250 * time.Millisecond), kgo.FetchMaxWait(100 * time.Millisecond)}
		if first {
			opts = append(opts, kgo.OnPartitionsCallbackBlocked(func(context.Context, *kgo.Client) { waitForBalance.Do(func() { close(blocked) }) }))
		} else {
			opts = append(opts, kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, parts map[string][]int32) {
				if len(parts[topic]) > 0 {
					assigned.Do(func() {
						moved = parts[topic][0]
						close(joined)
					})
				}
			}))
		}
		c, err := NewConsumerGroup(cfg, nil, opts...)
		if err != nil {
			t.Fatal(err)
		}
		c.batchWindow = 10 * time.Millisecond
		publish := c.publish
		c.publish = func(ctx context.Context, r *kgo.Record) error {
			if err := publish(ctx, r); err != nil {
				return err
			}
			if len(r.Value) == size && r.Topic == topic+".dlq" {
				bigAck.Store(true)
			}
			return nil
		}
		done := make(chan error, 1)
		go func() {
			done <- c.Run(ctx, func(ctx context.Context, r Record) error {
				if first && r.Offset == 1 {
					ready.Do(func() {
						close(entered)
						select {
						case <-blocked:
						case <-ctx.Done():
						}
					})
					// A cooperative rebalance can poll again before revocation.
					// Keep the suffix pending until B actually owns a partition.
					select {
					case <-joined:
					default:
						return errors.New("hold suffix for handoff")
					}
				}
				if !first && r.Offset == 1 {
					resumed[r.Partition].Store(true)
				}
				return consume(ctx, r)
			})
		}()
		t.Cleanup(func() {
			cancel()
			if err := <-done; err != nil {
				t.Error(err)
			}
			c.Close()
		})
		return c
	}
	a := start(true)
	// Establish a nonzero committed prefix on both partitions before the
	// rebalance. All remaining records are already in Kafka when B joins.
	for {
		committed := a.client.CommittedOffsets()[topic]
		if committed[0].Offset == 1 && committed[1].Offset == 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("missing initial commits: %v", committed)
		case <-time.After(30 * time.Millisecond):
		}
	}
	var tail []*kgo.Record
	for p := range int32(2) {
		for range count - 1 {
			tail = append(tail, &kgo.Record{Topic: topic, Partition: p, Value: []byte("tail")})
		}
	}
	if err := producer.ProduceSync(ctx, tail...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("first consumer never polled")
	}
	b := start(false)
	select {
	case <-joined:
	case <-ctx.Done():
		t.Fatal("second consumer did not join")
	}
	for {
		ac, bc := a.client.CommittedOffsets()[topic], b.client.CommittedOffsets()[topic]
		if ac[1-moved].Offset == count && bc[moved].Offset == count {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("incomplete suffix: %v %v", ac, bc)
		case <-time.After(30 * time.Millisecond):
		}
	}
	if !resumed[moved].Load() {
		t.Fatalf("second member did not resume partition %d at offset 1", moved)
	}
	if !bigAck.Load() || next[0].Load() != count || next[1].Load() != count {
		t.Fatal("large DLQ write or suffix lost")
	}
}
