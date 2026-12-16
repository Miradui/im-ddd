package kafka

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestConsumerFailurePolicy(t *testing.T) {
	for _, tc := range []struct {
		cause    error
		attempts int
		reason   string
	}{
		{fmt.Errorf("wrapped: %w", ErrInvalidEnvelope), 1, "invalid_envelope"},
		{ErrInvalidEvent, 1, "invalid_event"}, {ErrInvalidPayload, 1, "invalid_payload"},
		{errors.New("private error"), 4, "exhausted"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			var logs bytes.Buffer
			c := &ConsumerGroup{logger: slog.New(slog.NewTextHandler(&logs, nil)), group: "cg", retries: make(map[partition]retry), backoff: make([]time.Duration, 3)}
			calls, pubs := 0, 0
			c.publish = func(_ context.Context, r *kgo.Record) error {
				pubs++
				f, err := InspectDeadLetter(r, "cg")
				if err != nil || f.Reason != tc.reason || f.Attempts != tc.attempts || f.Offset != 10 || string(r.Value) != "private value" {
					t.Fatal(f, err)
				}
				if pubs == 1 {
					return errors.New("private failure")
				}
				return nil
			}
			raw := &kgo.Record{Topic: "events", Offset: 10, Value: []byte("private value")}
			fail := func(context.Context, Record) error { calls++; return tc.cause }
			var pending retry
			for range tc.attempts {
				if c.process(t.Context(), raw, &pending, time.Now(), fail) {
					t.Fatal("committable before DLQ ack")
				}
			}
			if !c.process(t.Context(), raw, &pending, time.Now(), fail) || calls != tc.attempts || pubs != 2 || pending != (retry{}) {
				t.Fatal(calls, pubs, pending)
			}
			if strings.Contains(logs.String(), "private") {
				t.Fatal("sensitive logs")
			}
		})
	}
}

func TestConsumerCancelAndInvalidReplay(t *testing.T) {
	c := &ConsumerGroup{logger: slog.Default(), group: "cg", inbox: ReplayTopic("cg"), retries: make(map[partition]retry)}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if c.process(ctx, &kgo.Record{Topic: "events"}, &retry{}, time.Now(), func(context.Context, Record) error { cancel(); return ErrInvalidEvent }) {
		t.Fatal("acknowledged interruption")
	}
	c.publish = func(_ context.Context, r *kgo.Record) error {
		if r.Topic != c.inbox+".dlq" {
			t.Fatal(r.Topic)
		}
		return nil
	}
	if !c.process(t.Context(), &kgo.Record{Topic: c.inbox}, &retry{}, time.Now(), func(context.Context, Record) error { t.Fatal("invalid replay reached handler"); return nil }) {
		t.Fatal("bad replay not quarantined")
	}
}

func fragment(topic string, id int32, offsets ...int64) kgo.Fetch {
	p := kgo.FetchPartition{Partition: id}
	for _, offset := range offsets {
		p.Records = append(p.Records, &kgo.Record{Topic: topic, Partition: id, Offset: offset})
	}
	return kgo.Fetch{Topics: []kgo.FetchTopic{{Topic: topic, Partitions: []kgo.FetchPartition{p}}}}
}

func TestConsumerPartitionWorkers(t *testing.T) {
	fs := kgo.Fetches{fragment("a", 0, 1), fragment("b", 0, 2), fragment("a", 0, 3, 4), fragment("a", 1, 5)}
	for _, workers := range []int{0, 1, 2, 10} {
		t.Run(fmt.Sprint(workers), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := &ConsumerGroup{partitionWorkers: workers, batchWindow: 20 * time.Second}
				calls := make(chan Record, fs.NumRecords())
				gate := make(chan struct{})
				done := make(chan map[partition]*partitionBatch, 1)
				go func() {
					done <- c.handleBatch(t.Context(), fs, time.Now(), func(_ context.Context, r Record) error {
						calls <- r
						<-gate
						return nil
					})
				}()
				synctest.Wait()
				if want := min(3, max(1, workers)); len(calls) != want || len(done) != 0 {
					t.Errorf("got %d active, want %d; early completion: %t", len(calls), want, len(done) != 0)
				}
				close(gate)
				parts := <-done
				close(calls)
				var all, first []int64
				for r := range calls {
					all = append(all, r.Offset)
					if r.Topic == "a" && r.Partition == 0 {
						first = append(first, r.Offset)
					}
				}
				if workers <= 1 && !slices.Equal(all, []int64{1, 2, 3, 4, 5}) {
					t.Fatalf("serial order changed: %v", all)
				}
				if len(parts) != 3 || len(all) != 5 || !slices.Equal(first, []int64{1, 3, 4}) || parts[partition{"a", 0}].last.Offset != 4 {
					t.Fatalf("incorrect partition grouping or order: %v", all)
				}
			})
		})
	}
}

func TestConsumerPartitionFailurePrefix(t *testing.T) {
	c := &ConsumerGroup{logger: slog.Default(), group: "cg", topics: []string{"a"}, inbox: ReplayTopic("cg"),
		partitionWorkers: 3, batchWindow: 20 * time.Second, backoff: []time.Duration{time.Second}}
	replayed, err := ReplayRecord(deadLetter(&kgo.Record{Topic: "a", Offset: 8}, c.group, "invalid_event", 1, false), c.group)
	if err != nil {
		t.Fatal(err)
	}
	replayed.Offset = 41
	fs := kgo.Fetches{fragment("a", 0, 7, 8, 9), fragment("a", 1, 1, 2), fragment(c.inbox, 0, 41), fragment("a", 0, 10)}
	fs[2].Topics[0].Partitions[0].Records[0] = replayed
	c.publish = func(_ context.Context, dlq *kgo.Record) error {
		f, err := InspectDeadLetter(dlq, c.group)
		if err != nil || !f.Replay || f.Offset != 8 {
			t.Errorf("bad replay quarantine: %+v, %v", f, err)
		}
		return errors.New("DLQ unavailable")
	}
	parts := c.handleBatch(t.Context(), fs, time.Now(), func(_ context.Context, r Record) error {
		switch {
		case r.Replayed:
			return ErrInvalidEvent
		case r.Offset == 8:
			return errors.New("transient")
		case r.Offset > 8:
			t.Error("processed past failure", r.Offset)
		}
		return nil
	})
	if b := parts[partition{"a", 0}]; b.last.Offset != 7 || b.rewind.Offset != 8 || !b.pause || b.pending.attempts != 1 || b.pending.reason != "" {
		t.Fatalf("bad prefix: %+v", b)
	}
	if b := parts[partition{"a", 1}]; b.last.Offset != 2 || b.rewind != nil || b.pause {
		t.Fatalf("healthy partition blocked: %+v", b)
	}
	if b := parts[partition{c.inbox, 0}]; b.last != nil || b.rewind != replayed || !b.pause || b.pending.offset != 41 || b.pending.reason != "invalid_event" {
		t.Fatalf("did not rewind physical inbox: %+v", b)
	}
}

func TestConsumerPartitionBatchWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &ConsumerGroup{partitionWorkers: 2, batchWindow: time.Second}
		fs := kgo.Fetches{fragment("a", 0, 0, 1), fragment("a", 1, 0, 1), fragment("a", 2, 0, 1)}
		parts := c.handleBatch(t.Context(), fs, time.Now(), func(ctx context.Context, r Record) error {
			if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) != 20*time.Second || r.Offset != 0 {
				t.Errorf("incorrect handler deadline or offset: %v, %d", deadline, r.Offset)
			}
			time.Sleep(2 * time.Second)
			return ctx.Err()
		})
		var started int
		for p, b := range parts {
			var next int64
			if b.last != nil {
				started++
				next = 1
			}
			if b.pause || b.rewind == nil || b.rewind.Offset != next {
				t.Errorf("partition %v: expected unpaused rewind to %d, got %+v", p, next, b)
			}
		}
		if len(parts) != 3 || started != 2 {
			t.Fatalf("unexpected batch progress: %d of %d", started, len(parts))
		}
	})
}

func TestConsumerPartitionCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &ConsumerGroup{partitionWorkers: 2, batchWindow: 20 * time.Second}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		fs := kgo.Fetches{fragment("a", 0, 0, 1), fragment("a", 1, 0, 1)}
		done := make(chan map[partition]*partitionBatch, 1)
		go func() {
			done <- c.handleBatch(ctx, fs, time.Now(), func(ctx context.Context, r Record) error {
				if r.Offset != 0 {
					t.Error("started suffix during shutdown")
				}
				<-ctx.Done()
				if r.Partition == 0 {
					return nil // A durable success may race with cancellation.
				}
				return ErrInvalidEvent
			})
		}()
		synctest.Wait()
		cancel()
		parts := <-done
		if a, b := parts[partition{"a", 0}], parts[partition{"a", 1}]; a.last == nil || a.last.Offset != 0 || b.last != nil || b.pending != (retry{}) {
			t.Fatalf("bad shutdown prefixes: %+v, %+v", a, b)
		}
	})
}

func TestConsumerPollToHandlerSpan(t *testing.T) {
	prev := otel.GetTracerProvider()
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		otel.SetTracerProvider(prev)
		_ = tp.Shutdown(context.Background())
	})
	synctest.Test(t, func(t *testing.T) {
		c := &ConsumerGroup{partitionWorkers: 2, batchWindow: 20 * time.Second}
		fs := kgo.Fetches{fragment("events", 0, 0), fragment("events", 0, 1)}
		polledAt := time.Now().Add(-1234 * time.Microsecond)
		c.handleBatch(t.Context(), fs, polledAt, func(_ context.Context, _ Record) error {
			time.Sleep(3 * time.Millisecond)
			return nil
		})
		spans := recorder.Ended()
		if len(spans) != 2 {
			t.Fatal("expected two handler spans", len(spans))
		}
		for i, span := range spans {
			want := int64(1234 + 3000*i)
			if span.Name() != "kafka.consume events" || span.StartTime().Sub(polledAt).Microseconds() != want ||
				!slices.Contains(span.Attributes(), attribute.Int64("im.kafka.poll_to_handler_us", want)) {
				t.Fatalf("span %d: expected poll delay %d us, got %v", i, want, span.Attributes())
			}
		}
	})
}

func TestConsumerBatchHandlerPrefixFallbackAndSpans(t *testing.T) {
	prev := otel.GetTracerProvider()
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		otel.SetTracerProvider(prev)
		_ = tp.Shutdown(context.Background())
	})

	var batchCalls int
	var singleOffsets []int64
	c := &ConsumerGroup{
		logger:           slog.Default(),
		group:            "cg-batch",
		partitionWorkers: 2,
		batchWindow:      20 * time.Second,
		retries:          make(map[partition]retry),
		backoff:          []time.Duration{time.Second},
	}
	fs := kgo.Fetches{fragment("events", 0, 10, 11, 12, 13, 14)}
	polledAt := time.Now().Add(-2 * time.Millisecond)
	parts := c.handleBatchWith(t.Context(), fs, polledAt, func(_ context.Context, recs []Record) int {
		batchCalls++
		// First call consumes prefix [10, 11] (stopping before 12); second call consumes [13, 14].
		if recs[0].Offset == 10 {
			return 2
		}
		if recs[0].Offset == 12 {
			return 0
		}
		return len(recs)
	}, func(_ context.Context, rec Record) error {
		singleOffsets = append(singleOffsets, rec.Offset)
		return nil
	})

	pb := parts[partition{"events", 0}]
	if pb == nil || pb.last == nil || pb.last.Offset != 14 || pb.rewind != nil {
		t.Fatalf("expected full partition offset 14 committed, got %+v", pb)
	}
	if batchCalls != 3 {
		t.Fatalf("expected 3 batch handler invocations, got %d", batchCalls)
	}
	if !slices.Equal(singleOffsets, []int64{12}) {
		t.Fatalf("expected only offset 12 to fall back to single handler, got %v", singleOffsets)
	}
	spans := recorder.Ended()
	if len(spans) != 5 {
		t.Fatalf("expected 5 consumer spans (4 batched + 1 single), got %d", len(spans))
	}
}

