package kafka

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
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
			for range tc.attempts {
				if c.process(t.Context(), raw, fail) {
					t.Fatal("committable before DLQ ack")
				}
			}
			if !c.process(t.Context(), raw, fail) || calls != tc.attempts || pubs != 2 || len(c.retries) != 0 {
				t.Fatal(calls, pubs, c.retries)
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
	if c.process(ctx, &kgo.Record{Topic: "events"}, func(context.Context, Record) error { cancel(); return ErrInvalidEvent }) {
		t.Fatal("acknowledged interruption")
	}
	c.publish = func(_ context.Context, r *kgo.Record) error {
		if r.Topic != c.inbox+".dlq" {
			t.Fatal(r.Topic)
		}
		return nil
	}
	if !c.process(t.Context(), &kgo.Record{Topic: c.inbox}, func(context.Context, Record) error { t.Fatal("invalid replay reached handler"); return nil }) {
		t.Fatal("bad replay not quarantined")
	}
}
