package ddd_test

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
)

type sampleAggregate struct {
	ddd.AggregateRoot
	id string
}

type sampleEvent struct {
	ddd.BaseEvent
	detail string
}

func TestAggregateRootEvents(t *testing.T) {
	agg := &sampleAggregate{id: "agg-1"}
	if agg.HasEvents() {
		t.Fatal("expected new aggregate to have no events")
	}
	if got := agg.PullEvents(); got != nil {
		t.Fatalf("expected nil pulled events, got %v", got)
	}

	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	ev1 := sampleEvent{BaseEvent: ddd.NewBaseEvent("ev-1", "sample.created.v1", agg.id, now), detail: "first"}
	ev2 := sampleEvent{BaseEvent: ddd.NewBaseEvent("ev-2", "sample.updated.v1", agg.id, now.Add(time.Second)), detail: "second"}

	agg.RecordEvent(nil) // should be ignored
	agg.RecordEvent(ev1)
	agg.RecordEvent(ev2)

	if !agg.HasEvents() {
		t.Fatal("expected aggregate to have events")
	}

	peeked := agg.PeekEvents()
	if len(peeked) != 2 {
		t.Fatalf("expected 2 peeked events, got %d", len(peeked))
	}
	// Mutating the peeked slice must not corrupt internal state.
	peeked[0] = nil

	pulled := agg.PullEvents()
	if len(pulled) != 2 {
		t.Fatalf("expected 2 pulled events, got %d", len(pulled))
	}
	if pulled[0].EventID() != "ev-1" || pulled[0].EventType() != "sample.created.v1" || pulled[0].AggregateID() != "agg-1" {
		t.Fatalf("unexpected first event: %+v", pulled[0])
	}
	if pulled[1].EventID() != "ev-2" || !pulled[1].OccurredAt().Equal(now.Add(time.Second)) {
		t.Fatalf("unexpected second event: %+v", pulled[1])
	}

	if agg.HasEvents() {
		t.Fatal("expected buffer to be cleared after PullEvents")
	}
	if again := agg.PullEvents(); again != nil {
		t.Fatalf("expected nil on second PullEvents, got %v", again)
	}
}

func TestClocks(t *testing.T) {
	var sys ddd.Clock = ddd.SystemClock{}
	before := time.Now().UTC().Add(-time.Second)
	got := sys.Now()
	after := time.Now().UTC().Add(time.Second)
	if got.Before(before) || got.After(after) {
		t.Fatalf("SystemClock.Now() = %v out of range [%v, %v]", got, before, after)
	}
	if got.Location() != time.UTC {
		t.Fatalf("expected UTC location, got %v", got.Location())
	}

	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.FixedZone("CST", 8*3600))
	fixed := ddd.NewFixedClock(base)
	if !fixed.Now().Equal(base) || fixed.Now().Location() != time.UTC {
		t.Fatalf("unexpected initial fixed time: %v", fixed.Now())
	}

	advanced := fixed.Advance(5 * time.Minute)
	if !advanced.Equal(base.Add(5 * time.Minute)) {
		t.Fatalf("unexpected advanced time: %v", advanced)
	}

	next := base.Add(time.Hour)
	fixed.Set(next)
	if !fixed.Now().Equal(next) {
		t.Fatalf("unexpected set time: %v", fixed.Now())
	}

	// Verify concurrent reads/writes are race-free.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				_ = fixed.Now()
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				fixed.Advance(time.Millisecond)
			}
		}()
	}
	wg.Wait()
}

func TestDomainError(t *testing.T) {
	sentinel := ddd.NewError("CONFLICT", "resource conflict")
	cause := errors.New("unique constraint violation")

	wrapped := sentinel.WithMessage("duplicate key").WithCause(cause)

	// Immutability check on sentinel
	if sentinel.Message != "resource conflict" || sentinel.Err != nil {
		t.Fatalf("sentinel was mutated: %+v", sentinel)
	}

	if !errors.Is(wrapped, sentinel) {
		t.Fatal("expected errors.Is(wrapped, sentinel) to be true")
	}
	if !errors.Is(wrapped, cause) {
		t.Fatal("expected errors.Is(wrapped, cause) to be true")
	}

	// Double-wrapped via fmt.Errorf
	outer := fmt.Errorf("operation failed: %w", wrapped)
	if !errors.Is(outer, sentinel) {
		t.Fatal("expected errors.Is(outer, sentinel) to be true")
	}
	if !errors.Is(outer, cause) {
		t.Fatal("expected errors.Is(outer, cause) to be true")
	}
	if code := ddd.ErrorCode(outer); code != "CONFLICT" {
		t.Fatalf("expected ErrorCode CONFLICT, got %q", code)
	}

	other := ddd.NewError("NOT_FOUND", "missing")
	if errors.Is(wrapped, other) {
		t.Fatal("expected different codes not to match")
	}

	directWrap := ddd.WrapError("INVALID_INPUT", "bad payload", cause)
	if directWrap.Error() != "INVALID_INPUT: bad payload: unique constraint violation" {
		t.Fatalf("unexpected Error() string: %q", directWrap.Error())
	}
	if ddd.ErrorCode(cause) != "" {
		t.Fatalf("expected empty code for plain error, got %q", ddd.ErrorCode(cause))
	}
}
