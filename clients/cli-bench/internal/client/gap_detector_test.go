package client

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
)

func makeTestMsg(convID string, seq uint64) SyncedMessage {
	return SyncedMessage{
		MsgID:          1000 + seq,
		MsgIDStr:       fmt.Sprintf("%d", 1000+seq),
		ConversationID: convID,
		Seq:            seq,
		Text:           fmt.Sprintf("msg-%d", seq),
	}
}

func TestGapDetector_InOrderNoPull(t *testing.T) {
	pullCalled := false
	gd := NewGapDetector("c2c:1_2", 0, func(_ context.Context, _ string, _, _ uint64) ([]SyncedMessage, error) {
		pullCalled = true
		return nil, nil
	})

	ctx := context.Background()
	for seq := uint64(1); seq <= 5; seq++ {
		emitted, pulled, err := gd.OnPush(ctx, makeTestMsg("c2c:1_2", seq))
		if err != nil {
			t.Fatalf("seq=%d unexpected error: %v", seq, err)
		}
		if pulled {
			t.Fatalf("seq=%d should not trigger pull", seq)
		}
		if len(emitted) != 1 || emitted[0].Seq != seq {
			t.Fatalf("seq=%d unexpected emitted: %+v", seq, emitted)
		}
	}

	if pullCalled {
		t.Fatalf("expected pullFunc not to be called for in-order stream")
	}
	if got := gd.LocalSeq(); got != 5 {
		t.Fatalf("LocalSeq=%d want 5", got)
	}
	wantSeqs := []uint64{1, 2, 3, 4, 5}
	if got := gd.CommittedSeqs(); !reflect.DeepEqual(got, wantSeqs) {
		t.Fatalf("CommittedSeqs=%v want %v", got, wantSeqs)
	}
}

func TestGapDetector_DuplicateAndStaleIgnored(t *testing.T) {
	gd := NewGapDetector("c2c:1_2", 0, func(_ context.Context, _ string, _, _ uint64) ([]SyncedMessage, error) {
		t.Fatalf("pullFunc must not be called for duplicates")
		return nil, nil
	})
	ctx := context.Background()

	_, _, _ = gd.OnPush(ctx, makeTestMsg("c2c:1_2", 1))
	_, _, _ = gd.OnPush(ctx, makeTestMsg("c2c:1_2", 2))

	for _, dupSeq := range []uint64{1, 2, 1} {
		emitted, pulled, err := gd.OnPush(ctx, makeTestMsg("c2c:1_2", dupSeq))
		if err != nil || pulled || len(emitted) != 0 {
			t.Fatalf("duplicate seq=%d expected no-op, got emitted=%v pulled=%v err=%v", dupSeq, emitted, pulled, err)
		}
	}
	if got := gd.CommittedSeqs(); !reflect.DeepEqual(got, []uint64{1, 2}) {
		t.Fatalf("CommittedSeqs=%v want [1 2]", got)
	}
}

func TestGapDetector_SingleHoleAutoPull(t *testing.T) {
	const convID = "c2c:10_20"
	store := map[uint64]SyncedMessage{
		1: makeTestMsg(convID, 1),
		2: makeTestMsg(convID, 2),
		3: makeTestMsg(convID, 3),
	}

	gd := NewGapDetector(convID, 0, func(_ context.Context, id string, from, to uint64) ([]SyncedMessage, error) {
		if id != convID {
			return nil, fmt.Errorf("unexpected convID %q", id)
		}
		var res []SyncedMessage
		for s := from; s <= to; s++ {
			if m, ok := store[s]; ok {
				res = append(res, m)
			}
		}
		return res, nil
	})

	ctx := context.Background()
	// Receive seq 1
	emitted, pulled, err := gd.OnPush(ctx, store[1])
	if err != nil || pulled || len(emitted) != 1 || emitted[0].Seq != 1 {
		t.Fatalf("seq 1 failed: emitted=%v pulled=%v err=%v", emitted, pulled, err)
	}

	// Drop seq 2; receive seq 3 -> triggers pull [2..2] and emits [2, 3]
	emitted, pulled, err = gd.OnPush(ctx, store[3])
	if err != nil {
		t.Fatalf("seq 3 unexpected error: %v", err)
	}
	if !pulled {
		t.Fatalf("expected gap pull to be triggered on seq 3")
	}
	if len(emitted) != 2 || emitted[0].Seq != 2 || emitted[1].Seq != 3 {
		t.Fatalf("expected emitted [2, 3], got %+v", emitted)
	}

	wantRanges := []SeqRange{{From: 2, To: 2}}
	if got := gd.PulledRanges(); !reflect.DeepEqual(got, wantRanges) {
		t.Fatalf("PulledRanges=%+v want %+v", got, wantRanges)
	}
	if got := gd.CommittedSeqs(); !reflect.DeepEqual(got, []uint64{1, 2, 3}) {
		t.Fatalf("CommittedSeqs=%v want [1 2 3]", got)
	}
	if gd.PendingCount() != 0 {
		t.Fatalf("PendingCount=%d want 0", gd.PendingCount())
	}
}

func TestGapDetector_MultiHoleAndOutOfOrderPullErrorRecovery(t *testing.T) {
	const convID = "c2c:3_4"
	store := make(map[uint64]SyncedMessage)
	for s := uint64(1); s <= 6; s++ {
		store[s] = makeTestMsg(convID, s)
	}

	failNext := true
	gd := NewGapDetector(convID, 1, func(_ context.Context, _ string, from, to uint64) ([]SyncedMessage, error) {
		if failNext {
			failNext = false
			return nil, errors.New("temporary network error")
		}
		var res []SyncedMessage
		for s := from; s <= to; s++ {
			res = append(res, store[s])
		}
		return res, nil
	})

	ctx := context.Background()
	// Receive seq 5 while localSeq=1 -> pull fails; seq 5 remains buffered, localSeq stays 1.
	emitted, pulled, err := gd.OnPush(ctx, store[5])
	if err == nil {
		t.Fatalf("expected error on simulated pull failure")
	}
	if pulled || len(emitted) != 0 {
		t.Fatalf("unexpected emitted=%v pulled=%v on failure", emitted, pulled)
	}
	if gd.LocalSeq() != 1 || gd.PendingCount() != 1 {
		t.Fatalf("state corrupted after pull error: localSeq=%d pending=%d", gd.LocalSeq(), gd.PendingCount())
	}

	// Next push arrives: seq 6 -> missing range is [2..4] (since 5 is already buffered!).
	emitted, pulled, err = gd.OnPush(ctx, store[6])
	if err != nil {
		t.Fatalf("unexpected error on recovery push: %v", err)
	}
	if !pulled {
		t.Fatalf("expected pull on recovery")
	}
	wantRanges := []SeqRange{{From: 2, To: 4}}
	if got := gd.PulledRanges(); !reflect.DeepEqual(got, wantRanges) {
		t.Fatalf("PulledRanges=%+v want %+v", got, wantRanges)
	}
	wantEmitted := []uint64{2, 3, 4, 5, 6}
	gotEmitted := make([]uint64, len(emitted))
	for i, m := range emitted {
		gotEmitted[i] = m.Seq
	}
	if !reflect.DeepEqual(gotEmitted, wantEmitted) {
		t.Fatalf("emitted seqs=%v want %v", gotEmitted, wantEmitted)
	}
	if gd.LocalSeq() != 6 || gd.PendingCount() != 0 {
		t.Fatalf("final state mismatch: localSeq=%d pending=%d", gd.LocalSeq(), gd.PendingCount())
	}
}

func TestGapDetector_ZeroSeqRejected(t *testing.T) {
	gd := NewGapDetector("c2c:1_2", 0, nil)
	if _, _, err := gd.OnPush(context.Background(), SyncedMessage{Seq: 0}); err == nil {
		t.Fatalf("expected error for seq=0")
	}
}

func TestGapDetector_ConcurrentSafety(t *testing.T) {
	const convID = "c2c:100_200"
	const total = 20
	store := make(map[uint64]SyncedMessage, total)
	for s := uint64(1); s <= total; s++ {
		store[s] = makeTestMsg(convID, s)
	}

	gd := NewGapDetector(convID, 0, func(_ context.Context, _ string, from, to uint64) ([]SyncedMessage, error) {
		var res []SyncedMessage
		for s := from; s <= to; s++ {
			res = append(res, store[s])
		}
		return res, nil
	})

	ctx := context.Background()
	var wg sync.WaitGroup
	// Push even seqs concurrently to force gap pulls & concurrent access under -race.
	for s := uint64(2); s <= total; s += 2 {
		wg.Add(1)
		go func(seq uint64) {
			defer wg.Done()
			if _, _, err := gd.OnPush(ctx, store[seq]); err != nil {
				t.Errorf("OnPush(%d) failed: %v", seq, err)
			}
		}(s)
	}
	wg.Wait()

	if gd.LocalSeq() != total {
		t.Fatalf("LocalSeq=%d want %d", gd.LocalSeq(), total)
	}
	got := gd.CommittedSeqs()
	if len(got) != total {
		t.Fatalf("len(CommittedSeqs)=%d want %d", len(got), total)
	}
	for i := 0; i < total; i++ {
		if got[i] != uint64(i+1) {
			t.Fatalf("out-of-order commit at idx %d: got %d want %d", i, got[i], i+1)
		}
	}
}
