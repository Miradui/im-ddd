package client

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// RangePullFunc pulls missing messages for convID in the inclusive sequence range [fromSeq, toSeq].
type RangePullFunc func(ctx context.Context, convID string, fromSeq, toSeq uint64) ([]SyncedMessage, error)

// SeqRange represents an inclusive [From, To] sequence range requested during gap healing.
type SeqRange struct {
	From uint64
	To   uint64
}

// GapDetector implements the client-side Push + Pull sequence gap detection and self-healing state machine.
//
// Rules (per docs/architecture/03-distributed-system-design.md §3.2):
//   - seq <= local_seq: duplicate or stale push -> idempotently dropped.
//   - seq == local_seq + 1: contiguous -> immediately committed and drains any buffered higher seqs.
//   - seq > local_seq + 1: gap detected -> buffers msg, invokes pullFunc for missing ranges
//     [local_seq+1 .. seq-1], and commits the contiguous sequence in strict ascending order.
type GapDetector struct {
	convID   string
	pullFunc RangePullFunc

	opMu sync.Mutex // serializes OnPush operations so concurrent pushes don't duplicate pulls

	mu           sync.RWMutex
	localSeq     uint64
	pending      map[uint64]SyncedMessage
	committed    []SyncedMessage
	pulledRanges []SeqRange
}

// NewGapDetector constructs a GapDetector for convID starting from initialLocalSeq.
func NewGapDetector(convID string, initialLocalSeq uint64, pullFunc RangePullFunc) *GapDetector {
	return &GapDetector{
		convID:   convID,
		pullFunc: pullFunc,
		localSeq: initialLocalSeq,
		pending:  make(map[uint64]SyncedMessage),
	}
}

// OnPush processes an incoming pushed message, automatically healing any detected sequence gap.
// It returns newly committed messages in strict ascending seq order, whether gap pull was triggered,
// and any error encountered while pulling missing messages.
func (g *GapDetector) OnPush(ctx context.Context, msg SyncedMessage) ([]SyncedMessage, bool, error) {
	if msg.Seq == 0 {
		return nil, false, errors.New("gap detector: message seq must be > 0")
	}

	g.opMu.Lock()
	defer g.opMu.Unlock()

	g.mu.Lock()
	// 1. Duplicate / stale push -> drop idempotently.
	if msg.Seq <= g.localSeq {
		g.mu.Unlock()
		return nil, false, nil
	}

	// 2. Contiguous push -> commit immediately and drain any consecutive buffered messages.
	if msg.Seq == g.localSeq+1 {
		g.pending[msg.Seq] = msg
		emitted := g.drainContiguousLocked()
		g.mu.Unlock()
		return emitted, false, nil
	}

	// 3. Gap detected: msg.Seq > g.localSeq + 1.
	g.pending[msg.Seq] = msg
	missing := g.computeMissingRangesLocked(g.localSeq+1, msg.Seq-1)
	g.mu.Unlock()

	if len(missing) == 0 {
		g.mu.Lock()
		emitted := g.drainContiguousLocked()
		g.mu.Unlock()
		return emitted, false, nil
	}

	if g.pullFunc == nil {
		return nil, false, fmt.Errorf("gap detector: detected gap [%d..%d] but pullFunc is nil", missing[0].From, missing[len(missing)-1].To)
	}

	pulledAny := false
	for _, r := range missing {
		pulled, err := g.pullFunc(ctx, g.convID, r.From, r.To)
		if err != nil {
			// Preserve buffered out-of-order messages without advancing localSeq past the hole.
			return nil, pulledAny, fmt.Errorf("gap pull [%d..%d]: %w", r.From, r.To, err)
		}
		pulledAny = true

		g.mu.Lock()
		g.pulledRanges = append(g.pulledRanges, r)
		for _, m := range pulled {
			if m.Seq > g.localSeq {
				if _, exists := g.pending[m.Seq]; !exists {
					g.pending[m.Seq] = m
				}
			}
		}
		g.mu.Unlock()
	}

	g.mu.Lock()
	emitted := g.drainContiguousLocked()
	remainingGap := g.localSeq < msg.Seq
	curLocal := g.localSeq
	g.mu.Unlock()

	if remainingGap {
		return emitted, pulledAny, fmt.Errorf("gap detector: hole remains after pull (local_seq=%d, pushed_seq=%d)", curLocal, msg.Seq)
	}
	return emitted, pulledAny, nil
}

// computeMissingRangesLocked computes contiguous missing sub-ranges in [from, to] not present in pending.
// Caller must hold g.mu.
func (g *GapDetector) computeMissingRangesLocked(from, to uint64) []SeqRange {
	if from > to {
		return nil
	}
	var ranges []SeqRange
	inGap := false
	var start uint64
	for seq := from; seq <= to; seq++ {
		_, ok := g.pending[seq]
		if !ok {
			if !inGap {
				start = seq
				inGap = true
			}
		} else if inGap {
			ranges = append(ranges, SeqRange{From: start, To: seq - 1})
			inGap = false
		}
	}
	if inGap {
		ranges = append(ranges, SeqRange{From: start, To: to})
	}
	return ranges
}

// drainContiguousLocked advances localSeq while pending contains localSeq+1.
// Caller must hold g.mu.
func (g *GapDetector) drainContiguousLocked() []SyncedMessage {
	var emitted []SyncedMessage
	for {
		nextSeq := g.localSeq + 1
		m, ok := g.pending[nextSeq]
		if !ok {
			break
		}
		delete(g.pending, nextSeq)
		g.localSeq = nextSeq
		g.committed = append(g.committed, m)
		emitted = append(emitted, m)
	}
	return emitted
}

// LocalSeq returns the highest contiguous sequence number committed so far.
func (g *GapDetector) LocalSeq() uint64 {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.localSeq
}

// Committed returns a copy of all contiguous messages committed so far in strict ascending seq order.
func (g *GapDetector) Committed() []SyncedMessage {
	g.mu.RLock()
	defer g.mu.RUnlock()
	out := make([]SyncedMessage, len(g.committed))
	copy(out, g.committed)
	return out
}

// CommittedSeqs returns the sequence numbers of all committed messages in order.
func (g *GapDetector) CommittedSeqs() []uint64 {
	g.mu.RLock()
	defer g.mu.RUnlock()
	out := make([]uint64, len(g.committed))
	for i, m := range g.committed {
		out[i] = m.Seq
	}
	return out
}

// PendingCount returns the number of out-of-order messages currently buffered awaiting gap fill.
func (g *GapDetector) PendingCount() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return len(g.pending)
}

// PulledRanges returns a copy of all sequence ranges requested via pullFunc.
func (g *GapDetector) PulledRanges() []SeqRange {
	g.mu.RLock()
	defer g.mu.RUnlock()
	out := make([]SeqRange, len(g.pulledRanges))
	copy(out, g.pulledRanges)
	return out
}
