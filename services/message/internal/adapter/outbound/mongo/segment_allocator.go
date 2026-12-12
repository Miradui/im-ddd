package mongo

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodrv "go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/hxf/im-ddd/services/message/internal/domain/model"
	"github.com/hxf/im-ddd/services/message/internal/usecase/port/outbound"
)

const (
	segmentsCollectionName = "conversation_seq_segments"

	defaultSegmentStep            uint64 = 100
	defaultSegmentPrefetchTimeout        = 5 * time.Second
	maxColdStartRetries                  = 5
)

var (
	seqSegmentAllocationsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "im_msg_seq_segment_allocations_total",
		Help: "Total sequence segment allocations performed by the Leaf-Segment allocator.",
	}, []string{"mode"})
)

// Compile-time port conformance assertions.
var (
	_ outbound.SequenceAllocator = (*SegmentAllocator)(nil)
	_ SegmentStore               = (*MongoSegmentStore)(nil)
)

// MaxSeqLoader queries the authoritative messages collection for the highest persisted seq
// of a conversation so cold-starting the segment allocator never regresses sequences.
type MaxSeqLoader interface {
	MaxSeq(ctx context.Context, convID string) (uint64, error)
}

// SegmentRange represents an allocated inclusive sequence interval [Start, End].
type SegmentRange struct {
	Start uint64
	End   uint64
}

// SegmentStore atomically reserves contiguous sequence ranges per conversation.
type SegmentStore interface {
	AllocateSegment(ctx context.Context, convID string, step uint64) (SegmentRange, error)
}

type segmentDoc struct {
	ID              string    `bson:"_id"`
	MaxAllocatedSeq int64     `bson:"max_allocated_seq"`
	Step            int64     `bson:"step"`
	UpdatedAt       time.Time `bson:"updated_at"`
}

// MongoSegmentStore persists conversation sequence watermarks in MongoDB collection
// `conversation_seq_segments` and seeds missing conversations from MaxSeqLoader.
type MongoSegmentStore struct {
	coll   *mongodrv.Collection
	loader MaxSeqLoader
}

// NewMongoSegmentStore creates a MongoDB-backed SegmentStore.
func NewMongoSegmentStore(db *mongodrv.Database, loader MaxSeqLoader) *MongoSegmentStore {
	return &MongoSegmentStore{
		coll:   db.Collection(segmentsCollectionName),
		loader: loader,
	}
}

// AllocateSegment atomically allocates the next [start, end] segment of length step for convID.
// When no segment document exists yet, it seeds from MaxSeqLoader.MaxSeq(ctx, convID) so
// migrating from the Redis allocator never regresses sequences to 1.
func (s *MongoSegmentStore) AllocateSegment(ctx context.Context, convID string, step uint64) (SegmentRange, error) {
	if s == nil || s.coll == nil {
		return SegmentRange{}, errors.New("mongo segment store: nil collection")
	}
	if convID == "" {
		return SegmentRange{}, model.ErrInvalidConversationID
	}
	if step == 0 {
		step = defaultSegmentStep
	}

	for attempt := 0; attempt < maxColdStartRetries; attempt++ {
		now := time.Now().UTC()
		filter := bson.D{{Key: "_id", Value: convID}}
		update := bson.D{
			{Key: "$inc", Value: bson.D{{Key: "max_allocated_seq", Value: int64(step)}}},
			{Key: "$set", Value: bson.D{
				{Key: "step", Value: int64(step)},
				{Key: "updated_at", Value: now},
			}},
		}
		opts := options.FindOneAndUpdate().SetReturnDocument(options.After)

		var updated segmentDoc
		err := s.coll.FindOneAndUpdate(ctx, filter, update, opts).Decode(&updated)
		if err == nil {
			if updated.MaxAllocatedSeq < int64(step) {
				return SegmentRange{}, fmt.Errorf("mongo segment store: corrupted max_allocated_seq=%d < step=%d for %s",
					updated.MaxAllocatedSeq, step, convID)
			}
			end := uint64(updated.MaxAllocatedSeq)
			start := end - step + 1
			return SegmentRange{Start: start, End: end}, nil
		}
		if !errors.Is(err, mongodrv.ErrNoDocuments) {
			return SegmentRange{}, fmt.Errorf("mongo segment store: allocate for %s: %w", convID, err)
		}

		// Cold-start path: seed from authoritative messages collection before inserting.
		var baseSeq uint64
		if s.loader != nil {
			baseSeq, err = s.loader.MaxSeq(ctx, convID)
			if err != nil {
				return SegmentRange{}, fmt.Errorf("mongo segment store: load max seq for %s: %w", convID, err)
			}
		}

		newMax := baseSeq + step
		doc := segmentDoc{
			ID:              convID,
			MaxAllocatedSeq: int64(newMax),
			Step:            int64(step),
			UpdatedAt:       time.Now().UTC(),
		}
		if _, insertErr := s.coll.InsertOne(ctx, doc); insertErr != nil {
			if mongodrv.IsDuplicateKeyError(insertErr) {
				// Another instance concurrently seeded this conversation; retry atomic $inc.
				continue
			}
			return SegmentRange{}, fmt.Errorf("mongo segment store: seed segment for %s: %w", convID, insertErr)
		}

		return SegmentRange{Start: baseSeq + 1, End: newMax}, nil
	}

	return SegmentRange{}, fmt.Errorf("mongo segment store: exceeded cold-start retries for %s", convID)
}

type convBuffer struct {
	mu           sync.Mutex
	cur          uint64
	curMax       uint64
	curStep      uint64
	hasCur       bool
	next         *SegmentRange
	prefetching  bool
	prefetchDone chan struct{}
}

// SegmentAllocator implements Leaf-Segment dual-buffer sequence allocation.
// Each conversation maintains an active segment and asynchronously prefetches the next
// segment when remaining capacity drops to <= 20% of step (consumed >= 80%).
type SegmentAllocator struct {
	store           SegmentStore
	step            uint64
	prefetchTimeout time.Duration
	logger          *slog.Logger

	mu      sync.RWMutex
	buffers map[string]*convBuffer

	prefetchWG sync.WaitGroup
}

// NewSegmentAllocator constructs a Leaf-Segment dual-buffer SequenceAllocator.
func NewSegmentAllocator(store SegmentStore, step uint64, logger *slog.Logger) *SegmentAllocator {
	if step == 0 {
		step = defaultSegmentStep
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &SegmentAllocator{
		store:           store,
		step:            step,
		prefetchTimeout: defaultSegmentPrefetchTimeout,
		logger:          logger,
		buffers:         make(map[string]*convBuffer),
	}
}

// NextSeq returns the next strictly increasing sequence number for convID.
func (a *SegmentAllocator) NextSeq(ctx context.Context, convID model.ConversationID) (uint64, error) {
	if a == nil || a.store == nil {
		return 0, errors.New("mongo seq segment allocator: nil store")
	}
	if convID.IsZero() {
		return 0, model.ErrInvalidConversationID
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	convKey := convID.String()
	buf := a.getOrCreateBuffer(convKey)

	for {
		buf.mu.Lock()
		if buf.hasCur && buf.cur <= buf.curMax {
			seq := buf.cur
			buf.cur++

			var remaining uint64
			if buf.cur <= buf.curMax {
				remaining = buf.curMax - buf.cur + 1
			}
			// Trigger asynchronous prefetch once <= 20% of the active segment remains (>= 80% consumed).
			if buf.next == nil && !buf.prefetching && remaining*5 <= buf.curStep {
				buf.prefetching = true
				done := make(chan struct{})
				buf.prefetchDone = done
				a.prefetchWG.Add(1)
				go a.runPrefetch(convKey, buf, done)
			}

			buf.mu.Unlock()
			return seq, nil
		}

		// Current buffer exhausted; promote prefetched next buffer if ready.
		if buf.next != nil {
			buf.cur = buf.next.Start
			buf.curMax = buf.next.End
			buf.curStep = buf.next.End - buf.next.Start + 1
			buf.hasCur = true
			buf.next = nil
			buf.mu.Unlock()
			continue
		}

		// If a background prefetch is already in flight, wait for it so we never issue two
		// concurrent store allocations that could complete out of order.
		if buf.prefetching {
			done := buf.prefetchDone
			buf.mu.Unlock()
			select {
			case <-done:
				continue
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}

		// Synchronous allocation path (cold-start or after a failed prefetch).
		seg, err := a.store.AllocateSegment(ctx, convKey, a.step)
		if err != nil {
			buf.mu.Unlock()
			return 0, fmt.Errorf("mongo seq segment allocator: allocate for %s: %w", convKey, err)
		}
		if seg.Start == 0 || seg.End < seg.Start {
			buf.mu.Unlock()
			return 0, fmt.Errorf("mongo seq segment allocator: invalid segment [%d,%d] for %s", seg.Start, seg.End, convKey)
		}
		seqSegmentAllocationsTotal.WithLabelValues("sync").Inc()
		buf.cur = seg.Start
		buf.curMax = seg.End
		buf.curStep = seg.End - seg.Start + 1
		buf.hasCur = true
		buf.mu.Unlock()
	}
}

// WaitPrefetch blocks until all in-flight background prefetch goroutines complete.
func (a *SegmentAllocator) WaitPrefetch() {
	if a == nil {
		return
	}
	a.prefetchWG.Wait()
}

func (a *SegmentAllocator) getOrCreateBuffer(convKey string) *convBuffer {
	a.mu.RLock()
	buf, ok := a.buffers[convKey]
	a.mu.RUnlock()
	if ok {
		return buf
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	if buf, ok = a.buffers[convKey]; ok {
		return buf
	}
	buf = &convBuffer{}
	a.buffers[convKey] = buf
	return buf
}

func (a *SegmentAllocator) runPrefetch(convKey string, buf *convBuffer, done chan struct{}) {
	defer a.prefetchWG.Done()
	defer close(done)

	prefetchCtx, cancel := context.WithTimeout(context.Background(), a.prefetchTimeout)
	defer cancel()

	seg, err := a.store.AllocateSegment(prefetchCtx, convKey, a.step)

	buf.mu.Lock()
	defer buf.mu.Unlock()
	buf.prefetching = false
	buf.prefetchDone = nil

	if err != nil {
		a.logger.Warn("mongo seq segment allocator: background prefetch failed",
			slog.String("conversation_id", convKey),
			slog.Any("error", err),
		)
		return
	}
	if seg.Start == 0 || seg.End < seg.Start {
		a.logger.Warn("mongo seq segment allocator: invalid prefetched segment",
			slog.String("conversation_id", convKey),
			slog.Uint64("start", seg.Start),
			slog.Uint64("end", seg.End),
		)
		return
	}

	seqSegmentAllocationsTotal.WithLabelValues("prefetch").Inc()
	buf.next = &seg
}
