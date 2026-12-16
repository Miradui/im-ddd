package outbox

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
)

// RelayConfig controls polling, batching, and retry behavior for RelayWorker.
type RelayConfig struct {
	PollInterval time.Duration
	BatchSize    int
	MaxRetries   int
	BaseBackoff  time.Duration
	MaxBackoff   time.Duration
	Clock        ddd.Clock
	Logger       *slog.Logger
}

// RelayWorker polls an outbox Store (with instant Notify() wake-up) and publishes
// pending records via Publisher with exponential backoff and graceful shutdown.
type RelayWorker struct {
	store     Store
	publisher Publisher
	cfg       RelayConfig
	notifyCh  chan struct{}
}

// NewRelayWorker constructs a RelayWorker with sensible production defaults.
func NewRelayWorker(store Store, publisher Publisher, cfg RelayConfig) (*RelayWorker, error) {
	if store == nil {
		return nil, errors.New("outbox: nil store")
	}
	if publisher == nil {
		return nil, errors.New("outbox: nil publisher")
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 50 * time.Millisecond
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = 5
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 100 * time.Millisecond
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 5 * time.Second
	}
	if cfg.Clock == nil {
		cfg.Clock = ddd.SystemClock{}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	return &RelayWorker{
		store:     store,
		publisher: publisher,
		cfg:       cfg,
		notifyCh:  make(chan struct{}, 1),
	}, nil
}

// Notify triggers an immediate outbox relay pass without blocking the caller.
// Typically invoked right after the business transaction commits an outbox record.
func (w *RelayWorker) Notify() {
	select {
	case w.notifyCh <- struct{}{}:
	default:
	}
}

// Run starts the relay loop and blocks until ctx is canceled.
func (w *RelayWorker) Run(ctx context.Context) error {
	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()

	consecutiveFailures := 0

	for {
		if ctx.Err() != nil {
			return nil
		}

		sent, failed, err := w.drain(ctx)
		if err != nil && ctx.Err() == nil {
			w.cfg.Logger.Error("outbox relay batch error", slog.Any("error", err))
		}

		if failed > 0 || err != nil {
			consecutiveFailures++
			backoff := w.backoffDuration(consecutiveFailures)
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil
			case <-timer.C:
			}
			continue
		}

		if sent > 0 {
			consecutiveFailures = 0
		}

		select {
		case <-ctx.Done():
			return nil
		case <-w.notifyCh:
		case <-ticker.C:
		}
	}
}

func (w *RelayWorker) drain(ctx context.Context) (totalSent int, totalFailed int, err error) {
	if store, ok := w.store.(*MongoStore); ok {
		if publisher, ok := w.publisher.(batchPublisher); ok {
			return w.drainMongo(ctx, store, publisher)
		}
	}
	for {
		if ctx.Err() != nil {
			return totalSent, totalFailed, nil
		}

		claimed, sent, failed, batchErr := w.processBatch(ctx)
		totalSent += sent
		totalFailed += failed
		if batchErr != nil {
			return totalSent, totalFailed, batchErr
		}
		if failed > 0 || claimed < w.cfg.BatchSize {
			return totalSent, totalFailed, nil
		}
	}
}

type pendingMongoSettle struct {
	sent int
	done chan error
}

// drainMongo overlaps MongoDB settlement of batch N with claiming and Kafka publishing
// of batch N+1 while keeping Kafka publish order strictly sequential and bounding
// background settlement to a single in-flight goroutine joined before return.
func (w *RelayWorker) drainMongo(ctx context.Context, store *MongoStore, publisher batchPublisher) (totalSent int, totalFailed int, err error) {
	var inflight *pendingMongoSettle
	waitInflight := func() error {
		if inflight == nil {
			return nil
		}
		settleErr := <-inflight.done
		if settleErr == nil {
			totalSent += inflight.sent
		}
		inflight = nil
		return settleErr
	}
	defer func() {
		if settleErr := waitInflight(); settleErr != nil && err == nil {
			err = settleErr
		}
	}()

	for {
		if ctx.Err() != nil {
			return totalSent, totalFailed, nil
		}

		batch, results, failed, pubErr := w.claimAndPublishMongo(ctx, store, publisher)
		if pubErr != nil {
			return totalSent, totalFailed, pubErr
		}
		claimed := len(batch.records)
		if claimed == 0 {
			return totalSent, totalFailed, nil
		}
		totalFailed += failed

		prevSettleErr := waitInflight()
		sentAt := w.cfg.Clock.Now()
		if prevSettleErr != nil || failed > 0 {
			if settleErr := store.settleBatch(ctx, batch, results, w.cfg.MaxRetries, sentAt); settleErr != nil {
				if prevSettleErr != nil {
					return totalSent, totalFailed, errors.Join(prevSettleErr, settleErr)
				}
				return totalSent, totalFailed, settleErr
			}
			totalSent += claimed - failed
			return totalSent, totalFailed, prevSettleErr
		}

		morePending := claimed >= w.cfg.BatchSize
		if !morePending {
			select {
			case <-w.notifyCh:
				morePending = true
			default:
			}
		}
		if !morePending {
			if settleErr := store.settleBatch(ctx, batch, results, w.cfg.MaxRetries, sentAt); settleErr != nil {
				return totalSent, totalFailed, settleErr
			}
			totalSent += claimed
			return totalSent, totalFailed, nil
		}

		done := make(chan error, 1)
		inflight = &pendingMongoSettle{sent: claimed, done: done}
		go func(b mongoBatch, res []error, at time.Time) {
			done <- store.settleBatch(ctx, b, res, w.cfg.MaxRetries, at)
		}(batch, results, sentAt)
	}
}

func (w *RelayWorker) processBatch(ctx context.Context) (claimed, sent, failed int, err error) {
	// PostgreSQL keeps its existing transaction and row locks. Only the
	// Mongo relay can fence a batch independently of an open transaction.
	if store, ok := w.store.(*MongoStore); ok {
		if publisher, ok := w.publisher.(batchPublisher); ok {
			return w.processMongoBatch(ctx, store, publisher)
		}
	}
	run := func(batchCtx context.Context) error {
		records, claimErr := w.store.ClaimPending(batchCtx, w.cfg.BatchSize)
		if claimErr != nil {
			return claimErr
		}
		claimed = len(records)
		for _, rec := range records {
			if batchCtx.Err() != nil {
				return batchCtx.Err()
			}
			if pubErr := w.publisher.Publish(batchCtx, rec); pubErr != nil {
				failed++
				retryable := rec.RetryCount+1 < w.cfg.MaxRetries
				w.logFailure(rec, pubErr)
				if markErr := w.store.MarkFailed(batchCtx, rec.EventID, retryable); markErr != nil {
					return markErr
				}
				continue
			}

			if markErr := w.store.MarkSent(batchCtx, rec.EventID, w.cfg.Clock.Now()); markErr != nil {
				return markErr
			}
			sent++
		}
		return nil
	}

	if txStore, ok := w.store.(TransactionalStore); ok {
		err = txStore.WithinBatch(ctx, run)
		return claimed, sent, failed, err
	}

	err = run(ctx)
	return claimed, sent, failed, err
}

type batchPublisher interface {
	publishBatch(ctx context.Context, records []Record) []error
}

var errLeaseExpired = errors.New("outbox: lease expired before Kafka acknowledgment")

func (w *RelayWorker) claimAndPublishMongo(ctx context.Context, store *MongoStore, publisher batchPublisher) (mongoBatch, []error, int, error) {
	batch, err := store.claimBatch(ctx, w.cfg.BatchSize)
	if err != nil || len(batch.records) == 0 {
		return mongoBatch{}, nil, 0, err
	}
	claimed := len(batch.records)
	pubCtx, cancel := context.WithDeadline(ctx, batch.until)
	defer cancel()
	if err := pubCtx.Err(); err != nil {
		return batch, nil, 0, err
	}
	results := publisher.publishBatch(pubCtx, batch.records)
	if err := ctx.Err(); err != nil {
		return batch, nil, 0, err // Shutdown is not a failed delivery attempt.
	}
	if len(results) != claimed {
		return batch, nil, 0, errors.New("outbox: incomplete batch results")
	}
	failed := 0
	for i, pubErr := range results {
		if pubErr != nil {
			failed++
			if pubCtx.Err() == context.DeadlineExceeded && (errors.Is(pubErr, context.DeadlineExceeded) || errors.Is(pubErr, context.Canceled)) {
				// The lease bounds waiting, not the lifetime of a committed event.
				results[i] = errLeaseExpired
				w.cfg.Logger.Warn("outbox lease expired without acknowledgment", "event_id", batch.records[i].EventID)
				continue
			}
			w.logFailure(batch.records[i], pubErr)
		}
	}
	return batch, results, failed, nil
}

func (w *RelayWorker) processMongoBatch(ctx context.Context, store *MongoStore, publisher batchPublisher) (claimed, sent, failed int, err error) {
	batch, results, failed, err := w.claimAndPublishMongo(ctx, store, publisher)
	claimed = len(batch.records)
	if err != nil || claimed == 0 {
		return claimed, 0, failed, err
	}
	if err := store.settleBatch(ctx, batch, results, w.cfg.MaxRetries, w.cfg.Clock.Now()); err != nil {
		return claimed, 0, failed, err
	}
	return claimed, claimed - failed, failed, nil
}

func (w *RelayWorker) logFailure(rec Record, err error) {
	w.cfg.Logger.Warn("outbox publish failed",
		slog.String("event_id", rec.EventID), slog.String("topic", rec.Topic),
		slog.Int("retry_count", rec.RetryCount+1), slog.Bool("retryable", rec.RetryCount+1 < w.cfg.MaxRetries),
		slog.Any("error", err))
}

func (w *RelayWorker) backoffDuration(attempt int) time.Duration {
	if attempt <= 1 {
		return w.cfg.BaseBackoff
	}
	d := w.cfg.BaseBackoff
	for i := 1; i < attempt; i++ {
		if d >= w.cfg.MaxBackoff/2 {
			return w.cfg.MaxBackoff
		}
		d *= 2
	}
	if d > w.cfg.MaxBackoff {
		return w.cfg.MaxBackoff
	}
	return d
}
