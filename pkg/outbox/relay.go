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

func (w *RelayWorker) processBatch(ctx context.Context) (claimed, sent, failed int, err error) {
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
				w.cfg.Logger.Warn("outbox publish failed",
					slog.String("event_id", rec.EventID),
					slog.String("topic", rec.Topic),
					slog.Int("retry_count", rec.RetryCount+1),
					slog.Bool("retryable", retryable),
					slog.Any("error", pubErr),
				)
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
