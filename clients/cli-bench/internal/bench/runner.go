package bench

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hxf/im-ddd/clients/cli-bench/internal/client"
	"github.com/hxf/im-ddd/clients/cli-bench/internal/metrics"
)

// Config controls a distributed load and latency benchmark run.
type Config struct {
	APIURL        string
	WSURLs        []string
	Pairs         int
	MsgsPerPair   int
	RatePerSender float64
	Timeout       time.Duration
	AuthWorkers   int
	ByPos         bool
}

type userPair struct {
	index    int
	sender   *client.AuthSession
	receiver *client.AuthSession
	senderWS benchSocket
	recvWS   benchSocket
	convID   string
}

// Run executes the distributed benchmark and returns a structured BenchReport.
func Run(parentCtx context.Context, cfg Config) (*metrics.BenchReport, error) {
	if cfg.Pairs <= 0 {
		return nil, errors.New("pairs must be > 0")
	}
	if cfg.MsgsPerPair <= 0 {
		return nil, errors.New("msgs must be > 0")
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 60 * time.Second
	}
	if cfg.AuthWorkers <= 0 {
		cfg.AuthWorkers = 16
	}

	ctx, cancel := context.WithTimeout(parentCtx, cfg.Timeout)
	defer cancel()

	httpCli := client.NewHTTPClient(cfg.APIURL, 15*time.Second)

	wsURLs := cfg.WSURLs
	if len(wsURLs) == 0 {
		wsURLs = httpCli.DiscoverWSEndpoints(ctx)
	}
	if len(wsURLs) == 0 {
		return nil, errors.New("no WebSocket gateway URLs available")
	}

	totalUsers := 2 * cfg.Pairs
	totalTargetMsgs := cfg.Pairs * cfg.MsgsPerPair

	var (
		rateLimitedCount atomic.Int64
		errorCount       atomic.Int64
	)

	connectRec := metrics.NewRecorder(totalUsers)

	// Phase 1: Register and login 2*Pairs unique users concurrently via bounded worker pool.
	sessions, authErr := provisionUsers(ctx, httpCli, totalUsers, cfg.AuthWorkers, &rateLimitedCount, &errorCount)
	if authErr != nil {
		return nil, fmt.Errorf("user provisioning failed: %w", authErr)
	}

	// Phase 2: Connect sender i -> wsURLs[i % N] and receiver i -> wsURLs[(i+1) % N]
	// so with 2+ gateways every single pair exercises cross-gateway routing.
	pairs := make([]*userPair, cfg.Pairs)
	for i := 0; i < cfg.Pairs; i++ {
		s := sessions[2*i]
		r := sessions[2*i+1]
		pairs[i] = &userPair{
			index:    i,
			sender:   s,
			receiver: r,
			convID:   client.SingleConvID(s.UserID, r.UserID),
		}
	}

	defer func() {
		for _, p := range pairs {
			if p.senderWS != nil {
				_ = p.senderWS.Close()
			}
			if p.recvWS != nil {
				_ = p.recvWS.Close()
			}
		}
	}()

	if err := connectPairs(ctx, pairs, wsURLs, connectRec, &errorCount); err != nil {
		return nil, fmt.Errorf("ws connect/auth failed: %w", err)
	}

	report := &metrics.BenchReport{
		APIURL:            cfg.APIURL,
		Gateways:          wsURLs,
		Pairs:             cfg.Pairs,
		ActiveConnections: 2 * cfg.Pairs,
		MsgsPerPair:       cfg.MsgsPerPair,
		TotalTargetMsgs:   totalTargetMsgs,
		RatePerSender:     cfg.RatePerSender,
		ConnectAuth:       connectRec.Summary(),
		RateLimitedCount:  rateLimitedCount.Load(),
		ErrorCount:        errorCount.Load(),
	}
	measure(ctx, pairs, report, cfg.ByPos)
	return report, nil
}

func provisionUsers(
	ctx context.Context,
	httpCli *client.HTTPClient,
	totalUsers int,
	workers int,
	rateLimitedCount *atomic.Int64,
	errorCount *atomic.Int64,
) ([]*client.AuthSession, error) {
	if workers > totalUsers {
		workers = totalUsers
	}
	sessions := make([]*client.AuthSession, totalUsers)
	jobs := make(chan int, totalUsers)
	for i := 0; i < totalUsers; i++ {
		jobs <- i
	}
	close(jobs)

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if ctx.Err() != nil {
					return
				}
				prefix := fmt.Sprintf("benchu%d", idx)
				devID := fmt.Sprintf("bench-dev-%d", idx)
				sess, err := httpCli.RegisterAndLogin(ctx, prefix, "StrongPass!2026", devID)
				if err != nil {
					var httpErr *client.HTTPError
					if errors.As(err, &httpErr) && httpErr.IsRateLimited() {
						rateLimitedCount.Add(1)
					}
					errorCount.Add(1)
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("user %d: %w", idx, err)
					}
					errMu.Unlock()
					continue
				}
				sessions[idx] = sess
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	return sessions, ctx.Err()
}

func connectPairs(
	ctx context.Context,
	pairs []*userPair,
	wsURLs []string,
	connectRec *metrics.Recorder,
	errorCount *atomic.Int64,
) error {
	type connJob struct {
		pair     *userPair
		isSender bool
		wsURL    string
	}
	jobs := make(chan connJob, 2*len(pairs))
	for _, p := range pairs {
		jobs <- connJob{pair: p, isSender: true, wsURL: wsURLs[p.index%len(wsURLs)]}
		jobs <- connJob{pair: p, isSender: false, wsURL: wsURLs[(p.index+1)%len(wsURLs)]}
	}
	close(jobs)

	workers := 32
	if workers > 2*len(pairs) {
		workers = 2 * len(pairs)
	}

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				if ctx.Err() != nil {
					return
				}
				sess := j.pair.receiver
				if j.isSender {
					sess = j.pair.sender
				}
				wsCli, latency, err := client.DialAndAuth(ctx, j.wsURL, sess)
				if err != nil {
					errorCount.Add(1)
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("pair %d (sender=%v) -> %s: %w", j.pair.index, j.isSender, j.wsURL, err)
					}
					errMu.Unlock()
					continue
				}
				connectRec.Record(latency)
				if j.isSender {
					j.pair.senderWS = wsCli
				} else {
					j.pair.recvWS = wsCli
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}
