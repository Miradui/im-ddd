package bench

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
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
}

type userPair struct {
	index    int
	sender   *client.AuthSession
	receiver *client.AuthSession
	senderWS *client.WSClient
	recvWS   *client.WSClient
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
		sentCount        atomic.Int64
		ackedCount       atomic.Int64
		deliveredCount   atomic.Int64
		ackFailedCount   atomic.Int64
		rateLimitedCount atomic.Int64
		errorCount       atomic.Int64
	)

	connectRec := metrics.NewRecorder(totalUsers)
	ackRec := metrics.NewRecorder(totalTargetMsgs)
	e2eRec := metrics.NewRecorder(totalTargetMsgs)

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

	// Phase 3: Concurrent message sending, ACK tracking, and cross-gateway Push E2E measurement.
	benchStart := time.Now()
	var uplinkDoneTime atomic.Int64
	var sendersWG sync.WaitGroup
	var receiversWG sync.WaitGroup

	for _, p := range pairs {
		p := p
		var stateMu sync.Mutex
		sentTimes := make(map[string]time.Time, cfg.MsgsPerPair)
		msgIDToClientID := make(map[uint64]string, cfg.MsgsPerPair)
		deliveredIDs := make(map[string]struct{}, cfg.MsgsPerPair)
		var pairAcked int
		var pairDelivered int
		var senderFinished bool
		var expectedAcks int = cfg.MsgsPerPair
		recvNotify := make(chan struct{}, 1)
		ackNotify := make(chan struct{}, 1)

		notify := func(ch chan struct{}) {
			select {
			case ch <- struct{}{}:
			default:
			}
		}

		// Receiver goroutine: measures E2E delivery latency and completeness.
		receiversWG.Add(1)
		go func() {
			defer receiversWG.Done()
			for {
				stateMu.Lock()
				done := senderFinished && pairDelivered >= pairAcked
				stateMu.Unlock()
				if done {
					return
				}

				select {
				case f := <-p.recvWS.Inbox():
					if f.Command != gatewayv1.Command_COMMAND_PUSH_MSG {
						continue
					}
					var push gatewayv1.PushMsg
					if err := proto.Unmarshal(f.Payload, &push); err != nil {
						errorCount.Add(1)
						continue
					}
					if push.IsSelfSync || push.Message == nil || push.Message.ConversationId != p.convID {
						continue
					}
					now := time.Now()
					cMsgID := push.Message.ClientMsgId
					stateMu.Lock()
					if cMsgID == "" {
						cMsgID = msgIDToClientID[push.Message.MsgId]
					}
					if _, dup := deliveredIDs[cMsgID]; !dup && cMsgID != "" {
						deliveredIDs[cMsgID] = struct{}{}
						pairDelivered++
						if sentAt, ok := sentTimes[cMsgID]; ok {
							e2eRec.Record(now.Sub(sentAt))
						}
						deliveredCount.Add(1)
					}
					stateMu.Unlock()
				case <-recvNotify:
					// Re-check termination predicate on next loop iteration.
				case <-p.recvWS.Closed():
					return
				case <-ctx.Done():
					return
				}
			}
		}()

		// Sender + ACK reader goroutine.
		sendersWG.Add(1)
		go func() {
			defer sendersWG.Done()
			defer func() {
				stateMu.Lock()
				senderFinished = true
				stateMu.Unlock()
				notify(recvNotify)
			}()

			var ackWG sync.WaitGroup
			ackWG.Add(1)
			go func() {
				defer ackWG.Done()
				resolved := 0
				for {
					stateMu.Lock()
					target := expectedAcks
					stateMu.Unlock()
					if resolved >= target {
						return
					}

					select {
					case f := <-p.senderWS.Inbox():
						switch f.Command {
						case gatewayv1.Command_COMMAND_SEND_MSG_ACK:
							var ack gatewayv1.SendMsgAck
							if err := proto.Unmarshal(f.Payload, &ack); err != nil {
								errorCount.Add(1)
								ackFailedCount.Add(1)
								resolved++
								continue
							}
							now := time.Now()
							stateMu.Lock()
							if sentAt, ok := sentTimes[ack.ClientMsgId]; ok {
								ackRec.Record(now.Sub(sentAt))
							}
							if ack.MsgId != 0 && ack.ClientMsgId != "" {
								msgIDToClientID[ack.MsgId] = ack.ClientMsgId
							}
							pairAcked++
							stateMu.Unlock()
							ackedCount.Add(1)
							resolved++
						case gatewayv1.Command_COMMAND_ERROR:
							var ep gatewayv1.ErrorPayload
							_ = proto.Unmarshal(f.Payload, &ep)
							if ep.Code == 429 {
								rateLimitedCount.Add(1)
							}
							ackFailedCount.Add(1)
							errorCount.Add(1)
							resolved++
						}
					case <-ackNotify:
						// Re-check resolved >= expectedAcks.
					case <-p.senderWS.Closed():
						stateMu.Lock()
						remaining := expectedAcks - resolved
						stateMu.Unlock()
						if remaining > 0 {
							ackFailedCount.Add(int64(remaining))
							errorCount.Add(int64(remaining))
						}
						return
					case <-ctx.Done():
						stateMu.Lock()
						remaining := expectedAcks - resolved
						stateMu.Unlock()
						if remaining > 0 {
							ackFailedCount.Add(int64(remaining))
							errorCount.Add(int64(remaining))
						}
						return
					}
				}
			}()

			var ticker *time.Ticker
			if cfg.RatePerSender > 0 {
				interval := time.Duration(float64(time.Second) / cfg.RatePerSender)
				if interval < time.Microsecond {
					interval = time.Microsecond
				}
				ticker = time.NewTicker(interval)
				defer ticker.Stop()
			}

			for m := 0; m < cfg.MsgsPerPair; m++ {
				if ticker != nil && m > 0 {
					select {
					case <-ticker.C:
					case <-ctx.Done():
						stateMu.Lock()
						unsent := cfg.MsgsPerPair - m
						expectedAcks -= unsent
						stateMu.Unlock()
						ackFailedCount.Add(int64(unsent))
						errorCount.Add(int64(unsent))
						notify(ackNotify)
						ackWG.Wait()
						return
					}
				}

				cMsgID := fmt.Sprintf("bench-p%d-m%d-%s", p.index, m, uuid.NewString()[:8])
				now := time.Now()
				stateMu.Lock()
				sentTimes[cMsgID] = now
				stateMu.Unlock()

				ext := map[string]string{
					"client_send_ns": strconv.FormatInt(now.UnixNano(), 10),
				}
				body := fmt.Sprintf("bench pair=%d seq=%d", p.index, m+1)
				if err := p.senderWS.SendTextMessage(cMsgID, cMsgID, p.convID, p.receiver.UserID, body, ext); err != nil {
					stateMu.Lock()
					expectedAcks--
					stateMu.Unlock()
					ackFailedCount.Add(1)
					errorCount.Add(1)
					notify(ackNotify)
					continue
				}
				sentCount.Add(1)
			}

			ackWG.Wait()
		}()
	}

	sendersWG.Wait()
	uplinkDoneTime.Store(time.Since(benchStart).Nanoseconds())
	receiversWG.Wait()
	totalElapsed := time.Since(benchStart)

	uplinkSec := float64(uplinkDoneTime.Load()) / 1e9
	if uplinkSec <= 0 {
		uplinkSec = totalElapsed.Seconds()
	}

	acked := ackedCount.Load()
	delivered := deliveredCount.Load()
	ackFailed := ackFailedCount.Load()
	errTotal := errorCount.Load()

	var throughput float64
	if uplinkSec > 0 {
		throughput = float64(acked) / uplinkSec
	}

	var completeness float64
	if acked > 0 {
		completeness = 100.0 * float64(delivered) / float64(acked)
	}

	passed := ackFailed == 0 && errTotal == 0 && acked == int64(totalTargetMsgs) && delivered == acked

	return &metrics.BenchReport{
		APIURL:                  cfg.APIURL,
		Gateways:                wsURLs,
		Pairs:                   cfg.Pairs,
		ActiveConnections:       2 * cfg.Pairs,
		MsgsPerPair:             cfg.MsgsPerPair,
		TotalTargetMsgs:         totalTargetMsgs,
		RatePerSender:           cfg.RatePerSender,
		DurationMs:              float64(totalElapsed.Nanoseconds()) / 1e6,
		ConnectAuth:             connectRec.Summary(),
		SendAckRTT:              ackRec.Summary(),
		E2ELatency:              e2eRec.Summary(),
		SentCount:               sentCount.Load(),
		AckedCount:              acked,
		DeliveredCount:          delivered,
		AckFailedCount:          ackFailed,
		RateLimitedCount:        rateLimitedCount.Load(),
		ErrorCount:              errTotal,
		UplinkThroughputMsgSec:  throughput,
		DeliveryCompletenessPct: completeness,
		Passed:                  passed,
	}, nil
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
	return sessions, nil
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
	return firstErr
}
