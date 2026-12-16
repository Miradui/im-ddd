package capacity

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
	"github.com/hxf/im-ddd/clients/cli-bench/internal/bench"
	"github.com/hxf/im-ddd/clients/cli-bench/internal/client"
	"github.com/hxf/im-ddd/clients/cli-bench/internal/metrics"
)

// Run dispatches the requested M6.5 capacity scenario.
func Run(parentCtx context.Context, cfg Config) (*Report, error) {
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Minute
	}
	if cfg.AuthWorkers <= 0 {
		cfg.AuthWorkers = 32
	}
	if cfg.DialWorkers <= 0 {
		cfg.DialWorkers = 128
	}

	ctx, cancel := context.WithTimeout(parentCtx, cfg.Timeout)
	defer cancel()

	httpCli := client.NewHTTPClient(cfg.APIURL, 20*time.Second)
	wsURLs := cfg.WSURLs
	if len(wsURLs) == 0 {
		wsURLs = httpCli.DiscoverWSEndpoints(ctx)
	}
	if len(wsURLs) == 0 {
		return nil, errors.New("no WebSocket gateway URLs available")
	}
	cfg.WSURLs = wsURLs

	scraper := NewScraper(cfg.MetricTargets)

	switch strings.ToLower(strings.TrimSpace(cfg.Scenario)) {
	case "idle":
		return runIdle(ctx, httpCli, scraper, cfg)
	case "single":
		return runSingle(ctx, scraper, cfg)
	case "hotspot":
		return runHotspot(ctx, httpCli, scraper, cfg)
	case "group":
		return runGroup(ctx, httpCli, scraper, cfg)
	case "multidevice":
		return runMultiDevice(ctx, httpCli, scraper, cfg)
	case "reconnect":
		return runReconnect(ctx, httpCli, scraper, cfg)
	case "soak":
		return runSoak(ctx, httpCli, scraper, cfg)
	default:
		return nil, fmt.Errorf("unknown capacity scenario %q (expected: idle | single | hotspot | group | multidevice | reconnect | soak)", cfg.Scenario)
	}
}

func provisionUsers(ctx context.Context, httpCli *client.HTTPClient, prefix string, count, workers int) ([]*client.AuthSession, error) {
	if count <= 0 {
		return nil, nil
	}
	if workers > count {
		workers = count
	}
	sessions := make([]*client.AuthSession, count)
	jobs := make(chan int, count)
	for i := 0; i < count; i++ {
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
				uprefix := fmt.Sprintf("%s%d", prefix, idx)
				devID := fmt.Sprintf("%s-dev-%d", prefix, idx)
				sess, err := httpCli.RegisterAndLogin(ctx, uprefix, "StrongPass!2026", devID)
				if err != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("provision user %d: %w", idx, err)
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

type dialedConn struct {
	ws       *client.WSClient
	session  *client.AuthSession
	deviceID string
	wsURL    string
}

func dialMany(
	ctx context.Context,
	sessions []*client.AuthSession,
	totalConns int,
	wsURLs []string,
	workers int,
	opts client.DialOptions,
	rec *metrics.Recorder,
) ([]*dialedConn, int64, error) {
	if totalConns <= 0 || len(sessions) == 0 {
		return nil, 0, nil
	}
	if workers > totalConns {
		workers = totalConns
	}
	conns := make([]*dialedConn, totalConns)
	jobs := make(chan int, totalConns)
	for i := 0; i < totalConns; i++ {
		jobs <- i
	}
	close(jobs)

	var (
		wg       sync.WaitGroup
		errCount atomic.Int64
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
				sess := sessions[idx%len(sessions)]
				devID := sess.DeviceID
				if totalConns > len(sessions) {
					devID = fmt.Sprintf("cap-%d-d%d", sess.UserID, idx/len(sessions))
				}
				localOpts := opts
				localOpts.DeviceID = devID
				wsURL := wsURLs[idx%len(wsURLs)]
				wsCli, lat, err := client.DialAndAuthWithOptions(ctx, wsURL, sess, localOpts)
				if err != nil {
					errCount.Add(1)
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("dial conn %d -> %s: %w", idx, wsURL, err)
					}
					errMu.Unlock()
					continue
				}
				if rec != nil {
					rec.Record(lat)
				}
				conns[idx] = &dialedConn{
					ws:       wsCli,
					session:  sess,
					deviceID: devID,
					wsURL:    wsURL,
				}
			}
		}()
	}
	wg.Wait()
	return conns, errCount.Load(), firstErr
}

func closeDialedConns(conns []*dialedConn, abort bool) {
	if len(conns) == 0 {
		return
	}
	workers := 128
	if workers > len(conns) {
		workers = len(conns)
	}
	jobs := make(chan *dialedConn, len(conns))
	for _, c := range conns {
		if c != nil && c.ws != nil {
			jobs <- c
		}
	}
	close(jobs)

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for c := range jobs {
				if abort {
					c.ws.Abort()
				} else {
					_ = c.ws.Close()
				}
			}
		}()
	}
	wg.Wait()
}

func createPopulatedGroup(ctx context.Context, httpCli *client.HTTPClient, owner *client.AuthSession, allSessions []*client.AuthSession, name string) (*client.GroupInfo, error) {
	memberIDs := make([]uint64, 0, len(allSessions))
	for _, s := range allSessions {
		if s.UserID != owner.UserID {
			memberIDs = append(memberIDs, s.UserID)
		}
	}
	const chunkSize = 200
	firstEnd := min(len(memberIDs), chunkSize)
	grp, err := httpCli.CreateGroup(ctx, owner.AccessToken, name, memberIDs[:firstEnd])
	if err != nil {
		return nil, fmt.Errorf("create group: %w", err)
	}
	for start := firstEnd; start < len(memberIDs); start += chunkSize {
		end := min(start+chunkSize, len(memberIDs))
		grp, err = httpCli.InviteMembers(ctx, owner.AccessToken, grp.GroupID, memberIDs[start:end])
		if err != nil {
			return nil, fmt.Errorf("invite members [%d:%d]: %w", start, end, err)
		}
	}
	return grp, nil
}

// runSingle wraps bench.Run with Prometheus before/after resource metrics.
func runSingle(ctx context.Context, scraper *Scraper, cfg Config) (*Report, error) {
	if cfg.Pairs <= 0 {
		cfg.Pairs = 100
	}
	if cfg.MsgsPerSender <= 0 {
		cfg.MsgsPerSender = 25
	}
	started := time.Now()
	before := scraper.ScrapeAll(ctx)
	br, err := bench.Run(ctx, bench.Config{
		APIURL:        cfg.APIURL,
		WSURLs:        cfg.WSURLs,
		Pairs:         cfg.Pairs,
		MsgsPerPair:   cfg.MsgsPerSender,
		RatePerSender: cfg.RatePerSender,
		Timeout:       cfg.Timeout,
		AuthWorkers:   cfg.AuthWorkers,
	})
	if err != nil {
		return nil, err
	}
	peak := scraper.ScrapeAll(ctx)
	time.Sleep(1 * time.Second)
	after := scraper.ScrapeAll(ctx)

	return &Report{
		Scenario:            "single",
		APIURL:              cfg.APIURL,
		Gateways:            cfg.WSURLs,
		StartedAt:           started,
		DurationMs:          br.DurationMs,
		ActiveConnections:   br.ActiveConnections,
		SentCount:           br.SentCount,
		AckedCount:          br.AckedCount,
		ExpectedDeliveries:  int64(br.TotalTargetMsgs),
		ActualDeliveries:    br.DeliveredCount,
		DuplicateCount:      br.DuplicateAckCount + br.DuplicatePushCount,
		ErrorCount:          br.ErrorCount + br.InvalidAckCount + br.InvalidPushCount,
		RateLimitedCount:    br.RateLimitedCount,
		CompletenessRatio:   br.DeliveryCompletenessPct / 100.0,
		ThroughputMsgPerSec: br.UplinkThroughputMsgSec,
		DeliveryPerSec:      br.DeliveryThroughputMsgSec,
		ConnectAuth:         br.ConnectAuth,
		SendAckRTT:          br.SendAckRTT,
		DeliveryLatency:     br.E2ELatency,
		Services:            ComputeServiceDeltas(before, peak, after),
		Passed:              br.Passed,
	}, nil
}

// runIdle holds N authenticated WebSocket connections across gateways with heartbeats
// and runs cross-gateway probe messages while measuring per-connection resource cost.
func runIdle(ctx context.Context, httpCli *client.HTTPClient, scraper *Scraper, cfg Config) (*Report, error) {
	if cfg.Conns <= 0 {
		cfg.Conns = 1000
	}
	if cfg.Users <= 0 {
		cfg.Users = min(cfg.Conns, 1000)
	}
	if cfg.Hold <= 0 {
		cfg.Hold = 20 * time.Second
	}
	if cfg.Heartbeat <= 0 {
		cfg.Heartbeat = 25 * time.Second
	}
	if cfg.ProbeMsgs <= 0 {
		cfg.ProbeMsgs = 20
	}

	started := time.Now()
	provStart := time.Now()
	sessions, err := provisionUsers(ctx, httpCli, "idleu", cfg.Users, cfg.AuthWorkers)
	if err != nil {
		return nil, err
	}
	probeSessions, err := provisionUsers(ctx, httpCli, "idlep", 2, 2)
	if err != nil {
		return nil, err
	}
	provMs := float64(time.Since(provStart).Microseconds()) / 1000.0

	before := scraper.ScrapeAll(ctx)
	runStart := time.Now()

	connRec := metrics.NewRecorder(cfg.Conns)
	opts := client.DialOptions{
		InboxSize:        16,
		ReadBufferSize:   1024,
		WriteBufferSize:  1024,
		HandshakeTimeout: 15 * time.Second,
		AuthTimeout:      15 * time.Second,
	}
	conns, dialErrs, firstDialErr := dialMany(ctx, sessions, cfg.Conns, cfg.WSURLs, cfg.DialWorkers, opts, connRec)
	defer closeDialedConns(conns, false)

	// Connect dedicated cross-gateway probe pair while N idle connections are held.
	probeSenderWS, _, err := client.DialAndAuth(ctx, cfg.WSURLs[0], probeSessions[0])
	if err != nil {
		return nil, fmt.Errorf("dial probe sender: %w", err)
	}
	defer probeSenderWS.Close()
	probeRecvWS, _, err := client.DialAndAuth(ctx, cfg.WSURLs[len(cfg.WSURLs)-1], probeSessions[1])
	if err != nil {
		return nil, fmt.Errorf("dial probe receiver: %w", err)
	}
	defer probeRecvWS.Close()

	// Start staggered heartbeats & lightweight inbox drainers for held connections.
	hbCtx, hbCancel := context.WithCancel(ctx)
	defer hbCancel()

	var droppedConns atomic.Int64
	activeCount := 0
	for i, c := range conns {
		if c == nil || c.ws == nil {
			continue
		}
		activeCount++
		go func(idx int, wsCli *client.WSClient) {
			jitter := time.Duration(rand.Int63n(int64(max(time.Second, cfg.Heartbeat))))
			timer := time.NewTimer(jitter)
			defer timer.Stop()
			for {
				select {
				case <-hbCtx.Done():
					return
				case <-wsCli.Closed():
					droppedConns.Add(1)
					return
				case <-wsCli.Inbox():
				case <-timer.C:
					_ = wsCli.SendPing()
					timer.Reset(cfg.Heartbeat)
				}
			}
		}(i, c.ws)
	}

	// Hold idle connections for half the window, send probe messages, then hold remainder.
	halfHold := cfg.Hold / 2
	if halfHold > 0 {
		select {
		case <-time.After(halfHold):
		case <-ctx.Done():
		}
	}

	ackRec, delRec, probeSent, probeAcked, probeDel, probeErrs := runProbePair(
		ctx, probeSenderWS, probeRecvWS, probeSessions[0], probeSessions[1], cfg.ProbeMsgs,
	)

	if halfHold > 0 {
		select {
		case <-time.After(halfHold):
		case <-ctx.Done():
		}
	}

	// Scrape peak metrics BEFORE tearing down the N connections.
	peak := scraper.ScrapeAll(ctx)
	hbCancel()
	closeDialedConns(conns, false)
	_ = probeSenderWS.Close()
	_ = probeRecvWS.Close()

	// Allow gateway defer cleanup (UnregisterSession + GC) to settle before final snapshot.
	time.Sleep(3 * time.Second)
	after := scraper.ScrapeAll(ctx)

	deltas := ComputeServiceDeltas(before, peak, after)
	notes := computeIdleCostNotes(deltas, activeCount)
	if firstDialErr != nil {
		notes = append(notes, "first_dial_error: "+firstDialErr.Error())
	}

	totalErrs := dialErrs + droppedConns.Load() + probeErrs
	comp := 0.0
	if probeSent > 0 {
		comp = float64(probeDel) / float64(probeSent)
	}

	return &Report{
		Scenario:            "idle",
		APIURL:              cfg.APIURL,
		Gateways:            cfg.WSURLs,
		StartedAt:           started,
		DurationMs:          float64(time.Since(runStart).Microseconds()) / 1000.0,
		ProvisionDurationMs: provMs,
		ActiveConnections:   activeCount,
		TargetConnections:   cfg.Conns,
		SentCount:           probeSent,
		AckedCount:          probeAcked,
		ExpectedDeliveries:  probeSent,
		ActualDeliveries:    probeDel,
		ErrorCount:          totalErrs,
		CompletenessRatio:   comp,
		ConnectAuth:         connRec.Summary(),
		SendAckRTT:          ackRec.Summary(),
		DeliveryLatency:     delRec.Summary(),
		Notes:               notes,
		Services:            deltas,
		Passed:              activeCount == cfg.Conns && totalErrs == 0 && probeDel == probeSent,
	}, nil
}

func computeIdleCostNotes(deltas []ServiceDelta, conns int) []string {
	if conns <= 0 {
		return nil
	}
	var gwHeapDeltaMiB, gwRSSDeltaMiB, gwGoroutineDelta float64
	var gwCount int
	for _, d := range deltas {
		if strings.HasPrefix(d.Service, "gateway-") {
			gwHeapDeltaMiB += max(0, d.PeakHeapMiB-d.BeforeHeapMiB)
			gwRSSDeltaMiB += max(0, d.PeakRSSMiB-d.BeforeRSSMiB)
			gwGoroutineDelta += max(0, d.PeakGoroutines-d.BeforeGoroutines)
			gwCount++
		}
	}
	if gwCount == 0 {
		return nil
	}
	heapKiBPerConn := (gwHeapDeltaMiB * 1024) / float64(conns)
	rssKiBPerConn := (gwRSSDeltaMiB * 1024) / float64(conns)
	gorPerConn := gwGoroutineDelta / float64(conns)
	return []string{
		fmt.Sprintf("Gateway idle cost across %d nodes (%d conns): heap=%.2f KiB/conn, rss=%.2f KiB/conn, goroutines=%.2f/conn",
			gwCount, conns, heapKiBPerConn, rssKiBPerConn, gorPerConn),
	}
}

func runProbePair(
	ctx context.Context,
	senderWS, recvWS *client.WSClient,
	sender, recv *client.AuthSession,
	count int,
) (ackRec, delRec *metrics.Recorder, sent, acked, delivered, errs int64) {
	ackRec = metrics.NewRecorder(count)
	delRec = metrics.NewRecorder(count)
	convID := client.SingleConvID(sender.UserID, recv.UserID)

	for i := 0; i < count && ctx.Err() == nil; i++ {
		clientMsgID := fmt.Sprintf("probe-%d-%s", i, uuid.NewString()[:8])
		reqID := uuid.NewString()
		t0 := time.Now()
		if err := senderWS.SendTextMessage(reqID, clientMsgID, convID, recv.UserID, fmt.Sprintf("probe %d", i), nil); err != nil {
			errs++
			continue
		}
		sent++

		waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		f, err := senderWS.WaitCommand(waitCtx, gatewayv1.Command_COMMAND_SEND_MSG_ACK)
		cancel()
		if err != nil {
			errs++
			continue
		}
		var ack gatewayv1.SendMsgAck
		if proto.Unmarshal(f.Payload, &ack) != nil || ack.MsgId == 0 {
			errs++
			continue
		}
		ackRec.Record(time.Since(t0))
		acked++

		// Wait for matching PushMsg on receiver.
		delDeadline := time.NewTimer(10 * time.Second)
		matched := false
		for !matched {
			select {
			case rf := <-recvWS.Inbox():
				if rf.Command != gatewayv1.Command_COMMAND_PUSH_MSG {
					continue
				}
				var push gatewayv1.PushMsg
				if proto.Unmarshal(rf.Payload, &push) == nil && push.GetMessage().GetMsgId() == ack.MsgId {
					delRec.Record(time.Since(t0))
					delivered++
					matched = true
				}
			case <-delDeadline.C:
				errs++
				matched = true
			case <-ctx.Done():
				errs++
				matched = true
			}
		}
		delDeadline.Stop()
	}
	return ackRec, delRec, sent, acked, delivered, errs
}

// runHotspot hammers a single conversation simultaneously from multiple senders to stress
// sequence allocation contention, single-partition Kafka ordering, and zero-gap contiguity.
func runHotspot(ctx context.Context, httpCli *client.HTTPClient, scraper *Scraper, cfg Config) (*Report, error) {
	if cfg.Senders <= 0 {
		cfg.Senders = 10
	}
	if cfg.MsgsPerSender <= 0 {
		cfg.MsgsPerSender = 30
	}
	cfg.Members = cfg.Senders + 1
	rep, err := runGroupInternal(ctx, httpCli, scraper, cfg, "hotspot")
	return rep, err
}

// runGroup exercises 100-member (WriteFanout) or 1000-member (ReadFanout) group fanout.
func runGroup(ctx context.Context, httpCli *client.HTTPClient, scraper *Scraper, cfg Config) (*Report, error) {
	if cfg.Members <= 0 {
		cfg.Members = 100
	}
	if cfg.Senders <= 0 {
		cfg.Senders = 5
	}
	if cfg.MsgsPerSender <= 0 {
		cfg.MsgsPerSender = 10
	}
	if cfg.Senders > cfg.Members {
		cfg.Senders = cfg.Members
	}
	return runGroupInternal(ctx, httpCli, scraper, cfg, "group")
}

func runGroupInternal(ctx context.Context, httpCli *client.HTTPClient, scraper *Scraper, cfg Config, scenarioName string) (*Report, error) {
	started := time.Now()
	provStart := time.Now()

	sessions, err := provisionUsers(ctx, httpCli, "grpu", cfg.Members, cfg.AuthWorkers)
	if err != nil {
		return nil, err
	}
	grp, err := createPopulatedGroup(ctx, httpCli, sessions[0], sessions, fmt.Sprintf("cap-%s-%d", scenarioName, cfg.Members))
	if err != nil {
		return nil, err
	}
	convID := client.GroupConvID(grp.GroupID)
	fanoutName := "WRITE"
	if grp.FanoutMode == int32(commonv1.FanoutMode_FANOUT_MODE_READ) {
		fanoutName = "READ"
	}
	provMs := float64(time.Since(provStart).Microseconds()) / 1000.0

	totalTargetSent := cfg.Senders * cfg.MsgsPerSender
	expectedDeliveries := int64(totalTargetSent) * int64(cfg.Members-1)

	before := scraper.ScrapeAll(ctx)
	runStart := time.Now()

	connRec := metrics.NewRecorder(cfg.Members)
	inboxCap := max(128, totalTargetSent*2+32)
	conns, dialErrs, dialErr := dialMany(ctx, sessions, cfg.Members, cfg.WSURLs, cfg.DialWorkers, client.DialOptions{
		InboxSize:        inboxCap,
		ReadBufferSize:   1024,
		WriteBufferSize:  1024,
		HandshakeTimeout: 15 * time.Second,
		AuthTimeout:      15 * time.Second,
	}, connRec)
	defer closeDialedConns(conns, false)
	if dialErr != nil {
		return nil, dialErr
	}

	// Shared send timestamp maps keyed by clientMsgID / msgID / seq.
	var (
		mu          sync.RWMutex
		sendTimeCID = make(map[string]time.Time, totalTargetSent)
		sendTimeMID = make(map[uint64]time.Time, totalTargetSent)
		sendTimeSeq = make(map[uint64]time.Time, totalTargetSent)
		senderBySeq = make(map[uint64]uint64, totalTargetSent)
		ackedSeqs   = make(map[uint64]struct{}, totalTargetSent)

		sentCount        atomic.Int64
		ackedCount       atomic.Int64
		deliveredCount   atomic.Int64
		duplicateCount   atomic.Int64
		errorCount       atomic.Int64
		rateLimitedCount atomic.Int64
	)
	errorCount.Add(dialErrs)

	ackRec := metrics.NewRecorder(totalTargetSent)
	delRec := metrics.NewRecorder(min(int(expectedDeliveries), 100000))
	sampleStep := int64(1)
	if expectedDeliveries > 100000 {
		sampleStep = expectedDeliveries / 100000
	}

	isReadFanout := grp.FanoutMode == int32(commonv1.FanoutMode_FANOUT_MODE_READ)

	// Start receivers for every member BEFORE sending starts.
	obsCtx, obsCancel := context.WithCancel(ctx)
	defer obsCancel()

	var (
		obsWG      sync.WaitGroup
		allDelDone = make(chan struct{})
		delDoneOnce sync.Once
	)
	checkDelDone := func(cur int64) {
		if cur >= expectedDeliveries {
			delDoneOnce.Do(func() { close(allDelDone) })
		}
	}

	for idx, c := range conns {
		uid := c.session.UserID
		isSender := idx < cfg.Senders
		obsWG.Add(1)
		go func(wsCli *client.WSClient, userID uint64, senderFlag bool) {
			defer obsWG.Done()
			seenMsg := make(map[uint64]struct{}, totalTargetSent)
			seenSeq := make(map[uint64]struct{}, totalTargetSent)
			for {
				select {
				case <-obsCtx.Done():
					return
				case <-wsCli.Closed():
					return
				case f, ok := <-wsCli.Inbox():
					if !ok {
						return
					}
					now := time.Now()
					switch f.Command {
					case gatewayv1.Command_COMMAND_SEND_MSG_ACK:
						if !senderFlag {
							continue
						}
						var ack gatewayv1.SendMsgAck
						if proto.Unmarshal(f.Payload, &ack) != nil || ack.MsgId == 0 || ack.Seq == 0 {
							errorCount.Add(1)
							continue
						}
						mu.Lock()
						t0, ok := sendTimeCID[ack.ClientMsgId]
						if ok {
							sendTimeMID[ack.MsgId] = t0
							sendTimeSeq[ack.Seq] = t0
							senderBySeq[ack.Seq] = userID
						}
						if _, dup := ackedSeqs[ack.Seq]; dup {
							duplicateCount.Add(1)
						} else {
							ackedSeqs[ack.Seq] = struct{}{}
							ackedCount.Add(1)
						}
						mu.Unlock()
						if ok {
							ackRec.Record(now.Sub(t0))
						}
					case gatewayv1.Command_COMMAND_PUSH_MSG:
						if isReadFanout {
							continue
						}
						var push gatewayv1.PushMsg
						if proto.Unmarshal(f.Payload, &push) != nil {
							errorCount.Add(1)
							continue
						}
						m := push.GetMessage()
						if m == nil || m.GetConversationId() != convID {
							continue
						}
						if m.GetSenderId() == userID {
							continue
						}
						if _, dup := seenMsg[m.GetMsgId()]; dup {
							duplicateCount.Add(1)
							continue
						}
						seenMsg[m.GetMsgId()] = struct{}{}
						cur := deliveredCount.Add(1)
						if cur%sampleStep == 0 {
							mu.RLock()
							t0, ok := sendTimeMID[m.GetMsgId()]
							mu.RUnlock()
							if ok {
								delRec.Record(now.Sub(t0))
							}
						}
						checkDelDone(cur)
					case gatewayv1.Command_COMMAND_SYNC_NOTIFY:
						if !isReadFanout {
							continue
						}
						var sn gatewayv1.SyncNotify
						if proto.Unmarshal(f.Payload, &sn) != nil {
							errorCount.Add(1)
							continue
						}
						if sn.GetConversationId() != convID || sn.GetMaxSeq() == 0 {
							continue
						}
						mu.RLock()
						senderUID := senderBySeq[sn.GetMaxSeq()]
						t0, ok := sendTimeSeq[sn.GetMaxSeq()]
						mu.RUnlock()
						if senderUID == userID {
							continue
						}
						if _, dup := seenSeq[sn.GetMaxSeq()]; dup {
							duplicateCount.Add(1)
							continue
						}
						seenSeq[sn.GetMaxSeq()] = struct{}{}
						cur := deliveredCount.Add(1)
						if cur%sampleStep == 0 && ok {
							delRec.Record(now.Sub(t0))
						}
						checkDelDone(cur)
					case gatewayv1.Command_COMMAND_ERROR:
						var ep gatewayv1.ErrorPayload
						_ = proto.Unmarshal(f.Payload, &ep)
						if ep.Code == 429 {
							rateLimitedCount.Add(1)
						} else {
							errorCount.Add(1)
						}
					}
				}
			}
		}(c.ws, uid, isSender)
	}

	// Launch senders concurrently.
	sendStart := time.Now()
	var sendWG sync.WaitGroup
	for sIdx := 0; sIdx < cfg.Senders; sIdx++ {
		sendWG.Add(1)
		go func(idx int) {
			defer sendWG.Done()
			var ticker *time.Ticker
			if cfg.RatePerSender > 0 {
				interval := max(time.Microsecond, time.Duration(float64(time.Second)/cfg.RatePerSender))
				ticker = time.NewTicker(interval)
				defer ticker.Stop()
			}
			c := conns[idx]
			for m := 0; m < cfg.MsgsPerSender && ctx.Err() == nil; m++ {
				if ticker != nil && m > 0 {
					select {
					case <-ticker.C:
					case <-ctx.Done():
						return
					}
				}
				cid := fmt.Sprintf("%s-s%d-m%d-%s", scenarioName, idx, m, uuid.NewString()[:8])
				mu.Lock()
				sendTimeCID[cid] = time.Now()
				mu.Unlock()
				if err := c.ws.SendGroupTextMessage(uuid.NewString(), cid, convID, grp.GroupID, fmt.Sprintf("%s sender=%d msg=%d", scenarioName, idx, m), nil); err != nil {
					errorCount.Add(1)
					continue
				}
				sentCount.Add(1)
			}
		}(sIdx)
	}
	sendWG.Wait()

	// Wait for all ACKs and fanout deliveries (bounded wait).
	waitDeadline := time.NewTimer(60 * time.Second)
	defer waitDeadline.Stop()
	select {
	case <-allDelDone:
	case <-waitDeadline.C:
	case <-ctx.Done():
	}
	// Brief drain to catch any trailing ACKs when ReadFanout SyncNotify arrives slightly before ACK map fills.
	for i := 0; i < 20 && ackedCount.Load() < sentCount.Load(); i++ {
		time.Sleep(50 * time.Millisecond)
	}
	workDuration := time.Since(sendStart)

	peak := scraper.ScrapeAll(ctx)
	obsCancel()
	obsWG.Wait()

	// For ReadFanout groups, sample receivers and verify SyncMessages returns all messages contiguously.
	pullVerified := 0
	if isReadFanout {
		pullSamples := cfg.PullVerify
		if pullSamples <= 0 {
			pullSamples = min(10, cfg.Members)
		}
		for i := 0; i < pullSamples && i < len(sessions); i++ {
			msgs, _, err := httpCli.SyncMessages(ctx, sessions[i].AccessToken, convID, 1, 0, totalTargetSent+20)
			if err == nil && len(msgs) == int(ackedCount.Load()) {
				pullVerified++
			}
		}
	}

	closeDialedConns(conns, false)
	time.Sleep(2 * time.Second)
	after := scraper.ScrapeAll(ctx)

	// Verify strict sequence contiguity 1..ackedCount.
	mu.RLock()
	contiguous := isContiguousSeqs(ackedSeqs)
	mu.RUnlock()

	comp := 0.0
	if expectedDeliveries > 0 {
		comp = float64(deliveredCount.Load()) / float64(expectedDeliveries)
	}
	durSec := workDuration.Seconds()
	var msgThroughput, delThroughput float64
	if durSec > 0 {
		msgThroughput = float64(ackedCount.Load()) / durSec
		delThroughput = float64(deliveredCount.Load()) / durSec
	}

	notes := []string{
		fmt.Sprintf("group_id=%d members=%d senders=%d msgs/sender=%d fanout=%s seq_contiguous=%v",
			grp.GroupID, cfg.Members, cfg.Senders, cfg.MsgsPerSender, fanoutName, contiguous),
	}
	if isReadFanout {
		notes = append(notes, fmt.Sprintf("ReadFanout SyncMessages pull verified on %d sampled receivers", pullVerified))
	}

	passed := ackedCount.Load() == int64(totalTargetSent) &&
		deliveredCount.Load() == expectedDeliveries &&
		contiguous &&
		errorCount.Load() == 0 &&
		duplicateCount.Load() == 0 &&
		(!isReadFanout || pullVerified > 0)

	return &Report{
		Scenario:            scenarioName,
		APIURL:              cfg.APIURL,
		Gateways:            cfg.WSURLs,
		StartedAt:           started,
		DurationMs:          float64(time.Since(runStart).Microseconds()) / 1000.0,
		ProvisionDurationMs: provMs,
		ActiveConnections:   cfg.Members,
		FanoutMode:          fanoutName,
		SentCount:           sentCount.Load(),
		AckedCount:          ackedCount.Load(),
		ExpectedDeliveries:  expectedDeliveries,
		ActualDeliveries:    deliveredCount.Load(),
		DuplicateCount:      duplicateCount.Load(),
		ErrorCount:          errorCount.Load(),
		RateLimitedCount:    rateLimitedCount.Load(),
		SeqContiguous:       &contiguous,
		PullVerified:        pullVerified,
		CompletenessRatio:   comp,
		ThroughputMsgPerSec: msgThroughput,
		DeliveryPerSec:      delThroughput,
		ConnectAuth:         connRec.Summary(),
		SendAckRTT:          ackRec.Summary(),
		DeliveryLatency:     delRec.Summary(),
		Notes:               notes,
		Services:            ComputeServiceDeltas(before, peak, after),
		Passed:              passed,
	}, nil
}

func isContiguousSeqs(seqs map[uint64]struct{}) bool {
	if len(seqs) == 0 {
		return false
	}
	sorted := make([]uint64, 0, len(seqs))
	for s := range seqs {
		sorted = append(sorted, s)
	}
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	for i, s := range sorted {
		if s != uint64(i+1) {
			return false
		}
	}
	return true
}

// runMultiDevice connects multiple devices per user across gateways and verifies peer push + self-sync
// (and zero echo back to the source device).
func runMultiDevice(ctx context.Context, httpCli *client.HTTPClient, scraper *Scraper, cfg Config) (*Report, error) {
	if cfg.Pairs <= 0 {
		cfg.Pairs = 20
	}
	if cfg.Devices <= 0 {
		cfg.Devices = 3
	}
	if cfg.MsgsPerSender <= 0 {
		cfg.MsgsPerSender = 10
	}

	started := time.Now()
	provStart := time.Now()
	totalUsers := cfg.Pairs * 2
	sessions, err := provisionUsers(ctx, httpCli, "mdu", totalUsers, cfg.AuthWorkers)
	if err != nil {
		return nil, err
	}
	provMs := float64(time.Since(provStart).Microseconds()) / 1000.0

	before := scraper.ScrapeAll(ctx)
	runStart := time.Now()

	totalConns := totalUsers * cfg.Devices
	connRec := metrics.NewRecorder(totalConns)

	// Dial devices per user spread across gateways.
	userConns := make([][]*client.WSClient, totalUsers)
	var (
		dialWG   sync.WaitGroup
		dialMu   sync.Mutex
		dialErr  error
		allConns = make([]*dialedConn, 0, totalConns)
	)
	sem := make(chan struct{}, cfg.DialWorkers)
	for u := 0; u < totalUsers; u++ {
		userConns[u] = make([]*client.WSClient, cfg.Devices)
		for d := 0; d < cfg.Devices; d++ {
			dialWG.Add(1)
			go func(uidx, didx int) {
				defer dialWG.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				wsURL := cfg.WSURLs[(uidx*cfg.Devices+didx)%len(cfg.WSURLs)]
				devID := fmt.Sprintf("md-u%d-d%d", uidx, didx)
				wsCli, lat, err := client.DialAndAuthWithOptions(ctx, wsURL, sessions[uidx], client.DialOptions{
					InboxSize: 256,
					DeviceID:  devID,
				})
				if err != nil {
					dialMu.Lock()
					if dialErr == nil {
						dialErr = err
					}
					dialMu.Unlock()
					return
				}
				connRec.Record(lat)
				dialMu.Lock()
				userConns[uidx][didx] = wsCli
				allConns = append(allConns, &dialedConn{ws: wsCli, session: sessions[uidx], deviceID: devID, wsURL: wsURL})
				dialMu.Unlock()
			}(u, d)
		}
	}
	dialWG.Wait()
	defer closeDialedConns(allConns, false)
	if dialErr != nil {
		return nil, dialErr
	}

	totalSentTarget := cfg.Pairs * cfg.MsgsPerSender
	expectedPeerDel := int64(totalSentTarget) * int64(cfg.Devices)
	expectedSelfSync := int64(totalSentTarget) * int64(cfg.Devices-1)
	expectedTotalDel := expectedPeerDel + expectedSelfSync

	var (
		mu             sync.RWMutex
		sendTimeCID    = make(map[string]time.Time, totalSentTarget)
		sendTimeMID    = make(map[uint64]time.Time, totalSentTarget)
		sentCount      atomic.Int64
		ackedCount     atomic.Int64
		peerDelCount   atomic.Int64
		selfSyncCount  atomic.Int64
		sourceEchoErrs atomic.Int64
		dupCount       atomic.Int64
		errCount       atomic.Int64
		allDone        = make(chan struct{})
		doneOnce       sync.Once
	)
	ackRec := metrics.NewRecorder(totalSentTarget)
	delRec := metrics.NewRecorder(int(expectedTotalDel))

	obsCtx, obsCancel := context.WithCancel(ctx)
	defer obsCancel()
	var obsWG sync.WaitGroup

	checkDone := func() {
		if peerDelCount.Load()+selfSyncCount.Load() >= expectedTotalDel {
			doneOnce.Do(func() { close(allDone) })
		}
	}

	for p := 0; p < cfg.Pairs; p++ {
		senderIdx := 2 * p
		peerIdx := 2*p + 1

		// Sender devices: device 0 is source (receives ACK, must NOT receive PushMsg); devices 1..D-1 receive IsSelfSync=true.
		for d := 0; d < cfg.Devices; d++ {
			obsWG.Add(1)
			go func(wsCli *client.WSClient, isSource bool) {
				defer obsWG.Done()
				seen := make(map[uint64]struct{}, cfg.MsgsPerSender)
				for {
					select {
					case <-obsCtx.Done():
						return
					case <-wsCli.Closed():
						return
					case f := <-wsCli.Inbox():
						now := time.Now()
						switch f.Command {
						case gatewayv1.Command_COMMAND_SEND_MSG_ACK:
							if !isSource {
								continue
							}
							var ack gatewayv1.SendMsgAck
							if proto.Unmarshal(f.Payload, &ack) != nil || ack.MsgId == 0 {
								errCount.Add(1)
								continue
							}
							mu.Lock()
							t0, ok := sendTimeCID[ack.ClientMsgId]
							if ok {
								sendTimeMID[ack.MsgId] = t0
							}
							mu.Unlock()
							if ok {
								ackRec.Record(now.Sub(t0))
							}
							ackedCount.Add(1)
						case gatewayv1.Command_COMMAND_PUSH_MSG:
							var push gatewayv1.PushMsg
							if proto.Unmarshal(f.Payload, &push) != nil {
								errCount.Add(1)
								continue
							}
							if isSource {
								sourceEchoErrs.Add(1)
								continue
							}
							if !push.IsSelfSync {
								errCount.Add(1)
								continue
							}
							mid := push.GetMessage().GetMsgId()
							if _, dup := seen[mid]; dup {
								dupCount.Add(1)
								continue
							}
							seen[mid] = struct{}{}
							mu.RLock()
							t0, ok := sendTimeMID[mid]
							mu.RUnlock()
							if ok {
								delRec.Record(now.Sub(t0))
							}
							selfSyncCount.Add(1)
							checkDone()
						case gatewayv1.Command_COMMAND_ERROR:
							errCount.Add(1)
						}
					}
				}
			}(userConns[senderIdx][d], d == 0)
		}

		// Peer devices: all devices receive IsSelfSync=false.
		for d := 0; d < cfg.Devices; d++ {
			obsWG.Add(1)
			go func(wsCli *client.WSClient) {
				defer obsWG.Done()
				seen := make(map[uint64]struct{}, cfg.MsgsPerSender)
				for {
					select {
					case <-obsCtx.Done():
						return
					case <-wsCli.Closed():
						return
					case f := <-wsCli.Inbox():
						now := time.Now()
						if f.Command != gatewayv1.Command_COMMAND_PUSH_MSG {
							continue
						}
						var push gatewayv1.PushMsg
						if proto.Unmarshal(f.Payload, &push) != nil {
							errCount.Add(1)
							continue
						}
						if push.IsSelfSync {
							errCount.Add(1)
							continue
						}
						mid := push.GetMessage().GetMsgId()
						if _, dup := seen[mid]; dup {
							dupCount.Add(1)
							continue
						}
						seen[mid] = struct{}{}
						mu.RLock()
						t0, ok := sendTimeMID[mid]
						mu.RUnlock()
						if ok {
							delRec.Record(now.Sub(t0))
						}
						peerDelCount.Add(1)
						checkDone()
					}
				}
			}(userConns[peerIdx][d])
		}
	}

	// Send concurrently from each pair's source device 0.
	sendStart := time.Now()
	var sendWG sync.WaitGroup
	for p := 0; p < cfg.Pairs; p++ {
		sendWG.Add(1)
		go func(pairIdx int) {
			defer sendWG.Done()
			s := sessions[2*pairIdx]
			r := sessions[2*pairIdx+1]
			convID := client.SingleConvID(s.UserID, r.UserID)
			wsCli := userConns[2*pairIdx][0]
			for m := 0; m < cfg.MsgsPerSender && ctx.Err() == nil; m++ {
				cid := fmt.Sprintf("md-p%d-m%d-%s", pairIdx, m, uuid.NewString()[:8])
				mu.Lock()
				sendTimeCID[cid] = time.Now()
				mu.Unlock()
				if err := wsCli.SendTextMessage(uuid.NewString(), cid, convID, r.UserID, fmt.Sprintf("md pair=%d msg=%d", pairIdx, m), nil); err != nil {
					errCount.Add(1)
					continue
				}
				sentCount.Add(1)
			}
		}(p)
	}
	sendWG.Wait()

	waitTimer := time.NewTimer(30 * time.Second)
	defer waitTimer.Stop()
	select {
	case <-allDone:
	case <-waitTimer.C:
	case <-ctx.Done():
	}
	workDur := time.Since(sendStart)

	peak := scraper.ScrapeAll(ctx)
	obsCancel()
	obsWG.Wait()
	closeDialedConns(allConns, false)
	time.Sleep(2 * time.Second)
	after := scraper.ScrapeAll(ctx)

	totalActualDel := peerDelCount.Load() + selfSyncCount.Load()
	totalErrs := errCount.Load() + sourceEchoErrs.Load()
	comp := 0.0
	if expectedTotalDel > 0 {
		comp = float64(totalActualDel) / float64(expectedTotalDel)
	}

	return &Report{
		Scenario:            "multidevice",
		APIURL:              cfg.APIURL,
		Gateways:            cfg.WSURLs,
		StartedAt:           started,
		DurationMs:          float64(time.Since(runStart).Microseconds()) / 1000.0,
		ProvisionDurationMs: provMs,
		ActiveConnections:   totalConns,
		SentCount:           sentCount.Load(),
		AckedCount:          ackedCount.Load(),
		ExpectedDeliveries:  expectedTotalDel,
		ActualDeliveries:    totalActualDel,
		SelfSyncDeliveries:  selfSyncCount.Load(),
		DuplicateCount:      dupCount.Load(),
		ErrorCount:          totalErrs,
		CompletenessRatio:   comp,
		ThroughputMsgPerSec: float64(ackedCount.Load()) / max(0.001, workDur.Seconds()),
		DeliveryPerSec:      float64(totalActualDel) / max(0.001, workDur.Seconds()),
		ConnectAuth:         connRec.Summary(),
		SendAckRTT:          ackRec.Summary(),
		DeliveryLatency:     delRec.Summary(),
		Notes: []string{
			fmt.Sprintf("pairs=%d devices/user=%d peer_deliveries=%d/%d self_sync=%d/%d source_echo_errs=%d",
				cfg.Pairs, cfg.Devices, peerDelCount.Load(), expectedPeerDel, selfSyncCount.Load(), expectedSelfSync, sourceEchoErrs.Load()),
		},
		Services: ComputeServiceDeltas(before, peak, after),
		Passed:   totalActualDel == expectedTotalDel && ackedCount.Load() == int64(totalSentTarget) && totalErrs == 0 && dupCount.Load() == 0,
	}, nil
}

// runReconnect abruptly tears down N active connections and reconnects them in waves,
// validating Presence Register/UnregisterCAS convergence and post-storm messaging health.
func runReconnect(ctx context.Context, httpCli *client.HTTPClient, scraper *Scraper, cfg Config) (*Report, error) {
	if cfg.Conns <= 0 {
		cfg.Conns = 1000
	}
	if cfg.Users <= 0 {
		cfg.Users = min(cfg.Conns, 1000)
	}
	if cfg.ReconnectWaves <= 0 {
		cfg.ReconnectWaves = 2
	}
	if cfg.ProbeMsgs <= 0 {
		cfg.ProbeMsgs = 20
	}

	started := time.Now()
	provStart := time.Now()
	sessions, err := provisionUsers(ctx, httpCli, "recu", cfg.Users, cfg.AuthWorkers)
	if err != nil {
		return nil, err
	}
	provMs := float64(time.Since(provStart).Microseconds()) / 1000.0

	before := scraper.ScrapeAll(ctx)
	runStart := time.Now()

	opts := client.DialOptions{
		InboxSize:        32,
		ReadBufferSize:   1024,
		WriteBufferSize:  1024,
		HandshakeTimeout: 15 * time.Second,
		AuthTimeout:      15 * time.Second,
	}

	initRec := metrics.NewRecorder(cfg.Conns)
	conns, totalErrs, _ := dialMany(ctx, sessions, cfg.Conns, cfg.WSURLs, cfg.DialWorkers, opts, initRec)

	reconnRec := metrics.NewRecorder(cfg.Conns * cfg.ReconnectWaves)
	waveNotes := make([]string, 0, cfg.ReconnectWaves)

	for wave := 1; wave <= cfg.ReconnectWaves && ctx.Err() == nil; wave++ {
		// Abruptly sever all N connections simultaneously.
		closeDialedConns(conns, true)
		wStart := time.Now()
		// Immediately dial all N connections back (stresses concurrent UnregisterCAS vs RegisterSession).
		var waveErrs int64
		conns, waveErrs, _ = dialMany(ctx, sessions, cfg.Conns, cfg.WSURLs, cfg.DialWorkers, opts, reconnRec)
		totalErrs += waveErrs
		waveNotes = append(waveNotes, fmt.Sprintf("wave %d: reconnected %d/%d in %.1f ms (errs=%d)",
			wave, cfg.Conns-int(waveErrs), cfg.Conns, float64(time.Since(wStart).Microseconds())/1000.0, waveErrs))
	}

	// Verify post-storm cross-gateway messaging using two reconnected users (guaranteed distinct users).
	var ackRec, delRec *metrics.Recorder
	var sent, acked, delivered, probeErrs int64
	if len(conns) >= 2 && conns[0] != nil && conns[1] != nil && conns[0].ws != nil && conns[1].ws != nil {
		ackRec, delRec, sent, acked, delivered, probeErrs = runProbePair(
			ctx, conns[0].ws, conns[1].ws, conns[0].session, conns[1].session, cfg.ProbeMsgs,
		)
		totalErrs += probeErrs
	} else {
		ackRec = metrics.NewRecorder(0)
		delRec = metrics.NewRecorder(0)
		totalErrs++
	}

	peak := scraper.ScrapeAll(ctx)
	closeDialedConns(conns, false)
	time.Sleep(3 * time.Second)
	after := scraper.ScrapeAll(ctx)

	activeCount := 0
	for _, c := range conns {
		if c != nil && c.ws != nil {
			activeCount++
		}
	}
	comp := 0.0
	if sent > 0 {
		comp = float64(delivered) / float64(sent)
	}

	return &Report{
		Scenario:            "reconnect",
		APIURL:              cfg.APIURL,
		Gateways:            cfg.WSURLs,
		StartedAt:           started,
		DurationMs:          float64(time.Since(runStart).Microseconds()) / 1000.0,
		ProvisionDurationMs: provMs,
		ActiveConnections:   activeCount,
		TargetConnections:   cfg.Conns,
		SentCount:           sent,
		AckedCount:          acked,
		ExpectedDeliveries:  sent,
		ActualDeliveries:    delivered,
		ErrorCount:          totalErrs,
		CompletenessRatio:   comp,
		ConnectAuth:         initRec.Summary(),
		ReconnectLatency:    reconnRec.Summary(),
		SendAckRTT:          ackRec.Summary(),
		DeliveryLatency:     delRec.Summary(),
		Notes:               waveNotes,
		Services:            ComputeServiceDeltas(before, peak, after),
		Passed:              activeCount == cfg.Conns && totalErrs == 0 && delivered == sent,
	}, nil
}
