package capacity

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
	"github.com/hxf/im-ddd/clients/cli-bench/internal/client"
	"github.com/hxf/im-ddd/clients/cli-bench/internal/metrics"
)

// runSoak executes a sustained mixed workload (steady single-chat traffic + periodic burst floods
// + optional periodic group fanout waves) with periodic Prometheus resource & latency sampling.
func runSoak(ctx context.Context, httpCli *client.HTTPClient, scraper *Scraper, cfg Config) (*Report, error) {
	if cfg.Duration <= 0 {
		cfg.Duration = 3 * time.Minute
	}
	if cfg.SampleInterval <= 0 {
		cfg.SampleInterval = 15 * time.Second
	}
	if cfg.Pairs <= 0 {
		cfg.Pairs = 20
	}
	if cfg.RatePerSender <= 0 {
		cfg.RatePerSender = 5
	}
	if cfg.FloodEvery <= 0 {
		cfg.FloodEvery = 45 * time.Second
	}
	if cfg.FloodMsgs <= 0 {
		cfg.FloodMsgs = 25
	}
	if cfg.GroupEvery < 0 {
		cfg.GroupEvery = 0
	}

	started := time.Now()
	provStart := time.Now()
	sessions, err := provisionUsers(ctx, httpCli, "soaku", cfg.Pairs*2, cfg.AuthWorkers)
	if err != nil {
		return nil, err
	}

	var (
		grpSessions []*client.AuthSession
		grpInfo     *client.GroupInfo
		grpConvID   string
	)
	if cfg.Members > 1 && cfg.GroupEvery > 0 {
		grpSessions, err = provisionUsers(ctx, httpCli, "soakg", cfg.Members, cfg.AuthWorkers)
		if err != nil {
			return nil, err
		}
		grpInfo, err = createPopulatedGroup(ctx, httpCli, grpSessions[0], grpSessions, fmt.Sprintf("soak-grp-%d", cfg.Members))
		if err != nil {
			return nil, err
		}
		grpConvID = client.GroupConvID(grpInfo.GroupID)
	}
	provMs := float64(time.Since(provStart).Microseconds()) / 1000.0

	before := scraper.ScrapeAll(ctx)
	runStart := time.Now()

	// Connect single-chat pairs across gateways.
	connRec := metrics.NewRecorder(cfg.Pairs*2 + len(grpSessions))
	type soakPair struct {
		idx    int
		sender *client.AuthSession
		recv   *client.AuthSession
		sWS    *client.WSClient
		rWS    *client.WSClient
		convID string
	}
	pairs := make([]*soakPair, cfg.Pairs)
	var allConns []*dialedConn
	for i := 0; i < cfg.Pairs; i++ {
		s := sessions[2*i]
		r := sessions[2*i+1]
		sWS, lat1, err := client.DialAndAuth(ctx, cfg.WSURLs[i%len(cfg.WSURLs)], s)
		if err != nil {
			closeDialedConns(allConns, false)
			return nil, fmt.Errorf("soak dial sender %d: %w", i, err)
		}
		connRec.Record(lat1)
		allConns = append(allConns, &dialedConn{ws: sWS, session: s})

		rWS, lat2, err := client.DialAndAuth(ctx, cfg.WSURLs[(i+1)%len(cfg.WSURLs)], r)
		if err != nil {
			closeDialedConns(allConns, false)
			return nil, fmt.Errorf("soak dial recv %d: %w", i, err)
		}
		connRec.Record(lat2)
		allConns = append(allConns, &dialedConn{ws: rWS, session: r})

		pairs[i] = &soakPair{
			idx:    i,
			sender: s,
			recv:   r,
			sWS:    sWS,
			rWS:    rWS,
			convID: client.SingleConvID(s.UserID, r.UserID),
		}
	}

	var grpConns []*dialedConn
	if len(grpSessions) > 0 {
		var dialErr error
		grpConns, _, dialErr = dialMany(ctx, grpSessions, len(grpSessions), cfg.WSURLs, cfg.DialWorkers, client.DialOptions{
			InboxSize:       256,
			ReadBufferSize:  1024,
			WriteBufferSize: 1024,
		}, connRec)
		allConns = append(allConns, grpConns...)
		if dialErr != nil {
			closeDialedConns(allConns, false)
			return nil, fmt.Errorf("soak dial group: %w", dialErr)
		}
	}
	defer closeDialedConns(allConns, false)

	// Start heartbeats on all connections so long soaks (>90s) stay alive.
	hbCtx, hbCancel := context.WithCancel(ctx)
	defer hbCancel()
	for _, c := range allConns {
		if c != nil && c.ws != nil {
			c.ws.StartHeartbeat(hbCtx, 25*time.Second)
		}
	}

	// Track window + aggregate metrics.
	var (
		mu              sync.Mutex
		sendTimeCID     = make(map[string]time.Time, 8192)
		sendTimeMID     = make(map[uint64]time.Time, 8192)
		winAckRec       = metrics.NewRecorder(2048)
		winDelRec       = metrics.NewRecorder(2048)
		allAckRec       = metrics.NewRecorder(16384)
		allDelRec       = metrics.NewRecorder(16384)
		totalSent       atomic.Int64
		totalAcked      atomic.Int64
		totalExpected   atomic.Int64
		totalDelivered  atomic.Int64
		totalDup        atomic.Int64
		totalErrors     atomic.Int64
		total429        atomic.Int64
		winSent         atomic.Int64
		winAcked        atomic.Int64
		winDelivered    atomic.Int64
		winErrors       atomic.Int64
		winFloods       atomic.Int64
		winGroupWaves   atomic.Int64
		peakSnaps       = before
		soakSamples     []SoakSample
	)

	obsCtx, obsCancel := context.WithCancel(ctx)
	defer obsCancel()
	var obsWG sync.WaitGroup

	// Observe single-chat pairs.
	for _, p := range pairs {
		obsWG.Add(2)
		go func(sp *soakPair) {
			defer obsWG.Done()
			for {
				select {
				case <-obsCtx.Done():
					return
				case <-sp.sWS.Closed():
					return
				case f := <-sp.sWS.Inbox():
					now := time.Now()
					switch f.Command {
					case gatewayv1.Command_COMMAND_SEND_MSG_ACK:
						var ack gatewayv1.SendMsgAck
						if proto.Unmarshal(f.Payload, &ack) != nil || ack.MsgId == 0 {
							totalErrors.Add(1)
							winErrors.Add(1)
							continue
						}
						mu.Lock()
						t0, ok := sendTimeCID[ack.ClientMsgId]
						if ok {
							delete(sendTimeCID, ack.ClientMsgId)
							sendTimeMID[ack.MsgId] = t0
						}
						if ok {
							d := now.Sub(t0)
							winAckRec.Record(d)
							allAckRec.Record(d)
						}
						mu.Unlock()
						totalAcked.Add(1)
						winAcked.Add(1)
					case gatewayv1.Command_COMMAND_ERROR:
						var ep gatewayv1.ErrorPayload
						_ = proto.Unmarshal(f.Payload, &ep)
						if ep.Code == 429 {
							total429.Add(1)
						} else {
							totalErrors.Add(1)
							winErrors.Add(1)
						}
					}
				}
			}
		}(p)

		go func(sp *soakPair) {
			defer obsWG.Done()
			seen := make(map[uint64]struct{}, 4096)
			for {
				select {
				case <-obsCtx.Done():
					return
				case <-sp.rWS.Closed():
					return
				case f := <-sp.rWS.Inbox():
					now := time.Now()
					if f.Command != gatewayv1.Command_COMMAND_PUSH_MSG {
						continue
					}
					var push gatewayv1.PushMsg
					if proto.Unmarshal(f.Payload, &push) != nil {
						totalErrors.Add(1)
						winErrors.Add(1)
						continue
					}
					mid := push.GetMessage().GetMsgId()
					if mid == 0 {
						continue
					}
					if _, dup := seen[mid]; dup {
						totalDup.Add(1)
						continue
					}
					seen[mid] = struct{}{}
					mu.Lock()
					t0, ok := sendTimeMID[mid]
					if ok {
						delete(sendTimeMID, mid)
						d := now.Sub(t0)
						winDelRec.Record(d)
						allDelRec.Record(d)
					}
					mu.Unlock()
					totalDelivered.Add(1)
					winDelivered.Add(1)
				}
			}
		}(p)
	}

	// Observe optional soak group members.
	for idx, c := range grpConns {
		if c == nil || c.ws == nil {
			continue
		}
		isOwner := idx == 0
		uid := c.session.UserID
		obsWG.Add(1)
		go func(wsCli *client.WSClient, ownerFlag bool, userID uint64) {
			defer obsWG.Done()
			seen := make(map[uint64]struct{}, 512)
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
						if !ownerFlag {
							continue
						}
						var ack gatewayv1.SendMsgAck
						if proto.Unmarshal(f.Payload, &ack) != nil || ack.MsgId == 0 {
							totalErrors.Add(1)
							winErrors.Add(1)
							continue
						}
						mu.Lock()
						t0, ok := sendTimeCID[ack.ClientMsgId]
						if ok {
							delete(sendTimeCID, ack.ClientMsgId)
							d := now.Sub(t0)
							winAckRec.Record(d)
							allAckRec.Record(d)
						}
						mu.Unlock()
						totalAcked.Add(1)
						winAcked.Add(1)
					case gatewayv1.Command_COMMAND_PUSH_MSG:
						var push gatewayv1.PushMsg
						if proto.Unmarshal(f.Payload, &push) != nil {
							continue
						}
						m := push.GetMessage()
						if m == nil || m.GetConversationId() != grpConvID || m.GetSenderId() == userID {
							continue
						}
						if _, dup := seen[m.GetMsgId()]; dup {
							totalDup.Add(1)
							continue
						}
						seen[m.GetMsgId()] = struct{}{}
						totalDelivered.Add(1)
						winDelivered.Add(1)
					}
				}
			}
		}(c.ws, isOwner, uid)
	}

	// Drive steady traffic + periodic burst floods + periodic group waves for cfg.Duration.
	loadCtx, loadCancel := context.WithTimeout(ctx, cfg.Duration)
	defer loadCancel()

	var loadWG sync.WaitGroup
	steadyInterval := max(time.Millisecond, time.Duration(float64(time.Second)/cfg.RatePerSender))
	for _, p := range pairs {
		loadWG.Add(1)
		go func(sp *soakPair) {
			defer loadWG.Done()
			ticker := time.NewTicker(steadyInterval)
			defer ticker.Stop()
			seq := 0
			for {
				select {
				case <-loadCtx.Done():
					return
				case <-ticker.C:
					seq++
					cid := fmt.Sprintf("soak-p%d-s%d-%s", sp.idx, seq, uuid.NewString()[:8])
					mu.Lock()
					sendTimeCID[cid] = time.Now()
					mu.Unlock()
					if err := sp.sWS.SendTextMessage(uuid.NewString(), cid, sp.convID, sp.recv.UserID, fmt.Sprintf("soak steady %d", seq), nil); err != nil {
						totalErrors.Add(1)
						winErrors.Add(1)
						continue
					}
					totalSent.Add(1)
					totalExpected.Add(1)
					winSent.Add(1)
				}
			}
		}(p)
	}

	// Periodic burst flood driver.
	if cfg.FloodEvery > 0 && cfg.FloodMsgs > 0 {
		loadWG.Add(1)
		go func() {
			defer loadWG.Done()
			ticker := time.NewTicker(cfg.FloodEvery)
			defer ticker.Stop()
			wave := 0
			for {
				select {
				case <-loadCtx.Done():
					return
				case <-ticker.C:
					wave++
					winFloods.Add(1)
					var fw sync.WaitGroup
					for _, p := range pairs {
						fw.Add(1)
						go func(sp *soakPair) {
							defer fw.Done()
							for m := 0; m < cfg.FloodMsgs && loadCtx.Err() == nil; m++ {
								cid := fmt.Sprintf("flood-w%d-p%d-m%d-%s", wave, sp.idx, m, uuid.NewString()[:8])
								mu.Lock()
								sendTimeCID[cid] = time.Now()
								mu.Unlock()
								if err := sp.sWS.SendTextMessage(uuid.NewString(), cid, sp.convID, sp.recv.UserID, fmt.Sprintf("flood w%d m%d", wave, m), nil); err != nil {
									totalErrors.Add(1)
									winErrors.Add(1)
									continue
								}
								totalSent.Add(1)
								totalExpected.Add(1)
								winSent.Add(1)
							}
						}(p)
					}
					fw.Wait()
				}
			}
		}()
	}

	// Periodic group fanout wave driver.
	if grpInfo != nil && len(grpConns) > 1 && cfg.GroupEvery > 0 {
		loadWG.Add(1)
		go func() {
			defer loadWG.Done()
			ticker := time.NewTicker(cfg.GroupEvery)
			defer ticker.Stop()
			wave := 0
			for {
				select {
				case <-loadCtx.Done():
					return
				case <-ticker.C:
					wave++
					winGroupWaves.Add(1)
					for m := 0; m < 5 && loadCtx.Err() == nil; m++ {
						cid := fmt.Sprintf("soakg-w%d-m%d-%s", wave, m, uuid.NewString()[:8])
						mu.Lock()
						sendTimeCID[cid] = time.Now()
						mu.Unlock()
						if err := grpConns[0].ws.SendGroupTextMessage(uuid.NewString(), cid, grpConvID, grpInfo.GroupID, fmt.Sprintf("soak group w%d m%d", wave, m), nil); err != nil {
							totalErrors.Add(1)
							winErrors.Add(1)
							continue
						}
						totalSent.Add(1)
						totalExpected.Add(int64(len(grpConns) - 1))
						winSent.Add(1)
					}
				}
			}
		}()
	}

	// Periodic telemetry sampler.
	samplerDone := make(chan struct{})
	go func() {
		defer close(samplerDone)
		ticker := time.NewTicker(cfg.SampleInterval)
		defer ticker.Stop()
		for {
			select {
			case <-loadCtx.Done():
				return
			case <-ticker.C:
				snaps := scraper.ScrapeAll(ctx)
				mu.Lock()
				for name, s := range snaps {
					prev := peakSnaps[name]
					if s.RSSBytes > prev.RSSBytes {
						prev.RSSBytes = s.RSSBytes
					}
					if s.HeapInuseBytes > prev.HeapInuseBytes {
						prev.HeapInuseBytes = s.HeapInuseBytes
					}
					if s.Goroutines > prev.Goroutines {
						prev.Goroutines = s.Goroutines
					}
					if s.ActiveConns > prev.ActiveConns {
						prev.ActiveConns = s.ActiveConns
					}
					peakSnaps[name] = prev
				}
				ackSum := winAckRec.Summary()
				delSum := winDelRec.Summary()
				winAckRec = metrics.NewRecorder(2048)
				winDelRec = metrics.NewRecorder(2048)
				soakSamples = append(soakSamples, SoakSample{
					ElapsedSec:      round2(time.Since(runStart).Seconds()),
					WindowSent:      winSent.Swap(0),
					WindowAcked:     winAcked.Swap(0),
					WindowDelivered: winDelivered.Swap(0),
					WindowErrors:    winErrors.Swap(0),
					AckP50Ms:        ackSum.P50Ms,
					AckP99Ms:        ackSum.P99Ms,
					DeliveryP50Ms:   delSum.P50Ms,
					DeliveryP99Ms:   delSum.P99Ms,
					FloodEvents:     int(winFloods.Swap(0)),
					GroupWaves:      int(winGroupWaves.Swap(0)),
					Services:        snaps,
				})
				mu.Unlock()
			}
		}
	}()

	loadWG.Wait()
	<-samplerDone

	// Drain in-flight messages cleanly (up to 15s).
	drainDeadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(drainDeadline) && totalDelivered.Load() < totalExpected.Load() {
		time.Sleep(100 * time.Millisecond)
	}
	workDur := time.Since(runStart)

	finalPeak := scraper.ScrapeAll(ctx)
	for name, s := range finalPeak {
		prev := peakSnaps[name]
		if s.RSSBytes > prev.RSSBytes {
			prev.RSSBytes = s.RSSBytes
		}
		if s.HeapInuseBytes > prev.HeapInuseBytes {
			prev.HeapInuseBytes = s.HeapInuseBytes
		}
		if s.Goroutines > prev.Goroutines {
			prev.Goroutines = s.Goroutines
		}
		peakSnaps[name] = prev
	}

	hbCancel()
	obsCancel()
	obsWG.Wait()
	closeDialedConns(allConns, false)
	time.Sleep(3 * time.Second)
	after := scraper.ScrapeAll(ctx)

	comp := 0.0
	if totalExpected.Load() > 0 {
		comp = float64(totalDelivered.Load()) / float64(totalExpected.Load())
	}

	return &Report{
		Scenario:            "soak",
		APIURL:              cfg.APIURL,
		Gateways:            cfg.WSURLs,
		StartedAt:           started,
		DurationMs:          float64(workDur.Microseconds()) / 1000.0,
		ProvisionDurationMs: provMs,
		ActiveConnections:   len(allConns),
		SentCount:           totalSent.Load(),
		AckedCount:          totalAcked.Load(),
		ExpectedDeliveries:  totalExpected.Load(),
		ActualDeliveries:    totalDelivered.Load(),
		DuplicateCount:      totalDup.Load(),
		ErrorCount:          totalErrors.Load(),
		RateLimitedCount:    total429.Load(),
		CompletenessRatio:   comp,
		ThroughputMsgPerSec: float64(totalAcked.Load()) / max(0.001, workDur.Seconds()),
		DeliveryPerSec:      float64(totalDelivered.Load()) / max(0.001, workDur.Seconds()),
		ConnectAuth:         connRec.Summary(),
		SendAckRTT:          allAckRec.Summary(),
		DeliveryLatency:     allDelRec.Summary(),
		Notes: []string{
			fmt.Sprintf("duration=%s pairs=%d steady_rate=%.1f/s flood=%dmsgs/%s group_members=%d samples=%d",
				cfg.Duration, cfg.Pairs, cfg.RatePerSender, cfg.FloodMsgs, cfg.FloodEvery, len(grpSessions), len(soakSamples)),
		},
		Services:    ComputeServiceDeltas(before, peakSnaps, after),
		SoakSamples: soakSamples,
		Passed:      totalAcked.Load() == totalSent.Load() && totalDelivered.Load() == totalExpected.Load() && totalErrors.Load() == 0 && totalDup.Load() == 0,
	}, nil
}
