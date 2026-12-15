package bench

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"

	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
	"github.com/hxf/im-ddd/clients/cli-bench/internal/metrics"
)

type benchSocket interface {
	Inbox() <-chan *gatewayv1.Frame
	Closed() <-chan struct{}
	Abort()
	SendTextMessage(reqID, clientMsgID, convID string, targetID uint64, text string, ext map[string]string) error
	Close() error
}

type pairResult struct {
	*pairTracker
	sent            int
	uplink, elapsed time.Duration
}

func measure(ctx context.Context, pairs []*userPair, report *metrics.BenchReport, byPos bool) {
	results := make([]pairResult, len(pairs))
	var completed, observers sync.WaitGroup
	completed.Add(len(pairs))
	stop := make(chan struct{})
	start := time.Now()
	for i, p := range pairs {
		observers.Go(func() {
			results[i] = measurePair(ctx, p, report.MsgsPerPair, report.RatePerSender, start, completed.Done, stop)
		})
	}
	completed.Wait()
	close(stop)
	observers.Wait()
	combine(results, report, byPos)
}

func measurePair(parent context.Context, p *userPair, n int, rate float64, start time.Time, complete func(), stop <-chan struct{}) pairResult {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	// A peer disconnect stops scheduling sends, not observing the live
	// sender. Only the round deadline must interrupt a blocked network write.
	stopAbort := context.AfterFunc(parent, p.senderWS.Abort)
	defer stopAbort()
	r := pairResult{pairTracker: newPairTracker(p, n)}
	writes := make(chan *sendAttempt)
	finished := make(chan int, 1)
	go func(done chan<- int) {
		done <- sendMessages(ctx, p, n, rate, writes)
	}(finished)

	// Freeze both clocks on first completion, but keep observing repeats and
	// protocol errors until the last pair is done. There is no grace period.
	sender, peer := p.senderWS.Inbox(), p.recvWS.Inbox()
	senderClosed, peerClosed := p.senderWS.Closed(), p.recvWS.Closed()
	uplinkDone := false
	fail := func() {
		if complete == nil {
			return
		}
		r.errors++
		r.elapsed = time.Since(start)
		if !uplinkDone {
			r.uplink = r.elapsed
			uplinkDone = true
		}
		if finished != nil {
			cancel()
			r.sent = <-finished
			finished = nil
		}
		complete()
		complete = nil
	}
loop:
	for parent.Err() == nil {
		select {
		case a := <-writes:
			r.attempts[a.id] = a
		case r.sent = <-finished:
			finished = nil
		case f, ok := <-sender:
			if !ok {
				fail()
				sender = nil
				continue
			}
			r.observe(f, true, time.Now())
		case f, ok := <-peer:
			if !ok {
				fail()
				peer = nil
				continue
			}
			r.observe(f, false, time.Now())
		case <-senderClosed:
			fail()
			senderClosed = nil
		case <-peerClosed:
			fail()
			peerClosed = nil
		case <-parent.Done():
			break loop
		case <-stop:
			break loop
		}
		if !uplinkDone && finished == nil && len(r.acks)+len(r.rejected) == r.sent {
			r.uplink = time.Since(start)
			uplinkDone = true
		}
		if complete != nil && uplinkDone && r.delivered == len(r.acks) && ctx.Err() == nil {
			r.elapsed = time.Since(start)
			complete()
			complete = nil
		}
	}
	fail() // Only unfinished pairs are charged for a timeout.
	// Closed and Inbox may both be ready. Inspect a bounded snapshot, not a
	// continuously replenished channel; teardown never extends either clock.
	if parent.Err() == nil {
		for range len(sender) {
			r.observe(<-sender, true, time.Now())
		}
		for range len(peer) {
			r.observe(<-peer, false, time.Now())
		}
	}
	for _, pushes := range r.pending {
		r.invalidPushes += int64(len(pushes))
	}
	return r
}

func sendMessages(ctx context.Context, p *userPair, n int, rate float64, writes chan<- *sendAttempt) int {
	var ticker *time.Ticker
	if rate > 0 {
		interval := max(time.Microsecond, time.Duration(float64(time.Second)/rate))
		ticker = time.NewTicker(interval)
		defer ticker.Stop()
	}
	sent := 0
	for m := 0; m < n && ctx.Err() == nil; m++ {
		if ticker != nil && m > 0 {
			select {
			case <-ticker.C:
			case <-ctx.Done():
				return sent
			}
		}
		id := fmt.Sprintf("bench-p%d-m%d-%s", p.index, m, uuid.NewString()[:8])
		a := &sendAttempt{id: id, pos: m + 1, written: make(chan struct{})}
		select {
		case writes <- a:
		case <-ctx.Done():
			return sent
		}
		a.at = time.Now()
		ext := map[string]string{"client_send_ns": strconv.FormatInt(a.at.UnixNano(), 10)}
		body := fmt.Sprintf("bench pair=%d seq=%d", p.index, m+1)
		a.ok = p.senderWS.SendTextMessage(id, id, p.convID, p.receiver.UserID, body, ext) == nil
		close(a.written)
		if a.ok {
			sent++
		}
	}
	return sent
}

func combine(results []pairResult, report *metrics.BenchReport, byPos bool) {
	var uplink, elapsed time.Duration
	ackRTT := make([]time.Duration, 0, report.TotalTargetMsgs)
	delivery := make([]time.Duration, 0, report.TotalTargetMsgs)
	var ackByPos, deliveryByPos [][]time.Duration
	if byPos && report.MsgsPerPair > 0 {
		ackByPos = make([][]time.Duration, report.MsgsPerPair)
		deliveryByPos = make([][]time.Duration, report.MsgsPerPair)
	}
	// msg_id is globally unique. A collision makes both identities ambiguous;
	// exclude both from latency and completeness, independent of pair order.
	owners := make(map[uint64]int, report.TotalTargetMsgs)
	for _, r := range results {
		for id := range r.byMsgID {
			owners[id]++
		}
	}
	for _, r := range results {
		uplink = max(uplink, r.uplink)
		elapsed = max(elapsed, r.elapsed)
		for id, a := range r.byMsgID {
			if owners[id] > 1 {
				r.invalidAcks++
				if !a.deliveredAt.IsZero() {
					r.invalidPushes++
				}
				continue
			}
			ackDur := a.at.Sub(a.sentAt)
			ackRTT = append(ackRTT, ackDur)
			posIdx := a.pos - 1
			if byPos && posIdx >= 0 && posIdx < len(ackByPos) {
				ackByPos[posIdx] = append(ackByPos[posIdx], ackDur)
			}
			if !a.deliveredAt.IsZero() {
				delivDur := a.deliveredAt.Sub(a.sentAt)
				delivery = append(delivery, delivDur)
				if byPos && posIdx >= 0 && posIdx < len(deliveryByPos) {
					deliveryByPos[posIdx] = append(deliveryByPos[posIdx], delivDur)
				}
			}
		}
		report.SentCount += int64(r.sent)
		report.DuplicateAckCount += r.duplicateAcks
		report.DuplicatePushCount += r.duplicatePushes
		report.InvalidAckCount += r.invalidAcks
		report.InvalidPushCount += r.invalidPushes
		report.RateLimitedCount += r.rateLimited
		report.ErrorCount += r.errors + r.invalidAcks + r.invalidPushes + int64(report.MsgsPerPair-r.sent)
	}
	report.DurationMs = float64(elapsed) / float64(time.Millisecond)
	report.SendAckRTT, report.E2ELatency = metrics.Summarize(ackRTT), metrics.Summarize(delivery)
	if byPos && len(ackByPos) > 0 {
		report.ByPosition = make([]metrics.PositionLatencyStats, len(ackByPos))
		for i := range ackByPos {
			report.ByPosition[i] = metrics.PositionLatencyStats{
				Position:   i + 1,
				SendAckRTT: metrics.Summarize(ackByPos[i]),
				E2ELatency: metrics.Summarize(deliveryByPos[i]),
			}
		}
	}
	report.AckedCount, report.DeliveredCount = int64(len(ackRTT)), int64(len(delivery))
	report.AckFailedCount = int64(report.TotalTargetMsgs) - report.AckedCount
	if uplink > 0 {
		report.UplinkThroughputMsgSec = float64(report.AckedCount) / uplink.Seconds()
	}
	if elapsed > 0 {
		report.DeliveryThroughputMsgSec = float64(report.DeliveredCount) / elapsed.Seconds()
	}
	if report.AckedCount > 0 {
		report.DeliveryCompletenessPct = 100 * float64(report.DeliveredCount) / float64(report.AckedCount)
	}
	report.Passed = report.ErrorCount == 0 && report.AckFailedCount == 0 &&
		report.SentCount == report.AckedCount && report.DeliveredCount == report.AckedCount
}
