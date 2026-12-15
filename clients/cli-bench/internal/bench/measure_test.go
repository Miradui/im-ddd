package bench

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
	"github.com/hxf/im-ddd/clients/cli-bench/internal/client"
	"github.com/hxf/im-ddd/clients/cli-bench/internal/metrics"
)

type fakeSocket struct {
	inbox    chan *gatewayv1.Frame
	closed   chan struct{}
	ids      chan string
	writeErr error
}

func newSocket() *fakeSocket {
	return &fakeSocket{inbox: make(chan *gatewayv1.Frame, 32), closed: make(chan struct{}), ids: make(chan string, 8)}
}

func (s *fakeSocket) Inbox() <-chan *gatewayv1.Frame { return s.inbox }
func (s *fakeSocket) Closed() <-chan struct{}        { return s.closed }
func (s *fakeSocket) Abort()                         {}
func (s *fakeSocket) Close() error                   { close(s.closed); return nil }
func (s *fakeSocket) SendTextMessage(req, id, conv string, target uint64, text string, ext map[string]string) error {
	s.ids <- id
	return s.writeErr
}

func fakePair(index int) (*userPair, *fakeSocket, *fakeSocket) {
	sender, receiver := newSocket(), newSocket()
	s, r := uint64(2*index+1), uint64(2*index+2)
	return &userPair{index: index, sender: &client.AuthSession{UserID: s}, receiver: &client.AuthSession{UserID: r},
		senderWS: sender, recvWS: receiver, convID: client.SingleConvID(s, r)}, sender, receiver
}

func frame(t *testing.T, cmd gatewayv1.Command, req string, payload proto.Message) *gatewayv1.Frame {
	t.Helper()
	b, err := proto.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	return &gatewayv1.Frame{Command: cmd, RequestId: req, Payload: b}
}

func ack(t *testing.T, p *userPair, id string, msg, seq uint64) *gatewayv1.Frame {
	return frame(t, gatewayv1.Command_COMMAND_SEND_MSG_ACK, id, &gatewayv1.SendMsgAck{
		ClientMsgId: id, ConversationId: p.convID, MsgId: msg, Seq: seq,
	})
}

func push(t *testing.T, p *userPair, id string, msg, seq uint64) *gatewayv1.Frame {
	return frame(t, gatewayv1.Command_COMMAND_PUSH_MSG, "", &gatewayv1.PushMsg{Message: &commonv1.MessageItem{
		ClientMsgId: id, ConversationId: p.convID, SenderId: p.sender.UserID, MsgId: msg, Seq: seq,
	}})
}

func startRound(n int, rate float64, pairs ...*userPair) <-chan *metrics.BenchReport {
	return startRoundWithOptions(n, rate, false, pairs...)
}

func startRoundWithOptions(n int, rate float64, byPos bool, pairs ...*userPair) <-chan *metrics.BenchReport {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	result := make(chan *metrics.BenchReport, 1)
	go func() {
		defer cancel()
		r := &metrics.BenchReport{MsgsPerPair: n, TotalTargetMsgs: len(pairs) * n, RatePerSender: rate}
		measure(ctx, pairs, r, byPos)
		result <- r
	}()
	return result
}

func TestRoundClocksAndLateRepeats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, s, r := fakePair(0)
		q, s2, r2 := fakePair(1)
		done := startRound(1, 0, p, q)
		a, b := <-s.ids, <-s2.ids
		time.Sleep(5 * time.Millisecond)
		r.inbox <- push(t, p, "", 10, 1) // Missing client ID, observed before ACK.
		r.inbox <- push(t, p, a, 10, 1)
		time.Sleep(5 * time.Millisecond)
		s.inbox <- ack(t, p, a, 10, 1)
		s2.inbox <- ack(t, q, b, 20, 1)
		time.Sleep(10 * time.Millisecond)
		s.inbox <- ack(t, p, a, 10, 1)
		r.inbox <- push(t, p, "", 10, 1)
		time.Sleep(20 * time.Millisecond)
		r2.inbox <- push(t, q, b, 20, 1)
		got := <-done
		if !got.Passed || got.DuplicateAckCount != 1 || got.DuplicatePushCount != 2 ||
			got.AckedCount != 2 || got.DeliveredCount != 2 || got.DeliveryCompletenessPct != 100 ||
			got.SendAckRTT.Count != 2 || got.SendAckRTT.MaxMs != 10 || got.E2ELatency.Count != 2 ||
			got.E2ELatency.MinMs != 5 || got.E2ELatency.MaxMs != 40 || got.DurationMs != 40 ||
			got.UplinkThroughputMsgSec != 200 || got.DeliveryThroughputMsgSec != 50 {
			t.Fatalf("unexpected clocks, samples or duplicates: %+v", got)
		}
	})
}

func TestGlobalMessageIDCollision(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, s, r := fakePair(0)
		q, s2, r2 := fakePair(1)
		done := startRound(1, 0, p, q)
		a, b := <-s.ids, <-s2.ids
		s.inbox <- ack(t, p, a, 10, 1)
		r.inbox <- push(t, p, a, 10, 1)
		s2.inbox <- ack(t, q, b, 10, 1)
		r2.inbox <- push(t, q, b, 10, 1)
		got := <-done
		if got.Passed || got.InvalidAckCount != 2 || got.InvalidPushCount != 2 || got.AckedCount != 0 || got.DeliveredCount != 0 {
			t.Fatalf("cross-conversation collision counted: %+v", got)
		}
	})
}

func TestObserveSurvivingPeerUntilRoundEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, s, r := fakePair(0)
		q, s2, r2 := fakePair(1)
		done := startRound(1, 0, p, q)
		a, b := <-s.ids, <-s2.ids
		s.inbox <- ack(t, p, a, 10, 1)
		r.inbox <- push(t, p, a, 10, 1)
		synctest.Wait()
		_ = s.Close()
		synctest.Wait()
		r.inbox <- push(t, p, "foreign", 99, 2)
		s2.inbox <- ack(t, q, b, 20, 1)
		r2.inbox <- push(t, q, b, 20, 1)
		if got := <-done; got.Passed || got.InvalidPushCount != 1 || got.DeliveredCount != 2 {
			t.Fatalf("late invalid push missed: %+v", got)
		}
	})
}

func TestObservePeerAfterEarlyDisconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, s, r := fakePair(0)
		q, s2, r2 := fakePair(1)
		done := startRound(1, 0, p, q)
		a, b := <-s.ids, <-s2.ids
		s.inbox <- ack(t, p, a, 10, 1)
		synctest.Wait()
		_ = s.Close()
		synctest.Wait()
		r.inbox <- push(t, p, "foreign", 99, 2)
		r.inbox <- push(t, p, a, 10, 1)
		r.inbox <- push(t, p, a, 10, 1)
		s2.inbox <- ack(t, q, b, 20, 1)
		r2.inbox <- push(t, q, b, 20, 1)
		if got := <-done; got.Passed || got.InvalidPushCount != 1 || got.DuplicatePushCount != 1 || got.ErrorCount != 2 {
			t.Fatalf("stopped observing a live peer: %+v", got)
		}
	})
}

type abortableSocket struct{ *fakeSocket }

func (s abortableSocket) Abort() { close(s.closed) }

func TestReceiverDisconnectDoesNotAbortSender(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, s, r := fakePair(0)
		q, s2, r2 := fakePair(1)
		p.senderWS = abortableSocket{s}
		done := startRound(2, 10, p, q)
		a, b := <-s.ids, <-s2.ids
		synctest.Wait()
		_ = r.Close()
		synctest.Wait()
		select {
		case <-s.closed:
			t.Fatal("receiver disconnect aborted live sender")
		default:
		}
		s.inbox <- ack(t, p, a, 10, 1)
		s.inbox <- ack(t, p, a, 10, 1)
		s2.inbox <- ack(t, q, b, 20, 1)
		r2.inbox <- push(t, q, b, 20, 1)
		c := <-s2.ids
		s2.inbox <- ack(t, q, c, 21, 2)
		r2.inbox <- push(t, q, c, 21, 2)
		if got := <-done; got.Passed || got.DuplicateAckCount != 1 || got.SentCount != 3 || got.AckedCount != 3 {
			t.Fatalf("lost in-flight ACK or sent after peer close: %+v", got)
		}
	})
}

type blockedSocket struct{ *fakeSocket }

func (s blockedSocket) Abort() { close(s.closed) }
func (s blockedSocket) SendTextMessage(_, id, _ string, _ uint64, _ string, _ map[string]string) error {
	s.ids <- id
	<-s.closed
	return context.Canceled
}

func TestTimeoutInterruptsBlockedWriter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, s, _ := fakePair(0)
		p.senderWS = blockedSocket{s}
		got := <-startRound(1, 0, p)
		if got.Passed || got.SentCount != 0 || got.DurationMs != 1000 {
			t.Fatalf("blocked write: %+v", got)
		}
	})
}

func TestDuplicateAndForeignFramesCannotReplaceMissingACK(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, s, r := fakePair(0)
		done := startRound(2, 0, p)
		a, b := <-s.ids, <-s.ids
		time.Sleep(time.Millisecond)
		s.inbox <- ack(t, p, a, 10, 1)
		s.inbox <- ack(t, p, a, 10, 1)
		s.inbox <- ack(t, p, "foreign", 20, 2)
		s.inbox <- frame(t, gatewayv1.Command_COMMAND_ERROR, "foreign", &gatewayv1.ErrorPayload{Code: 503})
		r.inbox <- push(t, p, b, 20, 2)
		r.inbox <- push(t, p, a, 10, 1)
		got := <-done
		if got.Passed || got.DurationMs != 1000 || got.AckedCount != 1 || got.DeliveredCount != 1 ||
			got.AckFailedCount != 1 || got.DuplicateAckCount != 1 || got.InvalidAckCount != 1 || got.InvalidPushCount != 1 ||
			got.SendAckRTT.Count != 1 || got.E2ELatency.Count != 1 || got.UplinkThroughputMsgSec != 1 {
			t.Fatalf("missing ACK masked: %+v", got)
		}
	})
}

func TestMissingDeliveryCannotBeReplaced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, s, r := fakePair(0)
		done := startRound(2, 0, p)
		a, b := <-s.ids, <-s.ids
		time.Sleep(10 * time.Millisecond)
		s.inbox <- ack(t, p, a, 10, 1)
		s.inbox <- ack(t, p, b, 20, 2)
		r.inbox <- push(t, p, a, 10, 1)
		r.inbox <- push(t, p, a, 10, 1)
		r.inbox <- push(t, p, "foreign", 20, 2)
		r.inbox <- push(t, p, "", 30, 3)
		got := <-done
		if got.Passed || got.DurationMs != 1000 || got.AckFailedCount != 0 || got.DeliveryCompletenessPct != 50 ||
			got.DuplicatePushCount != 1 || got.InvalidPushCount != 2 || got.E2ELatency.Count != 1 ||
			got.UplinkThroughputMsgSec != 200 || got.DeliveryThroughputMsgSec != 1 {
			t.Fatalf("missing push masked: %+v", got)
		}
	})
}

func TestIdentityConflictsFailEvenWhenAllLegitimateFramesArrive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, s, r := fakePair(0)
		other, _, _ := fakePair(1)
		done := startRound(2, 0, p)
		a, b := <-s.ids, <-s.ids
		time.Sleep(time.Millisecond)
		r.inbox <- push(t, p, a, 10, 2) // Conflicting early push.
		r.inbox <- push(t, p, a, 10, 1)
		time.Sleep(time.Millisecond)
		s.inbox <- ack(t, p, a, 10, 1)
		s.inbox <- ack(t, p, a, 99, 1)
		s.inbox <- ack(t, p, b, 10, 2)
		s.inbox <- ack(t, p, b, 20, 1)
		s.inbox <- ack(t, other, b, 20, 2)
		s.inbox <- ack(t, p, b, 0, 2)
		s.inbox <- ack(t, p, b, 20, 0)
		wrongReq := ack(t, p, b, 20, 2)
		wrongReq.RequestId = a
		s.inbox <- wrongReq
		s.inbox <- &gatewayv1.Frame{Command: gatewayv1.Command_COMMAND_SEND_MSG_ACK, Payload: []byte{0xff}}
		s.inbox <- ack(t, p, b, 20, 2)
		time.Sleep(time.Millisecond)
		r.inbox <- push(t, p, b, 10, 1)
		r.inbox <- push(t, p, b, 30, 2)
		r.inbox <- push(t, p, b, 20, 3)
		r.inbox <- push(t, other, b, 20, 2)
		r.inbox <- &gatewayv1.Frame{Command: gatewayv1.Command_COMMAND_PUSH_MSG, Payload: []byte{0xff}}
		r.inbox <- frame(t, gatewayv1.Command_COMMAND_PUSH_MSG, "", &gatewayv1.PushMsg{Message: &commonv1.MessageItem{
			ConversationId: p.convID, SenderId: p.receiver.UserID, ClientMsgId: b, MsgId: 20, Seq: 2,
		}})
		r.inbox <- push(t, p, b, 20, 2)
		got := <-done
		if got.Passed || got.AckedCount != 2 || got.DeliveredCount != 2 || got.InvalidAckCount != 8 ||
			got.InvalidPushCount != 7 || got.DuplicateAckCount != 0 || got.DuplicatePushCount != 0 ||
			got.ErrorCount != 15 || got.E2ELatency.MinMs != 1 || got.SendAckRTT.Count != 2 || got.E2ELatency.Count != 2 {
			t.Fatalf("invalid identity accepted: %+v", got)
		}
	})
}

func TestGatewayErrorOnlyResolvesItsOwnRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, s, r := fakePair(0)
		done := startRound(2, 0, p)
		a, b := <-s.ids, <-s.ids
		time.Sleep(time.Millisecond)
		s.inbox <- frame(t, gatewayv1.Command_COMMAND_ERROR, a, &gatewayv1.ErrorPayload{Code: 429})
		s.inbox <- frame(t, gatewayv1.Command_COMMAND_ERROR, a, &gatewayv1.ErrorPayload{Code: 503})
		r.inbox <- frame(t, gatewayv1.Command_COMMAND_ERROR, b, &gatewayv1.ErrorPayload{Code: 500})
		time.Sleep(time.Millisecond)
		s.inbox <- ack(t, p, b, 20, 2)
		r.inbox <- push(t, p, b, 20, 2)
		got := <-done
		if got.Passed || got.DurationMs != 2 || got.AckFailedCount != 1 || got.AckedCount != 1 ||
			got.DeliveredCount != 1 || got.RateLimitedCount != 1 || got.ErrorCount != 3 {
			t.Fatalf("incorrect ERROR attribution: %+v", got)
		}
	})
}

func TestWriteFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, s, _ := fakePair(0)
		s.writeErr = errors.New("send failed")
		got := <-startRound(2, 0, p)
		if got.Passed || got.DurationMs != 0 || got.AckFailedCount != 2 || got.SentCount != 0 || got.ErrorCount != 2 {
			t.Fatalf("write failure should not wait for an ACK: %+v", got)
		}
	})
}

func TestDisconnectAndTimeoutStopRateLimitedSender(t *testing.T) {
	for _, tc := range []struct {
		name   string
		wantMs float64
	}{{"sender", 1}, {"receiver", 1}, {"timeout", 1000}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p, s, r := fakePair(0)
				done := startRound(3, 0.1, p)
				<-s.ids
				time.Sleep(time.Millisecond)
				switch tc.name {
				case "sender":
					_ = s.Close()
				case "receiver":
					_ = r.Close()
				}
				got := <-done
				if got.Passed || got.DurationMs != tc.wantMs || got.AckFailedCount != 3 || got.SentCount != 1 || got.ErrorCount == 0 {
					t.Fatalf("incorrect termination: %+v", got)
				}
			})
		})
	}
}

func TestCancelledSetupReturnsError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := Run(ctx, Config{Pairs: 1, MsgsPerPair: 1, WSURLs: []string{"unused"}})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled provisioning: %v", err)
	}
	err = connectPairs(ctx, []*userPair{{}}, []string{"unused"}, nil, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled connection: %v", err)
	}
}

func TestByPositionBreakdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, s, r := fakePair(0)
		q, s2, r2 := fakePair(1)
		done := startRoundWithOptions(2, 0, true, p, q)
		p1, p2 := <-s.ids, <-s.ids
		q1, q2 := <-s2.ids, <-s2.ids
		time.Sleep(4 * time.Millisecond)
		s.inbox <- ack(t, p, p1, 10, 1)
		s2.inbox <- ack(t, q, q1, 20, 1)
		time.Sleep(6 * time.Millisecond)
		r.inbox <- push(t, p, p1, 10, 1)
		r2.inbox <- push(t, q, q1, 20, 1)
		time.Sleep(10 * time.Millisecond)
		s.inbox <- ack(t, p, p2, 11, 2)
		s2.inbox <- ack(t, q, q2, 21, 2)
		time.Sleep(5 * time.Millisecond)
		r.inbox <- push(t, p, p2, 11, 2)
		r2.inbox <- push(t, q, q2, 21, 2)
		got := <-done
		if !got.Passed || len(got.ByPosition) != 2 {
			t.Fatalf("unexpected by-position result: %+v", got)
		}
		if got.ByPosition[0].Position != 1 || got.ByPosition[0].SendAckRTT.Count != 2 || got.ByPosition[0].SendAckRTT.P50Ms != 4 || got.ByPosition[0].E2ELatency.P50Ms != 10 {
			t.Fatalf("unexpected position 1 stats: %+v", got.ByPosition[0])
		}
		if got.ByPosition[1].Position != 2 || got.ByPosition[1].SendAckRTT.Count != 2 || got.ByPosition[1].SendAckRTT.P50Ms != 20 || got.ByPosition[1].E2ELatency.P50Ms != 25 {
			t.Fatalf("unexpected position 2 stats: %+v", got.ByPosition[1])
		}
	})
}
