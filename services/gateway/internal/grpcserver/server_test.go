package grpcserver

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
	"github.com/hxf/im-ddd/services/gateway/internal/connmgr"
)

func gatherCounterValue(t *testing.T, name string, labels map[string]string) float64 {
	t.Helper()
	mfs, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			match := true
			for k, v := range labels {
				found := false
				for _, lp := range m.GetLabel() {
					if lp.GetName() == k && lp.GetValue() == v {
						found = true
						break
					}
				}
				if !found {
					match = false
					break
				}
			}
			if match {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func makePushMsgFrame(t *testing.T, convID string, seq uint64) *gatewayv1.Frame {
	t.Helper()
	payload, err := proto.Marshal(&gatewayv1.PushMsg{
		Message: &commonv1.MessageItem{
			MsgId:          1000 + seq,
			ConversationId: convID,
			Seq:            seq,
		},
	})
	if err != nil {
		t.Fatalf("marshal PushMsg: %v", err)
	}
	return &gatewayv1.Frame{
		Version: 1,
		Command: gatewayv1.Command_COMMAND_PUSH_MSG,
		Payload: payload,
	}
}

func TestServer_ChaosDropOneShotInterception(t *testing.T) {
	mgr := connmgr.NewManager(4)
	conn := connmgr.NewConn("conn-chaos-1", 16, nil)
	mgr.Add(conn)

	dropper := NewChaosDropper()
	srv := NewServer(mgr, nil, WithChaosDropper(dropper))

	// Arm via HTTP handler to verify both HTTP contract and one-shot interception.
	req := httptest.NewRequest(http.MethodPost, "/debug/chaos/drop-seq?conv_id=c2c:1001_1002&seq=2", nil)
	rec := httptest.NewRecorder()
	dropper.HTTPHandler(nil).ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 from chaos endpoint, got %d body=%s", rec.Code, rec.Body.String())
	}
	var armResp struct {
		Armed  bool   `json:"armed"`
		ConvID string `json:"conv_id"`
		Seq    uint64 `json:"seq"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &armResp); err != nil {
		t.Fatalf("decode chaos response: %v", err)
	}
	if !armResp.Armed || armResp.ConvID != "c2c:1001_1002" || armResp.Seq != 2 {
		t.Fatalf("unexpected arm response: %+v", armResp)
	}

	chaosBefore := gatherCounterValue(t, "im_gateway_push_frames_total", map[string]string{"result": "chaos_dropped"})

	// Push seq=1 (delivered), seq=2 (dropped once), seq=3 (delivered).
	resp, err := srv.BatchPush(context.Background(), &gatewayv1.BatchPushRequest{
		Targets: []*gatewayv1.PushTarget{
			{ConnId: "conn-chaos-1", Frame: makePushMsgFrame(t, "c2c:1001_1002", 1)},
			{ConnId: "conn-chaos-1", Frame: makePushMsgFrame(t, "c2c:1001_1002", 2)},
			{ConnId: "conn-chaos-1", Frame: makePushMsgFrame(t, "c2c:1001_1002", 3)},
		},
	})
	if err != nil {
		t.Fatalf("BatchPush: %v", err)
	}
	if resp.DeliveredCount != 2 || len(resp.FailedConnIds) != 0 {
		t.Fatalf("expected 2 delivered and 0 failed (1 chaos dropped), got %+v", resp)
	}

	chaosDelta := gatherCounterValue(t, "im_gateway_push_frames_total", map[string]string{"result": "chaos_dropped"}) - chaosBefore
	if chaosDelta != 1 {
		t.Fatalf("expected im_gateway_push_frames_total{result=chaos_dropped} +1, got +%v", chaosDelta)
	}

	// Verify channel only received seq 1 and seq 3 (seq 2 dropped).
	var gotSeqs []uint64
	for i := 0; i < 2; i++ {
		raw := <-conn.SendCh()
		var f gatewayv1.Frame
		if err := proto.Unmarshal(raw, &f); err != nil {
			t.Fatalf("unmarshal frame: %v", err)
		}
		var push gatewayv1.PushMsg
		if err := proto.Unmarshal(f.Payload, &push); err != nil {
			t.Fatalf("unmarshal push: %v", err)
		}
		gotSeqs = append(gotSeqs, push.GetMessage().GetSeq())
	}
	select {
	case extra := <-conn.SendCh():
		t.Fatalf("unexpected extra frame delivered: %d bytes", len(extra))
	default:
	}
	if gotSeqs[0] != 1 || gotSeqs[1] != 3 {
		t.Fatalf("expected seqs [1 3], got %v", gotSeqs)
	}

	// Second push of seq=2 must NOT be dropped because arm count was 1.
	resp2, err := srv.BatchPush(context.Background(), &gatewayv1.BatchPushRequest{
		Targets: []*gatewayv1.PushTarget{
			{ConnId: "conn-chaos-1", Frame: makePushMsgFrame(t, "c2c:1001_1002", 2)},
		},
	})
	if err != nil || resp2.DeliveredCount != 1 {
		t.Fatalf("second push of seq=2 should succeed, got %+v err=%v", resp2, err)
	}
}

func TestServer_SlowConsumerDropMetric(t *testing.T) {
	mgr := connmgr.NewManager(4)
	// Tiny buffer of 1 frame so the 2nd push hits ErrSendQueueFull.
	conn := connmgr.NewConn("conn-slow-1", 1, nil)
	mgr.Add(conn)

	srv := NewServer(mgr, nil)
	before := gatherCounterValue(t, "im_gateway_slow_consumer_drops_total", nil)

	resp, err := srv.BatchPush(context.Background(), &gatewayv1.BatchPushRequest{
		Targets: []*gatewayv1.PushTarget{
			{ConnId: "conn-slow-1", Frame: makePushMsgFrame(t, "c2c:1_2", 1)},
			{ConnId: "conn-slow-1", Frame: makePushMsgFrame(t, "c2c:1_2", 2)},
		},
	})
	if err != nil {
		t.Fatalf("BatchPush: %v", err)
	}
	if resp.DeliveredCount != 1 || len(resp.FailedConnIds) != 1 {
		t.Fatalf("expected 1 delivered, 1 failed, got %+v", resp)
	}

	delta := gatherCounterValue(t, "im_gateway_slow_consumer_drops_total", nil) - before
	if delta != 1 {
		t.Fatalf("expected slow consumer drops counter +1, got +%v", delta)
	}
}

func TestChaosDropper_HTTPValidation(t *testing.T) {
	handler := NewChaosDropper().HTTPHandler(nil)

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/chaos/drop-seq?conv_id=a&seq=1", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 for GET, got %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/debug/chaos/drop-seq?conv_id=a", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for missing seq, got %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/debug/chaos/drop-seq?conv_id=a&seq=2&count=0", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for count=0, got %d", rec.Code)
	}
}
