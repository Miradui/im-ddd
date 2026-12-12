//go:build e2e

package e2e

import (
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
)

type gatewayListResp struct {
	Gateways []struct {
		ID       string `json:"id"`
		URL      string `json:"url"`
		GRPCAddr string `json:"grpc_addr"`
	} `json:"gateways"`
}

func gw2ChaosDropBase() string {
	if v := os.Getenv("E2E_GW2_CHAOS_URL"); v != "" {
		return v
	}
	return "http://127.0.0.1:8882/debug/chaos/drop-seq"
}

func repoRootDir(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	// tests/e2e -> repo root
	return filepath.Clean(filepath.Join(wd, "..", ".."))
}

func listOnlineGatewayIDs(t *testing.T) map[string]bool {
	t.Helper()
	var resp gatewayListResp
	httpJSON(t, http.MethodGet, "/api/v1/gateways", "", nil, &resp)
	ids := make(map[string]bool, len(resp.Gateways))
	for _, g := range resp.Gateways {
		ids[g.ID] = true
	}
	return ids
}

func sendSingleText(t *testing.T, ws *wsClient, convID string, targetUserID uint64, text string) *gatewayv1.SendMsgAck {
	t.Helper()
	cMsgID := "m4-" + uuid.NewString()
	ws.sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, "req-"+cMsgID, &gatewayv1.SendMsgReq{
		ClientMsgId:    cMsgID,
		ConversationId: convID,
		ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
		TargetId:       targetUserID,
		MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
		Payload: &commonv1.MessagePayload{
			Body: &commonv1.MessagePayload_Text{
				Text: &commonv1.TextBody{Content: text},
			},
		},
	})
	ackFrame := ws.waitCommand(gatewayv1.Command_COMMAND_SEND_MSG_ACK, 8*time.Second)
	var ack gatewayv1.SendMsgAck
	if err := proto.Unmarshal(ackFrame.Payload, &ack); err != nil {
		t.Fatalf("unmarshal SendMsgAck: %v", err)
	}
	return &ack
}

// TestM4_ChaosDroppedPushGapDetectionAndPullSelfHealing verifies Scenario 4 of
// docs/architecture/03-distributed-system-design.md §6.3:
// gateway-2 intentionally drops the outbound PushMsg for seq=2 via its chaos hook;
// the receiver observes seq=1 then seq=3, detects gap [2, 2], auto-pulls via
// GET /api/v1/conversations/{id}/messages, and reconstructs contiguous [1, 2, 3].
func TestM4_ChaosDroppedPushGapDetectionAndPullSelfHealing(t *testing.T) {
	alice := registerAndLogin(t, "m4_gap_alice", "dev-gap-alice")
	bob := registerAndLogin(t, "m4_gap_bob", "dev-gap-bob")
	convID := singleConvID(alice.UserID, bob.UserID)

	wsAlice := dialAndAuth(t, gw1URL(), alice)
	defer wsAlice.close()
	wsBob := dialAndAuth(t, gw2URL(), bob)
	defer wsBob.close()

	// Arm server-side chaos drop on gw-2 for (convID, seq=2).
	dropURL := fmt.Sprintf("%s?conv_id=%s&seq=2&count=1", gw2ChaosDropBase(), url.QueryEscape(convID))
	req, err := http.NewRequest(http.MethodPost, dropURL, nil)
	if err != nil {
		t.Fatalf("build chaos drop req: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("call gw-2 chaos drop endpoint: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		t.Skip("GATEWAY_CHAOS_ENABLED is not enabled on gateway-2 (got 404 on /debug/chaos/drop-seq)")
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("chaos drop endpoint returned HTTP %d", resp.StatusCode)
	}

	// Alice sends seq=1, seq=2, seq=3 across gw-1 -> message-svc -> Kafka -> delivery-svc -> gw-2.
	for i := 1; i <= 3; i++ {
		ack := sendSingleText(t, wsAlice, convID, bob.UserID, fmt.Sprintf("gap-msg-%d", i))
		if ack.Seq != uint64(i) {
			t.Fatalf("expected ack seq=%d, got %d", i, ack.Seq)
		}
	}

	// Bob should receive PushMsg(seq=1) and then PushMsg(seq=3) because seq=2 was dropped by gw-2!
	received := make(map[uint64]string)
	p1Frame := wsBob.waitCommand(gatewayv1.Command_COMMAND_PUSH_MSG, 8*time.Second)
	var p1 gatewayv1.PushMsg
	_ = proto.Unmarshal(p1Frame.Payload, &p1)
	if p1.Message.Seq != 1 {
		t.Fatalf("expected first push seq=1, got %d", p1.Message.Seq)
	}
	received[p1.Message.Seq] = p1.Message.Payload.GetText().GetContent()
	localSeq := p1.Message.Seq

	p3Frame := wsBob.waitCommand(gatewayv1.Command_COMMAND_PUSH_MSG, 8*time.Second)
	var p3 gatewayv1.PushMsg
	_ = proto.Unmarshal(p3Frame.Payload, &p3)
	if p3.Message.Seq != 3 {
		t.Fatalf("expected second push to jump to seq=3 (seq=2 chaos dropped), got seq=%d", p3.Message.Seq)
	}
	received[p3.Message.Seq] = p3.Message.Payload.GetText().GetContent()

	// Gap detected: p3.Seq (3) > localSeq + 1 (2) -> Pull missing range [localSeq+1, p3.Seq-1].
	gapFrom := localSeq + 1
	gapTo := p3.Message.Seq - 1
	if gapFrom != 2 || gapTo != 2 {
		t.Fatalf("unexpected gap range [%d, %d]", gapFrom, gapTo)
	}

	var syncResp struct {
		Messages []struct {
			Seq  uint64 `json:"seq"`
			Text string `json:"text"`
		} `json:"messages"`
	}
	syncPath := fmt.Sprintf("/api/v1/conversations/%s/messages?from_seq=%d&to_seq=%d&limit=10",
		url.PathEscape(convID), gapFrom, gapTo)
	httpJSON(t, http.MethodGet, syncPath, bob.AccessToken, nil, &syncResp)
	if len(syncResp.Messages) != 1 || syncResp.Messages[0].Seq != 2 {
		t.Fatalf("expected gap pull to recover seq=2, got %+v", syncResp.Messages)
	}
	received[syncResp.Messages[0].Seq] = syncResp.Messages[0].Text

	// Verify complete contiguous sequence [1, 2, 3].
	seqs := make([]uint64, 0, len(received))
	for s := range received {
		seqs = append(seqs, s)
	}
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
	if len(seqs) != 3 || seqs[0] != 1 || seqs[1] != 2 || seqs[2] != 3 {
		t.Fatalf("expected contiguous [1 2 3], got %v", seqs)
	}
	for i := uint64(1); i <= 3; i++ {
		want := fmt.Sprintf("gap-msg-%d", i)
		if received[i] != want {
			t.Fatalf("seq %d content mismatch: got %q want %q", i, received[i], want)
		}
	}
	t.Logf("[PASS] Server-side chaos drop seq=2 -> client detected gap [2..2] -> SyncMessages self-healed [1, 2, 3]")
}

// TestM4_GatewaySIGKILLFailoverAndEtcdLeaseEviction verifies Scenario 2 of
// docs/architecture/03-distributed-system-design.md §6.3:
// Hard-kill (SIGKILL) gateway-1 process -> verify etcd Lease auto-evicts gw-1 ->
// Bob sends 3 messages during outage -> Alice reconnects to gw-2 -> Two-Phase Sync
// recovers all 3 missed messages in strict seq order -> restore gw-1 in cleanup.
func TestM4_GatewaySIGKILLFailoverAndEtcdLeaseEviction(t *testing.T) {
	root := repoRootDir(t)
	pidPath := filepath.Join(root, ".run", "pids", "gateway-1.pid")
	pidBytes, err := os.ReadFile(pidPath)
	if err != nil {
		t.Skipf("skipping real SIGKILL failover test: %s not found (%v)", pidPath, err)
	}
	gw1PID, err := strconv.Atoi(strings.TrimSpace(string(pidBytes)))
	if err != nil || gw1PID <= 0 {
		t.Fatalf("invalid gateway-1 pid in %s: %q", pidPath, string(pidBytes))
	}

	// Ensure both gateways are online before starting the chaos drill.
	initialGWs := listOnlineGatewayIDs(t)
	if !initialGWs["gw-1"] || !initialGWs["gw-2"] {
		t.Fatalf("expected both gw-1 and gw-2 online before failover drill, got %v", initialGWs)
	}

	// Always restore gateway-1 on exit so the 13-process cluster remains healthy!
	t.Cleanup(func() {
		cmd := exec.Command(filepath.Join(root, "scripts", "dev-m1.sh"), "start-gw1")
		cmd.Dir = root
		cmd.Env = append(os.Environ(), "GATEWAY_CHAOS_ENABLED=true")
		if out, startErr := cmd.CombinedOutput(); startErr != nil {
			t.Errorf("failed to restart gateway-1 in cleanup: %v\n%s", startErr, string(out))
			return
		}
		// Wait for gw-1 to reappear in /api/v1/gateways.
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			if listOnlineGatewayIDs(t)["gw-1"] {
				return
			}
			time.Sleep(250 * time.Millisecond)
		}
		t.Errorf("gateway-1 restarted but did not reappear in /api/v1/gateways within 10s")
	})

	alice := registerAndLogin(t, "m4_kill_alice", "dev-kill-alice")
	bob := registerAndLogin(t, "m4_kill_bob", "dev-kill-bob")
	convID := singleConvID(alice.UserID, bob.UserID)

	wsAlice := dialAndAuth(t, gw1URL(), alice)
	wsBob := dialAndAuth(t, gw2URL(), bob)
	defer wsBob.close()

	if wsAlice.gatewayID != "gw-1" || wsBob.gatewayID != "gw-2" {
		t.Fatalf("unexpected gateway binding: alice=%s bob=%s", wsAlice.gatewayID, wsBob.gatewayID)
	}

	// 1. Baseline cross-gateway message (seq=1) before killing gw-1.
	ack1 := sendSingleText(t, wsBob, convID, alice.UserID, "before-gw1-crash")
	if ack1.Seq != 1 {
		t.Fatalf("expected seq=1, got %d", ack1.Seq)
	}
	p1Frame := wsAlice.waitCommand(gatewayv1.Command_COMMAND_PUSH_MSG, 8*time.Second)
	var p1 gatewayv1.PushMsg
	_ = proto.Unmarshal(p1Frame.Payload, &p1)
	if p1.Message.Seq != 1 {
		t.Fatalf("expected alice to receive seq=1 on gw-1, got %d", p1.Message.Seq)
	}
	aliceLocalSeq := p1.Message.Seq

	// 2. Hard crash gateway-1 with SIGKILL (no graceful etcd deregister!).
	t.Logf("Sending SIGKILL to gateway-1 (pid=%d)...", gw1PID)
	if err := syscall.Kill(gw1PID, syscall.SIGKILL); err != nil {
		t.Fatalf("SIGKILL gateway-1 pid=%d failed: %v", gw1PID, err)
	}

	// Alice's TCP/WS connection to gw-1 should drop immediately.
	select {
	case <-wsAlice.closed:
		t.Logf("Alice WS connection on gw-1 closed immediately after SIGKILL")
	case <-time.After(5 * time.Second):
		t.Fatalf("Alice WS connection did not close after SIGKILL of gw-1")
	}

	// 3. During gw-1 outage, Bob sends 3 messages via healthy gw-2 (seq=2, 3, 4).
	for i := 2; i <= 4; i++ {
		ack := sendSingleText(t, wsBob, convID, alice.UserID, fmt.Sprintf("during-outage-%d", i))
		if ack.Seq != uint64(i) {
			t.Fatalf("expected seq=%d during outage, got %d", i, ack.Seq)
		}
	}

	// 4. Verify etcd 10s Lease automatically evicts dead gw-1 from /api/v1/gateways.
	evictDeadline := time.Now().Add(18 * time.Second)
	evicted := false
	for time.Now().Before(evictDeadline) {
		gws := listOnlineGatewayIDs(t)
		if !gws["gw-1"] && gws["gw-2"] {
			evicted = true
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if !evicted {
		t.Fatalf("etcd Lease failed to evict SIGKILLed gw-1 within 18s (current gateways: %v)", listOnlineGatewayIDs(t))
	}
	t.Logf("etcd Lease automatically evicted crashed gw-1; only gw-2 remains online")

	// 5. Alice reconnects to healthy gw-2 and runs Two-Phase Sync.
	wsAliceReconnected := dialAndAuth(t, gw2URL(), alice)
	defer wsAliceReconnected.close()
	if wsAliceReconnected.gatewayID != "gw-2" {
		t.Fatalf("expected Alice to reconnect to gw-2, got %s", wsAliceReconnected.gatewayID)
	}

	// Phase 1: SyncConversations to discover server max_seq=4.
	var convSync struct {
		Conversations []struct {
			ConversationID string `json:"conversation_id"`
			MaxSeq         uint64 `json:"max_seq"`
		} `json:"conversations"`
	}
	var serverMaxSeq uint64
	syncDeadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(syncDeadline) {
		httpJSON(t, http.MethodGet, "/api/v1/conversations/sync?since_ver=0&limit=50", alice.AccessToken, nil, &convSync)
		for _, c := range convSync.Conversations {
			if c.ConversationID == convID && c.MaxSeq >= 4 {
				serverMaxSeq = c.MaxSeq
				break
			}
		}
		if serverMaxSeq >= 4 {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	if serverMaxSeq != 4 {
		t.Fatalf("Phase-1 SyncConversations expected max_seq=4, got %d", serverMaxSeq)
	}

	// Phase 2: Pull missed messages [aliceLocalSeq+1 .. serverMaxSeq] = [2..4].
	var msgSync struct {
		Messages []struct {
			Seq  uint64 `json:"seq"`
			Text string `json:"text"`
		} `json:"messages"`
	}
	httpJSON(t, http.MethodGet,
		fmt.Sprintf("/api/v1/conversations/%s/messages?from_seq=%d&to_seq=%d&limit=50",
			url.PathEscape(convID), aliceLocalSeq+1, serverMaxSeq),
		alice.AccessToken, nil, &msgSync)

	if len(msgSync.Messages) != 3 {
		t.Fatalf("Phase-2 SyncMessages expected 3 missed messages [2..4], got %d: %+v", len(msgSync.Messages), msgSync.Messages)
	}
	for idx, m := range msgSync.Messages {
		wantSeq := uint64(idx + 2)
		wantText := fmt.Sprintf("during-outage-%d", wantSeq)
		if m.Seq != wantSeq || m.Text != wantText {
			t.Fatalf("missed msg[%d] mismatch: got (seq=%d, text=%q) want (seq=%d, text=%q)",
				idx, m.Seq, m.Text, wantSeq, wantText)
		}
	}

	// 6. Verify live real-time delivery resumes cleanly on gw-2 (seq=5).
	ack5 := sendSingleText(t, wsBob, convID, alice.UserID, "after-failover-live")
	if ack5.Seq != 5 {
		t.Fatalf("expected seq=5 after failover, got %d", ack5.Seq)
	}
	p5Frame := wsAliceReconnected.waitCommand(gatewayv1.Command_COMMAND_PUSH_MSG, 8*time.Second)
	var p5 gatewayv1.PushMsg
	_ = proto.Unmarshal(p5Frame.Payload, &p5)
	if p5.Message.Seq != 5 || p5.Message.Payload.GetText().GetContent() != "after-failover-live" {
		t.Fatalf("unexpected live push after failover: %+v", &p5)
	}
	t.Logf("[PASS] Real SIGKILL gw-1 -> etcd Lease evicted gw-1 -> reconnect gw-2 -> Two-Phase Sync caught up [2, 3, 4] -> live seq=5 delivered")
}
