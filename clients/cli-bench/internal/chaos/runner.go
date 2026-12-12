package chaos

import (
	"context"
	"fmt"
	"io"
	"os"
	"reflect"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
	"github.com/hxf/im-ddd/clients/cli-bench/internal/client"
)

// Config configures the 4-scenario distributed fault drill suite.
type Config struct {
	APIURL      string
	GW1         string
	GW2         string
	GW2ChaosURL string
	Timeout     time.Duration
	Out         io.Writer
}

// ScenarioResult captures the outcome of a single fault drill scenario.
type ScenarioResult struct {
	Index    int
	Name     string
	Passed   bool
	Duration time.Duration
	Detail   string
	Err      error
}

// Run executes all 4 distributed fault drill scenarios, printing a live PASS/FAIL checklist.
// It returns the slice of results and whether all scenarios passed.
func Run(parentCtx context.Context, cfg Config) ([]ScenarioResult, bool) {
	if cfg.Timeout <= 0 {
		cfg.Timeout = 30 * time.Second
	}
	out := cfg.Out
	if out == nil {
		out = os.Stdout
	}

	httpCli := client.NewHTTPClient(cfg.APIURL, cfg.Timeout)

	type scenarioDef struct {
		name string
		fn   func(context.Context, *client.HTTPClient, Config) (string, error)
	}

	scenarios := []scenarioDef{
		{
			name: "Dual-Gateway Cross-Node Messaging & Read Receipt",
			fn:   runDualGatewayMessagingAndReceipt,
		},
		{
			name: "Concurrent Duplicate Send Idempotency",
			fn:   runConcurrentDuplicateIdempotency,
		},
		{
			name: "Dropped Push Gap Detection & Auto-Pull Self-Healing",
			fn:   runDroppedPushGapSelfHealing,
		},
		{
			name: "Reconnect Failover & Offline Sync Catch-Up",
			fn:   runReconnectFailoverOfflineSync,
		},
	}

	fmt.Fprintf(out, "=== im-ddd Distributed Fault Drill (Chaos Suite) ===\n")
	fmt.Fprintf(out, "API: %s | GW1: %s | GW2: %s\n", cfg.APIURL, cfg.GW1, cfg.GW2)
	if cfg.GW2ChaosURL != "" {
		fmt.Fprintf(out, "GW2 Chaos Endpoint: %s\n", cfg.GW2ChaosURL)
	} else {
		fmt.Fprintf(out, "Gap Drop Mode: client-side transport filter (set --gw2-chaos-url to use server endpoint)\n")
	}
	fmt.Fprintln(out)

	results := make([]ScenarioResult, 0, len(scenarios))
	allPassed := true

	for i, sc := range scenarios {
		idx := i + 1
		scCtx, cancel := context.WithTimeout(parentCtx, cfg.Timeout)
		start := time.Now()
		detail, err := sc.fn(scCtx, httpCli, cfg)
		elapsed := time.Since(start)
		cancel()

		res := ScenarioResult{
			Index:    idx,
			Name:     sc.name,
			Passed:   err == nil,
			Duration: elapsed,
			Detail:   detail,
			Err:      err,
		}
		results = append(results, res)

		if res.Passed {
			fmt.Fprintf(out, "[PASS] [%d/%d] %s (%dms)\n", idx, len(scenarios), sc.name, elapsed.Milliseconds())
			if detail != "" {
				fmt.Fprintf(out, "       %s\n", detail)
			}
		} else {
			allPassed = false
			fmt.Fprintf(out, "[FAIL] [%d/%d] %s (%dms)\n", idx, len(scenarios), sc.name, elapsed.Milliseconds())
			fmt.Fprintf(out, "       error: %v\n", err)
		}
	}

	fmt.Fprintln(out)
	passedCount := 0
	for _, r := range results {
		if r.Passed {
			passedCount++
		}
	}
	if allPassed {
		fmt.Fprintf(out, "Summary: %d/%d scenarios PASSED\n", passedCount, len(results))
	} else {
		fmt.Fprintf(out, "Summary: %d/%d scenarios PASSED (%d FAILED)\n", passedCount, len(results), len(results)-passedCount)
	}

	return results, allPassed
}

// Scenario 1: Alice on gw-1, Bob on gw-2 -> PushMsg + MarkRead -> ReadReceiptNotify across nodes.
func runDualGatewayMessagingAndReceipt(ctx context.Context, httpCli *client.HTTPClient, cfg Config) (string, error) {
	alice, err := httpCli.RegisterAndLogin(ctx, "ch1a", "StrongPass!2026", "ch1-alice-1")
	if err != nil {
		return "", fmt.Errorf("register/login alice: %w", err)
	}
	bob, err := httpCli.RegisterAndLogin(ctx, "ch1b", "StrongPass!2026", "ch1-bob-1")
	if err != nil {
		return "", fmt.Errorf("register/login bob: %w", err)
	}
	convID := client.SingleConvID(alice.UserID, bob.UserID)

	wsAlice, _, err := client.DialAndAuth(ctx, cfg.GW1, alice)
	if err != nil {
		return "", fmt.Errorf("connect alice to gw1: %w", err)
	}
	defer wsAlice.Close()

	wsBob, _, err := client.DialAndAuth(ctx, cfg.GW2, bob)
	if err != nil {
		return "", fmt.Errorf("connect bob to gw2: %w", err)
	}
	defer wsBob.Close()

	cMsgID := "chaos1-" + uuid.NewString()
	if err := wsAlice.SendTextMessage("s1-send", cMsgID, convID, bob.UserID, "hello cross-gateway", nil); err != nil {
		return "", fmt.Errorf("alice send msg: %w", err)
	}

	ack, err := waitAck(ctx, wsAlice, cMsgID)
	if err != nil {
		return "", fmt.Errorf("wait alice ack: %w", err)
	}
	if ack.Seq != 1 || ack.MsgId == 0 {
		return "", fmt.Errorf("unexpected ack: seq=%d msg_id=%d", ack.Seq, ack.MsgId)
	}

	push, err := waitPushForConv(ctx, wsBob, convID, false)
	if err != nil {
		return "", fmt.Errorf("wait bob push on %s: %w", wsBob.GatewayID(), err)
	}
	if push.Message.Seq != 1 || push.Message.MsgId != ack.MsgId {
		return "", fmt.Errorf("bob push mismatch: got (msg_id=%d seq=%d) want (msg_id=%d seq=1)",
			push.Message.MsgId, push.Message.Seq, ack.MsgId)
	}

	// Wait briefly for async conversation projection so MarkRead advances read_seq cleanly.
	if err := waitConversationMaxSeq(ctx, httpCli, bob.AccessToken, convID, 1); err != nil {
		return "", fmt.Errorf("wait bob conversation projection: %w", err)
	}

	if err := wsBob.SendMarkRead(convID, 1); err != nil {
		return "", fmt.Errorf("bob send mark read: %w", err)
	}

	rrFrame, err := wsAlice.WaitCommand(ctx, gatewayv1.Command_COMMAND_READ_RECEIPT_NOTIFY)
	if err != nil {
		return "", fmt.Errorf("wait alice read receipt on %s: %w", wsAlice.GatewayID(), err)
	}
	var rr gatewayv1.ReadReceiptNotify
	if err := proto.Unmarshal(rrFrame.Payload, &rr); err != nil {
		return "", fmt.Errorf("unmarshal read receipt: %w", err)
	}
	if rr.IsSelfSync || rr.ReaderUserId != bob.UserID || rr.ReadSeq != 1 || rr.ConversationId != convID {
		return "", fmt.Errorf("unexpected read receipt: reader=%d read_seq=%d self_sync=%v conv=%s",
			rr.ReaderUserId, rr.ReadSeq, rr.IsSelfSync, rr.ConversationId)
	}

	return fmt.Sprintf("alice(%s) -> bob(%s) msg_id=%d seq=1 + ReadReceipt(read_seq=1) verified",
		wsAlice.GatewayID(), wsBob.GatewayID(), ack.MsgId), nil
}

// Scenario 2: 5 concurrent goroutines send identical client_msg_id -> identical (msg_id, seq) & 1 stored message.
func runConcurrentDuplicateIdempotency(ctx context.Context, httpCli *client.HTTPClient, cfg Config) (string, error) {
	alice, err := httpCli.RegisterAndLogin(ctx, "ch2a", "StrongPass!2026", "ch2-alice-1")
	if err != nil {
		return "", fmt.Errorf("register/login alice: %w", err)
	}
	bob, err := httpCli.RegisterAndLogin(ctx, "ch2b", "StrongPass!2026", "ch2-bob-1")
	if err != nil {
		return "", fmt.Errorf("register/login bob: %w", err)
	}
	convID := client.SingleConvID(alice.UserID, bob.UserID)

	wsAlice, _, err := client.DialAndAuth(ctx, cfg.GW1, alice)
	if err != nil {
		return "", fmt.Errorf("connect alice to gw1: %w", err)
	}
	defer wsAlice.Close()

	const dupCount = 5
	cMsgID := "chaos2-dup-" + uuid.NewString()
	startGate := make(chan struct{})
	var sendWG sync.WaitGroup
	errCh := make(chan error, dupCount)

	for i := 0; i < dupCount; i++ {
		sendWG.Add(1)
		go func(idx int) {
			defer sendWG.Done()
			<-startGate
			if err := wsAlice.SendTextMessage(
				fmt.Sprintf("dup-%d", idx),
				cMsgID,
				convID,
				bob.UserID,
				"concurrent idempotent payload",
				nil,
			); err != nil {
				errCh <- err
			}
		}(i)
	}
	close(startGate)
	sendWG.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			return "", fmt.Errorf("concurrent duplicate send failed: %w", err)
		}
	}

	var expectedMsgID, expectedSeq uint64
	for i := 0; i < dupCount; i++ {
		ack, err := waitAck(ctx, wsAlice, cMsgID)
		if err != nil {
			return "", fmt.Errorf("wait duplicate ack %d/%d: %w", i+1, dupCount, err)
		}
		if ack.MsgId == 0 || ack.Seq == 0 {
			return "", fmt.Errorf("ack %d returned zero id/seq: %+v", i+1, ack)
		}
		if i == 0 {
			expectedMsgID, expectedSeq = ack.MsgId, ack.Seq
		} else if ack.MsgId != expectedMsgID || ack.Seq != expectedSeq {
			return "", fmt.Errorf("idempotency violated on ack %d: got (%d,%d) want (%d,%d)",
				i+1, ack.MsgId, ack.Seq, expectedMsgID, expectedSeq)
		}
	}

	msgs, _, err := httpCli.SyncMessages(ctx, alice.AccessToken, convID, 1, 0, 20)
	if err != nil {
		return "", fmt.Errorf("sync messages verification: %w", err)
	}
	if len(msgs) != 1 {
		return "", fmt.Errorf("expected exactly 1 persisted message after %d duplicate sends, got %d", dupCount, len(msgs))
	}
	if msgs[0].MsgID != expectedMsgID || msgs[0].Seq != expectedSeq {
		return "", fmt.Errorf("persisted message mismatch: got (%d,%d) want (%d,%d)",
			msgs[0].MsgID, msgs[0].Seq, expectedMsgID, expectedSeq)
	}

	return fmt.Sprintf("5 concurrent sends with client_msg_id=%s -> unified (msg_id=%d, seq=%d), SyncMessages count=1",
		cMsgID, expectedMsgID, expectedSeq), nil
}

// Scenario 3: Send seq 1,2,3; drop seq 2; GapDetector triggers SyncMessages(2..2) on seq 3 -> contiguous [1,2,3].
func runDroppedPushGapSelfHealing(ctx context.Context, httpCli *client.HTTPClient, cfg Config) (string, error) {
	alice, err := httpCli.RegisterAndLogin(ctx, "ch3a", "StrongPass!2026", "ch3-alice-1")
	if err != nil {
		return "", fmt.Errorf("register/login alice: %w", err)
	}
	bob, err := httpCli.RegisterAndLogin(ctx, "ch3b", "StrongPass!2026", "ch3-bob-1")
	if err != nil {
		return "", fmt.Errorf("register/login bob: %w", err)
	}
	convID := client.SingleConvID(alice.UserID, bob.UserID)

	wsAlice, _, err := client.DialAndAuth(ctx, cfg.GW1, alice)
	if err != nil {
		return "", fmt.Errorf("connect alice to gw1: %w", err)
	}
	defer wsAlice.Close()

	wsBob, _, err := client.DialAndAuth(ctx, cfg.GW2, bob)
	if err != nil {
		return "", fmt.Errorf("connect bob to gw2: %w", err)
	}
	defer wsBob.Close()

	dropMode := "client-transport-filter"
	if cfg.GW2ChaosURL != "" {
		dropMode = "gw2-chaos-http"
		if err := httpCli.TriggerChaosDrop(ctx, cfg.GW2ChaosURL, convID, 2); err != nil {
			return "", fmt.Errorf("trigger gw2 chaos drop seq=2: %w", err)
		}
	} else {
		wsBob.SetPushDropFilter(func(p *gatewayv1.PushMsg) bool {
			return !p.IsSelfSync && p.Message != nil && p.Message.ConversationId == convID && p.Message.Seq == 2
		})
	}

	gd := client.NewGapDetector(convID, 0, func(pullCtx context.Context, cid string, fromSeq, toSeq uint64) ([]client.SyncedMessage, error) {
		msgs, _, err := httpCli.SyncMessages(pullCtx, bob.AccessToken, cid, fromSeq, toSeq, 50)
		return msgs, err
	})

	// Send seq 1, 2, 3 sequentially from Alice.
	for seq := uint64(1); seq <= 3; seq++ {
		cMsgID := fmt.Sprintf("chaos3-seq%d-%s", seq, uuid.NewString()[:8])
		if err := wsAlice.SendTextMessage(cMsgID, cMsgID, convID, bob.UserID, fmt.Sprintf("gap-test-msg-%d", seq), nil); err != nil {
			return "", fmt.Errorf("send seq %d: %w", seq, err)
		}
		ack, err := waitAck(ctx, wsAlice, cMsgID)
		if err != nil {
			return "", fmt.Errorf("wait ack seq %d: %w", seq, err)
		}
		if ack.Seq != seq {
			return "", fmt.Errorf("expected ack seq=%d, got %d", seq, ack.Seq)
		}
	}

	// Bob receives seq 1 (contiguous) and seq 3 (triggers gap pull [2..2]).
	for gd.LocalSeq() < 3 {
		push, err := waitPushForConv(ctx, wsBob, convID, false)
		if err != nil {
			return "", fmt.Errorf("wait bob push (local_seq=%d): %w", gd.LocalSeq(), err)
		}
		if _, _, err := gd.OnPush(ctx, client.MessageItemToSynced(push.Message)); err != nil {
			return "", fmt.Errorf("gap detector OnPush(seq=%d): %w", push.Message.Seq, err)
		}
	}

	wantSeqs := []uint64{1, 2, 3}
	gotSeqs := gd.CommittedSeqs()
	if !reflect.DeepEqual(gotSeqs, wantSeqs) {
		return "", fmt.Errorf("assembled seqs=%v want %v", gotSeqs, wantSeqs)
	}
	wantRanges := []client.SeqRange{{From: 2, To: 2}}
	gotRanges := gd.PulledRanges()
	if !reflect.DeepEqual(gotRanges, wantRanges) {
		return "", fmt.Errorf("expected auto-pull range [2..2], got %+v", gotRanges)
	}
	if cfg.GW2ChaosURL == "" && wsBob.DroppedPushCount() != 1 {
		return "", fmt.Errorf("expected 1 dropped push on client filter, got %d", wsBob.DroppedPushCount())
	}

	return fmt.Sprintf("mode=%s dropped seq=2, auto-pulled [2..2], assembled contiguous %v", dropMode, gotSeqs), nil
}

// Scenario 4: Alice disconnects from gw-1, Bob sends 3 msgs via gw-2, Alice reconnects to gw-2 & runs Two-Phase Sync.
func runReconnectFailoverOfflineSync(ctx context.Context, httpCli *client.HTTPClient, cfg Config) (string, error) {
	alice, err := httpCli.RegisterAndLogin(ctx, "ch4a", "StrongPass!2026", "ch4-alice-1")
	if err != nil {
		return "", fmt.Errorf("register/login alice: %w", err)
	}
	bob, err := httpCli.RegisterAndLogin(ctx, "ch4b", "StrongPass!2026", "ch4-bob-1")
	if err != nil {
		return "", fmt.Errorf("register/login bob: %w", err)
	}
	convID := client.SingleConvID(alice.UserID, bob.UserID)

	wsAlice1, _, err := client.DialAndAuth(ctx, cfg.GW1, alice)
	if err != nil {
		return "", fmt.Errorf("connect alice to gw1: %w", err)
	}
	origGW := wsAlice1.GatewayID()

	wsBob, _, err := client.DialAndAuth(ctx, cfg.GW2, bob)
	if err != nil {
		_ = wsAlice1.Close()
		return "", fmt.Errorf("connect bob to gw2: %w", err)
	}
	defer wsBob.Close()

	// Baseline online message (seq=1) so Alice establishes local_seq=1.
	baseID := "chaos4-base-" + uuid.NewString()[:8]
	if err := wsBob.SendTextMessage(baseID, baseID, convID, alice.UserID, "online-baseline-1", nil); err != nil {
		_ = wsAlice1.Close()
		return "", fmt.Errorf("send baseline msg: %w", err)
	}
	if _, err := waitAck(ctx, wsBob, baseID); err != nil {
		_ = wsAlice1.Close()
		return "", fmt.Errorf("wait baseline ack: %w", err)
	}
	basePush, err := waitPushForConv(ctx, wsAlice1, convID, false)
	if err != nil {
		_ = wsAlice1.Close()
		return "", fmt.Errorf("wait alice baseline push: %w", err)
	}
	localSeq := basePush.Message.Seq

	// Alice disconnects from gw-1.
	_ = wsAlice1.Close()
	select {
	case <-time.After(300 * time.Millisecond):
	case <-ctx.Done():
		return "", ctx.Err()
	}

	// Bob sends 3 messages while Alice is offline (seq = localSeq+1 .. localSeq+3).
	const offlineCount = 3
	expectedTexts := make([]string, 0, offlineCount)
	for i := 1; i <= offlineCount; i++ {
		wantSeq := localSeq + uint64(i)
		txt := fmt.Sprintf("offline-msg-%d", wantSeq)
		expectedTexts = append(expectedTexts, txt)
		cMsgID := fmt.Sprintf("chaos4-off-%d-%s", wantSeq, uuid.NewString()[:8])
		if err := wsBob.SendTextMessage(cMsgID, cMsgID, convID, alice.UserID, txt, nil); err != nil {
			return "", fmt.Errorf("bob send offline msg #%d: %w", i, err)
		}
		ack, err := waitAck(ctx, wsBob, cMsgID)
		if err != nil {
			return "", fmt.Errorf("wait ack offline msg #%d: %w", i, err)
		}
		if ack.Seq != wantSeq {
			return "", fmt.Errorf("offline msg #%d seq=%d want %d", i, ack.Seq, wantSeq)
		}
	}

	// Alice fails over and reconnects to gw-2.
	wsAlice2, _, err := client.DialAndAuth(ctx, cfg.GW2, alice)
	if err != nil {
		return "", fmt.Errorf("alice reconnect failover to gw2: %w", err)
	}
	defer wsAlice2.Close()

	// Two-Phase Sync Phase 1: SyncConversations until server max_seq reflects all offline messages.
	targetMaxSeq := localSeq + offlineCount
	if err := waitConversationMaxSeq(ctx, httpCli, alice.AccessToken, convID, targetMaxSeq); err != nil {
		return "", fmt.Errorf("phase-1 SyncConversations catch-up: %w", err)
	}

	// Two-Phase Sync Phase 2: SyncMessages for [localSeq+1 .. targetMaxSeq].
	recovered, _, err := httpCli.SyncMessages(ctx, alice.AccessToken, convID, localSeq+1, targetMaxSeq, 50)
	if err != nil {
		return "", fmt.Errorf("phase-2 SyncMessages: %w", err)
	}
	if len(recovered) != offlineCount {
		return "", fmt.Errorf("expected %d offline messages, recovered %d", offlineCount, len(recovered))
	}
	recoveredSeqs := make([]uint64, len(recovered))
	for i, m := range recovered {
		wantSeq := localSeq + uint64(i+1)
		recoveredSeqs[i] = m.Seq
		if m.Seq != wantSeq {
			return "", fmt.Errorf("out-of-order recovery at idx %d: got seq=%d want %d", i, m.Seq, wantSeq)
		}
		if m.Text != expectedTexts[i] {
			return "", fmt.Errorf("content mismatch at seq=%d: got %q want %q", m.Seq, m.Text, expectedTexts[i])
		}
	}

	return fmt.Sprintf("failover %s -> %s, Two-Phase Sync recovered seqs %v in strict order",
		origGW, wsAlice2.GatewayID(), recoveredSeqs), nil
}

func waitAck(ctx context.Context, ws *client.WSClient, clientMsgID string) (*gatewayv1.SendMsgAck, error) {
	for {
		f, err := ws.WaitCommand(ctx, gatewayv1.Command_COMMAND_SEND_MSG_ACK)
		if err != nil {
			return nil, err
		}
		var ack gatewayv1.SendMsgAck
		if err := proto.Unmarshal(f.Payload, &ack); err != nil {
			return nil, fmt.Errorf("unmarshal SendMsgAck: %w", err)
		}
		if clientMsgID == "" || ack.ClientMsgId == clientMsgID {
			return &ack, nil
		}
	}
}

func waitPushForConv(ctx context.Context, ws *client.WSClient, convID string, wantSelfSync bool) (*gatewayv1.PushMsg, error) {
	for {
		f, err := ws.WaitCommand(ctx, gatewayv1.Command_COMMAND_PUSH_MSG)
		if err != nil {
			return nil, err
		}
		var push gatewayv1.PushMsg
		if err := proto.Unmarshal(f.Payload, &push); err != nil {
			return nil, fmt.Errorf("unmarshal PushMsg: %w", err)
		}
		if push.Message == nil {
			continue
		}
		if push.Message.ConversationId == convID && push.IsSelfSync == wantSelfSync {
			return &push, nil
		}
	}
}

func waitConversationMaxSeq(ctx context.Context, httpCli *client.HTTPClient, token, convID string, wantMaxSeq uint64) error {
	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()

	for {
		convs, _, _, err := httpCli.SyncConversations(ctx, token, 0, 50)
		if err == nil {
			for _, c := range convs {
				if c.ConversationID == convID && c.MaxSeq >= wantMaxSeq {
					return nil
				}
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("conversation %s did not reach max_seq>=%d: %w", convID, wantMaxSeq, ctx.Err())
		case <-ticker.C:
		}
	}
}
