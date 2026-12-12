//go:build e2e

package e2e

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
)

func apiBase() string {
	if v := os.Getenv("E2E_API_URL"); v != "" {
		return v
	}
	return "http://127.0.0.1:8080"
}

func gw1URL() string {
	if v := os.Getenv("E2E_GW1_WS"); v != "" {
		return v
	}
	return "ws://127.0.0.1:8881/ws"
}

func gw2URL() string {
	if v := os.Getenv("E2E_GW2_WS"); v != "" {
		return v
	}
	return "ws://127.0.0.1:8882/ws"
}

type authSession struct {
	UserID      uint64
	UserIDStr   string
	Username    string
	DeviceID    string
	AccessToken string
}

func httpJSON(t *testing.T, method, path, token string, body any, out any) int {
	t.Helper()
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, apiBase()+path, r)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s failed: %v", method, path, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			t.Fatalf("unmarshal %s %s response (%s): %v", method, path, string(raw), err)
		}
	}
	if resp.StatusCode >= 400 {
		t.Fatalf("%s %s returned HTTP %d: %s", method, path, resp.StatusCode, string(raw))
	}
	return resp.StatusCode
}

func registerAndLogin(t *testing.T, prefix, deviceID string) authSession {
	t.Helper()
	username := fmt.Sprintf("%s_%s", prefix, uuid.NewString()[:8])
	password := "StrongPass!2026"

	var regResp struct {
		Profile struct {
			UserID string `json:"user_id"`
		} `json:"profile"`
	}
	httpJSON(t, http.MethodPost, "/api/v1/auth/register", "", map[string]any{
		"username": username,
		"password": password,
		"nickname": prefix,
	}, &regResp)

	return loginDevice(t, username, password, deviceID)
}

func loginDevice(t *testing.T, username, password, deviceID string) authSession {
	t.Helper()
	var loginResp struct {
		Profile struct {
			UserID string `json:"user_id"`
		} `json:"profile"`
		AccessToken string `json:"access_token"`
	}
	httpJSON(t, http.MethodPost, "/api/v1/auth/login", "", map[string]any{
		"username":  username,
		"password":  password,
		"device_id": deviceID,
		"platform":  1,
	}, &loginResp)

	uid, err := strconv.ParseUint(loginResp.Profile.UserID, 10, 64)
	if err != nil {
		t.Fatalf("invalid user_id string %q: %v", loginResp.Profile.UserID, err)
	}
	return authSession{
		UserID:      uid,
		UserIDStr:   loginResp.Profile.UserID,
		Username:    username,
		DeviceID:    deviceID,
		AccessToken: loginResp.AccessToken,
	}
}

type wsClient struct {
	t         *testing.T
	conn      *websocket.Conn
	mu        sync.Mutex
	inbox     chan *gatewayv1.Frame
	closed    chan struct{}
	gatewayID string
	connID    string
}

func dialAndAuth(t *testing.T, wsURL string, sess authSession) *wsClient {
	t.Helper()
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial %s: %v", wsURL, err)
	}
	c := &wsClient{
		t:      t,
		conn:   conn,
		inbox:  make(chan *gatewayv1.Frame, 128),
		closed: make(chan struct{}),
	}
	go c.readLoop()

	c.sendFrame(gatewayv1.Command_COMMAND_AUTH_REQ, uuid.NewString(), &gatewayv1.AuthReq{
		AccessToken: sess.AccessToken,
		DeviceId:    sess.DeviceID,
		Platform:    commonv1.Platform_PLATFORM_WEB,
	})
	respFrame := c.waitCommand(gatewayv1.Command_COMMAND_AUTH_RESP, 5*time.Second)
	var authResp gatewayv1.AuthResp
	if err := proto.Unmarshal(respFrame.Payload, &authResp); err != nil {
		t.Fatalf("unmarshal auth resp: %v", err)
	}
	if !authResp.Success || authResp.UserId != sess.UserID {
		t.Fatalf("auth failed: %+v", &authResp)
	}
	c.gatewayID = authResp.GatewayId
	c.connID = authResp.ConnId
	return c
}

func (c *wsClient) readLoop() {
	defer close(c.closed)
	for {
		mt, data, err := c.conn.ReadMessage()
		if err != nil {
			return
		}
		if mt != websocket.BinaryMessage {
			continue
		}
		var f gatewayv1.Frame
		if err := proto.Unmarshal(data, &f); err != nil {
			continue
		}
		c.inbox <- &f
	}
}

func (c *wsClient) sendFrame(cmd gatewayv1.Command, reqID string, msg proto.Message) {
	c.t.Helper()
	var payload []byte
	if msg != nil {
		var err error
		payload, err = proto.Marshal(msg)
		if err != nil {
			c.t.Fatalf("marshal payload: %v", err)
		}
	}
	raw, err := proto.Marshal(&gatewayv1.Frame{
		Version:   1,
		Command:   cmd,
		RequestId: reqID,
		Timestamp: time.Now().UnixMilli(),
		Payload:   payload,
	})
	if err != nil {
		c.t.Fatalf("marshal frame: %v", err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.conn.WriteMessage(websocket.BinaryMessage, raw); err != nil {
		c.t.Fatalf("write ws frame: %v", err)
	}
}

func (c *wsClient) waitCommand(want gatewayv1.Command, timeout time.Duration) *gatewayv1.Frame {
	c.t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case f := <-c.inbox:
			if f.Command == want {
				return f
			}
			if f.Command == gatewayv1.Command_COMMAND_ERROR {
				var ep gatewayv1.ErrorPayload
				_ = proto.Unmarshal(f.Payload, &ep)
				c.t.Fatalf("received COMMAND_ERROR while waiting for %v: code=%d msg=%s", want, ep.Code, ep.Message)
			}
		case <-deadline:
			c.t.Fatalf("timed out waiting for command %v on gateway %s", want, c.gatewayID)
		}
	}
}

func (c *wsClient) close() {
	_ = c.conn.Close()
}

func singleConvID(a, b uint64) string {
	if a > b {
		a, b = b, a
	}
	return fmt.Sprintf("c2c:%d_%d", a, b)
}

func TestM1_DistributedSingleChatEndToEnd(t *testing.T) {
	// 1. Register Alice (2 devices) and Bob (1 device)
	aliceD1 := registerAndLogin(t, "alice", "dev-alice-1")
	aliceD2 := loginDevice(t, aliceD1.Username, "StrongPass!2026", "dev-alice-2")
	bob := registerAndLogin(t, "bob", "dev-bob-1")
	convID := singleConvID(aliceD1.UserID, bob.UserID)

	// Verify user lookup endpoint works
	var lookupResp struct {
		Profile struct {
			UserID   string `json:"user_id"`
			Username string `json:"username"`
		} `json:"profile"`
	}
	httpJSON(t, http.MethodGet, "/api/v1/users/lookup?username="+bob.Username, aliceD1.AccessToken, nil, &lookupResp)
	if lookupResp.Profile.UserID != bob.UserIDStr {
		t.Fatalf("lookup mismatch: got %s want %s", lookupResp.Profile.UserID, bob.UserIDStr)
	}

	// 2. Connect Alice D1 -> gw-1, Alice D2 -> gw-2, Bob -> gw-2 (cross-gateway!)
	wsAlice1 := dialAndAuth(t, gw1URL(), aliceD1)
	defer wsAlice1.close()
	wsAlice2 := dialAndAuth(t, gw2URL(), aliceD2)
	defer wsAlice2.close()
	wsBob := dialAndAuth(t, gw2URL(), bob)
	defer wsBob.close()

	if wsAlice1.gatewayID != "gw-1" || wsBob.gatewayID != "gw-2" || wsAlice2.gatewayID != "gw-2" {
		t.Fatalf("unexpected gateway assignment: alice1=%s alice2=%s bob=%s", wsAlice1.gatewayID, wsAlice2.gatewayID, wsBob.gatewayID)
	}

	// Verify Ping/Pong heartbeat works
	wsAlice1.sendFrame(gatewayv1.Command_COMMAND_PING, "ping-1", &gatewayv1.PingPayload{ClientTsMs: time.Now().UnixMilli()})
	wsAlice1.waitCommand(gatewayv1.Command_COMMAND_PONG, 3*time.Second)

	// 3. Cross-gateway message delivery + multi-device self-sync
	cMsgID1 := "cmsg-" + uuid.NewString()
	wsAlice1.sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, "send-1", &gatewayv1.SendMsgReq{
		ClientMsgId:    cMsgID1,
		ConversationId: convID,
		ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
		TargetId:       bob.UserID,
		MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
		Payload: &commonv1.MessagePayload{
			Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: "hello across gateways!"}},
		},
	})

	ackFrame := wsAlice1.waitCommand(gatewayv1.Command_COMMAND_SEND_MSG_ACK, 5*time.Second)
	var ack1 gatewayv1.SendMsgAck
	_ = proto.Unmarshal(ackFrame.Payload, &ack1)
	if ack1.Seq != 1 || ack1.MsgId == 0 || ack1.ConversationId != convID {
		t.Fatalf("unexpected ack1: %+v", &ack1)
	}

	// Bob receives on gw-2
	bobPushFrame := wsBob.waitCommand(gatewayv1.Command_COMMAND_PUSH_MSG, 8*time.Second)
	var bobPush gatewayv1.PushMsg
	_ = proto.Unmarshal(bobPushFrame.Payload, &bobPush)
	if bobPush.IsSelfSync || bobPush.Message.Seq != 1 || bobPush.Message.MsgId != ack1.MsgId {
		t.Fatalf("unexpected bob push: %+v", &bobPush)
	}

	// Alice D2 receives self-sync on gw-2
	alice2PushFrame := wsAlice2.waitCommand(gatewayv1.Command_COMMAND_PUSH_MSG, 8*time.Second)
	var alice2Push gatewayv1.PushMsg
	_ = proto.Unmarshal(alice2PushFrame.Payload, &alice2Push)
	if !alice2Push.IsSelfSync || alice2Push.Message.Seq != 1 || alice2Push.Message.MsgId != ack1.MsgId {
		t.Fatalf("unexpected alice2 self-sync push: %+v", &alice2Push)
	}

	// 4. Concurrent idempotency test: 5 concurrent sends with identical client_msg_id -> single seq=2
	cMsgIDDup := "cmsg-dup-" + uuid.NewString()
	const dupN = 5
	for i := 0; i < dupN; i++ {
		wsAlice1.sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, fmt.Sprintf("dup-%d", i), &gatewayv1.SendMsgReq{
			ClientMsgId:    cMsgIDDup,
			ConversationId: convID,
			ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
			TargetId:       bob.UserID,
			MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
			Payload: &commonv1.MessagePayload{
				Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: "idempotent payload"}},
			},
		})
	}
	var dupMsgID, dupSeq uint64
	for i := 0; i < dupN; i++ {
		f := wsAlice1.waitCommand(gatewayv1.Command_COMMAND_SEND_MSG_ACK, 5*time.Second)
		var a gatewayv1.SendMsgAck
		_ = proto.Unmarshal(f.Payload, &a)
		if i == 0 {
			dupMsgID, dupSeq = a.MsgId, a.Seq
		} else if a.MsgId != dupMsgID || a.Seq != dupSeq {
			t.Fatalf("idempotency violated: got (%d,%d) want (%d,%d)", a.MsgId, a.Seq, dupMsgID, dupSeq)
		}
	}
	if dupSeq != 2 {
		t.Fatalf("expected deduplicated seq=2, got %d", dupSeq)
	}
	// Drain Bob's seq=2 push
	bobPush2Frame := wsBob.waitCommand(gatewayv1.Command_COMMAND_PUSH_MSG, 8*time.Second)
	var bobPush2 gatewayv1.PushMsg
	_ = proto.Unmarshal(bobPush2Frame.Payload, &bobPush2)
	if bobPush2.Message.Seq != 2 {
		t.Fatalf("expected bob push seq=2, got %d", bobPush2.Message.Seq)
	}

	// Wait briefly for async conversation-svc consumer to project unread=2 for Bob
	var bobUnread uint32
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		var syncResp struct {
			Conversations []struct {
				ConversationID string `json:"conversation_id"`
				MaxSeq         uint64 `json:"max_seq"`
				UnreadCount    uint32 `json:"unread_count"`
			} `json:"conversations"`
		}
		httpJSON(t, http.MethodGet, "/api/v1/conversations/sync?since_ver=0&limit=20", bob.AccessToken, nil, &syncResp)
		for _, c := range syncResp.Conversations {
			if c.ConversationID == convID && c.MaxSeq == 2 {
				bobUnread = c.UnreadCount
				break
			}
		}
		if bobUnread == 2 {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	if bobUnread != 2 {
		t.Fatalf("expected Bob unread_count=2 after 2 unique messages (with 5x dup), got %d", bobUnread)
	}

	// 5. Read receipt: Bob marks read_seq=2 -> Alice receives ReadReceiptNotify on gw-1
	wsBob.sendFrame(gatewayv1.Command_COMMAND_MARK_READ_REQ, "read-1", &gatewayv1.MarkReadReq{
		ConversationId: convID,
		ReadSeq:        2,
	})
	rrFrame := wsAlice1.waitCommand(gatewayv1.Command_COMMAND_READ_RECEIPT_NOTIFY, 8*time.Second)
	var rr gatewayv1.ReadReceiptNotify
	_ = proto.Unmarshal(rrFrame.Payload, &rr)
	if rr.IsSelfSync || rr.ReaderUserId != bob.UserID || rr.ReadSeq != 2 {
		t.Fatalf("unexpected read receipt for Alice: %+v", &rr)
	}

	// 6. Offline & gateway failover + seq range sync (gap recovery):
	// Bob disconnects from gw-2; Alice sends 3 messages (seq 3, 4, 5); Bob reconnects to gw-1 and pulls [3..5].
	wsBob.close()
	time.Sleep(300 * time.Millisecond)

	for seqExpected := uint64(3); seqExpected <= 5; seqExpected++ {
		wsAlice1.sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, fmt.Sprintf("offline-%d", seqExpected), &gatewayv1.SendMsgReq{
			ClientMsgId:    fmt.Sprintf("cmsg-off-%d-%s", seqExpected, uuid.NewString()[:6]),
			ConversationId: convID,
			ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
			TargetId:       bob.UserID,
			MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
			Payload: &commonv1.MessagePayload{
				Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: fmt.Sprintf("offline msg #%d", seqExpected)}},
			},
		})
		f := wsAlice1.waitCommand(gatewayv1.Command_COMMAND_SEND_MSG_ACK, 5*time.Second)
		var a gatewayv1.SendMsgAck
		_ = proto.Unmarshal(f.Payload, &a)
		if a.Seq != seqExpected {
			t.Fatalf("expected seq=%d, got %d", seqExpected, a.Seq)
		}
	}

	// Bob reconnects to gw-1 (switched gateway!)
	wsBobFailover := dialAndAuth(t, gw1URL(), bob)
	defer wsBobFailover.close()
	if wsBobFailover.gatewayID != "gw-1" {
		t.Fatalf("expected Bob failover to gw-1, got %s", wsBobFailover.gatewayID)
	}

	// Pull missed range [3..5]
	var msgResp struct {
		Messages []struct {
			Seq  uint64 `json:"seq"`
			Text string `json:"text"`
		} `json:"messages"`
		HasMore bool `json:"has_more"`
	}
	httpJSON(t, http.MethodGet, fmt.Sprintf("/api/v1/conversations/%s/messages?from_seq=3&to_seq=5&limit=50", convID), bob.AccessToken, nil, &msgResp)
	if len(msgResp.Messages) != 3 {
		t.Fatalf("expected 3 missed messages, got %d: %+v", len(msgResp.Messages), msgResp.Messages)
	}
	for idx, m := range msgResp.Messages {
		wantSeq := uint64(3 + idx)
		if m.Seq != wantSeq {
			t.Fatalf("out of order sync: idx=%d got seq=%d want %d", idx, m.Seq, wantSeq)
		}
	}
}
