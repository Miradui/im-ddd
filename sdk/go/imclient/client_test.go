package imclient

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
	"google.golang.org/protobuf/proto"
)

func mustFrame(t *testing.T, version uint32, cmd gatewayv1.Command, reqID string, payload proto.Message) []byte {
	t.Helper()
	var pb []byte
	if payload != nil {
		var err error
		pb, err = proto.Marshal(payload)
		if err != nil {
			t.Fatalf("marshal payload: %v", err)
		}
	}
	b, err := proto.Marshal(&gatewayv1.Frame{
		Version:   version,
		Command:   cmd,
		RequestId: reqID,
		Timestamp: time.Now().UnixMilli(),
		Payload:   pb,
	})
	if err != nil {
		t.Fatalf("marshal frame: %v", err)
	}
	return b
}

func TestClientRetryGapRepairFailoverAndCompat(t *testing.T) {
	var (
		sendAttempts atomic.Int32
		gw1Hits      atomic.Int32
		gw2Hits      atomic.Int32
		firstClient  string
		mu           sync.Mutex
	)

	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}

	mux := http.NewServeMux()
	mux.HandleFunc("/ws1", func(w http.ResponseWriter, r *http.Request) {
		gw1Hits.Add(1)
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()

		// 1. Expect AUTH_REQ
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return
		}
		var f gatewayv1.Frame
		_ = proto.Unmarshal(raw, &f)
		_ = conn.WriteMessage(websocket.BinaryMessage, mustFrame(t, 1, gatewayv1.Command_COMMAND_AUTH_RESP, f.RequestId, &gatewayv1.AuthResp{
			Success:   true,
			UserId:    100,
			GatewayId: "gw-1",
			ConnId:    "c-1",
		}))

		// 2. Send unknown future command (forward-compat)
		_ = conn.WriteMessage(websocket.BinaryMessage, mustFrame(t, 3, gatewayv1.Command(999), "future-1", nil))

		// 3. Receive two SEND_MSG_REQ attempts (drop first ACK, ACK second)
		for {
			_, raw, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var rf gatewayv1.Frame
			_ = proto.Unmarshal(raw, &rf)
			if rf.Command == gatewayv1.Command_COMMAND_SEND_MSG_REQ {
				var req gatewayv1.SendMsgReq
				_ = proto.Unmarshal(rf.Payload, &req)
				n := sendAttempts.Add(1)
				mu.Lock()
				if n == 1 {
					firstClient = req.ClientMsgId
					mu.Unlock()
					continue // drop ACK to force retry
				}
				if req.ClientMsgId != firstClient {
					mu.Unlock()
					t.Errorf("retry changed clientMsgId: %q != %q", req.ClientMsgId, firstClient)
					return
				}
				mu.Unlock()

				_ = conn.WriteMessage(websocket.BinaryMessage, mustFrame(t, 1, gatewayv1.Command_COMMAND_SEND_MSG_ACK, rf.RequestId, &gatewayv1.SendMsgAck{
					ClientMsgId:    req.ClientMsgId,
					ConversationId: req.ConversationId,
					MsgId:          5001,
					Seq:            1,
					ServerTsMs:     time.Now().UnixMilli(),
				}))

				// Push seq=3 directly (creating a gap at seq=2)
				_ = conn.WriteMessage(websocket.BinaryMessage, mustFrame(t, 1, gatewayv1.Command_COMMAND_PUSH_MSG, "push-3", &gatewayv1.PushMsg{
					Message: &commonv1.MessageItem{
						MsgId:          5003,
						ClientMsgId:    "peer-3",
						ConversationId: req.ConversationId,
						ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
						Seq:            3,
						SenderId:       200,
						MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
						Status:         commonv1.MessageStatus_MESSAGE_STATUS_NORMAL,
						Payload: &commonv1.MessagePayload{
							Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: "seq-3"}},
							Ext:  map[string]string{"sdk": "ts"},
						},
						CreatedAtMs: time.Now().UnixMilli(),
					},
				}))

				// Wait briefly then simulate gateway graceful drain with 1001 Going Away
				time.Sleep(80 * time.Millisecond)
				_ = conn.WriteControl(websocket.CloseMessage,
					websocket.FormatCloseMessage(websocket.CloseGoingAway, "gateway draining"),
					time.Now().Add(time.Second))
				return
			}
		}
	})

	mux.HandleFunc("/ws2", func(w http.ResponseWriter, r *http.Request) {
		gw2Hits.Add(1)
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return
		}
		var f gatewayv1.Frame
		_ = proto.Unmarshal(raw, &f)
		_ = conn.WriteMessage(websocket.BinaryMessage, mustFrame(t, 1, gatewayv1.Command_COMMAND_AUTH_RESP, f.RequestId, &gatewayv1.AuthResp{
			Success:   true,
			UserId:    100,
			GatewayId: "gw-2",
			ConnId:    "c-2",
		}))
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	})

	mux.HandleFunc("/api/v1/conversations/", func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/messages") {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"has_more": false,
				"messages": []map[string]any{
					{
						"msg_id":          "5002",
						"client_msg_id":   "peer-2",
						"conversation_id": "c2c:100_200",
						"conv_type":       1,
						"seq":             2,
						"sender_id":       "200",
						"status":          1,
						"text":            "gap-filled-2",
						"created_at_ms":   time.Now().UnixMilli(),
					},
				},
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	wsBase := "ws" + strings.TrimPrefix(srv.URL, "http")

	var (
		gotMsgs    []uint64
		gotNotices int
		recvMu     sync.Mutex
		reconnCh   = make(chan struct{}, 2)
	)

	client := New(Config{
		APIBaseURL:      srv.URL,
		WSURLs:          []string{wsBase + "/ws1", wsBase + "/ws2"},
		HeartbeatMs:     0,
		AckTimeoutMs:    50,
		MaxSendRetries:  3,
		AutoReconnect:   true,
		ReconnectBaseMs: 20,
		OnMessage: func(msg Message) {
			recvMu.Lock()
			gotMsgs = append(gotMsgs, msg.Seq)
			recvMu.Unlock()
		},
		OnProtocolNotice: func(version uint32, command int32, note string) {
			recvMu.Lock()
			gotNotices++
			recvMu.Unlock()
		},
		OnStateChange: func(prev, next ConnectionState, _ string) {
			if prev == StateAuthenticating && next == StateConnected && gw2Hits.Load() > 0 {
				select {
				case reconnCh <- struct{}{}:
				default:
				}
			}
		},
	})
	defer client.Close()

	client.SetSession(Session{
		UserID:      100,
		Username:    "alice",
		DeviceID:    "go-test-1",
		AccessToken: "tok",
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := client.Connect(ctx); err != nil {
		t.Fatalf("Connect: %v", err)
	}

	sent, err := client.SendText(ctx, "c2c:100_200", ConvSingle, 200, "hello from go", &SendOptions{
		Ext: map[string]string{"sdk": "go"},
	})
	if err != nil {
		t.Fatalf("SendText: %v", err)
	}
	if sent.Seq != 1 || sent.MsgID != 5001 {
		t.Fatalf("unexpected acked msg: %+v", sent)
	}
	if sendAttempts.Load() < 2 {
		t.Fatalf("expected retry >= 2 attempts, got %d", sendAttempts.Load())
	}

	// Wait for 1001 failover to gw2
	select {
	case <-reconnCh:
	case <-time.After(3 * time.Second):
		t.Fatalf("expected failover reconnect to ws2 (gw1=%d gw2=%d)", gw1Hits.Load(), gw2Hits.Load())
	}

	// Give async gap-pull a brief moment to complete
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && client.GapTracker.LocalSeq("c2c:100_200") < 3 {
		time.Sleep(15 * time.Millisecond)
	}

	if client.GapTracker.LocalSeq("c2c:100_200") != 3 {
		t.Fatalf("expected gap repaired to seq 3, got %d", client.GapTracker.LocalSeq("c2c:100_200"))
	}

	recvMu.Lock()
	defer recvMu.Unlock()
	if gotNotices == 0 {
		t.Fatalf("expected protocol forward-compat notice to be emitted")
	}
	if len(gotMsgs) < 2 {
		t.Fatalf("expected both seq 3 (push) and seq 2 (gap pull), got %v", gotMsgs)
	}
}
