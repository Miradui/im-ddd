package ws_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	conversationv1 "github.com/hxf/im-ddd/api/gen/go/conversation/v1"
	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
	messagev1 "github.com/hxf/im-ddd/api/gen/go/message/v1"
	presencev1 "github.com/hxf/im-ddd/api/gen/go/presence/v1"
	"github.com/hxf/im-ddd/pkg/auth/jwt"
	"github.com/hxf/im-ddd/services/gateway/internal/connmgr"
	"github.com/hxf/im-ddd/services/gateway/internal/grpcserver"
	"github.com/hxf/im-ddd/services/gateway/internal/ws"
)

type fakeValidator struct {
	verifier *jwt.Verifier
}

func (v *fakeValidator) VerifyAccessToken(_ context.Context, token string) (*jwt.Claims, error) {
	return v.verifier.Verify(token)
}

type fakePresence struct {
	presencev1.PresenceServiceClient
	mu           sync.Mutex
	registered   []*presencev1.RegisterSessionRequest
	unregistered []*presencev1.UnregisterSessionRequest
}

func (p *fakePresence) RegisterSession(_ context.Context, req *presencev1.RegisterSessionRequest, _ ...grpc.CallOption) (*presencev1.RegisterSessionResponse, error) {
	p.mu.Lock()
	p.registered = append(p.registered, req)
	p.mu.Unlock()
	return &presencev1.RegisterSessionResponse{Ok: true}, nil
}

func (p *fakePresence) UnregisterSession(_ context.Context, req *presencev1.UnregisterSessionRequest, _ ...grpc.CallOption) (*presencev1.UnregisterSessionResponse, error) {
	p.mu.Lock()
	p.unregistered = append(p.unregistered, req)
	p.mu.Unlock()
	return &presencev1.UnregisterSessionResponse{Removed: true}, nil
}

func (p *fakePresence) RefreshHeartbeat(_ context.Context, _ *presencev1.RefreshHeartbeatRequest, _ ...grpc.CallOption) (*presencev1.RefreshHeartbeatResponse, error) {
	return &presencev1.RefreshHeartbeatResponse{Ok: true}, nil
}

type fakeMessage struct {
	messagev1.MessageServiceClient
	mu       sync.Mutex
	lastReq  *messagev1.SendMessageRequest
	sendFunc func(req *messagev1.SendMessageRequest) (*messagev1.SendMessageResponse, error)
}

func (m *fakeMessage) SendMessage(_ context.Context, req *messagev1.SendMessageRequest, _ ...grpc.CallOption) (*messagev1.SendMessageResponse, error) {
	m.mu.Lock()
	m.lastReq = req
	fn := m.sendFunc
	m.mu.Unlock()
	if fn != nil {
		return fn(req)
	}
	return &messagev1.SendMessageResponse{
		MsgId:          777777,
		ConversationId: req.ConversationId,
		Seq:            5,
		ServerTsMs:     1700000000123,
	}, nil
}

type fakeConversation struct {
	conversationv1.ConversationServiceClient
}

func (c *fakeConversation) MarkRead(_ context.Context, req *conversationv1.MarkReadRequest, _ ...grpc.CallOption) (*conversationv1.MarkReadResponse, error) {
	return &conversationv1.MarkReadResponse{ReadSeq: req.ReadSeq, UnreadCount: 0}, nil
}

func TestGatewayWS_AuthPingSendPushAndKick(t *testing.T) {
	pub, priv, err := jwt.GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	signer, _ := jwt.NewSigner(priv, "im-test", time.Hour)
	verifier, _ := jwt.NewVerifier(pub, "")
	token, err := signer.Sign(jwt.Claims{UserID: 1001, DeviceID: "dev-web-1", Platform: "web"})
	if err != nil {
		t.Fatalf("Sign token: %v", err)
	}

	mgr := connmgr.NewManager(8)
	pres := &fakePresence{}
	wsHandler := ws.NewHandler(ws.Dependencies{
		GatewayID:    "gw-1",
		ConnMgr:      mgr,
		Auth:         &fakeValidator{verifier: verifier},
		Presence:     pres,
		Message:      &fakeMessage{},
		Conversation: &fakeConversation{},
	})
	internalSrv := grpcserver.NewServer(mgr, nil)

	mux := http.NewServeMux()
	mux.Handle("/ws", wsHandler)
	ts := httptest.NewServer(mux)
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"
	client, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Dial ws: %v", err)
	}
	defer func() { _ = client.Close() }()

	sendFrame := func(cmd gatewayv1.Command, reqID string, msg proto.Message) {
		t.Helper()
		var payload []byte
		if msg != nil {
			var err error
			payload, err = proto.Marshal(msg)
			if err != nil {
				t.Fatalf("marshal payload: %v", err)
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
			t.Fatalf("marshal frame: %v", err)
		}
		if err := client.WriteMessage(websocket.BinaryMessage, raw); err != nil {
			t.Fatalf("write ws frame: %v", err)
		}
	}

	readFrame := func() *gatewayv1.Frame {
		t.Helper()
		_ = client.SetReadDeadline(time.Now().Add(3 * time.Second))
		_, data, err := client.ReadMessage()
		if err != nil {
			t.Fatalf("read ws frame: %v", err)
		}
		var frame gatewayv1.Frame
		if err := proto.Unmarshal(data, &frame); err != nil {
			t.Fatalf("unmarshal frame: %v", err)
		}
		return &frame
	}

	// 1. Auth
	sendFrame(gatewayv1.Command_COMMAND_AUTH_REQ, "req-auth", &gatewayv1.AuthReq{
		AccessToken: token,
		DeviceId:    "dev-web-1",
		Platform:    commonv1.Platform_PLATFORM_WEB,
	})
	authFrame := readFrame()
	if authFrame.Command != gatewayv1.Command_COMMAND_AUTH_RESP || authFrame.RequestId != "req-auth" {
		t.Fatalf("unexpected auth frame: %+v", authFrame)
	}
	var authResp gatewayv1.AuthResp
	if err := proto.Unmarshal(authFrame.Payload, &authResp); err != nil || !authResp.Success || authResp.GatewayId != "gw-1" || authResp.UserId != 1001 {
		t.Fatalf("unexpected AuthResp: %+v err=%v", &authResp, err)
	}
	connID := authResp.ConnId

	// 2. Ping -> Pong
	sendFrame(gatewayv1.Command_COMMAND_PING, "req-ping", &gatewayv1.PingPayload{ClientTsMs: 123456})
	pongFrame := readFrame()
	if pongFrame.Command != gatewayv1.Command_COMMAND_PONG {
		t.Fatalf("expected PONG, got %v", pongFrame.Command)
	}
	var pong gatewayv1.PongPayload
	_ = proto.Unmarshal(pongFrame.Payload, &pong)
	if pong.ClientTsMs != 123456 {
		t.Fatalf("expected echoed client_ts_ms=123456, got %d", pong.ClientTsMs)
	}

	// 3. SendMsg -> SendMsgAck
	sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, "req-msg", &gatewayv1.SendMsgReq{
		ClientMsgId:    "cmsg-1",
		ConversationId: "c2c:1001_1002",
		ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
		TargetId:       1002,
		MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
		Payload: &commonv1.MessagePayload{
			Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: "hello"}},
		},
	})
	ackFrame := readFrame()
	if ackFrame.Command != gatewayv1.Command_COMMAND_SEND_MSG_ACK {
		t.Fatalf("expected SEND_MSG_ACK, got %v", ackFrame.Command)
	}
	var ack gatewayv1.SendMsgAck
	_ = proto.Unmarshal(ackFrame.Payload, &ack)
	if ack.MsgId != 777777 || ack.Seq != 5 {
		t.Fatalf("unexpected ack: %+v", &ack)
	}

	// 4. Internal gRPC BatchPush -> Client receives PushMsg
	pushPayload, _ := proto.Marshal(&gatewayv1.PushMsg{
		Message: &commonv1.MessageItem{MsgId: 888888, Seq: 6, ConversationId: "c2c:1001_1002"},
	})
	pushResp, err := internalSrv.BatchPush(context.Background(), &gatewayv1.BatchPushRequest{
		Targets: []*gatewayv1.PushTarget{
			{
				ConnId: connID,
				Frame: &gatewayv1.Frame{
					Version: 1,
					Command: gatewayv1.Command_COMMAND_PUSH_MSG,
					Payload: pushPayload,
				},
			},
			{
				ConnId: "non-existent",
				Frame:  &gatewayv1.Frame{Version: 1, Command: gatewayv1.Command_COMMAND_PUSH_MSG},
			},
		},
	})
	if err != nil || pushResp.DeliveredCount != 1 || len(pushResp.FailedConnIds) != 1 {
		t.Fatalf("unexpected BatchPushResponse: %+v err=%v", pushResp, err)
	}
	pushedFrame := readFrame()
	if pushedFrame.Command != gatewayv1.Command_COMMAND_PUSH_MSG {
		t.Fatalf("expected PUSH_MSG, got %v", pushedFrame.Command)
	}

	// 5. Internal gRPC KickConnection -> Client receives COMMAND_KICK_NOTIFY
	kickResp, err := internalSrv.KickConnection(context.Background(), &gatewayv1.KickConnectionRequest{
		ConnId:   connID,
		Reason:   "LOGIN_ELSEWHERE",
		ByDevice: "dev-web-2",
	})
	if err != nil || !kickResp.Kicked {
		t.Fatalf("unexpected KickConnectionResponse: %+v err=%v", kickResp, err)
	}
	kickFrame := readFrame()
	if kickFrame.Command != gatewayv1.Command_COMMAND_KICK_NOTIFY {
		t.Fatalf("expected KICK_NOTIFY, got %v", kickFrame.Command)
	}
}

func TestGatewayWS_GroupSendAndPermissionDeniedError(t *testing.T) {
	pub, priv, err := jwt.GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	signer, _ := jwt.NewSigner(priv, "im-test", time.Hour)
	verifier, _ := jwt.NewVerifier(pub, "")
	token, _ := signer.Sign(jwt.Claims{UserID: 1001, DeviceID: "dev-web-1", Platform: "web"})

	const groupID uint64 = 7283910421889088801
	msgSvc := &fakeMessage{}
	mgr := connmgr.NewManager(8)
	wsHandler := ws.NewHandler(ws.Dependencies{
		GatewayID:    "gw-1",
		ConnMgr:      mgr,
		Auth:         &fakeValidator{verifier: verifier},
		Presence:     &fakePresence{},
		Message:      msgSvc,
		Conversation: &fakeConversation{},
	})

	mux := http.NewServeMux()
	mux.Handle("/ws", wsHandler)
	ts := httptest.NewServer(mux)
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"
	client, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Dial ws: %v", err)
	}
	defer func() { _ = client.Close() }()

	sendFrame := func(cmd gatewayv1.Command, reqID string, msg proto.Message) {
		t.Helper()
		payload, _ := proto.Marshal(msg)
		raw, _ := proto.Marshal(&gatewayv1.Frame{
			Version:   1,
			Command:   cmd,
			RequestId: reqID,
			Timestamp: time.Now().UnixMilli(),
			Payload:   payload,
		})
		if err := client.WriteMessage(websocket.BinaryMessage, raw); err != nil {
			t.Fatalf("write ws frame: %v", err)
		}
	}
	readFrame := func() *gatewayv1.Frame {
		t.Helper()
		_ = client.SetReadDeadline(time.Now().Add(3 * time.Second))
		_, data, err := client.ReadMessage()
		if err != nil {
			t.Fatalf("read ws frame: %v", err)
		}
		var frame gatewayv1.Frame
		if err := proto.Unmarshal(data, &frame); err != nil {
			t.Fatalf("unmarshal frame: %v", err)
		}
		return &frame
	}

	// Authenticate
	sendFrame(gatewayv1.Command_COMMAND_AUTH_REQ, "req-auth", &gatewayv1.AuthReq{
		AccessToken: token,
		DeviceId:    "dev-web-1",
		Platform:    commonv1.Platform_PLATFORM_WEB,
	})
	_ = readFrame()

	// 1. Group message passthrough
	sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, "req-grp-1", &gatewayv1.SendMsgReq{
		ClientMsgId:    "cmsg-grp-1",
		ConversationId: "grp:7283910421889088801",
		ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_GROUP,
		TargetId:       groupID,
		MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
		Payload: &commonv1.MessagePayload{
			Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: "hello group"}},
		},
	})
	ackFrame := readFrame()
	if ackFrame.Command != gatewayv1.Command_COMMAND_SEND_MSG_ACK || ackFrame.RequestId != "req-grp-1" {
		t.Fatalf("expected SEND_MSG_ACK for group msg, got %+v", ackFrame)
	}
	msgSvc.mu.Lock()
	gotReq := msgSvc.lastReq
	msgSvc.mu.Unlock()
	if gotReq == nil || gotReq.ConvType != commonv1.ConversationType_CONVERSATION_TYPE_GROUP || gotReq.TargetId != groupID || gotReq.ConversationId != "grp:7283910421889088801" {
		t.Fatalf("group SendMessageRequest mismatch: %+v", gotReq)
	}

	// 2. PermissionDenied -> COMMAND_ERROR with code=403 and exact reason
	for _, tc := range []struct {
		reqID  string
		reason string
	}{
		{reqID: "req-err-block", reason: "blocked by recipient"},
		{reqID: "req-err-mute", reason: "member is muted"},
	} {
		reason := tc.reason
		msgSvc.mu.Lock()
		msgSvc.sendFunc = func(_ *messagev1.SendMessageRequest) (*messagev1.SendMessageResponse, error) {
			return nil, status.Error(codes.PermissionDenied, reason)
		}
		msgSvc.mu.Unlock()

		sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, tc.reqID, &gatewayv1.SendMsgReq{
			ClientMsgId:    "cmsg-" + tc.reqID,
			ConversationId: "grp:7283910421889088801",
			ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_GROUP,
			TargetId:       groupID,
			MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
		})
		errFrame := readFrame()
		if errFrame.Command != gatewayv1.Command_COMMAND_ERROR || errFrame.RequestId != tc.reqID {
			t.Fatalf("expected COMMAND_ERROR for %s, got %+v", tc.reqID, errFrame)
		}
		var errPayload gatewayv1.ErrorPayload
		if err := proto.Unmarshal(errFrame.Payload, &errPayload); err != nil {
			t.Fatalf("unmarshal ErrorPayload: %v", err)
		}
		if errPayload.Code != 403 || errPayload.Message != tc.reason {
			t.Fatalf("expected 403 %q, got %d %q", tc.reason, errPayload.Code, errPayload.Message)
		}
	}
}

func TestGatewayWS_RateLimitReturns429WithoutClosingConn(t *testing.T) {
	pub, priv, err := jwt.GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	signer, _ := jwt.NewSigner(priv, "im-test", time.Hour)
	verifier, _ := jwt.NewVerifier(pub, "")
	token, _ := signer.Sign(jwt.Claims{UserID: 2001, DeviceID: "dev-flood-1", Platform: "web"})

	mgr := connmgr.NewManager(8)
	wsHandler := ws.NewHandler(ws.Dependencies{
		GatewayID:      "gw-1",
		ConnMgr:        mgr,
		Auth:           &fakeValidator{verifier: verifier},
		Presence:       &fakePresence{},
		Message:        &fakeMessage{},
		Conversation:   &fakeConversation{},
		RateLimitRPS:   1,
		RateLimitBurst: 2,
	})

	mux := http.NewServeMux()
	mux.Handle("/ws", wsHandler)
	ts := httptest.NewServer(mux)
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"
	client, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Dial ws: %v", err)
	}
	defer func() { _ = client.Close() }()

	sendFrame := func(cmd gatewayv1.Command, reqID string, msg proto.Message) {
		t.Helper()
		payload, _ := proto.Marshal(msg)
		raw, _ := proto.Marshal(&gatewayv1.Frame{
			Version:   1,
			Command:   cmd,
			RequestId: reqID,
			Timestamp: time.Now().UnixMilli(),
			Payload:   payload,
		})
		if err := client.WriteMessage(websocket.BinaryMessage, raw); err != nil {
			t.Fatalf("write ws frame: %v", err)
		}
	}
	readFrame := func() *gatewayv1.Frame {
		t.Helper()
		_ = client.SetReadDeadline(time.Now().Add(3 * time.Second))
		_, data, err := client.ReadMessage()
		if err != nil {
			t.Fatalf("read ws frame: %v", err)
		}
		var frame gatewayv1.Frame
		if err := proto.Unmarshal(data, &frame); err != nil {
			t.Fatalf("unmarshal frame: %v", err)
		}
		return &frame
	}

	// Authenticate
	sendFrame(gatewayv1.Command_COMMAND_AUTH_REQ, "req-auth", &gatewayv1.AuthReq{
		AccessToken: token,
		DeviceId:    "dev-flood-1",
		Platform:    commonv1.Platform_PLATFORM_WEB,
	})
	_ = readFrame()

	// Send 2 messages (within burst=2) -> should receive SEND_MSG_ACK.
	for i := 1; i <= 2; i++ {
		sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, "req-ok", &gatewayv1.SendMsgReq{
			ClientMsgId:    "cmsg-ok",
			ConversationId: "c2c:2001_2002",
			ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
			TargetId:       2002,
			MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
		})
		ack := readFrame()
		if ack.Command != gatewayv1.Command_COMMAND_SEND_MSG_ACK {
			t.Fatalf("burst message %d: expected SEND_MSG_ACK, got %v", i, ack.Command)
		}
	}

	// 3rd message immediately exceeds burst=2 -> must get COMMAND_ERROR 429.
	sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, "req-flood-send", &gatewayv1.SendMsgReq{
		ClientMsgId:    "cmsg-flood",
		ConversationId: "c2c:2001_2002",
		ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
		TargetId:       2002,
		MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
	})
	errFrame := readFrame()
	if errFrame.Command != gatewayv1.Command_COMMAND_ERROR || errFrame.RequestId != "req-flood-send" {
		t.Fatalf("expected COMMAND_ERROR on flood send, got %+v", errFrame)
	}
	var errPayload gatewayv1.ErrorPayload
	if err := proto.Unmarshal(errFrame.Payload, &errPayload); err != nil {
		t.Fatalf("unmarshal ErrorPayload: %v", err)
	}
	if errPayload.Code != 429 || errPayload.Message != "rate limit exceeded" {
		t.Fatalf("expected 429 'rate limit exceeded', got %d %q", errPayload.Code, errPayload.Message)
	}

	// MarkRead should also be rate limited with 429.
	sendFrame(gatewayv1.Command_COMMAND_MARK_READ_REQ, "req-flood-read", &gatewayv1.MarkReadReq{
		ConversationId: "c2c:2001_2002",
		ReadSeq:        5,
	})
	readErrFrame := readFrame()
	if readErrFrame.Command != gatewayv1.Command_COMMAND_ERROR || readErrFrame.RequestId != "req-flood-read" {
		t.Fatalf("expected COMMAND_ERROR on flood mark_read, got %+v", readErrFrame)
	}
	var readErrPayload gatewayv1.ErrorPayload
	_ = proto.Unmarshal(readErrFrame.Payload, &readErrPayload)
	if readErrPayload.Code != 429 {
		t.Fatalf("expected 429 for mark_read, got %d", readErrPayload.Code)
	}

	// Connection must remain open: PING still gets PONG.
	sendFrame(gatewayv1.Command_COMMAND_PING, "req-ping-after-429", &gatewayv1.PingPayload{ClientTsMs: 999})
	pong := readFrame()
	if pong.Command != gatewayv1.Command_COMMAND_PONG || pong.RequestId != "req-ping-after-429" {
		t.Fatalf("expected PONG after 429 (conn must stay open), got %+v", pong)
	}
}
