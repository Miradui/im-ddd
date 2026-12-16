package ws_test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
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
	mu           sync.Mutex
	lastReq      *messagev1.SendMessageRequest
	sendFunc     func(req *messagev1.SendMessageRequest) (*messagev1.SendMessageResponse, error)
	sendCtxFunc  func(ctx context.Context, req *messagev1.SendMessageRequest) (*messagev1.SendMessageResponse, error)
	batchFunc    func(req *messagev1.SendMessageBatchRequest) (*messagev1.SendMessageBatchResponse, error)
	batchCtxFunc func(ctx context.Context, req *messagev1.SendMessageBatchRequest) (*messagev1.SendMessageBatchResponse, error)
}

func (m *fakeMessage) SendMessage(ctx context.Context, req *messagev1.SendMessageRequest, _ ...grpc.CallOption) (*messagev1.SendMessageResponse, error) {
	m.mu.Lock()
	m.lastReq = req
	ctxFn := m.sendCtxFunc
	fn := m.sendFunc
	m.mu.Unlock()
	if ctxFn != nil {
		return ctxFn(ctx, req)
	}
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

func (m *fakeMessage) SendMessageBatch(ctx context.Context, req *messagev1.SendMessageBatchRequest, _ ...grpc.CallOption) (*messagev1.SendMessageBatchResponse, error) {
	m.mu.Lock()
	ctxFn := m.batchCtxFunc
	fn := m.batchFunc
	m.mu.Unlock()
	if ctxFn != nil {
		return ctxFn(ctx, req)
	}
	if fn != nil {
		return fn(req)
	}
	return nil, status.Error(codes.Unimplemented, "batch not mocked")
}

type fakeConversation struct {
	conversationv1.ConversationServiceClient
	markReadFunc    func(req *conversationv1.MarkReadRequest) (*conversationv1.MarkReadResponse, error)
	markReadCtxFunc func(ctx context.Context, req *conversationv1.MarkReadRequest) (*conversationv1.MarkReadResponse, error)
}

func (c *fakeConversation) MarkRead(ctx context.Context, req *conversationv1.MarkReadRequest, _ ...grpc.CallOption) (*conversationv1.MarkReadResponse, error) {
	if c.markReadCtxFunc != nil {
		return c.markReadCtxFunc(ctx, req)
	}
	if c.markReadFunc != nil {
		return c.markReadFunc(req)
	}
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

func TestGatewayWS_BurstCoalescingOrderBarrierAndUnimplementedFallback(t *testing.T) {
	pub, priv, err := jwt.GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	signer, _ := jwt.NewSigner(priv, "im-test", time.Hour)
	verifier, _ := jwt.NewVerifier(pub, "")
	token, _ := signer.Sign(jwt.Claims{UserID: 3001, DeviceID: "dev-batch-1", Platform: "web"})

	var (
		mu          sync.Mutex
		events      []string
		batchSizes  []int
		nextSeq     uint64
		firstIn     = make(chan struct{})
		releaseHead = make(chan struct{})
	)
	msgSvc := &fakeMessage{
		sendFunc: func(req *messagev1.SendMessageRequest) (*messagev1.SendMessageResponse, error) {
			if req.ClientMsgId == "m1" {
				close(firstIn)
				<-releaseHead
			}
			mu.Lock()
			nextSeq++
			seq := nextSeq
			events = append(events, "single:"+req.ClientMsgId)
			mu.Unlock()
			return &messagev1.SendMessageResponse{
				MsgId: 9000 + seq, ConversationId: req.ConversationId, Seq: seq, ServerTsMs: 1700000000000 + int64(seq),
			}, nil
		},
		batchFunc: func(req *messagev1.SendMessageBatchRequest) (*messagev1.SendMessageBatchResponse, error) {
			mu.Lock()
			batchSizes = append(batchSizes, len(req.Items))
			results := make([]*messagev1.SendMessageBatchItemResult, len(req.Items))
			for i, it := range req.Items {
				cid := it.Request.ClientMsgId
				events = append(events, "batch:"+cid)
				if cid == "m3-forbidden" {
					results[i] = &messagev1.SendMessageBatchItemResult{
						GrpcCode: uint32(codes.PermissionDenied),
						ErrorMsg: "blocked by recipient",
					}
					continue
				}
				nextSeq++
				seq := nextSeq
				results[i] = &messagev1.SendMessageBatchItemResult{
					Response: &messagev1.SendMessageResponse{
						MsgId: 9000 + seq, ConversationId: it.Request.ConversationId, Seq: seq, ServerTsMs: 1700000000000 + int64(seq),
					},
				}
			}
			mu.Unlock()
			return &messagev1.SendMessageBatchResponse{Results: results}, nil
		},
	}
	convSvc := &fakeConversation{
		markReadFunc: func(req *conversationv1.MarkReadRequest) (*conversationv1.MarkReadResponse, error) {
			mu.Lock()
			events = append(events, "mark_read")
			mu.Unlock()
			return &conversationv1.MarkReadResponse{ReadSeq: req.ReadSeq}, nil
		},
	}

	wsHandler := ws.NewHandler(ws.Dependencies{
		GatewayID:     "gw-1",
		ConnMgr:       connmgr.NewManager(8),
		Auth:          &fakeValidator{verifier: verifier},
		Presence:      &fakePresence{},
		Message:       msgSvc,
		Conversation:  convSvc,
		SendBatchSize: 8,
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
			Version: 1, Command: cmd, RequestId: reqID, Timestamp: time.Now().UnixMilli(), Payload: payload,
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
	sendText := func(id string) {
		sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, id, &gatewayv1.SendMsgReq{
			ClientMsgId: id, ConversationId: "c2c:3001_3002", ConvType: commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
			TargetId: 3002, MsgType: commonv1.MessageType_MESSAGE_TYPE_TEXT,
			Payload: &commonv1.MessagePayload{Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: id}}},
		})
	}

	// Authenticate.
	sendFrame(gatewayv1.Command_COMMAND_AUTH_REQ, "req-auth", &gatewayv1.AuthReq{
		AccessToken: token, DeviceId: "dev-batch-1", Platform: commonv1.Platform_PLATFORM_WEB,
	})
	_ = readFrame()

	// Send m1 and wait until unary SendMessage is in flight.
	sendText("m1")
	<-firstIn

	// While m1 is blocked, burst m2, m3-forbidden, m4, MARK_READ barrier, m5, m6, plus a PING.
	sendText("m2")
	sendText("m3-forbidden")
	sendText("m4")
	sendFrame(gatewayv1.Command_COMMAND_MARK_READ_REQ, "req-mr", &gatewayv1.MarkReadReq{ConversationId: "c2c:3001_3002", ReadSeq: 3})
	sendText("m5")
	sendText("m6")
	sendFrame(gatewayv1.Command_COMMAND_PING, "req-ping-live", &gatewayv1.PingPayload{ClientTsMs: 777})

	// PING must be answered immediately while m1 is still blocked!
	pong := readFrame()
	if pong.Command != gatewayv1.Command_COMMAND_PONG || pong.RequestId != "req-ping-live" {
		t.Fatalf("expected immediate PONG while send is blocked, got %+v", pong)
	}

	// Unblock m1 -> m2..m4 coalesce into batch 1, MARK_READ runs strictly between m4 and m5, m5..m6 coalesce into batch 2.
	close(releaseHead)

	wantFrames := []struct {
		reqID string
		cmd   gatewayv1.Command
		seq   uint64
		code  uint32
	}{
		{"m1", gatewayv1.Command_COMMAND_SEND_MSG_ACK, 1, 0},
		{"m2", gatewayv1.Command_COMMAND_SEND_MSG_ACK, 2, 0},
		{"m3-forbidden", gatewayv1.Command_COMMAND_ERROR, 0, 403},
		{"m4", gatewayv1.Command_COMMAND_SEND_MSG_ACK, 3, 0},
		{"m5", gatewayv1.Command_COMMAND_SEND_MSG_ACK, 4, 0},
		{"m6", gatewayv1.Command_COMMAND_SEND_MSG_ACK, 5, 0},
	}
	for _, want := range wantFrames {
		f := readFrame()
		if f.Command != want.cmd || f.RequestId != want.reqID {
			t.Fatalf("frame mismatch: got cmd=%v req=%s, want cmd=%v req=%s", f.Command, f.RequestId, want.cmd, want.reqID)
		}
		if want.cmd == gatewayv1.Command_COMMAND_SEND_MSG_ACK {
			var ack gatewayv1.SendMsgAck
			_ = proto.Unmarshal(f.Payload, &ack)
			if ack.Seq != want.seq {
				t.Fatalf("ack %s: seq=%d want %d", want.reqID, ack.Seq, want.seq)
			}
		} else {
			var ep gatewayv1.ErrorPayload
			_ = proto.Unmarshal(f.Payload, &ep)
			if ep.Code != want.code {
				t.Fatalf("err %s: code=%d want %d", want.reqID, ep.Code, want.code)
			}
		}
	}

	mu.Lock()
	gotEvents := append([]string(nil), events...)
	gotBatchSizes := append([]int(nil), batchSizes...)
	mu.Unlock()
	wantEvents := []string{"single:m1", "batch:m2", "batch:m3-forbidden", "batch:m4", "mark_read", "batch:m5", "batch:m6"}
	if strings.Join(gotEvents, ",") != strings.Join(wantEvents, ",") {
		t.Fatalf("order/barrier violation:\n got: %v\nwant: %v", gotEvents, wantEvents)
	}
	if len(gotBatchSizes) != 2 || gotBatchSizes[0] != 3 || gotBatchSizes[1] != 2 {
		t.Fatalf("expected batch sizes [3 2], got %v", gotBatchSizes)
	}

	// Rolling-upgrade fallback: SendMessageBatch returns Unimplemented -> gateway replays sequentially via SendMessage.
	firstFallbackIn := make(chan struct{})
	releaseFallback := make(chan struct{})
	var unimplCalls int
	msgSvc.mu.Lock()
	msgSvc.sendFunc = func(req *messagev1.SendMessageRequest) (*messagev1.SendMessageResponse, error) {
		if req.ClientMsgId == "fb1" {
			close(firstFallbackIn)
			<-releaseFallback
		}
		mu.Lock()
		nextSeq++
		seq := nextSeq
		mu.Unlock()
		return &messagev1.SendMessageResponse{
			MsgId: 9000 + seq, ConversationId: req.ConversationId, Seq: seq, ServerTsMs: 1700000000000 + int64(seq),
		}, nil
	}
	msgSvc.batchFunc = func(_ *messagev1.SendMessageBatchRequest) (*messagev1.SendMessageBatchResponse, error) {
		mu.Lock()
		unimplCalls++
		mu.Unlock()
		return nil, status.Error(codes.Unimplemented, "older message-svc")
	}
	msgSvc.mu.Unlock()

	sendText("fb1")
	<-firstFallbackIn
	sendText("fb2")
	sendText("fb3")
	sendFrame(gatewayv1.Command_COMMAND_PING, "req-ping-fb", &gatewayv1.PingPayload{ClientTsMs: 888})
	_ = readFrame() // ensure fb2 and fb3 are already queued in readLoop before releasing fb1
	close(releaseFallback)

	for i, id := range []string{"fb1", "fb2", "fb3"} {
		f := readFrame()
		var ack gatewayv1.SendMsgAck
		_ = proto.Unmarshal(f.Payload, &ack)
		if f.Command != gatewayv1.Command_COMMAND_SEND_MSG_ACK || f.RequestId != id || ack.Seq != uint64(6+i) {
			t.Fatalf("fallback %s failed: frame=%+v ack=%+v", id, f, &ack)
		}
	}
	mu.Lock()
	gotUnimplCalls := unimplCalls
	mu.Unlock()
	if gotUnimplCalls != 1 {
		t.Fatalf("expected SendMessageBatch to be attempted once before fallback, got %d", gotUnimplCalls)
	}
}

func TestGatewayWS_BatchedDisconnectCancelsRPCAndRateLimitAndErrorShapes(t *testing.T) {
	// 1. NormalizeSendBatchSize bounds.
	for _, tc := range []struct{ in, want int }{{-5, 1}, {0, 1}, {1, 1}, {16, 16}, {64, 64}, {128, 64}} {
		if got := ws.NormalizeSendBatchSize(tc.in); got != tc.want {
			t.Fatalf("NormalizeSendBatchSize(%d)=%d want %d", tc.in, got, tc.want)
		}
	}

	pub, priv, err := jwt.GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	signer, _ := jwt.NewSigner(priv, "im-test", time.Hour)
	verifier, _ := jwt.NewVerifier(pub, "")
	token, _ := signer.Sign(jwt.Claims{UserID: 4001, DeviceID: "dev-tear-1", Platform: "web"})

	// 2. Disconnect while blocked on MARK_READ_REQ with empty request_id cancels dispatchCtx
	// promptly and prevents subsequent queued items from executing.
	markReadEntered := make(chan struct{})
	markReadCanceled := make(chan struct{})
	var sendAfterCloseCalled bool
	var mu sync.Mutex

	mgr := connmgr.NewManager(8)
	pres := &fakePresence{}
	msgSvc := &fakeMessage{
		sendCtxFunc: func(_ context.Context, _ *messagev1.SendMessageRequest) (*messagev1.SendMessageResponse, error) {
			mu.Lock()
			sendAfterCloseCalled = true
			mu.Unlock()
			return &messagev1.SendMessageResponse{MsgId: 1, Seq: 1}, nil
		},
	}
	convSvc := &fakeConversation{
		markReadCtxFunc: func(ctx context.Context, _ *conversationv1.MarkReadRequest) (*conversationv1.MarkReadResponse, error) {
			close(markReadEntered)
			<-ctx.Done()
			close(markReadCanceled)
			return nil, ctx.Err()
		},
	}

	wsHandler := ws.NewHandler(ws.Dependencies{
		GatewayID:     "gw-1",
		ConnMgr:       mgr,
		Auth:          &fakeValidator{verifier: verifier},
		Presence:      pres,
		Message:       msgSvc,
		Conversation:  convSvc,
		SendBatchSize: 8,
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
	writeRawFrame := func(c *websocket.Conn, cmd gatewayv1.Command, reqID string, msg proto.Message) {
		t.Helper()
		payload, _ := proto.Marshal(msg)
		raw, _ := proto.Marshal(&gatewayv1.Frame{Version: 1, Command: cmd, RequestId: reqID, Timestamp: time.Now().UnixMilli(), Payload: payload})
		if err := c.WriteMessage(websocket.BinaryMessage, raw); err != nil {
			t.Fatalf("write ws frame: %v", err)
		}
	}
	readRawFrame := func(c *websocket.Conn) *gatewayv1.Frame {
		t.Helper()
		_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
		_, data, err := c.ReadMessage()
		if err != nil {
			t.Fatalf("read ws frame: %v", err)
		}
		var frame gatewayv1.Frame
		if err := proto.Unmarshal(data, &frame); err != nil {
			t.Fatalf("unmarshal frame: %v", err)
		}
		return &frame
	}

	writeRawFrame(client, gatewayv1.Command_COMMAND_AUTH_REQ, "auth-1", &gatewayv1.AuthReq{
		AccessToken: token, DeviceId: "dev-tear-1", Platform: commonv1.Platform_PLATFORM_WEB,
	})
	_ = readRawFrame(client)

	// Send MARK_READ with EMPTY request_id (exercises P1-4) followed by a queued SEND_MSG_REQ.
	writeRawFrame(client, gatewayv1.Command_COMMAND_MARK_READ_REQ, "", &gatewayv1.MarkReadReq{ConversationId: "c2c:4001_4002", ReadSeq: 1})
	<-markReadEntered
	writeRawFrame(client, gatewayv1.Command_COMMAND_SEND_MSG_REQ, "queued-after-mr", &gatewayv1.SendMsgReq{
		ClientMsgId: "queued-after-mr", ConversationId: "c2c:4001_4002", ConvType: commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
		TargetId: 4002, MsgType: commonv1.MessageType_MESSAGE_TYPE_TEXT,
		Payload: &commonv1.MessagePayload{Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: "should not run"}}},
	})
	writeRawFrame(client, gatewayv1.Command_COMMAND_PING, "sync-q", &gatewayv1.PingPayload{ClientTsMs: 1})
	_ = readRawFrame(client) // ensures SEND_MSG_REQ was already enqueued in readLoop

	// Abruptly close client socket -> readLoop must remove conn, close conn, cancel MarkRead ctx promptly!
	_ = client.Close()
	select {
	case <-markReadCanceled:
	case <-time.After(1 * time.Second):
		t.Fatal("MarkRead context with empty request_id was not canceled promptly on client disconnect")
	}
	// Wait briefly for readLoop defer Presence.UnregisterSession to finish.
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		pres.mu.Lock()
		nUnreg := len(pres.unregistered)
		pres.mu.Unlock()
		if nUnreg == 1 && mgr.Count() == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if mgr.Count() != 0 {
		t.Fatalf("expected ConnMgr count=0 after disconnect, got %d", mgr.Count())
	}
	mu.Lock()
	ranAfterClose := sendAfterCloseCalled
	mu.Unlock()
	if ranAfterClose {
		t.Fatal("queued SEND_MSG_REQ should not execute after conn.Done() closed")
	}

	// 3. Batched mode: rate limit 429 + malformed/truncated batch response + top-level RPC error.
	firstHeld := make(chan struct{}, 2)
	releaseFirst := make(chan struct{})
	releaseSecond := make(chan struct{})
	batchRound := 0
	msgSvc2 := &fakeMessage{
		sendFunc: func(req *messagev1.SendMessageRequest) (*messagev1.SendMessageResponse, error) {
			switch req.ClientMsgId {
			case "hold-1":
				firstHeld <- struct{}{}
				<-releaseFirst
			case "hold-2":
				firstHeld <- struct{}{}
				<-releaseSecond
			}
			return &messagev1.SendMessageResponse{MsgId: 100, ConversationId: req.ConversationId, Seq: 1}, nil
		},
		batchFunc: func(req *messagev1.SendMessageBatchRequest) (*messagev1.SendMessageBatchResponse, error) {
			batchRound++
			if batchRound == 1 {
				// Return truncated + nil-response items to verify defensive 500 error mapping.
				return &messagev1.SendMessageBatchResponse{
					Results: []*messagev1.SendMessageBatchItemResult{
						{GrpcCode: 0, Response: nil}, // nil response with OK code -> 500
						// second item omitted (truncated) -> 500
					},
				}, nil
			}
			return nil, status.Error(codes.Unavailable, "message-svc down")
		},
	}
	wsHandler2 := ws.NewHandler(ws.Dependencies{
		GatewayID:      "gw-1",
		ConnMgr:        connmgr.NewManager(8),
		Auth:           &fakeValidator{verifier: verifier},
		Presence:       &fakePresence{},
		Message:        msgSvc2,
		Conversation:   &fakeConversation{},
		RateLimitRPS:   1,
		RateLimitBurst: 3,
		SendBatchSize:  8,
	})
	mux2 := http.NewServeMux()
	mux2.Handle("/ws", wsHandler2)
	ts2 := httptest.NewServer(mux2)
	defer ts2.Close()

	c2, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(ts2.URL, "http")+"/ws", nil)
	if err != nil {
		t.Fatalf("Dial ws2: %v", err)
	}
	defer func() { _ = c2.Close() }()
	writeRawFrame(c2, gatewayv1.Command_COMMAND_AUTH_REQ, "auth-2", &gatewayv1.AuthReq{AccessToken: token, DeviceId: "d2", Platform: commonv1.Platform_PLATFORM_WEB})
	_ = readRawFrame(c2)

	sendOn := func(c *websocket.Conn, id string) {
		writeRawFrame(c, gatewayv1.Command_COMMAND_SEND_MSG_REQ, id, &gatewayv1.SendMsgReq{
			ClientMsgId: id, ConversationId: "c2c:4001_4002", ConvType: commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
			TargetId: 4002, MsgType: commonv1.MessageType_MESSAGE_TYPE_TEXT,
			Payload: &commonv1.MessagePayload{Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: id}}},
		})
	}
	sendOn(c2, "hold-1")
	<-firstHeld
	sendOn(c2, "b-nil-resp")
	sendOn(c2, "b-truncated")
	sendOn(c2, "over-burst-429") // 4th frame exceeds burst=3 -> immediate 429!

	f429 := readRawFrame(c2)
	var ep429 gatewayv1.ErrorPayload
	_ = proto.Unmarshal(f429.Payload, &ep429)
	if f429.Command != gatewayv1.Command_COMMAND_ERROR || f429.RequestId != "over-burst-429" || ep429.Code != 429 {
		t.Fatalf("expected immediate 429 in batched mode, got frame=%+v payload=%+v", f429, &ep429)
	}
	close(releaseFirst)

	fAck := readRawFrame(c2)
	if fAck.Command != gatewayv1.Command_COMMAND_SEND_MSG_ACK || fAck.RequestId != "hold-1" {
		t.Fatalf("expected ACK for hold-1, got %+v", fAck)
	}
	for _, reqID := range []string{"b-nil-resp", "b-truncated"} {
		fErr := readRawFrame(c2)
		var ep gatewayv1.ErrorPayload
		_ = proto.Unmarshal(fErr.Payload, &ep)
		if fErr.Command != gatewayv1.Command_COMMAND_ERROR || fErr.RequestId != reqID || ep.Code != 500 {
			t.Fatalf("expected 500 for %s, got frame=%+v payload=%+v", reqID, fErr, &ep)
		}
	}

	// Second connection on same server tests top-level SendMessageBatch RPC error (503).
	c3, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(ts2.URL, "http")+"/ws", nil)
	if err != nil {
		t.Fatalf("Dial ws3: %v", err)
	}
	defer func() { _ = c3.Close() }()
	writeRawFrame(c3, gatewayv1.Command_COMMAND_AUTH_REQ, "auth-3", &gatewayv1.AuthReq{AccessToken: token, DeviceId: "d3", Platform: commonv1.Platform_PLATFORM_WEB})
	_ = readRawFrame(c3)
	sendOn(c3, "hold-2")
	<-firstHeld
	sendOn(c3, "rpc-err-1")
	sendOn(c3, "rpc-err-2")
	writeRawFrame(c3, gatewayv1.Command_COMMAND_PING, "sync-c3", &gatewayv1.PingPayload{ClientTsMs: 2})
	_ = readRawFrame(c3)
	close(releaseSecond)
	if f := readRawFrame(c3); f.Command != gatewayv1.Command_COMMAND_SEND_MSG_ACK || f.RequestId != "hold-2" {
		t.Fatalf("expected ACK for hold-2, got %+v", f)
	}
	for _, reqID := range []string{"rpc-err-1", "rpc-err-2"} {
		fErr := readRawFrame(c3)
		var ep gatewayv1.ErrorPayload
		_ = proto.Unmarshal(fErr.Payload, &ep)
		if fErr.Command != gatewayv1.Command_COMMAND_ERROR || fErr.RequestId != reqID || ep.Code != 503 {
			t.Fatalf("expected 503 for %s, got frame=%+v payload=%+v", reqID, fErr, &ep)
		}
	}
}

type realGRPCBatchServer struct {
	messagev1.UnimplementedMessageServiceServer
	mu           sync.Mutex
	nextSeq      uint64
	holdEntered  chan struct{}
	releaseHold  chan struct{}
	batchSizes   []int
	batchBytes   []int
	maxDeadline  time.Duration
	receivedIDs  []string
}

func (s *realGRPCBatchServer) SendMessage(_ context.Context, req *messagev1.SendMessageRequest) (*messagev1.SendMessageResponse, error) {
	if req.ClientMsgId == "hold-head" {
		close(s.holdEntered)
		<-s.releaseHold
	}
	s.mu.Lock()
	s.nextSeq++
	seq := s.nextSeq
	s.receivedIDs = append(s.receivedIDs, req.ClientMsgId)
	s.mu.Unlock()
	return &messagev1.SendMessageResponse{
		MsgId:          80000 + seq,
		ConversationId: req.ConversationId,
		Seq:            seq,
		ServerTsMs:     1700000000000 + int64(seq),
	}, nil
}

func (s *realGRPCBatchServer) SendMessageBatch(ctx context.Context, req *messagev1.SendMessageBatchRequest) (*messagev1.SendMessageBatchResponse, error) {
	var rem time.Duration
	if dl, ok := ctx.Deadline(); ok {
		rem = time.Until(dl)
	}
	wireSize := proto.Size(req)

	s.mu.Lock()
	s.batchSizes = append(s.batchSizes, len(req.Items))
	s.batchBytes = append(s.batchBytes, wireSize)
	if rem > s.maxDeadline {
		s.maxDeadline = rem
	}
	results := make([]*messagev1.SendMessageBatchItemResult, len(req.Items))
	for i, it := range req.Items {
		s.nextSeq++
		seq := s.nextSeq
		s.receivedIDs = append(s.receivedIDs, it.Request.ClientMsgId)
		results[i] = &messagev1.SendMessageBatchItemResult{
			Response: &messagev1.SendMessageResponse{
				MsgId:          80000 + seq,
				ConversationId: it.Request.ConversationId,
				Seq:            seq,
				ServerTsMs:     1700000000000 + int64(seq),
			},
		}
	}
	s.mu.Unlock()
	return &messagev1.SendMessageBatchResponse{Results: results}, nil
}

func TestGatewayWS_LargeBatchSplitsWithinGRPCByteBudgetAndAlignsTimeout(t *testing.T) {
	pub, priv, err := jwt.GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	signer, _ := jwt.NewSigner(priv, "im-test", time.Hour)
	verifier, _ := jwt.NewVerifier(pub, "")
	token, _ := signer.Sign(jwt.Claims{UserID: 5001, DeviceID: "dev-big-1", Platform: "web"})

	// Real gRPC server using default 4 MiB MaxRecvMsgSize.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	grpcSrv := grpc.NewServer()
	batchSrv := &realGRPCBatchServer{
		holdEntered: make(chan struct{}),
		releaseHold: make(chan struct{}),
	}
	messagev1.RegisterMessageServiceServer(grpcSrv, batchSrv)
	go func() { _ = grpcSrv.Serve(lis) }()
	defer grpcSrv.Stop()

	cc, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer func() { _ = cc.Close() }()

	wsHandler := ws.NewHandler(ws.Dependencies{
		GatewayID:      "gw-1",
		ConnMgr:        connmgr.NewManager(8),
		Auth:           &fakeValidator{verifier: verifier},
		Presence:       &fakePresence{},
		Message:        messagev1.NewMessageServiceClient(cc),
		Conversation:   &fakeConversation{},
		RateLimitRPS:   1000,
		RateLimitBurst: 1000,
		SendBatchSize:  32,
	})
	mux := http.NewServeMux()
	mux.Handle("/ws", wsHandler)
	ts := httptest.NewServer(mux)
	defer ts.Close()

	client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(ts.URL, "http")+"/ws", nil)
	if err != nil {
		t.Fatalf("Dial ws: %v", err)
	}
	defer func() { _ = client.Close() }()

	sendFrame := func(cmd gatewayv1.Command, reqID string, msg proto.Message) {
		t.Helper()
		payload, _ := proto.Marshal(msg)
		raw, _ := proto.Marshal(&gatewayv1.Frame{
			Version: 1, Command: cmd, RequestId: reqID, Timestamp: time.Now().UnixMilli(), Payload: payload,
		})
		if err := client.WriteMessage(websocket.BinaryMessage, raw); err != nil {
			t.Fatalf("write ws frame: %v", err)
		}
	}
	readFrame := func() *gatewayv1.Frame {
		t.Helper()
		_ = client.SetReadDeadline(time.Now().Add(5 * time.Second))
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

	sendFrame(gatewayv1.Command_COMMAND_AUTH_REQ, "auth-big", &gatewayv1.AuthReq{
		AccessToken: token, DeviceId: "dev-big-1", Platform: commonv1.Platform_PLATFORM_WEB,
	})
	_ = readFrame()

	// Hold dispatchLoop on a single unary message while queueing 32 x ~135 KiB messages (~4.33 MiB total).
	sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, "hold-head", &gatewayv1.SendMsgReq{
		ClientMsgId: "hold-head", ConversationId: "c2c:5001_5002",
		ConvType: commonv1.ConversationType_CONVERSATION_TYPE_SINGLE, TargetId: 5002,
		MsgType: commonv1.MessageType_MESSAGE_TYPE_TEXT,
		Payload: &commonv1.MessagePayload{Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: "head"}}},
	})
	<-batchSrv.holdEntered

	pad := strings.Repeat("p", 135*1024)
	const burstCount = 32
	for i := range burstCount {
		id := fmt.Sprintf("big-%02d", i)
		sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, id, &gatewayv1.SendMsgReq{
			ClientMsgId: id, ConversationId: "c2c:5001_5002",
			ConvType: commonv1.ConversationType_CONVERSATION_TYPE_SINGLE, TargetId: 5002,
			MsgType: commonv1.MessageType_MESSAGE_TYPE_TEXT,
			Payload: &commonv1.MessagePayload{
				Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: id}},
				Ext:  map[string]string{"pad": pad},
			},
		})
	}
	sendFrame(gatewayv1.Command_COMMAND_PING, "sync-big", &gatewayv1.PingPayload{ClientTsMs: 1})
	if pong := readFrame(); pong.Command != gatewayv1.Command_COMMAND_PONG {
		t.Fatalf("expected sync PONG, got %+v", pong)
	}
	close(batchSrv.releaseHold)

	// Expect hold-head + all 32 large messages to succeed in strict FIFO order with zero 429s.
	headAck := readFrame()
	if headAck.Command != gatewayv1.Command_COMMAND_SEND_MSG_ACK || headAck.RequestId != "hold-head" {
		t.Fatalf("expected ACK for hold-head, got %+v", headAck)
	}
	for i := range burstCount {
		wantID := fmt.Sprintf("big-%02d", i)
		f := readFrame()
		if f.Command != gatewayv1.Command_COMMAND_SEND_MSG_ACK || f.RequestId != wantID {
			t.Fatalf("item %d: expected SEND_MSG_ACK for %s, got cmd=%v req=%s", i, wantID, f.Command, f.RequestId)
		}
		var ack gatewayv1.SendMsgAck
		if err := proto.Unmarshal(f.Payload, &ack); err != nil {
			t.Fatalf("unmarshal ack %d: %v", i, err)
		}
		if ack.Seq != uint64(i+2) {
			t.Fatalf("item %d: expected seq=%d, got %d", i, i+2, ack.Seq)
		}
	}

	batchSrv.mu.Lock()
	sizes := append([]int(nil), batchSrv.batchSizes...)
	wireBytes := append([]int(nil), batchSrv.batchBytes...)
	maxDL := batchSrv.maxDeadline
	gotIDs := append([]string(nil), batchSrv.receivedIDs...)
	batchSrv.mu.Unlock()

	if len(sizes) < 2 {
		t.Fatalf("expected byte budget to split 32 x 135KiB burst into >=2 batches, got sizes=%v", sizes)
	}
	for i, b := range wireBytes {
		if b > 3<<20 {
			t.Fatalf("batch %d wire size %d exceeded 3 MiB budget", i, b)
		}
	}
	if maxDL > 5*time.Second+50*time.Millisecond {
		t.Fatalf("batch RPC timeout %v exceeded 5s client ACK budget", maxDL)
	}
	if len(gotIDs) != burstCount+1 {
		t.Fatalf("expected %d total received IDs, got %d", burstCount+1, len(gotIDs))
	}
}

func TestGatewayWS_LazyDispatcherStaysMinimalWhenIdle(t *testing.T) {
	mgr := connmgr.NewManager(32)
	pub, priv, err := jwt.GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	signer, _ := jwt.NewSigner(priv, "im-test", time.Hour)
	verifier, _ := jwt.NewVerifier(pub, "")
	h := ws.NewHandler(ws.Dependencies{
		GatewayID:      "gw-1",
		ConnMgr:        mgr,
		Auth:           &fakeValidator{verifier: verifier},
		RateLimitRPS:   100,
		RateLimitBurst: 100,
		SendBatchSize:  32,
	})
	srv := httptest.NewServer(h)
	defer srv.Close()

	token, err := signer.Sign(jwt.Claims{UserID: 6001, DeviceID: "dev-idle", Platform: "web"})
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

	runtime.GC()
	baseGoroutines := runtime.NumGoroutine()

	const n = 20
	conns := make([]*websocket.Conn, 0, n)
	defer func() {
		for _, c := range conns {
			_ = c.Close()
		}
	}()

	for i := range n {
		c, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
		if err != nil {
			t.Fatalf("dial %d: %v", i, err)
		}
		conns = append(conns, c)

		authPayload, _ := proto.Marshal(&gatewayv1.AuthReq{
			AccessToken: token,
			DeviceId:    fmt.Sprintf("dev-idle-%d", i),
			Platform:    commonv1.Platform_PLATFORM_WEB,
		})
		raw, _ := proto.Marshal(&gatewayv1.Frame{
			Version: 1, Command: gatewayv1.Command_COMMAND_AUTH_REQ, RequestId: fmt.Sprintf("a-%d", i), Payload: authPayload,
		})
		if err := c.WriteMessage(websocket.BinaryMessage, raw); err != nil {
			t.Fatalf("write auth %d: %v", i, err)
		}
		_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
		if _, _, err := c.ReadMessage(); err != nil {
			t.Fatalf("read auth resp %d: %v", i, err)
		}

		pingPayload, _ := proto.Marshal(&gatewayv1.PingPayload{ClientTsMs: 1})
		pingRaw, _ := proto.Marshal(&gatewayv1.Frame{
			Version: 1, Command: gatewayv1.Command_COMMAND_PING, RequestId: fmt.Sprintf("p-%d", i), Payload: pingPayload,
		})
		if err := c.WriteMessage(websocket.BinaryMessage, pingRaw); err != nil {
			t.Fatalf("write ping %d: %v", i, err)
		}
		if _, _, err := c.ReadMessage(); err != nil {
			t.Fatalf("read pong %d: %v", i, err)
		}
	}

	if mgr.Count() != n {
		t.Fatalf("expected %d active conns, got %d", n, mgr.Count())
	}

	// Each idle connection should only own readLoop + writeLoop (2 goroutines),
	// not dispatchLoop + cancel-watcher (which would add 4*n = 80+ goroutines).
	delta := runtime.NumGoroutine() - baseGoroutines
	if delta > n*3 {
		t.Fatalf("expected lazy idle dispatcher <= %d goroutines above baseline for %d conns, got delta=%d", n*3, n, delta)
	}

	for _, c := range conns {
		_ = c.Close()
	}
	conns = nil

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && mgr.Count() > 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if mgr.Count() != 0 {
		t.Fatalf("expected ConnMgr count=0 after close, got %d", mgr.Count())
	}
}
