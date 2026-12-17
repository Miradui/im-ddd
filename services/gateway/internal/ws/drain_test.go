package ws_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
	"github.com/hxf/im-ddd/pkg/auth/jwt"
	"github.com/hxf/im-ddd/services/gateway/internal/connmgr"
	"github.com/hxf/im-ddd/services/gateway/internal/ws"
)

func TestGatewayWS_GracefulDrainRejectsNewUpgradesAndSendsGoingAway(t *testing.T) {
	pub, priv, err := jwt.GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	signer, err := jwt.NewSigner(priv, "im-test", time.Hour)
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	verifier, err := jwt.NewVerifier(pub, "")
	if err != nil {
		t.Fatalf("NewVerifier: %v", err)
	}
	token, err := signer.Sign(jwt.Claims{UserID: 7001, DeviceID: "dev-drain-1", Platform: "web"})
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}

	mgr := connmgr.NewManager(8)
	pres := &fakePresence{}
	wsHandler := ws.NewHandler(ws.Dependencies{
		GatewayID:     "gw-drain",
		ConnMgr:       mgr,
		Auth:          &fakeValidator{verifier: verifier},
		Presence:      pres,
		Message:       &fakeMessage{},
		Conversation:  &fakeConversation{},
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

	// Authenticate the connection.
	authPayload, _ := proto.Marshal(&gatewayv1.AuthReq{
		AccessToken: token,
		DeviceId:    "dev-drain-1",
		Platform:    commonv1.Platform_PLATFORM_WEB,
	})
	authRaw, _ := proto.Marshal(&gatewayv1.Frame{
		Version:   1,
		Command:   gatewayv1.Command_COMMAND_AUTH_REQ,
		RequestId: "auth-1",
		Timestamp: time.Now().UnixMilli(),
		Payload:   authPayload,
	})
	if err := client.WriteMessage(websocket.BinaryMessage, authRaw); err != nil {
		t.Fatalf("write auth: %v", err)
	}
	_ = client.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, respBytes, err := client.ReadMessage()
	if err != nil {
		t.Fatalf("read auth resp: %v", err)
	}
	var authResp gatewayv1.Frame
	if err := proto.Unmarshal(respBytes, &authResp); err != nil || authResp.Command != gatewayv1.Command_COMMAND_AUTH_RESP {
		t.Fatalf("expected AUTH_RESP, got %+v err=%v", &authResp, err)
	}
	if mgr.Count() != 1 {
		t.Fatalf("expected 1 active connection, got %d", mgr.Count())
	}

	// Enqueue one pending outbound push frame right before drain to verify flush-before-close.
	var connID string
	pres.mu.Lock()
	if len(pres.registered) > 0 {
		connID = pres.registered[0].ConnId
	}
	pres.mu.Unlock()
	if connID == "" {
		t.Fatal("expected registered presence connID")
	}
	if c, ok := mgr.Get(connID); !ok {
		t.Fatalf("conn %s missing from mgr", connID)
	} else {
		if err := c.SendFrame(&gatewayv1.Frame{
			Version:   1,
			Command:   gatewayv1.Command_COMMAND_PONG,
			RequestId: "final-inflight",
			Timestamp: time.Now().UnixMilli(),
		}); err != nil {
			t.Fatalf("SendFrame before drain: %v", err)
		}
	}

	// 1. Enter draining mode: new upgrades must fail with HTTP 503.
	wsHandler.SetDraining(true)
	if !wsHandler.IsDraining() {
		t.Fatal("expected IsDraining() == true")
	}
	_, httpResp, dialErr := websocket.DefaultDialer.Dial(wsURL, nil)
	if dialErr == nil || httpResp == nil || httpResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected HTTP 503 on draining gateway, got resp=%v err=%v", httpResp, dialErr)
	}

	// 2. Drain active connections in waves.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if drained := mgr.DrainAll(ctx, 10, 5*time.Millisecond); drained != 1 {
		t.Fatalf("expected DrainAll=1, got %d", drained)
	}

	// Client must receive the queued in-flight frame first, then WebSocket 1001 Going Away (never KICK_NOTIFY).
	_ = client.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, msgBytes, err := client.ReadMessage()
	if err != nil {
		t.Fatalf("expected flushed final frame before close, got err=%v", err)
	}
	var flushed gatewayv1.Frame
	if err := proto.Unmarshal(msgBytes, &flushed); err != nil {
		t.Fatalf("unmarshal flushed frame: %v", err)
	}
	if flushed.Command == gatewayv1.Command_COMMAND_KICK_NOTIFY {
		t.Fatalf("graceful drain must NOT emit KICK_NOTIFY")
	}
	if flushed.RequestId != "final-inflight" {
		t.Fatalf("expected flushed final-inflight frame, got %+v", &flushed)
	}

	_, _, closeErr := client.ReadMessage()
	if !websocket.IsCloseError(closeErr, websocket.CloseGoingAway) {
		t.Fatalf("expected WebSocket CloseGoingAway (1001), got %v", closeErr)
	}

	// 3. WaitDrained must succeed and Presence.UnregisterSession must have run.
	if err := wsHandler.WaitDrained(ctx); err != nil {
		t.Fatalf("WaitDrained failed: %v", err)
	}
	pres.mu.Lock()
	unregCount := len(pres.unregistered)
	pres.mu.Unlock()
	if unregCount != 1 {
		t.Fatalf("expected 1 Presence.UnregisterSession call after drain, got %d", unregCount)
	}
}
