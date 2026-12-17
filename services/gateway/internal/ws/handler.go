package ws

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	conversationv1 "github.com/hxf/im-ddd/api/gen/go/conversation/v1"
	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
	messagev1 "github.com/hxf/im-ddd/api/gen/go/message/v1"
	presencev1 "github.com/hxf/im-ddd/api/gen/go/presence/v1"
	"github.com/hxf/im-ddd/pkg/obs"
	"github.com/hxf/im-ddd/services/gateway/internal/auth"
	"github.com/hxf/im-ddd/services/gateway/internal/connmgr"
)

const (
	authTimeout                = 10 * time.Second
	readTimeout                = 90 * time.Second
	writeTimeout               = 10 * time.Second
	heartbeatRefreshInterval   = 30 * time.Second
	sendRPCTimeout             = 5 * time.Second
	minSendRPCTimeout          = 1 * time.Second
	maxFrameBytes              = 1 << 20 // 1 MiB
	maxSendBatchSize           = 64
	maxSendBatchBytes          = 3 << 20 // 3 MiB: safely below gRPC's default 4 MiB receive limit
	sendBatchItemEnvelopeBytes = 80      // W3C traceparent (55B) + protobuf wrapper tags/varints
	minInboundQueueSize        = 128
)

// NormalizeSendBatchSize clamps the configured per-connection send batch size to [1, 64].
// Values <= 1 preserve the inline synchronous readLoop path.
func NormalizeSendBatchSize(n int) int {
	if n <= 1 {
		return 1
	}
	if n > maxSendBatchSize {
		return maxSendBatchSize
	}
	return n
}

var (
	clientAcksTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "im_gateway_client_acks_total",
		Help: "Total COMMAND_CLIENT_ACK frames received by gateway.",
	})
	framesReceivedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "im_gateway_frames_received_total",
		Help: "Total inbound WebSocket frames by command.",
	}, []string{"command"})
	rateLimitedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "im_gateway_rate_limited_total",
		Help: "Total inbound frames rejected by the per-connection token bucket rate limiter.",
	})
	sendBatchesTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "im_gateway_send_batches_total",
		Help: "Total SendMessageBatch RPCs issued by gateway.",
	})
	sendBatchItemsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "im_gateway_send_batch_items_total",
		Help: "Total messages dispatched inside SendMessageBatch RPCs by gateway.",
	})
	drainingGauge = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "im_gateway_draining",
		Help: "1 when this gateway node is draining for graceful shutdown, 0 otherwise.",
	})
)

// Dependencies bundles backend clients and collaborators used by the WebSocket handler.
type Dependencies struct {
	GatewayID      string
	ConnMgr        *connmgr.Manager
	Auth           auth.TokenValidator
	Presence       presencev1.PresenceServiceClient
	Message        messagev1.MessageServiceClient
	Conversation   conversationv1.ConversationServiceClient
	Logger         *slog.Logger
	RateLimitRPS   float64
	RateLimitBurst int
	SendBatchSize  int
}

// Handler upgrades HTTP connections to WebSocket and manages frame lifecycle per connection.
type Handler struct {
	deps     Dependencies
	upgrader websocket.Upgrader
	draining atomic.Bool
	activeWG sync.WaitGroup
}

// SetDraining toggles graceful drain mode so new upgrades receive HTTP 503 and /readyz fails.
func (h *Handler) SetDraining(v bool) {
	h.draining.Store(v)
	if v {
		drainingGauge.Set(1)
	} else {
		drainingGauge.Set(0)
	}
}

// IsDraining reports whether this gateway handler is draining for shutdown.
func (h *Handler) IsDraining() bool {
	return h.draining.Load()
}

// WaitDrained blocks until all active readLoop/writeLoop goroutines exit (including Presence.Unregister)
// or ctx expires.
func (h *Handler) WaitDrained(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		h.activeWG.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// NewHandler creates a WebSocket Handler allowing cross-origin local development connections.
func NewHandler(deps Dependencies) *Handler {
	if deps.Logger == nil {
		deps.Logger = slog.Default()
	}
	deps.SendBatchSize = NormalizeSendBatchSize(deps.SendBatchSize)
	return &Handler{
		deps: deps,
		upgrader: websocket.Upgrader{
			ReadBufferSize:  2048,
			WriteBufferSize: 4096,
			WriteBufferPool: &sync.Pool{},
			CheckOrigin:     func(_ *http.Request) bool { return true },
		},
	}
}

// ServeHTTP upgrades the HTTP request to WebSocket and starts independent read/write goroutines.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.IsDraining() {
		w.Header().Set("Retry-After", "1")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"gateway draining"}`))
		return
	}

	wsConn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		h.deps.Logger.Warn("gateway: websocket upgrade failed", slog.Any("error", err))
		return
	}

	connID := uuid.NewString()
	conn := connmgr.NewConn(connID, connmgr.DefaultSendBufferSize, func() {
		_ = wsConn.Close()
	})

	wsConn.SetReadLimit(maxFrameBytes)
	wsConn.SetPongHandler(func(string) error {
		return wsConn.SetReadDeadline(time.Now().Add(readTimeout))
	})

	h.activeWG.Add(2)
	go h.writeLoop(wsConn, conn)
	go h.readLoop(wsConn, conn)
}

func (h *Handler) writeLoop(wsConn *websocket.Conn, conn *connmgr.Conn) {
	defer h.activeWG.Done()
	defer conn.Close()

	writeRaw := func(raw []byte) error {
		_ = wsConn.SetWriteDeadline(time.Now().Add(writeTimeout))
		return wsConn.WriteMessage(websocket.BinaryMessage, raw)
	}

	writeClose := func(code int, reason string) {
		_ = wsConn.SetWriteDeadline(time.Now().Add(2 * time.Second))
		_ = wsConn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(code, reason))
	}

	for {
		// Prioritize kick frames so KickNotify is flushed immediately even under queue saturation.
		select {
		case kickRaw := <-conn.KickCh():
			_ = writeRaw(kickRaw)
			writeClose(websocket.CloseNormalClosure, "")
			return
		default:
		}

		select {
		case kickRaw := <-conn.KickCh():
			_ = writeRaw(kickRaw)
			writeClose(websocket.CloseNormalClosure, "")
			return
		case <-conn.DrainCh():
			// Flush already queued ACKs/pushes before sending 1001 Going Away so clients reconnect cleanly.
			for {
				select {
				case raw := <-conn.SendCh():
					if err := writeRaw(raw); err != nil {
						return
					}
				default:
					writeClose(websocket.CloseGoingAway, "gateway draining")
					return
				}
			}
		case <-conn.Done():
			writeClose(websocket.CloseNormalClosure, "")
			return
		case raw := <-conn.SendCh():
			if err := writeRaw(raw); err != nil {
				h.deps.Logger.Debug("gateway: write binary frame failed",
					slog.String("conn_id", conn.ConnID),
					slog.Any("error", err),
				)
				return
			}
		}
	}
}

type inboundItemKind uint8

const (
	itemSend inboundItemKind = iota + 1
	itemMarkRead
)

type inboundItem struct {
	kind        inboundItemKind
	requestID   string
	clientTsMs  int64
	sendReq     *gatewayv1.SendMsgReq
	markReadReq *gatewayv1.MarkReadReq
	readAt      time.Time
}

func (h *Handler) readLoop(wsConn *websocket.Conn, conn *connmgr.Conn) {
	defer h.activeWG.Done()
	authenticated := false
	var lastHeartbeatRefresh time.Time
	limiter := NewTokenBucket(h.deps.RateLimitRPS, h.deps.RateLimitBurst)
	var (
		inboundCh      chan inboundItem
		dispatchDone   chan struct{}
		cancelDispatch context.CancelFunc
	)

	// Lazily initialize dispatchLoop on the first outbound send so idle and
	// receive-only connections stay at 2 goroutines with zero batch queue allocation.
	ensureDispatcher := func() {
		if inboundCh != nil || h.deps.SendBatchSize <= 1 {
			return
		}
		queueCap := max(h.deps.SendBatchSize*4, minInboundQueueSize)
		inboundCh = make(chan inboundItem, queueCap)
		dispatchDone = make(chan struct{})
		var dispatchCtx context.Context
		dispatchCtx, cancelDispatch = context.WithCancel(context.Background())
		go h.dispatchLoop(dispatchCtx, conn, inboundCh, dispatchDone)
	}

	defer func() {
		// Remove from ConnMgr and close conn BEFORE draining dispatchLoop so dead sockets
		// stop receiving pushes immediately and dispatchCtx cancels any blocked RPCs.
		h.deps.ConnMgr.Remove(conn.ConnID)
		conn.Close()
		if cancelDispatch != nil {
			cancelDispatch()
		}
		if inboundCh != nil {
			close(inboundCh)
			<-dispatchDone
		}
		if authenticated && h.deps.Presence != nil {
			unregCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if _, err := h.deps.Presence.UnregisterSession(unregCtx, &presencev1.UnregisterSessionRequest{
				UserId:   conn.UserID,
				DeviceId: conn.DeviceID,
				Platform: conn.Platform,
				ConnId:   conn.ConnID,
			}); err != nil {
				h.deps.Logger.Warn("gateway: unregister presence failed",
					slog.String("conn_id", conn.ConnID),
					slog.Uint64("user_id", conn.UserID),
					slog.Any("error", err),
				)
			}
		}
	}()

	// Enforce 10s auth deadline before authentication completes.
	_ = wsConn.SetReadDeadline(time.Now().Add(authTimeout))

	for {
		msgType, data, err := wsConn.ReadMessage()
		if err != nil {
			if !websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
				h.deps.Logger.Debug("gateway: websocket read ended",
					slog.String("conn_id", conn.ConnID),
					slog.Uint64("user_id", conn.UserID),
					slog.Any("error", err),
				)
			}
			return
		}
		if msgType != websocket.BinaryMessage {
			continue
		}

		var frame gatewayv1.Frame
		if err := proto.Unmarshal(data, &frame); err != nil {
			h.sendError(conn, "", 400, "invalid protobuf frame")
			if !authenticated {
				time.Sleep(50 * time.Millisecond)
				return
			}
			continue
		}

		framesReceivedTotal.WithLabelValues(frame.GetCommand().String()).Inc()
		reqCtx := context.Background()
		if frame.GetRequestId() != "" {
			reqCtx = obs.WithRequestID(reqCtx, frame.GetRequestId())
		}

		if !authenticated {
			if frame.GetCommand() != gatewayv1.Command_COMMAND_AUTH_REQ {
				h.sendError(conn, frame.GetRequestId(), 401, "authentication required")
				time.Sleep(50 * time.Millisecond)
				return
			}
			if ok := h.handleAuth(reqCtx, conn, &frame); !ok {
				time.Sleep(50 * time.Millisecond)
				return
			}
			authenticated = true
			lastHeartbeatRefresh = time.Now()
			_ = wsConn.SetReadDeadline(time.Now().Add(readTimeout))
			continue
		}

		// Refresh 90s idle read timeout on every authenticated frame.
		_ = wsConn.SetReadDeadline(time.Now().Add(readTimeout))

		switch frame.GetCommand() {
		case gatewayv1.Command_COMMAND_PING:
			h.handlePing(conn, &frame, &lastHeartbeatRefresh)
		case gatewayv1.Command_COMMAND_SEND_MSG_REQ:
			if !limiter.Allow() {
				rateLimitedTotal.Inc()
				h.sendError(conn, frame.GetRequestId(), 429, "rate limit exceeded")
				continue
			}
			ensureDispatcher()
			if inboundCh == nil {
				h.handleSendMsg(reqCtx, conn, &frame)
				continue
			}
			var req gatewayv1.SendMsgReq
			if err := proto.Unmarshal(frame.GetPayload(), &req); err != nil {
				h.sendError(conn, frame.GetRequestId(), 400, "invalid SendMsgReq payload")
				continue
			}
			if h.deps.Message == nil {
				h.sendError(conn, frame.GetRequestId(), 503, "message service unavailable")
				continue
			}
			item := inboundItem{
				kind:       itemSend,
				requestID:  frame.GetRequestId(),
				clientTsMs: frame.GetTimestamp(),
				sendReq:    &req,
				readAt:     time.Now(),
			}
			select {
			case inboundCh <- item:
			case <-conn.Done():
				return
			}
		case gatewayv1.Command_COMMAND_MARK_READ_REQ:
			if !limiter.Allow() {
				rateLimitedTotal.Inc()
				h.sendError(conn, frame.GetRequestId(), 429, "rate limit exceeded")
				continue
			}
			ensureDispatcher()
			if inboundCh == nil {
				h.handleMarkRead(reqCtx, conn, &frame)
				continue
			}
			var req gatewayv1.MarkReadReq
			if err := proto.Unmarshal(frame.GetPayload(), &req); err != nil {
				h.sendError(conn, frame.GetRequestId(), 400, "invalid MarkReadReq payload")
				continue
			}
			if h.deps.Conversation == nil {
				h.sendError(conn, frame.GetRequestId(), 503, "conversation service unavailable")
				continue
			}
			item := inboundItem{
				kind:        itemMarkRead,
				requestID:   frame.GetRequestId(),
				markReadReq: &req,
			}
			select {
			case inboundCh <- item:
			case <-conn.Done():
				return
			}
		case gatewayv1.Command_COMMAND_CLIENT_ACK:
			h.handleClientAck(conn, &frame)
		default:
			h.sendError(conn, frame.GetRequestId(), 400, "unsupported command: "+frame.GetCommand().String())
		}
	}
}

func (h *Handler) dispatchLoop(dispatchCtx context.Context, conn *connmgr.Conn, inboundCh <-chan inboundItem, done chan<- struct{}) {
	defer close(done)

	maxBatch := h.deps.SendBatchSize
	batch := make([]inboundItem, 0, maxBatch)
	var pending *inboundItem
	closed := false

	for {
		select {
		case <-conn.Done():
			return
		default:
		}

		var first inboundItem
		if pending != nil {
			first = *pending
			pending = nil
		} else {
			if closed {
				return
			}
			select {
			case <-conn.Done():
				return
			case item, ok := <-inboundCh:
				if !ok {
					return
				}
				first = item
			}
		}

		if first.kind == itemMarkRead {
			h.handleMarkReadParsed(dispatchCtx, conn, first.requestID, first.markReadReq)
			continue
		}

		batch = append(batch[:0], first)
		batchBytes := estimateBatchItemWireBytes(conn, first)
	drain:
		for len(batch) < maxBatch && !closed {
			select {
			case <-conn.Done():
				clear(batch)
				return
			default:
			}
			select {
			case <-conn.Done():
				clear(batch)
				return
			case next, ok := <-inboundCh:
				if !ok {
					closed = true
					break drain
				}
				if next.kind != itemSend {
					nextCopy := next
					pending = &nextCopy
					break drain
				}
				nextBytes := estimateBatchItemWireBytes(conn, next)
				if batchBytes+nextBytes > maxSendBatchBytes {
					nextCopy := next
					pending = &nextCopy
					break drain
				}
				batch = append(batch, next)
				batchBytes += nextBytes
			default:
				break drain
			}
		}

		if len(batch) == 1 {
			h.handleSendMsgParsed(dispatchCtx, conn, batch[0].requestID, batch[0].clientTsMs, batch[0].sendReq, batch[0].readAt)
		} else {
			h.handleSendMsgBatch(dispatchCtx, conn, batch)
		}
		clear(batch)
	}
}

func (h *Handler) handleAuth(ctx context.Context, conn *connmgr.Conn, frame *gatewayv1.Frame) bool {
	var req gatewayv1.AuthReq
	if err := proto.Unmarshal(frame.GetPayload(), &req); err != nil {
		h.sendAuthFailure(conn, frame.GetRequestId(), "invalid AuthReq payload")
		return false
	}
	if strings.TrimSpace(req.GetAccessToken()) == "" {
		h.sendAuthFailure(conn, frame.GetRequestId(), "missing access_token")
		return false
	}

	claims, err := h.deps.Auth.VerifyAccessToken(ctx, req.GetAccessToken())
	if err != nil {
		h.sendAuthFailure(conn, frame.GetRequestId(), err.Error())
		return false
	}

	deviceID := strings.TrimSpace(req.GetDeviceId())
	if deviceID == "" {
		deviceID = strings.TrimSpace(claims.DeviceID)
	}
	if deviceID == "" {
		deviceID = "dev-" + conn.ConnID[:8]
	}

	platform := req.GetPlatform()
	if platform == commonv1.Platform_PLATFORM_UNSPECIFIED {
		platform = parsePlatformString(claims.Platform)
	}

	conn.UserID = claims.UserID
	conn.DeviceID = deviceID
	conn.Platform = platform

	if h.deps.Presence != nil {
		regCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		_, err := h.deps.Presence.RegisterSession(regCtx, &presencev1.RegisterSessionRequest{
			UserId:    conn.UserID,
			DeviceId:  conn.DeviceID,
			Platform:  conn.Platform,
			GatewayId: h.deps.GatewayID,
			ConnId:    conn.ConnID,
		})
		cancel()
		if err != nil {
			h.deps.Logger.Error("gateway: register presence session failed",
				slog.Uint64("user_id", conn.UserID),
				slog.String("conn_id", conn.ConnID),
				slog.Any("error", err),
			)
			h.sendAuthFailure(conn, frame.GetRequestId(), "presence registration failed")
			return false
		}
	}

	h.deps.ConnMgr.Add(conn)

	respPayload, _ := proto.Marshal(&gatewayv1.AuthResp{
		Success:    true,
		UserId:     conn.UserID,
		GatewayId:  h.deps.GatewayID,
		ConnId:     conn.ConnID,
		ServerTsMs: time.Now().UnixMilli(),
	})
	_ = conn.SendFrame(&gatewayv1.Frame{
		Version:   1,
		Command:   gatewayv1.Command_COMMAND_AUTH_RESP,
		RequestId: frame.GetRequestId(),
		Timestamp: time.Now().UnixMilli(),
		Payload:   respPayload,
	})

	h.deps.Logger.Info("gateway: connection authenticated",
		slog.String("gateway_id", h.deps.GatewayID),
		slog.String("conn_id", conn.ConnID),
		slog.Uint64("user_id", conn.UserID),
		slog.String("device_id", conn.DeviceID),
	)
	return true
}

func (h *Handler) handlePing(conn *connmgr.Conn, frame *gatewayv1.Frame, lastRefresh *time.Time) {
	var ping gatewayv1.PingPayload
	_ = proto.Unmarshal(frame.GetPayload(), &ping)

	now := time.Now()
	pongPayload, _ := proto.Marshal(&gatewayv1.PongPayload{
		ClientTsMs: ping.GetClientTsMs(),
		ServerTsMs: now.UnixMilli(),
	})
	_ = conn.SendFrame(&gatewayv1.Frame{
		Version:   1,
		Command:   gatewayv1.Command_COMMAND_PONG,
		RequestId: frame.GetRequestId(),
		Timestamp: now.UnixMilli(),
		Payload:   pongPayload,
	})

	if h.deps.Presence != nil && now.Sub(*lastRefresh) >= heartbeatRefreshInterval {
		*lastRefresh = now
		userID := conn.UserID
		deviceID := conn.DeviceID
		platform := conn.Platform
		connID := conn.ConnID
		go func() {
			hbCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if _, err := h.deps.Presence.RefreshHeartbeat(hbCtx, &presencev1.RefreshHeartbeatRequest{
				UserId:   userID,
				DeviceId: deviceID,
				Platform: platform,
				ConnId:   connID,
			}); err != nil {
				h.deps.Logger.Warn("gateway: refresh heartbeat failed",
					slog.String("conn_id", connID),
					slog.Uint64("user_id", userID),
					slog.Any("error", err),
				)
			}
		}()
	}
}

func (h *Handler) handleSendMsg(ctx context.Context, conn *connmgr.Conn, frame *gatewayv1.Frame) {
	var req gatewayv1.SendMsgReq
	if err := proto.Unmarshal(frame.GetPayload(), &req); err != nil {
		h.sendError(conn, frame.GetRequestId(), 400, "invalid SendMsgReq payload")
		return
	}
	if h.deps.Message == nil {
		h.sendError(conn, frame.GetRequestId(), 503, "message service unavailable")
		return
	}
	h.handleSendMsgParsed(ctx, conn, frame.GetRequestId(), frame.GetTimestamp(), &req, time.Time{})
}

func (h *Handler) handleSendMsgParsed(
	baseCtx context.Context,
	conn *connmgr.Conn,
	requestID string,
	clientTsMs int64,
	req *gatewayv1.SendMsgReq,
	readAt time.Time,
) {
	started := time.Now()
	spanCtx := baseCtx
	if requestID != "" {
		spanCtx = obs.WithRequestID(spanCtx, requestID)
	}
	ctx, span := obs.Tracer("gateway-ws").Start(spanCtx, "ws.send_msg",
		trace.WithTimestamp(started),
		trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(
			attribute.String("im.gateway_id", h.deps.GatewayID),
			attribute.Int64("im.user_id", int64(conn.UserID)),
			attribute.String("im.request_id", boundedRequestID(requestID)),
			attribute.String("im.conversation_id", req.GetConversationId()),
		),
	)
	defer span.End()
	// Client wall clocks are untrusted. Only compare this trace attribute on
	// synchronized hosts; it includes transport and time waiting to be read.
	if span.IsRecording() && clientTsMs > 0 && clientTsMs <= started.UnixMilli() {
		span.SetAttributes(attribute.Int64("im.ws.client_to_handler_ms", started.UnixMilli()-clientTsMs))
	}
	if span.IsRecording() && !readAt.IsZero() && !started.Before(readAt) {
		span.SetAttributes(
			attribute.Int("im.ws.batch_size", 1),
			attribute.Int64("im.ws.queue_wait_ms", started.Sub(readAt).Milliseconds()),
		)
	}

	callCtx, cancel := context.WithTimeout(ctx, remainingSendTimeout(started, readAt))
	resp, err := h.deps.Message.SendMessage(callCtx, buildSendMessageRequest(conn, req))
	cancel()
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, err.Error())
		h.sendGRPCError(conn, requestID, err)
		return
	}
	if req.GetConversationId() == "" && resp.GetConversationId() != "" {
		span.SetAttributes(attribute.String("im.conversation_id", resp.GetConversationId()))
	}
	h.emitSendAck(conn, requestID, req.GetClientMsgId(), resp)
}

func (h *Handler) handleSendMsgBatch(baseCtx context.Context, conn *connmgr.Conn, batch []inboundItem) {
	started := time.Now()
	n := len(batch)
	itemCtxs := make([]context.Context, n)
	spans := make([]trace.Span, n)
	protoItems := make([]*messagev1.SendMessageBatchItem, n)

	for i, item := range batch {
		spanParent := baseCtx
		if item.requestID != "" {
			spanParent = obs.WithRequestID(spanParent, item.requestID)
		}
		itemCtx, span := obs.Tracer("gateway-ws").Start(spanParent, "ws.send_msg",
			trace.WithTimestamp(started),
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(
				attribute.String("im.gateway_id", h.deps.GatewayID),
				attribute.Int64("im.user_id", int64(conn.UserID)),
				attribute.String("im.request_id", boundedRequestID(item.requestID)),
				attribute.String("im.conversation_id", item.sendReq.GetConversationId()),
				attribute.Int("im.ws.batch_size", n),
				attribute.Int("im.ws.batch_index", i),
			),
		)
		if span.IsRecording() && item.clientTsMs > 0 && item.clientTsMs <= started.UnixMilli() {
			span.SetAttributes(attribute.Int64("im.ws.client_to_handler_ms", started.UnixMilli()-item.clientTsMs))
		}
		if span.IsRecording() && !item.readAt.IsZero() && !started.Before(item.readAt) {
			span.SetAttributes(attribute.Int64("im.ws.queue_wait_ms", started.Sub(item.readAt).Milliseconds()))
		}
		itemCtxs[i] = itemCtx
		spans[i] = span
		protoItems[i] = &messagev1.SendMessageBatchItem{
			Request:     buildSendMessageRequest(conn, item.sendReq),
			Traceparent: obs.InjectTraceparent(itemCtx),
			RequestId:   boundedRequestID(item.requestID),
		}
	}

	batchTimeout := remainingSendTimeout(started, batch[0].readAt)
	callCtx, cancel := context.WithTimeout(baseCtx, batchTimeout)
	sendBatchesTotal.Inc()
	sendBatchItemsTotal.Add(float64(n))
	resp, err := h.deps.Message.SendMessageBatch(callCtx, &messagev1.SendMessageBatchRequest{Items: protoItems})
	cancel()

	// Rolling-upgrade fallback: if talking to an older message-svc without SendMessageBatch,
	// replay the batch sequentially over unary SendMessage in exact arrival order.
	if status.Code(err) == codes.Unimplemented {
		for i, item := range batch {
			itemCallCtx, itemCancel := context.WithTimeout(itemCtxs[i], remainingSendTimeout(time.Now(), item.readAt))
			singleResp, singleErr := h.deps.Message.SendMessage(itemCallCtx, protoItems[i].Request)
			itemCancel()
			if singleErr != nil {
				spans[i].RecordError(singleErr)
				spans[i].SetStatus(otelcodes.Error, singleErr.Error())
				spans[i].End()
				h.sendGRPCError(conn, item.requestID, singleErr)
				continue
			}
			if item.sendReq.GetConversationId() == "" && singleResp.GetConversationId() != "" {
				spans[i].SetAttributes(attribute.String("im.conversation_id", singleResp.GetConversationId()))
			}
			spans[i].End()
			h.emitSendAck(conn, item.requestID, item.sendReq.GetClientMsgId(), singleResp)
		}
		return
	}

	if err != nil {
		for i, item := range batch {
			spans[i].RecordError(err)
			spans[i].SetStatus(otelcodes.Error, err.Error())
			spans[i].End()
			h.sendGRPCError(conn, item.requestID, err)
		}
		return
	}

	results := resp.GetResults()
	for i, item := range batch {
		if i >= len(results) || results[i] == nil {
			missingErr := status.Error(codes.Internal, "missing batch send result")
			spans[i].RecordError(missingErr)
			spans[i].SetStatus(otelcodes.Error, missingErr.Error())
			spans[i].End()
			h.sendGRPCError(conn, item.requestID, missingErr)
			continue
		}
		res := results[i]
		if res.GetGrpcCode() != 0 {
			itemErr := status.Error(codes.Code(res.GetGrpcCode()), res.GetErrorMsg())
			spans[i].RecordError(itemErr)
			spans[i].SetStatus(otelcodes.Error, itemErr.Error())
			spans[i].End()
			h.sendGRPCError(conn, item.requestID, itemErr)
			continue
		}
		ackResp := res.GetResponse()
		if ackResp == nil {
			nilErr := status.Error(codes.Internal, "empty batch send response")
			spans[i].RecordError(nilErr)
			spans[i].SetStatus(otelcodes.Error, nilErr.Error())
			spans[i].End()
			h.sendGRPCError(conn, item.requestID, nilErr)
			continue
		}
		if item.sendReq.GetConversationId() == "" && ackResp.GetConversationId() != "" {
			spans[i].SetAttributes(attribute.String("im.conversation_id", ackResp.GetConversationId()))
		}
		spans[i].End()
		h.emitSendAck(conn, item.requestID, item.sendReq.GetClientMsgId(), ackResp)
	}
}

func boundedRequestID(requestID string) string {
	if len(requestID) <= obs.MaxTraceIDBytes {
		return requestID
	}
	return requestID[:obs.MaxTraceIDBytes]
}

func estimateBatchItemWireBytes(conn *connmgr.Conn, item inboundItem) int {
	reqBytes := proto.Size(buildSendMessageRequest(conn, item.sendReq))
	return reqBytes + len(boundedRequestID(item.requestID)) + sendBatchItemEnvelopeBytes
}

func remainingSendTimeout(now, oldestReadAt time.Time) time.Duration {
	budget := sendRPCTimeout
	if !oldestReadAt.IsZero() && now.After(oldestReadAt) {
		budget -= now.Sub(oldestReadAt)
	}
	if budget < minSendRPCTimeout {
		return minSendRPCTimeout
	}
	return budget
}

func buildSendMessageRequest(conn *connmgr.Conn, req *gatewayv1.SendMsgReq) *messagev1.SendMessageRequest {
	return &messagev1.SendMessageRequest{
		SenderId:       conn.UserID,
		ClientMsgId:    req.GetClientMsgId(),
		ConversationId: req.GetConversationId(),
		ConvType:       req.GetConvType(),
		TargetId:       req.GetTargetId(),
		MsgType:        req.GetMsgType(),
		Payload:        req.GetPayload(),
		SourceDeviceId: conn.DeviceID,
	}
}

func (h *Handler) emitSendAck(conn *connmgr.Conn, requestID, clientMsgID string, resp *messagev1.SendMessageResponse) {
	ackPayload, _ := proto.Marshal(&gatewayv1.SendMsgAck{
		ClientMsgId:    clientMsgID,
		ConversationId: resp.GetConversationId(),
		MsgId:          resp.GetMsgId(),
		Seq:            resp.GetSeq(),
		ServerTsMs:     resp.GetServerTsMs(),
	})
	_ = conn.SendFrame(&gatewayv1.Frame{
		Version:   1,
		Command:   gatewayv1.Command_COMMAND_SEND_MSG_ACK,
		RequestId: requestID,
		Timestamp: time.Now().UnixMilli(),
		Payload:   ackPayload,
	})
}

func (h *Handler) handleMarkRead(ctx context.Context, conn *connmgr.Conn, frame *gatewayv1.Frame) {
	var req gatewayv1.MarkReadReq
	if err := proto.Unmarshal(frame.GetPayload(), &req); err != nil {
		h.sendError(conn, frame.GetRequestId(), 400, "invalid MarkReadReq payload")
		return
	}
	if h.deps.Conversation == nil {
		h.sendError(conn, frame.GetRequestId(), 503, "conversation service unavailable")
		return
	}
	h.handleMarkReadParsed(ctx, conn, frame.GetRequestId(), &req)
}

func (h *Handler) handleMarkReadParsed(
	baseCtx context.Context,
	conn *connmgr.Conn,
	requestID string,
	req *gatewayv1.MarkReadReq,
) {
	spanCtx := baseCtx
	if requestID != "" {
		spanCtx = obs.WithRequestID(spanCtx, requestID)
	}
	ctx, span := obs.Tracer("gateway-ws").Start(spanCtx, "ws.mark_read",
		trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(
			attribute.String("im.gateway_id", h.deps.GatewayID),
			attribute.Int64("im.user_id", int64(conn.UserID)),
			attribute.String("im.request_id", boundedRequestID(requestID)),
			attribute.String("im.conversation_id", req.GetConversationId()),
		),
	)
	defer span.End()

	callCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	_, err := h.deps.Conversation.MarkRead(callCtx, &conversationv1.MarkReadRequest{
		UserId:         conn.UserID,
		ConversationId: req.GetConversationId(),
		ReadSeq:        req.GetReadSeq(),
		SourceDeviceId: conn.DeviceID,
	})
	cancel()
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, err.Error())
		h.sendGRPCError(conn, requestID, err)
	}
}

func (h *Handler) handleClientAck(conn *connmgr.Conn, frame *gatewayv1.Frame) {
	var ack gatewayv1.ClientAck
	if err := proto.Unmarshal(frame.GetPayload(), &ack); err != nil {
		return
	}
	clientAcksTotal.Inc()
	h.deps.Logger.Debug("gateway: received client ack",
		slog.String("conn_id", conn.ConnID),
		slog.Uint64("user_id", conn.UserID),
		slog.String("conversation_id", ack.GetConversationId()),
		slog.Uint64("seq", ack.GetSeq()),
	)
}

func (h *Handler) sendAuthFailure(conn *connmgr.Conn, requestID, errMsg string) {
	payload, _ := proto.Marshal(&gatewayv1.AuthResp{
		Success:    false,
		GatewayId:  h.deps.GatewayID,
		ConnId:     conn.ConnID,
		ServerTsMs: time.Now().UnixMilli(),
		ErrorMsg:   errMsg,
	})
	_ = conn.SendFrame(&gatewayv1.Frame{
		Version:   1,
		Command:   gatewayv1.Command_COMMAND_AUTH_RESP,
		RequestId: requestID,
		Timestamp: time.Now().UnixMilli(),
		Payload:   payload,
	})
}

func (h *Handler) sendGRPCError(conn *connmgr.Conn, requestID string, err error) {
	st, ok := status.FromError(err)
	if !ok {
		if errors.Is(err, context.DeadlineExceeded) {
			h.sendError(conn, requestID, 504, "upstream timeout")
			return
		}
		h.sendError(conn, requestID, 500, err.Error())
		return
	}
	var code uint32 = 500
	switch st.Code() {
	case codes.InvalidArgument:
		code = 400
	case codes.Unauthenticated:
		code = 401
	case codes.PermissionDenied:
		code = 403
	case codes.NotFound:
		code = 404
	case codes.AlreadyExists, codes.Aborted:
		code = 409
	case codes.FailedPrecondition:
		code = 412
	case codes.ResourceExhausted:
		code = 429
	case codes.DeadlineExceeded:
		code = 504
	case codes.Unavailable:
		code = 503
	}
	msg := strings.TrimSpace(st.Message())
	if msg == "" {
		msg = st.Code().String()
	}
	h.sendError(conn, requestID, code, msg)
}

func (h *Handler) sendError(conn *connmgr.Conn, requestID string, code uint32, msg string) {
	payload, _ := proto.Marshal(&gatewayv1.ErrorPayload{
		Code:    code,
		Message: msg,
	})
	_ = conn.SendFrame(&gatewayv1.Frame{
		Version:   1,
		Command:   gatewayv1.Command_COMMAND_ERROR,
		RequestId: requestID,
		Timestamp: time.Now().UnixMilli(),
		Payload:   payload,
	})
}

func parsePlatformString(raw string) commonv1.Platform {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "web", "platform_web":
		return commonv1.Platform_PLATFORM_WEB
	case "ios", "platform_ios":
		return commonv1.Platform_PLATFORM_IOS
	case "android", "platform_android":
		return commonv1.Platform_PLATFORM_ANDROID
	case "desktop", "platform_desktop":
		return commonv1.Platform_PLATFORM_DESKTOP
	default:
		return commonv1.Platform_PLATFORM_WEB
	}
}
