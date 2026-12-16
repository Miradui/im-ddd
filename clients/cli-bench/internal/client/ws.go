package client

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
)

// WSError represents a COMMAND_ERROR frame returned by a WebSocket gateway.
type WSError struct {
	RequestID string
	Code      uint32
	Message   string
}

func (e *WSError) Error() string {
	return fmt.Sprintf("ws error (code=%d req=%s): %s", e.Code, e.RequestID, e.Message)
}

// IsRateLimited reports whether the gateway rejected the frame with code 429.
func (e *WSError) IsRateLimited() bool {
	return e != nil && e.Code == 429
}

// WSClient manages a single binary Protobuf WebSocket connection to an im-ddd gateway.
type WSClient struct {
	wsURL     string
	conn      *websocket.Conn
	writeMu   sync.Mutex
	inbox     chan *gatewayv1.Frame
	closed    chan struct{}
	closeOnce sync.Once

	userID    uint64
	gatewayID string
	connID    string

	filterMu       sync.RWMutex
	pushDropFilter func(*gatewayv1.PushMsg) bool
	droppedCount   int
}

// DialOptions customizes WebSocket dial/auth parameters for high-connection benchmarks.
type DialOptions struct {
	InboxSize       int
	ReadBufferSize  int
	WriteBufferSize int
	DeviceID        string
	Platform        commonv1.Platform
	HandshakeTimeout time.Duration
	AuthTimeout     time.Duration
}

// DialAndAuth establishes a WebSocket connection to wsURL and completes the AuthReq/AuthResp handshake.
// It returns the authenticated WSClient and the total connect+auth latency.
func DialAndAuth(ctx context.Context, wsURL string, sess *AuthSession) (*WSClient, time.Duration, error) {
	return DialAndAuthWithOptions(ctx, wsURL, sess, DialOptions{})
}

// DialAndAuthWithOptions establishes a WebSocket connection with configurable buffer/device options.
func DialAndAuthWithOptions(ctx context.Context, wsURL string, sess *AuthSession, opts DialOptions) (*WSClient, time.Duration, error) {
	if sess == nil {
		return nil, 0, errors.New("auth session is nil")
	}
	if opts.InboxSize <= 0 {
		opts.InboxSize = 2048
	}
	if opts.HandshakeTimeout <= 0 {
		opts.HandshakeTimeout = 10 * time.Second
	}
	if opts.AuthTimeout <= 0 {
		opts.AuthTimeout = 10 * time.Second
	}
	deviceID := opts.DeviceID
	if deviceID == "" {
		deviceID = sess.DeviceID
	}
	platform := opts.Platform
	if platform == commonv1.Platform_PLATFORM_UNSPECIFIED {
		platform = commonv1.Platform_PLATFORM_WEB
	}

	start := time.Now()

	dialer := websocket.Dialer{
		HandshakeTimeout: opts.HandshakeTimeout,
		ReadBufferSize:   opts.ReadBufferSize,
		WriteBufferSize:  opts.WriteBufferSize,
	}
	conn, _, err := dialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		return nil, 0, fmt.Errorf("dial %s: %w", wsURL, err)
	}

	c := &WSClient{
		wsURL:  wsURL,
		conn:   conn,
		inbox:  make(chan *gatewayv1.Frame, opts.InboxSize),
		closed: make(chan struct{}),
		userID: sess.UserID,
	}
	go c.readLoop()
	stopAbort := context.AfterFunc(ctx, c.Abort)
	defer stopAbort()

	err = c.SendFrame(gatewayv1.Command_COMMAND_AUTH_REQ, uuid.NewString(), &gatewayv1.AuthReq{
		AccessToken: sess.AccessToken,
		DeviceId:    deviceID,
		Platform:    platform,
	})
	if err != nil {
		_ = c.Close()
		return nil, 0, fmt.Errorf("send auth req: %w", err)
	}

	authCtx, cancel := context.WithTimeout(ctx, opts.AuthTimeout)
	defer cancel()

	frame, err := c.WaitCommand(authCtx, gatewayv1.Command_COMMAND_AUTH_RESP)
	if err != nil {
		_ = c.Close()
		return nil, 0, fmt.Errorf("wait auth resp from %s: %w", wsURL, err)
	}

	var resp gatewayv1.AuthResp
	if err := proto.Unmarshal(frame.Payload, &resp); err != nil {
		_ = c.Close()
		return nil, 0, fmt.Errorf("unmarshal auth resp: %w", err)
	}
	if !resp.Success {
		_ = c.Close()
		return nil, 0, fmt.Errorf("auth rejected by %s: %s", wsURL, resp.ErrorMsg)
	}
	if resp.UserId != sess.UserID {
		_ = c.Close()
		return nil, 0, fmt.Errorf("auth user_id mismatch: got %d want %d", resp.UserId, sess.UserID)
	}

	c.gatewayID = resp.GatewayId
	c.connID = resp.ConnId
	return c, time.Since(start), nil
}

func (c *WSClient) readLoop() {
	defer func() {
		c.closeOnce.Do(func() {
			close(c.closed)
		})
	}()

	for {
		mt, data, err := c.conn.ReadMessage()
		if err != nil {
			return
		}
		if mt != websocket.BinaryMessage {
			continue
		}
		var frame gatewayv1.Frame
		if err := proto.Unmarshal(data, &frame); err != nil {
			continue
		}

		// Optional transport-level drop filter for chaos drills (scenario 3).
		if frame.Command == gatewayv1.Command_COMMAND_PUSH_MSG {
			if c.shouldDropPush(&frame) {
				continue
			}
		}

		select {
		case c.inbox <- &frame:
		case <-c.closed:
			return
		}
	}
}

func (c *WSClient) shouldDropPush(frame *gatewayv1.Frame) bool {
	c.filterMu.RLock()
	fn := c.pushDropFilter
	c.filterMu.RUnlock()
	if fn == nil {
		return false
	}
	var push gatewayv1.PushMsg
	if err := proto.Unmarshal(frame.Payload, &push); err != nil {
		return false
	}
	if fn(&push) {
		c.filterMu.Lock()
		c.droppedCount++
		c.filterMu.Unlock()
		return true
	}
	return false
}

// SetPushDropFilter registers an optional predicate to drop matching incoming PushMsg frames
// before they reach the client's inbox (used for client-side fault injection).
func (c *WSClient) SetPushDropFilter(fn func(*gatewayv1.PushMsg) bool) {
	c.filterMu.Lock()
	c.pushDropFilter = fn
	c.filterMu.Unlock()
}

// DroppedPushCount returns how many PushMsg frames were dropped by the active drop filter.
func (c *WSClient) DroppedPushCount() int {
	c.filterMu.RLock()
	defer c.filterMu.RUnlock()
	return c.droppedCount
}

// SendFrame marshals msg into a binary gatewayv1.Frame and writes it atomically to the WebSocket.
func (c *WSClient) SendFrame(cmd gatewayv1.Command, reqID string, msg proto.Message) error {
	var payload []byte
	if msg != nil {
		var err error
		payload, err = proto.Marshal(msg)
		if err != nil {
			return fmt.Errorf("marshal frame payload: %w", err)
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
		return fmt.Errorf("marshal frame envelope: %w", err)
	}

	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if err := c.conn.WriteMessage(websocket.BinaryMessage, raw); err != nil {
		return fmt.Errorf("write ws frame: %w", err)
	}
	return nil
}

// SendTextMessage sends a single-chat text message over the WebSocket connection.
func (c *WSClient) SendTextMessage(reqID, clientMsgID, convID string, targetID uint64, text string, ext map[string]string) error {
	return c.sendConvTextMessage(reqID, clientMsgID, convID, commonv1.ConversationType_CONVERSATION_TYPE_SINGLE, targetID, text, ext)
}

// SendGroupTextMessage sends a group-chat text message over the WebSocket connection.
func (c *WSClient) SendGroupTextMessage(reqID, clientMsgID, convID string, groupID uint64, text string, ext map[string]string) error {
	return c.sendConvTextMessage(reqID, clientMsgID, convID, commonv1.ConversationType_CONVERSATION_TYPE_GROUP, groupID, text, ext)
}

func (c *WSClient) sendConvTextMessage(reqID, clientMsgID, convID string, convType commonv1.ConversationType, targetID uint64, text string, ext map[string]string) error {
	if reqID == "" {
		reqID = uuid.NewString()
	}
	return c.SendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, reqID, &gatewayv1.SendMsgReq{
		ClientMsgId:    clientMsgID,
		ConversationId: convID,
		ConvType:       convType,
		TargetId:       targetID,
		MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
		Payload: &commonv1.MessagePayload{
			Body: &commonv1.MessagePayload_Text{
				Text: &commonv1.TextBody{Content: text},
			},
			Ext: ext,
		},
	})
}

// SendMarkRead sends a MarkReadReq frame for a conversation.
func (c *WSClient) SendMarkRead(convID string, readSeq uint64) error {
	return c.SendFrame(gatewayv1.Command_COMMAND_MARK_READ_REQ, uuid.NewString(), &gatewayv1.MarkReadReq{
		ConversationId: convID,
		ReadSeq:        readSeq,
	})
}

// SendClientAck sends a ClientAck frame acknowledging receipt up to seq.
func (c *WSClient) SendClientAck(convID string, seq uint64) error {
	return c.SendFrame(gatewayv1.Command_COMMAND_CLIENT_ACK, uuid.NewString(), &gatewayv1.ClientAck{
		ConversationId: convID,
		Seq:            seq,
	})
}

// SendPing sends a heartbeat Ping frame.
func (c *WSClient) SendPing() error {
	return c.SendFrame(gatewayv1.Command_COMMAND_PING, uuid.NewString(), &gatewayv1.PingPayload{
		ClientTsMs: time.Now().UnixMilli(),
	})
}

// StartHeartbeat periodically sends Ping frames until ctx is cancelled or the connection closes.
func (c *WSClient) StartHeartbeat(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 25 * time.Second
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-c.closed:
				return
			case <-ticker.C:
				if err := c.SendPing(); err != nil {
					return
				}
			}
		}
	}()
}

// Inbox returns the channel delivering inbound Protobuf frames.
func (c *WSClient) Inbox() <-chan *gatewayv1.Frame {
	return c.inbox
}

// Closed returns a channel that closes when the WebSocket read loop terminates.
func (c *WSClient) Closed() <-chan struct{} {
	return c.closed
}

// WaitCommand blocks until a frame with the desired Command arrives, a COMMAND_ERROR arrives,
// the connection closes, or ctx expires.
func (c *WSClient) WaitCommand(ctx context.Context, want gatewayv1.Command) (*gatewayv1.Frame, error) {
	for {
		select {
		case f := <-c.inbox:
			if f.Command == want {
				return f, nil
			}
			if f.Command == gatewayv1.Command_COMMAND_ERROR {
				var ep gatewayv1.ErrorPayload
				_ = proto.Unmarshal(f.Payload, &ep)
				return nil, &WSError{
					RequestID: f.RequestId,
					Code:      ep.Code,
					Message:   ep.Message,
				}
			}
		case <-c.closed:
			return nil, fmt.Errorf("connection closed while waiting for %v (gateway=%s)", want, c.gatewayID)
		case <-ctx.Done():
			return nil, fmt.Errorf("timed out waiting for %v (gateway=%s): %w", want, c.gatewayID, ctx.Err())
		}
	}
}

// GatewayID returns the server-assigned gateway identifier from AuthResp.
func (c *WSClient) GatewayID() string { return c.gatewayID }

// ConnID returns the server-assigned connection identifier from AuthResp.
func (c *WSClient) ConnID() string { return c.connID }

// UserID returns the authenticated user's ID.
func (c *WSClient) UserID() uint64 { return c.userID }

// WSURL returns the dialed WebSocket URL.
func (c *WSClient) WSURL() string { return c.wsURL }

// Abort interrupts a blocked writer on cancellation. Do not take writeMu:
// WriteMessage may hold it until the underlying connection is closed.
func (c *WSClient) Abort() {
	_ = c.conn.Close()
	c.closeOnce.Do(func() { close(c.closed) })
}

// Close closes the underlying WebSocket connection cleanly.
func (c *WSClient) Close() error {
	c.writeMu.Lock()
	_ = c.conn.WriteControl(
		websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
		time.Now().Add(time.Second),
	)
	err := c.conn.Close()
	c.writeMu.Unlock()
	c.closeOnce.Do(func() {
		close(c.closed)
	})
	return err
}

// DecodeText extracts the text content from a Protobuf MessageItem.
func DecodeText(m *commonv1.MessageItem) string {
	if m == nil || m.Payload == nil {
		return ""
	}
	if t := m.Payload.GetText(); t != nil {
		return t.Content
	}
	return fmt.Sprintf("[%s]", m.MsgType.String())
}

// MessageItemToSynced converts a Protobuf PushMsg MessageItem into a unified SyncedMessage.
func MessageItemToSynced(m *commonv1.MessageItem) SyncedMessage {
	if m == nil {
		return SyncedMessage{}
	}
	return SyncedMessage{
		MsgID:          m.MsgId,
		MsgIDStr:       fmt.Sprintf("%d", m.MsgId),
		ConversationID: m.ConversationId,
		ConvType:       int32(m.ConvType),
		Seq:            m.Seq,
		SenderID:       m.SenderId,
		SenderIDStr:    fmt.Sprintf("%d", m.SenderId),
		ClientMsgID:    m.ClientMsgId,
		MsgType:        int32(m.MsgType),
		Text:           DecodeText(m),
		Status:         int32(m.Status),
		CreatedAtMs:    m.CreatedAtMs,
	}
}
