package imclient

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
	"google.golang.org/protobuf/proto"
)

type pendingSend struct {
	clientMsgID string
	convID      string
	convType    ConvType
	targetID    uint64
	text        string
	ext         map[string]string
	mentions    []uint64
	mentionAll  bool
	resCh       chan sendResult
}

type sendResult struct {
	msg Message
	err error
}

// Client is a standalone Go IM SDK client supporting auth, WS auto-reconnect with
// 1001 Going Away gateway rotation, idempotent send retry, and gap catch-up.
type Client struct {
	HTTP       *HTTPClient
	GapTracker *GapTracker

	cfg Config

	mu               sync.Mutex
	state            ConnectionState
	session          *Session
	wsURLs           []string
	wsIdx            int
	conn             *websocket.Conn
	writeMu          sync.Mutex
	closed           bool
	stopCh           chan struct{}
	pendingByReqID   map[string]*pendingSend
	pendingByClient  map[string]*pendingSend
	authDone         chan error
	reconnectAttempt int
}

func New(cfg Config) *Client {
	if cfg.HeartbeatMs == 0 {
		cfg.HeartbeatMs = DefaultHeartbeatMs
	}
	if cfg.AckTimeoutMs <= 0 {
		cfg.AckTimeoutMs = DefaultAckTimeoutMs
	}
	if cfg.MaxSendRetries <= 0 {
		cfg.MaxSendRetries = DefaultMaxSendRetries
	}
	if cfg.ReconnectBaseMs <= 0 {
		cfg.ReconnectBaseMs = DefaultReconnectBaseMs
	}
	if cfg.DeviceID == "" {
		cfg.DeviceID = "go-sdk-" + uuid.NewString()[:8]
	}
	if cfg.Platform == "" {
		cfg.Platform = "desktop"
	}
	urls := make([]string, len(cfg.WSURLs))
	copy(urls, cfg.WSURLs)

	var hc *http.Client
	if cfg.TLSConfig != nil {
		hc = &http.Client{
			Timeout:   10 * time.Second,
			Transport: &http.Transport{TLSClientConfig: cfg.TLSConfig},
		}
	}

	return &Client{
		HTTP:            NewHTTPClient(cfg.APIBaseURL, hc),
		GapTracker:      NewGapTracker(),
		cfg:             cfg,
		state:           StateDisconnected,
		wsURLs:          urls,
		stopCh:          make(chan struct{}),
		pendingByReqID:  make(map[string]*pendingSend),
		pendingByClient: make(map[string]*pendingSend),
	}
}

func (c *Client) State() ConnectionState {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state
}

func (c *Client) Session() *Session {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.session == nil {
		return nil
	}
	cp := *c.session
	return &cp
}

func (c *Client) SetSession(sess Session, wsURLs ...string) {
	c.mu.Lock()
	cp := sess
	c.session = &cp
	if len(wsURLs) > 0 {
		c.wsURLs = append([]string(nil), wsURLs...)
	} else if len(c.wsURLs) == 0 && len(sess.WSEndpoints) > 0 {
		c.wsURLs = append([]string(nil), sess.WSEndpoints...)
	}
	c.mu.Unlock()
	c.HTTP.SetAccessToken(sess.AccessToken)
}

func (c *Client) Login(ctx context.Context, username, password string) (Session, error) {
	sess, err := c.HTTP.Login(ctx, username, password, c.cfg.DeviceID, c.cfg.Platform)
	if err != nil {
		return Session{}, err
	}
	urls := c.wsURLs
	if len(urls) == 0 {
		if len(sess.WSEndpoints) > 0 {
			urls = sess.WSEndpoints
		} else {
			gws, err := c.HTTP.ListGateways(ctx)
			if err == nil {
				urls = gws
			}
		}
	}
	c.SetSession(sess, urls...)
	return sess, nil
}

func (c *Client) Connect(ctx context.Context) error {
	c.mu.Lock()
	if c.session == nil {
		c.mu.Unlock()
		return errors.New("imclient: login or SetSession required before Connect")
	}
	if len(c.wsURLs) == 0 {
		c.mu.Unlock()
		return errors.New("imclient: no gateway WebSocket URLs configured")
	}
	c.closed = false
	c.mu.Unlock()
	return c.dialAndAuth(ctx)
}

func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	close(c.stopCh)
	conn := c.conn
	c.conn = nil
	for id, p := range c.pendingByClient {
		delete(c.pendingByClient, id)
		select {
		case p.resCh <- sendResult{err: errors.New("client closed")}:
		default:
		}
	}
	c.pendingByReqID = make(map[string]*pendingSend)
	c.mu.Unlock()

	if conn != nil {
		_ = conn.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, "client disconnect"),
			time.Now().Add(time.Second))
		_ = conn.Close()
	}
	c.setState(StateDisconnected, "")
	return nil
}

func (c *Client) SendText(ctx context.Context, convID string, convType ConvType, targetID uint64, text string, opts *SendOptions) (Message, error) {
	clientMsgID := ""
	var ext map[string]string
	var mentions []uint64
	var mentionAll bool
	if opts != nil {
		clientMsgID = opts.ClientMsgID
		ext = opts.Ext
		mentions = opts.MentionedUserIDs
		mentionAll = opts.MentionAll
	}
	if clientMsgID == "" {
		clientMsgID = uuid.NewString()
	}

	p := &pendingSend{
		clientMsgID: clientMsgID,
		convID:      convID,
		convType:    convType,
		targetID:    targetID,
		text:        text,
		ext:         ext,
		mentions:    mentions,
		mentionAll:  mentionAll,
		resCh:       make(chan sendResult, 1),
	}

	c.mu.Lock()
	c.pendingByClient[clientMsgID] = p
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.pendingByClient, clientMsgID)
		c.mu.Unlock()
	}()

	ackTimeout := time.Duration(c.cfg.AckTimeoutMs) * time.Millisecond
	for attempt := 1; attempt <= c.cfg.MaxSendRetries; attempt++ {
		reqID := uuid.NewString()
		c.mu.Lock()
		c.pendingByReqID[reqID] = p
		c.mu.Unlock()

		if err := c.writeSendReq(reqID, p); err != nil {
			c.mu.Lock()
			delete(c.pendingByReqID, reqID)
			c.mu.Unlock()
			if attempt == c.cfg.MaxSendRetries {
				return Message{}, err
			}
		}

		timer := time.NewTimer(ackTimeout)
		select {
		case res := <-p.resCh:
			timer.Stop()
			return res.msg, res.err
		case <-ctx.Done():
			timer.Stop()
			return Message{}, ctx.Err()
		case <-timer.C:
			c.mu.Lock()
			delete(c.pendingByReqID, reqID)
			c.mu.Unlock()
		}
	}
	return Message{}, fmt.Errorf("imclient: send ack timeout after %d attempts", c.cfg.MaxSendRetries)
}

func (c *Client) MarkRead(ctx context.Context, convID string, readSeq uint64) error {
	if c.State() == StateConnected {
		return c.sendFrame(gatewayv1.Command_COMMAND_MARK_READ_REQ, uuid.NewString(), &gatewayv1.MarkReadReq{
			ConversationId: convID,
			ReadSeq:        readSeq,
		})
	}
	return c.HTTP.MarkRead(ctx, convID, readSeq)
}

func (c *Client) PullRange(ctx context.Context, convID string, startSeq, endSeq uint64) ([]Message, error) {
	var all []Message
	cursor := startSeq
	for cursor <= endSeq {
		msgs, hasMore, err := c.HTTP.SyncMessages(ctx, convID, cursor, endSeq, 100)
		if err != nil {
			return all, err
		}
		if len(msgs) == 0 {
			break
		}
		seqs := make([]uint64, 0, len(msgs))
		for _, m := range msgs {
			seqs = append(seqs, m.Seq)
			all = append(all, m)
			if c.cfg.OnMessage != nil {
				c.cfg.OnMessage(m)
			}
		}
		c.GapTracker.ApplySynced(convID, seqs)
		last := msgs[len(msgs)-1].Seq
		if !hasMore || last < cursor {
			break
		}
		cursor = last + 1
	}
	return all, nil
}

func (c *Client) dialAndAuth(ctx context.Context) error {
	c.mu.Lock()
	urlStr := c.wsURLs[c.wsIdx%len(c.wsURLs)]
	sess := *c.session
	attempt := c.reconnectAttempt
	c.mu.Unlock()

	if attempt > 0 {
		c.setState(StateReconnecting, urlStr)
	} else {
		c.setState(StateConnecting, urlStr)
	}

	dialer := websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
		TLSClientConfig:  c.cfg.TLSConfig,
	}
	conn, _, err := dialer.DialContext(ctx, urlStr, http.Header{})
	if err != nil {
		return err
	}

	authCh := make(chan error, 1)
	c.mu.Lock()
	c.conn = conn
	c.authDone = authCh
	c.mu.Unlock()

	c.setState(StateAuthenticating, urlStr)
	if err := c.sendFrame(gatewayv1.Command_COMMAND_AUTH_REQ, uuid.NewString(), &gatewayv1.AuthReq{
		AccessToken: sess.AccessToken,
		DeviceId:    sess.DeviceID,
		Platform:    mapPlatform(c.cfg.Platform),
	}); err != nil {
		_ = conn.Close()
		return err
	}

	go c.readLoop(conn)

	select {
	case err := <-authCh:
		if err != nil {
			_ = conn.Close()
			return err
		}
		go c.heartbeatLoop(conn)
		return nil
	case <-ctx.Done():
		_ = conn.Close()
		return ctx.Err()
	}
}

func (c *Client) readLoop(conn *websocket.Conn) {
	var closeCode int
	for {
		msgType, data, err := conn.ReadMessage()
		if err != nil {
			var ce *websocket.CloseError
			if errors.As(err, &ce) {
				closeCode = ce.Code
			}
			break
		}
		if msgType != websocket.BinaryMessage {
			continue
		}
		c.handleFrameBytes(data)
	}

	c.mu.Lock()
	if c.conn == conn {
		c.conn = nil
	}
	closed := c.closed
	state := c.state
	authCh := c.authDone
	c.authDone = nil
	if len(c.wsURLs) > 1 {
		c.wsIdx = (c.wsIdx + 1) % len(c.wsURLs)
	}
	nextURL := ""
	if len(c.wsURLs) > 0 {
		nextURL = c.wsURLs[c.wsIdx%len(c.wsURLs)]
	}
	c.mu.Unlock()

	if authCh != nil {
		select {
		case authCh <- fmt.Errorf("ws closed before auth (code=%d)", closeCode):
		default:
		}
	}

	if closed || state == StateKicked {
		return
	}
	if !c.cfg.AutoReconnect {
		c.setState(StateDisconnected, "")
		return
	}

	c.setState(StateReconnecting, nextURL)
	go c.reconnectLoop(closeCode)
}

func (c *Client) reconnectLoop(closeCode int) {
	for {
		c.mu.Lock()
		if c.closed || c.state == StateKicked {
			c.mu.Unlock()
			return
		}
		attempt := c.reconnectAttempt
		c.reconnectAttempt++
		c.mu.Unlock()

		delay := time.Duration(c.cfg.ReconnectBaseMs) * time.Millisecond * time.Duration(1<<min(attempt, 5))
		if closeCode == websocket.CloseGoingAway && attempt == 0 {
			delay = 80 * time.Millisecond
		}
		if delay > 10*time.Second {
			delay = 10 * time.Second
		}

		select {
		case <-c.stopCh:
			return
		case <-time.After(delay):
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := c.dialAndAuth(ctx)
		cancel()
		if err == nil {
			return
		}
		c.mu.Lock()
		if len(c.wsURLs) > 1 {
			c.wsIdx = (c.wsIdx + 1) % len(c.wsURLs)
		}
		c.mu.Unlock()
	}
}

func (c *Client) heartbeatLoop(conn *websocket.Conn) {
	if c.cfg.HeartbeatMs <= 0 {
		return
	}
	t := time.NewTicker(time.Duration(c.cfg.HeartbeatMs) * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-c.stopCh:
			return
		case <-t.C:
			c.mu.Lock()
			active := c.conn == conn && c.state == StateConnected
			c.mu.Unlock()
			if !active {
				return
			}
			_ = c.sendFrame(gatewayv1.Command_COMMAND_PING, uuid.NewString(), nil)
		}
	}
}

func (c *Client) handleFrameBytes(data []byte) {
	var frame gatewayv1.Frame
	if err := proto.Unmarshal(data, &frame); err != nil {
		return
	}
	if frame.Version < MinProtocolVersion {
		if c.cfg.OnProtocolNotice != nil {
			c.cfg.OnProtocolNotice(frame.Version, int32(frame.Command), fmt.Sprintf("rejected unsupported version v%d", frame.Version))
		}
		return
	}
	if frame.Version > MaxCompatProtocolVer && c.cfg.OnProtocolNotice != nil {
		c.cfg.OnProtocolNotice(frame.Version, int32(frame.Command), fmt.Sprintf("forward-compat decode of v%d", frame.Version))
	}

	switch frame.Command {
	case gatewayv1.Command_COMMAND_AUTH_RESP:
		var resp gatewayv1.AuthResp
		if err := proto.Unmarshal(frame.Payload, &resp); err != nil {
			return
		}
		c.mu.Lock()
		authCh := c.authDone
		c.authDone = nil
		if resp.Success {
			c.reconnectAttempt = 0
		}
		c.mu.Unlock()
		if resp.Success {
			c.setState(StateConnected, "")
			if authCh != nil {
				authCh <- nil
			}
		} else if authCh != nil {
			authCh <- fmt.Errorf("auth failed: %s", resp.ErrorMsg)
		}

	case gatewayv1.Command_COMMAND_PONG:
		// heartbeat ack

	case gatewayv1.Command_COMMAND_SEND_MSG_ACK:
		var ack gatewayv1.SendMsgAck
		if err := proto.Unmarshal(frame.Payload, &ack); err != nil {
			return
		}
		c.mu.Lock()
		p := c.pendingByReqID[frame.RequestId]
		delete(c.pendingByReqID, frame.RequestId)
		if p == nil {
			p = c.pendingByClient[ack.ClientMsgId]
		}
		var uid uint64
		if c.session != nil {
			uid = c.session.UserID
		}
		c.mu.Unlock()
		if p != nil {
			convID := ack.ConversationId
			if convID == "" {
				convID = p.convID
			}
			kind, missing := c.GapTracker.Observe(convID, ack.Seq)
			msg := Message{
				ClientMsgID:    p.clientMsgID,
				MsgID:          ack.MsgId,
				ConversationID: convID,
				ConvType:       p.convType,
				Seq:            ack.Seq,
				SenderID:       uid,
				Text:           p.text,
				Ext:            p.ext,
				Status:         "sent",
				CreatedAtMs:    ack.ServerTsMs,
			}
			select {
			case p.resCh <- sendResult{msg: msg}:
			default:
			}
			if kind == "gap" && len(missing) > 0 {
				go func(cid string, ranges []SeqRange) {
					for _, r := range ranges {
						ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
						_, _ = c.PullRange(ctx, cid, r.Start, r.End)
						cancel()
					}
				}(convID, missing)
			}
		}

	case gatewayv1.Command_COMMAND_PUSH_MSG:
		var push gatewayv1.PushMsg
		if err := proto.Unmarshal(frame.Payload, &push); err != nil || push.Message == nil {
			return
		}
		msg := protoToMessage(push.Message)
		_ = c.sendFrame(gatewayv1.Command_COMMAND_CLIENT_ACK, uuid.NewString(), &gatewayv1.ClientAck{
			ConversationId: msg.ConversationID,
			Seq:            msg.Seq,
		})
		kind, missing := c.GapTracker.Observe(msg.ConversationID, msg.Seq)
		if kind == "duplicate" {
			return
		}
		if c.cfg.OnMessage != nil {
			c.cfg.OnMessage(msg)
		}
		if kind == "gap" && len(missing) > 0 {
			go func(convID string, ranges []SeqRange) {
				for _, r := range ranges {
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					_, _ = c.PullRange(ctx, convID, r.Start, r.End)
					cancel()
				}
			}(msg.ConversationID, missing)
		}

	case gatewayv1.Command_COMMAND_SYNC_NOTIFY:
		var sn gatewayv1.SyncNotify
		if err := proto.Unmarshal(frame.Payload, &sn); err != nil {
			return
		}
		cur := c.GapTracker.LocalSeq(sn.ConversationId)
		if sn.MaxSeq > cur {
			go func(convID string, start, end uint64) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				_, _ = c.PullRange(ctx, convID, start, end)
				cancel()
			}(sn.ConversationId, cur+1, sn.MaxSeq)
		}

	case gatewayv1.Command_COMMAND_READ_RECEIPT_NOTIFY:
		var rr gatewayv1.ReadReceiptNotify
		if err := proto.Unmarshal(frame.Payload, &rr); err != nil {
			return
		}
		if c.cfg.OnReadReceipt != nil {
			c.cfg.OnReadReceipt(ReadReceipt{
				ConversationID: rr.ConversationId,
				ReaderUserID:   rr.ReaderUserId,
				ReadSeq:        rr.ReadSeq,
				IsSelfSync:     rr.IsSelfSync,
				ReadAtMs:       rr.ReadAtMs,
			})
		}

	case gatewayv1.Command_COMMAND_RECALL_NOTIFY:
		var rec gatewayv1.RecallNotify
		if err := proto.Unmarshal(frame.Payload, &rec); err != nil {
			return
		}
		if c.cfg.OnRecall != nil {
			c.cfg.OnRecall(RecallEvent{
				ConversationID: rec.ConversationId,
				MsgID:          rec.MsgId,
				Seq:            rec.Seq,
				OperatorID:     rec.OperatorId,
				RecalledAtMs:   rec.RecalledAtMs,
			})
		}

	case gatewayv1.Command_COMMAND_KICK_NOTIFY:
		var k gatewayv1.KickNotify
		if err := proto.Unmarshal(frame.Payload, &k); err != nil {
			return
		}
		c.setState(StateKicked, "")
		if c.cfg.OnKicked != nil {
			c.cfg.OnKicked(k.Reason, k.ByDevice)
		}
		_ = c.Close()

	case gatewayv1.Command_COMMAND_ERROR:
		var ep gatewayv1.ErrorPayload
		if err := proto.Unmarshal(frame.Payload, &ep); err != nil {
			return
		}
		if c.cfg.OnError != nil {
			c.cfg.OnError(int32(ep.Code), ep.Message)
		}
		c.mu.Lock()
		p := c.pendingByReqID[frame.RequestId]
		delete(c.pendingByReqID, frame.RequestId)
		c.mu.Unlock()
		if p != nil && ep.Code >= 400 && ep.Code < 500 && ep.Code != 429 {
			select {
			case p.resCh <- sendResult{err: fmt.Errorf("send rejected (%d): %s", ep.Code, ep.Message)}:
			default:
			}
		}

	default:
		// Forward compatibility: ignore unknown future command codes safely.
		if c.cfg.OnProtocolNotice != nil {
			c.cfg.OnProtocolNotice(frame.Version, int32(frame.Command), fmt.Sprintf("ignored unknown command %d", frame.Command))
		}
	}
}

func (c *Client) writeSendReq(reqID string, p *pendingSend) error {
	ct := commonv1.ConversationType_CONVERSATION_TYPE_SINGLE
	if p.convType == ConvGroup {
		ct = commonv1.ConversationType_CONVERSATION_TYPE_GROUP
	}
	payload := &commonv1.MessagePayload{
		Body: &commonv1.MessagePayload_Text{
			Text: &commonv1.TextBody{
				Content:          p.text,
				MentionedUserIds: p.mentions,
				MentionAll:       p.mentionAll,
			},
		},
		Ext: p.ext,
	}
	return c.sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, reqID, &gatewayv1.SendMsgReq{
		ClientMsgId:    p.clientMsgID,
		ConversationId: p.convID,
		ConvType:       ct,
		TargetId:       p.targetID,
		MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
		Payload:        payload,
	})
}

func (c *Client) sendFrame(cmd gatewayv1.Command, reqID string, payload proto.Message) error {
	var rawPayload []byte
	if payload != nil {
		var err error
		rawPayload, err = proto.Marshal(payload)
		if err != nil {
			return err
		}
	}
	frameBytes, err := proto.Marshal(&gatewayv1.Frame{
		Version:   ProtocolVersion,
		Command:   cmd,
		RequestId: reqID,
		Timestamp: time.Now().UnixMilli(),
		Payload:   rawPayload,
	})
	if err != nil {
		return err
	}

	c.mu.Lock()
	conn := c.conn
	c.mu.Unlock()
	if conn == nil {
		return errors.New("imclient: not connected")
	}

	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return conn.WriteMessage(websocket.BinaryMessage, frameBytes)
}

func (c *Client) setState(next ConnectionState, gwURL string) {
	c.mu.Lock()
	prev := c.state
	if prev == next {
		c.mu.Unlock()
		return
	}
	c.state = next
	cb := c.cfg.OnStateChange
	c.mu.Unlock()
	if cb != nil {
		cb(prev, next, gwURL)
	}
}

func mapPlatform(p string) commonv1.Platform {
	switch p {
	case "ios":
		return commonv1.Platform_PLATFORM_IOS
	case "android":
		return commonv1.Platform_PLATFORM_ANDROID
	case "web":
		return commonv1.Platform_PLATFORM_WEB
	default:
		return commonv1.Platform_PLATFORM_DESKTOP
	}
}

func protoToMessage(item *commonv1.MessageItem) Message {
	ct := ConvSingle
	if item.ConvType == commonv1.ConversationType_CONVERSATION_TYPE_GROUP {
		ct = ConvGroup
	}
	recalled := item.Status == commonv1.MessageStatus_MESSAGE_STATUS_RECALLED
	text := ""
	var ext map[string]string
	if item.Payload != nil {
		if tb := item.Payload.GetText(); tb != nil {
			text = tb.Content
		}
		if !recalled && len(item.Payload.Ext) > 0 {
			ext = make(map[string]string, len(item.Payload.Ext))
			for k, v := range item.Payload.Ext {
				ext[k] = v
			}
		}
	}
	status := "sent"
	if recalled {
		status = "recalled"
		text = ""
	}
	return Message{
		ClientMsgID:    item.ClientMsgId,
		MsgID:          item.MsgId,
		ConversationID: item.ConversationId,
		ConvType:       ct,
		Seq:            item.Seq,
		SenderID:       item.SenderId,
		Text:           text,
		Ext:            ext,
		Status:         status,
		RecalledBy:     item.RecalledBy,
		RecalledAtMs:   item.RecalledAtMs,
		CreatedAtMs:    item.CreatedAtMs,
	}
}
