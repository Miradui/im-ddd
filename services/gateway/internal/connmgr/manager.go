package connmgr

import (
	"errors"
	"hash/fnv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
)

const (
	// DefaultSendBufferSize caps per-connection outbound frames to protect against slow consumers.
	DefaultSendBufferSize = 256
	defaultShardCount     = 32
)

var (
	// ErrConnClosed is returned when attempting to send on a closed connection.
	ErrConnClosed = errors.New("connmgr: connection closed")
	// ErrSendQueueFull is returned when a slow consumer's bounded outbound queue is full.
	ErrSendQueueFull = errors.New("connmgr: send queue full")
)

var (
	activeConnectionsGauge = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "im_gateway_active_connections",
		Help: "Current number of authenticated active WebSocket connections on this gateway node.",
	})
)

// Conn represents a single client WebSocket connection managed by the gateway.
type Conn struct {
	ConnID   string
	UserID   uint64
	DeviceID string
	Platform commonv1.Platform

	sendCh    chan []byte
	kickCh    chan []byte
	doneCh    chan struct{}
	closeOnce sync.Once
	onClose   func()
}

// NewConn allocates a Conn with a bounded send buffer (default 256 frames).
func NewConn(connID string, bufferSize int, onClose func()) *Conn {
	if bufferSize <= 0 {
		bufferSize = DefaultSendBufferSize
	}
	return &Conn{
		ConnID:  connID,
		sendCh:  make(chan []byte, bufferSize),
		kickCh:  make(chan []byte, 1),
		doneCh:  make(chan struct{}),
		onClose: onClose,
	}
}

// SendCh exposes the outbound frame byte channel for the connection's dedicated write goroutine.
func (c *Conn) SendCh() <-chan []byte {
	return c.sendCh
}

// KickCh exposes the high-priority kick frame channel; after writing this frame the write loop terminates.
func (c *Conn) KickCh() <-chan []byte {
	return c.kickCh
}

// Done returns a channel closed when the connection is closing or closed.
func (c *Conn) Done() <-chan struct{} {
	return c.doneCh
}

// SendFrame serializes frame and enqueues it without blocking.
// Returns ErrConnClosed if closed, or ErrSendQueueFull if the 256-frame buffer is saturated.
func (c *Conn) SendFrame(frame *gatewayv1.Frame) error {
	if frame == nil {
		return errors.New("connmgr: nil frame")
	}
	raw, err := proto.Marshal(frame)
	if err != nil {
		return err
	}
	return c.SendBytes(raw)
}

// SendBytes enqueues pre-marshaled Frame bytes into the bounded outbound queue.
func (c *Conn) SendBytes(raw []byte) error {
	select {
	case <-c.doneCh:
		return ErrConnClosed
	default:
	}

	select {
	case c.sendCh <- raw:
		return nil
	case <-c.doneCh:
		return ErrConnClosed
	default:
		return ErrSendQueueFull
	}
}

// Kick enqueues a COMMAND_KICK_NOTIFY frame with highest priority so the write loop delivers it
// before closing the WebSocket connection.
func (c *Conn) Kick(reason, byDevice string) error {
	select {
	case <-c.doneCh:
		return ErrConnClosed
	default:
	}

	payload, err := proto.Marshal(&gatewayv1.KickNotify{
		Reason:     reason,
		ByDevice:   byDevice,
		KickedAtMs: time.Now().UnixMilli(),
	})
	if err != nil {
		return err
	}

	raw, err := proto.Marshal(&gatewayv1.Frame{
		Version:   1,
		Command:   gatewayv1.Command_COMMAND_KICK_NOTIFY,
		Timestamp: time.Now().UnixMilli(),
		Payload:   payload,
	})
	if err != nil {
		return err
	}

	select {
	case c.kickCh <- raw:
		return nil
	default:
		// Already being kicked; ensure closed.
		c.Close()
		return nil
	}
}

// Close marks the connection closed (idempotent) and invokes onClose if configured.
func (c *Conn) Close() {
	c.closeOnce.Do(func() {
		close(c.doneCh)
		if c.onClose != nil {
			c.onClose()
		}
	})
}

type shard struct {
	mu    sync.RWMutex
	conns map[string]*Conn
}

// Manager is a sharded concurrent registry mapping conn_id -> *Conn.
type Manager struct {
	shards []*shard
	count  atomic.Int64
}

// NewManager creates a sharded connection Manager.
func NewManager(shardCount int) *Manager {
	if shardCount <= 0 {
		shardCount = defaultShardCount
	}
	shards := make([]*shard, shardCount)
	for i := range shards {
		shards[i] = &shard{conns: make(map[string]*Conn)}
	}
	return &Manager{shards: shards}
}

func (m *Manager) shardFor(connID string) *shard {
	h := fnv.New32a()
	_, _ = h.Write([]byte(connID))
	idx := int(h.Sum32()) % len(m.shards)
	return m.shards[idx]
}

// Add registers conn in its shard.
func (m *Manager) Add(conn *Conn) {
	if conn == nil || conn.ConnID == "" {
		return
	}
	sh := m.shardFor(conn.ConnID)
	sh.mu.Lock()
	_, existed := sh.conns[conn.ConnID]
	sh.conns[conn.ConnID] = conn
	sh.mu.Unlock()
	if !existed {
		n := m.count.Add(1)
		activeConnectionsGauge.Set(float64(n))
	}
}

// Get returns the connection registered under connID.
func (m *Manager) Get(connID string) (*Conn, bool) {
	if connID == "" {
		return nil, false
	}
	sh := m.shardFor(connID)
	sh.mu.RLock()
	conn, ok := sh.conns[connID]
	sh.mu.RUnlock()
	return conn, ok
}

// Remove deletes connID from its shard and returns the removed connection.
func (m *Manager) Remove(connID string) (*Conn, bool) {
	if connID == "" {
		return nil, false
	}
	sh := m.shardFor(connID)
	sh.mu.Lock()
	conn, ok := sh.conns[connID]
	if ok {
		delete(sh.conns, connID)
	}
	sh.mu.Unlock()
	if ok {
		n := m.count.Add(-1)
		if n < 0 {
			m.count.Store(0)
			n = 0
		}
		activeConnectionsGauge.Set(float64(n))
	}
	return conn, ok
}

// Count returns the total active connections across all shards.
func (m *Manager) Count() int {
	return int(m.count.Load())
}

// CloseAll removes and closes all active connections (used during graceful gateway shutdown).
func (m *Manager) CloseAll(reason string) {
	var all []*Conn
	for _, sh := range m.shards {
		sh.mu.Lock()
		for id, c := range sh.conns {
			all = append(all, c)
			delete(sh.conns, id)
		}
		sh.mu.Unlock()
	}
	m.count.Store(0)
	activeConnectionsGauge.Set(0)

	for _, c := range all {
		if reason != "" {
			_ = c.Kick(reason, "gateway-shutdown")
		} else {
			c.Close()
		}
	}
}
