package imclient

import (
	"crypto/tls"
	"fmt"
	"sort"
	"sync"
)

const (
	ProtocolVersion        uint32 = 1
	MinProtocolVersion     uint32 = 1
	MaxCompatProtocolVer   uint32 = 2
	DefaultHeartbeatMs            = 25_000
	DefaultAckTimeoutMs           = 5_000
	DefaultMaxSendRetries         = 3
	DefaultReconnectBaseMs        = 250
)

type ConvType string

const (
	ConvSingle ConvType = "single"
	ConvGroup  ConvType = "group"
)

type ConnectionState string

const (
	StateDisconnected   ConnectionState = "disconnected"
	StateConnecting     ConnectionState = "connecting"
	StateAuthenticating ConnectionState = "authenticating"
	StateConnected      ConnectionState = "connected"
	StateReconnecting   ConnectionState = "reconnecting"
	StateKicked         ConnectionState = "kicked"
)

type Session struct {
	UserID       uint64
	Username     string
	Nickname     string
	DeviceID     string
	AccessToken  string
	RefreshToken string
	WSEndpoints  []string
}

type Message struct {
	ClientMsgID    string
	MsgID          uint64
	ConversationID string
	ConvType       ConvType
	Seq            uint64
	SenderID       uint64
	Text           string
	Ext            map[string]string
	Status         string // "sent" | "recalled"
	RecalledBy     uint64
	RecalledAtMs   int64
	CreatedAtMs    int64
}

type ReadReceipt struct {
	ConversationID string
	ReaderUserID   uint64
	ReadSeq        uint64
	IsSelfSync     bool
	ReadAtMs       int64
}

type RecallEvent struct {
	ConversationID string
	MsgID          uint64
	Seq            uint64
	OperatorID     uint64
	RecalledAtMs   int64
}

type SendOptions struct {
	ClientMsgID      string
	Ext              map[string]string
	MentionedUserIDs []uint64
	MentionAll       bool
}

type Config struct {
	APIBaseURL         string
	WSURLs             []string
	TLSConfig          *tls.Config
	DeviceID           string
	Platform           string // "desktop" | "web" | "ios" | "android"
	HeartbeatMs        int
	AckTimeoutMs       int
	MaxSendRetries     int
	AutoReconnect      bool
	ReconnectBaseMs    int
	OnStateChange      func(prev, next ConnectionState, gatewayURL string)
	OnMessage          func(msg Message)
	OnReadReceipt      func(rr ReadReceipt)
	OnRecall           func(ev RecallEvent)
	OnKicked           func(reason, byDevice string)
	OnProtocolNotice   func(version uint32, command int32, note string)
	OnError            func(code int32, msg string)
}

// MakeSingleConversationID returns the canonical c2c conversation ID for two user IDs.
func MakeSingleConversationID(a, b uint64) string {
	if a <= b {
		return fmt.Sprintf("c2c:%d_%d", a, b)
	}
	return fmt.Sprintf("c2c:%d_%d", b, a)
}

type SeqRange struct {
	Start uint64
	End   uint64
}

// GapTracker tracks per-conversation monotonic sequence numbers and computes missing ranges.
type GapTracker struct {
	mu       sync.Mutex
	local    map[string]uint64
	buffered map[string]map[uint64]struct{}
}

func NewGapTracker() *GapTracker {
	return &GapTracker{
		local:    make(map[string]uint64),
		buffered: make(map[string]map[uint64]struct{}),
	}
}

func (g *GapTracker) LocalSeq(convID string) uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.local[convID]
}

// Observe records an incoming sequence number and returns (kind, missingRanges)
// where kind is "duplicate", "contiguous", or "gap".
func (g *GapTracker) Observe(convID string, seq uint64) (string, []SeqRange) {
	g.mu.Lock()
	defer g.mu.Unlock()

	cur := g.local[convID]
	if seq <= cur {
		return "duplicate", nil
	}
	if seq == cur+1 {
		g.local[convID] = seq
		g.drainLocked(convID)
		return "contiguous", g.missingLocked(convID)
	}
	buf := g.buffered[convID]
	if buf == nil {
		buf = make(map[uint64]struct{})
		g.buffered[convID] = buf
	}
	buf[seq] = struct{}{}
	return "gap", g.missingLocked(convID)
}

func (g *GapTracker) ApplySynced(convID string, seqs []uint64) uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()

	cur := g.local[convID]
	buf := g.buffered[convID]
	if buf == nil {
		buf = make(map[uint64]struct{})
		g.buffered[convID] = buf
	}
	for _, s := range seqs {
		if s > cur {
			buf[s] = struct{}{}
		}
	}
	g.drainLocked(convID)
	return g.local[convID]
}

func (g *GapTracker) drainLocked(convID string) {
	buf := g.buffered[convID]
	if len(buf) == 0 {
		return
	}
	cur := g.local[convID]
	for {
		if _, ok := buf[cur+1]; !ok {
			break
		}
		delete(buf, cur+1)
		cur++
	}
	g.local[convID] = cur
}

func (g *GapTracker) missingLocked(convID string) []SeqRange {
	buf := g.buffered[convID]
	if len(buf) == 0 {
		return nil
	}
	sorted := make([]uint64, 0, len(buf))
	for s := range buf {
		sorted = append(sorted, s)
	}
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

	cursor := g.local[convID] + 1
	var out []SeqRange
	for _, s := range sorted {
		if s > cursor {
			out = append(out, SeqRange{Start: cursor, End: s - 1})
		}
		if s >= cursor {
			cursor = s + 1
		}
	}
	return out
}
