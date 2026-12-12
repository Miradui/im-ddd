package grpcserver

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/protobuf/proto"

	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
	"github.com/hxf/im-ddd/services/gateway/internal/connmgr"
)

var (
	gatewayPushTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "im_gateway_push_frames_total",
		Help: "Total frames handled by GatewayInternalService.BatchPush.",
	}, []string{"result"})
	slowConsumerDropsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "im_gateway_slow_consumer_drops_total",
		Help: "Total push frames dropped due to saturated per-connection send buffers.",
	})
)

type chaosKey struct {
	convID string
	seq    uint64
}

// ChaosDropper optionally intercepts and drops matching (conv_id, seq) COMMAND_PUSH_MSG frames
// to simulate transient network loss during gap-recovery chaos testing.
type ChaosDropper struct {
	mu    sync.Mutex
	drops map[chaosKey]int
}

// NewChaosDropper creates an empty thread-safe ChaosDropper.
func NewChaosDropper() *ChaosDropper {
	return &ChaosDropper{
		drops: make(map[chaosKey]int),
	}
}

// Arm schedules count drops (defaulting to 1 if count <= 0) for (convID, seq).
func (d *ChaosDropper) Arm(convID string, seq uint64, count int) {
	if d == nil || strings.TrimSpace(convID) == "" || seq == 0 {
		return
	}
	if count <= 0 {
		count = 1
	}
	d.mu.Lock()
	d.drops[chaosKey{convID: convID, seq: seq}] += count
	d.mu.Unlock()
}

// ShouldDrop returns true and decrements the remaining counter if a drop is armed for (convID, seq).
func (d *ChaosDropper) ShouldDrop(convID string, seq uint64) bool {
	if d == nil || convID == "" || seq == 0 {
		return false
	}
	key := chaosKey{convID: convID, seq: seq}
	d.mu.Lock()
	defer d.mu.Unlock()

	rem := d.drops[key]
	if rem <= 0 {
		return false
	}
	if rem == 1 {
		delete(d.drops, key)
	} else {
		d.drops[key] = rem - 1
	}
	return true
}

// HTTPHandler returns an HTTP handler for POST /debug/chaos/drop-seq?conv_id=...&seq=...&count=1.
func (d *ChaosDropper) HTTPHandler(logger *slog.Logger) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		q := r.URL.Query()
		convID := strings.TrimSpace(q.Get("conv_id"))
		seqRaw := strings.TrimSpace(q.Get("seq"))
		if convID == "" || seqRaw == "" {
			http.Error(w, "conv_id and seq query params are required", http.StatusBadRequest)
			return
		}
		seq, err := strconv.ParseUint(seqRaw, 10, 64)
		if err != nil || seq == 0 {
			http.Error(w, "seq must be a positive integer", http.StatusBadRequest)
			return
		}

		count := 1
		if countRaw := strings.TrimSpace(q.Get("count")); countRaw != "" {
			parsedCount, parseErr := strconv.Atoi(countRaw)
			if parseErr != nil || parsedCount <= 0 {
				http.Error(w, "count must be a positive integer", http.StatusBadRequest)
				return
			}
			count = parsedCount
		}

		d.Arm(convID, seq, count)
		logger.Warn("gateway: armed chaos push drop",
			slog.String("conv_id", convID),
			slog.Uint64("seq", seq),
			slog.Int("count", count),
		)

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(struct {
			Armed  bool   `json:"armed"`
			ConvID string `json:"conv_id"`
			Seq    uint64 `json:"seq"`
			Count  int    `json:"count"`
		}{
			Armed:  true,
			ConvID: convID,
			Seq:    seq,
			Count:  count,
		})
	})
}

// ServerOption configures optional behavior on Server.
type ServerOption func(*Server)

// WithChaosDropper enables optional push-frame drop injection for chaos testing.
func WithChaosDropper(dropper *ChaosDropper) ServerOption {
	return func(s *Server) {
		s.chaos = dropper
	}
}

// Server implements gatewayv1.GatewayInternalServiceServer.
type Server struct {
	gatewayv1.UnimplementedGatewayInternalServiceServer

	mgr    *connmgr.Manager
	logger *slog.Logger
	chaos  *ChaosDropper
}

// NewServer constructs a GatewayInternalService server backed by mgr.
func NewServer(mgr *connmgr.Manager, logger *slog.Logger, opts ...ServerOption) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	s := &Server{
		mgr:    mgr,
		logger: logger,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

// BatchPush looks up each target conn_id in the sharded manager and enqueues the Frame.
func (s *Server) BatchPush(_ context.Context, req *gatewayv1.BatchPushRequest) (*gatewayv1.BatchPushResponse, error) {
	var delivered uint32
	var failed []string

	for _, target := range req.GetTargets() {
		connID := target.GetConnId()
		frame := target.GetFrame()
		conn, ok := s.mgr.Get(connID)
		if !ok || frame == nil {
			failed = append(failed, connID)
			gatewayPushTotal.WithLabelValues("not_found").Inc()
			continue
		}

		if convID, seq, dropped := s.tryChaosDrop(frame); dropped {
			gatewayPushTotal.WithLabelValues("chaos_dropped").Inc()
			s.logger.Warn("gateway: chaos dropped COMMAND_PUSH_MSG frame",
				slog.String("conn_id", connID),
				slog.String("conv_id", convID),
				slog.Uint64("seq", seq),
			)
			continue
		}

		if err := conn.SendFrame(frame); err != nil {
			failed = append(failed, connID)
			gatewayPushTotal.WithLabelValues("dropped").Inc()
			if errors.Is(err, connmgr.ErrSendQueueFull) {
				slowConsumerDropsTotal.Inc()
			}
			s.logger.Debug("gateway: push frame failed",
				slog.String("conn_id", connID),
				slog.Any("error", err),
			)
			continue
		}

		delivered++
		gatewayPushTotal.WithLabelValues("delivered").Inc()
	}

	return &gatewayv1.BatchPushResponse{
		DeliveredCount: delivered,
		FailedConnIds:  failed,
	}, nil
}

func (s *Server) tryChaosDrop(frame *gatewayv1.Frame) (string, uint64, bool) {
	if s.chaos == nil || frame == nil || frame.GetCommand() != gatewayv1.Command_COMMAND_PUSH_MSG {
		return "", 0, false
	}
	var push gatewayv1.PushMsg
	if err := proto.Unmarshal(frame.GetPayload(), &push); err != nil {
		return "", 0, false
	}
	msg := push.GetMessage()
	if msg == nil {
		return "", 0, false
	}
	convID := msg.GetConversationId()
	seq := msg.GetSeq()
	if s.chaos.ShouldDrop(convID, seq) {
		return convID, seq, true
	}
	return "", 0, false
}

// KickConnection pushes COMMAND_KICK_NOTIFY to conn_id and triggers connection closure.
func (s *Server) KickConnection(_ context.Context, req *gatewayv1.KickConnectionRequest) (*gatewayv1.KickConnectionResponse, error) {
	connID := req.GetConnId()
	conn, ok := s.mgr.Remove(connID)
	if !ok {
		return &gatewayv1.KickConnectionResponse{Kicked: false}, nil
	}

	reason := req.GetReason()
	if reason == "" {
		reason = "KICKED"
	}
	_ = conn.Kick(reason, req.GetByDevice())
	s.logger.Info("gateway: kicked connection",
		slog.String("conn_id", connID),
		slog.Uint64("user_id", conn.UserID),
		slog.String("reason", reason),
		slog.String("by_device", req.GetByDevice()),
	)
	return &gatewayv1.KickConnectionResponse{Kicked: true}, nil
}
