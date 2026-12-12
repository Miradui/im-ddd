package server

import (
	"context"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	presencev1 "github.com/hxf/im-ddd/api/gen/go/presence/v1"
	"github.com/hxf/im-ddd/services/presence/internal/gwpool"
	"github.com/hxf/im-ddd/services/presence/internal/store"
)

var (
	presenceOpsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "im_presence_ops_total",
		Help: "Total number of presence RPC operations by method and result.",
	}, []string{"method", "result"})
)

// PresenceServer implements presencev1.PresenceServiceServer.
type PresenceServer struct {
	presencev1.UnimplementedPresenceServiceServer

	store  store.Store
	kicker gwpool.Kicker
	logger *slog.Logger
	nowFn  func() time.Time
}

// NewPresenceServer constructs a PresenceServer.
func NewPresenceServer(st store.Store, kicker gwpool.Kicker, logger *slog.Logger) *PresenceServer {
	if logger == nil {
		logger = slog.Default()
	}
	return &PresenceServer{
		store:  st,
		kicker: kicker,
		logger: logger,
		nowFn:  time.Now,
	}
}

// RegisterSession registers or replaces a device session and asynchronously kicks any displaced conn_id.
func (s *PresenceServer) RegisterSession(ctx context.Context, req *presencev1.RegisterSessionRequest) (*presencev1.RegisterSessionResponse, error) {
	if req.GetUserId() == 0 || req.GetDeviceId() == "" || req.GetGatewayId() == "" || req.GetConnId() == "" {
		presenceOpsTotal.WithLabelValues("RegisterSession", "invalid").Inc()
		return nil, status.Error(codes.InvalidArgument, "user_id, device_id, gateway_id, and conn_id are required")
	}

	sess := store.Session{
		UserID:      req.GetUserId(),
		DeviceID:    req.GetDeviceId(),
		Platform:    int32(req.GetPlatform()),
		GatewayID:   req.GetGatewayId(),
		ConnID:      req.GetConnId(),
		ConnectedAt: s.nowFn().UnixMilli(),
	}

	kicked, err := s.store.Register(ctx, sess)
	if err != nil {
		presenceOpsTotal.WithLabelValues("RegisterSession", "error").Inc()
		s.logger.Error("register session failed",
			slog.Uint64("user_id", req.GetUserId()),
			slog.String("device_id", req.GetDeviceId()),
			slog.Any("error", err),
		)
		return nil, status.Errorf(codes.Internal, "register session: %v", err)
	}

	resp := &presencev1.RegisterSessionResponse{Ok: true}
	if kicked != nil {
		resp.KickedSession = toProtoSession(*kicked)
		if s.kicker != nil && kicked.GatewayID != "" && kicked.ConnID != "" {
			oldSess := *kicked
			byDevice := req.GetDeviceId()
			go func() {
				kickCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				if _, err := s.kicker.KickConnection(kickCtx, oldSess.GatewayID, oldSess.ConnID, "SESSION_REPLACED", byDevice); err != nil {
					s.logger.Warn("async kick displaced session failed",
						slog.Uint64("user_id", oldSess.UserID),
						slog.String("old_gateway_id", oldSess.GatewayID),
						slog.String("old_conn_id", oldSess.ConnID),
						slog.Any("error", err),
					)
				}
			}()
		}
	}

	presenceOpsTotal.WithLabelValues("RegisterSession", "ok").Inc()
	return resp, nil
}

// UnregisterSession removes a session only if the stored conn_id matches req.ConnId (CAS).
func (s *PresenceServer) UnregisterSession(ctx context.Context, req *presencev1.UnregisterSessionRequest) (*presencev1.UnregisterSessionResponse, error) {
	if req.GetUserId() == 0 || req.GetDeviceId() == "" || req.GetConnId() == "" {
		presenceOpsTotal.WithLabelValues("UnregisterSession", "invalid").Inc()
		return nil, status.Error(codes.InvalidArgument, "user_id, device_id, and conn_id are required")
	}

	removed, err := s.store.UnregisterCAS(ctx, req.GetUserId(), req.GetPlatform(), req.GetDeviceId(), req.GetConnId())
	if err != nil {
		presenceOpsTotal.WithLabelValues("UnregisterSession", "error").Inc()
		s.logger.Error("unregister session failed",
			slog.Uint64("user_id", req.GetUserId()),
			slog.String("conn_id", req.GetConnId()),
			slog.Any("error", err),
		)
		return nil, status.Errorf(codes.Internal, "unregister session: %v", err)
	}

	presenceOpsTotal.WithLabelValues("UnregisterSession", "ok").Inc()
	return &presencev1.UnregisterSessionResponse{Removed: removed}, nil
}

// RefreshHeartbeat refreshes the session Hash TTL when conn_id matches.
func (s *PresenceServer) RefreshHeartbeat(ctx context.Context, req *presencev1.RefreshHeartbeatRequest) (*presencev1.RefreshHeartbeatResponse, error) {
	if req.GetUserId() == 0 || req.GetDeviceId() == "" || req.GetConnId() == "" {
		presenceOpsTotal.WithLabelValues("RefreshHeartbeat", "invalid").Inc()
		return nil, status.Error(codes.InvalidArgument, "user_id, device_id, and conn_id are required")
	}

	ok, err := s.store.RefreshHeartbeatCAS(ctx, req.GetUserId(), req.GetPlatform(), req.GetDeviceId(), req.GetConnId())
	if err != nil {
		presenceOpsTotal.WithLabelValues("RefreshHeartbeat", "error").Inc()
		s.logger.Error("refresh heartbeat failed",
			slog.Uint64("user_id", req.GetUserId()),
			slog.String("conn_id", req.GetConnId()),
			slog.Any("error", err),
		)
		return nil, status.Errorf(codes.Internal, "refresh heartbeat: %v", err)
	}

	presenceOpsTotal.WithLabelValues("RefreshHeartbeat", "ok").Inc()
	return &presencev1.RefreshHeartbeatResponse{Ok: ok}, nil
}

// BatchQueryOnlineSessions returns active multi-device sessions for the requested users via Redis pipeline.
func (s *PresenceServer) BatchQueryOnlineSessions(ctx context.Context, req *presencev1.BatchQueryOnlineSessionsRequest) (*presencev1.BatchQueryOnlineSessionsResponse, error) {
	if len(req.GetUserIds()) == 0 {
		presenceOpsTotal.WithLabelValues("BatchQueryOnlineSessions", "ok").Inc()
		return &presencev1.BatchQueryOnlineSessionsResponse{}, nil
	}

	sessionsByUser, err := s.store.BatchQuery(ctx, req.GetUserIds())
	if err != nil {
		presenceOpsTotal.WithLabelValues("BatchQueryOnlineSessions", "error").Inc()
		s.logger.Error("batch query online sessions failed", slog.Any("error", err))
		return nil, status.Errorf(codes.Internal, "batch query online sessions: %v", err)
	}

	seen := make(map[uint64]struct{}, len(req.GetUserIds()))
	users := make([]*presencev1.UserSessions, 0, len(req.GetUserIds()))
	for _, uid := range req.GetUserIds() {
		if uid == 0 {
			continue
		}
		if _, dup := seen[uid]; dup {
			continue
		}
		seen[uid] = struct{}{}

		list := sessionsByUser[uid]
		protoList := make([]*presencev1.OnlineSession, 0, len(list))
		for _, sess := range list {
			protoList = append(protoList, toProtoSession(sess))
		}
		users = append(users, &presencev1.UserSessions{
			UserId:   uid,
			Sessions: protoList,
		})
	}

	presenceOpsTotal.WithLabelValues("BatchQueryOnlineSessions", "ok").Inc()
	return &presencev1.BatchQueryOnlineSessionsResponse{Users: users}, nil
}

// KickUserPlatform kicks all sessions of a user on the specified platform via the etcd Gateway pool.
func (s *PresenceServer) KickUserPlatform(ctx context.Context, req *presencev1.KickUserPlatformRequest) (*presencev1.KickUserPlatformResponse, error) {
	if req.GetUserId() == 0 || req.GetPlatform() == commonv1.Platform_PLATFORM_UNSPECIFIED {
		presenceOpsTotal.WithLabelValues("KickUserPlatform", "invalid").Inc()
		return nil, status.Error(codes.InvalidArgument, "user_id and platform are required")
	}

	sessions, err := s.store.QueryUser(ctx, req.GetUserId())
	if err != nil {
		presenceOpsTotal.WithLabelValues("KickUserPlatform", "error").Inc()
		return nil, status.Errorf(codes.Internal, "query user sessions: %v", err)
	}

	reason := req.GetReason()
	if reason == "" {
		reason = "LOGIN_ELSEWHERE"
	}

	kickedAny := false
	for _, sess := range sessions {
		if commonv1.Platform(sess.Platform) != req.GetPlatform() {
			continue
		}
		if req.GetByDevice() != "" && sess.DeviceID == req.GetByDevice() {
			continue
		}
		if s.kicker != nil && sess.GatewayID != "" && sess.ConnID != "" {
			kickCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			kicked, err := s.kicker.KickConnection(kickCtx, sess.GatewayID, sess.ConnID, reason, req.GetByDevice())
			cancel()
			if err != nil {
				s.logger.Warn("kick user platform rpc failed",
					slog.Uint64("user_id", req.GetUserId()),
					slog.String("gateway_id", sess.GatewayID),
					slog.String("conn_id", sess.ConnID),
					slog.Any("error", err),
				)
			} else if kicked {
				kickedAny = true
			}
		}
		_, _ = s.store.UnregisterCAS(ctx, sess.UserID, commonv1.Platform(sess.Platform), sess.DeviceID, sess.ConnID)
	}

	presenceOpsTotal.WithLabelValues("KickUserPlatform", "ok").Inc()
	return &presencev1.KickUserPlatformResponse{Kicked: kickedAny}, nil
}

func toProtoSession(sess store.Session) *presencev1.OnlineSession {
	return &presencev1.OnlineSession{
		UserId:      sess.UserID,
		DeviceId:    sess.DeviceID,
		Platform:    commonv1.Platform(sess.Platform),
		GatewayId:   sess.GatewayID,
		ConnId:      sess.ConnID,
		ConnectedAt: sess.ConnectedAt,
	}
}
