package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	conversationv1 "github.com/hxf/im-ddd/api/gen/go/conversation/v1"
	groupv1 "github.com/hxf/im-ddd/api/gen/go/group/v1"
	identityv1 "github.com/hxf/im-ddd/api/gen/go/identity/v1"
	mediav1 "github.com/hxf/im-ddd/api/gen/go/media/v1"
	messagev1 "github.com/hxf/im-ddd/api/gen/go/message/v1"
	relationv1 "github.com/hxf/im-ddd/api/gen/go/relation/v1"
	searchv1 "github.com/hxf/im-ddd/api/gen/go/search/v1"
	"github.com/hxf/im-ddd/pkg/obs"
	"github.com/hxf/im-ddd/services/api-gateway/internal/auth"
	"github.com/hxf/im-ddd/services/api-gateway/internal/discovery"
)

const (
	maxRequestBodyBytes = 1 << 20 // 1 MiB
	defaultRPCTimeout   = 5 * time.Second
)

// Dependencies aggregates collaborators required by the REST API server.
type Dependencies struct {
	Identity     identityv1.IdentityServiceClient
	Message      messagev1.MessageServiceClient
	Conversation conversationv1.ConversationServiceClient
	Relation     relationv1.RelationServiceClient
	Group        groupv1.GroupServiceClient
	Media        mediav1.MediaServiceClient
	Search       searchv1.SearchServiceClient
	Auth         auth.TokenValidator
	Gateways     discovery.GatewayProvider
	Logger       *slog.Logger
}

// Server exposes the control-plane REST API over Go standard library net/http.ServeMux.
type Server struct {
	deps      Dependencies
	handler   http.Handler
	gatewayRR atomic.Uint64
}

// NewServer builds the HTTP handler with CORS, trace/logging, and JWT auth middleware.
func NewServer(deps Dependencies) *Server {
	if deps.Logger == nil {
		deps.Logger = slog.Default()
	}
	s := &Server{deps: deps}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealthz)

	// Public auth & discovery routes
	mux.HandleFunc("POST /api/v1/auth/register", s.handleRegister)
	mux.HandleFunc("POST /api/v1/auth/login", s.handleLogin)
	mux.HandleFunc("POST /api/v1/auth/refresh", s.handleRefresh)
	mux.HandleFunc("GET /api/v1/gateways", s.handleListGateways)

	// Authenticated routes
	mux.Handle("POST /api/v1/auth/logout", s.requireAuth(http.HandlerFunc(s.handleLogout)))
	mux.Handle("GET /api/v1/users/me", s.requireAuth(http.HandlerFunc(s.handleUsersMe)))
	mux.Handle("GET /api/v1/users/lookup", s.requireAuth(http.HandlerFunc(s.handleUserLookup)))
	mux.Handle("POST /api/v1/users/batch", s.requireAuth(http.HandlerFunc(s.handleUsersBatch)))
	mux.Handle("GET /api/v1/conversations/sync", s.requireAuth(http.HandlerFunc(s.handleSyncConversations)))
	mux.Handle("POST /api/v1/conversations/{conv_id}/read", s.requireAuth(http.HandlerFunc(s.handleMarkRead)))
	mux.Handle("PATCH /api/v1/conversations/{conv_id}/settings", s.requireAuth(http.HandlerFunc(s.handleUpdateConversationSettings)))
	mux.Handle("POST /api/v1/conversations/{conv_id}/clear", s.requireAuth(http.HandlerFunc(s.handleClearHistory)))
	mux.Handle("GET /api/v1/conversations/{conv_id}/messages", s.requireAuth(http.HandlerFunc(s.handleSyncMessages)))
	mux.Handle("POST /api/v1/messages/{msg_id}/recall", s.requireAuth(http.HandlerFunc(s.handleRecallMessage)))

	// Authenticated media & search routes (M3)
	mux.Handle("POST /api/v1/media/presign", s.requireAuth(http.HandlerFunc(s.handleMediaPresign)))
	mux.Handle("POST /api/v1/media/{media_id}/complete", s.requireAuth(http.HandlerFunc(s.handleMediaComplete)))
	mux.Handle("GET /api/v1/media/{media_id}/url", s.requireAuth(http.HandlerFunc(s.handleMediaDownloadURL)))
	mux.Handle("GET /api/v1/search/messages", s.requireAuth(http.HandlerFunc(s.handleSearchMessages)))

	// Authenticated friends & blocks routes
	mux.Handle("POST /api/v1/friends/requests", s.requireAuth(http.HandlerFunc(s.handleSendFriendRequest)))
	mux.Handle("POST /api/v1/friends/requests/{id}/decide", s.requireAuth(http.HandlerFunc(s.handleDecideFriendRequest)))
	mux.Handle("GET /api/v1/friends/requests", s.requireAuth(http.HandlerFunc(s.handleListFriendRequests)))
	mux.Handle("GET /api/v1/friends", s.requireAuth(http.HandlerFunc(s.handleListFriends)))
	mux.Handle("DELETE /api/v1/friends/{user_id}", s.requireAuth(http.HandlerFunc(s.handleRemoveFriend)))
	mux.Handle("POST /api/v1/blocks/{user_id}", s.requireAuth(http.HandlerFunc(s.handleBlockUser)))
	mux.Handle("DELETE /api/v1/blocks/{user_id}", s.requireAuth(http.HandlerFunc(s.handleUnblockUser)))

	// Authenticated group management routes
	mux.Handle("POST /api/v1/groups", s.requireAuth(http.HandlerFunc(s.handleCreateGroup)))
	mux.Handle("GET /api/v1/groups", s.requireAuth(http.HandlerFunc(s.handleListUserGroups)))
	mux.Handle("GET /api/v1/groups/{id}", s.requireAuth(http.HandlerFunc(s.handleGetGroup)))
	mux.Handle("GET /api/v1/groups/{id}/members", s.requireAuth(http.HandlerFunc(s.handleListGroupMembers)))
	mux.Handle("POST /api/v1/groups/{id}/members", s.requireAuth(http.HandlerFunc(s.handleInviteMembers)))
	mux.Handle("DELETE /api/v1/groups/{id}/members/{uid}", s.requireAuth(http.HandlerFunc(s.handleKickMember)))
	mux.Handle("POST /api/v1/groups/{id}/leave", s.requireAuth(http.HandlerFunc(s.handleLeaveGroup)))
	mux.Handle("POST /api/v1/groups/{id}/mute-member", s.requireAuth(http.HandlerFunc(s.handleMuteMember)))
	mux.Handle("PATCH /api/v1/groups/{id}/mute-all", s.requireAuth(http.HandlerFunc(s.handleSetMuteAll)))
	mux.Handle("POST /api/v1/groups/{id}/transfer-owner", s.requireAuth(http.HandlerFunc(s.handleTransferOwner)))

	s.handler = s.corsMiddleware(s.traceAndLogMiddleware(mux))
	return s
}

// Handler returns the root http.Handler.
func (s *Server) Handler() http.Handler {
	return s.handler
}

func (s *Server) corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if origin == "" {
			origin = "*"
		}
		w.Header().Set("Access-Control-Allow-Origin", origin)
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, X-Request-ID")
		w.Header().Set("Access-Control-Max-Age", "86400")
		if origin != "*" {
			w.Header().Set("Access-Control-Allow-Credentials", "true")
			w.Header().Add("Vary", "Origin")
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) traceAndLogMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		traceID := strings.TrimSpace(r.Header.Get("X-Request-ID"))
		if traceID == "" {
			traceID = uuid.NewString()
		}
		w.Header().Set("X-Request-ID", traceID)
		ctx := obs.WithTraceID(r.Context(), traceID)

		start := time.Now()
		rw := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rw, r.WithContext(ctx))

		s.deps.Logger.InfoContext(ctx, "http request",
			slog.String("method", r.Method),
			slog.String("path", r.URL.Path),
			slog.Int("status", rw.status),
			slog.Int64("duration_ms", time.Since(start).Milliseconds()),
		)
	})
}

func (s *Server) requireAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, ok := auth.ExtractBearerToken(r)
		if !ok {
			writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED", "missing or invalid Authorization Bearer token")
			return
		}
		if s.deps.Auth == nil {
			writeError(w, http.StatusServiceUnavailable, "AUTH_UNAVAILABLE", "authentication service not ready")
			return
		}
		claims, err := s.deps.Auth.VerifyAccessToken(r.Context(), token)
		if err != nil {
			writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED", err.Error())
			return
		}
		next.ServeHTTP(w, r.WithContext(auth.WithClaims(r.Context(), claims)))
	})
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleRegister(w http.ResponseWriter, r *http.Request) {
	var req RegisterReq
	if err := decodeJSONBody(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Identity.Register(ctx, &identityv1.RegisterRequest{
		Username: strings.TrimSpace(req.Username),
		Password: req.Password,
		Nickname: strings.TrimSpace(req.Nickname),
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, RegisterResp{
		Profile: ToUserProfileJSON(resp.GetProfile()),
	})
}

func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	var req LoginReq
	if err := decodeJSONBody(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}
	platform := commonv1.Platform(req.Platform)
	if platform == commonv1.Platform_PLATFORM_UNSPECIFIED {
		platform = commonv1.Platform_PLATFORM_WEB
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Identity.Login(ctx, &identityv1.LoginRequest{
		Username: strings.TrimSpace(req.Username),
		Password: req.Password,
		DeviceId: strings.TrimSpace(req.DeviceID),
		Platform: platform,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}

	endpoints := s.allocateWSEndpoints()

	writeJSON(w, http.StatusOK, LoginResp{
		Profile:         ToUserProfileJSON(resp.GetProfile()),
		AccessToken:     resp.GetAccessToken(),
		RefreshToken:    resp.GetRefreshToken(),
		AccessExpiresAt: resp.GetAccessExpiresAt(),
		WSEndpoints:     endpoints,
	})
}

func (s *Server) allocateWSEndpoints() []discovery.GatewayEndpoint {
	var endpoints []discovery.GatewayEndpoint
	if s.deps.Gateways != nil {
		endpoints = s.deps.Gateways.OnlineGateways()
	}
	if len(endpoints) == 0 {
		endpoints = discovery.DefaultWSEndpoints()
	}
	if len(endpoints) <= 1 {
		return endpoints
	}
	// Round-robin rotation: index 0 is the load-balanced primary gateway for this login,
	// while preserving all online nodes for client failover.
	offset := int((s.gatewayRR.Add(1) - 1) % uint64(len(endpoints)))
	if offset == 0 {
		return endpoints
	}
	rotated := make([]discovery.GatewayEndpoint, len(endpoints))
	copy(rotated, endpoints[offset:])
	copy(rotated[len(endpoints)-offset:], endpoints[:offset])
	return rotated
}

func (s *Server) handleRefresh(w http.ResponseWriter, r *http.Request) {
	var req RefreshReq
	if err := decodeJSONBody(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}
	platform := commonv1.Platform(req.Platform)
	if platform == commonv1.Platform_PLATFORM_UNSPECIFIED {
		platform = commonv1.Platform_PLATFORM_WEB
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Identity.RefreshToken(ctx, &identityv1.RefreshTokenRequest{
		RefreshToken: strings.TrimSpace(req.RefreshToken),
		DeviceId:     strings.TrimSpace(req.DeviceID),
		Platform:     platform,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, RefreshResp{
		AccessToken:     resp.GetAccessToken(),
		RefreshToken:    resp.GetRefreshToken(),
		AccessExpiresAt: resp.GetAccessExpiresAt(),
	})
}

func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request) {
	claims, _ := auth.ClaimsFromContext(r.Context())

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Identity.Logout(ctx, &identityv1.LogoutRequest{
		UserId:   claims.UserID,
		DeviceId: claims.DeviceID,
		Platform: parsePlatform(claims.Platform),
		Jti:      claims.JTI,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": resp.GetOk()})
}

func (s *Server) handleUsersMe(w http.ResponseWriter, r *http.Request) {
	claims, _ := auth.ClaimsFromContext(r.Context())

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Identity.GetUsersProfile(ctx, &identityv1.GetUsersProfileRequest{
		UserIds: []uint64{claims.UserID},
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	if len(resp.GetProfiles()) == 0 {
		writeError(w, http.StatusNotFound, "NOT_FOUND", "user profile not found")
		return
	}
	writeJSON(w, http.StatusOK, ProfileResp{
		Profile: ToUserProfileJSON(resp.GetProfiles()[0]),
	})
}

func (s *Server) handleUserLookup(w http.ResponseWriter, r *http.Request) {
	username := strings.TrimSpace(r.URL.Query().Get("username"))
	if username == "" {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "username query parameter is required")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Identity.FindUserByUsername(ctx, &identityv1.FindUserByUsernameRequest{
		Username: username,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ProfileResp{
		Profile: ToUserProfileJSON(resp.GetProfile()),
	})
}

func (s *Server) handleUsersBatch(w http.ResponseWriter, r *http.Request) {
	var req BatchUsersReq
	if err := decodeJSONBody(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}

	ids := make([]uint64, 0, len(req.UserIDs))
	for _, id := range req.UserIDs {
		if id > 0 {
			ids = append(ids, uint64(id))
		}
	}
	if len(ids) == 0 {
		writeJSON(w, http.StatusOK, BatchUsersResp{Profiles: []*UserProfileJSON{}})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Identity.GetUsersProfile(ctx, &identityv1.GetUsersProfileRequest{
		UserIds: ids,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}

	profiles := make([]*UserProfileJSON, 0, len(resp.GetProfiles()))
	for _, p := range resp.GetProfiles() {
		profiles = append(profiles, ToUserProfileJSON(p))
	}
	writeJSON(w, http.StatusOK, BatchUsersResp{Profiles: profiles})
}

func (s *Server) handleSyncConversations(w http.ResponseWriter, r *http.Request) {
	claims, _ := auth.ClaimsFromContext(r.Context())

	sinceVer, err := parseUintQuery(r, "since_ver", 0)
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid since_ver")
		return
	}
	limit64, err := parseUintQuery(r, "limit", 50)
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid limit")
		return
	}
	if limit64 == 0 {
		limit64 = 50
	}
	if limit64 > 200 {
		limit64 = 200
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Conversation.SyncConversations(ctx, &conversationv1.SyncConversationsRequest{
		UserId:       claims.UserID,
		SinceVersion: sinceVer,
		Limit:        uint32(limit64),
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}

	items := make([]*ConversationJSON, 0, len(resp.GetConversations()))
	for _, c := range resp.GetConversations() {
		items = append(items, ToConversationJSON(c))
	}
	writeJSON(w, http.StatusOK, SyncConversationsResp{
		Conversations: items,
		LatestVersion: resp.GetLatestVersion(),
		HasMore:       resp.GetHasMore(),
	})
}

func (s *Server) handleMarkRead(w http.ResponseWriter, r *http.Request) {
	claims, _ := auth.ClaimsFromContext(r.Context())
	convID := strings.TrimSpace(r.PathValue("conv_id"))
	if convID == "" {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "conv_id is required")
		return
	}

	var req MarkReadReq
	if err := decodeJSONBody(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}
	deviceID := strings.TrimSpace(req.DeviceID)
	if deviceID == "" {
		deviceID = claims.DeviceID
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Conversation.MarkRead(ctx, &conversationv1.MarkReadRequest{
		UserId:         claims.UserID,
		ConversationId: convID,
		ReadSeq:        req.ReadSeq,
		SourceDeviceId: deviceID,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, MarkReadResp{
		ReadSeq:     resp.GetReadSeq(),
		UnreadCount: resp.GetUnreadCount(),
	})
}

func (s *Server) handleSyncMessages(w http.ResponseWriter, r *http.Request) {
	claims, _ := auth.ClaimsFromContext(r.Context())
	convID := strings.TrimSpace(r.PathValue("conv_id"))
	if convID == "" {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "conv_id is required")
		return
	}

	fromSeq, err := parseUintQuery(r, "from_seq", 1)
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid from_seq")
		return
	}
	toSeq, err := parseUintQuery(r, "to_seq", 0)
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid to_seq")
		return
	}
	limit64, err := parseUintQuery(r, "limit", 50)
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid limit")
		return
	}
	if limit64 == 0 {
		limit64 = 50
	}
	if limit64 > 200 {
		limit64 = 200
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Message.SyncMessagesByRange(ctx, &messagev1.SyncMessagesByRangeRequest{
		UserId:         claims.UserID,
		ConversationId: convID,
		FromSeq:        fromSeq,
		ToSeq:          toSeq,
		Limit:          uint32(limit64),
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}

	messages := make([]*MessageJSON, 0, len(resp.GetMessages()))
	for _, m := range resp.GetMessages() {
		messages = append(messages, ToMessageJSON(m))
	}
	writeJSON(w, http.StatusOK, SyncMessagesResp{
		Messages: messages,
		HasMore:  resp.GetHasMore(),
	})
}

func (s *Server) handleListGateways(w http.ResponseWriter, _ *http.Request) {
	var gateways []discovery.GatewayEndpoint
	if s.deps.Gateways != nil {
		gateways = s.deps.Gateways.OnlineGateways()
	}
	if gateways == nil {
		gateways = []discovery.GatewayEndpoint{}
	}
	writeJSON(w, http.StatusOK, GatewaysResp{Gateways: gateways})
}

// --- Friends & Blocks handlers ---

func (s *Server) handleSendFriendRequest(w http.ResponseWriter, r *http.Request) {
	if s.deps.Relation == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "relation service unavailable")
		return
	}
	claims, _ := auth.ClaimsFromContext(r.Context())

	var req SendFriendRequestReq
	if err := decodeJSONBody(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}
	if req.ToUserID == 0 {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "to_user_id is required")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Relation.SendFriendRequest(ctx, &relationv1.SendFriendRequestRequest{
		FromUserId: claims.UserID,
		ToUserId:   uint64(req.ToUserID),
		Message:    strings.TrimSpace(req.Message),
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, FriendRequestResp{
		Request: ToFriendRequestJSON(resp.GetRequest()),
	})
}

func (s *Server) handleDecideFriendRequest(w http.ResponseWriter, r *http.Request) {
	if s.deps.Relation == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "relation service unavailable")
		return
	}
	claims, _ := auth.ClaimsFromContext(r.Context())

	reqID, err := parseUintPathParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid request id")
		return
	}

	var req DecideFriendRequestReq
	if err := decodeJSONBody(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Relation.DecideFriendRequest(ctx, &relationv1.DecideFriendRequestRequest{
		OperatorId: claims.UserID,
		RequestId:  reqID,
		Accept:     req.Accept,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, FriendRequestResp{
		Request: ToFriendRequestJSON(resp.GetRequest()),
	})
}

func (s *Server) handleListFriendRequests(w http.ResponseWriter, r *http.Request) {
	if s.deps.Relation == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "relation service unavailable")
		return
	}
	claims, _ := auth.ClaimsFromContext(r.Context())

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Relation.ListFriendRequests(ctx, &relationv1.ListFriendRequestsRequest{
		UserId: claims.UserID,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}

	items := make([]*FriendRequestJSON, 0, len(resp.GetRequests()))
	for _, item := range resp.GetRequests() {
		items = append(items, ToFriendRequestJSON(item))
	}
	writeJSON(w, http.StatusOK, ListFriendRequestsResp{Requests: items})
}

func (s *Server) handleListFriends(w http.ResponseWriter, r *http.Request) {
	if s.deps.Relation == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "relation service unavailable")
		return
	}
	claims, _ := auth.ClaimsFromContext(r.Context())

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Relation.ListFriends(ctx, &relationv1.ListFriendsRequest{
		UserId: claims.UserID,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}

	items := make([]*FriendItemJSON, 0, len(resp.GetFriends()))
	for _, item := range resp.GetFriends() {
		items = append(items, ToFriendItemJSON(item))
	}
	writeJSON(w, http.StatusOK, ListFriendsResp{Friends: items})
}

func (s *Server) handleRemoveFriend(w http.ResponseWriter, r *http.Request) {
	if s.deps.Relation == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "relation service unavailable")
		return
	}
	claims, _ := auth.ClaimsFromContext(r.Context())

	peerID, err := parseUintPathParam(r, "user_id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid user_id")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Relation.RemoveFriend(ctx, &relationv1.RemoveFriendRequest{
		UserId: claims.UserID,
		PeerId: peerID,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": resp.GetOk()})
}

func (s *Server) handleBlockUser(w http.ResponseWriter, r *http.Request) {
	if s.deps.Relation == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "relation service unavailable")
		return
	}
	claims, _ := auth.ClaimsFromContext(r.Context())

	peerID, err := parseUintPathParam(r, "user_id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid user_id")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Relation.BlockUser(ctx, &relationv1.BlockUserRequest{
		UserId: claims.UserID,
		PeerId: peerID,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": resp.GetOk()})
}

func (s *Server) handleUnblockUser(w http.ResponseWriter, r *http.Request) {
	if s.deps.Relation == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "relation service unavailable")
		return
	}
	claims, _ := auth.ClaimsFromContext(r.Context())

	peerID, err := parseUintPathParam(r, "user_id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid user_id")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Relation.UnblockUser(ctx, &relationv1.UnblockUserRequest{
		UserId: claims.UserID,
		PeerId: peerID,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": resp.GetOk()})
}

// --- Group management handlers ---

func (s *Server) handleCreateGroup(w http.ResponseWriter, r *http.Request) {
	if s.deps.Group == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "group service unavailable")
		return
	}
	claims, _ := auth.ClaimsFromContext(r.Context())

	var req CreateGroupReq
	if err := decodeJSONBody(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}

	memberIDs := toUint64Slice(req.MemberIDs)
	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Group.CreateGroup(ctx, &groupv1.CreateGroupRequest{
		OwnerId:   claims.UserID,
		Name:      strings.TrimSpace(req.Name),
		Avatar:    strings.TrimSpace(req.Avatar),
		MemberIds: memberIDs,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, GroupResp{
		Group: ToGroupInfoJSON(resp.GetGroup()),
	})
}

func (s *Server) handleListUserGroups(w http.ResponseWriter, r *http.Request) {
	if s.deps.Group == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "group service unavailable")
		return
	}
	claims, _ := auth.ClaimsFromContext(r.Context())

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Group.ListUserGroups(ctx, &groupv1.ListUserGroupsRequest{
		UserId: claims.UserID,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}

	groups := make([]*GroupInfoJSON, 0, len(resp.GetGroups()))
	for _, g := range resp.GetGroups() {
		groups = append(groups, ToGroupInfoJSON(g))
	}
	writeJSON(w, http.StatusOK, ListGroupsResp{Groups: groups})
}

func (s *Server) handleGetGroup(w http.ResponseWriter, r *http.Request) {
	if s.deps.Group == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "group service unavailable")
		return
	}

	groupID, err := parseUintPathParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid group id")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Group.GetGroup(ctx, &groupv1.GetGroupRequest{
		GroupId: groupID,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, GroupResp{
		Group: ToGroupInfoJSON(resp.GetGroup()),
	})
}

func (s *Server) handleListGroupMembers(w http.ResponseWriter, r *http.Request) {
	if s.deps.Group == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "group service unavailable")
		return
	}

	groupID, err := parseUintPathParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid group id")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Group.ListGroupMembers(ctx, &groupv1.ListGroupMembersRequest{
		GroupId: groupID,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}

	members := make([]*GroupMemberJSON, 0, len(resp.GetMembers()))
	for _, m := range resp.GetMembers() {
		members = append(members, ToGroupMemberJSON(m))
	}
	writeJSON(w, http.StatusOK, ListGroupMembersResp{Members: members})
}

func (s *Server) handleInviteMembers(w http.ResponseWriter, r *http.Request) {
	if s.deps.Group == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "group service unavailable")
		return
	}
	claims, _ := auth.ClaimsFromContext(r.Context())

	groupID, err := parseUintPathParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid group id")
		return
	}

	var req InviteMembersReq
	if err := decodeJSONBody(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Group.InviteMembers(ctx, &groupv1.InviteMembersRequest{
		GroupId:    groupID,
		OperatorId: claims.UserID,
		MemberIds:  toUint64Slice(req.MemberIDs),
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, GroupResp{
		Group: ToGroupInfoJSON(resp.GetGroup()),
	})
}

func (s *Server) handleKickMember(w http.ResponseWriter, r *http.Request) {
	if s.deps.Group == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "group service unavailable")
		return
	}
	claims, _ := auth.ClaimsFromContext(r.Context())

	groupID, err := parseUintPathParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid group id")
		return
	}
	targetUID, err := parseUintPathParam(r, "uid")
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid uid")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Group.KickMember(ctx, &groupv1.KickMemberRequest{
		GroupId:      groupID,
		OperatorId:   claims.UserID,
		TargetUserId: targetUID,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": resp.GetOk()})
}

func (s *Server) handleLeaveGroup(w http.ResponseWriter, r *http.Request) {
	if s.deps.Group == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "group service unavailable")
		return
	}
	claims, _ := auth.ClaimsFromContext(r.Context())

	groupID, err := parseUintPathParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid group id")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Group.LeaveGroup(ctx, &groupv1.LeaveGroupRequest{
		GroupId: groupID,
		UserId:  claims.UserID,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": resp.GetOk()})
}

func (s *Server) handleMuteMember(w http.ResponseWriter, r *http.Request) {
	if s.deps.Group == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "group service unavailable")
		return
	}
	claims, _ := auth.ClaimsFromContext(r.Context())

	groupID, err := parseUintPathParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid group id")
		return
	}

	var req MuteMemberReq
	if err := decodeJSONBody(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}
	if req.TargetUserID == 0 {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "target_user_id is required")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Group.MuteMember(ctx, &groupv1.MuteMemberRequest{
		GroupId:      groupID,
		OperatorId:   claims.UserID,
		TargetUserId: uint64(req.TargetUserID),
		MutedUntilMs: req.MutedUntilMs,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": resp.GetOk()})
}

func (s *Server) handleSetMuteAll(w http.ResponseWriter, r *http.Request) {
	if s.deps.Group == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "group service unavailable")
		return
	}
	claims, _ := auth.ClaimsFromContext(r.Context())

	groupID, err := parseUintPathParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid group id")
		return
	}

	var req SetMuteAllReq
	if err := decodeJSONBody(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Group.SetMuteAll(ctx, &groupv1.SetMuteAllRequest{
		GroupId:    groupID,
		OperatorId: claims.UserID,
		MuteAll:    req.MuteAll,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": resp.GetOk()})
}

func (s *Server) handleTransferOwner(w http.ResponseWriter, r *http.Request) {
	if s.deps.Group == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "group service unavailable")
		return
	}
	claims, _ := auth.ClaimsFromContext(r.Context())

	groupID, err := parseUintPathParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid group id")
		return
	}

	var req TransferOwnerReq
	if err := decodeJSONBody(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}
	if req.NewOwnerID == 0 {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "new_owner_id is required")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Group.TransferOwner(ctx, &groupv1.TransferOwnerRequest{
		GroupId:    groupID,
		OwnerId:    claims.UserID,
		NewOwnerId: uint64(req.NewOwnerID),
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": resp.GetOk()})
}

// --- M3 handlers: Recall, Media, Search, Conversation Settings & Clear ---

func (s *Server) handleRecallMessage(w http.ResponseWriter, r *http.Request) {
	if s.deps.Message == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "message service unavailable")
		return
	}
	claims, _ := auth.ClaimsFromContext(r.Context())

	msgID, err := parseUintPathParam(r, "msg_id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid msg_id")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Message.RecallMessage(ctx, &messagev1.RecallMessageRequest{
		OperatorId: claims.UserID,
		MsgId:      msgID,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, RecallMessageResp{
		OK:           resp.GetOk(),
		RecalledAtMs: resp.GetRecalledAtMs(),
	})
}

func (s *Server) handleMediaPresign(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "media service unavailable")
		return
	}
	claims, _ := auth.ClaimsFromContext(r.Context())

	var req PresignMediaReq
	if err := decodeJSONBody(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Media.CreatePresignedUpload(ctx, &mediav1.CreatePresignedUploadRequest{
		UploaderId: claims.UserID,
		Kind:       strings.TrimSpace(req.Kind),
		FileName:   strings.TrimSpace(req.FileName),
		MimeType:   strings.TrimSpace(req.MimeType),
		SizeBytes:  req.SizeBytes,
		Sha256:     strings.TrimSpace(req.SHA256),
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, PresignMediaResp{
		MediaID:     resp.GetMediaId(),
		InstantHit:  resp.GetInstantHit(),
		UploadURL:   resp.GetUploadUrl(),
		ExpiresAtMs: resp.GetExpiresAtMs(),
	})
}

func (s *Server) handleMediaComplete(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "media service unavailable")
		return
	}
	claims, _ := auth.ClaimsFromContext(r.Context())

	mediaID := strings.TrimSpace(r.PathValue("media_id"))
	if mediaID == "" {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "media_id is required")
		return
	}

	var req CompleteMediaReq
	if err := decodeOptionalJSONBody(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Media.CompleteUpload(ctx, &mediav1.CompleteUploadRequest{
		UploaderId: claims.UserID,
		MediaId:    mediaID,
		MetaJson:   extractRawJSONBytes(req.MetaJSON),
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": resp.GetOk()})
}

func (s *Server) handleMediaDownloadURL(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "media service unavailable")
		return
	}
	claims, _ := auth.ClaimsFromContext(r.Context())

	mediaID := strings.TrimSpace(r.PathValue("media_id"))
	if mediaID == "" {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "media_id is required")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Media.GetDownloadURL(ctx, &mediav1.GetDownloadURLRequest{
		UserId:  claims.UserID,
		MediaId: mediaID,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, MediaDownloadURLResp{
		DownloadURL: resp.GetDownloadUrl(),
		ExpiresAtMs: resp.GetExpiresAtMs(),
	})
}

func (s *Server) handleSearchMessages(w http.ResponseWriter, r *http.Request) {
	if s.deps.Search == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "search service unavailable")
		return
	}
	claims, _ := auth.ClaimsFromContext(r.Context())

	q := strings.TrimSpace(r.URL.Query().Get("q"))
	if q == "" {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "q query parameter is required")
		return
	}
	convID := strings.TrimSpace(r.URL.Query().Get("conv_id"))
	limit64, err := parseUintQuery(r, "limit", 20)
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid limit")
		return
	}
	if limit64 == 0 {
		limit64 = 20
	}
	if limit64 > 100 {
		limit64 = 100
	}
	cursor := strings.TrimSpace(r.URL.Query().Get("cursor"))

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Search.SearchMessages(ctx, &searchv1.SearchMessagesRequest{
		UserId:         claims.UserID,
		ConversationId: convID,
		Query:          q,
		Limit:          uint32(limit64),
		Cursor:         cursor,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}

	hits := make([]*SearchHitJSON, 0, len(resp.GetHits()))
	for _, h := range resp.GetHits() {
		hits = append(hits, &SearchHitJSON{
			Message:   ToMessageJSON(h.GetMessage()),
			Highlight: h.GetHighlight(),
		})
	}
	writeJSON(w, http.StatusOK, SearchMessagesResp{
		Hits:       hits,
		NextCursor: resp.GetNextCursor(),
	})
}

func (s *Server) handleUpdateConversationSettings(w http.ResponseWriter, r *http.Request) {
	if s.deps.Conversation == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "conversation service unavailable")
		return
	}
	claims, _ := auth.ClaimsFromContext(r.Context())

	convID := strings.TrimSpace(r.PathValue("conv_id"))
	if convID == "" {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "conv_id is required")
		return
	}

	var req UpdateConversationSettingsReq
	if err := decodeJSONBody(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error())
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Conversation.UpdateSettings(ctx, &conversationv1.UpdateSettingsRequest{
		UserId:         claims.UserID,
		ConversationId: convID,
		IsPinned:       req.IsPinned,
		IsMuted:        req.IsMuted,
		Draft:          req.Draft,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, UpdateConversationSettingsResp{
		Conversation: ToConversationJSON(resp.GetConversation()),
	})
}

func (s *Server) handleClearHistory(w http.ResponseWriter, r *http.Request) {
	if s.deps.Conversation == nil {
		writeError(w, http.StatusServiceUnavailable, "UNAVAILABLE", "conversation service unavailable")
		return
	}
	claims, _ := auth.ClaimsFromContext(r.Context())

	convID := strings.TrimSpace(r.PathValue("conv_id"))
	if convID == "" {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "conv_id is required")
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), defaultRPCTimeout)
	defer cancel()

	resp, err := s.deps.Conversation.ClearHistory(ctx, &conversationv1.ClearHistoryRequest{
		UserId:         claims.UserID,
		ConversationId: convID,
	})
	if err != nil {
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ClearHistoryResp{
		MinVisibleSeq: resp.GetMinVisibleSeq(),
	})
}

func decodeOptionalJSONBody(r *http.Request, dst any) error {
	if r.Body == nil {
		return nil
	}
	defer func() { _ = r.Body.Close() }()
	limited := io.LimitReader(r.Body, maxRequestBodyBytes)
	dec := json.NewDecoder(limited)
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) {
			return nil
		}
		return err
	}
	return nil
}

func extractRawJSONBytes(raw json.RawMessage) []byte {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err == nil {
			s = strings.TrimSpace(s)
			if s == "" {
				return nil
			}
			return []byte(s)
		}
	}
	return trimmed
}

func parseUintPathParam(r *http.Request, key string) (uint64, error) {
	raw := strings.TrimSpace(r.PathValue(key))
	if raw == "" {
		return 0, errors.New("missing path parameter")
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || v == 0 {
		return 0, errors.New("invalid uint64 path parameter")
	}
	return v, nil
}

func toUint64Slice(in []Uint64String) []uint64 {
	out := make([]uint64, 0, len(in))
	for _, id := range in {
		if id > 0 {
			out = append(out, uint64(id))
		}
	}
	return out
}

func decodeJSONBody(r *http.Request, dst any) error {
	defer func() { _ = r.Body.Close() }()
	limited := io.LimitReader(r.Body, maxRequestBodyBytes)
	dec := json.NewDecoder(limited)
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) {
			return errors.New("empty request body")
		}
		return err
	}
	return nil
}

func parseUintQuery(r *http.Request, key string, def uint64) (uint64, error) {
	raw := strings.TrimSpace(r.URL.Query().Get(key))
	if raw == "" {
		return def, nil
	}
	return strconv.ParseUint(raw, 10, 64)
}

func writeJSON(w http.ResponseWriter, statusCode int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, statusCode int, code, msg string) {
	writeJSON(w, statusCode, map[string]string{
		"code":  code,
		"error": msg,
	})
}

func writeGRPCError(w http.ResponseWriter, err error) {
	st, ok := status.FromError(err)
	if !ok {
		if errors.Is(err, context.DeadlineExceeded) {
			writeError(w, http.StatusGatewayTimeout, "DEADLINE_EXCEEDED", "upstream timeout")
			return
		}
		writeError(w, http.StatusInternalServerError, "INTERNAL", err.Error())
		return
	}
	httpStatus := http.StatusInternalServerError
	switch st.Code() {
	case codes.InvalidArgument:
		httpStatus = http.StatusBadRequest
	case codes.Unauthenticated:
		httpStatus = http.StatusUnauthorized
	case codes.PermissionDenied:
		httpStatus = http.StatusForbidden
	case codes.NotFound:
		httpStatus = http.StatusNotFound
	case codes.AlreadyExists, codes.Aborted:
		httpStatus = http.StatusConflict
	case codes.FailedPrecondition:
		httpStatus = http.StatusPreconditionFailed
	case codes.ResourceExhausted:
		httpStatus = http.StatusTooManyRequests
	case codes.DeadlineExceeded:
		httpStatus = http.StatusGatewayTimeout
	case codes.Unavailable:
		httpStatus = http.StatusServiceUnavailable
	}
	writeError(w, httpStatus, st.Code().String(), st.Message())
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}
