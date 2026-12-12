package grpc

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	conversationv1 "github.com/hxf/im-ddd/api/gen/go/conversation/v1"
	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/conversation/internal/domain/model"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/port/inbound"
)

// Server adapts gRPC ConversationService requests to Conversation usecases.
type Server struct {
	conversationv1.UnimplementedConversationServiceServer

	cmd   inbound.ConversationCommandUseCase
	query inbound.ConversationQueryUseCase
}

// NewServer constructs a ConversationServiceServer adapter.
func NewServer(cmd inbound.ConversationCommandUseCase, query inbound.ConversationQueryUseCase) *Server {
	return &Server{
		cmd:   cmd,
		query: query,
	}
}

func (s *Server) SyncConversations(ctx context.Context, req *conversationv1.SyncConversationsRequest) (*conversationv1.SyncConversationsResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	res, err := s.query.SyncConversations(ctx, inbound.SyncConversationsQuery{
		UserID:       req.GetUserId(),
		SinceVersion: req.GetSinceVersion(),
		Limit:        req.GetLimit(),
	})
	if err != nil {
		return nil, mapError(err)
	}

	items := make([]*conversationv1.ConversationItem, 0, len(res.Conversations))
	for _, c := range res.Conversations {
		items = append(items, toProtoConversation(c))
	}
	return &conversationv1.SyncConversationsResponse{
		Conversations: items,
		LatestVersion: res.LatestVersion,
		HasMore:       res.HasMore,
	}, nil
}

func (s *Server) MarkRead(ctx context.Context, req *conversationv1.MarkReadRequest) (*conversationv1.MarkReadResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	res, err := s.cmd.MarkRead(ctx, inbound.MarkReadCommand{
		UserID:         req.GetUserId(),
		ConversationID: req.GetConversationId(),
		ReadSeq:        req.GetReadSeq(),
		SourceDeviceID: req.GetSourceDeviceId(),
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &conversationv1.MarkReadResponse{
		ReadSeq:     res.ReadSeq,
		UnreadCount: res.UnreadCount,
	}, nil
}

func (s *Server) UpdateSettings(ctx context.Context, req *conversationv1.UpdateSettingsRequest) (*conversationv1.UpdateSettingsResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	dto, err := s.cmd.UpdateSettings(ctx, inbound.UpdateSettingsCommand{
		UserID:         req.GetUserId(),
		ConversationID: req.GetConversationId(),
		IsPinned:       req.IsPinned,
		IsMuted:        req.IsMuted,
		Draft:          req.Draft,
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &conversationv1.UpdateSettingsResponse{
		Conversation: toProtoConversation(dto),
	}, nil
}

func (s *Server) ClearHistory(ctx context.Context, req *conversationv1.ClearHistoryRequest) (*conversationv1.ClearHistoryResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	minVisible, err := s.cmd.ClearHistory(ctx, inbound.ClearHistoryCommand{
		UserID:         req.GetUserId(),
		ConversationID: req.GetConversationId(),
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &conversationv1.ClearHistoryResponse{
		MinVisibleSeq: minVisible,
	}, nil
}

func (s *Server) GetUserMuteStatus(ctx context.Context, req *conversationv1.GetUserMuteStatusRequest) (*conversationv1.GetUserMuteStatusResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	muted, err := s.query.GetUserMuteStatus(ctx, req.GetConversationId(), req.GetUserIds())
	if err != nil {
		return nil, mapError(err)
	}
	return &conversationv1.GetUserMuteStatusResponse{
		MutedByUser: muted,
	}, nil
}

func (s *Server) ListUserAccessibleConversations(ctx context.Context, req *conversationv1.ListUserAccessibleConversationsRequest) (*conversationv1.ListUserAccessibleConversationsResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	list, err := s.query.ListUserAccessibleConversations(ctx, req.GetUserId())
	if err != nil {
		return nil, mapError(err)
	}
	out := make([]*conversationv1.AccessibleConversation, 0, len(list))
	for _, item := range list {
		out = append(out, &conversationv1.AccessibleConversation{
			ConversationId: item.ConversationID,
			MinVisibleSeq:  item.MinVisibleSeq,
		})
	}
	return &conversationv1.ListUserAccessibleConversationsResponse{
		Conversations: out,
	}, nil
}

func toProtoConversation(c *inbound.ConversationDTO) *conversationv1.ConversationItem {
	if c == nil {
		return nil
	}
	return &conversationv1.ConversationItem{
		ConversationId: c.ConversationID,
		ConvType:       toProtoConvType(c.ConvType),
		FanoutMode:     toProtoFanoutMode(c.FanoutMode),
		PeerId:         c.PeerID,
		ReadSeq:        c.ReadSeq,
		MaxSeq:         c.MaxSeq,
		MinVisibleSeq:  c.MinVisibleSeq,
		UnreadCount:    c.UnreadCount,
		IsPinned:       c.IsPinned,
		IsMuted:        c.IsMuted,
		Draft:          c.Draft,
		LastMsgId:      c.LastMsgID,
		LastMsgPreview: c.LastMsgPreview,
		LastMsgAtMs:    c.LastMsgAtMs,
		SyncVersion:    c.SyncVersion,
	}
}

func toProtoConvType(t model.ConversationType) commonv1.ConversationType {
	switch t {
	case model.ConversationTypeSingle:
		return commonv1.ConversationType_CONVERSATION_TYPE_SINGLE
	case model.ConversationTypeGroup:
		return commonv1.ConversationType_CONVERSATION_TYPE_GROUP
	default:
		return commonv1.ConversationType_CONVERSATION_TYPE_UNSPECIFIED
	}
}

func toProtoFanoutMode(m model.FanoutMode) commonv1.FanoutMode {
	switch m {
	case model.FanoutModeWrite:
		return commonv1.FanoutMode_FANOUT_MODE_WRITE
	case model.FanoutModeRead:
		return commonv1.FanoutMode_FANOUT_MODE_READ
	default:
		return commonv1.FanoutMode_FANOUT_MODE_UNSPECIFIED
	}
}

func mapError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, model.ErrInvalidUserID),
		errors.Is(err, model.ErrInvalidConversationID),
		errors.Is(err, model.ErrInvalidConversationType),
		errors.Is(err, model.ErrInvalidSeq):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, model.ErrConversationNotFound):
		return status.Error(codes.NotFound, err.Error())
	}
	var de *ddd.DomainError
	if errors.As(err, &de) {
		return status.Error(codes.InvalidArgument, de.Error())
	}
	return status.Error(codes.Internal, err.Error())
}
