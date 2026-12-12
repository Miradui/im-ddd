package grpc

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	relationv1 "github.com/hxf/im-ddd/api/gen/go/relation/v1"
	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/relation/internal/domain/model"
	"github.com/hxf/im-ddd/services/relation/internal/usecase/port/inbound"
)

// Server adapts gRPC RelationService requests to Relationship use cases.
type Server struct {
	relationv1.UnimplementedRelationServiceServer

	cmd   inbound.RelationCommandUseCase
	query inbound.RelationQueryUseCase
}

// NewServer constructs a RelationServiceServer adapter.
func NewServer(cmd inbound.RelationCommandUseCase, query inbound.RelationQueryUseCase) *Server {
	return &Server{
		cmd:   cmd,
		query: query,
	}
}

func (s *Server) SendFriendRequest(ctx context.Context, req *relationv1.SendFriendRequestRequest) (*relationv1.SendFriendRequestResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	dto, err := s.cmd.SendFriendRequest(ctx, inbound.SendFriendRequestCommand{
		FromUserID: req.GetFromUserId(),
		ToUserID:   req.GetToUserId(),
		Message:    req.GetMessage(),
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &relationv1.SendFriendRequestResponse{
		Request: toProtoFriendRequest(dto),
	}, nil
}

func (s *Server) DecideFriendRequest(ctx context.Context, req *relationv1.DecideFriendRequestRequest) (*relationv1.DecideFriendRequestResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	dto, err := s.cmd.DecideFriendRequest(ctx, inbound.DecideFriendRequestCommand{
		OperatorID: req.GetOperatorId(),
		RequestID:  req.GetRequestId(),
		Accept:     req.GetAccept(),
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &relationv1.DecideFriendRequestResponse{
		Request: toProtoFriendRequest(dto),
	}, nil
}

func (s *Server) ListFriendRequests(ctx context.Context, req *relationv1.ListFriendRequestsRequest) (*relationv1.ListFriendRequestsResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	items, err := s.query.ListFriendRequests(ctx, req.GetUserId())
	if err != nil {
		return nil, mapError(err)
	}
	out := make([]*relationv1.FriendRequestItem, 0, len(items))
	for _, item := range items {
		out = append(out, toProtoFriendRequest(item))
	}
	return &relationv1.ListFriendRequestsResponse{Requests: out}, nil
}

func (s *Server) ListFriends(ctx context.Context, req *relationv1.ListFriendsRequest) (*relationv1.ListFriendsResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	items, err := s.query.ListFriends(ctx, req.GetUserId())
	if err != nil {
		return nil, mapError(err)
	}
	out := make([]*relationv1.FriendItem, 0, len(items))
	for _, item := range items {
		out = append(out, &relationv1.FriendItem{
			UserId:    item.UserID,
			Remark:    item.Remark,
			IsBlocked: item.IsBlocked,
			UpdatedAt: item.UpdatedAt.UTC().Unix(),
		})
	}
	return &relationv1.ListFriendsResponse{Friends: out}, nil
}

func (s *Server) RemoveFriend(ctx context.Context, req *relationv1.RemoveFriendRequest) (*relationv1.RemoveFriendResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	if err := s.cmd.RemoveFriend(ctx, inbound.RemoveFriendCommand{
		UserID: req.GetUserId(),
		PeerID: req.GetPeerId(),
	}); err != nil {
		return nil, mapError(err)
	}
	return &relationv1.RemoveFriendResponse{Ok: true}, nil
}

func (s *Server) BlockUser(ctx context.Context, req *relationv1.BlockUserRequest) (*relationv1.BlockUserResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	if err := s.cmd.BlockUser(ctx, inbound.BlockUserCommand{
		UserID: req.GetUserId(),
		PeerID: req.GetPeerId(),
	}); err != nil {
		return nil, mapError(err)
	}
	return &relationv1.BlockUserResponse{Ok: true}, nil
}

func (s *Server) UnblockUser(ctx context.Context, req *relationv1.UnblockUserRequest) (*relationv1.UnblockUserResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	if err := s.cmd.UnblockUser(ctx, inbound.UnblockUserCommand{
		UserID: req.GetUserId(),
		PeerID: req.GetPeerId(),
	}); err != nil {
		return nil, mapError(err)
	}
	return &relationv1.UnblockUserResponse{Ok: true}, nil
}

func (s *Server) CheckCanSendSingle(ctx context.Context, req *relationv1.CheckCanSendSingleRequest) (*relationv1.CheckCanSendSingleResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	res, err := s.query.CheckCanSendSingle(ctx, req.GetSenderId(), req.GetRecipientId())
	if err != nil {
		return nil, mapError(err)
	}
	return &relationv1.CheckCanSendSingleResponse{
		Allowed: res.Allowed,
		Reason:  res.Reason,
	}, nil
}

func toProtoFriendRequest(dto *inbound.FriendRequestDTO) *relationv1.FriendRequestItem {
	if dto == nil {
		return nil
	}
	return &relationv1.FriendRequestItem{
		RequestId:  dto.RequestID,
		FromUserId: dto.FromUserID,
		ToUserId:   dto.ToUserID,
		Message:    dto.Message,
		Status:     dto.Status,
		CreatedAt:  dto.CreatedAt.UTC().Unix(),
	}
}

func mapError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, model.ErrInvalidUserID),
		errors.Is(err, model.ErrInvalidRequestID),
		errors.Is(err, model.ErrCannotAddSelf),
		errors.Is(err, model.ErrInvalidRequestMessage):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, model.ErrRequestNotFound),
		errors.Is(err, model.ErrRelationNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, model.ErrDuplicateFriendRequest),
		errors.Is(err, model.ErrAlreadyFriends):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, model.ErrRequestAlreadyDecided):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, model.ErrNotRequestRecipient),
		errors.Is(err, model.ErrBlockedByRecipient):
		return status.Error(codes.PermissionDenied, err.Error())
	}

	var de *ddd.DomainError
	if errors.As(err, &de) {
		return status.Error(codes.InvalidArgument, de.Error())
	}
	return status.Error(codes.Internal, err.Error())
}
