package grpc

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	groupv1 "github.com/hxf/im-ddd/api/gen/go/group/v1"
	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/group/internal/domain/model"
	"github.com/hxf/im-ddd/services/group/internal/usecase/port/inbound"
)

// Server adapts gRPC GroupService requests to Group use cases.
type Server struct {
	groupv1.UnimplementedGroupServiceServer

	cmd   inbound.GroupCommandUseCase
	query inbound.GroupQueryUseCase
}

// NewServer constructs a GroupServiceServer adapter.
func NewServer(cmd inbound.GroupCommandUseCase, query inbound.GroupQueryUseCase) *Server {
	return &Server{
		cmd:   cmd,
		query: query,
	}
}

func (s *Server) CreateGroup(ctx context.Context, req *groupv1.CreateGroupRequest) (*groupv1.CreateGroupResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	dto, err := s.cmd.CreateGroup(ctx, inbound.CreateGroupCommand{
		OwnerID:   req.GetOwnerId(),
		Name:      req.GetName(),
		Avatar:    req.GetAvatar(),
		MemberIDs: req.GetMemberIds(),
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &groupv1.CreateGroupResponse{
		Group: toProtoGroupInfo(dto),
	}, nil
}

func (s *Server) GetGroup(ctx context.Context, req *groupv1.GetGroupRequest) (*groupv1.GetGroupResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	dto, err := s.query.GetGroup(ctx, req.GetGroupId())
	if err != nil {
		return nil, mapError(err)
	}
	return &groupv1.GetGroupResponse{
		Group: toProtoGroupInfo(dto),
	}, nil
}

func (s *Server) InviteMembers(ctx context.Context, req *groupv1.InviteMembersRequest) (*groupv1.InviteMembersResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	dto, err := s.cmd.InviteMembers(ctx, inbound.InviteMembersCommand{
		GroupID:    req.GetGroupId(),
		OperatorID: req.GetOperatorId(),
		MemberIDs:  req.GetMemberIds(),
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &groupv1.InviteMembersResponse{
		Group: toProtoGroupInfo(dto),
	}, nil
}

func (s *Server) KickMember(ctx context.Context, req *groupv1.KickMemberRequest) (*groupv1.KickMemberResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	if err := s.cmd.KickMember(ctx, inbound.KickMemberCommand{
		GroupID:      req.GetGroupId(),
		OperatorID:   req.GetOperatorId(),
		TargetUserID: req.GetTargetUserId(),
	}); err != nil {
		return nil, mapError(err)
	}
	return &groupv1.KickMemberResponse{Ok: true}, nil
}

func (s *Server) LeaveGroup(ctx context.Context, req *groupv1.LeaveGroupRequest) (*groupv1.LeaveGroupResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	if err := s.cmd.LeaveGroup(ctx, inbound.LeaveGroupCommand{
		GroupID: req.GetGroupId(),
		UserID:  req.GetUserId(),
	}); err != nil {
		return nil, mapError(err)
	}
	return &groupv1.LeaveGroupResponse{Ok: true}, nil
}

func (s *Server) MuteMember(ctx context.Context, req *groupv1.MuteMemberRequest) (*groupv1.MuteMemberResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	if err := s.cmd.MuteMember(ctx, inbound.MuteMemberCommand{
		GroupID:      req.GetGroupId(),
		OperatorID:   req.GetOperatorId(),
		TargetUserID: req.GetTargetUserId(),
		MutedUntilMs: req.GetMutedUntilMs(),
	}); err != nil {
		return nil, mapError(err)
	}
	return &groupv1.MuteMemberResponse{Ok: true}, nil
}

func (s *Server) SetMuteAll(ctx context.Context, req *groupv1.SetMuteAllRequest) (*groupv1.SetMuteAllResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	if err := s.cmd.SetMuteAll(ctx, inbound.SetMuteAllCommand{
		GroupID:    req.GetGroupId(),
		OperatorID: req.GetOperatorId(),
		MuteAll:    req.GetMuteAll(),
	}); err != nil {
		return nil, mapError(err)
	}
	return &groupv1.SetMuteAllResponse{Ok: true}, nil
}

func (s *Server) TransferOwner(ctx context.Context, req *groupv1.TransferOwnerRequest) (*groupv1.TransferOwnerResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	if err := s.cmd.TransferOwner(ctx, inbound.TransferOwnerCommand{
		GroupID:    req.GetGroupId(),
		OwnerID:    req.GetOwnerId(),
		NewOwnerID: req.GetNewOwnerId(),
	}); err != nil {
		return nil, mapError(err)
	}
	return &groupv1.TransferOwnerResponse{Ok: true}, nil
}

func (s *Server) CheckCanSendGroup(ctx context.Context, req *groupv1.CheckCanSendGroupRequest) (*groupv1.CheckCanSendGroupResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	res, err := s.query.CheckCanSendGroup(ctx, req.GetGroupId(), req.GetSenderId())
	if err != nil {
		return nil, mapError(err)
	}
	return &groupv1.CheckCanSendGroupResponse{
		Allowed:    res.Allowed,
		Reason:     res.Reason,
		FanoutMode: commonv1.FanoutMode(res.FanoutMode),
	}, nil
}

func (s *Server) ListMemberIDs(ctx context.Context, req *groupv1.ListMemberIDsRequest) (*groupv1.ListMemberIDsResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	res, err := s.query.ListMemberIDs(ctx, req.GetGroupId())
	if err != nil {
		return nil, mapError(err)
	}
	return &groupv1.ListMemberIDsResponse{
		MemberIds:  res.MemberIDs,
		FanoutMode: commonv1.FanoutMode(res.FanoutMode),
	}, nil
}

func (s *Server) ListGroupMembers(ctx context.Context, req *groupv1.ListGroupMembersRequest) (*groupv1.ListGroupMembersResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	members, err := s.query.ListGroupMembers(ctx, req.GetGroupId())
	if err != nil {
		return nil, mapError(err)
	}
	out := make([]*groupv1.GroupMemberInfo, 0, len(members))
	for _, m := range members {
		var mutedUntilMs int64
		if m.MutedUntil != nil {
			mutedUntilMs = m.MutedUntil.UTC().UnixMilli()
		}
		out = append(out, &groupv1.GroupMemberInfo{
			UserId:       m.UserID,
			Role:         commonv1.GroupRole(m.Role),
			MutedUntilMs: mutedUntilMs,
			JoinedAtMs:   m.JoinedAt.UTC().UnixMilli(),
		})
	}
	return &groupv1.ListGroupMembersResponse{Members: out}, nil
}

func (s *Server) ListUserGroups(ctx context.Context, req *groupv1.ListUserGroupsRequest) (*groupv1.ListUserGroupsResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	groups, err := s.query.ListUserGroups(ctx, req.GetUserId())
	if err != nil {
		return nil, mapError(err)
	}
	out := make([]*groupv1.GroupInfo, 0, len(groups))
	for _, g := range groups {
		out = append(out, toProtoGroupInfo(g))
	}
	return &groupv1.ListUserGroupsResponse{Groups: out}, nil
}

func (s *Server) GetMemberRole(ctx context.Context, req *groupv1.GetMemberRoleRequest) (*groupv1.GetMemberRoleResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	res, err := s.query.GetMemberRole(ctx, req.GetGroupId(), req.GetUserId())
	if err != nil {
		return nil, mapError(err)
	}
	return &groupv1.GetMemberRoleResponse{
		IsMember: res.IsMember,
		Role:     commonv1.GroupRole(res.Role),
	}, nil
}

func toProtoGroupInfo(dto *inbound.GroupInfoDTO) *groupv1.GroupInfo {
	if dto == nil {
		return nil
	}
	return &groupv1.GroupInfo{
		GroupId:     dto.GroupID,
		Name:        dto.Name,
		Avatar:      dto.Avatar,
		OwnerId:     dto.OwnerID,
		MemberCount: dto.MemberCount,
		MaxMembers:  dto.MaxMembers,
		FanoutMode:  commonv1.FanoutMode(dto.FanoutMode),
		MuteAll:     dto.MuteAll,
		Status:      dto.Status,
	}
}

func mapError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, model.ErrInvalidGroupID),
		errors.Is(err, model.ErrInvalidUserID),
		errors.Is(err, model.ErrInvalidGroupName),
		errors.Is(err, model.ErrInvalidGroupAvatar),
		errors.Is(err, model.ErrInvalidRole),
		errors.Is(err, model.ErrInvalidMemberCount),
		errors.Is(err, model.ErrInvalidTransferTarget):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, model.ErrGroupNotFound),
		errors.Is(err, model.ErrMemberNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, model.ErrPermissionDenied),
		errors.Is(err, model.ErrNotGroupOwner):
		return status.Error(codes.PermissionDenied, err.Error())
	case errors.Is(err, model.ErrGroupDismissed),
		errors.Is(err, model.ErrGroupMemberLimitExceeded),
		errors.Is(err, model.ErrOwnerCannotLeave):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, model.ErrOptimisticLockConflict):
		return status.Error(codes.Aborted, err.Error())
	}

	var de *ddd.DomainError
	if errors.As(err, &de) {
		return status.Error(codes.InvalidArgument, de.Error())
	}
	return status.Error(codes.Internal, err.Error())
}
