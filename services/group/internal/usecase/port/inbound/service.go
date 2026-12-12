package inbound

import (
	"context"
	"time"

	"github.com/hxf/im-ddd/services/group/internal/domain/model"
)

// GroupInfoDTO represents the external view of a Group aggregate.
type GroupInfoDTO struct {
	GroupID     uint64
	Name        string
	Avatar      string
	OwnerID     uint64
	MemberCount uint32
	MaxMembers  uint32
	FanoutMode  model.FanoutMode
	MuteAll     bool
	Status      string
}

// GroupMemberInfoDTO represents a member entry in ListGroupMembers.
type GroupMemberInfoDTO struct {
	UserID     uint64
	Role       model.GroupRole
	MutedUntil *time.Time
	JoinedAt   time.Time
}

// CheckCanSendGroupResult holds the group-chat send permission decision.
type CheckCanSendGroupResult struct {
	Allowed    bool
	Reason     string
	FanoutMode model.FanoutMode
}

// MemberIDsResult holds active member IDs and the group's fanout mode.
type MemberIDsResult struct {
	MemberIDs  []uint64
	FanoutMode model.FanoutMode
}

// MemberRoleResult holds whether a user is an active member and their role.
type MemberRoleResult struct {
	IsMember bool
	Role     model.GroupRole
}

type CreateGroupCommand struct {
	OwnerID   uint64
	Name      string
	Avatar    string
	MemberIDs []uint64
}

type InviteMembersCommand struct {
	GroupID    uint64
	OperatorID uint64
	MemberIDs  []uint64
}

type KickMemberCommand struct {
	GroupID      uint64
	OperatorID   uint64
	TargetUserID uint64
}

type LeaveGroupCommand struct {
	GroupID uint64
	UserID  uint64
}

type MuteMemberCommand struct {
	GroupID      uint64
	OperatorID   uint64
	TargetUserID uint64
	MutedUntilMs int64
}

type SetMuteAllCommand struct {
	GroupID    uint64
	OperatorID uint64
	MuteAll    bool
}

type TransferOwnerCommand struct {
	GroupID    uint64
	OwnerID    uint64
	NewOwnerID uint64
}

// GroupCommandUseCase defines write operations for the Group bounded context.
type GroupCommandUseCase interface {
	CreateGroup(ctx context.Context, cmd CreateGroupCommand) (*GroupInfoDTO, error)
	InviteMembers(ctx context.Context, cmd InviteMembersCommand) (*GroupInfoDTO, error)
	KickMember(ctx context.Context, cmd KickMemberCommand) error
	LeaveGroup(ctx context.Context, cmd LeaveGroupCommand) error
	MuteMember(ctx context.Context, cmd MuteMemberCommand) error
	SetMuteAll(ctx context.Context, cmd SetMuteAllCommand) error
	TransferOwner(ctx context.Context, cmd TransferOwnerCommand) error
}

// GroupQueryUseCase defines read operations for the Group bounded context.
type GroupQueryUseCase interface {
	GetGroup(ctx context.Context, groupID uint64) (*GroupInfoDTO, error)
	CheckCanSendGroup(ctx context.Context, groupID, senderID uint64) (*CheckCanSendGroupResult, error)
	ListMemberIDs(ctx context.Context, groupID uint64) (*MemberIDsResult, error)
	ListGroupMembers(ctx context.Context, groupID uint64) ([]*GroupMemberInfoDTO, error)
	ListUserGroups(ctx context.Context, userID uint64) ([]*GroupInfoDTO, error)
	GetMemberRole(ctx context.Context, groupID, userID uint64) (*MemberRoleResult, error)
}
