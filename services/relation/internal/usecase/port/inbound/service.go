package inbound

import (
	"context"
	"time"
)

// FriendRequestDTO is the inbound read/write representation of a friend request.
type FriendRequestDTO struct {
	RequestID  uint64
	FromUserID uint64
	ToUserID   uint64
	Message    string
	Status     string
	CreatedAt  time.Time
}

// FriendItemDTO represents a contact entry in ListFriends.
type FriendItemDTO struct {
	UserID    uint64
	Remark    string
	IsBlocked bool
	UpdatedAt time.Time
}

// CheckCanSendResult holds the single-chat send policy decision.
type CheckCanSendResult struct {
	Allowed bool
	Reason  string
}

type SendFriendRequestCommand struct {
	FromUserID uint64
	ToUserID   uint64
	Message    string
}

type DecideFriendRequestCommand struct {
	OperatorID uint64
	RequestID  uint64
	Accept     bool
}

type RemoveFriendCommand struct {
	UserID uint64
	PeerID uint64
}

type BlockUserCommand struct {
	UserID uint64
	PeerID uint64
}

type UnblockUserCommand struct {
	UserID uint64
	PeerID uint64
}

// RelationCommandUseCase defines all write operations for the Relationship bounded context.
type RelationCommandUseCase interface {
	SendFriendRequest(ctx context.Context, cmd SendFriendRequestCommand) (*FriendRequestDTO, error)
	DecideFriendRequest(ctx context.Context, cmd DecideFriendRequestCommand) (*FriendRequestDTO, error)
	RemoveFriend(ctx context.Context, cmd RemoveFriendCommand) error
	BlockUser(ctx context.Context, cmd BlockUserCommand) error
	UnblockUser(ctx context.Context, cmd UnblockUserCommand) error
}

// RelationQueryUseCase defines all read operations for the Relationship bounded context.
type RelationQueryUseCase interface {
	ListFriendRequests(ctx context.Context, userID uint64) ([]*FriendRequestDTO, error)
	ListFriends(ctx context.Context, userID uint64) ([]*FriendItemDTO, error)
	CheckCanSendSingle(ctx context.Context, senderID, recipientID uint64) (*CheckCanSendResult, error)
}
