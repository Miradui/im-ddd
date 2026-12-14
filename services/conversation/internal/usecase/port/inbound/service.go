package inbound

import (
	"context"
	"time"

	"github.com/hxf/im-ddd/services/conversation/internal/domain/model"
)

// ConversationDTO represents a user's conversation state returned across usecase boundaries.
type ConversationDTO struct {
	ConversationID string
	ConvType       model.ConversationType
	FanoutMode     model.FanoutMode
	PeerID         uint64
	ReadSeq        uint64
	MaxSeq         uint64
	MinVisibleSeq  uint64
	UnreadCount    uint32
	IsPinned       bool
	IsMuted        bool
	Draft          string
	LastMsgID      uint64
	LastMsgPreview string
	LastMsgAtMs    int64
	SyncVersion    uint64
}

// HandleMessageAcceptedCommand represents an accepted message event consumed from Kafka.
type HandleMessageAcceptedCommand struct {
	EventID        string
	ConsumerGroup  string
	ConversationID string
	ConvType       model.ConversationType
	FanoutMode     model.FanoutMode
	SenderID       uint64
	TargetID       uint64
	MsgID          uint64
	Seq            uint64
	Preview        string
	SentAt         time.Time
}

// HandleMessageRecalledCommand represents a recalled message event consumed from Kafka.
type HandleMessageRecalledCommand struct {
	EventID        string
	ConsumerGroup  string
	ConversationID string
	ConvType       model.ConversationType
	TargetID       uint64
	MsgID          uint64
	Seq            uint64
	SenderID       uint64
	OperatorID     uint64
	RecalledAt     time.Time
}

// MarkReadCommand advances a user's read_seq for a conversation.
type MarkReadCommand struct {
	UserID         uint64
	ConversationID string
	ReadSeq        uint64
	SourceDeviceID string
}

// MarkReadResult returns the resulting read_seq and unread_count after MarkRead.
type MarkReadResult struct {
	ReadSeq     uint64
	UnreadCount uint32
}

// UpdateSettingsCommand updates pinned, muted, and/or draft attributes.
type UpdateSettingsCommand struct {
	UserID         uint64
	ConversationID string
	IsPinned       *bool
	IsMuted        *bool
	Draft          *string
}

// ClearHistoryCommand hides messages up to the current max_seq for the caller.
type ClearHistoryCommand struct {
	UserID         uint64
	ConversationID string
}

// HandleGroupMemberChangedCommand represents a group membership lifecycle event from im.group.events.
type HandleGroupMemberChangedCommand struct {
	GroupVersion  int64
	FanoutMode    model.FanoutMode
	EventID       string
	ConsumerGroup string
	GroupID       uint64
	Action        string // CREATED / JOINED / LEFT / KICKED / DISMISSED
	OperatorID    uint64
	MemberIDs     []uint64
	MemberCount   uint32
}

// HandleGroupScaleModeChangedCommand represents a WriteFanout <-> ReadFanout mode switch from im.group.events.
type HandleGroupScaleModeChangedCommand struct {
	GroupVersion  int64
	EventID       string
	ConsumerGroup string
	GroupID       uint64
	OldMode       model.FanoutMode
	NewMode       model.FanoutMode
	MemberCount   uint32
}

// SyncConversationsQuery fetches conversations changed since since_version.
type SyncConversationsQuery struct {
	UserID       uint64
	SinceVersion uint64
	Limit        uint32
}

// SyncConversationsResult carries incrementally synced conversations and cursor state.
type SyncConversationsResult struct {
	Conversations []*ConversationDTO
	LatestVersion uint64
	HasMore       bool
}

// AccessibleConversationDTO carries conversation authorization and visibility watermark for search.
type AccessibleConversationDTO struct {
	ConversationID string
	MinVisibleSeq  uint64
}

// ConversationCommandUseCase defines write-side entry points for Conversation & Sync.
type ConversationCommandUseCase interface {
	HandleMessageAccepted(ctx context.Context, cmd HandleMessageAcceptedCommand) error
	HandleMessageRecalled(ctx context.Context, cmd HandleMessageRecalledCommand) error
	HandleGroupMemberChanged(ctx context.Context, cmd HandleGroupMemberChangedCommand) error
	HandleGroupScaleModeChanged(ctx context.Context, cmd HandleGroupScaleModeChangedCommand) error
	MarkRead(ctx context.Context, cmd MarkReadCommand) (*MarkReadResult, error)
	UpdateSettings(ctx context.Context, cmd UpdateSettingsCommand) (*ConversationDTO, error)
	ClearHistory(ctx context.Context, cmd ClearHistoryCommand) (uint64, error)
}

// ConversationQueryUseCase defines CQRS read-side entry points for Conversation & Sync.
type ConversationQueryUseCase interface {
	SyncConversations(ctx context.Context, q SyncConversationsQuery) (*SyncConversationsResult, error)
	GetUserMuteStatus(ctx context.Context, conversationID string, userIDs []uint64) (map[uint64]bool, error)
	ListUserAccessibleConversations(ctx context.Context, userID uint64) ([]*AccessibleConversationDTO, error)
}
