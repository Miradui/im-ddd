package outbound

import (
	"context"
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/conversation/internal/domain/model"
)

// AccessibleConversationRecord is a read projection for search permission filtering.
type AccessibleConversationRecord struct {
	ConversationID string
	MinVisibleSeq  uint64
}

// GroupMessageFanoutBatch holds parameters for batch upserting user_conversations
// for members of a WriteFanout group upon message arrival.
type GroupMessageFanoutBatch struct {
	MemberIDs      []uint64
	ConversationID string
	GroupID        uint64
	SenderID       uint64
	Seq            uint64
	MsgID          uint64
	Preview        string
	MsgAt          time.Time
	SyncVersion    uint64
	Now            time.Time
}

// GroupDirectory is the outbound ACL port querying group membership and fanout mode from group-svc.
type GroupDirectory interface {
	ListGroupMemberIDs(ctx context.Context, groupID uint64) ([]uint64, model.FanoutMode, error)
	CurrentGroupSnapshot(ctx context.Context, groupID uint64) ([]uint64, model.FanoutMode, error)
}

type GroupFanoutState struct {
	Mode    model.FanoutMode
	Version int64
	Created bool
}

// UserConversationRepository manages transactional persistence of UserConversation aggregates.
type UserConversationRepository interface {
	FindForUpdate(ctx context.Context, userID uint64, conversationID string) (*model.UserConversation, error)
	InitForUpdate(ctx context.Context, initial *model.UserConversation) (*model.UserConversation, error)
	Save(ctx context.Context, uc *model.UserConversation) error
	UpsertGroupTimelineMeta(ctx context.Context, conversationID string, seq uint64, msgID uint64, preview string, msgAt time.Time, now time.Time) error
	GetGroupTimelineMaxSeq(ctx context.Context, conversationID string) (uint64, error)
	BatchUpsertGroupMembersOnMessage(ctx context.Context, batch GroupMessageFanoutBatch) error
	InitGroupMemberConversations(ctx context.Context, memberIDs []uint64, conversationID string, groupID uint64, defaultMode model.FanoutMode, syncVersion uint64, now time.Time) error
	DeleteGroupMemberConversations(ctx context.Context, memberIDs []uint64, conversationID string) error
	LockGroupTimeline(ctx context.Context, conversationID string, initial model.FanoutMode) (GroupFanoutState, error)
	UpdateGroupFanoutMode(ctx context.Context, conversationID string, state GroupFanoutState, syncVersion uint64, now time.Time) error
	AdvanceGroupMembers(ctx context.Context, conversationID string, ids []uint64, version int64, active bool) ([]uint64, error)
	RecordGroupSelfRead(ctx context.Context, conversationID string, userID, seq uint64) error
	ProjectedGroupMembers(ctx context.Context, conversationID string) ([]uint64, error)
	// Both operations serialize on the same message until the current transaction ends.
	IsMessageRecalledForUpdate(ctx context.Context, conversationID string, msgID uint64) (bool, error)
	TryMarkMessageRecalled(ctx context.Context, conversationID string, msgID uint64) (inserted bool, err error)
	RefreshLastMsgPreviewOnRecall(ctx context.Context, conversationID string, recalledMsgID uint64, recallPreview string, syncVersion uint64, now time.Time) error
}

// ConversationQueryStore serves CQRS read queries directly from storage.
type ConversationQueryStore interface {
	SyncByUser(ctx context.Context, userID uint64, sinceVersion uint64, limit int) (items []*model.UserConversation, latestVersion uint64, hasMore bool, err error)
	GetMuteStatus(ctx context.Context, conversationID string, userIDs []uint64) (map[uint64]bool, error)
	ListAccessible(ctx context.Context, userID uint64) ([]AccessibleConversationRecord, error)
}

// ConsumedEventStore provides transactional consumer deduplication backed by consumed_events.
type ConsumedEventStore interface {
	TryMarkConsumed(ctx context.Context, eventID string, consumerGroup string) (inserted bool, err error)
}

// OutboxWriter persists domain events into outbox_events within the active transaction.
type OutboxWriter interface {
	SaveEvents(ctx context.Context, events []ddd.DomainEvent) error
}

// OutboxNotifier wakes up the background outbox relay worker after transaction commit.
type OutboxNotifier interface {
	Notify()
}

// MuteCache caches per-user muted conversation sets for fast offline push lookups.
type MuteCache interface {
	SetUserMute(ctx context.Context, userID uint64, conversationID string, muted bool) error
}

// TxManager coordinates PostgreSQL transactions via context propagation.
type TxManager interface {
	WithinTx(ctx context.Context, fn func(ctx context.Context) error) error
}
