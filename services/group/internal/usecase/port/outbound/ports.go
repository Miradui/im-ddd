package outbound

import (
	"context"
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/group/internal/domain/model"
)

// GroupMetaCacheEntry mirrors the Redis hash im:group:meta:{gid}.
type GroupMetaCacheEntry struct {
	FanoutMode model.FanoutMode
	MuteAll    bool
	Status     model.GroupStatus
}

// GroupMemberRecord is a lightweight read model for ListGroupMembers.
type GroupMemberRecord struct {
	UserID     uint64
	Role       model.GroupRole
	MutedUntil *time.Time
	JoinedAt   time.Time
}

// GroupRepository persists and loads Group aggregates with optimistic locking.
type GroupRepository interface {
	Create(ctx context.Context, group *model.Group) error
	FindByID(ctx context.Context, groupID uint64) (*model.Group, error)
	UpdateWithOptimisticLock(ctx context.Context, group *model.Group) error
}

// GroupMemberRepository persists and loads GroupMember aggregates.
type GroupMemberRepository interface {
	BatchUpsert(ctx context.Context, members []*model.GroupMember) error
	Find(ctx context.Context, groupID, userID uint64) (*model.GroupMember, error)
	FindByGroupAndUsers(ctx context.Context, groupID uint64, userIDs []uint64) ([]*model.GroupMember, error)
	Update(ctx context.Context, member *model.GroupMember) error
}

// GroupQueryStore serves CQRS read queries for group memberships and user group lists.
type GroupQueryStore interface {
	ListActiveMemberIDs(ctx context.Context, groupID uint64) ([]uint64, error)
	ListActiveMembers(ctx context.Context, groupID uint64) ([]*GroupMemberRecord, error)
	ListUserGroups(ctx context.Context, userID uint64) ([]*model.Group, error)
}

// GroupCache maintains Redis hot caches im:group:members:{gid} and im:group:meta:{gid}.
type GroupCache interface {
	GetMembers(ctx context.Context, groupID uint64) ([]uint64, bool, error)
	SetMembers(ctx context.Context, groupID uint64, memberIDs []uint64) error
	InvalidateMembers(ctx context.Context, groupID uint64) error

	GetMeta(ctx context.Context, groupID uint64) (*GroupMetaCacheEntry, bool, error)
	SetMeta(ctx context.Context, groupID uint64, meta GroupMetaCacheEntry) error
	InvalidateMeta(ctx context.Context, groupID uint64) error
}

// OutboxWriter writes serialized domain events into PostgreSQL outbox_events.
type OutboxWriter interface {
	SaveEvents(ctx context.Context, events []ddd.DomainEvent) error
}

// OutboxNotifier wakes the outbox relay worker after transaction commit.
type OutboxNotifier interface {
	Notify()
}

// IDGenerator produces globally unique 64-bit Snowflake IDs.
type IDGenerator interface {
	NextID() (uint64, error)
}

// TxManager coordinates PostgreSQL transactions via context propagation.
type TxManager interface {
	WithinTx(ctx context.Context, fn func(ctx context.Context) error) error
}
