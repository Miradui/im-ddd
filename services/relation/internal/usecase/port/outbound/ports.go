package outbound

import (
	"context"
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/relation/internal/domain/model"
)

// FriendRequestRecord is a lightweight read model for ListFriendRequests.
type FriendRequestRecord struct {
	RequestID  uint64
	FromUserID uint64
	ToUserID   uint64
	Message    string
	Status     model.FriendRequestStatus
	CreatedAt  time.Time
}

// FriendRecord is a lightweight read model for ListFriends.
type FriendRecord struct {
	PeerID    uint64
	Remark    string
	IsBlocked bool
	UpdatedAt time.Time
}

// FriendRequestRepository persists FriendRequest aggregates.
type FriendRequestRepository interface {
	Create(ctx context.Context, req *model.FriendRequest) error
	FindByIDForUpdate(ctx context.Context, requestID uint64) (*model.FriendRequest, error)
	HasPendingRequest(ctx context.Context, fromUID, toUID uint64) (bool, error)
	UpdateStatus(ctx context.Context, req *model.FriendRequest) error
}

// ContactRelationRepository persists ContactRelation aggregates.
type ContactRelationRepository interface {
	Find(ctx context.Context, ownerID, peerID uint64) (*model.ContactRelation, error)
	Upsert(ctx context.Context, rel *model.ContactRelation) error
}

// RelationQueryStore serves CQRS read queries directly without hydrating full aggregates.
type RelationQueryStore interface {
	ListIncomingFriendRequests(ctx context.Context, toUID uint64) ([]*FriendRequestRecord, error)
	ListContacts(ctx context.Context, ownerID uint64) ([]*FriendRecord, error)
}

// OutboxWriter writes serialized domain events into the service's transactional outbox table.
type OutboxWriter interface {
	SaveEvents(ctx context.Context, events []ddd.DomainEvent) error
}

// OutboxNotifier wakes the asynchronous outbox relay worker after transaction commit.
type OutboxNotifier interface {
	Notify()
}

// IDGenerator allocates unique 64-bit numeric identifiers.
type IDGenerator interface {
	NextID() (uint64, error)
}

// TxManager coordinates database transactions via context propagation.
type TxManager interface {
	WithinTx(ctx context.Context, fn func(ctx context.Context) error) error
}
