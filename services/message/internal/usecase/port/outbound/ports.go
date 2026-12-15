package outbound

import (
	"context"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/message/internal/domain/model"
)

// SendPolicyChecker is the ACL port validating whether senderID is allowed to send a message
// into the target conversation (e.g. blocklist check in relation-svc, membership/mute check
// in group-svc) and resolving the conversation's FanoutMode.
type SendPolicyChecker interface {
	CanSend(
		ctx context.Context,
		senderID uint64,
		convID model.ConversationID,
		convType model.ConversationType,
		targetID uint64,
	) (model.FanoutMode, error)
}

// RecallRoleResolver is the ACL port resolving group roles for recall authorization.
type RecallRoleResolver interface {
	ResolveGroupRoles(
		ctx context.Context,
		groupID uint64,
		operatorID uint64,
		senderID uint64,
	) (operatorRole model.GroupRole, senderRole model.GroupRole, err error)
}

// MediaVerifier is an optional ACL port verifying that a rich-media asset (image/voice/file)
// has finished uploading and is ready to be referenced by a message.
type MediaVerifier interface {
	VerifyMediaReady(ctx context.Context, mediaID string) error
}

// SequenceAllocator reserves a candidate. A reservation can outlive its writer and is never an ACK.
type SequenceAllocator interface {
	NextSeq(ctx context.Context, convID model.ConversationID) (uint64, error)
}

// IdempotencyRecord holds the cached server acknowledgment for a deduplicated client_msg_id.
type IdempotencyRecord struct {
	MsgID          uint64
	ConversationID string
	Seq            uint64
	ServerTsMs     int64
}

// IdempotencyKey identifies a cached acknowledgment entry by sender and client message ID.
type IdempotencyKey struct {
	SenderID    uint64
	ClientMsgID string
}

// IdempotencyEntry pairs an IdempotencyKey with its committed IdempotencyRecord.
type IdempotencyEntry struct {
	SenderID    uint64
	ClientMsgID string
	Record      IdempotencyRecord
}

// IdempotencyStore caches recent (sender_id, client_msg_id) send acknowledgments for fast deduplication.
type IdempotencyStore interface {
	Get(ctx context.Context, senderID uint64, clientMsgID string) (*IdempotencyRecord, bool, error)
	Set(ctx context.Context, senderID uint64, clientMsgID string, rec IdempotencyRecord) error
}

// BatchIdempotencyStore is an optional batch extension for IdempotencyStore implementations.
type BatchIdempotencyStore interface {
	GetMany(ctx context.Context, keys []IdempotencyKey) ([]*IdempotencyRecord, error)
	SetMany(ctx context.Context, entries []IdempotencyEntry) error
}

// BatchAppendItem bundles one message's persistence parameters with per-item trace metadata
// so each outbox record keeps its own W3C traceparent when committed in a batch transaction.
type BatchAppendItem struct {
	Params      model.NewMessageParams
	Traceparent string
	TraceID     string
}

// MessageRepository persists Message aggregates atomically alongside their outbox events.
type MessageRepository interface {
	FindByClientMsgID(ctx context.Context, senderID uint64, clientMsgID string) (*model.Message, error)
	FindByID(ctx context.Context, msgID uint64) (*model.Message, error)
	// AppendWithOutbox commits the next contiguous seq and returns the resulting aggregate.
	AppendWithOutbox(ctx context.Context, params model.NewMessageParams) (*model.Message, error)
	UpdateWithOutbox(ctx context.Context, msg *model.Message, events []ddd.DomainEvent) error
}

// BatchMessageRepository is an optional batch extension for atomic same-conversation appends.
type BatchMessageRepository interface {
	AppendBatchWithOutbox(ctx context.Context, convID model.ConversationID, items []BatchAppendItem) ([]*model.Message, error)
}

// MessageRecord is the CQRS read-side storage record returned by MessageQueryStore.
type MessageRecord struct {
	MsgID          uint64
	ConversationID string
	ConvType       model.ConversationType
	Seq            uint64
	SenderID       uint64
	ClientMsgID    string
	MsgType        model.MessageType
	Payload        model.MessagePayload
	PayloadBytes   []byte
	Status         model.MessageStatus
	RecalledBy     uint64
	RecalledAtMs   int64
	CreatedAtMs    int64
}

// MessageQueryStore provides lightweight CQRS read queries bypassing aggregate hydration.
type MessageQueryStore interface {
	ListBySeqRange(ctx context.Context, convID string, fromSeq, toSeq uint64, limit uint32) ([]MessageRecord, bool, error)
	FindByIDs(ctx context.Context, msgIDs []uint64) ([]MessageRecord, error)
}

// OutboxNotifier wakes up the background outbox relay worker immediately after tx commit.
type OutboxNotifier interface {
	Notify()
}
