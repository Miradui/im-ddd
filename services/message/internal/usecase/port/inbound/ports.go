package inbound

import (
	"context"

	"github.com/hxf/im-ddd/services/message/internal/domain/model"
)

// SendMessageCommand represents an incoming command to persist and dispatch a message.
type SendMessageCommand struct {
	SenderID       uint64
	ClientMsgID    string
	ConversationID string
	ConvType       model.ConversationType
	TargetID       uint64
	MsgType        model.MessageType
	Payload        model.MessagePayload
	PayloadBytes   []byte
	SourceDeviceID string
}

// SendMessageResult carries the authoritative server acknowledgment data.
type SendMessageResult struct {
	MsgID          uint64
	ConversationID string
	Seq            uint64
	ServerTsMs     int64
	Deduplicated   bool
}

// BatchSendItem pairs one send command with optional per-item trace propagation metadata.
type BatchSendItem struct {
	Cmd         SendMessageCommand
	Traceparent string
	RequestID   string
}

// BatchSendOutcome captures the per-item result or error for SendMessageBatchUseCase.
type BatchSendOutcome struct {
	Result *SendMessageResult
	Err    error
}

// RecallMessageCommand represents a request to recall a previously sent message.
type RecallMessageCommand struct {
	OperatorID uint64
	MsgID      uint64
}

// RecallMessageResult reports the outcome of a recall request.
type RecallMessageResult struct {
	OK           bool
	RecalledAtMs int64
}

// SyncMessagesByRangeQuery queries messages in [FromSeq, ToSeq] (or latest when ToSeq==0).
type SyncMessagesByRangeQuery struct {
	UserID         uint64
	ConversationID string
	FromSeq        uint64
	ToSeq          uint64
	Limit          uint32
}

// SyncMessagesByRangeResult returns an ordered slice of message read models and pagination hint.
type SyncMessagesByRangeResult struct {
	Messages []MessageView
	HasMore  bool
}

// GetMessagesByIDsQuery retrieves a batch of messages by their snowflake msg_ids.
type GetMessagesByIDsQuery struct {
	MsgIDs []uint64
}

// GetMessagesByIDsResult returns the matched message read models.
type GetMessagesByIDsResult struct {
	Messages []MessageView
}

// MessageView is the CQRS read DTO returned by query use cases.
type MessageView struct {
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

// SendMessageUseCase handles message persistence and outbox event scheduling.
type SendMessageUseCase interface {
	Execute(ctx context.Context, cmd SendMessageCommand) (*SendMessageResult, error)
}

// SendMessageBatchUseCase persists an ordered batch of messages while preserving
// per-message validation, permission checks, idempotency, and contiguous sequence semantics.
type SendMessageBatchUseCase interface {
	ExecuteBatch(ctx context.Context, items []BatchSendItem) []BatchSendOutcome
}

// RecallMessageUseCase handles message recall authorization, state transition, and outbox notification.
type RecallMessageUseCase interface {
	Execute(ctx context.Context, cmd RecallMessageCommand) (*RecallMessageResult, error)
}

// SyncMessagesByRangeUseCase serves CQRS range pull / gap-healing queries.
type SyncMessagesByRangeUseCase interface {
	Execute(ctx context.Context, q SyncMessagesByRangeQuery) (*SyncMessagesByRangeResult, error)
}

// GetMessagesByIDsUseCase serves CQRS batch lookups by msg_id.
type GetMessagesByIDsUseCase interface {
	Execute(ctx context.Context, q GetMessagesByIDsQuery) (*GetMessagesByIDsResult, error)
}
