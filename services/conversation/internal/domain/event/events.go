package event

import (
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
)

const (
	ConversationReadTopic     = "im.conversation.read"
	ConversationReadEventType = "im.conversation.read.v1"
)

// ConversationReadDomainEvent is emitted when a user's read_seq monotonically advances.
type ConversationReadDomainEvent struct {
	ddd.BaseEvent

	UserID         uint64
	ConversationID string
	ConvType       int16
	PeerID         uint64
	ReadSeq        uint64
	SourceDeviceID string
	ReadAt         time.Time
}

// NewConversationReadDomainEvent creates a ConversationReadDomainEvent.
func NewConversationReadDomainEvent(
	eventID string,
	userID uint64,
	conversationID string,
	convType int16,
	peerID uint64,
	readSeq uint64,
	sourceDeviceID string,
	readAt time.Time,
) ConversationReadDomainEvent {
	ts := readAt.UTC()
	return ConversationReadDomainEvent{
		BaseEvent:      ddd.NewBaseEvent(eventID, ConversationReadEventType, conversationID, ts),
		UserID:         userID,
		ConversationID: conversationID,
		ConvType:       convType,
		PeerID:         peerID,
		ReadSeq:        readSeq,
		SourceDeviceID: sourceDeviceID,
		ReadAt:         ts,
	}
}
