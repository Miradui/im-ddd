package event

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
)

const (
	// TopicMessageAccepted is the Kafka topic for newly persisted messages.
	TopicMessageAccepted = "im.message.accepted"
	// TopicMessageRecalled is the Kafka topic for recalled messages.
	TopicMessageRecalled = "im.message.recalled"

	// EventTypeMessageAccepted is the versioned event type for MessageAccepted.
	EventTypeMessageAccepted = "im.message.accepted.v1"
	// EventTypeMessageRecalled is the versioned event type for MessageRecalled.
	EventTypeMessageRecalled = "im.message.recalled.v1"
)

// MessageAccepted is emitted when a new Message aggregate is accepted and persisted.
type MessageAccepted struct {
	ddd.BaseEvent

	MsgID          uint64
	ConversationID string
	ConvType       int32
	TargetID       uint64
	Seq            uint64
	SenderID       uint64
	ClientMsgID    string
	MsgType        int32
	PayloadBytes   []byte
	Status         int32
	CreatedAt      time.Time
	FanoutMode     int32
	SourceDeviceID string
}

// NewMessageAccepted constructs a MessageAccepted domain event with a generated UUIDv4 event ID.
func NewMessageAccepted(
	msgID uint64,
	conversationID string,
	convType int32,
	targetID uint64,
	seq uint64,
	senderID uint64,
	clientMsgID string,
	msgType int32,
	payloadBytes []byte,
	status int32,
	createdAt time.Time,
	fanoutMode int32,
	sourceDeviceID string,
) MessageAccepted {
	ts := createdAt.UTC()
	return MessageAccepted{
		BaseEvent:      ddd.NewBaseEvent(newEventID(), EventTypeMessageAccepted, conversationID, ts),
		MsgID:          msgID,
		ConversationID: conversationID,
		ConvType:       convType,
		TargetID:       targetID,
		Seq:            seq,
		SenderID:       senderID,
		ClientMsgID:    clientMsgID,
		MsgType:        msgType,
		PayloadBytes:   cloneBytes(payloadBytes),
		Status:         status,
		CreatedAt:      ts,
		FanoutMode:     fanoutMode,
		SourceDeviceID: sourceDeviceID,
	}
}

// MessageRecalled is emitted when a Message aggregate transitions to Recalled.
type MessageRecalled struct {
	ddd.BaseEvent

	ConversationID string
	ConvType       int32
	TargetID       uint64
	MsgID          uint64
	Seq            uint64
	SenderID       uint64
	OperatorID     uint64
	RecalledAt     time.Time
}

// NewMessageRecalled constructs a MessageRecalled domain event with a generated UUIDv4 event ID.
func NewMessageRecalled(
	conversationID string,
	convType int32,
	targetID uint64,
	msgID uint64,
	seq uint64,
	senderID uint64,
	operatorID uint64,
	recalledAt time.Time,
) MessageRecalled {
	ts := recalledAt.UTC()
	return MessageRecalled{
		BaseEvent:      ddd.NewBaseEvent(newEventID(), EventTypeMessageRecalled, conversationID, ts),
		ConversationID: conversationID,
		ConvType:       convType,
		TargetID:       targetID,
		MsgID:          msgID,
		Seq:            seq,
		SenderID:       senderID,
		OperatorID:     operatorID,
		RecalledAt:     ts,
	}
}

func newEventID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("evt-%d", time.Now().UTC().UnixNano())
	}
	b[6] = (b[6] & 0x0f) | 0x40 // UUID version 4
	b[8] = (b[8] & 0x3f) | 0x80 // RFC 4122 variant
	var out [36]byte
	hex.Encode(out[0:8], b[0:4])
	out[8] = '-'
	hex.Encode(out[9:13], b[4:6])
	out[13] = '-'
	hex.Encode(out[14:18], b[6:8])
	out[18] = '-'
	hex.Encode(out[19:23], b[8:10])
	out[23] = '-'
	hex.Encode(out[24:36], b[10:16])
	return string(out[:])
}

func cloneBytes(in []byte) []byte {
	if len(in) == 0 {
		return nil
	}
	out := make([]byte, len(in))
	copy(out, in)
	return out
}
