package model

import (
	"strings"
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/message/internal/domain/event"
)

// DefaultRecallWindow is the default duration within which a sender may recall their own message.
const DefaultRecallWindow = 2 * time.Minute

// NewMessageParams carries validated inputs for constructing a new Message aggregate.
type NewMessageParams struct {
	MsgID          uint64
	ConversationID ConversationID
	ConvType       ConversationType
	TargetID       uint64
	Seq            uint64
	SenderID       uint64
	ClientMsgID    string
	MsgType        MessageType
	Payload        MessagePayload
	PayloadBytes   []byte
	TextContent    string
	FanoutMode     FanoutMode
	SourceDeviceID string
	CreatedAt      time.Time
}

// MessageSnapshot represents persisted state used to rehydrate a Message aggregate from storage.
type MessageSnapshot struct {
	MsgID          uint64
	ConversationID ConversationID
	ConvType       ConversationType
	TargetID       uint64
	Seq            uint64
	SenderID       uint64
	ClientMsgID    string
	MsgType        MessageType
	Payload        MessagePayload
	PayloadBytes   []byte
	TextContent    string
	Status         MessageStatus
	RecalledBy     uint64
	RecalledAt     *time.Time
	CreatedAt      time.Time
}

// Message is the core aggregate root of the Messaging bounded context.
type Message struct {
	ddd.AggregateRoot

	msgID          uint64
	conversationID ConversationID
	convType       ConversationType
	targetID       uint64
	seq            uint64
	senderID       uint64
	clientMsgID    string
	msgType        MessageType
	payload        MessagePayload
	payloadBytes   []byte
	textContent    string
	status         MessageStatus
	recalledBy     uint64
	recalledAt     *time.Time
	createdAt      time.Time
}

// NewMessage constructs a new Message aggregate, enforces all creation invariants,
// and records a MessageAccepted domain event.
func NewMessage(params NewMessageParams) (*Message, error) {
	if params.MsgID == 0 {
		return nil, ErrInvalidMessage.WithMessage("msg_id must be greater than zero")
	}
	if params.SenderID == 0 {
		return nil, ErrInvalidMessage.WithMessage("sender_id must be greater than zero")
	}
	if params.Seq == 0 {
		return nil, ErrInvalidSeq
	}
	clientMsgID := strings.TrimSpace(params.ClientMsgID)
	if len(clientMsgID) == 0 || len(clientMsgID) > MaxClientMsgIDBytes {
		return nil, ErrInvalidClientMsgID
	}
	if !params.ConvType.IsValid() {
		return nil, ErrInvalidMessage.WithMessage("conv_type must be single or group")
	}
	if params.ConversationID.IsZero() {
		return nil, ErrInvalidConversationID.WithMessage("conversation_id is required")
	}
	if params.ConversationID.Type() != params.ConvType {
		return nil, ErrInvalidConversationID.WithMessage("conversation_id type does not match conv_type")
	}
	if params.TargetID == 0 {
		return nil, ErrInvalidMessage.WithMessage("target_id must be greater than zero")
	}

	// Verify conversation_id matches (senderID, targetID) or groupID deterministically.
	switch params.ConvType {
	case ConvTypeSingle:
		expected, err := NewSingleConversationID(params.SenderID, params.TargetID)
		if err != nil {
			return nil, err
		}
		if !params.ConversationID.Equals(expected) {
			return nil, ErrInvalidConversationID.WithMessage("single conversation_id does not match sender_id and target_id")
		}
	case ConvTypeGroup:
		expected, err := NewGroupConversationID(params.TargetID)
		if err != nil {
			return nil, err
		}
		if !params.ConversationID.Equals(expected) {
			return nil, ErrInvalidConversationID.WithMessage("group conversation_id does not match target_id")
		}
	}

	payload := params.Payload.Clone()
	textContent := params.TextContent
	if params.MsgType == MsgTypeText {
		if payload.Text == nil && textContent != "" {
			payload.Text = &TextBody{Content: textContent}
		}
		if payload.Text != nil {
			textContent = payload.Text.Content
		}
	}

	if err := payload.Validate(params.MsgType); err != nil {
		return nil, err
	}

	fanoutMode := params.FanoutMode
	if !fanoutMode.IsValid() {
		fanoutMode = FanoutModeWrite
	}

	createdAt := params.CreatedAt.UTC()
	if params.CreatedAt.IsZero() {
		createdAt = time.Now().UTC()
	}

	payloadBytes := cloneSlice(params.PayloadBytes)

	msg := &Message{
		msgID:          params.MsgID,
		conversationID: params.ConversationID,
		convType:       params.ConvType,
		targetID:       params.TargetID,
		seq:            params.Seq,
		senderID:       params.SenderID,
		clientMsgID:    clientMsgID,
		msgType:        params.MsgType,
		payload:        payload,
		payloadBytes:   payloadBytes,
		textContent:    textContent,
		status:         MsgStatusNormal,
		createdAt:      createdAt,
	}

	msg.RecordEvent(event.NewMessageAccepted(
		msg.msgID,
		msg.conversationID.String(),
		int32(msg.convType),
		msg.targetID,
		msg.seq,
		msg.senderID,
		msg.clientMsgID,
		int32(msg.msgType),
		msg.payloadBytes,
		int32(msg.status),
		msg.createdAt,
		int32(fanoutMode),
		params.SourceDeviceID,
	))

	return msg, nil
}

// RehydrateMessage reconstructs an existing Message aggregate from persisted storage
// without emitting domain events.
func RehydrateMessage(snap MessageSnapshot) (*Message, error) {
	if snap.MsgID == 0 || snap.ConversationID.IsZero() {
		return nil, ErrInvalidMessage.WithMessage("corrupt message snapshot")
	}
	var recalledAt *time.Time
	if snap.RecalledAt != nil {
		t := snap.RecalledAt.UTC()
		recalledAt = &t
	}
	return &Message{
		msgID:          snap.MsgID,
		conversationID: snap.ConversationID,
		convType:       snap.ConvType,
		targetID:       snap.TargetID,
		seq:            snap.Seq,
		senderID:       snap.SenderID,
		clientMsgID:    snap.ClientMsgID,
		msgType:        snap.MsgType,
		payload:        snap.Payload.Clone(),
		payloadBytes:   cloneSlice(snap.PayloadBytes),
		textContent:    snap.TextContent,
		status:         snap.Status,
		recalledBy:     snap.RecalledBy,
		recalledAt:     recalledAt,
		createdAt:      snap.CreatedAt.UTC(),
	}, nil
}

// Recall attempts to recall this message according to conversation type, operator role,
// and recall window invariants. For group admin recall against another member, assumes
// the target message sender is a regular member; use RecallWithSenderRole when the
// message sender's group role is known explicitly.
func (m *Message) Recall(operatorID uint64, operatorRole GroupRole, window time.Duration, now time.Time) error {
	senderRole := GroupRoleMember
	if operatorID == m.senderID {
		senderRole = operatorRole
	}
	return m.RecallWithSenderRole(operatorID, operatorRole, senderRole, window, now)
}

// RecallWithSenderRole enforces the complete recall authorization and time-window matrix:
//   - Already recalled -> ErrAlreadyRecalled
//   - Single chat: only sender within recall window (default 2 minutes)
//   - Group chat:
//     1. Owner can recall any message with no time window limit
//     2. Sender can recall own message within recall window
//     3. Admin can recall an ordinary Member's message (no time window limit),
//        but cannot recall an Owner's or another Admin's message
//
// On success, transitions Status to MsgStatusRecalled, clears text preview, and records
// a MessageRecalled domain event.
func (m *Message) RecallWithSenderRole(
	operatorID uint64,
	operatorRole GroupRole,
	senderRole GroupRole,
	window time.Duration,
	now time.Time,
) error {
	if m.status == MsgStatusRecalled {
		return ErrAlreadyRecalled
	}
	if operatorID == 0 {
		return ErrRecallForbidden
	}
	if window <= 0 {
		window = DefaultRecallWindow
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}

	withinWindow := now.Sub(m.createdAt) <= window

	switch m.convType {
	case ConvTypeSingle:
		if operatorID != m.senderID {
			return ErrRecallForbidden
		}
		if !withinWindow {
			return ErrRecallWindowExpired
		}

	case ConvTypeGroup:
		switch {
		case operatorRole == GroupRoleOwner:
			// Group owner can recall any message regardless of elapsed time.
		case operatorID == m.senderID:
			if !withinWindow {
				return ErrRecallWindowExpired
			}
		case operatorRole == GroupRoleAdmin:
			if senderRole != GroupRoleMember {
				return ErrRecallForbidden
			}
		default:
			return ErrRecallForbidden
		}

	default:
		return ErrRecallForbidden
	}

	m.status = MsgStatusRecalled
	m.recalledBy = operatorID
	ts := now
	m.recalledAt = &ts
	m.textContent = ""

	m.RecordEvent(event.NewMessageRecalled(
		m.conversationID.String(),
		int32(m.convType),
		m.targetID,
		m.msgID,
		m.seq,
		m.senderID,
		operatorID,
		ts,
	))

	return nil
}

// Getters preserve aggregate encapsulation.

func (m *Message) MsgID() uint64                  { return m.msgID }
func (m *Message) ConversationID() ConversationID { return m.conversationID }
func (m *Message) ConvType() ConversationType     { return m.convType }
func (m *Message) TargetID() uint64               { return m.targetID }
func (m *Message) Seq() uint64                    { return m.seq }
func (m *Message) SenderID() uint64               { return m.senderID }
func (m *Message) ClientMsgID() string            { return m.clientMsgID }
func (m *Message) MsgType() MessageType           { return m.msgType }
func (m *Message) Payload() MessagePayload        { return m.payload.Clone() }
func (m *Message) PayloadBytes() []byte           { return cloneSlice(m.payloadBytes) }
func (m *Message) TextContent() string            { return m.textContent }
func (m *Message) Status() MessageStatus          { return m.status }
func (m *Message) RecalledBy() uint64             { return m.recalledBy }
func (m *Message) CreatedAt() time.Time           { return m.createdAt }

func (m *Message) RecalledAt() *time.Time {
	if m.recalledAt == nil {
		return nil
	}
	t := *m.recalledAt
	return &t
}

func cloneSlice(in []byte) []byte {
	if len(in) == 0 {
		return nil
	}
	out := make([]byte, len(in))
	copy(out, in)
	return out
}
