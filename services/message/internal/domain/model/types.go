package model

// ConversationType distinguishes single (C2C) and group conversations.
// Values align with im.common.v1.ConversationType.
type ConversationType int32

const (
	ConvTypeUnspecified ConversationType = 0
	ConvTypeSingle      ConversationType = 1
	ConvTypeGroup       ConversationType = 2
)

// IsValid reports whether t is a supported conversation type.
func (t ConversationType) IsValid() bool {
	return t == ConvTypeSingle || t == ConvTypeGroup
}

// FanoutMode specifies write vs read fanout routing for downstream consumers.
// Values align with im.common.v1.FanoutMode.
type FanoutMode int32

const (
	FanoutModeUnspecified FanoutMode = 0
	FanoutModeWrite       FanoutMode = 1
	FanoutModeRead        FanoutMode = 2
)

// IsValid reports whether m is a supported fanout mode.
func (m FanoutMode) IsValid() bool {
	return m == FanoutModeWrite || m == FanoutModeRead
}

// MessageType categorizes message content payloads.
// Values align with im.common.v1.MessageType.
type MessageType int32

const (
	MsgTypeUnspecified MessageType = 0
	MsgTypeText        MessageType = 1
	MsgTypeImage       MessageType = 2
	MsgTypeVoice       MessageType = 3
	MsgTypeFile        MessageType = 4
	MsgTypeSystem      MessageType = 10
)

// IsValid reports whether t is a supported message type.
func (t MessageType) IsValid() bool {
	switch t {
	case MsgTypeText, MsgTypeImage, MsgTypeVoice, MsgTypeFile, MsgTypeSystem:
		return true
	default:
		return false
	}
}

// MessageStatus represents the lifecycle state of a Message aggregate.
// Values align with im.common.v1.MessageStatus.
type MessageStatus int32

const (
	MsgStatusUnspecified MessageStatus = 0
	MsgStatusNormal      MessageStatus = 1
	MsgStatusRecalled    MessageStatus = 2
)

// GroupRole represents a member's authority level inside a group conversation.
// Values align with im.common.v1.GroupRole.
type GroupRole int32

const (
	GroupRoleUnspecified GroupRole = 0
	GroupRoleMember      GroupRole = 1
	GroupRoleAdmin       GroupRole = 2
	GroupRoleOwner       GroupRole = 3
)
