package event

import (
	"strconv"
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
)

const (
	GroupEventsTopic          = "im.group.events"
	GroupMemberChangedType    = "im.group.member_changed.v1"
	GroupScaleModeChangedType = "im.group.scale_mode_changed.v1"

	ActionCreated   = "CREATED"
	ActionJoined    = "JOINED"
	ActionLeft      = "LEFT"
	ActionKicked    = "KICKED"
	ActionDismissed = "DISMISSED"
)

// GroupMemberChangedDomainEvent records membership lifecycle changes for a group.
type GroupMemberChangedDomainEvent struct {
	ddd.BaseEvent
	GroupID      uint64
	Action       string
	OperatorID   uint64
	MemberIDs    []uint64
	MemberCount  uint32
	GroupVersion int64
	FanoutMode   int16
}

// NewGroupMemberChangedDomainEvent constructs a GroupMemberChangedDomainEvent.
func NewGroupMemberChangedDomainEvent(
	eventID string,
	groupID uint64,
	action string,
	operatorID uint64,
	memberIDs []uint64,
	memberCount uint32,
	groupVersion int64,
	fanoutMode int16,
	occurredAt time.Time,
) GroupMemberChangedDomainEvent {
	idsCopy := make([]uint64, len(memberIDs))
	copy(idsCopy, memberIDs)
	return GroupMemberChangedDomainEvent{
		BaseEvent:    ddd.NewBaseEvent(eventID, GroupMemberChangedType, strconv.FormatUint(groupID, 10), occurredAt),
		GroupID:      groupID,
		Action:       action,
		OperatorID:   operatorID,
		MemberIDs:    idsCopy,
		MemberCount:  memberCount,
		GroupVersion: groupVersion,
		FanoutMode:   fanoutMode,
	}
}

// GroupScaleModeChangedDomainEvent records a group transitioning between WriteFanout and ReadFanout.
type GroupScaleModeChangedDomainEvent struct {
	ddd.BaseEvent
	GroupID      uint64
	OldMode      int16
	NewMode      int16
	MemberCount  uint32
	GroupVersion int64
}

// NewGroupScaleModeChangedDomainEvent constructs a GroupScaleModeChangedDomainEvent.
func NewGroupScaleModeChangedDomainEvent(
	eventID string,
	groupID uint64,
	oldMode int16,
	newMode int16,
	memberCount uint32,
	groupVersion int64,
	occurredAt time.Time,
) GroupScaleModeChangedDomainEvent {
	return GroupScaleModeChangedDomainEvent{
		BaseEvent:    ddd.NewBaseEvent(eventID, GroupScaleModeChangedType, strconv.FormatUint(groupID, 10), occurredAt),
		GroupID:      groupID,
		OldMode:      oldMode,
		NewMode:      newMode,
		MemberCount:  memberCount,
		GroupVersion: groupVersion,
	}
}
