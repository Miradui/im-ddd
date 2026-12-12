package event

import (
	"strconv"
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
)

const (
	RelationEventsTopic     = "im.relation.events"
	RelationChangedEventType = "im.relation.changed.v1"

	ActionFriendRequest  = "FRIEND_REQUEST"
	ActionFriendAccepted = "FRIEND_ACCEPTED"
	ActionFriendRemoved  = "FRIEND_REMOVED"
	ActionBlocked        = "BLOCKED"
	ActionUnblocked      = "UNBLOCKED"
)

// RelationChangedDomainEvent is emitted whenever a friendship or block relationship changes.
type RelationChangedDomainEvent struct {
	ddd.BaseEvent
	Action       string
	FromUserID   uint64
	ToUserID     uint64
	TargetUserID uint64
	Message      string
}

// NewRelationChangedDomainEvent constructs a RelationChangedDomainEvent routed by targetUID.
func NewRelationChangedDomainEvent(
	eventID string,
	action string,
	fromUserID uint64,
	toUserID uint64,
	targetUserID uint64,
	message string,
	occurredAt time.Time,
) RelationChangedDomainEvent {
	return RelationChangedDomainEvent{
		BaseEvent:    ddd.NewBaseEvent(eventID, RelationChangedEventType, strconv.FormatUint(targetUserID, 10), occurredAt),
		Action:       action,
		FromUserID:   fromUserID,
		ToUserID:     toUserID,
		TargetUserID: targetUserID,
		Message:      message,
	}
}
