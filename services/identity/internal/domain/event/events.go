package event

import (
	"strconv"
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
)

const (
	UserRegisteredEventType = "im.identity.user_registered.v1"
	DeviceKickedEventType   = "im.identity.device_kicked.v1"
)

// UserRegisteredEvent is recorded when a new UserAccount aggregate is created.
type UserRegisteredEvent struct {
	ddd.BaseEvent
	UserID   uint64
	Username string
}

// NewUserRegisteredEvent constructs a UserRegisteredEvent.
func NewUserRegisteredEvent(eventID string, userID uint64, username string, occurredAt time.Time) UserRegisteredEvent {
	return UserRegisteredEvent{
		BaseEvent: ddd.NewBaseEvent(eventID, UserRegisteredEventType, strconv.FormatUint(userID, 10), occurredAt),
		UserID:    userID,
		Username:  username,
	}
}
