package model

import (
	"strings"
	"time"
	"unicode/utf8"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/relation/internal/domain/event"
)

const maxFriendRequestMessageRunes = 255

// FriendRequestStatus represents the lifecycle state of a FriendRequest aggregate.
type FriendRequestStatus int16

const (
	FriendRequestStatusPending  FriendRequestStatus = 0
	FriendRequestStatusAccepted FriendRequestStatus = 1
	FriendRequestStatusRejected FriendRequestStatus = 2
	FriendRequestStatusExpired  FriendRequestStatus = 3
)

// String returns the canonical proto string representation of FriendRequestStatus.
func (s FriendRequestStatus) String() string {
	switch s {
	case FriendRequestStatusPending:
		return "PENDING"
	case FriendRequestStatusAccepted:
		return "ACCEPTED"
	case FriendRequestStatusRejected:
		return "REJECTED"
	case FriendRequestStatusExpired:
		return "EXPIRED"
	default:
		return "UNKNOWN"
	}
}

// FriendRequest is the aggregate root protecting friend invitation state transitions.
type FriendRequest struct {
	ddd.AggregateRoot

	ID        uint64
	FromUID   uint64
	ToUID     uint64
	Status    FriendRequestStatus
	Message   string
	CreatedAt time.Time
	UpdatedAt time.Time
}

// NewFriendRequest validates invariants, constructs a PENDING FriendRequest, and records a FRIEND_REQUEST event.
func NewFriendRequest(
	eventID string,
	id uint64,
	fromUID uint64,
	toUID uint64,
	message string,
	now time.Time,
) (*FriendRequest, error) {
	if id == 0 {
		return nil, ErrInvalidRequestID
	}
	if fromUID == 0 || toUID == 0 {
		return nil, ErrInvalidUserID
	}
	if fromUID == toUID {
		return nil, ErrCannotAddSelf
	}
	msg := strings.TrimSpace(message)
	if utf8.RuneCountInString(msg) > maxFriendRequestMessageRunes {
		return nil, ErrInvalidRequestMessage
	}

	ts := now.UTC()
	req := &FriendRequest{
		ID:        id,
		FromUID:   fromUID,
		ToUID:     toUID,
		Status:    FriendRequestStatusPending,
		Message:   msg,
		CreatedAt: ts,
		UpdatedAt: ts,
	}
	if eventID != "" {
		req.RecordEvent(event.NewRelationChangedDomainEvent(
			eventID,
			event.ActionFriendRequest,
			fromUID,
			toUID,
			toUID,
			msg,
			ts,
		))
	}
	return req, nil
}

// ReconstructFriendRequest hydrates a FriendRequest from persistence without recording domain events.
func ReconstructFriendRequest(
	id uint64,
	fromUID uint64,
	toUID uint64,
	status FriendRequestStatus,
	message string,
	createdAt time.Time,
	updatedAt time.Time,
) *FriendRequest {
	return &FriendRequest{
		ID:        id,
		FromUID:   fromUID,
		ToUID:     toUID,
		Status:    status,
		Message:   message,
		CreatedAt: createdAt.UTC(),
		UpdatedAt: updatedAt.UTC(),
	}
}

// Decide transitions a PENDING request to ACCEPTED or REJECTED. Only to_uid may decide.
func (r *FriendRequest) Decide(eventID string, operatorID uint64, accept bool, now time.Time) error {
	if operatorID == 0 {
		return ErrInvalidUserID
	}
	if operatorID != r.ToUID {
		return ErrNotRequestRecipient
	}
	if r.Status != FriendRequestStatusPending {
		return ErrRequestAlreadyDecided
	}

	ts := now.UTC()
	r.UpdatedAt = ts
	if accept {
		r.Status = FriendRequestStatusAccepted
		if eventID != "" {
			r.RecordEvent(event.NewRelationChangedDomainEvent(
				eventID,
				event.ActionFriendAccepted,
				r.ToUID,
				r.FromUID,
				r.FromUID,
				r.Message,
				ts,
			))
		}
		return nil
	}

	r.Status = FriendRequestStatusRejected
	return nil
}
