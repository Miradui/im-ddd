package model

import (
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/relation/internal/domain/event"
)

const (
	ReasonBlockedByRecipient = "blocked by recipient"
	ReasonNotFriends         = "not friends"
)

// ContactRelation is the aggregate root keyed by (OwnerID, PeerID) representing
// OwnerID's directional contact and block state toward PeerID.
type ContactRelation struct {
	ddd.AggregateRoot

	OwnerID   uint64
	PeerID    uint64
	IsFriend  bool
	IsBlocked bool
	Remark    string
	CreatedAt time.Time
	UpdatedAt time.Time
}

// NewContactRelation creates a blank ContactRelation aggregate for (ownerID, peerID).
func NewContactRelation(ownerID, peerID uint64, now time.Time) (*ContactRelation, error) {
	if ownerID == 0 || peerID == 0 {
		return nil, ErrInvalidUserID
	}
	if ownerID == peerID {
		return nil, ErrCannotAddSelf
	}
	ts := now.UTC()
	return &ContactRelation{
		OwnerID:   ownerID,
		PeerID:    peerID,
		CreatedAt: ts,
		UpdatedAt: ts,
	}, nil
}

// ReconstructContactRelation hydrates a ContactRelation from persistence without emitting events.
func ReconstructContactRelation(
	ownerID uint64,
	peerID uint64,
	isFriend bool,
	isBlocked bool,
	remark string,
	createdAt time.Time,
	updatedAt time.Time,
) *ContactRelation {
	return &ContactRelation{
		OwnerID:   ownerID,
		PeerID:    peerID,
		IsFriend:  isFriend,
		IsBlocked: isBlocked,
		Remark:    remark,
		CreatedAt: createdAt.UTC(),
		UpdatedAt: updatedAt.UTC(),
	}
}

// EstablishFriend marks PeerID as a friend from OwnerID's perspective.
func (c *ContactRelation) EstablishFriend(now time.Time) {
	c.IsFriend = true
	c.UpdatedAt = now.UTC()
}

// RemoveFriend clears friendship status and records a FRIEND_REMOVED event when eventID is provided.
func (c *ContactRelation) RemoveFriend(eventID string, now time.Time) {
	ts := now.UTC()
	c.IsFriend = false
	c.UpdatedAt = ts
	if eventID != "" {
		c.RecordEvent(event.NewRelationChangedDomainEvent(
			eventID,
			event.ActionFriendRemoved,
			c.OwnerID,
			c.PeerID,
			c.PeerID,
			"",
			ts,
		))
	}
}

// Block marks PeerID as blocked by OwnerID and records a BLOCKED event.
func (c *ContactRelation) Block(eventID string, now time.Time) {
	ts := now.UTC()
	c.IsBlocked = true
	c.UpdatedAt = ts
	if eventID != "" {
		c.RecordEvent(event.NewRelationChangedDomainEvent(
			eventID,
			event.ActionBlocked,
			c.OwnerID,
			c.PeerID,
			c.PeerID,
			"",
			ts,
		))
	}
}

// Unblock clears the block flag for PeerID and records an UNBLOCKED event.
func (c *ContactRelation) Unblock(eventID string, now time.Time) {
	ts := now.UTC()
	c.IsBlocked = false
	c.UpdatedAt = ts
	if eventID != "" {
		c.RecordEvent(event.NewRelationChangedDomainEvent(
			eventID,
			event.ActionUnblocked,
			c.OwnerID,
			c.PeerID,
			c.PeerID,
			"",
			ts,
		))
	}
}

// CanReceiveMessageFrom evaluates whether PeerID is allowed to send a single message to OwnerID.
func (c *ContactRelation) CanReceiveMessageFrom(requireFriend bool) (bool, string) {
	if c == nil {
		if requireFriend {
			return false, ReasonNotFriends
		}
		return true, ""
	}
	if c.IsBlocked {
		return false, ReasonBlockedByRecipient
	}
	if requireFriend && !c.IsFriend {
		return false, ReasonNotFriends
	}
	return true, ""
}

// CheckCanSendSinglePolicy evaluates single-chat send permission given recipient's ContactRelation toward sender.
func CheckCanSendSinglePolicy(recipientToSender *ContactRelation, requireFriend bool) (bool, string) {
	return recipientToSender.CanReceiveMessageFrom(requireFriend)
}
