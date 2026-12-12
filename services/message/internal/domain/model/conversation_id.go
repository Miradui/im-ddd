package model

import (
	"fmt"
	"strconv"
	"strings"
)

const (
	singleConvPrefix = "c2c:"
	groupConvPrefix  = "grp:"
)

// ConversationID is an immutable value object identifying a single or group timeline.
// Single format: "c2c:<min_uid>_<max_uid>"
// Group format:  "grp:<group_id>"
type ConversationID struct {
	value    string
	convType ConversationType
	minUID   uint64
	maxUID   uint64
	groupID  uint64
}

// NewSingleConversationID deterministically constructs "c2c:<min>_<max>" from two non-zero user IDs.
func NewSingleConversationID(u1, u2 uint64) (ConversationID, error) {
	if u1 == 0 || u2 == 0 {
		return ConversationID{}, ErrInvalidConversationID.WithMessage("single conversation requires non-zero user IDs")
	}
	minUID, maxUID := u1, u2
	if minUID > maxUID {
		minUID, maxUID = maxUID, minUID
	}
	return ConversationID{
		value:    fmt.Sprintf("%s%d_%d", singleConvPrefix, minUID, maxUID),
		convType: ConvTypeSingle,
		minUID:   minUID,
		maxUID:   maxUID,
	}, nil
}

// NewGroupConversationID deterministically constructs "grp:<group_id>" from a non-zero group ID.
func NewGroupConversationID(groupID uint64) (ConversationID, error) {
	if groupID == 0 {
		return ConversationID{}, ErrInvalidConversationID.WithMessage("group conversation requires non-zero group ID")
	}
	return ConversationID{
		value:    fmt.Sprintf("%s%d", groupConvPrefix, groupID),
		convType: ConvTypeGroup,
		groupID:  groupID,
	}, nil
}

// ParseConversationID parses and strictly validates a canonical conversation ID string.
func ParseConversationID(raw string) (ConversationID, error) {
	if raw == "" {
		return ConversationID{}, ErrInvalidConversationID.WithMessage("conversation id cannot be empty")
	}

	switch {
	case strings.HasPrefix(raw, singleConvPrefix):
		body := strings.TrimPrefix(raw, singleConvPrefix)
		parts := strings.Split(body, "_")
		if len(parts) != 2 {
			return ConversationID{}, ErrInvalidConversationID.WithMessage("single conversation id must match c2c:<min>_<max>")
		}
		u1, ok1 := parseCanonicalPositiveUint64(parts[0])
		u2, ok2 := parseCanonicalPositiveUint64(parts[1])
		if !ok1 || !ok2 {
			return ConversationID{}, ErrInvalidConversationID.WithMessage("single conversation user IDs must be canonical positive integers")
		}
		if u1 > u2 {
			return ConversationID{}, ErrInvalidConversationID.WithMessage("single conversation user IDs must be ordered min_max")
		}
		return ConversationID{
			value:    raw,
			convType: ConvTypeSingle,
			minUID:   u1,
			maxUID:   u2,
		}, nil

	case strings.HasPrefix(raw, groupConvPrefix):
		body := strings.TrimPrefix(raw, groupConvPrefix)
		gid, ok := parseCanonicalPositiveUint64(body)
		if !ok {
			return ConversationID{}, ErrInvalidConversationID.WithMessage("group conversation id must match grp:<group_id>")
		}
		return ConversationID{
			value:    raw,
			convType: ConvTypeGroup,
			groupID:  gid,
		}, nil

	default:
		return ConversationID{}, ErrInvalidConversationID.WithMessage("unknown conversation id prefix")
	}
}

// String returns the canonical string representation of the ConversationID.
func (c ConversationID) String() string {
	return c.value
}

// Type returns the ConversationType encoded in this ConversationID.
func (c ConversationID) Type() ConversationType {
	return c.convType
}

// IsZero reports whether the ConversationID is uninitialized.
func (c ConversationID) IsZero() bool {
	return c.value == ""
}

// Equals compares two ConversationIDs by canonical value.
func (c ConversationID) Equals(other ConversationID) bool {
	return c.value == other.value && c.convType == other.convType
}

// SingleParticipants returns (minUID, maxUID, true) if c is a single conversation.
func (c ConversationID) SingleParticipants() (uint64, uint64, bool) {
	if c.convType != ConvTypeSingle || c.IsZero() {
		return 0, 0, false
	}
	return c.minUID, c.maxUID, true
}

// PeerUserID returns the counterparty user ID for selfID in a single conversation.
func (c ConversationID) PeerUserID(selfID uint64) (uint64, bool) {
	if c.convType != ConvTypeSingle || c.IsZero() || selfID == 0 {
		return 0, false
	}
	switch selfID {
	case c.minUID:
		return c.maxUID, true
	case c.maxUID:
		return c.minUID, true
	default:
		return 0, false
	}
}

// GroupID returns (groupID, true) if c is a group conversation.
func (c ConversationID) GroupID() (uint64, bool) {
	if c.convType != ConvTypeGroup || c.IsZero() {
		return 0, false
	}
	return c.groupID, true
}

func parseCanonicalPositiveUint64(s string) (uint64, bool) {
	if s == "" || s[0] == '0' {
		return 0, false
	}
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil || v == 0 {
		return 0, false
	}
	if strconv.FormatUint(v, 10) != s {
		return 0, false
	}
	return v, true
}
