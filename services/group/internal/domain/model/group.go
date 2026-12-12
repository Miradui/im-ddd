package model

import (
	"strings"
	"time"
	"unicode/utf8"

	"github.com/hxf/im-ddd/pkg/ddd"
)

const (
	DefaultMaxMembers           uint32 = 5000
	DefaultReadFanoutThreshold  uint32 = 500
	DefaultWriteFanoutHysteresis uint32 = 400

	minGroupNameRunes = 1
	maxGroupNameRunes = 64
	maxAvatarLen      = 512
)

// FanoutMode specifies message/conversation fanout strategy for a group.
type FanoutMode int16

const (
	FanoutModeUnspecified FanoutMode = 0
	FanoutModeWrite       FanoutMode = 1 // <= readThreshold (WriteFanout)
	FanoutModeRead        FanoutMode = 2 // > readThreshold (ReadFanout)
)

// GroupStatus represents the lifecycle state of a Group aggregate.
type GroupStatus int16

const (
	GroupStatusActive    GroupStatus = 1
	GroupStatusDismissed GroupStatus = 2
)

// String returns the canonical proto status string.
func (s GroupStatus) String() string {
	switch s {
	case GroupStatusActive:
		return "ACTIVE"
	case GroupStatusDismissed:
		return "DISMISSED"
	default:
		return "UNKNOWN"
	}
}

// Group is the aggregate root protecting group metadata, ownership, capacity, and fanout scaling mode.
// Member rows live in the separate GroupMember aggregate to avoid giant-aggregate contention.
type Group struct {
	ddd.AggregateRoot

	GroupID     uint64
	Name        string
	Avatar      string
	OwnerID     uint64
	MemberCount uint32
	MaxMembers  uint32
	FanoutMode  FanoutMode
	MuteAll     bool
	Status      GroupStatus
	Version     int64
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

// NewGroup validates invariants and creates a new ACTIVE Group aggregate.
// If initialMemberCount exceeds readThreshold, the group starts directly in FanoutModeRead.
func NewGroup(
	groupID uint64,
	ownerID uint64,
	name string,
	avatar string,
	initialMemberCount uint32,
	maxMembers uint32,
	readThreshold uint32,
	now time.Time,
) (*Group, error) {
	if groupID == 0 {
		return nil, ErrInvalidGroupID
	}
	if ownerID == 0 {
		return nil, ErrInvalidUserID
	}

	trimmedName := strings.TrimSpace(name)
	nameLen := utf8.RuneCountInString(trimmedName)
	if nameLen < minGroupNameRunes || nameLen > maxGroupNameRunes {
		return nil, ErrInvalidGroupName
	}

	trimmedAvatar := strings.TrimSpace(avatar)
	if len(trimmedAvatar) > maxAvatarLen {
		return nil, ErrInvalidGroupAvatar
	}

	if maxMembers == 0 {
		maxMembers = DefaultMaxMembers
	}
	if initialMemberCount == 0 {
		initialMemberCount = 1
	}
	if initialMemberCount > maxMembers {
		return nil, ErrGroupMemberLimitExceeded
	}

	mode := FanoutModeWrite
	if readThreshold > 0 && initialMemberCount > readThreshold {
		mode = FanoutModeRead
	}

	ts := now.UTC()
	return &Group{
		GroupID:     groupID,
		Name:        trimmedName,
		Avatar:      trimmedAvatar,
		OwnerID:     ownerID,
		MemberCount: initialMemberCount,
		MaxMembers:  maxMembers,
		FanoutMode:  mode,
		MuteAll:     false,
		Status:      GroupStatusActive,
		Version:     1,
		CreatedAt:   ts,
		UpdatedAt:   ts,
	}, nil
}

// ReconstructGroup hydrates a Group aggregate from persistence.
func ReconstructGroup(
	groupID uint64,
	name string,
	avatar string,
	ownerID uint64,
	memberCount uint32,
	maxMembers uint32,
	fanoutMode FanoutMode,
	muteAll bool,
	status GroupStatus,
	version int64,
	createdAt time.Time,
	updatedAt time.Time,
) *Group {
	return &Group{
		GroupID:     groupID,
		Name:        name,
		Avatar:      avatar,
		OwnerID:     ownerID,
		MemberCount: memberCount,
		MaxMembers:  maxMembers,
		FanoutMode:  fanoutMode,
		MuteAll:     muteAll,
		Status:      status,
		Version:     version,
		CreatedAt:   createdAt.UTC(),
		UpdatedAt:   updatedAt.UTC(),
	}
}

// EnsureActive verifies the group has not been dismissed.
func (g *Group) EnsureActive() error {
	if g == nil {
		return ErrGroupNotFound
	}
	if g.Status != GroupStatusActive {
		return ErrGroupDismissed
	}
	return nil
}

// AdjustMemberCount updates MemberCount by delta, enforces [0, MaxMembers], and transitions
// FanoutMode using hysteresis thresholds (> readThreshold => ReadFanout; < writeHysteresis => WriteFanout).
func (g *Group) AdjustMemberCount(
	delta int,
	readThreshold uint32,
	writeHysteresis uint32,
) (modeChanged bool, oldMode FanoutMode, newMode FanoutMode, err error) {
	if err := g.EnsureActive(); err != nil {
		return false, g.FanoutMode, g.FanoutMode, err
	}

	next := int64(g.MemberCount) + int64(delta)
	if next < 0 {
		return false, g.FanoutMode, g.FanoutMode, ErrInvalidMemberCount
	}
	if uint64(next) > uint64(g.MaxMembers) {
		return false, g.FanoutMode, g.FanoutMode, ErrGroupMemberLimitExceeded
	}

	g.MemberCount = uint32(next)
	oldMode = g.FanoutMode
	newMode = g.FanoutMode

	switch g.FanoutMode {
	case FanoutModeWrite:
		if readThreshold > 0 && g.MemberCount > readThreshold {
			newMode = FanoutModeRead
		}
	case FanoutModeRead:
		if writeHysteresis > 0 && g.MemberCount < writeHysteresis {
			newMode = FanoutModeWrite
		}
	}

	if newMode != oldMode {
		g.FanoutMode = newMode
		modeChanged = true
	}
	return modeChanged, oldMode, newMode, nil
}

// TransferOwnership transfers the group owner role from currentOwner to newOwner.
func (g *Group) TransferOwnership(currentOwner, newOwner uint64, now time.Time) error {
	if err := g.EnsureActive(); err != nil {
		return err
	}
	if currentOwner == 0 || currentOwner != g.OwnerID {
		return ErrNotGroupOwner
	}
	if newOwner == 0 || newOwner == currentOwner {
		return ErrInvalidTransferTarget
	}
	g.OwnerID = newOwner
	g.UpdatedAt = now.UTC()
	return nil
}

// SetMuteAll toggles group-wide mute mode.
func (g *Group) SetMuteAll(muteAll bool, now time.Time) error {
	if err := g.EnsureActive(); err != nil {
		return err
	}
	g.MuteAll = muteAll
	g.UpdatedAt = now.UTC()
	return nil
}

// Touch updates UpdatedAt timestamp.
func (g *Group) Touch(now time.Time) {
	g.UpdatedAt = now.UTC()
}
