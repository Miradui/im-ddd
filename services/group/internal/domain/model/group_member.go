package model

import (
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
)

const (
	ReasonGroupNotFound  = "group not found"
	ReasonGroupDismissed = "group is dismissed"
	ReasonNotGroupMember = "not a group member"
	ReasonMemberMuted    = "member is muted"
	ReasonGroupMuteAll   = "group is muted for all members"
)

// GroupRole defines the strict authority hierarchy: Owner(3) > Admin(2) > Member(1).
type GroupRole int16

const (
	GroupRoleUnspecified GroupRole = 0
	GroupRoleMember      GroupRole = 1
	GroupRoleAdmin       GroupRole = 2
	GroupRoleOwner       GroupRole = 3
)

// IsValid reports whether r is a valid assigned group role.
func (r GroupRole) IsValid() bool {
	return r == GroupRoleMember || r == GroupRoleAdmin || r == GroupRoleOwner
}

// MemberStatus tracks whether a member is active, left, or kicked.
type MemberStatus int16

const (
	MemberStatusActive MemberStatus = 1
	MemberStatusLeft   MemberStatus = 2
	MemberStatusKicked MemberStatus = 3
)

// GroupMember is the independent aggregate root keyed by (GroupID, UserID).
type GroupMember struct {
	ddd.AggregateRoot

	GroupID    uint64
	UserID     uint64
	Role       GroupRole
	MutedUntil *time.Time
	JoinSeq    uint64
	Status     MemberStatus
	JoinedAt   time.Time
	UpdatedAt  time.Time
}

// NewGroupMember constructs an active GroupMember aggregate.
func NewGroupMember(groupID, userID uint64, role GroupRole, now time.Time) (*GroupMember, error) {
	if groupID == 0 {
		return nil, ErrInvalidGroupID
	}
	if userID == 0 {
		return nil, ErrInvalidUserID
	}
	if !role.IsValid() {
		return nil, ErrInvalidRole
	}
	ts := now.UTC()
	return &GroupMember{
		GroupID:   groupID,
		UserID:    userID,
		Role:      role,
		Status:    MemberStatusActive,
		JoinedAt:  ts,
		UpdatedAt: ts,
	}, nil
}

// ReconstructGroupMember hydrates a GroupMember aggregate from persistence.
func ReconstructGroupMember(
	groupID uint64,
	userID uint64,
	role GroupRole,
	mutedUntil *time.Time,
	joinSeq uint64,
	status MemberStatus,
	joinedAt time.Time,
	updatedAt time.Time,
) *GroupMember {
	var mutedCopy *time.Time
	if mutedUntil != nil {
		t := mutedUntil.UTC()
		mutedCopy = &t
	}
	return &GroupMember{
		GroupID:    groupID,
		UserID:     userID,
		Role:       role,
		MutedUntil: mutedCopy,
		JoinSeq:    joinSeq,
		Status:     status,
		JoinedAt:   joinedAt.UTC(),
		UpdatedAt:  updatedAt.UTC(),
	}
}

// IsActive reports whether the member currently belongs to the group.
func (m *GroupMember) IsActive() bool {
	return m != nil && m.Status == MemberStatusActive
}

// CanManage reports whether this member has strictly higher authority than targetRole (Owner > Admin > Member).
func (m *GroupMember) CanManage(targetRole GroupRole) bool {
	if !m.IsActive() || !targetRole.IsValid() {
		return false
	}
	return m.Role > targetRole
}

// CanManageGroupSettings reports whether this member may toggle group-level settings such as MuteAll.
func (m *GroupMember) CanManageGroupSettings() bool {
	return m.IsActive() && (m.Role == GroupRoleOwner || m.Role == GroupRoleAdmin)
}

// IsMuted reports whether this member is currently barred from speaking,
// accounting for both individual mute and group-wide mute (Owner and Admin are exempt from mute_all).
func (m *GroupMember) IsMuted(groupMuteAll bool, now time.Time) bool {
	if m == nil {
		return false
	}
	if m.MutedUntil != nil && m.MutedUntil.After(now.UTC()) {
		return true
	}
	if groupMuteAll && m.Role == GroupRoleMember {
		return true
	}
	return false
}

// CheckCanSend evaluates whether this member may send a message to group at time now.
func (m *GroupMember) CheckCanSend(group *Group, now time.Time) (bool, string) {
	if group == nil {
		return false, ReasonGroupNotFound
	}
	if group.Status != GroupStatusActive {
		return false, ReasonGroupDismissed
	}
	if !m.IsActive() {
		return false, ReasonNotGroupMember
	}
	if m.MutedUntil != nil && m.MutedUntil.After(now.UTC()) {
		return false, ReasonMemberMuted
	}
	if group.MuteAll && m.Role == GroupRoleMember {
		return false, ReasonGroupMuteAll
	}
	return true, ""
}

// Mute sets or clears this member's individual mute expiration, enforcing strict role hierarchy.
func (m *GroupMember) Mute(operator *GroupMember, until *time.Time, now time.Time) error {
	if !m.IsActive() {
		return ErrMemberNotFound
	}
	if operator == nil || !operator.CanManage(m.Role) {
		return ErrPermissionDenied
	}
	ts := now.UTC()
	if until != nil && until.UTC().After(ts) {
		u := until.UTC()
		m.MutedUntil = &u
	} else {
		m.MutedUntil = nil
	}
	m.UpdatedAt = ts
	return nil
}

// Kick removes this member from the group, enforcing strict role hierarchy.
func (m *GroupMember) Kick(operator *GroupMember, now time.Time) error {
	if !m.IsActive() {
		return ErrMemberNotFound
	}
	if operator == nil || !operator.CanManage(m.Role) {
		return ErrPermissionDenied
	}
	ts := now.UTC()
	m.Status = MemberStatusKicked
	m.MutedUntil = nil
	m.UpdatedAt = ts
	return nil
}

// Leave transitions an active member to Left. Owners must transfer ownership before leaving.
func (m *GroupMember) Leave(now time.Time) error {
	if !m.IsActive() {
		return ErrMemberNotFound
	}
	if m.Role == GroupRoleOwner {
		return ErrOwnerCannotLeave
	}
	ts := now.UTC()
	m.Status = MemberStatusLeft
	m.MutedUntil = nil
	m.UpdatedAt = ts
	return nil
}

// Rejoin reactivates a previously Left or Kicked member as a regular Member.
func (m *GroupMember) Rejoin(now time.Time) {
	ts := now.UTC()
	m.Role = GroupRoleMember
	m.Status = MemberStatusActive
	m.MutedUntil = nil
	m.JoinedAt = ts
	m.UpdatedAt = ts
}

// ChangeRole updates an active member's role.
func (m *GroupMember) ChangeRole(newRole GroupRole, now time.Time) error {
	if !m.IsActive() {
		return ErrMemberNotFound
	}
	if !newRole.IsValid() {
		return ErrInvalidRole
	}
	m.Role = newRole
	m.UpdatedAt = now.UTC()
	return nil
}
