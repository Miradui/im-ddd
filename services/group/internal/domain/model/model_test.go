package model_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hxf/im-ddd/services/group/internal/domain/model"
)

func TestGroupCreationAndHysteresisScaling(t *testing.T) {
	now := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)

	// Invalid names rejected.
	if _, err := model.NewGroup(1, 10, "   ", "", 1, 5000, 500, now); !errors.Is(err, model.ErrInvalidGroupName) {
		t.Fatalf("expected ErrInvalidGroupName for blank name, got %v", err)
	}
	if _, err := model.NewGroup(1, 10, strings.Repeat("x", 65), "", 1, 5000, 500, now); !errors.Is(err, model.ErrInvalidGroupName) {
		t.Fatalf("expected ErrInvalidGroupName for 65-rune name, got %v", err)
	}

	// Creation exceeding readThreshold starts directly in ReadFanout.
	large, err := model.NewGroup(100, 10, "Big Group", "", 6, 5000, 5, now)
	if err != nil {
		t.Fatalf("NewGroup large: %v", err)
	}
	if large.FanoutMode != model.FanoutModeRead {
		t.Fatalf("expected initial ReadFanout for 6 > 5, got %v", large.FanoutMode)
	}

	// Standard hysteresis test: threshold=500, hysteresis=400.
	g, err := model.NewGroup(200, 10, "Core Team", "", 500, 5000, 500, now)
	if err != nil {
		t.Fatalf("NewGroup: %v", err)
	}
	if g.FanoutMode != model.FanoutModeWrite {
		t.Fatalf("at exact threshold 500, expected WriteFanout, got %v", g.FanoutMode)
	}

	// 500 -> 501: upgrades WriteFanout -> ReadFanout.
	changed, oldMode, newMode, err := g.AdjustMemberCount(1, 500, 400)
	if err != nil || !changed || oldMode != model.FanoutModeWrite || newMode != model.FanoutModeRead {
		t.Fatalf("expected upgrade Write->Read at 501, got changed=%v old=%v new=%v err=%v", changed, oldMode, newMode, err)
	}

	// 501 -> 500: stays ReadFanout (anti-flapping hysteresis band [400, 500]).
	changed, oldMode, newMode, err = g.AdjustMemberCount(-1, 500, 400)
	if err != nil || changed || newMode != model.FanoutModeRead {
		t.Fatalf("expected no downgrade at 500, got changed=%v old=%v new=%v err=%v", changed, oldMode, newMode, err)
	}

	// 500 -> 400: still stays ReadFanout (requires strictly < 400).
	changed, _, newMode, err = g.AdjustMemberCount(-100, 500, 400)
	if err != nil || changed || newMode != model.FanoutModeRead {
		t.Fatalf("expected no downgrade at 400, got changed=%v new=%v err=%v", changed, newMode, err)
	}

	// 400 -> 399: downgrades ReadFanout -> WriteFanout.
	changed, oldMode, newMode, err = g.AdjustMemberCount(-1, 500, 400)
	if err != nil || !changed || oldMode != model.FanoutModeRead || newMode != model.FanoutModeWrite {
		t.Fatalf("expected downgrade Read->Write at 399, got changed=%v old=%v new=%v err=%v", changed, oldMode, newMode, err)
	}

	// 399 -> 450: stays WriteFanout (anti-flapping upward until > 500).
	changed, _, newMode, err = g.AdjustMemberCount(51, 500, 400)
	if err != nil || changed || newMode != model.FanoutModeWrite {
		t.Fatalf("expected stay WriteFanout at 450, got changed=%v new=%v err=%v", changed, newMode, err)
	}

	// Exceeding MaxMembers rejected without mutating count.
	if _, _, _, err := g.AdjustMemberCount(4600, 500, 400); !errors.Is(err, model.ErrGroupMemberLimitExceeded) {
		t.Fatalf("expected ErrGroupMemberLimitExceeded, got %v", err)
	}
	if g.MemberCount != 450 {
		t.Fatalf("member count should remain 450 after failed adjust, got %d", g.MemberCount)
	}

	// Dropping below 0 rejected.
	if _, _, _, err := g.AdjustMemberCount(-451, 500, 400); !errors.Is(err, model.ErrInvalidMemberCount) {
		t.Fatalf("expected ErrInvalidMemberCount, got %v", err)
	}
}

func TestOwnerCannotLeaveDirectly(t *testing.T) {
	now := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)

	owner, err := model.NewGroupMember(1, 100, model.GroupRoleOwner, now)
	if err != nil {
		t.Fatalf("NewGroupMember owner: %v", err)
	}
	if err := owner.Leave(now.Add(time.Minute)); !errors.Is(err, model.ErrOwnerCannotLeave) {
		t.Fatalf("expected ErrOwnerCannotLeave, got %v", err)
	} else if !strings.Contains(err.Error(), "owner must transfer ownership before leaving") {
		t.Fatalf("unexpected owner leave error message: %q", err.Error())
	}

	// Regular member and admin can leave.
	admin, _ := model.NewGroupMember(1, 101, model.GroupRoleAdmin, now)
	if err := admin.Leave(now.Add(time.Minute)); err != nil {
		t.Fatalf("admin should be able to leave: %v", err)
	}
	if admin.Status != model.MemberStatusLeft {
		t.Fatalf("expected MemberStatusLeft, got %v", admin.Status)
	}

	member, _ := model.NewGroupMember(1, 102, model.GroupRoleMember, now)
	if err := member.Leave(now.Add(time.Minute)); err != nil {
		t.Fatalf("member should be able to leave: %v", err)
	}
	if member.Status != model.MemberStatusLeft {
		t.Fatalf("expected MemberStatusLeft, got %v", member.Status)
	}
}

func TestRolePermissionMatrix(t *testing.T) {
	now := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)

	owner, _ := model.NewGroupMember(1, 1, model.GroupRoleOwner, now)
	admin, _ := model.NewGroupMember(1, 2, model.GroupRoleAdmin, now)
	member, _ := model.NewGroupMember(1, 3, model.GroupRoleMember, now)
	leftOwner, _ := model.NewGroupMember(1, 4, model.GroupRoleOwner, now)
	leftOwner.Status = model.MemberStatusLeft

	cases := []struct {
		name     string
		operator *model.GroupMember
		target   model.GroupRole
		want     bool
	}{
		{"owner manages owner", owner, model.GroupRoleOwner, false},
		{"owner manages admin", owner, model.GroupRoleAdmin, true},
		{"owner manages member", owner, model.GroupRoleMember, true},
		{"admin manages owner", admin, model.GroupRoleOwner, false},
		{"admin manages admin", admin, model.GroupRoleAdmin, false},
		{"admin manages member", admin, model.GroupRoleMember, true},
		{"member manages owner", member, model.GroupRoleOwner, false},
		{"member manages admin", member, model.GroupRoleAdmin, false},
		{"member manages member", member, model.GroupRoleMember, false},
		{"inactive owner manages member", leftOwner, model.GroupRoleMember, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.operator.CanManage(tc.target); got != tc.want {
				t.Fatalf("%s: want %v, got %v", tc.name, tc.want, got)
			}
		})
	}

	// Verify Kick and Mute enforce the matrix.
	targetAdmin, _ := model.NewGroupMember(1, 20, model.GroupRoleAdmin, now)
	if err := targetAdmin.Kick(admin, now); !errors.Is(err, model.ErrPermissionDenied) {
		t.Fatalf("admin should not kick admin, got %v", err)
	}
	until := now.Add(10 * time.Minute)
	if err := targetAdmin.Mute(admin, &until, now); !errors.Is(err, model.ErrPermissionDenied) {
		t.Fatalf("admin should not mute admin, got %v", err)
	}
	if err := targetAdmin.Mute(owner, &until, now); err != nil {
		t.Fatalf("owner should mute admin: %v", err)
	}
	if err := targetAdmin.Kick(owner, now); err != nil {
		t.Fatalf("owner should kick admin: %v", err)
	}
}

func TestMuteAllExemptionAndCheckCanSend(t *testing.T) {
	now := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)

	g, err := model.NewGroup(1, 10, "Engineering", "", 3, 5000, 500, now)
	if err != nil {
		t.Fatalf("NewGroup: %v", err)
	}
	if err := g.SetMuteAll(true, now); err != nil {
		t.Fatalf("SetMuteAll: %v", err)
	}

	owner, _ := model.NewGroupMember(1, 10, model.GroupRoleOwner, now)
	admin, _ := model.NewGroupMember(1, 20, model.GroupRoleAdmin, now)
	member, _ := model.NewGroupMember(1, 30, model.GroupRoleMember, now)

	// Owner and Admin are exempt from mute_all.
	if owner.IsMuted(g.MuteAll, now) {
		t.Fatalf("owner must be exempt from mute_all")
	}
	if allowed, _ := owner.CheckCanSend(g, now); !allowed {
		t.Fatalf("owner should be allowed to send during mute_all")
	}
	if admin.IsMuted(g.MuteAll, now) {
		t.Fatalf("admin must be exempt from mute_all")
	}
	if allowed, _ := admin.CheckCanSend(g, now); !allowed {
		t.Fatalf("admin should be allowed to send during mute_all")
	}

	// Regular member is blocked by mute_all.
	if !member.IsMuted(g.MuteAll, now) {
		t.Fatalf("regular member must be muted during mute_all")
	}
	if allowed, reason := member.CheckCanSend(g, now); allowed || reason != model.ReasonGroupMuteAll {
		t.Fatalf("expected regular member denied by mute_all, got (%v, %q)", allowed, reason)
	}

	// Lift mute_all, apply individual mute to member.
	_ = g.SetMuteAll(false, now)
	until := now.Add(5 * time.Minute)
	if err := member.Mute(admin, &until, now); err != nil {
		t.Fatalf("admin mute member: %v", err)
	}
	if !member.IsMuted(false, now.Add(time.Minute)) {
		t.Fatalf("member should be individually muted")
	}
	if allowed, reason := member.CheckCanSend(g, now.Add(time.Minute)); allowed || reason != model.ReasonMemberMuted {
		t.Fatalf("expected individually muted denial, got (%v, %q)", allowed, reason)
	}

	// After mute expiration, member can speak again.
	if member.IsMuted(false, now.Add(6*time.Minute)) {
		t.Fatalf("member mute should have expired")
	}
	if allowed, _ := member.CheckCanSend(g, now.Add(6*time.Minute)); !allowed {
		t.Fatalf("member should be allowed after mute expires")
	}

	// TransferOwnership invariants.
	if err := g.TransferOwnership(20, 30, now); !errors.Is(err, model.ErrNotGroupOwner) {
		t.Fatalf("expected ErrNotGroupOwner, got %v", err)
	}
	if err := g.TransferOwnership(10, 10, now); !errors.Is(err, model.ErrInvalidTransferTarget) {
		t.Fatalf("expected ErrInvalidTransferTarget for self-transfer, got %v", err)
	}
	if err := g.TransferOwnership(10, 20, now); err != nil {
		t.Fatalf("TransferOwnership: %v", err)
	}
	if g.OwnerID != 20 {
		t.Fatalf("expected OwnerID=20, got %d", g.OwnerID)
	}
}
