package command_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/group/internal/domain/event"
	"github.com/hxf/im-ddd/services/group/internal/domain/model"
	"github.com/hxf/im-ddd/services/group/internal/usecase/command"
	"github.com/hxf/im-ddd/services/group/internal/usecase/port/inbound"
	"github.com/hxf/im-ddd/services/group/internal/usecase/port/outbound"
	"github.com/hxf/im-ddd/services/group/internal/usecase/query"
)

type memGroupRepo struct {
	byID map[uint64]*model.Group
}

func (r *memGroupRepo) Create(_ context.Context, g *model.Group) error {
	cp := *g
	r.byID[g.GroupID] = &cp
	return nil
}

func (r *memGroupRepo) FindByID(_ context.Context, id uint64) (*model.Group, error) {
	g, ok := r.byID[id]
	if !ok {
		return nil, model.ErrGroupNotFound
	}
	cp := *g
	return &cp, nil
}

func (r *memGroupRepo) UpdateWithOptimisticLock(_ context.Context, g *model.Group) error {
	cur, ok := r.byID[g.GroupID]
	if !ok {
		return model.ErrGroupNotFound
	}
	if cur.Version != g.Version {
		return model.ErrOptimisticLockConflict
	}
	g.Version++
	cp := *g
	r.byID[g.GroupID] = &cp
	return nil
}

type memberKey struct{ gid, uid uint64 }

type memMemberRepo struct {
	byKey map[memberKey]*model.GroupMember
	groups *memGroupRepo
}

func (r *memMemberRepo) BatchUpsert(_ context.Context, members []*model.GroupMember) error {
	for _, m := range members {
		cp := *m
		r.byKey[memberKey{m.GroupID, m.UserID}] = &cp
	}
	return nil
}

func (r *memMemberRepo) Find(_ context.Context, gid, uid uint64) (*model.GroupMember, error) {
	m, ok := r.byKey[memberKey{gid, uid}]
	if !ok {
		return nil, model.ErrMemberNotFound
	}
	cp := *m
	return &cp, nil
}

func (r *memMemberRepo) FindByGroupAndUsers(_ context.Context, gid uint64, uids []uint64) ([]*model.GroupMember, error) {
	var out []*model.GroupMember
	for _, uid := range uids {
		if m, ok := r.byKey[memberKey{gid, uid}]; ok {
			cp := *m
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (r *memMemberRepo) Update(_ context.Context, m *model.GroupMember) error {
	cp := *m
	r.byKey[memberKey{m.GroupID, m.UserID}] = &cp
	return nil
}

func (r *memMemberRepo) ListActiveMemberIDs(_ context.Context, gid uint64) ([]uint64, error) {
	var out []uint64
	for k, m := range r.byKey {
		if k.gid == gid && m.IsActive() {
			out = append(out, m.UserID)
		}
	}
	return out, nil
}

func (r *memMemberRepo) ListActiveMembers(_ context.Context, gid uint64) ([]*outbound.GroupMemberRecord, error) {
	var out []*outbound.GroupMemberRecord
	for k, m := range r.byKey {
		if k.gid == gid && m.IsActive() {
			out = append(out, &outbound.GroupMemberRecord{
				UserID:     m.UserID,
				Role:       m.Role,
				MutedUntil: m.MutedUntil,
				JoinedAt:   m.JoinedAt,
			})
		}
	}
	return out, nil
}

func (r *memMemberRepo) ListUserGroups(_ context.Context, uid uint64) ([]*model.Group, error) {
	var out []*model.Group
	for k, m := range r.byKey {
		if k.uid == uid && m.IsActive() {
			if g, ok := r.groups.byID[k.gid]; ok && g.Status == model.GroupStatusActive {
				cp := *g
				out = append(out, &cp)
			}
		}
	}
	return out, nil
}

type fakeOutbox struct{ events []ddd.DomainEvent }

func (f *fakeOutbox) SaveEvents(_ context.Context, evs []ddd.DomainEvent) error {
	f.events = append(f.events, evs...)
	return nil
}

func (f *fakeOutbox) checkChange(t *testing.T, groupID uint64, action string, version int64, count uint32, oldMode, mode model.FanoutMode) {
	t.Helper()
	wantEvents := 1
	if oldMode != mode {
		wantEvents++
	}
	if len(f.events) != wantEvents {
		t.Fatalf("%s v%d: got %d events, want %d", action, version, len(f.events), wantEvents)
	}
	member, ok := f.events[0].(event.GroupMemberChangedDomainEvent)
	if !ok || member.GroupID != groupID || member.Action != action || member.GroupVersion != version ||
		member.MemberCount != count || member.FanoutMode != int16(mode) {
		t.Fatalf("%s v%d: unexpected member event: %+v", action, version, f.events[0])
	}
	if oldMode != mode {
		scale, ok := f.events[1].(event.GroupScaleModeChangedDomainEvent)
		if !ok || scale.GroupID != groupID || scale.GroupVersion != version || scale.MemberCount != count ||
			scale.OldMode != int16(oldMode) || scale.NewMode != int16(mode) {
			t.Fatalf("%s v%d: unexpected scale event: %+v", action, version, f.events[1])
		}
	}
	f.events = nil
}

type fakeNotifier struct{ count int }

func (f *fakeNotifier) Notify() { f.count++ }

type fakeCache struct {
	invalidated int
	metaUpdates int
}

func (c *fakeCache) GetMembers(context.Context, uint64) ([]uint64, bool, error) { return nil, false, nil }
func (c *fakeCache) SetMembers(context.Context, uint64, []uint64) error        { return nil }
func (c *fakeCache) InvalidateMembers(context.Context, uint64) error {
	c.invalidated++
	return nil
}
func (c *fakeCache) GetMeta(context.Context, uint64) (*outbound.GroupMetaCacheEntry, bool, error) {
	return nil, false, nil
}
func (c *fakeCache) SetMeta(context.Context, uint64, outbound.GroupMetaCacheEntry) error {
	c.metaUpdates++
	return nil
}
func (c *fakeCache) InvalidateMeta(context.Context, uint64) error { return nil }

type seqIDGen struct{ n atomic.Uint64 }

func (g *seqIDGen) NextID() (uint64, error) { return g.n.Add(100), nil }

func TestGroupCommandLifecycleAndScaleEvents(t *testing.T) {
	ctx := context.Background()
	clk := ddd.NewFixedClock(time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC))
	groupRepo := &memGroupRepo{byID: make(map[uint64]*model.Group)}
	memberRepo := &memMemberRepo{byKey: make(map[memberKey]*model.GroupMember), groups: groupRepo}
	ob := &fakeOutbox{}
	notifier := &fakeNotifier{}
	cache := &fakeCache{}
	idGen := &seqIDGen{}

	// Configure small threshold=3, hysteresis=2 to test full scale-up and scale-down flow.
	cmd := command.NewHandler(
		groupRepo,
		memberRepo,
		cache,
		ob,
		notifier,
		idGen,
		nil,
		command.ScalingConfig{
			MaxMembers:            100,
			ReadFanoutThreshold:   3,
			WriteFanoutHysteresis: 2,
		},
		clk,
		nil,
	)
	qry := query.NewHandler(groupRepo, memberRepo, memberRepo, cache, clk, nil)

	// 1. Create group with owner=1 and initial members [1, 2, 2, 3] -> deduplicates to [1, 2, 3] (count=3, WriteFanout).
	g, err := cmd.CreateGroup(ctx, inbound.CreateGroupCommand{
		OwnerID:   1,
		Name:      "Alpha",
		MemberIDs: []uint64{1, 2, 2, 3},
	})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	if g.MemberCount != 3 || g.FanoutMode != model.FanoutModeWrite {
		t.Fatalf("expected 3 members WriteFanout, got count=%d mode=%v", g.MemberCount, g.FanoutMode)
	}
	ob.checkChange(t, g.GroupID, event.ActionCreated, 1, 3, model.FanoutModeWrite, model.FanoutModeWrite)

	// 2. Invite user 4 -> count=4 > 3 => triggers JOINED + GroupScaleModeChanged(Write->Read).
	g, err = cmd.InviteMembers(ctx, inbound.InviteMembersCommand{
		GroupID:    g.GroupID,
		OperatorID: 1,
		MemberIDs:  []uint64{2, 4}, // 2 already active, only 4 added
	})
	if err != nil {
		t.Fatalf("InviteMembers: %v", err)
	}
	if g.MemberCount != 4 || g.FanoutMode != model.FanoutModeRead {
		t.Fatalf("expected 4 members ReadFanout, got count=%d mode=%v", g.MemberCount, g.FanoutMode)
	}
	ob.checkChange(t, g.GroupID, event.ActionJoined, 2, 4, model.FanoutModeWrite, model.FanoutModeRead)

	// 3. Owner cannot leave directly.
	if err := cmd.LeaveGroup(ctx, inbound.LeaveGroupCommand{GroupID: g.GroupID, UserID: 1}); !errors.Is(err, model.ErrOwnerCannotLeave) {
		t.Fatalf("expected ErrOwnerCannotLeave, got %v", err)
	}

	// 4. Kick user 4 -> count=3 (stays ReadFanout), Leave user 3 -> count=2 (stays ReadFanout, not < 2), Leave user 2 -> count=1 (< 2 => downgrades to WriteFanout!).
	if err := cmd.KickMember(ctx, inbound.KickMemberCommand{GroupID: g.GroupID, OperatorID: 1, TargetUserID: 4}); err != nil {
		t.Fatalf("KickMember: %v", err)
	}
	ob.checkChange(t, g.GroupID, event.ActionKicked, 3, 3, model.FanoutModeRead, model.FanoutModeRead)
	if err := cmd.LeaveGroup(ctx, inbound.LeaveGroupCommand{GroupID: g.GroupID, UserID: 3}); err != nil {
		t.Fatalf("LeaveGroup(3): %v", err)
	}
	ob.checkChange(t, g.GroupID, event.ActionLeft, 4, 2, model.FanoutModeRead, model.FanoutModeRead)
	gMid, _ := qry.GetGroup(ctx, g.GroupID)
	if gMid.FanoutMode != model.FanoutModeRead {
		t.Fatalf("at count=2 with hysteresis=2, expected still ReadFanout, got %v", gMid.FanoutMode)
	}

	if err := cmd.LeaveGroup(ctx, inbound.LeaveGroupCommand{GroupID: g.GroupID, UserID: 2}); err != nil {
		t.Fatalf("LeaveGroup(2): %v", err)
	}
	ob.checkChange(t, g.GroupID, event.ActionLeft, 5, 1, model.FanoutModeRead, model.FanoutModeWrite)
	gLow, _ := qry.GetGroup(ctx, g.GroupID)
	if gLow.FanoutMode != model.FanoutModeWrite || gLow.MemberCount != 1 {
		t.Fatalf("at count=1 (<2), expected WriteFanout, got count=%d mode=%v", gLow.MemberCount, gLow.FanoutMode)
	}

	// 5. Re-invite user 2 (previously left -> rejoin), transfer ownership 1 -> 2, then old owner 1 can leave!
	if _, err := cmd.InviteMembers(ctx, inbound.InviteMembersCommand{
		GroupID:    g.GroupID,
		OperatorID: 1,
		MemberIDs:  []uint64{2},
	}); err != nil {
		t.Fatalf("re-invite user 2: %v", err)
	}
	ob.checkChange(t, g.GroupID, event.ActionJoined, 6, 2, model.FanoutModeWrite, model.FanoutModeWrite)
	if err := cmd.TransferOwner(ctx, inbound.TransferOwnerCommand{GroupID: g.GroupID, OwnerID: 1, NewOwnerID: 2}); err != nil {
		t.Fatalf("TransferOwner: %v", err)
	}
	if err := cmd.LeaveGroup(ctx, inbound.LeaveGroupCommand{GroupID: g.GroupID, UserID: 1}); err != nil {
		t.Fatalf("former owner should be able to leave after transfer: %v", err)
	}
	// Transferring ownership consumed version 7 without changing membership.
	ob.checkChange(t, g.GroupID, event.ActionLeft, 8, 1, model.FanoutModeWrite, model.FanoutModeWrite)

	// CheckCanSendGroup: user 1 (left) denied, user 2 (new owner) allowed even when mute_all=true.
	if err := cmd.SetMuteAll(ctx, inbound.SetMuteAllCommand{GroupID: g.GroupID, OperatorID: 2, MuteAll: true}); err != nil {
		t.Fatalf("SetMuteAll: %v", err)
	}
	if res, err := qry.CheckCanSendGroup(ctx, g.GroupID, 1); err != nil || res.Allowed {
		t.Fatalf("expected former member 1 denied, got %+v, %v", res, err)
	}
	if res, err := qry.CheckCanSendGroup(ctx, g.GroupID, 2); err != nil || !res.Allowed {
		t.Fatalf("expected new owner 2 allowed during mute_all, got %+v, %v", res, err)
	}
}

func TestGroupCreatedInReadFanoutAndScaledDownByKick(t *testing.T) {
	ctx := context.Background()
	groups := &memGroupRepo{byID: make(map[uint64]*model.Group)}
	members := &memMemberRepo{byKey: make(map[memberKey]*model.GroupMember), groups: groups}
	ob := &fakeOutbox{}
	cmd := command.NewHandler(groups, members, nil, ob, nil, &seqIDGen{}, nil,
		command.ScalingConfig{ReadFanoutThreshold: 3, WriteFanoutHysteresis: 2}, nil, nil)
	g, err := cmd.CreateGroup(ctx, inbound.CreateGroupCommand{OwnerID: 1, Name: "Large", MemberIDs: []uint64{2, 3, 4}})
	if err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	ob.checkChange(t, g.GroupID, event.ActionCreated, 1, 4, model.FanoutModeWrite, model.FanoutModeRead)
	for _, step := range []struct {
		uid     uint64
		version int64
		count   uint32
		mode    model.FanoutMode
	}{
		{4, 2, 3, model.FanoutModeRead},
		{3, 3, 2, model.FanoutModeRead},
		{2, 4, 1, model.FanoutModeWrite},
	} {
		if err := cmd.KickMember(ctx, inbound.KickMemberCommand{GroupID: g.GroupID, OperatorID: 1, TargetUserID: step.uid}); err != nil {
			t.Fatalf("KickMember(%d): %v", step.uid, err)
		}
		ob.checkChange(t, g.GroupID, event.ActionKicked, step.version, step.count, model.FanoutModeRead, step.mode)
	}
}
