package command

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/group/internal/domain/event"
	"github.com/hxf/im-ddd/services/group/internal/domain/model"
	"github.com/hxf/im-ddd/services/group/internal/usecase/port/inbound"
	"github.com/hxf/im-ddd/services/group/internal/usecase/port/outbound"
)

// ScalingConfig controls WriteFanout <-> ReadFanout hysteresis thresholds.
type ScalingConfig struct {
	MaxMembers            uint32
	ReadFanoutThreshold   uint32
	WriteFanoutHysteresis uint32
}

// Handler implements inbound.GroupCommandUseCase.
type Handler struct {
	groups   outbound.GroupRepository
	members  outbound.GroupMemberRepository
	cache    outbound.GroupCache
	outbox   outbound.OutboxWriter
	notifier outbound.OutboxNotifier
	idGen    outbound.IDGenerator
	tx       outbound.TxManager
	scaling  ScalingConfig
	clock    ddd.Clock
	logger   *slog.Logger
}

var _ inbound.GroupCommandUseCase = (*Handler)(nil)

// NewHandler constructs a Group command handler.
func NewHandler(
	groups outbound.GroupRepository,
	members outbound.GroupMemberRepository,
	cache outbound.GroupCache,
	outbox outbound.OutboxWriter,
	notifier outbound.OutboxNotifier,
	idGen outbound.IDGenerator,
	tx outbound.TxManager,
	scaling ScalingConfig,
	clock ddd.Clock,
	logger *slog.Logger,
) *Handler {
	if scaling.MaxMembers == 0 {
		scaling.MaxMembers = model.DefaultMaxMembers
	}
	if scaling.ReadFanoutThreshold == 0 {
		scaling.ReadFanoutThreshold = model.DefaultReadFanoutThreshold
	}
	if scaling.WriteFanoutHysteresis == 0 {
		if scaling.ReadFanoutThreshold <= model.DefaultWriteFanoutHysteresis {
			if scaling.ReadFanoutThreshold > 2 {
				scaling.WriteFanoutHysteresis = scaling.ReadFanoutThreshold - 2
			} else {
				scaling.WriteFanoutHysteresis = 1
			}
		} else {
			scaling.WriteFanoutHysteresis = model.DefaultWriteFanoutHysteresis
		}
	}
	if clock == nil {
		clock = ddd.SystemClock{}
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Handler{
		groups:   groups,
		members:  members,
		cache:    cache,
		outbox:   outbox,
		notifier: notifier,
		idGen:    idGen,
		tx:       tx,
		scaling:  scaling,
		clock:    clock,
		logger:   logger,
	}
}

func (h *Handler) CreateGroup(ctx context.Context, cmd inbound.CreateGroupCommand) (*inbound.GroupInfoDTO, error) {
	if cmd.OwnerID == 0 {
		return nil, model.ErrInvalidUserID
	}

	// Deduplicate initial member list with owner guaranteed first.
	seen := map[uint64]struct{}{cmd.OwnerID: {}}
	allMemberIDs := make([]uint64, 0, len(cmd.MemberIDs)+1)
	allMemberIDs = append(allMemberIDs, cmd.OwnerID)
	for _, uid := range cmd.MemberIDs {
		if uid == 0 {
			continue
		}
		if _, dup := seen[uid]; dup {
			continue
		}
		seen[uid] = struct{}{}
		allMemberIDs = append(allMemberIDs, uid)
	}

	groupID, err := h.idGen.NextID()
	if err != nil {
		return nil, fmt.Errorf("group/create: next id: %w", err)
	}

	now := h.clock.Now()
	group, err := model.NewGroup(
		groupID,
		cmd.OwnerID,
		cmd.Name,
		cmd.Avatar,
		uint32(len(allMemberIDs)),
		h.scaling.MaxMembers,
		h.scaling.ReadFanoutThreshold,
		now,
	)
	if err != nil {
		return nil, err
	}

	memberAggs := make([]*model.GroupMember, 0, len(allMemberIDs))
	for i, uid := range allMemberIDs {
		role := model.GroupRoleMember
		if i == 0 {
			role = model.GroupRoleOwner
		}
		m, err := model.NewGroupMember(groupID, uid, role, now)
		if err != nil {
			return nil, err
		}
		memberAggs = append(memberAggs, m)
	}

	events := make([]ddd.DomainEvent, 0, 2)
	events = append(events, event.NewGroupMemberChangedDomainEvent(
		uuid.NewString(),
		group.GroupID,
		event.ActionCreated,
		cmd.OwnerID,
		allMemberIDs,
		group.MemberCount,
		group.Version,
		int16(group.FanoutMode),
		now,
	))
	if group.FanoutMode == model.FanoutModeRead {
		events = append(events, event.NewGroupScaleModeChangedDomainEvent(
			uuid.NewString(),
			group.GroupID,
			int16(model.FanoutModeWrite),
			int16(model.FanoutModeRead),
			group.MemberCount,
			group.Version,
			now,
		))
	}

	if err := h.withinTx(ctx, func(txCtx context.Context) error {
		if err := h.groups.Create(txCtx, group); err != nil {
			return fmt.Errorf("group/create: insert group: %w", err)
		}
		if err := h.members.BatchUpsert(txCtx, memberAggs); err != nil {
			return fmt.Errorf("group/create: insert members: %w", err)
		}
		if h.outbox != nil {
			if err := h.outbox.SaveEvents(txCtx, events); err != nil {
				return fmt.Errorf("group/create: save outbox: %w", err)
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}

	if h.notifier != nil {
		h.notifier.Notify()
	}
	h.syncCacheAfterCreate(ctx, group, allMemberIDs)

	return toGroupInfoDTO(group), nil
}

func (h *Handler) InviteMembers(ctx context.Context, cmd inbound.InviteMembersCommand) (*inbound.GroupInfoDTO, error) {
	if cmd.GroupID == 0 {
		return nil, model.ErrInvalidGroupID
	}
	if cmd.OperatorID == 0 {
		return nil, model.ErrInvalidUserID
	}

	uniqueIDs := dedupePositiveIDs(cmd.MemberIDs)
	now := h.clock.Now()

	var (
		updatedGroup *model.Group
		wroteEvents  bool
	)

	if err := h.withinTx(ctx, func(txCtx context.Context) error {
		group, err := h.groups.FindByID(txCtx, cmd.GroupID)
		if err != nil {
			return err
		}
		if err := group.EnsureActive(); err != nil {
			return err
		}

		operator, err := h.members.Find(txCtx, cmd.GroupID, cmd.OperatorID)
		if err != nil {
			if errors.Is(err, model.ErrMemberNotFound) {
				return model.ErrPermissionDenied
			}
			return err
		}
		if !operator.IsActive() {
			return model.ErrPermissionDenied
		}

		if len(uniqueIDs) == 0 {
			updatedGroup = group
			return nil
		}

		existingList, err := h.members.FindByGroupAndUsers(txCtx, cmd.GroupID, uniqueIDs)
		if err != nil {
			return fmt.Errorf("group/invite: find existing members: %w", err)
		}
		existingByUID := make(map[uint64]*model.GroupMember, len(existingList))
		for _, m := range existingList {
			existingByUID[m.UserID] = m
		}

		toUpsert := make([]*model.GroupMember, 0, len(uniqueIDs))
		addedIDs := make([]uint64, 0, len(uniqueIDs))
		for _, uid := range uniqueIDs {
			if existing, ok := existingByUID[uid]; ok {
				if existing.IsActive() {
					continue
				}
				existing.Rejoin(now)
				toUpsert = append(toUpsert, existing)
				addedIDs = append(addedIDs, uid)
				continue
			}
			m, err := model.NewGroupMember(cmd.GroupID, uid, model.GroupRoleMember, now)
			if err != nil {
				return err
			}
			toUpsert = append(toUpsert, m)
			addedIDs = append(addedIDs, uid)
		}

		if len(addedIDs) == 0 {
			updatedGroup = group
			return nil
		}

		modeChanged, oldMode, newMode, err := group.AdjustMemberCount(
			len(addedIDs),
			h.scaling.ReadFanoutThreshold,
			h.scaling.WriteFanoutHysteresis,
		)
		if err != nil {
			return err
		}
		group.Touch(now)

		if err := h.members.BatchUpsert(txCtx, toUpsert); err != nil {
			return fmt.Errorf("group/invite: upsert members: %w", err)
		}
		if err := h.groups.UpdateWithOptimisticLock(txCtx, group); err != nil {
			return err
		}

		events := make([]ddd.DomainEvent, 0, 2)
		events = append(events, event.NewGroupMemberChangedDomainEvent(
			uuid.NewString(),
			group.GroupID,
			event.ActionJoined,
			cmd.OperatorID,
			addedIDs,
			group.MemberCount,
			group.Version,
			int16(group.FanoutMode),
			now,
		))
		if modeChanged {
			events = append(events, event.NewGroupScaleModeChangedDomainEvent(
				uuid.NewString(),
				group.GroupID,
				int16(oldMode),
				int16(newMode),
				group.MemberCount,
				group.Version,
				now,
			))
		}
		if h.outbox != nil {
			if err := h.outbox.SaveEvents(txCtx, events); err != nil {
				return fmt.Errorf("group/invite: save outbox: %w", err)
			}
			wroteEvents = true
		}

		updatedGroup = group
		return nil
	}); err != nil {
		return nil, err
	}

	if wroteEvents {
		if h.notifier != nil {
			h.notifier.Notify()
		}
		h.refreshCacheAfterMembershipChange(ctx, updatedGroup)
	}

	return toGroupInfoDTO(updatedGroup), nil
}

func (h *Handler) KickMember(ctx context.Context, cmd inbound.KickMemberCommand) error {
	if cmd.GroupID == 0 {
		return model.ErrInvalidGroupID
	}
	if cmd.OperatorID == 0 || cmd.TargetUserID == 0 {
		return model.ErrInvalidUserID
	}

	now := h.clock.Now()
	var updatedGroup *model.Group

	if err := h.withinTx(ctx, func(txCtx context.Context) error {
		group, err := h.groups.FindByID(txCtx, cmd.GroupID)
		if err != nil {
			return err
		}
		if err := group.EnsureActive(); err != nil {
			return err
		}

		operator, err := h.members.Find(txCtx, cmd.GroupID, cmd.OperatorID)
		if err != nil {
			if errors.Is(err, model.ErrMemberNotFound) {
				return model.ErrPermissionDenied
			}
			return err
		}
		target, err := h.members.Find(txCtx, cmd.GroupID, cmd.TargetUserID)
		if err != nil {
			return err
		}

		if err := target.Kick(operator, now); err != nil {
			return err
		}

		modeChanged, oldMode, newMode, err := group.AdjustMemberCount(
			-1,
			h.scaling.ReadFanoutThreshold,
			h.scaling.WriteFanoutHysteresis,
		)
		if err != nil {
			return err
		}
		group.Touch(now)

		if err := h.members.Update(txCtx, target); err != nil {
			return fmt.Errorf("group/kick: update member: %w", err)
		}
		if err := h.groups.UpdateWithOptimisticLock(txCtx, group); err != nil {
			return err
		}

		events := make([]ddd.DomainEvent, 0, 2)
		events = append(events, event.NewGroupMemberChangedDomainEvent(
			uuid.NewString(),
			group.GroupID,
			event.ActionKicked,
			cmd.OperatorID,
			[]uint64{cmd.TargetUserID},
			group.MemberCount,
			group.Version,
			int16(group.FanoutMode),
			now,
		))
		if modeChanged {
			events = append(events, event.NewGroupScaleModeChangedDomainEvent(
				uuid.NewString(),
				group.GroupID,
				int16(oldMode),
				int16(newMode),
				group.MemberCount,
				group.Version,
				now,
			))
		}
		if h.outbox != nil {
			if err := h.outbox.SaveEvents(txCtx, events); err != nil {
				return fmt.Errorf("group/kick: save outbox: %w", err)
			}
		}

		updatedGroup = group
		return nil
	}); err != nil {
		return err
	}

	if h.notifier != nil {
		h.notifier.Notify()
	}
	h.refreshCacheAfterMembershipChange(ctx, updatedGroup)
	return nil
}

func (h *Handler) LeaveGroup(ctx context.Context, cmd inbound.LeaveGroupCommand) error {
	if cmd.GroupID == 0 {
		return model.ErrInvalidGroupID
	}
	if cmd.UserID == 0 {
		return model.ErrInvalidUserID
	}

	now := h.clock.Now()
	var updatedGroup *model.Group

	if err := h.withinTx(ctx, func(txCtx context.Context) error {
		group, err := h.groups.FindByID(txCtx, cmd.GroupID)
		if err != nil {
			return err
		}
		if err := group.EnsureActive(); err != nil {
			return err
		}

		member, err := h.members.Find(txCtx, cmd.GroupID, cmd.UserID)
		if err != nil {
			return err
		}
		if err := member.Leave(now); err != nil {
			return err
		}

		modeChanged, oldMode, newMode, err := group.AdjustMemberCount(
			-1,
			h.scaling.ReadFanoutThreshold,
			h.scaling.WriteFanoutHysteresis,
		)
		if err != nil {
			return err
		}
		group.Touch(now)

		if err := h.members.Update(txCtx, member); err != nil {
			return fmt.Errorf("group/leave: update member: %w", err)
		}
		if err := h.groups.UpdateWithOptimisticLock(txCtx, group); err != nil {
			return err
		}

		events := make([]ddd.DomainEvent, 0, 2)
		events = append(events, event.NewGroupMemberChangedDomainEvent(
			uuid.NewString(),
			group.GroupID,
			event.ActionLeft,
			cmd.UserID,
			[]uint64{cmd.UserID},
			group.MemberCount,
			group.Version,
			int16(group.FanoutMode),
			now,
		))
		if modeChanged {
			events = append(events, event.NewGroupScaleModeChangedDomainEvent(
				uuid.NewString(),
				group.GroupID,
				int16(oldMode),
				int16(newMode),
				group.MemberCount,
				group.Version,
				now,
			))
		}
		if h.outbox != nil {
			if err := h.outbox.SaveEvents(txCtx, events); err != nil {
				return fmt.Errorf("group/leave: save outbox: %w", err)
			}
		}

		updatedGroup = group
		return nil
	}); err != nil {
		return err
	}

	if h.notifier != nil {
		h.notifier.Notify()
	}
	h.refreshCacheAfterMembershipChange(ctx, updatedGroup)
	return nil
}

func (h *Handler) MuteMember(ctx context.Context, cmd inbound.MuteMemberCommand) error {
	if cmd.GroupID == 0 {
		return model.ErrInvalidGroupID
	}
	if cmd.OperatorID == 0 || cmd.TargetUserID == 0 {
		return model.ErrInvalidUserID
	}

	now := h.clock.Now()
	var until *time.Time
	if cmd.MutedUntilMs > 0 {
		t := time.UnixMilli(cmd.MutedUntilMs).UTC()
		until = &t
	}

	return h.withinTx(ctx, func(txCtx context.Context) error {
		group, err := h.groups.FindByID(txCtx, cmd.GroupID)
		if err != nil {
			return err
		}
		if err := group.EnsureActive(); err != nil {
			return err
		}

		operator, err := h.members.Find(txCtx, cmd.GroupID, cmd.OperatorID)
		if err != nil {
			if errors.Is(err, model.ErrMemberNotFound) {
				return model.ErrPermissionDenied
			}
			return err
		}
		target, err := h.members.Find(txCtx, cmd.GroupID, cmd.TargetUserID)
		if err != nil {
			return err
		}

		if err := target.Mute(operator, until, now); err != nil {
			return err
		}
		if err := h.members.Update(txCtx, target); err != nil {
			return fmt.Errorf("group/mute_member: update member: %w", err)
		}
		return nil
	})
}

func (h *Handler) SetMuteAll(ctx context.Context, cmd inbound.SetMuteAllCommand) error {
	if cmd.GroupID == 0 {
		return model.ErrInvalidGroupID
	}
	if cmd.OperatorID == 0 {
		return model.ErrInvalidUserID
	}

	now := h.clock.Now()
	var updatedGroup *model.Group

	if err := h.withinTx(ctx, func(txCtx context.Context) error {
		group, err := h.groups.FindByID(txCtx, cmd.GroupID)
		if err != nil {
			return err
		}
		if err := group.EnsureActive(); err != nil {
			return err
		}

		operator, err := h.members.Find(txCtx, cmd.GroupID, cmd.OperatorID)
		if err != nil {
			if errors.Is(err, model.ErrMemberNotFound) {
				return model.ErrPermissionDenied
			}
			return err
		}
		if !operator.CanManageGroupSettings() {
			return model.ErrPermissionDenied
		}

		if err := group.SetMuteAll(cmd.MuteAll, now); err != nil {
			return err
		}
		if err := h.groups.UpdateWithOptimisticLock(txCtx, group); err != nil {
			return err
		}
		updatedGroup = group
		return nil
	}); err != nil {
		return err
	}

	if h.cache != nil && updatedGroup != nil {
		if err := h.cache.SetMeta(ctx, updatedGroup.GroupID, outbound.GroupMetaCacheEntry{
			FanoutMode: updatedGroup.FanoutMode,
			MuteAll:    updatedGroup.MuteAll,
			Status:     updatedGroup.Status,
		}); err != nil {
			h.logger.Warn("group/set_mute_all: refresh meta cache failed",
				slog.Uint64("group_id", updatedGroup.GroupID),
				slog.Any("error", err),
			)
		}
	}
	return nil
}

func (h *Handler) TransferOwner(ctx context.Context, cmd inbound.TransferOwnerCommand) error {
	if cmd.GroupID == 0 {
		return model.ErrInvalidGroupID
	}
	if cmd.OwnerID == 0 || cmd.NewOwnerID == 0 {
		return model.ErrInvalidUserID
	}

	now := h.clock.Now()
	return h.withinTx(ctx, func(txCtx context.Context) error {
		group, err := h.groups.FindByID(txCtx, cmd.GroupID)
		if err != nil {
			return err
		}
		if err := group.EnsureActive(); err != nil {
			return err
		}

		currentOwner, err := h.members.Find(txCtx, cmd.GroupID, cmd.OwnerID)
		if err != nil {
			if errors.Is(err, model.ErrMemberNotFound) {
				return model.ErrNotGroupOwner
			}
			return err
		}
		if !currentOwner.IsActive() || currentOwner.Role != model.GroupRoleOwner {
			return model.ErrNotGroupOwner
		}

		newOwner, err := h.members.Find(txCtx, cmd.GroupID, cmd.NewOwnerID)
		if err != nil {
			return err
		}
		if !newOwner.IsActive() {
			return model.ErrMemberNotFound
		}

		if err := group.TransferOwnership(cmd.OwnerID, cmd.NewOwnerID, now); err != nil {
			return err
		}
		if err := currentOwner.ChangeRole(model.GroupRoleMember, now); err != nil {
			return err
		}
		if err := newOwner.ChangeRole(model.GroupRoleOwner, now); err != nil {
			return err
		}

		if err := h.members.Update(txCtx, currentOwner); err != nil {
			return fmt.Errorf("group/transfer_owner: demote old owner: %w", err)
		}
		if err := h.members.Update(txCtx, newOwner); err != nil {
			return fmt.Errorf("group/transfer_owner: promote new owner: %w", err)
		}
		if err := h.groups.UpdateWithOptimisticLock(txCtx, group); err != nil {
			return err
		}
		return nil
	})
}

func (h *Handler) withinTx(ctx context.Context, fn func(ctx context.Context) error) error {
	if h.tx != nil {
		return h.tx.WithinTx(ctx, fn)
	}
	return fn(ctx)
}

func (h *Handler) syncCacheAfterCreate(ctx context.Context, group *model.Group, memberIDs []uint64) {
	if h.cache == nil || group == nil {
		return
	}
	if err := h.cache.SetMeta(ctx, group.GroupID, outbound.GroupMetaCacheEntry{
		FanoutMode: group.FanoutMode,
		MuteAll:    group.MuteAll,
		Status:     group.Status,
	}); err != nil {
		h.logger.Warn("group/create: set meta cache failed", slog.Uint64("group_id", group.GroupID), slog.Any("error", err))
	}
	if group.FanoutMode == model.FanoutModeWrite {
		if err := h.cache.SetMembers(ctx, group.GroupID, memberIDs); err != nil {
			h.logger.Warn("group/create: set members cache failed", slog.Uint64("group_id", group.GroupID), slog.Any("error", err))
		}
	}
}

func (h *Handler) refreshCacheAfterMembershipChange(ctx context.Context, group *model.Group) {
	if h.cache == nil || group == nil {
		return
	}
	if err := h.cache.InvalidateMembers(ctx, group.GroupID); err != nil {
		h.logger.Warn("group: invalidate members cache failed", slog.Uint64("group_id", group.GroupID), slog.Any("error", err))
	}
	if err := h.cache.SetMeta(ctx, group.GroupID, outbound.GroupMetaCacheEntry{
		FanoutMode: group.FanoutMode,
		MuteAll:    group.MuteAll,
		Status:     group.Status,
	}); err != nil {
		h.logger.Warn("group: update meta cache failed", slog.Uint64("group_id", group.GroupID), slog.Any("error", err))
	}
}

func dedupePositiveIDs(ids []uint64) []uint64 {
	if len(ids) == 0 {
		return nil
	}
	seen := make(map[uint64]struct{}, len(ids))
	out := make([]uint64, 0, len(ids))
	for _, id := range ids {
		if id == 0 {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

func toGroupInfoDTO(g *model.Group) *inbound.GroupInfoDTO {
	if g == nil {
		return nil
	}
	return &inbound.GroupInfoDTO{
		GroupID:     g.GroupID,
		Name:        g.Name,
		Avatar:      g.Avatar,
		OwnerID:     g.OwnerID,
		MemberCount: g.MemberCount,
		MaxMembers:  g.MaxMembers,
		FanoutMode:  g.FanoutMode,
		MuteAll:     g.MuteAll,
		Status:      g.Status.String(),
	}
}
