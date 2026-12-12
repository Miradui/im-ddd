package query

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/group/internal/domain/model"
	"github.com/hxf/im-ddd/services/group/internal/usecase/port/inbound"
	"github.com/hxf/im-ddd/services/group/internal/usecase/port/outbound"
)

// Handler implements inbound.GroupQueryUseCase.
type Handler struct {
	groups  outbound.GroupRepository
	members outbound.GroupMemberRepository
	queries outbound.GroupQueryStore
	cache   outbound.GroupCache
	clock   ddd.Clock
	logger  *slog.Logger
}

var _ inbound.GroupQueryUseCase = (*Handler)(nil)

// NewHandler constructs a Group query handler.
func NewHandler(
	groups outbound.GroupRepository,
	members outbound.GroupMemberRepository,
	queries outbound.GroupQueryStore,
	cache outbound.GroupCache,
	clock ddd.Clock,
	logger *slog.Logger,
) *Handler {
	if clock == nil {
		clock = ddd.SystemClock{}
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Handler{
		groups:  groups,
		members: members,
		queries: queries,
		cache:   cache,
		clock:   clock,
		logger:  logger,
	}
}

func (h *Handler) GetGroup(ctx context.Context, groupID uint64) (*inbound.GroupInfoDTO, error) {
	if groupID == 0 {
		return nil, model.ErrInvalidGroupID
	}
	group, err := h.groups.FindByID(ctx, groupID)
	if err != nil {
		return nil, err
	}
	return toGroupInfoDTO(group), nil
}

func (h *Handler) CheckCanSendGroup(ctx context.Context, groupID, senderID uint64) (*inbound.CheckCanSendGroupResult, error) {
	if groupID == 0 {
		return nil, model.ErrInvalidGroupID
	}
	if senderID == 0 {
		return nil, model.ErrInvalidUserID
	}

	group, err := h.groups.FindByID(ctx, groupID)
	if err != nil {
		if errors.Is(err, model.ErrGroupNotFound) {
			return &inbound.CheckCanSendGroupResult{
				Allowed:    false,
				Reason:     model.ReasonGroupNotFound,
				FanoutMode: model.FanoutModeUnspecified,
			}, nil
		}
		return nil, fmt.Errorf("group/check_can_send: find group: %w", err)
	}

	member, err := h.members.Find(ctx, groupID, senderID)
	if err != nil {
		if errors.Is(err, model.ErrMemberNotFound) {
			member = nil
		} else {
			return nil, fmt.Errorf("group/check_can_send: find member: %w", err)
		}
	}

	allowed, reason := member.CheckCanSend(group, h.clock.Now())
	return &inbound.CheckCanSendGroupResult{
		Allowed:    allowed,
		Reason:     reason,
		FanoutMode: group.FanoutMode,
	}, nil
}

func (h *Handler) ListMemberIDs(ctx context.Context, groupID uint64) (*inbound.MemberIDsResult, error) {
	if groupID == 0 {
		return nil, model.ErrInvalidGroupID
	}

	// Fast path: cache-aside lookup for hot groups.
	if h.cache != nil {
		meta, metaHit, metaErr := h.cache.GetMeta(ctx, groupID)
		if metaErr != nil {
			h.logger.Warn("group/list_member_ids: get meta cache failed", slog.Uint64("group_id", groupID), slog.Any("error", metaErr))
		}
		if metaHit && meta != nil && meta.Status == model.GroupStatusActive {
			ids, membersHit, memErr := h.cache.GetMembers(ctx, groupID)
			if memErr != nil {
				h.logger.Warn("group/list_member_ids: get members cache failed", slog.Uint64("group_id", groupID), slog.Any("error", memErr))
			}
			if membersHit {
				return &inbound.MemberIDsResult{
					MemberIDs:  ids,
					FanoutMode: meta.FanoutMode,
				}, nil
			}
		}
	}

	group, err := h.groups.FindByID(ctx, groupID)
	if err != nil {
		return nil, err
	}

	memberIDs, err := h.queries.ListActiveMemberIDs(ctx, groupID)
	if err != nil {
		return nil, fmt.Errorf("group/list_member_ids: %w", err)
	}

	if h.cache != nil {
		if err := h.cache.SetMeta(ctx, groupID, outbound.GroupMetaCacheEntry{
			FanoutMode: group.FanoutMode,
			MuteAll:    group.MuteAll,
			Status:     group.Status,
		}); err != nil {
			h.logger.Warn("group/list_member_ids: backfill meta cache failed", slog.Uint64("group_id", groupID), slog.Any("error", err))
		}
		if group.FanoutMode == model.FanoutModeWrite {
			if err := h.cache.SetMembers(ctx, groupID, memberIDs); err != nil {
				h.logger.Warn("group/list_member_ids: backfill members cache failed", slog.Uint64("group_id", groupID), slog.Any("error", err))
			}
		}
	}

	return &inbound.MemberIDsResult{
		MemberIDs:  memberIDs,
		FanoutMode: group.FanoutMode,
	}, nil
}

func (h *Handler) ListGroupMembers(ctx context.Context, groupID uint64) ([]*inbound.GroupMemberInfoDTO, error) {
	if groupID == 0 {
		return nil, model.ErrInvalidGroupID
	}
	if _, err := h.groups.FindByID(ctx, groupID); err != nil {
		return nil, err
	}

	records, err := h.queries.ListActiveMembers(ctx, groupID)
	if err != nil {
		return nil, fmt.Errorf("group/list_group_members: %w", err)
	}
	out := make([]*inbound.GroupMemberInfoDTO, 0, len(records))
	for _, rec := range records {
		out = append(out, &inbound.GroupMemberInfoDTO{
			UserID:     rec.UserID,
			Role:       rec.Role,
			MutedUntil: rec.MutedUntil,
			JoinedAt:   rec.JoinedAt,
		})
	}
	return out, nil
}

func (h *Handler) ListUserGroups(ctx context.Context, userID uint64) ([]*inbound.GroupInfoDTO, error) {
	if userID == 0 {
		return nil, model.ErrInvalidUserID
	}
	groups, err := h.queries.ListUserGroups(ctx, userID)
	if err != nil {
		return nil, fmt.Errorf("group/list_user_groups: %w", err)
	}
	out := make([]*inbound.GroupInfoDTO, 0, len(groups))
	for _, g := range groups {
		out = append(out, toGroupInfoDTO(g))
	}
	return out, nil
}

func (h *Handler) GetMemberRole(ctx context.Context, groupID, userID uint64) (*inbound.MemberRoleResult, error) {
	if groupID == 0 {
		return nil, model.ErrInvalidGroupID
	}
	if userID == 0 {
		return nil, model.ErrInvalidUserID
	}

	member, err := h.members.Find(ctx, groupID, userID)
	if err != nil {
		if errors.Is(err, model.ErrMemberNotFound) {
			return &inbound.MemberRoleResult{
				IsMember: false,
				Role:     model.GroupRoleUnspecified,
			}, nil
		}
		return nil, fmt.Errorf("group/get_member_role: %w", err)
	}
	if !member.IsActive() {
		return &inbound.MemberRoleResult{
			IsMember: false,
			Role:     model.GroupRoleUnspecified,
		}, nil
	}
	return &inbound.MemberRoleResult{
		IsMember: true,
		Role:     member.Role,
	}, nil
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
