package command

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/conversation/internal/domain/model"
	"github.com/hxf/im-ddd/services/conversation/internal/domain/service"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/port/inbound"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/port/outbound"
)

const (
	groupMemberBatchSize            = 100
	defaultConversationUpdaterGroup = "cg-conversation-updater"
	// RecalledMessagePreview is the canonical preview text shown after a message is recalled.
	RecalledMessagePreview = "[消息已撤回]"
)

// Handler implements inbound.ConversationCommandUseCase.
type Handler struct {
	repo      outbound.UserConversationRepository
	consumed  outbound.ConsumedEventStore
	outbox    outbound.OutboxWriter
	notifier  outbound.OutboxNotifier
	muteCache outbound.MuteCache
	groupDir  outbound.GroupDirectory
	tx        outbound.TxManager
	verGen    *service.SyncVersionGenerator
	clock     ddd.Clock
	logger    *slog.Logger
}

var _ inbound.ConversationCommandUseCase = (*Handler)(nil)

// NewHandler constructs a Conversation command usecase handler.
func NewHandler(
	repo outbound.UserConversationRepository,
	consumed outbound.ConsumedEventStore,
	outbox outbound.OutboxWriter,
	notifier outbound.OutboxNotifier,
	muteCache outbound.MuteCache,
	groupDir outbound.GroupDirectory,
	tx outbound.TxManager,
	verGen *service.SyncVersionGenerator,
	clock ddd.Clock,
	logger *slog.Logger,
) *Handler {
	if clock == nil {
		clock = ddd.SystemClock{}
	}
	if verGen == nil {
		verGen = service.NewSyncVersionGenerator(clock)
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Handler{
		repo:      repo,
		consumed:  consumed,
		outbox:    outbox,
		notifier:  notifier,
		muteCache: muteCache,
		groupDir:  groupDir,
		tx:        tx,
		verGen:    verGen,
		clock:     clock,
		logger:    logger,
	}
}

// HandleMessageAccepted deduplicates by (event_id, consumer_group) and atomically upserts
// user_conversations rows within a single database transaction.
func (h *Handler) HandleMessageAccepted(ctx context.Context, cmd inbound.HandleMessageAcceptedCommand) error {
	convID := strings.TrimSpace(cmd.ConversationID)
	if convID == "" {
		return model.ErrInvalidConversationID
	}
	if cmd.Seq == 0 {
		return model.ErrInvalidSeq
	}
	if cmd.SenderID == 0 {
		return model.ErrInvalidUserID
	}
	if !cmd.ConvType.IsValid() {
		return model.ErrInvalidConversationType
	}

	now := h.clock.Now()
	msgAt := cmd.SentAt
	if msgAt.IsZero() {
		msgAt = now
	}

	var (
		groupID      uint64
		fanoutMode   = cmd.FanoutMode.Normalize()
		writeMembers []uint64
	)
	if cmd.ConvType == model.ConversationTypeGroup {
		groupID = resolveGroupID(cmd.TargetID, convID)
		if groupID == 0 {
			return model.ErrInvalidConversationID
		}
		if fanoutMode == model.FanoutModeWrite {
			var fetched []uint64
			if h.groupDir != nil {
				var err error
				fetched, _, err = h.groupDir.ListGroupMemberIDs(ctx, groupID)
				if err != nil {
					return fmt.Errorf("conversation/message_accepted: list group members group_id=%d: %w", groupID, err)
				}
			}
			writeMembers = normalizeMemberIDs(fetched)
			if len(writeMembers) == 0 {
				writeMembers = []uint64{cmd.SenderID}
			}
		}
	}

	return h.tx.WithinTx(ctx, func(txCtx context.Context) error {
		if h.consumed != nil && cmd.EventID != "" && cmd.ConsumerGroup != "" {
			inserted, err := h.consumed.TryMarkConsumed(txCtx, cmd.EventID, cmd.ConsumerGroup)
			if err != nil {
				return fmt.Errorf("conversation/message_accepted: dedup check: %w", err)
			}
			if !inserted {
				return nil
			}
		}

		if cmd.ConvType == model.ConversationTypeSingle && cmd.TargetID == 0 {
			return model.ErrInvalidUserID
		}
		recalled, err := h.repo.IsMessageRecalledForUpdate(txCtx, convID, cmd.MsgID)
		if err != nil {
			return fmt.Errorf("conversation/message_accepted: check recall: %w", err)
		}
		if recalled {
			// The original arrival still advances sequence and read state normally.
			cmd.Preview = RecalledMessagePreview
		}

		switch cmd.ConvType {
		case model.ConversationTypeSingle:
			return h.applySingleMessage(txCtx, convID, cmd, msgAt, now)
		case model.ConversationTypeGroup:
			preview := model.TruncatePreview(cmd.Preview)
			// Always maintain shared group timeline metadata (latest max_seq & preview).
			if err := h.repo.UpsertGroupTimelineMeta(txCtx, convID, cmd.Seq, cmd.MsgID, preview, msgAt, now); err != nil {
				return fmt.Errorf("conversation/message_accepted: upsert group timeline meta: %w", err)
			}

			if fanoutMode == model.FanoutModeRead {
				// Large-group ReadFanout: NEVER batch-write members' user_conversations.
				// Only advance the sender's own read_seq so they do not see their own message as unread.
				return h.advanceSenderReadSeqForReadFanout(txCtx, cmd.SenderID, convID, groupID, cmd.Seq, now)
			}

			// Normal-group WriteFanout: upsert all members in ascending user_id batches of 100.
			for start := 0; start < len(writeMembers); start += groupMemberBatchSize {
				end := start + groupMemberBatchSize
				if end > len(writeMembers) {
					end = len(writeMembers)
				}
				if err := h.repo.BatchUpsertGroupMembersOnMessage(txCtx, outbound.GroupMessageFanoutBatch{
					MemberIDs:      writeMembers[start:end],
					ConversationID: convID,
					GroupID:        groupID,
					SenderID:       cmd.SenderID,
					Seq:            cmd.Seq,
					MsgID:          cmd.MsgID,
					Preview:        preview,
					MsgAt:          msgAt,
					SyncVersion:    h.verGen.Next(),
					Now:            now,
				}); err != nil {
					return fmt.Errorf("conversation/message_accepted: batch upsert group members: %w", err)
				}
			}
			return nil
		default:
			return model.ErrInvalidConversationType
		}
	})
}

// HandleMessageRecalled records a terminal recall even if the original message has not
// arrived yet. Only projections still pointing at this message need a new preview.
func (h *Handler) HandleMessageRecalled(ctx context.Context, cmd inbound.HandleMessageRecalledCommand) error {
	convID := strings.TrimSpace(cmd.ConversationID)
	if convID == "" {
		return model.ErrInvalidConversationID
	}
	if cmd.MsgID == 0 {
		return model.ErrInvalidMsgID
	}

	eventID := strings.TrimSpace(cmd.EventID)
	consumerGroup := strings.TrimSpace(cmd.ConsumerGroup)
	if consumerGroup == "" {
		consumerGroup = defaultConversationUpdaterGroup
	}

	return h.tx.WithinTx(ctx, func(txCtx context.Context) error {
		if h.consumed != nil && eventID != "" {
			// Older consumers recorded event IDs without retaining a recall marker.
			// Allow same-ID replays to fill that gap, deduplicating by message below.
			if _, err := h.consumed.TryMarkConsumed(txCtx, eventID, consumerGroup); err != nil {
				return fmt.Errorf("conversation/message_recalled: dedup check: %w", err)
			}
		}

		inserted, err := h.repo.TryMarkMessageRecalled(txCtx, convID, cmd.MsgID)
		if err != nil {
			return fmt.Errorf("conversation/message_recalled: mark recall: %w", err)
		}
		if !inserted {
			return nil
		}
		// Read fanout uses the shared timestamp as a microsecond sync cursor.
		// Allocate it after the message lock, on the same clock as participant versions.
		version := h.verGen.Next()
		if err := h.repo.RefreshLastMsgPreviewOnRecall(
			txCtx,
			convID,
			cmd.MsgID,
			RecalledMessagePreview,
			version,
			time.UnixMicro(int64(version)).UTC(),
		); err != nil {
			return fmt.Errorf("conversation/message_recalled: refresh last_msg_preview: %w", err)
		}
		return nil
	})
}

func (h *Handler) advanceSenderReadSeqForReadFanout(
	txCtx context.Context,
	senderID uint64,
	convID string,
	groupID uint64,
	seq uint64,
	now time.Time,
) error {
	uc, err := h.repo.FindForUpdate(txCtx, senderID, convID)
	isNew := false
	if err != nil {
		if !errors.Is(err, model.ErrConversationNotFound) {
			return fmt.Errorf("conversation/message_accepted: find sender user_id=%d conv=%s: %w", senderID, convID, err)
		}
		uc, err = model.NewUserConversation(senderID, convID, model.ConversationTypeGroup, model.FanoutModeRead, groupID, now)
		if err != nil {
			return err
		}
		isNew = true
	}

	changed, err := uc.AdvanceReadSeqForSelfSend(seq, h.verGen.Next(), now)
	if err != nil {
		return err
	}
	if isNew || changed {
		if err := h.repo.Save(txCtx, uc); err != nil {
			return fmt.Errorf("conversation/message_accepted: save sender user_id=%d conv=%s: %w", senderID, convID, err)
		}
	}
	return nil
}

// HandleGroupMemberChanged processes CREATED / JOINED / LEFT / KICKED / DISMISSED events from im.group.events.
func (h *Handler) HandleGroupMemberChanged(ctx context.Context, cmd inbound.HandleGroupMemberChangedCommand) error {
	if cmd.GroupID == 0 {
		return model.ErrInvalidConversationID
	}
	convID := model.GroupConversationID(cmd.GroupID)
	action := strings.ToUpper(strings.TrimSpace(cmd.Action))
	now := h.clock.Now()

	return h.tx.WithinTx(ctx, func(txCtx context.Context) error {
		if h.consumed != nil && cmd.EventID != "" && cmd.ConsumerGroup != "" {
			inserted, err := h.consumed.TryMarkConsumed(txCtx, cmd.EventID, cmd.ConsumerGroup)
			if err != nil {
				return fmt.Errorf("conversation/group_member_changed: dedup check: %w", err)
			}
			if !inserted {
				return nil
			}
		}

		switch action {
		case "CREATED":
			raw := make([]uint64, 0, len(cmd.MemberIDs)+1)
			raw = append(raw, cmd.MemberIDs...)
			if cmd.OperatorID > 0 {
				raw = append(raw, cmd.OperatorID)
			}
			members := normalizeMemberIDs(raw)
			for start := 0; start < len(members); start += groupMemberBatchSize {
				end := start + groupMemberBatchSize
				if end > len(members) {
					end = len(members)
				}
				if err := h.repo.InitGroupMemberConversations(
					txCtx,
					members[start:end],
					convID,
					cmd.GroupID,
					model.FanoutModeWrite,
					h.verGen.Next(),
					now,
				); err != nil {
					return fmt.Errorf("conversation/group_member_changed: init created members: %w", err)
				}
			}
			return nil

		case "JOINED":
			members := normalizeMemberIDs(cmd.MemberIDs)
			for start := 0; start < len(members); start += groupMemberBatchSize {
				end := start + groupMemberBatchSize
				if end > len(members) {
					end = len(members)
				}
				if err := h.repo.InitGroupMemberConversations(
					txCtx,
					members[start:end],
					convID,
					cmd.GroupID,
					model.FanoutModeWrite,
					h.verGen.Next(),
					now,
				); err != nil {
					return fmt.Errorf("conversation/group_member_changed: init joined members: %w", err)
				}
			}
			return nil

		case "LEFT", "KICKED", "DISMISSED":
			members := normalizeMemberIDs(cmd.MemberIDs)
			for start := 0; start < len(members); start += groupMemberBatchSize {
				end := start + groupMemberBatchSize
				if end > len(members) {
					end = len(members)
				}
				if err := h.repo.DeleteGroupMemberConversations(txCtx, members[start:end], convID); err != nil {
					return fmt.Errorf("conversation/group_member_changed: delete members: %w", err)
				}
			}
			return nil

		default:
			h.logger.Warn("ignore unknown group member changed action",
				slog.Uint64("group_id", cmd.GroupID),
				slog.String("action", action),
			)
			return nil
		}
	})
}

// HandleGroupScaleModeChanged updates fanout_mode across the group's user_conversations rows
// and ensures group_timeline_meta holds the current max_seq when switching to ReadFanout.
func (h *Handler) HandleGroupScaleModeChanged(ctx context.Context, cmd inbound.HandleGroupScaleModeChangedCommand) error {
	if cmd.GroupID == 0 {
		return model.ErrInvalidConversationID
	}
	convID := model.GroupConversationID(cmd.GroupID)
	now := h.clock.Now()

	return h.tx.WithinTx(ctx, func(txCtx context.Context) error {
		if h.consumed != nil && cmd.EventID != "" && cmd.ConsumerGroup != "" {
			inserted, err := h.consumed.TryMarkConsumed(txCtx, cmd.EventID, cmd.ConsumerGroup)
			if err != nil {
				return fmt.Errorf("conversation/group_scale_mode_changed: dedup check: %w", err)
			}
			if !inserted {
				return nil
			}
		}

		if err := h.repo.UpdateGroupFanoutMode(txCtx, convID, cmd.NewMode.Normalize(), h.verGen.Next(), now); err != nil {
			return fmt.Errorf("conversation/group_scale_mode_changed: update fanout mode: %w", err)
		}
		return nil
	})
}

func (h *Handler) applySingleMessage(
	txCtx context.Context,
	convID string,
	cmd inbound.HandleMessageAcceptedCommand,
	msgAt time.Time,
	now time.Time,
) error {
	type participant struct {
		userID       uint64
		peerID       uint64
		isSelfSender bool
	}

	participants := []participant{
		{userID: cmd.SenderID, peerID: cmd.TargetID, isSelfSender: true},
	}
	if cmd.TargetID != cmd.SenderID {
		participants = append(participants, participant{
			userID:       cmd.TargetID,
			peerID:       cmd.SenderID,
			isSelfSender: false,
		})
	}

	// Lock participants in deterministic ascending user_id order to prevent row-lock deadlocks.
	if len(participants) == 2 && participants[0].userID > participants[1].userID {
		participants[0], participants[1] = participants[1], participants[0]
	}

	for _, p := range participants {
		if err := h.upsertParticipantConversation(
			txCtx,
			p.userID,
			convID,
			model.ConversationTypeSingle,
			model.FanoutModeWrite,
			p.peerID,
			cmd.Seq,
			cmd.MsgID,
			cmd.Preview,
			msgAt,
			p.isSelfSender,
			now,
		); err != nil {
			return err
		}
	}
	return nil
}

func (h *Handler) upsertParticipantConversation(
	txCtx context.Context,
	userID uint64,
	convID string,
	convType model.ConversationType,
	fanoutMode model.FanoutMode,
	peerID uint64,
	seq uint64,
	msgID uint64,
	preview string,
	msgAt time.Time,
	isSelfSender bool,
	now time.Time,
) error {
	uc, err := h.repo.FindForUpdate(txCtx, userID, convID)
	if err != nil {
		if !errors.Is(err, model.ErrConversationNotFound) {
			return fmt.Errorf("conversation/message_accepted: find user_id=%d conv=%s: %w", userID, convID, err)
		}
		uc, err = model.NewUserConversation(userID, convID, convType, fanoutMode, peerID, now)
		if err != nil {
			return err
		}
		uc, err = h.repo.InitForUpdate(txCtx, uc)
		if err != nil {
			return fmt.Errorf("conversation/message_accepted: initialize user_id=%d conv=%s: %w", userID, convID, err)
		}
	}

	changed, err := uc.OnMessageArrived(seq, msgID, preview, msgAt, isSelfSender, h.verGen.Next(), now)
	if err != nil {
		return err
	}
	if changed {
		if err := h.repo.Save(txCtx, uc); err != nil {
			return fmt.Errorf("conversation/message_accepted: save user_id=%d conv=%s: %w", userID, convID, err)
		}
	}
	return nil
}

// MarkRead monotonically advances read_seq, writes ConversationReadDomainEvent to outbox_events
// in the same PG transaction, and wakes the background outbox relay worker on commit.
func (h *Handler) MarkRead(ctx context.Context, cmd inbound.MarkReadCommand) (*inbound.MarkReadResult, error) {
	if cmd.UserID == 0 {
		return nil, model.ErrInvalidUserID
	}
	convID := strings.TrimSpace(cmd.ConversationID)
	if convID == "" {
		return nil, model.ErrInvalidConversationID
	}

	var (
		res       *inbound.MarkReadResult
		published bool
	)
	now := h.clock.Now()

	err := h.tx.WithinTx(ctx, func(txCtx context.Context) error {
		uc, err := h.repo.FindForUpdate(txCtx, cmd.UserID, convID)
		if err != nil {
			return err
		}

		effectiveMaxSeq := uc.MaxSeq
		if uc.FanoutMode == model.FanoutModeRead {
			metaMaxSeq, metaErr := h.repo.GetGroupTimelineMaxSeq(txCtx, convID)
			if metaErr != nil {
				return fmt.Errorf("conversation/mark_read: get group timeline max_seq: %w", metaErr)
			}
			if metaMaxSeq > effectiveMaxSeq {
				effectiveMaxSeq = metaMaxSeq
			}
		}

		advanced, err := uc.MarkReadWithEffectiveMaxSeq(
			uuid.NewString(),
			cmd.ReadSeq,
			effectiveMaxSeq,
			strings.TrimSpace(cmd.SourceDeviceID),
			h.verGen.Next(),
			now,
		)
		if err != nil {
			return err
		}
		if advanced {
			if err := h.repo.Save(txCtx, uc); err != nil {
				return fmt.Errorf("conversation/mark_read: save: %w", err)
			}
			events := uc.PullEvents()
			if len(events) > 0 && h.outbox != nil {
				if err := h.outbox.SaveEvents(txCtx, events); err != nil {
					return fmt.Errorf("conversation/mark_read: save outbox: %w", err)
				}
				published = true
			}
		}

		unreadCount := uc.UnreadCount
		if uc.FanoutMode == model.FanoutModeRead {
			unreadCount = model.ComputeUnreadCount(effectiveMaxSeq, uc.ReadSeq)
		}
		res = &inbound.MarkReadResult{
			ReadSeq:     uc.ReadSeq,
			UnreadCount: unreadCount,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	if published && h.notifier != nil {
		h.notifier.Notify()
	}
	return res, nil
}

// UpdateSettings updates pinned, muted, and/or draft attributes on a user's conversation.
func (h *Handler) UpdateSettings(ctx context.Context, cmd inbound.UpdateSettingsCommand) (*inbound.ConversationDTO, error) {
	if cmd.UserID == 0 {
		return nil, model.ErrInvalidUserID
	}
	convID := strings.TrimSpace(cmd.ConversationID)
	if convID == "" {
		return nil, model.ErrInvalidConversationID
	}

	var updated *model.UserConversation
	now := h.clock.Now()

	err := h.tx.WithinTx(ctx, func(txCtx context.Context) error {
		uc, err := h.repo.FindForUpdate(txCtx, cmd.UserID, convID)
		if err != nil {
			return err
		}
		if uc.UpdateSettings(cmd.IsPinned, cmd.IsMuted, cmd.Draft, h.verGen.Next(), now) {
			if err := h.repo.Save(txCtx, uc); err != nil {
				return fmt.Errorf("conversation/update_settings: save: %w", err)
			}
		}
		updated = uc
		return nil
	})
	if err != nil {
		return nil, err
	}

	if cmd.IsMuted != nil && h.muteCache != nil {
		if cacheErr := h.muteCache.SetUserMute(ctx, cmd.UserID, convID, *cmd.IsMuted); cacheErr != nil {
			h.logger.Warn("failed to update mute cache in redis",
				slog.Uint64("user_id", cmd.UserID),
				slog.String("conversation_id", convID),
				slog.Any("error", cacheErr),
			)
		}
	}

	return ToConversationDTO(updated), nil
}

// ClearHistory monotonically advances min_visible_seq to max_seq for the caller.
func (h *Handler) ClearHistory(ctx context.Context, cmd inbound.ClearHistoryCommand) (uint64, error) {
	if cmd.UserID == 0 {
		return 0, model.ErrInvalidUserID
	}
	convID := strings.TrimSpace(cmd.ConversationID)
	if convID == "" {
		return 0, model.ErrInvalidConversationID
	}

	var minVisible uint64
	now := h.clock.Now()

	err := h.tx.WithinTx(ctx, func(txCtx context.Context) error {
		uc, err := h.repo.FindForUpdate(txCtx, cmd.UserID, convID)
		if err != nil {
			return err
		}
		effectiveMaxSeq := uc.MaxSeq
		if uc.FanoutMode == model.FanoutModeRead {
			metaMaxSeq, metaErr := h.repo.GetGroupTimelineMaxSeq(txCtx, convID)
			if metaErr != nil {
				return fmt.Errorf("conversation/clear_history: get group timeline max_seq: %w", metaErr)
			}
			if metaMaxSeq > effectiveMaxSeq {
				effectiveMaxSeq = metaMaxSeq
			}
		}
		if uc.ClearHistoryWithEffectiveMaxSeq(effectiveMaxSeq, h.verGen.Next(), now) {
			if err := h.repo.Save(txCtx, uc); err != nil {
				return fmt.Errorf("conversation/clear_history: save: %w", err)
			}
		}
		minVisible = uc.MinVisibleSeq
		return nil
	})
	if err != nil {
		return 0, err
	}
	return minVisible, nil
}

// ToConversationDTO converts a UserConversation aggregate into an inbound ConversationDTO.
func ToConversationDTO(uc *model.UserConversation) *inbound.ConversationDTO {
	if uc == nil {
		return nil
	}
	var lastMsgAtMs int64
	if uc.LastMsgAt != nil {
		lastMsgAtMs = uc.LastMsgAt.UTC().UnixMilli()
	}
	return &inbound.ConversationDTO{
		ConversationID: uc.ConversationID,
		ConvType:       uc.ConvType,
		FanoutMode:     uc.FanoutMode,
		PeerID:         uc.PeerID,
		ReadSeq:        uc.ReadSeq,
		MaxSeq:         uc.MaxSeq,
		MinVisibleSeq:  uc.MinVisibleSeq,
		UnreadCount:    uc.UnreadCount,
		IsPinned:       uc.IsPinned,
		IsMuted:        uc.IsMuted,
		Draft:          uc.Draft,
		LastMsgID:      uc.LastMsgID,
		LastMsgPreview: uc.LastMsgPreview,
		LastMsgAtMs:    lastMsgAtMs,
		SyncVersion:    uc.SyncVersion,
	}
}

func resolveGroupID(targetID uint64, convID string) uint64 {
	if targetID > 0 {
		return targetID
	}
	if strings.HasPrefix(convID, "grp:") {
		if id, err := strconv.ParseUint(strings.TrimPrefix(convID, "grp:"), 10, 64); err == nil {
			return id
		}
	}
	return 0
}

func normalizeMemberIDs(raw []uint64) []uint64 {
	if len(raw) == 0 {
		return nil
	}
	seen := make(map[uint64]struct{}, len(raw))
	out := make([]uint64, 0, len(raw))
	for _, uid := range raw {
		if uid == 0 {
			continue
		}
		if _, ok := seen[uid]; ok {
			continue
		}
		seen[uid] = struct{}{}
		out = append(out, uid)
	}
	slices.Sort(out)
	return out
}
