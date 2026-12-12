package model

import (
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/conversation/internal/domain/event"
)

const maxPreviewRunes = 512

// GroupConversationID formats the canonical conversation_id for a group ("grp:<group_id>").
func GroupConversationID(groupID uint64) string {
	return fmt.Sprintf("grp:%d", groupID)
}

// TruncatePreview ensures message previews fit within the 512-rune storage limit.
func TruncatePreview(s string) string {
	return truncateRunes(s, maxPreviewRunes)
}

// ComputeUnreadCount calculates max(0, maxSeq - readSeq) clamped to uint32.
func ComputeUnreadCount(maxSeq, readSeq uint64) uint32 {
	return computeUnreadCount(maxSeq, readSeq)
}

// ConversationType mirrors im.common.v1.ConversationType.
type ConversationType int16

const (
	ConversationTypeUnspecified ConversationType = 0
	ConversationTypeSingle      ConversationType = 1
	ConversationTypeGroup       ConversationType = 2
)

// IsValid reports whether t is Single or Group.
func (t ConversationType) IsValid() bool {
	return t == ConversationTypeSingle || t == ConversationTypeGroup
}

// FanoutMode mirrors im.common.v1.FanoutMode.
type FanoutMode int16

const (
	FanoutModeUnspecified FanoutMode = 0
	FanoutModeWrite       FanoutMode = 1
	FanoutModeRead        FanoutMode = 2
)

// Normalize ensures an unspecified FanoutMode defaults to WriteFanout.
func (m FanoutMode) Normalize() FanoutMode {
	if m == FanoutModeRead {
		return FanoutModeRead
	}
	return FanoutModeWrite
}

// UserConversation is the aggregate root owning a single user's state for a conversation.
type UserConversation struct {
	ddd.AggregateRoot

	UserID         uint64
	ConversationID string
	ConvType       ConversationType
	FanoutMode     FanoutMode
	PeerID         uint64
	ReadSeq        uint64
	MaxSeq         uint64
	MinVisibleSeq  uint64
	UnreadCount    uint32
	IsPinned       bool
	IsMuted        bool
	Draft          string
	LastMsgID      uint64
	LastMsgPreview string
	LastMsgAt      *time.Time
	SyncVersion    uint64
	UpdatedAt      time.Time
}

// NewUserConversation constructs a new UserConversation enforcing identity invariants.
func NewUserConversation(
	userID uint64,
	conversationID string,
	convType ConversationType,
	fanoutMode FanoutMode,
	peerID uint64,
	now time.Time,
) (*UserConversation, error) {
	if userID == 0 {
		return nil, ErrInvalidUserID
	}
	convID := strings.TrimSpace(conversationID)
	if convID == "" || len(convID) > 64 {
		return nil, ErrInvalidConversationID
	}
	if !convType.IsValid() {
		return nil, ErrInvalidConversationType
	}
	return &UserConversation{
		UserID:         userID,
		ConversationID: convID,
		ConvType:       convType,
		FanoutMode:     fanoutMode.Normalize(),
		PeerID:         peerID,
		UpdatedAt:      now.UTC(),
	}, nil
}

// ReconstructUserConversation rehydrates a persisted UserConversation without emitting domain events.
func ReconstructUserConversation(
	userID uint64,
	conversationID string,
	convType ConversationType,
	fanoutMode FanoutMode,
	peerID uint64,
	readSeq uint64,
	maxSeq uint64,
	minVisibleSeq uint64,
	unreadCount uint32,
	isPinned bool,
	isMuted bool,
	draft string,
	lastMsgID uint64,
	lastMsgPreview string,
	lastMsgAt *time.Time,
	syncVersion uint64,
	updatedAt time.Time,
) *UserConversation {
	var msgAtCopy *time.Time
	if lastMsgAt != nil {
		t := lastMsgAt.UTC()
		msgAtCopy = &t
	}
	return &UserConversation{
		UserID:         userID,
		ConversationID: conversationID,
		ConvType:       convType,
		FanoutMode:     fanoutMode.Normalize(),
		PeerID:         peerID,
		ReadSeq:        readSeq,
		MaxSeq:         maxSeq,
		MinVisibleSeq:  minVisibleSeq,
		UnreadCount:    unreadCount,
		IsPinned:       isPinned,
		IsMuted:        isMuted,
		Draft:          draft,
		LastMsgID:      lastMsgID,
		LastMsgPreview: lastMsgPreview,
		LastMsgAt:      msgAtCopy,
		SyncVersion:    syncVersion,
		UpdatedAt:      updatedAt.UTC(),
	}
}

// OnMessageArrived applies an incoming accepted message to the conversation state machine.
// Invariants:
// - max_seq and last message preview advance strictly monotonically (out-of-order/duplicate safe).
// - If isSelfSender is true, read_seq advances to max(read_seq, seq) so self-sent messages never add unread badges.
// - unread_count is always reconciled to max(0, max_seq - read_seq).
func (uc *UserConversation) OnMessageArrived(
	seq uint64,
	msgID uint64,
	preview string,
	msgAt time.Time,
	isSelfSender bool,
	syncVersion uint64,
	now time.Time,
) (bool, error) {
	if seq == 0 {
		return false, ErrInvalidSeq
	}

	changed := false
	if seq > uc.MaxSeq {
		uc.MaxSeq = seq
		uc.LastMsgID = msgID
		uc.LastMsgPreview = truncateRunes(preview, maxPreviewRunes)
		if !msgAt.IsZero() {
			ts := msgAt.UTC()
			uc.LastMsgAt = &ts
		} else {
			ts := now.UTC()
			uc.LastMsgAt = &ts
		}
		changed = true
	}

	if isSelfSender && seq > uc.ReadSeq {
		uc.ReadSeq = seq
		changed = true
	}

	nextUnread := computeUnreadCount(uc.MaxSeq, uc.ReadSeq)
	if nextUnread != uc.UnreadCount {
		uc.UnreadCount = nextUnread
		changed = true
	}

	if changed || uc.SyncVersion == 0 {
		uc.advanceSyncVersion(syncVersion, now)
		changed = true
	}
	return changed, nil
}

// AdvanceReadSeqForSelfSend advances only the sender's read_seq monotonically in ReadFanout
// large groups so the sender does not see their own message as unread without modifying
// any other members' user_conversations rows.
func (uc *UserConversation) AdvanceReadSeqForSelfSend(
	seq uint64,
	syncVersion uint64,
	now time.Time,
) (bool, error) {
	if seq == 0 {
		return false, ErrInvalidSeq
	}
	changed := false
	if uc.FanoutMode != FanoutModeRead {
		uc.FanoutMode = FanoutModeRead
		changed = true
	}
	if seq > uc.ReadSeq {
		uc.ReadSeq = seq
		changed = true
	}
	nextUnread := computeUnreadCount(uc.MaxSeq, uc.ReadSeq)
	if nextUnread != uc.UnreadCount {
		uc.UnreadCount = nextUnread
		changed = true
	}
	if changed || uc.SyncVersion == 0 {
		uc.advanceSyncVersion(syncVersion, now)
		changed = true
	}
	return changed, nil
}

// MarkRead advances read_seq strictly monotonically; if targetSeq <= read_seq it is a no-op.
// When read_seq advances, unread_count is recomputed and a ConversationReadDomainEvent is recorded.
func (uc *UserConversation) MarkRead(
	eventID string,
	targetSeq uint64,
	sourceDeviceID string,
	syncVersion uint64,
	now time.Time,
) (bool, error) {
	return uc.MarkReadWithEffectiveMaxSeq(eventID, targetSeq, uc.MaxSeq, sourceDeviceID, syncVersion, now)
}

// MarkReadWithEffectiveMaxSeq advances read_seq strictly monotonically and computes unread_count
// against max(uc.MaxSeq, effectiveMaxSeq), supporting accurate dynamic unread counts in ReadFanout groups.
func (uc *UserConversation) MarkReadWithEffectiveMaxSeq(
	eventID string,
	targetSeq uint64,
	effectiveMaxSeq uint64,
	sourceDeviceID string,
	syncVersion uint64,
	now time.Time,
) (bool, error) {
	if targetSeq <= uc.ReadSeq {
		return false, nil
	}

	maxSeq := uc.MaxSeq
	if effectiveMaxSeq > maxSeq {
		maxSeq = effectiveMaxSeq
	}

	uc.ReadSeq = targetSeq
	uc.UnreadCount = computeUnreadCount(maxSeq, uc.ReadSeq)
	uc.advanceSyncVersion(syncVersion, now)

	uc.RecordEvent(event.NewConversationReadDomainEvent(
		eventID,
		uc.UserID,
		uc.ConversationID,
		int16(uc.ConvType),
		uc.PeerID,
		uc.ReadSeq,
		sourceDeviceID,
		now,
	))
	return true, nil
}

// ClearHistory monotonically advances min_visible_seq to max(min_visible_seq, max_seq).
func (uc *UserConversation) ClearHistory(syncVersion uint64, now time.Time) bool {
	return uc.ClearHistoryWithEffectiveMaxSeq(uc.MaxSeq, syncVersion, now)
}

// ClearHistoryWithEffectiveMaxSeq monotonically advances min_visible_seq to max(min_visible_seq, max(uc.MaxSeq, effectiveMaxSeq)).
func (uc *UserConversation) ClearHistoryWithEffectiveMaxSeq(effectiveMaxSeq uint64, syncVersion uint64, now time.Time) bool {
	maxSeq := uc.MaxSeq
	if effectiveMaxSeq > maxSeq {
		maxSeq = effectiveMaxSeq
	}
	if maxSeq <= uc.MinVisibleSeq {
		return false
	}
	uc.MinVisibleSeq = maxSeq
	uc.advanceSyncVersion(syncVersion, now)
	return true
}

// UpdateSettings updates pinned, muted, and/or draft fields when provided.
func (uc *UserConversation) UpdateSettings(pinned *bool, muted *bool, draft *string, syncVersion uint64, now time.Time) bool {
	changed := false
	if pinned != nil && uc.IsPinned != *pinned {
		uc.IsPinned = *pinned
		changed = true
	}
	if muted != nil && uc.IsMuted != *muted {
		uc.IsMuted = *muted
		changed = true
	}
	if draft != nil && uc.Draft != *draft {
		uc.Draft = *draft
		changed = true
	}
	if changed {
		uc.advanceSyncVersion(syncVersion, now)
	}
	return changed
}

func (uc *UserConversation) advanceSyncVersion(candidate uint64, now time.Time) {
	if candidate <= uc.SyncVersion {
		candidate = uc.SyncVersion + 1
	}
	uc.SyncVersion = candidate
	uc.UpdatedAt = now.UTC()
}

func computeUnreadCount(maxSeq, readSeq uint64) uint32 {
	if maxSeq <= readSeq {
		return 0
	}
	diff := maxSeq - readSeq
	if diff > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(diff)
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	count := 0
	for idx := range s {
		if count == maxRunes {
			return s[:idx]
		}
		count++
	}
	return s
}
