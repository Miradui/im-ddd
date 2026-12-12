package service

import (
	"strings"

	"github.com/hxf/im-ddd/services/message/internal/domain/model"
)

// ResolvedConversation holds the canonical ConversationID, ConversationType, and TargetID
// computed and validated by the domain resolver.
type ResolvedConversation struct {
	ConversationID model.ConversationID
	ConvType       model.ConversationType
	TargetID       uint64
}

// ResolveConversation deterministically computes and validates the canonical ConversationID
// and TargetID for a send request.
//
// For single conversations, regardless of whether rawConvID is omitted or provided by the
// client, the server always validates/computes it via model.NewSingleConversationID(senderID, targetID)
// so both participants always share the exact same timeline.
func ResolveConversation(
	senderID uint64,
	convType model.ConversationType,
	targetID uint64,
	rawConvID string,
) (ResolvedConversation, error) {
	if senderID == 0 {
		return ResolvedConversation{}, model.ErrInvalidMessage.WithMessage("sender_id must be greater than zero")
	}

	rawConvID = strings.TrimSpace(rawConvID)

	if convType == model.ConvTypeUnspecified && rawConvID != "" {
		parsed, err := model.ParseConversationID(rawConvID)
		if err != nil {
			return ResolvedConversation{}, err
		}
		convType = parsed.Type()
	}

	switch convType {
	case model.ConvTypeSingle:
		if targetID == 0 {
			if rawConvID == "" {
				return ResolvedConversation{}, model.ErrInvalidConversationID.WithMessage("single chat requires target_id or conversation_id")
			}
			parsed, err := model.ParseConversationID(rawConvID)
			if err != nil {
				return ResolvedConversation{}, err
			}
			if parsed.Type() != model.ConvTypeSingle {
				return ResolvedConversation{}, model.ErrInvalidConversationID.WithMessage("conversation_id is not a single conversation")
			}
			peerID, ok := parsed.PeerUserID(senderID)
			if !ok {
				return ResolvedConversation{}, model.ErrInvalidConversationID.WithMessage("sender_id is not a participant of conversation_id")
			}
			targetID = peerID
		}

		expected, err := model.NewSingleConversationID(senderID, targetID)
		if err != nil {
			return ResolvedConversation{}, err
		}
		if rawConvID != "" && rawConvID != expected.String() {
			return ResolvedConversation{}, model.ErrInvalidConversationID.WithMessage("conversation_id does not match canonical c2c:<min>_<max> for sender_id and target_id")
		}
		return ResolvedConversation{
			ConversationID: expected,
			ConvType:       model.ConvTypeSingle,
			TargetID:       targetID,
		}, nil

	case model.ConvTypeGroup:
		if targetID == 0 {
			if rawConvID == "" {
				return ResolvedConversation{}, model.ErrInvalidConversationID.WithMessage("group chat requires target_id or conversation_id")
			}
			parsed, err := model.ParseConversationID(rawConvID)
			if err != nil {
				return ResolvedConversation{}, err
			}
			gid, ok := parsed.GroupID()
			if !ok {
				return ResolvedConversation{}, model.ErrInvalidConversationID.WithMessage("conversation_id is not a group conversation")
			}
			targetID = gid
		}

		expected, err := model.NewGroupConversationID(targetID)
		if err != nil {
			return ResolvedConversation{}, err
		}
		if rawConvID != "" && rawConvID != expected.String() {
			return ResolvedConversation{}, model.ErrInvalidConversationID.WithMessage("conversation_id does not match canonical grp:<group_id> for target_id")
		}
		return ResolvedConversation{
			ConversationID: expected,
			ConvType:       model.ConvTypeGroup,
			TargetID:       targetID,
		}, nil

	default:
		return ResolvedConversation{}, model.ErrInvalidMessage.WithMessage("conv_type must be single or group")
	}
}
