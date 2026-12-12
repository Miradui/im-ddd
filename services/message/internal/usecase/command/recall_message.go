package command

import (
	"context"
	"errors"
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/message/internal/domain/model"
	"github.com/hxf/im-ddd/services/message/internal/usecase/port/inbound"
	"github.com/hxf/im-ddd/services/message/internal/usecase/port/outbound"
)

// RecallMessageHandler implements inbound.RecallMessageUseCase.
type RecallMessageHandler struct {
	repo         outbound.MessageRepository
	roleResolver outbound.RecallRoleResolver
	notifier     outbound.OutboxNotifier
	recallWindow time.Duration
	clock        ddd.Clock
}

// NewRecallMessageHandler constructs a RecallMessageHandler.
func NewRecallMessageHandler(
	repo outbound.MessageRepository,
	roleResolver outbound.RecallRoleResolver,
	notifier outbound.OutboxNotifier,
	recallWindow time.Duration,
	clock ddd.Clock,
) *RecallMessageHandler {
	if recallWindow <= 0 {
		recallWindow = model.DefaultRecallWindow
	}
	if clock == nil {
		clock = ddd.SystemClock{}
	}
	return &RecallMessageHandler{
		repo:         repo,
		roleResolver: roleResolver,
		notifier:     notifier,
		recallWindow: recallWindow,
		clock:        clock,
	}
}

// Execute loads the target Message aggregate, enforces recall invariants, updates storage
// alongside the MessageRecalled outbox event, and triggers immediate relay notification.
func (h *RecallMessageHandler) Execute(ctx context.Context, cmd inbound.RecallMessageCommand) (*inbound.RecallMessageResult, error) {
	if cmd.OperatorID == 0 {
		return nil, model.ErrInvalidMessage.WithMessage("operator_id must be greater than zero")
	}
	if cmd.MsgID == 0 {
		return nil, model.ErrInvalidMessage.WithMessage("msg_id must be greater than zero")
	}

	msg, err := h.repo.FindByID(ctx, cmd.MsgID)
	if err != nil {
		return nil, err
	}

	operatorRole := model.GroupRoleMember
	senderRole := model.GroupRoleMember
	if msg.ConvType() == model.ConvTypeGroup && h.roleResolver != nil {
		groupID, ok := msg.ConversationID().GroupID()
		if !ok {
			groupID = msg.TargetID()
		}
		operatorRole, senderRole, err = h.roleResolver.ResolveGroupRoles(ctx, groupID, cmd.OperatorID, msg.SenderID())
		if err != nil {
			return nil, err
		}
	}

	err = msg.RecallWithSenderRole(cmd.OperatorID, operatorRole, senderRole, h.recallWindow, h.clock.Now())
	if err != nil {
		if errors.Is(err, model.ErrAlreadyRecalled) {
			return idempotentRecallResult(msg), nil
		}
		return nil, err
	}

	events := msg.PullEvents()
	if err := h.repo.UpdateWithOutbox(ctx, msg, events); err != nil {
		if errors.Is(err, model.ErrAlreadyRecalled) {
			if latest, findErr := h.repo.FindByID(ctx, cmd.MsgID); findErr == nil && latest != nil {
				return idempotentRecallResult(latest), nil
			}
			return idempotentRecallResult(msg), nil
		}
		return nil, err
	}

	if h.notifier != nil {
		h.notifier.Notify()
	}

	return idempotentRecallResult(msg), nil
}

func idempotentRecallResult(msg *model.Message) *inbound.RecallMessageResult {
	var recalledAtMs int64
	if ts := msg.RecalledAt(); ts != nil {
		recalledAtMs = ts.UnixMilli()
	}
	return &inbound.RecallMessageResult{
		OK:           true,
		RecalledAtMs: recalledAtMs,
	}
}
