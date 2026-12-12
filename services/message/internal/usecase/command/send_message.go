package command

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/pkg/idgen"
	"github.com/hxf/im-ddd/pkg/obs"
	"github.com/hxf/im-ddd/services/message/internal/domain/model"
	"github.com/hxf/im-ddd/services/message/internal/domain/service"
	"github.com/hxf/im-ddd/services/message/internal/usecase/port/inbound"
	"github.com/hxf/im-ddd/services/message/internal/usecase/port/outbound"
)

const maxSeqConflictRetries = 3

// SendMessageHandler implements inbound.SendMessageUseCase.
type SendMessageHandler struct {
	repo          outbound.MessageRepository
	seqAllocator  outbound.SequenceAllocator
	idempStore    outbound.IdempotencyStore
	policyChecker outbound.SendPolicyChecker
	mediaVerifier outbound.MediaVerifier
	notifier      outbound.OutboxNotifier
	idGen         idgen.Generator
	clock         ddd.Clock
	logger        *slog.Logger
}

// SendMessageOption configures optional collaborators on SendMessageHandler.
type SendMessageOption func(*SendMessageHandler)

// WithMediaVerifier injects an optional rich-media readiness ACL verifier.
func WithMediaVerifier(verifier outbound.MediaVerifier) SendMessageOption {
	return func(h *SendMessageHandler) {
		h.mediaVerifier = verifier
	}
}

// NewSendMessageHandler constructs a SendMessageHandler with all required outbound ports.
func NewSendMessageHandler(
	repo outbound.MessageRepository,
	seqAllocator outbound.SequenceAllocator,
	idempStore outbound.IdempotencyStore,
	policyChecker outbound.SendPolicyChecker,
	notifier outbound.OutboxNotifier,
	idGen idgen.Generator,
	clock ddd.Clock,
	logger *slog.Logger,
	opts ...SendMessageOption,
) *SendMessageHandler {
	if clock == nil {
		clock = ddd.SystemClock{}
	}
	if logger == nil {
		logger = slog.Default()
	}
	h := &SendMessageHandler{
		repo:          repo,
		seqAllocator:  seqAllocator,
		idempStore:    idempStore,
		policyChecker: policyChecker,
		notifier:      notifier,
		idGen:         idGen,
		clock:         clock,
		logger:        logger,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(h)
		}
	}
	return h
}

// Execute validates inputs, checks idempotency and send policy, allocates a monotonic per-conversation
// sequence number, persists the Message aggregate atomically with its outbox event, and wakes the relay.
func (h *SendMessageHandler) Execute(ctx context.Context, cmd inbound.SendMessageCommand) (*inbound.SendMessageResult, error) {
	if cmd.SenderID == 0 {
		return nil, model.ErrInvalidMessage.WithMessage("sender_id must be greater than zero")
	}
	clientMsgID := strings.TrimSpace(cmd.ClientMsgID)
	if len(clientMsgID) == 0 || len(clientMsgID) > model.MaxClientMsgIDBytes {
		return nil, model.ErrInvalidClientMsgID
	}

	resolved, err := service.ResolveConversation(cmd.SenderID, cmd.ConvType, cmd.TargetID, cmd.ConversationID)
	if err != nil {
		return nil, err
	}

	// Validate payload before allocating seq so invalid requests never create sequence holes.
	if err := cmd.Payload.Validate(cmd.MsgType); err != nil {
		return nil, err
	}

	// 1. Fast-path idempotency cache check (Redis).
	if h.idempStore != nil {
		rec, hit, getErr := h.idempStore.Get(ctx, cmd.SenderID, clientMsgID)
		if getErr != nil {
			h.log(ctx).Warn("idempotency cache get failed, falling back to storage",
				slog.Uint64("sender_id", cmd.SenderID),
				slog.String("client_msg_id", clientMsgID),
				slog.Any("error", getErr),
			)
		} else if hit && rec != nil {
			return &inbound.SendMessageResult{
				MsgID:          rec.MsgID,
				ConversationID: rec.ConversationID,
				Seq:            rec.Seq,
				ServerTsMs:     rec.ServerTsMs,
				Deduplicated:   true,
			}, nil
		}
	}

	// 2. ACL send policy validation (blocklist / group membership / mute / fanout mode).
	fanoutMode := model.FanoutModeWrite
	if h.policyChecker != nil {
		fanoutMode, err = h.policyChecker.CanSend(
			ctx,
			cmd.SenderID,
			resolved.ConversationID,
			resolved.ConvType,
			resolved.TargetID,
		)
		if err != nil {
			return nil, err
		}
	}

	// 2.5. Rich-media asset readiness ACL verification BEFORE allocating seq so unready
	// media requests never waste sequence numbers.
	if h.mediaVerifier != nil {
		if mediaID := cmd.Payload.MediaID(); mediaID != "" {
			if verifyErr := h.mediaVerifier.VerifyMediaReady(ctx, mediaID); verifyErr != nil {
				if errors.Is(verifyErr, model.ErrInvalidPayload) {
					return nil, model.ErrInvalidPayload.WithMessage("media asset not ready")
				}
				return nil, verifyErr
			}
		}
	}

	// 3. Allocate snowflake msg_id.
	msgID, err := h.idGen.NextID()
	if err != nil {
		return nil, fmt.Errorf("send message: allocate msg_id: %w", err)
	}

	// 4. Allocate monotonic seq + persist Message & Outbox atomically.
	// Retry up to maxSeqConflictRetries if an extreme seq collision occurs on uk_conv_seq.
	var persisted *model.Message
	for attempt := 0; attempt < maxSeqConflictRetries; attempt++ {
		seq, seqErr := h.seqAllocator.NextSeq(ctx, resolved.ConversationID)
		if seqErr != nil {
			return nil, fmt.Errorf("send message: allocate seq: %w", seqErr)
		}

		msg, buildErr := model.NewMessage(model.NewMessageParams{
			MsgID:          msgID,
			ConversationID: resolved.ConversationID,
			ConvType:       resolved.ConvType,
			TargetID:       resolved.TargetID,
			Seq:            seq,
			SenderID:       cmd.SenderID,
			ClientMsgID:    clientMsgID,
			MsgType:        cmd.MsgType,
			Payload:        cmd.Payload,
			PayloadBytes:   cmd.PayloadBytes,
			TextContent:    cmd.Payload.TextContent(),
			FanoutMode:     fanoutMode,
			SourceDeviceID: cmd.SourceDeviceID,
			CreatedAt:      h.clock.Now(),
		})
		if buildErr != nil {
			return nil, buildErr
		}

		events := msg.PullEvents()
		saveErr := h.repo.SaveWithOutbox(ctx, msg, events)
		if saveErr == nil {
			persisted = msg
			break
		}

		// Unique index (sender_id, client_msg_id) fallback: recover existing message and return deduplicated=true.
		if errors.Is(saveErr, model.ErrDuplicateMessage) {
			return h.handleDuplicateFallback(ctx, cmd.SenderID, clientMsgID)
		}

		// Unique index (conversation_id, seq) extreme failover retry.
		if errors.Is(saveErr, model.ErrSeqConflict) && attempt+1 < maxSeqConflictRetries {
			h.log(ctx).Warn("sequence conflict detected on persist, retrying seq allocation",
				slog.String("conversation_id", resolved.ConversationID.String()),
				slog.Uint64("seq", seq),
				slog.Int("attempt", attempt+1),
			)
			continue
		}

		return nil, saveErr
	}

	// 5. Wake up outbox relay worker immediately for low-latency Kafka delivery.
	if h.notifier != nil {
		h.notifier.Notify()
	}

	serverTsMs := persisted.CreatedAt().UnixMilli()
	h.cacheIdempotencyBestEffort(ctx, cmd.SenderID, clientMsgID, outbound.IdempotencyRecord{
		MsgID:          persisted.MsgID(),
		ConversationID: persisted.ConversationID().String(),
		Seq:            persisted.Seq(),
		ServerTsMs:     serverTsMs,
	})

	return &inbound.SendMessageResult{
		MsgID:          persisted.MsgID(),
		ConversationID: persisted.ConversationID().String(),
		Seq:            persisted.Seq(),
		ServerTsMs:     serverTsMs,
		Deduplicated:   false,
	}, nil
}

func (h *SendMessageHandler) handleDuplicateFallback(
	ctx context.Context,
	senderID uint64,
	clientMsgID string,
) (*inbound.SendMessageResult, error) {
	existing, err := h.repo.FindByClientMsgID(ctx, senderID, clientMsgID)
	if err != nil {
		return nil, fmt.Errorf("send message: duplicate fallback lookup: %w", err)
	}
	serverTsMs := existing.CreatedAt().UnixMilli()
	h.cacheIdempotencyBestEffort(ctx, senderID, clientMsgID, outbound.IdempotencyRecord{
		MsgID:          existing.MsgID(),
		ConversationID: existing.ConversationID().String(),
		Seq:            existing.Seq(),
		ServerTsMs:     serverTsMs,
	})
	return &inbound.SendMessageResult{
		MsgID:          existing.MsgID(),
		ConversationID: existing.ConversationID().String(),
		Seq:            existing.Seq(),
		ServerTsMs:     serverTsMs,
		Deduplicated:   true,
	}, nil
}

func (h *SendMessageHandler) cacheIdempotencyBestEffort(
	ctx context.Context,
	senderID uint64,
	clientMsgID string,
	rec outbound.IdempotencyRecord,
) {
	if h.idempStore == nil {
		return
	}
	if err := h.idempStore.Set(ctx, senderID, clientMsgID, rec); err != nil {
		h.log(ctx).Warn("idempotency cache set failed",
			slog.Uint64("sender_id", senderID),
			slog.String("client_msg_id", clientMsgID),
			slog.Any("error", err),
		)
	}
}

func (h *SendMessageHandler) log(ctx context.Context) *slog.Logger {
	if l := obs.LoggerFromContext(ctx); l != nil {
		return l
	}
	return h.logger
}
