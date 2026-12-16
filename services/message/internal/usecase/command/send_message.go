package command

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/pkg/idgen"
	"github.com/hxf/im-ddd/pkg/obs"
	"github.com/hxf/im-ddd/services/message/internal/domain/model"
	"github.com/hxf/im-ddd/services/message/internal/domain/service"
	"github.com/hxf/im-ddd/services/message/internal/usecase/port/inbound"
	"github.com/hxf/im-ddd/services/message/internal/usecase/port/outbound"
)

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

// Compile-time port conformance assertions.
var (
	_ inbound.SendMessageUseCase      = (*SendMessageHandler)(nil)
	_ inbound.SendMessageBatchUseCase = (*SendMessageHandler)(nil)
)

// Execute validates inputs, checks idempotency and send policy, allocates a monotonic per-conversation
// sequence number, persists the Message aggregate atomically with its outbox event, and wakes the relay.
func (h *SendMessageHandler) Execute(ctx context.Context, cmd inbound.SendMessageCommand) (*inbound.SendMessageResult, error) {
	clientMsgID, resolved, err := validateSendCommand(cmd)
	if err != nil {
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
	// On cache miss we skip an upfront MongoDB read on the new-message hot path; if policy
	// or media verification rejects the request we still check MongoDB so a committed retry
	// recovers its original ACK even after permissions or media readiness changed.
	fanoutMode, err := h.checkPolicyAndMedia(ctx, cmd, resolved)
	if err != nil {
		return h.fallbackOrError(ctx, cmd.SenderID, clientMsgID, err)
	}

	return h.persistSingle(ctx, cmd, clientMsgID, resolved, fanoutMode)
}

type preparedBatchEntry struct {
	index       int
	item        inbound.BatchSendItem
	clientMsgID string
	resolved    service.ResolvedConversation
	fanoutMode  model.FanoutMode
}

type dedupKey struct {
	senderID    uint64
	clientMsgID string
}

// ExecuteBatch persists an ordered batch of messages while preserving per-message validation,
// per-message ACL and media verification, idempotency (including intra-batch duplicates and
// post-policy-change retries), and atomic contiguous sequences per conversation.
//
// When an intra-batch duplicate (sender_id, client_msg_id) appears at index j, the prefix before j
// is executed first so its outcome is finalized at causal position j: if the earlier attempt
// succeeded, item j receives a deduplicated copy; if it failed, item j begins the next segment and
// runs strictly before items[j+1:]. Batches with unique keys execute in a single pass with zero splits.
func (h *SendMessageHandler) ExecuteBatch(ctx context.Context, items []inbound.BatchSendItem) []inbound.BatchSendOutcome {
	if len(items) == 0 {
		return nil
	}
	if len(items) == 1 {
		itemCtx := itemContext(ctx, items[0].Traceparent, items[0].RequestID)
		res, err := h.Execute(itemCtx, items[0].Cmd)
		return []inbound.BatchSendOutcome{{Result: res, Err: err}}
	}

	outcomes := make([]inbound.BatchSendOutcome, len(items))
	resolvedByKey := make(map[dedupKey]*inbound.SendMessageResult, len(items))

	for segStart := 0; segStart < len(items); {
		if ctxErr := ctx.Err(); ctxErr != nil {
			for i := segStart; i < len(items); i++ {
				outcomes[i].Err = ctxErr
			}
			break
		}

		seenInSeg := make(map[dedupKey]bool, len(items)-segStart)
		segEnd := segStart
		for segEnd < len(items) {
			key, hasKey := batchDedupKey(items[segEnd].Cmd)
			if hasKey {
				if _, alreadyResolved := resolvedByKey[key]; alreadyResolved || seenInSeg[key] {
					break
				}
				seenInSeg[key] = true
			}
			segEnd++
		}

		if segEnd > segStart {
			h.executeUniqueSegment(ctx, items[segStart:segEnd], outcomes[segStart:segEnd])
			for i := segStart; i < segEnd; i++ {
				if outcomes[i].Err == nil && outcomes[i].Result != nil {
					if key, ok := batchDedupKey(items[i].Cmd); ok {
						resolvedByKey[key] = outcomes[i].Result
					}
				}
			}
		}

		if segEnd >= len(items) {
			break
		}

		// Item at segEnd shares a (sender_id, client_msg_id) with an earlier item.
		if ctxErr := ctx.Err(); ctxErr != nil {
			for i := segEnd; i < len(items); i++ {
				outcomes[i].Err = ctxErr
			}
			break
		}
		if _, _, err := validateSendCommand(items[segEnd].Cmd); err != nil {
			outcomes[segEnd].Err = err
			segStart = segEnd + 1
			continue
		}
		key, _ := batchDedupKey(items[segEnd].Cmd)
		if prev, ok := resolvedByKey[key]; ok {
			cp := *prev
			cp.Deduplicated = true
			outcomes[segEnd] = inbound.BatchSendOutcome{Result: &cp}
			segStart = segEnd + 1
			continue
		}
		// Earlier occurrence failed; run segEnd as the head of the next segment before items[segEnd+1:].
		segStart = segEnd
	}

	return outcomes
}

func batchDedupKey(cmd inbound.SendMessageCommand) (dedupKey, bool) {
	if cmd.SenderID == 0 {
		return dedupKey{}, false
	}
	cid := strings.TrimSpace(cmd.ClientMsgID)
	if len(cid) == 0 || len(cid) > model.MaxClientMsgIDBytes {
		return dedupKey{}, false
	}
	return dedupKey{senderID: cmd.SenderID, clientMsgID: cid}, true
}

func (h *SendMessageHandler) executeUniqueSegment(
	ctx context.Context,
	items []inbound.BatchSendItem,
	outcomes []inbound.BatchSendOutcome,
) {
	if len(items) == 1 {
		itemCtx := itemContext(ctx, items[0].Traceparent, items[0].RequestID)
		res, err := h.Execute(itemCtx, items[0].Cmd)
		outcomes[0] = inbound.BatchSendOutcome{Result: res, Err: err}
		return
	}

	entries := make([]*preparedBatchEntry, len(items))
	validIndices := make([]int, 0, len(items))

	// 1. Per-item input validation.
	for i, item := range items {
		clientMsgID, resolved, err := validateSendCommand(item.Cmd)
		if err != nil {
			outcomes[i].Err = err
			continue
		}
		entries[i] = &preparedBatchEntry{
			index:       i,
			item:        item,
			clientMsgID: clientMsgID,
			resolved:    resolved,
		}
		validIndices = append(validIndices, i)
	}

	// 2. Fast-path Redis idempotency lookup in a single batch round-trip when supported.
	unresolved := make([]int, 0, len(validIndices))
	if h.idempStore != nil && len(validIndices) > 0 {
		hits := h.lookupIdempotencyBatch(ctx, entries, validIndices)
		for pos, idx := range validIndices {
			if rec := hits[pos]; rec != nil {
				outcomes[idx].Result = &inbound.SendMessageResult{
					MsgID:          rec.MsgID,
					ConversationID: rec.ConversationID,
					Seq:            rec.Seq,
					ServerTsMs:     rec.ServerTsMs,
					Deduplicated:   true,
				}
				continue
			}
			unresolved = append(unresolved, idx)
		}
	} else {
		unresolved = append(unresolved, validIndices...)
	}

	const maxBatchCommitReserve = 1 * time.Second
	var (
		deadline      time.Time
		hasDeadline   bool
		commitReserve time.Duration
	)
	if dl, ok := ctx.Deadline(); ok {
		hasDeadline = true
		deadline = dl
		if initialRem := time.Until(dl); initialRem > 0 {
			commitReserve = min(maxBatchCommitReserve, initialRem/4)
		}
	}

	// 3 & 4. Validate and persist contiguous same-conversation runs in arrival order.
	// Committing each run before validating later conversations prevents slow upstream
	// policy/media RPCs on one conversation from starving earlier validated conversations.
	batchRepo, hasBatchRepo := h.repo.(outbound.BatchMessageRepository)
	for runStart := 0; runStart < len(unresolved); {
		if ctxErr := ctx.Err(); ctxErr != nil {
			for _, remIdx := range unresolved[runStart:] {
				outcomes[remIdx].Err = ctxErr
			}
			break
		}

		convID := entries[unresolved[runStart]].resolved.ConversationID
		runEnd := runStart + 1
		for runEnd < len(unresolved) && entries[unresolved[runEnd]].resolved.ConversationID == convID {
			runEnd++
		}
		runIndices := unresolved[runStart:runEnd]
		runStart = runEnd

		ready := make([]*preparedBatchEntry, 0, len(runIndices))
		for pos, idx := range runIndices {
			if ctxErr := ctx.Err(); ctxErr != nil {
				h.commitReadyRun(ctx, batchRepo, hasBatchRepo, convID, ready, outcomes)
				ready = ready[:0]
				for _, remIdx := range runIndices[pos:] {
					outcomes[remIdx].Err = ctxErr
				}
				break
			}

			// If validated items are already buffered in this run and remaining time is
			// within the commit reserve, persist them before starting another remote check.
			if len(ready) > 0 && hasDeadline && commitReserve > 0 && time.Until(deadline) <= commitReserve {
				h.commitReadyRun(ctx, batchRepo, hasBatchRepo, convID, ready, outcomes)
				ready = ready[:0]
				if ctxErr := ctx.Err(); ctxErr != nil {
					for _, remIdx := range runIndices[pos:] {
						outcomes[remIdx].Err = ctxErr
					}
					break
				}
			}

			e := entries[idx]
			itemCtx := itemContext(ctx, e.item.Traceparent, e.item.RequestID)
			checkCtx := itemCtx
			var cancelCheck context.CancelFunc
			if len(ready) > 0 && hasDeadline && commitReserve > 0 {
				checkCtx, cancelCheck = context.WithDeadline(itemCtx, deadline.Add(-commitReserve))
			}
			fanoutMode, err := h.checkPolicyAndMedia(checkCtx, e.item.Cmd, e.resolved)
			cappedTimeout := cancelCheck != nil && checkCtx.Err() == context.DeadlineExceeded && ctx.Err() == nil
			if cancelCheck != nil {
				cancelCheck()
			}
			if err != nil {
				if cappedTimeout && len(ready) > 0 {
					h.commitReadyRun(ctx, batchRepo, hasBatchRepo, convID, ready, outcomes)
					ready = ready[:0]
				}
				res, fbErr := h.fallbackOrError(itemCtx, e.item.Cmd.SenderID, e.clientMsgID, err)
				outcomes[idx] = inbound.BatchSendOutcome{Result: res, Err: fbErr}
				continue
			}
			e.fanoutMode = fanoutMode
			ready = append(ready, e)
		}
		h.commitReadyRun(ctx, batchRepo, hasBatchRepo, convID, ready, outcomes)
	}
}

func (h *SendMessageHandler) commitReadyRun(
	ctx context.Context,
	batchRepo outbound.BatchMessageRepository,
	hasBatchRepo bool,
	convID model.ConversationID,
	ready []*preparedBatchEntry,
	outcomes []inbound.BatchSendOutcome,
) {
	if len(ready) == 0 {
		return
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		for _, e := range ready {
			outcomes[e.index].Err = ctxErr
		}
		return
	}
	if len(ready) == 1 || !hasBatchRepo {
		for _, e := range ready {
			if ctxErr := ctx.Err(); ctxErr != nil {
				outcomes[e.index].Err = ctxErr
				continue
			}
			itemCtx := itemContext(ctx, e.item.Traceparent, e.item.RequestID)
			res, err := h.persistSingle(itemCtx, e.item.Cmd, e.clientMsgID, e.resolved, e.fanoutMode)
			outcomes[e.index] = inbound.BatchSendOutcome{Result: res, Err: err}
		}
		return
	}
	h.persistBatchRun(ctx, batchRepo, convID, ready, outcomes)
}

func validateSendCommand(cmd inbound.SendMessageCommand) (string, service.ResolvedConversation, error) {
	if cmd.SenderID == 0 {
		return "", service.ResolvedConversation{}, model.ErrInvalidMessage.WithMessage("sender_id must be greater than zero")
	}
	clientMsgID := strings.TrimSpace(cmd.ClientMsgID)
	if len(clientMsgID) == 0 || len(clientMsgID) > model.MaxClientMsgIDBytes {
		return "", service.ResolvedConversation{}, model.ErrInvalidClientMsgID
	}

	resolved, err := service.ResolveConversation(cmd.SenderID, cmd.ConvType, cmd.TargetID, cmd.ConversationID)
	if err != nil {
		return "", service.ResolvedConversation{}, err
	}

	// Validate payload before allocating seq so invalid requests never create sequence holes.
	if err := cmd.Payload.Validate(cmd.MsgType); err != nil {
		return "", service.ResolvedConversation{}, err
	}
	return clientMsgID, resolved, nil
}

func (h *SendMessageHandler) checkPolicyAndMedia(
	ctx context.Context,
	cmd inbound.SendMessageCommand,
	resolved service.ResolvedConversation,
) (model.FanoutMode, error) {
	fanoutMode := model.FanoutModeWrite
	if h.policyChecker != nil {
		var err error
		fanoutMode, err = h.policyChecker.CanSend(
			ctx,
			cmd.SenderID,
			resolved.ConversationID,
			resolved.ConvType,
			resolved.TargetID,
		)
		if err != nil {
			return model.FanoutModeUnspecified, err
		}
	}

	if h.mediaVerifier != nil {
		if mediaID := cmd.Payload.MediaID(); mediaID != "" {
			if verifyErr := h.mediaVerifier.VerifyMediaReady(ctx, mediaID); verifyErr != nil {
				if errors.Is(verifyErr, model.ErrInvalidPayload) {
					return model.FanoutModeUnspecified, model.ErrInvalidPayload.WithMessage("media asset not ready")
				}
				return model.FanoutModeUnspecified, verifyErr
			}
		}
	}
	return fanoutMode, nil
}

func (h *SendMessageHandler) fallbackOrError(
	ctx context.Context,
	senderID uint64,
	clientMsgID string,
	origErr error,
) (*inbound.SendMessageResult, error) {
	ack, lookupErr := h.loadCommittedAck(ctx, senderID, clientMsgID)
	if lookupErr == nil {
		return ack, nil
	}
	if errors.Is(lookupErr, model.ErrMessageNotFound) {
		return nil, origErr
	}
	return nil, lookupErr
}

func (h *SendMessageHandler) persistSingle(
	ctx context.Context,
	cmd inbound.SendMessageCommand,
	clientMsgID string,
	resolved service.ResolvedConversation,
	fanoutMode model.FanoutMode,
) (*inbound.SendMessageResult, error) {
	// 3. Allocate snowflake msg_id. On generator failure (e.g. clock rollback), still
	// check storage so retries of already-committed messages recover their original ACK.
	msgID, err := h.idGen.NextID()
	if err != nil {
		return h.fallbackOrError(ctx, cmd.SenderID, clientMsgID, fmt.Errorf("send message: allocate msg_id: %w", err))
	}

	// 4. Reserve once when an external allocator is configured. Only the transaction's
	// committed seq may reach the ACK or cache. If an external allocator (e.g. Redis)
	// fails on a cache miss, still check MongoDB so committed retries recover their ACK.
	var candidate uint64
	if h.seqAllocator != nil {
		candidate, err = h.seqAllocator.NextSeq(ctx, resolved.ConversationID)
		if err != nil {
			return h.fallbackOrError(ctx, cmd.SenderID, clientMsgID, fmt.Errorf("send message: allocate seq: %w", err))
		}
	}
	persisted, err := h.repo.AppendWithOutbox(ctx, model.NewMessageParams{
		MsgID:          msgID,
		ConversationID: resolved.ConversationID,
		ConvType:       resolved.ConvType,
		TargetID:       resolved.TargetID,
		Seq:            candidate,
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
	if errors.Is(err, model.ErrDuplicateMessage) {
		return h.loadCommittedAck(ctx, cmd.SenderID, clientMsgID)
	}
	if err != nil {
		return nil, err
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

func (h *SendMessageHandler) persistBatchRun(
	ctx context.Context,
	batchRepo outbound.BatchMessageRepository,
	convID model.ConversationID,
	run []*preparedBatchEntry,
	outcomes []inbound.BatchSendOutcome,
) {
	appendItems := make([]outbound.BatchAppendItem, len(run))
	for i, e := range run {
		msgID, err := h.idGen.NextID()
		if err != nil {
			idErr := fmt.Errorf("send message batch: allocate msg_id: %w", err)
			for _, rem := range run {
				if ctxErr := ctx.Err(); ctxErr != nil {
					outcomes[rem.index].Err = ctxErr
					continue
				}
				itemCtx := itemContext(ctx, rem.item.Traceparent, rem.item.RequestID)
				res, fbErr := h.fallbackOrError(itemCtx, rem.item.Cmd.SenderID, rem.clientMsgID, idErr)
				outcomes[rem.index] = inbound.BatchSendOutcome{Result: res, Err: fbErr}
			}
			return
		}
		appendItems[i] = outbound.BatchAppendItem{
			Params: model.NewMessageParams{
				MsgID:          msgID,
				ConversationID: e.resolved.ConversationID,
				ConvType:       e.resolved.ConvType,
				TargetID:       e.resolved.TargetID,
				SenderID:       e.item.Cmd.SenderID,
				ClientMsgID:    e.clientMsgID,
				MsgType:        e.item.Cmd.MsgType,
				Payload:        e.item.Cmd.Payload,
				PayloadBytes:   e.item.Cmd.PayloadBytes,
				TextContent:    e.item.Cmd.Payload.TextContent(),
				FanoutMode:     e.fanoutMode,
				SourceDeviceID: e.item.Cmd.SourceDeviceID,
				CreatedAt:      h.clock.Now(),
			},
			Traceparent: e.item.Traceparent,
		}
	}

	persistedMsgs, err := batchRepo.AppendBatchWithOutbox(ctx, convID, appendItems)
	if errors.Is(err, model.ErrDuplicateMessage) || errors.Is(err, model.ErrInvalidPayload) {
		// Batch transaction aborted cleanly with zero partial commits. Fall back to
		// sequential per-item persistence so duplicates recover their original ACK,
		// unpublishable/oversized items fail individually, and healthy siblings still
		// commit in arrival order.
		for _, e := range run {
			if ctxErr := ctx.Err(); ctxErr != nil {
				outcomes[e.index].Err = ctxErr
				continue
			}
			itemCtx := itemContext(ctx, e.item.Traceparent, e.item.RequestID)
			res, singleErr := h.persistSingle(itemCtx, e.item.Cmd, e.clientMsgID, e.resolved, e.fanoutMode)
			outcomes[e.index] = inbound.BatchSendOutcome{Result: res, Err: singleErr}
		}
		return
	}
	if err != nil {
		for _, e := range run {
			outcomes[e.index].Err = err
		}
		return
	}
	if len(persistedMsgs) != len(run) {
		mismatchErr := fmt.Errorf("send message batch: persisted count %d != expected %d", len(persistedMsgs), len(run))
		for _, e := range run {
			outcomes[e.index].Err = mismatchErr
		}
		return
	}

	if h.notifier != nil {
		h.notifier.Notify()
	}

	cacheEntries := make([]outbound.IdempotencyEntry, 0, len(run))
	for i, e := range run {
		persisted := persistedMsgs[i]
		serverTsMs := persisted.CreatedAt().UnixMilli()
		outcomes[e.index].Result = &inbound.SendMessageResult{
			MsgID:          persisted.MsgID(),
			ConversationID: persisted.ConversationID().String(),
			Seq:            persisted.Seq(),
			ServerTsMs:     serverTsMs,
			Deduplicated:   false,
		}
		cacheEntries = append(cacheEntries, outbound.IdempotencyEntry{
			SenderID:    e.item.Cmd.SenderID,
			ClientMsgID: e.clientMsgID,
			Record: outbound.IdempotencyRecord{
				MsgID:          persisted.MsgID(),
				ConversationID: persisted.ConversationID().String(),
				Seq:            persisted.Seq(),
				ServerTsMs:     serverTsMs,
			},
		})
	}
	h.cacheIdempotencyBatchBestEffort(ctx, cacheEntries)
}

func (h *SendMessageHandler) lookupIdempotencyBatch(
	ctx context.Context,
	entries []*preparedBatchEntry,
	indices []int,
) []*outbound.IdempotencyRecord {
	if bs, ok := h.idempStore.(outbound.BatchIdempotencyStore); ok {
		keys := make([]outbound.IdempotencyKey, len(indices))
		for i, idx := range indices {
			keys[i] = outbound.IdempotencyKey{
				SenderID:    entries[idx].item.Cmd.SenderID,
				ClientMsgID: entries[idx].clientMsgID,
			}
		}
		recs, err := bs.GetMany(ctx, keys)
		if err != nil {
			h.log(ctx).Warn("idempotency batch cache get failed, falling back to storage",
				slog.Int("batch_size", len(keys)),
				slog.Any("error", err),
			)
			return make([]*outbound.IdempotencyRecord, len(indices))
		}
		if len(recs) < len(indices) {
			padded := make([]*outbound.IdempotencyRecord, len(indices))
			copy(padded, recs)
			return padded
		}
		return recs
	}

	out := make([]*outbound.IdempotencyRecord, len(indices))
	for i, idx := range indices {
		e := entries[idx]
		rec, hit, err := h.idempStore.Get(ctx, e.item.Cmd.SenderID, e.clientMsgID)
		if err != nil {
			h.log(ctx).Warn("idempotency cache get failed, falling back to storage",
				slog.Uint64("sender_id", e.item.Cmd.SenderID),
				slog.String("client_msg_id", e.clientMsgID),
				slog.Any("error", err),
			)
			continue
		}
		if hit && rec != nil {
			out[i] = rec
		}
	}
	return out
}

func (h *SendMessageHandler) cacheIdempotencyBatchBestEffort(ctx context.Context, entries []outbound.IdempotencyEntry) {
	if h.idempStore == nil || len(entries) == 0 {
		return
	}
	if bs, ok := h.idempStore.(outbound.BatchIdempotencyStore); ok {
		if err := bs.SetMany(ctx, entries); err != nil {
			h.log(ctx).Warn("idempotency batch cache set failed",
				slog.Int("batch_size", len(entries)),
				slog.Any("error", err),
			)
		}
		return
	}
	for _, entry := range entries {
		h.cacheIdempotencyBestEffort(ctx, entry.SenderID, entry.ClientMsgID, entry.Record)
	}
}

func itemContext(parent context.Context, traceparent, requestID string) context.Context {
	out := parent
	if traceparent != "" {
		out = obs.ExtractTraceparent(out, traceparent)
	}
	if requestID != "" {
		out = obs.WithRequestID(out, requestID)
	}
	return out
}

func (h *SendMessageHandler) loadCommittedAck(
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
