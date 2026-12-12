package query

import (
	"context"

	"github.com/hxf/im-ddd/services/message/internal/domain/model"
	"github.com/hxf/im-ddd/services/message/internal/usecase/port/inbound"
	"github.com/hxf/im-ddd/services/message/internal/usecase/port/outbound"
)

const (
	defaultSyncLimit uint32 = 50
	maxSyncLimit     uint32 = 200
)

// SyncMessagesByRangeHandler implements inbound.SyncMessagesByRangeUseCase via the CQRS read port.
type SyncMessagesByRangeHandler struct {
	queryStore outbound.MessageQueryStore
}

// NewSyncMessagesByRangeHandler constructs a SyncMessagesByRangeHandler.
func NewSyncMessagesByRangeHandler(queryStore outbound.MessageQueryStore) *SyncMessagesByRangeHandler {
	return &SyncMessagesByRangeHandler{queryStore: queryStore}
}

// Execute validates query parameters, normalizes pagination limits, and fetches messages by seq range.
func (h *SyncMessagesByRangeHandler) Execute(ctx context.Context, q inbound.SyncMessagesByRangeQuery) (*inbound.SyncMessagesByRangeResult, error) {
	convID, err := model.ParseConversationID(q.ConversationID)
	if err != nil {
		return nil, err
	}

	limit := q.Limit
	if limit == 0 {
		limit = defaultSyncLimit
	} else if limit > maxSyncLimit {
		limit = maxSyncLimit
	}

	if q.ToSeq > 0 && q.FromSeq > q.ToSeq {
		return &inbound.SyncMessagesByRangeResult{
			Messages: nil,
			HasMore:  false,
		}, nil
	}

	records, hasMore, err := h.queryStore.ListBySeqRange(ctx, convID.String(), q.FromSeq, q.ToSeq, limit)
	if err != nil {
		return nil, err
	}

	return &inbound.SyncMessagesByRangeResult{
		Messages: mapRecordsToViews(records),
		HasMore:  hasMore,
	}, nil
}

func mapRecordsToViews(records []outbound.MessageRecord) []inbound.MessageView {
	if len(records) == 0 {
		return nil
	}
	views := make([]inbound.MessageView, len(records))
	for i, r := range records {
		views[i] = inbound.MessageView{
			MsgID:          r.MsgID,
			ConversationID: r.ConversationID,
			ConvType:       r.ConvType,
			Seq:            r.Seq,
			SenderID:       r.SenderID,
			ClientMsgID:    r.ClientMsgID,
			MsgType:        r.MsgType,
			Payload:        r.Payload,
			PayloadBytes:   r.PayloadBytes,
			Status:         r.Status,
			RecalledBy:     r.RecalledBy,
			RecalledAtMs:   r.RecalledAtMs,
			CreatedAtMs:    r.CreatedAtMs,
		}
	}
	return views
}
