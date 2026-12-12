package query

import (
	"context"

	"github.com/hxf/im-ddd/services/message/internal/usecase/port/inbound"
	"github.com/hxf/im-ddd/services/message/internal/usecase/port/outbound"
)

// GetMessagesByIDsHandler implements inbound.GetMessagesByIDsUseCase via the CQRS read port.
type GetMessagesByIDsHandler struct {
	queryStore outbound.MessageQueryStore
}

// NewGetMessagesByIDsHandler constructs a GetMessagesByIDsHandler.
func NewGetMessagesByIDsHandler(queryStore outbound.MessageQueryStore) *GetMessagesByIDsHandler {
	return &GetMessagesByIDsHandler{queryStore: queryStore}
}

// Execute fetches messages by their snowflake msg_ids, skipping invalid zero IDs and duplicates.
func (h *GetMessagesByIDsHandler) Execute(ctx context.Context, q inbound.GetMessagesByIDsQuery) (*inbound.GetMessagesByIDsResult, error) {
	if len(q.MsgIDs) == 0 {
		return &inbound.GetMessagesByIDsResult{}, nil
	}

	seen := make(map[uint64]struct{}, len(q.MsgIDs))
	ids := make([]uint64, 0, len(q.MsgIDs))
	for _, id := range q.MsgIDs {
		if id == 0 {
			continue
		}
		if _, exists := seen[id]; exists {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return &inbound.GetMessagesByIDsResult{}, nil
	}

	records, err := h.queryStore.FindByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}

	return &inbound.GetMessagesByIDsResult{
		Messages: mapRecordsToViews(records),
	}, nil
}
