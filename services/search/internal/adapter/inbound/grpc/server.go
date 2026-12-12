package grpc

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	searchv1 "github.com/hxf/im-ddd/api/gen/go/search/v1"
	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/search/internal/domain/model"
	"github.com/hxf/im-ddd/services/search/internal/usecase/port/inbound"
)

// Server adapts gRPC SearchService requests to SearchQueryUseCase.
type Server struct {
	searchv1.UnimplementedSearchServiceServer

	query inbound.SearchQueryUseCase
}

// NewServer constructs a SearchServiceServer gRPC adapter.
func NewServer(query inbound.SearchQueryUseCase) *Server {
	return &Server{query: query}
}

func (s *Server) SearchMessages(ctx context.Context, req *searchv1.SearchMessagesRequest) (*searchv1.SearchMessagesResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	res, err := s.query.SearchMessages(ctx, model.SearchQuery{
		UserID:         req.GetUserId(),
		ConversationID: req.GetConversationId(),
		Query:          req.GetQuery(),
		Limit:          req.GetLimit(),
		Cursor:         req.GetCursor(),
	})
	if err != nil {
		return nil, mapError(err)
	}

	hits := make([]*searchv1.SearchHit, 0, len(res.Hits))
	for _, h := range res.Hits {
		hits = append(hits, &searchv1.SearchHit{
			Message:   toProtoMessageItem(h.Message),
			Highlight: h.Highlight,
		})
	}
	return &searchv1.SearchMessagesResponse{
		Hits:       hits,
		NextCursor: res.NextCursor,
	}, nil
}

func toProtoMessageItem(doc model.IndexedMessage) *commonv1.MessageItem {
	var payload *commonv1.MessagePayload
	switch doc.MsgType {
	case model.MsgTypeFile:
		payload = &commonv1.MessagePayload{
			Body: &commonv1.MessagePayload_File{
				File: &commonv1.FileBody{
					FileName: doc.FileName,
				},
			},
		}
	default:
		if doc.TextContent != "" {
			payload = &commonv1.MessagePayload{
				Body: &commonv1.MessagePayload_Text{
					Text: &commonv1.TextBody{
						Content: doc.TextContent,
					},
				},
			}
		} else if doc.FileName != "" {
			payload = &commonv1.MessagePayload{
				Body: &commonv1.MessagePayload_File{
					File: &commonv1.FileBody{
						FileName: doc.FileName,
					},
				},
			}
		}
	}

	return &commonv1.MessageItem{
		MsgId:          doc.MsgID,
		ConversationId: doc.ConversationID,
		ConvType:       commonv1.ConversationType(doc.ConvType),
		Seq:            doc.Seq,
		SenderId:       doc.SenderID,
		ClientMsgId:    doc.ClientMsgID,
		MsgType:        commonv1.MessageType(doc.MsgType),
		Payload:        payload,
		Status:         commonv1.MessageStatus_MESSAGE_STATUS_NORMAL,
		CreatedAtMs:    doc.CreatedAtMs,
	}
}

func mapError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, model.ErrInvalidUserID),
		errors.Is(err, model.ErrInvalidCursor),
		errors.Is(err, model.ErrInvalidMessage):
		return status.Error(codes.InvalidArgument, err.Error())
	}
	var de *ddd.DomainError
	if errors.As(err, &de) {
		return status.Error(codes.InvalidArgument, de.Error())
	}
	return status.Error(codes.Internal, err.Error())
}
