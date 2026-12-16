package grpc

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	messagev1 "github.com/hxf/im-ddd/api/gen/go/message/v1"
	"github.com/hxf/im-ddd/pkg/obs"
	"github.com/hxf/im-ddd/services/message/internal/domain/model"
	"github.com/hxf/im-ddd/services/message/internal/usecase/port/inbound"
)

// Server implements im.message.v1.MessageServiceServer as an inbound hexagonal driving adapter.
type Server struct {
	messagev1.UnimplementedMessageServiceServer

	sendUC     inbound.SendMessageUseCase
	recallUC   inbound.RecallMessageUseCase
	syncUC     inbound.SyncMessagesByRangeUseCase
	getByIDsUC inbound.GetMessagesByIDsUseCase
	logger     *slog.Logger
}

// NewServer constructs a gRPC MessageServiceServer wired to the inbound use case ports.
func NewServer(
	sendUC inbound.SendMessageUseCase,
	recallUC inbound.RecallMessageUseCase,
	syncUC inbound.SyncMessagesByRangeUseCase,
	getByIDsUC inbound.GetMessagesByIDsUseCase,
	logger *slog.Logger,
) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	return &Server{
		sendUC:     sendUC,
		recallUC:   recallUC,
		syncUC:     syncUC,
		getByIDsUC: getByIDsUC,
		logger:     logger,
	}
}

// SendMessage persists a message, allocates its conversation seq, and schedules outbox delivery.
func (s *Server) SendMessage(ctx context.Context, req *messagev1.SendMessageRequest) (*messagev1.SendMessageResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}

	var payloadBytes []byte
	if req.Payload != nil {
		var err error
		payloadBytes, err = proto.Marshal(req.Payload)
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "marshal payload: %v", err)
		}
	}

	cmd := inbound.SendMessageCommand{
		SenderID:       req.SenderId,
		ClientMsgID:    req.ClientMsgId,
		ConversationID: req.ConversationId,
		ConvType:       model.ConversationType(req.ConvType),
		TargetID:       req.TargetId,
		MsgType:        model.MessageType(req.MsgType),
		Payload:        fromProtoPayload(req.Payload),
		PayloadBytes:   payloadBytes,
		SourceDeviceID: req.SourceDeviceId,
	}

	res, err := s.sendUC.Execute(ctx, cmd)
	if err != nil {
		return nil, s.mapError(ctx, err)
	}

	return &messagev1.SendMessageResponse{
		MsgId:          res.MsgID,
		ConversationId: res.ConversationID,
		Seq:            res.Seq,
		ServerTsMs:     res.ServerTsMs,
		Deduplicated:   res.Deduplicated,
	}, nil
}

const maxSendBatchSize = 64

// SendMessageBatch persists an ordered batch of messages, returning one positional result per item.
func (s *Server) SendMessageBatch(ctx context.Context, req *messagev1.SendMessageBatchRequest) (*messagev1.SendMessageBatchResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}
	if len(req.Items) == 0 {
		return &messagev1.SendMessageBatchResponse{}, nil
	}
	if len(req.Items) > maxSendBatchSize {
		return nil, status.Errorf(codes.InvalidArgument, "batch size %d exceeds max %d", len(req.Items), maxSendBatchSize)
	}

	results := make([]*messagev1.SendMessageBatchItemResult, len(req.Items))
	batchItems := make([]inbound.BatchSendItem, 0, len(req.Items))
	itemIndices := make([]int, 0, len(req.Items))

	for i, item := range req.Items {
		if item == nil || item.Request == nil {
			results[i] = &messagev1.SendMessageBatchItemResult{
				GrpcCode: uint32(codes.InvalidArgument),
				ErrorMsg: "request cannot be nil",
			}
			continue
		}
		var payloadBytes []byte
		if item.Request.Payload != nil {
			var err error
			payloadBytes, err = proto.Marshal(item.Request.Payload)
			if err != nil {
				results[i] = &messagev1.SendMessageBatchItemResult{
					GrpcCode: uint32(codes.InvalidArgument),
					ErrorMsg: "marshal payload: " + err.Error(),
				}
				continue
			}
		}
		batchItems = append(batchItems, inbound.BatchSendItem{
			Cmd: inbound.SendMessageCommand{
				SenderID:       item.Request.SenderId,
				ClientMsgID:    item.Request.ClientMsgId,
				ConversationID: item.Request.ConversationId,
				ConvType:       model.ConversationType(item.Request.ConvType),
				TargetID:       item.Request.TargetId,
				MsgType:        model.MessageType(item.Request.MsgType),
				Payload:        fromProtoPayload(item.Request.Payload),
				PayloadBytes:   payloadBytes,
				SourceDeviceID: item.Request.SourceDeviceId,
			},
			Traceparent: item.Traceparent,
			RequestID:   item.RequestId,
		})
		itemIndices = append(itemIndices, i)
	}

	var outcomes []inbound.BatchSendOutcome
	if len(batchItems) > 0 {
		if batchUC, ok := s.sendUC.(inbound.SendMessageBatchUseCase); ok {
			outcomes = batchUC.ExecuteBatch(ctx, batchItems)
		} else {
			outcomes = make([]inbound.BatchSendOutcome, len(batchItems))
			for i, bi := range batchItems {
				itemCtx := batchItemContext(ctx, bi.Traceparent, bi.RequestID)
				res, err := s.sendUC.Execute(itemCtx, bi.Cmd)
				outcomes[i] = inbound.BatchSendOutcome{Result: res, Err: err}
			}
		}
	}

	for i, out := range outcomes {
		dstIdx := itemIndices[i]
		if out.Err != nil {
			itemCtx := batchItemContext(ctx, batchItems[i].Traceparent, batchItems[i].RequestID)
			mapped := s.mapError(itemCtx, out.Err)
			st, _ := status.FromError(mapped)
			results[dstIdx] = &messagev1.SendMessageBatchItemResult{
				GrpcCode: uint32(st.Code()),
				ErrorMsg: st.Message(),
			}
			continue
		}
		if out.Result == nil {
			results[dstIdx] = &messagev1.SendMessageBatchItemResult{
				GrpcCode: uint32(codes.Internal),
				ErrorMsg: "internal server error",
			}
			continue
		}
		results[dstIdx] = &messagev1.SendMessageBatchItemResult{
			Response: &messagev1.SendMessageResponse{
				MsgId:          out.Result.MsgID,
				ConversationId: out.Result.ConversationID,
				Seq:            out.Result.Seq,
				ServerTsMs:     out.Result.ServerTsMs,
				Deduplicated:   out.Result.Deduplicated,
			},
		}
	}

	return &messagev1.SendMessageBatchResponse{Results: results}, nil
}

func batchItemContext(parent context.Context, traceparent, requestID string) context.Context {
	out := parent
	if traceparent != "" {
		out = obs.ExtractTraceparent(out, traceparent)
	}
	if requestID != "" {
		out = obs.WithRequestID(out, requestID)
	}
	return out
}

// RecallMessage recalls a message subject to aggregate authorization and recall window invariants.
func (s *Server) RecallMessage(ctx context.Context, req *messagev1.RecallMessageRequest) (*messagev1.RecallMessageResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}

	res, err := s.recallUC.Execute(ctx, inbound.RecallMessageCommand{
		OperatorID: req.OperatorId,
		MsgID:      req.MsgId,
	})
	if err != nil {
		return nil, s.mapError(ctx, err)
	}

	return &messagev1.RecallMessageResponse{
		Ok:           res.OK,
		RecalledAtMs: res.RecalledAtMs,
	}, nil
}

// SyncMessagesByRange fetches messages in [from_seq, to_seq] ascending for offline sync & gap healing.
func (s *Server) SyncMessagesByRange(ctx context.Context, req *messagev1.SyncMessagesByRangeRequest) (*messagev1.SyncMessagesByRangeResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}

	res, err := s.syncUC.Execute(ctx, inbound.SyncMessagesByRangeQuery{
		UserID:         req.UserId,
		ConversationID: req.ConversationId,
		FromSeq:        req.FromSeq,
		ToSeq:          req.ToSeq,
		Limit:          req.Limit,
	})
	if err != nil {
		return nil, s.mapError(ctx, err)
	}

	items, err := toProtoMessageItems(res.Messages)
	if err != nil {
		return nil, s.mapError(ctx, err)
	}

	return &messagev1.SyncMessagesByRangeResponse{
		Messages: items,
		HasMore:  res.HasMore,
	}, nil
}

// GetMessagesByIDs fetches a batch of messages by snowflake msg_ids.
func (s *Server) GetMessagesByIDs(ctx context.Context, req *messagev1.GetMessagesByIDsRequest) (*messagev1.GetMessagesByIDsResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request cannot be nil")
	}

	res, err := s.getByIDsUC.Execute(ctx, inbound.GetMessagesByIDsQuery{
		MsgIDs: req.MsgIds,
	})
	if err != nil {
		return nil, s.mapError(ctx, err)
	}

	items, err := toProtoMessageItems(res.Messages)
	if err != nil {
		return nil, s.mapError(ctx, err)
	}

	return &messagev1.GetMessagesByIDsResponse{
		Messages: items,
	}, nil
}

func (s *Server) mapError(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, model.ErrInvalidConversationID),
		errors.Is(err, model.ErrInvalidMessage),
		errors.Is(err, model.ErrInvalidPayload),
		errors.Is(err, model.ErrTextEmpty),
		errors.Is(err, model.ErrTextTooLong),
		errors.Is(err, model.ErrInvalidClientMsgID),
		errors.Is(err, model.ErrInvalidSeq):
		return status.Error(codes.InvalidArgument, err.Error())

	case errors.Is(err, model.ErrSendNotAllowed),
		errors.Is(err, model.ErrSendForbidden),
		errors.Is(err, model.ErrRecallForbidden):
		return status.Error(codes.PermissionDenied, err.Error())

	case errors.Is(err, model.ErrMessageNotFound):
		return status.Error(codes.NotFound, err.Error())

	case errors.Is(err, model.ErrRecallWindowExpired),
		errors.Is(err, model.ErrAlreadyRecalled):
		return status.Error(codes.FailedPrecondition, err.Error())

	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())

	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())

	default:
		obs.LoggerFromContext(ctx).Error("message grpc internal error", slog.Any("error", err))
		return status.Error(codes.Internal, "internal server error")
	}
}

func fromProtoPayload(pb *commonv1.MessagePayload) model.MessagePayload {
	if pb == nil {
		return model.MessagePayload{}
	}
	out := model.MessagePayload{}
	if len(pb.Ext) > 0 {
		out.Ext = make(map[string]string, len(pb.Ext))
		for k, v := range pb.Ext {
			out.Ext[k] = v
		}
	}

	switch b := pb.Body.(type) {
	case *commonv1.MessagePayload_Text:
		if b.Text != nil {
			mentions := make([]uint64, len(b.Text.MentionedUserIds))
			copy(mentions, b.Text.MentionedUserIds)
			out.Text = &model.TextBody{
				Content:          b.Text.Content,
				MentionedUserIDs: mentions,
				MentionAll:       b.Text.MentionAll,
			}
		}
	case *commonv1.MessagePayload_Image:
		if b.Image != nil {
			out.Image = &model.ImageBody{
				MediaID:   b.Image.MediaId,
				Width:     b.Image.Width,
				Height:    b.Image.Height,
				MimeType:  b.Image.MimeType,
				SizeBytes: b.Image.SizeBytes,
			}
		}
	case *commonv1.MessagePayload_Voice:
		if b.Voice != nil {
			out.Voice = &model.VoiceBody{
				MediaID:     b.Voice.MediaId,
				DurationSec: b.Voice.DurationSec,
				SizeBytes:   b.Voice.SizeBytes,
			}
		}
	case *commonv1.MessagePayload_File:
		if b.File != nil {
			out.File = &model.FileBody{
				MediaID:   b.File.MediaId,
				FileName:  b.File.FileName,
				MimeType:  b.File.MimeType,
				SizeBytes: b.File.SizeBytes,
			}
		}
	case *commonv1.MessagePayload_System:
		if b.System != nil {
			params := make([]byte, len(b.System.ParamsJson))
			copy(params, b.System.ParamsJson)
			out.System = &model.SystemBody{
				EventCode:  b.System.EventCode,
				ParamsJSON: params,
			}
		}
	}
	return out
}

func toProtoMessageItems(views []inbound.MessageView) ([]*commonv1.MessageItem, error) {
	if len(views) == 0 {
		return nil, nil
	}
	items := make([]*commonv1.MessageItem, len(views))
	for i, v := range views {
		pbPayload, err := viewToProtoPayload(v)
		if err != nil {
			return nil, err
		}
		items[i] = &commonv1.MessageItem{
			MsgId:          v.MsgID,
			ConversationId: v.ConversationID,
			ConvType:       commonv1.ConversationType(v.ConvType),
			Seq:            v.Seq,
			SenderId:       v.SenderID,
			ClientMsgId:    v.ClientMsgID,
			MsgType:        commonv1.MessageType(v.MsgType),
			Payload:        pbPayload,
			Status:         commonv1.MessageStatus(v.Status),
			RecalledBy:     v.RecalledBy,
			RecalledAtMs:   v.RecalledAtMs,
			CreatedAtMs:    v.CreatedAtMs,
		}
	}
	return items, nil
}

func viewToProtoPayload(v inbound.MessageView) (*commonv1.MessagePayload, error) {
	if v.Status == model.MsgStatusRecalled {
		return &commonv1.MessagePayload{}, nil
	}
	if len(v.PayloadBytes) > 0 {
		pb := &commonv1.MessagePayload{}
		if err := proto.Unmarshal(v.PayloadBytes, pb); err != nil {
			return nil, err
		}
		return pb, nil
	}
	return domainToProtoPayload(v.Payload), nil
}

func domainToProtoPayload(p model.MessagePayload) *commonv1.MessagePayload {
	pb := &commonv1.MessagePayload{
		Ext: p.Ext,
	}
	switch {
	case p.Text != nil:
		pb.Body = &commonv1.MessagePayload_Text{
			Text: &commonv1.TextBody{
				Content:          p.Text.Content,
				MentionedUserIds: p.Text.MentionedUserIDs,
				MentionAll:       p.Text.MentionAll,
			},
		}
	case p.Image != nil:
		pb.Body = &commonv1.MessagePayload_Image{
			Image: &commonv1.ImageBody{
				MediaId:   p.Image.MediaID,
				Width:     p.Image.Width,
				Height:    p.Image.Height,
				MimeType:  p.Image.MimeType,
				SizeBytes: p.Image.SizeBytes,
			},
		}
	case p.Voice != nil:
		pb.Body = &commonv1.MessagePayload_Voice{
			Voice: &commonv1.VoiceBody{
				MediaId:     p.Voice.MediaID,
				DurationSec: p.Voice.DurationSec,
				SizeBytes:   p.Voice.SizeBytes,
			},
		}
	case p.File != nil:
		pb.Body = &commonv1.MessagePayload_File{
			File: &commonv1.FileBody{
				MediaId:   p.File.MediaID,
				FileName:  p.File.FileName,
				MimeType:  p.File.MimeType,
				SizeBytes: p.File.SizeBytes,
			},
		}
	case p.System != nil:
		pb.Body = &commonv1.MessagePayload_System{
			System: &commonv1.SystemBody{
				EventCode:  p.System.EventCode,
				ParamsJson: p.System.ParamsJSON,
			},
		}
	}
	return pb
}
