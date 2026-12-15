package grpc_test

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	messagev1 "github.com/hxf/im-ddd/api/gen/go/message/v1"
	inboundgrpc "github.com/hxf/im-ddd/services/message/internal/adapter/inbound/grpc"
	"github.com/hxf/im-ddd/services/message/internal/domain/model"
	"github.com/hxf/im-ddd/services/message/internal/usecase/port/inbound"
)

type stubSendUC struct {
	fn func(ctx context.Context, cmd inbound.SendMessageCommand) (*inbound.SendMessageResult, error)
}

func (s *stubSendUC) Execute(ctx context.Context, cmd inbound.SendMessageCommand) (*inbound.SendMessageResult, error) {
	return s.fn(ctx, cmd)
}

type stubRecallUC struct {
	fn func(ctx context.Context, cmd inbound.RecallMessageCommand) (*inbound.RecallMessageResult, error)
}

func (s *stubRecallUC) Execute(ctx context.Context, cmd inbound.RecallMessageCommand) (*inbound.RecallMessageResult, error) {
	return s.fn(ctx, cmd)
}

type stubSyncUC struct {
	fn func(ctx context.Context, q inbound.SyncMessagesByRangeQuery) (*inbound.SyncMessagesByRangeResult, error)
}

func (s *stubSyncUC) Execute(ctx context.Context, q inbound.SyncMessagesByRangeQuery) (*inbound.SyncMessagesByRangeResult, error) {
	return s.fn(ctx, q)
}

type stubGetByIDsUC struct {
	fn func(ctx context.Context, q inbound.GetMessagesByIDsQuery) (*inbound.GetMessagesByIDsResult, error)
}

func (s *stubGetByIDsUC) Execute(ctx context.Context, q inbound.GetMessagesByIDsQuery) (*inbound.GetMessagesByIDsResult, error) {
	return s.fn(ctx, q)
}

func TestServer_RPCsAndErrorMapping(t *testing.T) {
	ctx := context.Background()

	pbPayload := &commonv1.MessagePayload{
		Body: &commonv1.MessagePayload_Text{
			Text: &commonv1.TextBody{Content: "hello grpc"},
		},
	}
	payloadBytes, _ := proto.Marshal(pbPayload)

	srv := inboundgrpc.NewServer(
		&stubSendUC{fn: func(_ context.Context, cmd inbound.SendMessageCommand) (*inbound.SendMessageResult, error) {
			if cmd.SenderID == 999 {
				return nil, model.ErrSendNotAllowed
			}
			if cmd.SenderID == 998 {
				return nil, model.ErrSendForbidden.WithMessage("recipient blocked sender")
			}
			if cmd.Payload.TextContent() != "hello grpc" {
				t.Fatalf("unexpected text content: %q", cmd.Payload.TextContent())
			}
			if len(cmd.PayloadBytes) == 0 {
				t.Fatalf("expected marshaled payload bytes")
			}
			return &inbound.SendMessageResult{
				MsgID:          888,
				ConversationID: "c2c:1001_1002",
				Seq:            7,
				ServerTsMs:     1700000000000,
			}, nil
		}},
		&stubRecallUC{fn: func(_ context.Context, cmd inbound.RecallMessageCommand) (*inbound.RecallMessageResult, error) {
			if cmd.MsgID == 404 {
				return nil, model.ErrMessageNotFound
			}
			return &inbound.RecallMessageResult{OK: true, RecalledAtMs: 1700000005000}, nil
		}},
		&stubSyncUC{fn: func(_ context.Context, q inbound.SyncMessagesByRangeQuery) (*inbound.SyncMessagesByRangeResult, error) {
			return &inbound.SyncMessagesByRangeResult{
				Messages: []inbound.MessageView{{
					MsgID:          888,
					ConversationID: q.ConversationID,
					ConvType:       model.ConvTypeSingle,
					Seq:            7,
					SenderID:       1001,
					ClientMsgID:    "cli-1",
					MsgType:        model.MsgTypeText,
					PayloadBytes:   payloadBytes,
					Status:         model.MsgStatusNormal,
					CreatedAtMs:    1700000000000,
				}},
				HasMore: true,
			}, nil
		}},
		&stubGetByIDsUC{fn: func(_ context.Context, q inbound.GetMessagesByIDsQuery) (*inbound.GetMessagesByIDsResult, error) {
			return &inbound.GetMessagesByIDsResult{
				Messages: []inbound.MessageView{{
					MsgID:          q.MsgIDs[0],
					ConversationID: "c2c:1001_1002",
					ConvType:       model.ConvTypeSingle,
					Seq:            7,
					SenderID:       1001,
					MsgType:        model.MsgTypeText,
					Payload:        model.MessagePayload{Text: &model.TextBody{Content: "fallback payload"}},
					Status:         model.MsgStatusNormal,
				}},
			}, nil
		}},
		nil,
	)

	// SendMessage success
	sendResp, err := srv.SendMessage(ctx, &messagev1.SendMessageRequest{
		SenderId:    1001,
		ClientMsgId: "cli-1",
		ConvType:    commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
		TargetId:    1002,
		MsgType:     commonv1.MessageType_MESSAGE_TYPE_TEXT,
		Payload:     pbPayload,
	})
	if err != nil {
		t.Fatalf("SendMessage failed: %v", err)
	}
	if sendResp.MsgId != 888 || sendResp.Seq != 7 || sendResp.ConversationId != "c2c:1001_1002" {
		t.Fatalf("unexpected sendResp: %+v", sendResp)
	}

	// SendMessage permission denied mapping (ErrSendNotAllowed and ErrSendForbidden)
	_, err = srv.SendMessage(ctx, &messagev1.SendMessageRequest{SenderId: 999})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied, got %v", status.Code(err))
	}
	_, err = srv.SendMessage(ctx, &messagev1.SendMessageRequest{SenderId: 998})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for ErrSendForbidden, got %v", status.Code(err))
	}

	// RecallMessage not found mapping
	_, err = srv.RecallMessage(ctx, &messagev1.RecallMessageRequest{OperatorId: 1001, MsgId: 404})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound, got %v", status.Code(err))
	}

	// SyncMessagesByRange round-trip from PayloadBytes
	syncResp, err := srv.SyncMessagesByRange(ctx, &messagev1.SyncMessagesByRangeRequest{
		UserId:         1001,
		ConversationId: "c2c:1001_1002",
		FromSeq:        1,
		Limit:          10,
	})
	if err != nil {
		t.Fatalf("SyncMessagesByRange failed: %v", err)
	}
	if !syncResp.HasMore || len(syncResp.Messages) != 1 || syncResp.Messages[0].Payload.GetText().GetContent() != "hello grpc" {
		t.Fatalf("unexpected syncResp: %+v", syncResp)
	}

	// GetMessagesByIDs fallback structured payload conversion
	getResp, err := srv.GetMessagesByIDs(ctx, &messagev1.GetMessagesByIDsRequest{MsgIds: []uint64{888}})
	if err != nil {
		t.Fatalf("GetMessagesByIDs failed: %v", err)
	}
	if len(getResp.Messages) != 1 || getResp.Messages[0].Payload.GetText().GetContent() != "fallback payload" {
		t.Fatalf("unexpected getResp: %+v", getResp)
	}
}

func TestServer_MessageQueriesRedactRecalledPayloads(t *testing.T) {
	ctx := context.Background()
	textBytes, err := proto.Marshal(&commonv1.MessagePayload{
		Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: "recalled text"}},
		Ext:  map[string]string{"preview": "recalled preview"},
	})
	if err != nil {
		t.Fatal(err)
	}
	views := []inbound.MessageView{
		{
			MsgID: 501, ConversationID: "grp:77", ConvType: model.ConvTypeGroup, Seq: 13,
			SenderID: 1001, ClientMsgID: "cli-1", MsgType: model.MsgTypeText, PayloadBytes: textBytes,
			Status: model.MsgStatusRecalled, RecalledBy: 3001, RecalledAtMs: 1700000013000, CreatedAtMs: 1700000001000,
		},
		{
			MsgID: 502, ConversationID: "grp:77", ConvType: model.ConvTypeGroup, Seq: 14,
			SenderID: 2001, ClientMsgID: "cli-2", MsgType: model.MsgTypeImage,
			Payload: model.MessagePayload{
				Image: &model.ImageBody{MediaID: "media-id", Width: 640, Height: 480, MimeType: "image/png", SizeBytes: 4096},
				Ext:   map[string]string{"thumbnail": "thumbnail-id"},
			},
			Status: model.MsgStatusRecalled, RecalledBy: 2001, RecalledAtMs: 1700000021000, CreatedAtMs: 1700000002000,
		},
		{
			MsgID: 503, ConversationID: "grp:77", ConvType: model.ConvTypeGroup, Seq: 15,
			SenderID: 1001, ClientMsgID: "cli-3", MsgType: model.MsgTypeText,
			Payload: model.MessagePayload{Text: &model.TextBody{Content: "visible"}},
			Status:  model.MsgStatusNormal, CreatedAtMs: 1700000003000,
		},
	}

	srv := inboundgrpc.NewServer(
		nil, nil,
		&stubSyncUC{fn: func(context.Context, inbound.SyncMessagesByRangeQuery) (*inbound.SyncMessagesByRangeResult, error) {
			return &inbound.SyncMessagesByRangeResult{Messages: views}, nil
		}},
		&stubGetByIDsUC{fn: func(context.Context, inbound.GetMessagesByIDsQuery) (*inbound.GetMessagesByIDsResult, error) {
			return &inbound.GetMessagesByIDsResult{Messages: views}, nil
		}},
		nil,
	)

	assertMessages := func(t *testing.T, items []*commonv1.MessageItem) {
		t.Helper()
		if len(items) != len(views) {
			t.Fatalf("got %d messages, want %d", len(items), len(views))
		}
		for i, v := range views {
			want := &commonv1.MessageItem{
				MsgId:          v.MsgID,
				ConversationId: v.ConversationID,
				ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_GROUP,
				Seq:            v.Seq,
				SenderId:       v.SenderID,
				ClientMsgId:    v.ClientMsgID,
				MsgType:        commonv1.MessageType(v.MsgType),
				Payload:        &commonv1.MessagePayload{},
				Status:         commonv1.MessageStatus(v.Status),
				RecalledBy:     v.RecalledBy,
				RecalledAtMs:   v.RecalledAtMs,
				CreatedAtMs:    v.CreatedAtMs,
			}
			if v.Status == model.MsgStatusNormal {
				want.Payload.Body = &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: "visible"}}
			}
			if !proto.Equal(items[i], want) {
				t.Errorf("message %d: got %v, want %v", i, items[i], want)
			}
		}
	}
	t.Run("SyncMessagesByRange", func(t *testing.T) {
		resp, err := srv.SyncMessagesByRange(ctx, &messagev1.SyncMessagesByRangeRequest{
			UserId: 1001, ConversationId: "grp:77", FromSeq: 13,
		})
		if err != nil {
			t.Fatal(err)
		}
		assertMessages(t, resp.Messages)
	})
	t.Run("GetMessagesByIDs", func(t *testing.T) {
		resp, err := srv.GetMessagesByIDs(ctx, &messagev1.GetMessagesByIDsRequest{MsgIds: []uint64{501, 502, 503}})
		if err != nil {
			t.Fatal(err)
		}
		assertMessages(t, resp.Messages)
	})
}

type stubBatchSendUC struct {
	stubSendUC
	batchFn func(ctx context.Context, items []inbound.BatchSendItem) []inbound.BatchSendOutcome
}

func (s *stubBatchSendUC) ExecuteBatch(ctx context.Context, items []inbound.BatchSendItem) []inbound.BatchSendOutcome {
	return s.batchFn(ctx, items)
}

func TestServer_SendMessageBatch(t *testing.T) {
	ctx := context.Background()
	var gotTraceparents []string
	uc := &stubBatchSendUC{
		batchFn: func(_ context.Context, items []inbound.BatchSendItem) []inbound.BatchSendOutcome {
			out := make([]inbound.BatchSendOutcome, len(items))
			for i, it := range items {
				gotTraceparents = append(gotTraceparents, it.Traceparent)
				if it.Cmd.SenderID == 999 {
					out[i] = inbound.BatchSendOutcome{Err: model.ErrSendForbidden.WithMessage("blocked")}
					continue
				}
				out[i] = inbound.BatchSendOutcome{
					Result: &inbound.SendMessageResult{
						MsgID:          uint64(100 + i),
						ConversationID: "c2c:1001_1002",
						Seq:            uint64(i + 1),
						ServerTsMs:     1700000000000 + int64(i),
					},
				}
			}
			return out
		},
	}
	srv := inboundgrpc.NewServer(uc, nil, nil, nil, nil)

	// Empty batch -> empty response.
	emptyResp, err := srv.SendMessageBatch(ctx, &messagev1.SendMessageBatchRequest{})
	if err != nil || len(emptyResp.Results) != 0 {
		t.Fatalf("empty batch: resp=%+v err=%v", emptyResp, err)
	}

	// Over-limit batch -> InvalidArgument.
	tooMany := make([]*messagev1.SendMessageBatchItem, 65)
	if _, err := srv.SendMessageBatch(ctx, &messagev1.SendMessageBatchRequest{Items: tooMany}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("over-limit batch: got %v, want InvalidArgument", status.Code(err))
	}

	// Mixed positional outcomes (nil item + valid + forbidden).
	resp, err := srv.SendMessageBatch(ctx, &messagev1.SendMessageBatchRequest{
		Items: []*messagev1.SendMessageBatchItem{
			nil,
			{
				Request: &messagev1.SendMessageRequest{
					SenderId: 1001, ClientMsgId: "m1", ConvType: commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
					TargetId: 1002, MsgType: commonv1.MessageType_MESSAGE_TYPE_TEXT,
					Payload: &commonv1.MessagePayload{Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: "ok"}}},
				},
				Traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
				RequestId:   "req-1",
			},
			{
				Request: &messagev1.SendMessageRequest{SenderId: 999, ClientMsgId: "m2"},
				Traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b8-01",
				RequestId:   "req-2",
			},
		},
	})
	if err != nil || len(resp.Results) != 3 {
		t.Fatalf("mixed batch failed: resp=%+v err=%v", resp, err)
	}
	if resp.Results[0].GrpcCode != uint32(codes.InvalidArgument) {
		t.Fatalf("item 0: expected InvalidArgument, got %+v", resp.Results[0])
	}
	if resp.Results[1].GrpcCode != 0 || resp.Results[1].Response == nil || resp.Results[1].Response.Seq != 1 {
		t.Fatalf("item 1: expected success seq=1, got %+v", resp.Results[1])
	}
	if resp.Results[2].GrpcCode != uint32(codes.PermissionDenied) || resp.Results[2].ErrorMsg == "" {
		t.Fatalf("item 2: expected PermissionDenied, got %+v", resp.Results[2])
	}
	if len(gotTraceparents) != 2 || gotTraceparents[0] == "" || gotTraceparents[1] == "" {
		t.Fatalf("traceparents not propagated: %v", gotTraceparents)
	}
}
