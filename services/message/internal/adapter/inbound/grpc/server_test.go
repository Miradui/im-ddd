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
