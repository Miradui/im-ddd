package model_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hxf/im-ddd/services/message/internal/domain/event"
	"github.com/hxf/im-ddd/services/message/internal/domain/model"
)

func mustSingleConvID(t *testing.T, u1, u2 uint64) model.ConversationID {
	t.Helper()
	id, err := model.NewSingleConversationID(u1, u2)
	if err != nil {
		t.Fatalf("NewSingleConversationID(%d, %d): %v", u1, u2, err)
	}
	return id
}

func mustGroupConvID(t *testing.T, gid uint64) model.ConversationID {
	t.Helper()
	id, err := model.NewGroupConversationID(gid)
	if err != nil {
		t.Fatalf("NewGroupConversationID(%d): %v", gid, err)
	}
	return id
}

func TestNewMessage_ValidAndEvents(t *testing.T) {
	now := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	convID := mustSingleConvID(t, 1001, 1002)

	msg, err := model.NewMessage(model.NewMessageParams{
		MsgID:          70001,
		ConversationID: convID,
		ConvType:       model.ConvTypeSingle,
		TargetID:       1002,
		Seq:            1,
		SenderID:       1001,
		ClientMsgID:    "cli-msg-001",
		MsgType:        model.MsgTypeText,
		Payload: model.MessagePayload{
			Text: &model.TextBody{Content: "hello im-ddd"},
		},
		PayloadBytes:   []byte{0x0a, 0x0c},
		FanoutMode:     model.FanoutModeWrite,
		SourceDeviceID: "ios-1",
		CreatedAt:      now,
	})
	if err != nil {
		t.Fatalf("NewMessage failed: %v", err)
	}

	if msg.Status() != model.MsgStatusNormal {
		t.Fatalf("expected Normal status, got %v", msg.Status())
	}
	if msg.TextContent() != "hello im-ddd" {
		t.Fatalf("unexpected text content: %q", msg.TextContent())
	}
	if !msg.HasEvents() {
		t.Fatalf("expected MessageAccepted event to be recorded")
	}

	events := msg.PullEvents()
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	accepted, ok := events[0].(event.MessageAccepted)
	if !ok {
		t.Fatalf("expected event.MessageAccepted, got %T", events[0])
	}
	if accepted.EventType() != event.EventTypeMessageAccepted {
		t.Fatalf("unexpected event type: %q", accepted.EventType())
	}
	if accepted.AggregateID() != "c2c:1001_1002" {
		t.Fatalf("unexpected aggregate id: %q", accepted.AggregateID())
	}
	if accepted.EventID() == "" {
		t.Fatalf("expected non-empty event_id")
	}
	if accepted.MsgID != 70001 || accepted.Seq != 1 || accepted.TargetID != 1002 || accepted.SourceDeviceID != "ios-1" {
		t.Fatalf("unexpected accepted event fields: %+v", accepted)
	}
	if msg.HasEvents() {
		t.Fatalf("expected event buffer to be cleared after PullEvents")
	}
}

func TestNewMessage_PayloadAndParameterValidation(t *testing.T) {
	now := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	convID := mustSingleConvID(t, 1001, 1002)

	base := func() model.NewMessageParams {
		return model.NewMessageParams{
			MsgID:          70001,
			ConversationID: convID,
			ConvType:       model.ConvTypeSingle,
			TargetID:       1002,
			Seq:            1,
			SenderID:       1001,
			ClientMsgID:    "cli-1",
			MsgType:        model.MsgTypeText,
			Payload:        model.MessagePayload{Text: &model.TextBody{Content: "ok"}},
			CreatedAt:      now,
		}
	}

	// Exact 4096-byte text boundary succeeds.
	exactMax := base()
	exactMax.Payload.Text = &model.TextBody{Content: strings.Repeat("a", model.MaxTextContentBytes)}
	if _, err := model.NewMessage(exactMax); err != nil {
		t.Fatalf("exact 4096-byte text should pass, got %v", err)
	}

	// Image, Voice, File, System valid payloads succeed.
	validVariants := []struct {
		name    string
		msgType model.MessageType
		payload model.MessagePayload
	}{
		{
			name:    "image",
			msgType: model.MsgTypeImage,
			payload: model.MessagePayload{Image: &model.ImageBody{MediaID: "m1", Width: 800, Height: 600, MimeType: "image/png", SizeBytes: 1024}},
		},
		{
			name:    "voice",
			msgType: model.MsgTypeVoice,
			payload: model.MessagePayload{Voice: &model.VoiceBody{MediaID: "m2", DurationSec: 15, SizeBytes: 2048}},
		},
		{
			name:    "file",
			msgType: model.MsgTypeFile,
			payload: model.MessagePayload{File: &model.FileBody{MediaID: "m3", FileName: "spec.pdf", MimeType: "application/pdf", SizeBytes: 4096}},
		},
		{
			name:    "system",
			msgType: model.MsgTypeSystem,
			payload: model.MessagePayload{System: &model.SystemBody{EventCode: "GROUP_CREATED", ParamsJSON: []byte(`{"gid":1}`)}},
		},
	}
	for _, tc := range validVariants {
		p := base()
		p.MsgType = tc.msgType
		p.Payload = tc.payload
		if _, err := model.NewMessage(p); err != nil {
			t.Errorf("valid variant %s failed: %v", tc.name, err)
		}
	}

	// Invalid cases.
	tests := []struct {
		name    string
		mutate  func(*model.NewMessageParams)
		wantErr error
	}{
		{
			name:    "empty text",
			mutate:  func(p *model.NewMessageParams) { p.Payload = model.MessagePayload{Text: &model.TextBody{Content: ""}} },
			wantErr: model.ErrTextEmpty,
		},
		{
			name:    "whitespace-only text",
			mutate:  func(p *model.NewMessageParams) { p.Payload = model.MessagePayload{Text: &model.TextBody{Content: "   \t\n  "}} },
			wantErr: model.ErrTextEmpty,
		},
		{
			name:    "text 4097 bytes",
			mutate:  func(p *model.NewMessageParams) { p.Payload = model.MessagePayload{Text: &model.TextBody{Content: strings.Repeat("a", 4097)}} },
			wantErr: model.ErrTextTooLong,
		},
		{
			name:    "multibyte UTF-8 text > 4096 bytes",
			mutate:  func(p *model.NewMessageParams) { p.Payload = model.MessagePayload{Text: &model.TextBody{Content: strings.Repeat("你", 1366)}} }, // 1366 * 3 = 4098 bytes
			wantErr: model.ErrTextTooLong,
		},
		{
			name:    "missing image media_id",
			mutate:  func(p *model.NewMessageParams) { p.MsgType = model.MsgTypeImage; p.Payload = model.MessagePayload{Image: &model.ImageBody{Width: 100, Height: 100, SizeBytes: 10}} },
			wantErr: model.ErrInvalidPayload,
		},
		{
			name:    "image zero dimension",
			mutate:  func(p *model.NewMessageParams) { p.MsgType = model.MsgTypeImage; p.Payload = model.MessagePayload{Image: &model.ImageBody{MediaID: "m1", Width: 0, Height: 100, SizeBytes: 10}} },
			wantErr: model.ErrInvalidPayload,
		},
		{
			name:    "voice zero duration",
			mutate:  func(p *model.NewMessageParams) { p.MsgType = model.MsgTypeVoice; p.Payload = model.MessagePayload{Voice: &model.VoiceBody{MediaID: "m2", DurationSec: 0, SizeBytes: 10}} },
			wantErr: model.ErrInvalidPayload,
		},
		{
			name:    "file missing filename",
			mutate:  func(p *model.NewMessageParams) { p.MsgType = model.MsgTypeFile; p.Payload = model.MessagePayload{File: &model.FileBody{MediaID: "m3", FileName: "", SizeBytes: 10}} },
			wantErr: model.ErrInvalidPayload,
		},
		{
			name:    "system missing event code",
			mutate:  func(p *model.NewMessageParams) { p.MsgType = model.MsgTypeSystem; p.Payload = model.MessagePayload{System: &model.SystemBody{}} },
			wantErr: model.ErrInvalidPayload,
		},
		{
			name: "multiple payload bodies set",
			mutate: func(p *model.NewMessageParams) {
				p.Payload = model.MessagePayload{
					Text:  &model.TextBody{Content: "hi"},
					Image: &model.ImageBody{MediaID: "m1", Width: 10, Height: 10, SizeBytes: 10},
				}
			},
			wantErr: model.ErrInvalidPayload,
		},
		{
			name:    "zero seq",
			mutate:  func(p *model.NewMessageParams) { p.Seq = 0 },
			wantErr: model.ErrInvalidSeq,
		},
		{
			name:    "empty client_msg_id",
			mutate:  func(p *model.NewMessageParams) { p.ClientMsgID = "   " },
			wantErr: model.ErrInvalidClientMsgID,
		},
		{
			name:    "client_msg_id exceeds 64 bytes",
			mutate:  func(p *model.NewMessageParams) { p.ClientMsgID = strings.Repeat("x", 65) },
			wantErr: model.ErrInvalidClientMsgID,
		},
		{
			name:    "mismatched conversation_id for target",
			mutate:  func(p *model.NewMessageParams) { p.TargetID = 2002 },
			wantErr: model.ErrInvalidConversationID,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := base()
			tc.mutate(&p)
			_, err := model.NewMessage(p)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected error %v, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestMessage_RecallMatrix(t *testing.T) {
	baseTime := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	window := 2 * time.Minute

	newSingleMsg := func() *model.Message {
		m, err := model.NewMessage(model.NewMessageParams{
			MsgID:          101,
			ConversationID: mustSingleConvID(t, 1001, 1002),
			ConvType:       model.ConvTypeSingle,
			TargetID:       1002,
			Seq:            5,
			SenderID:       1001,
			ClientMsgID:    "c-single-1",
			MsgType:        model.MsgTypeText,
			Payload:        model.MessagePayload{Text: &model.TextBody{Content: "secret"}},
			CreatedAt:      baseTime,
		})
		if err != nil {
			t.Fatalf("setup single msg: %v", err)
		}
		_ = m.PullEvents()
		return m
	}

	newGroupMsg := func(senderID uint64) *model.Message {
		m, err := model.NewMessage(model.NewMessageParams{
			MsgID:          202,
			ConversationID: mustGroupConvID(t, 90001),
			ConvType:       model.ConvTypeGroup,
			TargetID:       90001,
			Seq:            10,
			SenderID:       senderID,
			ClientMsgID:    "c-group-1",
			MsgType:        model.MsgTypeText,
			Payload:        model.MessagePayload{Text: &model.TextBody{Content: "group msg"}},
			CreatedAt:      baseTime,
		})
		if err != nil {
			t.Fatalf("setup group msg: %v", err)
		}
		_ = m.PullEvents()
		return m
	}

	t.Run("single chat: sender within 2m succeeds", func(t *testing.T) {
		m := newSingleMsg()
		recallAt := baseTime.Add(2 * time.Minute) // exact boundary allowed
		if err := m.Recall(1001, model.GroupRoleUnspecified, window, recallAt); err != nil {
			t.Fatalf("expected success at exact window boundary, got %v", err)
		}
		if m.Status() != model.MsgStatusRecalled {
			t.Fatalf("expected Recalled status, got %v", m.Status())
		}
		if m.RecalledBy() != 1001 || m.RecalledAt() == nil || !m.RecalledAt().Equal(recallAt) {
			t.Fatalf("unexpected recall metadata: by=%d at=%v", m.RecalledBy(), m.RecalledAt())
		}
		if m.TextContent() != "" {
			t.Fatalf("expected text preview desensitized, got %q", m.TextContent())
		}

		events := m.PullEvents()
		if len(events) != 1 {
			t.Fatalf("expected 1 MessageRecalled event, got %d", len(events))
		}
		ev, ok := events[0].(event.MessageRecalled)
		if !ok || ev.OperatorID != 1001 || ev.MsgID != 101 || ev.Seq != 5 {
			t.Fatalf("unexpected MessageRecalled event: %+v", events[0])
		}

		// Second recall returns ErrAlreadyRecalled and emits 0 events.
		if err := m.Recall(1001, model.GroupRoleUnspecified, window, recallAt.Add(time.Second)); !errors.Is(err, model.ErrAlreadyRecalled) {
			t.Fatalf("expected ErrAlreadyRecalled, got %v", err)
		}
		if m.HasEvents() {
			t.Fatalf("already-recalled message must not emit duplicate events")
		}
	})

	t.Run("single chat: sender after 2m expired", func(t *testing.T) {
		m := newSingleMsg()
		err := m.Recall(1001, model.GroupRoleUnspecified, window, baseTime.Add(2*time.Minute+time.Nanosecond))
		if !errors.Is(err, model.ErrRecallWindowExpired) {
			t.Fatalf("expected ErrRecallWindowExpired, got %v", err)
		}
		if m.Status() != model.MsgStatusNormal || m.HasEvents() {
			t.Fatalf("failed recall must not mutate state or emit events")
		}
	})

	t.Run("single chat: peer forbidden even within 2m", func(t *testing.T) {
		m := newSingleMsg()
		err := m.Recall(1002, model.GroupRoleOwner, window, baseTime.Add(10*time.Second))
		if !errors.Is(err, model.ErrRecallForbidden) {
			t.Fatalf("expected ErrRecallForbidden, got %v", err)
		}
	})

	groupCases := []struct {
		name         string
		senderID     uint64
		senderRole   model.GroupRole
		operatorID   uint64
		operatorRole model.GroupRole
		elapsed      time.Duration
		wantErr      error
	}{
		{
			name:         "member recalls own within 2m",
			senderID:     1001,
			senderRole:   model.GroupRoleMember,
			operatorID:   1001,
			operatorRole: model.GroupRoleMember,
			elapsed:      90 * time.Second,
			wantErr:      nil,
		},
		{
			name:         "member recalls own after 2m fails",
			senderID:     1001,
			senderRole:   model.GroupRoleMember,
			operatorID:   1001,
			operatorRole: model.GroupRoleMember,
			elapsed:      3 * time.Minute,
			wantErr:      model.ErrRecallWindowExpired,
		},
		{
			name:         "other member cannot recall within 2m",
			senderID:     1001,
			senderRole:   model.GroupRoleMember,
			operatorID:   1002,
			operatorRole: model.GroupRoleMember,
			elapsed:      10 * time.Second,
			wantErr:      model.ErrRecallForbidden,
		},
		{
			name:         "owner recalls member after 24h succeeds",
			senderID:     1001,
			senderRole:   model.GroupRoleMember,
			operatorID:   9001,
			operatorRole: model.GroupRoleOwner,
			elapsed:      24 * time.Hour,
			wantErr:      nil,
		},
		{
			name:         "owner recalls admin after 24h succeeds",
			senderID:     2001,
			senderRole:   model.GroupRoleAdmin,
			operatorID:   9001,
			operatorRole: model.GroupRoleOwner,
			elapsed:      24 * time.Hour,
			wantErr:      nil,
		},
		{
			name:         "owner recalls own message after 24h succeeds",
			senderID:     9001,
			senderRole:   model.GroupRoleOwner,
			operatorID:   9001,
			operatorRole: model.GroupRoleOwner,
			elapsed:      24 * time.Hour,
			wantErr:      nil,
		},
		{
			name:         "admin recalls member after 1h succeeds",
			senderID:     1001,
			senderRole:   model.GroupRoleMember,
			operatorID:   2001,
			operatorRole: model.GroupRoleAdmin,
			elapsed:      time.Hour,
			wantErr:      nil,
		},
		{
			name:         "admin cannot recall owner even within 2m",
			senderID:     9001,
			senderRole:   model.GroupRoleOwner,
			operatorID:   2001,
			operatorRole: model.GroupRoleAdmin,
			elapsed:      10 * time.Second,
			wantErr:      model.ErrRecallForbidden,
		},
		{
			name:         "admin cannot recall another admin even within 2m",
			senderID:     2002,
			senderRole:   model.GroupRoleAdmin,
			operatorID:   2001,
			operatorRole: model.GroupRoleAdmin,
			elapsed:      10 * time.Second,
			wantErr:      model.ErrRecallForbidden,
		},
		{
			name:         "admin recalls own message within 2m succeeds",
			senderID:     2001,
			senderRole:   model.GroupRoleAdmin,
			operatorID:   2001,
			operatorRole: model.GroupRoleAdmin,
			elapsed:      60 * time.Second,
			wantErr:      nil,
		},
		{
			name:         "admin recalls own message after 2m fails",
			senderID:     2001,
			senderRole:   model.GroupRoleAdmin,
			operatorID:   2001,
			operatorRole: model.GroupRoleAdmin,
			elapsed:      5 * time.Minute,
			wantErr:      model.ErrRecallWindowExpired,
		},
	}

	for _, tc := range groupCases {
		t.Run("group chat: "+tc.name, func(t *testing.T) {
			m := newGroupMsg(tc.senderID)
			err := m.RecallWithSenderRole(tc.operatorID, tc.operatorRole, tc.senderRole, window, baseTime.Add(tc.elapsed))
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("expected success, got %v", err)
				}
				if m.Status() != model.MsgStatusRecalled {
					t.Fatalf("expected Recalled status, got %v", m.Status())
				}
				if events := m.PullEvents(); len(events) != 1 {
					t.Fatalf("expected 1 MessageRecalled event, got %d", len(events))
				}
			} else {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("expected error %v, got %v", tc.wantErr, err)
				}
				if m.Status() != model.MsgStatusNormal || m.HasEvents() {
					t.Fatalf("expected state unchanged on rejected recall")
				}
			}
		})
	}
}
