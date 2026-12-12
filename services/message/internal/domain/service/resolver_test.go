package service_test

import (
	"errors"
	"testing"

	"github.com/hxf/im-ddd/services/message/internal/domain/model"
	"github.com/hxf/im-ddd/services/message/internal/domain/service"
)

func TestResolveConversation_Single(t *testing.T) {
	// Empty conversation_id -> computed deterministically from (senderID, targetID).
	res, err := service.ResolveConversation(2002, model.ConvTypeSingle, 1001, "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.ConversationID.String() != "c2c:1001_2002" || res.TargetID != 1001 || res.ConvType != model.ConvTypeSingle {
		t.Fatalf("unexpected resolved conversation: %+v", res)
	}

	// Matching conversation_id -> accepted.
	res, err = service.ResolveConversation(1001, model.ConvTypeSingle, 2002, "c2c:1001_2002")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.ConversationID.String() != "c2c:1001_2002" || res.TargetID != 2002 {
		t.Fatalf("unexpected resolved conversation: %+v", res)
	}

	// TargetID omitted but valid conversation_id provided -> derives TargetID.
	res, err = service.ResolveConversation(2002, model.ConvTypeSingle, 0, "c2c:1001_2002")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.ConversationID.String() != "c2c:1001_2002" || res.TargetID != 1001 {
		t.Fatalf("unexpected resolved conversation: %+v", res)
	}

	// Mismatched conversation_id vs (senderID, targetID) -> rejected!
	if _, err := service.ResolveConversation(1001, model.ConvTypeSingle, 2002, "c2c:1001_3003"); !errors.Is(err, model.ErrInvalidConversationID) {
		t.Fatalf("expected ErrInvalidConversationID for mismatch, got %v", err)
	}

	// Non-canonical reversed conversation_id -> rejected!
	if _, err := service.ResolveConversation(2002, model.ConvTypeSingle, 1001, "c2c:2002_1001"); !errors.Is(err, model.ErrInvalidConversationID) {
		t.Fatalf("expected ErrInvalidConversationID for reversed c2c id, got %v", err)
	}
}

func TestResolveConversation_Group(t *testing.T) {
	res, err := service.ResolveConversation(1001, model.ConvTypeGroup, 90001, "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.ConversationID.String() != "grp:90001" || res.TargetID != 90001 || res.ConvType != model.ConvTypeGroup {
		t.Fatalf("unexpected resolved group conversation: %+v", res)
	}

	res, err = service.ResolveConversation(1001, model.ConvTypeUnspecified, 0, "grp:90001")
	if err != nil {
		t.Fatalf("unexpected error inferring group from conv_id: %v", err)
	}
	if res.ConvType != model.ConvTypeGroup || res.TargetID != 90001 {
		t.Fatalf("unexpected inferred group: %+v", res)
	}

	if _, err := service.ResolveConversation(1001, model.ConvTypeGroup, 90001, "grp:90002"); !errors.Is(err, model.ErrInvalidConversationID) {
		t.Fatalf("expected ErrInvalidConversationID for mismatched group id, got %v", err)
	}
}
