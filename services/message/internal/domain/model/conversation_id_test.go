package model_test

import (
	"errors"
	"testing"

	"github.com/hxf/im-ddd/services/message/internal/domain/model"
)

func TestNewSingleConversationID_Deterministic(t *testing.T) {
	c1, err := model.NewSingleConversationID(1002, 1001)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	c2, err := model.NewSingleConversationID(1001, 1002)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if c1.String() != "c2c:1001_1002" {
		t.Fatalf("expected c2c:1001_1002, got %q", c1.String())
	}
	if !c1.Equals(c2) || c1.String() != c2.String() {
		t.Fatalf("single conversation ID must be symmetric: %q vs %q", c1.String(), c2.String())
	}
	if c1.Type() != model.ConvTypeSingle {
		t.Fatalf("expected ConvTypeSingle, got %v", c1.Type())
	}

	minUID, maxUID, ok := c1.SingleParticipants()
	if !ok || minUID != 1001 || maxUID != 1002 {
		t.Fatalf("unexpected participants: min=%d max=%d ok=%v", minUID, maxUID, ok)
	}

	if peer, ok := c1.PeerUserID(1001); !ok || peer != 1002 {
		t.Fatalf("expected peer 1002 for 1001, got %d (%v)", peer, ok)
	}
	if peer, ok := c1.PeerUserID(1002); !ok || peer != 1001 {
		t.Fatalf("expected peer 1001 for 1002, got %d (%v)", peer, ok)
	}
	if _, ok := c1.PeerUserID(9999); ok {
		t.Fatalf("expected non-participant 9999 to return ok=false")
	}

	// Self-chat is valid and canonical.
	self, err := model.NewSingleConversationID(1001, 1001)
	if err != nil {
		t.Fatalf("unexpected error for self chat: %v", err)
	}
	if self.String() != "c2c:1001_1001" {
		t.Fatalf("expected c2c:1001_1001, got %q", self.String())
	}
	if peer, ok := self.PeerUserID(1001); !ok || peer != 1001 {
		t.Fatalf("expected self peer 1001, got %d (%v)", peer, ok)
	}
}

func TestNewSingleConversationID_Invalid(t *testing.T) {
	cases := [][2]uint64{
		{0, 1001},
		{1001, 0},
		{0, 0},
	}
	for _, tc := range cases {
		_, err := model.NewSingleConversationID(tc[0], tc[1])
		if !errors.Is(err, model.ErrInvalidConversationID) {
			t.Errorf("NewSingleConversationID(%d, %d): expected ErrInvalidConversationID, got %v", tc[0], tc[1], err)
		}
	}
}

func TestNewGroupConversationID(t *testing.T) {
	g, err := model.NewGroupConversationID(90001)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if g.String() != "grp:90001" {
		t.Fatalf("expected grp:90001, got %q", g.String())
	}
	if g.Type() != model.ConvTypeGroup {
		t.Fatalf("expected ConvTypeGroup, got %v", g.Type())
	}
	gid, ok := g.GroupID()
	if !ok || gid != 90001 {
		t.Fatalf("expected group ID 90001, got %d (%v)", gid, ok)
	}
	if _, _, ok := g.SingleParticipants(); ok {
		t.Fatalf("expected SingleParticipants to return false for group")
	}

	if _, err := model.NewGroupConversationID(0); !errors.Is(err, model.ErrInvalidConversationID) {
		t.Fatalf("expected ErrInvalidConversationID for groupID=0, got %v", err)
	}
}

func TestParseConversationID(t *testing.T) {
	valid := []struct {
		raw      string
		wantType model.ConversationType
	}{
		{"c2c:1_2", model.ConvTypeSingle},
		{"c2c:1001_1001", model.ConvTypeSingle},
		{"c2c:1001_1002", model.ConvTypeSingle},
		{"grp:90001", model.ConvTypeGroup},
	}
	for _, tc := range valid {
		cid, err := model.ParseConversationID(tc.raw)
		if err != nil {
			t.Errorf("ParseConversationID(%q) failed: %v", tc.raw, err)
			continue
		}
		if cid.String() != tc.raw || cid.Type() != tc.wantType {
			t.Errorf("ParseConversationID(%q) = (%q, %v), want (%q, %v)", tc.raw, cid.String(), cid.Type(), tc.raw, tc.wantType)
		}
	}

	invalid := []string{
		"",
		"c2c:",
		"c2c:1002_1001", // non-canonical descending order
		"c2c:0_1001",
		"c2c:1001_0",
		"c2c:01_2",      // leading zero
		"c2c:1_2_3",
		"c2c:abc_def",
		"c2c:-1_2",
		"grp:",
		"grp:0",
		"grp:0123",
		"grp:abc",
		"room:100",
	}
	for _, raw := range invalid {
		if _, err := model.ParseConversationID(raw); !errors.Is(err, model.ErrInvalidConversationID) {
			t.Errorf("ParseConversationID(%q): expected ErrInvalidConversationID, got %v", raw, err)
		}
	}
}
