package query_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/hxf/im-ddd/services/search/internal/domain/model"
	"github.com/hxf/im-ddd/services/search/internal/usecase/port/outbound"
	"github.com/hxf/im-ddd/services/search/internal/usecase/query"
)

type fakeACL struct {
	byUser map[uint64]map[string]uint64
}

func (a *fakeACL) ListAccessibleConversations(_ context.Context, userID uint64) (map[string]uint64, error) {
	m := a.byUser[userID]
	out := make(map[string]uint64, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out, nil
}

type fakeStore struct {
	docs        map[uint64]model.IndexedMessage
	lastReq     outbound.SearchStoreRequest
	searchCalls int
}

func (s *fakeStore) Index(_ context.Context, doc model.IndexedMessage) error {
	s.docs[doc.MsgID] = doc
	return nil
}

func (s *fakeStore) Delete(_ context.Context, msgID uint64) error {
	delete(s.docs, msgID)
	return nil
}

func (s *fakeStore) Search(_ context.Context, req outbound.SearchStoreRequest) ([]model.SearchHit, string, error) {
	s.searchCalls++
	s.lastReq = req
	// Intentionally return all matching docs without filtering by ACL to verify defense-in-depth post-filtering too.
	var hits []model.SearchHit
	for _, d := range s.docs {
		if strings.Contains(strings.ToLower(d.SearchableText()), strings.ToLower(req.Query)) {
			hits = append(hits, model.SearchHit{
				Message:   d,
				Highlight: "<mark>" + req.Query + "</mark>",
			})
		}
	}
	return hits, "", nil
}

func TestSearchQuery_EnforcesConversationAccessAndMinVisibleSeq(t *testing.T) {
	ctx := context.Background()
	store := &fakeStore{
		docs: map[uint64]model.IndexedMessage{
			1: {MsgID: 1, ConversationID: "c2c:1_2", Seq: 5, TextContent: "secret architecture plan", CreatedAtMs: 1000},
			2: {MsgID: 2, ConversationID: "c2c:1_2", Seq: 10, TextContent: "secret architecture v2", CreatedAtMs: 2000},
			3: {MsgID: 3, ConversationID: "grp:999", Seq: 1, TextContent: "secret from other group", CreatedAtMs: 3000},
		},
	}
	acl := &fakeACL{
		byUser: map[uint64]map[string]uint64{
			1: {
				"c2c:1_2": 5, // cleared up to seq 5 -> only seq > 5 visible!
			},
		},
	}
	handler := query.NewHandler(store, acl)

	// Invalid user ID rejected.
	if _, err := handler.SearchMessages(ctx, model.SearchQuery{UserID: 0, Query: "secret"}); !errors.Is(err, model.ErrInvalidUserID) {
		t.Fatalf("expected ErrInvalidUserID, got %v", err)
	}

	// Global search: user 1 only sees c2c:1_2 seq=10 (NOT seq=5, NOT grp:999).
	res, err := handler.SearchMessages(ctx, model.SearchQuery{
		UserID: 1,
		Query:  "secret",
	})
	if err != nil {
		t.Fatalf("SearchMessages failed: %v", err)
	}
	if len(res.Hits) != 1 || res.Hits[0].Message.MsgID != 2 {
		t.Fatalf("expected only msg 2, got %+v", res.Hits)
	}
	if store.lastReq.AllowedConversations["c2c:1_2"] != 5 || len(store.lastReq.AllowedConversations) != 1 {
		t.Fatalf("unexpected AllowedConversations passed to store: %+v", store.lastReq.AllowedConversations)
	}

	// Searching an unauthorized specific conversation_id returns empty WITHOUT hitting index store.
	prevCalls := store.searchCalls
	unauthRes, err := handler.SearchMessages(ctx, model.SearchQuery{
		UserID:         1,
		ConversationID: "grp:999",
		Query:          "secret",
	})
	if err != nil {
		t.Fatalf("unauthorized conversation search should not fail, got %v", err)
	}
	if len(unauthRes.Hits) != 0 {
		t.Fatalf("expected 0 hits for unauthorized conversation, got %+v", unauthRes.Hits)
	}
	if store.searchCalls != prevCalls {
		t.Fatalf("expected store.Search to be skipped for unauthorized conversation")
	}
}
