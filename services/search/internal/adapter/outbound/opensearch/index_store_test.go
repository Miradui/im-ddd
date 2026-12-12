package opensearch_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/hxf/im-ddd/services/search/internal/adapter/outbound/opensearch"
	"github.com/hxf/im-ddd/services/search/internal/domain/model"
	"github.com/hxf/im-ddd/services/search/internal/usecase/port/outbound"
)

func TestOpenSearchAdapter_CRUDAndPermissionFilterQuery(t *testing.T) {
	var (
		gotPutPath    string
		gotDeletePath string
		gotSearchBody map[string]any
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/_cluster/health":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"green"}`))
		case r.Method == http.MethodPut && r.URL.Path == "/im_messages_v1":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"acknowledged":true}`))
		case r.Method == http.MethodPut && r.URL.Path == "/im_messages_v1/_doc/42":
			gotPutPath = r.URL.Path
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"result":"created"}`))
		case r.Method == http.MethodDelete && r.URL.Path == "/im_messages_v1/_doc/42":
			gotDeletePath = r.URL.Path
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"result":"not_found"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/im_messages_v1/_search":
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &gotSearchBody)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{
				"hits": {
					"hits": [
						{
							"_source": {
								"msg_id": 42,
								"conversation_id": "c2c:1_2",
								"conv_type": 1,
								"seq": 9,
								"sender_id": 1,
								"client_msg_id": "cli-42",
								"msg_type": 1,
								"text_content": "hello opensearch",
								"created_at_ms": 1700000000000
							},
							"highlight": {
								"text_content": ["hello <mark>opensearch</mark>"]
							}
						}
					]
				}
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	if !opensearch.Probe(ctx, srv.URL, time.Second) {
		t.Fatalf("expected Probe to return true")
	}

	adapter := opensearch.NewAdapter(srv.URL, srv.Client())
	if err := adapter.EnsureIndex(ctx); err != nil {
		t.Fatalf("EnsureIndex failed: %v", err)
	}

	if err := adapter.Index(ctx, model.IndexedMessage{
		MsgID:          42,
		ConversationID: "c2c:1_2",
		ConvType:       model.ConvTypeSingle,
		Seq:            9,
		SenderID:       1,
		ClientMsgID:    "cli-42",
		MsgType:        model.MsgTypeText,
		TextContent:    "hello opensearch",
		CreatedAtMs:    1700000000000,
	}); err != nil {
		t.Fatalf("Index failed: %v", err)
	}
	if gotPutPath != "/im_messages_v1/_doc/42" {
		t.Fatalf("unexpected PUT path: %q", gotPutPath)
	}

	hits, nextCursor, err := adapter.Search(ctx, outbound.SearchStoreRequest{
		AllowedConversations: map[string]uint64{"c2c:1_2": 5, "grp:10": 0},
		Query:                "opensearch",
		Limit:                10,
	})
	if err != nil {
		t.Fatalf("Search failed: %v", err)
	}
	if nextCursor != "" || len(hits) != 1 || hits[0].Message.MsgID != 42 || hits[0].Highlight != "hello <mark>opensearch</mark>" {
		t.Fatalf("unexpected search hits: %+v cursor=%q", hits, nextCursor)
	}

	// Verify bool.filter contains bool.should with per-conversation term + range.seq.gt.
	queryObj := gotSearchBody["query"].(map[string]any)["bool"].(map[string]any)
	filters := queryObj["filter"].([]any)
	should := filters[0].(map[string]any)["bool"].(map[string]any)["should"].([]any)
	if len(should) != 2 {
		t.Fatalf("expected 2 should clauses, got %d", len(should))
	}

	// Delete returns nil even on 404 (idempotent).
	if err := adapter.Delete(ctx, 42); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	if gotDeletePath != "/im_messages_v1/_doc/42" {
		t.Fatalf("unexpected DELETE path: %q", gotDeletePath)
	}
}
