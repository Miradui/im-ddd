package opensearch_test

import (
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hxf/im-ddd/services/search/internal/adapter/outbound/opensearch"
	"github.com/hxf/im-ddd/services/search/internal/domain/model"
	"github.com/hxf/im-ddd/services/search/internal/usecase/port/outbound"
)

func TestOpenSearchAdapter_EnsureIndexAndPermissionFilterQuery(t *testing.T) {
	var gotSearchBody map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/_cluster/health":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"green"}`))
		case r.Method == http.MethodPut && r.URL.Path == "/im_messages_v1":
			var mapping struct {
				Mappings struct {
					Properties map[string]struct{ Type string }
				}
			}
			if err := json.NewDecoder(r.Body).Decode(&mapping); err != nil || mapping.Mappings.Properties["recalled"].Type != "boolean" {
				t.Errorf("missing boolean recall mapping: %+v err=%v", mapping, err)
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"acknowledged":true}`))
		case r.Method == http.MethodPost && r.URL.Path == "/im_messages_v1/_search":
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &gotSearchBody)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{
				"hits": {
					"hits": [
						{"_source":{"recalled":true},"highlight":{"content":["stale highlight"]}},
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
	excluded := queryObj["must_not"].([]any)
	if len(excluded) != 1 || excluded[0].(map[string]any)["term"].(map[string]any)["recalled"] != true {
		t.Fatalf("query does not exclude recalled documents: %v", excluded)
	}
	filters := queryObj["filter"].([]any)
	should := filters[0].(map[string]any)["bool"].(map[string]any)["should"].([]any)
	if len(should) != 2 {
		t.Fatalf("expected 2 should clauses, got %d", len(should))
	}

	first := should[0].(map[string]any)["bool"].(map[string]any)["filter"].([]any)
	if first[0].(map[string]any)["term"].(map[string]any)["conversation_id"] != "c2c:1_2" ||
		first[1].(map[string]any)["range"].(map[string]any)["seq"].(map[string]any)["gt"] != float64(5) {
		t.Fatalf("unexpected conversation scope: %v", first)
	}
}

func TestOpenSearchAdapter_AtomicRecallAndReplay(t *testing.T) {
	// Emulate only this exact update script. Reject any other write or client-side lookup.
	const script = "if (ctx._source.containsKey('recalled') && ctx._source.recalled == true) { ctx.op = 'noop'; } else { ctx._source.clear(); ctx._source.putAll(params.doc); }"
	type source map[string]json.RawMessage
	docs := map[uint64]source{42: {"text_content": json.RawMessage(`"legacy"`)}}
	var mu sync.Mutex
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		http.NotFound(w, r)
	})
	mux.HandleFunc("POST /im_messages_v1/_update/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
		retries, _ := strconv.Atoi(r.URL.Query().Get("retry_on_conflict"))
		if err != nil || id == 0 || retries <= 0 || r.Header.Get("Content-Type") != "application/json" {
			http.Error(w, "invalid update request", http.StatusBadRequest)
			return
		}
		var update struct {
			ScriptedUpsert bool `json:"scripted_upsert"`
			Upsert         source
			Script         struct {
				Lang, Source string
				Params       struct{ Doc source }
			}
		}
		if err := json.NewDecoder(r.Body).Decode(&update); err != nil || !update.ScriptedUpsert ||
			update.Upsert == nil || len(update.Upsert) != 0 || update.Script.Lang != "painless" ||
			strings.Join(strings.Fields(update.Script.Source), " ") != script {
			http.Error(w, "unexpected scripted upsert", http.StatusBadRequest)
			return
		}
		doc := update.Script.Params.Doc
		if string(doc["recalled"]) == "true" {
			if len(doc) != 1 {
				t.Errorf("recall contains message fields: %v", doc)
			}
		} else if string(doc["msg_id"]) != r.PathValue("id") {
			t.Errorf("wrong message ID: %s for %d", doc["msg_id"], id)
		}
		mu.Lock()
		defer mu.Unlock()
		if string(docs[id]["recalled"]) == "true" {
			_, _ = io.WriteString(w, `{"result":"noop"}`)
			return
		}
		if docs[id] == nil {
			w.WriteHeader(http.StatusCreated)
		}
		docs[id] = doc
		_, _ = io.WriteString(w, `{"result":"updated"}`)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	ctx := context.Background()
	accepted := opensearch.NewAdapter(srv.URL, srv.Client())
	recalled := opensearch.NewAdapter(srv.URL, srv.Client())
	index := func(id uint64, text string) {
		if err := accepted.Index(ctx, model.IndexedMessage{MsgID: id, ConversationID: "grp:2", Seq: 1, TextContent: text}); err != nil {
			t.Errorf("index %d: %v", id, err)
		}
	}
	recall := func(id uint64) {
		if err := recalled.Delete(ctx, id); err != nil {
			t.Errorf("recall %d: %v", id, err)
		}
	}
	const normal = 1<<60 + 1
	index(normal, "original")
	index(42, "updated legacy")
	mu.Lock()
	if string(docs[42]["text_content"]) != `"updated legacy"` {
		t.Errorf("legacy document was not updated")
	}
	mu.Unlock()
	for range 2 {
		recall(42)
		recall(math.MaxUint64)
	}
	for range 2 {
		index(42, "replay")
		index(math.MaxUint64, "late")
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { index(43, "racing") })
		wg.Go(func() { recall(43) })
	}
	wg.Wait()
	index(normal, "updated")
	mu.Lock()
	defer mu.Unlock()
	for _, id := range []uint64{42, 43, math.MaxUint64} {
		if len(docs[id]) != 1 || string(docs[id]["recalled"]) != "true" {
			t.Errorf("expected only a recall marker for %d, got %v", id, docs[id])
		}
	}
	if string(docs[normal]["content"]) != `"updated"` {
		t.Fatalf("unrelated document was not updated: %v", docs[normal])
	}
}
