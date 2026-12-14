//go:build integration

package opensearch

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/hxf/im-ddd/services/search/internal/domain/model"
	"github.com/hxf/im-ddd/services/search/internal/usecase/port/outbound"
)

func TestRecallOpenSearchReplay(t *testing.T) {
	url := strings.TrimSpace(os.Getenv("M5_OPENSEARCH_URL"))
	if url == "" {
		t.Skip("set M5_OPENSEARCH_URL to run OpenSearch recall integration tests")
	}
	ctx := t.Context()
	store := NewAdapter(url, nil)
	store.index = "m55-recall-" + uuid.NewString()
	if err := store.EnsureIndex(ctx); err != nil {
		t.Fatal(err)
	}
	request := func(method, path string, result any) {
		t.Helper()
		req, err := http.NewRequest(method, store.baseURL+"/"+store.index+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := store.client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s %s: %s", method, path, resp.Status)
		}
		if result != nil {
			if err := json.NewDecoder(resp.Body).Decode(result); err != nil {
				t.Fatal(err)
			}
		}
	}
	t.Cleanup(func() { request(http.MethodDelete, "", nil) })
	const base uint64 = 1<<58 + 1
	index := func(id uint64) {
		if err := store.Index(ctx, model.IndexedMessage{MsgID: id, ConversationID: "grp:2", SenderID: 1,
			Seq: id - base + 1, MsgType: model.MsgTypeText, TextContent: "replaycheck"}); err != nil {
			t.Errorf("index %d: %v", id, err)
		}
	}
	recall := func(id uint64) {
		if err := store.Delete(ctx, id); err != nil {
			t.Errorf("recall %d: %v", id, err)
		}
	}
	recall(base)
	index(base + 1)
	recall(base + 1)
	var wg sync.WaitGroup
	wg.Go(func() { index(base + 2) })
	wg.Go(func() { recall(base + 2) })
	wg.Wait()
	for id := base; id < base+3; id++ {
		index(id)
		recall(id)
		index(id)
		var source map[string]any
		request(http.MethodGet, fmt.Sprintf("/_source/%d", id), &source)
		if len(source) != 1 || source["recalled"] != true {
			t.Fatalf("unexpected source after replay for %d: %v", id, source)
		}
	}
	index(base + 3)
	request(http.MethodPost, "/_refresh", nil)
	hits, _, err := store.Search(ctx, outbound.SearchStoreRequest{
		AllowedConversations: map[string]uint64{"grp:2": 0}, Query: "replaycheck",
	})
	if err != nil || len(hits) != 1 || hits[0].Message.MsgID != base+3 {
		t.Fatalf("expected only the control message: hits=%v err=%v", hits, err)
	}
}
