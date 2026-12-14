package memory_test

import (
	"context"
	"math"
	"strings"
	"sync"
	"testing"

	"github.com/hxf/im-ddd/services/search/internal/adapter/outbound/memory"
	"github.com/hxf/im-ddd/services/search/internal/domain/model"
	"github.com/hxf/im-ddd/services/search/internal/usecase/port/outbound"
)

func TestMemoryIndexStore_SearchChineseEnglishMinSeqAndRecall(t *testing.T) {
	ctx := context.Background()
	store := memory.NewIndexStore()

	docs := []model.IndexedMessage{
		{MsgID: 101, ConversationID: "c2c:1_2", Seq: 1, SenderID: 1, MsgType: model.MsgTypeText, TextContent: "Hello DDD Architecture", CreatedAtMs: 1000},
		{MsgID: 102, ConversationID: "c2c:1_2", Seq: 2, SenderID: 2, MsgType: model.MsgTypeText, TextContent: "分布式即时通讯架构设计文档", CreatedAtMs: 2000},
		{MsgID: 103, ConversationID: "c2c:1_2", Seq: 3, SenderID: 1, MsgType: model.MsgTypeFile, FileName: "DDD-architecture-spec.pdf", CreatedAtMs: 3000},
		{MsgID: 104, ConversationID: "grp:50", Seq: 8, SenderID: 3, MsgType: model.MsgTypeText, TextContent: "架构评审会议纪要", CreatedAtMs: 4000},
	}
	for _, d := range docs {
		if err := store.Index(ctx, d); err != nil {
			t.Fatalf("index failed: %v", err)
		}
	}

	// Case-insensitive English search across text and filename, sorted created_at_ms DESC.
	hits, nextCursor, err := store.Search(ctx, outbound.SearchStoreRequest{
		AllowedConversations: map[string]uint64{"c2c:1_2": 0},
		Query:                "ddd architecture",
		Limit:                10,
	})
	if err != nil {
		t.Fatalf("search failed: %v", err)
	}
	if nextCursor != "" {
		t.Fatalf("expected empty nextCursor, got %q", nextCursor)
	}
	if len(hits) != 2 || hits[0].Message.MsgID != 103 || hits[1].Message.MsgID != 101 {
		t.Fatalf("expected [103, 101], got %+v", hits)
	}
	if !strings.Contains(hits[1].Highlight, "<mark>DDD</mark>") || !strings.Contains(hits[1].Highlight, "<mark>Architecture</mark>") {
		t.Fatalf("expected <mark> tags preserving case, got %q", hits[1].Highlight)
	}

	// Chinese search + min_visible_seq boundary (seq <= min_visible_seq excluded).
	hitsZH, _, err := store.Search(ctx, outbound.SearchStoreRequest{
		AllowedConversations: map[string]uint64{
			"c2c:1_2": 2, // excludes seq=2 (msg 102)!
			"grp:50":  7, // includes seq=8 (msg 104)!
		},
		Query: "架构",
		Limit: 10,
	})
	if err != nil {
		t.Fatalf("chinese search failed: %v", err)
	}
	if len(hitsZH) != 1 || hitsZH[0].Message.MsgID != 104 {
		t.Fatalf("expected only msg 104, got %+v", hitsZH)
	}
	if !strings.Contains(hitsZH[0].Highlight, "<mark>架构</mark>") {
		t.Fatalf("expected highlighted Chinese match, got %q", hitsZH[0].Highlight)
	}

	// Recall deletes document from index immediately.
	if err := store.Delete(ctx, 104); err != nil {
		t.Fatalf("delete failed: %v", err)
	}
	hitsAfterRecall, _, err := store.Search(ctx, outbound.SearchStoreRequest{
		AllowedConversations: map[string]uint64{"grp:50": 0},
		Query:                "架构",
		Limit:                10,
	})
	if err != nil {
		t.Fatalf("search after recall failed: %v", err)
	}
	if len(hitsAfterRecall) != 0 {
		t.Fatalf("expected recalled message to disappear, got %+v", hitsAfterRecall)
	}

	// Pagination with limit=1.
	page1, cursor1, err := store.Search(ctx, outbound.SearchStoreRequest{
		AllowedConversations: map[string]uint64{"c2c:1_2": 0},
		Query:                "ddd",
		Limit:                1,
	})
	if err != nil || len(page1) != 1 || page1[0].Message.MsgID != 103 || cursor1 != "1" {
		t.Fatalf("unexpected page1: hits=%+v cursor=%q err=%v", page1, cursor1, err)
	}
	page2, cursor2, err := store.Search(ctx, outbound.SearchStoreRequest{
		AllowedConversations: map[string]uint64{"c2c:1_2": 0},
		Query:                "ddd",
		Limit:                1,
		Cursor:               cursor1,
	})
	if err != nil || len(page2) != 1 || page2[0].Message.MsgID != 101 || cursor2 != "" {
		t.Fatalf("unexpected page2: hits=%+v cursor=%q err=%v", page2, cursor2, err)
	}
}

func TestMemoryIndexStore_ConcurrentAccess(t *testing.T) {
	ctx := context.Background()
	store := memory.NewIndexStore()

	var wg sync.WaitGroup
	for i := uint64(1); i <= 20; i++ {
		wg.Add(2)
		id := i
		go func() {
			defer wg.Done()
			_ = store.Index(ctx, model.IndexedMessage{
				MsgID:          id,
				ConversationID: "c2c:1_2",
				Seq:            id,
				TextContent:    "concurrent search message",
				CreatedAtMs:    int64(id * 100),
			})
		}()
		go func() {
			defer wg.Done()
			_, _, _ = store.Search(ctx, outbound.SearchStoreRequest{
				AllowedConversations: map[string]uint64{"c2c:1_2": 0},
				Query:                "concurrent",
				Limit:                5,
			})
		}()
	}
	wg.Wait()
}

func TestMemoryIndexStore_RecallTombstoneSurvivesReplayAndConcurrentEvents(t *testing.T) {
	ctx := context.Background()
	store := memory.NewIndexStore()
	index := func(doc model.IndexedMessage) {
		if err := store.Index(ctx, doc); err != nil {
			t.Errorf("index %d: %v", doc.MsgID, err)
		}
	}
	recall := func(id uint64) {
		if err := store.Delete(ctx, id); err != nil {
			t.Errorf("recall %d: %v", id, err)
		}
	}
	early := model.IndexedMessage{MsgID: math.MaxUint64, ConversationID: "grp:50", Seq: 1, FileName: "report.pdf"}
	for range 2 {
		recall(early.MsgID)
	}
	for range 2 {
		index(early)
	}

	racing := model.IndexedMessage{MsgID: 900, ConversationID: "grp:50", Seq: 2, TextContent: "report"}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 32 {
		wg.Go(func() { <-start; index(racing) })
		wg.Go(func() { <-start; recall(racing.MsgID) })
	}
	close(start)
	wg.Wait()

	normal := model.IndexedMessage{MsgID: 901, ConversationID: "grp:50", Seq: 3, TextContent: "draft"}
	index(normal)
	normal.TextContent = "updated report"
	index(normal)
	hits, _, err := store.Search(ctx, outbound.SearchStoreRequest{
		AllowedConversations: map[string]uint64{"grp:50": 0},
		Query:                "report",
	})
	if err != nil || len(hits) != 1 || hits[0].Message != normal {
		t.Fatalf("expected only the updated document: hits=%+v err=%v", hits, err)
	}
}
