package command_test

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/hxf/im-ddd/services/search/internal/domain/model"
	"github.com/hxf/im-ddd/services/search/internal/usecase/command"
	"github.com/hxf/im-ddd/services/search/internal/usecase/port/outbound"
)

type recordingStore struct {
	outbound.MessageIndexStore
	indexed []model.IndexedMessage
	deleted []uint64
	err     error
}

func (s *recordingStore) Index(_ context.Context, doc model.IndexedMessage) error {
	s.indexed = append(s.indexed, doc)
	return s.err
}

func (s *recordingStore) Delete(_ context.Context, id uint64) error {
	s.deleted = append(s.deleted, id)
	return s.err
}

func TestIndexer_RecallBeforeAcceptanceAndStoreFailure(t *testing.T) {
	ctx := context.Background()
	store := &recordingStore{err: context.DeadlineExceeded}
	indexer := command.NewIndexer(store)
	if err := indexer.DeleteMessage(ctx, 0); err != nil || len(store.deleted) != 0 {
		t.Fatalf("invalid recall: deleted=%v err=%v", store.deleted, err)
	}
	doc := model.IndexedMessage{MsgID: math.MaxUint64, ConversationID: "grp:20", Seq: 1}
	if err := indexer.IndexMessage(ctx, doc); err != nil || len(store.indexed) != 0 {
		t.Fatalf("non-indexable message: indexed=%v err=%v", store.indexed, err)
	}
	if err := indexer.DeleteMessage(ctx, doc.MsgID); !errors.Is(err, store.err) {
		t.Fatalf("expected recall deadline error, got %v", err)
	}
	store.err = nil
	if err := indexer.DeleteMessage(ctx, doc.MsgID); err != nil {
		t.Fatal(err)
	}
	if len(store.deleted) != 2 || store.deleted[0] != doc.MsgID || store.deleted[1] != doc.MsgID {
		t.Fatalf("expected recall and retry for %d, got %v", doc.MsgID, store.deleted)
	}
	store.err = errors.New("update conflict")
	doc.FileName = "report.pdf"
	if err := indexer.IndexMessage(ctx, doc); !errors.Is(err, store.err) {
		t.Fatalf("expected index error, got %v", err)
	}
	if len(store.indexed) != 1 || store.indexed[0] != doc {
		t.Fatalf("expected store to arbitrate replay for %d, got %+v", doc.MsgID, store.indexed)
	}
}
