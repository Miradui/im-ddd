package mongo

import (
	"context"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
	mongodrv "go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/hxf/im-ddd/services/message/internal/usecase/port/outbound"
)

// Compile-time port conformance assertion.
var _ outbound.MessageQueryStore = (*MessageQueryStore)(nil)

// MessageQueryStore implements lightweight CQRS read queries directly against the MongoDB
// messages collection, bypassing aggregate hydration.
type MessageQueryStore struct {
	coll *mongodrv.Collection
}

// NewMessageQueryStore constructs a CQRS MessageQueryStore on db.
func NewMessageQueryStore(db *mongodrv.Database) *MessageQueryStore {
	return &MessageQueryStore{
		coll: db.Collection(messagesCollectionName),
	}
}

// ListBySeqRange returns messages in [fromSeq, toSeq] (or [fromSeq, +inf) when toSeq == 0),
// ordered ascending by seq. Queries limit+1 rows to compute hasMore without a second count query.
func (s *MessageQueryStore) ListBySeqRange(
	ctx context.Context,
	convID string,
	fromSeq uint64,
	toSeq uint64,
	limit uint32,
) ([]outbound.MessageRecord, bool, error) {
	seqCond := bson.D{{Key: "$gte", Value: int64(fromSeq)}}
	if toSeq > 0 {
		seqCond = append(seqCond, bson.E{Key: "$lte", Value: int64(toSeq)})
	}

	filter := bson.D{
		{Key: "conversation_id", Value: convID},
		{Key: "seq", Value: seqCond},
	}

	opts := options.Find().
		SetSort(bson.D{{Key: "seq", Value: 1}}).
		SetLimit(int64(limit) + 1)

	cursor, err := s.coll.Find(ctx, filter, opts)
	if err != nil {
		return nil, false, fmt.Errorf("mongo/query: list by seq range conv=%s: %w", convID, err)
	}
	defer cursor.Close(ctx)

	var docs []messageDoc
	if err := cursor.All(ctx, &docs); err != nil {
		return nil, false, fmt.Errorf("mongo/query: decode seq range conv=%s: %w", convID, err)
	}

	hasMore := false
	if len(docs) > int(limit) {
		hasMore = true
		docs = docs[:limit]
	}

	records := make([]outbound.MessageRecord, len(docs))
	for i, d := range docs {
		records[i] = toMessageRecord(d)
	}
	return records, hasMore, nil
}

// FindByIDs retrieves messages matching msgIDs, preserving the caller's requested ID order.
func (s *MessageQueryStore) FindByIDs(ctx context.Context, msgIDs []uint64) ([]outbound.MessageRecord, error) {
	if len(msgIDs) == 0 {
		return nil, nil
	}

	ids := make([]int64, len(msgIDs))
	for i, id := range msgIDs {
		ids[i] = int64(id)
	}

	filter := bson.D{
		{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}},
	}

	cursor, err := s.coll.Find(ctx, filter)
	if err != nil {
		return nil, fmt.Errorf("mongo/query: find by ids: %w", err)
	}
	defer cursor.Close(ctx)

	var docs []messageDoc
	if err := cursor.All(ctx, &docs); err != nil {
		return nil, fmt.Errorf("mongo/query: decode find by ids: %w", err)
	}

	byID := make(map[uint64]outbound.MessageRecord, len(docs))
	for _, d := range docs {
		rec := toMessageRecord(d)
		byID[rec.MsgID] = rec
	}

	ordered := make([]outbound.MessageRecord, 0, len(docs))
	for _, id := range msgIDs {
		if rec, ok := byID[id]; ok {
			ordered = append(ordered, rec)
		}
	}
	return ordered, nil
}
