package outbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	defaultMongoCollection = "outbox_events"
	defaultLeaseDuration   = 30 * time.Second
)

type mongoOutboxDoc struct {
	EventID      string     `bson:"_id"`
	Topic        string     `bson:"topic"`
	PartitionKey string     `bson:"partition_key"`
	EventType    string     `bson:"event_type"`
	Payload      []byte     `bson:"payload"`
	Status       Status     `bson:"status"`
	RetryCount   int        `bson:"retry_count"`
	TraceID      string     `bson:"trace_id,omitempty"`
	LockedUntil  *time.Time `bson:"locked_until"`
	CreatedAt    time.Time  `bson:"created_at"`
	SentAt       *time.Time `bson:"sent_at"`
}

// MongoStore uses the caller's transaction for inserts and leases for relay work.
type MongoStore struct {
	coll          *mongo.Collection
	leaseDuration time.Duration
	nowFunc       func() time.Time
}

// NewMongoStore creates a MongoStore on db using collectionName (defaults to "outbox_events").
func NewMongoStore(db *mongo.Database, leaseDuration time.Duration, collectionName ...string) *MongoStore {
	collName := defaultMongoCollection
	if len(collectionName) > 0 && collectionName[0] != "" {
		collName = collectionName[0]
	}
	if leaseDuration <= 0 {
		leaseDuration = defaultLeaseDuration
	}
	return &MongoStore{
		coll:          db.Collection(collName),
		leaseDuration: leaseDuration,
		nowFunc:       func() time.Time { return time.Now().UTC() },
	}
}

// EnsureIndexes creates the compound relay index {status: 1, locked_until: 1, created_at: 1}.
func (s *MongoStore) EnsureIndexes(ctx context.Context) error {
	if s == nil || s.coll == nil {
		return errors.New("outbox/mongo: nil collection")
	}
	_, err := s.coll.Indexes().CreateOne(ctx, mongo.IndexModel{
		Keys: bson.D{
			{Key: "status", Value: 1},
			{Key: "locked_until", Value: 1},
			{Key: "created_at", Value: 1},
		},
		Options: options.Index().SetName("idx_outbox_poll"),
	})
	if err != nil {
		return fmt.Errorf("outbox/mongo: ensure indexes: %w", err)
	}
	return nil
}

// Insert inserts an outbox document. When ctx originates from pkg/storage/mongo.WithTransaction,
// Insert automatically participates in the active MongoDB replica-set multi-document transaction.
func (s *MongoStore) Insert(ctx context.Context, rec Record) error {
	if s == nil || s.coll == nil {
		return errors.New("outbox/mongo: nil collection")
	}
	createdAt := rec.CreatedAt
	if createdAt.IsZero() {
		createdAt = s.nowFunc()
	}

	doc := mongoOutboxDoc{
		EventID:      rec.EventID,
		Topic:        rec.Topic,
		PartitionKey: rec.PartitionKey,
		EventType:    rec.EventType,
		Payload:      rec.Payload,
		Status:       StatusPending,
		RetryCount:   rec.RetryCount,
		TraceID:      rec.TraceID,
		LockedUntil:  nil,
		CreatedAt:    createdAt,
		SentAt:       nil,
	}

	if _, err := s.coll.InsertOne(ctx, doc); err != nil {
		return fmt.Errorf("outbox/mongo: insert event_id=%s: %w", rec.EventID, err)
	}
	return nil
}

// InsertMany inserts multiple outbox documents in order inside the caller's active transaction (if any).
func (s *MongoStore) InsertMany(ctx context.Context, records []Record) error {
	if len(records) == 0 {
		return nil
	}
	if len(records) == 1 {
		return s.Insert(ctx, records[0])
	}
	if s == nil || s.coll == nil {
		return errors.New("outbox/mongo: nil collection")
	}

	docs := make([]any, len(records))
	var fallbackNow time.Time
	for i, rec := range records {
		createdAt := rec.CreatedAt
		if createdAt.IsZero() {
			if fallbackNow.IsZero() {
				fallbackNow = s.nowFunc()
			}
			createdAt = fallbackNow
		}
		docs[i] = mongoOutboxDoc{
			EventID:      rec.EventID,
			Topic:        rec.Topic,
			PartitionKey: rec.PartitionKey,
			EventType:    rec.EventType,
			Payload:      rec.Payload,
			Status:       StatusPending,
			RetryCount:   rec.RetryCount,
			TraceID:      rec.TraceID,
			LockedUntil:  nil,
			CreatedAt:    createdAt,
			SentAt:       nil,
		}
	}

	if _, err := s.coll.InsertMany(ctx, docs, options.InsertMany().SetOrdered(true)); err != nil {
		return fmt.Errorf("outbox/mongo: insert many (%d records): %w", len(records), err)
	}
	return nil
}

// ClaimPending atomically claims up to limit pending or lease-expired records using FindOneAndUpdate
// with a locked_until lease so concurrent relay workers never process the same record simultaneously.
func (s *MongoStore) ClaimPending(ctx context.Context, limit int) ([]Record, error) {
	if s == nil || s.coll == nil {
		return nil, errors.New("outbox/mongo: nil collection")
	}
	if limit <= 0 {
		limit = 100
	}

	now := s.nowFunc()
	leaseUntil := now.Add(s.leaseDuration)
	filter := eligibleAt(now)
	update := bson.D{
		{Key: "$unset", Value: bson.M{"lease_id": ""}},
		{Key: "$set", Value: bson.D{
			{Key: "status", Value: StatusProcessing},
			{Key: "locked_until", Value: leaseUntil},
		}},
	}
	opts := options.FindOneAndUpdate().
		SetSort(bson.D{{Key: "created_at", Value: 1}}).
		SetReturnDocument(options.After)

	records := make([]Record, 0, limit)
	for i := 0; i < limit; i++ {
		var doc mongoOutboxDoc
		err := s.coll.FindOneAndUpdate(ctx, filter, update, opts).Decode(&doc)
		if errors.Is(err, mongo.ErrNoDocuments) {
			break
		}
		if err != nil {
			return records, fmt.Errorf("outbox/mongo: claim pending: %w", err)
		}
		records = append(records, doc.record())
	}
	return records, nil
}

func (doc mongoOutboxDoc) record() Record {
	return Record{
		EventID: doc.EventID, Topic: doc.Topic, PartitionKey: doc.PartitionKey,
		EventType: doc.EventType, Payload: doc.Payload, Status: doc.Status, RetryCount: doc.RetryCount,
		TraceID: doc.TraceID, CreatedAt: doc.CreatedAt, SentAt: doc.SentAt,
	}
}

func eligibleAt(now time.Time) bson.M {
	return bson.M{"$or": bson.A{
		bson.M{"status": StatusPending, "locked_until": nil},
		bson.M{"status": StatusProcessing, "locked_until": bson.M{"$lte": now}},
	}}
}

type mongoBatch struct {
	owner   string
	until   time.Time
	records []Record
}

// A candidate list grants no ownership. Recheck eligibility atomically per
// document. When every candidate is a fresh pending record (retry_count=0) and
// our UpdateMany claims all of them, we avoid a second read round-trip; any
// contention, retry, or expired-lease takeover reads back only this lease's winners.
func (s *MongoStore) claimBatch(ctx context.Context, limit int) (mongoBatch, error) {
	now := s.nowFunc()
	filter := eligibleAt(now)
	cursor, err := s.coll.Find(ctx, filter, options.Find().SetLimit(int64(limit)).
		SetSort(bson.D{{Key: "created_at", Value: 1}}))
	if err != nil {
		return mongoBatch{}, err
	}
	var candidates []mongoOutboxDoc
	if err := cursor.All(ctx, &candidates); err != nil || len(candidates) == 0 {
		return mongoBatch{}, err
	}
	ids := make([]string, len(candidates))
	allFreshPending := true
	for i, c := range candidates {
		ids[i] = c.EventID
		if c.Status != StatusPending || c.RetryCount != 0 || c.LockedUntil != nil {
			allFreshPending = false
		}
	}

	batch := mongoBatch{owner: uuid.NewString(), until: s.nowFunc().Add(s.leaseDuration)}
	var claimFilter bson.M
	if allFreshPending {
		claimFilter = bson.M{
			"_id":          bson.M{"$in": ids},
			"status":       StatusPending,
			"locked_until": nil,
			"retry_count":  0,
		}
	} else {
		filter["_id"] = bson.M{"$in": ids}
		claimFilter = filter
	}

	result, err := s.coll.UpdateMany(ctx, claimFilter, bson.M{"$set": bson.M{
		"status": StatusProcessing, "locked_until": batch.until, "lease_id": batch.owner,
	}})
	if err != nil || result.MatchedCount == 0 {
		return mongoBatch{}, err
	}

	if allFreshPending && result.MatchedCount == int64(len(candidates)) {
		batch.records = make([]Record, len(candidates))
		for i, doc := range candidates {
			rec := doc.record()
			rec.Status = StatusProcessing
			batch.records[i] = rec
		}
		return batch, nil
	}

	cursor, err = s.coll.Find(ctx, bson.M{"_id": bson.M{"$in": ids}, "lease_id": batch.owner, "status": StatusProcessing})
	if err != nil {
		return mongoBatch{}, err
	}
	var docs []mongoOutboxDoc
	if err := cursor.All(ctx, &docs); err != nil {
		return mongoBatch{}, err
	}
	owned := make(map[string]Record, len(docs))
	for _, doc := range docs {
		owned[doc.EventID] = doc.record()
	}
	for _, id := range ids {
		if rec, ok := owned[id]; ok {
			batch.records = append(batch.records, rec)
		}
	}
	return batch, nil
}

// A late acknowledgment cannot overwrite a successor's claim. A partial
// database error leaves unresolved records recoverable by lease expiry.
func (s *MongoStore) settleBatch(ctx context.Context, batch mongoBatch, results []error, maxRetries int, sentAt time.Time) error {
	if len(batch.records) == 0 {
		return nil
	}
	sentIDs := make([]string, 0, len(batch.records))
	var failedWrites []mongo.WriteModel
	for i, rec := range batch.records {
		if results[i] == nil {
			sentIDs = append(sentIDs, rec.EventID)
			continue
		}
		set := bson.M{"locked_until": nil}
		update := bson.M{"$set": set, "$unset": bson.M{"lease_id": ""}}
		if errors.Is(results[i], errLeaseExpired) {
			set["status"] = StatusPending
		} else {
			set["status"] = StatusPending
			if rec.RetryCount+1 >= maxRetries {
				set["status"] = StatusFailed
			}
			update["$inc"] = bson.M{"retry_count": 1}
		}
		failedWrites = append(failedWrites, mongo.NewUpdateOneModel().SetFilter(bson.M{
			"_id": rec.EventID, "status": StatusProcessing, "lease_id": batch.owner,
		}).SetUpdate(update))
	}

	var matched int64
	if len(sentIDs) > 0 {
		res, err := s.coll.UpdateMany(ctx,
			bson.M{"_id": bson.M{"$in": sentIDs}, "status": StatusProcessing, "lease_id": batch.owner},
			bson.M{
				"$set":   bson.M{"status": StatusSent, "sent_at": sentAt, "locked_until": nil},
				"$unset": bson.M{"lease_id": ""},
			},
		)
		if err != nil {
			return fmt.Errorf("outbox/mongo: settle batch sent: %w", err)
		}
		matched += res.MatchedCount
	}
	if len(failedWrites) > 0 {
		res, err := s.coll.BulkWrite(ctx, failedWrites, options.BulkWrite().SetOrdered(false))
		if err != nil {
			return fmt.Errorf("outbox/mongo: settle batch failed: %w", err)
		}
		matched += res.MatchedCount
	}
	if matched != int64(len(batch.records)) {
		return fmt.Errorf("outbox/mongo: lost lease on %d records", int64(len(batch.records))-matched)
	}
	return nil
}

// MarkSent marks the outbox document as SENT and clears its lease.
func (s *MongoStore) MarkSent(ctx context.Context, eventID string, sentAt time.Time) error {
	if s == nil || s.coll == nil {
		return errors.New("outbox/mongo: nil collection")
	}
	if sentAt.IsZero() {
		sentAt = s.nowFunc()
	}

	_, err := s.coll.UpdateOne(
		ctx,
		bson.M{"_id": eventID, "lease_id": nil},
		bson.D{{Key: "$set", Value: bson.D{
			{Key: "status", Value: StatusSent},
			{Key: "sent_at", Value: sentAt},
			{Key: "locked_until", Value: nil},
		}}},
	)
	if err != nil {
		return fmt.Errorf("outbox/mongo: mark sent event_id=%s: %w", eventID, err)
	}
	return nil
}

// MarkFailed increments retry_count, releases the lease, and sets status to PENDING (if retryable) or FAILED.
func (s *MongoStore) MarkFailed(ctx context.Context, eventID string, retryable bool) error {
	if s == nil || s.coll == nil {
		return errors.New("outbox/mongo: nil collection")
	}
	nextStatus := StatusFailed
	if retryable {
		nextStatus = StatusPending
	}

	_, err := s.coll.UpdateOne(
		ctx,
		bson.M{"_id": eventID, "lease_id": nil},
		bson.D{
			{Key: "$set", Value: bson.D{
				{Key: "status", Value: nextStatus},
				{Key: "locked_until", Value: nil},
			}},
			{Key: "$inc", Value: bson.D{{Key: "retry_count", Value: 1}}},
		},
	)
	if err != nil {
		return fmt.Errorf("outbox/mongo: mark failed event_id=%s: %w", eventID, err)
	}
	return nil
}
