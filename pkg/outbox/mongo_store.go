package outbox

import (
	"context"
	"errors"
	"fmt"
	"time"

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

// MongoStore implements Store against a MongoDB outbox_events collection using
// replica-set session transactions on Insert and locked_until lease atomic FindOneAndUpdate on ClaimPending.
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

	filter := bson.D{
		{Key: "$or", Value: bson.A{
			bson.D{{Key: "status", Value: StatusPending}},
			bson.D{
				{Key: "status", Value: StatusProcessing},
				{Key: "locked_until", Value: bson.D{{Key: "$lte", Value: now}}},
			},
		}},
	}
	update := bson.D{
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
		records = append(records, Record{
			EventID:      doc.EventID,
			Topic:        doc.Topic,
			PartitionKey: doc.PartitionKey,
			EventType:    doc.EventType,
			Payload:      doc.Payload,
			Status:       doc.Status,
			RetryCount:   doc.RetryCount,
			TraceID:      doc.TraceID,
			CreatedAt:    doc.CreatedAt,
			SentAt:       doc.SentAt,
		})
	}
	return records, nil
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
		bson.D{{Key: "_id", Value: eventID}},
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
		bson.D{{Key: "_id", Value: eventID}},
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
