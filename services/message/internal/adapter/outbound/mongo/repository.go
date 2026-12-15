package mongo

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	mongodrv "go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.opentelemetry.io/otel/codes"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/pkg/obs"
	"github.com/hxf/im-ddd/pkg/outbox"
	pkgmongo "github.com/hxf/im-ddd/pkg/storage/mongo"
	"github.com/hxf/im-ddd/services/message/internal/domain/model"
	"github.com/hxf/im-ddd/services/message/internal/usecase/port/outbound"
)

// Compile-time port conformance assertion.
var _ outbound.MessageRepository = (*MessageRepository)(nil)

// MessageRepository implements outbound.MessageRepository and redis.MaxSeqLoader against MongoDB
// using replica-set multi-document ACID transactions for atomic Message + Outbox persistence.
type MessageRepository struct {
	coll        *mongodrv.Collection
	txManager   *pkgmongo.TxManager
	outboxStore *outbox.MongoStore
}

// NewMessageRepository creates a MongoDB MessageRepository backed by db, txManager, and outboxStore.
func NewMessageRepository(
	db *mongodrv.Database,
	txManager *pkgmongo.TxManager,
	outboxStore *outbox.MongoStore,
) *MessageRepository {
	return &MessageRepository{
		coll:        db.Collection(messagesCollectionName),
		txManager:   txManager,
		outboxStore: outboxStore,
	}
}

// EnsureIndexes idempotently ensures the required indexes matching 001_init_im_message.js.
func (r *MessageRepository) EnsureIndexes(ctx context.Context) error {
	if r == nil || r.coll == nil {
		return errors.New("mongo/message: nil collection")
	}

	models := []mongodrv.IndexModel{
		{
			Keys: bson.D{
				{Key: "conversation_id", Value: 1},
				{Key: "seq", Value: 1},
			},
			Options: options.Index().SetName("uk_conv_seq").SetUnique(true),
		},
		{
			Keys: bson.D{
				{Key: "sender_id", Value: 1},
				{Key: "client_msg_id", Value: 1},
			},
			Options: options.Index().SetName("uk_sender_client_msg").SetUnique(true),
		},
		{
			Keys:    bson.D{{Key: "created_at", Value: 1}},
			Options: options.Index().SetName("idx_created_at"),
		},
	}

	if _, err := r.coll.Indexes().CreateMany(ctx, models); err != nil {
		return fmt.Errorf("mongo/message: ensure messages indexes: %w", err)
	}
	if r.outboxStore != nil {
		if err := r.outboxStore.EnsureIndexes(ctx); err != nil {
			return fmt.Errorf("mongo/message: ensure outbox indexes: %w", err)
		}
	}
	return nil
}

// Prepare the likely document and event outside the transaction. A stale reservation
// must be rebuilt as a whole so its seq cannot leak into the serialized event.
type preparedAppend struct {
	msg     *model.Message
	doc     messageDoc
	records []outbox.Record
}

func prepareAppend(ctx context.Context, params model.NewMessageParams) (*preparedAppend, error) {
	msg, err := model.NewMessage(params)
	if err != nil {
		return nil, err
	}
	doc, err := toMessageDoc(msg)
	if err != nil {
		return nil, err
	}
	prepared := &preparedAppend{msg: msg, doc: doc}
	for _, ev := range msg.PullEvents() {
		rec, err := encodeOutboxRecord(ctx, msg, ev)
		if err != nil {
			return nil, err
		}
		prepared.records = append(prepared.records, rec)
	}
	return prepared, nil
}

// AppendWithOutbox serializes competing appends through uk_conv_seq. Two transactions
// reading the same tail must try the same key. The loser retries with a fresh snapshot.
func (r *MessageRepository) AppendWithOutbox(ctx context.Context, params model.NewMessageParams) (*model.Message, error) {
	prepared, err := prepareAppend(ctx, params)
	if err != nil {
		return nil, err
	}
	const maxAttempts = 32
	for attempt := 0; ; attempt++ {
		attemptCtx, span := obs.Tracer("message-mongo").Start(ctx, "mongo.append_with_outbox")
		err = r.txManager.WithTransaction(attemptCtx, func(txCtx context.Context) error {
			tail, err := r.MaxSeq(txCtx, params.ConversationID.String())
			if err != nil {
				return err
			}
			if tail >= math.MaxInt64 {
				return model.ErrInvalidSeq.WithMessage("conversation sequence exhausted")
			}
			span.AddEvent("mongo.tail_read")
			if prepared.msg.Seq() != tail+1 {
				params.Seq = tail + 1
				next, err := prepareAppend(txCtx, params)
				if err != nil {
					return err
				}
				prepared = next
			}
			if _, err := r.coll.InsertOne(txCtx, prepared.doc); err != nil {
				if mongodrv.IsDuplicateKeyError(err) {
					return classifyDuplicateKeyError(err)
				}
				return fmt.Errorf("mongo/message: insert msg_id=%d: %w", params.MsgID, err)
			}
			span.AddEvent("mongo.message_inserted")
			for _, rec := range prepared.records {
				if err := r.outboxStore.Insert(txCtx, rec); err != nil {
					return fmt.Errorf("mongo/message: insert outbox event_id=%s: %w", rec.EventID, err)
				}
			}
			span.AddEvent("mongo.outbox_inserted")
			return nil
		})
		if err != nil {
			span.SetStatus(codes.Error, "append transaction failed")
		}
		span.End()
		if err == nil {
			return prepared.msg, nil
		}
		if !errors.Is(err, model.ErrSeqConflict) || attempt+1 >= maxAttempts {
			return nil, err
		}
		// Jitter prevents hot conversations from retrying in lockstep. Honor the RPC deadline.
		delay := rand.N(time.Millisecond << min(attempt, 4))
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(delay):
		}
	}
}

// UpdateWithOutbox updates an existing Message (e.g. recall state transition) and writes
// its Outbox events inside a single MongoDB replica-set session transaction.
func (r *MessageRepository) UpdateWithOutbox(ctx context.Context, msg *model.Message, events []ddd.DomainEvent) error {
	if msg == nil {
		return model.ErrInvalidMessage.WithMessage("nil message")
	}

	outboxRecords := make([]outbox.Record, 0, len(events))
	for _, ev := range events {
		rec, encErr := encodeOutboxRecord(ctx, msg, ev)
		if encErr != nil {
			return encErr
		}
		outboxRecords = append(outboxRecords, rec)
	}

	var recalledBy *int64
	if rb := msg.RecalledBy(); rb > 0 {
		v := int64(rb)
		recalledBy = &v
	}

	return r.txManager.WithTransaction(ctx, func(txCtx context.Context) error {
		filter := bson.D{
			{Key: "_id", Value: int64(msg.MsgID())},
			{Key: "status", Value: int32(model.MsgStatusNormal)},
		}
		update := bson.D{
			{Key: "$set", Value: bson.D{
				{Key: "status", Value: int32(msg.Status())},
				{Key: "recalled_by", Value: recalledBy},
				{Key: "recalled_at", Value: msg.RecalledAt()},
			}},
		}

		res, updateErr := r.coll.UpdateOne(txCtx, filter, update)
		if updateErr != nil {
			return fmt.Errorf("mongo/message: update msg_id=%d: %w", msg.MsgID(), updateErr)
		}
		if res.MatchedCount == 0 {
			// Guard against concurrent recall race: abort tx so no duplicate outbox event is written.
			return model.ErrAlreadyRecalled
		}

		for _, rec := range outboxRecords {
			if outboxErr := r.outboxStore.Insert(txCtx, rec); outboxErr != nil {
				return fmt.Errorf("mongo/message: insert outbox event_id=%s: %w", rec.EventID, outboxErr)
			}
		}
		return nil
	})
}

// FindByClientMsgID fetches a Message by its unique (sender_id, client_msg_id) idempotency key.
func (r *MessageRepository) FindByClientMsgID(ctx context.Context, senderID uint64, clientMsgID string) (*model.Message, error) {
	ctx, span := obs.Tracer("message-mongo").Start(ctx, "mongo.find_by_client_msg_id")
	defer span.End()
	filter := bson.D{
		{Key: "sender_id", Value: int64(senderID)},
		{Key: "client_msg_id", Value: clientMsgID},
	}

	var doc messageDoc
	if err := r.coll.FindOne(ctx, filter).Decode(&doc); err != nil {
		if errors.Is(err, mongodrv.ErrNoDocuments) {
			return nil, model.ErrMessageNotFound
		}
		return nil, fmt.Errorf("mongo/message: find by client_msg_id: %w", err)
	}
	return toDomainMessage(doc)
}

// FindByID loads a Message aggregate by its Snowflake msg_id.
func (r *MessageRepository) FindByID(ctx context.Context, msgID uint64) (*model.Message, error) {
	var doc messageDoc
	if err := r.coll.FindOne(ctx, bson.D{{Key: "_id", Value: int64(msgID)}}).Decode(&doc); err != nil {
		if errors.Is(err, mongodrv.ErrNoDocuments) {
			return nil, model.ErrMessageNotFound
		}
		return nil, fmt.Errorf("mongo/message: find by id %d: %w", msgID, err)
	}
	return toDomainMessage(doc)
}

// MaxSeq returns the highest persisted seq for convID (or 0 if no messages exist yet).
// Used by the Redis SequenceAllocator during cold-start recovery after Redis restart.
func (r *MessageRepository) MaxSeq(ctx context.Context, convID string) (uint64, error) {
	opts := options.FindOne().
		SetSort(bson.D{{Key: "seq", Value: -1}}).
		SetProjection(bson.D{{Key: "seq", Value: 1}, {Key: "_id", Value: 0}})

	var result struct {
		Seq int64 `bson:"seq"`
	}
	err := r.coll.FindOne(ctx, bson.D{{Key: "conversation_id", Value: convID}}, opts).Decode(&result)
	if err != nil {
		if errors.Is(err, mongodrv.ErrNoDocuments) {
			return 0, nil
		}
		return 0, fmt.Errorf("mongo/message: max seq for %s: %w", convID, err)
	}
	if result.Seq < 0 {
		return 0, nil
	}
	return uint64(result.Seq), nil
}

func classifyDuplicateKeyError(err error) error {
	msg := err.Error()
	if strings.Contains(msg, "uk_sender_client_msg") || strings.Contains(msg, "client_msg_id") {
		return model.ErrDuplicateMessage.WithCause(err)
	}
	if strings.Contains(msg, "uk_conv_seq") || strings.Contains(msg, "seq:") || strings.Contains(msg, "seq_") {
		return model.ErrSeqConflict.WithCause(err)
	}
	return model.ErrDuplicateMessage.WithCause(err)
}
