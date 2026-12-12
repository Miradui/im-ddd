package mongo

import (
	"context"
	"errors"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type inTxKey struct{}

// TxManager coordinates MongoDB replica-set multi-document ACID transactions.
type TxManager struct {
	client *mongo.Client
}

// NewTxManager creates a TxManager backed by client.
func NewTxManager(client *mongo.Client) *TxManager {
	return &TxManager{client: client}
}

// WithTransaction executes fn inside a MongoDB replica-set session transaction.
// If ctx is already inside a transaction started by WithTransaction, fn runs directly
// within the active session transaction.
func (m *TxManager) WithTransaction(ctx context.Context, fn func(ctx context.Context) error, opts ...options.Lister[options.TransactionOptions]) error {
	if m == nil || m.client == nil {
		return errors.New("mongo: tx manager has nil client")
	}
	return WithTransaction(ctx, m.client, fn, opts...)
}

// WithTransaction executes fn inside a MongoDB replica-set multi-document transaction.
// Inside fn, the passed context carries the MongoDB session automatically so downstream
// collection operations join the transaction transparently.
func WithTransaction(ctx context.Context, client *mongo.Client, fn func(ctx context.Context) error, opts ...options.Lister[options.TransactionOptions]) error {
	if client == nil {
		return errors.New("mongo: nil client")
	}
	if fn == nil {
		return nil
	}
	if InTransaction(ctx) {
		return fn(ctx)
	}

	session, err := client.StartSession()
	if err != nil {
		return fmt.Errorf("mongo: start session: %w", err)
	}
	defer session.EndSession(context.Background())

	_, err = session.WithTransaction(ctx, func(sessCtx context.Context) (any, error) {
		markedCtx := context.WithValue(sessCtx, inTxKey{}, true)
		return nil, fn(markedCtx)
	}, opts...)
	if err != nil {
		return fmt.Errorf("mongo: transaction: %w", err)
	}
	return nil
}

// InTransaction reports whether ctx is currently executing inside WithTransaction.
func InTransaction(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(inTxKey{}).(bool)
	return v
}
