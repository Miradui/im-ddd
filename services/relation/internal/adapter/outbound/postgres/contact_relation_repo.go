package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	pgstorage "github.com/hxf/im-ddd/pkg/storage/postgres"
	"github.com/hxf/im-ddd/services/relation/internal/domain/model"
	"github.com/hxf/im-ddd/services/relation/internal/usecase/port/outbound"
)

// ContactRelationRepository implements PostgreSQL persistence for ContactRelation aggregates
// and combines with FriendRequestRepository to satisfy outbound.RelationQueryStore.
type ContactRelationRepository struct {
	pool     *pgxpool.Pool
	reqStore *FriendRequestRepository
}

var (
	_ outbound.ContactRelationRepository = (*ContactRelationRepository)(nil)
	_ outbound.RelationQueryStore        = (*ContactRelationRepository)(nil)
)

// NewContactRelationRepository constructs a ContactRelationRepository.
func NewContactRelationRepository(pool *pgxpool.Pool, reqStore *FriendRequestRepository) *ContactRelationRepository {
	return &ContactRelationRepository{
		pool:     pool,
		reqStore: reqStore,
	}
}

func (r *ContactRelationRepository) Find(ctx context.Context, ownerID, peerID uint64) (*model.ContactRelation, error) {
	const query = `
		SELECT owner_id, peer_id, is_friend, is_blocked, remark, created_at, updated_at
		FROM contact_relations
		WHERE owner_id = $1 AND peer_id = $2
	`
	var (
		owner     int64
		peer      int64
		isFriend  bool
		isBlocked bool
		remark    string
		createdAt time.Time
		updatedAt time.Time
	)
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	err := exec.QueryRow(ctx, query, int64(ownerID), int64(peerID)).Scan(
		&owner, &peer, &isFriend, &isBlocked, &remark, &createdAt, &updatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, model.ErrRelationNotFound
		}
		return nil, fmt.Errorf("relation/postgres: find contact_relation (%d,%d): %w", ownerID, peerID, err)
	}
	return model.ReconstructContactRelation(
		uint64(owner),
		uint64(peer),
		isFriend,
		isBlocked,
		remark,
		createdAt,
		updatedAt,
	), nil
}

func (r *ContactRelationRepository) Upsert(ctx context.Context, rel *model.ContactRelation) error {
	const query = `
		INSERT INTO contact_relations (owner_id, peer_id, is_friend, is_blocked, remark, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (owner_id, peer_id) DO UPDATE SET
			is_friend  = EXCLUDED.is_friend,
			is_blocked = EXCLUDED.is_blocked,
			remark     = EXCLUDED.remark,
			updated_at = EXCLUDED.updated_at
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	_, err := exec.Exec(ctx, query,
		int64(rel.OwnerID),
		int64(rel.PeerID),
		rel.IsFriend,
		rel.IsBlocked,
		rel.Remark,
		rel.CreatedAt.UTC(),
		rel.UpdatedAt.UTC(),
	)
	if err != nil {
		return fmt.Errorf("relation/postgres: upsert contact_relation (%d,%d): %w", rel.OwnerID, rel.PeerID, err)
	}
	return nil
}

func (r *ContactRelationRepository) ListIncomingFriendRequests(ctx context.Context, toUID uint64) ([]*outbound.FriendRequestRecord, error) {
	return r.reqStore.ListIncomingFriendRequests(ctx, toUID)
}

// ListContacts returns all friends and blocked contacts for ownerID so clients can view both
// active friends and blocked peers (to allow unblocking).
func (r *ContactRelationRepository) ListContacts(ctx context.Context, ownerID uint64) ([]*outbound.FriendRecord, error) {
	const query = `
		SELECT peer_id, remark, is_blocked, updated_at
		FROM contact_relations
		WHERE owner_id = $1 AND (is_friend = TRUE OR is_blocked = TRUE)
		ORDER BY updated_at DESC, peer_id ASC
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	rows, err := exec.Query(ctx, query, int64(ownerID))
	if err != nil {
		return nil, fmt.Errorf("relation/postgres: list contacts: %w", err)
	}
	defer rows.Close()

	out := make([]*outbound.FriendRecord, 0)
	for rows.Next() {
		var (
			peerID    int64
			remark    string
			isBlocked bool
			updatedAt time.Time
		)
		if err := rows.Scan(&peerID, &remark, &isBlocked, &updatedAt); err != nil {
			return nil, fmt.Errorf("relation/postgres: scan contact: %w", err)
		}
		out = append(out, &outbound.FriendRecord{
			PeerID:    uint64(peerID),
			Remark:    remark,
			IsBlocked: isBlocked,
			UpdatedAt: updatedAt.UTC(),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("relation/postgres: iterate contacts: %w", err)
	}
	return out, nil
}
