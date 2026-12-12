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

// FriendRequestRepository implements PostgreSQL persistence for FriendRequest aggregates.
type FriendRequestRepository struct {
	pool *pgxpool.Pool
}

var _ outbound.FriendRequestRepository = (*FriendRequestRepository)(nil)

// NewFriendRequestRepository constructs a FriendRequestRepository.
func NewFriendRequestRepository(pool *pgxpool.Pool) *FriendRequestRepository {
	return &FriendRequestRepository{pool: pool}
}

func (r *FriendRequestRepository) Create(ctx context.Context, req *model.FriendRequest) error {
	const query = `
		INSERT INTO friend_requests (id, from_uid, to_uid, status, message, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	_, err := exec.Exec(ctx, query,
		int64(req.ID),
		int64(req.FromUID),
		int64(req.ToUID),
		int16(req.Status),
		req.Message,
		req.CreatedAt.UTC(),
		req.UpdatedAt.UTC(),
	)
	if err != nil {
		return fmt.Errorf("relation/postgres: insert friend_request: %w", err)
	}
	return nil
}

func (r *FriendRequestRepository) FindByIDForUpdate(ctx context.Context, requestID uint64) (*model.FriendRequest, error) {
	const query = `
		SELECT id, from_uid, to_uid, status, message, created_at, updated_at
		FROM friend_requests
		WHERE id = $1
		FOR UPDATE
	`
	var (
		id        int64
		fromUID   int64
		toUID     int64
		status    int16
		message   string
		createdAt time.Time
		updatedAt time.Time
	)
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	err := exec.QueryRow(ctx, query, int64(requestID)).Scan(
		&id, &fromUID, &toUID, &status, &message, &createdAt, &updatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, model.ErrRequestNotFound
		}
		return nil, fmt.Errorf("relation/postgres: find friend_request %d: %w", requestID, err)
	}
	return model.ReconstructFriendRequest(
		uint64(id),
		uint64(fromUID),
		uint64(toUID),
		model.FriendRequestStatus(status),
		message,
		createdAt,
		updatedAt,
	), nil
}

func (r *FriendRequestRepository) HasPendingRequest(ctx context.Context, fromUID, toUID uint64) (bool, error) {
	const query = `
		SELECT 1
		FROM friend_requests
		WHERE from_uid = $1 AND to_uid = $2 AND status = $3
		LIMIT 1
	`
	var exists int
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	err := exec.QueryRow(ctx, query, int64(fromUID), int64(toUID), int16(model.FriendRequestStatusPending)).Scan(&exists)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("relation/postgres: check pending friend_request: %w", err)
	}
	return true, nil
}

func (r *FriendRequestRepository) UpdateStatus(ctx context.Context, req *model.FriendRequest) error {
	const query = `
		UPDATE friend_requests
		SET status = $1, updated_at = $2
		WHERE id = $3
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	tag, err := exec.Exec(ctx, query, int16(req.Status), req.UpdatedAt.UTC(), int64(req.ID))
	if err != nil {
		return fmt.Errorf("relation/postgres: update friend_request %d: %w", req.ID, err)
	}
	if tag.RowsAffected() == 0 {
		return model.ErrRequestNotFound
	}
	return nil
}

// ListIncomingFriendRequests queries incoming friend requests for toUID ordered by created_at DESC.
func (r *FriendRequestRepository) ListIncomingFriendRequests(ctx context.Context, toUID uint64) ([]*outbound.FriendRequestRecord, error) {
	const query = `
		SELECT id, from_uid, to_uid, status, message, created_at
		FROM friend_requests
		WHERE to_uid = $1
		ORDER BY created_at DESC, id DESC
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	rows, err := exec.Query(ctx, query, int64(toUID))
	if err != nil {
		return nil, fmt.Errorf("relation/postgres: list incoming friend requests: %w", err)
	}
	defer rows.Close()

	out := make([]*outbound.FriendRequestRecord, 0)
	for rows.Next() {
		var (
			id        int64
			fromUID   int64
			toID      int64
			status    int16
			message   string
			createdAt time.Time
		)
		if err := rows.Scan(&id, &fromUID, &toID, &status, &message, &createdAt); err != nil {
			return nil, fmt.Errorf("relation/postgres: scan friend request: %w", err)
		}
		out = append(out, &outbound.FriendRequestRecord{
			RequestID:  uint64(id),
			FromUserID: uint64(fromUID),
			ToUserID:   uint64(toID),
			Status:     model.FriendRequestStatus(status),
			Message:    message,
			CreatedAt:  createdAt.UTC(),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("relation/postgres: iterate friend requests: %w", err)
	}
	return out, nil
}
