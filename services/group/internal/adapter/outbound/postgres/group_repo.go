package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	pgstorage "github.com/hxf/im-ddd/pkg/storage/postgres"
	"github.com/hxf/im-ddd/services/group/internal/domain/model"
	"github.com/hxf/im-ddd/services/group/internal/usecase/port/outbound"
)

// GroupRepository implements PostgreSQL persistence for Group aggregates with optimistic locking.
type GroupRepository struct {
	pool *pgxpool.Pool
}

var _ outbound.GroupRepository = (*GroupRepository)(nil)

// NewGroupRepository constructs a GroupRepository.
func NewGroupRepository(pool *pgxpool.Pool) *GroupRepository {
	return &GroupRepository{pool: pool}
}

func (r *GroupRepository) Create(ctx context.Context, group *model.Group) error {
	const query = `
		INSERT INTO groups (
			group_id, name, avatar, owner_id, member_count, max_members,
			fanout_mode, mute_all, status, version, created_at, updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	_, err := exec.Exec(ctx, query,
		int64(group.GroupID),
		group.Name,
		group.Avatar,
		int64(group.OwnerID),
		int32(group.MemberCount),
		int32(group.MaxMembers),
		int16(group.FanoutMode),
		group.MuteAll,
		int16(group.Status),
		group.Version,
		group.CreatedAt.UTC(),
		group.UpdatedAt.UTC(),
	)
	if err != nil {
		return fmt.Errorf("group/postgres: create group %d: %w", group.GroupID, err)
	}
	return nil
}

func (r *GroupRepository) FindByID(ctx context.Context, groupID uint64) (*model.Group, error) {
	const query = `
		SELECT group_id, name, avatar, owner_id, member_count, max_members,
		       fanout_mode, mute_all, status, version, created_at, updated_at
		FROM groups
		WHERE group_id = $1
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	return scanGroupRow(exec.QueryRow(ctx, query, int64(groupID)))
}

// UpdateWithOptimisticLock updates mutable Group fields guarded by WHERE version = $expected.
// On success, it increments group.Version in memory to match the persisted row.
func (r *GroupRepository) UpdateWithOptimisticLock(ctx context.Context, group *model.Group) error {
	const query = `
		UPDATE groups
		SET name         = $1,
		    avatar       = $2,
		    owner_id     = $3,
		    member_count = $4,
		    max_members  = $5,
		    fanout_mode  = $6,
		    mute_all     = $7,
		    status       = $8,
		    version      = version + 1,
		    updated_at   = $9
		WHERE group_id = $10 AND version = $11
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	tag, err := exec.Exec(ctx, query,
		group.Name,
		group.Avatar,
		int64(group.OwnerID),
		int32(group.MemberCount),
		int32(group.MaxMembers),
		int16(group.FanoutMode),
		group.MuteAll,
		int16(group.Status),
		group.UpdatedAt.UTC(),
		int64(group.GroupID),
		group.Version,
	)
	if err != nil {
		return fmt.Errorf("group/postgres: update group %d: %w", group.GroupID, err)
	}
	if tag.RowsAffected() == 0 {
		return model.ErrOptimisticLockConflict
	}
	group.Version++
	return nil
}

func scanGroupRow(row pgx.Row) (*model.Group, error) {
	var (
		groupID     int64
		name        string
		avatar      string
		ownerID     int64
		memberCount int32
		maxMembers  int32
		fanoutMode  int16
		muteAll     bool
		status      int16
		version     int64
		createdAt   time.Time
		updatedAt   time.Time
	)
	if err := row.Scan(
		&groupID,
		&name,
		&avatar,
		&ownerID,
		&memberCount,
		&maxMembers,
		&fanoutMode,
		&muteAll,
		&status,
		&version,
		&createdAt,
		&updatedAt,
	); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, model.ErrGroupNotFound
		}
		return nil, fmt.Errorf("group/postgres: scan group: %w", err)
	}
	return model.ReconstructGroup(
		uint64(groupID),
		name,
		avatar,
		uint64(ownerID),
		uint32(memberCount),
		uint32(maxMembers),
		model.FanoutMode(fanoutMode),
		muteAll,
		model.GroupStatus(status),
		version,
		createdAt,
		updatedAt,
	), nil
}
