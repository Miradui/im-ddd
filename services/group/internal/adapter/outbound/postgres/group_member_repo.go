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

// GroupMemberRepository implements outbound.GroupMemberRepository and outbound.GroupQueryStore.
type GroupMemberRepository struct {
	pool *pgxpool.Pool
}

var (
	_ outbound.GroupMemberRepository = (*GroupMemberRepository)(nil)
	_ outbound.GroupQueryStore       = (*GroupMemberRepository)(nil)
)

// NewGroupMemberRepository constructs a GroupMemberRepository.
func NewGroupMemberRepository(pool *pgxpool.Pool) *GroupMemberRepository {
	return &GroupMemberRepository{pool: pool}
}

func (r *GroupMemberRepository) BatchUpsert(ctx context.Context, members []*model.GroupMember) error {
	if len(members) == 0 {
		return nil
	}
	const query = `
		INSERT INTO group_members (group_id, user_id, role, muted_until, join_seq, status, joined_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (group_id, user_id) DO UPDATE SET
			role        = EXCLUDED.role,
			muted_until = EXCLUDED.muted_until,
			join_seq    = EXCLUDED.join_seq,
			status      = EXCLUDED.status,
			joined_at   = EXCLUDED.joined_at,
			updated_at  = EXCLUDED.updated_at
	`
	batch := &pgx.Batch{}
	for _, m := range members {
		batch.Queue(query,
			int64(m.GroupID),
			int64(m.UserID),
			int16(m.Role),
			m.MutedUntil,
			int64(m.JoinSeq),
			int16(m.Status),
			m.JoinedAt.UTC(),
			m.UpdatedAt.UTC(),
		)
	}
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	br := exec.SendBatch(ctx, batch)
	defer func() { _ = br.Close() }()

	for i := 0; i < len(members); i++ {
		if _, err := br.Exec(); err != nil {
			return fmt.Errorf("group/postgres: batch upsert member[%d]: %w", i, err)
		}
	}
	return nil
}

func (r *GroupMemberRepository) Find(ctx context.Context, groupID, userID uint64) (*model.GroupMember, error) {
	const query = `
		SELECT group_id, user_id, role, muted_until, join_seq, status, joined_at, updated_at
		FROM group_members
		WHERE group_id = $1 AND user_id = $2
	`
	var (
		gid        int64
		uid        int64
		role       int16
		mutedUntil *time.Time
		joinSeq    int64
		status     int16
		joinedAt   time.Time
		updatedAt  time.Time
	)
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	err := exec.QueryRow(ctx, query, int64(groupID), int64(userID)).Scan(
		&gid, &uid, &role, &mutedUntil, &joinSeq, &status, &joinedAt, &updatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, model.ErrMemberNotFound
		}
		return nil, fmt.Errorf("group/postgres: find member (%d,%d): %w", groupID, userID, err)
	}
	return model.ReconstructGroupMember(
		uint64(gid),
		uint64(uid),
		model.GroupRole(role),
		mutedUntil,
		uint64(joinSeq),
		model.MemberStatus(status),
		joinedAt,
		updatedAt,
	), nil
}

func (r *GroupMemberRepository) FindByGroupAndUsers(ctx context.Context, groupID uint64, userIDs []uint64) ([]*model.GroupMember, error) {
	if len(userIDs) == 0 {
		return nil, nil
	}
	ids := make([]int64, len(userIDs))
	for i, id := range userIDs {
		ids[i] = int64(id)
	}

	const query = `
		SELECT group_id, user_id, role, muted_until, join_seq, status, joined_at, updated_at
		FROM group_members
		WHERE group_id = $1 AND user_id = ANY($2)
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	rows, err := exec.Query(ctx, query, int64(groupID), ids)
	if err != nil {
		return nil, fmt.Errorf("group/postgres: find members in group %d: %w", groupID, err)
	}
	defer rows.Close()

	out := make([]*model.GroupMember, 0, len(userIDs))
	for rows.Next() {
		var (
			gid        int64
			uid        int64
			role       int16
			mutedUntil *time.Time
			joinSeq    int64
			status     int16
			joinedAt   time.Time
			updatedAt  time.Time
		)
		if err := rows.Scan(&gid, &uid, &role, &mutedUntil, &joinSeq, &status, &joinedAt, &updatedAt); err != nil {
			return nil, fmt.Errorf("group/postgres: scan member: %w", err)
		}
		out = append(out, model.ReconstructGroupMember(
			uint64(gid),
			uint64(uid),
			model.GroupRole(role),
			mutedUntil,
			uint64(joinSeq),
			model.MemberStatus(status),
			joinedAt,
			updatedAt,
		))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("group/postgres: iterate members: %w", err)
	}
	return out, nil
}

func (r *GroupMemberRepository) Update(ctx context.Context, member *model.GroupMember) error {
	const query = `
		UPDATE group_members
		SET role        = $1,
		    muted_until = $2,
		    status      = $3,
		    updated_at  = $4
		WHERE group_id = $5 AND user_id = $6
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	tag, err := exec.Exec(ctx, query,
		int16(member.Role),
		member.MutedUntil,
		int16(member.Status),
		member.UpdatedAt.UTC(),
		int64(member.GroupID),
		int64(member.UserID),
	)
	if err != nil {
		return fmt.Errorf("group/postgres: update member (%d,%d): %w", member.GroupID, member.UserID, err)
	}
	if tag.RowsAffected() == 0 {
		return model.ErrMemberNotFound
	}
	return nil
}

func (r *GroupMemberRepository) ListActiveMemberIDs(ctx context.Context, groupID uint64) ([]uint64, error) {
	const query = `
		SELECT user_id
		FROM group_members
		WHERE group_id = $1 AND status = $2
		ORDER BY role DESC, joined_at ASC, user_id ASC
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	rows, err := exec.Query(ctx, query, int64(groupID), int16(model.MemberStatusActive))
	if err != nil {
		return nil, fmt.Errorf("group/postgres: list active member ids: %w", err)
	}
	defer rows.Close()

	out := make([]uint64, 0)
	for rows.Next() {
		var uid int64
		if err := rows.Scan(&uid); err != nil {
			return nil, fmt.Errorf("group/postgres: scan member id: %w", err)
		}
		out = append(out, uint64(uid))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("group/postgres: iterate member ids: %w", err)
	}
	return out, nil
}

func (r *GroupMemberRepository) ListActiveMembers(ctx context.Context, groupID uint64) ([]*outbound.GroupMemberRecord, error) {
	const query = `
		SELECT user_id, role, muted_until, joined_at
		FROM group_members
		WHERE group_id = $1 AND status = $2
		ORDER BY role DESC, joined_at ASC, user_id ASC
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	rows, err := exec.Query(ctx, query, int64(groupID), int16(model.MemberStatusActive))
	if err != nil {
		return nil, fmt.Errorf("group/postgres: list active members: %w", err)
	}
	defer rows.Close()

	out := make([]*outbound.GroupMemberRecord, 0)
	for rows.Next() {
		var (
			uid        int64
			role       int16
			mutedUntil *time.Time
			joinedAt   time.Time
		)
		if err := rows.Scan(&uid, &role, &mutedUntil, &joinedAt); err != nil {
			return nil, fmt.Errorf("group/postgres: scan active member: %w", err)
		}
		var mutedCopy *time.Time
		if mutedUntil != nil {
			t := mutedUntil.UTC()
			mutedCopy = &t
		}
		out = append(out, &outbound.GroupMemberRecord{
			UserID:     uint64(uid),
			Role:       model.GroupRole(role),
			MutedUntil: mutedCopy,
			JoinedAt:   joinedAt.UTC(),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("group/postgres: iterate active members: %w", err)
	}
	return out, nil
}

func (r *GroupMemberRepository) ListUserGroups(ctx context.Context, userID uint64) ([]*model.Group, error) {
	const query = `
		SELECT g.group_id, g.name, g.avatar, g.owner_id, g.member_count, g.max_members,
		       g.fanout_mode, g.mute_all, g.status, g.version, g.created_at, g.updated_at
		FROM groups g
		INNER JOIN group_members gm ON gm.group_id = g.group_id
		WHERE gm.user_id = $1 AND gm.status = $2 AND g.status = $3
		ORDER BY gm.joined_at DESC, g.group_id DESC
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	rows, err := exec.Query(ctx, query, int64(userID), int16(model.MemberStatusActive), int16(model.GroupStatusActive))
	if err != nil {
		return nil, fmt.Errorf("group/postgres: list user groups: %w", err)
	}
	defer rows.Close()

	out := make([]*model.Group, 0)
	for rows.Next() {
		g, err := scanGroupRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("group/postgres: iterate user groups: %w", err)
	}
	return out, nil
}
