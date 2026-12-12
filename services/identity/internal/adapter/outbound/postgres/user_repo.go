package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	pgstorage "github.com/hxf/im-ddd/pkg/storage/postgres"
	"github.com/hxf/im-ddd/services/identity/internal/domain/model"
	"github.com/hxf/im-ddd/services/identity/internal/usecase/port/outbound"
)

const pgUniqueViolationCode = "23505"

// UserRepository implements outbound.UserRepository and outbound.UserQueryStore on PostgreSQL.
type UserRepository struct {
	pool *pgxpool.Pool
}

var (
	_ outbound.UserRepository = (*UserRepository)(nil)
	_ outbound.UserQueryStore = (*UserRepository)(nil)
)

// NewUserRepository creates a PostgreSQL-backed UserRepository.
func NewUserRepository(pool *pgxpool.Pool) *UserRepository {
	return &UserRepository{pool: pool}
}

func (r *UserRepository) Create(ctx context.Context, user *model.UserAccount) error {
	const query = `
		INSERT INTO users (user_id, username, phone, password_hash, nickname, avatar, bio, status, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	_, err := exec.Exec(ctx, query,
		int64(user.UserID),
		user.Username,
		user.Phone,
		user.PasswordHash,
		user.Profile.Nickname,
		user.Profile.Avatar,
		user.Profile.Bio,
		int16(user.Status),
		user.CreatedAt.UTC(),
		user.UpdatedAt.UTC(),
	)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == pgUniqueViolationCode {
			return model.ErrUserAlreadyExists
		}
		return fmt.Errorf("identity/postgres: create user: %w", err)
	}
	return nil
}

func (r *UserRepository) FindByID(ctx context.Context, userID uint64) (*model.UserAccount, error) {
	const query = `
		SELECT user_id, username, phone, password_hash, nickname, avatar, bio, status, created_at, updated_at
		FROM users
		WHERE user_id = $1
	`
	return r.scanUserAccount(pgstorage.ExecutorFromContext(ctx, r.pool).QueryRow(ctx, query, int64(userID)))
}

func (r *UserRepository) FindByUsername(ctx context.Context, username string) (*model.UserAccount, error) {
	const query = `
		SELECT user_id, username, phone, password_hash, nickname, avatar, bio, status, created_at, updated_at
		FROM users
		WHERE username = $1
	`
	return r.scanUserAccount(pgstorage.ExecutorFromContext(ctx, r.pool).QueryRow(ctx, query, username))
}

func (r *UserRepository) UpdateProfile(ctx context.Context, user *model.UserAccount) error {
	const query = `
		UPDATE users
		SET nickname = $1, avatar = $2, bio = $3, updated_at = $4
		WHERE user_id = $5
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	tag, err := exec.Exec(ctx, query,
		user.Profile.Nickname,
		user.Profile.Avatar,
		user.Profile.Bio,
		user.UpdatedAt.UTC(),
		int64(user.UserID),
	)
	if err != nil {
		return fmt.Errorf("identity/postgres: update profile: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return model.ErrUserNotFound
	}
	return nil
}

func (r *UserRepository) GetProfilesByIDs(ctx context.Context, userIDs []uint64) ([]*outbound.UserProfileRecord, error) {
	if len(userIDs) == 0 {
		return []*outbound.UserProfileRecord{}, nil
	}
	ids := make([]int64, len(userIDs))
	for i, id := range userIDs {
		ids[i] = int64(id)
	}

	const query = `
		SELECT user_id, username, nickname, avatar, bio
		FROM users
		WHERE user_id = ANY($1)
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	rows, err := exec.Query(ctx, query, ids)
	if err != nil {
		return nil, fmt.Errorf("identity/postgres: get profiles by ids: %w", err)
	}
	defer rows.Close()

	records := make([]*outbound.UserProfileRecord, 0, len(userIDs))
	for rows.Next() {
		var (
			uid int64
			rec outbound.UserProfileRecord
		)
		if err := rows.Scan(&uid, &rec.Username, &rec.Nickname, &rec.Avatar, &rec.Bio); err != nil {
			return nil, fmt.Errorf("identity/postgres: scan profile: %w", err)
		}
		rec.UserID = uint64(uid)
		records = append(records, &rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("identity/postgres: iterate profiles: %w", err)
	}
	return records, nil
}

func (r *UserRepository) FindProfileByUsername(ctx context.Context, username string) (*outbound.UserProfileRecord, error) {
	const query = `
		SELECT user_id, username, nickname, avatar, bio
		FROM users
		WHERE username = $1
	`
	var (
		uid int64
		rec outbound.UserProfileRecord
	)
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	err := exec.QueryRow(ctx, query, username).Scan(&uid, &rec.Username, &rec.Nickname, &rec.Avatar, &rec.Bio)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, model.ErrUserNotFound
		}
		return nil, fmt.Errorf("identity/postgres: find profile by username: %w", err)
	}
	rec.UserID = uint64(uid)
	return &rec, nil
}

func (r *UserRepository) scanUserAccount(row pgx.Row) (*model.UserAccount, error) {
	var (
		uid          int64
		username     string
		phone        *string
		passwordHash string
		nickname     string
		avatar       string
		bio          string
		status       int16
		createdAt    time.Time
		updatedAt    time.Time
	)
	if err := row.Scan(
		&uid,
		&username,
		&phone,
		&passwordHash,
		&nickname,
		&avatar,
		&bio,
		&status,
		&createdAt,
		&updatedAt,
	); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, model.ErrUserNotFound
		}
		return nil, fmt.Errorf("identity/postgres: scan user: %w", err)
	}
	return model.ReconstructUserAccount(
		uint64(uid),
		username,
		phone,
		passwordHash,
		model.Profile{
			Nickname: nickname,
			Avatar:   avatar,
			Bio:      bio,
		},
		model.UserStatus(status),
		createdAt,
		updatedAt,
	), nil
}
