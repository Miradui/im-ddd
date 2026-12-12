package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	pgstorage "github.com/hxf/im-ddd/pkg/storage/postgres"
	"github.com/hxf/im-ddd/services/identity/internal/domain/model"
	"github.com/hxf/im-ddd/services/identity/internal/usecase/port/outbound"
)

// SessionRepository implements outbound.SessionRepository on PostgreSQL.
type SessionRepository struct {
	pool *pgxpool.Pool
}

var _ outbound.SessionRepository = (*SessionRepository)(nil)

// NewSessionRepository creates a PostgreSQL-backed SessionRepository.
func NewSessionRepository(pool *pgxpool.Pool) *SessionRepository {
	return &SessionRepository{pool: pool}
}

func (r *SessionRepository) Upsert(ctx context.Context, session *model.DeviceSession) error {
	const query = `
		INSERT INTO device_sessions (
			session_id, user_id, platform, device_id, refresh_token_hash, push_token, revoked, expires_at, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (user_id, platform, device_id) DO UPDATE SET
			session_id         = EXCLUDED.session_id,
			refresh_token_hash = EXCLUDED.refresh_token_hash,
			revoked            = FALSE,
			expires_at         = EXCLUDED.expires_at,
			updated_at         = EXCLUDED.updated_at
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	_, err := exec.Exec(ctx, query,
		session.SessionID,
		int64(session.UserID),
		int16(session.Platform),
		session.DeviceID,
		session.RefreshTokenHash,
		session.PushToken,
		session.Revoked,
		session.ExpiresAt.UTC(),
		session.CreatedAt.UTC(),
		session.UpdatedAt.UTC(),
	)
	if err != nil {
		return fmt.Errorf("identity/postgres: upsert session: %w", err)
	}
	return nil
}

func (r *SessionRepository) FindByRefreshTokenHash(ctx context.Context, hash string) (*model.DeviceSession, error) {
	const query = `
		SELECT session_id, user_id, platform, device_id, refresh_token_hash, push_token, revoked, expires_at, created_at, updated_at
		FROM device_sessions
		WHERE refresh_token_hash = $1
		FOR UPDATE
	`
	return r.scanSession(pgstorage.ExecutorFromContext(ctx, r.pool).QueryRow(ctx, query, hash))
}

func (r *SessionRepository) FindByUserPlatformDevice(ctx context.Context, userID uint64, platform model.Platform, deviceID string) (*model.DeviceSession, error) {
	const query = `
		SELECT session_id, user_id, platform, device_id, refresh_token_hash, push_token, revoked, expires_at, created_at, updated_at
		FROM device_sessions
		WHERE user_id = $1 AND platform = $2 AND device_id = $3
	`
	return r.scanSession(pgstorage.ExecutorFromContext(ctx, r.pool).QueryRow(ctx, query, int64(userID), int16(platform), deviceID))
}

func (r *SessionRepository) UpdateRefreshToken(ctx context.Context, session *model.DeviceSession) error {
	const query = `
		UPDATE device_sessions
		SET refresh_token_hash = $1, expires_at = $2, updated_at = $3
		WHERE session_id = $4
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	tag, err := exec.Exec(ctx, query,
		session.RefreshTokenHash,
		session.ExpiresAt.UTC(),
		session.UpdatedAt.UTC(),
		session.SessionID,
	)
	if err != nil {
		return fmt.Errorf("identity/postgres: update refresh token: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return model.ErrSessionNotFound
	}
	return nil
}

func (r *SessionRepository) Revoke(ctx context.Context, userID uint64, platform model.Platform, deviceID string, now time.Time) error {
	const query = `
		UPDATE device_sessions
		SET revoked = TRUE, updated_at = $1
		WHERE user_id = $2 AND platform = $3 AND device_id = $4
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	if _, err := exec.Exec(ctx, query, now.UTC(), int64(userID), int16(platform), deviceID); err != nil {
		return fmt.Errorf("identity/postgres: revoke session: %w", err)
	}
	return nil
}

func (r *SessionRepository) UpdatePushToken(ctx context.Context, session *model.DeviceSession) error {
	const query = `
		UPDATE device_sessions
		SET push_token = $1, updated_at = $2
		WHERE session_id = $3
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	tag, err := exec.Exec(ctx, query, session.PushToken, session.UpdatedAt.UTC(), session.SessionID)
	if err != nil {
		return fmt.Errorf("identity/postgres: update push token: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return model.ErrSessionNotFound
	}
	return nil
}

func (r *SessionRepository) scanSession(row pgx.Row) (*model.DeviceSession, error) {
	var (
		sessionID        string
		userID           int64
		platform         int16
		deviceID         string
		refreshTokenHash string
		pushToken        string
		revoked          bool
		expiresAt        *time.Time
		createdAt        time.Time
		updatedAt        time.Time
	)
	if err := row.Scan(
		&sessionID,
		&userID,
		&platform,
		&deviceID,
		&refreshTokenHash,
		&pushToken,
		&revoked,
		&expiresAt,
		&createdAt,
		&updatedAt,
	); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, model.ErrSessionNotFound
		}
		return nil, fmt.Errorf("identity/postgres: scan session: %w", err)
	}
	var exp time.Time
	if expiresAt != nil {
		exp = *expiresAt
	}
	return model.ReconstructDeviceSession(
		sessionID,
		uint64(userID),
		model.Platform(platform),
		deviceID,
		refreshTokenHash,
		pushToken,
		revoked,
		exp,
		createdAt,
		updatedAt,
	), nil
}
