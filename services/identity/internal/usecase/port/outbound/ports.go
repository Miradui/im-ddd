package outbound

import (
	"context"
	"time"

	"github.com/hxf/im-ddd/services/identity/internal/domain/model"
)

// UserProfileRecord is a lightweight read projection for CQRS queries.
type UserProfileRecord struct {
	UserID   uint64
	Username string
	Nickname string
	Avatar   string
	Bio      string
}

// UserRepository persists and loads UserAccount aggregates.
type UserRepository interface {
	Create(ctx context.Context, user *model.UserAccount) error
	FindByID(ctx context.Context, userID uint64) (*model.UserAccount, error)
	FindByUsername(ctx context.Context, username string) (*model.UserAccount, error)
	UpdateProfile(ctx context.Context, user *model.UserAccount) error
}

// UserQueryStore serves read-only profile lookups bypassing full aggregate hydration.
type UserQueryStore interface {
	GetProfilesByIDs(ctx context.Context, userIDs []uint64) ([]*UserProfileRecord, error)
	FindProfileByUsername(ctx context.Context, username string) (*UserProfileRecord, error)
}

// SessionRepository persists and queries DeviceSession aggregates.
type SessionRepository interface {
	Upsert(ctx context.Context, session *model.DeviceSession) error
	FindByRefreshTokenHash(ctx context.Context, hash string) (*model.DeviceSession, error)
	FindByUserPlatformDevice(ctx context.Context, userID uint64, platform model.Platform, deviceID string) (*model.DeviceSession, error)
	UpdateRefreshToken(ctx context.Context, session *model.DeviceSession) error
	Revoke(ctx context.Context, userID uint64, platform model.Platform, deviceID string, now time.Time) error
	UpdatePushToken(ctx context.Context, session *model.DeviceSession) error
}

// RevokedTokenStore tracks revoked access token JTIs until they expire.
type RevokedTokenStore interface {
	MarkRevoked(ctx context.Context, jti string, ttl time.Duration) error
}

// TokenService issues Ed25519 JWT access tokens and high-entropy refresh tokens.
type TokenService interface {
	IssueAccessToken(userID uint64, deviceID string, platform model.Platform, now time.Time) (token string, expiresAt time.Time, err error)
	GenerateRefreshToken() (raw string, hash string, err error)
	PublicKey() (algorithm string, pem string)
	AccessTokenTTL() time.Duration
	RefreshTokenTTL() time.Duration
}

// IDGenerator produces globally unique 64-bit numeric identifiers.
type IDGenerator interface {
	NextID() (uint64, error)
}

// TxManager coordinates database transactions via context propagation.
type TxManager interface {
	WithinTx(ctx context.Context, fn func(ctx context.Context) error) error
}
