package inbound

import (
	"context"
	"time"

	"github.com/hxf/im-ddd/services/identity/internal/domain/model"
)

// UserProfileDTO represents a user's public profile returned across usecase boundaries.
type UserProfileDTO struct {
	UserID   uint64
	Username string
	Nickname string
	Avatar   string
	Bio      string
}

// RegisterCommand carries inputs for registering a new user account.
type RegisterCommand struct {
	Username string
	Password string
	Nickname string
}

// LoginCommand carries credentials and device context for user authentication.
type LoginCommand struct {
	Username string
	Password string
	DeviceID string
	Platform model.Platform
}

// LoginResult returns the authenticated user profile and issued token pair.
type LoginResult struct {
	Profile         *UserProfileDTO
	AccessToken     string
	RefreshToken    string
	AccessExpiresAt time.Time
}

// RefreshTokenCommand carries a refresh token and device context for token rotation.
type RefreshTokenCommand struct {
	RefreshToken string
	DeviceID     string
	Platform     model.Platform
}

// RefreshTokenResult returns a newly rotated access/refresh token pair.
type RefreshTokenResult struct {
	AccessToken     string
	RefreshToken    string
	AccessExpiresAt time.Time
}

// LogoutCommand identifies the device session and optional JWT ID to revoke.
type LogoutCommand struct {
	UserID   uint64
	DeviceID string
	Platform model.Platform
	JTI      string
}

// UpdateProfileCommand updates mutable profile attributes for a user.
type UpdateProfileCommand struct {
	UserID   uint64
	Nickname string
	Avatar   string
	Bio      string
}

// RegisterPushTokenCommand binds a push notification token to a user device session.
type RegisterPushTokenCommand struct {
	UserID    uint64
	DeviceID  string
	Platform  model.Platform
	PushToken string
}

// IdentityCommandUseCase defines all write-side entry points for the Identity bounded context.
type IdentityCommandUseCase interface {
	Register(ctx context.Context, cmd RegisterCommand) (*UserProfileDTO, error)
	Login(ctx context.Context, cmd LoginCommand) (*LoginResult, error)
	RefreshToken(ctx context.Context, cmd RefreshTokenCommand) (*RefreshTokenResult, error)
	Logout(ctx context.Context, cmd LogoutCommand) error
	UpdateProfile(ctx context.Context, cmd UpdateProfileCommand) (*UserProfileDTO, error)
	RegisterPushToken(ctx context.Context, cmd RegisterPushTokenCommand) error
}

// PublicKeyDTO exposes the JWT signing algorithm and PKIX PEM public key.
type PublicKeyDTO struct {
	Algorithm string
	PEM       string
}

// IdentityQueryUseCase defines all CQRS read-side entry points for the Identity bounded context.
type IdentityQueryUseCase interface {
	GetUsersProfile(ctx context.Context, userIDs []uint64) ([]*UserProfileDTO, error)
	FindUserByUsername(ctx context.Context, username string) (*UserProfileDTO, error)
	GetPublicKey(ctx context.Context) (*PublicKeyDTO, error)
}
