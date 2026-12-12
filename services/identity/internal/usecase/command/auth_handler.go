package command

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/identity/internal/domain/model"
	"github.com/hxf/im-ddd/services/identity/internal/domain/service"
	"github.com/hxf/im-ddd/services/identity/internal/usecase/port/inbound"
	"github.com/hxf/im-ddd/services/identity/internal/usecase/port/outbound"
)

// Handler implements inbound.IdentityCommandUseCase.
type Handler struct {
	users    outbound.UserRepository
	sessions outbound.SessionRepository
	revoked  outbound.RevokedTokenStore
	tokens   outbound.TokenService
	idGen    outbound.IDGenerator
	tx       outbound.TxManager
	hasher   service.PasswordHasher
	clock    ddd.Clock
}

var _ inbound.IdentityCommandUseCase = (*Handler)(nil)

// NewHandler constructs an Identity command usecase handler.
func NewHandler(
	users outbound.UserRepository,
	sessions outbound.SessionRepository,
	revoked outbound.RevokedTokenStore,
	tokens outbound.TokenService,
	idGen outbound.IDGenerator,
	tx outbound.TxManager,
	hasher service.PasswordHasher,
	clock ddd.Clock,
) *Handler {
	if clock == nil {
		clock = ddd.SystemClock{}
	}
	return &Handler{
		users:    users,
		sessions: sessions,
		revoked:  revoked,
		tokens:   tokens,
		idGen:    idGen,
		tx:       tx,
		hasher:   hasher,
		clock:    clock,
	}
}

// Register creates a new UserAccount with unique username and bcrypt-hashed password.
func (h *Handler) Register(ctx context.Context, cmd inbound.RegisterCommand) (*inbound.UserProfileDTO, error) {
	username := strings.TrimSpace(cmd.Username)
	if err := model.ValidateUsername(username); err != nil {
		return nil, err
	}
	if err := model.ValidatePassword(cmd.Password); err != nil {
		return nil, err
	}

	existing, err := h.users.FindByUsername(ctx, username)
	if err == nil && existing != nil {
		return nil, model.ErrUserAlreadyExists
	}
	if err != nil && !errors.Is(err, model.ErrUserNotFound) {
		return nil, fmt.Errorf("identity/register: check username: %w", err)
	}

	hash, err := h.hasher.Hash(cmd.Password)
	if err != nil {
		return nil, err
	}

	userID, err := h.idGen.NextID()
	if err != nil {
		return nil, fmt.Errorf("identity/register: generate user_id: %w", err)
	}

	account, err := model.NewUserAccount(uuid.NewString(), userID, username, hash, cmd.Nickname, h.clock.Now())
	if err != nil {
		return nil, err
	}

	if err := h.users.Create(ctx, account); err != nil {
		return nil, err
	}

	return toUserProfileDTO(account), nil
}

// Login authenticates credentials, issues Ed25519 access + refresh tokens, and upserts device_sessions.
func (h *Handler) Login(ctx context.Context, cmd inbound.LoginCommand) (*inbound.LoginResult, error) {
	username := strings.TrimSpace(cmd.Username)
	if username == "" || cmd.Password == "" {
		return nil, model.ErrInvalidCredentials
	}
	if !cmd.Platform.IsValid() {
		return nil, model.ErrInvalidPlatform
	}
	if err := model.ValidateDeviceID(cmd.DeviceID); err != nil {
		return nil, err
	}

	account, err := h.users.FindByUsername(ctx, username)
	if err != nil {
		if errors.Is(err, model.ErrUserNotFound) {
			return nil, model.ErrInvalidCredentials
		}
		return nil, fmt.Errorf("identity/login: find user: %w", err)
	}

	if err := account.VerifyPassword(cmd.Password, h.hasher); err != nil {
		return nil, err
	}

	now := h.clock.Now()
	accessToken, accessExp, err := h.tokens.IssueAccessToken(account.UserID, strings.TrimSpace(cmd.DeviceID), cmd.Platform, now)
	if err != nil {
		return nil, fmt.Errorf("identity/login: issue access token: %w", err)
	}

	rawRefresh, refreshHash, err := h.tokens.GenerateRefreshToken()
	if err != nil {
		return nil, fmt.Errorf("identity/login: generate refresh token: %w", err)
	}

	refreshExp := now.Add(h.tokens.RefreshTokenTTL())
	session, err := model.NewDeviceSession(
		uuid.NewString(),
		account.UserID,
		cmd.Platform,
		cmd.DeviceID,
		refreshHash,
		refreshExp,
		now,
	)
	if err != nil {
		return nil, err
	}

	if err := h.sessions.Upsert(ctx, session); err != nil {
		return nil, fmt.Errorf("identity/login: upsert session: %w", err)
	}

	return &inbound.LoginResult{
		Profile:         toUserProfileDTO(account),
		AccessToken:     accessToken,
		RefreshToken:    rawRefresh,
		AccessExpiresAt: accessExp,
	}, nil
}

// RefreshToken validates an active unexpired session and rotates both access and refresh tokens.
func (h *Handler) RefreshToken(ctx context.Context, cmd inbound.RefreshTokenCommand) (*inbound.RefreshTokenResult, error) {
	rawToken := strings.TrimSpace(cmd.RefreshToken)
	if rawToken == "" {
		return nil, model.ErrInvalidRefreshToken
	}

	presentedHash := model.HashRefreshToken(rawToken)
	now := h.clock.Now()

	var result *inbound.RefreshTokenResult
	run := func(txCtx context.Context) error {
		session, err := h.sessions.FindByRefreshTokenHash(txCtx, presentedHash)
		if err != nil {
			if errors.Is(err, model.ErrSessionNotFound) {
				return model.ErrInvalidRefreshToken
			}
			return fmt.Errorf("identity/refresh: find session: %w", err)
		}

		if err := session.ValidateForRefresh(presentedHash, cmd.DeviceID, cmd.Platform, now); err != nil {
			return err
		}

		account, err := h.users.FindByID(txCtx, session.UserID)
		if err != nil {
			return err
		}
		if err := account.EnsureActive(); err != nil {
			return err
		}

		accessToken, accessExp, err := h.tokens.IssueAccessToken(session.UserID, session.DeviceID, session.Platform, now)
		if err != nil {
			return fmt.Errorf("identity/refresh: issue access token: %w", err)
		}

		newRawRefresh, newRefreshHash, err := h.tokens.GenerateRefreshToken()
		if err != nil {
			return fmt.Errorf("identity/refresh: generate refresh token: %w", err)
		}

		if err := session.RotateRefreshToken(newRefreshHash, now.Add(h.tokens.RefreshTokenTTL()), now); err != nil {
			return err
		}

		if err := h.sessions.UpdateRefreshToken(txCtx, session); err != nil {
			return fmt.Errorf("identity/refresh: update session: %w", err)
		}

		result = &inbound.RefreshTokenResult{
			AccessToken:     accessToken,
			RefreshToken:    newRawRefresh,
			AccessExpiresAt: accessExp,
		}
		return nil
	}

	if h.tx != nil {
		if err := h.tx.WithinTx(ctx, run); err != nil {
			return nil, err
		}
	} else {
		if err := run(ctx); err != nil {
			return nil, err
		}
	}
	return result, nil
}

// Logout revokes the device session and records the access token JTI in the revocation store.
func (h *Handler) Logout(ctx context.Context, cmd inbound.LogoutCommand) error {
	if cmd.UserID == 0 {
		return ddd.NewError("IDENTITY_INVALID_USER_ID", "user_id must be positive")
	}
	if !cmd.Platform.IsValid() {
		return model.ErrInvalidPlatform
	}
	if err := model.ValidateDeviceID(cmd.DeviceID); err != nil {
		return err
	}

	if err := h.sessions.Revoke(ctx, cmd.UserID, cmd.Platform, strings.TrimSpace(cmd.DeviceID), h.clock.Now()); err != nil {
		return fmt.Errorf("identity/logout: revoke session: %w", err)
	}

	if jti := strings.TrimSpace(cmd.JTI); jti != "" && h.revoked != nil {
		if err := h.revoked.MarkRevoked(ctx, jti, h.tokens.AccessTokenTTL()); err != nil {
			return fmt.Errorf("identity/logout: mark jti revoked: %w", err)
		}
	}
	return nil
}

// UpdateProfile updates nickname, avatar, and bio on an active user account.
func (h *Handler) UpdateProfile(ctx context.Context, cmd inbound.UpdateProfileCommand) (*inbound.UserProfileDTO, error) {
	if cmd.UserID == 0 {
		return nil, ddd.NewError("IDENTITY_INVALID_USER_ID", "user_id must be positive")
	}

	account, err := h.users.FindByID(ctx, cmd.UserID)
	if err != nil {
		return nil, err
	}

	if err := account.UpdateProfile(cmd.Nickname, cmd.Avatar, cmd.Bio, h.clock.Now()); err != nil {
		return nil, err
	}

	if err := h.users.UpdateProfile(ctx, account); err != nil {
		return nil, fmt.Errorf("identity/update_profile: save: %w", err)
	}

	return toUserProfileDTO(account), nil
}

// RegisterPushToken updates the push notification token on the user's device session.
func (h *Handler) RegisterPushToken(ctx context.Context, cmd inbound.RegisterPushTokenCommand) error {
	if cmd.UserID == 0 {
		return ddd.NewError("IDENTITY_INVALID_USER_ID", "user_id must be positive")
	}
	if !cmd.Platform.IsValid() {
		return model.ErrInvalidPlatform
	}
	if err := model.ValidateDeviceID(cmd.DeviceID); err != nil {
		return err
	}

	session, err := h.sessions.FindByUserPlatformDevice(ctx, cmd.UserID, cmd.Platform, strings.TrimSpace(cmd.DeviceID))
	if err != nil {
		return err
	}

	if err := session.UpdatePushToken(cmd.PushToken, h.clock.Now()); err != nil {
		return err
	}

	if err := h.sessions.UpdatePushToken(ctx, session); err != nil {
		return fmt.Errorf("identity/register_push_token: save: %w", err)
	}
	return nil
}

func toUserProfileDTO(u *model.UserAccount) *inbound.UserProfileDTO {
	if u == nil {
		return nil
	}
	return &inbound.UserProfileDTO{
		UserID:   u.UserID,
		Username: u.Username,
		Nickname: u.Profile.Nickname,
		Avatar:   u.Profile.Avatar,
		Bio:      u.Profile.Bio,
	}
}
