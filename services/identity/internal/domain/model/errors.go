package model

import "github.com/hxf/im-ddd/pkg/ddd"

var (
	ErrInvalidUsername     = ddd.NewError("IDENTITY_INVALID_USERNAME", "username must be 3-32 alphanumeric or underscore characters")
	ErrInvalidPassword     = ddd.NewError("IDENTITY_INVALID_PASSWORD", "password must be between 6 and 72 bytes")
	ErrInvalidProfile      = ddd.NewError("IDENTITY_INVALID_PROFILE", "invalid user profile fields")
	ErrInvalidPlatform     = ddd.NewError("IDENTITY_INVALID_PLATFORM", "invalid client platform")
	ErrInvalidDeviceID     = ddd.NewError("IDENTITY_INVALID_DEVICE_ID", "device_id must be non-empty and at most 128 characters")
	ErrInvalidPushToken    = ddd.NewError("IDENTITY_INVALID_PUSH_TOKEN", "push_token exceeds maximum length")
	ErrUserAlreadyExists   = ddd.NewError("IDENTITY_USER_ALREADY_EXISTS", "username already exists")
	ErrUserNotFound        = ddd.NewError("IDENTITY_USER_NOT_FOUND", "user not found")
	ErrInvalidCredentials  = ddd.NewError("IDENTITY_INVALID_CREDENTIALS", "invalid username or password")
	ErrUserDisabled        = ddd.NewError("IDENTITY_USER_DISABLED", "user account is disabled")
	ErrSessionNotFound     = ddd.NewError("IDENTITY_SESSION_NOT_FOUND", "device session not found")
	ErrSessionRevoked      = ddd.NewError("IDENTITY_SESSION_REVOKED", "device session has been revoked")
	ErrSessionExpired      = ddd.NewError("IDENTITY_SESSION_EXPIRED", "device session has expired")
	ErrInvalidRefreshToken = ddd.NewError("IDENTITY_INVALID_REFRESH_TOKEN", "invalid refresh token")
)
