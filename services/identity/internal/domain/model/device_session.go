package model

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"strings"
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
)

// Platform represents the client device platform aligned with im.common.v1.Platform.
type Platform int16

const (
	PlatformUnspecified Platform = 0
	PlatformWeb         Platform = 1
	PlatformIOS         Platform = 2
	PlatformAndroid     Platform = 3
	PlatformDesktop     Platform = 4
)

// IsValid reports whether p is a supported client platform.
func (p Platform) IsValid() bool {
	return p >= PlatformWeb && p <= PlatformDesktop
}

// String returns the canonical lowercase platform identifier used in JWT claims.
func (p Platform) String() string {
	switch p {
	case PlatformWeb:
		return "web"
	case PlatformIOS:
		return "ios"
	case PlatformAndroid:
		return "android"
	case PlatformDesktop:
		return "desktop"
	default:
		return "unknown"
	}
}

// HashRefreshToken computes the canonical hex-encoded SHA-256 digest of a raw refresh token.
func HashRefreshToken(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

// ValidateDeviceID ensures deviceID is non-empty and within schema bounds.
func ValidateDeviceID(deviceID string) error {
	trimmed := strings.TrimSpace(deviceID)
	if trimmed == "" || len(trimmed) > 128 {
		return ErrInvalidDeviceID
	}
	return nil
}

// DeviceSession is the aggregate root representing a user's authenticated device session.
type DeviceSession struct {
	ddd.AggregateRoot

	SessionID        string
	UserID           uint64
	Platform         Platform
	DeviceID         string
	RefreshTokenHash string
	PushToken        string
	Revoked          bool
	ExpiresAt        time.Time
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

// NewDeviceSession constructs a new active DeviceSession enforcing creation invariants.
func NewDeviceSession(
	sessionID string,
	userID uint64,
	platform Platform,
	deviceID string,
	refreshTokenHash string,
	expiresAt time.Time,
	now time.Time,
) (*DeviceSession, error) {
	if strings.TrimSpace(sessionID) == "" || len(sessionID) > 64 {
		return nil, ddd.NewError("IDENTITY_INVALID_SESSION_ID", "session_id must be 1..64 characters")
	}
	if userID == 0 {
		return nil, ddd.NewError("IDENTITY_INVALID_USER_ID", "user_id must be positive")
	}
	if !platform.IsValid() {
		return nil, ErrInvalidPlatform
	}
	if err := ValidateDeviceID(deviceID); err != nil {
		return nil, err
	}
	if strings.TrimSpace(refreshTokenHash) == "" {
		return nil, ErrInvalidRefreshToken
	}

	ts := now.UTC()
	exp := expiresAt.UTC()
	if !exp.After(ts) {
		return nil, ErrSessionExpired
	}

	return &DeviceSession{
		SessionID:        sessionID,
		UserID:           userID,
		Platform:         platform,
		DeviceID:         strings.TrimSpace(deviceID),
		RefreshTokenHash: refreshTokenHash,
		Revoked:          false,
		ExpiresAt:        exp,
		CreatedAt:        ts,
		UpdatedAt:        ts,
	}, nil
}

// ReconstructDeviceSession rehydrates a DeviceSession from persistence.
func ReconstructDeviceSession(
	sessionID string,
	userID uint64,
	platform Platform,
	deviceID string,
	refreshTokenHash string,
	pushToken string,
	revoked bool,
	expiresAt time.Time,
	createdAt time.Time,
	updatedAt time.Time,
) *DeviceSession {
	return &DeviceSession{
		SessionID:        sessionID,
		UserID:           userID,
		Platform:         platform,
		DeviceID:         deviceID,
		RefreshTokenHash: refreshTokenHash,
		PushToken:        pushToken,
		Revoked:          revoked,
		ExpiresAt:        expiresAt.UTC(),
		CreatedAt:        createdAt.UTC(),
		UpdatedAt:        updatedAt.UTC(),
	}
}

// ValidateForRefresh enforces that the session is active, unexpired, and matches the presented token hash.
func (s *DeviceSession) ValidateForRefresh(presentedHash string, deviceID string, platform Platform, now time.Time) error {
	if s.Revoked {
		return ErrSessionRevoked
	}
	if !s.ExpiresAt.After(now.UTC()) {
		return ErrSessionExpired
	}
	if subtle.ConstantTimeCompare([]byte(s.RefreshTokenHash), []byte(presentedHash)) != 1 {
		return ErrInvalidRefreshToken
	}
	if deviceID != "" && strings.TrimSpace(deviceID) != s.DeviceID {
		return ErrInvalidRefreshToken
	}
	if platform != PlatformUnspecified && platform != s.Platform {
		return ErrInvalidRefreshToken
	}
	return nil
}

// RotateRefreshToken replaces the refresh token hash and extends expiration.
func (s *DeviceSession) RotateRefreshToken(newHash string, newExpiresAt time.Time, now time.Time) error {
	if s.Revoked {
		return ErrSessionRevoked
	}
	if strings.TrimSpace(newHash) == "" {
		return ErrInvalidRefreshToken
	}
	ts := now.UTC()
	exp := newExpiresAt.UTC()
	if !exp.After(ts) {
		return ErrSessionExpired
	}
	s.RefreshTokenHash = newHash
	s.ExpiresAt = exp
	s.UpdatedAt = ts
	return nil
}

// Revoke marks the device session as revoked.
func (s *DeviceSession) Revoke(now time.Time) {
	if s.Revoked {
		return
	}
	s.Revoked = true
	s.UpdatedAt = now.UTC()
}

// UpdatePushToken updates the device push notification token.
func (s *DeviceSession) UpdatePushToken(pushToken string, now time.Time) error {
	if s.Revoked {
		return ErrSessionRevoked
	}
	if len(pushToken) > 255 {
		return ErrInvalidPushToken
	}
	s.PushToken = pushToken
	s.UpdatedAt = now.UTC()
	return nil
}
