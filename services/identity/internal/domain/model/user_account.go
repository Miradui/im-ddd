package model

import (
	"strings"
	"time"
	"unicode/utf8"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/identity/internal/domain/event"
)

// UserStatus represents the lifecycle state of a UserAccount.
type UserStatus int16

const (
	UserStatusActive   UserStatus = 1
	UserStatusDisabled UserStatus = 2
)

// PasswordVerifier abstracts password hash verification so domain aggregates stay decoupled.
type PasswordVerifier interface {
	Verify(hash, plaintext string) bool
}

// Profile is a value object carrying mutable user display metadata.
type Profile struct {
	Nickname string
	Avatar   string
	Bio      string
}

// Validate enforces field length constraints aligned with the im_identity schema.
func (p Profile) Validate() error {
	if utf8.RuneCountInString(p.Nickname) > 128 {
		return ErrInvalidProfile.WithMessage("nickname exceeds 128 characters")
	}
	if len(p.Avatar) > 512 {
		return ErrInvalidProfile.WithMessage("avatar URL exceeds 512 bytes")
	}
	if utf8.RuneCountInString(p.Bio) > 255 {
		return ErrInvalidProfile.WithMessage("bio exceeds 255 characters")
	}
	return nil
}

// ValidateUsername checks that username is 3..32 characters of [A-Za-z0-9_].
func ValidateUsername(username string) error {
	n := len(username)
	if n < 3 || n > 32 {
		return ErrInvalidUsername
	}
	for i := 0; i < n; i++ {
		c := username[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		if !isAlpha && !isDigit && c != '_' {
			return ErrInvalidUsername
		}
	}
	return nil
}

// ValidatePassword checks plaintext password length bounds (6..72 bytes for bcrypt compatibility).
func ValidatePassword(password string) error {
	if len(password) < 6 || len(password) > 72 {
		return ErrInvalidPassword
	}
	return nil
}

// UserAccount is the aggregate root managing identity credentials and profile state.
type UserAccount struct {
	ddd.AggregateRoot

	UserID       uint64
	Username     string
	Phone        *string
	PasswordHash string
	Profile      Profile
	Status       UserStatus
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// NewUserAccount constructs a new active UserAccount enforcing all creation invariants.
func NewUserAccount(
	eventID string,
	userID uint64,
	username string,
	passwordHash string,
	nickname string,
	now time.Time,
) (*UserAccount, error) {
	if userID == 0 {
		return nil, ddd.NewError("IDENTITY_INVALID_USER_ID", "user_id must be positive")
	}
	if err := ValidateUsername(username); err != nil {
		return nil, err
	}
	if strings.TrimSpace(passwordHash) == "" {
		return nil, ErrInvalidPassword.WithMessage("password hash must not be empty")
	}

	nick := strings.TrimSpace(nickname)
	if nick == "" {
		nick = username
	}
	profile := Profile{Nickname: nick}
	if err := profile.Validate(); err != nil {
		return nil, err
	}

	ts := now.UTC()
	u := &UserAccount{
		UserID:       userID,
		Username:     username,
		PasswordHash: passwordHash,
		Profile:      profile,
		Status:       UserStatusActive,
		CreatedAt:    ts,
		UpdatedAt:    ts,
	}
	if eventID != "" {
		u.RecordEvent(event.NewUserRegisteredEvent(eventID, userID, username, ts))
	}
	return u, nil
}

// ReconstructUserAccount rehydrates a UserAccount from persistence without recording domain events.
func ReconstructUserAccount(
	userID uint64,
	username string,
	phone *string,
	passwordHash string,
	profile Profile,
	status UserStatus,
	createdAt time.Time,
	updatedAt time.Time,
) *UserAccount {
	return &UserAccount{
		UserID:       userID,
		Username:     username,
		Phone:        phone,
		PasswordHash: passwordHash,
		Profile:      profile,
		Status:       status,
		CreatedAt:    createdAt.UTC(),
		UpdatedAt:    updatedAt.UTC(),
	}
}

// EnsureActive enforces that the account is not disabled.
func (u *UserAccount) EnsureActive() error {
	if u.Status != UserStatusActive {
		return ErrUserDisabled
	}
	return nil
}

// VerifyPassword validates account status and verifies plaintext against the stored hash.
func (u *UserAccount) VerifyPassword(plaintext string, verifier PasswordVerifier) error {
	if err := u.EnsureActive(); err != nil {
		return err
	}
	if verifier == nil || !verifier.Verify(u.PasswordHash, plaintext) {
		return ErrInvalidCredentials
	}
	return nil
}

// UpdateProfile validates and applies profile changes on an active user account.
func (u *UserAccount) UpdateProfile(nickname, avatar, bio string, now time.Time) error {
	if err := u.EnsureActive(); err != nil {
		return err
	}
	next := Profile{
		Nickname: strings.TrimSpace(nickname),
		Avatar:   strings.TrimSpace(avatar),
		Bio:      strings.TrimSpace(bio),
	}
	if next.Nickname == "" {
		next.Nickname = u.Profile.Nickname
	}
	if err := next.Validate(); err != nil {
		return err
	}
	u.Profile = next
	u.UpdatedAt = now.UTC()
	return nil
}

// Disable transitions the account into Disabled status.
func (u *UserAccount) Disable(now time.Time) {
	u.Status = UserStatusDisabled
	u.UpdatedAt = now.UTC()
}
