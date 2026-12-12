package model_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hxf/im-ddd/services/identity/internal/domain/model"
	"github.com/hxf/im-ddd/services/identity/internal/domain/service"
)

func TestValidateUsername(t *testing.T) {
	valid := []string{"abc", "user_01", "Alice_2026", strings.Repeat("a", 32)}
	for _, u := range valid {
		if err := model.ValidateUsername(u); err != nil {
			t.Errorf("expected valid username %q, got error: %v", u, err)
		}
	}

	invalid := []string{"", "ab", strings.Repeat("a", 33), "alice-bob", "alice.bob", "user name", "中文用户"}
	for _, u := range invalid {
		if err := model.ValidateUsername(u); !errors.Is(err, model.ErrInvalidUsername) {
			t.Errorf("expected ErrInvalidUsername for %q, got: %v", u, err)
		}
	}
}

func TestUserAccountInvariantsAndBcrypt(t *testing.T) {
	now := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	hasher := service.NewBcryptPasswordHasher(4) // fast cost for unit tests

	hash, err := hasher.Hash("secret123")
	if err != nil {
		t.Fatalf("hash password failed: %v", err)
	}

	user, err := model.NewUserAccount("evt-1", 10001, "alice_01", hash, "", now)
	if err != nil {
		t.Fatalf("NewUserAccount failed: %v", err)
	}
	if user.Profile.Nickname != "alice_01" {
		t.Fatalf("expected default nickname to equal username, got %q", user.Profile.Nickname)
	}
	if user.Status != model.UserStatusActive {
		t.Fatalf("expected Active status, got %v", user.Status)
	}
	if events := user.PullEvents(); len(events) != 1 {
		t.Fatalf("expected 1 UserRegisteredEvent, got %d", len(events))
	}

	// Password verification
	if err := user.VerifyPassword("secret123", hasher); err != nil {
		t.Fatalf("expected valid password to pass, got %v", err)
	}
	if err := user.VerifyPassword("wrongpass", hasher); !errors.Is(err, model.ErrInvalidCredentials) {
		t.Fatalf("expected ErrInvalidCredentials, got %v", err)
	}

	// Profile update
	if err := user.UpdateProfile("Alice", "https://cdn.example.com/a.png", "hello", now.Add(time.Minute)); err != nil {
		t.Fatalf("UpdateProfile failed: %v", err)
	}
	if user.Profile.Nickname != "Alice" || user.Profile.Avatar != "https://cdn.example.com/a.png" || user.Profile.Bio != "hello" {
		t.Fatalf("unexpected profile: %+v", user.Profile)
	}

	// Profile bio overflow rejected
	if err := user.UpdateProfile("Alice", "", strings.Repeat("x", 256), now.Add(2*time.Minute)); !errors.Is(err, model.ErrInvalidProfile) {
		t.Fatalf("expected ErrInvalidProfile for overlong bio, got %v", err)
	}

	// Disabled account cannot verify password or update profile
	user.Disable(now.Add(3 * time.Minute))
	if err := user.VerifyPassword("secret123", hasher); !errors.Is(err, model.ErrUserDisabled) {
		t.Fatalf("expected ErrUserDisabled on VerifyPassword, got %v", err)
	}
	if err := user.UpdateProfile("Bob", "", "", now.Add(4*time.Minute)); !errors.Is(err, model.ErrUserDisabled) {
		t.Fatalf("expected ErrUserDisabled on UpdateProfile, got %v", err)
	}
}

func TestDeviceSessionInvariants(t *testing.T) {
	now := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	rawToken := "high-entropy-refresh-token-value"
	tokenHash := model.HashRefreshToken(rawToken)

	// Invalid platform rejected
	if _, err := model.NewDeviceSession("sess-1", 10001, model.PlatformUnspecified, "dev-1", tokenHash, now.Add(time.Hour), now); !errors.Is(err, model.ErrInvalidPlatform) {
		t.Fatalf("expected ErrInvalidPlatform, got %v", err)
	}

	// Expired session rejected at creation
	if _, err := model.NewDeviceSession("sess-1", 10001, model.PlatformWeb, "dev-1", tokenHash, now.Add(-time.Second), now); !errors.Is(err, model.ErrSessionExpired) {
		t.Fatalf("expected ErrSessionExpired, got %v", err)
	}

	sess, err := model.NewDeviceSession("sess-1", 10001, model.PlatformWeb, "dev-1", tokenHash, now.Add(7*24*time.Hour), now)
	if err != nil {
		t.Fatalf("NewDeviceSession failed: %v", err)
	}

	// Valid refresh check
	if err := sess.ValidateForRefresh(tokenHash, "dev-1", model.PlatformWeb, now.Add(time.Hour)); err != nil {
		t.Fatalf("expected ValidateForRefresh to succeed, got %v", err)
	}

	// Wrong token hash rejected
	if err := sess.ValidateForRefresh(model.HashRefreshToken("wrong"), "dev-1", model.PlatformWeb, now.Add(time.Hour)); !errors.Is(err, model.ErrInvalidRefreshToken) {
		t.Fatalf("expected ErrInvalidRefreshToken, got %v", err)
	}

	// Mismatched device rejected
	if err := sess.ValidateForRefresh(tokenHash, "dev-other", model.PlatformWeb, now.Add(time.Hour)); !errors.Is(err, model.ErrInvalidRefreshToken) {
		t.Fatalf("expected ErrInvalidRefreshToken for mismatched device, got %v", err)
	}

	// Expired at refresh time rejected
	if err := sess.ValidateForRefresh(tokenHash, "dev-1", model.PlatformWeb, now.Add(8*24*time.Hour)); !errors.Is(err, model.ErrSessionExpired) {
		t.Fatalf("expected ErrSessionExpired, got %v", err)
	}

	// Token rotation updates hash & expiry
	newHash := model.HashRefreshToken("rotated-refresh-token")
	if err := sess.RotateRefreshToken(newHash, now.Add(14*24*time.Hour), now.Add(time.Hour)); err != nil {
		t.Fatalf("RotateRefreshToken failed: %v", err)
	}
	if err := sess.ValidateForRefresh(tokenHash, "dev-1", model.PlatformWeb, now.Add(2*time.Hour)); !errors.Is(err, model.ErrInvalidRefreshToken) {
		t.Fatalf("old token should fail after rotation, got %v", err)
	}
	if err := sess.ValidateForRefresh(newHash, "dev-1", model.PlatformWeb, now.Add(2*time.Hour)); err != nil {
		t.Fatalf("new token should pass after rotation, got %v", err)
	}

	// Push token update
	if err := sess.UpdatePushToken("fcm-token-xyz", now.Add(3*time.Hour)); err != nil {
		t.Fatalf("UpdatePushToken failed: %v", err)
	}
	if sess.PushToken != "fcm-token-xyz" {
		t.Fatalf("unexpected push token %q", sess.PushToken)
	}

	// Revoke blocks refresh and push token updates
	sess.Revoke(now.Add(4 * time.Hour))
	if err := sess.ValidateForRefresh(newHash, "dev-1", model.PlatformWeb, now.Add(5*time.Hour)); !errors.Is(err, model.ErrSessionRevoked) {
		t.Fatalf("expected ErrSessionRevoked, got %v", err)
	}
	if err := sess.UpdatePushToken("another", now.Add(5*time.Hour)); !errors.Is(err, model.ErrSessionRevoked) {
		t.Fatalf("expected ErrSessionRevoked on UpdatePushToken, got %v", err)
	}
}
