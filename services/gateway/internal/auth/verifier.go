package auth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	goredis "github.com/redis/go-redis/v9"

	identityv1 "github.com/hxf/im-ddd/api/gen/go/identity/v1"
	"github.com/hxf/im-ddd/pkg/auth/jwt"
)

var (
	// ErrTokenRevoked indicates the JWT jti was found in the Redis revocation list.
	ErrTokenRevoked = errors.New("auth: token revoked")
	// ErrVerifierUnavailable indicates the Ed25519 public key has not been loaded yet.
	ErrVerifierUnavailable = errors.New("auth: jwt verifier not initialized")
)

// TokenValidator verifies an access token and checks revocation status.
type TokenValidator interface {
	VerifyAccessToken(ctx context.Context, token string) (*jwt.Claims, error)
}

// KeyManager manages an offline Ed25519 JWT verifier backed by identity-svc GetPublicKey
// and Redis revocation checks (im:jwt:revoked:{jti}).
type KeyManager struct {
	identity identityv1.IdentityServiceClient
	rdb      goredis.UniversalClient
	logger   *slog.Logger

	mu          sync.RWMutex
	verifier    *jwt.Verifier
	lastRefresh time.Time
}

// NewKeyManager constructs a KeyManager.
func NewKeyManager(identity identityv1.IdentityServiceClient, rdb goredis.UniversalClient, logger *slog.Logger) *KeyManager {
	if logger == nil {
		logger = slog.Default()
	}
	return &KeyManager{
		identity: identity,
		rdb:      rdb,
		logger:   logger,
	}
}

// InitWithRetry fetches the Ed25519 public key from identity-svc with exponential backoff.
func (km *KeyManager) InitWithRetry(ctx context.Context) error {
	backoff := 300 * time.Millisecond
	const maxBackoff = 3 * time.Second

	for {
		if err := km.RefreshPublicKey(ctx); err == nil {
			return nil
		} else {
			km.logger.Warn("gateway: waiting for identity-svc public key", slog.Any("error", err))
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}

		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

// RefreshPublicKey fetches the current Ed25519 PEM from identity-svc and replaces the verifier.
func (km *KeyManager) RefreshPublicKey(ctx context.Context) error {
	callCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	resp, err := km.identity.GetPublicKey(callCtx, &identityv1.GetPublicKeyRequest{})
	if err != nil {
		return fmt.Errorf("fetch public key: %w", err)
	}
	v, err := jwt.NewVerifierFromPEM([]byte(resp.GetPem()), "")
	if err != nil {
		return fmt.Errorf("parse public key pem: %w", err)
	}

	km.mu.Lock()
	km.verifier = v
	km.lastRefresh = time.Now()
	km.mu.Unlock()
	km.logger.Info("gateway: loaded Ed25519 JWT public key", slog.String("algorithm", resp.GetAlgorithm()))
	return nil
}

// VerifyAccessToken validates JWT signature/expiry and checks Redis revocation key im:jwt:revoked:{jti}.
func (km *KeyManager) VerifyAccessToken(ctx context.Context, token string) (*jwt.Claims, error) {
	km.mu.RLock()
	v := km.verifier
	lastRefresh := km.lastRefresh
	km.mu.RUnlock()

	if v == nil {
		if err := km.RefreshPublicKey(ctx); err != nil {
			return nil, ErrVerifierUnavailable
		}
		km.mu.RLock()
		v = km.verifier
		km.mu.RUnlock()
	}

	claims, err := v.Verify(token)
	if err != nil && errors.Is(err, jwt.ErrInvalidSignature) && time.Since(lastRefresh) > 5*time.Second {
		// Identity-svc might have restarted with rotated dev keys; refresh once and retry.
		if refreshErr := km.RefreshPublicKey(ctx); refreshErr == nil {
			km.mu.RLock()
			v = km.verifier
			km.mu.RUnlock()
			claims, err = v.Verify(token)
		}
	}
	if err != nil {
		return nil, err
	}

	if km.rdb != nil && claims.JTI != "" {
		checkCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		exists, rerr := km.rdb.Exists(checkCtx, RevokedKey(claims.JTI)).Result()
		cancel()
		if rerr != nil {
			km.logger.Warn("gateway: redis revocation check failed", slog.String("jti", claims.JTI), slog.Any("error", rerr))
			return nil, fmt.Errorf("check token revocation: %w", rerr)
		}
		if exists > 0 {
			return nil, ErrTokenRevoked
		}
	}

	return claims, nil
}

// RevokedKey returns the canonical Redis revocation blacklist key for a JWT jti.
func RevokedKey(jti string) string {
	return "im:jwt:revoked:" + jti
}
