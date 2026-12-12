package auth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	goredis "github.com/redis/go-redis/v9"

	identityv1 "github.com/hxf/im-ddd/api/gen/go/identity/v1"
	"github.com/hxf/im-ddd/pkg/auth/jwt"
)

type ctxKey int

const claimsCtxKey ctxKey = 1

var (
	ErrTokenRevoked        = errors.New("auth: token revoked")
	ErrVerifierUnavailable = errors.New("auth: verifier unavailable")
)

// TokenValidator verifies an access token and returns its claims.
type TokenValidator interface {
	VerifyAccessToken(ctx context.Context, token string) (*jwt.Claims, error)
}

// ClaimsFromContext extracts verified JWT claims injected by RequireAuth middleware.
func ClaimsFromContext(ctx context.Context) (*jwt.Claims, bool) {
	if ctx == nil {
		return nil, false
	}
	c, ok := ctx.Value(claimsCtxKey).(*jwt.Claims)
	return c, ok && c != nil
}

// WithClaims attaches JWT claims to ctx.
func WithClaims(ctx context.Context, claims *jwt.Claims) context.Context {
	return context.WithValue(ctx, claimsCtxKey, claims)
}

// KeyManager fetches and caches the Ed25519 public key from identity-svc and checks Redis revocations.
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
			km.logger.Warn("api-gateway: waiting for identity-svc public key", slog.Any("error", err))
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

// RefreshPublicKey fetches the latest Ed25519 public key PEM from identity-svc.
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
	km.logger.Info("api-gateway: loaded Ed25519 JWT public key", slog.String("algorithm", resp.GetAlgorithm()))
	return nil
}

// VerifyAccessToken verifies the JWT signature, expiration, and Redis revocation list.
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
		exists, rerr := km.rdb.Exists(checkCtx, "im:jwt:revoked:"+claims.JTI).Result()
		cancel()
		if rerr != nil {
			km.logger.Warn("api-gateway: redis revocation check failed", slog.String("jti", claims.JTI), slog.Any("error", rerr))
			return nil, fmt.Errorf("check token revocation: %w", rerr)
		}
		if exists > 0 {
			return nil, ErrTokenRevoked
		}
	}

	return claims, nil
}

// ExtractBearerToken extracts the token from an HTTP Authorization: Bearer <token> header.
func ExtractBearerToken(r *http.Request) (string, bool) {
	authz := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(authz) < 8 || !strings.EqualFold(authz[:7], "Bearer ") {
		return "", false
	}
	tok := strings.TrimSpace(authz[7:])
	return tok, tok != ""
}
