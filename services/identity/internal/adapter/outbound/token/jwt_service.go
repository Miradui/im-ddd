package token

import (
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"time"

	jwtv5 "github.com/golang-jwt/jwt/v5"

	pkgjwt "github.com/hxf/im-ddd/pkg/auth/jwt"
	"github.com/hxf/im-ddd/services/identity/internal/domain/model"
	"github.com/hxf/im-ddd/services/identity/internal/usecase/port/outbound"
)

const (
	DefaultAccessTokenTTL  = 2 * time.Hour
	DefaultRefreshTokenTTL = 7 * 24 * time.Hour
	SigningAlgorithm       = "EdDSA"
	refreshTokenBytes      = 32
)

// JWTService implements outbound.TokenService using Ed25519 JWT signing and CSPRNG refresh tokens.
type JWTService struct {
	signer     *pkgjwt.Signer
	pubKeyPEM  string
	accessTTL  time.Duration
	refreshTTL time.Duration
}

var _ outbound.TokenService = (*JWTService)(nil)

// NewJWTService initializes a JWTService from privateKeyPEM.
// If privateKeyPEM is empty, a development Ed25519 key pair is automatically generated.
func NewJWTService(privateKeyPEM []byte, issuer string, accessTTL, refreshTTL time.Duration) (*JWTService, error) {
	if accessTTL <= 0 {
		accessTTL = DefaultAccessTokenTTL
	}
	if refreshTTL <= 0 {
		refreshTTL = DefaultRefreshTokenTTL
	}

	var (
		pubPEM  []byte
		privPEM []byte
		err     error
	)
	if len(privateKeyPEM) == 0 {
		pubPEM, privPEM, err = pkgjwt.GenerateDevKeyPairPEM()
		if err != nil {
			return nil, fmt.Errorf("identity/token: generate dev ed25519 keypair: %w", err)
		}
	} else {
		privPEM = privateKeyPEM
	}

	signer, err := pkgjwt.NewSignerFromPEM(privPEM, issuer, accessTTL)
	if err != nil {
		return nil, fmt.Errorf("identity/token: init signer: %w", err)
	}
	if len(pubPEM) == 0 {
		pubPEM, err = pkgjwt.EncodePublicKeyPEM(signer.PublicKey())
		if err != nil {
			return nil, fmt.Errorf("identity/token: encode public key pem: %w", err)
		}
	}

	return &JWTService{
		signer:     signer,
		pubKeyPEM:  string(pubPEM),
		accessTTL:  accessTTL,
		refreshTTL: refreshTTL,
	}, nil
}

func (s *JWTService) IssueAccessToken(userID uint64, deviceID string, platform model.Platform, now time.Time) (string, time.Time, error) {
	ts := now.UTC()
	exp := ts.Add(s.accessTTL)
	claims := pkgjwt.Claims{
		UserID:   userID,
		DeviceID: deviceID,
		Platform: platform.String(),
		RegisteredClaims: jwtv5.RegisteredClaims{
			IssuedAt:  jwtv5.NewNumericDate(ts),
			NotBefore: jwtv5.NewNumericDate(ts),
			ExpiresAt: jwtv5.NewNumericDate(exp),
		},
	}
	signed, err := s.signer.Sign(claims, s.accessTTL)
	if err != nil {
		return "", time.Time{}, err
	}
	return signed, exp, nil
}

func (s *JWTService) GenerateRefreshToken() (raw string, hash string, err error) {
	buf := make([]byte, refreshTokenBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", "", fmt.Errorf("identity/token: read random bytes: %w", err)
	}
	raw = base64.RawURLEncoding.EncodeToString(buf)
	hash = model.HashRefreshToken(raw)
	return raw, hash, nil
}

func (s *JWTService) PublicKey() (string, string) {
	return SigningAlgorithm, s.pubKeyPEM
}

func (s *JWTService) AccessTokenTTL() time.Duration {
	return s.accessTTL
}

func (s *JWTService) RefreshTokenTTL() time.Duration {
	return s.refreshTTL
}
