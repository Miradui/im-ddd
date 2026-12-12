package jwt

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"strconv"
	"time"

	jwtv5 "github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

const (
	privateKeyPEMType = "PRIVATE KEY"
	publicKeyPEMType  = "PUBLIC KEY"
)

var (
	// ErrInvalidToken indicates the JWT is malformed or fails claim validation.
	ErrInvalidToken = errors.New("jwt: invalid token")
	// ErrTokenExpired indicates the JWT expiration time has passed.
	ErrTokenExpired = errors.New("jwt: token expired")
	// ErrInvalidSignature indicates the JWT cryptographic signature verification failed.
	ErrInvalidSignature = errors.New("jwt: invalid signature")
	// ErrInvalidKey indicates a missing or invalid Ed25519 key or PEM block.
	ErrInvalidKey = errors.New("jwt: invalid ed25519 key")
)

// Claims represents the standard authentication claims carried in access tokens.
type Claims struct {
	UserID   uint64 `json:"uid"`
	DeviceID string `json:"did"`
	Platform string `json:"plat"`
	JTI      string `json:"-"`
	jwtv5.RegisteredClaims
}

// Signer issues EdDSA (Ed25519) signed JWTs.
type Signer struct {
	privateKey ed25519.PrivateKey
	issuer     string
	defaultTTL time.Duration
	nowFunc    func() time.Time
}

// NewSigner creates an Ed25519 JWT signer.
func NewSigner(privateKey ed25519.PrivateKey, issuer string, defaultTTL time.Duration) (*Signer, error) {
	if len(privateKey) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf("%w: unexpected private key length %d", ErrInvalidKey, len(privateKey))
	}
	if defaultTTL <= 0 {
		defaultTTL = 15 * time.Minute
	}
	copied := make(ed25519.PrivateKey, ed25519.PrivateKeySize)
	copy(copied, privateKey)
	return &Signer{
		privateKey: copied,
		issuer:     issuer,
		defaultTTL: defaultTTL,
		nowFunc:    time.Now,
	}, nil
}

// NewSignerFromPEM decodes a PKCS8 Ed25519 private key PEM block and creates a Signer.
func NewSignerFromPEM(pemBytes []byte, issuer string, defaultTTL time.Duration) (*Signer, error) {
	key, err := DecodePrivateKeyPEM(pemBytes)
	if err != nil {
		return nil, err
	}
	return NewSigner(key, issuer, defaultTTL)
}

// PublicKey returns the Ed25519 public key corresponding to the signer's private key.
func (s *Signer) PublicKey() ed25519.PublicKey {
	pub, _ := s.privateKey.Public().(ed25519.PublicKey)
	copied := make(ed25519.PublicKey, ed25519.PublicKeySize)
	copy(copied, pub)
	return copied
}

// Sign mints a signed EdDSA JWT for the provided claims.
// If ttl is omitted or <= 0, the signer's defaultTTL is used.
// If claims.JTI (and RegisteredClaims.ID) is empty, a UUIDv4 is generated automatically.
func (s *Signer) Sign(claims Claims, ttl ...time.Duration) (string, error) {
	now := s.nowFunc().UTC()
	effectiveTTL := s.defaultTTL
	if len(ttl) > 0 && ttl[0] > 0 {
		effectiveTTL = ttl[0]
	}

	jti := claims.JTI
	if jti == "" {
		jti = claims.RegisteredClaims.ID
	}
	if jti == "" {
		jti = uuid.NewString()
	}

	claims.JTI = jti
	claims.RegisteredClaims.ID = jti
	if claims.RegisteredClaims.Issuer == "" && s.issuer != "" {
		claims.RegisteredClaims.Issuer = s.issuer
	}
	if claims.RegisteredClaims.Subject == "" && claims.UserID > 0 {
		claims.RegisteredClaims.Subject = strconv.FormatUint(claims.UserID, 10)
	}
	if claims.RegisteredClaims.IssuedAt == nil {
		claims.RegisteredClaims.IssuedAt = jwtv5.NewNumericDate(now)
	}
	if claims.RegisteredClaims.NotBefore == nil {
		claims.RegisteredClaims.NotBefore = jwtv5.NewNumericDate(now)
	}
	if claims.RegisteredClaims.ExpiresAt == nil {
		claims.RegisteredClaims.ExpiresAt = jwtv5.NewNumericDate(now.Add(effectiveTTL))
	}

	token := jwtv5.NewWithClaims(jwtv5.SigningMethodEdDSA, claims)
	signed, err := token.SignedString(s.privateKey)
	if err != nil {
		return "", fmt.Errorf("jwt: sign token: %w", err)
	}
	return signed, nil
}

// Verifier performs offline public-key verification of EdDSA (Ed25519) JWTs.
type Verifier struct {
	publicKey ed25519.PublicKey
	issuer    string
	nowFunc   func() time.Time
}

// NewVerifier creates an offline Ed25519 JWT verifier.
func NewVerifier(publicKey ed25519.PublicKey, issuer string) (*Verifier, error) {
	if len(publicKey) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("%w: unexpected public key length %d", ErrInvalidKey, len(publicKey))
	}
	copied := make(ed25519.PublicKey, ed25519.PublicKeySize)
	copy(copied, publicKey)
	return &Verifier{
		publicKey: copied,
		issuer:    issuer,
		nowFunc:   time.Now,
	}, nil
}

// NewVerifierFromPEM decodes a PKIX Ed25519 public key PEM block and creates a Verifier.
func NewVerifierFromPEM(pemBytes []byte, issuer string) (*Verifier, error) {
	key, err := DecodePublicKeyPEM(pemBytes)
	if err != nil {
		return nil, err
	}
	return NewVerifier(key, issuer)
}

// Verify parses and validates tokenString using EdDSA and returns the extracted Claims.
func (v *Verifier) Verify(tokenString string) (*Claims, error) {
	if tokenString == "" {
		return nil, ErrInvalidToken
	}

	parserOpts := []jwtv5.ParserOption{
		jwtv5.WithValidMethods([]string{jwtv5.SigningMethodEdDSA.Alg()}),
		jwtv5.WithTimeFunc(func() time.Time { return v.nowFunc().UTC() }),
		jwtv5.WithExpirationRequired(),
	}
	if v.issuer != "" {
		parserOpts = append(parserOpts, jwtv5.WithIssuer(v.issuer))
	}

	claims := &Claims{}
	token, err := jwtv5.ParseWithClaims(tokenString, claims, func(_ *jwtv5.Token) (any, error) {
		return v.publicKey, nil
	}, parserOpts...)
	if err != nil {
		switch {
		case errors.Is(err, jwtv5.ErrTokenExpired):
			return nil, fmt.Errorf("%w: %v", ErrTokenExpired, err)
		case errors.Is(err, jwtv5.ErrTokenSignatureInvalid):
			return nil, fmt.Errorf("%w: %v", ErrInvalidSignature, err)
		default:
			return nil, fmt.Errorf("%w: %v", ErrInvalidToken, err)
		}
	}
	if !token.Valid {
		return nil, ErrInvalidToken
	}

	claims.JTI = claims.RegisteredClaims.ID
	return claims, nil
}

// GenerateKeyPair generates a fresh Ed25519 public/private key pair.
func GenerateKeyPair() (ed25519.PublicKey, ed25519.PrivateKey, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("jwt: generate ed25519 key pair: %w", err)
	}
	return pub, priv, nil
}

// EncodePrivateKeyPEM encodes an Ed25519 private key in PKCS#8 PEM format.
func EncodePrivateKeyPEM(key ed25519.PrivateKey) ([]byte, error) {
	if len(key) != ed25519.PrivateKeySize {
		return nil, ErrInvalidKey
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, fmt.Errorf("jwt: marshal pkcs8 private key: %w", err)
	}
	return pem.EncodeToMemory(&pem.Block{
		Type:  privateKeyPEMType,
		Bytes: der,
	}), nil
}

// DecodePrivateKeyPEM decodes a PKCS#8 PEM-encoded Ed25519 private key.
func DecodePrivateKeyPEM(pemBytes []byte) (ed25519.PrivateKey, error) {
	block, _ := pem.Decode(pemBytes)
	if block == nil {
		return nil, fmt.Errorf("%w: missing PEM block", ErrInvalidKey)
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("%w: parse pkcs8: %v", ErrInvalidKey, err)
	}
	key, ok := parsed.(ed25519.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("%w: expected ed25519 private key", ErrInvalidKey)
	}
	return key, nil
}

// EncodePublicKeyPEM encodes an Ed25519 public key in PKIX PEM format.
func EncodePublicKeyPEM(key ed25519.PublicKey) ([]byte, error) {
	if len(key) != ed25519.PublicKeySize {
		return nil, ErrInvalidKey
	}
	der, err := x509.MarshalPKIXPublicKey(key)
	if err != nil {
		return nil, fmt.Errorf("jwt: marshal pkix public key: %w", err)
	}
	return pem.EncodeToMemory(&pem.Block{
		Type:  publicKeyPEMType,
		Bytes: der,
	}), nil
}

// DecodePublicKeyPEM decodes a PKIX PEM-encoded Ed25519 public key.
func DecodePublicKeyPEM(pemBytes []byte) (ed25519.PublicKey, error) {
	block, _ := pem.Decode(pemBytes)
	if block == nil {
		return nil, fmt.Errorf("%w: missing PEM block", ErrInvalidKey)
	}
	parsed, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("%w: parse pkix: %v", ErrInvalidKey, err)
	}
	key, ok := parsed.(ed25519.PublicKey)
	if !ok {
		return nil, fmt.Errorf("%w: expected ed25519 public key", ErrInvalidKey)
	}
	return key, nil
}

// GenerateDevKeyPairPEM generates an ephemeral Ed25519 key pair encoded as PEM blocks
// for local development and testing environments.
func GenerateDevKeyPairPEM() (pubPEM, privPEM []byte, err error) {
	pub, priv, err := GenerateKeyPair()
	if err != nil {
		return nil, nil, err
	}
	pubPEM, err = EncodePublicKeyPEM(pub)
	if err != nil {
		return nil, nil, err
	}
	privPEM, err = EncodePrivateKeyPEM(priv)
	if err != nil {
		return nil, nil, err
	}
	return pubPEM, privPEM, nil
}
