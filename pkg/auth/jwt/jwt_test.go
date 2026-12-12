package jwt_test

import (
	"encoding/base64"
	"errors"
	"strings"
	"testing"
	"time"

	jwtv5 "github.com/golang-jwt/jwt/v5"

	"github.com/hxf/im-ddd/pkg/auth/jwt"
)

func TestSignAndVerify(t *testing.T) {
	pub, priv, err := jwt.GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair failed: %v", err)
	}

	signer, err := jwt.NewSigner(priv, "im-auth", 10*time.Minute)
	if err != nil {
		t.Fatalf("NewSigner failed: %v", err)
	}
	verifier, err := jwt.NewVerifier(pub, "im-auth")
	if err != nil {
		t.Fatalf("NewVerifier failed: %v", err)
	}

	token, err := signer.Sign(jwt.Claims{
		UserID:   10042,
		DeviceID: "dev-iphone-1",
		Platform: "ios",
		JTI:      "jti-fixed-001",
	})
	if err != nil {
		t.Fatalf("Sign failed: %v", err)
	}

	claims, err := verifier.Verify(token)
	if err != nil {
		t.Fatalf("Verify failed: %v", err)
	}
	if claims.UserID != 10042 || claims.DeviceID != "dev-iphone-1" || claims.Platform != "ios" {
		t.Fatalf("unexpected claims: %+v", claims)
	}
	if claims.JTI != "jti-fixed-001" || claims.ID != "jti-fixed-001" {
		t.Fatalf("unexpected JTI: JTI=%q ID=%q", claims.JTI, claims.ID)
	}
	if claims.Issuer != "im-auth" {
		t.Fatalf("unexpected issuer: %q", claims.Issuer)
	}

	// Auto-generated JTI when omitted
	autoToken, err := signer.Sign(jwt.Claims{UserID: 7, DeviceID: "web-1", Platform: "web"})
	if err != nil {
		t.Fatalf("Sign auto JTI failed: %v", err)
	}
	autoClaims, err := verifier.Verify(autoToken)
	if err != nil {
		t.Fatalf("Verify auto JTI failed: %v", err)
	}
	if autoClaims.JTI == "" {
		t.Fatal("expected non-empty auto-generated JTI")
	}
}

func TestExpiredTokenRejected(t *testing.T) {
	pub, priv, err := jwt.GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	signer, err := jwt.NewSigner(priv, "im-auth", time.Minute)
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	verifier, err := jwt.NewVerifier(pub, "im-auth")
	if err != nil {
		t.Fatalf("NewVerifier: %v", err)
	}

	past := time.Now().UTC().Add(-2 * time.Minute)
	token, err := signer.Sign(jwt.Claims{
		UserID:   99,
		DeviceID: "d1",
		Platform: "web",
		RegisteredClaims: jwtv5.RegisteredClaims{
			IssuedAt:  jwtv5.NewNumericDate(past),
			NotBefore: jwtv5.NewNumericDate(past),
			ExpiresAt: jwtv5.NewNumericDate(past.Add(time.Minute)),
		},
	})
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}

	_, err = verifier.Verify(token)
	if !errors.Is(err, jwt.ErrTokenExpired) {
		t.Fatalf("expected ErrTokenExpired, got %v", err)
	}
}

func TestTamperedTokenAndWrongKeyRejected(t *testing.T) {
	pub1, priv1, err := jwt.GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair 1: %v", err)
	}
	pub2, _, err := jwt.GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair 2: %v", err)
	}

	signer, _ := jwt.NewSigner(priv1, "im-auth", 5*time.Minute)
	verifier1, _ := jwt.NewVerifier(pub1, "im-auth")
	verifier2, _ := jwt.NewVerifier(pub2, "im-auth")

	token, err := signer.Sign(jwt.Claims{UserID: 123, DeviceID: "d1", Platform: "desktop"})
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}

	// Tamper payload segment
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		t.Fatalf("expected 3 JWT parts, got %d", len(parts))
	}
	rawPayload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	tamperedPayload := strings.Replace(string(rawPayload), "123", "999", 1)
	tamperedToken := parts[0] + "." + base64.RawURLEncoding.EncodeToString([]byte(tamperedPayload)) + "." + parts[2]

	if _, err := verifier1.Verify(tamperedToken); !errors.Is(err, jwt.ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature for tampered token, got %v", err)
	}

	// Wrong public key
	if _, err := verifier2.Verify(token); !errors.Is(err, jwt.ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature for wrong key, got %v", err)
	}

	// Wrong algorithm (HS256)
	hsToken, err := jwtv5.NewWithClaims(jwtv5.SigningMethodHS256, jwt.Claims{
		UserID: 123,
		RegisteredClaims: jwtv5.RegisteredClaims{
			Issuer:    "im-auth",
			ExpiresAt: jwtv5.NewNumericDate(time.Now().Add(time.Hour)),
		},
	}).SignedString([]byte("secret"))
	if err != nil {
		t.Fatalf("HS256 sign: %v", err)
	}
	if _, err := verifier1.Verify(hsToken); err == nil {
		t.Fatal("expected HS256 token to be rejected by EdDSA verifier")
	}
}

func TestPEMRoundTripAndDevKeyPair(t *testing.T) {
	pubPEM, privPEM, err := jwt.GenerateDevKeyPairPEM()
	if err != nil {
		t.Fatalf("GenerateDevKeyPairPEM failed: %v", err)
	}

	signer, err := jwt.NewSignerFromPEM(privPEM, "dev-issuer", time.Hour)
	if err != nil {
		t.Fatalf("NewSignerFromPEM failed: %v", err)
	}
	verifier, err := jwt.NewVerifierFromPEM(pubPEM, "dev-issuer")
	if err != nil {
		t.Fatalf("NewVerifierFromPEM failed: %v", err)
	}

	token, err := signer.Sign(jwt.Claims{UserID: 555, DeviceID: "dev-1", Platform: "android"})
	if err != nil {
		t.Fatalf("Sign failed: %v", err)
	}
	claims, err := verifier.Verify(token)
	if err != nil {
		t.Fatalf("Verify failed: %v", err)
	}
	if claims.UserID != 555 || claims.Platform != "android" {
		t.Fatalf("unexpected claims after PEM roundtrip: %+v", claims)
	}

	// Invalid PEM must fail cleanly.
	if _, err := jwt.DecodePrivateKeyPEM([]byte("not-a-pem")); !errors.Is(err, jwt.ErrInvalidKey) {
		t.Fatalf("expected ErrInvalidKey for bad private PEM, got %v", err)
	}
	if _, err := jwt.DecodePublicKeyPEM([]byte("not-a-pem")); !errors.Is(err, jwt.ErrInvalidKey) {
		t.Fatalf("expected ErrInvalidKey for bad public PEM, got %v", err)
	}
}
