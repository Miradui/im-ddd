package config

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestResolveSecretPrefersFile(t *testing.T) {
	dir := t.TempDir()
	secFile := filepath.Join(dir, "token.txt")
	if err := os.WriteFile(secFile, []byte("from-k8s-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("TEST_IM_SECRET", "from-env")
	t.Setenv("TEST_IM_SECRET_FILE", secFile)

	if got := ResolveSecret("TEST_IM_SECRET", "fallback"); got != "from-k8s-secret" {
		t.Fatalf("expected file secret, got %q", got)
	}

	t.Setenv("TEST_IM_SECRET_FILE", "")
	if got := ResolveSecret("TEST_IM_SECRET", "fallback"); got != "from-env" {
		t.Fatalf("expected env secret, got %q", got)
	}

	t.Setenv("TEST_IM_SECRET", "")
	if got := ResolveSecret("TEST_IM_SECRET", "fallback"); got != "fallback" {
		t.Fatalf("expected fallback secret, got %q", got)
	}
}

func TestTLSConfigBuildServerTLSConfig(t *testing.T) {
	dir := t.TempDir()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	certPath := filepath.Join(dir, "server.crt")
	keyPath := filepath.Join(dir, "server.key")
	_ = os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644)
	_ = os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600)

	t.Setenv("API_TLS_CERT_FILE", certPath)
	t.Setenv("API_TLS_KEY_FILE", keyPath)
	t.Setenv("API_TLS_MIN_VERSION", "1.3")

	tc := LoadTLSFromEnv("API_")
	if !tc.Enabled() {
		t.Fatalf("expected TLS enabled")
	}
	built, err := tc.BuildServerTLSConfig()
	if err != nil {
		t.Fatalf("BuildServerTLSConfig: %v", err)
	}
	if built.MinVersion != tls.VersionTLS13 {
		t.Fatalf("expected TLS 1.3, got %x", built.MinVersion)
	}

	bad := TLSConfig{CertFile: certPath, KeyFile: keyPath, MinVersion: "1.0"}
	if _, err := bad.BuildServerTLSConfig(); err == nil {
		t.Fatalf("expected TLS 1.0 to be rejected")
	}
}

func TestResolvePostgresDSNAndLoadFileOverride(t *testing.T) {
	dir := t.TempDir()
	pgPass := filepath.Join(dir, "pg_password")
	mongoFile := filepath.Join(dir, "mongo_uri")
	_ = os.WriteFile(pgPass, []byte("s3cr3t-pg\n"), 0o600)
	_ = os.WriteFile(mongoFile, []byte("mongodb://prod:27017/im_message\n"), 0o600)

	t.Setenv("PG_DSN", "")
	t.Setenv("PG_DSN_FILE", "")
	t.Setenv("POSTGRES_HOST", "pg.prod.internal")
	t.Setenv("POSTGRES_PORT", "5432")
	t.Setenv("POSTGRES_USER", "im_prod")
	t.Setenv("POSTGRES_PASSWORD_FILE", pgPass)
	t.Setenv("POSTGRES_SSLMODE", "verify-full")

	got := ResolvePostgresDSN("im_identity", "postgres://fallback")
	want := "postgres://im_prod:s3cr3t-pg@pg.prod.internal:5432/im_identity?sslmode=verify-full"
	if got != want {
		t.Fatalf("ResolvePostgresDSN = %q, want %q", got, want)
	}

	type sampleCfg struct {
		MongoURI string `env:"MONGO_URI"`
	}
	var sc sampleCfg
	t.Setenv("MONGO_URI_FILE", mongoFile)
	if err := Load("", &sc, WithAllowMissingFile(true)); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if sc.MongoURI != "mongodb://prod:27017/im_message" {
		t.Fatalf("expected MONGO_URI_FILE override, got %q", sc.MongoURI)
	}
}
