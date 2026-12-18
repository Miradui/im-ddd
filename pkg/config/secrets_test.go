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
