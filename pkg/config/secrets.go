package config

import (
	"crypto/tls"
	"fmt"
	"os"
	"strconv"
	"strings"
)

// ResolveSecret loads a secret from `<envKey>_FILE` first (standard Kubernetes/Docker
// mounted secret pattern), falling back to `<envKey>` and finally defaultVal.
func ResolveSecret(envKey, defaultVal string) string {
	if filePath := strings.TrimSpace(os.Getenv(envKey + "_FILE")); filePath != "" {
		if raw, err := os.ReadFile(filePath); err == nil {
			if val := strings.TrimSpace(string(raw)); val != "" {
				return val
			}
		}
	}
	if val := strings.TrimSpace(os.Getenv(envKey)); val != "" {
		return val
	}
	return defaultVal
}

// ResolvePostgresDSN resolves a PostgreSQL connection string from:
// 1. PG_DSN_FILE / PG_DSN
// 2. POSTGRES_HOST + POSTGRES_PORT + POSTGRES_USER + POSTGRES_PASSWORD(_FILE) + POSTGRES_SSLMODE + dbName
// 3. defaultDSN
func ResolvePostgresDSN(dbName, defaultDSN string) string {
	if dsn := ResolveSecret("PG_DSN", ""); dsn != "" {
		return dsn
	}
	host := strings.TrimSpace(os.Getenv("POSTGRES_HOST"))
	if host != "" {
		port := 5432
		if raw := strings.TrimSpace(os.Getenv("POSTGRES_PORT")); raw != "" {
			if p, err := strconv.Atoi(raw); err == nil && p > 0 {
				port = p
			}
		}
		return PostgresConfig{
			Host:     host,
			Port:     port,
			User:     strings.TrimSpace(os.Getenv("POSTGRES_USER")),
			Password: ResolveSecret("POSTGRES_PASSWORD", ""),
			Database: dbName,
			SSLMode:  strings.TrimSpace(os.Getenv("POSTGRES_SSLMODE")),
		}.ConnString()
	}
	return defaultDSN
}

// TLSConfig configures optional server-side TLS / WSS termination.
type TLSConfig struct {
	CertFile   string
	KeyFile    string
	MinVersion string // "1.2" or "1.3" (default "1.2")
}

// Enabled reports whether both certificate and private key paths are configured.
func (t TLSConfig) Enabled() bool {
	return strings.TrimSpace(t.CertFile) != "" && strings.TrimSpace(t.KeyFile) != ""
}

// LoadTLSFromEnv reads `<prefix>TLS_CERT_FILE` / `TLS_CERT_FILE`, `<prefix>TLS_KEY_FILE` /
// `TLS_KEY_FILE`, and `<prefix>TLS_MIN_VERSION` / `TLS_MIN_VERSION`.
func LoadTLSFromEnv(prefix string) TLSConfig {
	get := func(suffix string) string {
		if prefix != "" {
			if v := strings.TrimSpace(os.Getenv(prefix + suffix)); v != "" {
				return v
			}
		}
		return strings.TrimSpace(os.Getenv(suffix))
	}
	minVer := get("TLS_MIN_VERSION")
	if minVer == "" {
		minVer = "1.2"
	}
	return TLSConfig{
		CertFile:   get("TLS_CERT_FILE"),
		KeyFile:    get("TLS_KEY_FILE"),
		MinVersion: minVer,
	}
}

// BuildServerTLSConfig loads the certificate pair and enforces hardened TLS settings.
func (t TLSConfig) BuildServerTLSConfig() (*tls.Config, error) {
	if !t.Enabled() {
		return nil, nil
	}
	cert, err := tls.LoadX509KeyPair(t.CertFile, t.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("load tls key pair (%s, %s): %w", t.CertFile, t.KeyFile, err)
	}
	var minVer uint16 = tls.VersionTLS12
	switch strings.TrimSpace(t.MinVersion) {
	case "", "1.2":
		minVer = tls.VersionTLS12
	case "1.3":
		minVer = tls.VersionTLS13
	default:
		return nil, fmt.Errorf("unsupported TLS_MIN_VERSION %q (expected 1.2 or 1.3)", t.MinVersion)
	}
	return &tls.Config{
		MinVersion:   minVer,
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"h2", "http/1.1"},
	}, nil
}
