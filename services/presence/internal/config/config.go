package config

import (
	"os"
	"strings"
	"time"

	pkgconfig "github.com/hxf/im-ddd/pkg/config"
)

// Config holds runtime configuration for presence-svc.
type Config struct {
	GRPCAddr      string
	AdminAddr     string
	RedisAddr     string
	RedisPassword string
	EtcdEndpoints []string
	EtcdPrefix    string
	SessionTTL    time.Duration
	LogLevel      string
}

// LoadFromEnv loads presence-svc configuration from environment variables with M1 defaults.
func LoadFromEnv() Config {
	return Config{
		GRPCAddr:      envOrDefault("PRESENCE_GRPC_ADDR", ":9104"),
		AdminAddr:     envOrDefault("PRESENCE_ADMIN_ADDR", ":19104"),
		RedisAddr:     envOrDefault("REDIS_ADDR", "127.0.0.1:6379"),
		RedisPassword: pkgconfig.ResolveSecret("REDIS_PASSWORD", ""),
		EtcdEndpoints: splitCSV(envOrDefault("ETCD_ENDPOINTS", "127.0.0.1:2379")),
		EtcdPrefix:    envOrDefault("ETCD_PREFIX", "/im"),
		SessionTTL:    120 * time.Second,
		LogLevel:      envOrDefault("LOG_LEVEL", "info"),
	}
}

func envOrDefault(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func splitCSV(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	return out
}
