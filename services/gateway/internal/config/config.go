package config

import (
	"os"
	"strconv"
	"strings"
	"time"

	pkgconfig "github.com/hxf/im-ddd/pkg/config"
)

// Config holds runtime configuration for a gateway-svc node (gw-1, gw-2, ...).
type Config struct {
	GatewayID         string
	ReleaseVersion    string
	WSAddr            string
	GRPCAddr          string
	AdvertiseGRPCAddr string
	AdvertiseWSAddr   string
	AdminAddr         string
	IdentityAddr      string
	MessageAddr       string
	ConversationAddr  string
	PresenceAddr      string
	RedisAddr         string
	RedisPassword     string
	EtcdEndpoints     []string
	EtcdPrefix        string
	LogLevel          string
	RateLimitRPS      float64
	RateLimitBurst    int
	SendBatchSize     int
	ChaosEnabled      bool
	DrainGrace        time.Duration
	DrainTimeout      time.Duration
	DrainWaveSize     int
	DrainWaveInterval time.Duration
	TLS               pkgconfig.TLSConfig
}

// LoadFromEnv loads gateway-svc configuration from environment variables with M1 defaults.
func LoadFromEnv() Config {
	return Config{
		GatewayID:         envOrDefault("GATEWAY_ID", "gw-1"),
		ReleaseVersion:    envOrDefault("GATEWAY_RELEASE_VERSION", "1.0.0"),
		WSAddr:            envOrDefault("GATEWAY_WS_ADDR", ":8081"),
		GRPCAddr:          envOrDefault("GATEWAY_GRPC_ADDR", ":9081"),
		AdvertiseGRPCAddr: envOrDefault("GATEWAY_ADVERTISE_GRPC_ADDR", "127.0.0.1:9081"),
		AdvertiseWSAddr:   envOrDefault("GATEWAY_ADVERTISE_WS_ADDR", "ws://127.0.0.1:8081/ws"),
		AdminAddr:         envOrDefault("GATEWAY_ADMIN_ADDR", ":18081"),
		IdentityAddr:      envOrDefault("IDENTITY_ADDR", "127.0.0.1:9101"),
		MessageAddr:       envOrDefault("MESSAGE_ADDR", "127.0.0.1:9102"),
		ConversationAddr:  envOrDefault("CONVERSATION_ADDR", "127.0.0.1:9103"),
		PresenceAddr:      envOrDefault("PRESENCE_ADDR", "127.0.0.1:9104"),
		RedisAddr:         envOrDefault("REDIS_ADDR", "127.0.0.1:6379"),
		RedisPassword:     pkgconfig.ResolveSecret("REDIS_PASSWORD", ""),
		EtcdEndpoints:     splitCSV(envOrDefault("ETCD_ENDPOINTS", "127.0.0.1:2379")),
		EtcdPrefix:        envOrDefault("ETCD_PREFIX", "/im"),
		LogLevel:          envOrDefault("LOG_LEVEL", "info"),
		RateLimitRPS:      envFloatOrDefault("GATEWAY_RATE_LIMIT_RPS", 50),
		RateLimitBurst:    envIntOrDefault("GATEWAY_RATE_LIMIT_BURST", 100),
		SendBatchSize:     envIntOrDefault("GATEWAY_SEND_BATCH_SIZE", 1),
		ChaosEnabled:      envBoolOrDefault("GATEWAY_CHAOS_ENABLED", false),
		DrainGrace:        envDurationOrDefault("GATEWAY_DRAIN_GRACE", 500*time.Millisecond),
		DrainTimeout:      envDurationOrDefault("GATEWAY_DRAIN_TIMEOUT", 10*time.Second),
		DrainWaveSize:     envIntOrDefault("GATEWAY_DRAIN_WAVE_SIZE", 250),
		DrainWaveInterval: envDurationOrDefault("GATEWAY_DRAIN_WAVE_INTERVAL", 50*time.Millisecond),
		TLS:               pkgconfig.LoadTLSFromEnv("GATEWAY_"),
	}
}

func envDurationOrDefault(key string, def time.Duration) time.Duration {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if parsed, err := time.ParseDuration(raw); err == nil && parsed >= 0 {
			return parsed
		}
	}
	return def
}

func envFloatOrDefault(key string, def float64) float64 {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if parsed, err := strconv.ParseFloat(raw, 64); err == nil {
			return parsed
		}
	}
	return def
}

func envIntOrDefault(key string, def int) int {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil {
			return parsed
		}
	}
	return def
}

func envBoolOrDefault(key string, def bool) bool {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if parsed, err := strconv.ParseBool(raw); err == nil {
			return parsed
		}
	}
	return def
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
