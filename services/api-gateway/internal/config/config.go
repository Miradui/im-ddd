package config

import (
	"os"
	"strings"

	pkgconfig "github.com/hxf/im-ddd/pkg/config"
)

// Config holds runtime configuration for api-gateway.
type Config struct {
	HTTPAddr         string
	AdminAddr        string
	IdentityAddr     string
	MessageAddr      string
	ConversationAddr string
	RelationAddr     string
	GroupAddr        string
	MediaAddr        string
	SearchAddr       string
	RedisAddr        string
	RedisPassword    string
	EtcdEndpoints    []string
	EtcdPrefix       string
	LogLevel         string
	TLS              pkgconfig.TLSConfig
}

// LoadFromEnv loads api-gateway configuration from environment variables with M3 defaults.
func LoadFromEnv() Config {
	return Config{
		HTTPAddr:         envOrDefault("API_HTTP_ADDR", ":8080"),
		AdminAddr:        envOrDefault("API_ADMIN_ADDR", ":18080"),
		IdentityAddr:     envOrDefault("IDENTITY_ADDR", "127.0.0.1:9101"),
		MessageAddr:      envOrDefault("MESSAGE_ADDR", "127.0.0.1:9102"),
		ConversationAddr: envOrDefault("CONVERSATION_ADDR", "127.0.0.1:9103"),
		RelationAddr:     envOrDefault("RELATION_ADDR", "127.0.0.1:9106"),
		GroupAddr:        envOrDefault("GROUP_ADDR", "127.0.0.1:9107"),
		MediaAddr:        envOrDefault("MEDIA_ADDR", "127.0.0.1:9108"),
		SearchAddr:       envOrDefault("SEARCH_ADDR", "127.0.0.1:9109"),
		RedisAddr:        envOrDefault("REDIS_ADDR", "127.0.0.1:6379"),
		RedisPassword:    pkgconfig.ResolveSecret("REDIS_PASSWORD", ""),
		EtcdEndpoints:    splitCSV(envOrDefault("ETCD_ENDPOINTS", "127.0.0.1:2379")),
		EtcdPrefix:       envOrDefault("ETCD_PREFIX", "/im"),
		LogLevel:         envOrDefault("LOG_LEVEL", "info"),
		TLS:              pkgconfig.LoadTLSFromEnv("API_"),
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
