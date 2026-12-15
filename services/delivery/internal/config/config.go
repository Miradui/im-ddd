package config

import (
	"os"
	"strconv"
	"strings"
)

// Config holds runtime configuration for delivery-svc.
type Config struct {
	AdminAddr        string
	KafkaBrokers     []string
	ConsumerGroup    string
	PartitionWorkers int
	PresenceAddr     string
	GroupAddr        string
	ConversationAddr string
	EtcdEndpoints    []string
	EtcdPrefix       string
	LogLevel         string
}

// LoadFromEnv loads delivery-svc configuration from environment variables with M3 defaults.
func LoadFromEnv() Config {
	workers, err := strconv.Atoi(envOrDefault("DELIVERY_PARTITION_WORKERS", "1"))
	if err != nil || workers < 1 {
		workers = 1
	}
	return Config{
		AdminAddr:        envOrDefault("DELIVERY_ADMIN_ADDR", ":19105"),
		KafkaBrokers:     splitCSV(envOrDefault("KAFKA_BROKERS", "127.0.0.1:19092")),
		ConsumerGroup:    envOrDefault("DELIVERY_CONSUMER_GROUP", "cg-delivery-router"),
		PartitionWorkers: workers,
		PresenceAddr:     envOrDefault("PRESENCE_ADDR", "127.0.0.1:9104"),
		GroupAddr:        envOrDefault("GROUP_ADDR", "127.0.0.1:9107"),
		ConversationAddr: envOrDefault("CONVERSATION_ADDR", "127.0.0.1:9103"),
		EtcdEndpoints:    splitCSV(envOrDefault("ETCD_ENDPOINTS", "127.0.0.1:2379")),
		EtcdPrefix:       envOrDefault("ETCD_PREFIX", "/im"),
		LogLevel:         envOrDefault("LOG_LEVEL", "info"),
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
