package config_test

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/hxf/im-ddd/pkg/config"
)

type sampleServiceConfig struct {
	Postgres config.PostgresConfig `yaml:"postgres"`
	Mongo    config.MongoConfig    `yaml:"mongo"`
	Redis    config.RedisConfig    `yaml:"redis"`
	Kafka    config.KafkaConfig    `yaml:"kafka"`
	Etcd     config.EtcdConfig     `yaml:"etcd"`
	GRPC     config.GRPCConfig     `yaml:"grpc"`
	Log      config.LogConfig      `yaml:"log"`
}

func TestLoadYAMLAndEnvOverrides(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")

	yamlContent := `
postgres:
  host: "127.0.0.1"
  port: 5432
  user: "im"
  password: "secret"
  database: "im_core"
  max_conns: 16
  max_conn_lifetime: 30m
mongo:
  uri: "mongodb://127.0.0.1:27017"
  database: "im_docs"
  direct_connection: false
  connect_timeout: 5s
redis:
  addr: "127.0.0.1:6379"
  db: 1
kafka:
  brokers:
    - "127.0.0.1:9092"
  consumer_group: "cg-demo"
etcd:
  endpoints:
    - "127.0.0.1:2379"
  key_prefix: "/services"
grpc:
  addr: ":9000"
log:
  level: "info"
  format: "json"
  service_name: "demo-svc"
`
	if err := os.WriteFile(cfgPath, []byte(yamlContent), 0o600); err != nil {
		t.Fatalf("write yaml: %v", err)
	}

	env := map[string]string{
		"IM_POSTGRES_HOST":           "pg.internal",
		"IM_POSTGRES_PORT":           "5433",
		"IM_POSTGRES_MAX_CONNS":      "32",
		"IM_MONGO_DIRECT_CONNECTION": "true",
		"IM_MONGO_CONNECT_TIMEOUT":   "12s",
		"IM_KAFKA_BROKERS":           "k1:9092, k2:9092",
		"IM_LOG_LEVEL":               "debug",
		"IM_LOG_ADD_SOURCE":          "true",
	}

	var cfg sampleServiceConfig
	err := config.Load(
		cfgPath,
		&cfg,
		config.WithEnvPrefix("IM"),
		config.WithEnvLookup(func(k string) (string, bool) {
			v, ok := env[k]
			return v, ok
		}),
	)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	if cfg.Postgres.Host != "pg.internal" || cfg.Postgres.Port != 5433 || cfg.Postgres.MaxConns != 32 {
		t.Fatalf("unexpected postgres config: %+v", cfg.Postgres)
	}
	if cfg.Postgres.MaxConnLifetime != 30*time.Minute {
		t.Fatalf("expected 30m max_conn_lifetime, got %v", cfg.Postgres.MaxConnLifetime)
	}
	if !cfg.Mongo.DirectConnection || cfg.Mongo.ConnectTimeout != 12*time.Second {
		t.Fatalf("unexpected mongo config: %+v", cfg.Mongo)
	}
	wantBrokers := []string{"k1:9092", "k2:9092"}
	if !reflect.DeepEqual(cfg.Kafka.Brokers, wantBrokers) {
		t.Fatalf("expected brokers %v, got %v", wantBrokers, cfg.Kafka.Brokers)
	}
	if cfg.Log.Level != "debug" || !cfg.Log.AddSource || cfg.Log.ServiceName != "demo-svc" {
		t.Fatalf("unexpected log config: %+v", cfg.Log)
	}
	if got := cfg.Postgres.ConnString(); got != "postgres://im:secret@pg.internal:5433/im_core?sslmode=disable" {
		t.Fatalf("unexpected ConnString: %q", got)
	}
}

func TestLoadAllowMissingFile(t *testing.T) {
	var cfg sampleServiceConfig
	cfg.GRPC.Addr = ":8080"

	err := config.Load(
		filepath.Join(t.TempDir(), "does-not-exist.yaml"),
		&cfg,
		config.WithAllowMissingFile(true),
		config.WithEnvPrefix("APP"),
		config.WithEnvLookup(func(k string) (string, bool) {
			if k == "APP_GRPC_ADDR" {
				return ":9090", true
			}
			return "", false
		}),
	)
	if err != nil {
		t.Fatalf("expected AllowMissingFile to succeed, got %v", err)
	}
	if cfg.GRPC.Addr != ":9090" {
		t.Fatalf("expected overridden addr :9090, got %q", cfg.GRPC.Addr)
	}
}
