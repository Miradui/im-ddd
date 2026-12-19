package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"reflect"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// PostgresConfig defines reusable PostgreSQL connection pool parameters.
type PostgresConfig struct {
	DSN               string        `yaml:"dsn"`
	Host              string        `yaml:"host"`
	Port              int           `yaml:"port"`
	User              string        `yaml:"user"`
	Password          string        `yaml:"password"`
	Database          string        `yaml:"database"`
	SSLMode           string        `yaml:"ssl_mode"`
	MaxConns          int32         `yaml:"max_conns"`
	MinConns          int32         `yaml:"min_conns"`
	MaxConnLifetime   time.Duration `yaml:"max_conn_lifetime"`
	MaxConnIdleTime   time.Duration `yaml:"max_conn_idle_time"`
	HealthCheckPeriod time.Duration `yaml:"health_check_period"`
}

// ConnString returns DSN if explicitly configured, otherwise constructs a libpq URL from fields.
func (c PostgresConfig) ConnString() string {
	if strings.TrimSpace(c.DSN) != "" {
		return c.DSN
	}
	host := c.Host
	if host == "" {
		host = "localhost"
	}
	port := c.Port
	if port == 0 {
		port = 5432
	}
	sslMode := c.SSLMode
	if sslMode == "" {
		sslMode = "disable"
	}

	u := &url.URL{
		Scheme: "postgres",
		Host:   fmt.Sprintf("%s:%d", host, port),
		Path:   "/" + c.Database,
	}
	if c.User != "" {
		if c.Password != "" {
			u.User = url.UserPassword(c.User, c.Password)
		} else {
			u.User = url.User(c.User)
		}
	}
	q := url.Values{}
	q.Set("sslmode", sslMode)
	u.RawQuery = q.Encode()
	return u.String()
}

// MongoConfig defines reusable MongoDB client parameters.
type MongoConfig struct {
	URI              string        `yaml:"uri"`
	Database         string        `yaml:"database"`
	DirectConnection bool          `yaml:"direct_connection"`
	ConnectTimeout   time.Duration `yaml:"connect_timeout"`
	MaxPoolSize      uint64        `yaml:"max_pool_size"`
	MinPoolSize      uint64        `yaml:"min_pool_size"`
}

// RedisConfig defines reusable Redis client parameters.
type RedisConfig struct {
	Addr         string        `yaml:"addr"`
	Password     string        `yaml:"password"`
	DB           int           `yaml:"db"`
	PoolSize     int           `yaml:"pool_size"`
	DialTimeout  time.Duration `yaml:"dial_timeout"`
	ReadTimeout  time.Duration `yaml:"read_timeout"`
	WriteTimeout time.Duration `yaml:"write_timeout"`
}

// KafkaConfig defines reusable Kafka client parameters.
type KafkaConfig struct {
	Brokers          []string      `yaml:"brokers"`
	ClientID         string        `yaml:"client_id"`
	ConsumerGroup    string        `yaml:"consumer_group"`
	Topics           []string      `yaml:"topics"`
	EnableReplay     bool          `yaml:"enable_replay"`     // Only for idempotent projections.
	PartitionWorkers int           `yaml:"partition_workers"` // Zero or one keeps handlers serial.
	DialTimeout      time.Duration `yaml:"dial_timeout"`
}

// EtcdConfig defines reusable etcd client parameters.
type EtcdConfig struct {
	Endpoints   []string      `yaml:"endpoints"`
	DialTimeout time.Duration `yaml:"dial_timeout"`
	Username    string        `yaml:"username"`
	Password    string        `yaml:"password"`
	KeyPrefix   string        `yaml:"key_prefix"`
}

// GRPCConfig defines reusable gRPC server parameters.
type GRPCConfig struct {
	Addr                string        `yaml:"addr"`
	Network             string        `yaml:"network"`
	MaxRecvMsgSize      int           `yaml:"max_recv_msg_size"`
	MaxSendMsgSize      int           `yaml:"max_send_msg_size"`
	GracefulStopTimeout time.Duration `yaml:"graceful_stop_timeout"`
}

// LogConfig defines reusable structured logging parameters.
type LogConfig struct {
	Level       string `yaml:"level"`
	Format      string `yaml:"format"` // "json" or "text"
	AddSource   bool   `yaml:"add_source"`
	ServiceName string `yaml:"service_name"`
}

type loadOptions struct {
	envPrefix        string
	allowMissingFile bool
	lookupEnv        func(string) (string, bool)
}

// Option configures how Load reads files and environment overrides.
type Option func(*loadOptions)

// WithEnvPrefix sets a prefix for environment variable overrides (e.g. "IM" -> "IM_POSTGRES_HOST").
func WithEnvPrefix(prefix string) Option {
	return func(o *loadOptions) {
		o.envPrefix = strings.TrimRight(strings.ToUpper(strings.TrimSpace(prefix)), "_")
	}
}

// WithAllowMissingFile allows Load to proceed using defaults and environment overrides when the YAML file does not exist.
func WithAllowMissingFile(allow bool) Option {
	return func(o *loadOptions) {
		o.allowMissingFile = allow
	}
}

// WithEnvLookup injects a custom environment variable lookup function (useful for tests).
func WithEnvLookup(fn func(string) (string, bool)) Option {
	return func(o *loadOptions) {
		if fn != nil {
			o.lookupEnv = fn
		}
	}
}

// Load reads an optional YAML file at path into target (a non-nil pointer to a struct)
// and applies environment variable overrides derived from struct yaml/env tags.
func Load(path string, target any, opts ...Option) error {
	if err := validateTarget(target); err != nil {
		return err
	}

	cfg := &loadOptions{
		lookupEnv: os.LookupEnv,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}

	if strings.TrimSpace(path) != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			if !(cfg.allowMissingFile && errors.Is(err, os.ErrNotExist)) {
				return fmt.Errorf("config: read file %q: %w", path, err)
			}
		} else if len(data) > 0 {
			if err := yaml.Unmarshal(data, target); err != nil {
				return fmt.Errorf("config: unmarshal yaml %q: %w", path, err)
			}
		}
	}

	return applyEnvOverrides(reflect.ValueOf(target).Elem(), cfg.envPrefix, cfg.lookupEnv)
}

// LoadBytes unmarshals YAML bytes into target and applies environment variable overrides.
func LoadBytes(data []byte, target any, opts ...Option) error {
	if err := validateTarget(target); err != nil {
		return err
	}

	cfg := &loadOptions{
		lookupEnv: os.LookupEnv,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}

	if len(data) > 0 {
		if err := yaml.Unmarshal(data, target); err != nil {
			return fmt.Errorf("config: unmarshal yaml: %w", err)
		}
	}

	return applyEnvOverrides(reflect.ValueOf(target).Elem(), cfg.envPrefix, cfg.lookupEnv)
}

func validateTarget(target any) error {
	if target == nil {
		return errors.New("config: target must be a non-nil pointer to struct")
	}
	v := reflect.ValueOf(target)
	if v.Kind() != reflect.Pointer || v.IsNil() || v.Elem().Kind() != reflect.Struct {
		return errors.New("config: target must be a non-nil pointer to struct")
	}
	return nil
}

var durationType = reflect.TypeOf(time.Duration(0))

func applyEnvOverrides(v reflect.Value, prefix string, lookup func(string) (string, bool)) error {
	t := v.Type()
	for i := 0; i < v.NumField(); i++ {
		fieldVal := v.Field(i)
		fieldType := t.Field(i)
		if !fieldVal.CanSet() {
			continue
		}

		// Handle anonymous embedded structs seamlessly.
		if fieldType.Anonymous && fieldVal.Kind() == reflect.Struct && fieldType.Type != durationType {
			if err := applyEnvOverrides(fieldVal, prefix, lookup); err != nil {
				return err
			}
			continue
		}

		envKey := buildEnvKey(prefix, fieldType)
		if envKey == "" {
			continue
		}

		// Recurse into nested structs (excluding time.Duration and time.Time).
		if fieldVal.Kind() == reflect.Struct && fieldType.Type != durationType && fieldType.Type != reflect.TypeOf(time.Time{}) {
			if err := applyEnvOverrides(fieldVal, envKey, lookup); err != nil {
				return err
			}
			continue
		}

		// Recurse into pointer-to-struct if already initialized.
		if fieldVal.Kind() == reflect.Pointer && fieldType.Type.Elem().Kind() == reflect.Struct {
			if !fieldVal.IsNil() {
				if err := applyEnvOverrides(fieldVal.Elem(), envKey, lookup); err != nil {
					return err
				}
			}
			continue
		}

		raw, ok := lookup(envKey)
		if filePath, hasFile := lookup(envKey + "_FILE"); hasFile && strings.TrimSpace(filePath) != "" {
			if data, err := os.ReadFile(strings.TrimSpace(filePath)); err == nil {
				if trimmed := strings.TrimSpace(string(data)); trimmed != "" {
					raw = trimmed
					ok = true
				}
			}
		}
		if !ok {
			continue
		}
		if err := setFieldFromString(fieldVal, raw); err != nil {
			return fmt.Errorf("config: env %s=%q: %w", envKey, raw, err)
		}
	}
	return nil
}

func buildEnvKey(prefix string, f reflect.StructField) string {
	// Explicit env tag takes highest precedence (exact name if non-empty, "-" to skip).
	if envTag, ok := f.Tag.Lookup("env"); ok {
		envTag = strings.TrimSpace(envTag)
		if envTag == "-" {
			return ""
		}
		if envTag != "" {
			if prefix != "" {
				return prefix + "_" + strings.ToUpper(envTag)
			}
			return strings.ToUpper(envTag)
		}
	}

	name := f.Name
	if yamlTag, ok := f.Tag.Lookup("yaml"); ok {
		parts := strings.Split(yamlTag, ",")
		tagName := strings.TrimSpace(parts[0])
		if tagName == "-" {
			return ""
		}
		if tagName != "" {
			name = tagName
		}
	}

	key := strings.ToUpper(strings.ReplaceAll(name, "-", "_"))
	if prefix != "" {
		return prefix + "_" + key
	}
	return key
}

func setFieldFromString(field reflect.Value, raw string) error {
	if field.Type() == durationType {
		d, err := time.ParseDuration(strings.TrimSpace(raw))
		if err != nil {
			return err
		}
		field.SetInt(int64(d))
		return nil
	}

	switch field.Kind() {
	case reflect.String:
		field.SetString(raw)
		return nil
	case reflect.Bool:
		b, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return err
		}
		field.SetBool(b)
		return nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n, err := strconv.ParseInt(strings.TrimSpace(raw), 10, field.Type().Bits())
		if err != nil {
			return err
		}
		field.SetInt(n)
		return nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, err := strconv.ParseUint(strings.TrimSpace(raw), 10, field.Type().Bits())
		if err != nil {
			return err
		}
		field.SetUint(n)
		return nil
	case reflect.Float32, reflect.Float64:
		n, err := strconv.ParseFloat(strings.TrimSpace(raw), field.Type().Bits())
		if err != nil {
			return err
		}
		field.SetFloat(n)
		return nil
	case reflect.Slice:
		if field.Type().Elem().Kind() == reflect.String {
			trimmed := strings.TrimSpace(raw)
			if trimmed == "" {
				field.Set(reflect.MakeSlice(field.Type(), 0, 0))
				return nil
			}
			parts := strings.Split(trimmed, ",")
			out := make([]string, 0, len(parts))
			for _, p := range parts {
				if s := strings.TrimSpace(p); s != "" {
					out = append(out, s)
				}
			}
			field.Set(reflect.ValueOf(out))
			return nil
		}
	}

	return fmt.Errorf("unsupported field type %s", field.Type())
}
