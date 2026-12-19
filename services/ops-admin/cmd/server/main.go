package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	pkgconfig "github.com/hxf/im-ddd/pkg/config"
	"github.com/hxf/im-ddd/pkg/obs"
	"github.com/hxf/im-ddd/services/ops-admin/internal/admin"
)

func main() {
	logger := obs.NewLogger(pkgconfig.LogConfig{
		Level:       envOr("LOG_LEVEL", "info"),
		Format:      "json",
		ServiceName: "ops-admin",
	})

	opToken := pkgconfig.ResolveSecret("OPS_ADMIN_TOKEN", "")
	if opToken == "" {
		logger.Error("ops-admin: OPS_ADMIN_TOKEN or OPS_ADMIN_TOKEN_FILE is required to start the authorized ops console")
		os.Exit(1)
	}

	collector := admin.NewLiveCollector(admin.CollectorConfig{
		EtcdEndpoints: splitCSV(envOr("ETCD_ENDPOINTS", "127.0.0.1:2379")),
		EtcdPrefix:    envOr("ETCD_PREFIX", "/im"),
		GatewayAdminAddrs: parseKV(envOr("OPS_GATEWAY_ADMIN_ADDRS", "gw-1=127.0.0.1:18081,gw-2=127.0.0.1:18082")),
		ServiceAdminAddrs: parseKV(envOr("OPS_SERVICE_ADMIN_ADDRS",
			"identity-svc=127.0.0.1:19101,message-svc=127.0.0.1:19102,conversation-svc=127.0.0.1:19103,presence-svc=127.0.0.1:19104,delivery-svc=127.0.0.1:19105,relation-svc=127.0.0.1:19106,group-svc=127.0.0.1:19107,media-svc=127.0.0.1:19108,search-svc=127.0.0.1:19109,push-svc=127.0.0.1:19110,api-gateway=127.0.0.1:8080")),
		MongoURI:        pkgconfig.ResolveSecret("MONGO_URI", "mongodb://127.0.0.1:27017/im_message?replicaSet=rs0&directConnection=true"),
		MongoDB:         envOr("MONGO_DB", "im_message"),
		PGBaseDSN:       pkgconfig.ResolveSecret("PG_BASE_DSN", "postgres://im_user:im_pass@127.0.0.1:5432"),
		RedisAddr:       envOr("REDIS_ADDR", "127.0.0.1:6379"),
		RedisPassword:   pkgconfig.ResolveSecret("REDIS_PASSWORD", ""),
		KafkaBrokers:    splitCSV(envOr("KAFKA_BROKERS", "127.0.0.1:19092")),
		MinIOEndpoint:   envOr("MINIO_ENDPOINT", "127.0.0.1:9000"),
		MinIOAccessKey:  pkgconfig.ResolveSecret("MINIO_ACCESS_KEY", "im_minio"),
		MinIOSecretKey:  pkgconfig.ResolveSecret("MINIO_SECRET_KEY", "im_minio_pass"),
		MinIOBucket:     envOr("MINIO_BUCKET", "im-media"),
		JaegerUIURL:     envOr("JAEGER_UI_URL", "http://127.0.0.1:16686"),
		PrometheusUIURL: envOr("PROMETHEUS_UI_URL", "http://127.0.0.1:9090"),
		GrafanaUIURL:    envOr("GRAFANA_UI_URL", "http://127.0.0.1:3000"),
	})

	srv := admin.NewServer(admin.Config{
		OperatorToken: opToken,
		ViewerToken:   pkgconfig.ResolveSecret("OPS_VIEWER_TOKEN", ""),
		AuditLogPath:  envOr("OPS_AUDIT_LOG_PATH", ""),
		Logger:        logger,
		Provider:      collector,
	})

	tlsCfg, err := pkgconfig.LoadTLSFromEnv("OPS_").BuildServerTLSConfig()
	if err != nil {
		logger.Error("ops-admin: build tls config failed", slog.Any("error", err))
		os.Exit(1)
	}

	addr := envOr("OPS_ADMIN_ADDR", ":18090")
	httpSrv := &http.Server{
		Addr:              addr,
		Handler:           srv.Handler(),
		TLSConfig:         tlsCfg,
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		logger.Info("ops-admin: HTTP console started",
			slog.String("addr", addr),
			slog.Bool("tls_enabled", tlsCfg != nil),
		)
		var serveErr error
		if tlsCfg != nil {
			serveErr = httpSrv.ListenAndServeTLS("", "")
		} else {
			serveErr = httpSrv.ListenAndServe()
		}
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			logger.Error("ops-admin: server error", slog.Any("error", serveErr))
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)
	logger.Info("ops-admin: stopped")
}

func envOr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func splitCSV(raw string) []string {
	var out []string
	for _, p := range strings.Split(raw, ",") {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func parseKV(raw string) map[string]string {
	m := make(map[string]string)
	for _, pair := range strings.Split(raw, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(pair), "=")
		if ok && strings.TrimSpace(k) != "" && strings.TrimSpace(v) != "" {
			m[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return m
}
