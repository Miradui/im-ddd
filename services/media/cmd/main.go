package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	mediav1 "github.com/hxf/im-ddd/api/gen/go/media/v1"
	"github.com/hxf/im-ddd/pkg/config"
	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/pkg/obs"
	pgstorage "github.com/hxf/im-ddd/pkg/storage/postgres"
	grpcadapter "github.com/hxf/im-ddd/services/media/internal/adapter/inbound/grpc"
	minioadapter "github.com/hxf/im-ddd/services/media/internal/adapter/outbound/minio"
	pgadapter "github.com/hxf/im-ddd/services/media/internal/adapter/outbound/postgres"
	"github.com/hxf/im-ddd/services/media/internal/domain/model"
	"github.com/hxf/im-ddd/services/media/internal/usecase/command"
	"github.com/hxf/im-ddd/services/media/internal/usecase/query"
)

type uuidGenerator struct{}

func (uuidGenerator) NewID() string {
	return uuid.NewString()
}

type runtimeConfig struct {
	GRPCAddr       string
	AdminAddr      string
	PGDSN               string
	MinIOEndpoint       string
	MinIOPublicEndpoint string
	MinIOAccessKey      string
	MinIOSecretKey string
	MinIOBucket    string
	MinIOUseSSL    bool
	MaxSizeBytes   uint64
	LogLevel       string
}

func loadRuntimeConfig() runtimeConfig {
	useSSL := false
	if raw := strings.TrimSpace(os.Getenv("MINIO_USE_SSL")); raw != "" {
		if parsed, err := strconv.ParseBool(raw); err == nil {
			useSSL = parsed
		}
	}

	maxSize := model.DefaultMaxSizeBytes
	if raw := strings.TrimSpace(os.Getenv("MEDIA_MAX_SIZE_BYTES")); raw != "" {
		if parsed, err := strconv.ParseUint(raw, 10, 64); err == nil && parsed > 0 {
			maxSize = parsed
		}
	}

	return runtimeConfig{
		GRPCAddr:            envOrDefault("MEDIA_GRPC_ADDR", ":9108"),
		AdminAddr:           envOrDefault("MEDIA_ADMIN_ADDR", ":19108"),
		PGDSN:               config.ResolvePostgresDSN("im_media", "postgres://im_user:im_pass@127.0.0.1:5432/im_media?sslmode=disable"),
		MinIOEndpoint:       envOrDefault("MINIO_ENDPOINT", "127.0.0.1:9000"),
		MinIOPublicEndpoint: strings.TrimSpace(os.Getenv("MINIO_PUBLIC_ENDPOINT")),
		MinIOAccessKey:      config.ResolveSecret("MINIO_ACCESS_KEY", "im_minio"),
		MinIOSecretKey:      config.ResolveSecret("MINIO_SECRET_KEY", "im_minio_pass"),
		MinIOBucket:         envOrDefault("MINIO_BUCKET", "im-media"),
		MinIOUseSSL:         useSSL,
		MaxSizeBytes:        maxSize,
		LogLevel:            envOrDefault("LOG_LEVEL", "info"),
	}
}

func envOrDefault(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func main() {
	cfg := loadRuntimeConfig()
	logger := obs.NewLogger(config.LogConfig{
		Level:       cfg.LogLevel,
		Format:      "json",
		ServiceName: "media-svc",
	})
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg, logger); err != nil {
		logger.Error("media service exited with error", slog.Any("error", err))
		os.Exit(1)
	}
	logger.Info("media service stopped gracefully")
}

func run(ctx context.Context, cfg runtimeConfig, logger *slog.Logger) error {
	shutdownTracer, err := obs.InitTracer(ctx, "media-svc")
	if err != nil {
		logger.Warn("media-svc: failed to initialize OpenTelemetry tracer", slog.Any("error", err))
	} else {
		defer func() {
			tCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := shutdownTracer(tCtx); err != nil {
				logger.Warn("media-svc: failed to shutdown OpenTelemetry tracer", slog.Any("error", err))
			}
		}()
	}

	initCtx, cancelInit := context.WithTimeout(ctx, 15*time.Second)
	defer cancelInit()

	pool, err := pgstorage.NewPool(initCtx, config.PostgresConfig{
		DSN:      cfg.PGDSN,
		MaxConns: 20,
		MinConns: 2,
	})
	if err != nil {
		return fmt.Errorf("init postgres: %w", err)
	}
	defer pool.Close()

	repo := pgadapter.NewMediaAssetRepository(pool)
	if err := repo.EnsureInstantUploadCompatibility(initCtx); err != nil {
		logger.Warn("failed to adjust legacy object_key unique constraint", slog.Any("error", err))
	}

	objectStore, err := minioadapter.NewStore(initCtx, minioadapter.Config{
		Endpoint:       cfg.MinIOEndpoint,
		PublicEndpoint: cfg.MinIOPublicEndpoint,
		AccessKey:      cfg.MinIOAccessKey,
		SecretKey:      cfg.MinIOSecretKey,
		Bucket:         cfg.MinIOBucket,
		UseSSL:         cfg.MinIOUseSSL,
	})
	if err != nil {
		return fmt.Errorf("init minio: %w", err)
	}

	// Use cases
	cmdHandler := command.NewHandler(repo, objectStore, uuidGenerator{}, ddd.SystemClock{}, cfg.MaxSizeBytes)
	queryHandler := query.NewHandler(repo, objectStore)

	// Admin HTTP server (/healthz, /readyz, /metrics)
	adminSrv, err := obs.StartAdminServer(ctx, obs.AdminServerConfig{
		Addr:   cfg.AdminAddr,
		Logger: logger,
		ReadinessCheck: func(rctx context.Context) error {
			if err := pgstorage.HealthCheck(rctx, pool); err != nil {
				return err
			}
			return objectStore.HealthCheck(rctx)
		},
	})
	if err != nil {
		return fmt.Errorf("start admin server: %w", err)
	}
	defer func() { <-adminSrv.Done() }()

	// Inbound gRPC server
	lis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen grpc %s: %w", cfg.GRPCAddr, err)
	}

	grpcServer := grpc.NewServer(grpc.StatsHandler(obs.GRPCServerStatsHandler()))
	mediav1.RegisterMediaServiceServer(grpcServer, grpcadapter.NewServer(cmdHandler, queryHandler))
	reflection.Register(grpcServer)

	var wg sync.WaitGroup
	errCh := make(chan error, 1)

	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("media gRPC server started",
			slog.String("grpc_addr", lis.Addr().String()),
			slog.String("admin_addr", adminSrv.Addr()),
			slog.String("minio_endpoint", cfg.MinIOEndpoint),
			slog.String("minio_public_endpoint", cfg.MinIOPublicEndpoint),
			slog.String("minio_bucket", cfg.MinIOBucket),
			slog.Uint64("max_size_bytes", cfg.MaxSizeBytes),
		)
		if serveErr := grpcServer.Serve(lis); serveErr != nil && !errors.Is(serveErr, grpc.ErrServerStopped) {
			errCh <- fmt.Errorf("grpc server: %w", serveErr)
		}
	}()

	var exitErr error
	select {
	case <-ctx.Done():
	case exitErr = <-errCh:
	}

	stopped := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		grpcServer.Stop()
	}

	wg.Wait()
	return exitErr
}
