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
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	identityv1 "github.com/hxf/im-ddd/api/gen/go/identity/v1"
	"github.com/hxf/im-ddd/pkg/config"
	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/pkg/idgen"
	"github.com/hxf/im-ddd/pkg/obs"
	pgstorage "github.com/hxf/im-ddd/pkg/storage/postgres"
	redisstorage "github.com/hxf/im-ddd/pkg/storage/redis"
	grpcadapter "github.com/hxf/im-ddd/services/identity/internal/adapter/inbound/grpc"
	pgadapter "github.com/hxf/im-ddd/services/identity/internal/adapter/outbound/postgres"
	redisadapter "github.com/hxf/im-ddd/services/identity/internal/adapter/outbound/redis"
	tokenadapter "github.com/hxf/im-ddd/services/identity/internal/adapter/outbound/token"
	"github.com/hxf/im-ddd/services/identity/internal/domain/service"
	"github.com/hxf/im-ddd/services/identity/internal/usecase/command"
	"github.com/hxf/im-ddd/services/identity/internal/usecase/query"
)

type runtimeConfig struct {
	GRPCAddr         string
	AdminAddr        string
	PGDSN            string
	RedisAddr        string
	RedisPassword    string
	KafkaBrokers     []string
	JWTPrivateKeyPEM string
	JWTIssuer        string
	WorkerID         uint16
	LogLevel         string
}

func loadRuntimeConfig() runtimeConfig {
	workerID := uint16(1)
	if raw := strings.TrimSpace(os.Getenv("SNOWFLAKE_WORKER_ID")); raw != "" {
		if parsed, err := strconv.ParseUint(raw, 10, 16); err == nil && parsed <= uint64(idgen.MaxWorkerID) {
			workerID = uint16(parsed)
		}
	}

	brokersRaw := envOrDefault("KAFKA_BROKERS", "127.0.0.1:19092")
	var brokers []string
	for _, b := range strings.Split(brokersRaw, ",") {
		if trimmed := strings.TrimSpace(b); trimmed != "" {
			brokers = append(brokers, trimmed)
		}
	}

	privPEM := config.ResolveSecret("JWT_PRIVATE_KEY_PEM", "")
	if strings.Contains(privPEM, `\n`) {
		privPEM = strings.ReplaceAll(privPEM, `\n`, "\n")
	}

	return runtimeConfig{
		GRPCAddr:         envOrDefault("IDENTITY_GRPC_ADDR", ":9101"),
		AdminAddr:        envOrDefault("IDENTITY_ADMIN_ADDR", ":19101"),
		PGDSN:            config.ResolvePostgresDSN("im_identity", "postgres://im_user:im_pass@127.0.0.1:5432/im_identity?sslmode=disable"),
		RedisAddr:        envOrDefault("REDIS_ADDR", "127.0.0.1:6379"),
		RedisPassword:    config.ResolveSecret("REDIS_PASSWORD", ""),
		KafkaBrokers:     brokers,
		JWTPrivateKeyPEM: privPEM,
		JWTIssuer:        envOrDefault("JWT_ISSUER", "im-identity"),
		WorkerID:         workerID,
		LogLevel:         envOrDefault("LOG_LEVEL", "info"),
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
		ServiceName: "identity-svc",
	})
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg, logger); err != nil {
		logger.Error("identity service exited with error", slog.Any("error", err))
		os.Exit(1)
	}
	logger.Info("identity service stopped gracefully")
}

func run(ctx context.Context, cfg runtimeConfig, logger *slog.Logger) error {
	shutdownTracer, err := obs.InitTracer(ctx, "identity-svc")
	if err != nil {
		logger.Warn("identity-svc: failed to initialize OpenTelemetry tracer", slog.Any("error", err))
	} else {
		defer func() {
			tCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := shutdownTracer(tCtx); err != nil {
				logger.Warn("identity-svc: failed to shutdown OpenTelemetry tracer", slog.Any("error", err))
			}
		}()
	}

	initCtx, cancelInit := context.WithTimeout(ctx, 10*time.Second)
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

	redisClient, err := redisstorage.NewClient(initCtx, config.RedisConfig{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
	})
	if err != nil {
		return fmt.Errorf("init redis: %w", err)
	}
	defer func() { _ = redisClient.Close() }()

	snowflake, err := idgen.NewSnowflake(cfg.WorkerID)
	if err != nil {
		return fmt.Errorf("init snowflake: %w", err)
	}

	tokenSvc, err := tokenadapter.NewJWTService(
		[]byte(cfg.JWTPrivateKeyPEM),
		cfg.JWTIssuer,
		tokenadapter.DefaultAccessTokenTTL,
		tokenadapter.DefaultRefreshTokenTTL,
	)
	if err != nil {
		return fmt.Errorf("init jwt service: %w", err)
	}
	if cfg.JWTPrivateKeyPEM == "" {
		logger.Warn("JWT_PRIVATE_KEY_PEM not set; generated ephemeral Ed25519 development keypair")
	}

	// Outbound adapters
	userRepo := pgadapter.NewUserRepository(pool)
	sessionRepo := pgadapter.NewSessionRepository(pool)
	txManager := pgstorage.NewTxManager(pool)
	revokedStore := redisadapter.NewRevokedTokenStore(redisClient)
	hasher := service.NewBcryptPasswordHasher(0)
	clock := ddd.SystemClock{}

	// Use cases
	cmdHandler := command.NewHandler(
		userRepo,
		sessionRepo,
		revokedStore,
		tokenSvc,
		snowflake,
		txManager,
		hasher,
		clock,
	)
	queryHandler := query.NewHandler(userRepo, tokenSvc)

	// Admin HTTP server (/healthz, /readyz, /metrics)
	adminSrv, err := obs.StartAdminServer(ctx, obs.AdminServerConfig{
		Addr:   cfg.AdminAddr,
		Logger: logger,
		ReadinessCheck: func(rctx context.Context) error {
			if err := pgstorage.HealthCheck(rctx, pool); err != nil {
				return err
			}
			return redisstorage.HealthCheck(rctx, redisClient)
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
	identityv1.RegisterIdentityServiceServer(grpcServer, grpcadapter.NewServer(cmdHandler, queryHandler))
	reflection.Register(grpcServer)

	errCh := make(chan error, 1)
	go func() {
		logger.Info("identity gRPC server started",
			slog.String("grpc_addr", lis.Addr().String()),
			slog.String("admin_addr", adminSrv.Addr()),
			slog.Any("kafka_brokers", cfg.KafkaBrokers),
		)
		if serveErr := grpcServer.Serve(lis); serveErr != nil && !errors.Is(serveErr, grpc.ErrServerStopped) {
			errCh <- serveErr
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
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
		return nil
	case serveErr := <-errCh:
		return serveErr
	}
}
