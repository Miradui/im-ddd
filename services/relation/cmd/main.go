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

	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	relationv1 "github.com/hxf/im-ddd/api/gen/go/relation/v1"
	"github.com/hxf/im-ddd/pkg/config"
	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/pkg/idgen"
	pkgkafka "github.com/hxf/im-ddd/pkg/mq/kafka"
	"github.com/hxf/im-ddd/pkg/obs"
	"github.com/hxf/im-ddd/pkg/outbox"
	pgstorage "github.com/hxf/im-ddd/pkg/storage/postgres"
	redisstorage "github.com/hxf/im-ddd/pkg/storage/redis"
	grpcadapter "github.com/hxf/im-ddd/services/relation/internal/adapter/inbound/grpc"
	kafkaadapter "github.com/hxf/im-ddd/services/relation/internal/adapter/outbound/kafka"
	pgadapter "github.com/hxf/im-ddd/services/relation/internal/adapter/outbound/postgres"
	"github.com/hxf/im-ddd/services/relation/internal/usecase/command"
	"github.com/hxf/im-ddd/services/relation/internal/usecase/query"
)

type runtimeConfig struct {
	GRPCAddr      string
	AdminAddr     string
	PGDSN         string
	RedisAddr     string
	RedisPassword string
	KafkaBrokers  []string
	RequireFriend bool
	WorkerID      uint16
	LogLevel      string
}

func loadRuntimeConfig() runtimeConfig {
	workerID := uint16(6)
	if raw := strings.TrimSpace(os.Getenv("SNOWFLAKE_WORKER_ID")); raw != "" {
		if parsed, err := strconv.ParseUint(raw, 10, 16); err == nil && parsed <= uint64(idgen.MaxWorkerID) {
			workerID = uint16(parsed)
		}
	}

	requireFriend := false
	if raw := strings.TrimSpace(os.Getenv("RELATION_REQUIRE_FRIEND")); raw != "" {
		if parsed, err := strconv.ParseBool(raw); err == nil {
			requireFriend = parsed
		}
	}

	brokersRaw := envOrDefault("KAFKA_BROKERS", "127.0.0.1:19092")
	var brokers []string
	for _, b := range strings.Split(brokersRaw, ",") {
		if trimmed := strings.TrimSpace(b); trimmed != "" {
			brokers = append(brokers, trimmed)
		}
	}

	return runtimeConfig{
		GRPCAddr:      envOrDefault("RELATION_GRPC_ADDR", ":9106"),
		AdminAddr:     envOrDefault("RELATION_ADMIN_ADDR", ":19106"),
		PGDSN:         config.ResolvePostgresDSN("im_relation", "postgres://im_user:im_pass@127.0.0.1:5432/im_relation?sslmode=disable"),
		RedisAddr:     envOrDefault("REDIS_ADDR", "127.0.0.1:6379"),
		RedisPassword: config.ResolveSecret("REDIS_PASSWORD", ""),
		KafkaBrokers:  brokers,
		RequireFriend: requireFriend,
		WorkerID:      workerID,
		LogLevel:      envOrDefault("LOG_LEVEL", "info"),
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
		ServiceName: "relation-svc",
	})
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg, logger); err != nil {
		logger.Error("relation service exited with error", slog.Any("error", err))
		os.Exit(1)
	}
	logger.Info("relation service stopped gracefully")
}

func run(ctx context.Context, cfg runtimeConfig, logger *slog.Logger) error {
	shutdownTracer, err := obs.InitTracer(ctx, "relation-svc")
	if err != nil {
		logger.Warn("relation-svc: failed to initialize OpenTelemetry tracer", slog.Any("error", err))
	} else {
		defer func() {
			tCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := shutdownTracer(tCtx); err != nil {
				logger.Warn("relation-svc: failed to shutdown OpenTelemetry tracer", slog.Any("error", err))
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

	producer, err := pkgkafka.NewProducer(config.KafkaConfig{
		Brokers:  cfg.KafkaBrokers,
		ClientID: "relation-svc-producer",
	})
	if err != nil {
		return fmt.Errorf("init kafka producer: %w", err)
	}
	defer producer.Close()

	snowflake, err := idgen.NewSnowflake(cfg.WorkerID)
	if err != nil {
		return fmt.Errorf("init snowflake: %w", err)
	}

	// Outbound adapters
	reqRepo := pgadapter.NewFriendRequestRepository(pool)
	contactRepo := pgadapter.NewContactRelationRepository(pool, reqRepo)
	txManager := pgstorage.NewTxManager(pool)
	outboxStore := outbox.NewPostgresStore(pool)
	outboxWriter := pgadapter.NewOutboxWriter(outboxStore)

	relay, err := kafkaadapter.NewOutboxRelay(outboxStore, producer, logger)
	if err != nil {
		return fmt.Errorf("init outbox relay: %w", err)
	}

	// Use cases
	clock := ddd.SystemClock{}
	cmdHandler := command.NewHandler(
		reqRepo,
		contactRepo,
		outboxWriter,
		relay,
		snowflake,
		txManager,
		clock,
	)
	queryHandler := query.NewHandler(contactRepo, contactRepo, cfg.RequireFriend)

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
	relationv1.RegisterRelationServiceServer(grpcServer, grpcadapter.NewServer(cmdHandler, queryHandler))
	reflection.Register(grpcServer)

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	var wg sync.WaitGroup
	errCh := make(chan error, 2)

	// Start Outbox RelayWorker
	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("relation outbox relay worker started")
		if relayErr := relay.Run(runCtx); relayErr != nil {
			errCh <- fmt.Errorf("outbox relay: %w", relayErr)
		}
	}()

	// Start gRPC Server
	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("relation gRPC server started",
			slog.String("grpc_addr", lis.Addr().String()),
			slog.String("admin_addr", adminSrv.Addr()),
			slog.Bool("require_friend", cfg.RequireFriend),
		)
		if serveErr := grpcServer.Serve(lis); serveErr != nil && !errors.Is(serveErr, grpc.ErrServerStopped) {
			errCh <- fmt.Errorf("grpc server: %w", serveErr)
		}
	}()

	var exitErr error
	select {
	case <-ctx.Done():
	case exitErr = <-errCh:
		cancelRun()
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
