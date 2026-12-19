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

	groupv1 "github.com/hxf/im-ddd/api/gen/go/group/v1"
	"github.com/hxf/im-ddd/pkg/config"
	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/pkg/idgen"
	pkgkafka "github.com/hxf/im-ddd/pkg/mq/kafka"
	"github.com/hxf/im-ddd/pkg/obs"
	"github.com/hxf/im-ddd/pkg/outbox"
	pgstorage "github.com/hxf/im-ddd/pkg/storage/postgres"
	redisstorage "github.com/hxf/im-ddd/pkg/storage/redis"
	grpcadapter "github.com/hxf/im-ddd/services/group/internal/adapter/inbound/grpc"
	kafkaadapter "github.com/hxf/im-ddd/services/group/internal/adapter/outbound/kafka"
	pgadapter "github.com/hxf/im-ddd/services/group/internal/adapter/outbound/postgres"
	redisadapter "github.com/hxf/im-ddd/services/group/internal/adapter/outbound/redis"
	"github.com/hxf/im-ddd/services/group/internal/domain/model"
	"github.com/hxf/im-ddd/services/group/internal/usecase/command"
	"github.com/hxf/im-ddd/services/group/internal/usecase/query"
)

type runtimeConfig struct {
	GRPCAddr              string
	AdminAddr             string
	PGDSN                 string
	RedisAddr             string
	RedisPassword         string
	KafkaBrokers          []string
	ReadFanoutThreshold   uint32
	WriteFanoutHysteresis uint32
	WorkerID              uint16
	LogLevel              string
}

func resolveFanoutThresholds(lookup func(string) (string, bool)) (readThreshold uint32, writeHysteresis uint32) {
	readThreshold = model.DefaultReadFanoutThreshold
	writeHysteresis = model.DefaultWriteFanoutHysteresis

	if raw, ok := lookup("GROUP_READ_FANOUT_THRESHOLD"); ok {
		if trimmed := strings.TrimSpace(raw); trimmed != "" {
			if parsed, err := strconv.ParseUint(trimmed, 10, 32); err == nil && parsed > 0 {
				readThreshold = uint32(parsed)
			}
		}
	}

	hysteresisExplicit := false
	if raw, ok := lookup("GROUP_WRITE_FANOUT_HYSTERESIS"); ok {
		if trimmed := strings.TrimSpace(raw); trimmed != "" {
			if parsed, err := strconv.ParseUint(trimmed, 10, 32); err == nil && parsed > 0 {
				writeHysteresis = uint32(parsed)
				hysteresisExplicit = true
			}
		}
	}

	if !hysteresisExplicit && readThreshold <= model.DefaultWriteFanoutHysteresis {
		if readThreshold > 2 {
			writeHysteresis = readThreshold - 2
		} else {
			writeHysteresis = 1
		}
	}
	return readThreshold, writeHysteresis
}

func loadRuntimeConfig() runtimeConfig {
	workerID := uint16(7)
	if raw := strings.TrimSpace(os.Getenv("SNOWFLAKE_WORKER_ID")); raw != "" {
		if parsed, err := strconv.ParseUint(raw, 10, 16); err == nil && parsed <= uint64(idgen.MaxWorkerID) {
			workerID = uint16(parsed)
		}
	}

	readThreshold, writeHysteresis := resolveFanoutThresholds(os.LookupEnv)

	brokersRaw := envOrDefault("KAFKA_BROKERS", "127.0.0.1:19092")
	var brokers []string
	for _, b := range strings.Split(brokersRaw, ",") {
		if trimmed := strings.TrimSpace(b); trimmed != "" {
			brokers = append(brokers, trimmed)
		}
	}

	return runtimeConfig{
		GRPCAddr:              envOrDefault("GROUP_GRPC_ADDR", ":9107"),
		AdminAddr:             envOrDefault("GROUP_ADMIN_ADDR", ":19107"),
		PGDSN:                 config.ResolvePostgresDSN("im_group", "postgres://im_user:im_pass@127.0.0.1:5432/im_group?sslmode=disable"),
		RedisAddr:             envOrDefault("REDIS_ADDR", "127.0.0.1:6379"),
		RedisPassword:         config.ResolveSecret("REDIS_PASSWORD", ""),
		KafkaBrokers:          brokers,
		ReadFanoutThreshold:   readThreshold,
		WriteFanoutHysteresis: writeHysteresis,
		WorkerID:              workerID,
		LogLevel:              envOrDefault("LOG_LEVEL", "info"),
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
		ServiceName: "group-svc",
	})
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg, logger); err != nil {
		logger.Error("group service exited with error", slog.Any("error", err))
		os.Exit(1)
	}
	logger.Info("group service stopped gracefully")
}

func run(ctx context.Context, cfg runtimeConfig, logger *slog.Logger) error {
	shutdownTracer, err := obs.InitTracer(ctx, "group-svc")
	if err != nil {
		logger.Warn("group-svc: failed to initialize OpenTelemetry tracer", slog.Any("error", err))
	} else {
		defer func() {
			tCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := shutdownTracer(tCtx); err != nil {
				logger.Warn("group-svc: failed to shutdown OpenTelemetry tracer", slog.Any("error", err))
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
		ClientID: "group-svc-producer",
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
	groupRepo := pgadapter.NewGroupRepository(pool)
	memberRepo := pgadapter.NewGroupMemberRepository(pool)
	txManager := pgstorage.NewTxManager(pool)
	outboxStore := outbox.NewPostgresStore(pool)
	outboxWriter := pgadapter.NewOutboxWriter(outboxStore)
	groupCache := redisadapter.NewGroupCache(redisClient)

	relay, err := kafkaadapter.NewOutboxRelay(outboxStore, producer, logger)
	if err != nil {
		return fmt.Errorf("init outbox relay: %w", err)
	}

	// Use cases
	clock := ddd.SystemClock{}
	cmdHandler := command.NewHandler(
		groupRepo,
		memberRepo,
		groupCache,
		outboxWriter,
		relay,
		snowflake,
		txManager,
		command.ScalingConfig{
			MaxMembers:            model.DefaultMaxMembers,
			ReadFanoutThreshold:   cfg.ReadFanoutThreshold,
			WriteFanoutHysteresis: cfg.WriteFanoutHysteresis,
		},
		clock,
		logger,
	)
	queryHandler := query.NewHandler(groupRepo, memberRepo, memberRepo, groupCache, clock, logger)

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
	groupv1.RegisterGroupServiceServer(grpcServer, grpcadapter.NewServer(cmdHandler, queryHandler))
	reflection.Register(grpcServer)

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	var wg sync.WaitGroup
	errCh := make(chan error, 2)

	// Start Outbox RelayWorker
	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("group outbox relay worker started")
		if relayErr := relay.Run(runCtx); relayErr != nil {
			errCh <- fmt.Errorf("outbox relay: %w", relayErr)
		}
	}()

	// Start gRPC Server
	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("group gRPC server started",
			slog.String("grpc_addr", lis.Addr().String()),
			slog.String("admin_addr", adminSrv.Addr()),
			slog.Uint64("read_fanout_threshold", uint64(cfg.ReadFanoutThreshold)),
			slog.Uint64("write_fanout_hysteresis", uint64(cfg.WriteFanoutHysteresis)),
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
