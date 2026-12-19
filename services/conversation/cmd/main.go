package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/reflection"

	conversationv1 "github.com/hxf/im-ddd/api/gen/go/conversation/v1"
	groupv1 "github.com/hxf/im-ddd/api/gen/go/group/v1"
	"github.com/hxf/im-ddd/pkg/config"
	"github.com/hxf/im-ddd/pkg/ddd"
	pkgkafka "github.com/hxf/im-ddd/pkg/mq/kafka"
	"github.com/hxf/im-ddd/pkg/obs"
	"github.com/hxf/im-ddd/pkg/outbox"
	pgstorage "github.com/hxf/im-ddd/pkg/storage/postgres"
	redisstorage "github.com/hxf/im-ddd/pkg/storage/redis"
	grpcadapter "github.com/hxf/im-ddd/services/conversation/internal/adapter/inbound/grpc"
	"github.com/hxf/im-ddd/services/conversation/internal/adapter/inbound/subscriber"
	"github.com/hxf/im-ddd/services/conversation/internal/adapter/outbound/acl"
	kafkaadapter "github.com/hxf/im-ddd/services/conversation/internal/adapter/outbound/kafka"
	pgadapter "github.com/hxf/im-ddd/services/conversation/internal/adapter/outbound/postgres"
	redisadapter "github.com/hxf/im-ddd/services/conversation/internal/adapter/outbound/redis"
	"github.com/hxf/im-ddd/services/conversation/internal/domain/service"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/command"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/port/outbound"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/query"
)

type runtimeConfig struct {
	GRPCAddr      string
	AdminAddr     string
	PGDSN         string
	RedisAddr     string
	RedisPassword string
	KafkaBrokers  []string
	GroupAddr     string
	LogLevel      string
}

func loadRuntimeConfig() runtimeConfig {
	brokersRaw := envOrDefault("KAFKA_BROKERS", "127.0.0.1:19092")
	var brokers []string
	for _, b := range strings.Split(brokersRaw, ",") {
		if trimmed := strings.TrimSpace(b); trimmed != "" {
			brokers = append(brokers, trimmed)
		}
	}
	return runtimeConfig{
		GRPCAddr:      envOrDefault("CONVERSATION_GRPC_ADDR", ":9103"),
		AdminAddr:     envOrDefault("CONVERSATION_ADMIN_ADDR", ":19103"),
		PGDSN:         config.ResolvePostgresDSN("im_conversation", "postgres://im_user:im_pass@127.0.0.1:5432/im_conversation?sslmode=disable"),
		RedisAddr:     envOrDefault("REDIS_ADDR", "127.0.0.1:6379"),
		RedisPassword: config.ResolveSecret("REDIS_PASSWORD", ""),
		KafkaBrokers:  brokers,
		GroupAddr:     envOrDefault("GROUP_ADDR", "127.0.0.1:9107"),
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
		ServiceName: "conversation-svc",
	})
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg, logger); err != nil {
		logger.Error("conversation service exited with error", slog.Any("error", err))
		os.Exit(1)
	}
	logger.Info("conversation service stopped gracefully")
}

func run(ctx context.Context, cfg runtimeConfig, logger *slog.Logger) error {
	shutdownTracer, err := obs.InitTracer(ctx, "conversation-svc")
	if err != nil {
		logger.Warn("conversation-svc: failed to initialize OpenTelemetry tracer", slog.Any("error", err))
	} else {
		defer func() {
			tCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := shutdownTracer(tCtx); err != nil {
				logger.Warn("conversation-svc: failed to shutdown OpenTelemetry tracer", slog.Any("error", err))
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
		ClientID: "conversation-svc-producer",
	})
	if err != nil {
		return fmt.Errorf("init kafka producer: %w", err)
	}
	defer producer.Close()

	// Outbound adapters
	convRepo := pgadapter.NewConversationRepository(pool)
	consumedRepo := pgadapter.NewConsumedEventRepository(pool)
	txManager := pgstorage.NewTxManager(pool)
	outboxStore := outbox.NewPostgresStore(pool)
	outboxWriter := pgadapter.NewOutboxWriter(outboxStore)
	muteCache := redisadapter.NewMuteCache(redisClient)

	var groupDir outbound.GroupDirectory
	if trimmed := strings.TrimSpace(cfg.GroupAddr); trimmed != "" && !strings.EqualFold(trimmed, "disabled") {
		groupConn, err := grpc.NewClient(
			trimmed,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithStatsHandler(obs.GRPCClientStatsHandler()),
		)
		if err != nil {
			return fmt.Errorf("init group grpc client %s: %w", trimmed, err)
		}
		defer func() { _ = groupConn.Close() }()
		groupDir = acl.NewGroupDirectoryClient(groupv1.NewGroupServiceClient(groupConn), acl.DefaultRPCTimeout)
		logger.Info("group directory ACL client configured", slog.String("group_addr", trimmed))
	} else {
		logger.Info("group directory ACL client disabled")
	}

	relay, err := kafkaadapter.NewOutboxRelay(outboxStore, producer, logger)
	if err != nil {
		return fmt.Errorf("init outbox relay: %w", err)
	}

	// Use cases
	clock := ddd.SystemClock{}
	verGen := service.NewSyncVersionGenerator(clock)
	cmdHandler := command.NewHandler(
		convRepo,
		consumedRepo,
		outboxWriter,
		relay,
		muteCache,
		groupDir,
		txManager,
		verGen,
		clock,
		logger,
	)
	queryHandler := query.NewHandler(convRepo)

	// Inbound Kafka consumer group: [im.message.accepted, im.message.recalled] -> cg-conversation-updater
	updaterTopics := []string{subscriber.MessageAcceptedTopic, subscriber.MessageRecalledTopic}
	consumerGroup, err := pkgkafka.NewConsumerGroup(config.KafkaConfig{
		Brokers:       cfg.KafkaBrokers,
		ClientID:      "conversation-svc-consumer",
		ConsumerGroup: subscriber.ConsumerGroupName,
		EnableReplay:  true,
		Topics:        updaterTopics,
	}, logger)
	if err != nil {
		return fmt.Errorf("init kafka consumer group: %w", err)
	}
	defer consumerGroup.Close()

	msgAcceptedConsumer := subscriber.NewMessageAcceptedConsumer(cmdHandler, logger)

	// Inbound Kafka consumer group: im.group.events -> cg-conversation-group-sync
	groupEventsConsumerGroup, err := pkgkafka.NewConsumerGroup(config.KafkaConfig{
		Brokers:       cfg.KafkaBrokers,
		ClientID:      "conversation-svc-group-consumer",
		ConsumerGroup: subscriber.GroupEventsConsumerGroupName,
		EnableReplay:  true,
		Topics:        []string{subscriber.GroupEventsTopic},
	}, logger)
	if err != nil {
		return fmt.Errorf("init group events kafka consumer group: %w", err)
	}
	defer groupEventsConsumerGroup.Close()

	groupEventsConsumer := subscriber.NewGroupEventsConsumer(cmdHandler, logger)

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
	conversationv1.RegisterConversationServiceServer(grpcServer, grpcadapter.NewServer(cmdHandler, queryHandler))
	reflection.Register(grpcServer)

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	var wg sync.WaitGroup
	errCh := make(chan error, 4)

	// Start Outbox RelayWorker
	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("conversation outbox relay worker started")
		if relayErr := relay.Run(runCtx); relayErr != nil {
			errCh <- fmt.Errorf("outbox relay: %w", relayErr)
		}
	}()

	// Start Kafka ConsumerGroup ([im.message.accepted, im.message.recalled] -> cg-conversation-updater)
	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("conversation kafka consumer started",
			slog.String("consumer_group", subscriber.ConsumerGroupName),
			slog.Any("topics", updaterTopics),
		)
		if consumeErr := consumerGroup.Run(runCtx, msgAcceptedConsumer.HandleRecord); consumeErr != nil {
			errCh <- fmt.Errorf("kafka consumer: %w", consumeErr)
		}
	}()

	// Start Kafka ConsumerGroup (im.group.events -> cg-conversation-group-sync)
	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("conversation group events kafka consumer started",
			slog.String("consumer_group", subscriber.GroupEventsConsumerGroupName),
			slog.String("topic", subscriber.GroupEventsTopic),
		)
		if consumeErr := groupEventsConsumerGroup.Run(runCtx, groupEventsConsumer.HandleRecord); consumeErr != nil {
			errCh <- fmt.Errorf("group events kafka consumer: %w", consumeErr)
		}
	}()

	// Start gRPC Server
	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("conversation gRPC server started",
			slog.String("grpc_addr", lis.Addr().String()),
			slog.String("admin_addr", adminSrv.Addr()),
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
