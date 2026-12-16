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
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/reflection"

	groupv1 "github.com/hxf/im-ddd/api/gen/go/group/v1"
	mediav1 "github.com/hxf/im-ddd/api/gen/go/media/v1"
	messagev1 "github.com/hxf/im-ddd/api/gen/go/message/v1"
	relationv1 "github.com/hxf/im-ddd/api/gen/go/relation/v1"
	"github.com/hxf/im-ddd/pkg/config"
	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/pkg/idgen"
	"github.com/hxf/im-ddd/pkg/obs"
	"github.com/hxf/im-ddd/pkg/outbox"
	pkgmongo "github.com/hxf/im-ddd/pkg/storage/mongo"
	pkgredis "github.com/hxf/im-ddd/pkg/storage/redis"
	inboundgrpc "github.com/hxf/im-ddd/services/message/internal/adapter/inbound/grpc"
	"github.com/hxf/im-ddd/services/message/internal/adapter/outbound/acl"
	outboundkafka "github.com/hxf/im-ddd/services/message/internal/adapter/outbound/kafka"
	outboundmongo "github.com/hxf/im-ddd/services/message/internal/adapter/outbound/mongo"
	outboundredis "github.com/hxf/im-ddd/services/message/internal/adapter/outbound/redis"
	"github.com/hxf/im-ddd/services/message/internal/domain/model"
	"github.com/hxf/im-ddd/services/message/internal/usecase/command"
	"github.com/hxf/im-ddd/services/message/internal/usecase/port/outbound"
	"github.com/hxf/im-ddd/services/message/internal/usecase/query"
)

type serviceConfig struct {
	GRPCAddr           string        `yaml:"grpc_addr" env:"MESSAGE_GRPC_ADDR"`
	AdminAddr          string        `yaml:"admin_addr" env:"MESSAGE_ADMIN_ADDR"`
	MongoURI           string        `yaml:"mongo_uri" env:"MONGO_URI"`
	MongoDB            string        `yaml:"mongo_db" env:"MONGO_DB"`
	RedisAddr          string        `yaml:"redis_addr" env:"REDIS_ADDR"`
	RedisPassword      string        `yaml:"redis_password" env:"REDIS_PASSWORD"`
	RedisDB            int           `yaml:"redis_db" env:"REDIS_DB"`
	KafkaBrokers       []string      `yaml:"kafka_brokers" env:"KAFKA_BROKERS"`
	RelationAddr       string        `yaml:"relation_addr" env:"RELATION_ADDR"`
	GroupAddr          string        `yaml:"group_addr" env:"GROUP_ADDR"`
	MediaAddr          string        `yaml:"media_addr" env:"MEDIA_ADDR"`
	WorkerID           uint16        `yaml:"worker_id" env:"WORKER_ID"`
	RecallWindow       time.Duration `yaml:"recall_window" env:"RECALL_WINDOW"`
	IdempotencyTTL     time.Duration `yaml:"idempotency_ttl" env:"IDEMPOTENCY_TTL"`
	OutboxPollInterval time.Duration `yaml:"outbox_poll_interval" env:"OUTBOX_POLL_INTERVAL"`
	OutboxBatchSize    int           `yaml:"outbox_batch_size" env:"OUTBOX_BATCH_SIZE"`
	OutboxLease        time.Duration `yaml:"outbox_lease_duration" env:"OUTBOX_LEASE_DURATION"`
	SeqAllocatorMode   string        `yaml:"seq_allocator_mode" env:"SEQ_ALLOCATOR_MODE"`
	SeqSegmentStep     uint64        `yaml:"seq_segment_step" env:"SEQ_SEGMENT_STEP"`
	LogLevel           string        `yaml:"log_level" env:"LOG_LEVEL"`
	LogFormat          string        `yaml:"log_format" env:"LOG_FORMAT"`
}

func defaultConfig() serviceConfig {
	return serviceConfig{
		GRPCAddr:           ":9102",
		AdminAddr:          ":19102",
		MongoURI:           "mongodb://127.0.0.1:27017/im_message?replicaSet=rs0&directConnection=true",
		MongoDB:            "im_message",
		RedisAddr:          "127.0.0.1:6379",
		KafkaBrokers:       []string{"127.0.0.1:19092"},
		RelationAddr:       "127.0.0.1:9106",
		GroupAddr:          "127.0.0.1:9107",
		MediaAddr:          "127.0.0.1:9108",
		WorkerID:           1,
		RecallWindow:       model.DefaultRecallWindow,
		IdempotencyTTL:     10 * time.Minute,
		OutboxPollInterval: 50 * time.Millisecond,
		OutboxBatchSize:    100,
		OutboxLease:        30 * time.Second,
		SeqAllocatorMode:   "redis",
		SeqSegmentStep:     100,
		LogLevel:           "info",
		LogFormat:          "json",
	}
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "message-svc fatal error: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	cfg := defaultConfig()
	if err := config.Load(os.Getenv("CONFIG_PATH"), &cfg, config.WithAllowMissingFile(true)); err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	logger := obs.NewLogger(config.LogConfig{
		Level:       cfg.LogLevel,
		Format:      cfg.LogFormat,
		ServiceName: "message-svc",
	})

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdownTracer, err := obs.InitTracer(ctx, "message-svc")
	if err != nil {
		logger.Warn("message-svc: failed to initialize OpenTelemetry tracer", slog.Any("error", err))
	} else {
		defer func() {
			tCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := shutdownTracer(tCtx); err != nil {
				logger.Warn("message-svc: failed to shutdown OpenTelemetry tracer", slog.Any("error", err))
			}
		}()
	}

	// 1. Initialize MongoDB client, replica-set TxManager, Outbox store, Repository, and CQRS QueryStore.
	startupCtx, cancelStartup := context.WithTimeout(ctx, 10*time.Second)
	defer cancelStartup()

	mongoCfg := config.MongoConfig{
		URI:            cfg.MongoURI,
		Database:       cfg.MongoDB,
		ConnectTimeout: 5 * time.Second,
	}
	mongoClient, err := pkgmongo.NewClient(startupCtx, mongoCfg)
	if err != nil {
		return fmt.Errorf("init mongo client: %w", err)
	}
	defer func() {
		discCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := mongoClient.Disconnect(discCtx); err != nil {
			logger.Warn("mongo disconnect error", slog.Any("error", err))
		}
	}()

	db := pkgmongo.Database(mongoClient, mongoCfg)
	txManager := pkgmongo.NewTxManager(mongoClient)
	outboxStore := outbox.NewMongoStore(db, cfg.OutboxLease)
	msgRepo := outboundmongo.NewMessageRepository(db, txManager, outboxStore)
	if err := msgRepo.EnsureIndexes(startupCtx); err != nil {
		return fmt.Errorf("ensure mongo indexes: %w", err)
	}
	msgQueryStore := outboundmongo.NewMessageQueryStore(db)

	// 2. Initialize Redis client, safe SequenceAllocator (with MongoDB cold-start recovery), and IdempotencyStore.
	redisClient, err := pkgredis.NewClient(startupCtx, config.RedisConfig{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})
	if err != nil {
		return fmt.Errorf("init redis client: %w", err)
	}
	defer func() {
		if err := redisClient.Close(); err != nil {
			logger.Warn("redis close error", slog.Any("error", err))
		}
	}()

	var seqAllocator outbound.SequenceAllocator
	switch strings.ToLower(strings.TrimSpace(cfg.SeqAllocatorMode)) {
	case "", "redis":
		seqAllocator = outboundredis.NewSequenceAllocator(redisClient, msgRepo)
		logger.Info("sequence allocator configured", slog.String("mode", "redis"))
	case "segment":
		segStore := outboundmongo.NewMongoSegmentStore(db, msgRepo)
		seqAllocator = outboundmongo.NewSegmentAllocator(segStore, cfg.SeqSegmentStep, logger)
		logger.Info("sequence allocator configured",
			slog.String("mode", "segment"),
			slog.Uint64("step", cfg.SeqSegmentStep),
		)
	case "tx":
		seqAllocator = nil
		logger.Info("sequence allocator configured", slog.String("mode", "tx"))
	default:
		return fmt.Errorf("invalid seq_allocator_mode %q: expected \"redis\", \"segment\", or \"tx\"", cfg.SeqAllocatorMode)
	}
	idempStore := outboundredis.NewIdempotencyStore(redisClient, cfg.IdempotencyTTL)

	if cfg.OutboxBatchSize <= 0 {
		cfg.OutboxBatchSize = 100
	} else if cfg.OutboxBatchSize > 1000 {
		cfg.OutboxBatchSize = 1000
	}

	// 3. Initialize Kafka Outbox Relay Adapter.
	relayAdapter, err := outboundkafka.NewRelayAdapter(
		config.KafkaConfig{
			Brokers:  cfg.KafkaBrokers,
			ClientID: "message-svc-outbox-relay",
		},
		outboxStore,
		outbox.RelayConfig{
			PollInterval: cfg.OutboxPollInterval,
			BatchSize:    cfg.OutboxBatchSize,
			Clock:        ddd.SystemClock{},
			Logger:       logger,
		},
		logger,
	)
	if err != nil {
		return fmt.Errorf("init kafka relay adapter: %w", err)
	}
	defer relayAdapter.Close()

	// 4. Initialize Snowflake ID generator, ACL Policy Checker (relation-svc & group-svc), and Use Cases.
	idGen, err := idgen.NewSnowflake(cfg.WorkerID)
	if err != nil {
		return fmt.Errorf("init snowflake idgen: %w", err)
	}

	var relationClient relationv1.RelationServiceClient
	if !isDisabledAddr(cfg.RelationAddr) {
		relConn, err := grpc.NewClient(
			cfg.RelationAddr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithStatsHandler(obs.GRPCClientStatsHandler()),
		)
		if err != nil {
			return fmt.Errorf("init relation grpc client %s: %w", cfg.RelationAddr, err)
		}
		defer func() {
			if closeErr := relConn.Close(); closeErr != nil {
				logger.Warn("relation grpc client close error", slog.Any("error", closeErr))
			}
		}()
		relationClient = relationv1.NewRelationServiceClient(relConn)
		logger.Info("relation ACL client configured", slog.String("relation_addr", cfg.RelationAddr))
	} else {
		logger.Info("relation ACL client disabled; falling back to AllowAll for single chats")
	}

	var groupClient groupv1.GroupServiceClient
	if !isDisabledAddr(cfg.GroupAddr) {
		grpConn, err := grpc.NewClient(
			cfg.GroupAddr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithStatsHandler(obs.GRPCClientStatsHandler()),
		)
		if err != nil {
			return fmt.Errorf("init group grpc client %s: %w", cfg.GroupAddr, err)
		}
		defer func() {
			if closeErr := grpConn.Close(); closeErr != nil {
				logger.Warn("group grpc client close error", slog.Any("error", closeErr))
			}
		}()
		groupClient = groupv1.NewGroupServiceClient(grpConn)
		logger.Info("group ACL client configured", slog.String("group_addr", cfg.GroupAddr))
	} else {
		logger.Info("group ACL client disabled; falling back to AllowAll for group chats")
	}

	policyChecker := acl.NewGrpcPolicyChecker(relationClient, groupClient, acl.DefaultRPCTimeout)

	var mediaVerifier outbound.MediaVerifier = acl.NewAllowAllMediaVerifier()
	if !isDisabledAddr(cfg.MediaAddr) {
		mediaConn, err := grpc.NewClient(
			cfg.MediaAddr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithStatsHandler(obs.GRPCClientStatsHandler()),
		)
		if err != nil {
			return fmt.Errorf("init media grpc client %s: %w", cfg.MediaAddr, err)
		}
		defer func() {
			if closeErr := mediaConn.Close(); closeErr != nil {
				logger.Warn("media grpc client close error", slog.Any("error", closeErr))
			}
		}()
		mediaVerifier = acl.NewGrpcMediaVerifier(mediav1.NewMediaServiceClient(mediaConn), acl.DefaultRPCTimeout)
		logger.Info("media ACL verifier configured", slog.String("media_addr", cfg.MediaAddr))
	} else {
		logger.Info("media ACL verifier disabled; falling back to AllowAllMediaVerifier")
	}

	clock := ddd.SystemClock{}

	sendUC := command.NewSendMessageHandler(
		msgRepo,
		seqAllocator,
		idempStore,
		policyChecker,
		relayAdapter,
		idGen,
		clock,
		logger,
		command.WithMediaVerifier(mediaVerifier),
	)
	recallUC := command.NewRecallMessageHandler(
		msgRepo,
		policyChecker,
		relayAdapter,
		cfg.RecallWindow,
		clock,
	)
	syncUC := query.NewSyncMessagesByRangeHandler(msgQueryStore)
	getByIDsUC := query.NewGetMessagesByIDsHandler(msgQueryStore)

	// 5. Start observability Admin HTTP server (/metrics, /healthz, /readyz).
	adminSrv, err := obs.StartAdminServer(ctx, obs.AdminServerConfig{
		Addr:   cfg.AdminAddr,
		Logger: logger,
		ReadinessCheck: func(checkCtx context.Context) error {
			if err := pkgmongo.HealthCheck(checkCtx, mongoClient); err != nil {
				return err
			}
			if err := pkgredis.HealthCheck(checkCtx, redisClient); err != nil {
				return err
			}
			return relayAdapter.Ping(checkCtx)
		},
	})
	if err != nil {
		return fmt.Errorf("start admin server: %w", err)
	}

	// 6. Start background Outbox Relay loop.
	relayDone := make(chan struct{})
	go func() {
		defer close(relayDone)
		logger.Info("outbox relay worker started",
			slog.Int("outbox_batch_size", cfg.OutboxBatchSize),
			slog.Duration("outbox_poll_interval", cfg.OutboxPollInterval),
			slog.Duration("outbox_lease_duration", cfg.OutboxLease),
		)
		if err := relayAdapter.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			logger.Error("outbox relay worker exited with error", slog.Any("error", err))
		}
	}()

	// 7. Start gRPC Server.
	lis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen grpc %s: %w", cfg.GRPCAddr, err)
	}

	grpcServer := grpc.NewServer(
		grpc.StatsHandler(obs.GRPCServerStatsHandler()),
		grpc.UnaryInterceptor(inboundgrpc.UnaryServerInterceptor(logger)),
	)
	msgServer := inboundgrpc.NewServer(sendUC, recallUC, syncUC, getByIDsUC, logger)
	messagev1.RegisterMessageServiceServer(grpcServer, msgServer)
	reflection.Register(grpcServer)

	serveErrCh := make(chan error, 1)
	go func() {
		logger.Info("message-svc grpc server started",
			slog.String("grpc_addr", lis.Addr().String()),
			slog.String("admin_addr", adminSrv.Addr()),
		)
		serveErrCh <- grpcServer.Serve(lis)
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received, draining message-svc")
		stopDone := make(chan struct{})
		go func() {
			grpcServer.GracefulStop()
			close(stopDone)
		}()
		select {
		case <-stopDone:
		case <-time.After(10 * time.Second):
			logger.Warn("grpc graceful stop timed out, forcing stop")
			grpcServer.Stop()
		}
	case err := <-serveErrCh:
		if err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			stop()
			<-relayDone
			<-adminSrv.Done()
			return fmt.Errorf("grpc serve: %w", err)
		}
	}

	<-relayDone
	<-adminSrv.Done()
	logger.Info("message-svc shutdown completed cleanly")
	return nil
}

func isDisabledAddr(addr string) bool {
	trimmed := strings.TrimSpace(addr)
	return trimmed == "" || strings.EqualFold(trimmed, "disabled")
}
