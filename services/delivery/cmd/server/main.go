package main

import (
	"context"
	"log/slog"
	"os/signal"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	conversationv1 "github.com/hxf/im-ddd/api/gen/go/conversation/v1"
	groupv1 "github.com/hxf/im-ddd/api/gen/go/group/v1"
	presencev1 "github.com/hxf/im-ddd/api/gen/go/presence/v1"
	pkgconfig "github.com/hxf/im-ddd/pkg/config"
	"github.com/hxf/im-ddd/pkg/discovery/etcd"
	"github.com/hxf/im-ddd/pkg/mq/kafka"
	"github.com/hxf/im-ddd/pkg/obs"
	"github.com/hxf/im-ddd/services/delivery/internal/config"
	"github.com/hxf/im-ddd/services/delivery/internal/gwpool"
	"github.com/hxf/im-ddd/services/delivery/internal/router"
)

func main() {
	cfg := config.LoadFromEnv()
	logger := obs.NewLogger(pkgconfig.LogConfig{
		Level:       cfg.LogLevel,
		Format:      "json",
		ServiceName: "delivery-svc",
	})

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdownTracer, err := obs.InitTracer(ctx, "delivery-svc")
	if err != nil {
		logger.Warn("delivery-svc: failed to initialize OpenTelemetry tracer", slog.Any("error", err))
	} else {
		defer func() {
			tCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := shutdownTracer(tCtx); err != nil {
				logger.Warn("delivery-svc: failed to shutdown OpenTelemetry tracer", slog.Any("error", err))
			}
		}()
	}

	presenceConn, err := grpc.NewClient(
		cfg.PresenceAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(obs.GRPCClientStatsHandler()),
	)
	if err != nil {
		logger.Error("failed to create presence grpc client", slog.String("addr", cfg.PresenceAddr), slog.Any("error", err))
		return
	}
	defer func() { _ = presenceConn.Close() }()
	presenceClient := presencev1.NewPresenceServiceClient(presenceConn)

	groupConn, err := grpc.NewClient(
		cfg.GroupAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(obs.GRPCClientStatsHandler()),
	)
	if err != nil {
		logger.Error("failed to create group grpc client", slog.String("addr", cfg.GroupAddr), slog.Any("error", err))
		return
	}
	defer func() { _ = groupConn.Close() }()
	groupClient := groupv1.NewGroupServiceClient(groupConn)

	convConn, err := grpc.NewClient(
		cfg.ConversationAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(obs.GRPCClientStatsHandler()),
	)
	if err != nil {
		logger.Error("failed to create conversation grpc client", slog.String("addr", cfg.ConversationAddr), slog.Any("error", err))
		return
	}
	defer func() { _ = convConn.Close() }()
	convClient := conversationv1.NewConversationServiceClient(convConn)

	offlineProducer, err := kafka.NewProducer(pkgconfig.KafkaConfig{
		Brokers:     cfg.KafkaBrokers,
		ClientID:    "delivery-svc-producer",
		DialTimeout: 5 * time.Second,
	}, kgo.AllowIdempotentProduceCancellation())
	if err != nil {
		logger.Error("failed to create kafka producer for offline push", slog.Any("error", err))
		return
	}
	defer offlineProducer.Close()

	etcdClient, err := etcd.NewClient(pkgconfig.EtcdConfig{
		Endpoints:   cfg.EtcdEndpoints,
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		logger.Error("failed to create etcd client", slog.Any("error", err))
		return
	}
	defer func() { _ = etcdClient.Close() }()

	pool := gwpool.NewPool(logger)
	defer pool.Close()

	watcher := etcd.NewWatcher(etcdClient, cfg.EtcdPrefix, logger)
	go watchGatewaysLoop(ctx, watcher, pool, logger)

	adminSrv, err := obs.StartAdminServer(ctx, obs.AdminServerConfig{
		Addr:   cfg.AdminAddr,
		Logger: logger,
	})
	if err != nil {
		logger.Error("failed to start admin server", slog.String("addr", cfg.AdminAddr), slog.Any("error", err))
		return
	}
	defer func() {
		<-adminSrv.Done()
	}()

	consumer, err := kafka.NewConsumerGroup(pkgconfig.KafkaConfig{
		Brokers:          cfg.KafkaBrokers,
		ClientID:         "delivery-svc",
		ConsumerGroup:    cfg.ConsumerGroup,
		PartitionWorkers: cfg.PartitionWorkers,
		Topics: []string{
			router.TopicMessageAccepted,
			router.TopicMessageRecalled,
			router.TopicConversationRead,
			router.TopicRelationEvents,
			router.TopicGroupEvents,
		},
		DialTimeout: 5 * time.Second,
	}, logger)
	if err != nil {
		logger.Error("failed to create kafka consumer group", slog.Any("error", err))
		return
	}
	defer consumer.Close()

	r := router.NewRouter(
		presenceClient,
		groupClient,
		pool,
		logger,
		router.WithMuteStatusFetcher(convClient),
		router.WithOfflinePushPublisher(router.NewKafkaOfflinePushPublisher(offlineProducer)),
	)
	logger.Info("delivery-svc started",
		slog.String("consumer_group", cfg.ConsumerGroup),
		slog.Int("partition_workers", cfg.PartitionWorkers),
		slog.Any("brokers", cfg.KafkaBrokers),
		slog.String("presence_addr", cfg.PresenceAddr),
		slog.String("group_addr", cfg.GroupAddr),
		slog.String("conversation_addr", cfg.ConversationAddr),
	)

	if err := consumer.RunWithBatch(ctx, r.HandleBatch, r.HandleRecord); err != nil {
		logger.Error("delivery-svc consumer loop exited with error", slog.Any("error", err))
	}
	logger.Info("delivery-svc stopped")
}

func watchGatewaysLoop(ctx context.Context, watcher *etcd.Watcher, pool *gwpool.Pool, logger *slog.Logger) {
	for {
		if err := watcher.Watch(ctx, "gateways", pool.Sync); err != nil {
			if ctx.Err() != nil {
				return
			}
			logger.Warn("etcd gateway watch exited, retrying", slog.Any("error", err))
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
			continue
		}
		return
	}
}
