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
	searchv1 "github.com/hxf/im-ddd/api/gen/go/search/v1"
	"github.com/hxf/im-ddd/pkg/config"
	pkgkafka "github.com/hxf/im-ddd/pkg/mq/kafka"
	"github.com/hxf/im-ddd/pkg/obs"
	grpcadapter "github.com/hxf/im-ddd/services/search/internal/adapter/inbound/grpc"
	"github.com/hxf/im-ddd/services/search/internal/adapter/inbound/subscriber"
	"github.com/hxf/im-ddd/services/search/internal/adapter/outbound/acl"
	"github.com/hxf/im-ddd/services/search/internal/adapter/outbound/memory"
	"github.com/hxf/im-ddd/services/search/internal/adapter/outbound/opensearch"
	"github.com/hxf/im-ddd/services/search/internal/usecase/command"
	"github.com/hxf/im-ddd/services/search/internal/usecase/port/outbound"
	"github.com/hxf/im-ddd/services/search/internal/usecase/query"
)

type runtimeConfig struct {
	GRPCAddr         string
	AdminAddr        string
	KafkaBrokers     []string
	ConversationAddr string
	OpenSearchURL    string
	SearchBackend    string // auto | opensearch | memory
	LogLevel         string
}

func loadRuntimeConfig() runtimeConfig {
	brokersRaw := envOrDefault("KAFKA_BROKERS", "127.0.0.1:19092")
	var brokers []string
	for _, b := range strings.Split(brokersRaw, ",") {
		if trimmed := strings.TrimSpace(b); trimmed != "" {
			brokers = append(brokers, trimmed)
		}
	}

	osURL := envOrDefault("OPENSEARCH_URL", envOrDefault("OPENSEARCH_ENDPOINT", "http://127.0.0.1:9200"))

	return runtimeConfig{
		GRPCAddr:         envOrDefault("SEARCH_GRPC_ADDR", ":9109"),
		AdminAddr:        envOrDefault("SEARCH_ADMIN_ADDR", ":19109"),
		KafkaBrokers:     brokers,
		ConversationAddr: envOrDefault("CONVERSATION_ADDR", "127.0.0.1:9103"),
		OpenSearchURL:    osURL,
		SearchBackend:    strings.ToLower(envOrDefault("SEARCH_BACKEND", "auto")),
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
		ServiceName: "search-svc",
	})
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg, logger); err != nil {
		logger.Error("search service exited with error", slog.Any("error", err))
		os.Exit(1)
	}
	logger.Info("search service stopped gracefully")
}

func initIndexStore(ctx context.Context, cfg runtimeConfig, logger *slog.Logger) (outbound.MessageIndexStore, string, error) {
	switch cfg.SearchBackend {
	case "memory":
		logger.Info("search backend configured explicitly", slog.String("backend", "memory"))
		return memory.NewIndexStore(), "memory", nil
	case "opensearch":
		adapter := opensearch.NewAdapter(cfg.OpenSearchURL, nil)
		if !opensearch.Probe(ctx, cfg.OpenSearchURL, 2*time.Second) {
			return nil, "", fmt.Errorf("opensearch backend %q is unreachable", cfg.OpenSearchURL)
		}
		if err := adapter.EnsureIndex(ctx); err != nil {
			return nil, "", fmt.Errorf("ensure opensearch index: %w", err)
		}
		logger.Info("search backend configured explicitly",
			slog.String("backend", "opensearch"),
			slog.String("url", cfg.OpenSearchURL),
		)
		return adapter, "opensearch", nil
	case "auto", "":
		if opensearch.Probe(ctx, cfg.OpenSearchURL, time.Second) {
			adapter := opensearch.NewAdapter(cfg.OpenSearchURL, nil)
			if err := adapter.EnsureIndex(ctx); err != nil {
				logger.Warn("opensearch reachable but EnsureIndex failed; falling back to memory index",
					slog.String("url", cfg.OpenSearchURL),
					slog.Any("error", err),
				)
				return memory.NewIndexStore(), "memory", nil
			}
			logger.Info("opensearch probe succeeded; using OpenSearchAdapter",
				slog.String("url", cfg.OpenSearchURL),
			)
			return adapter, "opensearch", nil
		}
		logger.Warn("opensearch probe timed out or unreachable; gracefully degrading to MemoryIndexAdapter",
			slog.String("url", cfg.OpenSearchURL),
		)
		return memory.NewIndexStore(), "memory", nil
	default:
		return nil, "", fmt.Errorf("unsupported SEARCH_BACKEND %q (expected auto|opensearch|memory)", cfg.SearchBackend)
	}
}

func indexerConfig(cfg runtimeConfig, activeBackend string) config.KafkaConfig {
	return config.KafkaConfig{
		Brokers: cfg.KafkaBrokers, ClientID: "search-svc-consumer",
		ConsumerGroup: subscriber.ConsumerGroupName,
		// A fresh memory fallback cannot see durable recall tombstones.
		EnableReplay: activeBackend == "opensearch",
		Topics:       []string{subscriber.TopicMessageAccepted, subscriber.TopicMessageRecalled},
	}
}

func run(ctx context.Context, cfg runtimeConfig, logger *slog.Logger) error {
	shutdownTracer, err := obs.InitTracer(ctx, "search-svc")
	if err != nil {
		logger.Warn("search-svc: failed to initialize OpenTelemetry tracer", slog.Any("error", err))
	} else {
		defer func() {
			tCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := shutdownTracer(tCtx); err != nil {
				logger.Warn("search-svc: failed to shutdown OpenTelemetry tracer", slog.Any("error", err))
			}
		}()
	}

	initCtx, cancelInit := context.WithTimeout(ctx, 10*time.Second)
	defer cancelInit()

	indexStore, activeBackend, err := initIndexStore(initCtx, cfg, logger)
	if err != nil {
		return fmt.Errorf("init index store: %w", err)
	}

	convConn, err := grpc.NewClient(
		cfg.ConversationAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(obs.GRPCClientStatsHandler()),
	)
	if err != nil {
		return fmt.Errorf("dial conversation-svc %q: %w", cfg.ConversationAddr, err)
	}
	defer func() { _ = convConn.Close() }()

	convACL := acl.NewConversationAccessClient(conversationv1.NewConversationServiceClient(convConn))

	// Use cases
	indexer := command.NewIndexer(indexStore)
	queryHandler := query.NewHandler(indexStore, convACL)

	// Inbound Kafka consumer (cg-search-indexer)
	msgConsumer := subscriber.NewMessageConsumer(indexer, logger)
	kafkaConfig := indexerConfig(cfg, activeBackend)
	consumerGroup, err := pkgkafka.NewConsumerGroup(kafkaConfig, logger)
	if err != nil {
		return fmt.Errorf("init kafka consumer group: %w", err)
	}
	defer consumerGroup.Close()

	// Admin HTTP server (/healthz, /readyz, /metrics)
	adminSrv, err := obs.StartAdminServer(ctx, obs.AdminServerConfig{
		Addr:   cfg.AdminAddr,
		Logger: logger,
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
	searchv1.RegisterSearchServiceServer(grpcServer, grpcadapter.NewServer(queryHandler))
	reflection.Register(grpcServer)

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	var wg sync.WaitGroup
	errCh := make(chan error, 2)

	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("search kafka indexer started",
			slog.String("consumer_group", subscriber.ConsumerGroupName),
			slog.Any("topics", kafkaConfig.Topics),
			slog.Bool("replay_enabled", kafkaConfig.EnableReplay),
		)
		if err := consumerGroup.Run(runCtx, msgConsumer.HandleRecord); err != nil {
			errCh <- fmt.Errorf("kafka consumer: %w", err)
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("search gRPC server started",
			slog.String("grpc_addr", lis.Addr().String()),
			slog.String("admin_addr", adminSrv.Addr()),
			slog.String("backend", activeBackend),
			slog.String("conversation_addr", cfg.ConversationAddr),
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
