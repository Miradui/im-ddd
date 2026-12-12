package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/hxf/im-ddd/pkg/config"
	pkgkafka "github.com/hxf/im-ddd/pkg/mq/kafka"
	"github.com/hxf/im-ddd/pkg/obs"
	"github.com/hxf/im-ddd/services/push/internal/adapter"
	"github.com/hxf/im-ddd/services/push/internal/consumer"
	"github.com/hxf/im-ddd/services/push/internal/httpserver"
)

type runtimeConfig struct {
	AdminAddr    string
	KafkaBrokers []string
	WebhookURL   string
	LogLevel     string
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
		AdminAddr:    envOrDefault("PUSH_ADMIN_ADDR", ":19110"),
		KafkaBrokers: brokers,
		WebhookURL:   strings.TrimSpace(os.Getenv("PUSH_WEBHOOK_URL")),
		LogLevel:     envOrDefault("LOG_LEVEL", "info"),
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
		ServiceName: "push-svc",
	})
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg, logger); err != nil {
		logger.Error("push service exited with error", slog.Any("error", err))
		os.Exit(1)
	}
	logger.Info("push service stopped gracefully")
}

func run(ctx context.Context, cfg runtimeConfig, logger *slog.Logger) error {
	shutdownTracer, err := obs.InitTracer(ctx, "push-svc")
	if err != nil {
		logger.Warn("push-svc: failed to initialize OpenTelemetry tracer", slog.Any("error", err))
	} else {
		defer func() {
			tCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := shutdownTracer(tCtx); err != nil {
				logger.Warn("push-svc: failed to shutdown OpenTelemetry tracer", slog.Any("error", err))
			}
		}()
	}

	ringBuf := adapter.NewMockRingBufferAdapter(adapter.DefaultRingBufferCapacity, logger)

	var (
		pushAdapter adapter.PushAdapter = ringBuf
		webhook     *adapter.WebhookAdapter
	)
	if cfg.WebhookURL != "" {
		webhook = adapter.NewWebhookAdapter(cfg.WebhookURL, nil, logger)
		pushAdapter = adapter.NewMultiAdapter(ringBuf, webhook)
		logger.Info("push webhook enabled", slog.String("webhook_url", cfg.WebhookURL))
	}

	pushConsumer := consumer.NewOfflinePushConsumer(pushAdapter, logger)

	cg, err := pkgkafka.NewConsumerGroup(config.KafkaConfig{
		Brokers:       cfg.KafkaBrokers,
		ClientID:      "push-svc-consumer",
		ConsumerGroup: consumer.ConsumerGroupName,
		Topics:        []string{consumer.TopicPushOffline},
	}, logger)
	if err != nil {
		return fmt.Errorf("init kafka consumer group: %w", err)
	}
	defer cg.Close()

	httpSrv, err := httpserver.Start(ctx, httpserver.Config{
		Addr:   cfg.AdminAddr,
		Logger: logger,
		Store:  ringBuf,
	})
	if err != nil {
		return fmt.Errorf("start push admin/debug server: %w", err)
	}
	defer func() { <-httpSrv.Done() }()

	var wg sync.WaitGroup
	errCh := make(chan error, 1)

	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("offline push consumer started",
			slog.String("consumer_group", consumer.ConsumerGroupName),
			slog.String("topic", consumer.TopicPushOffline),
			slog.String("admin_addr", httpSrv.Addr()),
		)
		if err := cg.Run(ctx, pushConsumer.HandleRecord); err != nil {
			errCh <- fmt.Errorf("kafka consumer: %w", err)
		}
	}()

	var exitErr error
	select {
	case <-ctx.Done():
	case exitErr = <-errCh:
	}

	wg.Wait()
	if webhook != nil {
		webhook.Wait()
	}
	return exitErr
}
