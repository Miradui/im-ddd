package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	conversationv1 "github.com/hxf/im-ddd/api/gen/go/conversation/v1"
	groupv1 "github.com/hxf/im-ddd/api/gen/go/group/v1"
	identityv1 "github.com/hxf/im-ddd/api/gen/go/identity/v1"
	mediav1 "github.com/hxf/im-ddd/api/gen/go/media/v1"
	messagev1 "github.com/hxf/im-ddd/api/gen/go/message/v1"
	relationv1 "github.com/hxf/im-ddd/api/gen/go/relation/v1"
	searchv1 "github.com/hxf/im-ddd/api/gen/go/search/v1"
	pkgconfig "github.com/hxf/im-ddd/pkg/config"
	"github.com/hxf/im-ddd/pkg/discovery/etcd"
	"github.com/hxf/im-ddd/pkg/obs"
	pkgredis "github.com/hxf/im-ddd/pkg/storage/redis"
	"github.com/hxf/im-ddd/services/api-gateway/internal/auth"
	"github.com/hxf/im-ddd/services/api-gateway/internal/config"
	"github.com/hxf/im-ddd/services/api-gateway/internal/discovery"
	"github.com/hxf/im-ddd/services/api-gateway/internal/httpapi"
)

func main() {
	cfg := config.LoadFromEnv()
	logger := obs.NewLogger(pkgconfig.LogConfig{
		Level:       cfg.LogLevel,
		Format:      "json",
		ServiceName: "api-gateway",
	})

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdownTracer, err := obs.InitTracer(ctx, "api-gateway")
	if err != nil {
		logger.Warn("api-gateway: failed to initialize OpenTelemetry tracer", slog.Any("error", err))
	} else {
		defer func() {
			tCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := shutdownTracer(tCtx); err != nil {
				logger.Warn("api-gateway: failed to shutdown OpenTelemetry tracer", slog.Any("error", err))
			}
		}()
	}

	rdb, err := pkgredis.NewClient(ctx, pkgconfig.RedisConfig{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
	})
	if err != nil {
		logger.Error("api-gateway: failed to connect redis", slog.String("addr", cfg.RedisAddr), slog.Any("error", err))
		return
	}
	defer func() { _ = rdb.Close() }()

	identityConn, err := dialGRPC(cfg.IdentityAddr)
	if err != nil {
		logger.Error("api-gateway: dial identity-svc failed", slog.Any("error", err))
		return
	}
	defer func() { _ = identityConn.Close() }()
	identityClient := identityv1.NewIdentityServiceClient(identityConn)

	messageConn, err := dialGRPC(cfg.MessageAddr)
	if err != nil {
		logger.Error("api-gateway: dial message-svc failed", slog.Any("error", err))
		return
	}
	defer func() { _ = messageConn.Close() }()
	messageClient := messagev1.NewMessageServiceClient(messageConn)

	convConn, err := dialGRPC(cfg.ConversationAddr)
	if err != nil {
		logger.Error("api-gateway: dial conversation-svc failed", slog.Any("error", err))
		return
	}
	defer func() { _ = convConn.Close() }()
	convClient := conversationv1.NewConversationServiceClient(convConn)

	relationConn, err := dialGRPC(cfg.RelationAddr)
	if err != nil {
		logger.Error("api-gateway: dial relation-svc failed", slog.Any("error", err))
		return
	}
	defer func() { _ = relationConn.Close() }()
	relationClient := relationv1.NewRelationServiceClient(relationConn)

	groupConn, err := dialGRPC(cfg.GroupAddr)
	if err != nil {
		logger.Error("api-gateway: dial group-svc failed", slog.Any("error", err))
		return
	}
	defer func() { _ = groupConn.Close() }()
	groupClient := groupv1.NewGroupServiceClient(groupConn)

	mediaConn, err := dialGRPC(cfg.MediaAddr)
	if err != nil {
		logger.Error("api-gateway: dial media-svc failed", slog.Any("error", err))
		return
	}
	defer func() { _ = mediaConn.Close() }()
	mediaClient := mediav1.NewMediaServiceClient(mediaConn)

	searchConn, err := dialGRPC(cfg.SearchAddr)
	if err != nil {
		logger.Error("api-gateway: dial search-svc failed", slog.Any("error", err))
		return
	}
	defer func() { _ = searchConn.Close() }()
	searchClient := searchv1.NewSearchServiceClient(searchConn)

	keyMgr := auth.NewKeyManager(identityClient, rdb, logger)
	if err := keyMgr.InitWithRetry(ctx); err != nil {
		logger.Error("api-gateway: failed to load Ed25519 JWT public key", slog.Any("error", err))
		return
	}

	gwDir := discovery.NewGatewayDirectory()
	etcdClient, err := etcd.NewClient(pkgconfig.EtcdConfig{
		Endpoints:   cfg.EtcdEndpoints,
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		logger.Warn("api-gateway: failed to create etcd client, falling back to default ws_endpoints", slog.Any("error", err))
	} else {
		defer func() { _ = etcdClient.Close() }()
		watcher := etcd.NewWatcher(etcdClient, cfg.EtcdPrefix, logger)
		go watchGatewaysLoop(ctx, watcher, gwDir, logger)
	}

	adminSrv, err := obs.StartAdminServer(ctx, obs.AdminServerConfig{
		Addr:   cfg.AdminAddr,
		Logger: logger,
		ReadinessCheck: func(rctx context.Context) error {
			return pkgredis.HealthCheck(rctx, rdb)
		},
	})
	if err != nil {
		logger.Error("api-gateway: start admin server failed", slog.String("addr", cfg.AdminAddr), slog.Any("error", err))
		return
	}
	defer func() { <-adminSrv.Done() }()

	apiSrv := httpapi.NewServer(httpapi.Dependencies{
		Identity:     identityClient,
		Message:      messageClient,
		Conversation: convClient,
		Relation:     relationClient,
		Group:        groupClient,
		Media:        mediaClient,
		Search:       searchClient,
		Auth:         keyMgr,
		Gateways:     gwDir,
		Logger:       logger,
	})

	tlsCfg, err := cfg.TLS.BuildServerTLSConfig()
	if err != nil {
		logger.Error("api-gateway: build tls config failed", slog.Any("error", err))
		return
	}

	httpSrv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           apiSrv.Handler(),
		TLSConfig:         tlsCfg,
		ReadHeaderTimeout: 10 * time.Second,
	}

	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		logger.Error("api-gateway: listen http failed", slog.String("addr", cfg.HTTPAddr), slog.Any("error", err))
		return
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("api-gateway HTTP server started",
			slog.String("addr", ln.Addr().String()),
			slog.Bool("tls_enabled", tlsCfg != nil),
		)
		var serveErr error
		if tlsCfg != nil {
			serveErr = httpSrv.ServeTLS(ln, "", "")
		} else {
			serveErr = httpSrv.Serve(ln)
		}
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errCh <- serveErr
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		logger.Info("api-gateway: shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = httpSrv.Shutdown(shutdownCtx)
		cancel()
	case err := <-errCh:
		if err != nil {
			logger.Error("api-gateway: http server error", slog.Any("error", err))
		}
	}
	logger.Info("api-gateway: stopped")
}

func dialGRPC(addr string) (*grpc.ClientConn, error) {
	return grpc.NewClient(
		addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(obs.GRPCClientStatsHandler()),
	)
}

func watchGatewaysLoop(ctx context.Context, watcher *etcd.Watcher, dir *discovery.GatewayDirectory, logger *slog.Logger) {
	for {
		if err := watcher.Watch(ctx, "gateways", dir.Sync); err != nil {
			if ctx.Err() != nil {
				return
			}
			logger.Warn("api-gateway: etcd gateway watch exited, retrying", slog.Any("error", err))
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
