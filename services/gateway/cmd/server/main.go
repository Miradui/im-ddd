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
	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
	identityv1 "github.com/hxf/im-ddd/api/gen/go/identity/v1"
	messagev1 "github.com/hxf/im-ddd/api/gen/go/message/v1"
	presencev1 "github.com/hxf/im-ddd/api/gen/go/presence/v1"
	pkgconfig "github.com/hxf/im-ddd/pkg/config"
	"github.com/hxf/im-ddd/pkg/discovery/etcd"
	"github.com/hxf/im-ddd/pkg/obs"
	pkgredis "github.com/hxf/im-ddd/pkg/storage/redis"
	"github.com/hxf/im-ddd/services/gateway/internal/auth"
	"github.com/hxf/im-ddd/services/gateway/internal/config"
	"github.com/hxf/im-ddd/services/gateway/internal/connmgr"
	"github.com/hxf/im-ddd/services/gateway/internal/grpcserver"
	"github.com/hxf/im-ddd/services/gateway/internal/ws"
)

func main() {
	cfg := config.LoadFromEnv()
	logger := obs.NewLogger(pkgconfig.LogConfig{
		Level:       cfg.LogLevel,
		Format:      "json",
		ServiceName: "gateway-" + cfg.GatewayID,
	})

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdownTracer, err := obs.InitTracer(ctx, "gateway-"+cfg.GatewayID)
	if err != nil {
		logger.Warn("gateway: failed to initialize OpenTelemetry tracer", slog.Any("error", err))
	} else {
		defer func() {
			tCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := shutdownTracer(tCtx); err != nil {
				logger.Warn("gateway: failed to shutdown OpenTelemetry tracer", slog.Any("error", err))
			}
		}()
	}

	rdb, err := pkgredis.NewClient(ctx, pkgconfig.RedisConfig{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
	})
	if err != nil {
		logger.Error("gateway: failed to connect redis", slog.String("addr", cfg.RedisAddr), slog.Any("error", err))
		return
	}
	defer func() { _ = rdb.Close() }()

	identityConn, err := dialGRPC(cfg.IdentityAddr)
	if err != nil {
		logger.Error("gateway: dial identity-svc failed", slog.Any("error", err))
		return
	}
	defer func() { _ = identityConn.Close() }()
	identityClient := identityv1.NewIdentityServiceClient(identityConn)

	messageConn, err := dialGRPC(cfg.MessageAddr)
	if err != nil {
		logger.Error("gateway: dial message-svc failed", slog.Any("error", err))
		return
	}
	defer func() { _ = messageConn.Close() }()
	messageClient := messagev1.NewMessageServiceClient(messageConn)

	convConn, err := dialGRPC(cfg.ConversationAddr)
	if err != nil {
		logger.Error("gateway: dial conversation-svc failed", slog.Any("error", err))
		return
	}
	defer func() { _ = convConn.Close() }()
	convClient := conversationv1.NewConversationServiceClient(convConn)

	presenceConn, err := dialGRPC(cfg.PresenceAddr)
	if err != nil {
		logger.Error("gateway: dial presence-svc failed", slog.Any("error", err))
		return
	}
	defer func() { _ = presenceConn.Close() }()
	presenceClient := presencev1.NewPresenceServiceClient(presenceConn)

	keyMgr := auth.NewKeyManager(identityClient, rdb, logger)
	if err := keyMgr.InitWithRetry(ctx); err != nil {
		logger.Error("gateway: failed to initialize JWT public key", slog.Any("error", err))
		return
	}

	etcdClient, err := etcd.NewClient(pkgconfig.EtcdConfig{
		Endpoints:   cfg.EtcdEndpoints,
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		logger.Error("gateway: failed to create etcd client", slog.Any("error", err))
		return
	}
	defer func() { _ = etcdClient.Close() }()

	registry, err := etcd.NewRegistry(etcdClient, cfg.EtcdPrefix, 10, logger)
	if err != nil {
		logger.Error("gateway: failed to create etcd registry", slog.Any("error", err))
		return
	}

	mgr := connmgr.NewManager(32)

	var chaosDropper *grpcserver.ChaosDropper
	var grpcServerOpts []grpcserver.ServerOption
	if cfg.ChaosEnabled {
		chaosDropper = grpcserver.NewChaosDropper()
		grpcServerOpts = append(grpcServerOpts, grpcserver.WithChaosDropper(chaosDropper))
		logger.Warn("gateway: chaos push-drop hook ENABLED")
	}

	// Start internal gRPC server first so it is ready to receive BatchPush before etcd registration.
	grpcLn, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		logger.Error("gateway: listen internal grpc failed", slog.String("addr", cfg.GRPCAddr), slog.Any("error", err))
		return
	}
	grpcSrv := grpc.NewServer(grpc.StatsHandler(obs.GRPCServerStatsHandler()))
	gatewayv1.RegisterGatewayInternalServiceServer(grpcSrv, grpcserver.NewServer(mgr, logger, grpcServerOpts...))

	grpcErrCh := make(chan error, 1)
	go func() {
		logger.Info("gateway: internal gRPC server started", slog.String("addr", grpcLn.Addr().String()))
		if err := grpcSrv.Serve(grpcLn); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			grpcErrCh <- err
		}
		close(grpcErrCh)
	}()

	// Start WebSocket HTTP server.
	wsMux := http.NewServeMux()
	wsHandler := ws.NewHandler(ws.Dependencies{
		GatewayID:      cfg.GatewayID,
		ConnMgr:        mgr,
		Auth:           keyMgr,
		Presence:       presenceClient,
		Message:        messageClient,
		Conversation:   convClient,
		Logger:         logger,
		RateLimitRPS:   cfg.RateLimitRPS,
		RateLimitBurst: cfg.RateLimitBurst,
		SendBatchSize:  cfg.SendBatchSize,
	})
	wsMux.Handle("/ws", wsHandler)
	wsMux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	if chaosDropper != nil {
		wsMux.Handle("/debug/chaos/drop-seq", chaosDropper.HTTPHandler(logger))
	}

	wsTLSCfg, err := cfg.TLS.BuildServerTLSConfig()
	if err != nil {
		logger.Error("gateway: build tls config failed", slog.Any("error", err))
		grpcSrv.Stop()
		return
	}

	wsSrv := &http.Server{
		Addr:              cfg.WSAddr,
		Handler:           wsMux,
		TLSConfig:         wsTLSCfg,
		ReadHeaderTimeout: 10 * time.Second,
	}
	wsLn, err := net.Listen("tcp", cfg.WSAddr)
	if err != nil {
		logger.Error("gateway: listen websocket failed", slog.String("addr", cfg.WSAddr), slog.Any("error", err))
		grpcSrv.Stop()
		return
	}

	wsErrCh := make(chan error, 1)
	go func() {
		logger.Info("gateway: WebSocket server started",
			slog.String("gateway_id", cfg.GatewayID),
			slog.String("release_version", cfg.ReleaseVersion),
			slog.String("addr", wsLn.Addr().String()),
			slog.Bool("tls_enabled", wsTLSCfg != nil),
			slog.Int("send_batch_size", ws.NormalizeSendBatchSize(cfg.SendBatchSize)),
		)
		var serveErr error
		if wsTLSCfg != nil {
			serveErr = wsSrv.ServeTLS(wsLn, "", "")
		} else {
			serveErr = wsSrv.Serve(wsLn)
		}
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			wsErrCh <- serveErr
		}
		close(wsErrCh)
	}()

	// Register node in etcd at /im/gateways/{GATEWAY_ID} with 10s lease.
	regCtx, regCancel := context.WithTimeout(ctx, 5*time.Second)
	err = registry.Register(regCtx, etcd.ServiceInstance{
		ServiceName: "gateways",
		InstanceID:  cfg.GatewayID,
		Addr:        cfg.AdvertiseGRPCAddr,
		Metadata: map[string]string{
			"gateway_id": cfg.GatewayID,
			"version":    cfg.ReleaseVersion,
			"grpc_addr":  cfg.AdvertiseGRPCAddr,
			"ws_addr":    cfg.AdvertiseWSAddr,
		},
	})
	regCancel()
	if err != nil {
		logger.Error("gateway: etcd registration failed", slog.Any("error", err))
		_ = wsSrv.Close()
		grpcSrv.Stop()
		return
	}
	logger.Info("gateway: registered in etcd",
		slog.String("key", etcd.BuildInstanceKey(cfg.EtcdPrefix, "gateways", cfg.GatewayID)),
		slog.String("grpc_addr", cfg.AdvertiseGRPCAddr),
		slog.String("ws_addr", cfg.AdvertiseWSAddr),
	)

	adminSrv, err := obs.StartAdminServer(ctx, obs.AdminServerConfig{
		Addr:   cfg.AdminAddr,
		Logger: logger,
		ReadinessCheck: func(rctx context.Context) error {
			if wsHandler.IsDraining() {
				return errors.New("gateway draining")
			}
			return pkgredis.HealthCheck(rctx, rdb)
		},
	})
	if err != nil {
		logger.Error("gateway: start admin server failed", slog.String("addr", cfg.AdminAddr), slog.Any("error", err))
	} else {
		defer func() { <-adminSrv.Done() }()
	}

	select {
	case <-ctx.Done():
		logger.Info("gateway: initiating graceful shutdown",
			slog.String("gateway_id", cfg.GatewayID),
			slog.Int("active_connections", mgr.Count()),
			slog.Duration("drain_grace", cfg.DrainGrace),
		)
	case err := <-grpcErrCh:
		if err != nil {
			logger.Error("gateway: internal grpc error", slog.Any("error", err))
		}
	case err := <-wsErrCh:
		if err != nil {
			logger.Error("gateway: ws server error", slog.Any("error", err))
		}
	}

	// 1. Enter draining mode so /readyz fails and new WS upgrades receive HTTP 503 immediately.
	wsHandler.SetDraining(true)

	// 2. Deregister from etcd so api-gateway stops advertising this node and delivery-svc stops routing pushes.
	deregCtx, deregCancel := context.WithTimeout(context.Background(), 3*time.Second)
	if err := registry.Deregister(deregCtx); err != nil {
		logger.Warn("gateway: etcd deregister failed", slog.Any("error", err))
	}
	deregCancel()

	// 3. Allow in-flight sends, ACKs, and pushes to flush before waving clients away.
	if cfg.DrainGrace > 0 && mgr.Count() > 0 {
		time.Sleep(cfg.DrainGrace)
	}

	// 4. Drain active connections in paced waves with WebSocket 1001 Going Away (never KICK_NOTIFY).
	drainCtx, drainCancel := context.WithTimeout(context.Background(), cfg.DrainTimeout)
	drained := mgr.DrainAll(drainCtx, cfg.DrainWaveSize, cfg.DrainWaveInterval)
	if err := wsHandler.WaitDrained(drainCtx); err != nil {
		logger.Warn("gateway: drain timeout reached before all connection loops exited",
			slog.Int("drained_connections", drained),
			slog.Any("error", err),
		)
	} else {
		logger.Info("gateway: all connections drained cleanly", slog.Int("drained_connections", drained))
	}
	drainCancel()

	// 5. Stop accepting HTTP connections and stop internal gRPC server.
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = wsSrv.Shutdown(shutdownCtx)
	shutdownCancel()

	stopped := make(chan struct{})
	go func() {
		grpcSrv.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		grpcSrv.Stop()
	}
	logger.Info("gateway: stopped", slog.String("gateway_id", cfg.GatewayID))
}

func dialGRPC(addr string) (*grpc.ClientConn, error) {
	return grpc.NewClient(
		addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(obs.GRPCClientStatsHandler()),
	)
}
