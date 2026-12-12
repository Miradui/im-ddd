package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"

	presencev1 "github.com/hxf/im-ddd/api/gen/go/presence/v1"
	pkgconfig "github.com/hxf/im-ddd/pkg/config"
	"github.com/hxf/im-ddd/pkg/discovery/etcd"
	"github.com/hxf/im-ddd/pkg/obs"
	pkgredis "github.com/hxf/im-ddd/pkg/storage/redis"
	"github.com/hxf/im-ddd/services/presence/internal/config"
	"github.com/hxf/im-ddd/services/presence/internal/gwpool"
	"github.com/hxf/im-ddd/services/presence/internal/server"
	"github.com/hxf/im-ddd/services/presence/internal/store"
)

func main() {
	cfg := config.LoadFromEnv()
	logger := obs.NewLogger(pkgconfig.LogConfig{
		Level:       cfg.LogLevel,
		Format:      "json",
		ServiceName: "presence-svc",
	})

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdownTracer, err := obs.InitTracer(ctx, "presence-svc")
	if err != nil {
		logger.Warn("presence-svc: failed to initialize OpenTelemetry tracer", slog.Any("error", err))
	} else {
		defer func() {
			tCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := shutdownTracer(tCtx); err != nil {
				logger.Warn("presence-svc: failed to shutdown OpenTelemetry tracer", slog.Any("error", err))
			}
		}()
	}

	rdb, err := pkgredis.NewClient(ctx, pkgconfig.RedisConfig{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
	})
	if err != nil {
		logger.Error("failed to connect redis", slog.String("addr", cfg.RedisAddr), slog.Any("error", err))
		return
	}
	defer func() { _ = rdb.Close() }()

	pool := gwpool.NewPool(logger)
	defer pool.Close()

	etcdClient, err := etcd.NewClient(pkgconfig.EtcdConfig{
		Endpoints:   cfg.EtcdEndpoints,
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		logger.Error("failed to create etcd client", slog.Any("error", err))
		return
	}
	defer func() { _ = etcdClient.Close() }()

	watcher := etcd.NewWatcher(etcdClient, cfg.EtcdPrefix, logger)
	go watchGatewaysLoop(ctx, watcher, pool, logger)

	adminSrv, err := obs.StartAdminServer(ctx, obs.AdminServerConfig{
		Addr:   cfg.AdminAddr,
		Logger: logger,
		ReadinessCheck: func(rctx context.Context) error {
			return pkgredis.HealthCheck(rctx, rdb)
		},
	})
	if err != nil {
		logger.Error("failed to start admin server", slog.String("addr", cfg.AdminAddr), slog.Any("error", err))
		return
	}
	defer func() {
		<-adminSrv.Done()
	}()

	ln, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		logger.Error("failed to listen grpc", slog.String("addr", cfg.GRPCAddr), slog.Any("error", err))
		return
	}

	grpcServer := grpc.NewServer(grpc.StatsHandler(obs.GRPCServerStatsHandler()))
	st := store.NewRedisStore(rdb, cfg.SessionTTL)
	presenceSrv := server.NewPresenceServer(st, pool, logger)
	presencev1.RegisterPresenceServiceServer(grpcServer, presenceSrv)

	serveErrCh := make(chan error, 1)
	go func() {
		logger.Info("presence-svc gRPC server started", slog.String("addr", ln.Addr().String()))
		if err := grpcServer.Serve(ln); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			serveErrCh <- err
		}
		close(serveErrCh)
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutting down presence-svc")
		done := make(chan struct{})
		go func() {
			grpcServer.GracefulStop()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			grpcServer.Stop()
		}
	case err := <-serveErrCh:
		if err != nil {
			logger.Error("presence-svc gRPC server error", slog.Any("error", err))
		}
	}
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
