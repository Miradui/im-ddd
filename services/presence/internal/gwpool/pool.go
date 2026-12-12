package gwpool

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
	"github.com/hxf/im-ddd/pkg/discovery/etcd"
	"github.com/hxf/im-ddd/pkg/obs"
)

// Kicker abstracts kicking a connection on a specific gateway node.
type Kicker interface {
	KickConnection(ctx context.Context, gatewayID, connID, reason, byDevice string) (bool, error)
}

type gatewayEntry struct {
	gatewayID string
	grpcAddr  string
	conn      *grpc.ClientConn
	client    gatewayv1.GatewayInternalServiceClient
}

// Pool maintains thread-safe gRPC connections to active gateway nodes discovered via etcd.
type Pool struct {
	logger *slog.Logger

	mu      sync.RWMutex
	entries map[string]*gatewayEntry
}

// NewPool creates an empty gateway connection pool.
func NewPool(logger *slog.Logger) *Pool {
	if logger == nil {
		logger = slog.Default()
	}
	return &Pool{
		logger:  logger,
		entries: make(map[string]*gatewayEntry),
	}
}

// Sync reconciles the active gateway pool against the latest etcd instance snapshot.
func (p *Pool) Sync(instances []etcd.ServiceInstance) {
	desired := make(map[string]string, len(instances))
	for _, inst := range instances {
		gwID, grpcAddr := extractGatewayTarget(inst)
		if gwID == "" || grpcAddr == "" {
			continue
		}
		desired[gwID] = grpcAddr
	}

	var toClose []*grpc.ClientConn

	p.mu.Lock()
	for gwID, entry := range p.entries {
		nextAddr, ok := desired[gwID]
		if !ok || nextAddr != entry.grpcAddr {
			toClose = append(toClose, entry.conn)
			delete(p.entries, gwID)
			p.logger.Info("presence: removed gateway from pool",
				slog.String("gateway_id", gwID),
				slog.String("grpc_addr", entry.grpcAddr),
			)
		}
	}

	for gwID, grpcAddr := range desired {
		if _, exists := p.entries[gwID]; exists {
			continue
		}
		conn, err := grpc.NewClient(
			grpcAddr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithStatsHandler(obs.GRPCClientStatsHandler()),
		)
		if err != nil {
			p.logger.Error("presence: failed to create gateway grpc client",
				slog.String("gateway_id", gwID),
				slog.String("grpc_addr", grpcAddr),
				slog.Any("error", err),
			)
			continue
		}
		p.entries[gwID] = &gatewayEntry{
			gatewayID: gwID,
			grpcAddr:  grpcAddr,
			conn:      conn,
			client:    gatewayv1.NewGatewayInternalServiceClient(conn),
		}
		p.logger.Info("presence: added gateway to pool",
			slog.String("gateway_id", gwID),
			slog.String("grpc_addr", grpcAddr),
		)
	}
	p.mu.Unlock()

	for _, conn := range toClose {
		_ = conn.Close()
	}
}

// KickConnection sends KickConnection RPC to the target gateway if active in etcd.
func (p *Pool) KickConnection(ctx context.Context, gatewayID, connID, reason, byDevice string) (bool, error) {
	p.mu.RLock()
	entry, ok := p.entries[gatewayID]
	p.mu.RUnlock()
	if !ok {
		return false, fmt.Errorf("gateway %q not active in etcd", gatewayID)
	}

	resp, err := entry.client.KickConnection(ctx, &gatewayv1.KickConnectionRequest{
		ConnId:   connID,
		Reason:   reason,
		ByDevice: byDevice,
	})
	if err != nil {
		return false, fmt.Errorf("kick conn %q on gateway %q: %w", connID, gatewayID, err)
	}
	return resp.GetKicked(), nil
}

// Close closes all active gRPC client connections.
func (p *Pool) Close() {
	p.mu.Lock()
	conns := make([]*grpc.ClientConn, 0, len(p.entries))
	for id, entry := range p.entries {
		conns = append(conns, entry.conn)
		delete(p.entries, id)
	}
	p.mu.Unlock()

	for _, c := range conns {
		_ = c.Close()
	}
}

func extractGatewayTarget(inst etcd.ServiceInstance) (gatewayID, grpcAddr string) {
	gatewayID = strings.TrimSpace(inst.Metadata["gateway_id"])
	if gatewayID == "" {
		gatewayID = strings.TrimSpace(inst.InstanceID)
	}
	grpcAddr = strings.TrimSpace(inst.Metadata["grpc_addr"])
	if grpcAddr == "" {
		grpcAddr = strings.TrimSpace(inst.Addr)
	}
	return gatewayID, grpcAddr
}
