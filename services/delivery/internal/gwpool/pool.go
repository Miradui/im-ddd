package gwpool

import (
	"log/slog"
	"strings"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
	"github.com/hxf/im-ddd/pkg/discovery/etcd"
	"github.com/hxf/im-ddd/pkg/obs"
)

// ClientResolver looks up an active GatewayInternalServiceClient by gateway_id.
type ClientResolver interface {
	GetClient(gatewayID string) (gatewayv1.GatewayInternalServiceClient, bool)
}

type gatewayEntry struct {
	gatewayID string
	grpcAddr  string
	wsAddr    string
	conn      *grpc.ClientConn
	client    gatewayv1.GatewayInternalServiceClient
}

// Pool maintains a thread-safe map of active gateway_id -> GatewayInternalServiceClient
// synchronized with etcd /im/gateways/.
type Pool struct {
	logger *slog.Logger

	mu      sync.RWMutex
	entries map[string]*gatewayEntry
}

// NewPool creates a new gateway client pool.
func NewPool(logger *slog.Logger) *Pool {
	if logger == nil {
		logger = slog.Default()
	}
	return &Pool{
		logger:  logger,
		entries: make(map[string]*gatewayEntry),
	}
}

// Sync reconciles active connections with the latest etcd instance snapshot.
// Gateways whose Lease expired are removed from the routing table and their gRPC connections closed.
func (p *Pool) Sync(instances []etcd.ServiceInstance) {
	type targetInfo struct {
		grpcAddr string
		wsAddr   string
	}
	desired := make(map[string]targetInfo, len(instances))
	for _, inst := range instances {
		gwID, grpcAddr, wsAddr := extractGatewayMeta(inst)
		if gwID == "" || grpcAddr == "" {
			continue
		}
		desired[gwID] = targetInfo{grpcAddr: grpcAddr, wsAddr: wsAddr}
	}

	var toClose []*grpc.ClientConn

	p.mu.Lock()
	for gwID, entry := range p.entries {
		next, ok := desired[gwID]
		if !ok || next.grpcAddr != entry.grpcAddr {
			toClose = append(toClose, entry.conn)
			delete(p.entries, gwID)
			p.logger.Info("delivery: gateway offline or changed, removed from pool",
				slog.String("gateway_id", gwID),
				slog.String("grpc_addr", entry.grpcAddr),
			)
		}
	}

	for gwID, info := range desired {
		if existing, ok := p.entries[gwID]; ok {
			existing.wsAddr = info.wsAddr
			continue
		}
		conn, err := grpc.NewClient(
			info.grpcAddr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithStatsHandler(obs.GRPCClientStatsHandler()),
		)
		if err != nil {
			p.logger.Error("delivery: dial gateway grpc failed",
				slog.String("gateway_id", gwID),
				slog.String("grpc_addr", info.grpcAddr),
				slog.Any("error", err),
			)
			continue
		}
		p.entries[gwID] = &gatewayEntry{
			gatewayID: gwID,
			grpcAddr:  info.grpcAddr,
			wsAddr:    info.wsAddr,
			conn:      conn,
			client:    gatewayv1.NewGatewayInternalServiceClient(conn),
		}
		p.logger.Info("delivery: gateway online, added to pool",
			slog.String("gateway_id", gwID),
			slog.String("grpc_addr", info.grpcAddr),
			slog.String("ws_addr", info.wsAddr),
		)
	}
	p.mu.Unlock()

	for _, conn := range toClose {
		_ = conn.Close()
	}
}

// GetClient returns the gRPC client for an active gateway_id.
func (p *Pool) GetClient(gatewayID string) (gatewayv1.GatewayInternalServiceClient, bool) {
	p.mu.RLock()
	entry, ok := p.entries[gatewayID]
	p.mu.RUnlock()
	if !ok {
		return nil, false
	}
	return entry.client, true
}

// ActiveCount returns the number of currently active gateways in the pool.
func (p *Pool) ActiveCount() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.entries)
}

// Close closes all active gateway gRPC connections.
func (p *Pool) Close() {
	p.mu.Lock()
	conns := make([]*grpc.ClientConn, 0, len(p.entries))
	for gwID, entry := range p.entries {
		conns = append(conns, entry.conn)
		delete(p.entries, gwID)
	}
	p.mu.Unlock()

	for _, conn := range conns {
		_ = conn.Close()
	}
}

func extractGatewayMeta(inst etcd.ServiceInstance) (gatewayID, grpcAddr, wsAddr string) {
	gatewayID = strings.TrimSpace(inst.Metadata["gateway_id"])
	if gatewayID == "" {
		gatewayID = strings.TrimSpace(inst.InstanceID)
	}
	grpcAddr = strings.TrimSpace(inst.Metadata["grpc_addr"])
	if grpcAddr == "" {
		grpcAddr = strings.TrimSpace(inst.Addr)
	}
	wsAddr = strings.TrimSpace(inst.Metadata["ws_addr"])
	return gatewayID, grpcAddr, wsAddr
}
