package discovery

import (
	"sort"
	"strings"
	"sync"

	"github.com/hxf/im-ddd/pkg/discovery/etcd"
)

// GatewayEndpoint describes a WebSocket gateway node exposed to clients.
type GatewayEndpoint struct {
	ID       string `json:"id"`
	URL      string `json:"url"`
	GRPCAddr string `json:"grpc_addr,omitempty"`
}

// GatewayProvider supplies currently online WebSocket gateways.
type GatewayProvider interface {
	OnlineGateways() []GatewayEndpoint
}

// DefaultWSEndpoints returns the local dev default endpoints when etcd has no registered gateways yet.
func DefaultWSEndpoints() []GatewayEndpoint {
	return []GatewayEndpoint{
		{ID: "gw-1", URL: "/ws-gw1"},
		{ID: "gw-2", URL: "/ws-gw2"},
	}
}

// GatewayDirectory maintains a thread-safe snapshot of online gateways watched from etcd.
type GatewayDirectory struct {
	mu        sync.RWMutex
	endpoints []GatewayEndpoint
}

// NewGatewayDirectory creates an empty GatewayDirectory.
func NewGatewayDirectory() *GatewayDirectory {
	return &GatewayDirectory{}
}

// Sync updates the directory snapshot from etcd Watcher events.
func (d *GatewayDirectory) Sync(instances []etcd.ServiceInstance) {
	next := make([]GatewayEndpoint, 0, len(instances))
	for _, inst := range instances {
		id := strings.TrimSpace(inst.Metadata["gateway_id"])
		if id == "" {
			id = strings.TrimSpace(inst.InstanceID)
		}
		if id == "" {
			continue
		}
		grpcAddr := strings.TrimSpace(inst.Metadata["grpc_addr"])
		if grpcAddr == "" {
			grpcAddr = strings.TrimSpace(inst.Addr)
		}
		wsURL := strings.TrimSpace(inst.Metadata["ws_addr"])
		if wsURL == "" {
			wsURL = "/ws-" + id
		}
		next = append(next, GatewayEndpoint{
			ID:       id,
			URL:      wsURL,
			GRPCAddr: grpcAddr,
		})
	}
	sort.Slice(next, func(i, j int) bool {
		return next[i].ID < next[j].ID
	})

	d.mu.Lock()
	d.endpoints = next
	d.mu.Unlock()
}

// OnlineGateways returns a copy of currently online gateway endpoints.
func (d *GatewayDirectory) OnlineGateways() []GatewayEndpoint {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if len(d.endpoints) == 0 {
		return nil
	}
	out := make([]GatewayEndpoint, len(d.endpoints))
	copy(out, d.endpoints)
	return out
}
