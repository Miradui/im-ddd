package gwpool

import (
	"testing"

	"github.com/hxf/im-ddd/pkg/discovery/etcd"
)

func TestPool_SyncAddsUpdatesAndRemovesExpiredGateways(t *testing.T) {
	pool := NewPool(nil)
	defer pool.Close()

	// 1. Add gw-1 and gw-2
	pool.Sync([]etcd.ServiceInstance{
		{
			ServiceName: "gateways",
			InstanceID:  "gw-1",
			Addr:        "127.0.0.1:9081",
			Metadata: map[string]string{
				"gateway_id": "gw-1",
				"grpc_addr":  "127.0.0.1:9081",
				"ws_addr":    "ws://127.0.0.1:8081/ws",
			},
		},
		{
			ServiceName: "gateways",
			InstanceID:  "gw-2",
			Addr:        "127.0.0.1:9082",
			Metadata: map[string]string{
				"gateway_id": "gw-2",
				"grpc_addr":  "127.0.0.1:9082",
				"ws_addr":    "ws://127.0.0.1:8082/ws",
			},
		},
	})

	if pool.ActiveCount() != 2 {
		t.Fatalf("expected 2 active gateways, got %d", pool.ActiveCount())
	}
	if _, ok := pool.GetClient("gw-1"); !ok {
		t.Fatal("expected gw-1 client to exist")
	}
	if _, ok := pool.GetClient("gw-2"); !ok {
		t.Fatal("expected gw-2 client to exist")
	}

	// 2. Simulate gw-1 lease expiry (removed from snapshot)
	pool.Sync([]etcd.ServiceInstance{
		{
			ServiceName: "gateways",
			InstanceID:  "gw-2",
			Addr:        "127.0.0.1:9082",
			Metadata: map[string]string{
				"gateway_id": "gw-2",
				"grpc_addr":  "127.0.0.1:9082",
				"ws_addr":    "ws://127.0.0.1:8082/ws",
			},
		},
	})

	if pool.ActiveCount() != 1 {
		t.Fatalf("expected 1 active gateway after gw-1 expiry, got %d", pool.ActiveCount())
	}
	if _, ok := pool.GetClient("gw-1"); ok {
		t.Fatal("expected gw-1 to be removed after lease expiry")
	}
	if _, ok := pool.GetClient("gw-2"); !ok {
		t.Fatal("expected gw-2 to remain active")
	}
}
