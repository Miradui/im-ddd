package etcd

import (
	"encoding/json"
	"testing"

	mvccpb "go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestKeyBuilding(t *testing.T) {
	if got := BuildServicePrefix("/im/services/", "gateway"); got != "/im/services/gateway/" {
		t.Fatalf("unexpected service prefix: %q", got)
	}
	if got := BuildInstanceKey("", "gateway", "gw-1"); got != "/services/gateway/gw-1" {
		t.Fatalf("unexpected instance key: %q", got)
	}
}

func TestWatcherApplyEvents(t *testing.T) {
	w := NewWatcher(nil, "/services", nil)

	inst1 := ServiceInstance{ServiceName: "gateway", InstanceID: "gw-2", Addr: "10.0.0.2:9082"}
	inst2 := ServiceInstance{ServiceName: "gateway", InstanceID: "gw-1", Addr: "10.0.0.1:9081"}
	b1, _ := json.Marshal(inst1)
	b2, _ := json.Marshal(inst2)

	changed := w.applyEvents([]*clientv3.Event{
		{Type: clientv3.EventTypePut, Kv: &mvccpb.KeyValue{Key: []byte("/services/gateway/gw-2"), Value: b1}},
		{Type: clientv3.EventTypePut, Kv: &mvccpb.KeyValue{Key: []byte("/services/gateway/gw-1"), Value: b2}},
	})
	if !changed {
		t.Fatal("expected changed=true on puts")
	}

	got := w.Instances()
	if len(got) != 2 {
		t.Fatalf("expected 2 instances, got %d", len(got))
	}
	// Sorted deterministically by InstanceID.
	if got[0].InstanceID != "gw-1" || got[1].InstanceID != "gw-2" {
		t.Fatalf("unexpected ordering: %+v", got)
	}

	changed = w.applyEvents([]*clientv3.Event{
		{Type: clientv3.EventTypeDelete, Kv: &mvccpb.KeyValue{Key: []byte("/services/gateway/gw-1")}},
	})
	if !changed {
		t.Fatal("expected changed=true on delete")
	}
	got = w.Instances()
	if len(got) != 1 || got[0].InstanceID != "gw-2" {
		t.Fatalf("expected only gw-2 remaining, got %+v", got)
	}
}
