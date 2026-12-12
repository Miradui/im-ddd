package etcd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/hxf/im-ddd/pkg/config"
)

const (
	defaultKeyPrefix  = "/services"
	defaultTTLSeconds = int64(15)
)

// ServiceInstance describes a single registered network node/service instance.
type ServiceInstance struct {
	ServiceName string            `json:"service_name"`
	InstanceID  string            `json:"instance_id"`
	Addr        string            `json:"addr"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// NewClient creates an etcd v3 client from cfg.
func NewClient(cfg config.EtcdConfig) (*clientv3.Client, error) {
	if len(cfg.Endpoints) == 0 {
		return nil, errors.New("etcd: empty endpoints")
	}
	dialTimeout := cfg.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = 5 * time.Second
	}
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   cfg.Endpoints,
		DialTimeout: dialTimeout,
		Username:    cfg.Username,
		Password:    cfg.Password,
	})
	if err != nil {
		return nil, fmt.Errorf("etcd: create client: %w", err)
	}
	return client, nil
}

// BuildServicePrefix builds the canonical etcd key prefix for a service name.
func BuildServicePrefix(prefix, serviceName string) string {
	base := strings.TrimSpace(prefix)
	if base == "" {
		base = defaultKeyPrefix
	}
	cleaned := path.Clean("/" + strings.Trim(base, "/") + "/" + strings.Trim(serviceName, "/"))
	return cleaned + "/"
}

// BuildInstanceKey builds the canonical etcd key for a service instance.
func BuildInstanceKey(prefix, serviceName, instanceID string) string {
	return BuildServicePrefix(prefix, serviceName) + strings.Trim(instanceID, "/")
}

// Registry registers a service instance in etcd backed by an auto-renewed lease
// and supports graceful deregistration.
type Registry struct {
	client     *clientv3.Client
	prefix     string
	ttlSeconds int64
	logger     *slog.Logger

	mu      sync.Mutex
	leaseID clientv3.LeaseID
	key     string
	cancel  context.CancelFunc
	doneCh  chan struct{}
}

// NewRegistry creates a new etcd service Registry.
func NewRegistry(client *clientv3.Client, prefix string, ttlSeconds int64, logger *slog.Logger) (*Registry, error) {
	if client == nil {
		return nil, errors.New("etcd: nil client")
	}
	if strings.TrimSpace(prefix) == "" {
		prefix = defaultKeyPrefix
	}
	if ttlSeconds <= 0 {
		ttlSeconds = defaultTTLSeconds
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Registry{
		client:     client,
		prefix:     prefix,
		ttlSeconds: ttlSeconds,
		logger:     logger,
	}, nil
}

// Register puts the service instance into etcd with a lease and maintains KeepAlive in the background.
// If KeepAlive is unexpectedly interrupted, Register automatically attempts re-registration until Deregister is called.
func (r *Registry) Register(ctx context.Context, inst ServiceInstance) error {
	if strings.TrimSpace(inst.ServiceName) == "" || strings.TrimSpace(inst.InstanceID) == "" || strings.TrimSpace(inst.Addr) == "" {
		return errors.New("etcd: service_name, instance_id, and addr are required")
	}

	payload, err := json.Marshal(inst)
	if err != nil {
		return fmt.Errorf("etcd: marshal instance: %w", err)
	}
	key := BuildInstanceKey(r.prefix, inst.ServiceName, inst.InstanceID)

	r.mu.Lock()
	if r.cancel != nil {
		r.mu.Unlock()
		return errors.New("etcd: registry already active; call Deregister first")
	}

	keepCtx, cancel := context.WithCancel(context.Background())
	leaseID, kaCh, err := r.grantAndPut(ctx, keepCtx, key, string(payload))
	if err != nil {
		cancel()
		r.mu.Unlock()
		return err
	}

	doneCh := make(chan struct{})
	r.leaseID = leaseID
	r.key = key
	r.cancel = cancel
	r.doneCh = doneCh
	r.mu.Unlock()

	go r.keepAliveLoop(keepCtx, key, string(payload), kaCh, doneCh)
	return nil
}

func (r *Registry) grantAndPut(opCtx, keepCtx context.Context, key, val string) (clientv3.LeaseID, <-chan *clientv3.LeaseKeepAliveResponse, error) {
	leaseResp, err := r.client.Grant(opCtx, r.ttlSeconds)
	if err != nil {
		return 0, nil, fmt.Errorf("etcd: grant lease: %w", err)
	}

	if _, err := r.client.Put(opCtx, key, val, clientv3.WithLease(leaseResp.ID)); err != nil {
		_, _ = r.client.Revoke(context.Background(), leaseResp.ID)
		return 0, nil, fmt.Errorf("etcd: put key %q: %w", key, err)
	}

	kaCh, err := r.client.KeepAlive(keepCtx, leaseResp.ID)
	if err != nil {
		_, _ = r.client.Revoke(context.Background(), leaseResp.ID)
		return 0, nil, fmt.Errorf("etcd: start keepalive: %w", err)
	}
	return leaseResp.ID, kaCh, nil
}

func (r *Registry) keepAliveLoop(ctx context.Context, key, val string, kaCh <-chan *clientv3.LeaseKeepAliveResponse, doneCh chan struct{}) {
	defer close(doneCh)

	backoff := 500 * time.Millisecond
	const maxBackoff = 5 * time.Second

	for {
		for {
			select {
			case <-ctx.Done():
				return
			case resp, ok := <-kaCh:
				if !ok || resp == nil {
					goto reconnect
				}
				backoff = 500 * time.Millisecond
			}
		}

	reconnect:
		r.logger.Warn("etcd lease keepalive channel closed, attempting re-registration", slog.String("key", key))
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}

			opCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			leaseID, nextCh, err := r.grantAndPut(opCtx, ctx, key, val)
			cancel()
			if err != nil {
				r.logger.Error("etcd re-registration failed", slog.String("key", key), slog.Any("error", err))
				backoff *= 2
				if backoff > maxBackoff {
					backoff = maxBackoff
				}
				continue
			}

			r.mu.Lock()
			r.leaseID = leaseID
			r.mu.Unlock()
			kaCh = nextCh
			r.logger.Info("etcd service re-registered", slog.String("key", key))
			break
		}
	}
}

// Deregister stops the keepalive loop and revokes the etcd lease, removing the service key immediately.
func (r *Registry) Deregister(ctx context.Context) error {
	r.mu.Lock()
	cancel := r.cancel
	doneCh := r.doneCh
	leaseID := r.leaseID
	r.cancel = nil
	r.doneCh = nil
	r.leaseID = 0
	r.key = ""
	r.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if doneCh != nil {
		<-doneCh
	}
	if leaseID == 0 {
		return nil
	}

	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var opCancel context.CancelFunc
		ctx, opCancel = context.WithTimeout(ctx, 3*time.Second)
		defer opCancel()
	}
	if _, err := r.client.Revoke(ctx, leaseID); err != nil {
		return fmt.Errorf("etcd: revoke lease %d: %w", leaseID, err)
	}
	return nil
}

// Watcher observes active service instances under a prefix in etcd.
type Watcher struct {
	client *clientv3.Client
	prefix string
	logger *slog.Logger

	mu        sync.RWMutex
	instances map[string]ServiceInstance
}

// NewWatcher creates a prefix-based etcd service discovery Watcher.
func NewWatcher(client *clientv3.Client, prefix string, logger *slog.Logger) *Watcher {
	if strings.TrimSpace(prefix) == "" {
		prefix = defaultKeyPrefix
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Watcher{
		client:    client,
		prefix:    prefix,
		logger:    logger,
		instances: make(map[string]ServiceInstance),
	}
}

// List fetches the current active instances for serviceName along with the etcd revision.
func (w *Watcher) List(ctx context.Context, serviceName string) ([]ServiceInstance, int64, error) {
	if w.client == nil {
		return nil, 0, errors.New("etcd: nil client")
	}
	keyPrefix := BuildServicePrefix(w.prefix, serviceName)
	resp, err := w.client.Get(ctx, keyPrefix, clientv3.WithPrefix())
	if err != nil {
		return nil, 0, fmt.Errorf("etcd: list prefix %q: %w", keyPrefix, err)
	}

	next := make(map[string]ServiceInstance, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		var inst ServiceInstance
		if err := json.Unmarshal(kv.Value, &inst); err != nil {
			w.logger.Warn("etcd: skip invalid instance payload", slog.String("key", string(kv.Key)), slog.Any("error", err))
			continue
		}
		next[string(kv.Key)] = inst
	}

	w.mu.Lock()
	w.instances = next
	snapshot := w.snapshotLocked()
	w.mu.Unlock()

	return snapshot, resp.Header.Revision, nil
}

// Instances returns a deterministic snapshot of the most recently observed instances.
func (w *Watcher) Instances() []ServiceInstance {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.snapshotLocked()
}

// Watch loads the initial service instances, invokes onChange, and watches for live updates
// until ctx is canceled. Automatically recovers from watch compaction by re-listing.
func (w *Watcher) Watch(ctx context.Context, serviceName string, onChange func(instances []ServiceInstance)) error {
	if w.client == nil {
		return errors.New("etcd: nil client")
	}
	keyPrefix := BuildServicePrefix(w.prefix, serviceName)

	for {
		snapshot, rev, err := w.List(ctx, serviceName)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		if onChange != nil {
			onChange(snapshot)
		}

		watchCh := w.client.Watch(ctx, keyPrefix, clientv3.WithPrefix(), clientv3.WithRev(rev+1))
		relist := false
		for !relist {
			select {
			case <-ctx.Done():
				return nil
			case resp, ok := <-watchCh:
				if !ok {
					if ctx.Err() != nil {
						return nil
					}
					relist = true
					break
				}
				if err := resp.Err(); err != nil {
					w.logger.Warn("etcd watch error, resyncing", slog.String("prefix", keyPrefix), slog.Any("error", err))
					relist = true
					break
				}

				changed := w.applyEvents(resp.Events)
				if changed && onChange != nil {
					onChange(w.Instances())
				}
			}
		}

		select {
		case <-ctx.Done():
			return nil
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (w *Watcher) applyEvents(events []*clientv3.Event) bool {
	if len(events) == 0 {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	changed := false
	for _, ev := range events {
		key := string(ev.Kv.Key)
		switch ev.Type {
		case clientv3.EventTypePut:
			var inst ServiceInstance
			if err := json.Unmarshal(ev.Kv.Value, &inst); err != nil {
				w.logger.Warn("etcd: skip invalid watch payload", slog.String("key", key), slog.Any("error", err))
				continue
			}
			w.instances[key] = inst
			changed = true
		case clientv3.EventTypeDelete:
			if _, exists := w.instances[key]; exists {
				delete(w.instances, key)
				changed = true
			}
		}
	}
	return changed
}

func (w *Watcher) snapshotLocked() []ServiceInstance {
	out := make([]ServiceInstance, 0, len(w.instances))
	for _, inst := range w.instances {
		out = append(out, inst)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].ServiceName != out[j].ServiceName {
			return out[i].ServiceName < out[j].ServiceName
		}
		return out[i].InstanceID < out[j].InstanceID
	})
	return out
}
