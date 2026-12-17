package admin

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodrv "go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var (
	pgServiceDBs = []string{"im_identity", "im_relation", "im_group", "im_conversation", "im_media"}
	dlqTopics    = []string{
		"im.message.accepted.dlq",
		"im.message.recalled.dlq",
		"im.group.events.dlq",
		"im.conversation.read.dlq",
		"im.relation.events.dlq",
		"im.push.offline.dlq",
	}
)

// CollectorConfig configures live cluster telemetry endpoints for ops-admin.
type CollectorConfig struct {
	EtcdEndpoints     []string
	EtcdPrefix        string
	GatewayAdminAddrs map[string]string
	ServiceAdminAddrs map[string]string
	MongoURI          string
	MongoDB           string
	PGBaseDSN         string
	RedisAddr         string
	RedisPassword     string
	KafkaBrokers      []string
	MinIOEndpoint     string
	MinIOAccessKey    string
	MinIOSecretKey    string
	MinIOBucket       string
	JaegerUIURL       string
	PrometheusUIURL   string
	GrafanaUIURL      string
}

// LiveCollector implements Provider against the real distributed IM infrastructure.
// It strictly collects metadata/counts/metrics and never queries message body text.
type LiveCollector struct {
	cfg        CollectorConfig
	httpClient *http.Client
}

// NewLiveCollector constructs a LiveCollector.
func NewLiveCollector(cfg CollectorConfig) *LiveCollector {
	return &LiveCollector{
		cfg:        cfg,
		httpClient: &http.Client{Timeout: 2 * time.Second},
	}
}

func (c *LiveCollector) TracingInfo() TracingSummary {
	return TracingSummary{
		JaegerUIURL:     c.cfg.JaegerUIURL,
		PrometheusUIURL: c.cfg.PrometheusUIURL,
		GrafanaUIURL:    c.cfg.GrafanaUIURL,
	}
}

func (c *LiveCollector) CollectGateways(ctx context.Context) []GatewayNodeTelemetry {
	nodes := make(map[string]GatewayNodeTelemetry)
	for gwID, adminAddr := range c.cfg.GatewayAdminAddrs {
		nodes[gwID] = GatewayNodeTelemetry{GatewayID: gwID, AdminAddr: adminAddr}
	}

	if len(c.cfg.EtcdEndpoints) > 0 {
		cli, err := clientv3.New(clientv3.Config{
			Endpoints:   c.cfg.EtcdEndpoints,
			DialTimeout: 2 * time.Second,
		})
		if err == nil {
			defer func() { _ = cli.Close() }()
			prefix := strings.TrimRight(c.cfg.EtcdPrefix, "/") + "/gateways/"
			resp, getErr := cli.Get(ctx, prefix, clientv3.WithPrefix())
			if getErr == nil {
				for _, kv := range resp.Kvs {
					var inst struct {
						InstanceID string            `json:"instance_id"`
						Addr       string            `json:"addr"`
						Metadata   map[string]string `json:"metadata"`
					}
					if json.Unmarshal(kv.Value, &inst) != nil {
						continue
					}
					id := inst.InstanceID
					if id == "" {
						id = strings.TrimPrefix(string(kv.Key), prefix)
					}
					cur := nodes[id]
					cur.GatewayID = id
					cur.GRPCAddr = inst.Metadata["grpc_addr"]
					if cur.GRPCAddr == "" {
						cur.GRPCAddr = inst.Addr
					}
					cur.WSAddr = inst.Metadata["ws_addr"]
					if cur.AdminAddr == "" {
						cur.AdminAddr = c.cfg.GatewayAdminAddrs[id]
					}
					nodes[id] = cur
				}
			}
		}
	}

	out := make([]GatewayNodeTelemetry, 0, len(nodes))
	for _, n := range nodes {
		if n.AdminAddr != "" {
			n.Ready = c.probeHTTP(ctx, "http://"+n.AdminAddr+"/readyz")
			metrics, err := c.scrapeMetrics(ctx, "http://"+n.AdminAddr+"/metrics")
			if err != nil {
				n.Error = err.Error()
			} else {
				n.ActiveConnections = metrics["im_gateway_active_connections"]
				n.Draining = metrics["im_gateway_draining"] > 0
				n.Goroutines = metrics["go_goroutines"]
				n.HeapAllocBytes = metrics["go_memstats_heap_alloc_bytes"]
				n.ResidentBytes = metrics["process_resident_memory_bytes"]
				n.SendBatchesTotal = metrics["im_gateway_send_batches_total"]
			}
		}
		out = append(out, n)
	}
	return out
}

func (c *LiveCollector) CollectServices(ctx context.Context) []ServiceHealth {
	out := make([]ServiceHealth, 0, len(c.cfg.ServiceAdminAddrs))
	for name, addr := range c.cfg.ServiceAdminAddrs {
		ready := c.probeHTTP(ctx, "http://"+addr+"/healthz")
		status := "down"
		if ready {
			status = "healthy"
		}
		out = append(out, ServiceHealth{
			Name:   name,
			Addr:   addr,
			Ready:  ready,
			Status: status,
		})
	}
	return out
}

func (c *LiveCollector) CollectFailedTasks(ctx context.Context) FailedTaskSummary {
	summary := FailedTaskSummary{
		PGOutboxPending: make(map[string]int64),
		PGOutboxFailed:  make(map[string]int64),
		KafkaDLQOffsets: make(map[string]int64),
	}

	if c.cfg.MongoURI != "" {
		mc, err := mongodrv.Connect(options.Client().ApplyURI(c.cfg.MongoURI))
		if err != nil {
			summary.Errors = append(summary.Errors, "mongo: "+err.Error())
		} else {
			defer func() { _ = mc.Disconnect(context.Background()) }()
			coll := mc.Database(c.cfg.MongoDB).Collection("outbox_events")
			if n, err := coll.CountDocuments(ctx, bson.D{{Key: "status", Value: int16(0)}}); err == nil {
				summary.MongoOutboxPending = n
			}
			if n, err := coll.CountDocuments(ctx, bson.D{{Key: "status", Value: int16(3)}}); err == nil {
				summary.MongoOutboxFailed = n
			}
		}
	}

	if c.cfg.PGBaseDSN != "" {
		base := strings.TrimRight(c.cfg.PGBaseDSN, "/")
		for _, dbName := range pgServiceDBs {
			pool, err := pgxpool.New(ctx, fmt.Sprintf("%s/%s?sslmode=disable", base, dbName))
			if err != nil {
				summary.Errors = append(summary.Errors, dbName+": "+err.Error())
				continue
			}
			var pending, failed int64
			_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_events WHERE status = 0`).Scan(&pending)
			_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_events WHERE status = 2`).Scan(&failed)
			pool.Close()
			summary.PGOutboxPending[dbName] = pending
			summary.PGOutboxFailed[dbName] = failed
		}
	}

	if len(c.cfg.KafkaBrokers) > 0 {
		cl, err := kgo.NewClient(kgo.SeedBrokers(c.cfg.KafkaBrokers...))
		if err != nil {
			summary.Errors = append(summary.Errors, "kafka: "+err.Error())
		} else {
			defer cl.Close()
			metaReq := kmsg.NewPtrMetadataRequest()
			metaReq.AllowAutoTopicCreation = false
			for _, t := range dlqTopics {
				mt := kmsg.NewMetadataRequestTopic()
				mt.Topic = kmsg.StringPtr(t)
				metaReq.Topics = append(metaReq.Topics, mt)
			}
			metaResp, metaErr := metaReq.RequestWith(ctx, cl)
			if metaErr != nil {
				summary.Errors = append(summary.Errors, "kafka metadata: "+metaErr.Error())
			} else {
				loReq := kmsg.NewPtrListOffsetsRequest()
				loReq.ReplicaID = -1
				for _, topic := range metaResp.Topics {
					if topic.ErrorCode != 0 || topic.Topic == nil || len(topic.Partitions) == 0 {
						continue
					}
					lt := kmsg.NewListOffsetsRequestTopic()
					lt.Topic = *topic.Topic
					for _, p := range topic.Partitions {
						lp := kmsg.NewListOffsetsRequestTopicPartition()
						lp.Partition = p.Partition
						lp.Timestamp = -1 // latest / end offset
						lt.Partitions = append(lt.Partitions, lp)
					}
					loReq.Topics = append(loReq.Topics, lt)
				}
				if len(loReq.Topics) > 0 {
					sharded := cl.RequestSharded(ctx, loReq)
					for _, sr := range sharded {
						if sr.Err != nil || sr.Resp == nil {
							continue
						}
						resp, ok := sr.Resp.(*kmsg.ListOffsetsResponse)
						if !ok {
							continue
						}
						for _, t := range resp.Topics {
							for _, p := range t.Partitions {
								if p.ErrorCode == 0 && p.Offset > 0 {
									summary.KafkaDLQOffsets[t.Topic] += p.Offset
								}
							}
						}
					}
				}
			}
		}
	}

	return summary
}

func (c *LiveCollector) CollectStorage(ctx context.Context) StorageSummary {
	summary := StorageSummary{
		PostgresDBSizeBytes: make(map[string]int64),
		MinIOBucket:         c.cfg.MinIOBucket,
	}

	if c.cfg.PGBaseDSN != "" {
		base := strings.TrimRight(c.cfg.PGBaseDSN, "/")
		for _, dbName := range pgServiceDBs {
			pool, err := pgxpool.New(ctx, fmt.Sprintf("%s/%s?sslmode=disable", base, dbName))
			if err != nil {
				summary.Errors = append(summary.Errors, dbName+": "+err.Error())
				continue
			}
			var size int64
			_ = pool.QueryRow(ctx, `SELECT pg_database_size(current_database())`).Scan(&size)
			pool.Close()
			summary.PostgresDBSizeBytes[dbName] = size
		}
	}

	if c.cfg.MongoURI != "" {
		mc, err := mongodrv.Connect(options.Client().ApplyURI(c.cfg.MongoURI))
		if err != nil {
			summary.Errors = append(summary.Errors, "mongo: "+err.Error())
		} else {
			defer func() { _ = mc.Disconnect(context.Background()) }()
			db := mc.Database(c.cfg.MongoDB)
			if n, err := db.Collection("messages").EstimatedDocumentCount(ctx); err == nil {
				summary.MongoMessagesCount = n
			}
			if n, err := db.Collection("outbox_events").EstimatedDocumentCount(ctx); err == nil {
				summary.MongoOutboxCount = n
			}
		}
	}

	if c.cfg.RedisAddr != "" {
		rdb := redis.NewClient(&redis.Options{Addr: c.cfg.RedisAddr, Password: c.cfg.RedisPassword})
		defer func() { _ = rdb.Close() }()
		if n, err := rdb.DBSize(ctx).Result(); err == nil {
			summary.RedisKeys = n
		}
		if info, err := rdb.Info(ctx, "memory").Result(); err == nil {
			for _, line := range strings.Split(info, "\n") {
				if strings.HasPrefix(line, "used_memory_human:") {
					summary.RedisUsedMemory = strings.TrimSpace(strings.TrimPrefix(line, "used_memory_human:"))
					break
				}
			}
		}
	}

	if c.cfg.MinIOEndpoint != "" && c.cfg.MinIOBucket != "" {
		mc, err := minio.New(c.cfg.MinIOEndpoint, &minio.Options{
			Creds:  credentials.NewStaticV4(c.cfg.MinIOAccessKey, c.cfg.MinIOSecretKey, ""),
			Secure: false,
		})
		if err == nil {
			if ok, err := mc.BucketExists(ctx, c.cfg.MinIOBucket); err == nil && ok {
				for obj := range mc.ListObjects(ctx, c.cfg.MinIOBucket, minio.ListObjectsOptions{Recursive: true}) {
					if obj.Err != nil {
						break
					}
					summary.MinIOObjects++
					summary.MinIOTotalBytes += obj.Size
				}
			}
		}
	}

	return summary
}

func (c *LiveCollector) probeHTTP(ctx context.Context, url string) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return false
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode >= 200 && resp.StatusCode < 300
}

func (c *LiveCollector) scrapeMetrics(ctx context.Context, url string) (map[string]float64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}
	out := make(map[string]float64)
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		name := fields[0]
		if strings.Contains(name, "{") {
			continue
		}
		if v, err := strconv.ParseFloat(fields[1], 64); err == nil {
			out[name] = v
		}
	}
	return out, sc.Err()
}
