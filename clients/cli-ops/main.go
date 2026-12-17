// Command cli-ops performs authorized operational maintenance tasks for im-ddd:
//   - cleanup-outbox:       prune expired SENT/FAILED outbox rows across MongoDB and PostgreSQL
//   - cleanup-orphan-media: detect and remove unreferenced MinIO objects and stale UPLOADING rows
//   - rebuild-search:       rebuild OpenSearch im_messages_v1 from authoritative MongoDB messages
//
// All destructive subcommands default to dry-run and require an explicit --execute flag.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"go.mongodb.org/mongo-driver/v2/bson"
	mongodrv "go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var defaultPostgresDBs = []string{
	"im_identity",
	"im_relation",
	"im_group",
	"im_conversation",
	"im_media",
}

// OrphanPlan holds the pure diff result between MinIO objects and PostgreSQL media_assets rows.
type OrphanPlan struct {
	TotalObjects       int
	ReferencedObjects  int
	ProtectedRecent    int
	OrphanObjectKeys   []string
	StaleUploadingIDs  []string
}

type MediaRow struct {
	MediaID   string
	ObjectKey string
	Status    int16 // 1=UPLOADING, 2=READY, 3=FAILED
	CreatedAt time.Time
}

type StorageObject struct {
	Key          string
	Size         int64
	LastModified time.Time
}

// ComputeOrphanPlan computes which MinIO objects are unreferenced orphans and which UPLOADING
// rows have expired past grace. Active READY rows (status=2) and recent UPLOADING rows
// (within grace) protect their object_key from deletion (including deduplicated instant-hit keys).
func ComputeOrphanPlan(rows []MediaRow, objects []StorageObject, now time.Time, grace time.Duration) OrphanPlan {
	cutoff := now.Add(-grace)
	protectedKeys := make(map[string]struct{}, len(rows))
	var staleUploading []string

	for _, r := range rows {
		switch r.Status {
		case 2: // READY
			protectedKeys[r.ObjectKey] = struct{}{}
		case 1: // UPLOADING
			if r.CreatedAt.After(cutoff) {
				protectedKeys[r.ObjectKey] = struct{}{}
			} else {
				staleUploading = append(staleUploading, r.MediaID)
			}
		}
	}

	plan := OrphanPlan{
		TotalObjects:      len(objects),
		StaleUploadingIDs: staleUploading,
	}
	for _, obj := range objects {
		if _, ok := protectedKeys[obj.Key]; ok {
			plan.ReferencedObjects++
			continue
		}
		if obj.LastModified.After(cutoff) {
			plan.ProtectedRecent++
			continue
		}
		plan.OrphanObjectKeys = append(plan.OrphanObjectKeys, obj.Key)
	}
	return plan
}

// SearchDocRecord represents a minimal authoritative MongoDB message record for search rebuilding.
type SearchDocRecord struct {
	ID             int64  `bson:"_id"`
	ConversationID string `bson:"conversation_id"`
	ConvType       int32  `bson:"conv_type"`
	Seq            int64  `bson:"seq"`
	SenderID       int64  `bson:"sender_id"`
	ClientMsgID    string `bson:"client_msg_id"`
	MsgType        int32  `bson:"msg_type"`
	Status         int32  `bson:"status"` // 1=NORMAL, 2=RECALLED
	CreatedAtMs    int64  `bson:"created_at_ms"`
	Payload        struct {
		Text *struct {
			Content string `bson:"content"`
		} `bson:"text,omitempty"`
		File *struct {
			FileName string `bson:"file_name"`
		} `bson:"file,omitempty"`
	} `bson:"payload"`
}

// BuildOpenSearchBulkPayload encodes a batch of MongoDB messages into OpenSearch _bulk NDJSON.
// Recalled messages (status == 2) are written as tombstone documents ({recalled: true}) with no
// text/filename so recalled content can never reappear after a search rebuild.
func BuildOpenSearchBulkPayload(index string, records []SearchDocRecord) (body []byte, indexed int, tombstones int) {
	var buf bytes.Buffer
	for _, rec := range records {
		docID := strconv.FormatInt(rec.ID, 10)
		meta, _ := json.Marshal(map[string]any{
			"index": map[string]any{"_index": index, "_id": docID},
		})
		if rec.Status == 2 {
			doc, _ := json.Marshal(map[string]any{
				"msg_id":          rec.ID,
				"conversation_id": rec.ConversationID,
				"seq":             rec.Seq,
				"recalled":        true,
			})
			buf.Write(meta)
			buf.WriteByte('\n')
			buf.Write(doc)
			buf.WriteByte('\n')
			tombstones++
			continue
		}

		text := ""
		if rec.Payload.Text != nil {
			text = strings.TrimSpace(rec.Payload.Text.Content)
		}
		fileName := ""
		if rec.Payload.File != nil {
			fileName = strings.TrimSpace(rec.Payload.File.FileName)
		}
		if text == "" && fileName == "" {
			continue
		}
		doc, _ := json.Marshal(map[string]any{
			"msg_id":          rec.ID,
			"conversation_id": rec.ConversationID,
			"conv_type":       rec.ConvType,
			"seq":             rec.Seq,
			"sender_id":       rec.SenderID,
			"client_msg_id":   rec.ClientMsgID,
			"msg_type":        rec.MsgType,
			"text_content":    text,
			"file_name":       fileName,
			"recalled":        false,
			"created_at_ms":   rec.CreatedAtMs,
		})
		buf.Write(meta)
		buf.WriteByte('\n')
		buf.Write(doc)
		buf.WriteByte('\n')
		indexed++
	}
	return buf.Bytes(), indexed, tombstones
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := dispatch(ctx, os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "cli-ops: %v\n", err)
		os.Exit(1)
	}
}

func dispatch(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: cli-ops <cleanup-outbox|cleanup-orphan-media|rebuild-search> [flags]")
	}
	switch args[0] {
	case "cleanup-outbox":
		return runCleanupOutbox(ctx, args[1:], out)
	case "cleanup-orphan-media":
		return runCleanupOrphanMedia(ctx, args[1:], out)
	case "rebuild-search":
		return runRebuildSearch(ctx, args[1:], out)
	default:
		return fmt.Errorf("unknown subcommand %q (expected cleanup-outbox, cleanup-orphan-media, rebuild-search)", args[0])
	}
}

func runCleanupOutbox(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("cleanup-outbox", flag.ContinueOnError)
	mongoURI := fs.String("mongo-uri", envOr("MONGO_URI", "mongodb://127.0.0.1:27017/im_message?replicaSet=rs0&directConnection=true"), "MongoDB URI")
	mongoDB := fs.String("mongo-db", "im_message", "MongoDB database")
	pgBase := fs.String("pg-base-dsn", envOr("PG_BASE_DSN", "postgres://im_user:im_pass@127.0.0.1:5432"), "PostgreSQL base DSN without /dbname")
	dbsCSV := fs.String("pg-dbs", strings.Join(defaultPostgresDBs, ","), "Comma-separated PostgreSQL DB names")
	olderThan := fs.Duration("older-than", 24*time.Hour, "Delete SENT/FAILED outbox rows older than this duration")
	statusVal := fs.String("status", "SENT", "Target outbox status: SENT or FAILED")
	execute := fs.Bool("execute", false, "Actually delete matching rows (default dry-run)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	st := strings.ToUpper(strings.TrimSpace(*statusVal))
	if st != "SENT" && st != "FAILED" {
		return fmt.Errorf("invalid --status %q (must be SENT or FAILED)", st)
	}

	cutoff := time.Now().UTC().Add(-*olderThan)
	summary := map[string]any{
		"action":    "cleanup-outbox",
		"execute":   *execute,
		"status":    st,
		"cutoff":    cutoff.Format(time.RFC3339),
		"postgres":  map[string]int64{},
		"mongo":     int64(0),
	}

	// 1. MongoDB im_message.outbox_events (outbox.Status int16: 0=PENDING, 1=PROCESSING, 2=SENT, 3=FAILED)
	if strings.TrimSpace(*mongoURI) != "" {
		mc, err := mongodrv.Connect(options.Client().ApplyURI(*mongoURI))
		if err != nil {
			return fmt.Errorf("connect mongo: %w", err)
		}
		defer func() { _ = mc.Disconnect(context.Background()) }()

		coll := mc.Database(*mongoDB).Collection("outbox_events")
		mongoStatus := int16(2) // SENT
		tsField := "sent_at"
		if st == "FAILED" {
			mongoStatus = int16(3) // FAILED
			tsField = "created_at"
		}
		filter := bson.D{
			{Key: "status", Value: mongoStatus},
			{Key: tsField, Value: bson.D{{Key: "$lt", Value: cutoff}}},
		}
		if *execute {
			res, err := coll.DeleteMany(ctx, filter)
			if err != nil {
				return fmt.Errorf("delete mongo outbox: %w", err)
			}
			summary["mongo"] = res.DeletedCount
		} else {
			cnt, err := coll.CountDocuments(ctx, filter)
			if err != nil {
				return fmt.Errorf("count mongo outbox: %w", err)
			}
			summary["mongo"] = cnt
		}
	}

	// 2. PostgreSQL service databases (status SMALLINT: 0=PENDING, 1=SENT, 2=FAILED)
	pgStatusCode := int16(1)
	if st == "FAILED" {
		pgStatusCode = 2
	}
	pgCounts := summary["postgres"].(map[string]int64)
	if strings.TrimSpace(*pgBase) != "" {
		base := strings.TrimRight(*pgBase, "/")
		for _, dbName := range strings.Split(*dbsCSV, ",") {
			dbName = strings.TrimSpace(dbName)
			if dbName == "" {
				continue
			}
			dsn := fmt.Sprintf("%s/%s?sslmode=disable", base, dbName)
			pool, err := pgxpool.New(ctx, dsn)
			if err != nil {
				return fmt.Errorf("connect postgres %s: %w", dbName, err)
			}
			var count int64
			if *execute {
				tag, execErr := pool.Exec(ctx,
					`DELETE FROM outbox_events WHERE status = $1 AND COALESCE(sent_at, created_at) < $2`,
					pgStatusCode, cutoff,
				)
				pool.Close()
				if execErr != nil {
					return fmt.Errorf("delete postgres %s outbox: %w", dbName, execErr)
				}
				count = tag.RowsAffected()
			} else {
				scanErr := pool.QueryRow(ctx,
					`SELECT COUNT(*) FROM outbox_events WHERE status = $1 AND COALESCE(sent_at, created_at) < $2`,
					pgStatusCode, cutoff,
				).Scan(&count)
				pool.Close()
				if scanErr != nil {
					return fmt.Errorf("count postgres %s outbox: %w", dbName, scanErr)
				}
			}
			pgCounts[dbName] = count
		}
	}

	return writeJSON(out, summary)
}

func runCleanupOrphanMedia(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("cleanup-orphan-media", flag.ContinueOnError)
	pgDSN := fs.String("media-pg-dsn", envOr("MEDIA_PG_DSN", "postgres://im_user:im_pass@127.0.0.1:5432/im_media?sslmode=disable"), "PostgreSQL DSN for im_media")
	minioEndpoint := fs.String("minio-endpoint", envOr("MINIO_ENDPOINT", "127.0.0.1:9000"), "MinIO endpoint host:port")
	minioAccess := fs.String("minio-access-key", envOr("MINIO_ACCESS_KEY", "im_minio"), "MinIO access key")
	minioSecret := fs.String("minio-secret-key", envOr("MINIO_SECRET_KEY", "im_minio_pass"), "MinIO secret key")
	bucket := fs.String("bucket", envOr("MINIO_BUCKET", "im-media"), "MinIO bucket name")
	useSSL := fs.Bool("minio-ssl", false, "Use TLS for MinIO")
	grace := fs.Duration("grace", time.Hour, "Protect recent objects and UPLOADING rows newer than this grace period")
	execute := fs.Bool("execute", false, "Actually delete orphan MinIO objects and mark stale UPLOADING rows FAILED")
	if err := fs.Parse(args); err != nil {
		return err
	}

	pool, err := pgxpool.New(ctx, *pgDSN)
	if err != nil {
		return fmt.Errorf("connect im_media postgres: %w", err)
	}
	defer pool.Close()

	dbRows, err := pool.Query(ctx, `SELECT media_id, object_key, status, created_at FROM media_assets`)
	if err != nil {
		return fmt.Errorf("query media_assets: %w", err)
	}
	var mediaRows []MediaRow
	for dbRows.Next() {
		var r MediaRow
		if err := dbRows.Scan(&r.MediaID, &r.ObjectKey, &r.Status, &r.CreatedAt); err != nil {
			dbRows.Close()
			return fmt.Errorf("scan media_assets: %w", err)
		}
		mediaRows = append(mediaRows, r)
	}
	dbRows.Close()
	if err := dbRows.Err(); err != nil {
		return err
	}

	mc, err := minio.New(*minioEndpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(*minioAccess, *minioSecret, ""),
		Secure: *useSSL,
	})
	if err != nil {
		return fmt.Errorf("init minio client: %w", err)
	}

	exists, err := mc.BucketExists(ctx, *bucket)
	if err != nil {
		return fmt.Errorf("check minio bucket %q: %w", *bucket, err)
	}
	var objects []StorageObject
	if exists {
		for info := range mc.ListObjects(ctx, *bucket, minio.ListObjectsOptions{Recursive: true}) {
			if info.Err != nil {
				return fmt.Errorf("list minio objects: %w", info.Err)
			}
			objects = append(objects, StorageObject{
				Key:          info.Key,
				Size:         info.Size,
				LastModified: info.LastModified,
			})
		}
	}

	plan := ComputeOrphanPlan(mediaRows, objects, time.Now().UTC(), *grace)
	deletedObjects := 0
	expiredRows := int64(0)

	if *execute {
		for _, key := range plan.OrphanObjectKeys {
			if err := mc.RemoveObject(ctx, *bucket, key, minio.RemoveObjectOptions{}); err != nil {
				return fmt.Errorf("remove minio object %q: %w", key, err)
			}
			deletedObjects++
		}
		if len(plan.StaleUploadingIDs) > 0 {
			tag, err := pool.Exec(ctx,
				`UPDATE media_assets SET status = 3, updated_at = NOW() WHERE status = 1 AND media_id = ANY($1)`,
				plan.StaleUploadingIDs,
			)
			if err != nil {
				return fmt.Errorf("expire stale uploading rows: %w", err)
			}
			expiredRows = tag.RowsAffected()
		}
	}

	return writeJSON(out, map[string]any{
		"action":             "cleanup-orphan-media",
		"execute":            *execute,
		"bucket":             *bucket,
		"total_objects":      plan.TotalObjects,
		"referenced_objects": plan.ReferencedObjects,
		"protected_recent":   plan.ProtectedRecent,
		"orphan_objects":     len(plan.OrphanObjectKeys),
		"stale_uploading":    len(plan.StaleUploadingIDs),
		"deleted_objects":    deletedObjects,
		"expired_db_rows":    expiredRows,
	})
}

func runRebuildSearch(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("rebuild-search", flag.ContinueOnError)
	mongoURI := fs.String("mongo-uri", envOr("MONGO_URI", "mongodb://127.0.0.1:27017/im_message?replicaSet=rs0&directConnection=true"), "MongoDB URI")
	mongoDB := fs.String("mongo-db", "im_message", "MongoDB database")
	opensearchURL := fs.String("opensearch-url", envOr("OPENSEARCH_URL", "http://127.0.0.1:9200"), "OpenSearch base URL")
	indexName := fs.String("index", "im_messages_v1", "Target OpenSearch index name")
	batchSize := fs.Int("batch-size", 200, "Bulk upsert batch size")
	execute := fs.Bool("execute", false, "Actually push bulk documents into OpenSearch (default dry-run)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *batchSize <= 0 {
		*batchSize = 200
	}

	mc, err := mongodrv.Connect(options.Client().ApplyURI(*mongoURI))
	if err != nil {
		return fmt.Errorf("connect mongo: %w", err)
	}
	defer func() { _ = mc.Disconnect(context.Background()) }()

	coll := mc.Database(*mongoDB).Collection("messages")
	cur, err := coll.Find(ctx, bson.D{}, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		return fmt.Errorf("scan mongo messages: %w", err)
	}
	defer func() { _ = cur.Close(ctx) }()

	httpClient := &http.Client{Timeout: 10 * time.Second}
	baseURL := strings.TrimRight(strings.TrimSpace(*opensearchURL), "/")

	var (
		scanned    int
		indexed    int
		tombstones int
		batches    int
		batch      = make([]SearchDocRecord, 0, *batchSize)
	)

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		payload, idxCnt, tombCnt := BuildOpenSearchBulkPayload(*indexName, batch)
		indexed += idxCnt
		tombstones += tombCnt
		batch = batch[:0]
		if !*execute || len(payload) == 0 {
			return nil
		}
		batches++
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/_bulk?refresh=false", bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/x-ndjson")
		resp, err := httpClient.Do(req)
		if err != nil {
			return fmt.Errorf("opensearch _bulk failed: %w", err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode >= 300 {
			raw, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
			return fmt.Errorf("opensearch _bulk status=%d body=%s", resp.StatusCode, string(raw))
		}
		return nil
	}

	for cur.Next(ctx) {
		var rec SearchDocRecord
		if err := cur.Decode(&rec); err != nil {
			return fmt.Errorf("decode mongo message: %w", err)
		}
		scanned++
		batch = append(batch, rec)
		if len(batch) >= *batchSize {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := cur.Err(); err != nil {
		return err
	}
	if err := flush(); err != nil {
		return err
	}

	if *execute && batches > 0 {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/"+*indexName+"/_refresh", nil)
		if resp, err := httpClient.Do(req); err == nil {
			_ = resp.Body.Close()
		}
	}

	return writeJSON(out, map[string]any{
		"action":     "rebuild-search",
		"execute":    *execute,
		"index":      *indexName,
		"scanned":    scanned,
		"indexed":    indexed,
		"tombstones": tombstones,
		"batches":    batches,
	})
}

func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func envOr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}
