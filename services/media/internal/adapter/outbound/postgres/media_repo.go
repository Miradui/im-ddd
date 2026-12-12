package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	pgstorage "github.com/hxf/im-ddd/pkg/storage/postgres"
	"github.com/hxf/im-ddd/services/media/internal/domain/model"
	"github.com/hxf/im-ddd/services/media/internal/usecase/port/outbound"
)

// MediaAssetRepository implements PostgreSQL persistence for MediaAsset aggregates.
type MediaAssetRepository struct {
	pool *pgxpool.Pool
}

var _ outbound.MediaAssetRepository = (*MediaAssetRepository)(nil)

// NewMediaAssetRepository constructs a PostgreSQL MediaAssetRepository.
func NewMediaAssetRepository(pool *pgxpool.Pool) *MediaAssetRepository {
	return &MediaAssetRepository{pool: pool}
}

// EnsureInstantUploadCompatibility idempotently drops any legacy UNIQUE constraint on media_assets.object_key
// so multiple instant-hit media_assets rows can safely reference the same deduplicated MinIO object_key.
func (r *MediaAssetRepository) EnsureInstantUploadCompatibility(ctx context.Context) error {
	const ddl = `
		ALTER TABLE media_assets DROP CONSTRAINT IF EXISTS media_assets_object_key_key;
		CREATE INDEX IF NOT EXISTS idx_media_assets_object_key ON media_assets (object_key);
	`
	if _, err := r.pool.Exec(ctx, ddl); err != nil {
		return fmt.Errorf("media/postgres: ensure instant-upload compatibility: %w", err)
	}
	return nil
}

func (r *MediaAssetRepository) Create(ctx context.Context, asset *model.MediaAsset) error {
	const query = `
		INSERT INTO media_assets (
			media_id, uploader_id, kind, object_key, sha256, mime_type, size_bytes, meta_json, status, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9, $10, $11)
	`
	metaJSON := embedFileNameInMeta(asset.MetaJSON, asset.FileName)
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	_, err := exec.Exec(ctx, query,
		asset.MediaID,
		int64(asset.UploaderID),
		string(asset.Kind),
		asset.ObjectKey,
		asset.SHA256,
		asset.MimeType,
		int64(asset.SizeBytes),
		string(metaJSON),
		int16(asset.Status),
		asset.CreatedAt.UTC(),
		asset.UpdatedAt.UTC(),
	)
	if err != nil {
		return fmt.Errorf("media/postgres: insert media_asset %q: %w", asset.MediaID, err)
	}
	return nil
}

func (r *MediaAssetRepository) FindByID(ctx context.Context, mediaID string) (*model.MediaAsset, error) {
	const query = `
		SELECT media_id, uploader_id, kind, object_key, sha256, mime_type, size_bytes, meta_json, status, created_at, updated_at
		FROM media_assets
		WHERE media_id = $1
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	row := exec.QueryRow(ctx, query, mediaID)
	asset, err := scanMediaAsset(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, model.ErrMediaNotFound
		}
		return nil, fmt.Errorf("media/postgres: find media_asset %q: %w", mediaID, err)
	}
	return asset, nil
}

func (r *MediaAssetRepository) FindReadyBySHA256(ctx context.Context, sha256Hex string) (*model.MediaAsset, error) {
	const query = `
		SELECT media_id, uploader_id, kind, object_key, sha256, mime_type, size_bytes, meta_json, status, created_at, updated_at
		FROM media_assets
		WHERE sha256 = $1 AND status = $2
		ORDER BY created_at ASC
		LIMIT 1
	`
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	row := exec.QueryRow(ctx, query, sha256Hex, int16(model.MediaStatusReady))
	asset, err := scanMediaAsset(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, model.ErrMediaNotFound
		}
		return nil, fmt.Errorf("media/postgres: find ready media_asset by sha256: %w", err)
	}
	return asset, nil
}

func (r *MediaAssetRepository) Update(ctx context.Context, asset *model.MediaAsset) error {
	const query = `
		UPDATE media_assets
		SET status = $1, meta_json = $2::jsonb, updated_at = $3
		WHERE media_id = $4
	`
	metaJSON := embedFileNameInMeta(asset.MetaJSON, asset.FileName)
	exec := pgstorage.ExecutorFromContext(ctx, r.pool)
	tag, err := exec.Exec(ctx, query,
		int16(asset.Status),
		string(metaJSON),
		asset.UpdatedAt.UTC(),
		asset.MediaID,
	)
	if err != nil {
		return fmt.Errorf("media/postgres: update media_asset %q: %w", asset.MediaID, err)
	}
	if tag.RowsAffected() == 0 {
		return model.ErrMediaNotFound
	}
	return nil
}

func scanMediaAsset(row pgx.Row) (*model.MediaAsset, error) {
	var (
		mediaID    string
		uploaderID int64
		kind       string
		objectKey  string
		sha256Hex  string
		mimeType   string
		sizeBytes  int64
		metaJSON   []byte
		status     int16
		createdAt  time.Time
		updatedAt  time.Time
	)
	if err := row.Scan(
		&mediaID,
		&uploaderID,
		&kind,
		&objectKey,
		&sha256Hex,
		&mimeType,
		&sizeBytes,
		&metaJSON,
		&status,
		&createdAt,
		&updatedAt,
	); err != nil {
		return nil, err
	}
	fileName := extractFileNameFromMeta(metaJSON)
	return model.ReconstructMediaAsset(
		mediaID,
		uint64(uploaderID),
		model.MediaKind(kind),
		fileName,
		objectKey,
		sha256Hex,
		mimeType,
		uint64(sizeBytes),
		metaJSON,
		model.MediaStatus(status),
		createdAt,
		updatedAt,
	), nil
}

func embedFileNameInMeta(metaJSON []byte, fileName string) []byte {
	if len(metaJSON) == 0 || !json.Valid(metaJSON) {
		metaJSON = []byte("{}")
	}
	if fileName == "" {
		return metaJSON
	}
	var obj map[string]any
	if err := json.Unmarshal(metaJSON, &obj); err != nil || obj == nil {
		return metaJSON
	}
	if _, exists := obj["file_name"]; !exists {
		obj["file_name"] = fileName
	}
	encoded, err := json.Marshal(obj)
	if err != nil {
		return metaJSON
	}
	return encoded
}

func extractFileNameFromMeta(metaJSON []byte) string {
	if len(metaJSON) == 0 {
		return ""
	}
	var obj map[string]any
	if err := json.Unmarshal(metaJSON, &obj); err != nil {
		return ""
	}
	if fn, ok := obj["file_name"].(string); ok {
		return fn
	}
	return ""
}
