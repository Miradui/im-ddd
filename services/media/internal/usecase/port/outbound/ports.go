package outbound

import (
	"context"
	"time"

	"github.com/hxf/im-ddd/services/media/internal/domain/model"
)

// ObjectInfo holds verified metadata returned by object storage StatObject.
type ObjectInfo struct {
	Key         string
	Size        int64
	ContentType string
	ETag        string
}

// MediaAssetRepository persists and retrieves MediaAsset aggregates.
type MediaAssetRepository interface {
	Create(ctx context.Context, asset *model.MediaAsset) error
	FindByID(ctx context.Context, mediaID string) (*model.MediaAsset, error)
	FindReadyBySHA256(ctx context.Context, sha256Hex string) (*model.MediaAsset, error)
	Update(ctx context.Context, asset *model.MediaAsset) error
}

// ObjectStore abstracts MinIO/S3 presigned URL generation and object existence checks.
type ObjectStore interface {
	PresignedPutObject(ctx context.Context, objectKey string, expiry time.Duration) (string, time.Time, error)
	PresignedGetObject(ctx context.Context, objectKey string, expiry time.Duration) (string, time.Time, error)
	StatObject(ctx context.Context, objectKey string) (ObjectInfo, error)
}

// MediaIDGenerator allocates unique string identifiers (UUID) for new media assets.
type MediaIDGenerator interface {
	NewID() string
}
