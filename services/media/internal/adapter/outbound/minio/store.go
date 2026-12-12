package minio

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	miniogo "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/hxf/im-ddd/services/media/internal/domain/model"
	"github.com/hxf/im-ddd/services/media/internal/usecase/port/outbound"
)

// Config configures the MinIO S3-compatible object store adapter.
type Config struct {
	Endpoint       string
	PublicEndpoint string
	AccessKey      string
	SecretKey      string
	Bucket         string
	UseSSL         bool
}

// Store implements outbound.ObjectStore using minio-go/v7.
type Store struct {
	client        *miniogo.Client
	presignClient *miniogo.Client
	bucket        string
}

var _ outbound.ObjectStore = (*Store)(nil)

// NewStore initializes a MinIO client and idempotently ensures the configured bucket exists.
func NewStore(ctx context.Context, cfg Config) (*Store, error) {
	endpoint := strings.TrimSpace(cfg.Endpoint)
	if endpoint == "" {
		return nil, fmt.Errorf("media/minio: empty endpoint")
	}
	bucket := strings.TrimSpace(cfg.Bucket)
	if bucket == "" {
		bucket = "im-media"
	}

	creds := credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, "")
	client, err := miniogo.New(endpoint, &miniogo.Options{
		Creds:  creds,
		Secure: cfg.UseSSL,
	})
	if err != nil {
		return nil, fmt.Errorf("media/minio: create client: %w", err)
	}

	presignClient := client
	if publicEndpoint := strings.TrimSpace(cfg.PublicEndpoint); publicEndpoint != "" && publicEndpoint != endpoint {
		presignClient, err = miniogo.New(publicEndpoint, &miniogo.Options{
			Creds:  creds,
			Secure: cfg.UseSSL,
			Region: "us-east-1",
		})
		if err != nil {
			return nil, fmt.Errorf("media/minio: create presign client: %w", err)
		}
	}

	store := &Store{
		client:        client,
		presignClient: presignClient,
		bucket:        bucket,
	}
	if err := store.EnsureBucket(ctx); err != nil {
		return nil, err
	}
	return store, nil
}

// EnsureBucket checks whether the bucket exists and creates it idempotently if absent.
func (s *Store) EnsureBucket(ctx context.Context) error {
	exists, err := s.client.BucketExists(ctx, s.bucket)
	if err != nil {
		return fmt.Errorf("media/minio: check bucket %q: %w", s.bucket, err)
	}
	if exists {
		return nil
	}
	if err := s.client.MakeBucket(ctx, s.bucket, miniogo.MakeBucketOptions{}); err != nil {
		errResp := miniogo.ToErrorResponse(err)
		if errResp.Code == "BucketAlreadyOwnedByYou" || errResp.Code == "BucketAlreadyExists" {
			return nil
		}
		return fmt.Errorf("media/minio: create bucket %q: %w", s.bucket, err)
	}
	return nil
}

// HealthCheck verifies MinIO connectivity and bucket accessibility.
func (s *Store) HealthCheck(ctx context.Context) error {
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
	}
	exists, err := s.client.BucketExists(ctx, s.bucket)
	if err != nil {
		return fmt.Errorf("media/minio: health check: %w", err)
	}
	if !exists {
		return fmt.Errorf("media/minio: bucket %q does not exist", s.bucket)
	}
	return nil
}

// PresignedPutObject generates a presigned PUT URL valid for expiry.
func (s *Store) PresignedPutObject(ctx context.Context, objectKey string, expiry time.Duration) (string, time.Time, error) {
	u, err := s.presignClient.PresignedPutObject(ctx, s.bucket, objectKey, expiry)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("media/minio: presign put %q: %w", objectKey, err)
	}
	return u.String(), time.Now().UTC().Add(expiry), nil
}

// PresignedGetObject generates a presigned GET URL valid for expiry.
func (s *Store) PresignedGetObject(ctx context.Context, objectKey string, expiry time.Duration) (string, time.Time, error) {
	u, err := s.presignClient.PresignedGetObject(ctx, s.bucket, objectKey, expiry, url.Values{})
	if err != nil {
		return "", time.Time{}, fmt.Errorf("media/minio: presign get %q: %w", objectKey, err)
	}
	return u.String(), time.Now().UTC().Add(expiry), nil
}

// StatObject verifies that objectKey exists in MinIO and returns its metadata.
func (s *Store) StatObject(ctx context.Context, objectKey string) (outbound.ObjectInfo, error) {
	info, err := s.client.StatObject(ctx, s.bucket, objectKey, miniogo.StatObjectOptions{})
	if err != nil {
		errResp := miniogo.ToErrorResponse(err)
		if errResp.Code == "NoSuchKey" || errResp.Code == "NoSuchObject" || errResp.StatusCode == http.StatusNotFound {
			return outbound.ObjectInfo{}, model.ErrObjectNotUploaded
		}
		return outbound.ObjectInfo{}, fmt.Errorf("media/minio: stat object %q: %w", objectKey, err)
	}
	return outbound.ObjectInfo{
		Key:         info.Key,
		Size:        info.Size,
		ContentType: info.ContentType,
		ETag:        info.ETag,
	}, nil
}
