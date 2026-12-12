package query

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/hxf/im-ddd/services/media/internal/domain/model"
	"github.com/hxf/im-ddd/services/media/internal/usecase/port/inbound"
	"github.com/hxf/im-ddd/services/media/internal/usecase/port/outbound"
)

const (
	// DefaultDownloadURLTTL is the 15-minute validity window for presigned download URLs.
	DefaultDownloadURLTTL = 15 * time.Minute
)

// Handler implements MediaQueryUseCase.
type Handler struct {
	repo        outbound.MediaAssetRepository
	objectStore outbound.ObjectStore
	downloadTTL time.Duration
}

var _ inbound.MediaQueryUseCase = (*Handler)(nil)

// NewHandler constructs a Media query handler.
func NewHandler(repo outbound.MediaAssetRepository, objectStore outbound.ObjectStore) *Handler {
	return &Handler{
		repo:        repo,
		objectStore: objectStore,
		downloadTTL: DefaultDownloadURLTTL,
	}
}

// GetDownloadURL verifies that the asset is READY and returns a 15-minute presigned GET URL.
func (h *Handler) GetDownloadURL(ctx context.Context, _ uint64, mediaID string) (*inbound.GetDownloadURLResult, error) {
	mediaID = strings.TrimSpace(mediaID)
	if mediaID == "" {
		return nil, model.ErrInvalidMediaID
	}

	asset, err := h.repo.FindByID(ctx, mediaID)
	if err != nil {
		return nil, err
	}
	if err := asset.EnsureReady(); err != nil {
		return nil, err
	}

	downloadURL, expiresAt, err := h.objectStore.PresignedGetObject(ctx, asset.ObjectKey, h.downloadTTL)
	if err != nil {
		return nil, fmt.Errorf("media/query: presign get object: %w", err)
	}

	return &inbound.GetDownloadURLResult{
		DownloadURL: downloadURL,
		ExpiresAtMs: expiresAt.UTC().UnixMilli(),
	}, nil
}

// VerifyMediaReady reports whether the requested media_id exists and is READY.
func (h *Handler) VerifyMediaReady(ctx context.Context, mediaID string) (*inbound.VerifyMediaReadyResult, error) {
	mediaID = strings.TrimSpace(mediaID)
	if mediaID == "" {
		return nil, model.ErrInvalidMediaID
	}

	asset, err := h.repo.FindByID(ctx, mediaID)
	if err != nil {
		if errors.Is(err, model.ErrMediaNotFound) {
			return &inbound.VerifyMediaReadyResult{Ready: false}, nil
		}
		return nil, err
	}

	return &inbound.VerifyMediaReadyResult{
		Ready:     asset.IsReady(),
		MimeType:  asset.MimeType,
		SizeBytes: asset.SizeBytes,
	}, nil
}
