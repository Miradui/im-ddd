package command

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/media/internal/domain/model"
	"github.com/hxf/im-ddd/services/media/internal/usecase/port/inbound"
	"github.com/hxf/im-ddd/services/media/internal/usecase/port/outbound"
)

const (
	// DefaultPresignTTL is the default validity window for presigned upload/download URLs.
	DefaultPresignTTL = 15 * time.Minute
)

// Handler implements MediaCommandUseCase.
type Handler struct {
	repo         outbound.MediaAssetRepository
	objectStore  outbound.ObjectStore
	idGen        outbound.MediaIDGenerator
	clock        ddd.Clock
	maxSizeBytes uint64
	presignTTL   time.Duration
}

var _ inbound.MediaCommandUseCase = (*Handler)(nil)

// NewHandler constructs a Media command handler.
func NewHandler(
	repo outbound.MediaAssetRepository,
	objectStore outbound.ObjectStore,
	idGen outbound.MediaIDGenerator,
	clock ddd.Clock,
	maxSizeBytes uint64,
) *Handler {
	if clock == nil {
		clock = ddd.SystemClock{}
	}
	if maxSizeBytes == 0 {
		maxSizeBytes = model.DefaultMaxSizeBytes
	}
	return &Handler{
		repo:         repo,
		objectStore:  objectStore,
		idGen:        idGen,
		clock:        clock,
		maxSizeBytes: maxSizeBytes,
		presignTTL:   DefaultPresignTTL,
	}
}

// CreatePresignedUpload validates upload parameters, supports SHA-256 instant-upload deduplication,
// and otherwise persists a PRESIGNED asset and returns a 15-minute MinIO presigned PUT URL.
func (h *Handler) CreatePresignedUpload(ctx context.Context, cmd inbound.CreatePresignedUploadCommand) (*inbound.CreatePresignedUploadResult, error) {
	_, _, sha, err := model.ValidateUploadParams(
		cmd.UploaderID,
		cmd.Kind,
		cmd.MimeType,
		cmd.SizeBytes,
		h.maxSizeBytes,
		cmd.SHA256,
	)
	if err != nil {
		return nil, err
	}

	now := h.clock.Now().UTC()
	mediaID := strings.TrimSpace(h.idGen.NewID())
	if mediaID == "" {
		return nil, model.ErrInvalidMediaID
	}

	// Instant-upload deduplication: reuse existing READY object_key if same SHA-256 exists.
	if sha != "" {
		existing, err := h.repo.FindReadyBySHA256(ctx, sha)
		if err != nil && !errors.Is(err, model.ErrMediaNotFound) {
			return nil, fmt.Errorf("media/command: find ready by sha256: %w", err)
		}
		if existing != nil && existing.IsReady() {
			asset, err := model.NewInstantHitMediaAsset(
				mediaID,
				cmd.UploaderID,
				cmd.Kind,
				cmd.FileName,
				sha,
				cmd.MimeType,
				cmd.SizeBytes,
				h.maxSizeBytes,
				existing,
				now,
			)
			if err != nil {
				return nil, err
			}
			if err := h.repo.Create(ctx, asset); err != nil {
				return nil, fmt.Errorf("media/command: persist instant-hit asset: %w", err)
			}
			return &inbound.CreatePresignedUploadResult{
				MediaID:     asset.MediaID,
				InstantHit:  true,
				UploadURL:   "",
				ExpiresAtMs: 0,
			}, nil
		}
	}

	asset, err := model.NewPresignedMediaAsset(
		mediaID,
		cmd.UploaderID,
		cmd.Kind,
		cmd.FileName,
		sha,
		cmd.MimeType,
		cmd.SizeBytes,
		h.maxSizeBytes,
		now,
	)
	if err != nil {
		return nil, err
	}

	if err := h.repo.Create(ctx, asset); err != nil {
		return nil, fmt.Errorf("media/command: persist presigned asset: %w", err)
	}

	uploadURL, expiresAt, err := h.objectStore.PresignedPutObject(ctx, asset.ObjectKey, h.presignTTL)
	if err != nil {
		return nil, fmt.Errorf("media/command: presign put object: %w", err)
	}

	return &inbound.CreatePresignedUploadResult{
		MediaID:     asset.MediaID,
		InstantHit:  false,
		UploadURL:   uploadURL,
		ExpiresAtMs: expiresAt.UTC().UnixMilli(),
	}, nil
}

// CompleteUpload verifies uploader ownership and object presence in MinIO, then transitions the asset to READY.
func (h *Handler) CompleteUpload(ctx context.Context, cmd inbound.CompleteUploadCommand) error {
	mediaID := strings.TrimSpace(cmd.MediaID)
	if mediaID == "" {
		return model.ErrInvalidMediaID
	}
	if cmd.UploaderID == 0 {
		return model.ErrInvalidUploaderID
	}

	asset, err := h.repo.FindByID(ctx, mediaID)
	if err != nil {
		return err
	}

	// Verify ownership before probing object storage.
	if asset.UploaderID != cmd.UploaderID {
		return model.ErrNotAssetOwner
	}
	if asset.Status == model.MediaStatusReady {
		return nil
	}
	if asset.Status == model.MediaStatusDeleted {
		return model.ErrInvalidStatusTransition.WithMessage("cannot complete a deleted media asset")
	}

	if _, err := h.objectStore.StatObject(ctx, asset.ObjectKey); err != nil {
		if errors.Is(err, model.ErrObjectNotUploaded) {
			return err
		}
		return fmt.Errorf("media/command: stat object %q: %w", asset.ObjectKey, err)
	}

	changed, err := asset.CompleteUpload(cmd.UploaderID, cmd.MetaJSON, h.clock.Now())
	if err != nil {
		return err
	}
	if !changed {
		return nil
	}

	if err := h.repo.Update(ctx, asset); err != nil {
		return fmt.Errorf("media/command: update completed asset: %w", err)
	}
	return nil
}
