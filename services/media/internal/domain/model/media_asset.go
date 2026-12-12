package model

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"time"
)

const (
	// DefaultMaxSizeBytes is 50 MiB.
	DefaultMaxSizeBytes uint64 = 52428800
)

// MediaKind represents the whitelisted media category.
type MediaKind string

const (
	MediaKindImage MediaKind = "image"
	MediaKindVoice MediaKind = "voice"
	MediaKindVideo MediaKind = "video"
	MediaKindFile  MediaKind = "file"
)

// ParseMediaKind validates and normalizes a media kind against the domain whitelist.
func ParseMediaKind(raw string) (MediaKind, error) {
	switch MediaKind(strings.ToLower(strings.TrimSpace(raw))) {
	case MediaKindImage:
		return MediaKindImage, nil
	case MediaKindVoice:
		return MediaKindVoice, nil
	case MediaKindVideo:
		return MediaKindVideo, nil
	case MediaKindFile:
		return MediaKindFile, nil
	default:
		return "", ErrInvalidMediaKind
	}
}

// MediaStatus models the lifecycle state machine of a MediaAsset: PRESIGNED -> READY -> DELETED.
type MediaStatus int16

const (
	MediaStatusPresigned MediaStatus = 0
	MediaStatusReady     MediaStatus = 1
	MediaStatusDeleted   MediaStatus = 2
)

// String returns the canonical status name.
func (s MediaStatus) String() string {
	switch s {
	case MediaStatusPresigned:
		return "PRESIGNED"
	case MediaStatusReady:
		return "READY"
	case MediaStatusDeleted:
		return "DELETED"
	default:
		return "UNKNOWN"
	}
}

// MediaAsset is the aggregate root representing a managed media file in the Media bounded context.
type MediaAsset struct {
	MediaID    string
	UploaderID uint64
	Kind       MediaKind
	FileName   string
	ObjectKey  string
	SHA256     string
	MimeType   string
	SizeBytes  uint64
	MetaJSON   []byte
	Status     MediaStatus
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// NormalizeSHA256 trims, lowercases, and validates an optional SHA-256 digest string.
func NormalizeSHA256(raw string) (string, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return "", nil
	}
	if len(s) > 64 {
		return "", ErrInvalidSHA256
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return "", ErrInvalidSHA256
		}
	}
	return s, nil
}

// BuildObjectKey formats an object key as {kind}/{yyyy}/{mm}/{dd}/{sha8}/{media_id}{ext}.
func BuildObjectKey(kind MediaKind, now time.Time, sha256Hex, mediaID, fileName string) string {
	ts := now.UTC()
	sha8 := deriveSHA8(sha256Hex, mediaID)
	ext := sanitizeExt(fileName)
	return fmt.Sprintf("%s/%04d/%02d/%02d/%s/%s%s",
		kind,
		ts.Year(),
		int(ts.Month()),
		ts.Day(),
		sha8,
		mediaID,
		ext,
	)
}

func deriveSHA8(sha256Hex, mediaID string) string {
	clean := strings.ToLower(strings.TrimSpace(sha256Hex))
	if len(clean) >= 8 {
		return clean[:8]
	}
	if len(clean) > 0 {
		return clean
	}
	fallback := strings.ReplaceAll(strings.TrimSpace(mediaID), "-", "")
	if len(fallback) >= 8 {
		return fallback[:8]
	}
	if fallback != "" {
		return fallback
	}
	return "00000000"
}

func sanitizeExt(fileName string) string {
	ext := strings.ToLower(strings.TrimSpace(filepath.Ext(strings.TrimSpace(fileName))))
	if ext == "" || ext == "." || len(ext) > 16 {
		return ""
	}
	for i := 1; i < len(ext); i++ {
		c := ext[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')) {
			return ""
		}
	}
	return ext
}

// ValidateUploadParams checks core domain invariants before creating a MediaAsset.
func ValidateUploadParams(uploaderID uint64, rawKind, mimeType string, sizeBytes, maxSizeBytes uint64, rawSHA256 string) (MediaKind, string, string, error) {
	if uploaderID == 0 {
		return "", "", "", ErrInvalidUploaderID
	}
	kind, err := ParseMediaKind(rawKind)
	if err != nil {
		return "", "", "", err
	}
	trimmedMime := strings.TrimSpace(mimeType)
	if trimmedMime == "" {
		return "", "", "", ErrInvalidMimeType
	}
	if sizeBytes == 0 {
		return "", "", "", ErrInvalidFileSize
	}
	if maxSizeBytes == 0 {
		maxSizeBytes = DefaultMaxSizeBytes
	}
	if sizeBytes > maxSizeBytes {
		return "", "", "", ErrFileTooLarge.WithMessage(fmt.Sprintf("size %d exceeds max %d bytes", sizeBytes, maxSizeBytes))
	}
	sha, err := NormalizeSHA256(rawSHA256)
	if err != nil {
		return "", "", "", err
	}
	return kind, trimmedMime, sha, nil
}

// NewPresignedMediaAsset creates a new MediaAsset aggregate in PRESIGNED state.
func NewPresignedMediaAsset(
	mediaID string,
	uploaderID uint64,
	rawKind string,
	fileName string,
	rawSHA256 string,
	mimeType string,
	sizeBytes uint64,
	maxSizeBytes uint64,
	now time.Time,
) (*MediaAsset, error) {
	mediaID = strings.TrimSpace(mediaID)
	if mediaID == "" {
		return nil, ErrInvalidMediaID
	}
	kind, trimmedMime, sha, err := ValidateUploadParams(uploaderID, rawKind, mimeType, sizeBytes, maxSizeBytes, rawSHA256)
	if err != nil {
		return nil, err
	}

	ts := now.UTC()
	trimmedFileName := strings.TrimSpace(fileName)
	return &MediaAsset{
		MediaID:    mediaID,
		UploaderID: uploaderID,
		Kind:       kind,
		FileName:   trimmedFileName,
		ObjectKey:  BuildObjectKey(kind, ts, sha, mediaID, trimmedFileName),
		SHA256:     sha,
		MimeType:   trimmedMime,
		SizeBytes:  sizeBytes,
		MetaJSON:   []byte("{}"),
		Status:     MediaStatusPresigned,
		CreatedAt:  ts,
		UpdatedAt:  ts,
	}, nil
}

// NewInstantHitMediaAsset creates a READY MediaAsset that reuses an existing READY asset's ObjectKey (deduplicated instant upload).
func NewInstantHitMediaAsset(
	mediaID string,
	uploaderID uint64,
	rawKind string,
	fileName string,
	rawSHA256 string,
	mimeType string,
	sizeBytes uint64,
	maxSizeBytes uint64,
	existing *MediaAsset,
	now time.Time,
) (*MediaAsset, error) {
	mediaID = strings.TrimSpace(mediaID)
	if mediaID == "" {
		return nil, ErrInvalidMediaID
	}
	if existing == nil || existing.Status != MediaStatusReady || strings.TrimSpace(existing.ObjectKey) == "" {
		return nil, ErrMediaNotReady
	}
	kind, trimmedMime, sha, err := ValidateUploadParams(uploaderID, rawKind, mimeType, sizeBytes, maxSizeBytes, rawSHA256)
	if err != nil {
		return nil, err
	}

	ts := now.UTC()
	meta := []byte("{}")
	if len(existing.MetaJSON) > 0 && json.Valid(existing.MetaJSON) {
		meta = append([]byte(nil), existing.MetaJSON...)
	}
	return &MediaAsset{
		MediaID:    mediaID,
		UploaderID: uploaderID,
		Kind:       kind,
		FileName:   strings.TrimSpace(fileName),
		ObjectKey:  existing.ObjectKey,
		SHA256:     sha,
		MimeType:   trimmedMime,
		SizeBytes:  sizeBytes,
		MetaJSON:   meta,
		Status:     MediaStatusReady,
		CreatedAt:  ts,
		UpdatedAt:  ts,
	}, nil
}

// ReconstructMediaAsset hydrates a MediaAsset aggregate from persistent storage without re-running creation rules.
func ReconstructMediaAsset(
	mediaID string,
	uploaderID uint64,
	kind MediaKind,
	fileName string,
	objectKey string,
	sha256Hex string,
	mimeType string,
	sizeBytes uint64,
	metaJSON []byte,
	status MediaStatus,
	createdAt time.Time,
	updatedAt time.Time,
) *MediaAsset {
	meta := []byte("{}")
	if len(metaJSON) > 0 {
		meta = append([]byte(nil), metaJSON...)
	}
	return &MediaAsset{
		MediaID:    mediaID,
		UploaderID: uploaderID,
		Kind:       kind,
		FileName:   fileName,
		ObjectKey:  objectKey,
		SHA256:     sha256Hex,
		MimeType:   mimeType,
		SizeBytes:  sizeBytes,
		MetaJSON:   meta,
		Status:     status,
		CreatedAt:  createdAt.UTC(),
		UpdatedAt:  updatedAt.UTC(),
	}
}

// CompleteUpload transitions a PRESIGNED asset to READY.
// Only the uploader may complete it. Calling CompleteUpload on an already READY asset by the uploader is idempotent
// and returns (changed=false, err=nil). Transitioning from DELETED is forbidden.
func (a *MediaAsset) CompleteUpload(operatorID uint64, metaJSON []byte, now time.Time) (bool, error) {
	if operatorID == 0 {
		return false, ErrInvalidUploaderID
	}
	if operatorID != a.UploaderID {
		return false, ErrNotAssetOwner
	}

	switch a.Status {
	case MediaStatusReady:
		return false, nil
	case MediaStatusDeleted:
		return false, ErrInvalidStatusTransition.WithMessage("cannot complete a deleted media asset")
	case MediaStatusPresigned:
		if len(metaJSON) > 0 {
			if !json.Valid(metaJSON) {
				return false, ErrInvalidMetaJSON
			}
			a.MetaJSON = append([]byte(nil), metaJSON...)
		} else if len(a.MetaJSON) == 0 {
			a.MetaJSON = []byte("{}")
		}
		a.Status = MediaStatusReady
		a.UpdatedAt = now.UTC()
		return true, nil
	default:
		return false, ErrInvalidStatusTransition
	}
}

// Delete transitions a MediaAsset to DELETED (idempotent if already DELETED).
func (a *MediaAsset) Delete(operatorID uint64, now time.Time) error {
	if operatorID == 0 {
		return ErrInvalidUploaderID
	}
	if operatorID != a.UploaderID {
		return ErrNotAssetOwner
	}
	if a.Status == MediaStatusDeleted {
		return nil
	}
	a.Status = MediaStatusDeleted
	a.UpdatedAt = now.UTC()
	return nil
}

// EnsureReady verifies the asset is in READY state for download or message attachment.
func (a *MediaAsset) EnsureReady() error {
	if a.Status != MediaStatusReady {
		return ErrMediaNotReady
	}
	return nil
}

// IsReady returns true iff the asset status is READY.
func (a *MediaAsset) IsReady() bool {
	return a.Status == MediaStatusReady
}
