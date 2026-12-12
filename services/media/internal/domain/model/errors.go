package model

import "github.com/hxf/im-ddd/pkg/ddd"

var (
	ErrInvalidMediaID          = ddd.NewError("MEDIA_INVALID_MEDIA_ID", "media_id must not be empty")
	ErrInvalidUploaderID       = ddd.NewError("MEDIA_INVALID_UPLOADER_ID", "uploader_id must be positive")
	ErrInvalidMediaKind        = ddd.NewError("MEDIA_INVALID_KIND", "kind must be one of image, voice, video, file")
	ErrInvalidMimeType         = ddd.NewError("MEDIA_INVALID_MIME_TYPE", "mime_type must not be empty")
	ErrInvalidFileSize         = ddd.NewError("MEDIA_INVALID_SIZE", "size_bytes must be positive")
	ErrFileTooLarge            = ddd.NewError("MEDIA_FILE_TOO_LARGE", "size_bytes exceeds maximum allowed size")
	ErrInvalidSHA256           = ddd.NewError("MEDIA_INVALID_SHA256", "sha256 format is invalid")
	ErrInvalidMetaJSON         = ddd.NewError("MEDIA_INVALID_META_JSON", "meta_json must be valid JSON")
	ErrMediaNotFound           = ddd.NewError("MEDIA_NOT_FOUND", "media asset not found")
	ErrNotAssetOwner           = ddd.NewError("MEDIA_NOT_OWNER", "only the uploader can modify this media asset")
	ErrInvalidStatusTransition = ddd.NewError("MEDIA_INVALID_STATUS_TRANSITION", "invalid media asset status transition")
	ErrMediaNotReady           = ddd.NewError("MEDIA_NOT_READY", "media asset is not ready")
	ErrObjectNotUploaded       = ddd.NewError("MEDIA_OBJECT_NOT_UPLOADED", "media object has not been uploaded to storage")
)
