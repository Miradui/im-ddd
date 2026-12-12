package inbound

import "context"

// CreatePresignedUploadCommand carries parameters to request a presigned upload or instant-hit deduplication.
type CreatePresignedUploadCommand struct {
	UploaderID uint64
	Kind       string
	FileName   string
	MimeType   string
	SizeBytes  uint64
	SHA256     string
}

// CreatePresignedUploadResult describes the result of CreatePresignedUpload.
type CreatePresignedUploadResult struct {
	MediaID     string
	InstantHit  bool
	UploadURL   string
	ExpiresAtMs int64
}

// CompleteUploadCommand carries parameters to verify and finalize a presigned upload.
type CompleteUploadCommand struct {
	UploaderID uint64
	MediaID    string
	MetaJSON   []byte
}

// GetDownloadURLResult holds a temporary signed download URL and its expiration timestamp.
type GetDownloadURLResult struct {
	DownloadURL string
	ExpiresAtMs int64
}

// VerifyMediaReadyResult reports whether a media asset is READY along with basic metadata.
type VerifyMediaReadyResult struct {
	Ready     bool
	MimeType  string
	SizeBytes uint64
}

// MediaCommandUseCase defines write use cases for the Media bounded context.
type MediaCommandUseCase interface {
	CreatePresignedUpload(ctx context.Context, cmd CreatePresignedUploadCommand) (*CreatePresignedUploadResult, error)
	CompleteUpload(ctx context.Context, cmd CompleteUploadCommand) error
}

// MediaQueryUseCase defines read use cases for the Media bounded context.
type MediaQueryUseCase interface {
	GetDownloadURL(ctx context.Context, userID uint64, mediaID string) (*GetDownloadURLResult, error)
	VerifyMediaReady(ctx context.Context, mediaID string) (*VerifyMediaReadyResult, error)
}
