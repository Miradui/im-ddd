package model

import (
	"errors"
	"testing"
	"time"
)

func TestNewPresignedMediaAsset_Invariants(t *testing.T) {
	now := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	validSHA := "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"

	asset, err := NewPresignedMediaAsset(
		"media-uuid-1",
		1001,
		"image",
		"photo.PNG",
		validSHA,
		"image/png",
		1024,
		DefaultMaxSizeBytes,
		now,
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if asset.Status != MediaStatusPresigned {
		t.Fatalf("expected PRESIGNED, got %v", asset.Status)
	}
	wantKey := "image/2026/12/11/abcdef01/media-uuid-1.png"
	if asset.ObjectKey != wantKey {
		t.Fatalf("expected object key %q, got %q", wantKey, asset.ObjectKey)
	}

	cases := []struct {
		name      string
		mediaID   string
		uploader  uint64
		kind      string
		mime      string
		size      uint64
		maxSize   uint64
		sha       string
		expectErr error
	}{
		{"empty media id", "", 1001, "image", "image/png", 10, 100, "", ErrInvalidMediaID},
		{"zero uploader", "m1", 0, "image", "image/png", 10, 100, "", ErrInvalidUploaderID},
		{"invalid kind", "m1", 1001, "exe", "application/octet-stream", 10, 100, "", ErrInvalidMediaKind},
		{"empty mime", "m1", 1001, "file", "   ", 10, 100, "", ErrInvalidMimeType},
		{"zero size", "m1", 1001, "voice", "audio/ogg", 0, 100, "", ErrInvalidFileSize},
		{"exceeds max size", "m1", 1001, "video", "video/mp4", 101, 100, "", ErrFileTooLarge},
		{"invalid sha256", "m1", 1001, "file", "application/pdf", 10, 100, "not-hex-zzz!", ErrInvalidSHA256},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewPresignedMediaAsset(tc.mediaID, tc.uploader, tc.kind, "test.bin", tc.sha, tc.mime, tc.size, tc.maxSize, now)
			if !errors.Is(err, tc.expectErr) {
				t.Fatalf("expected error %v, got %v", tc.expectErr, err)
			}
		})
	}
}

func TestMediaAsset_CompleteUploadAndStateMachine(t *testing.T) {
	now := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	asset, err := NewPresignedMediaAsset("m-1", 1001, "image", "a.jpg", "", "image/jpeg", 2048, DefaultMaxSizeBytes, now)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Non-uploader cannot complete.
	if _, err := asset.CompleteUpload(2002, []byte(`{"w":100}`), now.Add(time.Second)); !errors.Is(err, ErrNotAssetOwner) {
		t.Fatalf("expected ErrNotAssetOwner, got %v", err)
	}

	// Invalid JSON rejected.
	if _, err := asset.CompleteUpload(1001, []byte(`{invalid`), now.Add(time.Second)); !errors.Is(err, ErrInvalidMetaJSON) {
		t.Fatalf("expected ErrInvalidMetaJSON, got %v", err)
	}

	// Not ready before completion.
	if err := asset.EnsureReady(); !errors.Is(err, ErrMediaNotReady) {
		t.Fatalf("expected ErrMediaNotReady, got %v", err)
	}

	// Valid completion transitions PRESIGNED -> READY.
	changed, err := asset.CompleteUpload(1001, []byte(`{"width":800,"height":600}`), now.Add(2*time.Second))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !changed {
		t.Fatalf("expected state change to be true")
	}
	if !asset.IsReady() {
		t.Fatalf("expected asset to be READY")
	}

	// Idempotent completion on READY asset succeeds without error and reports changed=false.
	changed, err = asset.CompleteUpload(1001, []byte(`{"width":1}`), now.Add(3*time.Second))
	if err != nil {
		t.Fatalf("expected idempotent completion, got %v", err)
	}
	if changed {
		t.Fatalf("expected changed=false on idempotent completion")
	}
	if string(asset.MetaJSON) != `{"width":800,"height":600}` {
		t.Fatalf("expected original MetaJSON preserved, got %s", string(asset.MetaJSON))
	}

	// Delete transitions READY -> DELETED.
	if err := asset.Delete(1001, now.Add(4*time.Second)); err != nil {
		t.Fatalf("unexpected delete error: %v", err)
	}
	if asset.Status != MediaStatusDeleted {
		t.Fatalf("expected DELETED, got %v", asset.Status)
	}

	// Reverse transition DELETED -> READY is forbidden.
	if _, err := asset.CompleteUpload(1001, nil, now.Add(5*time.Second)); !errors.Is(err, ErrInvalidStatusTransition) {
		t.Fatalf("expected ErrInvalidStatusTransition, got %v", err)
	}
}

func TestNewInstantHitMediaAsset(t *testing.T) {
	now := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	sha := "111122223333444455556666777788889999aaaabbbbccccddddeeeeffff0000"

	existing, err := NewPresignedMediaAsset("orig-id", 1001, "file", "spec.pdf", sha, "application/pdf", 4096, DefaultMaxSizeBytes, now)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Cannot instant-hit a PRESIGNED asset.
	if _, err := NewInstantHitMediaAsset("new-id", 2002, "file", "copy.pdf", sha, "application/pdf", 4096, DefaultMaxSizeBytes, existing, now); !errors.Is(err, ErrMediaNotReady) {
		t.Fatalf("expected ErrMediaNotReady, got %v", err)
	}

	if _, err := existing.CompleteUpload(1001, []byte(`{"pages":12}`), now.Add(time.Second)); err != nil {
		t.Fatalf("complete failed: %v", err)
	}

	hit, err := NewInstantHitMediaAsset("new-id", 2002, "file", "copy.pdf", sha, "application/pdf", 4096, DefaultMaxSizeBytes, existing, now.Add(2*time.Second))
	if err != nil {
		t.Fatalf("unexpected instant hit error: %v", err)
	}
	if hit.Status != MediaStatusReady {
		t.Fatalf("expected READY status, got %v", hit.Status)
	}
	if hit.ObjectKey != existing.ObjectKey {
		t.Fatalf("expected reused object key %q, got %q", existing.ObjectKey, hit.ObjectKey)
	}
	if hit.MediaID != "new-id" || hit.UploaderID != 2002 {
		t.Fatalf("unexpected new asset metadata: %+v", hit)
	}
}
