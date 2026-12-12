package command_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/media/internal/domain/model"
	"github.com/hxf/im-ddd/services/media/internal/usecase/command"
	"github.com/hxf/im-ddd/services/media/internal/usecase/port/inbound"
	"github.com/hxf/im-ddd/services/media/internal/usecase/port/outbound"
	"github.com/hxf/im-ddd/services/media/internal/usecase/query"
)

type memMediaRepo struct {
	assets map[string]*model.MediaAsset
}

func newMemMediaRepo() *memMediaRepo {
	return &memMediaRepo{assets: make(map[string]*model.MediaAsset)}
}

func (r *memMediaRepo) Create(_ context.Context, asset *model.MediaAsset) error {
	cp := *asset
	cp.MetaJSON = append([]byte(nil), asset.MetaJSON...)
	r.assets[asset.MediaID] = &cp
	return nil
}

func (r *memMediaRepo) FindByID(_ context.Context, mediaID string) (*model.MediaAsset, error) {
	a, ok := r.assets[mediaID]
	if !ok {
		return nil, model.ErrMediaNotFound
	}
	cp := *a
	cp.MetaJSON = append([]byte(nil), a.MetaJSON...)
	return &cp, nil
}

func (r *memMediaRepo) FindReadyBySHA256(_ context.Context, sha256Hex string) (*model.MediaAsset, error) {
	for _, a := range r.assets {
		if a.SHA256 == sha256Hex && a.Status == model.MediaStatusReady {
			cp := *a
			cp.MetaJSON = append([]byte(nil), a.MetaJSON...)
			return &cp, nil
		}
	}
	return nil, model.ErrMediaNotFound
}

func (r *memMediaRepo) Update(_ context.Context, asset *model.MediaAsset) error {
	if _, ok := r.assets[asset.MediaID]; !ok {
		return model.ErrMediaNotFound
	}
	cp := *asset
	cp.MetaJSON = append([]byte(nil), asset.MetaJSON...)
	r.assets[asset.MediaID] = &cp
	return nil
}

type fakeObjectStore struct {
	uploaded      map[string]outbound.ObjectInfo
	presignPuts   int
	presignGets   int
	statCalls     int
	fixedClockNow time.Time
}

func newFakeObjectStore(now time.Time) *fakeObjectStore {
	return &fakeObjectStore{
		uploaded:      make(map[string]outbound.ObjectInfo),
		fixedClockNow: now,
	}
}

func (s *fakeObjectStore) PresignedPutObject(_ context.Context, objectKey string, expiry time.Duration) (string, time.Time, error) {
	s.presignPuts++
	return "http://minio.local/put/" + objectKey, s.fixedClockNow.Add(expiry), nil
}

func (s *fakeObjectStore) PresignedGetObject(_ context.Context, objectKey string, expiry time.Duration) (string, time.Time, error) {
	s.presignGets++
	return "http://minio.local/get/" + objectKey, s.fixedClockNow.Add(expiry), nil
}

func (s *fakeObjectStore) StatObject(_ context.Context, objectKey string) (outbound.ObjectInfo, error) {
	s.statCalls++
	info, ok := s.uploaded[objectKey]
	if !ok {
		return outbound.ObjectInfo{}, model.ErrObjectNotUploaded
	}
	return info, nil
}

type seqIDGen struct {
	seq int
}

func (g *seqIDGen) NewID() string {
	g.seq++
	return fmt.Sprintf("media-%04d", g.seq)
}

func TestMediaUseCase_FullLifecycleAndInstantHit(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	clock := ddd.NewFixedClock(now)
	repo := newMemMediaRepo()
	store := newFakeObjectStore(now)
	ids := &seqIDGen{}

	cmdHandler := command.NewHandler(repo, store, ids, clock, model.DefaultMaxSizeBytes)
	queryHandler := query.NewHandler(repo, store)

	sha := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

	// 1. First upload: cache miss -> PRESIGNED + upload URL.
	res1, err := cmdHandler.CreatePresignedUpload(ctx, inbound.CreatePresignedUploadCommand{
		UploaderID: 1001,
		Kind:       "image",
		FileName:   "avatar.png",
		MimeType:   "image/png",
		SizeBytes:  12345,
		SHA256:     sha,
	})
	if err != nil {
		t.Fatalf("CreatePresignedUpload failed: %v", err)
	}
	if res1.InstantHit {
		t.Fatalf("expected instant_hit=false on first upload")
	}
	if res1.UploadURL == "" || res1.ExpiresAtMs == 0 {
		t.Fatalf("expected non-empty upload_url and expires_at_ms")
	}
	if store.presignPuts != 1 {
		t.Fatalf("expected 1 presign put call, got %d", store.presignPuts)
	}

	// Verify not ready yet & download rejected.
	verifyRes, err := queryHandler.VerifyMediaReady(ctx, res1.MediaID)
	if err != nil {
		t.Fatalf("VerifyMediaReady failed: %v", err)
	}
	if verifyRes.Ready {
		t.Fatalf("expected ready=false before CompleteUpload")
	}
	if _, err := queryHandler.GetDownloadURL(ctx, 1001, res1.MediaID); !errors.Is(err, model.ErrMediaNotReady) {
		t.Fatalf("expected ErrMediaNotReady, got %v", err)
	}

	// 2. CompleteUpload fails if object is not yet in MinIO.
	err = cmdHandler.CompleteUpload(ctx, inbound.CompleteUploadCommand{
		UploaderID: 1001,
		MediaID:    res1.MediaID,
		MetaJSON:   []byte(`{"width":200,"height":200}`),
	})
	if !errors.Is(err, model.ErrObjectNotUploaded) {
		t.Fatalf("expected ErrObjectNotUploaded, got %v", err)
	}

	// 3. CompleteUpload by wrong uploader fails before MinIO stat.
	prevStatCalls := store.statCalls
	err = cmdHandler.CompleteUpload(ctx, inbound.CompleteUploadCommand{
		UploaderID: 9999,
		MediaID:    res1.MediaID,
	})
	if !errors.Is(err, model.ErrNotAssetOwner) {
		t.Fatalf("expected ErrNotAssetOwner, got %v", err)
	}
	if store.statCalls != prevStatCalls {
		t.Fatalf("expected no StatObject call for non-owner")
	}

	// 4. Simulate client uploading object to MinIO, then CompleteUpload succeeds.
	asset1, err := repo.FindByID(ctx, res1.MediaID)
	if err != nil {
		t.Fatalf("FindByID failed: %v", err)
	}
	store.uploaded[asset1.ObjectKey] = outbound.ObjectInfo{
		Key:         asset1.ObjectKey,
		Size:        12345,
		ContentType: "image/png",
	}

	if err := cmdHandler.CompleteUpload(ctx, inbound.CompleteUploadCommand{
		UploaderID: 1001,
		MediaID:    res1.MediaID,
		MetaJSON:   []byte(`{"width":200,"height":200}`),
	}); err != nil {
		t.Fatalf("CompleteUpload failed: %v", err)
	}

	// Idempotent CompleteUpload succeeds without extra stat call.
	prevStatCalls = store.statCalls
	if err := cmdHandler.CompleteUpload(ctx, inbound.CompleteUploadCommand{
		UploaderID: 1001,
		MediaID:    res1.MediaID,
	}); err != nil {
		t.Fatalf("idempotent CompleteUpload failed: %v", err)
	}
	if store.statCalls != prevStatCalls {
		t.Fatalf("expected idempotent CompleteUpload to skip StatObject")
	}

	// 5. Second user uploads same SHA-256 -> INSTANT HIT!
	res2, err := cmdHandler.CreatePresignedUpload(ctx, inbound.CreatePresignedUploadCommand{
		UploaderID: 2002,
		Kind:       "image",
		FileName:   "same-avatar.png",
		MimeType:   "image/png",
		SizeBytes:  12345,
		SHA256:     sha,
	})
	if err != nil {
		t.Fatalf("instant-hit CreatePresignedUpload failed: %v", err)
	}
	if !res2.InstantHit {
		t.Fatalf("expected instant_hit=true")
	}
	if res2.UploadURL != "" || res2.ExpiresAtMs != 0 {
		t.Fatalf("expected empty upload_url and 0 expires_at_ms on instant hit, got %+v", res2)
	}
	if res2.MediaID == res1.MediaID {
		t.Fatalf("expected a new media_id for instant-hit record")
	}
	if store.presignPuts != 1 {
		t.Fatalf("expected no additional PresignedPutObject call on instant hit, got %d", store.presignPuts)
	}

	asset2, err := repo.FindByID(ctx, res2.MediaID)
	if err != nil {
		t.Fatalf("FindByID instant hit failed: %v", err)
	}
	if asset2.ObjectKey != asset1.ObjectKey {
		t.Fatalf("expected reused object_key %q, got %q", asset1.ObjectKey, asset2.ObjectKey)
	}
	if !asset2.IsReady() {
		t.Fatalf("expected instant-hit asset to be READY immediately")
	}

	// 6. VerifyMediaReady & GetDownloadURL succeed for instant-hit asset.
	verifyRes2, err := queryHandler.VerifyMediaReady(ctx, res2.MediaID)
	if err != nil {
		t.Fatalf("VerifyMediaReady failed: %v", err)
	}
	if !verifyRes2.Ready || verifyRes2.MimeType != "image/png" || verifyRes2.SizeBytes != 12345 {
		t.Fatalf("unexpected VerifyMediaReady result: %+v", verifyRes2)
	}

	dlRes, err := queryHandler.GetDownloadURL(ctx, 2002, res2.MediaID)
	if err != nil {
		t.Fatalf("GetDownloadURL failed: %v", err)
	}
	if dlRes.DownloadURL != "http://minio.local/get/"+asset1.ObjectKey {
		t.Fatalf("unexpected download url: %s", dlRes.DownloadURL)
	}
}
