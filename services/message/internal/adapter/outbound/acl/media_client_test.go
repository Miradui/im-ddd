package acl_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	mediav1 "github.com/hxf/im-ddd/api/gen/go/media/v1"
	"github.com/hxf/im-ddd/services/message/internal/adapter/outbound/acl"
	"github.com/hxf/im-ddd/services/message/internal/domain/model"
)

type mockMediaClient struct {
	mediav1.MediaServiceClient
	verifyFn func(ctx context.Context, req *mediav1.VerifyMediaReadyRequest) (*mediav1.VerifyMediaReadyResponse, error)
}

func (m *mockMediaClient) VerifyMediaReady(
	ctx context.Context,
	in *mediav1.VerifyMediaReadyRequest,
	_ ...grpc.CallOption,
) (*mediav1.VerifyMediaReadyResponse, error) {
	return m.verifyFn(ctx, in)
}

func TestGrpcMediaVerifier_VerifyMediaReady(t *testing.T) {
	ctx := context.Background()

	// 1. Media is ready -> nil error
	readyClient := &mockMediaClient{
		verifyFn: func(_ context.Context, req *mediav1.VerifyMediaReadyRequest) (*mediav1.VerifyMediaReadyResponse, error) {
			if req.GetMediaId() != "med-ready-1" {
				t.Fatalf("unexpected media_id=%q", req.GetMediaId())
			}
			return &mediav1.VerifyMediaReadyResponse{Ready: true, MimeType: "image/png", SizeBytes: 1024}, nil
		},
	}
	v := acl.NewGrpcMediaVerifier(readyClient, time.Second)
	if err := v.VerifyMediaReady(ctx, "med-ready-1"); err != nil {
		t.Fatalf("expected ready media to pass, got %v", err)
	}

	// 2. Media is not ready -> ErrInvalidPayload
	notReadyClient := &mockMediaClient{
		verifyFn: func(_ context.Context, _ *mediav1.VerifyMediaReadyRequest) (*mediav1.VerifyMediaReadyResponse, error) {
			return &mediav1.VerifyMediaReadyResponse{Ready: false}, nil
		},
	}
	v = acl.NewGrpcMediaVerifier(notReadyClient, time.Second)
	err := v.VerifyMediaReady(ctx, "med-pending-1")
	if !errors.Is(err, model.ErrInvalidPayload) {
		t.Fatalf("expected ErrInvalidPayload when not ready, got %v", err)
	}
	if !strings.Contains(err.Error(), "media asset not ready") {
		t.Fatalf("expected 'media asset not ready' message, got %q", err.Error())
	}

	// 3. Media not found -> ErrInvalidPayload
	notFoundClient := &mockMediaClient{
		verifyFn: func(_ context.Context, _ *mediav1.VerifyMediaReadyRequest) (*mediav1.VerifyMediaReadyResponse, error) {
			return nil, status.Error(codes.NotFound, "media not found")
		},
	}
	v = acl.NewGrpcMediaVerifier(notFoundClient, time.Second)
	err = v.VerifyMediaReady(ctx, "med-missing-1")
	if !errors.Is(err, model.ErrInvalidPayload) {
		t.Fatalf("expected ErrInvalidPayload on NotFound, got %v", err)
	}

	// 4. Upstream unavailable -> wrapped transport error (not ErrInvalidPayload)
	unavailableClient := &mockMediaClient{
		verifyFn: func(_ context.Context, _ *mediav1.VerifyMediaReadyRequest) (*mediav1.VerifyMediaReadyResponse, error) {
			return nil, status.Error(codes.Unavailable, "connection refused")
		},
	}
	v = acl.NewGrpcMediaVerifier(unavailableClient, time.Second)
	err = v.VerifyMediaReady(ctx, "med-1")
	if err == nil || errors.Is(err, model.ErrInvalidPayload) {
		t.Fatalf("expected transport error on Unavailable, got %v", err)
	}

	// 5. Fallback implementations (nil client & AllowAllMediaVerifier) always allow
	if err := acl.NewGrpcMediaVerifier(nil, 0).VerifyMediaReady(ctx, "med-any"); err != nil {
		t.Fatalf("nil client fallback should allow, got %v", err)
	}
	if err := acl.NewAllowAllMediaVerifier().VerifyMediaReady(ctx, "med-any"); err != nil {
		t.Fatalf("AllowAllMediaVerifier should allow, got %v", err)
	}
}
