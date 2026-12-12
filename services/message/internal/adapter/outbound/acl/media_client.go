package acl

import (
	"context"
	"fmt"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	mediav1 "github.com/hxf/im-ddd/api/gen/go/media/v1"
	"github.com/hxf/im-ddd/services/message/internal/domain/model"
	"github.com/hxf/im-ddd/services/message/internal/usecase/port/outbound"
)

// Compile-time port conformance assertions.
var (
	_ outbound.MediaVerifier = (*GrpcMediaVerifier)(nil)
	_ outbound.MediaVerifier = (*AllowAllMediaVerifier)(nil)
)

// GrpcMediaVerifier is the Anti-Corruption Layer adapter calling media-svc's VerifyMediaReady
// RPC to ensure referenced rich-media assets exist and have completed upload.
type GrpcMediaVerifier struct {
	client  mediav1.MediaServiceClient
	timeout time.Duration
}

// NewGrpcMediaVerifier constructs a GrpcMediaVerifier backed by media-svc.
// If client is nil, VerifyMediaReady gracefully falls back to AllowAll semantics.
func NewGrpcMediaVerifier(client mediav1.MediaServiceClient, timeout time.Duration) *GrpcMediaVerifier {
	if timeout <= 0 {
		timeout = DefaultRPCTimeout
	}
	return &GrpcMediaVerifier{
		client:  client,
		timeout: timeout,
	}
}

// VerifyMediaReady checks with media-svc whether mediaID is uploaded and ready for delivery.
func (v *GrpcMediaVerifier) VerifyMediaReady(ctx context.Context, mediaID string) error {
	if v.client == nil {
		return nil
	}
	trimmed := strings.TrimSpace(mediaID)
	if trimmed == "" {
		return model.ErrInvalidPayload.WithMessage("media asset not ready")
	}

	callCtx, cancel := context.WithTimeout(ctx, v.timeout)
	defer cancel()

	resp, err := v.client.VerifyMediaReady(callCtx, &mediav1.VerifyMediaReadyRequest{
		MediaId: trimmed,
	})
	if err != nil {
		if st, ok := status.FromError(err); ok {
			switch st.Code() {
			case codes.NotFound, codes.InvalidArgument, codes.FailedPrecondition:
				return model.ErrInvalidPayload.WithMessage("media asset not ready")
			}
		}
		return fmt.Errorf("acl/media VerifyMediaReady: %w", err)
	}
	if !resp.GetReady() {
		return model.ErrInvalidPayload.WithMessage("media asset not ready")
	}
	return nil
}

// AllowAllMediaVerifier is the fallback MediaVerifier used when MEDIA_ADDR is disabled.
type AllowAllMediaVerifier struct{}

// NewAllowAllMediaVerifier creates an AllowAllMediaVerifier.
func NewAllowAllMediaVerifier() *AllowAllMediaVerifier {
	return &AllowAllMediaVerifier{}
}

// VerifyMediaReady always succeeds without contacting media-svc.
func (*AllowAllMediaVerifier) VerifyMediaReady(_ context.Context, _ string) error {
	return nil
}
