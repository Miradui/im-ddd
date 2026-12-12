package grpc

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	mediav1 "github.com/hxf/im-ddd/api/gen/go/media/v1"
	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/media/internal/domain/model"
	"github.com/hxf/im-ddd/services/media/internal/usecase/port/inbound"
)

// Server adapts gRPC MediaService requests to Media use cases.
type Server struct {
	mediav1.UnimplementedMediaServiceServer

	cmd   inbound.MediaCommandUseCase
	query inbound.MediaQueryUseCase
}

// NewServer constructs a MediaServiceServer gRPC adapter.
func NewServer(cmd inbound.MediaCommandUseCase, query inbound.MediaQueryUseCase) *Server {
	return &Server{
		cmd:   cmd,
		query: query,
	}
}

func (s *Server) CreatePresignedUpload(ctx context.Context, req *mediav1.CreatePresignedUploadRequest) (*mediav1.CreatePresignedUploadResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	res, err := s.cmd.CreatePresignedUpload(ctx, inbound.CreatePresignedUploadCommand{
		UploaderID: req.GetUploaderId(),
		Kind:       req.GetKind(),
		FileName:   req.GetFileName(),
		MimeType:   req.GetMimeType(),
		SizeBytes:  req.GetSizeBytes(),
		SHA256:     req.GetSha256(),
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &mediav1.CreatePresignedUploadResponse{
		MediaId:     res.MediaID,
		InstantHit:  res.InstantHit,
		UploadUrl:   res.UploadURL,
		ExpiresAtMs: res.ExpiresAtMs,
	}, nil
}

func (s *Server) CompleteUpload(ctx context.Context, req *mediav1.CompleteUploadRequest) (*mediav1.CompleteUploadResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	err := s.cmd.CompleteUpload(ctx, inbound.CompleteUploadCommand{
		UploaderID: req.GetUploaderId(),
		MediaID:    req.GetMediaId(),
		MetaJSON:   req.GetMetaJson(),
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &mediav1.CompleteUploadResponse{Ok: true}, nil
}

func (s *Server) GetDownloadURL(ctx context.Context, req *mediav1.GetDownloadURLRequest) (*mediav1.GetDownloadURLResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	res, err := s.query.GetDownloadURL(ctx, req.GetUserId(), req.GetMediaId())
	if err != nil {
		return nil, mapError(err)
	}
	return &mediav1.GetDownloadURLResponse{
		DownloadUrl: res.DownloadURL,
		ExpiresAtMs: res.ExpiresAtMs,
	}, nil
}

func (s *Server) VerifyMediaReady(ctx context.Context, req *mediav1.VerifyMediaReadyRequest) (*mediav1.VerifyMediaReadyResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	res, err := s.query.VerifyMediaReady(ctx, req.GetMediaId())
	if err != nil {
		return nil, mapError(err)
	}
	return &mediav1.VerifyMediaReadyResponse{
		Ready:     res.Ready,
		MimeType:  res.MimeType,
		SizeBytes: res.SizeBytes,
	}, nil
}

func mapError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, model.ErrInvalidMediaID),
		errors.Is(err, model.ErrInvalidUploaderID),
		errors.Is(err, model.ErrInvalidMediaKind),
		errors.Is(err, model.ErrInvalidMimeType),
		errors.Is(err, model.ErrInvalidFileSize),
		errors.Is(err, model.ErrFileTooLarge),
		errors.Is(err, model.ErrInvalidSHA256),
		errors.Is(err, model.ErrInvalidMetaJSON):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, model.ErrMediaNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, model.ErrNotAssetOwner):
		return status.Error(codes.PermissionDenied, err.Error())
	case errors.Is(err, model.ErrInvalidStatusTransition),
		errors.Is(err, model.ErrMediaNotReady),
		errors.Is(err, model.ErrObjectNotUploaded):
		return status.Error(codes.FailedPrecondition, err.Error())
	}

	var de *ddd.DomainError
	if errors.As(err, &de) {
		return status.Error(codes.InvalidArgument, de.Error())
	}
	return status.Error(codes.Internal, err.Error())
}
