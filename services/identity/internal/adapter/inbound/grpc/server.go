package grpc

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	identityv1 "github.com/hxf/im-ddd/api/gen/go/identity/v1"
	"github.com/hxf/im-ddd/pkg/ddd"
	"github.com/hxf/im-ddd/services/identity/internal/domain/model"
	"github.com/hxf/im-ddd/services/identity/internal/usecase/port/inbound"
)

// Server adapts gRPC IdentityService requests to Identity usecases.
type Server struct {
	identityv1.UnimplementedIdentityServiceServer

	cmd   inbound.IdentityCommandUseCase
	query inbound.IdentityQueryUseCase
}

// NewServer constructs an IdentityServiceServer adapter.
func NewServer(cmd inbound.IdentityCommandUseCase, query inbound.IdentityQueryUseCase) *Server {
	return &Server{
		cmd:   cmd,
		query: query,
	}
}

func (s *Server) Register(ctx context.Context, req *identityv1.RegisterRequest) (*identityv1.RegisterResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	profile, err := s.cmd.Register(ctx, inbound.RegisterCommand{
		Username: req.GetUsername(),
		Password: req.GetPassword(),
		Nickname: req.GetNickname(),
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &identityv1.RegisterResponse{
		Profile: toProtoProfile(profile),
	}, nil
}

func (s *Server) Login(ctx context.Context, req *identityv1.LoginRequest) (*identityv1.LoginResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	res, err := s.cmd.Login(ctx, inbound.LoginCommand{
		Username: req.GetUsername(),
		Password: req.GetPassword(),
		DeviceID: req.GetDeviceId(),
		Platform: fromProtoPlatform(req.GetPlatform()),
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &identityv1.LoginResponse{
		Profile:         toProtoProfile(res.Profile),
		AccessToken:     res.AccessToken,
		RefreshToken:    res.RefreshToken,
		AccessExpiresAt: res.AccessExpiresAt.Unix(),
	}, nil
}

func (s *Server) RefreshToken(ctx context.Context, req *identityv1.RefreshTokenRequest) (*identityv1.RefreshTokenResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	res, err := s.cmd.RefreshToken(ctx, inbound.RefreshTokenCommand{
		RefreshToken: req.GetRefreshToken(),
		DeviceID:     req.GetDeviceId(),
		Platform:     fromProtoPlatform(req.GetPlatform()),
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &identityv1.RefreshTokenResponse{
		AccessToken:     res.AccessToken,
		RefreshToken:    res.RefreshToken,
		AccessExpiresAt: res.AccessExpiresAt.Unix(),
	}, nil
}

func (s *Server) Logout(ctx context.Context, req *identityv1.LogoutRequest) (*identityv1.LogoutResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	if err := s.cmd.Logout(ctx, inbound.LogoutCommand{
		UserID:   req.GetUserId(),
		DeviceID: req.GetDeviceId(),
		Platform: fromProtoPlatform(req.GetPlatform()),
		JTI:      req.GetJti(),
	}); err != nil {
		return nil, mapError(err)
	}
	return &identityv1.LogoutResponse{Ok: true}, nil
}

func (s *Server) GetUsersProfile(ctx context.Context, req *identityv1.GetUsersProfileRequest) (*identityv1.GetUsersProfileResponse, error) {
	if req == nil {
		return &identityv1.GetUsersProfileResponse{}, nil
	}
	profiles, err := s.query.GetUsersProfile(ctx, req.GetUserIds())
	if err != nil {
		return nil, mapError(err)
	}
	out := make([]*identityv1.UserProfile, 0, len(profiles))
	for _, p := range profiles {
		out = append(out, toProtoProfile(p))
	}
	return &identityv1.GetUsersProfileResponse{Profiles: out}, nil
}

func (s *Server) FindUserByUsername(ctx context.Context, req *identityv1.FindUserByUsernameRequest) (*identityv1.FindUserByUsernameResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	profile, err := s.query.FindUserByUsername(ctx, req.GetUsername())
	if err != nil {
		return nil, mapError(err)
	}
	return &identityv1.FindUserByUsernameResponse{
		Profile: toProtoProfile(profile),
	}, nil
}

func (s *Server) UpdateProfile(ctx context.Context, req *identityv1.UpdateProfileRequest) (*identityv1.UpdateProfileResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	profile, err := s.cmd.UpdateProfile(ctx, inbound.UpdateProfileCommand{
		UserID:   req.GetUserId(),
		Nickname: req.GetNickname(),
		Avatar:   req.GetAvatar(),
		Bio:      req.GetBio(),
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &identityv1.UpdateProfileResponse{
		Profile: toProtoProfile(profile),
	}, nil
}

func (s *Server) RegisterPushToken(ctx context.Context, req *identityv1.RegisterPushTokenRequest) (*identityv1.RegisterPushTokenResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request")
	}
	if err := s.cmd.RegisterPushToken(ctx, inbound.RegisterPushTokenCommand{
		UserID:    req.GetUserId(),
		DeviceID:  req.GetDeviceId(),
		Platform:  fromProtoPlatform(req.GetPlatform()),
		PushToken: req.GetPushToken(),
	}); err != nil {
		return nil, mapError(err)
	}
	return &identityv1.RegisterPushTokenResponse{Ok: true}, nil
}

func (s *Server) GetPublicKey(ctx context.Context, _ *identityv1.GetPublicKeyRequest) (*identityv1.GetPublicKeyResponse, error) {
	pub, err := s.query.GetPublicKey(ctx)
	if err != nil {
		return nil, mapError(err)
	}
	return &identityv1.GetPublicKeyResponse{
		Algorithm: pub.Algorithm,
		Pem:       pub.PEM,
	}, nil
}

func fromProtoPlatform(p commonv1.Platform) model.Platform {
	switch p {
	case commonv1.Platform_PLATFORM_WEB:
		return model.PlatformWeb
	case commonv1.Platform_PLATFORM_IOS:
		return model.PlatformIOS
	case commonv1.Platform_PLATFORM_ANDROID:
		return model.PlatformAndroid
	case commonv1.Platform_PLATFORM_DESKTOP:
		return model.PlatformDesktop
	default:
		return model.PlatformUnspecified
	}
}

func toProtoProfile(p *inbound.UserProfileDTO) *identityv1.UserProfile {
	if p == nil {
		return nil
	}
	return &identityv1.UserProfile{
		UserId:   p.UserID,
		Username: p.Username,
		Nickname: p.Nickname,
		Avatar:   p.Avatar,
		Bio:      p.Bio,
	}
}

func mapError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, model.ErrInvalidUsername),
		errors.Is(err, model.ErrInvalidPassword),
		errors.Is(err, model.ErrInvalidProfile),
		errors.Is(err, model.ErrInvalidPlatform),
		errors.Is(err, model.ErrInvalidDeviceID),
		errors.Is(err, model.ErrInvalidPushToken):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, model.ErrUserAlreadyExists):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, model.ErrUserNotFound),
		errors.Is(err, model.ErrSessionNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, model.ErrInvalidCredentials),
		errors.Is(err, model.ErrSessionRevoked),
		errors.Is(err, model.ErrSessionExpired),
		errors.Is(err, model.ErrInvalidRefreshToken):
		return status.Error(codes.Unauthenticated, err.Error())
	case errors.Is(err, model.ErrUserDisabled):
		return status.Error(codes.PermissionDenied, err.Error())
	}

	var de *ddd.DomainError
	if errors.As(err, &de) {
		return status.Error(codes.InvalidArgument, de.Error())
	}
	return status.Error(codes.Internal, err.Error())
}
