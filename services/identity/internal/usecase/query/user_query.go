package query

import (
	"context"
	"strings"

	"github.com/hxf/im-ddd/services/identity/internal/domain/model"
	"github.com/hxf/im-ddd/services/identity/internal/usecase/port/inbound"
	"github.com/hxf/im-ddd/services/identity/internal/usecase/port/outbound"
)

// Handler implements CQRS read queries for the Identity bounded context.
type Handler struct {
	store  outbound.UserQueryStore
	tokens outbound.TokenService
}

var _ inbound.IdentityQueryUseCase = (*Handler)(nil)

// NewHandler constructs an Identity query usecase handler.
func NewHandler(store outbound.UserQueryStore, tokens outbound.TokenService) *Handler {
	return &Handler{
		store:  store,
		tokens: tokens,
	}
}

// GetUsersProfile returns public profiles for the requested user IDs.
func (h *Handler) GetUsersProfile(ctx context.Context, userIDs []uint64) ([]*inbound.UserProfileDTO, error) {
	if len(userIDs) == 0 {
		return []*inbound.UserProfileDTO{}, nil
	}

	dedup := make([]uint64, 0, len(userIDs))
	seen := make(map[uint64]struct{}, len(userIDs))
	for _, id := range userIDs {
		if id == 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		dedup = append(dedup, id)
	}
	if len(dedup) == 0 {
		return []*inbound.UserProfileDTO{}, nil
	}

	records, err := h.store.GetProfilesByIDs(ctx, dedup)
	if err != nil {
		return nil, err
	}

	out := make([]*inbound.UserProfileDTO, 0, len(records))
	for _, rec := range records {
		out = append(out, toDTO(rec))
	}
	return out, nil
}

// FindUserByUsername looks up a single user profile by exact username.
func (h *Handler) FindUserByUsername(ctx context.Context, username string) (*inbound.UserProfileDTO, error) {
	username = strings.TrimSpace(username)
	if username == "" {
		return nil, model.ErrInvalidUsername
	}
	rec, err := h.store.FindProfileByUsername(ctx, username)
	if err != nil {
		return nil, err
	}
	return toDTO(rec), nil
}

// GetPublicKey returns the Ed25519 JWT signing algorithm and PKIX public key PEM.
func (h *Handler) GetPublicKey(_ context.Context) (*inbound.PublicKeyDTO, error) {
	alg, pemStr := h.tokens.PublicKey()
	return &inbound.PublicKeyDTO{
		Algorithm: alg,
		PEM:       pemStr,
	}, nil
}

func toDTO(rec *outbound.UserProfileRecord) *inbound.UserProfileDTO {
	if rec == nil {
		return nil
	}
	return &inbound.UserProfileDTO{
		UserID:   rec.UserID,
		Username: rec.Username,
		Nickname: rec.Nickname,
		Avatar:   rec.Avatar,
		Bio:      rec.Bio,
	}
}
