package service

import (
	"fmt"

	"golang.org/x/crypto/bcrypt"

	"github.com/hxf/im-ddd/services/identity/internal/domain/model"
)

// PasswordHasher defines password hashing and verification operations.
type PasswordHasher interface {
	model.PasswordVerifier
	Hash(plaintext string) (string, error)
}

// BcryptPasswordHasher hashes and verifies passwords using bcrypt.
type BcryptPasswordHasher struct {
	cost int
}

// NewBcryptPasswordHasher creates a BcryptPasswordHasher with the given bcrypt cost
// (defaults to bcrypt.DefaultCost when cost <= 0).
func NewBcryptPasswordHasher(cost int) *BcryptPasswordHasher {
	if cost < bcrypt.MinCost || cost > bcrypt.MaxCost {
		cost = bcrypt.DefaultCost
	}
	return &BcryptPasswordHasher{cost: cost}
}

// Hash validates plaintext bounds and returns a bcrypt hash.
func (h *BcryptPasswordHasher) Hash(plaintext string) (string, error) {
	if err := model.ValidatePassword(plaintext); err != nil {
		return "", err
	}
	hashed, err := bcrypt.GenerateFromPassword([]byte(plaintext), h.cost)
	if err != nil {
		return "", fmt.Errorf("identity/password: bcrypt hash: %w", err)
	}
	return string(hashed), nil
}

// Verify checks whether plaintext matches the stored bcrypt hash.
func (h *BcryptPasswordHasher) Verify(hash, plaintext string) bool {
	if hash == "" || plaintext == "" {
		return false
	}
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(plaintext)) == nil
}
