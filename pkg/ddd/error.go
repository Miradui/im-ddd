package ddd

import (
	"errors"
	"fmt"
)

// DomainError represents a structured error carrying a stable machine-readable code,
// human-readable message, and optional underlying cause.
type DomainError struct {
	Code    string
	Message string
	Err     error
}

// NewError creates a new DomainError without an underlying cause.
func NewError(code, message string) *DomainError {
	return &DomainError{
		Code:    code,
		Message: message,
	}
}

// WrapError creates a DomainError wrapping an underlying cause error.
func WrapError(code, message string, err error) *DomainError {
	return &DomainError{
		Code:    code,
		Message: message,
		Err:     err,
	}
}

// Error implements the error interface.
func (e *DomainError) Error() string {
	if e == nil {
		return "<nil>"
	}
	switch {
	case e.Code != "" && e.Message != "" && e.Err != nil:
		return fmt.Sprintf("%s: %s: %v", e.Code, e.Message, e.Err)
	case e.Code != "" && e.Message != "":
		return fmt.Sprintf("%s: %s", e.Code, e.Message)
	case e.Code != "" && e.Err != nil:
		return fmt.Sprintf("%s: %v", e.Code, e.Err)
	case e.Message != "" && e.Err != nil:
		return fmt.Sprintf("%s: %v", e.Message, e.Err)
	case e.Code != "":
		return e.Code
	case e.Message != "":
		return e.Message
	case e.Err != nil:
		return e.Err.Error()
	default:
		return "domain error"
	}
}

// Unwrap returns the underlying cause for errors.Is / errors.As traversal.
func (e *DomainError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Is allows errors.Is to match two DomainErrors by their non-empty Code.
func (e *DomainError) Is(target error) bool {
	if e == nil || target == nil {
		return false
	}
	t, ok := target.(*DomainError)
	if !ok {
		return false
	}
	if e == t {
		return true
	}
	return e.Code != "" && t.Code != "" && e.Code == t.Code
}

// WithMessage returns a shallow copy of e with an updated Message, keeping sentinel errors immutable.
func (e *DomainError) WithMessage(message string) *DomainError {
	if e == nil {
		return &DomainError{Message: message}
	}
	return &DomainError{
		Code:    e.Code,
		Message: message,
		Err:     e.Err,
	}
}

// WithCause returns a shallow copy of e wrapping err, keeping sentinel errors immutable.
func (e *DomainError) WithCause(err error) *DomainError {
	if e == nil {
		return &DomainError{Err: err}
	}
	return &DomainError{
		Code:    e.Code,
		Message: e.Message,
		Err:     err,
	}
}

// ErrorCode extracts the Code from the first DomainError in err's chain, or empty string if none.
func ErrorCode(err error) string {
	var de *DomainError
	if errors.As(err, &de) {
		return de.Code
	}
	return ""
}
