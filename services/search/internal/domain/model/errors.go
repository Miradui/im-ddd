package model

import "github.com/hxf/im-ddd/pkg/ddd"

var (
	ErrInvalidUserID  = ddd.NewError("SEARCH_INVALID_USER_ID", "user_id must be positive")
	ErrInvalidCursor  = ddd.NewError("SEARCH_INVALID_CURSOR", "invalid search pagination cursor")
	ErrInvalidMessage = ddd.NewError("SEARCH_INVALID_MESSAGE", "invalid indexed message document")
)
