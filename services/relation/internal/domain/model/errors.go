package model

import "github.com/hxf/im-ddd/pkg/ddd"

var (
	ErrInvalidUserID          = ddd.NewError("RELATION_INVALID_USER_ID", "user_id must be positive")
	ErrInvalidRequestID       = ddd.NewError("RELATION_INVALID_REQUEST_ID", "request_id must be positive")
	ErrCannotAddSelf          = ddd.NewError("RELATION_CANNOT_ADD_SELF", "cannot perform relation operation on self")
	ErrInvalidRequestMessage  = ddd.NewError("RELATION_INVALID_MESSAGE", "friend request message exceeds 255 characters")
	ErrRequestNotFound        = ddd.NewError("RELATION_REQUEST_NOT_FOUND", "friend request not found")
	ErrDuplicateFriendRequest = ddd.NewError("RELATION_DUPLICATE_REQUEST", "pending friend request already exists")
	ErrNotRequestRecipient    = ddd.NewError("RELATION_NOT_RECIPIENT", "only the recipient can decide the friend request")
	ErrRequestAlreadyDecided  = ddd.NewError("RELATION_REQUEST_ALREADY_DECIDED", "friend request is no longer pending")
	ErrAlreadyFriends         = ddd.NewError("RELATION_ALREADY_FRIENDS", "users are already friends")
	ErrBlockedByRecipient     = ddd.NewError("RELATION_BLOCKED_BY_RECIPIENT", "blocked by recipient")
	ErrRelationNotFound       = ddd.NewError("RELATION_NOT_FOUND", "contact relation not found")
)
