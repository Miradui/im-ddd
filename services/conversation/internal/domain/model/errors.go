package model

import "github.com/hxf/im-ddd/pkg/ddd"

var (
	ErrInvalidUserID           = ddd.NewError("CONV_INVALID_USER_ID", "user_id must be positive")
	ErrInvalidConversationID   = ddd.NewError("CONV_INVALID_CONVERSATION_ID", "conversation_id must be 1..64 characters")
	ErrInvalidConversationType = ddd.NewError("CONV_INVALID_CONVERSATION_TYPE", "invalid conversation type")
	ErrInvalidSeq              = ddd.NewError("CONV_INVALID_SEQ", "seq must be positive")
	ErrInvalidMsgID            = ddd.NewError("CONV_INVALID_MSG_ID", "msg_id must be positive")
	ErrConversationNotFound    = ddd.NewError("CONV_NOT_FOUND", "conversation not found")
)
