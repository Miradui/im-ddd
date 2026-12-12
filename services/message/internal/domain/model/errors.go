package model

import "github.com/hxf/im-ddd/pkg/ddd"

var (
	// ErrInvalidConversationID indicates a malformed or mismatched conversation identifier.
	ErrInvalidConversationID = ddd.NewError("INVALID_CONVERSATION_ID", "invalid conversation id")
	// ErrInvalidMessage indicates invalid aggregate construction parameters.
	ErrInvalidMessage = ddd.NewError("INVALID_MESSAGE", "invalid message parameters")
	// ErrInvalidPayload indicates a malformed or mismatched message payload.
	ErrInvalidPayload = ddd.NewError("INVALID_PAYLOAD", "invalid message payload")
	// ErrTextEmpty indicates a text message with empty or whitespace-only content.
	ErrTextEmpty = ddd.NewError("TEXT_CONTENT_EMPTY", "text message content cannot be empty")
	// ErrTextTooLong indicates a text message exceeding MaxTextContentBytes (4096 bytes).
	ErrTextTooLong = ddd.NewError("TEXT_CONTENT_TOO_LONG", "text message content exceeds 4096 bytes")
	// ErrInvalidClientMsgID indicates an empty or overly long client_msg_id.
	ErrInvalidClientMsgID = ddd.NewError("INVALID_CLIENT_MSG_ID", "client_msg_id must be 1..64 bytes")
	// ErrInvalidSeq indicates a non-positive sequence number.
	ErrInvalidSeq = ddd.NewError("INVALID_SEQ", "seq must be greater than zero")
	// ErrMessageNotFound indicates the requested message does not exist.
	ErrMessageNotFound = ddd.NewError("MESSAGE_NOT_FOUND", "message not found")
	// ErrAlreadyRecalled indicates the message has already been recalled.
	ErrAlreadyRecalled = ddd.NewError("MESSAGE_ALREADY_RECALLED", "message has already been recalled")
	// ErrRecallForbidden indicates the operator lacks permission to recall the message.
	ErrRecallForbidden = ddd.NewError("RECALL_FORBIDDEN", "operator has no permission to recall this message")
	// ErrRecallWindowExpired indicates the recall time window has elapsed.
	ErrRecallWindowExpired = ddd.NewError("RECALL_WINDOW_EXPIRED", "message recall time window has expired")
	// ErrSendNotAllowed indicates the send policy rejected this message.
	ErrSendNotAllowed = ddd.NewError("SEND_NOT_ALLOWED", "sender is not allowed to send message")
	// ErrSendForbidden indicates the upstream ACL policy forbade sending the message (e.g. blocked or muted).
	ErrSendForbidden = ddd.NewError("SEND_FORBIDDEN", "sender is forbidden to send message")
	// ErrDuplicateMessage indicates a unique index conflict on (sender_id, client_msg_id).
	ErrDuplicateMessage = ddd.NewError("DUPLICATE_MESSAGE", "duplicate client_msg_id")
	// ErrSeqConflict indicates a unique index conflict on (conversation_id, seq).
	ErrSeqConflict = ddd.NewError("SEQ_CONFLICT", "conversation sequence conflict")
)
