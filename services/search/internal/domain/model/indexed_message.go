package model

import "strings"

const (
	// DefaultSearchLimit is used when request limit is 0.
	DefaultSearchLimit uint32 = 20
	// MaxSearchLimit caps page size for search queries.
	MaxSearchLimit uint32 = 100

	ConvTypeUnspecified uint32 = 0
	ConvTypeSingle      uint32 = 1
	ConvTypeGroup       uint32 = 2

	MsgTypeUnspecified uint32 = 0
	MsgTypeText        uint32 = 1
	MsgTypeImage       uint32 = 2
	MsgTypeVoice       uint32 = 3
	MsgTypeFile        uint32 = 4
	MsgTypeSystem      uint32 = 10
)

// IndexedMessage is the CQRS read-model document stored in the search index.
type IndexedMessage struct {
	MsgID          uint64
	ConversationID string
	ConvType       uint32
	Seq            uint64
	SenderID       uint64
	ClientMsgID    string
	MsgType        uint32
	TextContent    string
	FileName       string
	CreatedAtMs    int64
}

// SearchableText returns the text surface indexed for full-text retrieval.
func (m IndexedMessage) SearchableText() string {
	text := strings.TrimSpace(m.TextContent)
	file := strings.TrimSpace(m.FileName)
	switch {
	case text != "" && file != "":
		return text + " " + file
	case text != "":
		return text
	default:
		return file
	}
}

// IsIndexable reports whether the message has valid identifiers and non-empty searchable text.
func (m IndexedMessage) IsIndexable() bool {
	return m.MsgID > 0 &&
		strings.TrimSpace(m.ConversationID) != "" &&
		m.Seq > 0 &&
		m.SearchableText() != ""
}

// SearchQuery encapsulates a user-scoped search request.
type SearchQuery struct {
	UserID         uint64
	ConversationID string
	Query          string
	Limit          uint32
	Cursor         string
}

// SearchHit pairs a matched IndexedMessage with its highlighted snippet.
type SearchHit struct {
	Message   IndexedMessage
	Highlight string
}

// SearchResult holds a single page of search hits and an optional next cursor.
type SearchResult struct {
	Hits       []SearchHit
	NextCursor string
}

// NormalizeLimit clamps a requested page size into [1, MaxSearchLimit].
func NormalizeLimit(limit uint32) uint32 {
	if limit == 0 {
		return DefaultSearchLimit
	}
	if limit > MaxSearchLimit {
		return MaxSearchLimit
	}
	return limit
}

// CanSee enforces the search visibility invariant:
// a document is visible iff its conversation is accessible and its seq is strictly greater than min_visible_seq.
func CanSee(allowed map[string]uint64, conversationID string, seq uint64) bool {
	minVisibleSeq, ok := allowed[conversationID]
	if !ok {
		return false
	}
	return seq > minVisibleSeq
}
