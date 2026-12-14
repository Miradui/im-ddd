package memory

import (
	"context"
	"sort"
	"strconv"
	"strings"
	"sync"
	"unicode"

	"github.com/hxf/im-ddd/services/search/internal/domain/model"
	"github.com/hxf/im-ddd/services/search/internal/usecase/port/outbound"
)

// IndexStore is a thread-safe in-memory MessageIndexStore used as graceful fallback when OpenSearch is unavailable.
type IndexStore struct {
	mu       sync.RWMutex
	docs     map[uint64]model.IndexedMessage
	recalled map[uint64]struct{}
}

var _ outbound.MessageIndexStore = (*IndexStore)(nil)

// NewIndexStore creates an empty thread-safe in-memory search index.
func NewIndexStore() *IndexStore {
	return &IndexStore{
		docs:     make(map[uint64]model.IndexedMessage),
		recalled: make(map[uint64]struct{}),
	}
}

// Index inserts or updates a message document in memory.
func (s *IndexStore) Index(_ context.Context, doc model.IndexedMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, recalled := s.recalled[doc.MsgID]; recalled {
		return nil
	}
	s.docs[doc.MsgID] = doc
	return nil
}

// Delete removes a message document by msgID (idempotent).
func (s *IndexStore) Delete(_ context.Context, msgID uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.docs, msgID)
	s.recalled[msgID] = struct{}{}
	return nil
}

// Search matches documents by case-insensitive substring/token semantics (Chinese & English),
// enforces per-conversation seq > min_visible_seq filtering, sorts by created_at_ms DESC,
// and generates <mark>...</mark> highlighted snippets.
func (s *IndexStore) Search(_ context.Context, req outbound.SearchStoreRequest) ([]model.SearchHit, string, error) {
	if len(req.AllowedConversations) == 0 {
		return []model.SearchHit{}, "", nil
	}

	tokens := tokenizeQuery(req.Query)
	if len(tokens) == 0 {
		return []model.SearchHit{}, "", nil
	}

	offset := 0
	if trimmed := strings.TrimSpace(req.Cursor); trimmed != "" {
		parsed, err := strconv.Atoi(trimmed)
		if err != nil || parsed < 0 {
			return nil, "", model.ErrInvalidCursor
		}
		offset = parsed
	}

	limit := int(model.NormalizeLimit(req.Limit))

	s.mu.RLock()
	matched := make([]model.SearchHit, 0)
	for _, doc := range s.docs {
		if !model.CanSee(req.AllowedConversations, doc.ConversationID, doc.Seq) {
			continue
		}
		surface := doc.SearchableText()
		if surface == "" {
			continue
		}
		spans, ok := matchTokens(surface, tokens)
		if !ok {
			continue
		}
		matched = append(matched, model.SearchHit{
			Message:   doc,
			Highlight: buildHighlight(surface, spans),
		})
	}
	s.mu.RUnlock()

	sort.Slice(matched, func(i, j int) bool {
		if matched[i].Message.CreatedAtMs != matched[j].Message.CreatedAtMs {
			return matched[i].Message.CreatedAtMs > matched[j].Message.CreatedAtMs
		}
		return matched[i].Message.MsgID > matched[j].Message.MsgID
	})

	if offset >= len(matched) {
		return []model.SearchHit{}, "", nil
	}

	end := offset + limit
	nextCursor := ""
	if end < len(matched) {
		nextCursor = strconv.Itoa(end)
	} else {
		end = len(matched)
	}

	out := make([]model.SearchHit, end-offset)
	copy(out, matched[offset:end])
	return out, nextCursor, nil
}

func tokenizeQuery(raw string) [][]rune {
	fields := strings.Fields(strings.TrimSpace(raw))
	if len(fields) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(fields))
	tokens := make([][]rune, 0, len(fields))
	for _, f := range fields {
		low := toLowerRunes([]rune(f))
		key := string(low)
		if key == "" {
			continue
		}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		tokens = append(tokens, low)
	}
	return tokens
}

type runeSpan struct {
	start int
	end   int
}

func toLowerRunes(in []rune) []rune {
	out := make([]rune, len(in))
	for i, r := range in {
		out[i] = unicode.ToLower(r)
	}
	return out
}

func matchTokens(text string, tokens [][]rune) ([]runeSpan, bool) {
	origRunes := []rune(text)
	lowerRunes := toLowerRunes(origRunes)

	var spans []runeSpan
	for _, tok := range tokens {
		tLen := len(tok)
		if tLen == 0 || tLen > len(lowerRunes) {
			return nil, false
		}
		foundThisToken := false
		for i := 0; i <= len(lowerRunes)-tLen; i++ {
			if runeSliceEqual(lowerRunes[i:i+tLen], tok) {
				foundThisToken = true
				spans = append(spans, runeSpan{start: i, end: i + tLen})
			}
		}
		if !foundThisToken {
			return nil, false
		}
	}
	return mergeSpans(spans), true
}

func runeSliceEqual(a, b []rune) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func mergeSpans(spans []runeSpan) []runeSpan {
	if len(spans) <= 1 {
		return spans
	}
	sort.Slice(spans, func(i, j int) bool {
		if spans[i].start != spans[j].start {
			return spans[i].start < spans[j].start
		}
		return spans[i].end < spans[j].end
	})
	merged := make([]runeSpan, 0, len(spans))
	cur := spans[0]
	for _, sp := range spans[1:] {
		if sp.start <= cur.end {
			if sp.end > cur.end {
				cur.end = sp.end
			}
		} else {
			merged = append(merged, cur)
			cur = sp
		}
	}
	merged = append(merged, cur)
	return merged
}

func buildHighlight(text string, spans []runeSpan) string {
	orig := []rune(text)
	if len(spans) == 0 {
		return text
	}

	const maxSnippetRunes = 160
	winStart := 0
	winEnd := len(orig)
	if len(orig) > maxSnippetRunes {
		first := spans[0].start
		winStart = first - 40
		if winStart < 0 {
			winStart = 0
		}
		winEnd = winStart + maxSnippetRunes
		if winEnd > len(orig) {
			winEnd = len(orig)
			winStart = winEnd - maxSnippetRunes
			if winStart < 0 {
				winStart = 0
			}
		}
	}

	var b strings.Builder
	if winStart > 0 {
		b.WriteString("...")
	}

	pos := winStart
	for _, sp := range spans {
		if sp.end <= winStart {
			continue
		}
		if sp.start >= winEnd {
			break
		}
		s := sp.start
		if s < pos {
			s = pos
		}
		e := sp.end
		if e > winEnd {
			e = winEnd
		}
		if s > pos {
			b.WriteString(string(orig[pos:s]))
		}
		if e > s {
			b.WriteString("<mark>")
			b.WriteString(string(orig[s:e]))
			b.WriteString("</mark>")
			pos = e
		}
	}
	if pos < winEnd {
		b.WriteString(string(orig[pos:winEnd]))
	}
	if winEnd < len(orig) {
		b.WriteString("...")
	}
	return b.String()
}
