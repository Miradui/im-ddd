package opensearch

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/hxf/im-ddd/services/search/internal/domain/model"
	"github.com/hxf/im-ddd/services/search/internal/usecase/port/outbound"
)

const (
	// IndexName is the OpenSearch index for message full-text search.
	IndexName = "im_messages_v1"
)

// Adapter implements outbound.MessageIndexStore using standard library net/http against OpenSearch.
type Adapter struct {
	baseURL string
	index   string
	client  *http.Client
}

var _ outbound.MessageIndexStore = (*Adapter)(nil)

// NewAdapter creates an OpenSearchAdapter targeting baseURL (e.g. http://127.0.0.1:9200).
func NewAdapter(baseURL string, httpClient *http.Client) *Adapter {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 5 * time.Second}
	}
	return &Adapter{
		baseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		index:   IndexName,
		client:  httpClient,
	}
}

// Probe performs a fast HTTP GET against /_cluster/health to detect OpenSearch reachability.
func Probe(ctx context.Context, baseURL string, timeout time.Duration) bool {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		return false
	}
	if timeout <= 0 {
		timeout = time.Second
	}
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, base+"/_cluster/health", nil)
	if err != nil {
		return false
	}
	client := &http.Client{Timeout: timeout}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode >= 200 && resp.StatusCode < 300
}

// EnsureIndex idempotently creates the im_messages_v1 index with explicit field mappings.
func (a *Adapter) EnsureIndex(ctx context.Context) error {
	mapping := map[string]any{
		"mappings": map[string]any{
			"properties": map[string]any{
				"msg_id":          map[string]any{"type": "long"},
				"conversation_id": map[string]any{"type": "keyword"},
				"conv_type":       map[string]any{"type": "integer"},
				"seq":             map[string]any{"type": "long"},
				"sender_id":       map[string]any{"type": "long"},
				"client_msg_id":   map[string]any{"type": "keyword"},
				"msg_type":        map[string]any{"type": "integer"},
				"text_content":    map[string]any{"type": "text"},
				"file_name":       map[string]any{"type": "text"},
				"content":         map[string]any{"type": "text"},
				"created_at_ms":   map[string]any{"type": "long"},
				"recalled":        map[string]any{"type": "boolean"},
			},
		},
	}

	body, err := json.Marshal(mapping)
	if err != nil {
		return fmt.Errorf("search/opensearch: marshal mapping: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, fmt.Sprintf("%s/%s", a.baseURL, a.index), bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("search/opensearch: build ensure index request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := a.client.Do(req)
	if err != nil {
		return fmt.Errorf("search/opensearch: ensure index: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, _ := io.ReadAll(resp.Body)

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	if resp.StatusCode == http.StatusBadRequest && strings.Contains(string(respBody), "resource_already_exists_exception") {
		return nil
	}
	return fmt.Errorf("search/opensearch: ensure index status %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
}

type osDocument struct {
	MsgID          uint64 `json:"msg_id"`
	ConversationID string `json:"conversation_id"`
	ConvType       uint32 `json:"conv_type"`
	Seq            uint64 `json:"seq"`
	SenderID       uint64 `json:"sender_id"`
	ClientMsgID    string `json:"client_msg_id"`
	MsgType        uint32 `json:"msg_type"`
	TextContent    string `json:"text_content"`
	FileName       string `json:"file_name"`
	Content        string `json:"content"`
	CreatedAtMs    int64  `json:"created_at_ms"`
	Recalled       bool   `json:"recalled,omitempty"`
}

// Index atomically writes a message document unless its recall tombstone already exists.
func (a *Adapter) Index(ctx context.Context, doc model.IndexedMessage) error {
	payload := osDocument{
		MsgID:          doc.MsgID,
		ConversationID: doc.ConversationID,
		ConvType:       doc.ConvType,
		Seq:            doc.Seq,
		SenderID:       doc.SenderID,
		ClientMsgID:    doc.ClientMsgID,
		MsgType:        doc.MsgType,
		TextContent:    doc.TextContent,
		FileName:       doc.FileName,
		Content:        doc.SearchableText(),
		CreatedAtMs:    doc.CreatedAtMs,
	}
	return a.update(ctx, doc.MsgID, payload)
}

// Delete keeps only a recall marker. The OpenSearch _id already identifies the message.
func (a *Adapter) Delete(ctx context.Context, msgID uint64) error {
	return a.update(ctx, msgID, map[string]bool{"recalled": true})
}

// Both events replace the entire source until a recall wins. A conflict retry
// rechecks the marker on the primary, including when both events race to create.
func (a *Adapter) update(ctx context.Context, msgID uint64, doc any) error {
	const replaceUnlessRecalled = `
if (ctx._source.containsKey('recalled') && ctx._source.recalled == true) {
    ctx.op = 'noop';
} else {
    ctx._source.clear();
    ctx._source.putAll(params.doc);
}`
	body, err := json.Marshal(map[string]any{
		"scripted_upsert": true,
		"upsert":          map[string]any{},
		"script": map[string]any{
			"lang":   "painless",
			"source": replaceUnlessRecalled,
			"params": map[string]any{"doc": doc},
		},
	})
	if err != nil {
		return fmt.Errorf("search/opensearch: marshal update for doc %d: %w", msgID, err)
	}

	endpoint := fmt.Sprintf("%s/%s/_update/%d?retry_on_conflict=5", a.baseURL, a.index, msgID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("search/opensearch: build update request for doc %d: %w", msgID, err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := a.client.Do(req)
	if err != nil {
		return fmt.Errorf("search/opensearch: update doc %d: %w", msgID, err)
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("search/opensearch: read update response for doc %d: %w", msgID, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("search/opensearch: update doc %d status %d: %s", msgID, resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	return nil
}

// Search queries POST /im_messages_v1/_search with bool.should per-conversation (term + range seq > min_visible_seq)
// permission filters and <mark> highlighting.
func (a *Adapter) Search(ctx context.Context, req outbound.SearchStoreRequest) ([]model.SearchHit, string, error) {
	if len(req.AllowedConversations) == 0 {
		return []model.SearchHit{}, "", nil
	}

	from := 0
	if trimmed := strings.TrimSpace(req.Cursor); trimmed != "" {
		parsed, err := strconv.Atoi(trimmed)
		if err != nil || parsed < 0 {
			return nil, "", model.ErrInvalidCursor
		}
		from = parsed
	}
	limit := int(model.NormalizeLimit(req.Limit))

	// Sort conversation IDs for deterministic query generation.
	convIDs := make([]string, 0, len(req.AllowedConversations))
	for cid := range req.AllowedConversations {
		convIDs = append(convIDs, cid)
	}
	sort.Strings(convIDs)

	shouldClauses := make([]map[string]any, 0, len(convIDs))
	for _, cid := range convIDs {
		minSeq := req.AllowedConversations[cid]
		shouldClauses = append(shouldClauses, map[string]any{
			"bool": map[string]any{
				"filter": []map[string]any{
					{"term": map[string]any{"conversation_id": cid}},
					{"range": map[string]any{"seq": map[string]any{"gt": minSeq}}},
				},
			},
		})
	}

	searchBody := map[string]any{
		"from": from,
		"size": limit + 1,
		"query": map[string]any{
			"bool": map[string]any{
				"must_not": []map[string]any{
					{"term": map[string]any{"recalled": true}},
				},
				"must": []map[string]any{
					{
						"multi_match": map[string]any{
							"query":  req.Query,
							"fields": []string{"text_content", "file_name", "content"},
						},
					},
				},
				"filter": []map[string]any{
					{
						"bool": map[string]any{
							"should":               shouldClauses,
							"minimum_should_match": 1,
						},
					},
				},
			},
		},
		"sort": []map[string]any{
			{"created_at_ms": "desc"},
			{"msg_id": "desc"},
		},
		"highlight": map[string]any{
			"pre_tags":  []string{"<mark>"},
			"post_tags": []string{"</mark>"},
			"fields": map[string]any{
				"text_content": map[string]any{},
				"file_name":    map[string]any{},
				"content":      map[string]any{},
			},
		},
	}

	rawBody, err := json.Marshal(searchBody)
	if err != nil {
		return nil, "", fmt.Errorf("search/opensearch: marshal search query: %w", err)
	}

	endpoint := fmt.Sprintf("%s/%s/_search", a.baseURL, a.index)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(rawBody))
	if err != nil {
		return nil, "", fmt.Errorf("search/opensearch: build search request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := a.client.Do(httpReq)
	if err != nil {
		return nil, "", fmt.Errorf("search/opensearch: execute search: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, "", fmt.Errorf("search/opensearch: read search response: %w", err)
	}
	if resp.StatusCode == http.StatusNotFound {
		// Index not created yet -> empty search result.
		return []model.SearchHit{}, "", nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, "", fmt.Errorf("search/opensearch: search status %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}

	var parsed struct {
		Hits struct {
			Hits []struct {
				Source    osDocument          `json:"_source"`
				Highlight map[string][]string `json:"highlight"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := json.Unmarshal(respBody, &parsed); err != nil {
		return nil, "", fmt.Errorf("search/opensearch: decode search response: %w", err)
	}

	rawHits := parsed.Hits.Hits
	nextCursor := ""
	if len(rawHits) > limit {
		rawHits = rawHits[:limit]
		nextCursor = strconv.Itoa(from + limit)
	}

	hits := make([]model.SearchHit, 0, len(rawHits))
	for _, h := range rawHits {
		if h.Source.Recalled {
			continue
		}
		doc := model.IndexedMessage{
			MsgID:          h.Source.MsgID,
			ConversationID: h.Source.ConversationID,
			ConvType:       h.Source.ConvType,
			Seq:            h.Source.Seq,
			SenderID:       h.Source.SenderID,
			ClientMsgID:    h.Source.ClientMsgID,
			MsgType:        h.Source.MsgType,
			TextContent:    h.Source.TextContent,
			FileName:       h.Source.FileName,
			CreatedAtMs:    h.Source.CreatedAtMs,
		}
		highlight := pickHighlight(h.Highlight, doc.SearchableText())
		hits = append(hits, model.SearchHit{
			Message:   doc,
			Highlight: highlight,
		})
	}
	return hits, nextCursor, nil
}

func pickHighlight(hl map[string][]string, fallback string) string {
	for _, key := range []string{"text_content", "file_name", "content"} {
		if frags := hl[key]; len(frags) > 0 && strings.TrimSpace(frags[0]) != "" {
			return strings.Join(frags, " ... ")
		}
	}
	return fallback
}
