package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

// DefaultFallbackWSURLs are used when --ws is empty and auto-discovery yields no direct ws:// endpoints.
var DefaultFallbackWSURLs = []string{
	"ws://127.0.0.1:8881/ws",
	"ws://127.0.0.1:8882/ws",
}

// HTTPError represents a non-2xx HTTP response from the control-plane API.
type HTTPError struct {
	Method     string
	Path       string
	StatusCode int
	Body       string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("%s %s returned HTTP %d: %s", e.Method, e.Path, e.StatusCode, strings.TrimSpace(e.Body))
}

// IsRateLimited reports whether the error corresponds to HTTP 429 Too Many Requests.
func (e *HTTPError) IsRateLimited() bool {
	return e != nil && e.StatusCode == http.StatusTooManyRequests
}

// AuthSession holds credentials and metadata returned from login.
type AuthSession struct {
	UserID      uint64
	UserIDStr   string
	Username    string
	Nickname    string
	DeviceID    string
	AccessToken string
	WSEndpoints []string
}

// UserProfile represents a user profile returned by identity endpoints.
type UserProfile struct {
	UserID    uint64
	UserIDStr string
	Username  string
	Nickname  string
	Avatar    string
	Bio       string
}

// ConversationSummary represents an entry returned by /api/v1/conversations/sync.
type ConversationSummary struct {
	ConversationID string `json:"conversation_id"`
	ConvType       int32  `json:"conv_type"`
	FanoutMode     int32  `json:"fanout_mode"`
	PeerID         string `json:"peer_id"`
	ReadSeq        uint64 `json:"read_seq"`
	MaxSeq         uint64 `json:"max_seq"`
	MinVisibleSeq  uint64 `json:"min_visible_seq"`
	UnreadCount    uint32 `json:"unread_count"`
	IsPinned       bool   `json:"is_pinned"`
	IsMuted        bool   `json:"is_muted"`
	LastMsgID      string `json:"last_msg_id"`
	LastMsgPreview string `json:"last_msg_preview"`
	LastMsgAtMs    int64  `json:"last_msg_at_ms"`
	SyncVersion    uint64 `json:"sync_version"`
}

// SyncedMessage represents a message returned by /api/v1/conversations/{id}/messages.
type SyncedMessage struct {
	MsgID          uint64
	MsgIDStr       string
	ConversationID string
	ConvType       int32
	Seq            uint64
	SenderID       uint64
	SenderIDStr    string
	ClientMsgID    string
	MsgType        int32
	Text           string
	Status         int32
	CreatedAtMs    int64
}

// GroupInfo represents group metadata returned by POST /api/v1/groups and member endpoints.
type GroupInfo struct {
	GroupID     uint64
	GroupIDStr  string
	Name        string
	OwnerID     uint64
	MemberCount uint32
	MaxMembers  uint32
	FanoutMode  int32
	Status      string
}

// SingleConvID computes the canonical single-chat conversation ID: c2c:<min>_<max>.
func SingleConvID(a, b uint64) string {
	if a > b {
		a, b = b, a
	}
	return fmt.Sprintf("c2c:%d_%d", a, b)
}

// GroupConvID computes the canonical group conversation ID: grp:<group_id>.
func GroupConvID(groupID uint64) string {
	return fmt.Sprintf("grp:%d", groupID)
}

// HTTPClient communicates with the im-ddd control-plane REST API (api-gateway).
type HTTPClient struct {
	baseURL string
	client  *http.Client
}

// NewHTTPClient creates a pooled HTTPClient targeting baseURL (e.g. http://127.0.0.1:8080).
func NewHTTPClient(baseURL string, timeout time.Duration) *HTTPClient {
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	transport := &http.Transport{
		MaxIdleConns:        256,
		MaxIdleConnsPerHost: 128,
		IdleConnTimeout:     60 * time.Second,
	}
	return &HTTPClient{
		baseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		client: &http.Client{
			Timeout:   timeout,
			Transport: transport,
		},
	}
}

// BaseURL returns the normalized base URL of this client.
func (c *HTTPClient) BaseURL() string {
	return c.baseURL
}

func (c *HTTPClient) doJSON(ctx context.Context, method, path, token string, body any, out any) (int, error) {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, fmt.Errorf("marshal request body: %w", err)
		}
		r = bytes.NewReader(b)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, r)
	if err != nil {
		return 0, fmt.Errorf("new http request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("%s %s: %w", method, path, err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return resp.StatusCode, fmt.Errorf("read %s %s response: %w", method, path, err)
	}
	if resp.StatusCode >= 400 {
		return resp.StatusCode, &HTTPError{
			Method:     method,
			Path:       path,
			StatusCode: resp.StatusCode,
			Body:       string(raw),
		}
	}
	if out != nil && len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return resp.StatusCode, fmt.Errorf("unmarshal %s %s response: %w", method, path, err)
		}
	}
	return resp.StatusCode, nil
}

type rawProfile struct {
	UserID   string `json:"user_id"`
	Username string `json:"username"`
	Nickname string `json:"nickname"`
	Avatar   string `json:"avatar"`
	Bio      string `json:"bio"`
}

func (p *rawProfile) toProfile() (*UserProfile, error) {
	if p == nil {
		return nil, errors.New("missing profile in response")
	}
	uid, err := strconv.ParseUint(strings.TrimSpace(p.UserID), 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid user_id %q: %w", p.UserID, err)
	}
	return &UserProfile{
		UserID:    uid,
		UserIDStr: p.UserID,
		Username:  p.Username,
		Nickname:  p.Nickname,
		Avatar:    p.Avatar,
		Bio:       p.Bio,
	}, nil
}

// Register creates a new user via POST /api/v1/auth/register.
func (c *HTTPClient) Register(ctx context.Context, username, password, nickname string) (*UserProfile, error) {
	if nickname == "" {
		nickname = username
	}
	var resp struct {
		Profile *rawProfile `json:"profile"`
	}
	_, err := c.doJSON(ctx, http.MethodPost, "/api/v1/auth/register", "", map[string]any{
		"username": username,
		"password": password,
		"nickname": nickname,
	}, &resp)
	if err != nil {
		return nil, err
	}
	return resp.Profile.toProfile()
}

// Login authenticates an existing user via POST /api/v1/auth/login.
func (c *HTTPClient) Login(ctx context.Context, username, password, deviceID string, platform int32) (*AuthSession, error) {
	if deviceID == "" {
		deviceID = "cli-" + uuid.NewString()[:8]
	}
	if platform == 0 {
		platform = 1 // PLATFORM_WEB
	}
	var resp struct {
		Profile     *rawProfile `json:"profile"`
		AccessToken string      `json:"access_token"`
		WSEndpoints []struct {
			ID  string `json:"id"`
			URL string `json:"url"`
		} `json:"ws_endpoints"`
	}
	_, err := c.doJSON(ctx, http.MethodPost, "/api/v1/auth/login", "", map[string]any{
		"username":  username,
		"password":  password,
		"device_id": deviceID,
		"platform":  platform,
	}, &resp)
	if err != nil {
		return nil, err
	}
	prof, err := resp.Profile.toProfile()
	if err != nil {
		return nil, err
	}
	wsURLs := make([]string, 0, len(resp.WSEndpoints))
	for _, ep := range resp.WSEndpoints {
		if isDirectWSURL(ep.URL) {
			wsURLs = append(wsURLs, strings.TrimSpace(ep.URL))
		}
	}
	return &AuthSession{
		UserID:      prof.UserID,
		UserIDStr:   prof.UserIDStr,
		Username:    username,
		Nickname:    prof.Nickname,
		DeviceID:    deviceID,
		AccessToken: resp.AccessToken,
		WSEndpoints: wsURLs,
	}, nil
}

// RegisterAndLogin registers a unique test user and logs in on the given device.
func (c *HTTPClient) RegisterAndLogin(ctx context.Context, prefix, password, deviceID string) (*AuthSession, error) {
	if password == "" {
		password = "StrongPass!2026"
	}
	username := fmt.Sprintf("%s_%s", prefix, strings.ReplaceAll(uuid.NewString(), "-", "")[:10])
	if _, err := c.Register(ctx, username, password, prefix); err != nil {
		return nil, err
	}
	return c.Login(ctx, username, password, deviceID, 1)
}

// GetMe fetches the authenticated user's profile via GET /api/v1/users/me.
func (c *HTTPClient) GetMe(ctx context.Context, token string) (*UserProfile, error) {
	var resp struct {
		Profile *rawProfile `json:"profile"`
	}
	_, err := c.doJSON(ctx, http.MethodGet, "/api/v1/users/me", token, nil, &resp)
	if err != nil {
		return nil, err
	}
	return resp.Profile.toProfile()
}

// LookupUser resolves a username to a UserProfile via GET /api/v1/users/lookup.
func (c *HTTPClient) LookupUser(ctx context.Context, token, username string) (*UserProfile, error) {
	var resp struct {
		Profile *rawProfile `json:"profile"`
	}
	path := "/api/v1/users/lookup?username=" + url.QueryEscape(username)
	_, err := c.doJSON(ctx, http.MethodGet, path, token, nil, &resp)
	if err != nil {
		return nil, err
	}
	return resp.Profile.toProfile()
}

// SyncConversations retrieves the user's conversation list via GET /api/v1/conversations/sync.
func (c *HTTPClient) SyncConversations(ctx context.Context, token string, sinceVer uint64, limit int) ([]ConversationSummary, uint64, bool, error) {
	if limit <= 0 {
		limit = 50
	}
	path := fmt.Sprintf("/api/v1/conversations/sync?since_ver=%d&limit=%d", sinceVer, limit)
	var resp struct {
		Conversations []ConversationSummary `json:"conversations"`
		LatestVersion uint64                `json:"latest_version"`
		HasMore       bool                  `json:"has_more"`
	}
	_, err := c.doJSON(ctx, http.MethodGet, path, token, nil, &resp)
	if err != nil {
		return nil, 0, false, err
	}
	return resp.Conversations, resp.LatestVersion, resp.HasMore, nil
}

// SyncMessages pulls messages in [fromSeq, toSeq] (toSeq=0 means unbounded upper seq) via
// GET /api/v1/conversations/{conv_id}/messages.
func (c *HTTPClient) SyncMessages(ctx context.Context, token, convID string, fromSeq, toSeq uint64, limit int) ([]SyncedMessage, bool, error) {
	if limit <= 0 {
		limit = 50
	}
	path := fmt.Sprintf("/api/v1/conversations/%s/messages?from_seq=%d&to_seq=%d&limit=%d",
		url.PathEscape(convID), fromSeq, toSeq, limit)

	var resp struct {
		Messages []struct {
			MsgID          string `json:"msg_id"`
			ConversationID string `json:"conversation_id"`
			ConvType       int32  `json:"conv_type"`
			Seq            uint64 `json:"seq"`
			SenderID       string `json:"sender_id"`
			ClientMsgID    string `json:"client_msg_id"`
			MsgType        int32  `json:"msg_type"`
			Text           string `json:"text"`
			Payload        *struct {
				Text *struct {
					Content string `json:"content"`
				} `json:"text"`
			} `json:"payload"`
			Status      int32 `json:"status"`
			CreatedAtMs int64 `json:"created_at_ms"`
		} `json:"messages"`
		HasMore bool `json:"has_more"`
	}

	_, err := c.doJSON(ctx, http.MethodGet, path, token, nil, &resp)
	if err != nil {
		return nil, false, err
	}

	out := make([]SyncedMessage, 0, len(resp.Messages))
	for _, m := range resp.Messages {
		msgID, _ := strconv.ParseUint(strings.TrimSpace(m.MsgID), 10, 64)
		senderID, _ := strconv.ParseUint(strings.TrimSpace(m.SenderID), 10, 64)
		text := m.Text
		if text == "" && m.Payload != nil && m.Payload.Text != nil {
			text = m.Payload.Text.Content
		}
		out = append(out, SyncedMessage{
			MsgID:          msgID,
			MsgIDStr:       m.MsgID,
			ConversationID: m.ConversationID,
			ConvType:       m.ConvType,
			Seq:            m.Seq,
			SenderID:       senderID,
			SenderIDStr:    m.SenderID,
			ClientMsgID:    m.ClientMsgID,
			MsgType:        m.MsgType,
			Text:           text,
			Status:         m.Status,
			CreatedAtMs:    m.CreatedAtMs,
		})
	}
	return out, resp.HasMore, nil
}

// DiscoverWSEndpoints queries GET {api}/api/v1/ws-endpoints (and falls back to GET {api}/api/v1/gateways)
// to discover direct ws:// or wss:// gateway URLs. If none are found, it returns DefaultFallbackWSURLs.
func (c *HTTPClient) DiscoverWSEndpoints(ctx context.Context) []string {
	for _, path := range []string{"/api/v1/ws-endpoints", "/api/v1/gateways"} {
		urls := c.tryDiscoverPath(ctx, path)
		if len(urls) > 0 {
			return urls
		}
	}
	out := make([]string, len(DefaultFallbackWSURLs))
	copy(out, DefaultFallbackWSURLs)
	return out
}

func (c *HTTPClient) tryDiscoverPath(ctx context.Context, path string) []string {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path, nil)
	if err != nil {
		return nil
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil || len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	return parseWSEndpointsJSON(raw)
}

func parseWSEndpointsJSON(raw []byte) []string {
	// Format 1: ["ws://...", "ws://..."]
	var strList []string
	if err := json.Unmarshal(raw, &strList); err == nil {
		return filterDirectWSURLs(strList)
	}

	// Format 2: {"ws_endpoints": [...], "gateways": [...], "endpoints": [...]}
	var obj struct {
		WSEndpoints json.RawMessage `json:"ws_endpoints"`
		Gateways    json.RawMessage `json:"gateways"`
		Endpoints   json.RawMessage `json:"endpoints"`
	}
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil
	}
	for _, candidate := range []json.RawMessage{obj.WSEndpoints, obj.Gateways, obj.Endpoints} {
		if len(bytes.TrimSpace(candidate)) == 0 {
			continue
		}
		var strs []string
		if err := json.Unmarshal(candidate, &strs); err == nil {
			if urls := filterDirectWSURLs(strs); len(urls) > 0 {
				return urls
			}
		}
		var objs []struct {
			URL   string `json:"url"`
			WSURL string `json:"ws_url"`
		}
		if err := json.Unmarshal(candidate, &objs); err == nil {
			collected := make([]string, 0, len(objs))
			for _, o := range objs {
				if o.URL != "" {
					collected = append(collected, o.URL)
				} else if o.WSURL != "" {
					collected = append(collected, o.WSURL)
				}
			}
			if urls := filterDirectWSURLs(collected); len(urls) > 0 {
				return urls
			}
		}
	}
	return nil
}

func filterDirectWSURLs(in []string) []string {
	out := make([]string, 0, len(in))
	seen := make(map[string]struct{}, len(in))
	for _, s := range in {
		s = strings.TrimSpace(s)
		if !isDirectWSURL(s) {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

func isDirectWSURL(s string) bool {
	s = strings.TrimSpace(s)
	return strings.HasPrefix(s, "ws://") || strings.HasPrefix(s, "wss://")
}

// ParseWSURLList splits a comma-separated list of WS URLs.
func ParseWSURLList(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

// TriggerChaosDrop invokes an optional gateway chaos endpoint to instruct the gateway to drop a push seq.
func (c *HTTPClient) TriggerChaosDrop(ctx context.Context, chaosURL, convID string, seq uint64) error {
	parsed, err := url.Parse(strings.TrimSpace(chaosURL))
	if err != nil {
		return fmt.Errorf("parse chaos url %q: %w", chaosURL, err)
	}
	q := parsed.Query()
	q.Set("conv_id", convID)
	q.Set("seq", strconv.FormatUint(seq, 10))
	if q.Get("count") == "" {
		q.Set("count", "1")
	}
	parsed.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, parsed.String(), nil)
	if err != nil {
		return fmt.Errorf("new chaos request: %w", err)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("post chaos endpoint %s: %w", parsed.String(), err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	if resp.StatusCode >= 400 {
		return &HTTPError{
			Method:     http.MethodPost,
			Path:       parsed.String(),
			StatusCode: resp.StatusCode,
			Body:       string(raw),
		}
	}
	return nil
}

type rawGroupInfo struct {
	GroupID     string `json:"group_id"`
	Name        string `json:"name"`
	OwnerID     string `json:"owner_id"`
	MemberCount uint32 `json:"member_count"`
	MaxMembers  uint32 `json:"max_members"`
	FanoutMode  int32  `json:"fanout_mode"`
	Status      string `json:"status"`
}

func (g *rawGroupInfo) toGroupInfo() (*GroupInfo, error) {
	if g == nil {
		return nil, errors.New("missing group in response")
	}
	gid, err := strconv.ParseUint(strings.TrimSpace(g.GroupID), 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid group_id %q: %w", g.GroupID, err)
	}
	oid, _ := strconv.ParseUint(strings.TrimSpace(g.OwnerID), 10, 64)
	return &GroupInfo{
		GroupID:     gid,
		GroupIDStr:  g.GroupID,
		Name:        g.Name,
		OwnerID:     oid,
		MemberCount: g.MemberCount,
		MaxMembers:  g.MaxMembers,
		FanoutMode:  g.FanoutMode,
		Status:      g.Status,
	}, nil
}

// CreateGroup creates a group via POST /api/v1/groups.
func (c *HTTPClient) CreateGroup(ctx context.Context, token, name string, memberIDs []uint64) (*GroupInfo, error) {
	ids := make([]string, len(memberIDs))
	for i, id := range memberIDs {
		ids[i] = strconv.FormatUint(id, 10)
	}
	var resp struct {
		Group *rawGroupInfo `json:"group"`
	}
	_, err := c.doJSON(ctx, http.MethodPost, "/api/v1/groups", token, map[string]any{
		"name":       name,
		"member_ids": ids,
	}, &resp)
	if err != nil {
		return nil, err
	}
	return resp.Group.toGroupInfo()
}

// InviteMembers adds members to an existing group via POST /api/v1/groups/{id}/members.
func (c *HTTPClient) InviteMembers(ctx context.Context, token string, groupID uint64, memberIDs []uint64) (*GroupInfo, error) {
	ids := make([]string, len(memberIDs))
	for i, id := range memberIDs {
		ids[i] = strconv.FormatUint(id, 10)
	}
	var resp struct {
		Group *rawGroupInfo `json:"group"`
	}
	path := fmt.Sprintf("/api/v1/groups/%d/members", groupID)
	_, err := c.doJSON(ctx, http.MethodPost, path, token, map[string]any{
		"member_ids": ids,
	}, &resp)
	if err != nil {
		return nil, err
	}
	return resp.Group.toGroupInfo()
}
