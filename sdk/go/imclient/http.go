package imclient

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

type HTTPClient struct {
	baseURL string
	hc      *http.Client

	mu    sync.RWMutex
	token string
}

func NewHTTPClient(baseURL string, hc *http.Client) *HTTPClient {
	if hc == nil {
		hc = &http.Client{Timeout: 10 * time.Second}
	}
	return &HTTPClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		hc:      hc,
	}
}

func (c *HTTPClient) SetAccessToken(token string) {
	c.mu.Lock()
	c.token = token
	c.mu.Unlock()
}

func (c *HTTPClient) doJSON(ctx context.Context, method, path string, reqBody any, respOut any, withAuth bool) error {
	var bodyReader io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return err
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bodyReader)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if withAuth {
		c.mu.RLock()
		tok := c.token
		c.mu.RUnlock()
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("http %d %s: %s", resp.StatusCode, path, strings.TrimSpace(string(data)))
	}
	if respOut != nil && len(data) > 0 {
		return json.Unmarshal(data, respOut)
	}
	return nil
}

func parseFlexUint64(raw json.RawMessage) uint64 {
	s := strings.TrimSpace(string(raw))
	s = strings.Trim(s, `"`)
	v, _ := strconv.ParseUint(s, 10, 64)
	return v
}

func (c *HTTPClient) Register(ctx context.Context, username, password, nickname string) (uint64, error) {
	if nickname == "" {
		nickname = username
	}
	var out struct {
		UserID json.RawMessage `json:"user_id"`
	}
	err := c.doJSON(ctx, http.MethodPost, "/api/v1/auth/register", map[string]string{
		"username": username,
		"password": password,
		"nickname": nickname,
	}, &out, false)
	if err != nil {
		return 0, err
	}
	return parseFlexUint64(out.UserID), nil
}

func (c *HTTPClient) Login(ctx context.Context, username, password, deviceID, platform string) (Session, error) {
	if platform == "" {
		platform = "desktop"
	}
	var out struct {
		UserID       json.RawMessage   `json:"user_id"`
		AccessToken  string            `json:"access_token"`
		RefreshToken string            `json:"refresh_token"`
		WSEndpoints  []json.RawMessage `json:"ws_endpoints"`
		Profile      *struct {
			UserID   json.RawMessage `json:"user_id"`
			Username string          `json:"username"`
			Nickname string          `json:"nickname"`
		} `json:"profile"`
		User *struct {
			UserID   json.RawMessage `json:"user_id"`
			Username string          `json:"username"`
			Nickname string          `json:"nickname"`
		} `json:"user"`
	}
	err := c.doJSON(ctx, http.MethodPost, "/api/v1/auth/login", map[string]string{
		"username":  username,
		"password":  password,
		"device_id": deviceID,
		"platform":  platform,
	}, &out, false)
	if err != nil {
		return Session{}, err
	}
	uid := parseFlexUint64(out.UserID)
	nick := username
	uname := username
	if out.Profile != nil {
		if id := parseFlexUint64(out.Profile.UserID); id > 0 {
			uid = id
		}
		if out.Profile.Username != "" {
			uname = out.Profile.Username
		}
		if out.Profile.Nickname != "" {
			nick = out.Profile.Nickname
		}
	} else if out.User != nil {
		if id := parseFlexUint64(out.User.UserID); id > 0 {
			uid = id
		}
		if out.User.Username != "" {
			uname = out.User.Username
		}
		if out.User.Nickname != "" {
			nick = out.User.Nickname
		}
	}
	var endpoints []string
	for _, raw := range out.WSEndpoints {
		var s string
		if json.Unmarshal(raw, &s) == nil && s != "" {
			endpoints = append(endpoints, s)
			continue
		}
		var obj struct {
			URL    string `json:"url"`
			WSURL  string `json:"ws_url"`
			WSAddr string `json:"ws_addr"`
		}
		if json.Unmarshal(raw, &obj) == nil {
			u := obj.URL
			if u == "" {
				u = obj.WSURL
			}
			if u == "" {
				u = obj.WSAddr
			}
			if u != "" {
				endpoints = append(endpoints, u)
			}
		}
	}
	c.SetAccessToken(out.AccessToken)
	return Session{
		UserID:       uid,
		Username:     uname,
		Nickname:     nick,
		DeviceID:     deviceID,
		AccessToken:  out.AccessToken,
		RefreshToken: out.RefreshToken,
		WSEndpoints:  endpoints,
	}, nil
}

func (c *HTTPClient) ListGateways(ctx context.Context) ([]string, error) {
	var out struct {
		Gateways []struct {
			URL    string `json:"url"`
			WSAddr string `json:"ws_addr"`
		} `json:"gateways"`
	}
	if err := c.doJSON(ctx, http.MethodGet, "/api/v1/gateways", nil, &out, false); err != nil {
		return nil, err
	}
	urls := make([]string, 0, len(out.Gateways))
	for _, g := range out.Gateways {
		u := g.URL
		if u == "" {
			u = g.WSAddr
		}
		if u != "" {
			urls = append(urls, u)
		}
	}
	return urls, nil
}

func (c *HTTPClient) LookupUser(ctx context.Context, username string) (uint64, string, error) {
	var out struct {
		UserID   json.RawMessage `json:"user_id"`
		Nickname string          `json:"nickname"`
		Profile  *struct {
			UserID   json.RawMessage `json:"user_id"`
			Nickname string          `json:"nickname"`
		} `json:"profile"`
		User *struct {
			UserID   json.RawMessage `json:"user_id"`
			Nickname string          `json:"nickname"`
		} `json:"user"`
	}
	path := "/api/v1/users/lookup?username=" + url.QueryEscape(username)
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &out, true); err != nil {
		return 0, "", err
	}
	if out.Profile != nil {
		return parseFlexUint64(out.Profile.UserID), out.Profile.Nickname, nil
	}
	if out.User != nil {
		return parseFlexUint64(out.User.UserID), out.User.Nickname, nil
	}
	return parseFlexUint64(out.UserID), out.Nickname, nil
}

func (c *HTTPClient) SyncMessages(ctx context.Context, convID string, startSeq, endSeq uint64, limit int) ([]Message, bool, error) {
	if startSeq == 0 {
		startSeq = 1
	}
	if limit <= 0 {
		limit = 100
	}
	q := url.Values{}
	q.Set("start_seq", strconv.FormatUint(startSeq, 10))
	q.Set("end_seq", strconv.FormatUint(endSeq, 10))
	q.Set("limit", strconv.Itoa(limit))
	path := fmt.Sprintf("/api/v1/conversations/%s/messages?%s", url.PathEscape(convID), q.Encode())

	var out struct {
		HasMore  bool `json:"has_more"`
		Messages []struct {
			MsgID          json.RawMessage `json:"msg_id"`
			ClientMsgID    string          `json:"client_msg_id"`
			ConversationID string          `json:"conversation_id"`
			ConvType       int             `json:"conv_type"`
			Seq            uint64          `json:"seq"`
			SenderID       json.RawMessage `json:"sender_id"`
			Status         int             `json:"status"`
			Text           string          `json:"text"`
			CreatedAtMs    int64           `json:"created_at_ms"`
			RecalledBy     json.RawMessage `json:"recalled_by"`
			RecalledAtMs   int64           `json:"recalled_at_ms"`
			Payload        *struct {
				Ext  map[string]string `json:"ext"`
				Text *struct {
					Content string `json:"content"`
				} `json:"text"`
			} `json:"payload"`
		} `json:"messages"`
	}
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &out, true); err != nil {
		return nil, false, err
	}

	msgs := make([]Message, 0, len(out.Messages))
	for _, m := range out.Messages {
		ct := ConvSingle
		if m.ConvType == 2 {
			ct = ConvGroup
		}
		recalled := m.Status == 2
		text := m.Text
		var ext map[string]string
		if m.Payload != nil {
			if text == "" && m.Payload.Text != nil {
				text = m.Payload.Text.Content
			}
			if !recalled && len(m.Payload.Ext) > 0 {
				ext = make(map[string]string, len(m.Payload.Ext))
				for k, v := range m.Payload.Ext {
					ext[k] = v
				}
			}
		}
		status := "sent"
		if recalled {
			status = "recalled"
			text = ""
		}
		cid := m.ConversationID
		if cid == "" {
			cid = convID
		}
		msgs = append(msgs, Message{
			ClientMsgID:    m.ClientMsgID,
			MsgID:          parseFlexUint64(m.MsgID),
			ConversationID: cid,
			ConvType:       ct,
			Seq:            m.Seq,
			SenderID:       parseFlexUint64(m.SenderID),
			Text:           text,
			Ext:            ext,
			Status:         status,
			RecalledBy:     parseFlexUint64(m.RecalledBy),
			RecalledAtMs:   m.RecalledAtMs,
			CreatedAtMs:    m.CreatedAtMs,
		})
	}
	return msgs, out.HasMore, nil
}

func (c *HTTPClient) MarkRead(ctx context.Context, convID string, readSeq uint64) error {
	path := fmt.Sprintf("/api/v1/conversations/%s/read", url.PathEscape(convID))
	return c.doJSON(ctx, http.MethodPost, path, map[string]uint64{"read_seq": readSeq}, nil, true)
}
