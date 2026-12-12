package httpapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	conversationv1 "github.com/hxf/im-ddd/api/gen/go/conversation/v1"
	groupv1 "github.com/hxf/im-ddd/api/gen/go/group/v1"
	identityv1 "github.com/hxf/im-ddd/api/gen/go/identity/v1"
	relationv1 "github.com/hxf/im-ddd/api/gen/go/relation/v1"
	"github.com/hxf/im-ddd/services/api-gateway/internal/discovery"
)

// Uint64String serializes a Snowflake uint64 strictly as a JSON string (preventing JS 53-bit precision loss)
// while accepting both JSON string and integer values on unmarshal.
type Uint64String uint64

func (u Uint64String) MarshalJSON() ([]byte, error) {
	return []byte(`"` + strconv.FormatUint(uint64(u), 10) + `"`), nil
}

func (u *Uint64String) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*u = 0
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		s = strings.TrimSpace(s)
		if s == "" {
			*u = 0
			return nil
		}
		v, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			return fmt.Errorf("invalid uint64 string %q: %w", s, err)
		}
		*u = Uint64String(v)
		return nil
	}
	v, err := strconv.ParseUint(string(trimmed), 10, 64)
	if err != nil {
		return fmt.Errorf("invalid uint64 value %q: %w", string(trimmed), err)
	}
	*u = Uint64String(v)
	return nil
}

// PlatformInput accepts platform as either a string ("web", "PLATFORM_WEB") or enum int (1..4).
type PlatformInput commonv1.Platform

func (p *PlatformInput) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*p = PlatformInput(commonv1.Platform_PLATFORM_WEB)
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		*p = PlatformInput(parsePlatform(s))
		return nil
	}
	n, err := strconv.ParseInt(string(trimmed), 10, 32)
	if err != nil {
		return fmt.Errorf("invalid platform value %q: %w", string(trimmed), err)
	}
	*p = PlatformInput(commonv1.Platform(n))
	return nil
}

func parsePlatform(raw string) commonv1.Platform {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "web", "platform_web", "1":
		return commonv1.Platform_PLATFORM_WEB
	case "ios", "platform_ios", "2":
		return commonv1.Platform_PLATFORM_IOS
	case "android", "platform_android", "3":
		return commonv1.Platform_PLATFORM_ANDROID
	case "desktop", "platform_desktop", "4":
		return commonv1.Platform_PLATFORM_DESKTOP
	default:
		return commonv1.Platform_PLATFORM_WEB
	}
}

// --- Request DTOs ---

type RegisterReq struct {
	Username string `json:"username"`
	Password string `json:"password"`
	Nickname string `json:"nickname"`
}

type LoginReq struct {
	Username string        `json:"username"`
	Password string        `json:"password"`
	DeviceID string        `json:"device_id"`
	Platform PlatformInput `json:"platform"`
}

type RefreshReq struct {
	RefreshToken string        `json:"refresh_token"`
	DeviceID     string        `json:"device_id"`
	Platform     PlatformInput `json:"platform"`
}

type BatchUsersReq struct {
	UserIDs []Uint64String `json:"user_ids"`
}

type MarkReadReq struct {
	ReadSeq  uint64 `json:"read_seq"`
	DeviceID string `json:"device_id"`
}

type SendFriendRequestReq struct {
	ToUserID Uint64String `json:"to_user_id"`
	Message  string       `json:"message"`
}

type DecideFriendRequestReq struct {
	Accept bool `json:"accept"`
}

type CreateGroupReq struct {
	Name      string         `json:"name"`
	Avatar    string         `json:"avatar"`
	MemberIDs []Uint64String `json:"member_ids"`
}

type InviteMembersReq struct {
	MemberIDs []Uint64String `json:"member_ids"`
}

type MuteMemberReq struct {
	TargetUserID Uint64String `json:"target_user_id"`
	MutedUntilMs int64        `json:"muted_until_ms"`
}

type SetMuteAllReq struct {
	MuteAll bool `json:"mute_all"`
}

type TransferOwnerReq struct {
	NewOwnerID Uint64String `json:"new_owner_id"`
}

type PresignMediaReq struct {
	Kind      string `json:"kind"`
	FileName  string `json:"file_name"`
	MimeType  string `json:"mime_type"`
	SizeBytes uint64 `json:"size_bytes"`
	SHA256    string `json:"sha256"`
}

type CompleteMediaReq struct {
	MetaJSON json.RawMessage `json:"meta_json,omitempty"`
}

type UpdateConversationSettingsReq struct {
	IsPinned *bool   `json:"is_pinned,omitempty"`
	IsMuted  *bool   `json:"is_muted,omitempty"`
	Draft    *string `json:"draft,omitempty"`
}

// --- Response DTOs (all Snowflake uint64 IDs are serialized as JSON strings) ---

type UserProfileJSON struct {
	UserID   string `json:"user_id"`
	Username string `json:"username"`
	Nickname string `json:"nickname"`
	Avatar   string `json:"avatar"`
	Bio      string `json:"bio"`
}

type RegisterResp struct {
	Profile *UserProfileJSON `json:"profile"`
}

type LoginResp struct {
	Profile         *UserProfileJSON            `json:"profile"`
	AccessToken     string                      `json:"access_token"`
	RefreshToken    string                      `json:"refresh_token"`
	AccessExpiresAt int64                       `json:"access_expires_at"`
	WSEndpoints     []discovery.GatewayEndpoint `json:"ws_endpoints"`
}

type RefreshResp struct {
	AccessToken     string `json:"access_token"`
	RefreshToken    string `json:"refresh_token"`
	AccessExpiresAt int64  `json:"access_expires_at"`
}

type ProfileResp struct {
	Profile *UserProfileJSON `json:"profile"`
}

type BatchUsersResp struct {
	Profiles []*UserProfileJSON `json:"profiles"`
}

type ConversationJSON struct {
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
	Draft          string `json:"draft"`
	LastMsgID      string `json:"last_msg_id"`
	LastMsgPreview string `json:"last_msg_preview"`
	LastMsgAtMs    int64  `json:"last_msg_at_ms"`
	SyncVersion    uint64 `json:"sync_version"`
}

type SyncConversationsResp struct {
	Conversations []*ConversationJSON `json:"conversations"`
	LatestVersion uint64              `json:"latest_version"`
	HasMore       bool                `json:"has_more"`
}

type MarkReadResp struct {
	ReadSeq     uint64 `json:"read_seq"`
	UnreadCount uint32 `json:"unread_count"`
}

type TextBodyJSON struct {
	Content          string   `json:"content"`
	MentionedUserIDs []string `json:"mentioned_user_ids,omitempty"`
	MentionAll       bool     `json:"mention_all,omitempty"`
}

type ImageBodyJSON struct {
	MediaID   string `json:"media_id"`
	Width     uint32 `json:"width"`
	Height    uint32 `json:"height"`
	MimeType  string `json:"mime_type"`
	SizeBytes uint64 `json:"size_bytes"`
}

type VoiceBodyJSON struct {
	MediaID     string `json:"media_id"`
	DurationSec uint32 `json:"duration_sec"`
	SizeBytes   uint64 `json:"size_bytes"`
}

type FileBodyJSON struct {
	MediaID   string `json:"media_id"`
	FileName  string `json:"file_name"`
	MimeType  string `json:"mime_type"`
	SizeBytes uint64 `json:"size_bytes"`
}

type SystemBodyJSON struct {
	EventCode  string          `json:"event_code"`
	ParamsJSON json.RawMessage `json:"params_json,omitempty"`
}

type MessagePayloadJSON struct {
	Text   *TextBodyJSON     `json:"text,omitempty"`
	Image  *ImageBodyJSON    `json:"image,omitempty"`
	Voice  *VoiceBodyJSON    `json:"voice,omitempty"`
	File   *FileBodyJSON     `json:"file,omitempty"`
	System *SystemBodyJSON   `json:"system,omitempty"`
	Ext    map[string]string `json:"ext,omitempty"`
}

type MessageJSON struct {
	MsgID          string              `json:"msg_id"`
	ConversationID string              `json:"conversation_id"`
	ConvType       int32               `json:"conv_type"`
	Seq            uint64              `json:"seq"`
	SenderID       string              `json:"sender_id"`
	ClientMsgID    string              `json:"client_msg_id"`
	MsgType        int32               `json:"msg_type"`
	Text           string              `json:"text,omitempty"`
	Payload        *MessagePayloadJSON `json:"payload,omitempty"`
	Status         int32               `json:"status"`
	RecalledBy     string              `json:"recalled_by,omitempty"`
	RecalledAtMs   int64               `json:"recalled_at_ms,omitempty"`
	CreatedAtMs    int64               `json:"created_at_ms"`
}

type SyncMessagesResp struct {
	Messages []*MessageJSON `json:"messages"`
	HasMore  bool           `json:"has_more"`
}

type GatewaysResp struct {
	Gateways []discovery.GatewayEndpoint `json:"gateways"`
}

type FriendRequestJSON struct {
	RequestID  string `json:"request_id"`
	FromUserID string `json:"from_user_id"`
	ToUserID   string `json:"to_user_id"`
	Message    string `json:"message"`
	Status     string `json:"status"`
	CreatedAt  int64  `json:"created_at"`
}

type FriendRequestResp struct {
	Request *FriendRequestJSON `json:"request"`
}

type ListFriendRequestsResp struct {
	Requests []*FriendRequestJSON `json:"requests"`
}

type FriendItemJSON struct {
	UserID    string `json:"user_id"`
	Remark    string `json:"remark"`
	IsBlocked bool   `json:"is_blocked"`
	UpdatedAt int64  `json:"updated_at"`
}

type ListFriendsResp struct {
	Friends []*FriendItemJSON `json:"friends"`
}

type GroupInfoJSON struct {
	GroupID     string `json:"group_id"`
	Name        string `json:"name"`
	Avatar      string `json:"avatar"`
	OwnerID     string `json:"owner_id"`
	MemberCount uint32 `json:"member_count"`
	MaxMembers  uint32 `json:"max_members"`
	FanoutMode  int32  `json:"fanout_mode"`
	MuteAll     bool   `json:"mute_all"`
	Status      string `json:"status"`
}

type GroupResp struct {
	Group *GroupInfoJSON `json:"group"`
}

type ListGroupsResp struct {
	Groups []*GroupInfoJSON `json:"groups"`
}

type GroupMemberJSON struct {
	UserID       string `json:"user_id"`
	Role         int32  `json:"role"`
	MutedUntilMs int64  `json:"muted_until_ms"`
	JoinedAtMs   int64  `json:"joined_at_ms"`
}

type ListGroupMembersResp struct {
	Members []*GroupMemberJSON `json:"members"`
}

type RecallMessageResp struct {
	OK           bool  `json:"ok"`
	RecalledAtMs int64 `json:"recalled_at_ms"`
}

type PresignMediaResp struct {
	MediaID     string `json:"media_id"`
	InstantHit  bool   `json:"instant_hit"`
	UploadURL   string `json:"upload_url"`
	ExpiresAtMs int64  `json:"expires_at_ms"`
}

type MediaDownloadURLResp struct {
	DownloadURL string `json:"download_url"`
	ExpiresAtMs int64  `json:"expires_at_ms"`
}

type SearchHitJSON struct {
	Message   *MessageJSON `json:"message"`
	Highlight string       `json:"highlight"`
}

type SearchMessagesResp struct {
	Hits       []*SearchHitJSON `json:"hits"`
	NextCursor string           `json:"next_cursor"`
}

type UpdateConversationSettingsResp struct {
	Conversation *ConversationJSON `json:"conversation"`
}

type ClearHistoryResp struct {
	MinVisibleSeq uint64 `json:"min_visible_seq"`
}

// --- Proto -> JSON mappers ---

func ToUserProfileJSON(p *identityv1.UserProfile) *UserProfileJSON {
	if p == nil {
		return nil
	}
	return &UserProfileJSON{
		UserID:   strconv.FormatUint(p.GetUserId(), 10),
		Username: p.GetUsername(),
		Nickname: p.GetNickname(),
		Avatar:   p.GetAvatar(),
		Bio:      p.GetBio(),
	}
}

func ToConversationJSON(c *conversationv1.ConversationItem) *ConversationJSON {
	if c == nil {
		return nil
	}
	return &ConversationJSON{
		ConversationID: c.GetConversationId(),
		ConvType:       int32(c.GetConvType()),
		FanoutMode:     int32(c.GetFanoutMode()),
		PeerID:         strconv.FormatUint(c.GetPeerId(), 10),
		ReadSeq:        c.GetReadSeq(),
		MaxSeq:         c.GetMaxSeq(),
		MinVisibleSeq:  c.GetMinVisibleSeq(),
		UnreadCount:    c.GetUnreadCount(),
		IsPinned:       c.GetIsPinned(),
		IsMuted:        c.GetIsMuted(),
		Draft:          c.GetDraft(),
		LastMsgID:      strconv.FormatUint(c.GetLastMsgId(), 10),
		LastMsgPreview: c.GetLastMsgPreview(),
		LastMsgAtMs:    c.GetLastMsgAtMs(),
		SyncVersion:    c.GetSyncVersion(),
	}
}

func ToMessageJSON(m *commonv1.MessageItem) *MessageJSON {
	if m == nil {
		return nil
	}
	out := &MessageJSON{
		MsgID:          strconv.FormatUint(m.GetMsgId(), 10),
		ConversationID: m.GetConversationId(),
		ConvType:       int32(m.GetConvType()),
		Seq:            m.GetSeq(),
		SenderID:       strconv.FormatUint(m.GetSenderId(), 10),
		ClientMsgID:    m.GetClientMsgId(),
		MsgType:        int32(m.GetMsgType()),
		Status:         int32(m.GetStatus()),
		RecalledAtMs:   m.GetRecalledAtMs(),
		CreatedAtMs:    m.GetCreatedAtMs(),
	}
	if m.GetRecalledBy() > 0 {
		out.RecalledBy = strconv.FormatUint(m.GetRecalledBy(), 10)
	}

	if pl := m.GetPayload(); pl != nil {
		plJSON := &MessagePayloadJSON{
			Ext: pl.GetExt(),
		}
		switch body := pl.GetBody().(type) {
		case *commonv1.MessagePayload_Text:
			if body.Text != nil {
				out.Text = body.Text.GetContent()
				mentions := make([]string, 0, len(body.Text.GetMentionedUserIds()))
				for _, uid := range body.Text.GetMentionedUserIds() {
					mentions = append(mentions, strconv.FormatUint(uid, 10))
				}
				plJSON.Text = &TextBodyJSON{
					Content:          body.Text.GetContent(),
					MentionedUserIDs: mentions,
					MentionAll:       body.Text.GetMentionAll(),
				}
			}
		case *commonv1.MessagePayload_Image:
			if body.Image != nil {
				plJSON.Image = &ImageBodyJSON{
					MediaID:   body.Image.GetMediaId(),
					Width:     body.Image.GetWidth(),
					Height:    body.Image.GetHeight(),
					MimeType:  body.Image.GetMimeType(),
					SizeBytes: body.Image.GetSizeBytes(),
				}
			}
		case *commonv1.MessagePayload_Voice:
			if body.Voice != nil {
				plJSON.Voice = &VoiceBodyJSON{
					MediaID:     body.Voice.GetMediaId(),
					DurationSec: body.Voice.GetDurationSec(),
					SizeBytes:   body.Voice.GetSizeBytes(),
				}
			}
		case *commonv1.MessagePayload_File:
			if body.File != nil {
				plJSON.File = &FileBodyJSON{
					MediaID:   body.File.GetMediaId(),
					FileName:  body.File.GetFileName(),
					MimeType:  body.File.GetMimeType(),
					SizeBytes: body.File.GetSizeBytes(),
				}
			}
		case *commonv1.MessagePayload_System:
			if body.System != nil {
				var raw json.RawMessage
				if json.Valid(body.System.GetParamsJson()) {
					raw = json.RawMessage(body.System.GetParamsJson())
				}
				plJSON.System = &SystemBodyJSON{
					EventCode:  body.System.GetEventCode(),
					ParamsJSON: raw,
				}
			}
		}
		out.Payload = plJSON
	}

	return out
}

func ToFriendRequestJSON(r *relationv1.FriendRequestItem) *FriendRequestJSON {
	if r == nil {
		return nil
	}
	return &FriendRequestJSON{
		RequestID:  strconv.FormatUint(r.GetRequestId(), 10),
		FromUserID: strconv.FormatUint(r.GetFromUserId(), 10),
		ToUserID:   strconv.FormatUint(r.GetToUserId(), 10),
		Message:    r.GetMessage(),
		Status:     r.GetStatus(),
		CreatedAt:  r.GetCreatedAt(),
	}
}

func ToFriendItemJSON(f *relationv1.FriendItem) *FriendItemJSON {
	if f == nil {
		return nil
	}
	return &FriendItemJSON{
		UserID:    strconv.FormatUint(f.GetUserId(), 10),
		Remark:    f.GetRemark(),
		IsBlocked: f.GetIsBlocked(),
		UpdatedAt: f.GetUpdatedAt(),
	}
}

func ToGroupInfoJSON(g *groupv1.GroupInfo) *GroupInfoJSON {
	if g == nil {
		return nil
	}
	return &GroupInfoJSON{
		GroupID:     strconv.FormatUint(g.GetGroupId(), 10),
		Name:        g.GetName(),
		Avatar:      g.GetAvatar(),
		OwnerID:     strconv.FormatUint(g.GetOwnerId(), 10),
		MemberCount: g.GetMemberCount(),
		MaxMembers:  g.GetMaxMembers(),
		FanoutMode:  int32(g.GetFanoutMode()),
		MuteAll:     g.GetMuteAll(),
		Status:      g.GetStatus(),
	}
}

func ToGroupMemberJSON(m *groupv1.GroupMemberInfo) *GroupMemberJSON {
	if m == nil {
		return nil
	}
	return &GroupMemberJSON{
		UserID:       strconv.FormatUint(m.GetUserId(), 10),
		Role:         int32(m.GetRole()),
		MutedUntilMs: m.GetMutedUntilMs(),
		JoinedAtMs:   m.GetJoinedAtMs(),
	}
}
