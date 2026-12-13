package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	conversationv1 "github.com/hxf/im-ddd/api/gen/go/conversation/v1"
	groupv1 "github.com/hxf/im-ddd/api/gen/go/group/v1"
	identityv1 "github.com/hxf/im-ddd/api/gen/go/identity/v1"
	mediav1 "github.com/hxf/im-ddd/api/gen/go/media/v1"
	messagev1 "github.com/hxf/im-ddd/api/gen/go/message/v1"
	relationv1 "github.com/hxf/im-ddd/api/gen/go/relation/v1"
	searchv1 "github.com/hxf/im-ddd/api/gen/go/search/v1"
	"github.com/hxf/im-ddd/pkg/auth/jwt"
	"github.com/hxf/im-ddd/services/api-gateway/internal/discovery"
)

const (
	// Snowflake IDs exceeding IEEE 754 JS Number.MAX_SAFE_INTEGER (9007199254740991)
	bigUserID1    uint64 = 7283910421889024001
	bigUserID2    uint64 = 7283910421889024002
	bigUserID3    uint64 = 7283910421889024003
	bigMsgID      uint64 = 7283910421889099999
	bigRequestID  uint64 = 7283910421889055555
	bigGroupID    uint64 = 7283910421889088888
)

type fakeAuth struct {
	verifier *jwt.Verifier
}

func (f *fakeAuth) VerifyAccessToken(_ context.Context, token string) (*jwt.Claims, error) {
	return f.verifier.Verify(token)
}

type fakeIdentity struct {
	identityv1.IdentityServiceClient
	lastBatchIDs []uint64
}

func (f *fakeIdentity) Register(_ context.Context, req *identityv1.RegisterRequest, _ ...grpc.CallOption) (*identityv1.RegisterResponse, error) {
	return &identityv1.RegisterResponse{
		Profile: &identityv1.UserProfile{UserId: bigUserID1, Username: req.Username, Nickname: req.Nickname},
	}, nil
}

func (f *fakeIdentity) Login(_ context.Context, req *identityv1.LoginRequest, _ ...grpc.CallOption) (*identityv1.LoginResponse, error) {
	return &identityv1.LoginResponse{
		Profile:         &identityv1.UserProfile{UserId: bigUserID1, Username: req.Username, Nickname: "Alice"},
		AccessToken:     "tok-access",
		RefreshToken:    "tok-refresh",
		AccessExpiresAt: 1799999999,
	}, nil
}

func (f *fakeIdentity) RefreshToken(_ context.Context, _ *identityv1.RefreshTokenRequest, _ ...grpc.CallOption) (*identityv1.RefreshTokenResponse, error) {
	return &identityv1.RefreshTokenResponse{AccessToken: "tok-new", RefreshToken: "tok-ref2", AccessExpiresAt: 1800000000}, nil
}

func (f *fakeIdentity) Logout(_ context.Context, _ *identityv1.LogoutRequest, _ ...grpc.CallOption) (*identityv1.LogoutResponse, error) {
	return &identityv1.LogoutResponse{Ok: true}, nil
}

func (f *fakeIdentity) GetUsersProfile(_ context.Context, req *identityv1.GetUsersProfileRequest, _ ...grpc.CallOption) (*identityv1.GetUsersProfileResponse, error) {
	f.lastBatchIDs = req.UserIds
	profiles := make([]*identityv1.UserProfile, 0, len(req.UserIds))
	for _, uid := range req.UserIds {
		profiles = append(profiles, &identityv1.UserProfile{UserId: uid, Username: "u", Nickname: "User"})
	}
	return &identityv1.GetUsersProfileResponse{Profiles: profiles}, nil
}

func (f *fakeIdentity) FindUserByUsername(_ context.Context, req *identityv1.FindUserByUsernameRequest, _ ...grpc.CallOption) (*identityv1.FindUserByUsernameResponse, error) {
	return &identityv1.FindUserByUsernameResponse{
		Profile: &identityv1.UserProfile{UserId: bigUserID2, Username: req.Username, Nickname: "Bob"},
	}, nil
}

type fakeConversation struct {
	conversationv1.ConversationServiceClient
	lastMarkRead       *conversationv1.MarkReadRequest
	lastUpdateSettings *conversationv1.UpdateSettingsRequest
	lastClearHistory   *conversationv1.ClearHistoryRequest
}

func (f *fakeConversation) SyncConversations(_ context.Context, _ *conversationv1.SyncConversationsRequest, _ ...grpc.CallOption) (*conversationv1.SyncConversationsResponse, error) {
	return &conversationv1.SyncConversationsResponse{
		Conversations: []*conversationv1.ConversationItem{
			{
				ConversationId: "c2c:7283910421889024001_7283910421889024002",
				ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
				FanoutMode:     commonv1.FanoutMode_FANOUT_MODE_WRITE,
				PeerId:         bigUserID2,
				ReadSeq:        5,
				MaxSeq:         7,
				UnreadCount:    2,
				LastMsgId:      bigMsgID,
				LastMsgPreview: "hello",
				LastMsgAtMs:    1700000000000,
				SyncVersion:    10,
			},
		},
		LatestVersion: 10,
		HasMore:       false,
	}, nil
}

func (f *fakeConversation) MarkRead(_ context.Context, req *conversationv1.MarkReadRequest, _ ...grpc.CallOption) (*conversationv1.MarkReadResponse, error) {
	f.lastMarkRead = req
	return &conversationv1.MarkReadResponse{ReadSeq: req.ReadSeq, UnreadCount: 0}, nil
}

func (f *fakeConversation) UpdateSettings(_ context.Context, req *conversationv1.UpdateSettingsRequest, _ ...grpc.CallOption) (*conversationv1.UpdateSettingsResponse, error) {
	f.lastUpdateSettings = req
	item := &conversationv1.ConversationItem{
		ConversationId: req.ConversationId,
		ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
		FanoutMode:     commonv1.FanoutMode_FANOUT_MODE_WRITE,
		PeerId:         bigUserID2,
		LastMsgId:      bigMsgID,
		SyncVersion:    12,
	}
	if req.IsPinned != nil {
		item.IsPinned = *req.IsPinned
	}
	if req.IsMuted != nil {
		item.IsMuted = *req.IsMuted
	}
	if req.Draft != nil {
		item.Draft = *req.Draft
	}
	return &conversationv1.UpdateSettingsResponse{Conversation: item}, nil
}

func (f *fakeConversation) ClearHistory(_ context.Context, req *conversationv1.ClearHistoryRequest, _ ...grpc.CallOption) (*conversationv1.ClearHistoryResponse, error) {
	f.lastClearHistory = req
	return &conversationv1.ClearHistoryResponse{MinVisibleSeq: 42}, nil
}

type fakeMessage struct {
	messagev1.MessageServiceClient
	lastRecall *messagev1.RecallMessageRequest
}

func (f *fakeMessage) RecallMessage(_ context.Context, req *messagev1.RecallMessageRequest, _ ...grpc.CallOption) (*messagev1.RecallMessageResponse, error) {
	f.lastRecall = req
	return &messagev1.RecallMessageResponse{Ok: true, RecalledAtMs: 1700000555000}, nil
}

func (f *fakeMessage) SyncMessagesByRange(_ context.Context, req *messagev1.SyncMessagesByRangeRequest, _ ...grpc.CallOption) (*messagev1.SyncMessagesByRangeResponse, error) {
	return &messagev1.SyncMessagesByRangeResponse{
		Messages: []*commonv1.MessageItem{
			{
				MsgId:          bigMsgID,
				ConversationId: req.ConversationId,
				ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
				Seq:            7,
				SenderId:       bigUserID1,
				ClientMsgId:    "cmsg-7",
				MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
				Payload: &commonv1.MessagePayload{
					Body: &commonv1.MessagePayload_Text{
						Text: &commonv1.TextBody{
							Content:          "hello snowflake",
							MentionedUserIds: []uint64{bigUserID2},
						},
					},
				},
				Status:       commonv1.MessageStatus_MESSAGE_STATUS_RECALLED,
				RecalledBy:   bigUserID1,
				RecalledAtMs: 1700000000500,
				CreatedAtMs:  1700000000000,
			},
		},
		HasMore: false,
	}, nil
}

func TestAPIJSON_Snowflake64BitIDsSerializedAsStrings(t *testing.T) {
	pub, priv, err := jwt.GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	signer, _ := jwt.NewSigner(priv, "im-test", time.Hour)
	verifier, _ := jwt.NewVerifier(pub, "")
	token, _ := signer.Sign(jwt.Claims{UserID: bigUserID1, DeviceID: "dev-1", Platform: "web"})

	ident := &fakeIdentity{}
	conv := &fakeConversation{}
	msg := &fakeMessage{}
	gwDir := discovery.NewGatewayDirectory()

	srv := NewServer(Dependencies{
		Identity:     ident,
		Message:      msg,
		Conversation: conv,
		Auth:         &fakeAuth{verifier: verifier},
		Gateways:     gwDir,
	})
	h := srv.Handler()

	// 1. Register -> 201 and user_id is exact string
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/auth/register", strings.NewReader(`{"username":"alice","password":"secret","nickname":"Alice"}`))
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("register status=%d body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"user_id":"7283910421889024001"`) {
		t.Fatalf("expected string user_id in register response, got: %s", rec.Body.String())
	}

	// 2. Login -> 200 with default fallback ws_endpoints when etcd empty
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", strings.NewReader(`{"username":"alice","password":"secret","device_id":"dev-1","platform":"web"}`))
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("login status=%d body=%s", rec.Code, rec.Body.String())
	}
	var loginResp LoginResp
	if err := json.Unmarshal(rec.Body.Bytes(), &loginResp); err != nil {
		t.Fatalf("unmarshal login: %v", err)
	}
	if len(loginResp.WSEndpoints) != 2 || loginResp.WSEndpoints[0].URL != "/ws-gw1" {
		t.Fatalf("unexpected fallback ws_endpoints: %+v", loginResp.WSEndpoints)
	}

	// 3. Batch users accepts string Snowflake IDs and preserves precision
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/v1/users/batch", bytes.NewBufferString(`{"user_ids":["7283910421889024001","7283910421889024002"]}`))
	req.Header.Set("Authorization", "Bearer "+token)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("batch users status=%d body=%s", rec.Code, rec.Body.String())
	}
	if len(ident.lastBatchIDs) != 2 || ident.lastBatchIDs[0] != bigUserID1 || ident.lastBatchIDs[1] != bigUserID2 {
		t.Fatalf("precision lost parsing user_ids: %+v", ident.lastBatchIDs)
	}
	if !strings.Contains(rec.Body.String(), `"user_id":"7283910421889024002"`) {
		t.Fatalf("expected string user_id in batch response, got: %s", rec.Body.String())
	}

	// 4. Conversations sync -> peer_id and last_msg_id must be JSON strings
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/v1/conversations/sync?since_ver=0&limit=50", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("sync conversations status=%d body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, `"peer_id":"7283910421889024002"`) || !strings.Contains(body, `"last_msg_id":"7283910421889099999"`) {
		t.Fatalf("expected peer_id and last_msg_id as JSON strings, got: %s", body)
	}

	// 5. MarkRead with colon in conv_id path param
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/v1/conversations/c2c:7283910421889024001_7283910421889024002/read", strings.NewReader(`{"read_seq":7,"device_id":"dev-1"}`))
	req.Header.Set("Authorization", "Bearer "+token)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("mark read status=%d body=%s", rec.Code, rec.Body.String())
	}
	if conv.lastMarkRead == nil || conv.lastMarkRead.ConversationId != "c2c:7283910421889024001_7283910421889024002" || conv.lastMarkRead.ReadSeq != 7 {
		t.Fatalf("unexpected MarkRead RPC args: %+v", conv.lastMarkRead)
	}

	// 6. Sync messages -> msg_id, sender_id, recalled_by, mentioned_user_ids must all be JSON strings
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/v1/conversations/c2c:7283910421889024001_7283910421889024002/messages?from_seq=1&to_seq=0&limit=50", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("sync messages status=%d body=%s", rec.Code, rec.Body.String())
	}
	msgBody := rec.Body.String()
	for _, expected := range []string{
		`"msg_id":"7283910421889099999"`,
		`"sender_id":"7283910421889024001"`,
		`"recalled_by":"7283910421889024001"`,
		`"mentioned_user_ids":["7283910421889024002"]`,
		`"text":"hello snowflake"`,
	} {
		if !strings.Contains(msgBody, expected) {
			t.Fatalf("expected %s in messages JSON, got: %s", expected, msgBody)
		}
	}

	// 7. Unauthorized protected endpoint -> 401
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/v1/users/me", nil)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", rec.Code)
	}

	// 8. CORS preflight -> 204
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodOptions, "/api/v1/auth/login", nil)
	req.Header.Set("Origin", "http://localhost:5173")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent || rec.Header().Get("Access-Control-Allow-Origin") != "http://localhost:5173" {
		t.Fatalf("unexpected CORS preflight status=%d headers=%v", rec.Code, rec.Header())
	}

	// 9. Healthz, Refresh, Logout, UsersMe, UserLookup, Gateways
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("healthz status=%d", rec.Code)
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/auth/refresh", strings.NewReader(`{"refresh_token":"r1","device_id":"dev-1","platform":"web"}`)))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"access_token":"tok-new"`) {
		t.Fatalf("refresh status=%d body=%s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/v1/auth/logout", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"ok":true`) {
		t.Fatalf("logout status=%d body=%s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/v1/users/me", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"user_id":"7283910421889024001"`) {
		t.Fatalf("users/me status=%d body=%s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/v1/users/lookup?username=bob", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"user_id":"7283910421889024002"`) {
		t.Fatalf("users/lookup status=%d body=%s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/gateways", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"gateways":[]`) {
		t.Fatalf("gateways status=%d body=%s", rec.Code, rec.Body.String())
	}
}

type fakeRelation struct {
	relationv1.RelationServiceClient
	lastSendReq   *relationv1.SendFriendRequestRequest
	lastDecideReq *relationv1.DecideFriendRequestRequest
	lastRemoveReq *relationv1.RemoveFriendRequest
	lastBlockReq  *relationv1.BlockUserRequest
	lastUnblock   *relationv1.UnblockUserRequest
}

func (f *fakeRelation) SendFriendRequest(_ context.Context, req *relationv1.SendFriendRequestRequest, _ ...grpc.CallOption) (*relationv1.SendFriendRequestResponse, error) {
	f.lastSendReq = req
	return &relationv1.SendFriendRequestResponse{
		Request: &relationv1.FriendRequestItem{
			RequestId:  bigRequestID,
			FromUserId: req.FromUserId,
			ToUserId:   req.ToUserId,
			Message:    req.Message,
			Status:     "PENDING",
			CreatedAt:  1700000010000,
		},
	}, nil
}

func (f *fakeRelation) DecideFriendRequest(_ context.Context, req *relationv1.DecideFriendRequestRequest, _ ...grpc.CallOption) (*relationv1.DecideFriendRequestResponse, error) {
	f.lastDecideReq = req
	st := "REJECTED"
	if req.Accept {
		st = "ACCEPTED"
	}
	return &relationv1.DecideFriendRequestResponse{
		Request: &relationv1.FriendRequestItem{
			RequestId:  req.RequestId,
			FromUserId: bigUserID2,
			ToUserId:   req.OperatorId,
			Status:     st,
			CreatedAt:  1700000010000,
		},
	}, nil
}

func (f *fakeRelation) ListFriendRequests(_ context.Context, _ *relationv1.ListFriendRequestsRequest, _ ...grpc.CallOption) (*relationv1.ListFriendRequestsResponse, error) {
	return &relationv1.ListFriendRequestsResponse{
		Requests: []*relationv1.FriendRequestItem{
			{RequestId: bigRequestID, FromUserId: bigUserID2, ToUserId: bigUserID1, Message: "hi", Status: "PENDING", CreatedAt: 1700000010000},
		},
	}, nil
}

func (f *fakeRelation) ListFriends(_ context.Context, _ *relationv1.ListFriendsRequest, _ ...grpc.CallOption) (*relationv1.ListFriendsResponse, error) {
	return &relationv1.ListFriendsResponse{
		Friends: []*relationv1.FriendItem{
			{UserId: bigUserID2, Remark: "Bob", IsBlocked: false, UpdatedAt: 1700000020000},
		},
	}, nil
}

func (f *fakeRelation) RemoveFriend(_ context.Context, req *relationv1.RemoveFriendRequest, _ ...grpc.CallOption) (*relationv1.RemoveFriendResponse, error) {
	f.lastRemoveReq = req
	return &relationv1.RemoveFriendResponse{Ok: true}, nil
}

func (f *fakeRelation) BlockUser(_ context.Context, req *relationv1.BlockUserRequest, _ ...grpc.CallOption) (*relationv1.BlockUserResponse, error) {
	f.lastBlockReq = req
	return &relationv1.BlockUserResponse{Ok: true}, nil
}

func (f *fakeRelation) UnblockUser(_ context.Context, req *relationv1.UnblockUserRequest, _ ...grpc.CallOption) (*relationv1.UnblockUserResponse, error) {
	f.lastUnblock = req
	return &relationv1.UnblockUserResponse{Ok: true}, nil
}

type fakeGroup struct {
	groupv1.GroupServiceClient
	lastCreate   *groupv1.CreateGroupRequest
	lastInvite   *groupv1.InviteMembersRequest
	lastKick     *groupv1.KickMemberRequest
	lastLeave    *groupv1.LeaveGroupRequest
	lastMute     *groupv1.MuteMemberRequest
	lastMuteAll  *groupv1.SetMuteAllRequest
	lastTransfer *groupv1.TransferOwnerRequest
}

func (f *fakeGroup) sampleGroup() *groupv1.GroupInfo {
	return &groupv1.GroupInfo{
		GroupId:     bigGroupID,
		Name:        "Core Devs",
		Avatar:      "https://example.com/g.png",
		OwnerId:     bigUserID1,
		MemberCount: 3,
		MaxMembers:  1000,
		FanoutMode:  commonv1.FanoutMode_FANOUT_MODE_WRITE,
		MuteAll:     false,
		Status:      "ACTIVE",
	}
}

func (f *fakeGroup) CreateGroup(_ context.Context, req *groupv1.CreateGroupRequest, _ ...grpc.CallOption) (*groupv1.CreateGroupResponse, error) {
	f.lastCreate = req
	return &groupv1.CreateGroupResponse{Group: f.sampleGroup()}, nil
}

func (f *fakeGroup) ListUserGroups(_ context.Context, _ *groupv1.ListUserGroupsRequest, _ ...grpc.CallOption) (*groupv1.ListUserGroupsResponse, error) {
	return &groupv1.ListUserGroupsResponse{Groups: []*groupv1.GroupInfo{f.sampleGroup()}}, nil
}

func (f *fakeGroup) GetGroup(_ context.Context, _ *groupv1.GetGroupRequest, _ ...grpc.CallOption) (*groupv1.GetGroupResponse, error) {
	return &groupv1.GetGroupResponse{Group: f.sampleGroup()}, nil
}

func (f *fakeGroup) ListGroupMembers(_ context.Context, _ *groupv1.ListGroupMembersRequest, _ ...grpc.CallOption) (*groupv1.ListGroupMembersResponse, error) {
	return &groupv1.ListGroupMembersResponse{
		Members: []*groupv1.GroupMemberInfo{
			{UserId: bigUserID1, Role: commonv1.GroupRole_GROUP_ROLE_OWNER, JoinedAtMs: 1700000010000},
			{UserId: bigUserID2, Role: commonv1.GroupRole_GROUP_ROLE_MEMBER, MutedUntilMs: 1700000099000, JoinedAtMs: 1700000011000},
		},
	}, nil
}

func (f *fakeGroup) InviteMembers(_ context.Context, req *groupv1.InviteMembersRequest, _ ...grpc.CallOption) (*groupv1.InviteMembersResponse, error) {
	f.lastInvite = req
	return &groupv1.InviteMembersResponse{Group: f.sampleGroup()}, nil
}

func (f *fakeGroup) KickMember(_ context.Context, req *groupv1.KickMemberRequest, _ ...grpc.CallOption) (*groupv1.KickMemberResponse, error) {
	f.lastKick = req
	return &groupv1.KickMemberResponse{Ok: true}, nil
}

func (f *fakeGroup) LeaveGroup(_ context.Context, req *groupv1.LeaveGroupRequest, _ ...grpc.CallOption) (*groupv1.LeaveGroupResponse, error) {
	f.lastLeave = req
	return &groupv1.LeaveGroupResponse{Ok: true}, nil
}

func (f *fakeGroup) MuteMember(_ context.Context, req *groupv1.MuteMemberRequest, _ ...grpc.CallOption) (*groupv1.MuteMemberResponse, error) {
	f.lastMute = req
	return &groupv1.MuteMemberResponse{Ok: true}, nil
}

func (f *fakeGroup) SetMuteAll(_ context.Context, req *groupv1.SetMuteAllRequest, _ ...grpc.CallOption) (*groupv1.SetMuteAllResponse, error) {
	f.lastMuteAll = req
	return &groupv1.SetMuteAllResponse{Ok: true}, nil
}

func (f *fakeGroup) TransferOwner(_ context.Context, req *groupv1.TransferOwnerRequest, _ ...grpc.CallOption) (*groupv1.TransferOwnerResponse, error) {
	f.lastTransfer = req
	return &groupv1.TransferOwnerResponse{Ok: true}, nil
}

func TestAPI_FriendsBlocksAndGroups_64BitStringDTOsAndRoutes(t *testing.T) {
	pub, priv, err := jwt.GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	signer, _ := jwt.NewSigner(priv, "im-test", time.Hour)
	verifier, _ := jwt.NewVerifier(pub, "")
	token, _ := signer.Sign(jwt.Claims{UserID: bigUserID1, DeviceID: "dev-1", Platform: "web"})

	rel := &fakeRelation{}
	grp := &fakeGroup{}
	srv := NewServer(Dependencies{
		Identity:     &fakeIdentity{},
		Message:      &fakeMessage{},
		Conversation: &fakeConversation{},
		Relation:     rel,
		Group:        grp,
		Auth:         &fakeAuth{verifier: verifier},
		Gateways:     discovery.NewGatewayDirectory(),
	})
	h := srv.Handler()

	doReq := func(method, path, body string, authed bool) *httptest.ResponseRecorder {
		t.Helper()
		var reader *strings.Reader
		if body != "" {
			reader = strings.NewReader(body)
		} else {
			reader = strings.NewReader("")
		}
		req := httptest.NewRequest(method, path, reader)
		if authed {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// Unauthenticated check on new routes
	if rec := doReq(http.MethodGet, "/api/v1/friends", "", false); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on /api/v1/friends without token, got %d", rec.Code)
	}
	if rec := doReq(http.MethodGet, "/api/v1/groups", "", false); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on /api/v1/groups without token, got %d", rec.Code)
	}

	// --- Friends & Blocks ---
	rec := doReq(http.MethodPost, "/api/v1/friends/requests", `{"to_user_id":"7283910421889024002","message":"hello"}`, true)
	if rec.Code != http.StatusCreated {
		t.Fatalf("send friend request status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rel.lastSendReq == nil || rel.lastSendReq.FromUserId != bigUserID1 || rel.lastSendReq.ToUserId != bigUserID2 {
		t.Fatalf("unexpected SendFriendRequest RPC args: %+v", rel.lastSendReq)
	}
	for _, want := range []string{
		`"request_id":"7283910421889055555"`,
		`"from_user_id":"7283910421889024001"`,
		`"to_user_id":"7283910421889024002"`,
	} {
		if !strings.Contains(rec.Body.String(), want) {
			t.Fatalf("expected %s in response: %s", want, rec.Body.String())
		}
	}

	rec = doReq(http.MethodPost, "/api/v1/friends/requests/7283910421889055555/decide", `{"accept":true}`, true)
	if rec.Code != http.StatusOK || rel.lastDecideReq == nil || rel.lastDecideReq.RequestId != bigRequestID || !rel.lastDecideReq.Accept {
		t.Fatalf("decide friend request failed: status=%d body=%s rpc=%+v", rec.Code, rec.Body.String(), rel.lastDecideReq)
	}
	if !strings.Contains(rec.Body.String(), `"request_id":"7283910421889055555"`) || !strings.Contains(rec.Body.String(), `"status":"ACCEPTED"`) {
		t.Fatalf("unexpected decide response: %s", rec.Body.String())
	}

	rec = doReq(http.MethodGet, "/api/v1/friends/requests", "", true)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"request_id":"7283910421889055555"`) {
		t.Fatalf("list friend requests failed: status=%d body=%s", rec.Code, rec.Body.String())
	}

	rec = doReq(http.MethodGet, "/api/v1/friends", "", true)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"user_id":"7283910421889024002"`) {
		t.Fatalf("list friends failed: status=%d body=%s", rec.Code, rec.Body.String())
	}

	rec = doReq(http.MethodDelete, "/api/v1/friends/7283910421889024002", "", true)
	if rec.Code != http.StatusOK || rel.lastRemoveReq == nil || rel.lastRemoveReq.PeerId != bigUserID2 || !strings.Contains(rec.Body.String(), `"ok":true`) {
		t.Fatalf("remove friend failed: status=%d body=%s", rec.Code, rec.Body.String())
	}

	rec = doReq(http.MethodPost, "/api/v1/blocks/7283910421889024002", "", true)
	if rec.Code != http.StatusOK || rel.lastBlockReq == nil || rel.lastBlockReq.PeerId != bigUserID2 || !strings.Contains(rec.Body.String(), `"ok":true`) {
		t.Fatalf("block user failed: status=%d body=%s", rec.Code, rec.Body.String())
	}

	rec = doReq(http.MethodDelete, "/api/v1/blocks/7283910421889024002", "", true)
	if rec.Code != http.StatusOK || rel.lastUnblock == nil || rel.lastUnblock.PeerId != bigUserID2 || !strings.Contains(rec.Body.String(), `"ok":true`) {
		t.Fatalf("unblock user failed: status=%d body=%s", rec.Code, rec.Body.String())
	}

	// --- Groups ---
	rec = doReq(http.MethodPost, "/api/v1/groups", `{"name":"Core Devs","avatar":"https://example.com/g.png","member_ids":["7283910421889024002","7283910421889024003"]}`, true)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create group status=%d body=%s", rec.Code, rec.Body.String())
	}
	if grp.lastCreate == nil || len(grp.lastCreate.MemberIds) != 2 || grp.lastCreate.MemberIds[0] != bigUserID2 || grp.lastCreate.MemberIds[1] != bigUserID3 {
		t.Fatalf("precision lost or mismatch on CreateGroup member_ids: %+v", grp.lastCreate)
	}
	for _, want := range []string{
		`"group_id":"7283910421889088888"`,
		`"owner_id":"7283910421889024001"`,
	} {
		if !strings.Contains(rec.Body.String(), want) {
			t.Fatalf("expected %s in create group response: %s", want, rec.Body.String())
		}
	}

	rec = doReq(http.MethodGet, "/api/v1/groups", "", true)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"group_id":"7283910421889088888"`) {
		t.Fatalf("list groups failed: status=%d body=%s", rec.Code, rec.Body.String())
	}

	rec = doReq(http.MethodGet, "/api/v1/groups/7283910421889088888", "", true)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"owner_id":"7283910421889024001"`) {
		t.Fatalf("get group failed: status=%d body=%s", rec.Code, rec.Body.String())
	}

	rec = doReq(http.MethodGet, "/api/v1/groups/7283910421889088888/members", "", true)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"user_id":"7283910421889024002"`) {
		t.Fatalf("list group members failed: status=%d body=%s", rec.Code, rec.Body.String())
	}

	rec = doReq(http.MethodPost, "/api/v1/groups/7283910421889088888/members", `{"member_ids":["7283910421889024003"]}`, true)
	if rec.Code != http.StatusOK || grp.lastInvite == nil || grp.lastInvite.GroupId != bigGroupID || len(grp.lastInvite.MemberIds) != 1 || grp.lastInvite.MemberIds[0] != bigUserID3 {
		t.Fatalf("invite members failed: status=%d body=%s rpc=%+v", rec.Code, rec.Body.String(), grp.lastInvite)
	}

	rec = doReq(http.MethodDelete, "/api/v1/groups/7283910421889088888/members/7283910421889024003", "", true)
	if rec.Code != http.StatusOK || grp.lastKick == nil || grp.lastKick.GroupId != bigGroupID || grp.lastKick.TargetUserId != bigUserID3 {
		t.Fatalf("kick member failed: status=%d body=%s rpc=%+v", rec.Code, rec.Body.String(), grp.lastKick)
	}

	rec = doReq(http.MethodPost, "/api/v1/groups/7283910421889088888/leave", "", true)
	if rec.Code != http.StatusOK || grp.lastLeave == nil || grp.lastLeave.GroupId != bigGroupID || grp.lastLeave.UserId != bigUserID1 {
		t.Fatalf("leave group failed: status=%d body=%s rpc=%+v", rec.Code, rec.Body.String(), grp.lastLeave)
	}

	rec = doReq(http.MethodPost, "/api/v1/groups/7283910421889088888/mute-member", `{"target_user_id":"7283910421889024002","muted_until_ms":1700000999000}`, true)
	if rec.Code != http.StatusOK || grp.lastMute == nil || grp.lastMute.TargetUserId != bigUserID2 || grp.lastMute.MutedUntilMs != 1700000999000 {
		t.Fatalf("mute member failed: status=%d body=%s rpc=%+v", rec.Code, rec.Body.String(), grp.lastMute)
	}

	rec = doReq(http.MethodPatch, "/api/v1/groups/7283910421889088888/mute-all", `{"mute_all":true}`, true)
	if rec.Code != http.StatusOK || grp.lastMuteAll == nil || !grp.lastMuteAll.MuteAll {
		t.Fatalf("mute all failed: status=%d body=%s rpc=%+v", rec.Code, rec.Body.String(), grp.lastMuteAll)
	}

	rec = doReq(http.MethodPost, "/api/v1/groups/7283910421889088888/transfer-owner", `{"new_owner_id":"7283910421889024002"}`, true)
	if rec.Code != http.StatusOK || grp.lastTransfer == nil || grp.lastTransfer.NewOwnerId != bigUserID2 || grp.lastTransfer.OwnerId != bigUserID1 {
		t.Fatalf("transfer owner failed: status=%d body=%s rpc=%+v", rec.Code, rec.Body.String(), grp.lastTransfer)
	}
}

type fakeMedia struct {
	mediav1.MediaServiceClient
	lastPresign  *mediav1.CreatePresignedUploadRequest
	lastComplete *mediav1.CompleteUploadRequest
	lastDownload *mediav1.GetDownloadURLRequest
}

func (f *fakeMedia) CreatePresignedUpload(_ context.Context, req *mediav1.CreatePresignedUploadRequest, _ ...grpc.CallOption) (*mediav1.CreatePresignedUploadResponse, error) {
	f.lastPresign = req
	return &mediav1.CreatePresignedUploadResponse{
		MediaId:     "med_01abc",
		InstantHit:  false,
		UploadUrl:   "https://minio.local/im-media/med_01abc?sig=xyz",
		ExpiresAtMs: 1700000600000,
	}, nil
}

func (f *fakeMedia) CompleteUpload(_ context.Context, req *mediav1.CompleteUploadRequest, _ ...grpc.CallOption) (*mediav1.CompleteUploadResponse, error) {
	f.lastComplete = req
	return &mediav1.CompleteUploadResponse{Ok: true}, nil
}

func (f *fakeMedia) GetDownloadURL(_ context.Context, req *mediav1.GetDownloadURLRequest, _ ...grpc.CallOption) (*mediav1.GetDownloadURLResponse, error) {
	f.lastDownload = req
	return &mediav1.GetDownloadURLResponse{
		DownloadUrl: "https://minio.local/im-media/" + req.MediaId + "?dl=1",
		ExpiresAtMs: 1700000700000,
	}, nil
}

type fakeSearch struct {
	searchv1.SearchServiceClient
	lastReq *searchv1.SearchMessagesRequest
}

func (f *fakeSearch) SearchMessages(_ context.Context, req *searchv1.SearchMessagesRequest, _ ...grpc.CallOption) (*searchv1.SearchMessagesResponse, error) {
	f.lastReq = req
	return &searchv1.SearchMessagesResponse{
		Hits: []*searchv1.SearchHit{
			{
				Message: &commonv1.MessageItem{
					MsgId:          bigMsgID,
					ConversationId: "c2c:7283910421889024001_7283910421889024002",
					ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
					Seq:            19,
					SenderId:       bigUserID1,
					ClientMsgId:    "cmsg-19",
					MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
					Payload: &commonv1.MessagePayload{
						Body: &commonv1.MessagePayload_Text{
							Text: &commonv1.TextBody{Content: "hello search engine"},
						},
					},
					Status:      commonv1.MessageStatus_MESSAGE_STATUS_NORMAL,
					CreatedAtMs: 1700000800000,
				},
				Highlight: "<em>hello</em> search engine",
			},
		},
		NextCursor: "cursor-page-2",
	}, nil
}

func TestAPI_M3Routes_RecallMediaSearchConversationSettingsAndClear(t *testing.T) {
	pub, priv, err := jwt.GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	signer, _ := jwt.NewSigner(priv, "im-test", time.Hour)
	verifier, _ := jwt.NewVerifier(pub, "")
	token, _ := signer.Sign(jwt.Claims{UserID: bigUserID1, DeviceID: "dev-1", Platform: "web"})

	msg := &fakeMessage{}
	conv := &fakeConversation{}
	media := &fakeMedia{}
	search := &fakeSearch{}
	srv := NewServer(Dependencies{
		Identity:     &fakeIdentity{},
		Message:      msg,
		Conversation: conv,
		Media:        media,
		Search:       search,
		Auth:         &fakeAuth{verifier: verifier},
		Gateways:     discovery.NewGatewayDirectory(),
	})
	h := srv.Handler()

	doReq := func(method, path, body string, authed bool) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if authed {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// Verify all 7 new M3 routes require JWT authentication (401 without token)
	unauthChecks := []struct{ method, path string }{
		{http.MethodPost, "/api/v1/messages/7283910421889099999/recall"},
		{http.MethodPost, "/api/v1/media/presign"},
		{http.MethodPost, "/api/v1/media/med_01abc/complete"},
		{http.MethodGet, "/api/v1/media/med_01abc/url"},
		{http.MethodGet, "/api/v1/search/messages?q=hello"},
		{http.MethodPatch, "/api/v1/conversations/c2c:7283910421889024001_7283910421889024002/settings"},
		{http.MethodPost, "/api/v1/conversations/c2c:7283910421889024001_7283910421889024002/clear"},
	}
	for _, tc := range unauthChecks {
		if rec := doReq(tc.method, tc.path, "", false); rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 on %s %s without token, got %d", tc.method, tc.path, rec.Code)
		}
	}

	// 1. POST /api/v1/messages/{msg_id}/recall
	rec := doReq(http.MethodPost, "/api/v1/messages/7283910421889099999/recall", "", true)
	if rec.Code != http.StatusOK {
		t.Fatalf("recall status=%d body=%s", rec.Code, rec.Body.String())
	}
	if msg.lastRecall == nil || msg.lastRecall.OperatorId != bigUserID1 || msg.lastRecall.MsgId != bigMsgID {
		t.Fatalf("unexpected RecallMessage RPC args: %+v", msg.lastRecall)
	}
	var recallResp RecallMessageResp
	if err := json.Unmarshal(rec.Body.Bytes(), &recallResp); err != nil || !recallResp.OK || recallResp.RecalledAtMs != 1700000555000 {
		t.Fatalf("unexpected recall response: %s err=%v", rec.Body.String(), err)
	}

	// 2. POST /api/v1/media/presign
	rec = doReq(http.MethodPost, "/api/v1/media/presign", `{"kind":"image","file_name":"pic.png","mime_type":"image/png","size_bytes":2048,"sha256":"deadbeef"}`, true)
	if rec.Code != http.StatusOK {
		t.Fatalf("media presign status=%d body=%s", rec.Code, rec.Body.String())
	}
	if media.lastPresign == nil || media.lastPresign.UploaderId != bigUserID1 || media.lastPresign.Kind != "image" || media.lastPresign.SizeBytes != 2048 || media.lastPresign.Sha256 != "deadbeef" {
		t.Fatalf("unexpected CreatePresignedUpload RPC args: %+v", media.lastPresign)
	}
	var presignResp PresignMediaResp
	if err := json.Unmarshal(rec.Body.Bytes(), &presignResp); err != nil || presignResp.MediaID != "med_01abc" || presignResp.InstantHit || presignResp.UploadURL == "" || presignResp.ExpiresAtMs != 1700000600000 {
		t.Fatalf("unexpected presign response: %s err=%v", rec.Body.String(), err)
	}

	// 3. POST /api/v1/media/{media_id}/complete (with meta_json and with empty body)
	rec = doReq(http.MethodPost, "/api/v1/media/med_01abc/complete", `{"meta_json":{"width":800,"height":600}}`, true)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"ok":true`) {
		t.Fatalf("media complete status=%d body=%s", rec.Code, rec.Body.String())
	}
	if media.lastComplete == nil || media.lastComplete.UploaderId != bigUserID1 || media.lastComplete.MediaId != "med_01abc" || string(media.lastComplete.MetaJson) != `{"width":800,"height":600}` {
		t.Fatalf("unexpected CompleteUpload RPC args: %+v meta=%q", media.lastComplete, string(media.lastComplete.MetaJson))
	}
	rec = doReq(http.MethodPost, "/api/v1/media/med_01abc/complete", "", true)
	if rec.Code != http.StatusOK || len(media.lastComplete.MetaJson) != 0 {
		t.Fatalf("media complete empty body failed: status=%d meta=%q", rec.Code, string(media.lastComplete.MetaJson))
	}

	// 4. GET /api/v1/media/{media_id}/url
	rec = doReq(http.MethodGet, "/api/v1/media/med_01abc/url", "", true)
	if rec.Code != http.StatusOK {
		t.Fatalf("media url status=%d body=%s", rec.Code, rec.Body.String())
	}
	if media.lastDownload == nil || media.lastDownload.UserId != bigUserID1 || media.lastDownload.MediaId != "med_01abc" {
		t.Fatalf("unexpected GetDownloadURL RPC args: %+v", media.lastDownload)
	}
	var dlResp MediaDownloadURLResp
	if err := json.Unmarshal(rec.Body.Bytes(), &dlResp); err != nil || !strings.Contains(dlResp.DownloadURL, "med_01abc") || dlResp.ExpiresAtMs != 1700000700000 {
		t.Fatalf("unexpected media url response: %s err=%v", rec.Body.String(), err)
	}

	// 5. GET /api/v1/search/messages
	convID := "c2c:7283910421889024001_7283910421889024002"
	rec = doReq(http.MethodGet, "/api/v1/search/messages?q=hello&conv_id="+convID+"&limit=15&cursor=cur-1", "", true)
	if rec.Code != http.StatusOK {
		t.Fatalf("search messages status=%d body=%s", rec.Code, rec.Body.String())
	}
	if search.lastReq == nil || search.lastReq.UserId != bigUserID1 || search.lastReq.Query != "hello" || search.lastReq.ConversationId != convID || search.lastReq.Limit != 15 || search.lastReq.Cursor != "cur-1" {
		t.Fatalf("unexpected SearchMessages RPC args: %+v", search.lastReq)
	}
	searchBody := rec.Body.String()
	for _, want := range []string{
		`"msg_id":"7283910421889099999"`,
		`"sender_id":"7283910421889024001"`,
		`"highlight":"\u003cem\u003ehello\u003c/em\u003e search engine"`,
		`"next_cursor":"cursor-page-2"`,
	} {
		if !strings.Contains(searchBody, want) {
			t.Fatalf("expected %s in search response: %s", want, searchBody)
		}
	}

	// 6. PATCH /api/v1/conversations/{conv_id}/settings (partial optional fields)
	rec = doReq(http.MethodPatch, "/api/v1/conversations/"+convID+"/settings", `{"is_pinned":true,"draft":"typing..."}`, true)
	if rec.Code != http.StatusOK {
		t.Fatalf("update settings status=%d body=%s", rec.Code, rec.Body.String())
	}
	if conv.lastUpdateSettings == nil || conv.lastUpdateSettings.UserId != bigUserID1 || conv.lastUpdateSettings.ConversationId != convID {
		t.Fatalf("unexpected UpdateSettings RPC args: %+v", conv.lastUpdateSettings)
	}
	if conv.lastUpdateSettings.IsPinned == nil || !*conv.lastUpdateSettings.IsPinned || conv.lastUpdateSettings.IsMuted != nil || conv.lastUpdateSettings.Draft == nil || *conv.lastUpdateSettings.Draft != "typing..." {
		t.Fatalf("unexpected optional fields on UpdateSettings: %+v", conv.lastUpdateSettings)
	}
	settingsBody := rec.Body.String()
	for _, want := range []string{
		`"peer_id":"7283910421889024002"`,
		`"last_msg_id":"7283910421889099999"`,
		`"is_pinned":true`,
		`"draft":"typing..."`,
	} {
		if !strings.Contains(settingsBody, want) {
			t.Fatalf("expected %s in settings response: %s", want, settingsBody)
		}
	}

	// 7. POST /api/v1/conversations/{conv_id}/clear
	rec = doReq(http.MethodPost, "/api/v1/conversations/"+convID+"/clear", "", true)
	if rec.Code != http.StatusOK {
		t.Fatalf("clear history status=%d body=%s", rec.Code, rec.Body.String())
	}
	if conv.lastClearHistory == nil || conv.lastClearHistory.UserId != bigUserID1 || conv.lastClearHistory.ConversationId != convID {
		t.Fatalf("unexpected ClearHistory RPC args: %+v", conv.lastClearHistory)
	}
	var clearResp ClearHistoryResp
	if err := json.Unmarshal(rec.Body.Bytes(), &clearResp); err != nil || clearResp.MinVisibleSeq != 42 {
		t.Fatalf("unexpected clear history response: %s err=%v", rec.Body.String(), err)
	}
}

func TestLoginRoundRobinGatewayAllocation(t *testing.T) {
	ident := &fakeIdentity{}
	gwDir := discovery.NewGatewayDirectory()
	s := NewServer(Dependencies{
		Identity: ident,
		Gateways: gwDir,
	})
	h := s.Handler()

	var firstIDs []string
	for i := 0; i < 3; i++ {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", strings.NewReader(`{"username":"alice","password":"secret","device_id":"dev-rr","platform":"web"}`))
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("login #%d status=%d body=%s", i, rec.Code, rec.Body.String())
		}
		var resp LoginResp
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("unmarshal login #%d: %v", i, err)
		}
		if len(resp.WSEndpoints) != 2 {
			t.Fatalf("expected 2 endpoints on login #%d, got %+v", i, resp.WSEndpoints)
		}
		firstIDs = append(firstIDs, resp.WSEndpoints[0].ID)
	}

	want := []string{"gw-1", "gw-2", "gw-1"}
	for i := range want {
		if firstIDs[i] != want[i] {
			t.Fatalf("expected round-robin primary order %v, got %v", want, firstIDs)
		}
	}
}
