//go:build e2e

package e2e

import (
	"fmt"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
)

func (c *wsClient) waitError(timeout time.Duration) *gatewayv1.ErrorPayload {
	c.t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case f := <-c.inbox:
			if f.Command == gatewayv1.Command_COMMAND_ERROR {
				var ep gatewayv1.ErrorPayload
				_ = proto.Unmarshal(f.Payload, &ep)
				return &ep
			}
		case <-deadline:
			c.t.Fatalf("timed out waiting for COMMAND_ERROR on gateway %s", c.gatewayID)
		}
	}
}

func TestM2_RelationBlockingAndHybridGroupFanout(t *testing.T) {
	// Register 4 users to verify:
	// 1. Friend request -> SystemNotify -> Accept -> Friends list
	// 2. Block -> immediate 403 interception on single chat -> Unblock -> chat resumes
	// 3. Create 3-member group (WriteFanout when GROUP_READ_FANOUT_THRESHOLD=3) -> broadcast PushMsg + MuteMember 403
	// 4. Invite 4th member -> triggers ReadFanout -> group message delivers lightweight SyncNotify + dynamic unread via group_timeline_meta
	u1 := registerAndLogin(t, "m2_u1", "dev-u1")
	u2 := registerAndLogin(t, "m2_u2", "dev-u2")
	u3 := registerAndLogin(t, "m2_u3", "dev-u3")
	u4 := registerAndLogin(t, "m2_u4", "dev-u4")

	ws1 := dialAndAuth(t, gw1URL(), u1)
	defer ws1.close()
	ws2 := dialAndAuth(t, gw2URL(), u2)
	defer ws2.close()
	ws3 := dialAndAuth(t, gw1URL(), u3)
	defer ws3.close()
	ws4 := dialAndAuth(t, gw2URL(), u4)
	defer ws4.close()

	// --- Part 1: Friend Request + SystemNotify + Accept ---
	var reqResp struct {
		Request struct {
			RequestID string `json:"request_id"`
			Status    string `json:"status"`
		} `json:"request"`
	}
	httpJSON(t, http.MethodPost, "/api/v1/friends/requests", u1.AccessToken, map[string]any{
		"to_user_id": u2.UserIDStr,
		"message":    "Hi, let's connect!",
	}, &reqResp)
	if reqResp.Request.RequestID == "" || reqResp.Request.Status != "PENDING" {
		t.Fatalf("unexpected friend request: %+v", reqResp)
	}

	// u2 receives real-time SYSTEM_NOTIFY
	sysFrame := ws2.waitCommand(gatewayv1.Command_COMMAND_SYSTEM_NOTIFY, 8*time.Second)
	var sysNote gatewayv1.SystemNotify
	_ = proto.Unmarshal(sysFrame.Payload, &sysNote)
	if sysNote.EventType != "relation.friend_request" {
		t.Fatalf("expected relation.friend_request system notify, got %q", sysNote.EventType)
	}

	// u2 accepts friend request
	httpJSON(t, http.MethodPost, "/api/v1/friends/requests/"+reqResp.Request.RequestID+"/decide", u2.AccessToken, map[string]any{
		"accept": true,
	}, nil)

	var friendsResp struct {
		Friends []struct {
			UserID    string `json:"user_id"`
			IsBlocked bool   `json:"is_blocked"`
		} `json:"friends"`
	}
	httpJSON(t, http.MethodGet, "/api/v1/friends", u1.AccessToken, nil, &friendsResp)
	foundFriend := false
	for _, f := range friendsResp.Friends {
		if f.UserID == u2.UserIDStr && !f.IsBlocked {
			foundFriend = true
		}
	}
	if !foundFriend {
		t.Fatalf("u2 should appear in u1 friends list: %+v", friendsResp.Friends)
	}

	// --- Part 2: Block immediately intercepts single chat (403), Unblock restores ---
	httpJSON(t, http.MethodPost, "/api/v1/blocks/"+u1.UserIDStr, u2.AccessToken, nil, nil)

	c2cConv := singleConvID(u1.UserID, u2.UserID)
	ws1.sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, "blocked-send", &gatewayv1.SendMsgReq{
		ClientMsgId:    "blk-" + uuid.NewString(),
		ConversationId: c2cConv,
		ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
		TargetId:       u2.UserID,
		MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
		Payload: &commonv1.MessagePayload{
			Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: "should be blocked"}},
		},
	})
	errPayload := ws1.waitError(5 * time.Second)
	if errPayload.Code != 403 {
		t.Fatalf("expected 403 blocked error, got code=%d msg=%s", errPayload.Code, errPayload.Message)
	}

	// Unblock restores messaging
	httpJSON(t, http.MethodDelete, "/api/v1/blocks/"+u1.UserIDStr, u2.AccessToken, nil, nil)
	ws1.sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, "unblocked-send", &gatewayv1.SendMsgReq{
		ClientMsgId:    "unblk-" + uuid.NewString(),
		ConversationId: c2cConv,
		ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
		TargetId:       u2.UserID,
		MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
		Payload: &commonv1.MessagePayload{
			Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: "unblocked ok!"}},
		},
	})
	ws1.waitCommand(gatewayv1.Command_COMMAND_SEND_MSG_ACK, 5*time.Second)
	// Drain and verify u2 received the unblocked single message
	unblkPushF := ws2.waitCommand(gatewayv1.Command_COMMAND_PUSH_MSG, 8*time.Second)
	var unblkPush gatewayv1.PushMsg
	_ = proto.Unmarshal(unblkPushF.Payload, &unblkPush)
	if unblkPush.Message.ConversationId != c2cConv {
		t.Fatalf("expected unblocked single push on %s, got %+v", c2cConv, &unblkPush)
	}

	// --- Part 3: Create 3-member group (WriteFanout) + real-time PushMsg + Mute enforcement ---
	var createGrpResp struct {
		Group struct {
			GroupID     string `json:"group_id"`
			MemberCount uint32 `json:"member_count"`
			FanoutMode  int32  `json:"fanout_mode"`
		} `json:"group"`
	}
	httpJSON(t, http.MethodPost, "/api/v1/groups", u1.AccessToken, map[string]any{
		"name":       "DDD Architects",
		"member_ids": []string{u2.UserIDStr, u3.UserIDStr},
	}, &createGrpResp)
	gidStr := createGrpResp.Group.GroupID
	gid, err := strconv.ParseUint(gidStr, 10, 64)
	if err != nil || gid == 0 {
		t.Fatalf("invalid group_id: %q", gidStr)
	}
	if createGrpResp.Group.MemberCount != 3 || createGrpResp.Group.FanoutMode != int32(commonv1.FanoutMode_FANOUT_MODE_WRITE) {
		t.Fatalf("expected 3-member WriteFanout group, got %+v", createGrpResp.Group)
	}
	grpConvID := fmt.Sprintf("grp:%d", gid)

	// u1 sends a group message -> u2 & u3 receive full COMMAND_PUSH_MSG across gateways
	ws1.sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, "grp-msg-1", &gatewayv1.SendMsgReq{
		ClientMsgId:    "gmsg1-" + uuid.NewString(),
		ConversationId: grpConvID,
		ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_GROUP,
		TargetId:       gid,
		MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
		Payload: &commonv1.MessagePayload{
			Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: "hello write-fanout group!"}},
		},
	})
	ackF := ws1.waitCommand(gatewayv1.Command_COMMAND_SEND_MSG_ACK, 5*time.Second)
	var gAck1 gatewayv1.SendMsgAck
	_ = proto.Unmarshal(ackF.Payload, &gAck1)
	if gAck1.Seq != 1 {
		t.Fatalf("expected group seq=1, got %d", gAck1.Seq)
	}

	// Both u2 (gw-2) and u3 (gw-1) receive COMMAND_PUSH_MSG
	for label, cli := range map[string]*wsClient{"u2": ws2, "u3": ws3} {
		pf := cli.waitCommand(gatewayv1.Command_COMMAND_PUSH_MSG, 8*time.Second)
		var pm gatewayv1.PushMsg
		_ = proto.Unmarshal(pf.Payload, &pm)
		if pm.Message.ConversationId != grpConvID || pm.Message.Seq != 1 {
			t.Fatalf("%s received unexpected group push: %+v", label, &pm)
		}
	}

	// Mute u3 -> u3 send is rejected with 403
	httpJSON(t, http.MethodPost, "/api/v1/groups/"+gidStr+"/mute-member", u1.AccessToken, map[string]any{
		"target_user_id": u3.UserIDStr,
		"muted_until_ms": time.Now().Add(5 * time.Minute).UnixMilli(),
	}, nil)

	ws3.sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, "muted-send", &gatewayv1.SendMsgReq{
		ClientMsgId:    "muted-" + uuid.NewString(),
		ConversationId: grpConvID,
		ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_GROUP,
		TargetId:       gid,
		MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
		Payload: &commonv1.MessagePayload{
			Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: "i am muted"}},
		},
	})
	muteErr := ws3.waitError(5 * time.Second)
	if muteErr.Code != 403 {
		t.Fatalf("expected 403 muted error, got code=%d msg=%s", muteErr.Code, muteErr.Message)
	}

	// --- Part 4: Invite u4 (4th member > threshold 3) -> Auto switch to ReadFanout -> SyncNotify + dynamic unread ---
	var invResp struct {
		Group struct {
			MemberCount uint32 `json:"member_count"`
			FanoutMode  int32  `json:"fanout_mode"`
		} `json:"group"`
	}
	httpJSON(t, http.MethodPost, "/api/v1/groups/"+gidStr+"/members", u1.AccessToken, map[string]any{
		"member_ids": []string{u4.UserIDStr},
	}, &invResp)
	if invResp.Group.MemberCount != 4 || invResp.Group.FanoutMode != int32(commonv1.FanoutMode_FANOUT_MODE_READ) {
		t.Fatalf("expected 4-member group to switch to ReadFanout (threshold=3), got %+v", invResp.Group)
	}

	// Wait briefly for group.scale_mode_changed + group.member_changed to project into conversation-svc
	time.Sleep(600 * time.Millisecond)

	// u1 sends seq=2 in ReadFanout mode -> u2 & u4 receive lightweight COMMAND_SYNC_NOTIFY (max_seq=2)!
	ws1.sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, "grp-msg-2", &gatewayv1.SendMsgReq{
		ClientMsgId:    "gmsg2-" + uuid.NewString(),
		ConversationId: grpConvID,
		ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_GROUP,
		TargetId:       gid,
		MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
		Payload: &commonv1.MessagePayload{
			Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: "hello read-fanout mega group!"}},
		},
	})
	ack2F := ws1.waitCommand(gatewayv1.Command_COMMAND_SEND_MSG_ACK, 5*time.Second)
	var gAck2 gatewayv1.SendMsgAck
	_ = proto.Unmarshal(ack2F.Payload, &gAck2)
	if gAck2.Seq != 2 {
		t.Fatalf("expected group seq=2, got %d", gAck2.Seq)
	}

	// Verify u4 receives COMMAND_SYNC_NOTIFY with max_seq=2
	syncNF := ws4.waitCommand(gatewayv1.Command_COMMAND_SYNC_NOTIFY, 8*time.Second)
	var sn gatewayv1.SyncNotify
	_ = proto.Unmarshal(syncNF.Payload, &sn)
	if sn.ConversationId != grpConvID || sn.MaxSeq != 2 {
		t.Fatalf("expected SyncNotify(conv=%s, max_seq=2), got %+v", grpConvID, &sn)
	}

	// Verify dynamic unread calculation via group_timeline_meta in SyncConversations for u2 (unread=2, fanout_mode=2)
	var gotDynamicUnread bool
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		var syncResp struct {
			Conversations []struct {
				ConversationID string `json:"conversation_id"`
				FanoutMode     int32  `json:"fanout_mode"`
				MaxSeq         uint64 `json:"max_seq"`
				UnreadCount    uint32 `json:"unread_count"`
			} `json:"conversations"`
		}
		httpJSON(t, http.MethodGet, "/api/v1/conversations/sync?since_ver=0&limit=50", u2.AccessToken, nil, &syncResp)
		for _, c := range syncResp.Conversations {
			if c.ConversationID == grpConvID && c.FanoutMode == 2 && c.MaxSeq == 2 && c.UnreadCount == 2 {
				gotDynamicUnread = true
				break
			}
		}
		if gotDynamicUnread {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if !gotDynamicUnread {
		t.Fatalf("u2 did not observe dynamic ReadFanout unread=2 / max_seq=2 for %s", grpConvID)
	}

	// u4 pulls group messages [1..2] on demand after SyncNotify
	var msgResp struct {
		Messages []struct {
			Seq  uint64 `json:"seq"`
			Text string `json:"text"`
		} `json:"messages"`
	}
	httpJSON(t, http.MethodGet, fmt.Sprintf("/api/v1/conversations/%s/messages?from_seq=1&to_seq=2&limit=50", grpConvID), u4.AccessToken, nil, &msgResp)
	if len(msgResp.Messages) != 2 || msgResp.Messages[1].Text != "hello read-fanout mega group!" {
		t.Fatalf("u4 on-demand ReadFanout pull mismatch: %+v", msgResp.Messages)
	}
}
