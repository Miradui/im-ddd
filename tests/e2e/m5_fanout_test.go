//go:build e2e

package e2e

import (
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
)

type fanoutSummary struct {
	ConversationID string              `json:"conversation_id"`
	Mode           commonv1.FanoutMode `json:"fanout_mode"`
	MaxSeq         uint64              `json:"max_seq"`
	ReadSeq        uint64              `json:"read_seq"`
	Unread         uint32              `json:"unread_count"`
	MinVisibleSeq  uint64              `json:"min_visible_seq"`
	Pinned         bool                `json:"is_pinned"`
	LastMsgID      string              `json:"last_msg_id"`
	Preview        string              `json:"last_msg_preview"`
	LastMsgAtMs    int64               `json:"last_msg_at_ms"`
}

func awaitFanoutSummary(t *testing.T, user authSession, since uint64, want fanoutSummary) uint64 {
	t.Helper()
	path := fmt.Sprintf("/api/v1/conversations/sync?since_ver=%d", since)
	deadline := time.After(8 * time.Second)
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		var resp struct {
			Conversations []struct {
				fanoutSummary
				Version uint64 `json:"sync_version"`
			} `json:"conversations"`
			Latest uint64 `json:"latest_version"`
		}
		httpJSON(t, http.MethodGet, path, user.AccessToken, nil, &resp)
		for _, row := range resp.Conversations {
			if row.fanoutSummary == want && row.Version > since && resp.Latest == row.Version {
				return resp.Latest
			}
		}
		select {
		case <-deadline:
			t.Fatalf("%s since_ver=%d: got %+v, want %+v", user.Username, since, resp, want)
		case <-tick.C:
		}
	}
}

// Both GROUP_READ_FANOUT_THRESHOLD and GROUP_WRITE_FANOUT_HYSTERESIS are 3
// on the test cluster. At exactly three members the previous mode must survive.
func TestM5_GroupFanoutRoundTrip(t *testing.T) {
	const (
		write = commonv1.FanoutMode_FANOUT_MODE_WRITE
		read  = commonv1.FanoutMode_FANOUT_MODE_READ
	)
	owner := registerAndLogin(t, "m5_owner", "m5-owner")
	reader := registerAndLogin(t, "m5_reader", "m5-reader")
	third := registerAndLogin(t, "m5_third", "m5-third")
	fourth := registerAndLogin(t, "m5_fourth", "m5-fourth")
	sender := dialAndAuth(t, gw1URL(), owner)
	defer sender.close()
	receiver := dialAndAuth(t, gw2URL(), reader)
	defer receiver.close()
	if sender.gatewayID == receiver.gatewayID {
		t.Fatalf("expected different gateways, both connected to %s", sender.gatewayID)
	}

	var created struct {
		Group struct {
			ID string `json:"group_id"`
		} `json:"group"`
	}
	httpJSON(t, http.MethodPost, "/api/v1/groups", owner.AccessToken, map[string]any{
		"name": "Fanout round trip", "member_ids": []string{reader.UserIDStr, third.UserIDStr},
	}, &created)
	gid, err := strconv.ParseUint(created.Group.ID, 10, 64)
	if err != nil || gid == 0 {
		t.Fatalf("invalid group_id %q", created.Group.ID)
	}
	groupPath := "/api/v1/groups/" + created.Group.ID
	convID := "grp:" + created.Group.ID
	convPath := "/api/v1/conversations/" + convID
	invite := func(user authSession) {
		t.Helper()
		httpJSON(t, http.MethodPost, groupPath+"/members", owner.AccessToken, map[string]any{"member_ids": []string{user.UserIDStr}}, nil)
	}
	leave := func(user authSession) {
		t.Helper()
		httpJSON(t, http.MethodPost, groupPath+"/leave", user.AccessToken, nil, nil)
	}

	type message struct {
		Seq  uint64 `json:"seq"`
		ID   string `json:"msg_id"`
		Text string `json:"text"`
	}
	var history []message
	checkHistory := func(user authSession) {
		t.Helper()
		var resp struct {
			Messages []message `json:"messages"`
			HasMore  bool      `json:"has_more"`
		}
		httpJSON(t, http.MethodGet, convPath+"/messages?from_seq=1&limit=50", user.AccessToken, nil, &resp)
		if resp.HasMore || !slices.Equal(resp.Messages, history) {
			t.Fatalf("%s history: got %+v, want %+v", user.Username, resp, history)
		}
	}

	// Keep a separate cursor for each member. A mode switch alone must be
	// visible in incremental sync before the next message can refresh the row.
	want := fanoutSummary{ConversationID: convID, Mode: write, LastMsgID: "0"}
	var ownerCursor, readerCursor, cleared uint64
	checkState := func(switched bool) {
		t.Helper()
		ownerWant := want
		ownerWant.ReadSeq, ownerWant.Unread = want.MaxSeq, 0
		ownerWant.Pinned, ownerWant.MinVisibleSeq = false, cleared
		if switched {
			awaitFanoutSummary(t, owner, ownerCursor, ownerWant)
			awaitFanoutSummary(t, reader, readerCursor, want)
		}
		ownerCursor = awaitFanoutSummary(t, owner, 0, ownerWant)
		readerCursor = awaitFanoutSummary(t, reader, 0, want)
	}
	checkGroup := func(size int, mode commonv1.FanoutMode) {
		t.Helper()
		var resp struct {
			Group struct {
				Count int                 `json:"member_count"`
				Mode  commonv1.FanoutMode `json:"fanout_mode"`
			} `json:"group"`
		}
		httpJSON(t, http.MethodGet, groupPath, owner.AccessToken, nil, &resp)
		if resp.Group.Count != size || resp.Group.Mode != mode {
			t.Fatalf("group after seq %d: got %+v, want %d members in %v", want.MaxSeq, resp.Group, size, mode)
		}
		switched := want.Mode != mode
		want.Mode = mode
		checkState(switched)
		checkHistory(reader)
	}
	send := func() {
		t.Helper()
		seq := want.MaxSeq + 1
		text := fmt.Sprintf("fanout message %d", seq)
		clientID := uuid.NewString()
		sender.sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, clientID, &gatewayv1.SendMsgReq{
			ClientMsgId: clientID, ConversationId: convID, TargetId: gid,
			ConvType: commonv1.ConversationType_CONVERSATION_TYPE_GROUP,
			MsgType:  commonv1.MessageType_MESSAGE_TYPE_TEXT,
			Payload: &commonv1.MessagePayload{
				Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: text}},
			},
		})
		frame := sender.waitCommand(gatewayv1.Command_COMMAND_SEND_MSG_ACK, 5*time.Second)
		var ack gatewayv1.SendMsgAck
		if err := proto.Unmarshal(frame.Payload, &ack); err != nil || ack.ConversationId != convID ||
			ack.ClientMsgId != clientID || ack.Seq != seq || ack.MsgId == 0 || ack.ServerTsMs <= 0 {
			t.Fatalf("seq %d: unexpected ACK %+v, err=%v", seq, &ack, err)
		}
		msgID := strconv.FormatUint(ack.MsgId, 10)
		if slices.ContainsFunc(history, func(m message) bool { return m.ID == msgID }) {
			t.Fatalf("seq %d: duplicate msg_id %s", seq, msgID)
		}
		if want.Mode == write {
			frame = receiver.waitCommand(gatewayv1.Command_COMMAND_PUSH_MSG, 8*time.Second)
			var push gatewayv1.PushMsg
			if err := proto.Unmarshal(frame.Payload, &push); err != nil || push.IsSelfSync || push.Message.GetConversationId() != convID ||
				push.Message.GetSeq() != seq || push.Message.GetMsgId() != ack.MsgId || push.Message.GetPayload().GetText().GetContent() != text {
				t.Fatalf("seq %d: unexpected PushMsg %+v, err=%v", seq, &push, err)
			}
		} else {
			frame = receiver.waitCommand(gatewayv1.Command_COMMAND_SYNC_NOTIFY, 8*time.Second)
			var note gatewayv1.SyncNotify
			if err := proto.Unmarshal(frame.Payload, &note); err != nil || note.ConversationId != convID || note.MaxSeq != seq {
				t.Fatalf("seq %d: unexpected SyncNotify %+v, err=%v", seq, &note, err)
			}
		}
		want.MaxSeq, want.Unread = seq, uint32(seq-want.ReadSeq)
		want.LastMsgID, want.Preview, want.LastMsgAtMs = msgID, text, ack.ServerTsMs
		history = append(history, message{seq, msgID, text})
		checkState(false)
		checkHistory(reader)
	}

	for round := range 2 {
		if round > 0 {
			invite(third)
		}
		checkGroup(3, write)
		send()
		if round == 0 {
			httpJSON(t, http.MethodPatch, convPath+"/settings", reader.AccessToken, map[string]bool{"is_pinned": true}, nil)
			want.Pinned = true
			checkState(false)
		}
		invite(fourth)
		checkGroup(4, read)
		checkHistory(fourth)
		send()
		httpJSON(t, http.MethodPost, convPath+"/read", reader.AccessToken, map[string]uint64{"read_seq": want.MaxSeq}, nil)
		want.ReadSeq, want.Unread = want.MaxSeq, 0
		if round == 0 {
			httpJSON(t, http.MethodPost, convPath+"/clear", owner.AccessToken, nil, nil)
			cleared = want.MaxSeq
		}
		checkState(false)

		leave(fourth)
		checkGroup(3, read)
		send()
		leave(third)
		checkGroup(2, write)
		send()
	}
}
