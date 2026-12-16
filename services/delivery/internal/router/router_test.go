package router

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	conversationv1 "github.com/hxf/im-ddd/api/gen/go/conversation/v1"
	eventsv1 "github.com/hxf/im-ddd/api/gen/go/events/v1"
	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
	groupv1 "github.com/hxf/im-ddd/api/gen/go/group/v1"
	presencev1 "github.com/hxf/im-ddd/api/gen/go/presence/v1"
	"github.com/hxf/im-ddd/pkg/mq/kafka"
)

type fakePresenceClient struct {
	presencev1.PresenceServiceClient
	mu             sync.Mutex
	sessions       map[uint64][]*presencev1.OnlineSession
	queryBatchSize []int
	err            error
}

func (f *fakePresenceClient) BatchQueryOnlineSessions(_ context.Context, req *presencev1.BatchQueryOnlineSessionsRequest, _ ...grpc.CallOption) (*presencev1.BatchQueryOnlineSessionsResponse, error) {
	f.mu.Lock()
	f.queryBatchSize = append(f.queryBatchSize, len(req.UserIds))
	err := f.err
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}

	users := make([]*presencev1.UserSessions, 0, len(req.UserIds))
	for _, uid := range req.UserIds {
		users = append(users, &presencev1.UserSessions{
			UserId:   uid,
			Sessions: f.sessions[uid],
		})
	}
	return &presencev1.BatchQueryOnlineSessionsResponse{Users: users}, nil
}

type fakeGroupFetcher struct {
	members map[uint64][]uint64
	modes   map[uint64]commonv1.FanoutMode
}

func (f *fakeGroupFetcher) ListMemberIDs(_ context.Context, req *groupv1.ListMemberIDsRequest, _ ...grpc.CallOption) (*groupv1.ListMemberIDsResponse, error) {
	return &groupv1.ListMemberIDsResponse{
		MemberIds:  f.members[req.GroupId],
		FanoutMode: f.modes[req.GroupId],
	}, nil
}

type fakeGatewayClient struct {
	gatewayv1.GatewayInternalServiceClient
	mu      sync.Mutex
	batches []*gatewayv1.BatchPushRequest
	err     error
}

func (f *fakeGatewayClient) BatchPush(ctx context.Context, req *gatewayv1.BatchPushRequest, _ ...grpc.CallOption) (*gatewayv1.BatchPushResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	f.batches = append(f.batches, req)
	f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	return &gatewayv1.BatchPushResponse{DeliveredCount: uint32(len(req.Targets))}, nil
}

func (f *fakeGatewayClient) allTargets() []*gatewayv1.PushTarget {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*gatewayv1.PushTarget
	for _, b := range f.batches {
		out = append(out, b.Targets...)
	}
	return out
}

type fakeGatewayResolver struct {
	clients map[string]gatewayv1.GatewayInternalServiceClient
}

func (r *fakeGatewayResolver) GetClient(gwID string) (gatewayv1.GatewayInternalServiceClient, bool) {
	c, ok := r.clients[gwID]
	return c, ok
}

func TestRouter_MessageAccepted_MultiDeviceAndOfflineGateway(t *testing.T) {
	presence := &fakePresenceClient{
		sessions: map[uint64][]*presencev1.OnlineSession{
			1001: {
				{UserId: 1001, DeviceId: "dev-sender-1", GatewayId: "gw-1", ConnId: "conn-s1"}, // source device: must NOT receive self-sync
				{UserId: 1001, DeviceId: "dev-sender-2", GatewayId: "gw-2", ConnId: "conn-s2"}, // other device: MUST receive is_self_sync=true
			},
			1002: {
				{UserId: 1002, DeviceId: "dev-peer-1", GatewayId: "gw-1", ConnId: "conn-p1"},      // recipient on active gw-1
				{UserId: 1002, DeviceId: "dev-peer-dead", GatewayId: "gw-dead", ConnId: "conn-x"}, // offline gw: skipped
			},
		},
	}

	gw1 := &fakeGatewayClient{}
	gw2 := &fakeGatewayClient{}
	resolver := &fakeGatewayResolver{
		clients: map[string]gatewayv1.GatewayInternalServiceClient{
			"gw-1": gw1,
			"gw-2": gw2,
		},
	}

	r := NewRouter(presence, nil, resolver, nil)

	evBytes, _ := proto.Marshal(&eventsv1.MessageAcceptedEvent{
		Message: &commonv1.MessageItem{
			MsgId:          90001,
			ConversationId: "c2c:1001_1002",
			ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
			Seq:            7,
			SenderId:       1001,
		},
		TargetId:       1002,
		SourceDeviceId: "dev-sender-1",
	})
	envBytes, _ := proto.Marshal(&eventsv1.EventEnvelope{
		EventId: "evt-1",
		Payload: evBytes,
	})

	if err := r.HandleRecord(context.Background(), kafka.Record{Topic: TopicMessageAccepted, Value: envBytes}); err != nil {
		t.Fatalf("HandleRecord failed: %v", err)
	}

	if len(gw1.batches) != 1 || len(gw1.batches[0].Targets) != 1 {
		t.Fatalf("expected 1 push on gw-1, got %+v", gw1.batches)
	}
	t1 := gw1.batches[0].Targets[0]
	if t1.ConnId != "conn-p1" || t1.Frame.Command != gatewayv1.Command_COMMAND_PUSH_MSG {
		t.Fatalf("unexpected gw-1 target: %+v", t1)
	}
	var push1 gatewayv1.PushMsg
	if err := proto.Unmarshal(t1.Frame.Payload, &push1); err != nil || push1.IsSelfSync || push1.Message.MsgId != 90001 {
		t.Fatalf("unexpected gw-1 push payload: %+v err=%v", &push1, err)
	}

	if len(gw2.batches) != 1 || len(gw2.batches[0].Targets) != 1 {
		t.Fatalf("expected 1 self-sync push on gw-2, got %+v", gw2.batches)
	}
	t2 := gw2.batches[0].Targets[0]
	if t2.ConnId != "conn-s2" {
		t.Fatalf("unexpected gw-2 target conn: %s", t2.ConnId)
	}
	var push2 gatewayv1.PushMsg
	if err := proto.Unmarshal(t2.Frame.Payload, &push2); err != nil || !push2.IsSelfSync {
		t.Fatalf("expected is_self_sync=true on gw-2, got %+v err=%v", &push2, err)
	}
}

func TestRouter_GroupMessage_WriteFanout_PushesFullMsg(t *testing.T) {
	const groupID uint64 = 7283910421889088801
	presence := &fakePresenceClient{
		sessions: map[uint64][]*presencev1.OnlineSession{
			1001: {
				{UserId: 1001, DeviceId: "dev-s1", GatewayId: "gw-1", ConnId: "conn-s1"}, // sending device: excluded
				{UserId: 1001, DeviceId: "dev-s2", GatewayId: "gw-2", ConnId: "conn-s2"}, // self-sync device
			},
			1002: {
				{UserId: 1002, DeviceId: "dev-m2", GatewayId: "gw-1", ConnId: "conn-m2"},
			},
			1003: {
				{UserId: 1003, DeviceId: "dev-m3", GatewayId: "gw-2", ConnId: "conn-m3"},
			},
		},
	}
	groups := &fakeGroupFetcher{
		members: map[uint64][]uint64{groupID: {1001, 1002, 1003}},
		modes:   map[uint64]commonv1.FanoutMode{groupID: commonv1.FanoutMode_FANOUT_MODE_WRITE},
	}

	gw1 := &fakeGatewayClient{}
	gw2 := &fakeGatewayClient{}
	resolver := &fakeGatewayResolver{
		clients: map[string]gatewayv1.GatewayInternalServiceClient{"gw-1": gw1, "gw-2": gw2},
	}

	r := NewRouter(presence, groups, resolver, nil)

	evBytes, _ := proto.Marshal(&eventsv1.MessageAcceptedEvent{
		Message: &commonv1.MessageItem{
			MsgId:          99001,
			ConversationId: "grp:7283910421889088801",
			ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_GROUP,
			Seq:            15,
			SenderId:       1001,
			CreatedAtMs:    1700000001000,
		},
		TargetId:       groupID,
		FanoutMode:     commonv1.FanoutMode_FANOUT_MODE_UNSPECIFIED, // should fall back to group-svc FanoutMode
		SourceDeviceId: "dev-s1",
	})
	envBytes, _ := proto.Marshal(&eventsv1.EventEnvelope{
		EventId: "evt-grp-write-1",
		Payload: evBytes,
	})

	if err := r.HandleRecord(context.Background(), kafka.Record{Topic: TopicMessageAccepted, Value: envBytes}); err != nil {
		t.Fatalf("HandleRecord failed: %v", err)
	}

	t1 := gw1.allTargets()
	if len(t1) != 1 || t1[0].ConnId != "conn-m2" || t1[0].Frame.Command != gatewayv1.Command_COMMAND_PUSH_MSG {
		t.Fatalf("expected 1 PUSH_MSG for conn-m2 on gw-1, got %+v", t1)
	}
	var pushM2 gatewayv1.PushMsg
	if err := proto.Unmarshal(t1[0].Frame.Payload, &pushM2); err != nil || pushM2.IsSelfSync || pushM2.Message.Seq != 15 {
		t.Fatalf("unexpected push payload for member 1002: %+v err=%v", &pushM2, err)
	}

	t2 := gw2.allTargets()
	if len(t2) != 2 {
		t.Fatalf("expected 2 PUSH_MSG targets on gw-2 (conn-s2 and conn-m3), got %+v", t2)
	}
	seenSelf := false
	seenPeer := false
	for _, tgt := range t2 {
		if tgt.Frame.Command != gatewayv1.Command_COMMAND_PUSH_MSG {
			t.Fatalf("expected COMMAND_PUSH_MSG, got %v", tgt.Frame.Command)
		}
		var pm gatewayv1.PushMsg
		if err := proto.Unmarshal(tgt.Frame.Payload, &pm); err != nil {
			t.Fatalf("unmarshal PushMsg: %v", err)
		}
		switch tgt.ConnId {
		case "conn-s2":
			if !pm.IsSelfSync {
				t.Fatalf("expected is_self_sync=true for sender other device conn-s2")
			}
			seenSelf = true
		case "conn-m3":
			if pm.IsSelfSync {
				t.Fatalf("expected is_self_sync=false for member conn-m3")
			}
			seenPeer = true
		default:
			t.Fatalf("unexpected conn_id on gw-2: %s", tgt.ConnId)
		}
	}
	if !seenSelf || !seenPeer {
		t.Fatalf("missing expected targets on gw-2: seenSelf=%v seenPeer=%v", seenSelf, seenPeer)
	}
}

func TestRouter_GroupMessage_ReadFanout_SendsSyncNotifyAndBatchesPresence(t *testing.T) {
	const groupID uint64 = 7283910421889088802
	// Create 601 group members to verify 500-user presence batching.
	memberIDs := make([]uint64, 0, 601)
	for i := uint64(1); i <= 601; i++ {
		memberIDs = append(memberIDs, 2000+i)
	}
	presence := &fakePresenceClient{
		sessions: map[uint64][]*presencev1.OnlineSession{
			2001: {
				{UserId: 2001, DeviceId: "dev-sender-src", GatewayId: "gw-1", ConnId: "conn-src"}, // excluded
				{UserId: 2001, DeviceId: "dev-sender-alt", GatewayId: "gw-1", ConnId: "conn-alt"}, // receives SyncNotify
			},
			2601: {
				{UserId: 2601, DeviceId: "dev-tail", GatewayId: "gw-2", ConnId: "conn-tail"}, // in second presence batch
			},
		},
	}
	groups := &fakeGroupFetcher{
		members: map[uint64][]uint64{groupID: memberIDs},
		modes:   map[uint64]commonv1.FanoutMode{groupID: commonv1.FanoutMode_FANOUT_MODE_WRITE}, // overridden by ev.FanoutMode
	}

	gw1 := &fakeGatewayClient{}
	gw2 := &fakeGatewayClient{}
	resolver := &fakeGatewayResolver{
		clients: map[string]gatewayv1.GatewayInternalServiceClient{"gw-1": gw1, "gw-2": gw2},
	}

	pub := &fakeOfflinePublisher{}
	r := NewRouter(presence, groups, resolver, nil, WithOfflinePushPublisher(pub))

	evBytes, _ := proto.Marshal(&eventsv1.MessageAcceptedEvent{
		Message: &commonv1.MessageItem{
			MsgId:          99002,
			ConversationId: "grp:7283910421889088802",
			ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_GROUP,
			Seq:            42,
			SenderId:       2001,
			CreatedAtMs:    1700000002000,
		},
		TargetId:       groupID,
		FanoutMode:     commonv1.FanoutMode_FANOUT_MODE_READ, // explicit read fanout takes precedence
		SourceDeviceId: "dev-sender-src",
	})
	envBytes, _ := proto.Marshal(&eventsv1.EventEnvelope{
		EventId: "evt-grp-read-1",
		Payload: evBytes,
	})

	if err := r.HandleRecord(context.Background(), kafka.Record{Topic: TopicMessageAccepted, Value: envBytes}); err != nil {
		t.Fatalf("HandleRecord failed: %v", err)
	}

	// Verify presence was queried in 2 batches: 500 + 101.
	if len(pub.snapshot()) != 0 {
		t.Fatal("read fanout must not generate offline pushes")
	}
	if len(presence.queryBatchSize) != 2 || presence.queryBatchSize[0] != 500 || presence.queryBatchSize[1] != 101 {
		t.Fatalf("expected presence batches [500 101], got %v", presence.queryBatchSize)
	}

	// Verify BOTH gw-1 (sender alt device) and gw-2 (member 2601) received COMMAND_SYNC_NOTIFY and NOT COMMAND_PUSH_MSG.
	for name, cli := range map[string]*fakeGatewayClient{"gw-1": gw1, "gw-2": gw2} {
		targets := cli.allTargets()
		if len(targets) != 1 {
			t.Fatalf("expected 1 SyncNotify on %s, got %+v", name, targets)
		}
		if targets[0].Frame.Command != gatewayv1.Command_COMMAND_SYNC_NOTIFY {
			t.Fatalf("expected COMMAND_SYNC_NOTIFY on %s, got %v", name, targets[0].Frame.Command)
		}
		var notify gatewayv1.SyncNotify
		if err := proto.Unmarshal(targets[0].Frame.Payload, &notify); err != nil {
			t.Fatalf("unmarshal SyncNotify on %s: %v", name, err)
		}
		if notify.ConversationId != "grp:7283910421889088802" || notify.MaxSeq != 42 || notify.UpdatedAtMs != 1700000002000 {
			t.Fatalf("unexpected SyncNotify payload on %s: %+v", name, &notify)
		}
	}
	if gw1.allTargets()[0].ConnId != "conn-alt" {
		t.Fatalf("expected conn-alt on gw-1, got %s", gw1.allTargets()[0].ConnId)
	}
	if gw2.allTargets()[0].ConnId != "conn-tail" {
		t.Fatalf("expected conn-tail on gw-2, got %s", gw2.allTargets()[0].ConnId)
	}
}

func TestRouter_RelationEvents_SystemNotify(t *testing.T) {
	const (
		uidA uint64 = 7283910421889024001
		uidB uint64 = 7283910421889024002
	)
	presence := &fakePresenceClient{
		sessions: map[uint64][]*presencev1.OnlineSession{
			uidA: {{UserId: uidA, DeviceId: "dev-a", GatewayId: "gw-1", ConnId: "conn-a"}},
			uidB: {{UserId: uidB, DeviceId: "dev-b", GatewayId: "gw-2", ConnId: "conn-b"}},
		},
	}
	gw1 := &fakeGatewayClient{}
	gw2 := &fakeGatewayClient{}
	resolver := &fakeGatewayResolver{
		clients: map[string]gatewayv1.GatewayInternalServiceClient{"gw-1": gw1, "gw-2": gw2},
	}
	r := NewRouter(presence, nil, resolver, nil)

	// 1. FRIEND_REQUEST -> only to_user_id (uidB) receives SystemNotify
	reqEvBytes, _ := proto.Marshal(&eventsv1.RelationChangedEvent{
		Action:     "FRIEND_REQUEST",
		FromUserId: uidA,
		ToUserId:   uidB,
		Message:    "hi, let's connect",
	})
	reqEnvBytes, _ := proto.Marshal(&eventsv1.EventEnvelope{
		EventId:      "evt-rel-1",
		OccurredAtMs: 1700000003000,
		Payload:      reqEvBytes,
	})
	if err := r.HandleRecord(context.Background(), kafka.Record{Topic: TopicRelationEvents, Value: reqEnvBytes}); err != nil {
		t.Fatalf("HandleRecord FRIEND_REQUEST failed: %v", err)
	}
	if len(gw1.allTargets()) != 0 {
		t.Fatalf("expected 0 pushes on gw-1 for FRIEND_REQUEST, got %d", len(gw1.allTargets()))
	}
	tB := gw2.allTargets()
	if len(tB) != 1 || tB[0].Frame.Command != gatewayv1.Command_COMMAND_SYSTEM_NOTIFY {
		t.Fatalf("expected 1 SYSTEM_NOTIFY on gw-2, got %+v", tB)
	}
	var sysReq gatewayv1.SystemNotify
	if err := proto.Unmarshal(tB[0].Frame.Payload, &sysReq); err != nil {
		t.Fatalf("unmarshal SystemNotify: %v", err)
	}
	if sysReq.EventType != "relation.friend_request" || sysReq.OccurredAtMs != 1700000003000 {
		t.Fatalf("unexpected SystemNotify header: %+v", &sysReq)
	}
	var params map[string]any
	if err := json.Unmarshal(sysReq.ParamsJson, &params); err != nil {
		t.Fatalf("unmarshal params_json: %v", err)
	}
	if params["from_user_id"] != "7283910421889024001" || params["to_user_id"] != "7283910421889024002" || params["message"] != "hi, let's connect" {
		t.Fatalf("unexpected relation params_json: %+v", params)
	}

	// 2. FRIEND_ACCEPTED -> both from_user_id and to_user_id receive SystemNotify
	accEvBytes, _ := proto.Marshal(&eventsv1.RelationChangedEvent{
		Action:     "FRIEND_ACCEPTED",
		FromUserId: uidA,
		ToUserId:   uidB,
		Message:    "",
	})
	accEnvBytes, _ := proto.Marshal(&eventsv1.EventEnvelope{
		EventId:      "evt-rel-2",
		OccurredAtMs: 1700000004000,
		Payload:      accEvBytes,
	})
	if err := r.HandleRecord(context.Background(), kafka.Record{Topic: TopicRelationEvents, Value: accEnvBytes}); err != nil {
		t.Fatalf("HandleRecord FRIEND_ACCEPTED failed: %v", err)
	}
	if len(gw1.allTargets()) != 1 || len(gw2.allTargets()) != 2 {
		t.Fatalf("expected FRIEND_ACCEPTED to notify both users; gw1=%d gw2=%d", len(gw1.allTargets()), len(gw2.allTargets()))
	}
	var sysAcc gatewayv1.SystemNotify
	_ = proto.Unmarshal(gw1.allTargets()[0].Frame.Payload, &sysAcc)
	if sysAcc.EventType != "relation.friend_accepted" {
		t.Fatalf("expected event_type relation.friend_accepted, got %s", sysAcc.EventType)
	}
}

func TestRouter_GroupEvents_MemberChangedAndScaleModeChanged(t *testing.T) {
	const (
		groupID uint64 = 7283910421889088809
		ownerID uint64 = 7283910421889024001
		uid2    uint64 = 7283910421889024002
	)
	presence := &fakePresenceClient{
		sessions: map[uint64][]*presencev1.OnlineSession{
			ownerID: {{UserId: ownerID, DeviceId: "dev-1", GatewayId: "gw-1", ConnId: "conn-1"}},
			uid2:    {{UserId: uid2, DeviceId: "dev-2", GatewayId: "gw-2", ConnId: "conn-2"}},
		},
	}
	groups := &fakeGroupFetcher{
		members: map[uint64][]uint64{groupID: {ownerID, uid2}},
		modes:   map[uint64]commonv1.FanoutMode{groupID: commonv1.FanoutMode_FANOUT_MODE_READ},
	}
	gw1 := &fakeGatewayClient{}
	gw2 := &fakeGatewayClient{}
	resolver := &fakeGatewayResolver{
		clients: map[string]gatewayv1.GatewayInternalServiceClient{"gw-1": gw1, "gw-2": gw2},
	}
	r := NewRouter(presence, groups, resolver, nil)

	// 1. im.group.member_changed.v1 -> notifies affected member_ids ([uid2])
	mcBytes, _ := proto.Marshal(&eventsv1.GroupMemberChangedEvent{
		GroupId:     groupID,
		Action:      "JOINED",
		OperatorId:  ownerID,
		MemberIds:   []uint64{uid2},
		MemberCount: 2,
	})
	mcEnv, _ := proto.Marshal(&eventsv1.EventEnvelope{
		EventId:      "evt-grp-mc-1",
		EventType:    EventTypeGroupMemberChanged,
		OccurredAtMs: 1700000005000,
		Payload:      mcBytes,
	})
	if err := r.HandleRecord(context.Background(), kafka.Record{Topic: TopicGroupEvents, Value: mcEnv}); err != nil {
		t.Fatalf("HandleRecord member_changed failed: %v", err)
	}
	if len(gw1.allTargets()) != 0 || len(gw2.allTargets()) != 1 {
		t.Fatalf("expected only uid2 (gw-2) notified for JOINED, got gw1=%d gw2=%d", len(gw1.allTargets()), len(gw2.allTargets()))
	}
	var sysMC gatewayv1.SystemNotify
	_ = proto.Unmarshal(gw2.allTargets()[0].Frame.Payload, &sysMC)
	if sysMC.EventType != "group.joined" {
		t.Fatalf("expected group.joined, got %s", sysMC.EventType)
	}
	var mcParams map[string]any
	if err := json.Unmarshal(sysMC.ParamsJson, &mcParams); err != nil {
		t.Fatalf("unmarshal member_changed params_json: %v", err)
	}
	if mcParams["group_id"] != "7283910421889088809" || mcParams["operator_id"] != "7283910421889024001" || mcParams["action"] != "JOINED" {
		t.Fatalf("unexpected member_changed params: %+v", mcParams)
	}

	// 2. im.group.scale_mode_changed.v1 -> fetches group members and notifies all online members
	smBytes, _ := proto.Marshal(&eventsv1.GroupScaleModeChangedEvent{
		GroupId:     groupID,
		OldMode:     commonv1.FanoutMode_FANOUT_MODE_WRITE,
		NewMode:     commonv1.FanoutMode_FANOUT_MODE_READ,
		MemberCount: 501,
	})
	smEnv, _ := proto.Marshal(&eventsv1.EventEnvelope{
		EventId:      "evt-grp-sm-1",
		EventType:    EventTypeGroupScaleModeChanged,
		OccurredAtMs: 1700000006000,
		Payload:      smBytes,
	})
	if err := r.HandleRecord(context.Background(), kafka.Record{Topic: TopicGroupEvents, Value: smEnv}); err != nil {
		t.Fatalf("HandleRecord scale_mode_changed failed: %v", err)
	}
	if len(gw1.allTargets()) != 1 || len(gw2.allTargets()) != 2 {
		t.Fatalf("expected both online members notified for scale_mode_changed, got gw1=%d gw2=%d", len(gw1.allTargets()), len(gw2.allTargets()))
	}
	var sysSM gatewayv1.SystemNotify
	_ = proto.Unmarshal(gw1.allTargets()[0].Frame.Payload, &sysSM)
	if sysSM.EventType != "group.scale_mode_changed" {
		t.Fatalf("expected group.scale_mode_changed, got %s", sysSM.EventType)
	}
	var smParams map[string]any
	if err := json.Unmarshal(sysSM.ParamsJson, &smParams); err != nil {
		t.Fatalf("unmarshal scale_mode_changed params_json: %v", err)
	}
	if smParams["group_id"] != "7283910421889088809" || smParams["old_mode"] != "FANOUT_MODE_WRITE" || smParams["new_mode"] != "FANOUT_MODE_READ" {
		t.Fatalf("unexpected scale_mode_changed params: %+v", smParams)
	}
}

func TestRouter_ConversationRead_SelfSyncAndPeerReceipt(t *testing.T) {
	presence := &fakePresenceClient{
		sessions: map[uint64][]*presencev1.OnlineSession{
			1001: {
				{UserId: 1001, DeviceId: "dev-a1", GatewayId: "gw-1", ConnId: "conn-a1"},
				{UserId: 1001, DeviceId: "dev-a2", GatewayId: "gw-1", ConnId: "conn-a2"},
			},
			1002: {
				{UserId: 1002, DeviceId: "dev-b1", GatewayId: "gw-2", ConnId: "conn-b1"},
			},
		},
	}

	gw1 := &fakeGatewayClient{}
	gw2 := &fakeGatewayClient{}
	resolver := &fakeGatewayResolver{
		clients: map[string]gatewayv1.GatewayInternalServiceClient{
			"gw-1": gw1,
			"gw-2": gw2,
		},
	}

	r := NewRouter(presence, nil, resolver, nil)

	evBytes, _ := proto.Marshal(&eventsv1.ConversationReadEvent{
		UserId:         1001,
		ConversationId: "c2c:1001_1002",
		ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
		PeerId:         1002,
		ReadSeq:        12,
		SourceDeviceId: "dev-a1",
		ReadAtMs:       1700000000000,
	})
	envBytes, _ := proto.Marshal(&eventsv1.EventEnvelope{
		EventId: "evt-read-1",
		Payload: evBytes,
	})

	if err := r.HandleRecord(context.Background(), kafka.Record{Topic: TopicConversationRead, Value: envBytes}); err != nil {
		t.Fatalf("HandleRecord read failed: %v", err)
	}

	// gw-1 should only receive self-sync for conn-a2
	if len(gw1.batches) != 1 || len(gw1.batches[0].Targets) != 1 || gw1.batches[0].Targets[0].ConnId != "conn-a2" {
		t.Fatalf("unexpected gw-1 read targets: %+v", gw1.batches)
	}
	var selfReceipt gatewayv1.ReadReceiptNotify
	if err := proto.Unmarshal(gw1.batches[0].Targets[0].Frame.Payload, &selfReceipt); err != nil {
		t.Fatalf("unmarshal self receipt: %v", err)
	}
	if !selfReceipt.IsSelfSync || selfReceipt.ReadSeq != 12 || selfReceipt.ReaderUserId != 1001 {
		t.Fatalf("unexpected self receipt: %+v", &selfReceipt)
	}

	// gw-2 should receive peer receipt for conn-b1
	if len(gw2.batches) != 1 || len(gw2.batches[0].Targets) != 1 || gw2.batches[0].Targets[0].ConnId != "conn-b1" {
		t.Fatalf("unexpected gw-2 read targets: %+v", gw2.batches)
	}
	var peerReceipt gatewayv1.ReadReceiptNotify
	if err := proto.Unmarshal(gw2.batches[0].Targets[0].Frame.Payload, &peerReceipt); err != nil {
		t.Fatalf("unmarshal peer receipt: %v", err)
	}
	if peerReceipt.IsSelfSync || peerReceipt.ReadSeq != 12 || peerReceipt.ReaderUserId != 1001 {
		t.Fatalf("unexpected peer receipt: %+v", &peerReceipt)
	}
}

type fakeMuteFetcher struct {
	mu          sync.Mutex
	mutedByUser map[uint64]bool
	err         error
	calls       []*conversationv1.GetUserMuteStatusRequest
}

func (f *fakeMuteFetcher) GetUserMuteStatus(_ context.Context, req *conversationv1.GetUserMuteStatusRequest, _ ...grpc.CallOption) (*conversationv1.GetUserMuteStatusResponse, error) {
	f.mu.Lock()
	f.calls = append(f.calls, req)
	f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	res := make(map[uint64]bool, len(req.UserIds))
	for _, uid := range req.UserIds {
		res[uid] = f.mutedByUser[uid]
	}
	return &conversationv1.GetUserMuteStatusResponse{MutedByUser: res}, nil
}

type publishedOfflineRecord struct {
	topic        string
	partitionKey string
	value        []byte
}

type fakeOfflinePublisher struct {
	mu      sync.Mutex
	records []publishedOfflineRecord
	failAt  int
	err     error
}

func (f *fakeOfflinePublisher) Publish(_ context.Context, topic, partitionKey string, value []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.records = append(f.records, publishedOfflineRecord{
		topic:        topic,
		partitionKey: partitionKey,
		value:        append([]byte(nil), value...),
	})
	if len(f.records) == f.failAt {
		return f.err
	}
	return nil
}

func (f *fakeOfflinePublisher) snapshot() []publishedOfflineRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]publishedOfflineRecord, len(f.records))
	copy(out, f.records)
	return out
}

func TestRouter_OfflinePublishRetryBeforeGatewayDispatch(t *testing.T) {
	for _, tc := range []struct {
		name       string
		convType   commonv1.ConversationType
		convID     string
		target     uint64
		recipients int
	}{
		{"single", commonv1.ConversationType_CONVERSATION_TYPE_SINGLE, "c2c:1_2", 2, 1},
		{"group partial publish", commonv1.ConversationType_CONVERSATION_TYPE_GROUP, "grp:9", 9, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			presence := &fakePresenceClient{sessions: map[uint64][]*presencev1.OnlineSession{
				1: {{UserId: 1, GatewayId: "gw", ConnId: "other-device"}},
			}}
			groups := &fakeGroupFetcher{members: map[uint64][]uint64{9: {1, 2, 3}}}
			gw := &fakeGatewayClient{err: errors.New("gateway unavailable")}
			pool := &fakeGatewayResolver{clients: map[string]gatewayv1.GatewayInternalServiceClient{"gw": gw}}
			pub := &fakeOfflinePublisher{failAt: tc.recipients, err: errors.New("publish outcome unknown")}
			r := NewRouter(presence, groups, pool, nil, WithOfflinePushPublisher(pub))
			accepted := &eventsv1.MessageAcceptedEvent{
				Message:  &commonv1.MessageItem{MsgId: 42, SenderId: 1, Seq: 1, ConversationId: tc.convID, ConvType: tc.convType},
				TargetId: tc.target,
			}
			send := func(eventID string) error {
				payload := mustMarshal(t, accepted)
				return r.HandleRecord(context.Background(), kafka.Record{Topic: TopicMessageAccepted,
					Value: mustMarshal(t, &eventsv1.EventEnvelope{EventId: eventID, Payload: payload})})
			}
			if err := send("first"); !errors.Is(err, pub.err) || len(gw.allTargets()) != 0 {
				t.Fatalf("publish failure must be retryable before any gateway frames, err=%v", err)
			}
			if err := send("retry"); err != nil || len(gw.allTargets()) != 1 {
				t.Fatalf("gateway failure after successful publish must remain best effort, err=%v", err)
			}
			accepted.Message.MsgId++
			if err := send("next"); err != nil {
				t.Fatal(err)
			}
			records := pub.snapshot()
			if len(records) != 3*tc.recipients {
				t.Fatalf("unexpected number of publishes: %d", len(records))
			}
			for batch := range slices.Chunk(records, tc.recipients) {
				slices.SortFunc(batch, func(a, b publishedOfflineRecord) int { return strings.Compare(a.partitionKey, b.partitionKey) })
			}
			ids := make([]string, len(records))
			for i, rec := range records {
				var env eventsv1.EventEnvelope
				if err := proto.Unmarshal(rec.value, &env); err != nil || uuid.Validate(env.EventId) != nil {
					t.Fatalf("publish %d: invalid UUID or envelope", i)
				}
				ids[i] = env.EventId
			}
			for i := range tc.recipients {
				if ids[i] != ids[i+tc.recipients] || ids[i] == ids[i+2*tc.recipients] || (i > 0 && ids[0] == ids[i]) {
					t.Fatalf("expected stable IDs per (message, recipient), got %v", ids)
				}
			}
		})
	}
}

func TestRouter_FirstOfflineFailureDoesNotStarveOtherRecipients(t *testing.T) {
	presence := &fakePresenceClient{sessions: map[uint64][]*presencev1.OnlineSession{4: {{UserId: 4, GatewayId: "gw", ConnId: "live"}}}}
	groups := &fakeGroupFetcher{members: map[uint64][]uint64{9: {1, 2, 3, 4}}}
	gw := &fakeGatewayClient{}
	pool := &fakeGatewayResolver{clients: map[string]gatewayv1.GatewayInternalServiceClient{"gw": gw}}
	pub := &fakeOfflinePublisher{err: errors.New("partition offline")}
	r := NewRouter(presence, groups, pool, nil, WithOfflinePushPublisher(pub))
	payload := mustMarshal(t, &eventsv1.MessageAcceptedEvent{TargetId: 9, Message: &commonv1.MessageItem{MsgId: 42, SenderId: 1, Seq: 1, ConversationId: "grp:9", ConvType: commonv1.ConversationType_CONVERSATION_TYPE_GROUP}})
	for i := range 4 {
		pub.failAt = 2*i + 1
		rec := kafka.Record{Topic: TopicMessageAccepted, Value: mustMarshal(t, &eventsv1.EventEnvelope{Payload: payload}), FinalAttempt: i == 3}
		if err := r.HandleRecord(t.Context(), rec); !errors.Is(err, pub.err) {
			t.Fatalf("failure not reported: %v", err)
		}
		got := pub.snapshot()
		if len(got) != 2*i+2 || got[2*i+1].partitionKey == got[2*i].partitionKey {
			t.Fatal("healthy recipient starved")
		}
	}
	if len(gw.allTargets()) != 1 {
		t.Fatal("expected one live frame")
	}
}

type slowPublisher struct{ tail chan struct{} }

func (p slowPublisher) Publish(ctx context.Context, _, key string, _ []byte) error {
	if key == "999" && ctx.Err() == nil {
		close(p.tail)
		return nil
	}
	<-ctx.Done()
	return ctx.Err()
}

func TestRouter_SlowOfflineBatchLeavesTimeForTailAndGateway(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	gw := &fakeGatewayClient{}
	pool := &fakeGatewayResolver{clients: map[string]gatewayv1.GatewayInternalServiceClient{"gw": gw}}
	pub := slowPublisher{tail: make(chan struct{})}
	r := NewRouter(nil, nil, pool, nil, WithOfflinePushPublisher(pub))
	ids := make([]uint64, offlinePublishBatchSize)
	for i := range ids {
		ids[i] = uint64(i + 2)
	}
	err := r.deliverMessage(ctx, &commonv1.MessageItem{MsgId: 42, SenderId: 1}, append(ids, 999), nil, map[string][]*gatewayv1.PushTarget{"gw": {{ConnId: "live"}}}, true)
	if !errors.Is(err, context.DeadlineExceeded) || len(gw.allTargets()) != 1 {
		t.Fatalf("missing failure or live frame: %v", err)
	}
	select {
	case <-pub.tail:
	default:
		t.Fatal("later batch starved")
	}
}

func mustMarshal(t *testing.T, msg proto.Message) []byte {
	t.Helper()
	raw, err := proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestRouter_InvalidRecordClassification(t *testing.T) {
	ctx := context.Background()
	presence := &fakePresenceClient{}
	r := NewRouter(presence, nil, nil, nil)
	if err := r.HandleRecord(ctx, kafka.Record{Topic: TopicMessageAccepted, Value: []byte{0xff}}); !errors.Is(err, kafka.ErrInvalidEnvelope) {
		t.Fatalf("malformed envelope: %v", err)
	}
	for topic, typ := range map[string]string{
		TopicMessageAccepted:  "im.message.accepted.v1",
		TopicMessageRecalled:  "im.message.recalled.v1",
		TopicConversationRead: "im.conversation.read.v1",
		TopicRelationEvents:   "im.relation.changed.v1",
	} {
		for _, test := range []struct {
			eventType string
			want      error
		}{
			{"im.push.offline.v1", kafka.ErrInvalidEvent}, // reject before decoding
			{typ, kafka.ErrInvalidPayload},
			{"", kafka.ErrInvalidPayload},
		} {
			env := &eventsv1.EventEnvelope{EventType: test.eventType, Payload: []byte{0xff}}
			if err := r.HandleRecord(ctx, kafka.Record{Topic: topic, Value: mustMarshal(t, env)}); !errors.Is(err, test.want) {
				t.Fatalf("topic=%s event_type=%q: expected %v, got %v", topic, test.eventType, test.want, err)
			}
		}
	}
	for _, tc := range []struct {
		topic, eventType string
		invalid          proto.Message
	}{
		{TopicMessageAccepted, "", &eventsv1.MessageAcceptedEvent{TargetId: 2}},
		{TopicMessageAccepted, "", &eventsv1.MessageAcceptedEvent{Message: &commonv1.MessageItem{
			MsgId: 42, Seq: 1, SenderId: 1, ConvType: commonv1.ConversationType_CONVERSATION_TYPE_GROUP, ConversationId: "grp:9",
		}}},
		{TopicMessageAccepted, "", &eventsv1.MessageAcceptedEvent{TargetId: 9, FanoutMode: 99, Message: &commonv1.MessageItem{
			MsgId: 42, Seq: 1, SenderId: 1, ConvType: commonv1.ConversationType_CONVERSATION_TYPE_GROUP, ConversationId: "grp:9",
		}}},
		{TopicMessageRecalled, EventTypeMessageRecalled, &eventsv1.MessageRecalledEvent{SenderId: 1, TargetId: 2}},
		{TopicConversationRead, "", &eventsv1.ConversationReadEvent{ConversationId: "c2c:1_2", PeerId: 1, ReadSeq: 2}},
		{TopicConversationRead, "", &eventsv1.ConversationReadEvent{ConversationId: "c2c:1_2", UserId: 2, PeerId: 1, ReadSeq: 2, ConvType: 99}},
		{TopicGroupEvents, EventTypeGroupMemberChanged, &eventsv1.GroupMemberChangedEvent{GroupId: 9, Action: "JOINED"}},
		{TopicGroupEvents, EventTypeGroupMemberChanged, &eventsv1.GroupMemberChangedEvent{GroupId: 9, Action: "JOINED", MemberIds: []uint64{0, 2}}},
		{TopicGroupEvents, EventTypeGroupMemberChanged, &eventsv1.GroupMemberChangedEvent{GroupId: 9, Action: "JOINED", MemberIds: []uint64{2}, FanoutMode: 99}},
		{TopicGroupEvents, EventTypeGroupScaleModeChanged, &eventsv1.GroupScaleModeChangedEvent{GroupId: 9, NewMode: 1, GroupVersion: -1}},
		{TopicRelationEvents, "", &eventsv1.RelationChangedEvent{FromUserId: 1, ToUserId: 2, Action: " "}},
		{TopicGroupEvents, EventTypeGroupMemberChanged, &eventsv1.GroupMemberChangedEvent{Action: "JOINED", MemberIds: []uint64{2}}},
		{TopicGroupEvents, EventTypeGroupScaleModeChanged, &eventsv1.GroupScaleModeChangedEvent{GroupId: 9}},
	} {
		env := &eventsv1.EventEnvelope{EventId: "evt", EventType: tc.eventType, Payload: []byte{0xff}}
		if err := r.HandleRecord(ctx, kafka.Record{Topic: tc.topic, Value: mustMarshal(t, env)}); !errors.Is(err, kafka.ErrInvalidPayload) {
			t.Fatalf("%T: expected invalid payload, got %v", tc.invalid, err)
		}
		env.Payload = mustMarshal(t, tc.invalid)
		if err := r.HandleRecord(ctx, kafka.Record{Topic: tc.topic, Value: mustMarshal(t, env)}); !errors.Is(err, kafka.ErrInvalidEvent) {
			t.Fatalf("%T: expected invalid fields, got %v", tc.invalid, err)
		}
	}
	future := &eventsv1.EventEnvelope{EventType: "im.group.future.v2", Payload: []byte{0xff}}
	if err := r.HandleRecord(ctx, kafka.Record{Topic: TopicGroupEvents, Value: mustMarshal(t, future)}); err != nil {
		t.Fatalf("unknown group event should not be decoded: %v", err)
	}
	if len(presence.queryBatchSize) != 0 {
		t.Fatal("invalid or unknown events must not be routed")
	}
}

func TestRouter_MessageRecalled_SingleAndGroup_PushesRecallNotify(t *testing.T) {
	const (
		uidA    uint64 = 1001
		uidB    uint64 = 1002
		uidC    uint64 = 1003
		groupID uint64 = 88001
	)
	presence := &fakePresenceClient{
		sessions: map[uint64][]*presencev1.OnlineSession{
			uidA: {{UserId: uidA, DeviceId: "dev-a", GatewayId: "gw-1", ConnId: "conn-a"}},
			uidB: {{UserId: uidB, DeviceId: "dev-b", GatewayId: "gw-2", ConnId: "conn-b"}},
			uidC: {{UserId: uidC, DeviceId: "dev-c", GatewayId: "gw-2", ConnId: "conn-c"}},
		},
	}
	groups := &fakeGroupFetcher{
		members: map[uint64][]uint64{groupID: {uidA, uidB, uidC}},
	}
	gw1 := &fakeGatewayClient{}
	gw2 := &fakeGatewayClient{}
	resolver := &fakeGatewayResolver{
		clients: map[string]gatewayv1.GatewayInternalServiceClient{"gw-1": gw1, "gw-2": gw2},
	}
	r := NewRouter(presence, groups, resolver, nil)

	// 1. Single chat recall -> pushes COMMAND_RECALL_NOTIFY to both sender (uidA) and target (uidB).
	singleRecalledBytes, _ := proto.Marshal(&eventsv1.MessageRecalledEvent{
		ConversationId: "c2c:1001_1002",
		ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
		TargetId:       uidB,
		MsgId:          77001,
		Seq:            9,
		SenderId:       uidA,
		OperatorId:     uidA,
		RecalledAtMs:   1700000100000,
	})
	singleEnvBytes, _ := proto.Marshal(&eventsv1.EventEnvelope{
		EventId:   "evt-recall-single-1",
		EventType: EventTypeMessageRecalled,
		Payload:   singleRecalledBytes,
	})
	if err := r.HandleRecord(context.Background(), kafka.Record{Topic: TopicMessageRecalled, Value: singleEnvBytes}); err != nil {
		t.Fatalf("HandleRecord single recall failed: %v", err)
	}

	if len(gw1.allTargets()) != 1 || gw1.allTargets()[0].ConnId != "conn-a" || gw1.allTargets()[0].Frame.Command != gatewayv1.Command_COMMAND_RECALL_NOTIFY {
		t.Fatalf("expected 1 COMMAND_RECALL_NOTIFY on gw-1 for conn-a, got %+v", gw1.allTargets())
	}
	if len(gw2.allTargets()) != 1 || gw2.allTargets()[0].ConnId != "conn-b" || gw2.allTargets()[0].Frame.Command != gatewayv1.Command_COMMAND_RECALL_NOTIFY {
		t.Fatalf("expected 1 COMMAND_RECALL_NOTIFY on gw-2 for conn-b, got %+v", gw2.allTargets())
	}
	var rn gatewayv1.RecallNotify
	if err := proto.Unmarshal(gw2.allTargets()[0].Frame.Payload, &rn); err != nil {
		t.Fatalf("unmarshal RecallNotify: %v", err)
	}
	if rn.ConversationId != "c2c:1001_1002" || rn.MsgId != 77001 || rn.Seq != 9 || rn.OperatorId != uidA || rn.RecalledAtMs != 1700000100000 {
		t.Fatalf("unexpected RecallNotify payload: %+v", &rn)
	}

	// 2. Group chat recall -> pushes COMMAND_RECALL_NOTIFY to all group members (uidA, uidB, uidC).
	gw1.batches = nil
	gw2.batches = nil
	grpRecalledBytes, _ := proto.Marshal(&eventsv1.MessageRecalledEvent{
		ConversationId: "grp:88001",
		ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_GROUP,
		TargetId:       groupID,
		MsgId:          77002,
		Seq:            21,
		SenderId:       uidB,
		OperatorId:     uidA,
		RecalledAtMs:   1700000200000,
	})
	grpEnvBytes, _ := proto.Marshal(&eventsv1.EventEnvelope{
		EventId:   "evt-recall-group-1",
		EventType: EventTypeMessageRecalled,
		Payload:   grpRecalledBytes,
	})
	if err := r.HandleRecord(context.Background(), kafka.Record{Topic: TopicMessageRecalled, Value: grpEnvBytes}); err != nil {
		t.Fatalf("HandleRecord group recall failed: %v", err)
	}
	if len(gw1.allTargets()) != 1 || len(gw2.allTargets()) != 2 {
		t.Fatalf("expected 1 target on gw-1 and 2 on gw-2 for group recall, got gw1=%d gw2=%d", len(gw1.allTargets()), len(gw2.allTargets()))
	}
	for _, tgt := range append(gw1.allTargets(), gw2.allTargets()...) {
		if tgt.Frame.Command != gatewayv1.Command_COMMAND_RECALL_NOTIFY {
			t.Fatalf("expected COMMAND_RECALL_NOTIFY, got %v", tgt.Frame.Command)
		}
		var grn gatewayv1.RecallNotify
		if err := proto.Unmarshal(tgt.Frame.Payload, &grn); err != nil || grn.MsgId != 77002 || grn.OperatorId != uidA {
			t.Fatalf("unexpected group RecallNotify: %+v err=%v", &grn, err)
		}
	}
}

func TestRouter_OfflinePush_GroupWrite_MuteAndOnlineFiltering(t *testing.T) {
	const groupID uint64 = 90001
	// 1001: sender (offline -> excluded as sender)
	// 1002: online on active gw-1 -> excluded from offline push
	// 1003: only has stale session on inactive gw-dead, unmuted -> MUST publish offline push
	// 1004: completely offline, muted -> MUST be skipped
	// 1005: completely offline, unmuted -> MUST publish offline push
	presence := &fakePresenceClient{
		sessions: map[uint64][]*presencev1.OnlineSession{
			1002: {{UserId: 1002, DeviceId: "dev-2", GatewayId: "gw-1", ConnId: "conn-2"}},
			1003: {{UserId: 1003, DeviceId: "dev-3", GatewayId: "gw-dead", ConnId: "conn-dead"}},
		},
	}
	groups := &fakeGroupFetcher{
		members: map[uint64][]uint64{groupID: {1001, 1002, 1003, 1004, 1005}},
		modes:   map[uint64]commonv1.FanoutMode{groupID: commonv1.FanoutMode_FANOUT_MODE_WRITE},
	}
	gw1 := &fakeGatewayClient{}
	resolver := &fakeGatewayResolver{
		clients: map[string]gatewayv1.GatewayInternalServiceClient{"gw-1": gw1},
	}
	muteFetcher := &fakeMuteFetcher{
		mutedByUser: map[uint64]bool{
			1003: false,
			1004: true,
			1005: false,
		},
	}
	offlinePub := &fakeOfflinePublisher{}

	r := NewRouter(
		presence,
		groups,
		resolver,
		nil,
		WithMuteStatusFetcher(muteFetcher),
		WithOfflinePushPublisher(offlinePub),
	)

	longText := strings.Repeat("你", 80)
	evBytes, _ := proto.Marshal(&eventsv1.MessageAcceptedEvent{
		Message: &commonv1.MessageItem{
			MsgId:          88801,
			ConversationId: "grp:90001",
			ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_GROUP,
			Seq:            5,
			SenderId:       1001,
			MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
			Payload: &commonv1.MessagePayload{
				Body: &commonv1.MessagePayload_Text{
					Text: &commonv1.TextBody{Content: longText},
				},
			},
		},
		TargetId:   groupID,
		FanoutMode: commonv1.FanoutMode_FANOUT_MODE_WRITE,
	})
	envBytes, _ := proto.Marshal(&eventsv1.EventEnvelope{
		EventId: "evt-offline-grp-1",
		TraceId: "trace-offline-1",
		Payload: evBytes,
	})

	if err := r.HandleRecord(context.Background(), kafka.Record{Topic: TopicMessageAccepted, Value: envBytes}); err != nil {
		t.Fatalf("HandleRecord failed: %v", err)
	}

	// Online user 1002 got pushed via gw-1
	if len(gw1.allTargets()) != 1 || gw1.allTargets()[0].ConnId != "conn-2" {
		t.Fatalf("expected 1 push on gw-1 for online user 1002, got %+v", gw1.allTargets())
	}

	// Only unmuted offline users 1003 and 1005 should receive offline push events
	recs := offlinePub.snapshot()
	if len(recs) != 2 {
		t.Fatalf("expected 2 offline push records (1003, 1005), got %d", len(recs))
	}

	gotUsers := make(map[uint64]*eventsv1.OfflinePushEvent)
	for _, rec := range recs {
		if rec.topic != TopicPushOffline {
			t.Fatalf("expected topic %s, got %s", TopicPushOffline, rec.topic)
		}
		var env eventsv1.EventEnvelope
		if err := proto.Unmarshal(rec.value, &env); err != nil {
			t.Fatalf("unmarshal EventEnvelope: %v", err)
		}
		if env.EventType != EventTypeOfflinePush || env.EventId == "" || env.AggregateId != rec.partitionKey {
			t.Fatalf("unexpected offline EventEnvelope: %+v key=%s", &env, rec.partitionKey)
		}
		var pushEv eventsv1.OfflinePushEvent
		if err := proto.Unmarshal(env.Payload, &pushEv); err != nil {
			t.Fatalf("unmarshal OfflinePushEvent: %v", err)
		}
		if pushEv.ConversationId != "grp:90001" || pushEv.MsgId != 88801 {
			t.Fatalf("unexpected OfflinePushEvent metadata: %+v", &pushEv)
		}
		if len([]rune(pushEv.Body)) != 64 {
			t.Fatalf("expected body truncated to 64 runes, got %d runes", len([]rune(pushEv.Body)))
		}
		gotUsers[pushEv.UserId] = &pushEv
	}

	if _, ok := gotUsers[1003]; !ok {
		t.Fatalf("expected offline push for user 1003 (dead gateway)")
	}
	if _, ok := gotUsers[1005]; !ok {
		t.Fatalf("expected offline push for user 1005 (offline unmuted)")
	}
	if _, ok := gotUsers[1004]; ok {
		t.Fatalf("muted user 1004 must NOT receive offline push")
	}
	if _, ok := gotUsers[1002]; ok {
		t.Fatalf("online user 1002 must NOT receive offline push")
	}
	if _, ok := gotUsers[1001]; ok {
		t.Fatalf("sender 1001 must NOT receive offline push")
	}
}

func TestRouter_OfflinePush_SingleChat_MediaBodiesAndMuteFallback(t *testing.T) {
	presence := &fakePresenceClient{
		sessions: map[uint64][]*presencev1.OnlineSession{
			1001: {{UserId: 1001, DeviceId: "dev-1", GatewayId: "gw-1", ConnId: "conn-1"}},
			// 1002 is completely offline
		},
	}
	gw1 := &fakeGatewayClient{}
	resolver := &fakeGatewayResolver{
		clients: map[string]gatewayv1.GatewayInternalServiceClient{"gw-1": gw1},
	}
	// Simulate conversation-svc error -> must degrade to unmuted and still publish offline push.
	muteFetcher := &fakeMuteFetcher{err: errors.New("conversation-svc unavailable")}
	offlinePub := &fakeOfflinePublisher{}

	r := NewRouter(
		presence,
		nil,
		resolver,
		nil,
		WithMuteStatusFetcher(muteFetcher),
		WithOfflinePushPublisher(offlinePub),
	)

	cases := []struct {
		name     string
		msgType  commonv1.MessageType
		payload  *commonv1.MessagePayload
		wantBody string
	}{
		{
			name:     "image",
			msgType:  commonv1.MessageType_MESSAGE_TYPE_IMAGE,
			payload:  &commonv1.MessagePayload{Body: &commonv1.MessagePayload_Image{Image: &commonv1.ImageBody{MediaId: "m1"}}},
			wantBody: "[图片]",
		},
		{
			name:     "voice",
			msgType:  commonv1.MessageType_MESSAGE_TYPE_VOICE,
			payload:  &commonv1.MessagePayload{Body: &commonv1.MessagePayload_Voice{Voice: &commonv1.VoiceBody{MediaId: "m2"}}},
			wantBody: "[语音]",
		},
		{
			name:     "file",
			msgType:  commonv1.MessageType_MESSAGE_TYPE_FILE,
			payload:  &commonv1.MessagePayload{Body: &commonv1.MessagePayload_File{File: &commonv1.FileBody{MediaId: "m3", FileName: "spec.pdf"}}},
			wantBody: "[文件]",
		},
	}

	for i, tc := range cases {
		evBytes, _ := proto.Marshal(&eventsv1.MessageAcceptedEvent{
			Message: &commonv1.MessageItem{
				MsgId:          uint64(50000 + i),
				ConversationId: "c2c:1001_1002",
				ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
				Seq:            uint64(i + 1),
				SenderId:       1001,
				MsgType:        tc.msgType,
				Payload:        tc.payload,
			},
			TargetId:       1002,
			SourceDeviceId: "dev-1",
		})
		envBytes, _ := proto.Marshal(&eventsv1.EventEnvelope{
			EventId: "evt-single-" + tc.name,
			Payload: evBytes,
		})
		if err := r.HandleRecord(context.Background(), kafka.Record{Topic: TopicMessageAccepted, Value: envBytes}); err != nil {
			t.Fatalf("HandleRecord %s failed: %v", tc.name, err)
		}
	}

	recs := offlinePub.snapshot()
	if len(recs) != len(cases) {
		t.Fatalf("expected %d offline push records, got %d", len(cases), len(recs))
	}
	for i, tc := range cases {
		if recs[i].partitionKey != "1002" {
			t.Fatalf("case %s: expected partitionKey 1002, got %s", tc.name, recs[i].partitionKey)
		}
		var env eventsv1.EventEnvelope
		_ = proto.Unmarshal(recs[i].value, &env)
		var pushEv eventsv1.OfflinePushEvent
		_ = proto.Unmarshal(env.Payload, &pushEv)
		if pushEv.UserId != 1002 || pushEv.Body != tc.wantBody {
			t.Fatalf("case %s: expected user=1002 body=%q, got user=%d body=%q", tc.name, tc.wantBody, pushEv.UserId, pushEv.Body)
		}
	}
}

func TestRouter_HandleBatch_CoalescesPresenceAndPushAndSplitsByteBudget(t *testing.T) {
	makeSingleRec := func(seq uint64, sender, target uint64, text string) kafka.Record {
		ev := &eventsv1.MessageAcceptedEvent{
			TargetId:       target,
			SourceDeviceId: "dev-sender-1",
			Message: &commonv1.MessageItem{
				MsgId:          9000 + seq,
				ConversationId: "c2c:1001_1002",
				ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
				Seq:            seq,
				SenderId:       sender,
				MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
				Payload:        &commonv1.MessagePayload{Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: text}}},
			},
		}
		env := &eventsv1.EventEnvelope{
			EventId:   "evt-" + uuid.NewString(),
			EventType: EventTypeMessageAccepted,
			Payload:   mustMarshal(t, ev),
		}
		return kafka.Record{Topic: TopicMessageAccepted, Offset: int64(seq), Value: mustMarshal(t, env)}
	}

	presence := &fakePresenceClient{
		sessions: map[uint64][]*presencev1.OnlineSession{
			1001: {
				{UserId: 1001, DeviceId: "dev-sender-1", GatewayId: "gw-1", ConnId: "conn-1a"},
				{UserId: 1001, DeviceId: "dev-sender-2", GatewayId: "gw-1", ConnId: "conn-1b"},
			},
			1002: {
				{UserId: 1002, DeviceId: "dev-peer-1", GatewayId: "gw-2", ConnId: "conn-2a"},
			},
			// 1003 is offline
		},
	}
	gw1 := &fakeGatewayClient{}
	gw2 := &fakeGatewayClient{}
	resolver := &fakeGatewayResolver{
		clients: map[string]gatewayv1.GatewayInternalServiceClient{"gw-1": gw1, "gw-2": gw2},
	}
	r := NewRouter(presence, nil, resolver, nil, WithOfflinePushPublisher(&fakeOfflinePublisher{}))

	// 1. Coalesce 3 online messages, stopping before offline message #4.
	recs := []kafka.Record{
		makeSingleRec(1, 1001, 1002, "m1"),
		makeSingleRec(2, 1001, 1002, "m2"),
		makeSingleRec(3, 1001, 1002, "m3"),
		makeSingleRec(4, 1001, 1003, "m4-offline"),
	}
	consumed := r.HandleBatch(context.Background(), recs)
	if consumed != 3 {
		t.Fatalf("expected 3 online records consumed before offline boundary, got %d", consumed)
	}
	if len(presence.queryBatchSize) != 1 {
		t.Fatalf("expected 1 coalesced presence query, got %d", len(presence.queryBatchSize))
	}
	if len(gw1.batches) != 1 || len(gw2.batches) != 1 {
		t.Fatalf("expected 1 BatchPush per gateway, got gw1=%d gw2=%d", len(gw1.batches), len(gw2.batches))
	}
	if len(gw1.allTargets()) != 3 || len(gw2.allTargets()) != 3 {
		t.Fatalf("expected 3 self-sync targets on gw-1 and 3 peer targets on gw-2, got %d/%d", len(gw1.allTargets()), len(gw2.allTargets()))
	}
	for i, tgt := range gw2.allTargets() {
		var push gatewayv1.PushMsg
		if err := proto.Unmarshal(tgt.Frame.Payload, &push); err != nil {
			t.Fatalf("unmarshal push %d: %v", i, err)
		}
		if push.Message.Seq != uint64(i+1) || push.IsSelfSync {
			t.Fatalf("target %d order/self-sync mismatch: seq=%d self=%v", i, push.Message.Seq, push.IsSelfSync)
		}
	}

	// 2. Presence error falls back cleanly (consumed=0).
	presence.err = errors.New("presence unavailable")
	if got := r.HandleBatch(context.Background(), recs[:2]); got != 0 {
		t.Fatalf("expected fallback consumed=0 on presence error, got %d", got)
	}
	presence.err = nil

	// 3. Oversized batch splits within 3 MiB gRPC byte budget (25 x 200 KiB = ~5 MiB -> >=2 RPCs).
	gw2.mu.Lock()
	gw2.batches = nil
	gw2.mu.Unlock()
	bigText := strings.Repeat("a", 200*1024)
	bigRecs := make([]kafka.Record, 25)
	for i := range bigRecs {
		bigRecs[i] = makeSingleRec(uint64(100+i), 1001, 1002, bigText)
	}
	if got := r.HandleBatch(context.Background(), bigRecs); got != 25 {
		t.Fatalf("expected all 25 large records consumed, got %d", got)
	}
	if len(gw2.batches) < 2 {
		t.Fatalf("expected byte budget to split 5 MiB BatchPush into >=2 RPCs, got %d", len(gw2.batches))
	}
	for i, b := range gw2.batches {
		if sz := proto.Size(b); sz > gatewayPushMaxBatchBytes+1024 {
			t.Fatalf("BatchPush %d size %d exceeded 3 MiB budget", i, sz)
		}
	}
}

