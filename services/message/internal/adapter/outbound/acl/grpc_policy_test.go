package acl_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	groupv1 "github.com/hxf/im-ddd/api/gen/go/group/v1"
	relationv1 "github.com/hxf/im-ddd/api/gen/go/relation/v1"
	"github.com/hxf/im-ddd/services/message/internal/adapter/outbound/acl"
	"github.com/hxf/im-ddd/services/message/internal/domain/model"
)

type mockRelationClient struct {
	relationv1.RelationServiceClient
	checkFn func(ctx context.Context, req *relationv1.CheckCanSendSingleRequest) (*relationv1.CheckCanSendSingleResponse, error)
}

func (m *mockRelationClient) CheckCanSendSingle(
	ctx context.Context,
	in *relationv1.CheckCanSendSingleRequest,
	_ ...grpc.CallOption,
) (*relationv1.CheckCanSendSingleResponse, error) {
	return m.checkFn(ctx, in)
}

type mockGroupClient struct {
	groupv1.GroupServiceClient
	checkFn func(ctx context.Context, req *groupv1.CheckCanSendGroupRequest) (*groupv1.CheckCanSendGroupResponse, error)
	roleFn  func(ctx context.Context, req *groupv1.GetMemberRoleRequest) (*groupv1.GetMemberRoleResponse, error)
}

func (m *mockGroupClient) CheckCanSendGroup(
	ctx context.Context,
	in *groupv1.CheckCanSendGroupRequest,
	_ ...grpc.CallOption,
) (*groupv1.CheckCanSendGroupResponse, error) {
	return m.checkFn(ctx, in)
}

func (m *mockGroupClient) GetMemberRole(
	ctx context.Context,
	in *groupv1.GetMemberRoleRequest,
	_ ...grpc.CallOption,
) (*groupv1.GetMemberRoleResponse, error) {
	return m.roleFn(ctx, in)
}

func TestGrpcPolicyChecker_SingleChat_BlockedAndAllowed(t *testing.T) {
	ctx := context.Background()
	convID, err := model.NewSingleConversationID(1001, 2002)
	if err != nil {
		t.Fatalf("NewSingleConversationID: %v", err)
	}

	// 1. Recipient blocked sender -> ErrSendForbidden with reason.
	relBlocked := &mockRelationClient{
		checkFn: func(_ context.Context, req *relationv1.CheckCanSendSingleRequest) (*relationv1.CheckCanSendSingleResponse, error) {
			if req.SenderId != 1001 || req.RecipientId != 2002 {
				t.Fatalf("unexpected request: %+v", req)
			}
			return &relationv1.CheckCanSendSingleResponse{
				Allowed: false,
				Reason:  "recipient has blocked sender",
			}, nil
		},
	}
	checker := acl.NewGrpcPolicyChecker(relBlocked, nil, time.Second)
	_, err = checker.CanSend(ctx, 1001, convID, model.ConvTypeSingle, 2002)
	if !errors.Is(err, model.ErrSendForbidden) {
		t.Fatalf("expected ErrSendForbidden, got %v", err)
	}
	if !strings.Contains(err.Error(), "recipient has blocked sender") {
		t.Fatalf("expected reason in error message, got %q", err.Error())
	}

	// 2. Allowed -> FanoutModeWrite.
	relAllowed := &mockRelationClient{
		checkFn: func(_ context.Context, _ *relationv1.CheckCanSendSingleRequest) (*relationv1.CheckCanSendSingleResponse, error) {
			return &relationv1.CheckCanSendSingleResponse{Allowed: true}, nil
		},
	}
	checker = acl.NewGrpcPolicyChecker(relAllowed, nil, time.Second)
	mode, err := checker.CanSend(ctx, 1001, convID, model.ConvTypeSingle, 2002)
	if err != nil {
		t.Fatalf("expected allowed single send, got %v", err)
	}
	if mode != model.FanoutModeWrite {
		t.Fatalf("expected FanoutModeWrite, got %v", mode)
	}

	// 3. Disabled (nil client) -> fallback AllowAll (FanoutModeWrite).
	disabledChecker := acl.NewGrpcPolicyChecker(nil, nil, 0)
	mode, err = disabledChecker.CanSend(ctx, 1001, convID, model.ConvTypeSingle, 2002)
	if err != nil || mode != model.FanoutModeWrite {
		t.Fatalf("expected fallback AllowAll Write, got mode=%v err=%v", mode, err)
	}
}

func TestGrpcPolicyChecker_GroupChat_MutedAndFanoutModes(t *testing.T) {
	ctx := context.Background()
	convID, err := model.NewGroupConversationID(90001)
	if err != nil {
		t.Fatalf("NewGroupConversationID: %v", err)
	}

	// 1. Muted in group -> ErrSendForbidden with reason.
	grpMuted := &mockGroupClient{
		checkFn: func(_ context.Context, req *groupv1.CheckCanSendGroupRequest) (*groupv1.CheckCanSendGroupResponse, error) {
			if req.GroupId != 90001 || req.SenderId != 1001 {
				t.Fatalf("unexpected request: %+v", req)
			}
			return &groupv1.CheckCanSendGroupResponse{
				Allowed: false,
				Reason:  "group is muted for all members",
			}, nil
		},
	}
	checker := acl.NewGrpcPolicyChecker(nil, grpMuted, time.Second)
	_, err = checker.CanSend(ctx, 1001, convID, model.ConvTypeGroup, 90001)
	if !errors.Is(err, model.ErrSendForbidden) {
		t.Fatalf("expected ErrSendForbidden, got %v", err)
	}
	if !strings.Contains(err.Error(), "group is muted for all members") {
		t.Fatalf("expected reason in error, got %q", err.Error())
	}

	// 2. Large group (> 500 members) -> FanoutModeRead.
	grpRead := &mockGroupClient{
		checkFn: func(_ context.Context, _ *groupv1.CheckCanSendGroupRequest) (*groupv1.CheckCanSendGroupResponse, error) {
			return &groupv1.CheckCanSendGroupResponse{
				Allowed:    true,
				FanoutMode: commonv1.FanoutMode_FANOUT_MODE_READ,
			}, nil
		},
	}
	checker = acl.NewGrpcPolicyChecker(nil, grpRead, time.Second)
	mode, err := checker.CanSend(ctx, 1001, convID, model.ConvTypeGroup, 90001)
	if err != nil {
		t.Fatalf("expected allowed large group send, got %v", err)
	}
	if mode != model.FanoutModeRead {
		t.Fatalf("expected FanoutModeRead, got %v", mode)
	}

	// 3. Normal group -> FanoutModeWrite.
	grpWrite := &mockGroupClient{
		checkFn: func(_ context.Context, _ *groupv1.CheckCanSendGroupRequest) (*groupv1.CheckCanSendGroupResponse, error) {
			return &groupv1.CheckCanSendGroupResponse{
				Allowed:    true,
				FanoutMode: commonv1.FanoutMode_FANOUT_MODE_WRITE,
			}, nil
		},
	}
	checker = acl.NewGrpcPolicyChecker(nil, grpWrite, time.Second)
	mode, err = checker.CanSend(ctx, 1001, convID, model.ConvTypeGroup, 90001)
	if err != nil || mode != model.FanoutModeWrite {
		t.Fatalf("expected FanoutModeWrite, got mode=%v err=%v", mode, err)
	}

	// 4. Disabled (nil group client) -> fallback AllowAll (FanoutModeWrite).
	disabledChecker := acl.NewGrpcPolicyChecker(nil, nil, 0)
	mode, err = disabledChecker.CanSend(ctx, 1001, convID, model.ConvTypeGroup, 90001)
	if err != nil || mode != model.FanoutModeWrite {
		t.Fatalf("expected fallback AllowAll Write, got mode=%v err=%v", mode, err)
	}
}

func TestGrpcPolicyChecker_ResolveGroupRoles(t *testing.T) {
	ctx := context.Background()
	calls := 0
	roles := map[uint64]*groupv1.GetMemberRoleResponse{
		1001: {IsMember: true, Role: commonv1.GroupRole_GROUP_ROLE_OWNER},
		1002: {IsMember: true, Role: commonv1.GroupRole_GROUP_ROLE_ADMIN},
		1003: {IsMember: true, Role: commonv1.GroupRole_GROUP_ROLE_MEMBER},
		1004: {IsMember: false, Role: commonv1.GroupRole_GROUP_ROLE_UNSPECIFIED},
	}

	grpMock := &mockGroupClient{
		roleFn: func(_ context.Context, req *groupv1.GetMemberRoleRequest) (*groupv1.GetMemberRoleResponse, error) {
			calls++
			if req.GroupId != 90001 {
				t.Fatalf("unexpected group_id=%d", req.GroupId)
			}
			if resp, ok := roles[req.UserId]; ok {
				return resp, nil
			}
			return &groupv1.GetMemberRoleResponse{IsMember: false}, nil
		},
	}

	checker := acl.NewGrpcPolicyChecker(nil, grpMock, time.Second)

	// Owner recalling Member's message
	opRole, senderRole, err := checker.ResolveGroupRoles(ctx, 90001, 1001, 1003)
	if err != nil {
		t.Fatalf("ResolveGroupRoles failed: %v", err)
	}
	if opRole != model.GroupRoleOwner || senderRole != model.GroupRoleMember {
		t.Fatalf("expected (Owner, Member), got (%v, %v)", opRole, senderRole)
	}
	if calls != 2 {
		t.Fatalf("expected 2 RPC calls, got %d", calls)
	}

	// Self-recall avoids duplicate RPC call
	calls = 0
	opRole, senderRole, err = checker.ResolveGroupRoles(ctx, 90001, 1002, 1002)
	if err != nil || opRole != model.GroupRoleAdmin || senderRole != model.GroupRoleAdmin {
		t.Fatalf("expected (Admin, Admin), got (%v, %v) err=%v", opRole, senderRole, err)
	}
	if calls != 1 {
		t.Fatalf("expected 1 RPC call when operator == sender, got %d", calls)
	}

	// Non-member returns GroupRoleUnspecified
	role, err := checker.GetGroupRole(ctx, 90001, 1004)
	if err != nil || role != model.GroupRoleUnspecified {
		t.Fatalf("expected GroupRoleUnspecified for non-member, got %v err=%v", role, err)
	}

	// Nil groupClient falls back to Member/Member
	disabled := acl.NewGrpcPolicyChecker(nil, nil, 0)
	opRole, senderRole, err = disabled.ResolveGroupRoles(ctx, 90001, 1001, 1003)
	if err != nil || opRole != model.GroupRoleMember || senderRole != model.GroupRoleMember {
		t.Fatalf("expected fallback (Member, Member), got (%v, %v) err=%v", opRole, senderRole, err)
	}
}
