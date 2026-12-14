package acl_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	groupv1 "github.com/hxf/im-ddd/api/gen/go/group/v1"
	"github.com/hxf/im-ddd/services/conversation/internal/adapter/outbound/acl"
	"github.com/hxf/im-ddd/services/conversation/internal/domain/model"
)

type mockGroupServiceClient struct {
	groupv1.GroupServiceClient
	listFn               func(ctx context.Context, req *groupv1.ListMemberIDsRequest) (*groupv1.ListMemberIDsResponse, error)
	group                *groupv1.GroupInfo
	members              []*groupv1.GroupMemberInfo
	groupErr, membersErr error
}

func (m *mockGroupServiceClient) GetGroup(ctx context.Context, req *groupv1.GetGroupRequest, _ ...grpc.CallOption) (*groupv1.GetGroupResponse, error) {
	if _, ok := ctx.Deadline(); !ok || req.GetGroupId() != 9 {
		return nil, errors.New("unexpected group request")
	}
	return &groupv1.GetGroupResponse{Group: m.group}, m.groupErr
}

func (m *mockGroupServiceClient) ListGroupMembers(ctx context.Context, req *groupv1.ListGroupMembersRequest, _ ...grpc.CallOption) (*groupv1.ListGroupMembersResponse, error) {
	if _, ok := ctx.Deadline(); !ok || req.GetGroupId() != 9 {
		return nil, errors.New("unexpected member request")
	}
	return &groupv1.ListGroupMembersResponse{Members: m.members}, m.membersErr
}

func TestCurrentGroupSnapshot(t *testing.T) {
	upstream := errors.New("unavailable")
	for _, tc := range []struct {
		name   string
		change func(*mockGroupServiceClient)
		cause  error
	}{
		{"valid", nil, nil},
		{"group error", func(m *mockGroupServiceClient) { m.groupErr = upstream }, upstream},
		{"member error", func(m *mockGroupServiceClient) { m.membersErr = upstream }, upstream},
		{"wrong group", func(m *mockGroupServiceClient) { m.group.GroupId++ }, nil},
		{"unknown mode", func(m *mockGroupServiceClient) { m.group.FanoutMode = 0 }, nil},
		{"count changed", func(m *mockGroupServiceClient) { m.group.MemberCount++ }, nil},
		{"empty", func(m *mockGroupServiceClient) { m.group.MemberCount = 0; m.members = nil }, nil},
		{"zero user", func(m *mockGroupServiceClient) { m.members[1].UserId = 0 }, nil},
		{"duplicate user", func(m *mockGroupServiceClient) { m.members[1].UserId = 1 }, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &mockGroupServiceClient{
				group:   &groupv1.GroupInfo{GroupId: 9, FanoutMode: commonv1.FanoutMode_FANOUT_MODE_READ, MemberCount: 2},
				members: []*groupv1.GroupMemberInfo{{UserId: 1}, {UserId: 2}},
			}
			if tc.change != nil {
				tc.change(client)
			}
			ids, mode, err := acl.NewGroupDirectoryClient(client, 0).CurrentGroupSnapshot(t.Context(), 9)
			if tc.change == nil {
				if err != nil || mode != model.FanoutModeRead || !slices.Equal(ids, []uint64{1, 2}) {
					t.Fatalf("unexpected snapshot: ids=%v mode=%v err=%v", ids, mode, err)
				}
			} else if err == nil || ids != nil || mode != model.FanoutModeUnspecified || tc.cause != nil && !errors.Is(err, tc.cause) {
				t.Fatalf("expected snapshot failure: ids=%v mode=%v err=%v", ids, mode, err)
			}
		})
	}
}

func (m *mockGroupServiceClient) ListMemberIDs(
	ctx context.Context,
	in *groupv1.ListMemberIDsRequest,
	_ ...grpc.CallOption,
) (*groupv1.ListMemberIDsResponse, error) {
	return m.listFn(ctx, in)
}

func TestGroupDirectoryClient_ListGroupMemberIDs(t *testing.T) {
	ctx := context.Background()

	// Normal group WriteFanout
	mockClient := &mockGroupServiceClient{
		listFn: func(_ context.Context, req *groupv1.ListMemberIDsRequest) (*groupv1.ListMemberIDsResponse, error) {
			if req.GroupId != 90001 {
				t.Fatalf("unexpected group_id=%d", req.GroupId)
			}
			return &groupv1.ListMemberIDsResponse{
				MemberIds:  []uint64{1003, 1001, 1002},
				FanoutMode: commonv1.FanoutMode_FANOUT_MODE_WRITE,
			}, nil
		},
	}
	dir := acl.NewGroupDirectoryClient(mockClient, time.Second)
	ids, mode, err := dir.ListGroupMemberIDs(ctx, 90001)
	if err != nil {
		t.Fatalf("ListGroupMemberIDs failed: %v", err)
	}
	if mode != model.FanoutModeWrite || len(ids) != 3 {
		t.Fatalf("unexpected result: mode=%v ids=%v", mode, ids)
	}

	// Large group ReadFanout
	mockClient.listFn = func(_ context.Context, _ *groupv1.ListMemberIDsRequest) (*groupv1.ListMemberIDsResponse, error) {
		return &groupv1.ListMemberIDsResponse{
			MemberIds:  []uint64{1001},
			FanoutMode: commonv1.FanoutMode_FANOUT_MODE_READ,
		}, nil
	}
	_, mode, err = dir.ListGroupMemberIDs(ctx, 90001)
	if err != nil || mode != model.FanoutModeRead {
		t.Fatalf("expected FanoutModeRead, got mode=%v err=%v", mode, err)
	}

	// Upstream error propagates
	mockClient.listFn = func(_ context.Context, _ *groupv1.ListMemberIDsRequest) (*groupv1.ListMemberIDsResponse, error) {
		return nil, errors.New("upstream unavailable")
	}
	if _, _, err := dir.ListGroupMemberIDs(ctx, 90001); err == nil {
		t.Fatalf("expected error on upstream failure")
	}

	// Nil client degrades safely
	disabled := acl.NewGroupDirectoryClient(nil, 0)
	ids, mode, err = disabled.ListGroupMemberIDs(ctx, 90001)
	if err != nil || mode != model.FanoutModeWrite || len(ids) != 0 {
		t.Fatalf("expected graceful fallback, got ids=%v mode=%v err=%v", ids, mode, err)
	}
}
