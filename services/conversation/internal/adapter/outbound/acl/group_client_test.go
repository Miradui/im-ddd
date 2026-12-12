package acl_test

import (
	"context"
	"errors"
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
	listFn func(ctx context.Context, req *groupv1.ListMemberIDsRequest) (*groupv1.ListMemberIDsResponse, error)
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
