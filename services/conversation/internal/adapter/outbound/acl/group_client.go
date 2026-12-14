package acl

import (
	"context"
	"fmt"
	"time"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	groupv1 "github.com/hxf/im-ddd/api/gen/go/group/v1"
	"github.com/hxf/im-ddd/services/conversation/internal/domain/model"
	"github.com/hxf/im-ddd/services/conversation/internal/usecase/port/outbound"
)

// DefaultRPCTimeout bounds outbound group-svc gRPC calls.
const DefaultRPCTimeout = 2 * time.Second

var _ outbound.GroupDirectory = (*GroupDirectoryClient)(nil)

// GroupDirectoryClient adapts group-svc gRPC ListMemberIDs to the outbound.GroupDirectory port.
type GroupDirectoryClient struct {
	client  groupv1.GroupServiceClient
	timeout time.Duration
}

// NewGroupDirectoryClient constructs a GroupDirectoryClient. A nil client gracefully degrades
// to returning an empty member list in WriteFanout mode.
func NewGroupDirectoryClient(client groupv1.GroupServiceClient, timeout time.Duration) *GroupDirectoryClient {
	if timeout <= 0 {
		timeout = DefaultRPCTimeout
	}
	return &GroupDirectoryClient{
		client:  client,
		timeout: timeout,
	}
}

// ListGroupMemberIDs fetches active member IDs and authoritative FanoutMode for groupID.
func (c *GroupDirectoryClient) ListGroupMemberIDs(ctx context.Context, groupID uint64) ([]uint64, model.FanoutMode, error) {
	if c.client == nil {
		return nil, model.FanoutModeWrite, nil
	}
	if groupID == 0 {
		return nil, model.FanoutModeWrite, model.ErrInvalidConversationID
	}

	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	resp, err := c.client.ListMemberIDs(callCtx, &groupv1.ListMemberIDsRequest{
		GroupId: groupID,
	})
	if err != nil {
		return nil, model.FanoutModeUnspecified, fmt.Errorf("acl/group ListMemberIDs group_id=%d: %w", groupID, err)
	}

	memberIDs := make([]uint64, len(resp.GetMemberIds()))
	copy(memberIDs, resp.GetMemberIds())
	return memberIDs, fromProtoFanoutMode(resp.GetFanoutMode()), nil
}

// CurrentGroupSnapshot bypasses the member cache for the one-time legacy reconciliation.
func (c *GroupDirectoryClient) CurrentGroupSnapshot(ctx context.Context, groupID uint64) ([]uint64, model.FanoutMode, error) {
	if groupID == 0 {
		return nil, 0, model.ErrInvalidConversationID
	}
	if c.client == nil {
		return nil, 0, fmt.Errorf("acl/group: missing client for group %d", groupID)
	}
	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	resp, err := c.client.GetGroup(callCtx, &groupv1.GetGroupRequest{GroupId: groupID})
	if err != nil {
		return nil, 0, fmt.Errorf("acl/group GetGroup group_id=%d: %w", groupID, err)
	}
	group := resp.GetGroup()
	if group.GetGroupId() != groupID {
		return nil, 0, fmt.Errorf("acl/group: mismatched snapshot for group %d", groupID)
	}
	mode := group.GetFanoutMode()
	if mode != commonv1.FanoutMode_FANOUT_MODE_READ && mode != commonv1.FanoutMode_FANOUT_MODE_WRITE {
		return nil, 0, fmt.Errorf("acl/group: invalid mode for group %d", groupID)
	}
	members, err := c.client.ListGroupMembers(callCtx, &groupv1.ListGroupMembersRequest{GroupId: groupID})
	if err != nil {
		return nil, 0, fmt.Errorf("acl/group ListGroupMembers group_id=%d: %w", groupID, err)
	}
	if len(members.GetMembers()) == 0 || len(members.GetMembers()) != int(group.GetMemberCount()) {
		return nil, 0, fmt.Errorf("acl/group: inconsistent member snapshot for group %d", groupID)
	}
	ids := make([]uint64, 0, len(members.GetMembers()))
	seen := make(map[uint64]struct{}, cap(ids))
	for _, member := range members.GetMembers() {
		uid := member.GetUserId()
		if _, duplicate := seen[uid]; uid == 0 || duplicate {
			return nil, 0, fmt.Errorf("acl/group: invalid member snapshot for group %d", groupID)
		}
		seen[uid] = struct{}{}
		ids = append(ids, uid)
	}
	return ids, fromProtoFanoutMode(mode), nil
}

func fromProtoFanoutMode(m commonv1.FanoutMode) model.FanoutMode {
	switch m {
	case commonv1.FanoutMode_FANOUT_MODE_READ:
		return model.FanoutModeRead
	default:
		return model.FanoutModeWrite
	}
}
