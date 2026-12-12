package acl

import (
	"context"
	"fmt"

	conversationv1 "github.com/hxf/im-ddd/api/gen/go/conversation/v1"
	"github.com/hxf/im-ddd/services/search/internal/usecase/port/outbound"
)

// ConversationAccessClient adapts conversation-svc gRPC to outbound.ConversationAccessACL.
type ConversationAccessClient struct {
	client conversationv1.ConversationServiceClient
}

var _ outbound.ConversationAccessACL = (*ConversationAccessClient)(nil)

// NewConversationAccessClient creates an ACL client backed by conversation-svc.
func NewConversationAccessClient(client conversationv1.ConversationServiceClient) *ConversationAccessClient {
	return &ConversationAccessClient{client: client}
}

// ListAccessibleConversations fetches all conversations accessible to userID and their min_visible_seq watermarks.
func (c *ConversationAccessClient) ListAccessibleConversations(ctx context.Context, userID uint64) (map[string]uint64, error) {
	if c == nil || c.client == nil {
		return nil, fmt.Errorf("search/acl: conversation client not initialized")
	}
	resp, err := c.client.ListUserAccessibleConversations(ctx, &conversationv1.ListUserAccessibleConversationsRequest{
		UserId: userID,
	})
	if err != nil {
		return nil, fmt.Errorf("search/acl: ListUserAccessibleConversations(%d): %w", userID, err)
	}
	convs := resp.GetConversations()
	out := make(map[string]uint64, len(convs))
	for _, item := range convs {
		if item == nil || item.GetConversationId() == "" {
			continue
		}
		out[item.GetConversationId()] = item.GetMinVisibleSeq()
	}
	return out, nil
}
