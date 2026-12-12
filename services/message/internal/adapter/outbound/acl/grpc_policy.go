package acl

import (
	"context"
	"fmt"
	"strings"
	"time"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	groupv1 "github.com/hxf/im-ddd/api/gen/go/group/v1"
	relationv1 "github.com/hxf/im-ddd/api/gen/go/relation/v1"
	"github.com/hxf/im-ddd/services/message/internal/domain/model"
	"github.com/hxf/im-ddd/services/message/internal/usecase/port/outbound"
)

// DefaultRPCTimeout bounds upstream ACL gRPC calls to prevent cascading latency spikes.
const DefaultRPCTimeout = 2 * time.Second

// Compile-time port conformance assertions.
var (
	_ outbound.SendPolicyChecker  = (*GrpcPolicyChecker)(nil)
	_ outbound.RecallRoleResolver = (*GrpcPolicyChecker)(nil)
)

// GrpcPolicyChecker is the Anti-Corruption Layer adapter translating upstream relation-svc
// and group-svc gRPC contracts into message-svc domain policies and group roles.
//
// Either client may be nil (e.g. when RELATION_ADDR / GROUP_ADDR is set to "disabled"),
// in which case that policy branch gracefully falls back to AllowAll semantics.
type GrpcPolicyChecker struct {
	relationClient relationv1.RelationServiceClient
	groupClient    groupv1.GroupServiceClient
	timeout        time.Duration
}

// NewGrpcPolicyChecker constructs a GrpcPolicyChecker with optional upstream gRPC clients.
func NewGrpcPolicyChecker(
	relationClient relationv1.RelationServiceClient,
	groupClient groupv1.GroupServiceClient,
	timeout time.Duration,
) *GrpcPolicyChecker {
	if timeout <= 0 {
		timeout = DefaultRPCTimeout
	}
	return &GrpcPolicyChecker{
		relationClient: relationClient,
		groupClient:    groupClient,
		timeout:        timeout,
	}
}

// CanSend validates single-chat and group-chat send eligibility via relation-svc / group-svc
// and returns the authoritative FanoutMode for downstream event propagation.
func (c *GrpcPolicyChecker) CanSend(
	ctx context.Context,
	senderID uint64,
	_ model.ConversationID,
	convType model.ConversationType,
	targetID uint64,
) (model.FanoutMode, error) {
	switch convType {
	case model.ConvTypeSingle:
		if c.relationClient == nil {
			return model.FanoutModeWrite, nil
		}
		callCtx, cancel := context.WithTimeout(ctx, c.timeout)
		defer cancel()

		resp, err := c.relationClient.CheckCanSendSingle(callCtx, &relationv1.CheckCanSendSingleRequest{
			SenderId:    senderID,
			RecipientId: targetID,
		})
		if err != nil {
			return model.FanoutModeUnspecified, fmt.Errorf("acl/relation CheckCanSendSingle: %w", err)
		}
		if !resp.GetAllowed() {
			if reason := strings.TrimSpace(resp.GetReason()); reason != "" {
				return model.FanoutModeUnspecified, model.ErrSendForbidden.WithMessage(reason)
			}
			return model.FanoutModeUnspecified, model.ErrSendForbidden
		}
		return model.FanoutModeWrite, nil

	case model.ConvTypeGroup:
		if c.groupClient == nil {
			return model.FanoutModeWrite, nil
		}
		callCtx, cancel := context.WithTimeout(ctx, c.timeout)
		defer cancel()

		resp, err := c.groupClient.CheckCanSendGroup(callCtx, &groupv1.CheckCanSendGroupRequest{
			GroupId:  targetID,
			SenderId: senderID,
		})
		if err != nil {
			return model.FanoutModeUnspecified, fmt.Errorf("acl/group CheckCanSendGroup: %w", err)
		}
		if !resp.GetAllowed() {
			if reason := strings.TrimSpace(resp.GetReason()); reason != "" {
				return model.FanoutModeUnspecified, model.ErrSendForbidden.WithMessage(reason)
			}
			return model.FanoutModeUnspecified, model.ErrSendForbidden
		}
		return fromProtoFanoutMode(resp.GetFanoutMode()), nil

	default:
		return model.FanoutModeUnspecified, model.ErrInvalidMessage.WithMessage("unsupported conversation type")
	}
}

// GetGroupRole queries group-svc for a single member's authoritative role within groupID.
func (c *GrpcPolicyChecker) GetGroupRole(ctx context.Context, groupID uint64, userID uint64) (model.GroupRole, error) {
	if c.groupClient == nil {
		return model.GroupRoleMember, nil
	}
	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	resp, err := c.groupClient.GetMemberRole(callCtx, &groupv1.GetMemberRoleRequest{
		GroupId: groupID,
		UserId:  userID,
	})
	if err != nil {
		return model.GroupRoleUnspecified, fmt.Errorf("acl/group GetMemberRole: %w", err)
	}
	if !resp.GetIsMember() {
		return model.GroupRoleUnspecified, nil
	}
	return fromProtoGroupRole(resp.GetRole()), nil
}

// ResolveGroupRoles resolves the operator's and original sender's group roles for recall authorization.
func (c *GrpcPolicyChecker) ResolveGroupRoles(
	ctx context.Context,
	groupID uint64,
	operatorID uint64,
	senderID uint64,
) (model.GroupRole, model.GroupRole, error) {
	if c.groupClient == nil {
		return model.GroupRoleMember, model.GroupRoleMember, nil
	}

	operatorRole, err := c.GetGroupRole(ctx, groupID, operatorID)
	if err != nil {
		return model.GroupRoleUnspecified, model.GroupRoleUnspecified, err
	}
	if operatorID == senderID {
		return operatorRole, operatorRole, nil
	}

	senderRole, err := c.GetGroupRole(ctx, groupID, senderID)
	if err != nil {
		return model.GroupRoleUnspecified, model.GroupRoleUnspecified, err
	}
	return operatorRole, senderRole, nil
}

func fromProtoFanoutMode(m commonv1.FanoutMode) model.FanoutMode {
	switch m {
	case commonv1.FanoutMode_FANOUT_MODE_READ:
		return model.FanoutModeRead
	default:
		return model.FanoutModeWrite
	}
}

func fromProtoGroupRole(r commonv1.GroupRole) model.GroupRole {
	switch r {
	case commonv1.GroupRole_GROUP_ROLE_OWNER:
		return model.GroupRoleOwner
	case commonv1.GroupRole_GROUP_ROLE_ADMIN:
		return model.GroupRoleAdmin
	case commonv1.GroupRole_GROUP_ROLE_MEMBER:
		return model.GroupRoleMember
	default:
		return model.GroupRoleUnspecified
	}
}
