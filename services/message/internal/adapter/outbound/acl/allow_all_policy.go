package acl

import (
	"context"

	"github.com/hxf/im-ddd/services/message/internal/domain/model"
	"github.com/hxf/im-ddd/services/message/internal/usecase/port/outbound"
)

// Compile-time port conformance assertions.
var (
	_ outbound.SendPolicyChecker  = (*AllowAllPolicyChecker)(nil)
	_ outbound.RecallRoleResolver = (*AllowAllPolicyChecker)(nil)
)

// AllowAllPolicyChecker is the M1 default Anti-Corruption Layer implementation that permits
// all sends in WriteFanout mode and treats group participants as ordinary members.
//
// In M2, this adapter can be replaced with zero changes to domain or usecase layers by an
// ACL implementation backed by relation-svc (CheckCanSendSingle) and group-svc (CheckCanSendGroup).
type AllowAllPolicyChecker struct{}

// NewAllowAllPolicyChecker creates an AllowAllPolicyChecker.
func NewAllowAllPolicyChecker() *AllowAllPolicyChecker {
	return &AllowAllPolicyChecker{}
}

// CanSend always permits sending and returns FanoutModeWrite in M1.
func (c *AllowAllPolicyChecker) CanSend(
	_ context.Context,
	_ uint64,
	_ model.ConversationID,
	_ model.ConversationType,
	_ uint64,
) (model.FanoutMode, error) {
	return model.FanoutModeWrite, nil
}

// ResolveGroupRoles defaults both operator and sender roles to GroupRoleMember in M1.
func (c *AllowAllPolicyChecker) ResolveGroupRoles(
	_ context.Context,
	_ uint64,
	_ uint64,
	_ uint64,
) (model.GroupRole, model.GroupRole, error) {
	return model.GroupRoleMember, model.GroupRoleMember, nil
}
