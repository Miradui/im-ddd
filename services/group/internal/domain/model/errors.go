package model

import "github.com/hxf/im-ddd/pkg/ddd"

var (
	ErrInvalidGroupID           = ddd.NewError("GROUP_INVALID_ID", "group_id must be positive")
	ErrInvalidUserID            = ddd.NewError("GROUP_INVALID_USER_ID", "user_id must be positive")
	ErrInvalidGroupName         = ddd.NewError("GROUP_INVALID_NAME", "group name must be between 1 and 64 characters")
	ErrInvalidGroupAvatar       = ddd.NewError("GROUP_INVALID_AVATAR", "group avatar exceeds 512 characters")
	ErrInvalidRole              = ddd.NewError("GROUP_INVALID_ROLE", "invalid group role")
	ErrInvalidMemberCount       = ddd.NewError("GROUP_INVALID_MEMBER_COUNT", "resulting member count cannot be negative")
	ErrGroupMemberLimitExceeded = ddd.NewError("GROUP_MEMBER_LIMIT_EXCEEDED", "group member count exceeds max_members")
	ErrGroupNotFound            = ddd.NewError("GROUP_NOT_FOUND", "group not found")
	ErrGroupDismissed           = ddd.NewError("GROUP_DISMISSED", "group has been dismissed")
	ErrMemberNotFound           = ddd.NewError("GROUP_MEMBER_NOT_FOUND", "group member not found")
	ErrPermissionDenied         = ddd.NewError("GROUP_PERMISSION_DENIED", "insufficient group permission")
	ErrNotGroupOwner            = ddd.NewError("GROUP_NOT_OWNER", "only group owner can perform this operation")
	ErrInvalidTransferTarget    = ddd.NewError("GROUP_INVALID_TRANSFER_TARGET", "new owner must be a different active member")
	ErrOwnerCannotLeave         = ddd.NewError("GROUP_OWNER_CANNOT_LEAVE", "owner must transfer ownership before leaving")
	ErrOptimisticLockConflict   = ddd.NewError("GROUP_OPTIMISTIC_LOCK_CONFLICT", "concurrent group modification detected, please retry")
)
