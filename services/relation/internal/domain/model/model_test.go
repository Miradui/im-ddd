package model_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hxf/im-ddd/services/relation/internal/domain/event"
	"github.com/hxf/im-ddd/services/relation/internal/domain/model"
)

func TestFriendRequestLifecycleAndInvariants(t *testing.T) {
	now := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)

	// Cannot send friend request to self.
	if _, err := model.NewFriendRequest("ev-1", 1001, 10, 10, "hi", now); !errors.Is(err, model.ErrCannotAddSelf) {
		t.Fatalf("expected ErrCannotAddSelf, got %v", err)
	}

	// Reject zero user IDs and oversized message.
	if _, err := model.NewFriendRequest("ev-1", 1001, 0, 20, "hi", now); !errors.Is(err, model.ErrInvalidUserID) {
		t.Fatalf("expected ErrInvalidUserID, got %v", err)
	}
	if _, err := model.NewFriendRequest("ev-1", 1001, 10, 20, strings.Repeat("a", 256), now); !errors.Is(err, model.ErrInvalidRequestMessage) {
		t.Fatalf("expected ErrInvalidRequestMessage, got %v", err)
	}

	// Valid creation records FRIEND_REQUEST event targeted at recipient.
	req, err := model.NewFriendRequest("ev-req", 1001, 10, 20, " hello ", now)
	if err != nil {
		t.Fatalf("unexpected NewFriendRequest error: %v", err)
	}
	if req.Status != model.FriendRequestStatusPending || req.Status.String() != "PENDING" {
		t.Fatalf("expected PENDING status, got %v", req.Status)
	}
	if req.Message != "hello" {
		t.Fatalf("expected trimmed message, got %q", req.Message)
	}
	evs := req.PullEvents()
	if len(evs) != 1 {
		t.Fatalf("expected 1 domain event, got %d", len(evs))
	}
	ev, ok := evs[0].(event.RelationChangedDomainEvent)
	if !ok || ev.Action != event.ActionFriendRequest || ev.FromUserID != 10 || ev.ToUserID != 20 || ev.TargetUserID != 20 {
		t.Fatalf("unexpected event: %+v", evs[0])
	}

	// Only recipient (to_uid=20) may decide.
	if err := req.Decide("ev-bad", 10, true, now.Add(time.Minute)); !errors.Is(err, model.ErrNotRequestRecipient) {
		t.Fatalf("expected ErrNotRequestRecipient for sender, got %v", err)
	}
	if err := req.Decide("ev-bad2", 99, true, now.Add(time.Minute)); !errors.Is(err, model.ErrNotRequestRecipient) {
		t.Fatalf("expected ErrNotRequestRecipient for stranger, got %v", err)
	}

	// Accept transitions to ACCEPTED and records FRIEND_ACCEPTED.
	if err := req.Decide("ev-acc", 20, true, now.Add(2*time.Minute)); err != nil {
		t.Fatalf("unexpected Decide(accept) error: %v", err)
	}
	if req.Status != model.FriendRequestStatusAccepted || req.Status.String() != "ACCEPTED" {
		t.Fatalf("expected ACCEPTED, got %v", req.Status)
	}
	accEvs := req.PullEvents()
	if len(accEvs) != 1 {
		t.Fatalf("expected 1 accept event, got %d", len(accEvs))
	}
	accEv := accEvs[0].(event.RelationChangedDomainEvent)
	if accEv.Action != event.ActionFriendAccepted || accEv.TargetUserID != 10 {
		t.Fatalf("unexpected accept event: %+v", accEv)
	}

	// Cannot decide again once ACCEPTED.
	if err := req.Decide("ev-dup", 20, false, now.Add(3*time.Minute)); !errors.Is(err, model.ErrRequestAlreadyDecided) {
		t.Fatalf("expected ErrRequestAlreadyDecided, got %v", err)
	}

	// Reject path transitions PENDING -> REJECTED and cannot be decided again.
	req2, err := model.NewFriendRequest("ev-req2", 1002, 11, 22, "hey", now)
	if err != nil {
		t.Fatalf("unexpected NewFriendRequest error: %v", err)
	}
	req2.PullEvents()
	if err := req2.Decide("ev-rej", 22, false, now.Add(time.Minute)); err != nil {
		t.Fatalf("unexpected Decide(reject) error: %v", err)
	}
	if req2.Status != model.FriendRequestStatusRejected || req2.Status.String() != "REJECTED" {
		t.Fatalf("expected REJECTED, got %v", req2.Status)
	}
	if len(req2.PullEvents()) != 0 {
		t.Fatalf("expected no outbox event on reject")
	}
	if err := req2.Decide("ev-again", 22, true, now.Add(2*time.Minute)); !errors.Is(err, model.ErrRequestAlreadyDecided) {
		t.Fatalf("expected ErrRequestAlreadyDecided after reject, got %v", err)
	}
}

func TestContactRelationOperationsAndSendPolicy(t *testing.T) {
	now := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)

	if _, err := model.NewContactRelation(10, 10, now); !errors.Is(err, model.ErrCannotAddSelf) {
		t.Fatalf("expected ErrCannotAddSelf, got %v", err)
	}

	// Nil relation checks.
	if allowed, reason := model.CheckCanSendSinglePolicy(nil, false); !allowed || reason != "" {
		t.Fatalf("expected allowed when nil relation and requireFriend=false, got (%v, %q)", allowed, reason)
	}
	if allowed, reason := model.CheckCanSendSinglePolicy(nil, true); allowed || reason != "not friends" {
		t.Fatalf("expected not friends when nil relation and requireFriend=true, got (%v, %q)", allowed, reason)
	}

	rel, err := model.NewContactRelation(20, 10, now)
	if err != nil {
		t.Fatalf("unexpected NewContactRelation error: %v", err)
	}

	rel.EstablishFriend(now.Add(time.Second))
	if !rel.IsFriend {
		t.Fatalf("expected IsFriend=true")
	}
	if allowed, reason := model.CheckCanSendSinglePolicy(rel, true); !allowed || reason != "" {
		t.Fatalf("expected allowed for friend, got (%v, %q)", allowed, reason)
	}

	// Block overrides friendship.
	rel.Block("ev-blk", now.Add(2*time.Second))
	if !rel.IsBlocked {
		t.Fatalf("expected IsBlocked=true")
	}
	if allowed, reason := model.CheckCanSendSinglePolicy(rel, false); allowed || reason != "blocked by recipient" {
		t.Fatalf("expected blocked by recipient, got (%v, %q)", allowed, reason)
	}
	if allowed, reason := model.CheckCanSendSinglePolicy(rel, true); allowed || reason != "blocked by recipient" {
		t.Fatalf("expected blocked by recipient even when requireFriend=true, got (%v, %q)", allowed, reason)
	}

	// Unblock restores permission.
	rel.Unblock("ev-unblk", now.Add(3*time.Second))
	if rel.IsBlocked {
		t.Fatalf("expected IsBlocked=false")
	}
	if allowed, reason := model.CheckCanSendSinglePolicy(rel, true); !allowed || reason != "" {
		t.Fatalf("expected allowed after unblock, got (%v, %q)", allowed, reason)
	}

	// Remove friend blocks when requireFriend=true, still allows when requireFriend=false.
	rel.RemoveFriend("ev-rm", now.Add(4*time.Second))
	if rel.IsFriend {
		t.Fatalf("expected IsFriend=false")
	}
	if allowed, reason := model.CheckCanSendSinglePolicy(rel, true); allowed || reason != "not friends" {
		t.Fatalf("expected not friends after removal, got (%v, %q)", allowed, reason)
	}
	if allowed, reason := model.CheckCanSendSinglePolicy(rel, false); !allowed || reason != "" {
		t.Fatalf("expected allowed when requireFriend=false, got (%v, %q)", allowed, reason)
	}

	evs := rel.PullEvents()
	if len(evs) != 3 {
		t.Fatalf("expected 3 events (BLOCKED, UNBLOCKED, FRIEND_REMOVED), got %d", len(evs))
	}
	actions := []string{
		evs[0].(event.RelationChangedDomainEvent).Action,
		evs[1].(event.RelationChangedDomainEvent).Action,
		evs[2].(event.RelationChangedDomainEvent).Action,
	}
	want := []string{event.ActionBlocked, event.ActionUnblocked, event.ActionFriendRemoved}
	for i := range want {
		if actions[i] != want[i] {
			t.Fatalf("event[%d]: want %s, got %s", i, want[i], actions[i])
		}
	}
}
