package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestComputeOrphanPlan_ProtectsReadyAndRecentAndFindsOrphans(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	grace := time.Hour

	rows := []MediaRow{
		{MediaID: "m-ready", ObjectKey: "2026/ready.png", Status: 2, CreatedAt: now.Add(-48 * time.Hour)},
		{MediaID: "m-uploading-fresh", ObjectKey: "2026/fresh-up.png", Status: 1, CreatedAt: now.Add(-15 * time.Minute)},
		{MediaID: "m-uploading-stale", ObjectKey: "2026/stale-up.png", Status: 1, CreatedAt: now.Add(-3 * time.Hour)},
		{MediaID: "m-failed", ObjectKey: "2026/failed.png", Status: 3, CreatedAt: now.Add(-5 * time.Hour)},
	}
	objects := []StorageObject{
		{Key: "2026/ready.png", Size: 100, LastModified: now.Add(-48 * time.Hour)},
		{Key: "2026/fresh-up.png", Size: 200, LastModified: now.Add(-15 * time.Minute)},
		{Key: "2026/stale-up.png", Size: 300, LastModified: now.Add(-3 * time.Hour)},
		{Key: "2026/recent-unlinked.png", Size: 50, LastModified: now.Add(-10 * time.Minute)},
		{Key: "2026/old-orphan.png", Size: 999, LastModified: now.Add(-4 * time.Hour)},
	}

	plan := ComputeOrphanPlan(rows, objects, now, grace)
	if plan.TotalObjects != 5 {
		t.Fatalf("TotalObjects=%d want 5", plan.TotalObjects)
	}
	if plan.ReferencedObjects != 2 {
		t.Fatalf("ReferencedObjects=%d want 2", plan.ReferencedObjects)
	}
	if plan.ProtectedRecent != 1 {
		t.Fatalf("ProtectedRecent=%d want 1", plan.ProtectedRecent)
	}
	if len(plan.OrphanObjectKeys) != 2 || plan.OrphanObjectKeys[0] != "2026/stale-up.png" || plan.OrphanObjectKeys[1] != "2026/old-orphan.png" {
		t.Fatalf("unexpected OrphanObjectKeys=%v", plan.OrphanObjectKeys)
	}
	if len(plan.StaleUploadingIDs) != 1 || plan.StaleUploadingIDs[0] != "m-uploading-stale" {
		t.Fatalf("unexpected StaleUploadingIDs=%v", plan.StaleUploadingIDs)
	}
}

func TestBuildOpenSearchBulkPayload_NeverResurrectsRecalledText(t *testing.T) {
	normal := SearchDocRecord{
		ID:             101,
		ConversationID: "c2c:1_2",
		ConvType:       1,
		Seq:            1,
		SenderID:       1,
		ClientMsgID:    "cm-1",
		MsgType:        1,
		Status:         1,
		CreatedAtMs:    1700000000000,
	}
	normal.Payload.Text = &struct {
		Content string `bson:"content"`
	}{Content: "hello search"}

	recalled := SearchDocRecord{
		ID:             102,
		ConversationID: "c2c:1_2",
		ConvType:       1,
		Seq:            2,
		SenderID:       1,
		ClientMsgID:    "cm-2",
		MsgType:        1,
		Status:         2, // RECALLED
		CreatedAtMs:    1700000001000,
	}
	recalled.Payload.Text = &struct {
		Content string `bson:"content"`
	}{Content: "top-secret-must-not-appear"}

	raw, indexed, tombstones := BuildOpenSearchBulkPayload("im_messages_v1", []SearchDocRecord{normal, recalled})
	if indexed != 1 || tombstones != 1 {
		t.Fatalf("indexed=%d tombstones=%d want 1,1", indexed, tombstones)
	}
	text := string(raw)
	if strings.Contains(text, "top-secret-must-not-appear") {
		t.Fatalf("recalled content leaked into bulk payload: %s", text)
	}
	lines := strings.Split(strings.TrimSpace(text), "\n")
	if len(lines) != 4 {
		t.Fatalf("expected 4 NDJSON lines, got %d", len(lines))
	}
	var tombDoc map[string]any
	if err := json.Unmarshal([]byte(lines[3]), &tombDoc); err != nil {
		t.Fatalf("unmarshal tombstone doc: %v", err)
	}
	if tombDoc["recalled"] != true {
		t.Fatalf("expected recalled=true tombstone, got %+v", tombDoc)
	}
}
