//go:build e2e

package e2e

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
)

func TestM3_MediaInstantUploadRecallSearchAndOfflinePush(t *testing.T) {
	alice := registerAndLogin(t, "m3_alice", "dev-m3-a")
	bob := registerAndLogin(t, "m3_bob", "dev-m3-b")
	charlie := registerAndLogin(t, "m3_charlie", "dev-m3-c") // unrelated user to verify zero search leakage
	convID := singleConvID(alice.UserID, bob.UserID)

	wsAlice := dialAndAuth(t, gw1URL(), alice)
	defer wsAlice.close()
	wsBob := dialAndAuth(t, gw2URL(), bob)
	defer wsBob.close()

	// =========================================================================
	// Part 1: Media ACL Guard + MinIO Presigned PUT/GET + SHA256 Instant Upload
	// =========================================================================

	// 1a. Sending an unready/nonexistent media_id must be rejected by message-svc ACL without consuming seq!
	wsAlice.sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, "fake-media", &gatewayv1.SendMsgReq{
		ClientMsgId:    "fake-media-" + uuid.NewString(),
		ConversationId: convID,
		ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
		TargetId:       bob.UserID,
		MsgType:        commonv1.MessageType_MESSAGE_TYPE_IMAGE,
		Payload: &commonv1.MessagePayload{
			Body: &commonv1.MessagePayload_Image{
				Image: &commonv1.ImageBody{
					MediaId:   "00000000-0000-0000-0000-000000000000",
					Width:     100,
					Height:    100,
					MimeType:  "image/png",
					SizeBytes: 128,
				},
			},
		},
	})
	fakeErr := wsAlice.waitError(5 * time.Second)
	if fakeErr.Code < 400 {
		t.Fatalf("expected 4xx error for unready media_id, got %+v", fakeErr)
	}

	// 1b. Presigned upload to real MinIO + CompleteUpload + Download verification
	imgBytes := []byte("fake-png-binary-payload-" + uuid.NewString())
	sum := sha256.Sum256(imgBytes)
	shaHex := hex.EncodeToString(sum[:])

	var presign1 struct {
		MediaID    string `json:"media_id"`
		InstantHit bool   `json:"instant_hit"`
		UploadURL  string `json:"upload_url"`
	}
	httpJSON(t, http.MethodPost, "/api/v1/media/presign", alice.AccessToken, map[string]any{
		"kind":       "image",
		"file_name":  "arch.png",
		"mime_type":  "image/png",
		"size_bytes": len(imgBytes),
		"sha256":     shaHex,
	}, &presign1)
	if presign1.MediaID == "" || presign1.InstantHit || presign1.UploadURL == "" {
		t.Fatalf("expected fresh presigned upload URL, got %+v", presign1)
	}

	putReq, err := http.NewRequest(http.MethodPut, presign1.UploadURL, bytes.NewReader(imgBytes))
	if err != nil {
		t.Fatalf("new PUT req: %v", err)
	}
	putReq.Header.Set("Content-Type", "image/png")
	putResp, err := http.DefaultClient.Do(putReq)
	if err != nil {
		t.Fatalf("MinIO PUT failed: %v", err)
	}
	putResp.Body.Close()
	if putResp.StatusCode < 200 || putResp.StatusCode >= 300 {
		t.Fatalf("MinIO PUT returned HTTP %d", putResp.StatusCode)
	}

	httpJSON(t, http.MethodPost, "/api/v1/media/"+presign1.MediaID+"/complete", alice.AccessToken, map[string]any{
		"meta_json": map[string]any{"width": 640, "height": 480},
	}, nil)

	// Verify presigned GET returns exact uploaded bytes
	var dlResp struct {
		DownloadURL string `json:"download_url"`
	}
	httpJSON(t, http.MethodGet, "/api/v1/media/"+presign1.MediaID+"/url", bob.AccessToken, nil, &dlResp)
	getResp, err := http.Get(dlResp.DownloadURL)
	if err != nil {
		t.Fatalf("MinIO GET failed: %v", err)
	}
	gotBytes, _ := io.ReadAll(getResp.Body)
	getResp.Body.Close()
	if !bytes.Equal(gotBytes, imgBytes) {
		t.Fatalf("downloaded bytes mismatch: got %d bytes, want %d", len(gotBytes), len(imgBytes))
	}

	// 1c. Instant upload (SHA256 dedup hit!)
	var presign2 struct {
		MediaID    string `json:"media_id"`
		InstantHit bool   `json:"instant_hit"`
		UploadURL  string `json:"upload_url"`
	}
	httpJSON(t, http.MethodPost, "/api/v1/media/presign", bob.AccessToken, map[string]any{
		"kind":       "image",
		"file_name":  "copy.png",
		"mime_type":  "image/png",
		"size_bytes": len(imgBytes),
		"sha256":     shaHex,
	}, &presign2)
	if !presign2.InstantHit || presign2.MediaID == "" {
		t.Fatalf("expected instant_hit=true for identical sha256, got %+v", presign2)
	}

	// 1d. Send real Image message with verified media_id -> seq must be 1 (fake media didn't waste seq!)
	wsAlice.sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, "real-img", &gatewayv1.SendMsgReq{
		ClientMsgId:    "img-" + uuid.NewString(),
		ConversationId: convID,
		ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
		TargetId:       bob.UserID,
		MsgType:        commonv1.MessageType_MESSAGE_TYPE_IMAGE,
		Payload: &commonv1.MessagePayload{
			Body: &commonv1.MessagePayload_Image{
				Image: &commonv1.ImageBody{
					MediaId:   presign1.MediaID,
					Width:     640,
					Height:    480,
					MimeType:  "image/png",
					SizeBytes: uint64(len(imgBytes)),
				},
			},
		},
	})
	imgAckF := wsAlice.waitCommand(gatewayv1.Command_COMMAND_SEND_MSG_ACK, 5*time.Second)
	var imgAck gatewayv1.SendMsgAck
	_ = proto.Unmarshal(imgAckF.Payload, &imgAck)
	if imgAck.Seq != 1 {
		t.Fatalf("expected first valid message seq=1 (unready media must not waste seq), got %d", imgAck.Seq)
	}
	bobImgPushF := wsBob.waitCommand(gatewayv1.Command_COMMAND_PUSH_MSG, 8*time.Second)
	var bobImgPush gatewayv1.PushMsg
	_ = proto.Unmarshal(bobImgPushF.Payload, &bobImgPush)
	if bobImgPush.Message.GetPayload().GetImage().GetMediaId() != presign1.MediaID {
		t.Fatalf("bob received unexpected image payload: %+v", &bobImgPush)
	}

	// =========================================================================
	// Part 2: Search (ACL + Highlight) -> Recall Tri-Party Sync -> Index Eviction
	// =========================================================================

	uniqueToken := "DDDRecallSearchToken" + uuid.NewString()[:8]
	wsAlice.sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, "recall-target", &gatewayv1.SendMsgReq{
		ClientMsgId:    "rec-" + uuid.NewString(),
		ConversationId: convID,
		ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
		TargetId:       bob.UserID,
		MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
		Payload: &commonv1.MessagePayload{
			Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: "Secret " + uniqueToken + " message"}},
		},
	})
	recAckF := wsAlice.waitCommand(gatewayv1.Command_COMMAND_SEND_MSG_ACK, 5*time.Second)
	var recAck gatewayv1.SendMsgAck
	_ = proto.Unmarshal(recAckF.Payload, &recAck)
	wsBob.waitCommand(gatewayv1.Command_COMMAND_PUSH_MSG, 8*time.Second)

	// Poll search until async search-svc consumer indexes the message
	type searchRespT struct {
		Hits []struct {
			Message struct {
				MsgID string `json:"msg_id"`
				Seq   uint64 `json:"seq"`
			} `json:"message"`
			Highlight string `json:"highlight"`
		} `json:"hits"`
	}
	var indexed bool
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		var sr searchRespT
		httpJSON(t, http.MethodGet, "/api/v1/search/messages?q="+url.QueryEscape(uniqueToken), bob.AccessToken, nil, &sr)
		if len(sr.Hits) == 1 && strings.Contains(sr.Hits[0].Highlight, "<mark>") {
			indexed = true
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	if !indexed {
		t.Fatalf("bob could not search newly sent message token %s", uniqueToken)
	}

	// Unrelated user Charlie MUST NOT see Alice-Bob's message (zero leakage!)
	var charlieSR searchRespT
	httpJSON(t, http.MethodGet, "/api/v1/search/messages?q="+url.QueryEscape(uniqueToken), charlie.AccessToken, nil, &charlieSR)
	if len(charlieSR.Hits) != 0 {
		t.Fatalf("permission leak! charlie saw %d hits for Alice-Bob message", len(charlieSR.Hits))
	}

	// Alice recalls the message!
	msgIDStr := strconv.FormatUint(recAck.MsgId, 10)
	httpJSON(t, http.MethodPost, "/api/v1/messages/"+msgIDStr+"/recall", alice.AccessToken, nil, nil)

	// 2a. Bob receives real-time COMMAND_RECALL_NOTIFY across gateways
	recallNF := wsBob.waitCommand(gatewayv1.Command_COMMAND_RECALL_NOTIFY, 8*time.Second)
	var rn gatewayv1.RecallNotify
	_ = proto.Unmarshal(recallNF.Payload, &rn)
	if rn.MsgId != recAck.MsgId || rn.ConversationId != convID || rn.OperatorId != alice.UserID {
		t.Fatalf("unexpected RecallNotify: %+v", &rn)
	}

	// 2b. Conversation last_msg_preview refreshes to "[消息已撤回]" & Search deletes recalled doc!
	var previewUpdated, searchEvicted bool
	deadline = time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if !previewUpdated {
			var syncResp struct {
				Conversations []struct {
					ConversationID string `json:"conversation_id"`
					LastMsgPreview string `json:"last_msg_preview"`
				} `json:"conversations"`
			}
			httpJSON(t, http.MethodGet, "/api/v1/conversations/sync?since_ver=0&limit=20", bob.AccessToken, nil, &syncResp)
			for _, c := range syncResp.Conversations {
				if c.ConversationID == convID && c.LastMsgPreview == "[消息已撤回]" {
					previewUpdated = true
				}
			}
		}
		if !searchEvicted {
			var sr searchRespT
			httpJSON(t, http.MethodGet, "/api/v1/search/messages?q="+url.QueryEscape(uniqueToken), bob.AccessToken, nil, &sr)
			if len(sr.Hits) == 0 {
				searchEvicted = true
			}
		}
		if previewUpdated && searchEvicted {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	if !previewUpdated {
		t.Fatalf("conversation last_msg_preview did not update to [消息已撤回]")
	}
	if !searchEvicted {
		t.Fatalf("recalled message was not evicted from search index")
	}

	// 2c. ClearHistory advances min_visible_seq -> old messages disappear from search for Bob
	clearToken := "ClearVisibilityToken" + uuid.NewString()[:8]
	wsAlice.sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, "clear-target", &gatewayv1.SendMsgReq{
		ClientMsgId:    "clr-" + uuid.NewString(),
		ConversationId: convID,
		ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
		TargetId:       bob.UserID,
		MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
		Payload: &commonv1.MessagePayload{
			Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: "Before clear " + clearToken}},
		},
	})
	wsAlice.waitCommand(gatewayv1.Command_COMMAND_SEND_MSG_ACK, 5*time.Second)
	wsBob.waitCommand(gatewayv1.Command_COMMAND_PUSH_MSG, 8*time.Second)

	// Wait until indexed
	deadline = time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		var sr searchRespT
		httpJSON(t, http.MethodGet, "/api/v1/search/messages?q="+url.QueryEscape(clearToken), bob.AccessToken, nil, &sr)
		if len(sr.Hits) == 1 {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	// Bob clears history -> Bob can no longer search it, while Alice still can!
	httpJSON(t, http.MethodPost, "/api/v1/conversations/"+convID+"/clear", bob.AccessToken, nil, nil)
	var bobAfterClear, aliceAfterClear searchRespT
	httpJSON(t, http.MethodGet, "/api/v1/search/messages?q="+url.QueryEscape(clearToken), bob.AccessToken, nil, &bobAfterClear)
	httpJSON(t, http.MethodGet, "/api/v1/search/messages?q="+url.QueryEscape(clearToken), alice.AccessToken, nil, &aliceAfterClear)
	if len(bobAfterClear.Hits) != 0 || len(aliceAfterClear.Hits) != 1 {
		t.Fatalf("min_visible_seq search filter mismatch: bob=%d alice=%d", len(bobAfterClear.Hits), len(aliceAfterClear.Hits))
	}

	// =========================================================================
	// Part 3: Offline Push Delivery & Mute Filtering
	// =========================================================================

	// Bob goes fully offline
	wsBob.close()
	time.Sleep(400 * time.Millisecond)

	offlineBody := "OfflineAlert-" + uuid.NewString()[:8]
	wsAlice.sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, "offline-push-1", &gatewayv1.SendMsgReq{
		ClientMsgId:    "offp1-" + uuid.NewString(),
		ConversationId: convID,
		ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
		TargetId:       bob.UserID,
		MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
		Payload: &commonv1.MessagePayload{
			Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: offlineBody}},
		},
	})
	wsAlice.waitCommand(gatewayv1.Command_COMMAND_SEND_MSG_ACK, 5*time.Second)

	fetchPushes := func(userIDStr string) []struct {
		UserID uint64 `json:"user_id"`
		Body   string `json:"body"`
	} {
		resp, err := http.Get("http://127.0.0.1:19110/debug/pushes?user_id=" + userIDStr)
		if err != nil {
			t.Fatalf("query push-svc debug endpoint: %v", err)
		}
		defer resp.Body.Close()
		var out struct {
			Pushes []struct {
				UserID uint64 `json:"user_id"`
				Body   string `json:"body"`
			} `json:"pushes"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatalf("decode pushes: %v", err)
		}
		return out.Pushes
	}

	var gotOfflinePush bool
	deadline = time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		for _, p := range fetchPushes(bob.UserIDStr) {
			if strings.Contains(p.Body, offlineBody) {
				gotOfflinePush = true
				break
			}
		}
		if gotOfflinePush {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	if !gotOfflinePush {
		t.Fatalf("expected push-svc to record offline push containing %q for Bob", offlineBody)
	}

	// Bob enables mute on convID -> next offline message must NOT trigger offline push!
	httpJSON(t, http.MethodPatch, "/api/v1/conversations/"+convID+"/settings", bob.AccessToken, map[string]any{
		"is_muted": true,
	}, nil)
	mutedBody := "MutedNoPush-" + uuid.NewString()[:8]
	wsAlice.sendFrame(gatewayv1.Command_COMMAND_SEND_MSG_REQ, "offline-push-muted", &gatewayv1.SendMsgReq{
		ClientMsgId:    "offp2-" + uuid.NewString(),
		ConversationId: convID,
		ConvType:       commonv1.ConversationType_CONVERSATION_TYPE_SINGLE,
		TargetId:       bob.UserID,
		MsgType:        commonv1.MessageType_MESSAGE_TYPE_TEXT,
		Payload: &commonv1.MessagePayload{
			Body: &commonv1.MessagePayload_Text{Text: &commonv1.TextBody{Content: mutedBody}},
		},
	})
	wsAlice.waitCommand(gatewayv1.Command_COMMAND_SEND_MSG_ACK, 5*time.Second)

	time.Sleep(1200 * time.Millisecond)
	for _, p := range fetchPushes(bob.UserIDStr) {
		if strings.Contains(p.Body, mutedBody) {
			t.Fatalf("muted conversation should NOT trigger offline push, but got: %+v", p)
		}
	}
}
