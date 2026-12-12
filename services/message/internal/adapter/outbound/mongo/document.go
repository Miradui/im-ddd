package mongo

import (
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	"github.com/hxf/im-ddd/services/message/internal/domain/model"
	"github.com/hxf/im-ddd/services/message/internal/usecase/port/outbound"
)

const messagesCollectionName = "messages"

type textBodyDoc struct {
	Content          string  `bson:"content"`
	MentionedUserIDs []int64 `bson:"mentioned_user_ids,omitempty"`
	MentionAll       bool    `bson:"mention_all,omitempty"`
}

type imageBodyDoc struct {
	MediaID   string `bson:"media_id"`
	Width     uint32 `bson:"width"`
	Height    uint32 `bson:"height"`
	MimeType  string `bson:"mime_type"`
	SizeBytes int64  `bson:"size_bytes"`
}

type voiceBodyDoc struct {
	MediaID     string `bson:"media_id"`
	DurationSec uint32 `bson:"duration_sec"`
	SizeBytes   int64  `bson:"size_bytes"`
}

type fileBodyDoc struct {
	MediaID   string `bson:"media_id"`
	FileName  string `bson:"file_name"`
	MimeType  string `bson:"mime_type"`
	SizeBytes int64  `bson:"size_bytes"`
}

type systemBodyDoc struct {
	EventCode  string `bson:"event_code"`
	ParamsJSON []byte `bson:"params_json,omitempty"`
}

type payloadDoc struct {
	Text   *textBodyDoc   `bson:"text,omitempty"`
	Image  *imageBodyDoc  `bson:"image,omitempty"`
	Voice  *voiceBodyDoc  `bson:"voice,omitempty"`
	File   *fileBodyDoc   `bson:"file,omitempty"`
	System *systemBodyDoc `bson:"system,omitempty"`
}

// messageDoc aligns with docs/architecture/04-protocol-and-storage.md section 4.1.
type messageDoc struct {
	ID             int64             `bson:"_id"`
	ConversationID string            `bson:"conversation_id"`
	ConvType       int32             `bson:"conv_type"`
	TargetID       int64             `bson:"target_id,omitempty"`
	Seq            int64             `bson:"seq"`
	SenderID       int64             `bson:"sender_id"`
	ClientMsgID    string            `bson:"client_msg_id"`
	MsgType        int32             `bson:"msg_type"`
	Payload        *payloadDoc       `bson:"payload,omitempty"`
	PayloadPB      []byte            `bson:"payload_pb,omitempty"`
	Ext            map[string]string `bson:"ext,omitempty"`
	Status         int32             `bson:"status"`
	RecalledBy     *int64            `bson:"recalled_by"`
	RecalledAt     *time.Time        `bson:"recalled_at"`
	CreatedAt      time.Time         `bson:"created_at"`
}

func toMessageDoc(msg *model.Message) (messageDoc, error) {
	payload := msg.Payload()
	payloadPB := msg.PayloadBytes()
	if len(payloadPB) == 0 {
		var err error
		payloadPB, err = marshalProtoPayload(payload)
		if err != nil {
			return messageDoc{}, fmt.Errorf("mongo/message: marshal payload_pb: %w", err)
		}
	}

	var recalledBy *int64
	if rb := msg.RecalledBy(); rb > 0 {
		v := int64(rb)
		recalledBy = &v
	}

	ext := payload.Ext
	if ext == nil {
		ext = map[string]string{}
	}

	return messageDoc{
		ID:             int64(msg.MsgID()),
		ConversationID: msg.ConversationID().String(),
		ConvType:       int32(msg.ConvType()),
		TargetID:       int64(msg.TargetID()),
		Seq:            int64(msg.Seq()),
		SenderID:       int64(msg.SenderID()),
		ClientMsgID:    msg.ClientMsgID(),
		MsgType:        int32(msg.MsgType()),
		Payload:        toPayloadDoc(payload),
		PayloadPB:      payloadPB,
		Ext:            ext,
		Status:         int32(msg.Status()),
		RecalledBy:     recalledBy,
		RecalledAt:     msg.RecalledAt(),
		CreatedAt:      msg.CreatedAt().UTC(),
	}, nil
}

func toDomainMessage(doc messageDoc) (*model.Message, error) {
	convID, err := model.ParseConversationID(doc.ConversationID)
	if err != nil {
		return nil, fmt.Errorf("mongo/message: parse conversation_id %q: %w", doc.ConversationID, err)
	}

	targetID := uint64(doc.TargetID)
	if targetID == 0 {
		switch convID.Type() {
		case model.ConvTypeSingle:
			if peer, ok := convID.PeerUserID(uint64(doc.SenderID)); ok {
				targetID = peer
			}
		case model.ConvTypeGroup:
			if gid, ok := convID.GroupID(); ok {
				targetID = gid
			}
		}
	}

	var recalledBy uint64
	if doc.RecalledBy != nil && *doc.RecalledBy > 0 {
		recalledBy = uint64(*doc.RecalledBy)
	}

	payload := fromPayloadDoc(doc.Payload, doc.Ext)
	textContent := payload.TextContent()
	if model.MessageStatus(doc.Status) == model.MsgStatusRecalled {
		textContent = ""
	}

	return model.RehydrateMessage(model.MessageSnapshot{
		MsgID:          uint64(doc.ID),
		ConversationID: convID,
		ConvType:       model.ConversationType(doc.ConvType),
		TargetID:       targetID,
		Seq:            uint64(doc.Seq),
		SenderID:       uint64(doc.SenderID),
		ClientMsgID:    doc.ClientMsgID,
		MsgType:        model.MessageType(doc.MsgType),
		Payload:        payload,
		PayloadBytes:   doc.PayloadPB,
		TextContent:    textContent,
		Status:         model.MessageStatus(doc.Status),
		RecalledBy:     recalledBy,
		RecalledAt:     doc.RecalledAt,
		CreatedAt:      doc.CreatedAt.UTC(),
	})
}

func toMessageRecord(doc messageDoc) outbound.MessageRecord {
	var recalledBy uint64
	if doc.RecalledBy != nil && *doc.RecalledBy > 0 {
		recalledBy = uint64(*doc.RecalledBy)
	}
	var recalledAtMs int64
	if doc.RecalledAt != nil {
		recalledAtMs = doc.RecalledAt.UTC().UnixMilli()
	}

	return outbound.MessageRecord{
		MsgID:          uint64(doc.ID),
		ConversationID: doc.ConversationID,
		ConvType:       model.ConversationType(doc.ConvType),
		Seq:            uint64(doc.Seq),
		SenderID:       uint64(doc.SenderID),
		ClientMsgID:    doc.ClientMsgID,
		MsgType:        model.MessageType(doc.MsgType),
		Payload:        fromPayloadDoc(doc.Payload, doc.Ext),
		PayloadBytes:   doc.PayloadPB,
		Status:         model.MessageStatus(doc.Status),
		RecalledBy:     recalledBy,
		RecalledAtMs:   recalledAtMs,
		CreatedAtMs:    doc.CreatedAt.UTC().UnixMilli(),
	}
}

func toPayloadDoc(p model.MessagePayload) *payloadDoc {
	out := &payloadDoc{}
	if p.Text != nil {
		mentions := make([]int64, len(p.Text.MentionedUserIDs))
		for i, id := range p.Text.MentionedUserIDs {
			mentions[i] = int64(id)
		}
		out.Text = &textBodyDoc{
			Content:          p.Text.Content,
			MentionedUserIDs: mentions,
			MentionAll:       p.Text.MentionAll,
		}
	}
	if p.Image != nil {
		out.Image = &imageBodyDoc{
			MediaID:   p.Image.MediaID,
			Width:     p.Image.Width,
			Height:    p.Image.Height,
			MimeType:  p.Image.MimeType,
			SizeBytes: int64(p.Image.SizeBytes),
		}
	}
	if p.Voice != nil {
		out.Voice = &voiceBodyDoc{
			MediaID:     p.Voice.MediaID,
			DurationSec: p.Voice.DurationSec,
			SizeBytes:   int64(p.Voice.SizeBytes),
		}
	}
	if p.File != nil {
		out.File = &fileBodyDoc{
			MediaID:   p.File.MediaID,
			FileName:  p.File.FileName,
			MimeType:  p.File.MimeType,
			SizeBytes: int64(p.File.SizeBytes),
		}
	}
	if p.System != nil {
		out.System = &systemBodyDoc{
			EventCode:  p.System.EventCode,
			ParamsJSON: p.System.ParamsJSON,
		}
	}
	return out
}

func fromPayloadDoc(doc *payloadDoc, ext map[string]string) model.MessagePayload {
	var out model.MessagePayload
	if len(ext) > 0 {
		out.Ext = make(map[string]string, len(ext))
		for k, v := range ext {
			out.Ext[k] = v
		}
	}
	if doc == nil {
		return out
	}
	if doc.Text != nil {
		var mentions []uint64
		if len(doc.Text.MentionedUserIDs) > 0 {
			mentions = make([]uint64, len(doc.Text.MentionedUserIDs))
			for i, id := range doc.Text.MentionedUserIDs {
				mentions[i] = uint64(id)
			}
		}
		out.Text = &model.TextBody{
			Content:          doc.Text.Content,
			MentionedUserIDs: mentions,
			MentionAll:       doc.Text.MentionAll,
		}
	}
	if doc.Image != nil {
		out.Image = &model.ImageBody{
			MediaID:   doc.Image.MediaID,
			Width:     doc.Image.Width,
			Height:    doc.Image.Height,
			MimeType:  doc.Image.MimeType,
			SizeBytes: uint64(doc.Image.SizeBytes),
		}
	}
	if doc.Voice != nil {
		out.Voice = &model.VoiceBody{
			MediaID:     doc.Voice.MediaID,
			DurationSec: doc.Voice.DurationSec,
			SizeBytes:   uint64(doc.Voice.SizeBytes),
		}
	}
	if doc.File != nil {
		out.File = &model.FileBody{
			MediaID:   doc.File.MediaID,
			FileName:  doc.File.FileName,
			MimeType:  doc.File.MimeType,
			SizeBytes: uint64(doc.File.SizeBytes),
		}
	}
	if doc.System != nil {
		out.System = &model.SystemBody{
			EventCode:  doc.System.EventCode,
			ParamsJSON: doc.System.ParamsJSON,
		}
	}
	return out
}

func toProtoPayload(p model.MessagePayload) *commonv1.MessagePayload {
	pb := &commonv1.MessagePayload{
		Ext: p.Ext,
	}
	switch {
	case p.Text != nil:
		pb.Body = &commonv1.MessagePayload_Text{
			Text: &commonv1.TextBody{
				Content:          p.Text.Content,
				MentionedUserIds: p.Text.MentionedUserIDs,
				MentionAll:       p.Text.MentionAll,
			},
		}
	case p.Image != nil:
		pb.Body = &commonv1.MessagePayload_Image{
			Image: &commonv1.ImageBody{
				MediaId:   p.Image.MediaID,
				Width:     p.Image.Width,
				Height:    p.Image.Height,
				MimeType:  p.Image.MimeType,
				SizeBytes: p.Image.SizeBytes,
			},
		}
	case p.Voice != nil:
		pb.Body = &commonv1.MessagePayload_Voice{
			Voice: &commonv1.VoiceBody{
				MediaId:     p.Voice.MediaID,
				DurationSec: p.Voice.DurationSec,
				SizeBytes:   p.Voice.SizeBytes,
			},
		}
	case p.File != nil:
		pb.Body = &commonv1.MessagePayload_File{
			File: &commonv1.FileBody{
				MediaId:   p.File.MediaID,
				FileName:  p.File.FileName,
				MimeType:  p.File.MimeType,
				SizeBytes: p.File.SizeBytes,
			},
		}
	case p.System != nil:
		pb.Body = &commonv1.MessagePayload_System{
			System: &commonv1.SystemBody{
				EventCode:  p.System.EventCode,
				ParamsJson: p.System.ParamsJSON,
			},
		}
	}
	return pb
}

func marshalProtoPayload(p model.MessagePayload) ([]byte, error) {
	return proto.Marshal(toProtoPayload(p))
}
