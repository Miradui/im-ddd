package model

import (
	"strings"
)

const (
	// MaxTextContentBytes is the maximum UTF-8 byte length allowed for text messages.
	MaxTextContentBytes = 4096
	// MaxClientMsgIDBytes is the maximum byte length allowed for client_msg_id.
	MaxClientMsgIDBytes = 64
)

// TextBody holds structured text message content.
type TextBody struct {
	Content          string
	MentionedUserIDs []uint64
	MentionAll       bool
}

// ImageBody holds structured image message metadata.
type ImageBody struct {
	MediaID   string
	Width     uint32
	Height    uint32
	MimeType  string
	SizeBytes uint64
}

// VoiceBody holds structured voice message metadata.
type VoiceBody struct {
	MediaID     string
	DurationSec uint32
	SizeBytes   uint64
}

// FileBody holds structured file attachment metadata.
type FileBody struct {
	MediaID   string
	FileName  string
	MimeType  string
	SizeBytes uint64
}

// SystemBody holds structured system event payload data.
type SystemBody struct {
	EventCode  string
	ParamsJSON []byte
}

// MessagePayload is a value object representing the polymorphic body of a message.
type MessagePayload struct {
	Text   *TextBody
	Image  *ImageBody
	Voice  *VoiceBody
	File   *FileBody
	System *SystemBody
	Ext    map[string]string
}

// Validate enforces message-type-specific payload invariants.
func (p MessagePayload) Validate(msgType MessageType) error {
	if !msgType.IsValid() {
		return ErrInvalidPayload.WithMessage("unsupported message type")
	}

	if p.bodyCount() > 1 {
		return ErrInvalidPayload.WithMessage("payload must contain only one body variant")
	}

	switch msgType {
	case MsgTypeText:
		if p.Text == nil {
			return ErrTextEmpty
		}
		if err := ValidateTextContent(p.Text.Content); err != nil {
			return err
		}
		return nil

	case MsgTypeImage:
		if p.Image == nil {
			return ErrInvalidPayload.WithMessage("image message requires image body")
		}
		if strings.TrimSpace(p.Image.MediaID) == "" {
			return ErrInvalidPayload.WithMessage("image media_id cannot be empty")
		}
		if p.Image.Width == 0 || p.Image.Height == 0 {
			return ErrInvalidPayload.WithMessage("image width and height must be positive")
		}
		if p.Image.SizeBytes == 0 {
			return ErrInvalidPayload.WithMessage("image size_bytes must be positive")
		}
		return nil

	case MsgTypeVoice:
		if p.Voice == nil {
			return ErrInvalidPayload.WithMessage("voice message requires voice body")
		}
		if strings.TrimSpace(p.Voice.MediaID) == "" {
			return ErrInvalidPayload.WithMessage("voice media_id cannot be empty")
		}
		if p.Voice.DurationSec == 0 {
			return ErrInvalidPayload.WithMessage("voice duration_sec must be positive")
		}
		if p.Voice.SizeBytes == 0 {
			return ErrInvalidPayload.WithMessage("voice size_bytes must be positive")
		}
		return nil

	case MsgTypeFile:
		if p.File == nil {
			return ErrInvalidPayload.WithMessage("file message requires file body")
		}
		if strings.TrimSpace(p.File.MediaID) == "" {
			return ErrInvalidPayload.WithMessage("file media_id cannot be empty")
		}
		if strings.TrimSpace(p.File.FileName) == "" {
			return ErrInvalidPayload.WithMessage("file_name cannot be empty")
		}
		if p.File.SizeBytes == 0 {
			return ErrInvalidPayload.WithMessage("file size_bytes must be positive")
		}
		return nil

	case MsgTypeSystem:
		if p.System == nil {
			return ErrInvalidPayload.WithMessage("system message requires system body")
		}
		if strings.TrimSpace(p.System.EventCode) == "" {
			return ErrInvalidPayload.WithMessage("system event_code cannot be empty")
		}
		return nil

	default:
		return ErrInvalidPayload.WithMessage("unsupported message type")
	}
}

// ValidateTextContent validates that a text message body is non-empty and within 4096 bytes.
func ValidateTextContent(content string) error {
	if strings.TrimSpace(content) == "" {
		return ErrTextEmpty
	}
	if len(content) > MaxTextContentBytes {
		return ErrTextTooLong
	}
	return nil
}

// Clone returns a deep copy of MessagePayload to preserve value-object immutability.
func (p MessagePayload) Clone() MessagePayload {
	out := MessagePayload{}
	if p.Text != nil {
		cp := *p.Text
		if len(p.Text.MentionedUserIDs) > 0 {
			cp.MentionedUserIDs = make([]uint64, len(p.Text.MentionedUserIDs))
			copy(cp.MentionedUserIDs, p.Text.MentionedUserIDs)
		}
		out.Text = &cp
	}
	if p.Image != nil {
		cp := *p.Image
		out.Image = &cp
	}
	if p.Voice != nil {
		cp := *p.Voice
		out.Voice = &cp
	}
	if p.File != nil {
		cp := *p.File
		out.File = &cp
	}
	if p.System != nil {
		cp := *p.System
		if len(p.System.ParamsJSON) > 0 {
			cp.ParamsJSON = make([]byte, len(p.System.ParamsJSON))
			copy(cp.ParamsJSON, p.System.ParamsJSON)
		}
		out.System = &cp
	}
	if len(p.Ext) > 0 {
		out.Ext = make(map[string]string, len(p.Ext))
		for k, v := range p.Ext {
			out.Ext[k] = v
		}
	}
	return out
}

// TextContent returns the text content if present, otherwise an empty string.
func (p MessagePayload) TextContent() string {
	if p.Text == nil {
		return ""
	}
	return p.Text.Content
}

// MediaID returns the referenced media asset identifier for rich-media payloads
// (image, voice, or file), or an empty string if the payload carries no media_id.
func (p MessagePayload) MediaID() string {
	switch {
	case p.Image != nil:
		return strings.TrimSpace(p.Image.MediaID)
	case p.Voice != nil:
		return strings.TrimSpace(p.Voice.MediaID)
	case p.File != nil:
		return strings.TrimSpace(p.File.MediaID)
	default:
		return ""
	}
}

func (p MessagePayload) bodyCount() int {
	n := 0
	if p.Text != nil {
		n++
	}
	if p.Image != nil {
		n++
	}
	if p.Voice != nil {
		n++
	}
	if p.File != nil {
		n++
	}
	if p.System != nil {
		n++
	}
	return n
}
