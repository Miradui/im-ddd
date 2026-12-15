package kafka

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Handlers may wrap these errors to quarantine undecodable records without
// retrying them. Other errors are treated as potentially transient.
var (
	ErrInvalidEnvelope = errors.New("kafka: invalid event envelope")
	ErrInvalidPayload  = errors.New("kafka: invalid event payload")
	ErrInvalidEvent    = errors.New("kafka: invalid event fields")
)

func failureReason(err error) string {
	switch {
	case errors.Is(err, ErrInvalidEnvelope):
		return "invalid_envelope"
	case errors.Is(err, ErrInvalidPayload):
		return "invalid_payload"
	case errors.Is(err, ErrInvalidEvent):
		return "invalid_event"
	default:
		return "exhausted"
	}
}

const failureHeader = "im-failure-v1"

// Reserve space for the failure header above franz-go's default live batch
// limit (1,000,012 bytes). DLQ and replay topics need at least this much.
const RecoveryBatchBytes = 1 << 20

// Failure identifies a record by its original broker coordinates, including
// after replay. Never copy handler errors or message bodies into diagnostics.
type Failure struct {
	Group       string `json:"group"`
	Topic       string `json:"topic"`
	Partition   int32  `json:"partition"`
	Offset      int64  `json:"offset"`
	TimestampMS int64  `json:"timestamp_ms"`
	Attempts    int    `json:"attempts"`
	Reason      string `json:"reason"`
	Replay      bool   `json:"replay"`
}

func ReplayTopic(group string) string { return "im.replay." + group }

// Keep the value, key and all original headers (including repeated/binary
// headers) intact. Only the final header on a DLQ or replay topic is ours.
func deadLetter(source *kgo.Record, group, reason string, attempts int, replay bool) *kgo.Record {
	meta := Failure{Group: group, Topic: source.Topic, Partition: source.Partition,
		Offset: source.Offset, TimestampMS: source.Timestamp.UnixMilli(), Attempts: attempts,
		Reason: reason, Replay: replay}
	b, _ := json.Marshal(meta) // Scalar fields only.
	return &kgo.Record{Topic: source.Topic + ".dlq", Key: source.Key, Value: source.Value,
		Headers: append(slices.Clone(source.Headers), kgo.RecordHeader{Key: failureHeader, Value: b})}
}

func metadata(raw *kgo.Record, group string) (Failure, error) {
	f := Failure{Partition: -1, Offset: -1}
	if len(raw.Headers) == 0 || strings.TrimSpace(group) == "" {
		return f, ErrInvalidEnvelope
	}
	h := raw.Headers[len(raw.Headers)-1]
	if h.Key != failureHeader || json.Unmarshal(h.Value, &f) != nil || f.Group != group ||
		f.Topic == "" || strings.HasSuffix(f.Topic, ".dlq") || f.Partition < 0 || f.Offset < 0 || f.Attempts < 1 {
		return Failure{}, ErrInvalidEnvelope
	}
	switch f.Reason {
	case "invalid_envelope", "invalid_payload", "invalid_event", "exhausted":
		return f, nil
	default:
		return Failure{}, ErrInvalidEnvelope
	}
}

// InspectDeadLetter checks the caller's expected group and source topic.
func InspectDeadLetter(raw *kgo.Record, group string) (Failure, error) {
	f, err := metadata(raw, group)
	if err != nil || raw.Topic != f.Topic+".dlq" {
		return Failure{}, ErrInvalidEnvelope
	}
	return f, nil
}

// ReplayRecord targets one group's private inbox, never the shared live topic.
// The operator must additionally authorize the group/topic pair for replay.
func ReplayRecord(raw *kgo.Record, group string) (*kgo.Record, error) {
	if _, err := InspectDeadLetter(raw, group); err != nil {
		return nil, err
	}
	return &kgo.Record{Topic: ReplayTopic(group), Key: raw.Key, Value: raw.Value, Headers: raw.Headers}, nil
}

// Only the handler sees the original coordinates. Commits, rewinds and retry
// state must always use the physical partition and offset of the replay inbox.
func replaySource(raw *kgo.Record, group string, topics []string) (*kgo.Record, error) {
	f, err := metadata(raw, group)
	if err != nil || raw.Topic != ReplayTopic(group) || !slices.Contains(topics, f.Topic) {
		return nil, ErrInvalidEnvelope
	}
	return &kgo.Record{Topic: f.Topic, Partition: f.Partition, Offset: f.Offset,
		Key: raw.Key, Value: raw.Value, Headers: raw.Headers[:len(raw.Headers)-1],
		Timestamp: time.UnixMilli(f.TimestampMS)}, nil
}
