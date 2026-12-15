package kafka

import (
	"reflect"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestReplayRestoresSource(t *testing.T) {
	source := &kgo.Record{Topic: "events", Partition: 3, Offset: 17, Timestamp: time.UnixMilli(1234),
		Key: []byte{0xff}, Value: []byte{0, 1}, Headers: []kgo.RecordHeader{
			{Key: failureHeader, Value: []byte("not metadata")}, {Key: "a", Value: []byte{0xff}}, {Key: "a"},
		}}
	dlq := deadLetter(source, "cg", "exhausted", 4, false)
	if dlq.Topic != "events.dlq" || len(source.Headers) != 3 {
		t.Fatal("bad quarantine")
	}
	if _, err := ReplayRecord(dlq, "other"); err == nil {
		t.Fatal("wrong group")
	}
	replay, err := ReplayRecord(dlq, "cg")
	if err != nil {
		t.Fatal(err)
	}
	replay.Partition, replay.Offset = 1, 99
	back, err := replaySource(replay, "cg", []string{"events"})
	if err != nil || !reflect.DeepEqual(source, back) {
		t.Fatalf("round trip: %+v %v", back, err)
	}
	if _, err := replaySource(replay, "cg", []string{"other"}); err == nil {
		t.Fatal("wrong source")
	}
	if _, err := InspectDeadLetter(replay, "cg"); err == nil {
		t.Fatal("not a DLQ")
	}
	again := deadLetter(back, "cg", "invalid_event", 1, true)
	meta, err := InspectDeadLetter(again, "cg")
	if err != nil || !meta.Replay || meta.Offset != 17 || len(again.Headers) != len(dlq.Headers) {
		t.Fatal(meta, err)
	}
}
