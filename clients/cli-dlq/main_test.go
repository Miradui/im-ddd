package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	eventsv1 "github.com/hxf/im-ddd/api/gen/go/events/v1"
	"github.com/hxf/im-ddd/pkg/mq/kafka"
)

func TestExplicitCoordinate(t *testing.T) {
	args := strings.Fields("-brokers localhost:19092 -topic im.message.accepted -group cg-search-indexer -partition 0 -offset 0")
	if x, err := parse(args); err != nil || x.execute {
		t.Fatal(x, err)
	}
	for i := 0; i < len(args); i += 2 {
		if _, err := parse(append(append([]string{}, args[:i]...), args[i+2:]...)); err == nil {
			t.Fatal("accepted missing", args[i])
		}
	}
	if x, err := parse(append(args, "-partition", "08", "-offset", "010")); err != nil || x.partition != 8 || x.offset != 10 {
		t.Fatal(x, err)
	}
	for _, s := range []string{"-partition -1", "-offset -2", "-offset 0x10", "-partition 2147483648", "-topic im.message.accepted.dlq", "extra"} {
		if _, err := parse(append(args, strings.Fields(s)...)); err == nil {
			t.Fatal("accepted", s)
		}
	}
}

func TestPreviewAndExecute(t *testing.T) {
	x := target{group: "cg-search-indexer", topic: "im.message.accepted", partition: 2, offset: 9}
	f := kafka.Failure{Topic: x.topic, Group: x.group, Partition: 1, Offset: 42, Reason: "exhausted", Attempts: 4}
	b, _ := json.Marshal(f)
	raw := &kgo.Record{Topic: x.topic + ".dlq", Partition: 2, Offset: 9, Key: []byte("private key"), Value: []byte("private body"), Headers: []kgo.RecordHeader{{Key: "im-failure-v1", Value: b}}}
	var out bytes.Buffer
	calls := 0
	pub := func(ctx context.Context, r *kgo.Record) error {
		calls++
		if r.Topic != "im.replay.cg-search-indexer" || !bytes.Equal(raw.Value, r.Value) || !bytes.Equal(raw.Key, r.Key) {
			t.Fatal("misrouted replay")
		}
		return nil
	}
	if err := x.process(t.Context(), raw, &out, pub); err != nil || calls != 0 || !strings.Contains(out.String(), "preview only") {
		t.Fatal(err, out.String())
	}
	x.execute = true
	for _, bad := range []target{{topic: x.topic, group: x.group, partition: 2, offset: 8, execute: true}, {topic: x.topic, group: "cg-conversation-updater", partition: 2, offset: 9, execute: true}} {
		if err := bad.process(t.Context(), raw, &out, pub); err == nil {
			t.Fatal("unexpected coordinates")
		}
	}
	if err := x.process(t.Context(), raw, &out, pub); err != nil || calls != 1 {
		t.Fatal(calls, err)
	}
	if err := x.process(t.Context(), raw, &out, func(context.Context, *kgo.Record) error { return errors.New("private error") }); err == nil || strings.Contains(err.Error(), "private") {
		t.Fatal(err)
	}
	for _, group := range []string{"cg-delivery-router", "cg-offline-push-worker", "other"} {
		x.group = group
		f.Group = group
		raw.Headers[0].Value, _ = json.Marshal(f)
		if err := x.process(t.Context(), raw, &out, pub); err == nil || calls != 1 {
			t.Fatal("unsafe replay", group)
		}
	}
	if strings.Contains(out.String(), "private") {
		t.Fatal("sensitive preview")
	}
}

func TestGroupReplayRequiresVersion(t *testing.T) {
	x := target{group: "cg-conversation-group-sync", topic: "im.group.events"}
	for _, v := range []int64{0, 1} {
		b, _ := proto.Marshal(&eventsv1.GroupMemberChangedEvent{GroupId: 2, GroupVersion: v})
		val, _ := proto.Marshal(&eventsv1.EventEnvelope{EventType: "im.group.member_changed.v1", Payload: b})
		if x.eligible(val) != (v > 0) {
			t.Fatalf("group version %d", v)
		}
	}
}
