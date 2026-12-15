// Command cli-dlq inspects one exact dead-letter coordinate. Only idempotent
// projections can be replayed, and only with an explicit -execute.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	eventsv1 "github.com/hxf/im-ddd/api/gen/go/events/v1"
	"github.com/hxf/im-ddd/pkg/mq/kafka"
)

type target struct {
	brokers, group, topic string
	partition, offset     int64
	execute               bool
}

func parse(args []string) (target, error) {
	var t target
	fs := flag.NewFlagSet("cli-dlq", flag.ContinueOnError)
	fs.StringVar(&t.brokers, "brokers", "", "Kafka host:port list (required)")
	fs.StringVar(&t.group, "group", "", "failed consumer group")
	fs.StringVar(&t.topic, "topic", "", "original topic without .dlq")
	partition := fs.String("partition", "", "decimal DLQ partition (not source)")
	offset := fs.String("offset", "", "decimal DLQ offset (not source)")
	fs.BoolVar(&t.execute, "execute", false, "publish to the projection group's replay inbox")
	if err := fs.Parse(args); err != nil {
		return t, err
	}
	var pErr, oErr error
	t.partition, pErr = strconv.ParseInt(*partition, 10, 32)
	t.offset, oErr = strconv.ParseInt(*offset, 10, 64)
	if fs.NArg() != 0 || strings.TrimSpace(t.brokers) == "" || strings.TrimSpace(t.group) == "" || pErr != nil || oErr != nil || t.partition < 0 || t.offset < 0 {
		return t, errors.New("specify -brokers, -group, -topic, -partition and -offset; coordinates must be non-negative")
	}
	switch t.topic {
	case "im.message.accepted", "im.message.recalled", "im.group.events", "im.conversation.read", "im.relation.events", "im.push.offline":
	default:
		return t, errors.New("unrecognized source topic")
	}
	return t, nil
}

func (t target) eligible(value []byte) bool {
	switch t.group {
	case "cg-conversation-updater", "cg-search-indexer":
		return t.topic == "im.message.accepted" || t.topic == "im.message.recalled"
	case "cg-conversation-group-sync":
		// Legacy membership changes have no order relative to newer changes.
		var env eventsv1.EventEnvelope
		if t.topic != "im.group.events" || proto.Unmarshal(value, &env) != nil {
			return false
		}
		switch strings.TrimSpace(env.GetEventType()) {
		case "im.group.member_changed.v1":
			var e eventsv1.GroupMemberChangedEvent
			return proto.Unmarshal(env.Payload, &e) == nil && e.GroupVersion > 0
		case "im.group.scale_mode_changed.v1":
			var e eventsv1.GroupScaleModeChangedEvent
			return proto.Unmarshal(env.Payload, &e) == nil && e.GroupVersion > 0
		}
	}
	return false
}

func (t target) process(ctx context.Context, raw *kgo.Record, out io.Writer, publish func(context.Context, *kgo.Record) error) error {
	if raw == nil || raw.Topic != t.topic+".dlq" || int64(raw.Partition) != t.partition || raw.Offset != t.offset {
		return errors.New("exact DLQ record not found; no replay sent")
	}
	f, err := kafka.InspectDeadLetter(raw, t.group)
	if err != nil {
		return errors.New("invalid DLQ metadata or unexpected group")
	}
	allowed := t.eligible(raw.Value)
	fmt.Fprintf(out, "dlq=%s:%d:%d source=%s:%d:%d group=%q reason=%s attempts=%d replay=%t eligible=%t\n", raw.Topic, raw.Partition, raw.Offset, f.Topic, f.Partition, f.Offset, f.Group, f.Reason, f.Attempts, f.Replay, allowed)
	if !t.execute {
		fmt.Fprintln(out, "preview only")
		return nil
	}
	if !allowed {
		return errors.New("replay forbidden for this target or unversioned group event")
	}
	record, err := kafka.ReplayRecord(raw, t.group)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := publish(ctx, record); err != nil {
		return errors.New("replay not confirmed; verify the inbox before retrying")
	}
	fmt.Fprintf(out, "published=%s:%d:%d\n", record.Topic, record.Partition, record.Offset)
	return nil
}

func run(ctx context.Context, t target, out io.Writer) error {
	// Direct assignment: do not join a group, commit offsets, auto-create
	// topics or silently substitute the earliest available record.
	client, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(t.brokers, ",")...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{t.topic + ".dlq": {int32(t.partition): kgo.NewOffset().At(t.offset)}}),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()), kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordDeliveryTimeout(10*time.Second),
		kgo.AllowIdempotentProduceCancellation(), kgo.ProducerBatchMaxBytes(kafka.RecoveryBatchBytes))
	if err != nil {
		return fmt.Errorf("create Kafka client: %w", err)
	}
	defer client.Close()
	fetched := client.PollRecords(ctx, 1)
	if err := fetched.Err(); err != nil {
		return fmt.Errorf("read exact DLQ coordinate: %w", err)
	}
	records := fetched.Records()
	if len(records) != 1 {
		return errors.New("no DLQ record found")
	}
	return t.process(ctx, records[0], out, func(ctx context.Context, r *kgo.Record) error { return client.ProduceSync(ctx, r).FirstErr() })
}

func main() {
	t, err := parse(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	err = run(ctx, t, os.Stdout)
	cancel()
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
