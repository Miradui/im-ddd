package router

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/hxf/im-ddd/api/gen/go/common/v1"
	conversationv1 "github.com/hxf/im-ddd/api/gen/go/conversation/v1"
	eventsv1 "github.com/hxf/im-ddd/api/gen/go/events/v1"
	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
	groupv1 "github.com/hxf/im-ddd/api/gen/go/group/v1"
	presencev1 "github.com/hxf/im-ddd/api/gen/go/presence/v1"
	"github.com/hxf/im-ddd/pkg/mq/kafka"
	"github.com/hxf/im-ddd/pkg/obs"
	"github.com/hxf/im-ddd/services/delivery/internal/gwpool"
)

const (
	TopicMessageAccepted  = "im.message.accepted"
	TopicMessageRecalled  = "im.message.recalled"
	TopicConversationRead = "im.conversation.read"
	TopicRelationEvents   = "im.relation.events"
	TopicGroupEvents      = "im.group.events"
	TopicPushOffline      = "im.push.offline"

	EventTypeMessageAccepted       = "im.message.accepted.v1"
	EventTypeMessageRecalled       = "im.message.recalled.v1"
	EventTypeConversationRead      = "im.conversation.read.v1"
	EventTypeRelationChanged       = "im.relation.changed.v1"
	EventTypeGroupMemberChanged    = "im.group.member_changed.v1"
	EventTypeGroupScaleModeChanged = "im.group.scale_mode_changed.v1"
	EventTypeOfflinePush           = "im.push.offline.v1"

	presenceBatchSize        = 500
	gatewayPushBatchSize     = 200
	gatewayPushMaxBatchBytes = 3 << 20 // 3 MiB: safely below gRPC's default 4 MiB receive limit
	offlinePushTextMaxRunes  = 64
	offlinePublishBatchSize  = 32
)

var (
	deliveryEventsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "im_delivery_events_total",
		Help: "Total Kafka events processed by delivery-svc.",
	}, []string{"topic", "result"})

	deliveryPushTargetsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "im_delivery_push_targets_total",
		Help: "Total push targets dispatched by delivery-svc.",
	}, []string{"gateway_id", "result"})

	deliveryOfflinePushTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "im_delivery_offline_push_total",
		Help: "Total offline push decisions processed by delivery-svc.",
	}, []string{"result"})
)

// GroupMemberFetcher abstracts group-svc membership and fanout mode queries for testability.
type GroupMemberFetcher interface {
	ListMemberIDs(ctx context.Context, in *groupv1.ListMemberIDsRequest, opts ...grpc.CallOption) (*groupv1.ListMemberIDsResponse, error)
}

// MuteStatusFetcher abstracts conversation-svc mute queries for testability.
type MuteStatusFetcher interface {
	GetUserMuteStatus(ctx context.Context, in *conversationv1.GetUserMuteStatusRequest, opts ...grpc.CallOption) (*conversationv1.GetUserMuteStatusResponse, error)
}

// OfflinePushPublisher abstracts Kafka publishing to im.push.offline for testability.
type OfflinePushPublisher interface {
	Publish(ctx context.Context, topic, partitionKey string, value []byte) error
}

type kafkaOfflinePushAdapter struct {
	producer *kafka.Producer
}

// NewKafkaOfflinePushPublisher wraps a pkg/mq/kafka.Producer as an OfflinePushPublisher.
func NewKafkaOfflinePushPublisher(producer *kafka.Producer) OfflinePushPublisher {
	if producer == nil {
		return nil
	}
	return &kafkaOfflinePushAdapter{producer: producer}
}

func (a *kafkaOfflinePushAdapter) Publish(ctx context.Context, topic, partitionKey string, value []byte) error {
	return a.producer.Publish(ctx, topic, partitionKey, value)
}

// Option configures optional collaborators on Router.
type Option func(*Router)

// WithMuteStatusFetcher configures conversation-svc mute lookup for offline push filtering.
func WithMuteStatusFetcher(fetcher MuteStatusFetcher) Option {
	return func(r *Router) {
		r.muteFetcher = fetcher
	}
}

// WithOfflinePushPublisher configures the publisher for im.push.offline events.
func WithOfflinePushPublisher(pub OfflinePushPublisher) Option {
	return func(r *Router) {
		r.offlinePublisher = pub
	}
}

// Router consumes domain events from Kafka, queries Presence/Group, and fans out frames to active Gateways.
type Router struct {
	presence         presencev1.PresenceServiceClient
	group            GroupMemberFetcher
	gwPool           gwpool.ClientResolver
	muteFetcher      MuteStatusFetcher
	offlinePublisher OfflinePushPublisher
	logger           *slog.Logger
}

// NewRouter constructs a delivery Router.
func NewRouter(presence presencev1.PresenceServiceClient, group GroupMemberFetcher, gwPool gwpool.ClientResolver, logger *slog.Logger, opts ...Option) *Router {
	if logger == nil {
		logger = slog.Default()
	}
	r := &Router{
		presence: presence,
		group:    group,
		gwPool:   gwPool,
		logger:   logger,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	return r
}

type batchSingleMsgItem struct {
	eventID        string
	msg            *commonv1.MessageItem
	targetID       uint64
	senderID       uint64
	sourceDeviceID string
}

// HandleBatch coalesces a contiguous leading prefix of online single-chat
// im.message.accepted records on one Kafka partition into a single Presence lookup
// and one BatchPush RPC per gateway, preserving strict partition offset order.
// Returns the number of leading records durably dispatched (0 falls back to HandleRecord).
func (r *Router) HandleBatch(ctx context.Context, records []kafka.Record) int {
	if len(records) < 2 {
		return 0
	}

	items := make([]batchSingleMsgItem, 0, len(records))
	userIDs := make([]uint64, 0, len(records)*2)
	seenUsers := make(map[uint64]struct{}, len(records)*2)

	for _, rec := range records {
		if rec.Topic != TopicMessageAccepted || rec.Replayed || rec.FinalAttempt || len(rec.Value) == 0 {
			break
		}
		var env eventsv1.EventEnvelope
		if proto.Unmarshal(rec.Value, &env) != nil {
			break
		}
		var ev eventsv1.MessageAcceptedEvent
		if decodeSingleEvent(&env, EventTypeMessageAccepted, &ev) != nil {
			break
		}
		msg := ev.GetMessage()
		if msg.GetMsgId() == 0 || msg.GetSeq() == 0 || strings.TrimSpace(msg.GetConversationId()) == "" ||
			msg.GetSenderId() == 0 || ev.GetTargetId() == 0 ||
			msg.GetConvType() != commonv1.ConversationType_CONVERSATION_TYPE_SINGLE {
			break
		}
		targetID := ev.GetTargetId()
		senderID := msg.GetSenderId()
		items = append(items, batchSingleMsgItem{
			eventID:        env.GetEventId(),
			msg:            msg,
			targetID:       targetID,
			senderID:       senderID,
			sourceDeviceID: ev.GetSourceDeviceId(),
		})
		for _, uid := range [2]uint64{targetID, senderID} {
			if _, ok := seenUsers[uid]; !ok {
				seenUsers[uid] = struct{}{}
				userIDs = append(userIDs, uid)
			}
		}
	}
	if len(items) < 2 {
		return 0
	}

	users, err := r.batchQueryOnlineSessions(ctx, userIDs)
	if err != nil {
		return 0
	}

	sessionsByUser := make(map[uint64][]*presencev1.OnlineSession, len(users))
	activeOnline := make(map[uint64]bool, len(users))
	for _, u := range users {
		uid := u.GetUserId()
		if uid == 0 {
			continue
		}
		sessions := u.GetSessions()
		sessionsByUser[uid] = sessions
		if r.gwPool != nil {
			for _, sess := range sessions {
				if sess.GetGatewayId() != "" && sess.GetConnId() != "" {
					if _, ok := r.gwPool.GetClient(sess.GetGatewayId()); ok {
						activeOnline[uid] = true
						break
					}
				}
			}
		}
	}

	// Keep offline-push failure/DLQ semantics on the single-record path: stop the
	// batch prefix before the first message with an offline recipient.
	if r.offlinePublisher != nil {
		for i, it := range items {
			if it.targetID != it.senderID && !activeOnline[it.targetID] {
				items = items[:i]
				break
			}
		}
		if len(items) < 2 {
			return 0
		}
	}

	nowMs := time.Now().UnixMilli()
	byGateway := make(map[string][]*gatewayv1.PushTarget)
	for _, it := range items {
		peerSessions := sessionsByUser[it.targetID]
		senderSessions := sessionsByUser[it.senderID]

		var peerPayload []byte
		if it.targetID != it.senderID && len(peerSessions) > 0 {
			var marshalErr error
			peerPayload, marshalErr = proto.Marshal(&gatewayv1.PushMsg{
				Message:    it.msg,
				IsSelfSync: false,
			})
			if marshalErr != nil {
				return 0
			}
			for _, sess := range peerSessions {
				if sess.GetGatewayId() == "" || sess.GetConnId() == "" {
					continue
				}
				byGateway[sess.GetGatewayId()] = append(byGateway[sess.GetGatewayId()], &gatewayv1.PushTarget{
					ConnId: sess.GetConnId(),
					Frame: &gatewayv1.Frame{
						Version:   1,
						Command:   gatewayv1.Command_COMMAND_PUSH_MSG,
						RequestId: it.eventID,
						Timestamp: nowMs,
						Payload:   peerPayload,
					},
				})
			}
		}

		var selfPayload []byte
		for _, sess := range senderSessions {
			if sess.GetGatewayId() == "" || sess.GetConnId() == "" {
				continue
			}
			if it.sourceDeviceID != "" && sess.GetDeviceId() == it.sourceDeviceID {
				continue
			}
			if selfPayload == nil {
				var marshalErr error
				selfPayload, marshalErr = proto.Marshal(&gatewayv1.PushMsg{
					Message:    it.msg,
					IsSelfSync: true,
				})
				if marshalErr != nil {
					return 0
				}
			}
			byGateway[sess.GetGatewayId()] = append(byGateway[sess.GetGatewayId()], &gatewayv1.PushTarget{
				ConnId: sess.GetConnId(),
				Frame: &gatewayv1.Frame{
					Version:   1,
					Command:   gatewayv1.Command_COMMAND_PUSH_MSG,
					RequestId: it.eventID,
					Timestamp: nowMs,
					Payload:   selfPayload,
				},
			})
		}
	}

	r.dispatchToGateways(ctx, byGateway)
	deliveryEventsTotal.WithLabelValues(TopicMessageAccepted, "ok").Add(float64(len(items)))
	return len(items)
}

// HandleRecord dispatches a single Kafka record based on topic.
func (r *Router) HandleRecord(ctx context.Context, rec kafka.Record) error {
	var env eventsv1.EventEnvelope
	if len(rec.Value) == 0 || proto.Unmarshal(rec.Value, &env) != nil {
		deliveryEventsTotal.WithLabelValues(rec.Topic, "malformed").Inc()
		return kafka.ErrInvalidEnvelope
	}

	if env.GetTraceId() != "" {
		ctx = obs.WithTraceID(ctx, env.GetTraceId())
	}

	var err error
	switch rec.Topic {
	case TopicMessageAccepted:
		err = r.handleMessageAccepted(ctx, &env, rec.FinalAttempt)
	case TopicMessageRecalled:
		err = r.handleMessageRecalled(ctx, &env)
	case TopicConversationRead:
		err = r.handleConversationRead(ctx, &env)
	case TopicRelationEvents:
		err = r.handleRelationEvent(ctx, &env)
	case TopicGroupEvents:
		err = r.handleGroupEvent(ctx, &env)
	default:
		r.logger.Debug("delivery: ignoring unhandled topic", slog.String("topic", rec.Topic))
		return nil
	}

	if err != nil {
		deliveryEventsTotal.WithLabelValues(rec.Topic, "error").Inc()
		return err
	}
	deliveryEventsTotal.WithLabelValues(rec.Topic, "ok").Inc()
	return nil
}

// Single-event topics can identify legacy payloads without an explicit type.
func decodeSingleEvent(env *eventsv1.EventEnvelope, expected string, dst proto.Message) error {
	if typ := strings.TrimSpace(env.GetEventType()); typ != "" && typ != expected {
		return kafka.ErrInvalidEvent
	}
	if err := proto.Unmarshal(env.GetPayload(), dst); err != nil {
		return kafka.ErrInvalidPayload
	}
	return nil
}

func (r *Router) handleMessageAccepted(ctx context.Context, env *eventsv1.EventEnvelope, finalAttempt bool) error {
	var ev eventsv1.MessageAcceptedEvent
	if err := decodeSingleEvent(env, EventTypeMessageAccepted, &ev); err != nil {
		return err
	}
	msg := ev.GetMessage()
	if msg.GetMsgId() == 0 || msg.GetSeq() == 0 || strings.TrimSpace(msg.GetConversationId()) == "" ||
		msg.GetSenderId() == 0 || ev.GetTargetId() == 0 {
		return kafka.ErrInvalidEvent
	}

	if msg.GetConvType() == commonv1.ConversationType_CONVERSATION_TYPE_GROUP {
		return r.handleGroupMessageAccepted(ctx, env, &ev, finalAttempt)
	}
	if msg.GetConvType() != commonv1.ConversationType_CONVERSATION_TYPE_SINGLE {
		return kafka.ErrInvalidEvent
	}

	// Single chat target users: [target_id, sender_id] (deduplicated).
	targetID := ev.GetTargetId()
	senderID := msg.GetSenderId()
	userIDs := deduplicateUserIDs(targetID, senderID)

	users, err := r.batchQueryOnlineSessions(ctx, userIDs)
	if err != nil {
		return fmt.Errorf("delivery: query presence for message %d: %w", msg.GetMsgId(), err)
	}

	peerPayload, err := proto.Marshal(&gatewayv1.PushMsg{
		Message:    msg,
		IsSelfSync: false,
	})
	if err != nil {
		return fmt.Errorf("delivery: marshal peer PushMsg: %w", err)
	}
	selfPayload, err := proto.Marshal(&gatewayv1.PushMsg{
		Message:    msg,
		IsSelfSync: true,
	})
	if err != nil {
		return fmt.Errorf("delivery: marshal self PushMsg: %w", err)
	}

	nowMs := time.Now().UnixMilli()
	byGateway := make(map[string][]*gatewayv1.PushTarget)
	sourceDeviceID := ev.GetSourceDeviceId()

	for _, userSessions := range users {
		uid := userSessions.GetUserId()
		for _, sess := range userSessions.GetSessions() {
			if sess.GetGatewayId() == "" || sess.GetConnId() == "" {
				continue
			}

			var payload []byte
			switch {
			case uid == targetID && targetID != senderID:
				payload = peerPayload
			case uid == senderID:
				if sourceDeviceID != "" && sess.GetDeviceId() == sourceDeviceID {
					continue
				}
				payload = selfPayload
			default:
				continue
			}

			byGateway[sess.GetGatewayId()] = append(byGateway[sess.GetGatewayId()], &gatewayv1.PushTarget{
				ConnId: sess.GetConnId(),
				Frame: &gatewayv1.Frame{
					Version:   1,
					Command:   gatewayv1.Command_COMMAND_PUSH_MSG,
					RequestId: env.GetEventId(),
					Timestamp: nowMs,
					Payload:   payload,
				},
			})
		}
	}

	return r.deliverMessage(ctx, msg, []uint64{targetID}, users, byGateway, finalAttempt)
}

func (r *Router) handleGroupMessageAccepted(ctx context.Context, env *eventsv1.EventEnvelope, ev *eventsv1.MessageAcceptedEvent, finalAttempt bool) error {
	msg := ev.GetMessage()
	groupID := ev.GetTargetId()
	fanoutMode := ev.GetFanoutMode()
	if fanoutMode != commonv1.FanoutMode_FANOUT_MODE_UNSPECIFIED && !validFanoutMode(fanoutMode) {
		return kafka.ErrInvalidEvent
	}
	if r.group == nil {
		return fmt.Errorf("delivery: group client not configured for group message %d", msg.GetMsgId())
	}

	groupCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	memberResp, err := r.group.ListMemberIDs(groupCtx, &groupv1.ListMemberIDsRequest{GroupId: groupID})
	cancel()
	if err != nil {
		return fmt.Errorf("delivery: list group %d members for message %d: %w", groupID, msg.GetMsgId(), err)
	}

	userIDs := deduplicateUserIDs(memberResp.GetMemberIds()...)
	if len(userIDs) == 0 {
		return nil
	}

	if fanoutMode == commonv1.FanoutMode_FANOUT_MODE_UNSPECIFIED {
		fanoutMode = memberResp.GetFanoutMode()
	}
	if fanoutMode == commonv1.FanoutMode_FANOUT_MODE_UNSPECIFIED {
		fanoutMode = commonv1.FanoutMode_FANOUT_MODE_WRITE
	} else if !validFanoutMode(fanoutMode) {
		return fmt.Errorf("delivery: group service returned unknown fanout mode")
	}

	users, err := r.batchQueryOnlineSessions(ctx, userIDs)
	if err != nil {
		return fmt.Errorf("delivery: query presence for group %d message %d: %w", groupID, msg.GetMsgId(), err)
	}

	nowMs := time.Now().UnixMilli()
	byGateway := make(map[string][]*gatewayv1.PushTarget)
	senderID := msg.GetSenderId()
	sourceDeviceID := ev.GetSourceDeviceId()

	if fanoutMode == commonv1.FanoutMode_FANOUT_MODE_READ {
		updatedAtMs := msg.GetCreatedAtMs()
		if updatedAtMs == 0 {
			updatedAtMs = nowMs
		}
		syncPayload, err := proto.Marshal(&gatewayv1.SyncNotify{
			ConversationId: msg.GetConversationId(),
			MaxSeq:         msg.GetSeq(),
			UpdatedAtMs:    updatedAtMs,
		})
		if err != nil {
			return fmt.Errorf("delivery: marshal group SyncNotify: %w", err)
		}

		for _, userSessions := range users {
			uid := userSessions.GetUserId()
			for _, sess := range userSessions.GetSessions() {
				if sess.GetGatewayId() == "" || sess.GetConnId() == "" {
					continue
				}
				if uid == senderID && sourceDeviceID != "" && sess.GetDeviceId() == sourceDeviceID {
					continue
				}
				byGateway[sess.GetGatewayId()] = append(byGateway[sess.GetGatewayId()], &gatewayv1.PushTarget{
					ConnId: sess.GetConnId(),
					Frame: &gatewayv1.Frame{
						Version:   1,
						Command:   gatewayv1.Command_COMMAND_SYNC_NOTIFY,
						RequestId: env.GetEventId(),
						Timestamp: nowMs,
						Payload:   syncPayload,
					},
				})
			}
		}

		r.dispatchToGateways(ctx, byGateway)
		return nil
	}

	// Write fanout (normal group): push full PushMsg to online members + sender's other devices.
	peerPayload, err := proto.Marshal(&gatewayv1.PushMsg{
		Message:    msg,
		IsSelfSync: false,
	})
	if err != nil {
		return fmt.Errorf("delivery: marshal group peer PushMsg: %w", err)
	}
	selfPayload, err := proto.Marshal(&gatewayv1.PushMsg{
		Message:    msg,
		IsSelfSync: true,
	})
	if err != nil {
		return fmt.Errorf("delivery: marshal group self PushMsg: %w", err)
	}

	for _, userSessions := range users {
		uid := userSessions.GetUserId()
		for _, sess := range userSessions.GetSessions() {
			if sess.GetGatewayId() == "" || sess.GetConnId() == "" {
				continue
			}

			var payload []byte
			if uid == senderID {
				if sourceDeviceID != "" && sess.GetDeviceId() == sourceDeviceID {
					continue
				}
				payload = selfPayload
			} else {
				payload = peerPayload
			}

			byGateway[sess.GetGatewayId()] = append(byGateway[sess.GetGatewayId()], &gatewayv1.PushTarget{
				ConnId: sess.GetConnId(),
				Frame: &gatewayv1.Frame{
					Version:   1,
					Command:   gatewayv1.Command_COMMAND_PUSH_MSG,
					RequestId: env.GetEventId(),
					Timestamp: nowMs,
					Payload:   payload,
				},
			})
		}
	}

	return r.deliverMessage(ctx, msg, userIDs, users, byGateway, finalAttempt)
}

func (r *Router) deliverMessage(ctx context.Context, msg *commonv1.MessageItem, ids []uint64, users []*presencev1.UserSessions, byGateway map[string][]*gatewayv1.PushTarget, finalAttempt bool) error {
	// On the final attempt do not spend the gateway budget on a failing
	// offline partition. Earlier attempts send frames only after publishing.
	if finalAttempt {
		r.dispatchToGateways(ctx, byGateway)
	}
	err := r.publishOfflinePushes(ctx, msg, ids, users)
	if err == nil && !finalAttempt {
		r.dispatchToGateways(ctx, byGateway)
	}
	return err
}

func (r *Router) handleMessageRecalled(ctx context.Context, env *eventsv1.EventEnvelope) error {
	var ev eventsv1.MessageRecalledEvent
	if err := decodeSingleEvent(env, EventTypeMessageRecalled, &ev); err != nil {
		return err
	}
	if ev.GetMsgId() == 0 || ev.GetSeq() == 0 || strings.TrimSpace(ev.GetConversationId()) == "" ||
		ev.GetTargetId() == 0 || ev.GetSenderId() == 0 || ev.GetOperatorId() == 0 {
		return kafka.ErrInvalidEvent
	}

	var userIDs []uint64
	switch ev.GetConvType() {
	case commonv1.ConversationType_CONVERSATION_TYPE_GROUP:
		groupID := ev.GetTargetId()
		if r.group == nil {
			return fmt.Errorf("delivery: group client not configured for recall message %d", ev.GetMsgId())
		}
		groupCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		memberResp, err := r.group.ListMemberIDs(groupCtx, &groupv1.ListMemberIDsRequest{GroupId: groupID})
		cancel()
		if err != nil {
			return fmt.Errorf("delivery: list group %d members for recall message %d: %w", groupID, ev.GetMsgId(), err)
		}
		userIDs = deduplicateUserIDs(memberResp.GetMemberIds()...)
	case commonv1.ConversationType_CONVERSATION_TYPE_SINGLE:
		userIDs = deduplicateUserIDs(ev.GetSenderId(), ev.GetTargetId())
	default:
		return kafka.ErrInvalidEvent
	}

	if len(userIDs) == 0 {
		return nil
	}

	users, err := r.batchQueryOnlineSessions(ctx, userIDs)
	if err != nil {
		return fmt.Errorf("delivery: query presence for recall message %d: %w", ev.GetMsgId(), err)
	}

	recalledAtMs := ev.GetRecalledAtMs()
	if recalledAtMs == 0 {
		recalledAtMs = time.Now().UnixMilli()
	}

	payload, err := proto.Marshal(&gatewayv1.RecallNotify{
		ConversationId: ev.GetConversationId(),
		MsgId:          ev.GetMsgId(),
		Seq:            ev.GetSeq(),
		OperatorId:     ev.GetOperatorId(),
		RecalledAtMs:   recalledAtMs,
	})
	if err != nil {
		return fmt.Errorf("delivery: marshal RecallNotify: %w", err)
	}

	nowMs := time.Now().UnixMilli()
	byGateway := make(map[string][]*gatewayv1.PushTarget)
	for _, userSessions := range users {
		for _, sess := range userSessions.GetSessions() {
			if sess.GetGatewayId() == "" || sess.GetConnId() == "" {
				continue
			}
			byGateway[sess.GetGatewayId()] = append(byGateway[sess.GetGatewayId()], &gatewayv1.PushTarget{
				ConnId: sess.GetConnId(),
				Frame: &gatewayv1.Frame{
					Version:   1,
					Command:   gatewayv1.Command_COMMAND_RECALL_NOTIFY,
					RequestId: env.GetEventId(),
					Timestamp: nowMs,
					Payload:   payload,
				},
			})
		}
	}

	r.dispatchToGateways(ctx, byGateway)
	return nil
}

func (r *Router) publishOfflinePushes(ctx context.Context, msg *commonv1.MessageItem, candidateRecipientIDs []uint64, users []*presencev1.UserSessions) error {
	if msg == nil || len(candidateRecipientIDs) == 0 || r.offlinePublisher == nil {
		return nil
	}

	activeOnline := make(map[uint64]bool, len(users))
	for _, userSessions := range users {
		uid := userSessions.GetUserId()
		if uid == 0 {
			continue
		}
		for _, sess := range userSessions.GetSessions() {
			if sess.GetGatewayId() == "" || sess.GetConnId() == "" {
				continue
			}
			if r.gwPool != nil {
				if _, ok := r.gwPool.GetClient(sess.GetGatewayId()); ok {
					activeOnline[uid] = true
					break
				}
			}
		}
	}

	senderID := msg.GetSenderId()
	offlineUserIDs := make([]uint64, 0, len(candidateRecipientIDs))
	seen := make(map[uint64]struct{}, len(candidateRecipientIDs))
	for _, uid := range candidateRecipientIDs {
		if uid == 0 || uid == senderID {
			continue
		}
		if _, dup := seen[uid]; dup {
			continue
		}
		seen[uid] = struct{}{}
		if !activeOnline[uid] {
			offlineUserIDs = append(offlineUserIDs, uid)
		}
	}
	if len(offlineUserIDs) == 0 {
		return nil
	}

	mutedByUser := make(map[uint64]bool, len(offlineUserIDs))
	if r.muteFetcher != nil {
		for start := 0; start < len(offlineUserIDs); start += presenceBatchSize {
			end := start + presenceBatchSize
			if end > len(offlineUserIDs) {
				end = len(offlineUserIDs)
			}
			muteCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			resp, err := r.muteFetcher.GetUserMuteStatus(muteCtx, &conversationv1.GetUserMuteStatusRequest{
				ConversationId: msg.GetConversationId(),
				UserIds:        offlineUserIDs[start:end],
			})
			cancel()
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				r.logger.Warn("delivery: GetUserMuteStatus failed, degrading to unmuted",
					slog.Int("user_count", end-start),
				)
				continue
			}
			for uid, muted := range resp.GetMutedByUser() {
				if muted {
					mutedByUser[uid] = true
				}
			}
		}
	}

	title := "新消息"
	if msg.GetConvType() == commonv1.ConversationType_CONVERSATION_TYPE_GROUP {
		title = "群消息"
	}
	bodyPreview := formatOfflinePushBody(msg)
	traceID := obs.TraceIDFromContext(ctx)
	nowMs := time.Now().UnixMilli()

	publish := func(ctx context.Context, uid uint64) error {
		if mutedByUser[uid] {
			deliveryOfflinePushTotal.WithLabelValues("muted").Inc()
			return nil
		}

		uidStr := strconv.FormatUint(uid, 10)
		pushBytes, err := proto.Marshal(&eventsv1.OfflinePushEvent{
			UserId:         uid,
			ConversationId: msg.GetConversationId(),
			MsgId:          msg.GetMsgId(),
			Title:          title,
			Body:           bodyPreview,
		})
		if err != nil {
			deliveryOfflinePushTotal.WithLabelValues("error").Inc()
			return fmt.Errorf("delivery: marshal offline push: %w", err)
		}

		// A previous attempt may already have reached some recipients' partitions.
		identity := fmt.Sprintf("%s:%d:%d", TopicPushOffline, msg.GetMsgId(), uid)
		envBytes, err := proto.Marshal(&eventsv1.EventEnvelope{
			EventId:      uuid.NewSHA1(uuid.NameSpaceOID, []byte(identity)).String(),
			EventType:    EventTypeOfflinePush,
			AggregateId:  uidStr,
			TraceId:      traceID,
			OccurredAtMs: nowMs,
			Payload:      pushBytes,
		})
		if err != nil {
			deliveryOfflinePushTotal.WithLabelValues("error").Inc()
			return fmt.Errorf("delivery: marshal offline push envelope: %w", err)
		}

		err = r.offlinePublisher.Publish(ctx, TopicPushOffline, uidStr, envBytes)
		if err != nil {
			deliveryOfflinePushTotal.WithLabelValues("error").Inc()
			return fmt.Errorf("delivery: publish offline push: %w", err)
		}
		deliveryOfflinePushTotal.WithLabelValues("published").Inc()
		return nil
	}
	var firstErr error
	// Split the remaining handler budget across batches, so a slow first
	// partition cannot monopolize every retry. Keep one event in flight per user.
	remaining := (len(offlineUserIDs) + offlinePublishBatchSize - 1) / offlinePublishBatchSize
	for batch := range slices.Chunk(offlineUserIDs, offlinePublishBatchSize) {
		if err := ctx.Err(); err != nil {
			return err
		}
		budget := 2 * time.Second
		if deadline, ok := ctx.Deadline(); ok {
			budget = min(budget, time.Until(deadline)/time.Duration(remaining))
		}
		batchCtx, cancel := context.WithTimeout(ctx, budget)
		errs := make([]error, len(batch))
		var wg sync.WaitGroup
		for i, uid := range batch {
			wg.Go(func() { errs[i] = publish(batchCtx, uid) })
		}
		wg.Wait()
		cancel()
		remaining--
		for _, err := range errs {
			if err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func formatOfflinePushBody(msg *commonv1.MessageItem) string {
	if msg == nil {
		return ""
	}
	if payload := msg.GetPayload(); payload != nil {
		switch body := payload.GetBody().(type) {
		case *commonv1.MessagePayload_Text:
			if body.Text != nil {
				return truncateRunes(body.Text.GetContent(), offlinePushTextMaxRunes)
			}
		case *commonv1.MessagePayload_Image:
			return "[图片]"
		case *commonv1.MessagePayload_Voice:
			return "[语音]"
		case *commonv1.MessagePayload_File:
			return "[文件]"
		case *commonv1.MessagePayload_System:
			return "[系统消息]"
		}
	}

	switch msg.GetMsgType() {
	case commonv1.MessageType_MESSAGE_TYPE_IMAGE:
		return "[图片]"
	case commonv1.MessageType_MESSAGE_TYPE_VOICE:
		return "[语音]"
	case commonv1.MessageType_MESSAGE_TYPE_FILE:
		return "[文件]"
	case commonv1.MessageType_MESSAGE_TYPE_SYSTEM:
		return "[系统消息]"
	default:
		return "[新消息]"
	}
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return string(runes[:maxRunes])
}

func (r *Router) handleConversationRead(ctx context.Context, env *eventsv1.EventEnvelope) error {
	var ev eventsv1.ConversationReadEvent
	if err := decodeSingleEvent(env, EventTypeConversationRead, &ev); err != nil {
		return err
	}

	readerID := ev.GetUserId()
	if readerID == 0 || ev.GetReadSeq() == 0 || strings.TrimSpace(ev.GetConversationId()) == "" ||
		(ev.GetConvType() != commonv1.ConversationType_CONVERSATION_TYPE_SINGLE && ev.GetConvType() != commonv1.ConversationType_CONVERSATION_TYPE_GROUP) {
		return kafka.ErrInvalidEvent
	}
	isSingleWithPeer := ev.GetConvType() == commonv1.ConversationType_CONVERSATION_TYPE_SINGLE &&
		ev.GetPeerId() > 0 &&
		ev.GetPeerId() != readerID

	var userIDs []uint64
	if isSingleWithPeer {
		userIDs = deduplicateUserIDs(readerID, ev.GetPeerId())
	} else {
		userIDs = deduplicateUserIDs(readerID)
	}
	users, err := r.batchQueryOnlineSessions(ctx, userIDs)
	if err != nil {
		return fmt.Errorf("delivery: query presence for read event: %w", err)
	}

	readAtMs := ev.GetReadAtMs()
	if readAtMs == 0 {
		readAtMs = time.Now().UnixMilli()
	}

	selfPayload, err := proto.Marshal(&gatewayv1.ReadReceiptNotify{
		ConversationId: ev.GetConversationId(),
		ReaderUserId:   readerID,
		ReadSeq:        ev.GetReadSeq(),
		IsSelfSync:     true,
		ReadAtMs:       readAtMs,
	})
	if err != nil {
		return fmt.Errorf("delivery: marshal self ReadReceiptNotify: %w", err)
	}
	peerPayload, err := proto.Marshal(&gatewayv1.ReadReceiptNotify{
		ConversationId: ev.GetConversationId(),
		ReaderUserId:   readerID,
		ReadSeq:        ev.GetReadSeq(),
		IsSelfSync:     false,
		ReadAtMs:       readAtMs,
	})
	if err != nil {
		return fmt.Errorf("delivery: marshal peer ReadReceiptNotify: %w", err)
	}

	nowMs := time.Now().UnixMilli()
	byGateway := make(map[string][]*gatewayv1.PushTarget)
	sourceDeviceID := ev.GetSourceDeviceId()

	for _, userSessions := range users {
		uid := userSessions.GetUserId()
		for _, sess := range userSessions.GetSessions() {
			if sess.GetGatewayId() == "" || sess.GetConnId() == "" {
				continue
			}

			var payload []byte
			switch {
			case uid == readerID:
				if sourceDeviceID != "" && sess.GetDeviceId() == sourceDeviceID {
					continue
				}
				payload = selfPayload
			case isSingleWithPeer && uid == ev.GetPeerId():
				payload = peerPayload
			default:
				continue
			}

			byGateway[sess.GetGatewayId()] = append(byGateway[sess.GetGatewayId()], &gatewayv1.PushTarget{
				ConnId: sess.GetConnId(),
				Frame: &gatewayv1.Frame{
					Version:   1,
					Command:   gatewayv1.Command_COMMAND_READ_RECEIPT_NOTIFY,
					RequestId: env.GetEventId(),
					Timestamp: nowMs,
					Payload:   payload,
				},
			})
		}
	}

	r.dispatchToGateways(ctx, byGateway)
	return nil
}

func (r *Router) handleRelationEvent(ctx context.Context, env *eventsv1.EventEnvelope) error {
	var ev eventsv1.RelationChangedEvent
	if err := decodeSingleEvent(env, EventTypeRelationChanged, &ev); err != nil {
		return err
	}

	action := strings.TrimSpace(ev.GetAction())
	if action == "" || ev.GetFromUserId() == 0 || ev.GetToUserId() == 0 {
		return kafka.ErrInvalidEvent
	}
	targetIDs := []uint64{ev.GetToUserId()}
	if strings.EqualFold(action, "FRIEND_ACCEPTED") {
		targetIDs = append(targetIDs, ev.GetFromUserId())
	}
	userIDs := deduplicateUserIDs(targetIDs...)

	paramsBytes, err := json.Marshal(map[string]any{
		"action":       action,
		"from_user_id": strconv.FormatUint(ev.GetFromUserId(), 10),
		"to_user_id":   strconv.FormatUint(ev.GetToUserId(), 10),
		"message":      ev.GetMessage(),
	})
	if err != nil {
		return fmt.Errorf("delivery: marshal relation system notify params: %w", err)
	}

	return r.pushSystemNotify(ctx, env, userIDs, "relation."+strings.ToLower(action), paramsBytes)
}

func (r *Router) handleGroupEvent(ctx context.Context, env *eventsv1.EventEnvelope) error {
	switch strings.TrimSpace(env.GetEventType()) {
	case "":
		// Unlike single-event topics, this topic requires a discriminator.
		return kafka.ErrInvalidEnvelope
	case EventTypeGroupMemberChanged:
		var ev eventsv1.GroupMemberChangedEvent
		if err := proto.Unmarshal(env.GetPayload(), &ev); err != nil {
			return kafka.ErrInvalidPayload
		}
		action := strings.TrimSpace(ev.GetAction())
		if ev.GetGroupId() == 0 || ev.GetGroupVersion() < 0 || action == "" || slices.Contains(ev.GetMemberIds(), 0) ||
			(len(ev.GetMemberIds()) == 0 && !(strings.EqualFold(action, "CREATED") && ev.GetOperatorId() != 0)) ||
			(ev.GetFanoutMode() != 0 && !validFanoutMode(ev.GetFanoutMode())) {
			return kafka.ErrInvalidEvent
		}
		userIDs := deduplicateUserIDs(ev.GetMemberIds()...)
		if len(userIDs) == 0 {
			return nil
		}
		paramsBytes, err := json.Marshal(map[string]any{
			"group_id":     strconv.FormatUint(ev.GetGroupId(), 10),
			"action":       action,
			"operator_id":  strconv.FormatUint(ev.GetOperatorId(), 10),
			"member_count": ev.GetMemberCount(),
		})
		if err != nil {
			return fmt.Errorf("delivery: marshal group member changed params: %w", err)
		}
		return r.pushSystemNotify(ctx, env, userIDs, "group."+strings.ToLower(action), paramsBytes)

	case EventTypeGroupScaleModeChanged:
		var ev eventsv1.GroupScaleModeChangedEvent
		if err := proto.Unmarshal(env.GetPayload(), &ev); err != nil {
			return kafka.ErrInvalidPayload
		}
		if ev.GetGroupId() == 0 || ev.GetGroupVersion() < 0 || !validFanoutMode(ev.GetNewMode()) {
			return kafka.ErrInvalidEvent
		}
		if r.group == nil {
			return fmt.Errorf("delivery: group client not configured for scale mode changed event")
		}

		groupCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		memberResp, err := r.group.ListMemberIDs(groupCtx, &groupv1.ListMemberIDsRequest{GroupId: ev.GetGroupId()})
		cancel()
		if err != nil {
			return fmt.Errorf("delivery: list group %d members for scale mode event: %w", ev.GetGroupId(), err)
		}
		userIDs := deduplicateUserIDs(memberResp.GetMemberIds()...)
		if len(userIDs) == 0 {
			return nil
		}

		paramsBytes, err := json.Marshal(map[string]any{
			"group_id":     strconv.FormatUint(ev.GetGroupId(), 10),
			"old_mode":     ev.GetOldMode().String(),
			"new_mode":     ev.GetNewMode().String(),
			"member_count": ev.GetMemberCount(),
		})
		if err != nil {
			return fmt.Errorf("delivery: marshal group scale mode changed params: %w", err)
		}
		return r.pushSystemNotify(ctx, env, userIDs, "group.scale_mode_changed", paramsBytes)

	default:
		// Future group events may have payloads we cannot decode.
		return nil
	}
}

func (r *Router) pushSystemNotify(ctx context.Context, env *eventsv1.EventEnvelope, userIDs []uint64, eventType string, paramsJSON []byte) error {
	users, err := r.batchQueryOnlineSessions(ctx, userIDs)
	if err != nil {
		return fmt.Errorf("delivery: query presence for system notify %s: %w", eventType, err)
	}

	nowMs := time.Now().UnixMilli()
	occurredAtMs := env.GetOccurredAtMs()
	if occurredAtMs == 0 {
		occurredAtMs = nowMs
	}

	payload, err := proto.Marshal(&gatewayv1.SystemNotify{
		EventType:    eventType,
		ParamsJson:   paramsJSON,
		OccurredAtMs: occurredAtMs,
	})
	if err != nil {
		return fmt.Errorf("delivery: marshal SystemNotify %s: %w", eventType, err)
	}

	byGateway := make(map[string][]*gatewayv1.PushTarget)
	for _, userSessions := range users {
		for _, sess := range userSessions.GetSessions() {
			if sess.GetGatewayId() == "" || sess.GetConnId() == "" {
				continue
			}
			byGateway[sess.GetGatewayId()] = append(byGateway[sess.GetGatewayId()], &gatewayv1.PushTarget{
				ConnId: sess.GetConnId(),
				Frame: &gatewayv1.Frame{
					Version:   1,
					Command:   gatewayv1.Command_COMMAND_SYSTEM_NOTIFY,
					RequestId: env.GetEventId(),
					Timestamp: nowMs,
					Payload:   payload,
				},
			})
		}
	}

	r.dispatchToGateways(ctx, byGateway)
	return nil
}

func (r *Router) batchQueryOnlineSessions(ctx context.Context, userIDs []uint64) ([]*presencev1.UserSessions, error) {
	if len(userIDs) == 0 {
		return nil, nil
	}
	results := make([]*presencev1.UserSessions, 0, len(userIDs))
	for start := 0; start < len(userIDs); start += presenceBatchSize {
		end := start + presenceBatchSize
		if end > len(userIDs) {
			end = len(userIDs)
		}
		queryCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		resp, err := r.presence.BatchQueryOnlineSessions(queryCtx, &presencev1.BatchQueryOnlineSessionsRequest{
			UserIds: userIDs[start:end],
		})
		cancel()
		if err != nil {
			return nil, err
		}
		results = append(results, resp.GetUsers()...)
	}
	return results, nil
}

func (r *Router) dispatchToGateways(ctx context.Context, byGateway map[string][]*gatewayv1.PushTarget) {
	if len(byGateway) == 0 {
		return
	}

	var wg sync.WaitGroup
	for gwID, targets := range byGateway {
		client, ok := r.gwPool.GetClient(gwID)
		if !ok {
			r.logger.Warn("delivery: gateway not in active etcd table, skipping batch push",
				slog.String("gateway_id", gwID),
				slog.Int("dropped_targets", len(targets)),
			)
			deliveryPushTargetsTotal.WithLabelValues(gwID, "skipped_offline").Add(float64(len(targets)))
			continue
		}

		wg.Add(1)
		go func(id string, cli gatewayv1.GatewayInternalServiceClient, allTargets []*gatewayv1.PushTarget) {
			defer wg.Done()
			for start := 0; start < len(allTargets); {
				end := start
				batchBytes := 0
				for end < len(allTargets) && end-start < gatewayPushBatchSize {
					tBytes := proto.Size(allTargets[end]) + 8
					if end > start && batchBytes+tBytes > gatewayPushMaxBatchBytes {
						break
					}
					batchBytes += tBytes
					end++
				}
				batch := allTargets[start:end]
				start = end

				pushCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				resp, err := cli.BatchPush(pushCtx, &gatewayv1.BatchPushRequest{Targets: batch})
				cancel()
				if err != nil {
					r.logger.Warn("delivery: BatchPush failed",
						slog.String("gateway_id", id),
						slog.Int("target_count", len(batch)),
						slog.String("grpc_code", status.Code(err).String()),
					)
					deliveryPushTargetsTotal.WithLabelValues(id, "rpc_error").Add(float64(len(batch)))
					continue
				}
				deliveryPushTargetsTotal.WithLabelValues(id, "delivered").Add(float64(resp.GetDeliveredCount()))
				if failedCount := len(resp.GetFailedConnIds()); failedCount > 0 {
					deliveryPushTargetsTotal.WithLabelValues(id, "failed").Add(float64(failedCount))
					r.logger.Debug("delivery: BatchPush partial failures",
						slog.String("gateway_id", id),
						slog.Uint64("delivered", uint64(resp.GetDeliveredCount())),
						slog.Int("failed", failedCount),
					)
				}
			}
		}(gwID, client, targets)
	}
	wg.Wait()
}

func validFanoutMode(mode commonv1.FanoutMode) bool {
	return mode == commonv1.FanoutMode_FANOUT_MODE_WRITE || mode == commonv1.FanoutMode_FANOUT_MODE_READ
}

func deduplicateUserIDs(ids ...uint64) []uint64 {
	out := make([]uint64, 0, len(ids))
	seen := make(map[uint64]struct{}, len(ids))
	for _, id := range ids {
		if id == 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}
