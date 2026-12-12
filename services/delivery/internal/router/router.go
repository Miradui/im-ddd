package router

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/grpc"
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

	EventTypeMessageRecalled       = "im.message.recalled.v1"
	EventTypeGroupMemberChanged    = "im.group.member_changed.v1"
	EventTypeGroupScaleModeChanged = "im.group.scale_mode_changed.v1"
	EventTypeOfflinePush           = "im.push.offline.v1"

	presenceBatchSize       = 500
	gatewayPushBatchSize    = 200
	offlinePushTextMaxRunes = 64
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

// HandleRecord dispatches a single Kafka record based on topic.
func (r *Router) HandleRecord(ctx context.Context, rec kafka.Record) error {
	var env eventsv1.EventEnvelope
	if err := proto.Unmarshal(rec.Value, &env); err != nil {
		r.logger.Error("delivery: unmarshal EventEnvelope failed, skipping poison message",
			slog.String("topic", rec.Topic),
			slog.Int("partition", int(rec.Partition)),
			slog.Int64("offset", rec.Offset),
			slog.Any("error", err),
		)
		deliveryEventsTotal.WithLabelValues(rec.Topic, "malformed").Inc()
		return nil
	}

	if env.GetTraceId() != "" {
		ctx = obs.WithTraceID(ctx, env.GetTraceId())
	}

	var err error
	switch rec.Topic {
	case TopicMessageAccepted:
		err = r.handleMessageAccepted(ctx, &env)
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

func (r *Router) handleMessageAccepted(ctx context.Context, env *eventsv1.EventEnvelope) error {
	var ev eventsv1.MessageAcceptedEvent
	if err := proto.Unmarshal(env.GetPayload(), &ev); err != nil {
		r.logger.Error("delivery: unmarshal MessageAcceptedEvent failed, skipping",
			slog.String("event_id", env.GetEventId()),
			slog.Any("error", err),
		)
		return nil
	}
	msg := ev.GetMessage()
	if msg == nil {
		r.logger.Warn("delivery: MessageAcceptedEvent missing message body", slog.String("event_id", env.GetEventId()))
		return nil
	}

	if msg.GetConvType() == commonv1.ConversationType_CONVERSATION_TYPE_GROUP {
		return r.handleGroupMessageAccepted(ctx, env, &ev)
	}

	// Single chat target users: [target_id, sender_id] (deduplicated).
	targetID := ev.GetTargetId()
	senderID := msg.GetSenderId()
	userIDs := deduplicateUserIDs(targetID, senderID)
	if len(userIDs) == 0 {
		return nil
	}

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

	r.dispatchToGateways(ctx, byGateway)
	if targetID > 0 && targetID != senderID {
		r.publishOfflinePushes(ctx, msg, []uint64{targetID}, users)
	}
	return nil
}

func (r *Router) handleGroupMessageAccepted(ctx context.Context, env *eventsv1.EventEnvelope, ev *eventsv1.MessageAcceptedEvent) error {
	msg := ev.GetMessage()
	groupID := ev.GetTargetId()
	if groupID == 0 {
		r.logger.Warn("delivery: group MessageAcceptedEvent missing target group_id", slog.String("event_id", env.GetEventId()))
		return nil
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

	fanoutMode := ev.GetFanoutMode()
	if fanoutMode == commonv1.FanoutMode_FANOUT_MODE_UNSPECIFIED {
		fanoutMode = memberResp.GetFanoutMode()
	}
	if fanoutMode == commonv1.FanoutMode_FANOUT_MODE_UNSPECIFIED {
		fanoutMode = commonv1.FanoutMode_FANOUT_MODE_WRITE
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

	r.dispatchToGateways(ctx, byGateway)
	r.publishOfflinePushes(ctx, msg, userIDs, users)
	return nil
}

func (r *Router) handleMessageRecalled(ctx context.Context, env *eventsv1.EventEnvelope) error {
	if et := env.GetEventType(); et != "" && et != EventTypeMessageRecalled {
		r.logger.Debug("delivery: ignoring unhandled recall event type",
			slog.String("event_id", env.GetEventId()),
			slog.String("event_type", et),
		)
		return nil
	}

	var ev eventsv1.MessageRecalledEvent
	if err := proto.Unmarshal(env.GetPayload(), &ev); err != nil {
		r.logger.Error("delivery: unmarshal MessageRecalledEvent failed, skipping",
			slog.String("event_id", env.GetEventId()),
			slog.Any("error", err),
		)
		return nil
	}

	var userIDs []uint64
	if ev.GetConvType() == commonv1.ConversationType_CONVERSATION_TYPE_GROUP {
		groupID := ev.GetTargetId()
		if groupID == 0 {
			r.logger.Warn("delivery: group MessageRecalledEvent missing target group_id", slog.String("event_id", env.GetEventId()))
			return nil
		}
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
	} else {
		userIDs = deduplicateUserIDs(ev.GetSenderId(), ev.GetTargetId())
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

func (r *Router) publishOfflinePushes(ctx context.Context, msg *commonv1.MessageItem, candidateRecipientIDs []uint64, users []*presencev1.UserSessions) {
	if msg == nil || len(candidateRecipientIDs) == 0 || r.offlinePublisher == nil {
		return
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
		return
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
				r.logger.Warn("delivery: GetUserMuteStatus failed, degrading to unmuted",
					slog.String("conversation_id", msg.GetConversationId()),
					slog.Int("user_count", end-start),
					slog.Any("error", err),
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

	for _, uid := range offlineUserIDs {
		if mutedByUser[uid] {
			deliveryOfflinePushTotal.WithLabelValues("muted").Inc()
			continue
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
			r.logger.Warn("delivery: marshal OfflinePushEvent failed",
				slog.Uint64("user_id", uid),
				slog.Uint64("msg_id", msg.GetMsgId()),
				slog.Any("error", err),
			)
			deliveryOfflinePushTotal.WithLabelValues("error").Inc()
			continue
		}

		envBytes, err := proto.Marshal(&eventsv1.EventEnvelope{
			EventId:      uuid.NewString(),
			EventType:    EventTypeOfflinePush,
			AggregateId:  uidStr,
			TraceId:      traceID,
			OccurredAtMs: nowMs,
			Payload:      pushBytes,
		})
		if err != nil {
			r.logger.Warn("delivery: marshal offline push EventEnvelope failed",
				slog.Uint64("user_id", uid),
				slog.Uint64("msg_id", msg.GetMsgId()),
				slog.Any("error", err),
			)
			deliveryOfflinePushTotal.WithLabelValues("error").Inc()
			continue
		}

		pubCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		err = r.offlinePublisher.Publish(pubCtx, TopicPushOffline, uidStr, envBytes)
		cancel()
		if err != nil {
			r.logger.Warn("delivery: publish offline push event failed",
				slog.Uint64("user_id", uid),
				slog.Uint64("msg_id", msg.GetMsgId()),
				slog.Any("error", err),
			)
			deliveryOfflinePushTotal.WithLabelValues("error").Inc()
			continue
		}
		deliveryOfflinePushTotal.WithLabelValues("published").Inc()
	}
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
	if err := proto.Unmarshal(env.GetPayload(), &ev); err != nil {
		r.logger.Error("delivery: unmarshal ConversationReadEvent failed, skipping",
			slog.String("event_id", env.GetEventId()),
			slog.Any("error", err),
		)
		return nil
	}

	readerID := ev.GetUserId()
	isSingleWithPeer := ev.GetConvType() == commonv1.ConversationType_CONVERSATION_TYPE_SINGLE &&
		ev.GetPeerId() > 0 &&
		ev.GetPeerId() != readerID

	var userIDs []uint64
	if isSingleWithPeer {
		userIDs = deduplicateUserIDs(readerID, ev.GetPeerId())
	} else {
		userIDs = deduplicateUserIDs(readerID)
	}
	if len(userIDs) == 0 {
		return nil
	}

	users, err := r.batchQueryOnlineSessions(ctx, userIDs)
	if err != nil {
		return fmt.Errorf("delivery: query presence for read event %s: %w", env.GetEventId(), err)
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
	if err := proto.Unmarshal(env.GetPayload(), &ev); err != nil {
		r.logger.Error("delivery: unmarshal RelationChangedEvent failed, skipping",
			slog.String("event_id", env.GetEventId()),
			slog.Any("error", err),
		)
		return nil
	}

	action := strings.TrimSpace(ev.GetAction())
	targetIDs := []uint64{ev.GetToUserId()}
	if strings.EqualFold(action, "FRIEND_ACCEPTED") {
		targetIDs = append(targetIDs, ev.GetFromUserId())
	}
	userIDs := deduplicateUserIDs(targetIDs...)
	if len(userIDs) == 0 {
		return nil
	}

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
	switch env.GetEventType() {
	case EventTypeGroupMemberChanged:
		var ev eventsv1.GroupMemberChangedEvent
		if err := proto.Unmarshal(env.GetPayload(), &ev); err != nil {
			r.logger.Error("delivery: unmarshal GroupMemberChangedEvent failed, skipping",
				slog.String("event_id", env.GetEventId()),
				slog.Any("error", err),
			)
			return nil
		}
		userIDs := deduplicateUserIDs(ev.GetMemberIds()...)
		if len(userIDs) == 0 {
			return nil
		}
		action := strings.TrimSpace(ev.GetAction())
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
			r.logger.Error("delivery: unmarshal GroupScaleModeChangedEvent failed, skipping",
				slog.String("event_id", env.GetEventId()),
				slog.Any("error", err),
			)
			return nil
		}
		if ev.GetGroupId() == 0 {
			return nil
		}
		if r.group == nil {
			return fmt.Errorf("delivery: group client not configured for scale mode changed event %s", env.GetEventId())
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
		r.logger.Debug("delivery: ignoring unhandled group event type",
			slog.String("event_id", env.GetEventId()),
			slog.String("event_type", env.GetEventType()),
		)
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
			for start := 0; start < len(allTargets); start += gatewayPushBatchSize {
				end := start + gatewayPushBatchSize
				if end > len(allTargets) {
					end = len(allTargets)
				}
				batch := allTargets[start:end]

				pushCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				resp, err := cli.BatchPush(pushCtx, &gatewayv1.BatchPushRequest{Targets: batch})
				cancel()
				if err != nil {
					r.logger.Warn("delivery: BatchPush failed",
						slog.String("gateway_id", id),
						slog.Int("target_count", len(batch)),
						slog.Any("error", err),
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
