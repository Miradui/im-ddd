package bench

import (
	"time"

	"google.golang.org/protobuf/proto"

	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
)

// A send is registered before writing, so a fast response cannot race its
// registration. Closing written publishes the outcome to the pair observer.
type sendAttempt struct {
	id      string
	pos     int
	written chan struct{}
	at      time.Time
	ok      bool
}

type observation struct {
	clientID string
	msgID    uint64
	seq      uint64
	at       time.Time
}

type accepted struct {
	observation
	pos         int
	sentAt      time.Time
	deliveredAt time.Time
}

// Only the pair observer updates the indexes and measurements. An ACK is
// authoritative for the mapping between client ID, message ID and sequence.
type pairTracker struct {
	convID   string
	senderID uint64
	attempts map[string]*sendAttempt
	rejected map[string]bool
	acks     map[string]*accepted
	byMsgID  map[uint64]*accepted
	bySeq    map[uint64]*accepted
	pending  map[uint64][]observation

	delivered                      int
	duplicateAcks, duplicatePushes int64
	invalidAcks, invalidPushes     int64
	errors, rateLimited            int64
}

func newPairTracker(p *userPair, n int) *pairTracker {
	return &pairTracker{
		convID: p.convID, senderID: p.sender.UserID,
		attempts: make(map[string]*sendAttempt, n),
		rejected: make(map[string]bool),
		acks:     make(map[string]*accepted, n),
		byMsgID:  make(map[uint64]*accepted, n),
		bySeq:    make(map[uint64]*accepted, n),
		pending:  make(map[uint64][]observation),
	}
}

func (t *pairTracker) sent(id string, at time.Time) bool {
	a := t.attempts[id]
	if a == nil {
		return false
	}
	<-a.written
	return a.ok && !at.Before(a.at)
}

func (t *pairTracker) observe(f *gatewayv1.Frame, sender bool, at time.Time) {
	switch f.GetCommand() {
	case gatewayv1.Command_COMMAND_SEND_MSG_ACK:
		var ack gatewayv1.SendMsgAck
		if !sender || proto.Unmarshal(f.Payload, &ack) != nil || ack.ConversationId != t.convID ||
			ack.ClientMsgId == "" || f.RequestId != ack.ClientMsgId || ack.MsgId == 0 || ack.Seq == 0 ||
			!t.sent(ack.ClientMsgId, at) || t.rejected[ack.ClientMsgId] {
			t.invalidAcks++
			return
		}
		t.accept(observation{ack.ClientMsgId, ack.MsgId, ack.Seq, at})
	case gatewayv1.Command_COMMAND_PUSH_MSG:
		var push gatewayv1.PushMsg
		if proto.Unmarshal(f.Payload, &push) != nil {
			t.invalidPushes++
			return
		}
		if sender && push.IsSelfSync {
			return // Sender-side device sync is not peer delivery.
		}
		m := push.Message
		if sender || push.IsSelfSync || m == nil || m.SenderId != t.senderID || m.ConversationId != t.convID ||
			m.MsgId == 0 || m.Seq == 0 || (m.ClientMsgId != "" && !t.sent(m.ClientMsgId, at)) {
			t.invalidPushes++
			return
		}
		o := observation{m.ClientMsgId, m.MsgId, m.Seq, at}
		if a := t.byMsgID[o.msgID]; a != nil {
			t.deliver(a, o)
		} else if t.acks[o.clientID] != nil || t.bySeq[o.seq] != nil || t.rejected[o.clientID] {
			t.invalidPushes++
		} else {
			// Even a push without client_msg_id can be matched once its ACK arrives.
			t.pending[o.msgID] = append(t.pending[o.msgID], o)
		}
	case gatewayv1.Command_COMMAND_ERROR:
		var ep gatewayv1.ErrorPayload
		t.errors++
		if proto.Unmarshal(f.Payload, &ep) != nil || ep.Code == 0 {
			return
		}
		if ep.Code == 429 {
			t.rateLimited++
		}
		// ERROR resolves only its own send, never another missing ACK.
		if sender && t.sent(f.RequestId, at) && t.acks[f.RequestId] == nil {
			t.rejected[f.RequestId] = true
		}
	}
}

func (t *pairTracker) accept(o observation) {
	if a := t.acks[o.clientID]; a != nil {
		if a.msgID == o.msgID && a.seq == o.seq {
			t.duplicateAcks++
		} else {
			t.invalidAcks++
		}
		return
	}
	if t.byMsgID[o.msgID] != nil || t.bySeq[o.seq] != nil {
		t.invalidAcks++
		return
	}
	attempt := t.attempts[o.clientID]
	a := &accepted{observation: o, pos: attempt.pos, sentAt: attempt.at}
	t.acks[o.clientID], t.byMsgID[o.msgID], t.bySeq[o.seq] = a, a, a
	for _, p := range t.pending[o.msgID] {
		t.deliver(a, p)
	}
	delete(t.pending, o.msgID)
}

func (t *pairTracker) deliver(a *accepted, o observation) {
	if o.seq != a.seq || (o.clientID != "" && o.clientID != a.clientID) || o.at.Before(a.sentAt) {
		t.invalidPushes++
	} else if !a.deliveredAt.IsZero() {
		t.duplicatePushes++
	} else {
		a.deliveredAt = o.at
		t.delivered++
	}
}
