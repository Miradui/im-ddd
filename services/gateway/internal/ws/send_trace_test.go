package ws

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
	messagev1 "github.com/hxf/im-ddd/api/gen/go/message/v1"
	"github.com/hxf/im-ddd/services/gateway/internal/connmgr"
)

type traceMessageClient struct{ messagev1.MessageServiceClient }

func (traceMessageClient) SendMessage(context.Context, *messagev1.SendMessageRequest, ...grpc.CallOption) (*messagev1.SendMessageResponse, error) {
	return &messagev1.SendMessageResponse{MsgId: 42, Seq: 7}, nil
}

func TestSendTraceClientTimeIsDiagnosticOnly(t *testing.T) {
	prev := otel.GetTracerProvider()
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		otel.SetTracerProvider(prev)
		_ = tp.Shutdown(context.Background())
	})
	synctest.Test(t, func(t *testing.T) {
		h := NewHandler(Dependencies{Message: traceMessageClient{}})
		conn := connmgr.NewConn("trace", 1, nil)
		defer conn.Close()
		now := time.Now().UnixMilli()
		for _, sent := range []int64{now - 23, now, 0, -1, now + 1} {
			recorder.Reset()
			h.handleSendMsg(t.Context(), conn, &gatewayv1.Frame{RequestId: "req", Timestamp: sent})
			var frame gatewayv1.Frame
			select {
			case raw := <-conn.SendCh():
				if err := proto.Unmarshal(raw, &frame); err != nil {
					t.Fatal(err)
				}
			default:
				t.Fatalf("timestamp %d suppressed ACK", sent)
			}
			var ack gatewayv1.SendMsgAck
			if frame.Command != gatewayv1.Command_COMMAND_SEND_MSG_ACK || frame.RequestId != "req" ||
				proto.Unmarshal(frame.Payload, &ack) != nil || ack.MsgId != 42 || ack.Seq != 7 {
				t.Fatalf("timestamp %d changed ACK: %v", sent, &frame)
			}
			spans := recorder.Ended()
			if len(spans) != 1 || spans[0].Name() != "ws.send_msg" || spans[0].StartTime().UnixMilli() != now {
				t.Fatalf("unexpected spans: %v", spans)
			}
			attrs := attribute.NewSet(spans[0].Attributes()...)
			delay, ok := attrs.Value("im.ws.client_to_handler_ms")
			if ok != (sent > 0 && sent <= now) || (ok && delay != attribute.Int64Value(now-sent)) {
				t.Fatalf("timestamp %d: delay %v, present %v", sent, delay, ok)
			}
		}
	})
}
