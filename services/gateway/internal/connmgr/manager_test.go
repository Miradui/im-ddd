package connmgr

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	"google.golang.org/protobuf/proto"

	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
)

func TestManager_ConcurrentAddGetRemove(t *testing.T) {
	mgr := NewManager(16)
	const workers = 16
	const perWorker = 50

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				id := fmt.Sprintf("conn-%d-%d", worker, i)
				c := NewConn(id, 8, nil)
				mgr.Add(c)
				got, ok := mgr.Get(id)
				if !ok || got != c {
					t.Errorf("expected to find conn %s", id)
				}
			}
		}(w)
	}
	wg.Wait()

	if got := mgr.Count(); got != workers*perWorker {
		t.Fatalf("expected count=%d, got %d", workers*perWorker, got)
	}

	// Remove half concurrently
	for w := 0; w < workers/2; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				id := fmt.Sprintf("conn-%d-%d", worker, i)
				if _, ok := mgr.Remove(id); !ok {
					t.Errorf("expected remove %s to succeed", id)
				}
			}
		}(w)
	}
	wg.Wait()

	if got := mgr.Count(); got != (workers/2)*perWorker {
		t.Fatalf("expected count=%d after half removal, got %d", (workers/2)*perWorker, got)
	}

	mgr.CloseAll("SHUTDOWN")
	if got := mgr.Count(); got != 0 {
		t.Fatalf("expected count=0 after CloseAll, got %d", got)
	}
}

func TestConn_BoundedSendQueueBackpressure(t *testing.T) {
	conn := NewConn("conn-slow", DefaultSendBufferSize, nil)
	frame := &gatewayv1.Frame{
		Version: 1,
		Command: gatewayv1.Command_COMMAND_PONG,
	}

	for i := 0; i < DefaultSendBufferSize; i++ {
		if err := conn.SendFrame(frame); err != nil {
			t.Fatalf("SendFrame %d unexpectedly failed: %v", i, err)
		}
	}

	// 257th frame must fail fast with ErrSendQueueFull (no OOM / no blocking)
	if err := conn.SendFrame(frame); !errors.Is(err, ErrSendQueueFull) {
		t.Fatalf("expected ErrSendQueueFull, got %v", err)
	}

	// Drain one slot -> next send succeeds
	<-conn.SendCh()
	if err := conn.SendFrame(frame); err != nil {
		t.Fatalf("expected send after drain to succeed, got %v", err)
	}

	// Close -> further sends return ErrConnClosed
	conn.Close()
	if err := conn.SendFrame(frame); !errors.Is(err, ErrConnClosed) {
		t.Fatalf("expected ErrConnClosed after Close, got %v", err)
	}
}

func TestConn_KickDeliversKickNotifyEvenWhenSendQueueFull(t *testing.T) {
	conn := NewConn("conn-kick", 2, nil)
	_ = conn.SendBytes([]byte("a"))
	_ = conn.SendBytes([]byte("b"))

	if err := conn.Kick("LOGIN_ELSEWHERE", "dev-2"); err != nil {
		t.Fatalf("Kick failed: %v", err)
	}

	raw := <-conn.KickCh()
	var frame gatewayv1.Frame
	if err := proto.Unmarshal(raw, &frame); err != nil {
		t.Fatalf("unmarshal kick frame: %v", err)
	}
	if frame.Command != gatewayv1.Command_COMMAND_KICK_NOTIFY {
		t.Fatalf("expected COMMAND_KICK_NOTIFY, got %v", frame.Command)
	}

	var notify gatewayv1.KickNotify
	if err := proto.Unmarshal(frame.Payload, &notify); err != nil {
		t.Fatalf("unmarshal kick notify payload: %v", err)
	}
	if notify.Reason != "LOGIN_ELSEWHERE" || notify.ByDevice != "dev-2" {
		t.Fatalf("unexpected kick notify: %+v", &notify)
	}
}
