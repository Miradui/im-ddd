package chat

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	gatewayv1 "github.com/hxf/im-ddd/api/gen/go/gateway/v1"
	"github.com/hxf/im-ddd/clients/cli-bench/internal/client"
)

// Config configures the interactive CLI chat client.
type Config struct {
	APIURL   string
	WSURL    string
	Username string
	Password string
	Register bool
	DeviceID string
	In       io.Reader
	Out      io.Writer
}

// Run starts an interactive chat session against the im-ddd cluster.
func Run(parentCtx context.Context, cfg Config) error {
	if strings.TrimSpace(cfg.Username) == "" {
		return errors.New("--username is required")
	}
	if cfg.Password == "" {
		return errors.New("--password is required")
	}
	if cfg.DeviceID == "" {
		cfg.DeviceID = "cli-" + uuid.NewString()[:8]
	}
	in := cfg.In
	if in == nil {
		in = os.Stdin
	}
	out := cfg.Out
	if out == nil {
		out = os.Stdout
	}

	ctx, cancel := context.WithCancel(parentCtx)
	defer cancel()

	httpCli := client.NewHTTPClient(cfg.APIURL, 15*time.Second)

	if cfg.Register {
		if _, err := httpCli.Register(ctx, cfg.Username, cfg.Password, cfg.Username); err != nil {
			return fmt.Errorf("register user %q: %w", cfg.Username, err)
		}
		fmt.Fprintf(out, "Registered user %q\n", cfg.Username)
	}

	sess, err := httpCli.Login(ctx, cfg.Username, cfg.Password, cfg.DeviceID, 1)
	if err != nil {
		return fmt.Errorf("login user %q: %w", cfg.Username, err)
	}

	wsURL := strings.TrimSpace(cfg.WSURL)
	if wsURL == "" {
		if len(sess.WSEndpoints) > 0 {
			wsURL = sess.WSEndpoints[0]
		} else {
			wsURL = httpCli.DiscoverWSEndpoints(ctx)[0]
		}
	}

	wsCli, lat, err := client.DialAndAuth(ctx, wsURL, sess)
	if err != nil {
		return fmt.Errorf("connect ws %s: %w", wsURL, err)
	}
	defer wsCli.Close()
	wsCli.StartHeartbeat(ctx, 25*time.Second)

	var (
		outMu      sync.Mutex
		stateMu    sync.Mutex
		activePeer uint64
		activeConv string
		localSeqs  = make(map[string]uint64)
	)

	printf := func(format string, args ...any) {
		outMu.Lock()
		defer outMu.Unlock()
		fmt.Fprintf(out, format, args...)
	}

	printf("Connected as %s (user_id=%d, device=%s) -> %s (gateway=%s, conn=%s, auth=%dms)\n",
		sess.Username, sess.UserID, sess.DeviceID, wsURL, wsCli.GatewayID(), wsCli.ConnID(), lat.Milliseconds())
	printf("Commands: /me | /convs | /use <peer_user_id|username> | /send <text> | /sync | /read <seq> | /help | /quit\n\n")

	// Async inbound event listener.
	listenerDone := make(chan struct{})
	go func() {
		defer close(listenerDone)
		for {
			select {
			case f := <-wsCli.Inbox():
				switch f.Command {
				case gatewayv1.Command_COMMAND_PUSH_MSG:
					var push gatewayv1.PushMsg
					if err := proto.Unmarshal(f.Payload, &push); err != nil || push.Message == nil {
						continue
					}
					m := push.Message
					stateMu.Lock()
					if m.Seq > localSeqs[m.ConversationId] {
						localSeqs[m.ConversationId] = m.Seq
					}
					stateMu.Unlock()
					tag := "PUSH"
					if push.IsSelfSync {
						tag = "SELF-SYNC"
					}
					printf("\r[%s] conv=%s seq=%d from=%d msg_id=%d | %s\n> ",
						tag, m.ConversationId, m.Seq, m.SenderId, m.MsgId, client.DecodeText(m))

				case gatewayv1.Command_COMMAND_SEND_MSG_ACK:
					var ack gatewayv1.SendMsgAck
					if err := proto.Unmarshal(f.Payload, &ack); err != nil {
						continue
					}
					stateMu.Lock()
					if ack.Seq > localSeqs[ack.ConversationId] {
						localSeqs[ack.ConversationId] = ack.Seq
					}
					stateMu.Unlock()
					printf("\r[ACK] conv=%s msg_id=%d seq=%d client_msg_id=%s\n> ",
						ack.ConversationId, ack.MsgId, ack.Seq, ack.ClientMsgId)

				case gatewayv1.Command_COMMAND_RECALL_NOTIFY:
					var rn gatewayv1.RecallNotify
					if err := proto.Unmarshal(f.Payload, &rn); err != nil {
						continue
					}
					printf("\r[RECALL] conv=%s msg_id=%d seq=%d operator=%d\n> ",
						rn.ConversationId, rn.MsgId, rn.Seq, rn.OperatorId)

				case gatewayv1.Command_COMMAND_READ_RECEIPT_NOTIFY:
					var rr gatewayv1.ReadReceiptNotify
					if err := proto.Unmarshal(f.Payload, &rr); err != nil {
						continue
					}
					printf("\r[READ_RECEIPT] conv=%s reader=%d read_seq=%d self_sync=%v\n> ",
						rr.ConversationId, rr.ReaderUserId, rr.ReadSeq, rr.IsSelfSync)

				case gatewayv1.Command_COMMAND_SYNC_NOTIFY:
					var sn gatewayv1.SyncNotify
					if err := proto.Unmarshal(f.Payload, &sn); err != nil {
						continue
					}
					printf("\r[SYNC_NOTIFY] conv=%s max_seq=%d (run /sync to pull)\n> ",
						sn.ConversationId, sn.MaxSeq)

				case gatewayv1.Command_COMMAND_KICK_NOTIFY:
					var kn gatewayv1.KickNotify
					if err := proto.Unmarshal(f.Payload, &kn); err != nil {
						continue
					}
					printf("\r[KICK] disconnected by server: reason=%s by_device=%s\n", kn.Reason, kn.ByDevice)

				case gatewayv1.Command_COMMAND_ERROR:
					var ep gatewayv1.ErrorPayload
					if err := proto.Unmarshal(f.Payload, &ep); err != nil {
						continue
					}
					printf("\r[ERROR] code=%d msg=%s\n> ", ep.Code, ep.Message)
				}
			case <-wsCli.Closed():
				printf("\r[DISCONNECTED] WebSocket connection closed.\n")
				return
			case <-ctx.Done():
				return
			}
		}
	}()

	sendText := func(text string) {
		text = strings.TrimSpace(text)
		if text == "" {
			return
		}
		stateMu.Lock()
		peer := activePeer
		conv := activeConv
		stateMu.Unlock()
		if peer == 0 || conv == "" {
			printf("No active peer. Use `/use <peer_user_id>` first.\n")
			return
		}
		cMsgID := "cli-" + uuid.NewString()
		if err := wsCli.SendTextMessage(cMsgID, cMsgID, conv, peer, text, nil); err != nil {
			printf("Send failed: %v\n", err)
		}
	}

	scanner := bufio.NewScanner(in)
	for {
		printf("> ")
		if !scanner.Scan() {
			break
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		if !strings.HasPrefix(line, "/") {
			sendText(line)
			continue
		}

		fields := strings.Fields(line)
		cmd := strings.ToLower(fields[0])

		switch cmd {
		case "/quit", "/exit":
			printf("Bye.\n")
			cancel()
			_ = wsCli.Close()
			<-listenerDone
			return nil

		case "/help":
			printf("Commands:\n")
			printf("  /me                          Show current user & connection details\n")
			printf("  /convs                       List conversations from server\n")
			printf("  /use <peer_user_id|username> Select active single-chat peer\n")
			printf("  /send <text>                 Send message to active peer (or type plain text)\n")
			printf("  /sync                        Sync messages for active conversation\n")
			printf("  /read <seq>                  Send MarkReadReq for active conversation\n")
			printf("  /quit                        Disconnect and exit\n")

		case "/me":
			stateMu.Lock()
			peer, conv := activePeer, activeConv
			lseq := localSeqs[conv]
			stateMu.Unlock()
			printf("User: %s (id=%d) | Device: %s | Gateway: %s (%s)\n",
				sess.Username, sess.UserID, sess.DeviceID, wsCli.GatewayID(), wsCli.ConnID())
			if conv != "" {
				printf("Active Conversation: %s (peer=%d, local_seq=%d)\n", conv, peer, lseq)
			} else {
				printf("Active Conversation: <none>\n")
			}

		case "/convs":
			convs, latestVer, _, err := httpCli.SyncConversations(ctx, sess.AccessToken, 0, 50)
			if err != nil {
				printf("SyncConversations failed: %v\n", err)
				continue
			}
			printf("Conversations (count=%d, latest_ver=%d):\n", len(convs), latestVer)
			for _, c := range convs {
				printf("  %-28s peer=%-20s max_seq=%-4d read_seq=%-4d unread=%-3d preview=%q\n",
					c.ConversationID, c.PeerID, c.MaxSeq, c.ReadSeq, c.UnreadCount, c.LastMsgPreview)
			}

		case "/use":
			if len(fields) < 2 {
				printf("Usage: /use <peer_user_id|username>\n")
				continue
			}
			arg := strings.TrimPrefix(fields[1], "@")
			peerID, err := strconv.ParseUint(arg, 10, 64)
			if err != nil {
				prof, lookupErr := httpCli.LookupUser(ctx, sess.AccessToken, arg)
				if lookupErr != nil {
					printf("Could not resolve peer %q as user_id or username: %v\n", arg, lookupErr)
					continue
				}
				peerID = prof.UserID
				printf("Resolved username %q -> user_id=%d\n", prof.Username, peerID)
			}
			convID := client.SingleConvID(sess.UserID, peerID)
			stateMu.Lock()
			activePeer = peerID
			activeConv = convID
			stateMu.Unlock()
			printf("Active peer set to %d (conversation=%s)\n", peerID, convID)

		case "/send":
			text := strings.TrimSpace(strings.TrimPrefix(line, fields[0]))
			if text == "" {
				printf("Usage: /send <text>\n")
				continue
			}
			sendText(text)

		case "/sync":
			stateMu.Lock()
			conv := activeConv
			fromSeq := localSeqs[conv] + 1
			stateMu.Unlock()
			if conv == "" {
				printf("No active conversation. Use `/use <peer_user_id>` first.\n")
				continue
			}
			msgs, hasMore, err := httpCli.SyncMessages(ctx, sess.AccessToken, conv, fromSeq, 0, 50)
			if err != nil {
				printf("SyncMessages failed: %v\n", err)
				continue
			}
			printf("Synced %d message(s) from seq>=%d (has_more=%v):\n", len(msgs), fromSeq, hasMore)
			for _, m := range msgs {
				printf("  seq=%-4d from=%-20s msg_id=%-20s | %s\n", m.Seq, m.SenderIDStr, m.MsgIDStr, m.Text)
				stateMu.Lock()
				if m.Seq > localSeqs[conv] {
					localSeqs[conv] = m.Seq
				}
				stateMu.Unlock()
			}

		case "/read":
			if len(fields) < 2 {
				printf("Usage: /read <seq>\n")
				continue
			}
			readSeq, err := strconv.ParseUint(fields[1], 10, 64)
			if err != nil || readSeq == 0 {
				printf("Invalid seq %q\n", fields[1])
				continue
			}
			stateMu.Lock()
			conv := activeConv
			stateMu.Unlock()
			if conv == "" {
				printf("No active conversation. Use `/use <peer_user_id>` first.\n")
				continue
			}
			if err := wsCli.SendMarkRead(conv, readSeq); err != nil {
				printf("MarkRead failed: %v\n", err)
			} else {
				printf("Sent MarkReadReq(conv=%s, read_seq=%d)\n", conv, readSeq)
			}

		default:
			printf("Unknown command %q (type /help for commands)\n", cmd)
		}
	}

	cancel()
	_ = wsCli.Close()
	<-listenerDone
	return scanner.Err()
}
