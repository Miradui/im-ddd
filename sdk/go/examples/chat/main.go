package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/hxf/im-ddd/sdk/go/imclient"
)

// Standalone Go CLI chat client built exclusively on sdk/go/imclient.
func main() {
	apiURL := flag.String("api", "http://127.0.0.1:8080", "API base URL")
	wsURL := flag.String("ws", "", "Optional explicit WebSocket gateway URL")
	caFile := flag.String("ca", "", "Optional PEM CA certificate path for HTTPS/WSS verification")
	username := flag.String("user", "m9_go_cli", "Username")
	password := flag.String("pass", "Passw0rd!", "Password")
	peer := flag.String("peer", "", "Peer username to chat with")
	sendOnce := flag.String("send", "", "Optional one-shot text message to send and exit after reply/timeout")
	expectFromPeer := flag.Int("expect", 0, "Wait until N incoming messages from peer arrive before exiting (for scripts/interop)")
	timeoutSec := flag.Int("timeout", 15, "Timeout in seconds for non-interactive mode")
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(*timeoutSec)*time.Second)
	defer cancel()

	var wsURLs []string
	if *wsURL != "" {
		wsURLs = []string{*wsURL}
	}

	receivedCh := make(chan imclient.Message, 32)
	receiptCh := make(chan imclient.ReadReceipt, 16)

	var tlsCfg *tls.Config
	if *caFile != "" {
		pemBytes, err := os.ReadFile(*caFile)
		if err != nil {
			log.Fatalf("read ca file: %v", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			log.Fatalf("parse ca cert failed")
		}
		tlsCfg = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}

	client := imclient.New(imclient.Config{
		APIBaseURL:    *apiURL,
		WSURLs:        wsURLs,
		TLSConfig:     tlsCfg,
		Platform:      "desktop",
		AutoReconnect: true,
		OnStateChange: func(prev, next imclient.ConnectionState, gw string) {
			fmt.Printf("[go-sdk] state %s -> %s %s\n", prev, next, gw)
		},
		OnMessage: func(msg imclient.Message) {
			fmt.Printf("[go-sdk] recv conv=%s seq=%d from=%d text=%q ext=%v\n",
				msg.ConversationID, msg.Seq, msg.SenderID, msg.Text, msg.Ext)
			select {
			case receivedCh <- msg:
			default:
			}
		},
		OnReadReceipt: func(rr imclient.ReadReceipt) {
			fmt.Printf("[go-sdk] read-receipt conv=%s reader=%d readSeq=%d\n",
				rr.ConversationID, rr.ReaderUserID, rr.ReadSeq)
			select {
			case receiptCh <- rr:
			default:
			}
		},
	})
	defer client.Close()

	_, _ = client.HTTP.Register(ctx, *username, *password, *username)
	sess, err := client.Login(ctx, *username, *password)
	if err != nil {
		log.Fatalf("login failed: %v", err)
	}
	fmt.Printf("[go-sdk] logged in user=%s id=%d\n", sess.Username, sess.UserID)

	if err := client.Connect(ctx); err != nil {
		log.Fatalf("connect failed: %v", err)
	}

	if *peer == "" {
		fmt.Println("[go-sdk] connected (no -peer specified); press Ctrl+C to exit")
		<-ctx.Done()
		return
	}

	peerID, _, err := client.HTTP.LookupUser(ctx, *peer)
	if err != nil {
		log.Fatalf("lookup peer %q: %v", *peer, err)
	}
	convID := imclient.MakeSingleConversationID(sess.UserID, peerID)

	if *sendOnce != "" || *expectFromPeer > 0 {
		if *sendOnce != "" {
			msg, err := client.SendText(ctx, convID, imclient.ConvSingle, peerID, *sendOnce, &imclient.SendOptions{
				Ext: map[string]string{"sdk": "go", "client": "cli"},
			})
			if err != nil {
				log.Fatalf("send failed: %v", err)
			}
			fmt.Printf("[go-sdk] sent seq=%d msgId=%d\n", msg.Seq, msg.MsgID)
		}
		got := 0
		for got < *expectFromPeer {
			select {
			case m := <-receivedCh:
				if m.SenderID == peerID {
					got++
					_ = client.MarkRead(ctx, convID, m.Seq)
				}
			case <-ctx.Done():
				log.Fatalf("timed out waiting for %d messages from %s (got %d)", *expectFromPeer, *peer, got)
			}
		}
		if *expectFromPeer > 0 {
			time.Sleep(400 * time.Millisecond)
		}
		return
	}

	fmt.Printf("[go-sdk] chatting with %s (%s). Type a line and press Enter:\n", *peer, convID)
	sc := bufio.NewScanner(os.Stdin)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		if line == "/quit" {
			return
		}
		msg, err := client.SendText(context.Background(), convID, imclient.ConvSingle, peerID, line, &imclient.SendOptions{
			Ext: map[string]string{"sdk": "go"},
		})
		if err != nil {
			fmt.Printf("[go-sdk] send error: %v\n", err)
			continue
		}
		fmt.Printf("[go-sdk] sent seq=%d msgId=%d\n", msg.Seq, msg.MsgID)
	}
}
