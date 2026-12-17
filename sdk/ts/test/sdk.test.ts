import { create, toBinary } from '@bufbuild/protobuf';
import { describe, expect, it, vi } from 'vitest';
import {
  Command,
  IMSDK,
  MemoryStorageAdapter,
  PROTOCOL_VERSION,
  SeqGapTracker,
  buildFrame,
  decodeFrame,
  makeTextPayload,
  type WSLike,
} from '../src/index.js';
import {
  ConversationType,
  MessageItemSchema,
  MessageStatus,
  MessageType,
} from '../src/proto/common/v1/types_pb.js';
import {
  AuthRespSchema,
  FrameSchema,
  PushMsgSchema,
  ReadReceiptNotifySchema,
  RecallNotifySchema,
  SendMsgAckSchema,
  SendMsgReqSchema,
} from '../src/proto/gateway/v1/frame_pb.js';

class MockWebSocket implements WSLike {
  readyState = 1;
  binaryType = 'arraybuffer';
  onopen: ((ev: unknown) => void) | null = null;
  onmessage: ((ev: { data: unknown }) => void) | null = null;
  onerror: ((ev: unknown) => void) | null = null;
  onclose: ((ev: { code?: number; reason?: string }) => void) | null = null;
  sent: Uint8Array[] = [];
  closed = false;
  closeCode?: number;

  constructor(readonly url: string) {}

  send(data: Uint8Array | ArrayBuffer): void {
    this.sent.push(data instanceof Uint8Array ? data : new Uint8Array(data));
  }

  close(code?: number): void {
    this.closed = true;
    this.closeCode = code;
    this.readyState = 3;
  }

  triggerOpen(): void {
    this.onopen?.({});
  }

  triggerServerFrame(bytes: Uint8Array): void {
    this.onmessage?.({ data: bytes });
  }

  triggerClose(code = 1006, reason = ''): void {
    this.readyState = 3;
    this.onclose?.({ code, reason });
  }
}

describe('@im-ddd/sdk SeqGapTracker', () => {
  it('detects gaps, buffers out-of-order seqs, and advances contiguously on sync', () => {
    const tracker = new SeqGapTracker();
    expect(tracker.observe('c2c:1_2', 1)).toEqual({
      kind: 'contiguous',
      localSeq: 1,
      missingRanges: [],
    });

    const gap = tracker.observe('c2c:1_2', 4);
    expect(gap.kind).toBe('gap');
    expect(gap.localSeq).toBe(1);
    expect(gap.missingRanges).toEqual([{ startSeq: 2, endSeq: 3 }]);

    expect(tracker.observe('c2c:1_2', 1).kind).toBe('duplicate');

    const advanced = tracker.applySynced('c2c:1_2', [2, 3]);
    expect(advanced).toBe(4);
    expect(tracker.getLocalSeq('c2c:1_2')).toBe(4);
  });
});

describe('@im-ddd/sdk Protocol Compatibility', () => {
  it('tolerates forward protocol version v3 and unknown ext keys without throwing', () => {
    const raw = toBinary(
      FrameSchema,
      create(FrameSchema, {
        version: 3,
        command: Command.PONG,
        requestId: 'req-v3',
        timestamp: BigInt(Date.now()),
        payload: new Uint8Array(),
      }),
    );
    const decoded = decodeFrame(raw);
    expect(decoded.compatible).toBe(true);
    expect(decoded.frame.version).toBe(3);
    expect(decoded.forwardCompatNotice).toContain('v3');
  });

  it('rejects legacy version 0 frames', () => {
    const raw = toBinary(
      FrameSchema,
      create(FrameSchema, {
        version: 0,
        command: Command.PING,
        requestId: 'req-v0',
        timestamp: 0n,
        payload: new Uint8Array(),
      }),
    );
    const decoded = decodeFrame(raw);
    expect(decoded.compatible).toBe(false);
  });
});

describe('@im-ddd/sdk IMSDK lifecycle, retry, gap repair, failover & upload', () => {
  it('authenticates, sends with idempotent retry, repairs seq gap, and fails over on 1001 Going Away', async () => {
    const sockets: MockWebSocket[] = [];
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes('/messages?')) {
        return new Response(
          JSON.stringify({
            has_more: false,
            messages: [
              {
                msg_id: '2002',
                client_msg_id: 'cm-2',
                conversation_id: 'c2c:10_20',
                conv_type: 1,
                seq: 2,
                sender_id: '20',
                status: 1,
                text: 'gap-filled seq 2',
                created_at_ms: Date.now(),
              },
            ],
          }),
          { status: 200 },
        );
      }
      if (url.endsWith('/api/v1/media/presign')) {
        return new Response(
          JSON.stringify({
            media_id: 'm-123',
            object_key: 'uploads/m-123.txt',
            instant_hit: true,
          }),
          { status: 200 },
        );
      }
      return new Response(JSON.stringify({}), { status: 200 });
    });

    const storage = new MemoryStorageAdapter();
    const sdk = new IMSDK({
      apiBaseUrl: 'http://127.0.0.1:8080',
      wsUrls: ['ws://gw1/ws', 'ws://gw2/ws'],
      storage,
      fetchImpl: fetchMock as unknown as typeof fetch,
      webSocketFactory: (url) => {
        const ws = new MockWebSocket(url);
        sockets.push(ws);
        return ws;
      },
      heartbeatIntervalMs: 0,
      ackTimeoutMs: 40,
      maxSendRetries: 3,
      reconnectBaseDelayMs: 20,
    });

    sdk.setSession({
      userId: '10',
      username: 'alice',
      nickname: 'Alice',
      deviceId: 'dev-ts-1',
      accessToken: 'tok-123',
      refreshToken: 'ref-123',
      wsEndpoints: ['ws://gw1/ws', 'ws://gw2/ws'],
    });

    const notices: string[] = [];
    sdk.on('protocolNotice', (n) => notices.push(n.note));

    const connectPromise = sdk.connect();
    expect(sockets).toHaveLength(1);
    expect(sockets[0].url).toBe('ws://gw1/ws');
    sockets[0].triggerOpen();

    // First frame sent must be AUTH_REQ
    expect(sockets[0].sent).toHaveLength(1);
    expect(decodeFrame(sockets[0].sent[0]).frame.command).toBe(Command.AUTH_REQ);

    sockets[0].triggerServerFrame(
      buildFrame(Command.AUTH_RESP, 'auth-1', AuthRespSchema, {
        success: true,
        userId: 10n,
        gatewayId: 'gw-1',
        connId: 'conn-1',
      }),
    );
    await connectPromise;
    expect(sdk.getState()).toBe('connected');

    // Unknown future command should be safely ignored
    sockets[0].triggerServerFrame(
      toBinary(
        FrameSchema,
        create(FrameSchema, {
          version: PROTOCOL_VERSION,
          command: 999 as unknown as Command,
          requestId: 'future-cmd',
          timestamp: BigInt(Date.now()),
          payload: new Uint8Array(),
        }),
      ),
    );
    expect(notices.some((n) => n.includes('999'))).toBe(true);

    // Send text -> drop first attempt -> retry with SAME clientMsgId -> receive ACK on second attempt
    const sendPromise = sdk.sendText('c2c:10_20', 'single', '20', 'hello sdk', {
      clientMsgId: 'idem-001',
      ext: { trace_tag: 'm9', unknown_future_key: 'ok' },
    });

    await new Promise((r) => setTimeout(r, 65));
    const sendFrames = sockets[0].sent
      .map((b) => decodeFrame(b).frame)
      .filter((f) => f.command === Command.SEND_MSG_REQ);
    expect(sendFrames.length).toBeGreaterThanOrEqual(2);

    const lastSendFrame = sendFrames[sendFrames.length - 1];
    const decodedReq = decodeFrame(sockets[0].sent[sockets[0].sent.length - 1]).frame;
    expect(decodedReq.command).toBe(Command.SEND_MSG_REQ);

    sockets[0].triggerServerFrame(
      buildFrame(Command.SEND_MSG_ACK, lastSendFrame.requestId, SendMsgAckSchema, {
        clientMsgId: 'idem-001',
        msgId: 1001n,
        conversationId: 'c2c:10_20',
        seq: 1n,
        serverTsMs: BigInt(Date.now()),
      }),
    );
    const acked = await sendPromise;
    expect(acked.seq).toBe(1);
    expect(acked.msgId).toBe('1001');
    expect(await storage.listOutbox()).toHaveLength(0);

    // Push seq=3 directly (skipping seq=2) -> should auto-pull seq=2 via HTTP and deliver both
    const received: number[] = [];
    sdk.on('message', (m) => received.push(m.seq));
    sockets[0].triggerServerFrame(
      buildFrame(Command.PUSH_MSG, 'push-3', PushMsgSchema, {
        message: create(MessageItemSchema, {
          msgId: 2003n,
          clientMsgId: 'cm-3',
          conversationId: 'c2c:10_20',
          convType: ConversationType.SINGLE,
          seq: 3n,
          senderId: 20n,
          msgType: MessageType.TEXT,
          status: MessageStatus.NORMAL,
          payload: makeTextPayload('seq 3 pushed', { ext: { client: 'go-sdk' } }),
          createdAtMs: BigInt(Date.now()),
        }),
      }),
    );
    await new Promise((r) => setTimeout(r, 30));
    expect(received).toContain(3);
    expect(received).toContain(2);
    expect(sdk.gapTracker.getLocalSeq('c2c:10_20')).toBe(3);

    // Read receipt & recall events
    const receipts: number[] = [];
    sdk.on('readReceipt', (r) => receipts.push(r.readSeq));
    sockets[0].triggerServerFrame(
      buildFrame(Command.READ_RECEIPT_NOTIFY, 'rr-1', ReadReceiptNotifySchema, {
        conversationId: 'c2c:10_20',
        readerUserId: 20n,
        readSeq: 3n,
        isSelfSync: false,
        readAtMs: BigInt(Date.now()),
      }),
    );
    expect(receipts).toEqual([3]);

    sockets[0].triggerServerFrame(
      buildFrame(Command.RECALL_NOTIFY, 'rec-1', RecallNotifySchema, {
        conversationId: 'c2c:10_20',
        msgId: 1001n,
        seq: 1n,
        operatorId: 10n,
        recalledAtMs: BigInt(Date.now()),
      }),
    );
    await new Promise((r) => setTimeout(r, 15));
    const storedMsgs = await storage.getMessages('c2c:10_20');
    expect(storedMsgs.find((m) => m.msgId === '1001')?.status).toBe('recalled');
    expect(storedMsgs.find((m) => m.msgId === '1001')?.text).toBe('');

    // Upload media (instant hit)
    const upload = await sdk.uploadMedia({
      fileName: 'hello.txt',
      mimeType: 'text/plain',
      bytes: new TextEncoder().encode('hello media'),
    });
    expect(upload.mediaId).toBe('m-123');
    expect(upload.instantHit).toBe(true);

    // Gateway 1001 Going Away should immediately fail over to ws://gw2/ws (not kick)
    sockets[0].triggerClose(1001, 'gateway draining');
    await new Promise((r) => setTimeout(r, 140));
    expect(sockets).toHaveLength(2);
    expect(sockets[1].url).toBe('ws://gw2/ws');
    expect(sdk.getState()).toBe('reconnecting');

    sdk.disconnect();
    expect(sdk.getState()).toBe('disconnected');
  });
});
