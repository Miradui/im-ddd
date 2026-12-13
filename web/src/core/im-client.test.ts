import { create } from '@bufbuild/protobuf';
import { describe, expect, it, vi } from 'vitest';
import { IMHttpClient } from '@/core/api/http-client';
import {
  chatMessageToStoredMessage,
  dtoToChatMessage,
  IMClient,
  normalizeGatewayEndpoints,
  rotateGatewayEndpointsBySeed,
  storedMessageToChatMessage,
} from '@/core/im-client';
import {
  buildFrame,
  decodeFramePayload,
  ProtobufFrameCodec,
} from '@/core/transport/frame-codec';
import { parseHighlightSegments } from '@/features/search/SearchModal';
import {
  ConversationType,
  FileBodySchema,
  ImageBodySchema,
  MessageItemSchema,
  MessagePayloadSchema,
  MessageStatus,
  MessageType,
  Platform,
  TextBodySchema,
} from '@/gen/proto/common/v1/types_pb';
import {
  AuthReqSchema,
  AuthRespSchema,
  ClientAckSchema,
  Command,
  ErrorPayloadSchema,
  KickNotifySchema,
  PongPayloadSchema,
  PushMsgSchema,
  ReadReceiptNotifySchema,
  RecallNotifySchema,
  SendMsgAckSchema,
  SendMsgReqSchema,
  SyncNotifySchema,
  SystemNotifySchema,
} from '@/gen/proto/gateway/v1/frame_pb';
import { useConversationStore } from '@/stores/conversationStore';
import { mergeAndSortMessages, useMessageStore } from '@/stores/messageStore';

const WS_CONNECTING = 0;
const WS_OPEN = 1;
const WS_CLOSED = 3;

class MockWebSocket {
  static CONNECTING = WS_CONNECTING;
  static OPEN = WS_OPEN;
  static CLOSED = WS_CLOSED;

  readonly url: string;
  binaryType: BinaryType = 'arraybuffer';
  readyState = WS_CONNECTING;
  sentBuffers: ArrayBuffer[] = [];

  onopen: ((ev: Event) => void) | null = null;
  onmessage: ((ev: MessageEvent) => void) | null = null;
  onerror: ((ev: Event) => void) | null = null;
  onclose: ((ev: CloseEvent) => void) | null = null;

  constructor(url: string) {
    this.url = url;
  }

  send(data: ArrayBuffer): void {
    this.sentBuffers.push(data);
  }

  close(code = 1000, reason = ''): void {
    this.readyState = WS_CLOSED;
    this.onclose?.({ code, reason, wasClean: true } as CloseEvent);
  }

  triggerOpen(): void {
    this.readyState = WS_OPEN;
    this.onopen?.({} as Event);
  }

  triggerBinary(bytes: Uint8Array): void {
    const buf = bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength);
    this.onmessage?.({ data: buf } as MessageEvent);
  }
}

// Ensure global WebSocket constants exist in Node test environment
if (typeof globalThis.WebSocket === 'undefined') {
  (globalThis as unknown as { WebSocket: typeof MockWebSocket }).WebSocket = MockWebSocket;
}

describe('IMClient protocol & sync engine', () => {
  const codec = new ProtobufFrameCodec();

  function setupTestClient(fetchMock?: ReturnType<typeof vi.fn>) {
    const sockets: MockWebSocket[] = [];
    const defaultFetch =
      fetchMock ??
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url.startsWith('/api/v1/conversations/sync')) {
          return new Response(
            JSON.stringify({ conversations: [], latest_version: 0, has_more: false }),
            { status: 200, headers: { 'content-type': 'application/json' } },
          );
        }
        return new Response(JSON.stringify({ messages: [], has_more: false }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        });
      });

    const httpClient = new IMHttpClient({
      fetchImpl: defaultFetch as unknown as typeof fetch,
      authHooks: {
        getAccessToken: () => 'jwt-alice',
        getRefreshToken: () => 'ref-alice',
        getDeviceId: () => 'web-tab1',
      },
    });

    const client = new IMClient({
      httpClient,
      heartbeatIntervalMs: 0,
      ackTimeoutMs: 100,
      webSocketFactory: (url) => {
        const ws = new MockWebSocket(url);
        sockets.push(ws);
        return ws as unknown as WebSocket;
      },
    });

    client.setSessionIdentity({
      userId: '1001',
      deviceId: 'web-tab1',
      accessToken: 'jwt-alice',
    });

    return { client, sockets, fetchMock: defaultFetch };
  }

  it('completes AUTH_REQ -> AUTH_RESP handshake, measures PONG RTT, and handles SEND_MSG_REQ -> ACK', async () => {
    const { client, sockets } = setupTestClient();
    const onAuthenticated = vi.fn();
    const onAck = vi.fn();
    const onRtt = vi.fn();
    client.on('authenticated', onAuthenticated);
    client.on('messageAck', onAck);
    client.on('rttUpdate', onRtt);

    client.connect('gw-1');
    expect(sockets).toHaveLength(1);
    const ws = sockets[0];
    ws.triggerOpen();

    // First frame sent must be AUTH_REQ
    expect(ws.sentBuffers).toHaveLength(1);
    const authFrame = codec.decode(ws.sentBuffers[0]);
    expect(authFrame.command).toBe(Command.AUTH_REQ);
    const authReq = decodeFramePayload(authFrame, AuthReqSchema);
    expect(authReq.accessToken).toBe('jwt-alice');
    expect(authReq.deviceId).toBe('web-tab1');
    expect(authReq.platform).toBe(Platform.WEB);

    // Server responds with AUTH_RESP
    const authResp = create(AuthRespSchema, {
      success: true,
      userId: 1001n,
      gatewayId: 'gw-1',
      connId: 'conn-xyz',
      serverTsMs: BigInt(Date.now()),
      errorMsg: '',
    });
    ws.triggerBinary(codec.encode(buildFrame(Command.AUTH_RESP, 'resp-1', AuthRespSchema, authResp)));

    expect(client.getStatus()).toBe('connected');
    expect(client.getConnId()).toBe('conn-xyz');
    expect(onAuthenticated).toHaveBeenCalledWith(
      expect.objectContaining({
        userId: '1001',
        gatewayId: 'gw-1',
        connId: 'conn-xyz',
      }),
    );

    // Server replies PONG
    const pong = create(PongPayloadSchema, {
      clientTsMs: BigInt(Date.now() - 25),
      serverTsMs: BigInt(Date.now()),
    });
    ws.triggerBinary(codec.encode(buildFrame(Command.PONG, 'pong-1', PongPayloadSchema, pong)));
    expect(onRtt).toHaveBeenCalledTimes(1);
    expect(client.getRttMs()).toBeGreaterThanOrEqual(20);

    // Send single-chat text message
    const optimistic = await client.sendTextMessage('1002', 'Hello Bob');
    expect(optimistic.conversationId).toBe('c2c:1001_1002');
    expect(optimistic.status).toBe('sending');

    const sentFrame = codec.decode(ws.sentBuffers[ws.sentBuffers.length - 1]);
    expect(sentFrame.command).toBe(Command.SEND_MSG_REQ);
    const sendReq = decodeFramePayload(sentFrame, SendMsgReqSchema);
    expect(sendReq.clientMsgId).toBe(optimistic.clientMsgId);
    expect(sendReq.conversationId).toBe('c2c:1001_1002');
    expect(sendReq.convType).toBe(ConversationType.SINGLE);
    expect(sendReq.targetId).toBe(1002n);
    expect(sendReq.payload?.body.case).toBe('text');

    // Server returns SEND_MSG_ACK
    const ack = create(SendMsgAckSchema, {
      clientMsgId: optimistic.clientMsgId,
      conversationId: 'c2c:1001_1002',
      msgId: 900001n,
      seq: 1n,
      serverTsMs: BigInt(Date.now()),
    });
    ws.triggerBinary(codec.encode(buildFrame(Command.SEND_MSG_ACK, 'ack-1', SendMsgAckSchema, ack)));

    expect(onAck).toHaveBeenCalledWith(
      expect.objectContaining({
        clientMsgId: optimistic.clientMsgId,
        msgId: '900001',
        seq: 1,
      }),
    );
    expect(client.getGapTracker().getLocalSeq('c2c:1001_1002')).toBe(1);

    client.destroy();
  });

  it('drops next PUSH_MSG when chaos switch is armed, then auto-pulls missing gap over HTTP', async () => {
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.startsWith('/api/v1/conversations/sync')) {
        return new Response(
          JSON.stringify({ conversations: [], latest_version: 0, has_more: false }),
          { status: 200, headers: { 'content-type': 'application/json' } },
        );
      }
      if (url.includes('/messages?from_seq=2&to_seq=2')) {
        return new Response(
          JSON.stringify({
            messages: [
              {
                msg_id: '8002',
                conversation_id: 'c2c:1001_1002',
                conv_type: 1,
                seq: 2,
                sender_id: '1002',
                client_msg_id: 'cli-bob-2',
                msg_type: 1,
                text: 'Recovered missing msg 2',
                status: 1,
                created_at_ms: 1733900002000,
              },
            ],
            has_more: false,
          }),
          { status: 200, headers: { 'content-type': 'application/json' } },
        );
      }
      return new Response(JSON.stringify({ messages: [], has_more: false }), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      });
    });

    const { client, sockets } = setupTestClient(fetchMock);
    const syncedEvents: Array<{ conversationId: string; localSeq: number; count: number }> = [];
    client.on('messagesSynced', (ev) => {
      syncedEvents.push({
        conversationId: ev.conversationId,
        localSeq: ev.localSeq,
        count: ev.messages.length,
      });
    });

    client.connect('gw-1');
    const ws = sockets[0];
    ws.triggerOpen();
    ws.triggerBinary(
      codec.encode(
        buildFrame(
          Command.AUTH_RESP,
          'r1',
          AuthRespSchema,
          create(AuthRespSchema, {
            success: true,
            userId: 1001n,
            gatewayId: 'gw-1',
            connId: 'c1',
            serverTsMs: BigInt(Date.now()),
            errorMsg: '',
          }),
        ),
      ),
    );

    const makePush = (seq: number, text: string) =>
      codec.encode(
        buildFrame(
          Command.PUSH_MSG,
          `push-${seq}`,
          PushMsgSchema,
          create(PushMsgSchema, {
            isSelfSync: false,
            message: create(MessageItemSchema, {
              msgId: BigInt(8000 + seq),
              conversationId: 'c2c:1001_1002',
              convType: ConversationType.SINGLE,
              seq: BigInt(seq),
              senderId: 1002n,
              clientMsgId: `cli-bob-${seq}`,
              msgType: MessageType.TEXT,
              payload: create(MessagePayloadSchema, {
                body: {
                  case: 'text',
                  value: create(TextBodySchema, {
                    content: text,
                    mentionedUserIds: [],
                    mentionAll: false,
                  }),
                },
                ext: {},
              }),
              status: MessageStatus.NORMAL,
              createdAtMs: BigInt(1733900000000 + seq * 1000),
            }),
          }),
        ),
      );

    // 1. Contiguous seq=1 arrives -> localSeq becomes 1 and CLIENT_ACK sent
    ws.triggerBinary(makePush(1, 'Msg 1'));
    await Promise.resolve();
    expect(client.getGapTracker().getLocalSeq('c2c:1001_1002')).toBe(1);
    const ackFrame = codec.decode(ws.sentBuffers[ws.sentBuffers.length - 1]);
    expect(ackFrame.command).toBe(Command.CLIENT_ACK);
    expect(decodeFramePayload(ackFrame, ClientAckSchema).seq).toBe(1n);

    // 2. Arm chaos drop switch -> seq=2 is dropped!
    client.setDropNextPush(true);
    expect(client.isDropNextPushEnabled()).toBe(true);
    ws.triggerBinary(makePush(2, 'Msg 2 (dropped)'));
    await Promise.resolve();
    expect(client.isDropNextPushEnabled()).toBe(false);
    expect(client.getGapTracker().getLocalSeq('c2c:1001_1002')).toBe(1);

    // 3. seq=3 arrives -> detects GAP [2..2] -> HTTP pulls seq=2 -> localSeq advances to 3!
    ws.triggerBinary(makePush(3, 'Msg 3'));
    await vi.waitFor(() => {
      expect(client.getGapTracker().getLocalSeq('c2c:1001_1002')).toBe(3);
    });
    expect(syncedEvents).toContainEqual({
      conversationId: 'c2c:1001_1002',
      localSeq: 3,
      count: 1,
    });

    client.destroy();
  });

  it('emits readReceipt and transitions to kicked on KICK_NOTIFY', () => {
    const { client, sockets } = setupTestClient();
    const onReceipt = vi.fn();
    const onKicked = vi.fn();
    client.on('readReceipt', onReceipt);
    client.on('kicked', onKicked);

    client.connect('gw-1');
    const ws = sockets[0];
    ws.triggerOpen();
    ws.triggerBinary(
      codec.encode(
        buildFrame(
          Command.AUTH_RESP,
          'r1',
          AuthRespSchema,
          create(AuthRespSchema, {
            success: true,
            userId: 1001n,
            gatewayId: 'gw-1',
            connId: 'c1',
            serverTsMs: BigInt(Date.now()),
            errorMsg: '',
          }),
        ),
      ),
    );

    ws.triggerBinary(
      codec.encode(
        buildFrame(
          Command.READ_RECEIPT_NOTIFY,
          'rr-1',
          ReadReceiptNotifySchema,
          create(ReadReceiptNotifySchema, {
            conversationId: 'c2c:1001_1002',
            readerUserId: 1002n,
            readSeq: 7n,
            isSelfSync: false,
            readAtMs: 1733900009999n,
          }),
        ),
      ),
    );

    expect(onReceipt).toHaveBeenCalledWith({
      conversationId: 'c2c:1001_1002',
      readerUserId: '1002',
      readSeq: 7,
      isSelfSync: false,
      readAtMs: 1733900009999,
    });

    ws.triggerBinary(
      codec.encode(
        buildFrame(
          Command.KICK_NOTIFY,
          'kick-1',
          KickNotifySchema,
          create(KickNotifySchema, {
            reason: '账号在其他设备登录',
            byDevice: 'web-tab2',
            kickedAtMs: 1733900010000n,
          }),
        ),
      ),
    );

    expect(client.getStatus()).toBe('kicked');
    expect(onKicked).toHaveBeenCalledWith({
      reason: '账号在其他设备登录',
      byDevice: 'web-tab2',
      kickedAtMs: 1733900010000,
    });

    client.destroy();
  });

  it('marks a message failed after all ACK retries and preserves its ID on manual retry', async (t) => {
    vi.useFakeTimers();
    t.onTestFinished(() => { vi.useRealTimers(); });
    const { client, sockets } = setupTestClient();
    const onFailed = vi.fn();
    client.on('messageFailed', onFailed);

    client.connect('gw-1');
    const ws = sockets[0];
    ws.triggerOpen();
    ws.triggerBinary(
      codec.encode(
        buildFrame(
          Command.AUTH_RESP,
          'r1',
          AuthRespSchema,
          create(AuthRespSchema, {
            success: true,
            userId: 1001n,
            gatewayId: 'gw-1',
            connId: 'c1',
            serverTsMs: BigInt(Date.now()),
            errorMsg: '',
          }),
        ),
      ),
    );

    const first = await client.sendTextMessage('1002', 'Will timeout first');
    await vi.advanceTimersByTimeAsync(14_399);
    expect(onFailed).not.toHaveBeenCalled();
    const attempts = ws.sentBuffers.map((buf) => codec.decode(buf)).filter((f) => f.command === Command.SEND_MSG_REQ);
    expect(attempts).toHaveLength(4);
    await vi.advanceTimersByTimeAsync(1);
    expect(onFailed).toHaveBeenCalledWith(expect.objectContaining({
      clientMsgId: first.clientMsgId,
      conversationId: 'c2c:1001_1002',
    }));

    // Retry reusing the exact same clientMsgId
    const retried = await client.sendTextMessage('1002', first.text, {
      conversationId: first.conversationId,
      retryClientMsgId: first.clientMsgId,
    });
    expect(retried.clientMsgId).toBe(first.clientMsgId);

    const lastFrame = codec.decode(ws.sentBuffers[ws.sentBuffers.length - 1]);
    expect(lastFrame.command).toBe(Command.SEND_MSG_REQ);
    const retryReq = decodeFramePayload(lastFrame, SendMsgReqSchema);
    expect(retryReq.clientMsgId).toBe(first.clientMsgId);

    client.destroy();
  });

  it('sends group chat text messages with convType=GROUP, grp:<id>, and mentionedUserIds', async () => {
    const { client, sockets } = setupTestClient();

    client.connect('gw-1');
    const ws = sockets[0];
    ws.triggerOpen();
    ws.triggerBinary(
      codec.encode(
        buildFrame(
          Command.AUTH_RESP,
          'r1',
          AuthRespSchema,
          create(AuthRespSchema, {
            success: true,
            userId: 1001n,
            gatewayId: 'gw-1',
            connId: 'c1',
            serverTsMs: BigInt(Date.now()),
            errorMsg: '',
          }),
        ),
      ),
    );

    const optimistic = await client.sendTextMessage('9001', 'Hello @bob', {
      convType: 'group',
      mentionedUserIds: ['1002', '1003'],
    });
    expect(optimistic.conversationId).toBe('grp:9001');
    expect(optimistic.convType).toBe('group');
    expect(optimistic.mentionedUserIds).toEqual(['1002', '1003']);

    const sentFrame = codec.decode(ws.sentBuffers[ws.sentBuffers.length - 1]);
    expect(sentFrame.command).toBe(Command.SEND_MSG_REQ);
    const sendReq = decodeFramePayload(sentFrame, SendMsgReqSchema);
    expect(sendReq.convType).toBe(ConversationType.GROUP);
    expect(sendReq.conversationId).toBe('grp:9001');
    expect(sendReq.targetId).toBe(9001n);
    expect(sendReq.payload?.body.case).toBe('text');
    if (sendReq.payload?.body.case === 'text') {
      expect(sendReq.payload.body.value.mentionedUserIds).toEqual([1002n, 1003n]);
    }

    client.destroy();
  });

  it('debounces and merges burst SYNC_NOTIFY signals within 250ms into a single HTTP pull', async () => {
    vi.useFakeTimers();
    try {
      const pullUrls: string[] = [];
      const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url.startsWith('/api/v1/conversations/sync')) {
          return new Response(
            JSON.stringify({ conversations: [], latest_version: 0, has_more: false }),
            { status: 200, headers: { 'content-type': 'application/json' } },
          );
        }
        if (url.includes('/conversations/grp%3A9001/messages')) {
          pullUrls.push(url);
          const msgs = Array.from({ length: 10 }, (_, idx) => ({
            msg_id: String(90000 + idx + 1),
            conversation_id: 'grp:9001',
            conv_type: 2,
            seq: idx + 1,
            sender_id: '1002',
            client_msg_id: `grp-cli-${idx + 1}`,
            msg_type: 1,
            text: `Large group msg ${idx + 1}`,
            status: 1,
            created_at_ms: 1734000000000 + (idx + 1) * 100,
          }));
          return new Response(JSON.stringify({ messages: msgs, has_more: false }), {
            status: 200,
            headers: { 'content-type': 'application/json' },
          });
        }
        return new Response(JSON.stringify({ messages: [], has_more: false }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        });
      });

      const { client, sockets } = setupTestClient(fetchMock);
      const syncedReasons: string[] = [];
      const logs: string[] = [];
      client.on('messagesSynced', (ev) => {
        syncedReasons.push(`${ev.conversationId}:${ev.reason}:${ev.localSeq}`);
      });
      client.on('log', (entry) => {
        logs.push(entry.message);
      });

      client.connect('gw-1');
      const ws = sockets[0];
      ws.triggerOpen();
      ws.triggerBinary(
        codec.encode(
          buildFrame(
            Command.AUTH_RESP,
            'r1',
            AuthRespSchema,
            create(AuthRespSchema, {
              success: true,
              userId: 1001n,
              gatewayId: 'gw-1',
              connId: 'c1',
              serverTsMs: BigInt(Date.now()),
              errorMsg: '',
            }),
          ),
        ),
      );

      const pushSyncNotify = (maxSeq: number, id: string) =>
        ws.triggerBinary(
          codec.encode(
            buildFrame(
              Command.SYNC_NOTIFY,
              id,
              SyncNotifySchema,
              create(SyncNotifySchema, {
                conversationId: 'grp:9001',
                maxSeq: BigInt(maxSeq),
                updatedAtMs: BigInt(Date.now()),
              }),
            ),
          ),
        );

      // Burst 4 signals within 150ms (maxSeq: 5 -> 7 -> 10 -> 8)
      pushSyncNotify(5, 'sn-1');
      await vi.advanceTimersByTimeAsync(50);
      pushSyncNotify(7, 'sn-2');
      await vi.advanceTimersByTimeAsync(50);
      pushSyncNotify(10, 'sn-3');
      await vi.advanceTimersByTimeAsync(50);
      pushSyncNotify(8, 'sn-4');

      // Must NOT have pulled yet before 250ms debounce elapses
      await vi.advanceTimersByTimeAsync(200);
      expect(pullUrls).toHaveLength(0);

      // After final 50ms (total 250ms after last signal), exactly ONE merged pull [1..10] fires
      await vi.advanceTimersByTimeAsync(60);
      expect(pullUrls).toHaveLength(1);
      expect(pullUrls[0]).toContain('from_seq=1&to_seq=10');
      expect(client.getGapTracker().getLocalSeq('grp:9001')).toBe(10);
      expect(syncedReasons).toContain('grp:9001:sync_notify:10');
      expect(logs.some((m) => m.includes('[READ-FANOUT SyncNotify -> Pull]'))).toBe(true);

      client.destroy();
    } finally {
      vi.useRealTimers();
    }
  });

  it('immediately associates COMMAND_ERROR (e.g. blocked / muted) with pending message errorReason', async () => {
    useMessageStore.getState().reset();
    const { client, sockets } = setupTestClient();
    const failedEvents: Array<{
      clientMsgId: string;
      conversationId: string;
      reason: string;
      code?: number;
    }> = [];
    client.on('messageUpserted', ({ message }) => {
      useMessageStore.getState().upsertMessage(message);
    });
    client.on('messageFailed', (ev) => {
      failedEvents.push(ev);
      useMessageStore.getState().markMessageFailed(ev.conversationId, ev.clientMsgId, ev.reason);
    });

    client.connect('gw-1');
    const ws = sockets[0];
    ws.triggerOpen();
    ws.triggerBinary(
      codec.encode(
        buildFrame(
          Command.AUTH_RESP,
          'r1',
          AuthRespSchema,
          create(AuthRespSchema, {
            success: true,
            userId: 1001n,
            gatewayId: 'gw-1',
            connId: 'c1',
            serverTsMs: BigInt(Date.now()),
            errorMsg: '',
          }),
        ),
      ),
    );

    // 1. Single chat rejected because recipient blocked sender
    const blockedMsg = await client.sendTextMessage('1002', 'Are you there?');
    const reqFrame1 = codec.decode(ws.sentBuffers[ws.sentBuffers.length - 1]);
    ws.triggerBinary(
      codec.encode(
        buildFrame(
          Command.ERROR,
          reqFrame1.requestId,
          ErrorPayloadSchema,
          create(ErrorPayloadSchema, {
            code: 403,
            message: 'blocked by recipient',
          }),
        ),
      ),
    );

    await vi.waitFor(() => {
      expect(failedEvents).toHaveLength(1);
    });
    expect(failedEvents[0]).toEqual({
      clientMsgId: blockedMsg.clientMsgId,
      conversationId: 'c2c:1001_1002',
      reason: 'blocked by recipient',
      code: 403,
    });
    const storedBlocked = useMessageStore
      .getState()
      .byConversation['c2c:1001_1002']?.find((m) => m.clientMsgId === blockedMsg.clientMsgId);
    expect(storedBlocked?.status).toBe('failed');
    expect(storedBlocked?.errorReason).toBe('blocked by recipient');

    // 2. Group chat rejected because member is muted
    const mutedMsg = await client.sendTextMessage('9001', 'Trying to speak', {
      convType: 'group',
    });
    const reqFrame2 = codec.decode(ws.sentBuffers[ws.sentBuffers.length - 1]);
    ws.triggerBinary(
      codec.encode(
        buildFrame(
          Command.ERROR,
          reqFrame2.requestId,
          ErrorPayloadSchema,
          create(ErrorPayloadSchema, {
            code: 403,
            message: 'member is muted',
          }),
        ),
      ),
    );

    await vi.waitFor(() => {
      expect(failedEvents).toHaveLength(2);
    });
    expect(failedEvents[1]).toEqual({
      clientMsgId: mutedMsg.clientMsgId,
      conversationId: 'grp:9001',
      reason: 'member is muted',
      code: 403,
    });
    const storedMuted = useMessageStore
      .getState()
      .byConversation['grp:9001']?.find((m) => m.clientMsgId === mutedMsg.clientMsgId);
    expect(storedMuted?.status).toBe('failed');
    expect(storedMuted?.errorReason).toBe('member is muted');

    client.destroy();
    useMessageStore.getState().reset();
  });

  it('decodes COMMAND_SYSTEM_NOTIFY JSON params and emits systemNotify event', () => {
    const { client, sockets } = setupTestClient();
    const onSystemNotify = vi.fn();
    client.on('systemNotify', onSystemNotify);

    client.connect('gw-1');
    const ws = sockets[0];
    ws.triggerOpen();
    ws.triggerBinary(
      codec.encode(
        buildFrame(
          Command.AUTH_RESP,
          'r1',
          AuthRespSchema,
          create(AuthRespSchema, {
            success: true,
            userId: 1001n,
            gatewayId: 'gw-1',
            connId: 'c1',
            serverTsMs: BigInt(Date.now()),
            errorMsg: '',
          }),
        ),
      ),
    );

    const payloadBytes = new TextEncoder().encode(
      JSON.stringify({ group_id: '9001', old_mode: 1, new_mode: 2, member_count: 501 }),
    );
    ws.triggerBinary(
      codec.encode(
        buildFrame(
          Command.SYSTEM_NOTIFY,
          'sys-1',
          SystemNotifySchema,
          create(SystemNotifySchema, {
            eventType: 'GROUP_SCALE_MODE_CHANGED',
            paramsJson: payloadBytes,
            occurredAtMs: 1734000012345n,
          }),
        ),
      ),
    );

    expect(onSystemNotify).toHaveBeenCalledWith({
      eventType: 'GROUP_SCALE_MODE_CHANGED',
      params: { group_id: '9001', old_mode: 1, new_mode: 2, member_count: 501 },
      rawParamsJson: '{"group_id":"9001","old_mode":1,"new_mode":2,"member_count":501}',
      occurredAtMs: 1734000012345,
    });

    client.destroy();
  });

  it('handles RECALL_NOTIFY frame, updates messageStore status and conversation preview', async () => {
    useMessageStore.getState().reset();
    useConversationStore.getState().reset();
    const { client, sockets } = setupTestClient();
    const onRecalled = vi.fn();

    client.on('messageUpserted', ({ message, isSelfSync }) => {
      useMessageStore.getState().upsertMessage(message);
      useConversationStore.getState().onMessageActivity({
        message,
        selfUserId: '1001',
        localSeq: message.seq,
        isSelfSync,
      });
    });
    client.on('messageRecalled', (ev) => {
      onRecalled(ev);
      useMessageStore.getState().markMessageRecalled(ev);
      useConversationStore.getState().applyMessageRecalled(ev);
    });

    client.connect('gw-1');
    const ws = sockets[0];
    ws.triggerOpen();
    ws.triggerBinary(
      codec.encode(
        buildFrame(
          Command.AUTH_RESP,
          'r1',
          AuthRespSchema,
          create(AuthRespSchema, {
            success: true,
            userId: 1001n,
            gatewayId: 'gw-1',
            connId: 'c1',
            serverTsMs: BigInt(Date.now()),
            errorMsg: '',
          }),
        ),
      ),
    );

    // Receive seq=1 and seq=2
    const pushText = (seq: number, msgId: bigint, text: string) =>
      ws.triggerBinary(
        codec.encode(
          buildFrame(
            Command.PUSH_MSG,
            `push-${seq}`,
            PushMsgSchema,
            create(PushMsgSchema, {
              isSelfSync: false,
              message: create(MessageItemSchema, {
                msgId,
                conversationId: 'c2c:1001_1002',
                convType: ConversationType.SINGLE,
                seq: BigInt(seq),
                senderId: 1002n,
                clientMsgId: `cli-bob-${seq}`,
                msgType: MessageType.TEXT,
                payload: create(MessagePayloadSchema, {
                  body: {
                    case: 'text',
                    value: create(TextBodySchema, {
                      content: text,
                      mentionedUserIds: [],
                      mentionAll: false,
                    }),
                  },
                  ext: {},
                }),
                status: MessageStatus.NORMAL,
                createdAtMs: BigInt(1734100000000 + seq * 1000),
              }),
            }),
          ),
        ),
      );

    pushText(1, 50001n, 'Older message');
    pushText(2, 50002n, 'Latest secret message');
    await Promise.resolve();

    expect(useConversationStore.getState().conversations['c2c:1001_1002']?.lastMessagePreview).toBe(
      'Latest secret message',
    );

    // 1. Recall older seq=1 -> message becomes recalled, but latest preview stays unchanged
    ws.triggerBinary(
      codec.encode(
        buildFrame(
          Command.RECALL_NOTIFY,
          'rc-1',
          RecallNotifySchema,
          create(RecallNotifySchema, {
            conversationId: 'c2c:1001_1002',
            msgId: 50001n,
            seq: 1n,
            operatorId: 1002n,
            recalledAtMs: 1734100010000n,
          }),
        ),
      ),
    );
    await Promise.resolve();

    expect(onRecalled).toHaveBeenCalledWith({
      conversationId: 'c2c:1001_1002',
      msgId: '50001',
      seq: 1,
      operatorId: '1002',
      recalledAtMs: 1734100010000,
    });
    const msgsAfterFirst = useMessageStore.getState().byConversation['c2c:1001_1002'] ?? [];
    expect(msgsAfterFirst.find((m) => m.msgId === '50001')?.status).toBe('recalled');
    expect(msgsAfterFirst.find((m) => m.msgId === '50001')?.recalledBy).toBe('1002');
    expect(useConversationStore.getState().conversations['c2c:1001_1002']?.lastMessagePreview).toBe(
      'Latest secret message',
    );

    // 2. Recall latest seq=2 -> message becomes recalled AND conversation preview becomes "[消息已撤回]"
    ws.triggerBinary(
      codec.encode(
        buildFrame(
          Command.RECALL_NOTIFY,
          'rc-2',
          RecallNotifySchema,
          create(RecallNotifySchema, {
            conversationId: 'c2c:1001_1002',
            msgId: 50002n,
            seq: 2n,
            operatorId: 1002n,
            recalledAtMs: 1734100020000n,
          }),
        ),
      ),
    );
    await Promise.resolve();

    const msgsAfterSecond = useMessageStore.getState().byConversation['c2c:1001_1002'] ?? [];
    expect(msgsAfterSecond.find((m) => m.msgId === '50002')?.status).toBe('recalled');
    expect(useConversationStore.getState().conversations['c2c:1001_1002']?.lastMessagePreview).toBe(
      '[消息已撤回]',
    );

    client.destroy();
    useMessageStore.getState().reset();
    useConversationStore.getState().reset();
  });

  it('sends rich media IMAGE and FILE messages with exact Protobuf payloads and parses downlink/storage round-trip', async () => {
    const { client, sockets } = setupTestClient();
    const upserted: Array<{ msgType: string; text: string; mediaId?: string }> = [];
    client.on('messageUpserted', ({ message }) => {
      upserted.push({
        msgType: message.msgType,
        text: message.text,
        mediaId: message.image?.mediaId ?? message.file?.mediaId,
      });
    });

    client.connect('gw-1');
    const ws = sockets[0];
    ws.triggerOpen();
    ws.triggerBinary(
      codec.encode(
        buildFrame(
          Command.AUTH_RESP,
          'r1',
          AuthRespSchema,
          create(AuthRespSchema, {
            success: true,
            userId: 1001n,
            gatewayId: 'gw-1',
            connId: 'c1',
            serverTsMs: BigInt(Date.now()),
            errorMsg: '',
          }),
        ),
      ),
    );

    // 1. Send image message
    const imgMsg = await client.sendImageMessage(
      '1002',
      {
        mediaId: 'med-img-1',
        width: 1280,
        height: 720,
        mimeType: 'image/webp',
        sizeBytes: 245760,
      },
      { convType: 'single' },
    );
    expect(imgMsg.msgType).toBe('image');
    expect(imgMsg.text).toBe('[图片]');
    expect(imgMsg.image).toEqual({
      mediaId: 'med-img-1',
      width: 1280,
      height: 720,
      mimeType: 'image/webp',
      sizeBytes: 245760,
    });

    const imgFrame = codec.decode(ws.sentBuffers[ws.sentBuffers.length - 1]);
    expect(imgFrame.command).toBe(Command.SEND_MSG_REQ);
    const imgReq = decodeFramePayload(imgFrame, SendMsgReqSchema);
    expect(imgReq.msgType).toBe(MessageType.IMAGE);
    expect(imgReq.payload?.body.case).toBe('image');
    if (imgReq.payload?.body.case === 'image') {
      expect(imgReq.payload.body.value).toMatchObject({
        mediaId: 'med-img-1',
        width: 1280,
        height: 720,
        mimeType: 'image/webp',
        sizeBytes: 245760n,
      });
    }

    // 2. Send file message in group chat
    const fileMsg = await client.sendFileMessage(
      '9001',
      {
        mediaId: 'med-file-2',
        fileName: 'architecture.pdf',
        mimeType: 'application/pdf',
        sizeBytes: 1048576,
      },
      { convType: 'group' },
    );
    expect(fileMsg.conversationId).toBe('grp:9001');
    expect(fileMsg.msgType).toBe('file');
    expect(fileMsg.text).toBe('[文件] architecture.pdf');

    const fileFrame = codec.decode(ws.sentBuffers[ws.sentBuffers.length - 1]);
    const fileReq = decodeFramePayload(fileFrame, SendMsgReqSchema);
    expect(fileReq.msgType).toBe(MessageType.FILE);
    expect(fileReq.convType).toBe(ConversationType.GROUP);
    expect(fileReq.payload?.body.case).toBe('file');
    if (fileReq.payload?.body.case === 'file') {
      expect(fileReq.payload.body.value).toMatchObject({
        mediaId: 'med-file-2',
        fileName: 'architecture.pdf',
        mimeType: 'application/pdf',
        sizeBytes: 1048576n,
      });
    }

    // 3. Downlink PUSH_MSG image & file decoding
    ws.triggerBinary(
      codec.encode(
        buildFrame(
          Command.PUSH_MSG,
          'push-img',
          PushMsgSchema,
          create(PushMsgSchema, {
            isSelfSync: false,
            message: create(MessageItemSchema, {
              msgId: 70001n,
              conversationId: 'c2c:1001_1002',
              convType: ConversationType.SINGLE,
              seq: 1n,
              senderId: 1002n,
              clientMsgId: 'cli-peer-img-1',
              msgType: MessageType.IMAGE,
              payload: create(MessagePayloadSchema, {
                body: {
                  case: 'image',
                  value: create(ImageBodySchema, {
                    mediaId: 'med-peer-img',
                    width: 800,
                    height: 600,
                    mimeType: 'image/png',
                    sizeBytes: 54321n,
                  }),
                },
                ext: {},
              }),
              status: MessageStatus.NORMAL,
              createdAtMs: 1734100050000n,
            }),
          }),
        ),
      ),
    );
    ws.triggerBinary(
      codec.encode(
        buildFrame(
          Command.PUSH_MSG,
          'push-file',
          PushMsgSchema,
          create(PushMsgSchema, {
            isSelfSync: false,
            message: create(MessageItemSchema, {
              msgId: 70002n,
              conversationId: 'c2c:1001_1002',
              convType: ConversationType.SINGLE,
              seq: 2n,
              senderId: 1002n,
              clientMsgId: 'cli-peer-file-2',
              msgType: MessageType.FILE,
              payload: create(MessagePayloadSchema, {
                body: {
                  case: 'file',
                  value: create(FileBodySchema, {
                    mediaId: 'med-peer-file',
                    fileName: 'report.xlsx',
                    mimeType: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
                    sizeBytes: 98765n,
                  }),
                },
                ext: {},
              }),
              status: MessageStatus.NORMAL,
              createdAtMs: 1734100051000n,
            }),
          }),
        ),
      ),
    );
    await Promise.resolve();

    expect(upserted).toContainEqual({
      msgType: 'image',
      text: '[图片]',
      mediaId: 'med-peer-img',
    });
    expect(upserted).toContainEqual({
      msgType: 'file',
      text: '[文件] report.xlsx',
      mediaId: 'med-peer-file',
    });

    // 4. HTTP DTO & IndexedDB StoredMessage round-trip for structured payload + recall metadata
    const fromDto = dtoToChatMessage({
      msg_id: '70003',
      conversation_id: 'c2c:1001_1002',
      conv_type: 1,
      seq: 3,
      sender_id: '1002',
      client_msg_id: 'cli-dto-img',
      msg_type: 2,
      payload: {
        image: {
          media_id: 'med-dto-3',
          width: 400,
          height: 300,
          mime_type: 'image/jpeg',
          size_bytes: 12000,
        },
      },
      status: 1,
      created_at_ms: 1734100052000,
    });
    const roundTripped = storedMessageToChatMessage(chatMessageToStoredMessage(fromDto));
    expect(roundTripped.image).toEqual({
      mediaId: 'med-dto-3',
      width: 400,
      height: 300,
      mimeType: 'image/jpeg',
      sizeBytes: 12000,
    });

    client.destroy();
  });
});

describe('parseHighlightSegments (XSS-safe search highlight)', () => {
  it('parses only literal <mark> tags and preserves hostile HTML as plain text', () => {
    const segments = parseHighlightSegments(
      'prefix <mark>keyword</mark> <script>alert(1)</script> <img src=x onerror=alert(2)> <mark>end</mark>',
    );
    expect(segments).toEqual([
      { text: 'prefix ', highlighted: false },
      { text: 'keyword', highlighted: true },
      { text: ' <script>alert(1)</script> <img src=x onerror=alert(2)> ', highlighted: false },
      { text: 'end', highlighted: true },
    ]);
  });
});

describe('mergeAndSortMessages', () => {
  it('deduplicates by clientMsgId/seq and orders committed messages by seq before pending ones', () => {
    const merged = mergeAndSortMessages(
      [
        {
          localKey: 'c3',
          msgId: '300',
          conversationId: 'c2c:1_2',
          convType: 'single',
          seq: 3,
          senderId: '2',
          clientMsgId: 'c3',
          msgType: 'text',
          text: 'third',
          status: 'sent',
          createdAtMs: 3000,
        },
        {
          localKey: 'c-pending',
          msgId: '',
          conversationId: 'c2c:1_2',
          convType: 'single',
          seq: 0,
          senderId: '1',
          clientMsgId: 'c-pending',
          msgType: 'text',
          text: 'sending...',
          status: 'sending',
          createdAtMs: 4000,
        },
      ],
      [
        {
          localKey: 'c2',
          msgId: '200',
          conversationId: 'c2c:1_2',
          convType: 'single',
          seq: 2,
          senderId: '2',
          clientMsgId: 'c2',
          msgType: 'text',
          text: 'second (recovered)',
          status: 'sent',
          createdAtMs: 2000,
        },
        {
          localKey: 'c3',
          msgId: '300',
          conversationId: 'c2c:1_2',
          convType: 'single',
          seq: 3,
          senderId: '2',
          clientMsgId: 'c3',
          msgType: 'text',
          text: 'third',
          status: 'sent',
          createdAtMs: 3000,
        },
      ],
    );

    expect(merged.map((m) => m.seq)).toEqual([2, 3, 0]);
    expect(merged.map((m) => m.text)).toEqual(['second (recovered)', 'third', 'sending...']);
  });
});

describe('gateway auto-selection & endpoint normalization', () => {
  it('normalizes backend ws_endpoints, preserves LB order, and auto-connects to primary gateway', () => {
    const normalized = normalizeGatewayEndpoints([
      { id: 'gw-2', url: 'ws://127.0.0.1:8882/ws' },
      { id: 'gw-1', url: 'ws://127.0.0.1:8881/ws' },
      { id: 'gw-3', url: 'wss://gw3.example.com/ws' },
    ]);
    expect(normalized.map((g) => ({ id: g.id, url: g.url }))).toEqual([
      { id: 'gw-2', url: '/ws-gw2' },
      { id: 'gw-1', url: '/ws-gw1' },
      { id: 'gw-3', url: 'wss://gw3.example.com/ws' },
    ]);

    const sockets: MockWebSocket[] = [];
    const client = new IMClient({
      webSocketFactory: (url) => {
        const ws = new MockWebSocket(url);
        sockets.push(ws);
        return ws as unknown as WebSocket;
      },
      heartbeatIntervalMs: 0,
    });

    const updates: Array<{ gateways: string[]; current: string }> = [];
    client.on('gatewaysUpdated', (ev) => {
      updates.push({
        gateways: ev.gateways.map((g) => g.id),
        current: ev.currentGatewayId,
      });
    });

    const primary = client.setGatewayEndpoints(normalized);
    expect(primary.id).toBe('gw-2');
    expect(updates).toEqual([{ gateways: ['gw-2', 'gw-1', 'gw-3'], current: 'gw-2' }]);

    client.connect();
    expect(sockets).toHaveLength(1);
    expect(sockets[0].url).toBe('/ws-gw2');

    // Deterministic seed rotation distributes across endpoints
    const seeds = ['web-aaaa', 'web-bbbb', 'web-cccc', 'web-dddd', 'web-eeee', 'web-ffff'];
    const picked = new Set(
      seeds.map((seed) => rotateGatewayEndpointsBySeed(normalized.slice(0, 2), seed)[0].id),
    );
    expect(picked.size).toBe(2);
  });
});
