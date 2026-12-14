import 'fake-indexeddb/auto';
import Dexie from 'dexie';
import { create } from '@bufbuild/protobuf';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { IMHttpClient } from '@/core/api/http-client';
import { IMClient } from '@/core/im-client';
import { buildDatabaseName, type IMDatabase } from '@/core/storage/db';
import { buildFrame, decodeFramePayload, ProtobufFrameCodec } from '@/core/transport/frame-codec';
import {
  AuthRespSchema,
  Command,
  ErrorPayloadSchema,
  SendMsgAckSchema,
  SendMsgReqSchema,
  type Frame,
} from '@/gen/proto/gateway/v1/frame_pb';

const identity = { userId: '1001', deviceId: 'web-outbox', accessToken: 'test-token' };
const codec = new ProtobufFrameCodec();
const ackTimeoutMs = 5_000;
const backoffMs = [2_000, 4_000, 8_000];
const clients = new Set<IMClient>();
const databases = new Map<string, IMDatabase>();

class MockSocket {
  static CONNECTING = 0;
  static OPEN = 1;
  readyState = MockSocket.CONNECTING;
  onopen: (() => void) | null = null;
  onmessage: ((event: { data: ArrayBuffer }) => void) | null = null;
  frames: Frame[] = [];

  send(buffer: ArrayBuffer) {
    this.frames.push(codec.decode(buffer));
  }

  close() {
    this.readyState = 3;
  }

  open() {
    this.readyState = MockSocket.OPEN;
    this.onopen?.();
    expect(this.frames.map((frame) => frame.command)).toEqual([Command.AUTH_REQ]);
  }

  receive(frame: Frame) {
    this.onmessage?.({ data: codec.encode(frame).slice().buffer });
  }

  authenticate(userId = identity.userId) {
    const response = create(AuthRespSchema, {
      success: true,
      userId: BigInt(userId),
      connId: 'test-conn',
      gatewayId: 'gw-1',
      serverTsMs: BigInt(Date.now()),
    });
    this.receive(buildFrame(Command.AUTH_RESP, this.frames[0].requestId, AuthRespSchema, response));
  }

  get sends() {
    return this.frames.filter((frame) => frame.command === Command.SEND_MSG_REQ);
  }

  rejectLast(code: number) {
    const error = create(ErrorPayloadSchema, { code, message: `rejected ${code}` });
    this.receive(buildFrame(Command.ERROR, this.sends.at(-1)!.requestId, ErrorPayloadSchema, error));
  }

  ackLast() {
    const frame = this.sends.at(-1)!;
    const { clientMsgId, conversationId } = decodeFramePayload(frame, SendMsgReqSchema);
    const ack = create(SendMsgAckSchema, {
      clientMsgId,
      conversationId,
      msgId: 900001n,
      seq: 1n,
      serverTsMs: BigInt(Date.now()),
    });
    this.receive(buildFrame(Command.SEND_MSG_ACK, frame.requestId, SendMsgAckSchema, ack));
  }
}

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'Date'] });
  vi.stubGlobal('WebSocket', MockSocket);
});

afterEach(async () => {
  for (const client of clients) client.destroy();
  clients.clear();
  vi.useRealTimers();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
  for (const db of databases.values()) await db.delete();
  databases.clear();
});

async function openSession(session = identity) {
  const sockets: MockSocket[] = [];
  const httpClient = new IMHttpClient();
  vi.spyOn(httpClient, 'syncConversations').mockResolvedValue({
    conversations: [], latest_version: 0, has_more: false,
  });
  const client = new IMClient({
    httpClient,
    heartbeatIntervalMs: 0,
    webSocketFactory: () => {
      const socket = new MockSocket();
      sockets.push(socket);
      return socket as unknown as WebSocket;
    },
  });
  clients.add(client);
  await client.initSession(session);
  const db = client.getDatabase()!;
  databases.set(db.name, db);
  client.connect();
  const ws = sockets[0];
  ws.open();
  return { client, db, ws, sockets };
}

async function connectedSession() {
  const session = await openSession();
  session.ws.authenticate();
  expect(session.client.getStatus()).toBe('connected');
  return session;
}

async function authenticateAndAwaitReplay(ws: MockSocket) {
  ws.authenticate();
  // The expired ACK and its first backoff can each schedule work after an IndexedDB write.
  const deadline = Date.now() + backoffMs[0];
  await expect.poll(async () => {
    await vi.advanceTimersByTimeAsync(Math.min(50, deadline - Date.now()));
    return ws.sends;
  }, { interval: 5 }).toHaveLength(1);
}

describe('IMClient persistent outbox', () => {
  it('honors a late rejection during backoff even if saving it fails once', async () => {
    const { client, db, ws } = await connectedSession();
    const msg = await client.sendTextMessage('1002', 'do not replay');
    await vi.advanceTimersByTimeAsync(ackTimeoutMs);
    await expect.poll(() => db.pendingOutbox.get(msg.clientMsgId)).toMatchObject({ lastError: expect.any(String) });
    vi.spyOn(db, 'transitionOutgoing').mockRejectedValueOnce(new Error('temporary write failure'));
    ws.rejectLast(403);
    await expect.poll(() => db.pendingOutbox.get(msg.clientMsgId)).toMatchObject({ terminalError: 'rejected 403' });
    await vi.advanceTimersByTimeAsync(2_000);
    await expect.poll(() => db.pendingOutbox.count()).toBe(0);
    expect(await client.loadConversationMessages(msg.conversationId)).toMatchObject([
      { status: 'failed', errorReason: 'rejected 403' },
    ]);
    await vi.advanceTimersByTimeAsync(60_000);
    expect(ws.sends).toHaveLength(1);
  });

  it('finishes a rejected attempt on reload after a failed terminal transaction', async () => {
    const { client, db, ws } = await connectedSession();
    const msg = await client.sendTextMessage('1002', 'no resend');
    vi.spyOn(db, 'transitionOutgoing').mockRejectedValueOnce(new Error('write aborted'));
    ws.rejectLast(403);
    await expect.poll(() => db.pendingOutbox.get(msg.clientMsgId)).toMatchObject({ terminalError: 'rejected 403' });
    client.destroy();
    const next = await connectedSession();
    await vi.advanceTimersByTimeAsync(60_000);
    expect(next.ws.sends).toHaveLength(0);
    expect(await next.db.pendingOutbox.count()).toBe(0);
    expect(await next.client.loadConversationMessages(msg.conversationId)).toMatchObject([
      { status: 'failed', errorReason: 'rejected 403' },
    ]);
  });

  it('restores scheduled retries if the local history clear rolls back', async () => {
    const { client, db, ws } = await connectedSession();
    const msg = await client.sendTextMessage('1002', 'retry');
    ws.rejectLast(503);
    await expect.poll(() => db.pendingOutbox.get(msg.clientMsgId)).toMatchObject({ lastError: 'rejected 503' });
    vi.spyOn(client.getHttpClient(), 'clearConversationHistory').mockResolvedValue({ min_visible_seq: 0 });
    vi.spyOn(db, 'clearConversationMessages').mockRejectedValueOnce(new Error('clear failed'));
    await expect(client.clearConversationHistory(msg.conversationId)).rejects.toThrow('clear failed');
    await vi.advanceTimersByTimeAsync(2_000);
    await expect.poll(() => ws.sends).toHaveLength(2);
  });

  it('keeps the old request association when a concurrent clear rolls back an unsent retry', async () => {
    const { client, db, ws } = await connectedSession();
    const msg = await client.sendTextMessage('1002', 'do not send again');
    const first = ws.sends[0].requestId;
    ws.rejectLast(503);
    await expect.poll(() => db.pendingOutbox.get(msg.clientMsgId)).toMatchObject({ lastError: 'rejected 503' });
    let resume!: () => void;
    const wait = new Promise<void>((resolve) => { resume = resolve; });
    const transition = db.transitionOutgoing.bind(db);
    const updates = vi.spyOn(db, 'transitionOutgoing').mockImplementationOnce(async (old, next) => {
      const changed = await transition(old, next);
      await wait;
      return changed;
    });
    await vi.advanceTimersByTimeAsync(2_000);
    await expect.poll(() => db.pendingOutbox.get(msg.clientMsgId)).toMatchObject({ retryCount: 1 });
    vi.spyOn(client.getHttpClient(), 'clearConversationHistory').mockResolvedValue({ min_visible_seq: 0 });
    vi.spyOn(db, 'clearConversationMessages').mockImplementationOnce(async () => {
      resume();
      await expect.poll(() => updates.mock.calls.length).toBe(2);
      await expect.poll(() => db.pendingOutbox.get(msg.clientMsgId)).toMatchObject({ requestId: first });
      throw new Error('clear failed');
    });
    await expect(client.clearConversationHistory(msg.conversationId)).rejects.toThrow('clear failed');
    ws.rejectLast(403);
    await expect.poll(() => db.pendingOutbox.count()).toBe(0);
    await vi.advanceTimersByTimeAsync(30_000);
    expect(ws.sends).toHaveLength(1);
    expect(await db.messages.get(msg.clientMsgId)).toMatchObject({ status: 'failed' });
  });

  it('rolls back the local bubble when the queue write fails', async () => {
    const { client, db, ws } = await connectedSession();
    db.pendingOutbox.hook('creating', () => { throw new Error('storage unavailable'); });
    await expect(client.sendTextMessage('1002', 'local failure')).rejects.toThrow('storage unavailable');
    expect(await db.messages.count()).toBe(0);
    expect(await db.pendingOutbox.count()).toBe(0);
    expect(ws.sends).toHaveLength(0);
  });

  it('cancels backoff on a late ACK and ignores a stale error', async () => {
    const { client, db, ws } = await connectedSession();
    const msg = await client.sendTextMessage('1002', 'late');
    await vi.advanceTimersByTimeAsync(ackTimeoutMs);
    await expect.poll(() => db.pendingOutbox.get(msg.clientMsgId)).toMatchObject({ lastError: expect.any(String) });
    ws.ackLast();
    ws.rejectLast(403);
    await expect.poll(() => db.pendingOutbox.count()).toBe(0);
    await vi.advanceTimersByTimeAsync(30_000);
    expect(ws.sends).toHaveLength(1);
    expect(await db.messages.get(msg.clientMsgId)).toMatchObject({ status: 'sent', seq: 1 });
  });

  it('only settles the matching sender when history arrives before ACK', async () => {
    const { client, db, ws } = await connectedSession();
    const { clientMsgId, conversationId } = await client.sendTextMessage('1002', 'mine');
    const message = {
      client_msg_id: clientMsgId, conversation_id: conversationId, msg_id: '90', conv_type: 1,
      seq: 1, sender_id: '1002', msg_type: 1, status: 1, text: 'peer', created_at_ms: Date.now(),
    };
    vi.spyOn(client.getHttpClient(), 'syncMessages')
      .mockResolvedValueOnce({ messages: [message], has_more: false })
      .mockResolvedValueOnce({ messages: [{ ...message, msg_id: '91', seq: 2, sender_id: '1001', text: 'mine' }], has_more: false });
    await client.pullMessageRange(conversationId, 1, 1, 'manual');
    expect(await db.pendingOutbox.count()).toBe(1);
    await client.pullMessageRange(conversationId, 2, 2, 'manual');
    expect(await db.pendingOutbox.count()).toBe(0);
    await vi.advanceTimersByTimeAsync(30_000);
    expect(ws.sends).toHaveLength(1);
    expect(await client.loadConversationMessages(conversationId)).toMatchObject([
      { seq: 1, text: 'peer' }, { seq: 2, text: 'mine' },
    ]);
  });

  it('upgrades v1 data without silently resending an incomplete request', async () => {
    const old = new Dexie(buildDatabaseName(identity.userId, identity.deviceId));
    old.version(1).stores({
      messages: 'localKey, &[conversationId+clientMsgId], [conversationId+seq], conversationId, msgId, status, createdAtMs',
      conversations: 'conversationId, updatedAtMs, lastMessageAtMs, [isPinned+lastMessageAtMs]',
      pendingOutbox: 'clientMsgId, conversationId, nextRetryAtMs, createdAtMs',
    });
    const row = {
      localKey: 'legacy', clientMsgId: 'legacy', senderId: identity.userId, conversationId: 'c2c:1001_1002',
      status: 'sending', msgType: 'text', convType: 'single', payloadJson: '{"text":"legacy"}',
      seq: 0, msgId: '', createdAtMs: Date.now(),
    };
    await old.table('messages').put(row);
    await old.table('pendingOutbox').put(row);
    old.close();
    const { db, ws } = await connectedSession();
    expect(await db.messages.get('legacy')).toMatchObject({ status: 'failed' });
    expect(await db.pendingOutbox.count()).toBe(0);
    expect(ws.sends).toHaveLength(0);
  });

  it('upgrades v2 recalled rows to terminal markers and erases their payloads', async () => {
    const old = new Dexie(buildDatabaseName(identity.userId, identity.deviceId));
    old.version(2).stores({
      messages: 'localKey, &[conversationId+senderId+clientMsgId], [conversationId+seq], conversationId, msgId, status, createdAtMs',
      conversations: 'conversationId, updatedAtMs, lastMessageAtMs, [isPinned+lastMessageAtMs]',
      pendingOutbox: 'clientMsgId, conversationId, nextRetryAtMs, createdAtMs',
    });
    await old.table('messages').put({
      localKey: 'legacy-recalled', clientMsgId: 'legacy-recalled', msgId: '900001',
      conversationId: 'c2c:1001_1002', convType: 'single', seq: 1, senderId: '1002',
      msgType: 'file', payloadJson: '{"text":"secret body","file":{"mediaId":"private-id"}}',
      status: 'recalled', recalledBy: '1001', recalledAtMs: 1234, createdAtMs: Date.now(),
    });
    await old.table('conversations').put({
      conversationId: 'c2c:1001_1002', convType: 'single', targetId: '1002', title: 'peer',
      fanoutMode: 'write', localSeq: 1, serverMaxSeq: 1, readSeq: 0, unreadCount: 1,
      isPinned: false, isMuted: false, lastMessagePreview: 'secret body', previewSeq: 1,
      lastMessageAtMs: Date.now(), updatedAtMs: Date.now(),
    });
    old.close();

    const { db } = await connectedSession();
    expect(await db.messages.get('legacy-recalled')).toMatchObject({ status: 'recalled', payloadJson: '{}' });
    expect(await db.getAllRecalls()).toMatchObject([
      { conversationId: 'c2c:1001_1002', seq: 1, msgId: '900001', operatorId: '1001', recalledAtMs: 1234 },
    ]);
    expect(await db.conversations.get('c2c:1001_1002')).toMatchObject({ lastMessagePreview: '[消息已撤回]' });
  });

  it('persists a first send and commits a single message on ACK', async () => {
    const { client, db, ws } = await connectedSession();
    const { clientMsgId, conversationId } = await client.sendTextMessage('1002', 'hello');
    expect(ws.sends).toHaveLength(1);
    expect(decodeFramePayload(ws.sends[0], SendMsgReqSchema)).toMatchObject({
      clientMsgId, conversationId, targetId: 1002n,
    });
    expect(await db.pendingOutbox.toArray()).toMatchObject([{ clientMsgId, conversationId }]);
    expect(await client.loadConversationMessages(conversationId)).toMatchObject([
      { clientMsgId, status: 'sending', text: 'hello' },
    ]);

    ws.ackLast();
    await expect.poll(() => client.loadConversationMessages(conversationId)).toMatchObject([
      { clientMsgId, status: 'sent', seq: 1, msgId: '900001' },
    ]);
    expect(await db.pendingOutbox.count()).toBe(0);
    await vi.advanceTimersByTimeAsync(ackTimeoutMs + backoffMs[0]);
    expect(ws.sends).toHaveLength(1);
  });

  it.each([
    ['group mentions', (client: IMClient) => client.sendTextMessage('9001', 'hello @bob', {
      convType: 'group', mentionedUserIds: ['1002'],
    })],
    ['image', (client: IMClient) => client.sendImageMessage('1002', {
      mediaId: 'image-1', width: 720, height: 480, mimeType: 'image/webp', sizeBytes: 245760,
    })],
    ['file', (client: IMClient) => client.sendFileMessage('9001', {
      mediaId: 'file-1', fileName: 'report.pdf', mimeType: 'application/pdf', sizeBytes: 1048576,
    }, { convType: 'group' })],
  ] as const)('replays %s after refresh and authentication with a new request ID', async (_, send) => {
    const first = await connectedSession();
    const { clientMsgId, conversationId } = await send(first.client);
    expect(first.ws.sends).toHaveLength(1);
    const original = first.ws.sends[0];
    const request = decodeFramePayload(original, SendMsgReqSchema);
    expect(request.clientMsgId).toBe(clientMsgId);
    first.client.destroy();

    const { client, db, ws } = await openSession();
    await vi.advanceTimersByTimeAsync(ackTimeoutMs + backoffMs[0]);
    expect(client.getStatus()).toBe('authenticating');
    expect(ws.sends).toHaveLength(0);
    expect(await db.pendingOutbox.get(clientMsgId)).toBeDefined();
    await authenticateAndAwaitReplay(ws);
    expect(ws.sends[0].requestId).toBeTruthy();
    expect(ws.sends[0].requestId).not.toBe(original.requestId);
    expect(decodeFramePayload(ws.sends[0], SendMsgReqSchema)).toEqual(request);
    expect(await client.loadConversationMessages(conversationId)).toMatchObject([{ clientMsgId }]);

    ws.ackLast();
    await expect.poll(() => client.loadConversationMessages(conversationId)).toMatchObject([
      { clientMsgId, status: 'sent', msgId: '900001', seq: 1 },
    ]);
    expect(await db.pendingOutbox.count()).toBe(0);
    expect(ws.sends).toHaveLength(1);
  });

  it('isolates unacknowledged messages by both account and device', async () => {
    const first = await connectedSession();
    const { conversationId } = await first.client.sendTextMessage('1002', 'private');
    first.client.destroy();
    for (const other of [{ ...identity, userId: '1003' }, { ...identity, deviceId: 'web-other' }]) {
      const { client, db, ws } = await openSession(other);
      ws.authenticate(other.userId);
      await vi.advanceTimersByTimeAsync(ackTimeoutMs + backoffMs[0]);
      expect(await db.pendingOutbox.count()).toBe(0);
      expect(await client.loadConversationMessages(conversationId)).toEqual([]);
      expect(ws.sends).toHaveLength(0);
    }
  });

  it('queues a new message while the socket is open but not authenticated', async () => {
    const { client, db, ws } = await openSession();
    const { clientMsgId } = await client.sendTextMessage('1002', 'during handshake');
    await vi.advanceTimersByTimeAsync(ackTimeoutMs + backoffMs[0]);
    expect(ws.sends).toHaveLength(0);
    expect(await db.pendingOutbox.get(clientMsgId)).toBeDefined();
    await authenticateAndAwaitReplay(ws);
    expect(decodeFramePayload(ws.sends[0], SendMsgReqSchema).clientMsgId).toBe(clientMsgId);
  });

  it('keeps a 403 failure visible without replaying it after refresh', async () => {
    const { client, db, ws } = await connectedSession();
    const failed = vi.fn();
    client.on('messageFailed', failed);
    const { clientMsgId, conversationId } = await client.sendTextMessage('1002', 'blocked');
    ws.rejectLast(403);
    await expect.poll(() => failed.mock.calls).toMatchObject([[{ clientMsgId, code: 403 }]]);
    expect(await db.pendingOutbox.count()).toBe(0);
    client.destroy();

    const refreshed = await connectedSession();
    await vi.advanceTimersByTimeAsync(ackTimeoutMs + backoffMs[0]);
    expect(await refreshed.client.loadConversationMessages(conversationId)).toMatchObject([
      { clientMsgId, status: 'failed', errorReason: 'rejected 403' },
    ]);
    expect(refreshed.ws.sends).toHaveLength(0);
  });

  it.each([429, 503, 'timeout'] as const)('backs off three times on %s and allows manual retry', async (failure) => {
    const { client, db, ws } = await connectedSession();
    const message = await client.sendTextMessage('1002', 'retry me');
    const { clientMsgId, conversationId } = message;
    const failAttempt = async () => {
      if (failure === 'timeout') await vi.advanceTimersByTimeAsync(ackTimeoutMs);
      else ws.rejectLast(failure);
    };

    for (const [index, delay] of backoffMs.entries()) {
      await failAttempt();
      // Wait for IndexedDB without advancing the simulated clock during the write.
      await expect.poll(() => db.pendingOutbox.get(clientMsgId)).toMatchObject({
        nextRetryAtMs: Date.now() + delay,
      });
      await vi.advanceTimersByTimeAsync(delay - 1);
      expect(ws.sends).toHaveLength(index + 1);
      await vi.advanceTimersByTimeAsync(1);
      await expect.poll(() => ws.sends).toHaveLength(index + 2);
    }

    await failAttempt();
    await expect.poll(() => client.loadConversationMessages(conversationId)).toMatchObject([
      { clientMsgId, status: 'failed', errorReason: expect.any(String) },
    ]);
    expect(await db.pendingOutbox.count()).toBe(0);
    await vi.runAllTimersAsync();
    expect(ws.sends).toHaveLength(4);

    await client.sendTextMessage('1002', message.text, { conversationId, retryClientMsgId: clientMsgId });
    expect(ws.sends).toHaveLength(5);
    expect(new Set(ws.sends.map((frame) => frame.requestId)).size).toBe(5);
    for (const frame of ws.sends) {
      expect(decodeFramePayload(frame, SendMsgReqSchema).clientMsgId).toBe(clientMsgId);
    }
    ws.ackLast();
    await expect.poll(() => client.loadConversationMessages(conversationId)).toMatchObject([
      { clientMsgId, status: 'sent', text: message.text },
    ]);
    expect(await db.pendingOutbox.count()).toBe(0);
  });

  it('cancels a pending retry on history clear, including across refresh', async () => {
    const { client, db, ws } = await connectedSession();
    vi.spyOn(client.getHttpClient(), 'clearConversationHistory').mockResolvedValue({ min_visible_seq: 0 });
    const { clientMsgId, conversationId } = await client.sendTextMessage('1002', 'clear me');
    ws.rejectLast(503);
    await expect.poll(() => db.pendingOutbox.get(clientMsgId)).toMatchObject({
      nextRetryAtMs: Date.now() + backoffMs[0],
    });
    await client.clearConversationHistory(conversationId);
    await vi.advanceTimersByTimeAsync(backoffMs[0] + ackTimeoutMs);
    expect(await db.pendingOutbox.count()).toBe(0);
    expect(await client.loadConversationMessages(conversationId)).toEqual([]);
    expect(ws.sends).toHaveLength(1);
    client.destroy();

    const refreshed = await connectedSession();
    await vi.advanceTimersByTimeAsync(ackTimeoutMs + backoffMs[0]);
    expect(await refreshed.client.loadConversationMessages(conversationId)).toEqual([]);
    expect(refreshed.ws.sends).toHaveLength(0);
  });

  it('holds a due retry while disconnected and until the new socket authenticates', async () => {
    const { client, db, ws, sockets } = await connectedSession();
    const { clientMsgId } = await client.sendTextMessage('1002', 'reconnect');
    ws.rejectLast(429);
    await expect.poll(() => db.pendingOutbox.get(clientMsgId)).toMatchObject({
      nextRetryAtMs: Date.now() + backoffMs[0],
    });
    client.disconnect();
    await vi.advanceTimersByTimeAsync(backoffMs[0]);
    expect(ws.sends).toHaveLength(1);
    expect(await db.pendingOutbox.get(clientMsgId)).toBeDefined();
    client.connect();
    const next = sockets[1];
    next.open();
    await vi.advanceTimersByTimeAsync(ackTimeoutMs + backoffMs[0]);
    expect(next.sends).toHaveLength(0);
    await authenticateAndAwaitReplay(next);
    expect(decodeFramePayload(next.sends[0], SendMsgReqSchema).clientMsgId).toBe(clientMsgId);
  });
});
