import 'fake-indexeddb/auto';
import { create } from '@bufbuild/protobuf';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { IMHttpClient, type ConversationDTO, type MessageDTO } from '@/core/api/http-client';
import { IMClient } from '@/core/im-client';
import { buildFrame, ProtobufFrameCodec } from '@/core/transport/frame-codec';
import { Command, PushMsgSchema, ReadReceiptNotifySchema, RecallNotifySchema, SendMsgAckSchema, type Frame } from '@/gen/proto/gateway/v1/frame_pb';
import { useConversationStore } from '@/stores/conversationStore';
import { useMessageStore } from '@/stores/messageStore';
import { useAuthStore } from '@/stores/authStore';
import { bootstrapSession, clearConversationHistory, getHttpClient, getIMClient, searchHistoryMessages, teardownSession } from '@/core/runtime';

const id = 'grp:5001';
const identity = { userId: '10', deviceId: 'web-sync-test' };
const conversation = (max: number, read = 0, floor = 0): ConversationDTO => ({
  conversation_id: id, conv_type: 2, fanout_mode: 1, peer_id: '5001',
  read_seq: read, max_seq: max, min_visible_seq: floor, unread_count: max - read,
  is_pinned: false, is_muted: false, last_msg_id: String(max), last_msg_preview: `message-${max}`,
  last_msg_at_ms: max, sync_version: 42,
});

function page(start: number, end: number, hasMore = false) {
  const messages = Array.from({ length: end - start + 1 }, (_, i): MessageDTO => ({
    seq: start + i, client_msg_id: `test-${start + i}`, conversation_id: id, conv_type: 2,
    sender_id: '20', msg_id: String(1000 + start + i), msg_type: 1, status: 1,
    created_at_ms: start + i, text: `message-${start + i}`,
  }));
  return { messages, has_more: hasMore };
}

const http = new IMHttpClient();
let client: IMClient;

beforeEach(async () => {
  client = new IMClient({ httpClient: http });
  await client.initSession(identity);
});

afterEach(async () => {
  const db = client.getDatabase();
  client.destroy();
  vi.restoreAllMocks();
  await db?.delete();
  useConversationStore.getState().reset();
});

it('resumes at page 11 after a failure and commits the sync version last', async () => {
  const db = client.getDatabase()!;
  const list = vi.spyOn(http, 'syncConversations').mockImplementation(async (since) => ({
    latest_version: 42, conversations: since ? [] : [conversation(1000)], has_more: false,
  }));
  let interrupt = true;
  const pull = vi.spyOn(http, 'syncMessages').mockImplementation(async (_, start = 1) => {
    if (interrupt && start === 501) {
      interrupt = false;
      throw new Error('connection lost');
    }
    return page(start, start + 49, start < 951);
  });
  await client.syncAll();
  expect(pull).toHaveBeenCalledTimes(11);
  expect(await db.getConversationLocalSeq(id)).toBe(500);
  expect(await db.messages.count()).toBe(500);
  await client.syncAll();
  expect(pull.mock.calls[11]).toEqual([id, 501, 1000, 50]);
  expect(await db.getConversationLocalSeq(id)).toBe(1000);
  expect(await db.messages.count()).toBe(1000);
  await client.syncAll();
  expect(list.mock.calls.map(([since]) => since)).toEqual([0, 0, 42]);
  expect(pull).toHaveBeenCalledTimes(21);
});

it('shares concurrent pulls and stops on a repeated page without progress', async () => {
  const db = client.getDatabase()!;
  const pull = vi.spyOn(http, 'syncMessages').mockResolvedValue(page(1, 2, true));
  const [a, b] = await Promise.all([
    client.pullMessageRange(id, 1, 3, 'open'), client.pullMessageRange(id, 1, 3, 'gap'),
  ]);
  expect(a.map((m) => m.seq)).toEqual([1, 2]);
  expect(b).toEqual(a);
  expect(pull).toHaveBeenCalledTimes(2);
  expect(await db.getConversationLocalSeq(id)).toBe(2);
});

it('drains a reconnect queued while the previous HTTP request is still failing', async () => {
  const list = vi.spyOn(http, 'syncConversations').mockResolvedValue({
    latest_version: 42, conversations: [conversation(2)], has_more: false,
  });
  let fail!: () => void;
  const pull = vi.spyOn(http, 'syncMessages')
    .mockImplementationOnce(() => new Promise((_, reject) => {
      fail = () => reject(new Error('old connection lost'));
    }))
    .mockResolvedValue(page(1, 2));
  const initial = client.syncAll();
  await expect.poll(() => pull.mock.calls.length).toBe(1);
  const reconnect = client.syncAll();
  fail();
  await Promise.all([initial, reconnect]);
  expect(list.mock.calls.map(([since]) => since)).toEqual([0, 0]);
  expect(pull).toHaveBeenCalledTimes(2);
  expect(await client.getDatabase()!.getConversationLocalSeq(id)).toBe(2);
});

it('rolls back bodies and progress together when the first timeline write fails', async () => {
  const db = client.getDatabase()!;
  vi.spyOn(http, 'syncMessages').mockResolvedValue(page(1, 3));
  const onSync = vi.fn();
  client.on('messagesSynced', onSync);
  const fail = () => { throw new Error('timeline write failed'); };
  db.conversations.hook('creating', fail);
  await client.pullMessageRange(id, 1, 3, 'gap');
  expect(onSync).not.toHaveBeenCalled();
  expect(client.getGapTracker().getLocalSeq(id)).toBe(0);
  expect(await db.messages.count()).toBe(0);
  db.conversations.hook('creating').unsubscribe(fail);
  await client.pullMessageRange(id, 1, 3, 'gap');
  expect(onSync).toHaveBeenCalledOnce();
  expect(await db.conversations.get(id)).toMatchObject({ localSeq: 3, readSeq: 0, unreadCount: 3 });
});

it('only advances past a buffered message when the missing sequence is stored', async () => {
  const db = client.getDatabase()!;
  vi.spyOn(http, 'syncMessages').mockResolvedValueOnce(page(3, 3)).mockResolvedValueOnce(page(1, 2));
  await client.pullMessageRange(id, 3, 3, 'manual');
  expect(await db.getConversationLocalSeq(id)).toBe(0);
  await client.pullMessageRange(id, 1, 2, 'gap');
  expect(await db.getConversationLocalSeq(id)).toBe(3);
  expect(client.getGapTracker().getLocalSeq(id)).toBe(3);
});

it('restores buffered sequences across refresh before filling the preceding gap', async () => {
  vi.spyOn(http, 'syncMessages').mockResolvedValueOnce(page(51, 51)).mockResolvedValueOnce(page(1, 50));
  await client.pullMessageRange(id, 51, 51, 'manual');
  await client.initSession({ ...identity });
  expect(client.getGapTracker().getLocalSeq(id)).toBe(0);
  await client.pullMessageRange(id, 1, 50, 'gap');
  expect(await client.getDatabase()!.getConversationLocalSeq(id)).toBe(51);
  expect(client.getGapTracker().getLocalSeq(id)).toBe(51);
});

it('continues after a clear hides an entire in-flight page', async () => {
  let release!: () => void;
  const pull = vi.spyOn(http, 'syncMessages').mockImplementationOnce(() => new Promise((resolve) => {
    release = () => resolve(page(1, 50, true));
  })).mockResolvedValueOnce(page(51, 100));
  const syncing = client.pullMessageRange(id, 1, 100, 'gap');
  vi.spyOn(http, 'clearConversationHistory').mockResolvedValue({ min_visible_seq: 50 });
  await client.clearConversationHistory(id);
  release();
  expect(await syncing).toHaveLength(50);
  expect(pull.mock.calls[1]).toEqual([id, 51, 100, 50]);
  expect(await client.getDatabase()!.getConversationLocalSeq(id)).toBe(100);
});

it('paginates from zero on manual refresh even with a newer incremental cursor', async () => {
  const list = vi.spyOn(http, 'syncConversations').mockImplementation(async (since = 0) => ({
    conversations: [{ ...conversation(0), conversation_id: `grp:${since + 1}`, sync_version: since + 1 }],
    latest_version: since + 1, has_more: since < 11,
  }));
  await client.syncAll();
  await client.syncAll('manual');
  expect(list.mock.calls.map(([since]) => since)).toEqual([...Array(12).keys(), ...Array(12).keys()]);
  list.mockResolvedValue({ conversations: [conversation(0)], latest_version: 12, has_more: true });
  await client.syncAll();
  expect(list).toHaveBeenCalledTimes(25);
});

it('applies a remote clear, removes cached history and ignores a late page', async () => {
  const db = client.getDatabase()!;
  const list = vi.spyOn(http, 'syncConversations').mockResolvedValue({
    conversations: [conversation(3)], latest_version: 1, has_more: false,
  });
  const pull = vi.spyOn(http, 'syncMessages').mockResolvedValue(page(1, 3));
  await client.syncAll();
  list.mockResolvedValue({ conversations: [conversation(10, 8, 8)], latest_version: 2, has_more: false });
  pull.mockResolvedValue(page(9, 10));
  await client.syncAll();
  expect(pull).toHaveBeenLastCalledWith(id, 9, 10, 50);
  expect(await db.messages.count()).toBe(2);
  expect(await db.getConversationLocalSeq(id)).toBe(10);
  expect(client.getGapTracker().getMissingRanges(id)).toEqual([]);
  let release!: () => void;
  pull.mockImplementationOnce(() => new Promise((resolve) => { release = () => resolve(page(9, 10)); }));
  const late = client.pullMessageRange(id, 9, 10, 'manual');
  vi.spyOn(http, 'clearConversationHistory').mockResolvedValue({ min_visible_seq: 10 });
  await client.clearConversationHistory(id);
  release();
  expect(await late).toEqual([]);
  expect(await db.messages.count()).toBe(0);
});

it('keeps newer unread messages after delayed receipts, old reads and snapshots', async () => {
  const db = client.getDatabase()!;
  const store = useConversationStore.getState();
  const snapshot = conversation(10, 5);
  store.applySyncedConversations([snapshot], 42, [], '10');
  const stored = { ...useConversationStore.getState().conversations[id], targetId: '5001', updatedAtMs: 0 };
  await db.upsertConversation(stored);
  for (const seq of [8, 6]) {
    store.applyReadReceipt({ conversationId: id, readerUserId: '10', isSelfSync: true, readSeq: seq, readAtMs: 1 }, '10');
    await db.updateConversationReadSeq(id, seq, 0);
  }
  store.applyLocalMarkRead(id, 7, 3);
  await db.updateConversationReadSeq(id, 7, 3);
  store.applySyncedConversations([snapshot], 42, [], '10');
  await db.upsertConversations([stored]);
  const expected = { readSeq: 8, unreadCount: 2 };
  expect(useConversationStore.getState().conversations[id]).toMatchObject(expected);
  expect(await db.conversations.get(id)).toMatchObject(expected);
});

describe('runtime recovery', () => {
  let sdk: IMClient;
  let receive: (frame: Frame) => void;
  const view = () => useConversationStore.getState().conversations[id];
  const messages = () => useMessageStore.getState().byConversation[id];

  beforeEach(async () => {
    sdk = getIMClient();
    vi.stubGlobal('WebSocket', class {
      static CONNECTING = 0;
      static OPEN = 1;
      readyState = 0;
      onmessage?: (event: { data: ArrayBuffer }) => void;
      constructor() {
        const codec = new ProtobufFrameCodec();
        receive = (frame) => this.onmessage?.({ data: codec.encode(frame).slice().buffer });
      }
      close() { this.readyState = 3; }
    });
    vi.stubGlobal('fetch', async () => Response.json({}));
    useAuthStore.getState().setSession({
      profile: { user_id: '10', username: 'alice', nickname: 'Alice', avatar: '', bio: '' },
      accessToken: 'test', refreshToken: '', accessExpiresAt: 0,
    });
    await bootstrapSession([{ id: 'gw-1', url: '/ws-gw1' }]);
  });

  afterEach(async () => {
    const db = sdk.getDatabase();
    await teardownSession();
    await db?.delete();
    vi.unstubAllGlobals();
  });

  function acknowledge(clientMsgId: string, seq = 1n) {
    receive(buildFrame(Command.SEND_MSG_ACK, 'ack-1', SendMsgAckSchema, create(SendMsgAckSchema, {
      clientMsgId, conversationId: id, msgId: 1000n + seq, seq, serverTsMs: seq,
    })));
  }

  async function recall(seq = 1n) {
    const notified = vi.fn();
    const off = sdk.on('messageRecalled', notified);
    receive(buildFrame(Command.RECALL_NOTIFY, 'recall', RecallNotifySchema, create(RecallNotifySchema, {
      conversationId: id, msgId: 1000n + seq, seq, operatorId: 20n, recalledAtMs: 1234n,
    })));
    await expect.poll(() => notified.mock.calls.length).toBe(1);
    off();
  }

  it.each(['early', 'after', 'refresh'] as const)('keeps recall through stale history, search and snapshots (%s)', async (order) => {
    const batch = page(1, 1);
    const api = getHttpClient();
    vi.spyOn(api, 'syncMessages').mockResolvedValue(batch);
    vi.spyOn(api, 'syncConversations').mockResolvedValue({
      latest_version: 42, conversations: [{ ...conversation(1), last_msg_id: '1001' }], has_more: false,
    });
    vi.spyOn(api, 'searchMessages').mockResolvedValue({
      hits: [{ message: batch.messages[0], highlight: '<mark>message-1</mark>' }], next_cursor: '',
    });
    if (order === 'after') await sdk.pullMessageRange(id, 1, 1, 'manual');
    await recall();
    if (order !== 'after') expect(sdk.getGapTracker().getLocalSeq(id)).toBe(0);
    if (order === 'refresh') await sdk.initSession({ ...sdk.getSession()! });
    await sdk.syncAll('manual');
    const replay = await sdk.pullMessageRange(id, 1, 1, 'manual');
    const expected = { status: 'recalled', seq: 1, recalledBy: '20', recalledAtMs: 1234, text: '' };
    expect(replay).toMatchObject([expected]);
    expect(messages()).toMatchObject([expected]);
    expect(view()).toMatchObject({ lastMessagePreview: '[消息已撤回]', localSeq: 1, unreadCount: 1 });
    expect((await searchHistoryMessages({ q: 'message' })).hits).toEqual([]);
    const db = sdk.getDatabase()!;
    expect((await db.conversations.get(id))?.lastMessagePreview).toBe('[消息已撤回]');
    expect(await db.messages.toArray()).toMatchObject([{ status: 'recalled', payloadJson: '{}' }]);
    await sdk.initSession({ ...sdk.getSession()! });
    expect(await sdk.loadConversationMessages(id)).toMatchObject([expected]);
  });

  it.each([false, true])('settles a late ACK as recalled (failed marker write: %s)', async (failWrite) => {
    const pending = await sdk.sendTextMessage('5001', 'pending body', { convType: 'group' });
    const db = sdk.getDatabase()!;
    if (failWrite) vi.spyOn(db, 'markMessageRecalled').mockRejectedValue(new Error('write aborted'));
    await recall();
    acknowledge(pending.clientMsgId);
    await expect.poll(() => messages()[0]?.seq).toBe(1);
    expect(messages()).toMatchObject([{ status: 'recalled', text: '', recalledBy: '20' }]);
    expect(await db.pendingOutbox.count()).toBe(0);
    expect(await db.messages.toArray()).toMatchObject([{ status: 'recalled', payloadJson: '{}' }]);
    expect(view()).toMatchObject({ localSeq: 1, lastMessagePreview: '[消息已撤回]' });
    await sdk.initSession({ ...sdk.getSession()! });
    expect(sdk.isRecalled(id, 1)).toBe(true);
    expect(await sdk.loadConversationMessages(id)).toMatchObject([{ status: 'recalled', text: '' }]);
  });

  it('retries a transient marker write without a second notification', async () => {
    const db = sdk.getDatabase()!;
    const persist = vi.spyOn(db, 'markMessageRecalled').mockRejectedValueOnce(new Error('write aborted'));
    await recall();
    await expect.poll(() => db.getAllRecalls()).toMatchObject([{ seq: 1, msgId: '1001' }]);
    expect(persist).toHaveBeenCalledTimes(2);
  });

  it.each([true, false])('checks the latest cached push against a recall preview (recalled: %s)', async (recalled) => {
    const text = recalled ? 'message-1' : '[消息已撤回]';
    receive(buildFrame(Command.PUSH_MSG, 'late', PushMsgSchema, create(PushMsgSchema, {
      message: { conversationId: id, convType: 2, seq: 1n, msgId: 1001n, clientMsgId: 'test-1',
        senderId: 20n, msgType: 1, status: 1, payload: { body: { case: 'text', value: { content: text } } } },
    })));
    await expect.poll(() => view()?.localSeq).toBe(1);
    const list = vi.spyOn(getHttpClient(), 'syncConversations').mockResolvedValue({
      latest_version: 42, has_more: false,
      conversations: [{ ...conversation(1), last_msg_id: '1001', last_msg_preview: '[消息已撤回]' }],
    });
    const batch = page(1, 1);
    Object.assign(batch.messages[0], { text, status: recalled ? 2 : 1 });
    const pull = vi.spyOn(getHttpClient(), 'syncMessages').mockRejectedValueOnce(new Error('offline')).mockResolvedValue(batch);
    await sdk.syncAll();
    await sdk.syncAll();
    expect(list.mock.calls.map(([since]) => since)).toEqual([0, 0]);
    expect(pull).toHaveBeenLastCalledWith(id, 1, 1, 50);
    expect(sdk.isRecalled(id, 1)).toBe(recalled);
    expect(messages()).toMatchObject([{ status: recalled ? 'recalled' : 'sent', text: recalled ? '' : text }]);
    if (recalled) expect(await sdk.getDatabase()!.messages.toArray()).toMatchObject([{ payloadJson: '{}' }]);
  });

  it.each([true, false])('does not verify a recall with a pre-snapshot pull (cached: %s)', async (cached) => {
    const api = getHttpClient();
    const pull = vi.spyOn(api, 'syncMessages').mockResolvedValue(page(1, 1));
    if (cached) await sdk.pullMessageRange(id, 1, 1, 'open');
    const fresh = page(1, 1);
    fresh.messages[0].status = 2;
    let release!: () => void;
    pull.mockClear().mockImplementationOnce(() => new Promise((resolve) => {
      release = () => resolve(page(1, 1));
    })).mockResolvedValue(fresh);
    const stale = sdk.pullMessageRange(id, 1, 1, 'open');
    vi.spyOn(api, 'syncConversations').mockResolvedValue({
      latest_version: 42, has_more: false,
      conversations: [{ ...conversation(1), last_msg_id: '1001', last_msg_preview: '[消息已撤回]' }],
    });
    sdk.on('conversationsSynced', release);
    await Promise.all([stale, sdk.syncAll()]);
    expect(pull).toHaveBeenCalledTimes(2);
    expect(messages()).toMatchObject([{ status: 'recalled', text: '' }]);
    expect(await sdk.getDatabase()!.messages.toArray()).toMatchObject([{ status: 'recalled', payloadJson: '{}' }]);
  });

  it('keeps the sync cursor when a fresh response still contradicts the recall preview', async () => {
    const list = vi.spyOn(getHttpClient(), 'syncConversations').mockResolvedValue({
      latest_version: 42, has_more: false,
      conversations: [{ ...conversation(1), last_msg_id: '1001', last_msg_preview: '[消息已撤回]' }],
    });
    const fresh = page(1, 1);
    fresh.messages[0].status = 2;
    vi.spyOn(getHttpClient(), 'syncMessages').mockResolvedValueOnce(page(1, 1)).mockResolvedValue(fresh);
    await sdk.syncAll();
    await sdk.syncAll();
    expect(list.mock.calls.map(([since]) => since)).toEqual([0, 0]);
    expect(messages()).toMatchObject([{ status: 'recalled', text: '' }]);
  });

  it('retains a confirmed recall if writing the history page fails', async () => {
    const db = sdk.getDatabase()!;
    const fresh = page(1, 2);
    fresh.messages[0].status = 2;
    const pull = vi.spyOn(getHttpClient(), 'syncMessages').mockResolvedValue(page(1, 1));
    await sdk.pullMessageRange(id, 1, 1, 'open');
    pull.mockResolvedValueOnce(fresh);
    vi.spyOn(db, 'upsertMessages').mockRejectedValueOnce(new Error('aborted'));
    expect(await sdk.pullMessageRange(id, 1, 2, 'manual')).toEqual([]);
    expect(sdk.getGapTracker().getLocalSeq(id)).toBe(1);
    expect(messages()).toMatchObject([{ status: 'recalled', text: '' }]);
    expect(await db.getAllRecalls()).toMatchObject([{ seq: 1, msgId: '1001' }]);
    await sdk.pullMessageRange(id, 1, 1, 'manual');
    expect(await db.messages.toArray()).toMatchObject([{ status: 'recalled', payloadJson: '{}' }]);
  });

  it('holds the sync cursor until an unsaved recall can be persisted', async () => {
    const db = sdk.getDatabase()!;
    const api = getHttpClient();
    const list = vi.spyOn(api, 'syncConversations').mockResolvedValue({
      latest_version: 42, has_more: false,
      conversations: [{ ...conversation(1), last_msg_id: '1001', last_msg_preview: '[消息已撤回]' }],
    });
    const fresh = page(1, 1);
    fresh.messages[0].status = 2;
    vi.spyOn(api, 'syncMessages').mockResolvedValueOnce(page(1, 1)).mockResolvedValue(fresh);
    await sdk.pullMessageRange(id, 1, 1, 'open');
    vi.spyOn(db, 'upsertMessages').mockRejectedValueOnce(new Error('aborted'));
    const persist = vi.spyOn(db, 'markMessageRecalled').mockRejectedValue(new Error('write failed'));
    await sdk.syncAll();
    await sdk.syncAll();
    expect(messages()).toMatchObject([{ status: 'recalled', text: '' }]);
    persist.mockRestore();
    await sdk.syncAll();
    await sdk.syncAll();
    expect(list.mock.calls.map(([since]) => since)).toEqual([0, 0, 0, 42]);
    expect(await db.messages.toArray()).toMatchObject([{ status: 'recalled', payloadJson: '{}' }]);
  });

  it('persists only the marker if a recalled push fails to commit', async () => {
    const db = sdk.getDatabase()!;
    vi.spyOn(db, 'upsertMessages').mockRejectedValueOnce(new Error('aborted'));
    const publish = vi.fn();
    sdk.on('messageUpserted', publish);
    receive(buildFrame(Command.PUSH_MSG, 'recalled', PushMsgSchema, create(PushMsgSchema, {
      message: { conversationId: id, convType: 2, seq: 1n, msgId: 1001n, clientMsgId: 'test-1',
        senderId: 20n, msgType: 1, status: 2, recalledBy: 20n },
    })));
    await expect.poll(() => db.getAllRecalls()).toMatchObject([{ seq: 1, msgId: '1001' }]);
    expect(publish).not.toHaveBeenCalled();
    expect(await db.messages.count()).toBe(0);
    expect(sdk.getGapTracker().getLocalSeq(id)).toBe(0);
    vi.spyOn(getHttpClient(), 'syncMessages').mockResolvedValue(page(1, 1));
    expect(await sdk.pullMessageRange(id, 1, 1, 'gap')).toMatchObject([{ status: 'recalled', text: '' }]);
  });

  it('removes stale media from a recalled history row and preserves a newer preview', async () => {
    const batch = page(1, 2);
    Object.assign(batch.messages[0], { status: 2, recalled_by: '20', recalled_at_ms: 1234, msg_type: 4,
      payload: { file: { media_id: 'private-id', file_name: 'private.pdf', size_bytes: 50 } } });
    vi.spyOn(getHttpClient(), 'syncMessages').mockResolvedValueOnce(batch).mockResolvedValueOnce(page(1, 1));
    await sdk.pullMessageRange(id, 1, 2, 'manual');
    await sdk.pullMessageRange(id, 1, 1, 'manual');
    expect(messages()[0]).toMatchObject({ text: '', status: 'recalled' });
    expect(messages()[0].file).toBeUndefined();
    const db = sdk.getDatabase()!;
    expect((await db.messages.where('msgId').equals('1001').first())?.payloadJson).toBe('{}');
    const replay = vi.fn();
    sdk.on('messageRecalled', replay);
    vi.spyOn(getHttpClient(), 'recallMessage').mockResolvedValue({ ok: true, recalled_at_ms: 1234 });
    const persist = vi.spyOn(db, 'markMessageRecalled');
    await sdk.recallMessage(id, '1001', 1);
    expect(persist).toHaveBeenCalledOnce();
    expect(replay).not.toHaveBeenCalled();
    expect(view().lastMessagePreview).toBe('message-2');
    expect((await db.conversations.get(id))?.lastMessagePreview).toBe('message-2');
  });

  it('reconciles a self-send followed by a peer message in one page across UI and storage', async () => {
    const batch = page(1, 3);
    batch.messages[1].sender_id = '10';
    vi.spyOn(getHttpClient(), 'syncMessages').mockResolvedValue(batch);
    await sdk.pullMessageRange(id, 1, 3, 'gap');
    const expected = { localSeq: 3, readSeq: 2, unreadCount: 1 };
    expect(useConversationStore.getState().conversations[id]).toMatchObject(expected);
    expect(await sdk.getDatabase()!.conversations.get(id)).toMatchObject(expected);
  });

  it.each([2, 10])('reads through buffered seq %i only once the gap closes', async (seq) => {
    const mark = vi.spyOn(getHttpClient(), 'markRead').mockImplementation(async (_, read) => ({
      read_seq: read, unread_count: 0,
    }));
    useConversationStore.getState().setActiveConversation(id);
    vi.spyOn(getHttpClient(), 'syncMessages').mockResolvedValue(page(seq, seq));
    await sdk.pullMessageRange(id, seq, seq, 'manual');
    expect(view().localSeq).toBe(0);
    expect(mark).not.toHaveBeenCalled();
    if (seq === 2) {
      const pending = await sdk.sendTextMessage('5001', 'first', { convType: 'group' });
      acknowledge(pending.clientMsgId);
    } else {
      vi.spyOn(getHttpClient(), 'syncConversations').mockResolvedValue({
        latest_version: 42, conversations: [conversation(10, 9, 9)], has_more: false,
      });
      await sdk.syncAll();
    }
    const expected = { localSeq: seq, readSeq: seq, unreadCount: 0 };
    await expect.poll(view).toMatchObject(expected);
    expect(mark.mock.calls.map(([, read]) => read)).toEqual([seq]);
    expect(await sdk.getDatabase()!.conversations.get(id)).toMatchObject(expected);
  });

  it('settles an ACK hidden by a remote clear without reviving its pending bubble', async () => {
    const db = sdk.getDatabase()!;
    const pending = await sdk.sendTextMessage('5001', 'hidden', { convType: 'group' });
    vi.spyOn(getHttpClient(), 'syncConversations').mockResolvedValue({
      latest_version: 42, conversations: [conversation(1, 1, 1)], has_more: false,
    });
    await sdk.syncAll();
    expect(messages()).toHaveLength(1);
    acknowledge(pending.clientMsgId);
    await expect.poll(messages).toEqual([]);
    expect(await db.messages.count()).toBe(0);
    expect(await db.pendingOutbox.count()).toBe(0);
    expect(view()).toMatchObject({ minVisibleSeq: 1, unreadCount: 0, lastMessagePreview: '' });
  });

  it('merges a self read receipt arriving before the first conversation message', async () => {
    const received = vi.fn();
    sdk.on('readReceipt', received);
    receive(buildFrame(Command.READ_RECEIPT_NOTIFY, 'early', ReadReceiptNotifySchema,
      create(ReadReceiptNotifySchema, { conversationId: id, readerUserId: 10n, readSeq: 1n, isSelfSync: true })));
    await expect.poll(() => received.mock.calls.length).toBe(1);
    vi.spyOn(getHttpClient(), 'syncMessages').mockResolvedValue(page(1, 1));
    await sdk.pullMessageRange(id, 1, 1, 'manual');
    const expected = { localSeq: 1, readSeq: 1, unreadCount: 0 };
    expect(view()).toMatchObject(expected);
    expect(await sdk.getDatabase()!.conversations.get(id)).toMatchObject(expected);
  });

  it.each([0, 9])('preserves newer messages when a local clear returns floor %i', async (floor) => {
    const pull = vi.spyOn(getHttpClient(), 'syncMessages');
    if (floor) {
      vi.spyOn(getHttpClient(), 'syncConversations').mockResolvedValue({
        latest_version: 42, conversations: [conversation(floor)], has_more: false,
      });
      pull.mockResolvedValueOnce(page(1, floor));
      await sdk.syncAll();
    }
    let release!: () => void;
    vi.spyOn(getHttpClient(), 'clearConversationHistory').mockImplementation(() => new Promise((resolve) => {
      release = () => resolve({ min_visible_seq: floor });
    }));
    const clearing = clearConversationHistory(id);
    const seq = floor + 1;
    pull.mockResolvedValue(page(seq, seq));
    await sdk.pullMessageRange(id, seq, seq, 'manual');
    release();
    await clearing;
    const expected = { localSeq: seq, readSeq: floor, unreadCount: 1 };
    expect(view()).toMatchObject({ ...expected, lastMessagePreview: `message-${seq}` });
    expect(messages().map((m) => m.seq)).toEqual([seq]);
    const db = sdk.getDatabase()!;
    expect(await db.conversations.get(id)).toMatchObject({ ...expected, lastMessagePreview: `message-${seq}` });
    expect(await db.messages.count()).toBe(1);
    useConversationStore.getState().reset();
    useConversationStore.getState().hydrateFromDb(await db.getAllConversations());
    expect(view().lastMessagePreview).toBe(`message-${seq}`);
  });

  it('preserves sends created after the clear request while cancelling the old outbox', async () => {
    const db = sdk.getDatabase()!;
    await sdk.sendTextMessage('5001', 'old', { convType: 'group' });
    let release!: () => void;
    const clear = vi.spyOn(getHttpClient(), 'clearConversationHistory').mockImplementation(() => new Promise((resolve) => {
      release = () => resolve({ min_visible_seq: 0 });
    }));
    const clearing = clearConversationHistory(id);
    await expect.poll(() => clear.mock.calls.length).toBe(1);
    const kept = await sdk.sendTextMessage('5001', 'new', { convType: 'group' });
    release();
    await clearing;
    expect(messages().map((m) => m.text)).toEqual(['new']);
    expect(await db.pendingOutbox.toCollection().primaryKeys()).toEqual([kept.clientMsgId]);
    expect(await db.messages.toCollection().primaryKeys()).toEqual([kept.clientMsgId]);
    acknowledge(kept.clientMsgId);
    await expect.poll(() => messages()[0].seq).toBe(1);
    expect(await db.pendingOutbox.count()).toBe(0);
    expect(view().lastMessagePreview).toBe('new');
    expect((await db.conversations.get(id))?.lastMessagePreview).toBe('new');
  });

  it.each([
    { floor: 1, ackFirst: true }, { floor: 1, ackFirst: false },
    { floor: 2, ackFirst: true }, { floor: 2, ackFirst: false },
  ])('reconciles the committed preview across clear and ACK ($floor, $ackFirst)', async ({ floor, ackFirst }) => {
    vi.spyOn(getHttpClient(), 'syncMessages').mockResolvedValue(page(1, 1));
    await sdk.pullMessageRange(id, 1, 1, 'manual');
    await sdk.sendTextMessage('5001', 'old pending', { convType: 'group' });
    let release!: () => void;
    const clear = vi.spyOn(getHttpClient(), 'clearConversationHistory').mockImplementation(() => new Promise((resolve) => {
      release = () => resolve({ min_visible_seq: floor });
    }));
    const clearing = clearConversationHistory(id);
    await expect.poll(() => clear.mock.calls.length).toBe(1);
    const pending = await sdk.sendTextMessage('5001', 'new', { convType: 'group' });
    const ack = async () => {
      const received = vi.fn();
      sdk.on('messageAck', received);
      acknowledge(pending.clientMsgId, 2n);
      await expect.poll(() => received.mock.calls.length).toBe(1);
    };
    if (ackFirst) await ack();
    release();
    await clearing;
    if (!ackFirst) await ack();
    const db = sdk.getDatabase()!;
    const preview = floor === 1 ? 'new' : '';
    expect(messages().map((m) => m.text)).toEqual(preview ? [preview] : []);
    expect(view().lastMessagePreview).toBe(preview);
    expect((await db.conversations.get(id))?.lastMessagePreview).toBe(preview);
    expect(await db.pendingOutbox.count()).toBe(0);
  });

  it('does not keep a cleared preview when only a newer sequence is known', async () => {
    vi.spyOn(getHttpClient(), 'syncMessages').mockResolvedValue(page(1, 1));
    await sdk.pullMessageRange(id, 1, 1, 'manual');
    useConversationStore.getState().updateServerMaxSeq(id, 2, 'read');
    vi.spyOn(getHttpClient(), 'clearConversationHistory').mockResolvedValue({ min_visible_seq: 1 });
    await clearConversationHistory(id);
    expect(view().lastMessagePreview).toBe('');
    expect(messages()).toEqual([]);
  });

  it('preserves a visible snapshot preview when clear finishes before the body', async () => {
    let release!: () => void;
    vi.spyOn(getHttpClient(), 'syncConversations').mockResolvedValue({
      latest_version: 42, conversations: [conversation(2, 1, 1)], has_more: false,
    });
    const pull = vi.spyOn(getHttpClient(), 'syncMessages').mockImplementation(() => new Promise((resolve) => {
      release = () => resolve(page(2, 2));
    }));
    const syncing = sdk.syncAll();
    await expect.poll(() => pull.mock.calls.length).toBe(1);
    vi.spyOn(getHttpClient(), 'clearConversationHistory').mockResolvedValue({ min_visible_seq: 1 });
    await clearConversationHistory(id);
    const db = sdk.getDatabase()!;
    const preview = (await db.conversations.get(id))?.lastMessagePreview;
    release();
    await syncing;
    expect(preview).toBe('message-2');
    expect(view().lastMessagePreview).toBe('message-2');
    expect((await db.conversations.get(id))?.lastMessagePreview).toBe('message-2');
  });

  it.each([false, true])('retries a failed read on empty reconnect (overlap=%s)', async (overlap) => {
    vi.spyOn(getHttpClient(), 'syncConversations')
      .mockResolvedValueOnce({ latest_version: 42, conversations: [conversation(1)], has_more: false })
      .mockResolvedValue({ latest_version: 42, conversations: [], has_more: false });
    vi.spyOn(getHttpClient(), 'syncMessages').mockResolvedValue(page(1, 1));
    let fail!: () => void;
    const mark = vi.spyOn(getHttpClient(), 'markRead').mockImplementationOnce(() => new Promise((_, reject) => {
      fail = () => reject(new Error('disconnected'));
      if (!overlap) fail();
    }))
      .mockResolvedValue({ read_seq: 1, unread_count: 0 });
    useConversationStore.getState().setActiveConversation(id);
    await sdk.syncAll();
    expect(mark).toHaveBeenCalledOnce();
    expect(view().unreadCount).toBe(1);
    await sdk.syncAll();
    if (overlap) fail();
    await expect.poll(view).toMatchObject({ localSeq: 1, readSeq: 1, unreadCount: 0 });
    expect(mark).toHaveBeenCalledTimes(2);
  });
});
