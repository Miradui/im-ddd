import 'fake-indexeddb/auto';
import { create } from '@bufbuild/protobuf';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { IMHttpClient } from '@/core/api/http-client';
import { IMClient } from '@/core/im-client';
import { IMDatabase, type StoredMessage } from '@/core/storage/db';
import { buildFrame, decodeFramePayload, ProtobufFrameCodec } from '@/core/transport/frame-codec';
import { buildReplyExt, parseReplyExt } from '@/features/chat/message-meta';
import { AuthRespSchema, Command, SendMsgReqSchema } from '@/gen/proto/gateway/v1/frame_pb';
import { useConversationStore } from '@/stores/conversationStore';
import { useMessageStore } from '@/stores/messageStore';

function makeStored(conversationId: string, seq: number): StoredMessage {
  return {
    localKey: `${conversationId}:cm-${seq}`,
    msgId: `m-${seq}`,
    conversationId,
    convType: 'single',
    seq,
    senderId: '1',
    clientMsgId: `cm-${seq}`,
    msgType: 'text',
    payloadJson: JSON.stringify({ text: { content: `message #${seq}` } }),
    createdAtMs: 1_700_000_000_000 + seq * 1000,
    status: 'sent',
  };
}

describe('M7 storage pagination, cache pruning, draft isolation, and ext protocol round-trip', () => {
  let db: IMDatabase;

  beforeEach(async () => {
    useConversationStore.getState().reset();
    useMessageStore.getState().reset();
    db = new IMDatabase(`test-u-${Date.now()}-${Math.random()}`, 'web-test');
    await db.open();
  });

  afterEach(async () => {
    db.close();
    await db.delete();
  });

  it('paginates older messages strictly before beforeSeq and respects cache prune / clear', async () => {
    const convA = 'c2c:1_2';
    const convB = 'c2c:1_3';
    const rowsA = Array.from({ length: 12 }, (_, idx) => makeStored(convA, idx + 1));
    const rowsB = Array.from({ length: 5 }, (_, idx) => makeStored(convB, idx + 1));
    await db.messages.bulkPut([...rowsA, ...rowsB]);

    const page1 = await db.getMessagesBeforeSeq(convA, 10, 4);
    expect(page1.map((m) => m.seq)).toEqual([6, 7, 8, 9]);

    const page2 = await db.getMessagesBeforeSeq(convA, 6, 4);
    expect(page2.map((m) => m.seq)).toEqual([2, 3, 4, 5]);

    const statsBefore = await db.getCacheStats();
    expect(statsBefore.messages).toBe(17);
    expect(statsBefore.approxBytes).toBeGreaterThan(0);

    const pruned = await db.pruneInactiveMessages(convA);
    expect(pruned).toBe(5);
    expect((await db.getCacheStats()).messages).toBe(12);

    await db.clearAllCachedMessages();
    expect((await db.getCacheStats()).messages).toBe(0);
  });

  it('keeps drafts isolated per conversation, captures unread anchor, and tracks small-group read receipts', () => {
    const store = useConversationStore.getState();
    store.hydrateFromDb([
      {
        conversationId: 'c2c:1_2',
        convType: 'single',
        targetId: '2',
        title: 'Bob',
        fanoutMode: 'write',
        unreadCount: 4,
        readSeq: 10,
        localSeq: 14,
        serverMaxSeq: 14,
        isPinned: false,
        isMuted: false,
        lastMessagePreview: 'hi',
        lastMessageAtMs: 1000,
        updatedAtMs: 1000,
      },
      {
        conversationId: 'grp:900',
        convType: 'group',
        targetId: '900',
        title: 'Small Group',
        fanoutMode: 'write',
        unreadCount: 0,
        readSeq: 5,
        localSeq: 5,
        serverMaxSeq: 5,
        isPinned: false,
        isMuted: false,
        lastMessagePreview: 'yo',
        lastMessageAtMs: 900,
        updatedAtMs: 900,
      },
    ]);

    store.setConversationDraft('c2c:1_2', '未发完的草稿 A');
    store.setConversationDraft('grp:900', '群草稿 B');
    expect(useConversationStore.getState().conversations['c2c:1_2'].draft).toBe('未发完的草稿 A');
    expect(useConversationStore.getState().conversations['grp:900'].draft).toBe('群草稿 B');

    // 打开未读会话时自动记录未读分割线锚点，再清空时不会影响其他会话
    store.setActiveConversation('c2c:1_2');
    expect(useConversationStore.getState().unreadAnchorByConv['c2c:1_2']).toEqual({
      readSeq: 10,
      unreadCount: 4,
    });
    store.clearUnreadAnchor('c2c:1_2');
    expect(useConversationStore.getState().unreadAnchorByConv['c2c:1_2']).toBeUndefined();

    // 小群逐成员已读回执（单调递增）
    store.applyReadReceipt(
      { conversationId: 'grp:900', readerUserId: '2', readSeq: 8, isSelfSync: false, readAtMs: 2000 },
      '1',
    );
    store.applyReadReceipt(
      { conversationId: 'grp:900', readerUserId: '3', readSeq: 12, isSelfSync: false, readAtMs: 2100 },
      '1',
    );
    store.applyReadReceipt(
      { conversationId: 'grp:900', readerUserId: '2', readSeq: 6, isSelfSync: false, readAtMs: 2200 },
      '1',
    );
    expect(useConversationStore.getState().memberReadSeqs['grp:900']).toEqual({
      '2': 8,
      '3': 12,
    });
  });

  it('preserves ext metadata across optimistic send -> ACK merge and strips it on recall', () => {
    const ext = buildReplyExt({
      msgId: 'm1',
      seq: 1,
      senderId: '2',
      senderName: 'Bob',
      msgType: 'text',
      preview: 'hello',
    });
    const store = useMessageStore.getState();
    store.upsertMessage({
      localKey: 'c2c:1_2:cm-reply',
      msgId: '',
      conversationId: 'c2c:1_2',
      convType: 'single',
      seq: 0,
      senderId: '1',
      clientMsgId: 'cm-reply',
      msgType: 'text',
      text: '收到！',
      ext,
      createdAtMs: 1_700_000_000_000,
      status: 'sending',
    });

    store.markMessageAck({
      conversationId: 'c2c:1_2',
      clientMsgId: 'cm-reply',
      msgId: 'm99',
      seq: 2,
      serverTsMs: 1_700_000_005_000,
    });

    const afterAck = useMessageStore.getState().byConversation['c2c:1_2']?.[0];
    expect(afterAck?.seq).toBe(2);
    expect(parseReplyExt(afterAck?.ext)?.msgId).toBe('m1');

    store.markMessageRecalled({
      conversationId: 'c2c:1_2',
      msgId: 'm99',
      seq: 2,
      operatorId: '1',
      recalledAtMs: 1_700_000_010_000,
    });
    const afterRecall = useMessageStore.getState().byConversation['c2c:1_2']?.[0];
    expect(afterRecall?.status).toBe('recalled');
    expect(afterRecall?.ext).toBeUndefined();
  });

  it('encodes reply ext into Protobuf SendMsgReq payload on the wire', async () => {
    const codec = new ProtobufFrameCodec();
    const sentBuffers: ArrayBuffer[] = [];

    class MockWS {
      static readonly CONNECTING = 0;
      static readonly OPEN = 1;
      static readonly CLOSED = 3;
      readyState = 0;
      binaryType: BinaryType = 'arraybuffer';
      onopen: ((ev: Event) => void) | null = null;
      onmessage: ((ev: MessageEvent) => void) | null = null;
      onerror: ((ev: Event) => void) | null = null;
      onclose: ((ev: CloseEvent) => void) | null = null;
      send(data: ArrayBuffer) {
        sentBuffers.push(data);
      }
      close() {
        this.readyState = 3;
      }
      triggerOpen() {
        this.readyState = 1;
        this.onopen?.({} as Event);
      }
      triggerBinary(bytes: Uint8Array) {
        const buf = bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength);
        this.onmessage?.({ data: buf } as MessageEvent);
      }
    }

    let wsInstance: MockWS | null = null;
    const httpClient = new IMHttpClient({
      fetchImpl: vi.fn(async () =>
        new Response(JSON.stringify({ conversations: [], messages: [], has_more: false }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        }),
      ) as unknown as typeof fetch,
      authHooks: {
        getAccessToken: () => 'tok',
        getRefreshToken: () => 'ref',
        getDeviceId: () => 'web-test',
      },
    });
    const client = new IMClient({
      httpClient,
      heartbeatIntervalMs: 0,
      ackTimeoutMs: 100,
      webSocketFactory: () => {
        wsInstance = new MockWS();
        return wsInstance as unknown as WebSocket;
      },
    });
    client.setSessionIdentity({ userId: '1', deviceId: 'web-test', accessToken: 'tok' });
    client.connect('gw-1');
    wsInstance!.triggerOpen();
    const authFrame = codec.decode(sentBuffers[0]);
    const authResp = codec.encode(
      buildFrame(
        Command.AUTH_RESP,
        authFrame.requestId,
        AuthRespSchema,
        create(AuthRespSchema, {
          success: true,
          userId: 1n,
          gatewayId: 'gw-1',
          connId: 'c1',
          serverTsMs: BigInt(Date.now()),
        }),
      ),
    );
    wsInstance!.triggerBinary(authResp);

    const ext = buildReplyExt({
      msgId: 'orig-77',
      seq: 7,
      senderId: '2',
      senderName: 'Bob',
      msgType: 'text',
      preview: '原消息内容',
    });

    await client.sendTextMessage('2', '回复你', {
      conversationId: 'c2c:1_2',
      convType: 'single',
      ext,
    });
    expect(sentBuffers.length).toBeGreaterThanOrEqual(2);
    const frame = codec.decode(sentBuffers[sentBuffers.length - 1]);
    expect(frame.command).toBe(Command.SEND_MSG_REQ);
    const req = decodeFramePayload(frame, SendMsgReqSchema);
    expect(parseReplyExt(req.payload?.ext)?.msgId).toBe('orig-77');
    expect(req.payload?.body.case).toBe('text');

    client.disconnect();
  });
});
