import Dexie, { type EntityTable } from 'dexie';
import { parseGroupConversationId, parseSingleConversationPeerId } from '@/core/api/http-client';

export type ConversationTypeValue = 'single' | 'group';
export type FanoutModeValue = 'write' | 'read';
export type MessageTypeValue = 'text' | 'image' | 'voice' | 'file' | 'system';
export type StoredMessageStatus = 'sending' | 'sent' | 'failed' | 'recalled';

export interface StoredMessage {
  /** 本人消息沿用 clientMsgId，其他发送者的消息按发送者隔离。 */
  localKey: string;
  /** 服务端 Snowflake 消息 ID（uint64 字符串表示，避免 JS 精度丢失） */
  msgId: string;
  conversationId: string;
  convType: ConversationTypeValue;
  /** 会话内严格单调递增序号；发送中未收到 ServerAck 时为 0 */
  seq: number;
  senderId: string;
  clientMsgId: string;
  msgType: MessageTypeValue;
  /** 序列化后的消息体 JSON（对应 im.common.v1.MessagePayload） */
  payloadJson: string;
  status: StoredMessageStatus;
  recalledBy?: string;
  recalledAtMs?: number;
  createdAtMs: number;
}

export interface StoredConversation {
  /** 主键：c2c:<min_uid>_<max_uid> 或 grp:<group_id> */
  conversationId: string;
  convType: ConversationTypeValue;
  targetId: string;
  title: string;
  avatarUrl?: string;
  fanoutMode: FanoutModeValue;
  /** 本地已连续同步到的最大 Seq，用于空洞检测与断点续传 */
  localSeq: number;
  /** 已知服务端最大 Seq */
  serverMaxSeq: number;
  /** 清空记录后的最小可见序号（seq <= minVisibleSeq 对用户隐藏） */
  minVisibleSeq?: number;
  /** 本端已读回执水位线 */
  readSeq: number;
  /** 单聊对方已读回执水位线 */
  peerReadSeq?: number;
  unreadCount: number;
  isPinned: boolean;
  isMuted: boolean;
  draft?: string;
  lastMessagePreview: string;
  /** The preview can lag serverMaxSeq while the latest body is in flight. */
  previewSeq?: number;
  lastMessageAtMs: number;
  updatedAtMs: number;
}

export interface PendingOutboxItem {
  /** 幂等键，同时作为主键 */
  clientMsgId: string;
  conversationId: string;
  convType: ConversationTypeValue;
  targetId: string;
  msgType: MessageTypeValue;
  payloadJson: string;
  retryCount: number;
  maxRetries: number;
  nextRetryAtMs: number;
  createdAtMs: number;
  lastError?: string;
  /** Serialized SendMsgReq, independent of the transport's per-attempt frame ID. */
  request?: Uint8Array;
  requestId?: string;
  terminalError?: string;
}

const DB_NAME_PREFIX = 'im_ddd';

function sanitizeSegment(raw: string): string {
  const trimmed = raw.trim();
  if (!trimmed) {
    throw new Error('IndexedDB isolation segment (userId/deviceId) must be non-empty');
  }
  return trimmed.replace(/[^a-zA-Z0-9_-]/g, '_');
}

/**
 * 构造按 (userId, deviceId) 隔离的 IndexedDB 库名，支持同浏览器多标签页模拟多用户/多端互不污染。
 */
export function buildDatabaseName(userId: string, deviceId: string): string {
  return `${DB_NAME_PREFIX}_${sanitizeSegment(userId)}_${sanitizeSegment(deviceId)}`;
}

export class IMDatabase extends Dexie {
  readonly userId: string;
  readonly deviceId: string;

  messages!: EntityTable<StoredMessage, 'localKey'>;
  conversations!: EntityTable<StoredConversation, 'conversationId'>;
  pendingOutbox!: EntityTable<PendingOutboxItem, 'clientMsgId'>;

  constructor(userId: string, deviceId: string) {
    super(buildDatabaseName(userId, deviceId));
    this.userId = userId;
    this.deviceId = deviceId;

    this.version(1).stores({
      messages:
        'localKey, &[conversationId+clientMsgId], [conversationId+seq], conversationId, msgId, status, createdAtMs',
      conversations:
        'conversationId, updatedAtMs, lastMessageAtMs, [isPinned+lastMessageAtMs]',
      pendingOutbox: 'clientMsgId, conversationId, nextRetryAtMs, createdAtMs',
    });
    this.version(2).stores({
      messages:
        'localKey, &[conversationId+senderId+clientMsgId], [conversationId+seq], conversationId, msgId, status, createdAtMs',
    });
  }

  async getConversationLocalSeq(conversationId: string): Promise<number> {
    const conv = await this.conversations.get(conversationId);
    return conv?.localSeq ?? 0;
  }

  async getBufferedSeqs(conv: StoredConversation): Promise<number[]> {
    const start = Math.max(conv.localSeq, conv.minVisibleSeq ?? 0) + 1;
    const keys: unknown[] = await this.messages.where('[conversationId+seq]')
      .between([conv.conversationId, start], [conv.conversationId, Dexie.maxKey], true).keys();
    return keys.flatMap((key) => Array.isArray(key) && Number.isSafeInteger(key[1]) ? [key[1]] : []);
  }

  async loadAllLocalSeqs(): Promise<Map<string, number>> {
    const all = await this.conversations.toArray();
    const map = new Map<string, number>();
    for (const conv of all) {
      map.set(conv.conversationId, conv.localSeq);
    }
    return map;
  }

  async upsertMessage(message: StoredMessage): Promise<string> {
    const normalized = normalizeStoredMessage(message, this.userId);
    await this.upsertMessages([normalized]);
    return normalized.localKey;
  }

  async upsertMessages(messages: readonly StoredMessage[]): Promise<void> {
    if (messages.length === 0) {
      return;
    }
    const normalized = messages.map((message) => normalizeStoredMessage(message, this.userId));
    await this.transaction('rw', this.messages, this.pendingOutbox, this.conversations, async () => {
      const timelines = new Map<string, { max: number; self: number; floor: number }>();
      for (const msg of normalized) {
        let timeline = timelines.get(msg.conversationId);
        if (!timeline) {
          const conv = await this.conversations.get(msg.conversationId);
          timeline = { max: 0, self: 0, floor: conv?.minVisibleSeq ?? 0 };
          timelines.set(msg.conversationId, timeline);
        }
        if (msg.seq > 0 && msg.seq <= timeline.floor) continue;
        timeline.max = Math.max(timeline.max, msg.seq);
        if (msg.senderId === this.userId && msg.seq > 0) {
          timeline.self = Math.max(timeline.self, msg.seq);
          await this.pendingOutbox.delete(msg.clientMsgId);
        }
        const existing = await this.messages
          .where('[conversationId+senderId+clientMsgId]')
          .equals([msg.conversationId, msg.senderId, msg.clientMsgId])
          .first();
        if (existing?.status === 'recalled' || (existing?.seq && !msg.seq)) continue;
        if (existing && existing.localKey !== msg.localKey) await this.messages.delete(existing.localKey);
        await this.messages.put(msg);
      }
      for (const [id, timeline] of timelines) {
        await this.advanceTimeline(id, timeline.max, timeline.self);
      }
    });
  }

  private async previewAt(id: string, seq: number): Promise<string> {
    const msg = await this.messages.where('[conversationId+seq]').equals([id, seq]).first();
    if (!msg) return '';
    if (msg.status === 'recalled') return '[消息已撤回]';
    try {
      const payload = JSON.parse(msg.payloadJson);
      return payload.text ?? payload.content ?? '';
    } catch {
      return msg.payloadJson;
    }
  }

  private async advanceTimeline(id: string, max: number, self: number): Promise<void> {
    if (!max && !self) return;
    const conv = await this.conversations.get(id);
    const serverMaxSeq = Math.max(conv?.serverMaxSeq ?? 0, max, self);
    const readSeq = Math.max(conv?.readSeq ?? 0, self);
    let localSeq = Math.max(conv?.localSeq ?? 0, conv?.minVisibleSeq ?? 0);
    // Scan only index keys inside the body write transaction. A previously buffered
    // push may become contiguous as soon as this page fills the gap before it.
    while (localSeq < serverMaxSeq) {
      const keys: unknown[] = await this.messages.where('[conversationId+seq]')
        .between([id, localSeq + 1], [id, serverMaxSeq], true, true).limit(100).keys();
      const before = localSeq;
      for (const key of keys) {
        if (!Array.isArray(key) || key[1] !== localSeq + 1) break;
        localSeq++;
      }
      if (localSeq - before < 100) break;
    }
    const progress = {
      localSeq, serverMaxSeq, readSeq, unreadCount: Math.max(0, serverMaxSeq - readSeq), updatedAtMs: Date.now(),
      ...(max === serverMaxSeq && max > (conv?.minVisibleSeq ?? 0) &&
          (max > (conv?.previewSeq ?? 0) || !conv?.lastMessagePreview)
        ? { lastMessagePreview: await this.previewAt(id, max), previewSeq: max } : {}),
    };
    if (conv) {
      await this.conversations.update(id, progress);
    } else {
      const group = parseGroupConversationId(id);
      await this.conversations.put({
        conversationId: id, convType: group ? 'group' : 'single',
        targetId: group ?? parseSingleConversationPeerId(id, this.userId) ?? '',
        title: '', fanoutMode: 'write', isPinned: false, isMuted: false,
        lastMessagePreview: '', lastMessageAtMs: Date.now(), ...progress,
      });
    }
  }

  async upsertConversation(conversation: StoredConversation): Promise<string> {
    await this.upsertConversations([conversation]);
    return conversation.conversationId;
  }

  async upsertConversations(conversations: readonly StoredConversation[]): Promise<void> {
    if (conversations.length === 0) {
      return;
    }
    await this.transaction('rw', this.conversations, this.messages, async () => {
      for (const conv of conversations) {
        const existing = await this.conversations.get(conv.conversationId);
        const floor = Math.max(existing?.minVisibleSeq ?? 0, conv.minVisibleSeq ?? 0);
        if (floor > (existing?.minVisibleSeq ?? 0)) {
          await this.messages.where('[conversationId+seq]')
            .between([conv.conversationId, 1], [conv.conversationId, floor], true, true).delete();
        }
        const readSeq = Math.max(existing?.readSeq ?? 0, conv.readSeq, floor);
        const serverMaxSeq = Math.max(existing?.serverMaxSeq ?? 0, conv.serverMaxSeq);
        const preview = (existing?.previewSeq ?? 0) > conv.serverMaxSeq ? existing : conv;
        const previewSeq = preview === conv ? conv.serverMaxSeq : existing?.previewSeq ?? 0;
        await this.conversations.put({
          ...existing, ...conv,
          localSeq: Math.max(existing?.localSeq ?? 0, conv.localSeq, floor),
          serverMaxSeq, minVisibleSeq: floor, readSeq,
          unreadCount: Math.max(0, serverMaxSeq - readSeq),
          previewSeq,
          lastMessagePreview: previewSeq > floor ? preview?.lastMessagePreview ?? '' : '',
          peerReadSeq: Math.max(existing?.peerReadSeq ?? 0, conv.peerReadSeq ?? 0),
          title: conv.title || existing?.title || '',
          avatarUrl: conv.avatarUrl || existing?.avatarUrl,
        });
        if (floor > (existing?.localSeq ?? 0)) {
          await this.advanceTimeline(conv.conversationId, serverMaxSeq, readSeq);
        }
      }
    });
  }

  async getAllConversations(): Promise<StoredConversation[]> {
    return this.conversations.toArray();
  }

  async updateConversationReadSeq(
    conversationId: string,
    readSeq: number,
    unreadCount: number,
  ): Promise<void> {
    await this.transaction('rw', this.conversations, this.messages, async () => {
      const existing = await this.conversations.get(conversationId);
      if (!existing) {
        await this.advanceTimeline(conversationId, readSeq + unreadCount, readSeq);
        return;
      }
      if (readSeq < existing.readSeq) {
        return;
      }
      await this.conversations.update(conversationId, {
        readSeq,
        unreadCount: Math.max(0, unreadCount, existing.serverMaxSeq - readSeq),
        updatedAtMs: Date.now(),
      });
    });
  }

  async updateConversationPeerReadSeq(conversationId: string, peerReadSeq: number): Promise<void> {
    await this.transaction('rw', this.conversations, async () => {
      const existing = await this.conversations.get(conversationId);
      if (!existing) {
        return;
      }
      await this.conversations.update(conversationId, {
        peerReadSeq: Math.max(existing.peerReadSeq ?? 0, peerReadSeq),
        updatedAtMs: Date.now(),
      });
    });
  }

  async markMessageRecalled(
    conversationId: string,
    msgId: string,
    seq: number,
    operatorId: string,
    recalledAtMs: number,
  ): Promise<StoredMessage | null> {
    return this.transaction('rw', this.messages, this.conversations, async () => {
      let target: StoredMessage | undefined;
      if (msgId && msgId !== '0') {
        target = await this.messages.where('msgId').equals(msgId).first();
      }
      if (!target && seq > 0) {
        target = await this.messages
          .where('[conversationId+seq]')
          .equals([conversationId, seq])
          .first();
      }

      let updated: StoredMessage | null = null;
      if (target) {
        updated = {
          ...target,
          status: 'recalled',
          recalledBy: operatorId || target.recalledBy,
          recalledAtMs: recalledAtMs || Date.now(),
        };
        await this.messages.put(updated);
      }

      const conv = await this.conversations.get(conversationId);
      if (conv && seq > 0 && seq >= Math.max(conv.serverMaxSeq, conv.localSeq)) {
        await this.conversations.update(conversationId, {
          lastMessagePreview: '[消息已撤回]',
          previewSeq: seq,
          updatedAtMs: Date.now(),
        });
      }

      return updated;
    });
  }

  async updateConversationSettings(
    conversationId: string,
    patch: { isPinned?: boolean; isMuted?: boolean; draft?: string },
  ): Promise<void> {
    await this.transaction('rw', this.conversations, async () => {
      const existing = await this.conversations.get(conversationId);
      if (!existing) {
        return;
      }
      const next: Partial<StoredConversation> = {
        updatedAtMs: Date.now(),
      };
      if (patch.isPinned !== undefined) {
        next.isPinned = patch.isPinned;
      }
      if (patch.isMuted !== undefined) {
        next.isMuted = patch.isMuted;
      }
      if (patch.draft !== undefined) {
        next.draft = patch.draft;
      }
      await this.conversations.update(conversationId, next);
    });
  }

  async unconfirmedIds(conversationId: string): Promise<Set<string>> {
    const pending = await this.messages.where('[conversationId+seq]').equals([conversationId, 0]).toArray();
    return new Set(pending.map((row) => row.clientMsgId));
  }

  async clearConversationMessages(
    conversationId: string, minVisibleSeq: number, pendingIds: ReadonlySet<string>,
  ): Promise<void> {
    await this.transaction('rw', this.messages, this.conversations, this.pendingOutbox, async () => {
      await this.pendingOutbox.bulkDelete([...pendingIds]);
      const existing = await this.conversations.get(conversationId);
      const floor = Math.max(existing?.minVisibleSeq ?? 0, minVisibleSeq);
      // Pending sends created during the HTTP request belong to the new history.
      await this.messages.where('[conversationId+seq]').equals([conversationId, 0])
        .filter((row) => pendingIds.has(row.clientMsgId)).delete();
      if (floor > 0) {
        await this.messages.where('[conversationId+seq]')
          .between([conversationId, 1], [conversationId, floor], true, true).delete();
      }
      if (!existing && floor) await this.advanceTimeline(conversationId, floor, floor);
      await this.conversations.update(conversationId, {
        minVisibleSeq: floor,
        lastMessagePreview: existing && (existing.previewSeq ?? 0) > floor ? existing.lastMessagePreview : '',
        updatedAtMs: Date.now(),
      });
      if (existing) await this.advanceTimeline(conversationId, Math.max(existing.serverMaxSeq, floor), floor);
    });
  }

  async getMessagesByConversation(conversationId: string, limit = 50): Promise<StoredMessage[]> {
    const conv = await this.conversations.get(conversationId);
    const minVisibleSeq = conv?.minVisibleSeq ?? 0;
    const minSeq = Math.max(1, minVisibleSeq + 1);
    const committed = await this.messages
      .where('[conversationId+seq]')
      .between([conversationId, minSeq], [conversationId, Dexie.maxKey])
      .reverse()
      .limit(limit)
      .toArray();
    const pending = await this.messages
      .where('[conversationId+seq]')
      .equals([conversationId, 0])
      .toArray();
    pending.sort((a, b) => a.createdAtMs - b.createdAtMs);
    return [...committed.reverse(), ...pending];
  }

  async queueOutgoing(message: StoredMessage, item: PendingOutboxItem): Promise<boolean> {
    return this.transaction('rw', this.messages, this.pendingOutbox, this.conversations, async () => {
      const current = await this.messages.get(message.localKey);
      if (current && (current.status !== 'failed' || current.seq > 0)) return false;
      await this.messages.put(message);
      await this.pendingOutbox.put(item);
      // A first message sent offline must leave a selectable conversation after reload.
      if (!(await this.conversations.get(item.conversationId))) {
        await this.conversations.put({
          conversationId: item.conversationId, convType: item.convType, targetId: item.targetId,
          title: '', fanoutMode: 'write', localSeq: 0, serverMaxSeq: 0, readSeq: 0,
          unreadCount: 0, isPinned: false, isMuted: false, lastMessagePreview: '',
          lastMessageAtMs: item.createdAtMs, updatedAtMs: item.createdAtMs,
        });
      }
      return true;
    });
  }

  async transitionOutgoing(
    previous: PendingOutboxItem,
    next: PendingOutboxItem | string,
  ): Promise<boolean> {
    return this.transaction('rw', this.messages, this.pendingOutbox, async () => {
      const id = previous.clientMsgId;
      const current = await this.pendingOutbox.get(id);
      if (!current || current.requestId !== previous.requestId ||
          current.retryCount !== previous.retryCount || current.createdAtMs !== previous.createdAtMs) {
        return false;
      }
      if (typeof next !== 'string') {
        if (current.terminalError) return false;
        await this.pendingOutbox.put(next);
      } else {
        const row = await this.messages.get(id);
        if (row?.status === 'sending' && !row.seq) {
          await this.messages.update(id, {
            status: 'failed',
            payloadJson: JSON.stringify({ ...JSON.parse(row.payloadJson), errorReason: next }),
          });
        }
        await this.pendingOutbox.delete(id);
      }
      return true;
    });
  }

  // Keep the rejection across reloads even if the subsequent bubble update aborts.
  async recordRejection(item: PendingOutboxItem, reason: string): Promise<void> {
    await this.pendingOutbox.where('clientMsgId').equals(item.clientMsgId)
      .filter((current) => current.requestId === item.requestId)
      .modify({ terminalError: reason });
  }

  async acknowledgeOutgoing(
    clientMsgId: string, conversationId: string, msgId: string, seq: number, createdAtMs: number,
  ): Promise<'ignored' | 'hidden' | 'accepted'> {
    return this.transaction('rw', this.messages, this.pendingOutbox, this.conversations, async () => {
      const row = await this.messages.get(clientMsgId);
      if (!row || row.conversationId !== conversationId || row.senderId !== this.userId) return 'ignored';
      await this.pendingOutbox.delete(clientMsgId);
      if (row.seq > 0 || row.status === 'recalled') return 'ignored';
      const conv = await this.conversations.get(conversationId);
      if (seq <= (conv?.minVisibleSeq ?? 0)) {
        await this.messages.delete(clientMsgId);
        return 'hidden';
      }
      await this.messages.update(clientMsgId, { msgId, seq, status: 'sent', createdAtMs });
      await this.advanceTimeline(conversationId, seq, seq);
      return 'accepted';
    });
  }

  async restoreOutgoing(): Promise<PendingOutboxItem[]> {
    return this.transaction('rw', this.pendingOutbox, this.messages, async () => {
      const items = await this.pendingOutbox.orderBy('createdAtMs').toArray();
      const result: PendingOutboxItem[] = [];
      for (const item of items) {
        const row = await this.messages.get(item.clientMsgId);
        if (item.terminalError) {
          await this.transitionOutgoing(item, item.terminalError);
        } else if (row?.status === 'sending' && !row.seq && row.senderId === this.userId &&
            row.conversationId === item.conversationId && item.request?.length) {
          result.push(item);
        } else {
          // Old clients never persisted the full request. Keep the bubble for explicit retry.
          if (row?.status === 'sending' && !row.seq) await this.messages.update(row.localKey, { status: 'failed' });
          await this.pendingOutbox.delete(item.clientMsgId);
        }
      }
      return result;
    });
  }
}

function normalizeStoredMessage(message: StoredMessage, userId: string): StoredMessage {
  const fallbackKey =
    message.seq > 0
      ? `srv:${message.conversationId}:${message.seq}`
      : message.localKey || `tmp:${message.conversationId}:${Date.now()}`;
  const clientMsgId = message.clientMsgId?.trim() || fallbackKey;
  const localKey = message.senderId === userId ? clientMsgId : `peer:${message.senderId}:${clientMsgId}`;
  return {
    ...message,
    localKey,
    clientMsgId,
  };
}

export function createIMDatabase(userId: string, deviceId: string): IMDatabase {
  return new IMDatabase(userId, deviceId);
}
