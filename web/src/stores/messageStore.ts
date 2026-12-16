import { create } from 'zustand';
import type { ChatMessage, MessageAckEvent, MessageRecalledEvent } from '@/core/im-client';
import { redactMessage, sanitizeMessage } from '@/core/sync/recall';

/**
 * 合并并按严格 seq 升序排序会话消息：
 * - 已落盘/服务端确认的消息（seq > 0）按 seq 升序排列；
 * - 本地乐观发送中/失败的消息（seq === 0）排在末尾并按 createdAtMs 升序排列；
 * - 按 clientMsgId（优先）和 seq（>0）双重幂等去重，防止重发/补拉产生重复气泡。
 */
export function mergeAndSortMessages(
  existing: readonly ChatMessage[],
  incoming: readonly ChatMessage[],
): ChatMessage[] {
  const byClientId = new Map<string, ChatMessage>();
  const seqToClientId = new Map<number, string>();

  const insert = (msg: ChatMessage) => {
    const existingKeyBySeq = msg.seq > 0 ? seqToClientId.get(msg.seq) : undefined;
    const key = existingKeyBySeq ?? `${msg.senderId}:${msg.clientMsgId || msg.localKey}`;

    const prev = byClientId.get(key);
    if (prev && prev.seq > 0 && msg.seq === 0) return;
    if (!prev) {
      byClientId.set(key, sanitizeMessage(msg));
      if (msg.seq > 0) {
        seqToClientId.set(msg.seq, key);
      }
      return;
    }

    // 保留更完整/更权威的信息（已确认 seq > 0 优先于 sending/failed）
    const isRecalled = msg.status === 'recalled' || prev.status === 'recalled';
    const nextSeq = Math.max(prev.seq, msg.seq);
    const merged: ChatMessage = {
      ...prev,
      ...msg,
      msgId: msg.msgId || prev.msgId,
      seq: nextSeq,
      text: msg.text || prev.text,
      image: msg.image ?? prev.image,
      file: msg.file ?? prev.file,
      voice: msg.voice ?? prev.voice,
      ext: msg.ext ?? prev.ext,
      mentionAll: msg.mentionAll || prev.mentionAll,
      status: isRecalled ? 'recalled' : nextSeq > 0 ? 'sent' : msg.status,
      recalledBy: isRecalled ? (msg.recalledBy ?? prev.recalledBy) : undefined,
      recalledAtMs: isRecalled ? (msg.recalledAtMs ?? prev.recalledAtMs) : undefined,
      errorReason:
        nextSeq > 0
          ? undefined
          : (msg.errorReason ?? msg.errorMessage ?? prev.errorReason ?? prev.errorMessage),
      errorMessage:
        nextSeq > 0
          ? undefined
          : (msg.errorReason ?? msg.errorMessage ?? prev.errorReason ?? prev.errorMessage),
    };

    byClientId.set(key, sanitizeMessage(merged));
    if (merged.seq > 0) {
      seqToClientId.set(merged.seq, key);
    }
  };

  for (const m of existing) {
    insert(m);
  }
  for (const m of incoming) {
    insert(m);
  }

  return Array.from(byClientId.values()).sort((a, b) => {
    const aCommitted = a.seq > 0;
    const bCommitted = b.seq > 0;
    if (aCommitted && bCommitted) {
      return a.seq - b.seq;
    }
    if (aCommitted !== bCommitted) {
      return aCommitted ? -1 : 1;
    }
    return a.createdAtMs - b.createdAtMs;
  });
}

export interface MessageState {
  byConversation: Record<string, ChatMessage[]>;
  loadingByConversation: Record<string, boolean>;
  highlightedMsgId: string | null;

  upsertMessage: (message: ChatMessage) => void;
  upsertMessages: (conversationId: string, messages: readonly ChatMessage[]) => void;
  markMessageAck: (ack: MessageAckEvent) => void;
  markMessageFailed: (conversationId: string, clientMsgId: string, reason: string) => void;
  markMessageRecalled: (event: MessageRecalledEvent) => void;
  clearConversation: (conversationId: string, minVisibleSeq: number, pendingIds: ReadonlySet<string>) => void;
  evictConversation: (conversationId: string) => void;
  hideHistoryThrough: (conversationId: string, floor: number) => void;
  setHighlightedMsgId: (msgId: string | null) => void;
  setLoading: (conversationId: string, loading: boolean) => void;
  reset: () => void;
}

export const useMessageStore = create<MessageState>((set) => ({
  byConversation: {},
  loadingByConversation: {},
  highlightedMsgId: null,

  upsertMessage: (message) =>
    set((state) => {
      const current = state.byConversation[message.conversationId] ?? [];
      return {
        byConversation: {
          ...state.byConversation,
          [message.conversationId]: mergeAndSortMessages(current, [message]),
        },
      };
    }),

  upsertMessages: (conversationId, messages) => {
    if (messages.length === 0) {
      return;
    }
    set((state) => {
      const current = state.byConversation[conversationId] ?? [];
      return {
        byConversation: {
          ...state.byConversation,
          [conversationId]: mergeAndSortMessages(current, messages),
        },
      };
    });
  },

  markMessageAck: (ack) =>
    set((state) => {
      const current = state.byConversation[ack.conversationId] ?? [];
      const idx = current.findIndex((m) => m.clientMsgId === ack.clientMsgId && m.seq === 0);
      if (idx === -1 || current[idx].seq > 0) {
        return state;
      }
      if (ack.hidden) {
        return { byConversation: { ...state.byConversation, [ack.conversationId]: current.filter((_, i) => i !== idx) } };
      }
      const updated: ChatMessage = {
        ...current[idx],
        msgId: ack.msgId,
        seq: ack.seq,
        status: 'sent',
        createdAtMs: ack.serverTsMs,
        errorReason: undefined,
        errorMessage: undefined,
      };
      const copy = [...current];
      copy[idx] = ack.recall ? redactMessage(updated, ack.recall) : updated;
      return {
        byConversation: {
          ...state.byConversation,
          [ack.conversationId]: mergeAndSortMessages([], copy),
        },
      };
    }),

  markMessageFailed: (conversationId, clientMsgId, reason) =>
    set((state) => {
      const current = state.byConversation[conversationId] ?? [];
      const idx = current.findIndex((m) => m.clientMsgId === clientMsgId && m.seq === 0);
      if (idx === -1) {
        return state;
      }
      const target = current[idx];
      if (target.seq > 0) {
        return state;
      }
      const copy = [...current];
      copy[idx] = {
        ...target,
        status: 'failed',
        errorReason: reason,
        errorMessage: reason,
      };
      return {
        byConversation: {
          ...state.byConversation,
          [conversationId]: copy,
        },
      };
    }),

  markMessageRecalled: (event) =>
    set((state) => {
      const current = state.byConversation[event.conversationId];
      if (!current || current.length === 0) {
        return state;
      }
      const idx = current.findIndex(
        (m) =>
          (event.msgId && event.msgId !== '0' && m.msgId === event.msgId) ||
          (event.seq > 0 && m.seq === event.seq),
      );
      if (idx === -1) {
        return state;
      }
      const copy = current.with(idx, redactMessage(current[idx], event));
      return {
        byConversation: {
          ...state.byConversation,
          [event.conversationId]: copy,
        },
      };
    }),

  evictConversation: (conversationId) =>
    set((state) => {
      if (!(conversationId in state.byConversation)) return state;
      const next = { ...state.byConversation };
      delete next[conversationId];
      return { byConversation: next };
    }),

  hideHistoryThrough: (conversationId, floor) => set((state) => {
    const current = state.byConversation[conversationId];
    if (!current?.some((msg) => msg.seq > 0 && msg.seq <= floor)) return state;
    return {
      byConversation: {
        ...state.byConversation,
        [conversationId]: current.filter((msg) => !msg.seq || msg.seq > floor),
      },
    };
  }),

  clearConversation: (conversationId, minVisibleSeq, pendingIds) =>
    set((state) => {
      const current = state.byConversation[conversationId] ?? [];
      const remaining = current.filter((m) => m.seq > 0 ? m.seq > minVisibleSeq : !pendingIds.has(m.clientMsgId));
      return {
        byConversation: {
          ...state.byConversation,
          [conversationId]: remaining,
        },
      };
    }),

  setHighlightedMsgId: (msgId) => set({ highlightedMsgId: msgId }),

  setLoading: (conversationId, loading) =>
    set((state) => ({
      loadingByConversation: {
        ...state.loadingByConversation,
        [conversationId]: loading,
      },
    })),

  reset: () =>
    set({
      byConversation: {},
      loadingByConversation: {},
      highlightedMsgId: null,
    }),
}));
