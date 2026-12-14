import type { ChatMessage, MessageRecalledEvent } from '@/core/im-client';

export const RECALLED_PREVIEW = '[消息已撤回]';

export function recallOf(message: ChatMessage): MessageRecalledEvent {
  return {
    conversationId: message.conversationId, msgId: message.msgId, seq: message.seq,
    operatorId: message.recalledBy ?? '', recalledAtMs: message.recalledAtMs ?? 0,
  };
}

// Keep only timeline and attribution fields. A stale DTO may still contain media or mentions.
export function redactMessage(message: ChatMessage, recall = recallOf(message)): ChatMessage {
  const { localKey, msgId, conversationId, convType, seq, senderId, clientMsgId, msgType, createdAtMs } = message;
  return {
    localKey, msgId, conversationId, convType, seq, senderId, clientMsgId, msgType, createdAtMs,
    status: 'recalled', text: '', recalledBy: recall.operatorId || undefined,
    recalledAtMs: recall.recalledAtMs || undefined,
  };
}

export function sanitizeMessage(message: ChatMessage): ChatMessage {
  return message.status === 'recalled' ? redactMessage(message) : message;
}
