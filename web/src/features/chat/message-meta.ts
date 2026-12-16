import type { ChatMessage } from '@/core/im-client';
import type { ReplyTarget } from '@/stores/experienceStore';

export const EXT_KEY_REPLY_TO = 'reply_to';
export const EXT_KEY_FORWARD_BUNDLE = 'forward_bundle';

export interface ForwardedEntry {
  senderName: string;
  text: string;
  msgType: string;
  createdAtMs: number;
}

export interface ForwardBundleMeta {
  title: string;
  totalCount: number;
  items: ForwardedEntry[];
}

export const QUICK_REACTION_EMOJIS = ['👍', '❤️', '😂', '🎉', '👀', '🔥'] as const;

export function buildReplyExt(target: ReplyTarget): Record<string, string> {
  return {
    [EXT_KEY_REPLY_TO]: JSON.stringify({
      msgId: target.msgId,
      seq: target.seq,
      senderId: target.senderId,
      senderName: target.senderName.slice(0, 48),
      msgType: target.msgType,
      preview: target.preview.slice(0, 140),
    }),
  };
}

export function parseReplyExt(ext?: Readonly<Record<string, string>>): ReplyTarget | null {
  const raw = ext?.[EXT_KEY_REPLY_TO];
  if (!raw) return null;
  try {
    const parsed = JSON.parse(raw) as Partial<ReplyTarget>;
    if (!parsed || (!parsed.msgId && !parsed.seq)) return null;
    return {
      msgId: String(parsed.msgId ?? ''),
      seq: Number(parsed.seq ?? 0),
      senderId: String(parsed.senderId ?? ''),
      senderName: String(parsed.senderName ?? ''),
      msgType: String(parsed.msgType ?? 'text'),
      preview: String(parsed.preview ?? ''),
    };
  } catch {
    return null;
  }
}

export function buildForwardBundleExt(title: string, entries: readonly ForwardedEntry[]): {
  summaryText: string;
  ext: Record<string, string>;
} {
  const capped = entries.slice(0, 20).map((e) => ({
    senderName: e.senderName.slice(0, 40),
    text: e.text.slice(0, 180),
    msgType: e.msgType,
    createdAtMs: e.createdAtMs,
  }));
  const bundle: ForwardBundleMeta = {
    title: title.slice(0, 64),
    totalCount: entries.length,
    items: capped,
  };
  const previewLines = capped
    .slice(0, 3)
    .map((e) => `${e.senderName}: ${e.text}`)
    .join('\n');
  return {
    summaryText: `[聊天记录] ${bundle.title} (${bundle.totalCount}条)\n${previewLines}`,
    ext: {
      [EXT_KEY_FORWARD_BUNDLE]: JSON.stringify(bundle),
    },
  };
}

export function parseForwardBundleExt(
  ext?: Readonly<Record<string, string>>,
): ForwardBundleMeta | null {
  const raw = ext?.[EXT_KEY_FORWARD_BUNDLE];
  if (!raw) return null;
  try {
    const parsed = JSON.parse(raw) as Partial<ForwardBundleMeta>;
    if (!parsed || !Array.isArray(parsed.items)) return null;
    return {
      title: String(parsed.title ?? '聊天记录'),
      totalCount: Number(parsed.totalCount ?? parsed.items.length),
      items: parsed.items.map((item) => ({
        senderName: String(item.senderName ?? ''),
        text: String(item.text ?? ''),
        msgType: String(item.msgType ?? 'text'),
        createdAtMs: Number(item.createdAtMs ?? 0),
      })),
    };
  } catch {
    return null;
  }
}

export type QuotedOriginalStatus = 'visible' | 'recalled' | 'cleared' | 'unloaded';

export function resolveQuotedOriginalStatus(params: {
  reply: ReplyTarget;
  messages: readonly ChatMessage[];
  minVisibleSeq: number;
  isRecalled: (seq: number) => boolean;
}): { status: QuotedOriginalStatus; target?: ChatMessage } {
  const { reply, messages, minVisibleSeq, isRecalled } = params;
  if (reply.seq > 0 && isRecalled(reply.seq)) {
    return { status: 'recalled' };
  }
  const found = messages.find(
    (m) => (reply.msgId && m.msgId === reply.msgId) || (reply.seq > 0 && m.seq === reply.seq),
  );
  if (found) {
    if (found.status === 'recalled') {
      return { status: 'recalled', target: found };
    }
    return { status: 'visible', target: found };
  }
  if (reply.seq > 0 && minVisibleSeq > 0 && reply.seq <= minVisibleSeq) {
    return { status: 'cleared' };
  }
  return { status: 'unloaded' };
}

export function extractMessagePreview(msg: ChatMessage): string {
  if (msg.status === 'recalled') return '[消息已撤回]';
  if (msg.msgType === 'image') return '[图片]';
  if (msg.msgType === 'file') return `[文件] ${msg.file?.fileName ?? ''}`.trim();
  if (msg.msgType === 'voice') return '[语音]';
  const bundle = parseForwardBundleExt(msg.ext);
  if (bundle) return `[聊天记录] ${bundle.title}`;
  return msg.text || '';
}

export function collectAtMeMessages(
  messages: readonly ChatMessage[],
  selfUserId: string,
): ChatMessage[] {
  if (!selfUserId) return [];
  return messages.filter(
    (m) =>
      m.status === 'sent' &&
      m.senderId !== selfUserId &&
      (m.mentionAll === true || Boolean(m.mentionedUserIds?.includes(selfUserId))),
  );
}
