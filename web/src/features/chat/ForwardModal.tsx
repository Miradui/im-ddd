import { useMemo, useState } from 'react';
import { Check, Forward, Layers, Loader2, Search, Users, X } from 'lucide-react';
import type { ChatMessage } from '@/core/im-client';
import { forwardExistingMessage, sendChatTextMessage } from '@/core/runtime';
import {
  buildForwardBundleExt,
  extractMessagePreview,
  type ForwardBundleMeta,
} from '@/features/chat/message-meta';
import { formatMessageTime, getAvatarGradient, getAvatarInitial } from '@/features/shared/ui-utils';
import { useConversationStore } from '@/stores/conversationStore';
import { useSocialStore } from '@/stores/socialStore';

export interface ForwardModalProps {
  open: boolean;
  mode: 'single' | 'merged';
  sourceTitle: string;
  messages: readonly ChatMessage[];
  resolveSenderName: (msg: ChatMessage) => string;
  onClose: () => void;
  onForwarded: (summary: string) => void;
}

export function ForwardModal({
  open,
  mode,
  sourceTitle,
  messages,
  resolveSenderName,
  onClose,
  onForwarded,
}: ForwardModalProps) {
  const conversations = useConversationStore((s) => s.conversations);
  const orderedIds = useConversationStore((s) => s.orderedIds);
  const groupsById = useSocialStore((s) => s.groupsById);

  const [query, setQuery] = useState('');
  const [selectedConvIds, setSelectedConvIds] = useState<string[]>([]);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const targets = useMemo(() => {
    const q = query.trim().toLowerCase();
    return orderedIds
      .map((id) => conversations[id])
      .filter((c): c is NonNullable<typeof c> => Boolean(c && c.peerId))
      .filter((c) => {
        if (!q) return true;
        const name =
          c.convType === 'group' ? (groupsById[c.peerId]?.name || c.title) : (c.title || c.username);
        return name.toLowerCase().includes(q) || c.conversationId.toLowerCase().includes(q);
      });
  }, [orderedIds, conversations, groupsById, query]);

  if (!open) return null;

  const toggleTarget = (convId: string) => {
    setSelectedConvIds((prev) =>
      prev.includes(convId) ? prev.filter((id) => id !== convId) : [...prev, convId],
    );
  };

  const handleConfirm = async () => {
    if (selectedConvIds.length === 0 || messages.length === 0 || submitting) return;
    setSubmitting(true);
    setError(null);
    try {
      const sortedMsgs = [...messages].sort((a, b) => (a.seq || a.createdAtMs) - (b.seq || b.createdAtMs));
      const validMsgs = sortedMsgs.filter((m) => m.status !== 'recalled');
      if (validMsgs.length === 0) {
        setError('所选消息均已撤回，无法转发');
        setSubmitting(false);
        return;
      }

      for (const convId of selectedConvIds) {
        const target = conversations[convId];
        if (!target || !target.peerId) continue;
        if (mode === 'merged') {
          const entries = validMsgs.map((m) => ({
            senderName: resolveSenderName(m),
            text: extractMessagePreview(m),
            msgType: m.msgType,
            createdAtMs: m.createdAtMs,
          }));
          const { summaryText, ext } = buildForwardBundleExt(
            `${sourceTitle} 的聊天记录`,
            entries,
          );
          await sendChatTextMessage(target.conversationId, target.convType, target.peerId, summaryText, {
            ext,
          });
        } else {
          for (const msg of validMsgs) {
            await forwardExistingMessage(target.conversationId, target.convType, target.peerId, msg);
          }
        }
      }

      onForwarded(
        mode === 'merged'
          ? `已合并转发 ${validMsgs.length} 条消息至 ${selectedConvIds.length} 个会话`
          : `已逐条转发 ${validMsgs.length} 条消息至 ${selectedConvIds.length} 个会话`,
      );
      setSelectedConvIds([]);
      setQuery('');
      onClose();
    } catch (err) {
      setError(err instanceof Error ? err.message : '转发消息失败');
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-slate-950/55 p-4 backdrop-blur-xs"
      role="dialog"
      aria-modal="true"
      aria-label="转发消息"
    >
      <div className="flex max-h-[82vh] w-full max-w-md flex-col overflow-hidden rounded-2xl border border-slate-200 bg-white shadow-2xl dark:border-slate-800 dark:bg-slate-900">
        <div className="flex items-center justify-between border-b border-slate-200 px-4 py-3 dark:border-slate-800">
          <div className="flex items-center gap-2">
            {mode === 'merged' ? (
              <Layers className="h-4 w-4 text-indigo-500" />
            ) : (
              <Forward className="h-4 w-4 text-indigo-500" />
            )}
            <div>
              <h3 className="text-sm font-semibold">
                {mode === 'merged' ? '合并转发' : '逐条转发'}（{messages.length} 条）
              </h3>
              <p className="text-[11px] text-slate-500 dark:text-slate-400">
                选择一个或多个目标会话
              </p>
            </div>
          </div>
          <button
            type="button"
            onClick={onClose}
            className="rounded-lg p-1.5 text-slate-400 hover:bg-slate-100 hover:text-slate-600 dark:hover:bg-slate-800"
          >
            <X className="h-4 w-4" />
          </button>
        </div>

        <div className="border-b border-slate-200/80 px-4 py-2.5 dark:border-slate-800/80">
          <div className="relative">
            <Search className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-slate-400" />
            <input
              type="text"
              value={query}
              onChange={(e) => setQuery(e.target.value)}
              placeholder="筛选目标会话..."
              className="w-full rounded-xl border border-slate-200 bg-slate-50 py-1.5 pr-3 pl-8 text-xs outline-none focus:border-indigo-500 dark:border-slate-700 dark:bg-slate-950"
            />
          </div>
        </div>

        <div className="flex-1 overflow-y-auto p-2">
          {targets.length === 0 ? (
            <p className="py-8 text-center text-xs text-slate-400">暂无可转发的会话</p>
          ) : (
            <ul className="space-y-1">
              {targets.map((conv) => {
                const isGroup = conv.convType === 'group';
                const name = isGroup
                  ? groupsById[conv.peerId]?.name || conv.title
                  : conv.title || conv.username || `用户 ${conv.peerId}`;
                const checked = selectedConvIds.includes(conv.conversationId);
                return (
                  <li key={conv.conversationId}>
                    <button
                      type="button"
                      onClick={() => toggleTarget(conv.conversationId)}
                      className={`flex w-full items-center gap-2.5 rounded-xl px-3 py-2 text-left text-xs transition ${
                        checked
                          ? 'bg-indigo-50 text-indigo-700 ring-1 ring-indigo-300 dark:bg-indigo-950/60 dark:text-indigo-200 dark:ring-indigo-700'
                          : 'hover:bg-slate-100 dark:hover:bg-slate-800/70'
                      }`}
                    >
                      <div
                        className={`flex h-8 w-8 shrink-0 items-center justify-center rounded-xl bg-gradient-to-br text-xs font-bold text-white ${getAvatarGradient(conv.peerId)}`}
                      >
                        {isGroup ? <Users className="h-4 w-4" /> : getAvatarInitial(name)}
                      </div>
                      <div className="min-w-0 flex-1">
                        <p className="truncate font-medium">{name}</p>
                        <p className="truncate font-mono text-[10px] text-slate-400">
                          {conv.conversationId}
                        </p>
                      </div>
                      <span
                        className={`flex h-5 w-5 items-center justify-center rounded-full border ${
                          checked
                            ? 'border-indigo-600 bg-indigo-600 text-white'
                            : 'border-slate-300 dark:border-slate-600'
                        }`}
                      >
                        {checked && <Check className="h-3 w-3" />}
                      </span>
                    </button>
                  </li>
                );
              })}
            </ul>
          )}
        </div>

        {error && (
          <div className="border-t border-rose-200 bg-rose-50 px-4 py-2 text-xs text-rose-600 dark:border-rose-900/50 dark:bg-rose-950/40 dark:text-rose-300">
            {error}
          </div>
        )}

        <div className="flex items-center justify-end gap-2 border-t border-slate-200 px-4 py-3 dark:border-slate-800">
          <button
            type="button"
            onClick={onClose}
            className="rounded-xl border border-slate-200 px-3 py-1.5 text-xs font-medium text-slate-600 hover:bg-slate-50 dark:border-slate-700 dark:text-slate-300 dark:hover:bg-slate-800"
          >
            取消
          </button>
          <button
            type="button"
            disabled={selectedConvIds.length === 0 || submitting}
            onClick={() => void handleConfirm()}
            className="inline-flex items-center gap-1.5 rounded-xl bg-indigo-600 px-3.5 py-1.5 text-xs font-semibold text-white hover:bg-indigo-500 disabled:opacity-50"
          >
            {submitting && <Loader2 className="h-3.5 w-3.5 animate-spin" />}
            确认发送 ({selectedConvIds.length})
          </button>
        </div>
      </div>
    </div>
  );
}

export function ForwardDetailModal({
  bundle,
  onClose,
}: {
  bundle: ForwardBundleMeta | null;
  onClose: () => void;
}) {
  if (!bundle) return null;
  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-slate-950/60 p-4 backdrop-blur-xs"
      role="dialog"
      aria-modal="true"
      aria-label={bundle.title}
      onClick={onClose}
    >
      <div
        className="flex max-h-[80vh] w-full max-w-lg flex-col overflow-hidden rounded-2xl border border-slate-200 bg-white shadow-2xl dark:border-slate-800 dark:bg-slate-900"
        onClick={(e) => e.stopPropagation()}
      >
        <div className="flex items-center justify-between border-b border-slate-200 px-4 py-3 dark:border-slate-800">
          <div className="flex items-center gap-2">
            <Layers className="h-4 w-4 text-indigo-500" />
            <div>
              <h3 className="text-sm font-semibold">{bundle.title}</h3>
              <p className="text-[11px] text-slate-500 dark:text-slate-400">
                合并转发 · 共 {bundle.totalCount} 条记录
              </p>
            </div>
          </div>
          <button
            type="button"
            onClick={onClose}
            className="rounded-lg p-1.5 text-slate-400 hover:bg-slate-100 dark:hover:bg-slate-800"
          >
            <X className="h-4 w-4" />
          </button>
        </div>
        <div className="flex-1 space-y-2.5 overflow-y-auto p-4">
          {bundle.items.map((item, idx) => (
            <div
              key={`${idx}-${item.createdAtMs}`}
              className="rounded-xl border border-slate-200/80 bg-slate-50/70 px-3 py-2 text-xs dark:border-slate-800 dark:bg-slate-950/60"
            >
              <div className="mb-1 flex items-center justify-between text-[11px]">
                <span className="font-semibold text-slate-700 dark:text-slate-200">
                  {item.senderName || '成员'}
                </span>
                {item.createdAtMs > 0 && (
                  <span className="font-mono text-slate-400">
                    {formatMessageTime(item.createdAtMs)}
                  </span>
                )}
              </div>
              <p className="whitespace-pre-wrap break-words text-slate-600 dark:text-slate-300">
                {item.text}
              </p>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}
