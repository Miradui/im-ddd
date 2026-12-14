import { useEffect, useRef, useState } from 'react';
import {
  AlertCircle,
  ArrowRight,
  CornerDownLeft,
  FileText,
  Image as ImageIcon,
  Loader2,
  MessageSquare,
  Search,
  Users,
  X,
} from 'lucide-react';
import type { SearchMessageHitDTO } from '@/core/api/http-client';
import { getIMClient, isVisibleSearchHit, jumpToSearchHit, searchHistoryMessages } from '@/core/runtime';
import {
  formatConversationTime,
  getAvatarGradient,
  getAvatarInitial,
} from '@/features/shared/ui-utils';
import { useAuthStore } from '@/stores/authStore';
import { useConversationStore } from '@/stores/conversationStore';
import { useSocialStore } from '@/stores/socialStore';

export interface HighlightSegment {
  readonly text: string;
  readonly highlighted: boolean;
}

/**
 * 安全解析后端搜索返回的 `<mark>...</mark>` 高亮片段（防 XSS）：
 * - 仅识别无属性的字面 `<mark>` 与 `</mark>` 标签；
 * - 其余任何 HTML（如 `<script>`、`<img onerror=...>`）均作为普通文本由 React 自动转义；
 * - 严禁使用 `dangerouslySetInnerHTML`。
 */
export function parseHighlightSegments(raw: string): HighlightSegment[] {
  if (!raw) {
    return [];
  }
  const segments: HighlightSegment[] = [];
  const tokenRegex = /<\/?mark>/gi;
  let lastIndex = 0;
  let inMark = false;
  let match: RegExpExecArray | null;

  while ((match = tokenRegex.exec(raw)) !== null) {
    if (match.index > lastIndex) {
      segments.push({
        text: raw.slice(lastIndex, match.index),
        highlighted: inMark,
      });
    }
    inMark = match[0].toLowerCase() === '<mark>';
    lastIndex = tokenRegex.lastIndex;
  }

  if (lastIndex < raw.length) {
    segments.push({
      text: raw.slice(lastIndex),
      highlighted: inMark,
    });
  }

  return segments;
}

type SearchScope = 'all' | 'current';

interface SearchModalProps {
  open: boolean;
  onClose: () => void;
}

export function SearchModal({ open, onClose }: SearchModalProps) {
  const selfUserId = useAuthStore((s) => s.profile?.user_id ?? '');
  const activeConversationId = useConversationStore((s) => s.activeConversationId);
  const conversations = useConversationStore((s) => s.conversations);
  const userProfiles = useConversationStore((s) => s.userProfiles);
  const groupsById = useSocialStore((s) => s.groupsById);

  const [query, setQuery] = useState('');
  const [scope, setScope] = useState<SearchScope>('all');
  const [results, setHits] = useState<SearchMessageHitDTO[]>([]);
  const hits = results.filter(isVisibleSearchHit);
  const [nextCursor, setNextCursor] = useState('');
  const [loading, setLoading] = useState(false);
  const [loadingMore, setLoadingMore] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [hasSearched, setHasSearched] = useState(false);

  const inputRef = useRef<HTMLInputElement | null>(null);
  const reqSeqRef = useRef(0);

  const activeConv = activeConversationId ? conversations[activeConversationId] : undefined;

  useEffect(() => getIMClient().on('messageRecalled', () => {
    setHits((previous) => previous.filter(isVisibleSearchHit));
  }), [selfUserId]);

  useEffect(() => {
    if (!open) {
      return;
    }
    // 若当前没有选中会话，自动切回全部会话
    if (!activeConversationId && scope === 'current') {
      setScope('all');
    }
    const timer = setTimeout(() => {
      inputRef.current?.focus();
      inputRef.current?.select();
    }, 20);
    return () => clearTimeout(timer);
  }, [open, activeConversationId, scope]);

  useEffect(() => {
    if (!open) {
      return;
    }
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        e.preventDefault();
        onClose();
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [open, onClose]);

  useEffect(() => {
    if (!open) {
      return;
    }
    const trimmed = query.trim();
    if (!trimmed) {
      reqSeqRef.current += 1;
      setHits([]);
      setNextCursor('');
      setError(null);
      setLoading(false);
      setHasSearched(false);
      return;
    }

    const reqSeq = reqSeqRef.current + 1;
    reqSeqRef.current = reqSeq;

    const timer = setTimeout(() => {
      setLoading(true);
      setError(null);
      void searchHistoryMessages({
        q: trimmed,
        conv_id: scope === 'current' && activeConversationId ? activeConversationId : undefined,
        limit: 20,
      })
        .then((res) => {
          if (reqSeqRef.current !== reqSeq) {
            return;
          }
          setHits(res.hits ?? []);
          setNextCursor(res.next_cursor ?? '');
          setHasSearched(true);
        })
        .catch((err) => {
          if (reqSeqRef.current !== reqSeq) {
            return;
          }
          setError(err instanceof Error ? err.message : '搜索历史消息失败');
          setHits([]);
          setNextCursor('');
          setHasSearched(true);
        })
        .finally(() => {
          if (reqSeqRef.current === reqSeq) {
            setLoading(false);
          }
        });
    }, 250);

    return () => clearTimeout(timer);
  }, [open, query, scope, activeConversationId]);

  const handleLoadMore = async () => {
    const trimmed = query.trim();
    if (!trimmed || !nextCursor || loadingMore) {
      return;
    }
    const reqSeq = reqSeqRef.current;
    setLoadingMore(true);
    setError(null);
    try {
      const res = await searchHistoryMessages({
        q: trimmed,
        conv_id: scope === 'current' && activeConversationId ? activeConversationId : undefined,
        limit: 20,
        cursor: nextCursor,
      });
      if (reqSeqRef.current !== reqSeq) {
        return;
      }
      setHits((prev) => [...prev, ...(res.hits ?? [])]);
      setNextCursor(res.next_cursor ?? '');
    } catch (err) {
      if (reqSeqRef.current === reqSeq) {
        setError(err instanceof Error ? err.message : '加载更多结果失败');
      }
    } finally {
      if (reqSeqRef.current === reqSeq) {
        setLoadingMore(false);
      }
    }
  };

  const handleSelectHit = async (hit: SearchMessageHitDTO) => {
    onClose();
    await jumpToSearchHit(hit);
  };

  if (!open) {
    return null;
  }

  return (
    <div
      className="fixed inset-0 z-50 flex items-start justify-center bg-slate-950/60 px-4 pt-[10vh] backdrop-blur-xs"
      onClick={onClose}
      role="dialog"
      aria-modal="true"
      aria-label="全局历史消息搜索"
    >
      <div
        className="flex max-h-[75vh] w-full max-w-2xl flex-col overflow-hidden rounded-3xl border border-slate-200/90 bg-white shadow-2xl dark:border-slate-800 dark:bg-slate-900"
        onClick={(e) => e.stopPropagation()}
      >
        {/* 搜索输入头部 */}
        <div className="flex items-center gap-3 border-b border-slate-200/80 px-5 py-3.5 dark:border-slate-800">
          <Search className="h-5 w-5 shrink-0 text-indigo-500" />
          <input
            ref={inputRef}
            type="text"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            placeholder={
              scope === 'current' && activeConv
                ? `在「${activeConv.title}」中搜索历史消息...`
                : '搜索全部会话的历史消息、文件名...'
            }
            className="min-w-0 flex-1 bg-transparent text-sm text-slate-900 outline-none placeholder:text-slate-400 dark:text-slate-100 dark:placeholder:text-slate-500"
          />
          {loading && <Loader2 className="h-4 w-4 shrink-0 animate-spin text-indigo-500" />}
          {query && (
            <button
              type="button"
              onClick={() => setQuery('')}
              className="inline-flex h-7 w-7 items-center justify-center rounded-lg text-slate-400 transition hover:bg-slate-100 hover:text-slate-700 dark:hover:bg-slate-800 dark:hover:text-slate-200"
              title="清除关键词"
            >
              <X className="h-3.5 w-3.5" />
            </button>
          )}
          <button
            type="button"
            onClick={onClose}
            className="rounded-lg border border-slate-200 px-2 py-0.5 font-mono text-[11px] text-slate-500 transition hover:bg-slate-100 dark:border-slate-700 dark:text-slate-400 dark:hover:bg-slate-800"
          >
            ESC
          </button>
        </div>

        {/* 检索范围切换栏 */}
        <div className="flex items-center justify-between gap-3 border-b border-slate-100 bg-slate-50/70 px-5 py-2 dark:border-slate-800/70 dark:bg-slate-950/60">
          <div className="inline-flex items-center gap-1 rounded-xl bg-slate-200/70 p-0.5 dark:bg-slate-800/80">
            <button
              type="button"
              onClick={() => setScope('all')}
              className={`rounded-lg px-3 py-1 text-xs font-semibold transition ${
                scope === 'all'
                  ? 'bg-white text-indigo-600 shadow-2xs dark:bg-slate-900 dark:text-indigo-300'
                  : 'text-slate-500 hover:text-slate-800 dark:text-slate-400 dark:hover:text-slate-200'
              }`}
            >
              全部会话
            </button>
            <button
              type="button"
              disabled={!activeConversationId}
              onClick={() => setScope('current')}
              className={`rounded-lg px-3 py-1 text-xs font-semibold transition disabled:cursor-not-allowed disabled:opacity-45 ${
                scope === 'current'
                  ? 'bg-white text-indigo-600 shadow-2xs dark:bg-slate-900 dark:text-indigo-300'
                  : 'text-slate-500 hover:text-slate-800 dark:text-slate-400 dark:hover:text-slate-200'
              }`}
              title={activeConv ? `仅检索「${activeConv.title}」` : '请先选中一个会话'}
            >
              当前会话{activeConv ? ` · ${activeConv.title}` : ''}
            </button>
          </div>

          <span className="text-[11px] text-slate-400 dark:text-slate-500">
            {hasSearched && !loading ? `共 ${hits.length} 条命中` : '250ms 自动防抖检索'}
          </span>
        </div>

        {/* 搜索结果列表 */}
        <div className="flex-1 overflow-y-auto p-3">
          {error && (
            <div className="mb-3 flex items-center gap-2 rounded-2xl border border-rose-200/80 bg-rose-50 px-4 py-2.5 text-xs text-rose-700 dark:border-rose-900/60 dark:bg-rose-950/40 dark:text-rose-300">
              <AlertCircle className="h-4 w-4 shrink-0" />
              <span>{error}</span>
            </div>
          )}

          {!query.trim() ? (
            <div className="flex flex-col items-center justify-center py-12 text-center">
              <div className="flex h-12 w-12 items-center justify-center rounded-2xl bg-indigo-500/10 text-indigo-500">
                <Search className="h-6 w-6" />
              </div>
              <p className="mt-3 text-sm font-semibold text-slate-700 dark:text-slate-200">
                快速检索历史聊天记录
              </p>
              <p className="mt-1 max-w-sm text-xs leading-relaxed text-slate-500 dark:text-slate-400">
                支持跨单聊/群聊全文检索与关键词高亮定位，随时按{' '}
                <kbd className="rounded bg-slate-200/80 px-1.5 py-0.5 font-mono text-[10px] dark:bg-slate-800">
                  ⌘K / Ctrl+K
                </kbd>{' '}
                唤起。
              </p>
            </div>
          ) : loading && hits.length === 0 ? (
            <div className="flex items-center justify-center gap-2 py-12 text-xs text-slate-500">
              <Loader2 className="h-4 w-4 animate-spin text-indigo-500" />
              正在检索历史消息...
            </div>
          ) : hits.length === 0 && hasSearched && !nextCursor ? (
            <div className="flex flex-col items-center justify-center py-12 text-center">
              <p className="text-sm font-medium text-slate-600 dark:text-slate-300">
                未找到包含「{query.trim()}」的消息
              </p>
              <p className="mt-1 text-xs text-slate-400">
                可尝试更换关键词或切换到「全部会话」范围
              </p>
            </div>
          ) : (
            <ul className="space-y-1.5">
              {hits.map((hit, index) => {
                const msg = hit.message;
                const conv = conversations[msg.conversation_id];
                const isGroup = msg.conv_type === 2 || msg.conversation_id.startsWith('grp:');
                const groupId = isGroup ? msg.conversation_id.replace(/^grp:/, '') : '';
                const groupMeta = groupId ? groupsById[groupId] : undefined;
                const convTitle =
                  (isGroup ? groupMeta?.name : undefined) ||
                  conv?.title ||
                  msg.conversation_id;

                const senderProfile = userProfiles[msg.sender_id];
                const senderName =
                  msg.sender_id === selfUserId
                    ? '我'
                    : senderProfile?.nickname || senderProfile?.username || `用户 ${msg.sender_id}`;

                const rawSnippet =
                  hit.highlight ||
                  msg.text ||
                  msg.payload?.text?.content ||
                  (msg.payload?.file ? `[文件] ${msg.payload.file.file_name}` : '') ||
                  (msg.payload?.image ? '[图片]' : '');
                const segments = parseHighlightSegments(rawSnippet);

                return (
                  <li key={`${msg.msg_id || msg.client_msg_id || index}-${msg.seq}`}>
                    <button
                      type="button"
                      onClick={() => void handleSelectHit(hit)}
                      className="group flex w-full items-start gap-3 rounded-2xl border border-transparent px-3.5 py-3 text-left transition hover:border-indigo-200/80 hover:bg-indigo-50/50 dark:hover:border-indigo-800/60 dark:hover:bg-indigo-950/30"
                    >
                      <div
                        className={`mt-0.5 flex h-9 w-9 shrink-0 items-center justify-center rounded-xl bg-gradient-to-br text-xs font-bold text-white shadow-2xs ${getAvatarGradient(msg.conversation_id)}`}
                      >
                        {isGroup ? (
                          <Users className="h-4 w-4" />
                        ) : (
                          getAvatarInitial(convTitle)
                        )}
                      </div>

                      <div className="min-w-0 flex-1">
                        <div className="flex items-center justify-between gap-2">
                          <div className="flex min-w-0 items-center gap-1.5">
                            <span className="truncate text-xs font-semibold text-slate-800 dark:text-slate-100">
                              {convTitle}
                            </span>
                            <span className="shrink-0 rounded bg-slate-100 px-1.5 py-0.2 text-[10px] font-medium text-slate-500 dark:bg-slate-800 dark:text-slate-400">
                              {senderName}
                            </span>
                            {msg.msg_type === 2 && (
                              <ImageIcon className="h-3 w-3 shrink-0 text-sky-500" />
                            )}
                            {msg.msg_type === 4 && (
                              <FileText className="h-3 w-3 shrink-0 text-amber-500" />
                            )}
                          </div>
                          <div className="flex shrink-0 items-center gap-1.5 font-mono text-[10px] text-slate-400">
                            {msg.seq > 0 && <span>#{msg.seq}</span>}
                            <span>{formatConversationTime(msg.created_at_ms)}</span>
                          </div>
                        </div>

                        <p className="mt-1 line-clamp-2 break-words text-xs leading-relaxed text-slate-600 dark:text-slate-300">
                          {segments.length > 0
                            ? segments.map((seg, i) =>
                                seg.highlighted ? (
                                  <span
                                    key={i}
                                    className="rounded bg-amber-200/90 px-0.5 font-semibold text-slate-900 dark:bg-amber-400/30 dark:text-amber-200"
                                  >
                                    {seg.text}
                                  </span>
                                ) : (
                                  <span key={i}>{seg.text}</span>
                                ),
                              )
                            : rawSnippet || '[非文本消息]'}
                        </p>
                      </div>

                      <ArrowRight className="mt-2.5 h-4 w-4 shrink-0 text-slate-300 opacity-0 transition group-hover:translate-x-0.5 group-hover:text-indigo-500 group-hover:opacity-100 dark:text-slate-600" />
                    </button>
                  </li>
                );
              })}

              {nextCursor && (
                <li className="pt-2 text-center">
                  <button
                    type="button"
                    onClick={() => void handleLoadMore()}
                    disabled={loadingMore}
                    className="inline-flex items-center gap-1.5 rounded-xl border border-slate-200 bg-white px-4 py-1.5 text-xs font-medium text-slate-600 transition hover:bg-slate-50 disabled:opacity-50 dark:border-slate-700 dark:bg-slate-800 dark:text-slate-300 dark:hover:bg-slate-700"
                  >
                    {loadingMore && <Loader2 className="h-3.5 w-3.5 animate-spin" />}
                    <span>加载更多命中</span>
                  </button>
                </li>
              )}
            </ul>
          )}
        </div>

        {/* 底部提示栏 */}
        <div className="flex items-center justify-between border-t border-slate-200/80 bg-slate-50/70 px-5 py-2 text-[11px] text-slate-400 dark:border-slate-800 dark:bg-slate-950/60 dark:text-slate-500">
          <span className="inline-flex items-center gap-1">
            <MessageSquare className="h-3 w-3" /> 点击命中项即可直接跳转对应会话
          </span>
          <span className="inline-flex items-center gap-1">
            <CornerDownLeft className="h-3 w-3" /> 安全纯文本高亮渲染
          </span>
        </div>
      </div>
    </div>
  );
}
