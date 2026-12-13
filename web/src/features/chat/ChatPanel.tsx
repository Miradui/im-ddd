import {
  useEffect,
  useRef,
  useState,
  type ChangeEvent,
  type DragEvent,
  type KeyboardEvent,
} from 'react';
import {
  AlertCircle,
  AtSign,
  Bell,
  BellOff,
  Check,
  CheckCheck,
  CornerDownLeft,
  ImagePlus,
  Loader2,
  MessageCircle,
  PanelRightClose,
  PanelRightOpen,
  Paperclip,
  Pin,
  PinOff,
  Radio,
  RotateCcw,
  Send,
  Settings2,
  ShieldCheck,
  Trash2,
  Undo2,
  UploadCloud,
  Users,
  VolumeX,
  X,
  Zap,
} from 'lucide-react';
import type { MediaUploadStage } from '@/core/api/http-client';
import type { ChatMessage } from '@/core/im-client';
import {
  clearConversationHistory,
  getIMClient,
  recallChatMessage,
  retryFailedMessage,
  sendChatFileMessage,
  sendChatImageMessage,
  sendChatTextMessage,
  updateConversationSettings,
} from '@/core/runtime';
import {
  FileMessageContent,
  ImageLightbox,
  ImageMessageContent,
  type LightboxImageState,
} from '@/features/chat/MediaMessageContent';
import {
  CONNECTION_STATUS_META,
  formatMessageTime,
  formatRemainingMute,
  formatSendErrorReason,
  getAvatarGradient,
  getAvatarInitial,
} from '@/features/shared/ui-utils';
import { useAuthStore } from '@/stores/authStore';
import { useConnectionStore } from '@/stores/connectionStore';
import { useConversationStore } from '@/stores/conversationStore';
import { useMessageStore } from '@/stores/messageStore';
import { useSocialStore } from '@/stores/socialStore';

const EMPTY_MESSAGES: ChatMessage[] = [];
const EMPTY_MEMBERS: never[] = [];
const RECALL_WINDOW_MS = 2 * 60 * 1000;

const UPLOAD_STAGE_LABEL: Record<MediaUploadStage, string> = {
  hashing: '计算 SHA256 摘要...',
  presigning: '获取预签名直传地址...',
  uploading: '直传对象存储 MinIO...',
  completing: '确认媒体落盘...',
  done: '上传完成',
};

interface ChatPanelProps {
  devToolsOpen: boolean;
  onToggleDevTools: () => void;
  groupDrawerOpen: boolean;
  onToggleGroupDrawer: () => void;
}

export function ChatPanel({
  devToolsOpen,
  onToggleDevTools,
  groupDrawerOpen,
  onToggleGroupDrawer,
}: ChatPanelProps) {
  const selfUserId = useAuthStore((s) => s.profile?.user_id ?? '');
  const status = useConnectionStore((s) => s.status);
  const gatewayId = useConnectionStore((s) => s.serverGatewayId ?? s.gatewayId);
  const dropNextPush = useConnectionStore((s) => s.dropNextPush);

  const activeConversationId = useConversationStore((s) => s.activeConversationId);
  const activeConv = useConversationStore((s) =>
    s.activeConversationId ? s.conversations[s.activeConversationId] : undefined,
  );
  const userProfiles = useConversationStore((s) => s.userProfiles);

  const isGroupConv = activeConv?.convType === 'group';
  const groupId = isGroupConv ? activeConv.peerId : null;
  const activeGroup = useSocialStore((s) => (groupId ? s.groupsById[groupId] : undefined));
  const groupMembers = useSocialStore((s) =>
    groupId ? (s.groupMembersByGroupId[groupId] ?? EMPTY_MEMBERS) : EMPTY_MEMBERS,
  );

  const messages = useMessageStore((s) =>
    activeConversationId ? (s.byConversation[activeConversationId] ?? EMPTY_MESSAGES) : EMPTY_MESSAGES,
  );
  const isLoading = useMessageStore((s) =>
    activeConversationId ? Boolean(s.loadingByConversation[activeConversationId]) : false,
  );
  const highlightedMsgId = useMessageStore((s) => s.highlightedMsgId);
  const setHighlightedMsgId = useMessageStore((s) => s.setHighlightedMsgId);

  const [draft, setDraft] = useState('');
  const [sending, setSending] = useState(false);
  const [mentionedUserIds, setMentionedUserIds] = useState<string[]>([]);
  const [mentionPickerOpen, setMentionPickerOpen] = useState(false);

  // M3: 富媒体上传、拖拽、灯箱、撤回与会话快捷操作状态
  const [uploadState, setUploadState] = useState<{
    fileName: string;
    stage: MediaUploadStage;
  } | null>(null);
  const [noticeBanner, setNoticeBanner] = useState<{
    tone: 'instant' | 'info' | 'error';
    text: string;
  } | null>(null);
  const [isDragOver, setIsDragOver] = useState(false);
  const [lightboxImage, setLightboxImage] = useState<LightboxImageState | null>(null);
  const [recallingMsgId, setRecallingMsgId] = useState<string | null>(null);
  const [confirmClearOpen, setConfirmClearOpen] = useState(false);
  const [clearingHistory, setClearingHistory] = useState(false);
  const [togglingSetting, setTogglingSetting] = useState(false);
  const [nowMs, setNowMs] = useState(() => Date.now());

  const scrollEndRef = useRef<HTMLDivElement | null>(null);
  const textareaRef = useRef<HTMLTextAreaElement | null>(null);
  const imageInputRef = useRef<HTMLInputElement | null>(null);
  const fileInputRef = useRef<HTMLInputElement | null>(null);
  const dragDepthRef = useRef(0);
  const messageElemMapRef = useRef(new Map<string, HTMLDivElement>());

  const statusMeta = CONNECTION_STATUS_META[status];

  const isReadFanout =
    isGroupConv && (activeGroup?.fanout_mode === 2 || activeConv?.fanoutMode === 'read');
  const selfGroupMember = isGroupConv
    ? groupMembers.find((m) => m.user_id === selfUserId)
    : undefined;
  const selfGroupRole =
    selfGroupMember?.role ?? (activeGroup?.owner_id === selfUserId ? 3 : 1);
  const isGroupAdminOrOwner = isGroupConv && (selfGroupRole === 2 || selfGroupRole === 3);
  const selfMuteRemaining = selfGroupMember
    ? formatRemainingMute(selfGroupMember.muted_until_ms)
    : null;
  const isGroupMuteAll = Boolean(activeGroup?.mute_all);

  // 每 15 秒刷新当前时间，使 2 分钟撤回窗口按钮自然更新
  useEffect(() => {
    const timer = setInterval(() => setNowMs(Date.now()), 15_000);
    return () => clearInterval(timer);
  }, []);

  // 自动淡出非错误提示条（如 SHA256 秒传命中）
  useEffect(() => {
    if (!noticeBanner || noticeBanner.tone === 'error') {
      return;
    }
    const timer = setTimeout(() => setNoticeBanner(null), 4_000);
    return () => clearTimeout(timer);
  }, [noticeBanner]);

  useEffect(() => {
    if (!highlightedMsgId) {
      scrollEndRef.current?.scrollIntoView({ behavior: 'smooth', block: 'end' });
    }
  }, [activeConversationId, messages.length, highlightedMsgId]);

  // 搜索跳转定位高亮
  useEffect(() => {
    if (!highlightedMsgId) {
      return;
    }
    const el = messageElemMapRef.current.get(highlightedMsgId);
    if (el) {
      el.scrollIntoView({ behavior: 'smooth', block: 'center' });
    }
    const timer = setTimeout(() => {
      setHighlightedMsgId(null);
    }, 2800);
    return () => clearTimeout(timer);
  }, [highlightedMsgId, messages.length, setHighlightedMsgId]);

  useEffect(() => {
    if (activeConversationId) {
      textareaRef.current?.focus();
    }
    setMentionedUserIds([]);
    setMentionPickerOpen(false);
    setConfirmClearOpen(false);
    setIsDragOver(false);
    dragDepthRef.current = 0;
  }, [activeConversationId]);

  const handleToggleMention = (userId: string, label: string) => {
    setMentionedUserIds((prev) => {
      if (prev.includes(userId)) {
        return prev.filter((id) => id !== userId);
      }
      setDraft((d) =>
        d.includes(`@${label}`) ? d : `${d}${d && !d.endsWith(' ') ? ' ' : ''}@${label} `,
      );
      return [...prev, userId];
    });
    setMentionPickerOpen(false);
    textareaRef.current?.focus();
  };

  const handleSend = async () => {
    if (!activeConv || !activeConv.peerId || sending) {
      return;
    }
    const text = draft.trim();
    if (!text) {
      return;
    }
    const mentionsToSend = isGroupConv ? [...mentionedUserIds] : [];
    setDraft('');
    setMentionedUserIds([]);
    setMentionPickerOpen(false);
    setSending(true);
    try {
      await sendChatTextMessage(
        activeConv.conversationId,
        activeConv.convType,
        activeConv.peerId,
        text,
        mentionsToSend.length > 0 ? { mentionedUserIds: mentionsToSend } : undefined,
      );
    } catch (err) {
      if (useConversationStore.getState().activeConversationId !== activeConv.conversationId) return;
      if (!textareaRef.current?.value) {
        setDraft(draft);
        setMentionedUserIds(mentionsToSend);
      }
      setNoticeBanner({ tone: 'error', text: err instanceof Error ? err.message : '保存待发消息失败' });
    } finally {
      setSending(false);
      textareaRef.current?.focus();
    }
  };

  const handleKeyDown = (e: KeyboardEvent<HTMLTextAreaElement>) => {
    if (e.key === 'Enter' && !e.shiftKey && !e.nativeEvent.isComposing) {
      e.preventDefault();
      void handleSend();
    }
  };

  const handleRetry = async (msg: ChatMessage) => {
    if (!activeConv || !activeConv.peerId) {
      return;
    }
    try {
      await retryFailedMessage(activeConv.conversationId, activeConv.peerId, msg);
    } catch (err) {
      setNoticeBanner({ tone: 'error', text: err instanceof Error ? err.message : '重试失败' });
    }
  };

  const handleRecall = async (msg: ChatMessage) => {
    if (!activeConv || !msg.msgId || recallingMsgId) {
      return;
    }
    setRecallingMsgId(msg.msgId);
    setNoticeBanner(null);
    try {
      await recallChatMessage(activeConv.conversationId, msg);
    } catch (err) {
      setNoticeBanner({
        tone: 'error',
        text: err instanceof Error ? `撤回失败：${err.message}` : '消息撤回失败',
      });
    } finally {
      setRecallingMsgId(null);
    }
  };

  const handleUploadFiles = async (files: readonly File[], forceKind?: 'image' | 'file') => {
    if (!activeConv || !activeConv.peerId || files.length === 0 || uploadState) {
      return;
    }

    setNoticeBanner(null);
    const owner = getIMClient();
    for (const file of files) {
      if (owner !== getIMClient()) return;
      const isImage = forceKind === 'image' || (!forceKind && file.type.startsWith('image/'));
      setUploadState({ fileName: file.name || '文件', stage: 'hashing' });
      try {
        const res = isImage
          ? await sendChatImageMessage(
              activeConv.conversationId,
              activeConv.convType,
              activeConv.peerId,
              file,
              (stage) => setUploadState({ fileName: file.name || '图片', stage }),
            )
          : await sendChatFileMessage(
              activeConv.conversationId,
              activeConv.convType,
              activeConv.peerId,
              file,
              (stage) => setUploadState({ fileName: file.name || '文件', stage }),
            );

        if (owner !== getIMClient()) return;
        if (res.instantHit) {
          setNoticeBanner({
            tone: 'instant',
            text: `SHA256 秒传命中 ⚡ 已免上传直接发送「${file.name}」`,
          });
        }
      } catch (err) {
        if (owner !== getIMClient() || (err instanceof DOMException && err.name === 'AbortError')) return;
        setNoticeBanner({
          tone: 'error',
          text: err instanceof Error ? `上传「${file.name}」失败：${err.message}` : '媒体上传失败',
        });
      } finally {
        setUploadState(null);
      }
    }
  };

  const handleFileInputChange = (e: ChangeEvent<HTMLInputElement>, kind: 'image' | 'file') => {
    const selected = e.target.files ? Array.from(e.target.files) : [];
    e.target.value = '';
    if (selected.length > 0) {
      void handleUploadFiles(selected, kind);
    }
  };

  const handleDragEnter = (e: DragEvent<HTMLElement>) => {
    if (!activeConv || !e.dataTransfer.types.includes('Files')) {
      return;
    }
    e.preventDefault();
    dragDepthRef.current += 1;
    setIsDragOver(true);
  };

  const handleDragOver = (e: DragEvent<HTMLElement>) => {
    if (!activeConv || !e.dataTransfer.types.includes('Files')) {
      return;
    }
    e.preventDefault();
    e.dataTransfer.dropEffect = 'copy';
  };

  const handleDragLeave = (e: DragEvent<HTMLElement>) => {
    if (!activeConv) {
      return;
    }
    e.preventDefault();
    dragDepthRef.current = Math.max(0, dragDepthRef.current - 1);
    if (dragDepthRef.current === 0) {
      setIsDragOver(false);
    }
  };

  const handleDrop = (e: DragEvent<HTMLElement>) => {
    e.preventDefault();
    dragDepthRef.current = 0;
    setIsDragOver(false);
    if (!activeConv) {
      return;
    }
    const droppedFiles = Array.from(e.dataTransfer.files ?? []);
    if (droppedFiles.length > 0) {
      void handleUploadFiles(droppedFiles);
    }
  };

  const handleTogglePin = async () => {
    if (!activeConv || togglingSetting) return;
    setTogglingSetting(true);
    try {
      await updateConversationSettings(activeConv.conversationId, {
        is_pinned: !activeConv.isPinned,
      });
    } catch (err) {
      setNoticeBanner({
        tone: 'error',
        text: err instanceof Error ? `更新置顶失败：${err.message}` : '更新置顶状态失败',
      });
    } finally {
      setTogglingSetting(false);
    }
  };

  const handleToggleMute = async () => {
    if (!activeConv || togglingSetting) return;
    setTogglingSetting(true);
    try {
      await updateConversationSettings(activeConv.conversationId, {
        is_muted: !activeConv.isMuted,
      });
    } catch (err) {
      setNoticeBanner({
        tone: 'error',
        text: err instanceof Error ? `更新免打扰失败：${err.message}` : '更新免打扰状态失败',
      });
    } finally {
      setTogglingSetting(false);
    }
  };

  const handleConfirmClearHistory = async () => {
    if (!activeConv || clearingHistory) return;
    setClearingHistory(true);
    try {
      await clearConversationHistory(activeConv.conversationId);
      setConfirmClearOpen(false);
      setNoticeBanner({
        tone: 'info',
        text: '已清空当前会话的本地与远端可见聊天记录',
      });
    } catch (err) {
      setNoticeBanner({
        tone: 'error',
        text: err instanceof Error ? `清空记录失败：${err.message}` : '清空聊天记录失败',
      });
    } finally {
      setClearingHistory(false);
    }
  };

  const headerTitle = isGroupConv
    ? (activeGroup?.name || activeConv?.title || `群聊 ${activeConv?.peerId}`)
    : (activeConv?.title || activeConv?.username || `用户 ${activeConv?.peerId}`);

  const mentionableMembers = groupMembers.filter((m) => m.user_id !== selfUserId);

  const renderRecalledLabel = (msg: ChatMessage): string => {
    const operatorId = msg.recalledBy || msg.senderId;
    if (operatorId === selfUserId) {
      return '你撤回了一条消息';
    }
    if (isGroupConv) {
      const opProfile = userProfiles[operatorId];
      const opName = opProfile?.nickname || opProfile?.username;
      if (opName) {
        return `${opName} 撤回了一条消息`;
      }
      if (msg.recalledBy && msg.recalledBy !== msg.senderId) {
        return '群管理员撤回了一条消息';
      }
      return `用户 ${operatorId} 撤回了一条消息`;
    }
    return '对方撤回了一条消息';
  };

  return (
    <main
      className="relative flex h-full min-w-0 flex-1 flex-col bg-slate-50/70 dark:bg-slate-950"
      onDragEnter={handleDragEnter}
      onDragOver={handleDragOver}
      onDragLeave={handleDragLeave}
      onDrop={handleDrop}
    >
      {/* 拖拽上传遮罩层 */}
      {isDragOver && activeConv && (
        <div className="pointer-events-none absolute inset-3 z-40 flex flex-col items-center justify-center rounded-3xl border-2 border-dashed border-indigo-500 bg-indigo-50/85 backdrop-blur-xs dark:border-indigo-400 dark:bg-indigo-950/80">
          <div className="flex h-16 w-16 items-center justify-center rounded-2xl bg-indigo-600 text-white shadow-lg">
            <UploadCloud className="h-8 w-8" />
          </div>
          <p className="mt-4 text-base font-bold text-indigo-950 dark:text-indigo-100">
            松开鼠标即可发送至「{headerTitle}」
          </p>
          <p className="mt-1 text-xs text-indigo-700/80 dark:text-indigo-300/80">
            自动区分图片与文件 · 支持 SHA256 秒传与 MinIO 预签名直传
          </p>
        </div>
      )}

      {/* 顶部栏 */}
      <header className="relative flex h-16 shrink-0 items-center justify-between gap-3 border-b border-slate-200/85 bg-white/90 px-5 backdrop-blur-md dark:border-slate-800/85 dark:bg-slate-900/85">
        {activeConv ? (
          <div className="flex min-w-0 items-center gap-3">
            <div
              className={`flex h-9 w-9 shrink-0 items-center justify-center rounded-xl bg-gradient-to-br text-sm font-bold text-white shadow-2xs ${
                isReadFanout
                  ? 'from-violet-600 to-fuchsia-600'
                  : getAvatarGradient(activeConv.peerId || activeConv.conversationId)
              }`}
            >
              {isGroupConv ? (
                <Users className="h-4.5 w-4.5" />
              ) : (
                getAvatarInitial(headerTitle)
              )}
            </div>
            <div className="min-w-0">
              <div className="flex flex-wrap items-center gap-1.5">
                <h2 className="truncate text-sm font-semibold">{headerTitle}</h2>

                {activeConv.isPinned && (
                  <span
                    className="inline-flex items-center gap-0.5 rounded-md bg-amber-100 px-1.5 py-0.2 text-[10px] font-semibold text-amber-700 dark:bg-amber-950/60 dark:text-amber-300"
                    title="会话已置顶"
                  >
                    <Pin className="h-2.5 w-2.5" />
                    置顶
                  </span>
                )}

                {activeConv.isMuted && (
                  <span
                    className="inline-flex items-center gap-0.5 rounded-md bg-slate-100 px-1.5 py-0.2 text-[10px] font-medium text-slate-500 dark:bg-slate-800 dark:text-slate-400"
                    title="已开启消息免打扰"
                  >
                    <BellOff className="h-2.5 w-2.5" />
                    免打扰
                  </span>
                )}

                {isGroupConv ? (
                  <>
                    <span className="rounded-md bg-slate-100 px-1.5 py-0.5 font-mono text-[11px] font-medium text-slate-600 dark:bg-slate-800 dark:text-slate-300">
                      {activeGroup?.member_count ?? groupMembers.length} 人
                    </span>

                    {/* 扩散模式实时徽标 */}
                    <span
                      className={`inline-flex items-center gap-1 rounded-full px-2 py-0.5 text-[10px] font-bold ${
                        isReadFanout
                          ? 'bg-violet-500/15 text-violet-700 ring-1 ring-violet-500/30 dark:bg-violet-500/20 dark:text-violet-300'
                          : 'bg-emerald-500/15 text-emerald-700 ring-1 ring-emerald-500/30 dark:bg-emerald-500/20 dark:text-emerald-300'
                      }`}
                    >
                      {isReadFanout && <Radio className="h-2.5 w-2.5 animate-pulse" />}
                      {isReadFanout ? 'ReadFanout 大群读扩散' : 'WriteFanout 写扩散'}
                    </span>

                    {isGroupMuteAll && (
                      <span className="inline-flex items-center gap-1 rounded-full bg-amber-500/15 px-2 py-0.5 text-[10px] font-semibold text-amber-700 dark:bg-amber-500/20 dark:text-amber-300">
                        <VolumeX className="h-2.5 w-2.5" />
                        全员禁言
                      </span>
                    )}

                    {selfMuteRemaining && (
                      <span className="inline-flex items-center gap-1 rounded-full bg-rose-500/15 px-2 py-0.5 text-[10px] font-semibold text-rose-700 dark:bg-rose-500/20 dark:text-rose-300">
                        <VolumeX className="h-2.5 w-2.5" />
                        {selfMuteRemaining}
                      </span>
                    )}
                  </>
                ) : (
                  activeConv.username && (
                    <span className="hidden rounded-md bg-slate-100 px-1.5 py-0.5 font-mono text-[11px] text-slate-500 dark:bg-slate-800 dark:text-slate-400 sm:inline">
                      @{activeConv.username}
                    </span>
                  )
                )}
              </div>

              <div className="flex items-center gap-2 font-mono text-[11px] text-slate-500 dark:text-slate-400">
                <span className="truncate">
                  {isGroupConv ? `GroupID: ${activeConv.peerId}` : `ID: ${activeConv.peerId || '--'}`}
                </span>
                <span className="opacity-40">·</span>
                <span className="hidden truncate md:inline">{activeConv.conversationId}</span>
              </div>
            </div>
          </div>
        ) : (
          <div className="flex items-center gap-2.5 text-slate-500 dark:text-slate-400">
            <MessageCircle className="h-4 w-4 text-indigo-500" />
            <span className="text-sm font-medium">实时社交与群聊工作台</span>
          </div>
        )}

        <div className="flex shrink-0 items-center gap-1.5">
          {/* 会话快捷操作：置顶 / 免打扰 / 清空历史记录 */}
          {activeConv && (
            <div className="relative flex items-center gap-1 rounded-xl border border-slate-200/80 bg-slate-50/80 p-0.5 dark:border-slate-800 dark:bg-slate-950/70">
              <button
                type="button"
                disabled={togglingSetting}
                onClick={() => void handleTogglePin()}
                className={`inline-flex h-7 w-7 items-center justify-center rounded-lg transition disabled:opacity-50 ${
                  activeConv.isPinned
                    ? 'bg-amber-100 text-amber-700 dark:bg-amber-950/70 dark:text-amber-300'
                    : 'text-slate-500 hover:bg-white hover:text-slate-800 dark:text-slate-400 dark:hover:bg-slate-800 dark:hover:text-slate-200'
                }`}
                title={activeConv.isPinned ? '取消置顶' : '置顶会话'}
              >
                {activeConv.isPinned ? (
                  <PinOff className="h-3.5 w-3.5" />
                ) : (
                  <Pin className="h-3.5 w-3.5" />
                )}
              </button>

              <button
                type="button"
                disabled={togglingSetting}
                onClick={() => void handleToggleMute()}
                className={`inline-flex h-7 w-7 items-center justify-center rounded-lg transition disabled:opacity-50 ${
                  activeConv.isMuted
                    ? 'bg-slate-200 text-slate-700 dark:bg-slate-700 dark:text-slate-200'
                    : 'text-slate-500 hover:bg-white hover:text-slate-800 dark:text-slate-400 dark:hover:bg-slate-800 dark:hover:text-slate-200'
                }`}
                title={activeConv.isMuted ? '关闭免打扰' : '消息免打扰'}
              >
                {activeConv.isMuted ? (
                  <Bell className="h-3.5 w-3.5" />
                ) : (
                  <BellOff className="h-3.5 w-3.5" />
                )}
              </button>

              <button
                type="button"
                onClick={() => setConfirmClearOpen((v) => !v)}
                className={`inline-flex h-7 w-7 items-center justify-center rounded-lg transition ${
                  confirmClearOpen
                    ? 'bg-rose-100 text-rose-600 dark:bg-rose-950/70 dark:text-rose-300'
                    : 'text-slate-500 hover:bg-rose-50 hover:text-rose-600 dark:text-slate-400 dark:hover:bg-rose-950/50 dark:hover:text-rose-400'
                }`}
                title="清空本地与远端可见聊天记录"
              >
                <Trash2 className="h-3.5 w-3.5" />
              </button>

              {/* 清空记录轻量化二次确认气泡 */}
              {confirmClearOpen && (
                <div className="absolute top-10 right-0 z-30 w-64 rounded-2xl border border-slate-200 bg-white p-3.5 shadow-xl dark:border-slate-700 dark:bg-slate-900">
                  <p className="text-xs font-semibold text-slate-800 dark:text-slate-100">
                    确认清空聊天记录？
                  </p>
                  <p className="mt-1 text-[11px] leading-relaxed text-slate-500 dark:text-slate-400">
                    将同步推进远端 <code className="font-mono">min_visible_seq</code> 并清理当前会话本地消息（不影响对方）。
                  </p>
                  <div className="mt-3 flex items-center justify-end gap-2">
                    <button
                      type="button"
                      onClick={() => setConfirmClearOpen(false)}
                      className="rounded-lg border border-slate-200 px-2.5 py-1 text-[11px] font-medium text-slate-600 hover:bg-slate-50 dark:border-slate-700 dark:text-slate-300 dark:hover:bg-slate-800"
                    >
                      取消
                    </button>
                    <button
                      type="button"
                      disabled={clearingHistory}
                      onClick={() => void handleConfirmClearHistory()}
                      className="inline-flex items-center gap-1 rounded-lg bg-rose-600 px-2.5 py-1 text-[11px] font-semibold text-white hover:bg-rose-500 disabled:opacity-50"
                    >
                      {clearingHistory && <Loader2 className="h-3 w-3 animate-spin" />}
                      确认清空
                    </button>
                  </div>
                </div>
              )}
            </div>
          )}

          {/* 群管理按钮（仅群聊会话展示） */}
          {isGroupConv && (
            <button
              type="button"
              onClick={onToggleGroupDrawer}
              className={`inline-flex items-center gap-1.5 rounded-xl border px-3 py-1.5 text-xs font-medium transition ${
                groupDrawerOpen
                  ? 'border-indigo-500/40 bg-indigo-50 text-indigo-700 dark:border-indigo-500/40 dark:bg-indigo-950/60 dark:text-indigo-300'
                  : 'border-slate-200 bg-white text-slate-600 hover:bg-slate-100 dark:border-slate-800 dark:bg-slate-900 dark:text-slate-300 dark:hover:bg-slate-800'
              }`}
              title="打开或关闭群管理抽屉"
            >
              <Settings2 className="h-3.5 w-3.5" />
              <span className="hidden sm:inline">群管理</span>
            </button>
          )}

          {/* 连接状态小点与当前 Gateway 节点 */}
          <div
            className={`hidden items-center gap-2 rounded-full border px-3 py-1 text-xs font-medium xl:inline-flex ${statusMeta.badgeClass}`}
            title={`当前接入节点: ${gatewayId}`}
          >
            <span className={`h-2 w-2 rounded-full ${statusMeta.dotClass}`} />
            <span>{statusMeta.shortLabel}</span>
            <span className="opacity-50">·</span>
            <span className="font-mono font-semibold">{gatewayId}</span>
          </div>

          {/* 展开/收起右侧 IM DevTools 抽屉 */}
          <button
            type="button"
            onClick={onToggleDevTools}
            className={`relative inline-flex items-center gap-1.5 rounded-xl border px-3 py-1.5 text-xs font-medium transition ${
              devToolsOpen
                ? 'border-indigo-500/40 bg-indigo-50 text-indigo-700 dark:border-indigo-500/40 dark:bg-indigo-950/60 dark:text-indigo-300'
                : 'border-slate-200 bg-white text-slate-600 hover:bg-slate-100 dark:border-slate-800 dark:bg-slate-900 dark:text-slate-300 dark:hover:bg-slate-800'
            }`}
            title={devToolsOpen ? '收起 IM DevTools' : '展开 IM DevTools'}
          >
            {devToolsOpen ? (
              <PanelRightClose className="h-4 w-4" />
            ) : (
              <PanelRightOpen className="h-4 w-4" />
            )}
            <span className="hidden sm:inline">DevTools</span>
            {dropNextPush && (
              <span
                className="h-2 w-2 animate-ping rounded-full bg-amber-500"
                title="已开启丢弃下一条 Push 测试开关"
              />
            )}
          </button>
        </div>
      </header>

      {/* 中间消息区 */}
      {!activeConv ? (
        <div className="flex flex-1 flex-col items-center justify-center px-6 text-center">
          <div className="flex h-16 w-16 items-center justify-center rounded-3xl bg-gradient-to-br from-indigo-500/15 to-blue-500/15 text-indigo-600 dark:from-indigo-500/20 dark:to-blue-500/20 dark:text-indigo-400">
            <ShieldCheck className="h-8 w-8" />
          </div>
          <h3 className="mt-4 text-base font-semibold text-slate-800 dark:text-slate-100">
            选择左侧会话、联系人或创建群聊
          </h3>
          <p className="mt-1.5 max-w-md text-xs leading-relaxed text-slate-500 dark:text-slate-400">
            支持消息撤回、图片/文件拖拽直传与 SHA256 秒传、{' '}
            <kbd className="rounded bg-slate-200/80 px-1.5 py-0.5 font-mono text-[10px] dark:bg-slate-800">
              ⌘K / Ctrl+K
            </kbd>{' '}
            全局历史消息检索以及跨 Gateway 节点保序同步。
          </p>
        </div>
      ) : (
        <>
          <div className="flex-1 overflow-y-auto px-5 py-5">
            {isLoading && messages.length === 0 ? (
              <div className="flex h-full items-center justify-center gap-2 text-xs text-slate-500">
                <Loader2 className="h-4 w-4 animate-spin text-indigo-500" />
                正在加载历史消息...
              </div>
            ) : messages.length === 0 ? (
              <div className="flex h-full flex-col items-center justify-center text-center">
                <p className="rounded-full border border-slate-200/80 bg-white px-4 py-1.5 text-xs text-slate-500 shadow-2xs dark:border-slate-800 dark:bg-slate-900 dark:text-slate-400">
                  已建立会话 <code className="font-mono font-semibold">{activeConv.conversationId}</code>，发送文字或拖入图片/文件开始聊天吧
                </p>
              </div>
            ) : (
              <div className="mx-auto flex max-w-3xl flex-col gap-3.5">
                {messages.map((msg) => {
                  const rowKey = `${msg.senderId}:${msg.clientMsgId || msg.localKey}`;
                  const isHighlighted = Boolean(highlightedMsgId && msg.msgId === highlightedMsgId);

                  // 已撤回消息渲染为居中淡灰色小提示胶囊
                  if (msg.status === 'recalled') {
                    return (
                      <div
                        key={rowKey}
                        ref={(el) => {
                          if (msg.msgId) {
                            if (el) messageElemMapRef.current.set(msg.msgId, el);
                            else messageElemMapRef.current.delete(msg.msgId);
                          }
                        }}
                        className="my-0.5 flex justify-center"
                      >
                        <span className="inline-flex items-center gap-1.5 rounded-full bg-slate-200/75 px-3 py-1 text-[11px] text-slate-500 dark:bg-slate-800/80 dark:text-slate-400">
                          <Undo2 className="h-3 w-3 opacity-70" />
                          <span>{renderRecalledLabel(msg)}</span>
                          {msg.seq > 0 && (
                            <span className="font-mono text-[10px] opacity-60">#{msg.seq}</span>
                          )}
                        </span>
                      </div>
                    );
                  }

                  const isMine = msg.senderId === selfUserId;
                  const senderProfile = userProfiles[msg.senderId];
                  const senderName =
                    senderProfile?.nickname ||
                    senderProfile?.username ||
                    (isGroupConv ? `用户 ${msg.senderId}` : headerTitle);
                  const isReadByPeer =
                    !isGroupConv &&
                    isMine &&
                    msg.status === 'sent' &&
                    msg.seq > 0 &&
                    activeConv.peerReadSeq >= msg.seq;
                  const errorReason = msg.errorReason ?? msg.errorMessage;
                  const mentionsSelf = Boolean(
                    !isMine && msg.mentionedUserIds?.includes(selfUserId),
                  );
                  const isImageMsg = msg.msgType === 'image' && Boolean(msg.image);
                  const isFileMsg = msg.msgType === 'file' && Boolean(msg.file);

                  const withinRecallWindow = nowMs - msg.createdAtMs <= RECALL_WINDOW_MS;
                  const canRecall =
                    msg.status === 'sent' &&
                    Boolean(msg.msgId && msg.msgId !== '0') &&
                    ((isMine && withinRecallWindow) || isGroupAdminOrOwner);

                  return (
                    <div
                      key={rowKey}
                      ref={(el) => {
                        if (msg.msgId) {
                          if (el) messageElemMapRef.current.set(msg.msgId, el);
                          else messageElemMapRef.current.delete(msg.msgId);
                        }
                      }}
                      className={`group/msg flex items-end gap-2.5 rounded-2xl p-1 transition ${
                        isMine ? 'justify-end' : 'justify-start'
                      } ${
                        isHighlighted
                          ? 'bg-amber-100/70 ring-2 ring-amber-400/70 dark:bg-amber-950/40 dark:ring-amber-500/50'
                          : ''
                      }`}
                    >
                      {!isMine && (
                        <div
                          className={`mb-1 flex h-8 w-8 shrink-0 items-center justify-center rounded-xl bg-gradient-to-br text-xs font-bold text-white shadow-2xs ${getAvatarGradient(msg.senderId || activeConv.peerId)}`}
                          title={senderName}
                        >
                          {getAvatarInitial(senderName)}
                        </div>
                      )}

                      <div
                        className={`flex max-w-[75%] flex-col ${isMine ? 'items-end' : 'items-start'}`}
                      >
                        {/* 群聊气泡上方展示发送者昵称 */}
                        {isGroupConv && !isMine && (
                          <div className="mb-1 flex items-center gap-1.5 px-1">
                            <span className="text-[11px] font-semibold text-slate-600 dark:text-slate-300">
                              {senderName}
                            </span>
                            {senderProfile?.username && (
                              <span className="font-mono text-[10px] text-slate-400">
                                @{senderProfile.username}
                              </span>
                            )}
                            {mentionsSelf && (
                              <span className="rounded bg-amber-100 px-1.5 py-0.2 text-[10px] font-bold text-amber-700 dark:bg-amber-950/70 dark:text-amber-300">
                                @了你
                              </span>
                            )}
                          </div>
                        )}

                        <div
                          className={`flex items-center gap-2 ${isMine ? 'flex-row' : 'flex-row-reverse'}`}
                        >
                          {/* 悬停撤回按钮 */}
                          {canRecall && (
                            <button
                              type="button"
                              disabled={recallingMsgId === msg.msgId}
                              onClick={() => void handleRecall(msg)}
                              className="inline-flex shrink-0 items-center gap-1 rounded-lg border border-slate-200/80 bg-white/95 px-2 py-1 text-[11px] font-medium text-slate-500 opacity-0 shadow-2xs transition hover:border-rose-200 hover:bg-rose-50 hover:text-rose-600 focus:opacity-100 group-hover/msg:opacity-100 disabled:opacity-50 dark:border-slate-700 dark:bg-slate-800/95 dark:text-slate-400 dark:hover:border-rose-800 dark:hover:bg-rose-950/60 dark:hover:text-rose-300"
                              title={
                                isMine
                                  ? '2 分钟内可撤回该消息'
                                  : '作为群管理员/群主撤回该消息'
                              }
                            >
                              {recallingMsgId === msg.msgId ? (
                                <Loader2 className="h-3 w-3 animate-spin" />
                              ) : (
                                <Undo2 className="h-3 w-3" />
                              )}
                              <span>撤回</span>
                            </button>
                          )}

                          <div
                            className={`relative rounded-2xl text-sm leading-relaxed shadow-xs ${
                              isImageMsg ? 'p-1.5' : 'px-4 py-2.5'
                            } ${
                              isMine
                                ? msg.status === 'failed'
                                  ? 'rounded-br-md border border-rose-300 bg-rose-500/90 text-white dark:border-rose-700'
                                  : 'rounded-br-md bg-gradient-to-br from-indigo-600 to-blue-600 text-white'
                                : mentionsSelf
                                  ? 'rounded-bl-md border border-amber-300 bg-amber-50/70 text-slate-800 dark:border-amber-700/70 dark:bg-amber-950/30 dark:text-slate-100'
                                  : 'rounded-bl-md border border-slate-200/80 bg-white text-slate-800 dark:border-slate-800 dark:bg-slate-900 dark:text-slate-100'
                            }`}
                          >
                            {isImageMsg && msg.image ? (
                              <ImageMessageContent
                                image={msg.image}
                                isMine={isMine}
                                onOpenLightbox={setLightboxImage}
                              />
                            ) : isFileMsg && msg.file ? (
                              <FileMessageContent file={msg.file} isMine={isMine} />
                            ) : (
                              <p className="whitespace-pre-wrap break-words">{msg.text}</p>
                            )}
                          </div>
                        </div>

                        {/* 元数据行：Seq 角标 + 时间 + 发送/已读/重试状态 */}
                        <div className="mt-1 flex items-center gap-2 px-1 text-[11px] text-slate-400 dark:text-slate-500">
                          {msg.seq > 0 ? (
                            <span className="rounded bg-slate-200/70 px-1.5 py-0.2 font-mono text-[10px] font-medium text-slate-600 dark:bg-slate-800 dark:text-slate-300">
                              #{msg.seq}
                            </span>
                          ) : (
                            <span className="rounded bg-amber-100 px-1.5 py-0.2 font-mono text-[10px] text-amber-700 dark:bg-amber-950 dark:text-amber-300">
                              {msg.status === 'failed' ? 'rejected' : 'pending'}
                            </span>
                          )}

                          <span className="font-mono">{formatMessageTime(msg.createdAtMs)}</span>

                          {isMine && msg.status === 'sending' && (
                            <span className="inline-flex items-center gap-1 text-slate-400">
                              <Loader2 className="h-3 w-3 animate-spin" />
                              发送中
                            </span>
                          )}

                          {isMine && msg.status === 'sent' && !isReadByPeer && (
                            <span
                              className="inline-flex items-center gap-0.5 text-slate-400 dark:text-slate-400"
                              title="已送达服务端"
                            >
                              <Check className="h-3.5 w-3.5" />
                              已送达
                            </span>
                          )}

                          {isReadByPeer && (
                            <span
                              className="inline-flex items-center gap-0.5 font-medium text-sky-600 dark:text-sky-400"
                              title={`对方已读至 seq=${activeConv.peerReadSeq}`}
                            >
                              <CheckCheck className="h-3.5 w-3.5" />
                              已读
                            </span>
                          )}

                          {isMine && msg.status === 'failed' && (
                            <button
                              type="button"
                              onClick={() => void handleRetry(msg)}
                              className="inline-flex items-center gap-1 rounded-md bg-rose-50 px-1.5 py-0.5 font-medium text-rose-600 transition hover:bg-rose-100 dark:bg-rose-950/70 dark:text-rose-300 dark:hover:bg-rose-900/80"
                              title={errorReason || '发送失败，点击复用相同 client_msg_id 幂等重试'}
                            >
                              <RotateCcw className="h-3 w-3" />
                              重试
                            </button>
                          )}
                        </div>

                        {/* 失败原因红字展示 */}
                        {isMine && msg.status === 'failed' && errorReason && (
                          <div className="mt-1 flex items-center gap-1 px-1 text-[11px] font-medium text-rose-600 dark:text-rose-400">
                            <AlertCircle className="h-3.5 w-3.5 shrink-0" />
                            <span>{formatSendErrorReason(errorReason)}</span>
                          </div>
                        )}
                      </div>
                    </div>
                  );
                })}
                <div ref={scrollEndRef} />
              </div>
            )}
          </div>

          {/* 底部输入栏 */}
          <div className="shrink-0 border-t border-slate-200/85 bg-white/90 px-5 py-3.5 backdrop-blur-md dark:border-slate-800/85 dark:bg-slate-900/90">
            <div className="mx-auto max-w-3xl">
              {/* 群禁言提示条 */}
              {isGroupConv && (isGroupMuteAll || selfMuteRemaining) && (
                <div className="mb-2 flex items-center gap-2 rounded-xl border border-amber-200/80 bg-amber-50/80 px-3 py-1.5 text-[11px] text-amber-800 dark:border-amber-800/60 dark:bg-amber-950/40 dark:text-amber-300">
                  <VolumeX className="h-3.5 w-3.5 shrink-0" />
                  <span>
                    {selfMuteRemaining
                      ? `您当前处于个人禁言状态（${selfMuteRemaining}），发送消息将被服务端拦截。`
                      : '当前群已开启全员禁言，普通成员发送消息将被服务端拦截（群主/管理员可正常发言）。'}
                  </span>
                </div>
              )}

              {/* 上传进度条 */}
              {uploadState && (
                <div className="mb-2 flex items-center justify-between gap-2 rounded-xl border border-indigo-200/80 bg-indigo-50/80 px-3 py-1.5 text-[11px] text-indigo-700 dark:border-indigo-800/60 dark:bg-indigo-950/50 dark:text-indigo-300">
                  <span className="inline-flex min-w-0 items-center gap-2">
                    <Loader2 className="h-3.5 w-3.5 shrink-0 animate-spin" />
                    <span className="truncate font-medium">{uploadState.fileName}</span>
                    <span className="shrink-0 opacity-80">· {UPLOAD_STAGE_LABEL[uploadState.stage]}</span>
                  </span>
                </div>
              )}

              {/* 秒传命中 / 提示 / 错误横幅 */}
              {noticeBanner && (
                <div
                  className={`mb-2 flex items-center justify-between gap-2 rounded-xl border px-3 py-1.5 text-[11px] font-medium ${
                    noticeBanner.tone === 'instant'
                      ? 'border-emerald-200 bg-emerald-50 text-emerald-700 dark:border-emerald-800/60 dark:bg-emerald-950/50 dark:text-emerald-300'
                      : noticeBanner.tone === 'error'
                        ? 'border-rose-200 bg-rose-50 text-rose-700 dark:border-rose-800/60 dark:bg-rose-950/50 dark:text-rose-300'
                        : 'border-slate-200 bg-slate-100 text-slate-700 dark:border-slate-700 dark:bg-slate-800 dark:text-slate-300'
                  }`}
                >
                  <span className="inline-flex min-w-0 items-center gap-1.5">
                    {noticeBanner.tone === 'instant' ? (
                      <Zap className="h-3.5 w-3.5 shrink-0 text-amber-500" />
                    ) : noticeBanner.tone === 'error' ? (
                      <AlertCircle className="h-3.5 w-3.5 shrink-0" />
                    ) : null}
                    <span className="truncate">{noticeBanner.text}</span>
                  </span>
                  <button
                    type="button"
                    onClick={() => setNoticeBanner(null)}
                    className="shrink-0 opacity-70 hover:opacity-100"
                  >
                    <X className="h-3.5 w-3.5" />
                  </button>
                </div>
              )}

              {/* 已选 @提及标签与成员选择器 */}
              {isGroupConv && (mentionedUserIds.length > 0 || mentionPickerOpen) && (
                <div className="mb-2 space-y-1.5">
                  {mentionedUserIds.length > 0 && (
                    <div className="flex flex-wrap items-center gap-1.5">
                      <span className="text-[11px] text-slate-400">将 @提及：</span>
                      {mentionedUserIds.map((uid) => {
                        const p = userProfiles[uid];
                        const label = p?.nickname || p?.username || uid;
                        return (
                          <span
                            key={uid}
                            className="inline-flex items-center gap-1 rounded-full bg-indigo-50 px-2 py-0.5 text-[11px] font-medium text-indigo-700 dark:bg-indigo-950/70 dark:text-indigo-300"
                          >
                            @{label}
                            <button
                              type="button"
                              onClick={() =>
                                setMentionedUserIds((prev) => prev.filter((id) => id !== uid))
                              }
                              className="hover:text-indigo-900 dark:hover:text-white"
                            >
                              <X className="h-3 w-3" />
                            </button>
                          </span>
                        );
                      })}
                    </div>
                  )}

                  {mentionPickerOpen && (
                    <div className="flex flex-wrap items-center gap-1.5 rounded-xl border border-slate-200 bg-slate-50 p-2 dark:border-slate-800 dark:bg-slate-950/80">
                      {mentionableMembers.length === 0 ? (
                        <span className="text-[11px] text-slate-400">暂无其他群成员可 @提及</span>
                      ) : (
                        mentionableMembers.map((member) => {
                          const p = userProfiles[member.user_id];
                          const label = p?.nickname || p?.username || `用户 ${member.user_id}`;
                          const selected = mentionedUserIds.includes(member.user_id);
                          return (
                            <button
                              key={member.user_id}
                              type="button"
                              onClick={() => handleToggleMention(member.user_id, label)}
                              className={`inline-flex items-center gap-1 rounded-full px-2.5 py-1 text-[11px] font-medium transition ${
                                selected
                                  ? 'bg-indigo-600 text-white'
                                  : 'border border-slate-200 bg-white text-slate-700 hover:border-indigo-400 hover:text-indigo-600 dark:border-slate-700 dark:bg-slate-900 dark:text-slate-300'
                              }`}
                            >
                              @{label}
                            </button>
                          );
                        })
                      )}
                    </div>
                  )}
                </div>
              )}

              {/* 隐藏文件选择器 */}
              <input
                ref={imageInputRef}
                type="file"
                accept="image/*"
                multiple
                className="hidden"
                onChange={(e) => handleFileInputChange(e, 'image')}
              />
              <input
                ref={fileInputRef}
                type="file"
                multiple
                className="hidden"
                onChange={(e) => handleFileInputChange(e, 'file')}
              />

              <div className="flex items-end gap-1.5 rounded-2xl border border-slate-200 bg-slate-50/80 p-2 transition focus-within:border-indigo-500 focus-within:bg-white focus-within:ring-2 focus-within:ring-indigo-500/20 dark:border-slate-800 dark:bg-slate-950/70 dark:focus-within:border-indigo-400 dark:focus-within:bg-slate-950">
                {/* 左侧媒体与工具栏：发图片 / 发文件 / @提及 */}
                <div className="flex shrink-0 items-center gap-0.5">
                  <button
                    type="button"
                    disabled={Boolean(uploadState)}
                    onClick={() => imageInputRef.current?.click()}
                    className="inline-flex h-10 w-9 items-center justify-center rounded-xl text-slate-400 transition hover:bg-slate-200/70 hover:text-indigo-600 disabled:opacity-40 dark:hover:bg-slate-800 dark:hover:text-indigo-300"
                    title="发送图片（支持拖拽 & SHA256 秒传）"
                  >
                    <ImagePlus className="h-4.5 w-4.5" />
                  </button>

                  <button
                    type="button"
                    disabled={Boolean(uploadState)}
                    onClick={() => fileInputRef.current?.click()}
                    className="inline-flex h-10 w-9 items-center justify-center rounded-xl text-slate-400 transition hover:bg-slate-200/70 hover:text-indigo-600 disabled:opacity-40 dark:hover:bg-slate-800 dark:hover:text-indigo-300"
                    title="发送文件（支持拖拽 & SHA256 秒传）"
                  >
                    <Paperclip className="h-4.5 w-4.5" />
                  </button>

                  {isGroupConv && (
                    <button
                      type="button"
                      onClick={() => setMentionPickerOpen((prev) => !prev)}
                      className={`inline-flex h-10 w-9 items-center justify-center rounded-xl transition ${
                        mentionPickerOpen || mentionedUserIds.length > 0
                          ? 'bg-indigo-100 text-indigo-700 dark:bg-indigo-950 dark:text-indigo-300'
                          : 'text-slate-400 hover:bg-slate-200/70 hover:text-slate-700 dark:hover:bg-slate-800 dark:hover:text-slate-200'
                      }`}
                      title="@提及群成员"
                    >
                      <AtSign className="h-4 w-4" />
                    </button>
                  )}
                </div>

                <textarea
                  ref={textareaRef}
                  rows={1}
                  value={draft}
                  onChange={(e) => setDraft(e.target.value)}
                  onKeyDown={handleKeyDown}
                  placeholder={`发送消息给 ${headerTitle}... (支持拖拽图片/文件，Enter 发送)`}
                  className="max-h-36 min-h-[40px] flex-1 resize-none bg-transparent px-2 py-2 text-sm outline-none placeholder:text-slate-400 dark:placeholder:text-slate-500"
                />
                <button
                  type="button"
                  onClick={() => void handleSend()}
                  disabled={!draft.trim() || sending}
                  className="inline-flex h-10 shrink-0 items-center gap-1.5 rounded-xl bg-indigo-600 px-4 text-xs font-semibold text-white shadow-xs transition hover:bg-indigo-500 disabled:cursor-not-allowed disabled:opacity-45"
                >
                  <Send className="h-3.5 w-3.5" />
                  <span>发送</span>
                </button>
              </div>
              <div className="mt-1.5 flex items-center justify-between px-1 text-[11px] text-slate-400 dark:text-slate-500">
                <span className="inline-flex items-center gap-1">
                  <CornerDownLeft className="h-3 w-3" /> Enter 发送 · Shift + Enter 换行 · 支持拖入图片/文件
                </span>
                <span className="font-mono">
                  local_seq={activeConv.localSeq} · read_seq={activeConv.readSeq}
                </span>
              </div>
            </div>
          </div>
        </>
      )}

      {/* 图片全屏灯箱预览 */}
      <ImageLightbox image={lightboxImage} onClose={() => setLightboxImage(null)} />
    </main>
  );
}
