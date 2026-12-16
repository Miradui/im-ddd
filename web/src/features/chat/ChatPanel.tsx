import {
  useCallback,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  type ChangeEvent,
  type ClipboardEvent,
  type DragEvent,
  type KeyboardEvent,
} from 'react';
import { useVirtualizer } from '@tanstack/react-virtual';
import {
  AlertCircle,
  ArrowDown,
  ArrowLeft,
  AtSign,
  Bell,
  BellOff,
  Check,
  CheckCheck,
  CheckSquare,
  ChevronUp,
  Copy,
  CornerDownLeft,
  Forward,
  Image as ImageIcon,
  ImagePlus,
  Layers,
  Loader2,
  Megaphone,
  MessageCircle,
  PanelRightClose,
  PanelRightOpen,
  Paperclip,
  Pin,
  PinOff,
  Radio,
  Reply,
  RotateCcw,
  Send,
  Settings2,
  ShieldCheck,
  SmilePlus,
  Square,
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
  loadOlderConversationMessages,
  recallChatMessage,
  retryFailedMessage,
  saveConversationDraft,
  sendChatFileMessage,
  sendChatImageMessage,
  sendChatTextMessage,
  updateConversationSettings,
} from '@/core/runtime';
import { ForwardDetailModal, ForwardModal } from '@/features/chat/ForwardModal';
import {
  FileMessageContent,
  ImageLightbox,
  ImageMessageContent,
  type LightboxImageState,
} from '@/features/chat/MediaMessageContent';
import {
  buildReplyExt,
  collectAtMeMessages,
  extractMessagePreview,
  parseForwardBundleExt,
  parseReplyExt,
  QUICK_REACTION_EMOJIS,
  resolveQuotedOriginalStatus,
  type ForwardBundleMeta,
} from '@/features/chat/message-meta';
import { useI18n } from '@/features/shared/i18n';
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
import { useExperienceStore, type ReplyTarget } from '@/stores/experienceStore';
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
  mediaDrawerOpen: boolean;
  onToggleMediaDrawer: () => void;
  onOpenUserProfile: (userId: string) => void;
  onBackToList?: () => void;
}

export function ChatPanel({
  devToolsOpen,
  onToggleDevTools,
  groupDrawerOpen,
  onToggleGroupDrawer,
  mediaDrawerOpen,
  onToggleMediaDrawer,
  onOpenUserProfile,
  onBackToList,
}: ChatPanelProps) {
  const { t } = useI18n();
  const selfUserId = useAuthStore((s) => s.profile?.user_id ?? '');
  const status = useConnectionStore((s) => s.status);
  const gatewayId = useConnectionStore((s) => s.serverGatewayId ?? s.gatewayId);
  const dropNextPush = useConnectionStore((s) => s.dropNextPush);

  const activeConversationId = useConversationStore((s) => s.activeConversationId);
  const activeConv = useConversationStore((s) =>
    s.activeConversationId ? s.conversations[s.activeConversationId] : undefined,
  );
  const userProfiles = useConversationStore((s) => s.userProfiles);
  const memberReadSeqs = useConversationStore((s) =>
    s.activeConversationId ? s.memberReadSeqs[s.activeConversationId] : undefined,
  );
  const unreadAnchor = useConversationStore((s) =>
    s.activeConversationId ? s.unreadAnchorByConv[s.activeConversationId] : undefined,
  );
  const clearUnreadAnchor = useConversationStore((s) => s.clearUnreadAnchor);

  const isGroupConv = activeConv?.convType === 'group';
  const groupId = isGroupConv ? activeConv.peerId : null;
  const activeGroup = useSocialStore((s) => (groupId ? s.groupsById[groupId] : undefined));
  const groupMembers = useSocialStore((s) =>
    groupId ? (s.groupMembersByGroupId[groupId] ?? EMPTY_MEMBERS) : EMPTY_MEMBERS,
  );

  const reactionsByMsg = useExperienceStore((s) => s.reactionsByMsg);
  const toggleReaction = useExperienceStore((s) => s.toggleReaction);
  const friendMetaByUid = useExperienceStore((s) => s.friendMetaByUid);
  const groupMeta = useExperienceStore((s) => (groupId ? s.groupMetaById[groupId] : undefined));
  const setGroupPinnedMsg = useExperienceStore((s) => s.setGroupPinnedMsg);
  const replyTarget = useExperienceStore((s) =>
    activeConversationId ? (s.replyTargetByConv[activeConversationId] ?? null) : null,
  );
  const setReplyTarget = useExperienceStore((s) => s.setReplyTarget);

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
  const [mentionAll, setMentionAll] = useState(false);
  const [mentionPickerOpen, setMentionPickerOpen] = useState(false);

  // 上传进度与失败重试
  const [uploadState, setUploadState] = useState<{
    fileName: string;
    stage: MediaUploadStage;
    percent: number;
  } | null>(null);
  const [failedUpload, setFailedUpload] = useState<{
    file: File;
    kind?: 'image' | 'file';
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

  // 向上分页、阅读位置保持与回到底部
  const [loadingOlder, setLoadingOlder] = useState(false);
  const [hasMoreHistory, setHasMoreHistory] = useState(false);
  const [isAtBottom, setIsAtBottom] = useState(true);
  const [newBelowCount, setNewBelowCount] = useState(0);

  // 多选、转发、表情选择器、小群已读详情与 @我 索引
  const [selectMode, setSelectMode] = useState(false);
  const [selectedKeys, setSelectedKeys] = useState<string[]>([]);
  const [forwardModalState, setForwardModalState] = useState<{
    open: boolean;
    mode: 'single' | 'merged';
    messages: ChatMessage[];
  }>({ open: false, mode: 'single', messages: [] });
  const [viewingBundle, setViewingBundle] = useState<ForwardBundleMeta | null>(null);
  const [reactionPickerKey, setReactionPickerKey] = useState<string | null>(null);
  const [readDetailSeq, setReadDetailSeq] = useState<number | null>(null);
  const [atMeCursor, setAtMeCursor] = useState(0);

  const scrollParentRef = useRef<HTMLDivElement | null>(null);
  const textareaRef = useRef<HTMLTextAreaElement | null>(null);
  const imageInputRef = useRef<HTMLInputElement | null>(null);
  const fileInputRef = useRef<HTMLInputElement | null>(null);
  const dragDepthRef = useRef(0);
  const isAtBottomRef = useRef(true);
  const prevTailKeyRef = useRef<string>('');
  const prevConvIdRef = useRef<string | null>(null);
  const prependAnchorRef = useRef<{ scrollHeight: number; scrollTop: number } | null>(null);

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
  const isSmallGroup = isGroupConv && !isReadFanout && (activeGroup?.member_count ?? groupMembers.length) <= 50;

  const virtualizer = useVirtualizer({
    count: messages.length,
    getScrollElement: () => scrollParentRef.current,
    estimateSize: () => 88,
    overscan: 8,
    getItemKey: (index) => {
      const msg = messages[index];
      return msg ? `${msg.senderId}:${msg.clientMsgId || msg.localKey}` : index;
    },
  });

  // 首个未读消息索引（用于在长会话中渲染未读分割线）
  const firstUnreadIndex = useMemo(() => {
    if (!unreadAnchor || unreadAnchor.unreadCount <= 0) return -1;
    return messages.findIndex(
      (m) => m.seq > unreadAnchor.readSeq && m.senderId !== selfUserId && m.status !== 'recalled',
    );
  }, [messages, unreadAnchor, selfUserId]);

  const atMeMessages = useMemo(
    () => (isGroupConv ? collectAtMeMessages(messages, selfUserId) : []),
    [isGroupConv, messages, selfUserId],
  );

  // 每 15 秒刷新当前时间，使 2 分钟撤回窗口按钮自然更新
  useEffect(() => {
    const timer = setInterval(() => setNowMs(Date.now()), 15_000);
    return () => clearInterval(timer);
  }, []);

  // 自动淡出非错误提示条
  useEffect(() => {
    if (!noticeBanner || noticeBanner.tone === 'error') {
      return;
    }
    const timer = setTimeout(() => setNoticeBanner(null), 4_000);
    return () => clearTimeout(timer);
  }, [noticeBanner]);

  // 切换会话：恢复该会话独立草稿，隔离未读计数与多选态
  useEffect(() => {
    if (prevConvIdRef.current !== activeConversationId) {
      prevConvIdRef.current = activeConversationId;
      const storedDraft = activeConversationId
        ? (useConversationStore.getState().conversations[activeConversationId]?.draft ?? '')
        : '';
      setDraft(storedDraft);
      setMentionedUserIds([]);
      setMentionAll(false);
      setMentionPickerOpen(false);
      setConfirmClearOpen(false);
      setIsDragOver(false);
      setSelectMode(false);
      setSelectedKeys([]);
      setReactionPickerKey(null);
      setReadDetailSeq(null);
      setNewBelowCount(0);
      setAtMeCursor(0);
      setFailedUpload(null);
      isAtBottomRef.current = true;
      setIsAtBottom(true);
      prevTailKeyRef.current = '';
      dragDepthRef.current = 0;
      if (activeConversationId) {
        textareaRef.current?.focus();
      }
    }
  }, [activeConversationId]);

  // 判断顶部是否还有更早的可见历史消息
  useEffect(() => {
    if (!activeConv || messages.length === 0) {
      setHasMoreHistory(false);
      return;
    }
    const firstCommitted = messages.find((m) => m.seq > 0);
    const floor = activeConv.minVisibleSeq ?? 0;
    setHasMoreHistory(Boolean(firstCommitted && firstCommitted.seq > floor + 1));
  }, [activeConv, messages]);

  // 向上分页插入旧消息后，保持原阅读位置不跳动
  useLayoutEffect(() => {
    const anchor = prependAnchorRef.current;
    const container = scrollParentRef.current;
    if (anchor && container) {
      const delta = container.scrollHeight - anchor.scrollHeight;
      if (delta > 0) {
        container.scrollTop = anchor.scrollTop + delta;
      }
      prependAnchorRef.current = null;
    }
  }, [messages.length]);

  const scrollToBottom = useCallback(
    (behavior: 'auto' | 'smooth' = 'smooth') => {
      const container = scrollParentRef.current;
      if (!container) return;
      if (messages.length > 0) {
        virtualizer.scrollToIndex(messages.length - 1, { align: 'end' });
      }
      requestAnimationFrame(() => {
        if (!scrollParentRef.current) return;
        scrollParentRef.current.scrollTo({
          top: scrollParentRef.current.scrollHeight,
          behavior,
        });
      });
      isAtBottomRef.current = true;
      setIsAtBottom(true);
      setNewBelowCount(0);
      if (activeConversationId) {
        clearUnreadAnchor(activeConversationId);
      }
    },
    [messages.length, virtualizer, activeConversationId, clearUnreadAnchor],
  );

  // 新消息到达时：仅在当前处于底部或本人发送时自动滚动；上翻历史或定位原文期间保持阅读位置稳定
  useEffect(() => {
    const tail = messages.at(-1);
    const tailKey = tail ? `${tail.senderId}:${tail.clientMsgId}:${tail.seq}` : '';
    if (!tail || !tailKey) {
      prevTailKeyRef.current = '';
      return;
    }
    const prevKey = prevTailKeyRef.current;
    prevTailKeyRef.current = tailKey;

    if (!prevKey) {
      if (!highlightedMsgId) {
        scrollToBottom('auto');
      }
      return;
    }
    if (prevKey === tailKey) return;

    if (highlightedMsgId) {
      if (tail.senderId !== selfUserId) {
        setNewBelowCount((c) => c + 1);
      }
      return;
    }

    if (isAtBottomRef.current || tail.senderId === selfUserId) {
      scrollToBottom('smooth');
    } else {
      setNewBelowCount((c) => c + 1);
    }
  }, [messages, highlightedMsgId, selfUserId, scrollToBottom]);

  // 搜索跳转 / 引用定位高亮
  useEffect(() => {
    if (!highlightedMsgId) return;
    const idx = messages.findIndex((m) => m.msgId === highlightedMsgId);
    if (idx >= 0) {
      isAtBottomRef.current = false;
      setIsAtBottom(false);
      virtualizer.scrollToIndex(idx, { align: 'center' });
    }
    const timer = setTimeout(() => {
      setHighlightedMsgId(null);
    }, 3000);
    return () => clearTimeout(timer);
  }, [highlightedMsgId, messages, virtualizer, setHighlightedMsgId]);

  // Esc 取消多选、引用或弹窗
  useEffect(() => {
    const onKey = (e: globalThis.KeyboardEvent) => {
      if (e.key !== 'Escape') return;
      if (reactionPickerKey) {
        setReactionPickerKey(null);
      } else if (readDetailSeq !== null) {
        setReadDetailSeq(null);
      } else if (selectMode) {
        setSelectMode(false);
        setSelectedKeys([]);
      } else if (activeConversationId && replyTarget) {
        setReplyTarget(activeConversationId, null);
      }
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [reactionPickerKey, readDetailSeq, selectMode, activeConversationId, replyTarget, setReplyTarget]);

  const handleLoadOlder = useCallback(async () => {
    if (!activeConv || loadingOlder || !hasMoreHistory) return;
    const firstCommitted = messages.find((m) => m.seq > 0);
    if (!firstCommitted || firstCommitted.seq <= 1) {
      setHasMoreHistory(false);
      return;
    }
    const container = scrollParentRef.current;
    if (container) {
      prependAnchorRef.current = {
        scrollHeight: container.scrollHeight,
        scrollTop: container.scrollTop,
      };
    }
    setLoadingOlder(true);
    try {
      const res = await loadOlderConversationMessages(
        activeConv.conversationId,
        firstCommitted.seq,
        50,
      );
      setHasMoreHistory(res.hasMore);
    } finally {
      setLoadingOlder(false);
    }
  }, [activeConv, loadingOlder, hasMoreHistory, messages]);

  const handleScroll = () => {
    const el = scrollParentRef.current;
    if (!el) return;
    const distFromBottom = el.scrollHeight - el.scrollTop - el.clientHeight;
    const nearBottom = distFromBottom < 80;
    isAtBottomRef.current = nearBottom;
    setIsAtBottom(nearBottom);
    if (nearBottom) {
      setNewBelowCount(0);
    }
    if (el.scrollTop < 48 && hasMoreHistory && !loadingOlder) {
      void handleLoadOlder();
    }
  };

  const resolveSenderDisplayName = useCallback(
    (msg: ChatMessage): string => {
      if (msg.senderId === selfUserId) {
        const selfGroupNick = groupId ? groupMeta?.nickByUid?.[selfUserId] : undefined;
        return selfGroupNick || '我';
      }
      const groupNick = groupId ? groupMeta?.nickByUid?.[msg.senderId] : undefined;
      if (groupNick) return groupNick;
      const remark = friendMetaByUid[msg.senderId]?.remark;
      if (remark) return remark;
      const senderProfile = userProfiles[msg.senderId];
      return (
        senderProfile?.nickname ||
        senderProfile?.username ||
        (isGroupConv ? `用户 ${msg.senderId}` : activeConv?.title || `用户 ${msg.senderId}`)
      );
    },
    [selfUserId, groupId, groupMeta?.nickByUid, friendMetaByUid, userProfiles, isGroupConv, activeConv?.title],
  );

  const handleDraftChange = (nextVal: string) => {
    setDraft(nextVal);
    if (activeConversationId) {
      saveConversationDraft(activeConversationId, nextVal);
    }
  };

  const handleToggleMention = (userId: string, label: string) => {
    setMentionedUserIds((prev) => {
      if (prev.includes(userId)) {
        return prev.filter((id) => id !== userId);
      }
      const nextDraft = draft.includes(`@${label}`)
        ? draft
        : `${draft}${draft && !draft.endsWith(' ') ? ' ' : ''}@${label} `;
      handleDraftChange(nextDraft);
      return [...prev, userId];
    });
    setMentionPickerOpen(false);
    textareaRef.current?.focus();
  };

  const handleToggleMentionAll = () => {
    setMentionAll((prev) => {
      const next = !prev;
      if (next && !draft.includes('@所有人')) {
        handleDraftChange(`${draft}${draft && !draft.endsWith(' ') ? ' ' : ''}@所有人 `);
      }
      return next;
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
    const convId = activeConv.conversationId;
    const mentionsToSend = isGroupConv ? [...mentionedUserIds] : [];
    const sendMentionAll = isGroupConv && mentionAll;
    const ext = replyTarget ? buildReplyExt(replyTarget) : undefined;
    const prevDraft = draft;
    const prevReply = replyTarget;

    handleDraftChange('');
    setMentionedUserIds([]);
    setMentionAll(false);
    setMentionPickerOpen(false);
    if (prevReply) {
      setReplyTarget(convId, null);
    }
    setSending(true);
    try {
      await sendChatTextMessage(convId, activeConv.convType, activeConv.peerId, text, {
        ...(mentionsToSend.length > 0 ? { mentionedUserIds: mentionsToSend } : {}),
        ...(sendMentionAll ? { mentionAll: true } : {}),
        ...(ext ? { ext } : {}),
      });
    } catch (err) {
      if (useConversationStore.getState().activeConversationId !== convId) return;
      if (!textareaRef.current?.value) {
        handleDraftChange(prevDraft);
        setMentionedUserIds(mentionsToSend);
        setMentionAll(sendMentionAll);
        if (prevReply) setReplyTarget(convId, prevReply);
      }
      setNoticeBanner({
        tone: 'error',
        text: err instanceof Error ? err.message : '保存待发消息失败',
      });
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

  const handlePaste = (e: ClipboardEvent<HTMLTextAreaElement>) => {
    if (!activeConv || uploadState) return;
    const items = Array.from(e.clipboardData?.items ?? []);
    const imageFiles: File[] = [];
    for (const item of items) {
      if (item.kind === 'file' && item.type.startsWith('image/')) {
        const blob = item.getAsFile();
        if (blob) {
          const ext = blob.type.split('/')[1]?.replace(/[^a-z0-9]/gi, '') || 'png';
          const named = new File([blob], blob.name || `pasted-image-${Date.now()}.${ext}`, {
            type: blob.type || 'image/png',
          });
          imageFiles.push(named);
        }
      }
    }
    if (imageFiles.length > 0) {
      e.preventDefault();
      void handleUploadFiles(imageFiles, 'image');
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
    setFailedUpload(null);
    const owner = getIMClient();
    const replyExt = replyTarget ? buildReplyExt(replyTarget) : undefined;
    for (const file of files) {
      if (owner !== getIMClient()) return;
      const isImage = forceKind === 'image' || (!forceKind && file.type.startsWith('image/'));
      setUploadState({ fileName: file.name || '文件', stage: 'hashing', percent: 5 });
      try {
        const onStage = (stage: MediaUploadStage) => {
          setUploadState((prev) => ({
            fileName: file.name || (isImage ? '图片' : '文件'),
            stage,
            percent:
              stage === 'hashing'
                ? 10
                : stage === 'presigning'
                  ? 25
                  : stage === 'completing'
                    ? 95
                    : stage === 'done'
                      ? 100
                      : prev?.percent ?? 30,
          }));
        };
        const onPct = (pct: number) => {
          const scaled = Math.min(94, Math.max(25, Math.round(25 + pct * 0.7)));
          setUploadState((prev) => (prev ? { ...prev, percent: scaled } : prev));
        };

        const res = isImage
          ? await sendChatImageMessage(
              activeConv.conversationId,
              activeConv.convType,
              activeConv.peerId,
              file,
              onStage,
              onPct,
              replyExt,
            )
          : await sendChatFileMessage(
              activeConv.conversationId,
              activeConv.convType,
              activeConv.peerId,
              file,
              onStage,
              onPct,
              replyExt,
            );

        if (owner !== getIMClient()) return;
        if (replyTarget && activeConversationId) {
          setReplyTarget(activeConversationId, null);
        }
        if (res.instantHit) {
          setNoticeBanner({
            tone: 'instant',
            text: `SHA256 秒传命中 ⚡ 已免上传直接发送「${file.name}」`,
          });
        }
      } catch (err) {
        if (owner !== getIMClient() || (err instanceof DOMException && err.name === 'AbortError')) return;
        setFailedUpload({ file, kind: forceKind });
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

  const handleStartReply = (msg: ChatMessage) => {
    if (!activeConversationId) return;
    const target: ReplyTarget = {
      msgId: msg.msgId,
      seq: msg.seq,
      senderId: msg.senderId,
      senderName: resolveSenderDisplayName(msg),
      msgType: msg.msgType,
      preview: extractMessagePreview(msg),
    };
    setReplyTarget(activeConversationId, target);
    textareaRef.current?.focus();
  };

  const handleJumpToQuoted = async (reply: ReplyTarget) => {
    if (!activeConv) return;
    const client = getIMClient();
    const resolved = resolveQuotedOriginalStatus({
      reply,
      messages,
      minVisibleSeq: activeConv.minVisibleSeq,
      isRecalled: (seq) => client.isRecalled(activeConv.conversationId, seq),
    });
    if (resolved.status === 'recalled') {
      setNoticeBanner({ tone: 'info', text: t('recalledOriginal') });
      return;
    }
    if (resolved.status === 'cleared') {
      setNoticeBanner({ tone: 'info', text: t('clearedOriginal') });
      return;
    }
    if (resolved.status === 'visible' && resolved.target?.msgId) {
      setHighlightedMsgId(resolved.target.msgId);
      return;
    }

    // 原消息在更早的历史页中：自动向上补拉直至包含 reply.seq（最多 5 页防止过长）
    if (reply.seq > 0) {
      let currentMsgs = useMessageStore.getState().byConversation[activeConv.conversationId] ?? [];
      for (let attempt = 0; attempt < 5; attempt += 1) {
        const found = currentMsgs.find((m) => m.seq === reply.seq || (reply.msgId && m.msgId === reply.msgId));
        if (found) {
          if (found.status === 'recalled') {
            setNoticeBanner({ tone: 'info', text: t('recalledOriginal') });
          } else if (found.msgId) {
            setHighlightedMsgId(found.msgId);
          }
          return;
        }
        const oldest = currentMsgs.find((m) => m.seq > 0);
        if (!oldest || oldest.seq <= reply.seq) break;
        const res = await loadOlderConversationMessages(activeConv.conversationId, oldest.seq, 50);
        if (res.loaded === 0) break;
        currentMsgs = useMessageStore.getState().byConversation[activeConv.conversationId] ?? [];
      }
      const afterLoad = currentMsgs.find((m) => m.seq === reply.seq || (reply.msgId && m.msgId === reply.msgId));
      if (afterLoad && afterLoad.status !== 'recalled' && afterLoad.msgId) {
        setHighlightedMsgId(afterLoad.msgId);
        return;
      }
    }
    setNoticeBanner({ tone: 'info', text: t('unavailableOriginal') });
  };

  const handleToggleSelectRow = (rowKey: string) => {
    setSelectedKeys((prev) =>
      prev.includes(rowKey) ? prev.filter((k) => k !== rowKey) : [...prev, rowKey],
    );
  };

  const selectedMessages = useMemo(() => {
    if (selectedKeys.length === 0) return [];
    const set = new Set(selectedKeys);
    return messages.filter((m) => set.has(`${m.senderId}:${m.clientMsgId || m.localKey}`));
  }, [messages, selectedKeys]);

  const handleCopySelected = async () => {
    if (selectedMessages.length === 0) return;
    const text = selectedMessages
      .filter((m) => m.status !== 'recalled')
      .map((m) => `${resolveSenderDisplayName(m)} (${formatMessageTime(m.createdAtMs)}): ${extractMessagePreview(m)}`)
      .join('\n');
    try {
      await navigator.clipboard.writeText(text);
      setNoticeBanner({ tone: 'info', text: `已复制 ${selectedMessages.length} 条消息文本` });
    } catch {
      setNoticeBanner({ tone: 'error', text: '复制到剪贴板失败' });
    }
  };

  const handleJumpAtMe = () => {
    if (atMeMessages.length === 0) return;
    const idx = atMeCursor % atMeMessages.length;
    const target = atMeMessages[atMeMessages.length - 1 - idx];
    if (target?.msgId) {
      setHighlightedMsgId(target.msgId);
    }
    setAtMeCursor((c) => c + 1);
  };

  const peerRemark = !isGroupConv && activeConv?.peerId ? friendMetaByUid[activeConv.peerId]?.remark : undefined;
  const headerTitle = isGroupConv
    ? activeGroup?.name || activeConv?.title || `群聊 ${activeConv?.peerId}`
    : peerRemark || activeConv?.title || activeConv?.username || `用户 ${activeConv?.peerId}`;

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

  const virtualItems = virtualizer.getVirtualItems();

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
            自动区分图片与文件 · 支持粘贴截图、SHA256 秒传与 MinIO 预签名直传
          </p>
        </div>
      )}

      {/* 顶部栏 */}
      <header className="relative flex h-16 shrink-0 items-center justify-between gap-2 border-b border-slate-200/85 bg-white/90 px-3 backdrop-blur-md sm:px-5 dark:border-slate-800/85 dark:bg-slate-900/85">
        {activeConv ? (
          <div className="flex min-w-0 items-center gap-2.5 sm:gap-3">
            {onBackToList && (
              <button
                type="button"
                onClick={onBackToList}
                className="inline-flex h-8 w-8 shrink-0 items-center justify-center rounded-lg text-slate-500 hover:bg-slate-100 md:hidden dark:text-slate-400 dark:hover:bg-slate-800"
                title="返回会话列表"
              >
                <ArrowLeft className="h-4 w-4" />
              </button>
            )}
            <button
              type="button"
              onClick={() => {
                if (!isGroupConv && activeConv.peerId) {
                  onOpenUserProfile(activeConv.peerId);
                } else if (isGroupConv) {
                  onToggleGroupDrawer();
                }
              }}
              className={`flex h-9 w-9 shrink-0 items-center justify-center rounded-xl bg-gradient-to-br text-sm font-bold text-white shadow-2xs transition hover:opacity-90 ${
                isReadFanout
                  ? 'from-violet-600 to-fuchsia-600'
                  : getAvatarGradient(activeConv.peerId || activeConv.conversationId)
              }`}
              title={isGroupConv ? '查看群资料与管理' : '查看对方资料卡'}
            >
              {isGroupConv ? <Users className="h-4.5 w-4.5" /> : getAvatarInitial(headerTitle)}
            </button>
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
                    <span
                      className={`hidden items-center gap-1 rounded-full px-2 py-0.5 text-[10px] font-bold sm:inline-flex ${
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
                <span className="hidden opacity-40 md:inline">·</span>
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
          {activeConv && (
            <div className="relative flex items-center gap-0.5 rounded-xl border border-slate-200/80 bg-slate-50/80 p-0.5 dark:border-slate-800 dark:bg-slate-950/70">
              <button
                type="button"
                onClick={onToggleMediaDrawer}
                className={`inline-flex h-7 w-7 items-center justify-center rounded-lg transition ${
                  mediaDrawerOpen
                    ? 'bg-indigo-100 text-indigo-700 dark:bg-indigo-950/70 dark:text-indigo-300'
                    : 'text-slate-500 hover:bg-white hover:text-slate-800 dark:text-slate-400 dark:hover:bg-slate-800 dark:hover:text-slate-200'
                }`}
                title={t('mediaGallery')}
              >
                <ImageIcon className="h-3.5 w-3.5" />
              </button>

              <button
                type="button"
                onClick={() => {
                  setSelectMode((v) => !v);
                  setSelectedKeys([]);
                }}
                className={`inline-flex h-7 w-7 items-center justify-center rounded-lg transition ${
                  selectMode
                    ? 'bg-indigo-100 text-indigo-700 dark:bg-indigo-950/70 dark:text-indigo-300'
                    : 'text-slate-500 hover:bg-white hover:text-slate-800 dark:text-slate-400 dark:hover:bg-slate-800 dark:hover:text-slate-200'
                }`}
                title="多选消息（批量转发/复制）"
              >
                <CheckSquare className="h-3.5 w-3.5" />
              </button>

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

          {isGroupConv && (
            <button
              type="button"
              onClick={onToggleGroupDrawer}
              className={`inline-flex items-center gap-1.5 rounded-xl border px-2.5 py-1.5 text-xs font-medium transition ${
                groupDrawerOpen
                  ? 'border-indigo-500/40 bg-indigo-50 text-indigo-700 dark:border-indigo-500/40 dark:bg-indigo-950/60 dark:text-indigo-300'
                  : 'border-slate-200 bg-white text-slate-600 hover:bg-slate-100 dark:border-slate-800 dark:bg-slate-900 dark:text-slate-300 dark:hover:bg-slate-800'
              }`}
              title="打开或关闭群管理抽屉"
            >
              <Settings2 className="h-3.5 w-3.5" />
              <span className="hidden sm:inline">{t('groupManage')}</span>
            </button>
          )}

          <div
            className={`hidden items-center gap-2 rounded-full border px-3 py-1 text-xs font-medium xl:inline-flex ${statusMeta.badgeClass}`}
            title={`当前接入节点: ${gatewayId}`}
          >
            <span className={`h-2 w-2 rounded-full ${statusMeta.dotClass}`} />
            <span>{statusMeta.shortLabel}</span>
            <span className="opacity-50">·</span>
            <span className="font-mono font-semibold">{gatewayId}</span>
          </div>

          <button
            type="button"
            onClick={onToggleDevTools}
            className={`relative inline-flex items-center gap-1.5 rounded-xl border px-2.5 py-1.5 text-xs font-medium transition ${
              devToolsOpen
                ? 'border-indigo-500/40 bg-indigo-50 text-indigo-700 dark:border-indigo-500/40 dark:bg-indigo-950/60 dark:text-indigo-300'
                : 'border-slate-200 bg-white text-slate-600 hover:bg-slate-100 dark:border-slate-800 dark:bg-slate-900 dark:text-slate-300 dark:hover:bg-slate-800'
            }`}
            title={devToolsOpen ? '收起 IM DevTools (⌘⇧D)' : '展开 IM DevTools (⌘⇧D)'}
          >
            {devToolsOpen ? (
              <PanelRightClose className="h-4 w-4" />
            ) : (
              <PanelRightOpen className="h-4 w-4" />
            )}
            <span className="hidden sm:inline">{t('devTools')}</span>
            {dropNextPush && (
              <span
                className="h-2 w-2 animate-ping rounded-full bg-amber-500"
                title="已开启丢弃下一条 Push 测试开关"
              />
            )}
          </button>
        </div>
      </header>

      {/* 群公告与群置顶消息条 */}
      {isGroupConv && (groupMeta?.announcement || groupMeta?.pinnedMsg) && (
        <div className="shrink-0 space-y-1 border-b border-slate-200/70 bg-white/80 px-4 py-2 text-xs dark:border-slate-800/70 dark:bg-slate-900/70">
          {groupMeta?.announcement && (
            <div className="flex items-center justify-between gap-2 rounded-lg bg-amber-50/80 px-3 py-1.5 text-amber-900 dark:bg-amber-950/40 dark:text-amber-200">
              <div className="flex min-w-0 items-center gap-1.5">
                <Megaphone className="h-3.5 w-3.5 shrink-0 text-amber-500" />
                <span className="font-semibold shrink-0">群公告：</span>
                <span className="truncate">{groupMeta.announcement.text}</span>
              </div>
              <span className="shrink-0 text-[10px] opacity-70">
                {groupMeta.announcement.updatedByName}
              </span>
            </div>
          )}
          {groupMeta?.pinnedMsg && (
            <div className="flex items-center justify-between gap-2 rounded-lg bg-indigo-50/70 px-3 py-1.5 text-indigo-900 dark:bg-indigo-950/40 dark:text-indigo-200">
              <button
                type="button"
                onClick={() =>
                  void handleJumpToQuoted({
                    msgId: groupMeta.pinnedMsg!.msgId,
                    seq: groupMeta.pinnedMsg!.seq,
                    senderId: '',
                    senderName: groupMeta.pinnedMsg!.senderName,
                    msgType: 'text',
                    preview: groupMeta.pinnedMsg!.preview,
                  })
                }
                className="flex min-w-0 flex-1 items-center gap-1.5 text-left hover:underline"
              >
                <Pin className="h-3.5 w-3.5 shrink-0 text-indigo-500" />
                <span className="shrink-0 font-semibold">置顶：</span>
                <span className="truncate">
                  {groupMeta.pinnedMsg.senderName}: {groupMeta.pinnedMsg.preview}
                </span>
              </button>
              {isGroupAdminOrOwner && groupId && (
                <button
                  type="button"
                  onClick={() => setGroupPinnedMsg(groupId, undefined)}
                  className="shrink-0 rounded p-0.5 text-indigo-500 hover:bg-indigo-100 dark:hover:bg-indigo-900/50"
                  title={t('unpinMsg')}
                >
                  <X className="h-3.5 w-3.5" />
                </button>
              )}
            </div>
          )}
        </div>
      )}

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
            支持引用回复、单条/合并转发、虚拟滚动与向上分页、粘贴截图与 SHA256 秒传、{' '}
            <kbd className="rounded bg-slate-200/80 px-1.5 py-0.5 font-mono text-[10px] dark:bg-slate-800">
              ⌘K / Ctrl+K
            </kbd>{' '}
            全局历史消息检索以及跨 Gateway 节点保序同步。
          </p>
        </div>
      ) : (
        <>
          <div className="relative flex flex-1 flex-col overflow-hidden">
            {/* @我 聚合快捷跳转浮标 */}
            {atMeMessages.length > 0 && (
              <button
                type="button"
                onClick={handleJumpAtMe}
                className="absolute top-3 right-5 z-20 inline-flex items-center gap-1.5 rounded-full border border-amber-300 bg-amber-50/95 px-3 py-1 text-xs font-semibold text-amber-800 shadow-md transition hover:bg-amber-100 dark:border-amber-700 dark:bg-amber-950/90 dark:text-amber-200"
              >
                <AtSign className="h-3.5 w-3.5" />
                <span>有人@我 ({atMeMessages.length})</span>
              </button>
            )}

            <div
              ref={scrollParentRef}
              onScroll={handleScroll}
              className="flex-1 overflow-y-auto px-3 py-4 sm:px-5 sm:py-5"
            >
              {isLoading && messages.length === 0 ? (
                <div className="flex h-full items-center justify-center gap-2 text-xs text-slate-500">
                  <Loader2 className="h-4 w-4 animate-spin text-indigo-500" />
                  正在加载历史消息...
                </div>
              ) : messages.length === 0 ? (
                <div className="flex h-full flex-col items-center justify-center text-center">
                  <p className="rounded-full border border-slate-200/80 bg-white px-4 py-1.5 text-xs text-slate-500 shadow-2xs dark:border-slate-800 dark:bg-slate-900 dark:text-slate-400">
                    已建立会话 <code className="font-mono font-semibold">{activeConv.conversationId}</code>，发送文字或粘贴/拖入图片文件开始聊天吧
                  </p>
                </div>
              ) : (
                <div className="mx-auto max-w-3xl">
                  {/* 顶部向上分页触发条 */}
                  <div className="mb-3 flex justify-center">
                    {hasMoreHistory ? (
                      <button
                        type="button"
                        disabled={loadingOlder}
                        onClick={() => void handleLoadOlder()}
                        className="inline-flex items-center gap-1.5 rounded-full border border-slate-200 bg-white px-3.5 py-1 text-[11px] font-medium text-slate-600 shadow-2xs transition hover:border-indigo-300 hover:text-indigo-600 disabled:opacity-60 dark:border-slate-800 dark:bg-slate-900 dark:text-slate-300"
                      >
                        {loadingOlder ? (
                          <Loader2 className="h-3 w-3 animate-spin text-indigo-500" />
                        ) : (
                          <ChevronUp className="h-3 w-3" />
                        )}
                        <span>{loadingOlder ? t('loadingOlder') : t('loadOlder')}</span>
                      </button>
                    ) : (
                      <span className="text-[11px] text-slate-400 dark:text-slate-500">
                        {t('noMoreHistory')}
                      </span>
                    )}
                  </div>

                  {/* 虚拟列表容器 */}
                  <div
                    style={{
                      height: `${virtualizer.getTotalSize()}px`,
                      width: '100%',
                      position: 'relative',
                    }}
                  >
                    {virtualItems.map((vItem) => {
                      const msg = messages[vItem.index];
                      if (!msg) return null;
                      const rowKey = `${msg.senderId}:${msg.clientMsgId || msg.localKey}`;
                      const isHighlighted = Boolean(highlightedMsgId && msg.msgId === highlightedMsgId);
                      const showUnreadDivider = vItem.index === firstUnreadIndex;

                      const isMine = msg.senderId === selfUserId;
                      const senderProfile = userProfiles[msg.senderId];
                      const senderName = resolveSenderDisplayName(msg);
                      const isReadByPeer =
                        !isGroupConv &&
                        isMine &&
                        msg.status === 'sent' &&
                        msg.seq > 0 &&
                        activeConv.peerReadSeq >= msg.seq;
                      const errorReason = msg.errorReason ?? msg.errorMessage;
                      const mentionsSelf = Boolean(
                        !isMine && (msg.mentionAll || msg.mentionedUserIds?.includes(selfUserId)),
                      );
                      const isImageMsg = msg.msgType === 'image' && Boolean(msg.image);
                      const isFileMsg = msg.msgType === 'file' && Boolean(msg.file);
                      const replyMeta = parseReplyExt(msg.ext);
                      const forwardBundle = parseForwardBundleExt(msg.ext);
                      const msgKey = msg.msgId && msg.msgId !== '0' ? msg.msgId : rowKey;
                      const reactions = reactionsByMsg[msgKey] ?? {};
                      const reactionEntries = Object.entries(reactions).filter(([, u]) => u.length > 0);
                      const isSelected = selectedKeys.includes(rowKey);

                      const withinRecallWindow = nowMs - msg.createdAtMs <= RECALL_WINDOW_MS;
                      const canRecall =
                        msg.status === 'sent' &&
                        Boolean(msg.msgId && msg.msgId !== '0') &&
                        ((isMine && withinRecallWindow) || isGroupAdminOrOwner);

                      const smallGroupReaders =
                        isSmallGroup && isMine && msg.status === 'sent' && msg.seq > 0 && memberReadSeqs
                          ? Object.entries(memberReadSeqs)
                              .filter(([uid, seq]) => uid !== selfUserId && seq >= msg.seq)
                              .map(([uid]) => uid)
                          : [];

                      return (
                        <div
                          key={vItem.key}
                          data-index={vItem.index}
                          ref={virtualizer.measureElement}
                          style={{
                            position: 'absolute',
                            top: 0,
                            left: 0,
                            width: '100%',
                            transform: `translateY(${vItem.start}px)`,
                          }}
                          className="pb-3"
                        >
                          {showUnreadDivider && (
                            <div className="my-2 flex items-center gap-3 text-[11px] font-medium text-indigo-600 dark:text-indigo-400">
                              <div className="h-px flex-1 bg-indigo-200 dark:bg-indigo-800/70" />
                              <span className="rounded-full bg-indigo-50 px-2.5 py-0.5 dark:bg-indigo-950/70">
                                {t('unreadDivider')}（{unreadAnchor?.unreadCount} 条）
                              </span>
                              <div className="h-px flex-1 bg-indigo-200 dark:bg-indigo-800/70" />
                            </div>
                          )}

                          {msg.status === 'recalled' ? (
                            <div className="my-0.5 flex justify-center">
                              <span className="inline-flex items-center gap-1.5 rounded-full bg-slate-200/75 px-3 py-1 text-[11px] text-slate-500 dark:bg-slate-800/80 dark:text-slate-400">
                                <Undo2 className="h-3 w-3 opacity-70" />
                                <span>{renderRecalledLabel(msg)}</span>
                                {msg.seq > 0 && (
                                  <span className="font-mono text-[10px] opacity-60">#{msg.seq}</span>
                                )}
                              </span>
                            </div>
                          ) : (
                            <div
                              className={`group/msg flex items-end gap-2.5 rounded-2xl p-1 transition ${
                                isMine ? 'justify-end' : 'justify-start'
                              } ${
                                isHighlighted
                                  ? 'bg-amber-100/70 ring-2 ring-amber-400/70 dark:bg-amber-950/40 dark:ring-amber-500/50'
                                  : isSelected
                                    ? 'bg-indigo-50/80 ring-1 ring-indigo-300 dark:bg-indigo-950/40 dark:ring-indigo-700'
                                    : ''
                              }`}
                            >
                              {selectMode && (
                                <button
                                  type="button"
                                  onClick={() => handleToggleSelectRow(rowKey)}
                                  className="mb-2 shrink-0 text-indigo-600 dark:text-indigo-400"
                                  title="选中/取消选中"
                                >
                                  {isSelected ? (
                                    <CheckSquare className="h-4 w-4" />
                                  ) : (
                                    <Square className="h-4 w-4 text-slate-400" />
                                  )}
                                </button>
                              )}

                              {!isMine && (
                                <button
                                  type="button"
                                  onClick={() => onOpenUserProfile(msg.senderId)}
                                  className={`mb-1 flex h-8 w-8 shrink-0 items-center justify-center rounded-xl bg-gradient-to-br text-xs font-bold text-white shadow-2xs transition hover:scale-105 ${getAvatarGradient(msg.senderId || activeConv.peerId)}`}
                                  title={`查看 ${senderName} 资料卡`}
                                >
                                  {getAvatarInitial(senderName)}
                                </button>
                              )}

                              <div
                                className={`flex max-w-[78%] flex-col ${isMine ? 'items-end' : 'items-start'}`}
                              >
                                {isGroupConv && !isMine && (
                                  <div className="mb-1 flex items-center gap-1.5 px-1">
                                    <button
                                      type="button"
                                      onClick={() => onOpenUserProfile(msg.senderId)}
                                      className="text-[11px] font-semibold text-slate-600 hover:text-indigo-600 dark:text-slate-300 dark:hover:text-indigo-400"
                                    >
                                      {senderName}
                                    </button>
                                    {senderProfile?.username && (
                                      <span className="font-mono text-[10px] text-slate-400">
                                        @{senderProfile.username}
                                      </span>
                                    )}
                                    {mentionsSelf && (
                                      <span className="rounded bg-amber-100 px-1.5 py-0.2 text-[10px] font-bold text-amber-700 dark:bg-amber-950/70 dark:text-amber-300">
                                        {msg.mentionAll ? '@所有人' : '@了你'}
                                      </span>
                                    )}
                                  </div>
                                )}

                                <div
                                  className={`flex items-center gap-1.5 ${isMine ? 'flex-row' : 'flex-row-reverse'}`}
                                >
                                  {/* 悬停快捷操作栏：引用 / 转发 / 表情回应 / 置顶(群管理) / 撤回 */}
                                  {!selectMode && msg.status === 'sent' && (
                                    <div className="relative flex shrink-0 items-center gap-0.5 rounded-lg border border-slate-200/80 bg-white/95 p-0.5 opacity-0 shadow-2xs transition focus-within:opacity-100 group-hover/msg:opacity-100 dark:border-slate-700 dark:bg-slate-800/95">
                                      <button
                                        type="button"
                                        onClick={() => handleStartReply(msg)}
                                        className="rounded p-1 text-slate-500 hover:bg-slate-100 hover:text-indigo-600 dark:text-slate-400 dark:hover:bg-slate-700"
                                        title={t('reply')}
                                      >
                                        <Reply className="h-3 w-3" />
                                      </button>
                                      <button
                                        type="button"
                                        onClick={() =>
                                          setForwardModalState({
                                            open: true,
                                            mode: 'single',
                                            messages: [msg],
                                          })
                                        }
                                        className="rounded p-1 text-slate-500 hover:bg-slate-100 hover:text-indigo-600 dark:text-slate-400 dark:hover:bg-slate-700"
                                        title={t('forward')}
                                      >
                                        <Forward className="h-3 w-3" />
                                      </button>
                                      <button
                                        type="button"
                                        onClick={() =>
                                          setReactionPickerKey((prev) =>
                                            prev === msgKey ? null : msgKey,
                                          )
                                        }
                                        className="rounded p-1 text-slate-500 hover:bg-slate-100 hover:text-amber-500 dark:text-slate-400 dark:hover:bg-slate-700"
                                        title={t('react')}
                                      >
                                        <SmilePlus className="h-3 w-3" />
                                      </button>
                                      {isGroupAdminOrOwner && groupId && msg.msgId && (
                                        <button
                                          type="button"
                                          onClick={() => {
                                            setGroupPinnedMsg(groupId, {
                                              msgId: msg.msgId,
                                              seq: msg.seq,
                                              senderName,
                                              preview: extractMessagePreview(msg),
                                              pinnedBy: selfUserId,
                                              pinnedAtMs: Date.now(),
                                            });
                                            setNoticeBanner({ tone: 'info', text: '已置顶该群消息' });
                                          }}
                                          className="rounded p-1 text-slate-500 hover:bg-slate-100 hover:text-indigo-600 dark:text-slate-400 dark:hover:bg-slate-700"
                                          title={t('pinMsg')}
                                        >
                                          <Pin className="h-3 w-3" />
                                        </button>
                                      )}
                                      {canRecall && (
                                        <button
                                          type="button"
                                          disabled={recallingMsgId === msg.msgId}
                                          onClick={() => void handleRecall(msg)}
                                          className="inline-flex items-center gap-0.5 rounded px-1.5 py-0.5 text-[11px] font-medium text-slate-500 hover:bg-rose-50 hover:text-rose-600 disabled:opacity-50 dark:text-slate-400 dark:hover:bg-rose-950/60 dark:hover:text-rose-300"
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

                                      {reactionPickerKey === msgKey && (
                                        <div
                                          className={`absolute -top-9 z-30 flex items-center gap-0.5 rounded-full border border-slate-200 bg-white px-1.5 py-0.5 shadow-lg dark:border-slate-700 dark:bg-slate-900 ${
                                            isMine ? 'right-0' : 'left-0'
                                          }`}
                                        >
                                          {QUICK_REACTION_EMOJIS.map((emoji) => (
                                            <button
                                              key={emoji}
                                              type="button"
                                              onClick={() => {
                                                toggleReaction(msgKey, emoji, selfUserId);
                                                setReactionPickerKey(null);
                                              }}
                                              className="rounded-full p-1 text-sm transition hover:scale-125 hover:bg-slate-100 dark:hover:bg-slate-800"
                                            >
                                              {emoji}
                                            </button>
                                          ))}
                                        </div>
                                      )}
                                    </div>
                                  )}

                                  <div
                                    className={`relative rounded-2xl text-sm leading-relaxed shadow-xs ${
                                      isImageMsg ? 'p-1.5' : 'px-3.5 py-2.5'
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
                                    {/* 引用原文块（带撤回/不可见明确提示与点击定位） */}
                                    {replyMeta && (() => {
                                      const quoteCheck = resolveQuotedOriginalStatus({
                                        reply: replyMeta,
                                        messages,
                                        minVisibleSeq: activeConv.minVisibleSeq,
                                        isRecalled: (seq) =>
                                          getIMClient().isRecalled(activeConv.conversationId, seq),
                                      });
                                      const quoteText =
                                        quoteCheck.status === 'recalled'
                                          ? t('recalledOriginal')
                                          : quoteCheck.status === 'cleared'
                                            ? t('clearedOriginal')
                                            : replyMeta.preview || t('unavailableOriginal');
                                      return (
                                        <button
                                          type="button"
                                          onClick={() => void handleJumpToQuoted(replyMeta)}
                                          className={`mb-2 block w-full rounded-xl border-l-2 px-2.5 py-1.5 text-left text-xs transition ${
                                            isMine
                                              ? 'border-white/70 bg-white/15 text-white/95 hover:bg-white/25'
                                              : 'border-indigo-400 bg-slate-100/90 text-slate-600 hover:bg-slate-200/70 dark:bg-slate-800/80 dark:text-slate-300 dark:hover:bg-slate-800'
                                          }`}
                                          title="点击定位原消息"
                                        >
                                          <p className="truncate text-[10px] font-semibold opacity-85">
                                            回复 {replyMeta.senderName || '成员'}
                                            {replyMeta.seq > 0 ? ` #${replyMeta.seq}` : ''}
                                          </p>
                                          <p
                                            className={`truncate text-[11px] ${
                                              quoteCheck.status === 'recalled' ||
                                              quoteCheck.status === 'cleared'
                                                ? 'italic opacity-75'
                                                : ''
                                            }`}
                                          >
                                            {quoteText}
                                          </p>
                                        </button>
                                      );
                                    })()}

                                    {/* 合并转发卡片 / 图片 / 文件 / 文本 */}
                                    {forwardBundle ? (
                                      <button
                                        type="button"
                                        onClick={() => setViewingBundle(forwardBundle)}
                                        className={`block w-64 max-w-full rounded-xl p-2 text-left transition ${
                                          isMine
                                            ? 'bg-white/15 hover:bg-white/20'
                                            : 'bg-slate-50 hover:bg-slate-100 dark:bg-slate-950/60 dark:hover:bg-slate-800'
                                        }`}
                                      >
                                        <div className="mb-1 flex items-center gap-1.5 text-xs font-bold">
                                          <Layers className="h-3.5 w-3.5 shrink-0" />
                                          <span className="truncate">{forwardBundle.title}</span>
                                        </div>
                                        <div className="space-y-0.5 text-[11px] opacity-85">
                                          {forwardBundle.items.slice(0, 3).map((it, idx) => (
                                            <p key={idx} className="truncate">
                                              {it.senderName}: {it.text}
                                            </p>
                                          ))}
                                        </div>
                                        <p className="mt-1.5 border-t border-current/15 pt-1 text-[10px] opacity-75">
                                          聊天记录 · 共 {forwardBundle.totalCount} 条（点击查看详情）
                                        </p>
                                      </button>
                                    ) : isImageMsg && msg.image ? (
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

                                {/* 表情回应胶囊 */}
                                {reactionEntries.length > 0 && (
                                  <div className="mt-1 flex flex-wrap items-center gap-1 px-1">
                                    {reactionEntries.map(([emoji, users]) => {
                                      const iReacted = users.includes(selfUserId);
                                      return (
                                        <button
                                          key={emoji}
                                          type="button"
                                          onClick={() => toggleReaction(msgKey, emoji, selfUserId)}
                                          className={`inline-flex items-center gap-1 rounded-full border px-2 py-0.5 text-[11px] transition ${
                                            iReacted
                                              ? 'border-indigo-300 bg-indigo-50 text-indigo-700 dark:border-indigo-700 dark:bg-indigo-950/60 dark:text-indigo-300'
                                              : 'border-slate-200 bg-white text-slate-600 hover:bg-slate-50 dark:border-slate-700 dark:bg-slate-900 dark:text-slate-300'
                                          }`}
                                        >
                                          <span>{emoji}</span>
                                          <span className="font-mono text-[10px]">{users.length}</span>
                                        </button>
                                      );
                                    })}
                                  </div>
                                )}

                                {/* 元数据行：Seq + 时间 + 发送/已读/小群已读详情/重试 */}
                                <div className="relative mt-1 flex flex-wrap items-center gap-2 px-1 text-[11px] text-slate-400 dark:text-slate-500">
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

                                  {isMine && msg.status === 'sent' && !isReadByPeer && !isSmallGroup && (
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

                                  {isSmallGroup && isMine && msg.status === 'sent' && msg.seq > 0 && (
                                    <button
                                      type="button"
                                      onClick={() =>
                                        setReadDetailSeq((prev) => (prev === msg.seq ? null : msg.seq))
                                      }
                                      className="inline-flex items-center gap-0.5 font-medium text-sky-600 hover:underline dark:text-sky-400"
                                    >
                                      <CheckCheck className="h-3.5 w-3.5" />
                                      {smallGroupReaders.length > 0
                                        ? `${smallGroupReaders.length}人已读`
                                        : '已送达'}
                                    </button>
                                  )}

                                  {readDetailSeq === msg.seq && isSmallGroup && (
                                    <div className="absolute right-0 bottom-6 z-30 w-52 rounded-xl border border-slate-200 bg-white p-2.5 text-[11px] shadow-xl dark:border-slate-700 dark:bg-slate-900">
                                      <div className="mb-1 flex items-center justify-between font-semibold text-slate-700 dark:text-slate-200">
                                        <span>小群已读详情 (#{msg.seq})</span>
                                        <button type="button" onClick={() => setReadDetailSeq(null)}>
                                          <X className="h-3 w-3" />
                                        </button>
                                      </div>
                                      <p className="text-[10px] text-slate-400">
                                        已读 {smallGroupReaders.length} / {Math.max(0, groupMembers.length - 1)} 人
                                      </p>
                                      {smallGroupReaders.length > 0 && (
                                        <div className="mt-1.5 flex flex-wrap gap-1">
                                          {smallGroupReaders.map((uid) => (
                                            <span
                                              key={uid}
                                              className="rounded bg-sky-50 px-1.5 py-0.5 text-[10px] text-sky-700 dark:bg-sky-950/60 dark:text-sky-300"
                                            >
                                              {userProfiles[uid]?.nickname ||
                                                userProfiles[uid]?.username ||
                                                uid}
                                            </span>
                                          ))}
                                        </div>
                                      )}
                                    </div>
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

                                {isMine && msg.status === 'failed' && errorReason && (
                                  <div className="mt-1 flex items-center gap-1 px-1 text-[11px] font-medium text-rose-600 dark:text-rose-400">
                                    <AlertCircle className="h-3.5 w-3.5 shrink-0" />
                                    <span>{formatSendErrorReason(errorReason)}</span>
                                  </div>
                                )}
                              </div>
                            </div>
                          )}
                        </div>
                      );
                    })}
                  </div>
                </div>
              )}
            </div>

            {/* 回到底部悬浮按钮 */}
            {!isAtBottom && messages.length > 0 && (
              <button
                type="button"
                onClick={() => scrollToBottom('smooth')}
                className="absolute right-5 bottom-4 z-20 inline-flex items-center gap-1.5 rounded-full border border-indigo-200 bg-white/95 px-3.5 py-1.5 text-xs font-semibold text-indigo-600 shadow-lg backdrop-blur-xs transition hover:bg-indigo-50 dark:border-indigo-800 dark:bg-slate-900/95 dark:text-indigo-300 dark:hover:bg-slate-800"
              >
                <ArrowDown className="h-3.5 w-3.5" />
                <span>
                  {newBelowCount > 0
                    ? `${newBelowCount} ${t('newMessagesBelow')}`
                    : t('jumpBottom')}
                </span>
              </button>
            )}
          </div>

          {/* 底部栏：多选操作栏 或 正常输入栏 */}
          {selectMode ? (
            <div className="shrink-0 border-t border-slate-200/85 bg-white/95 px-5 py-3.5 dark:border-slate-800/85 dark:bg-slate-900/95">
              <div className="mx-auto flex max-w-3xl flex-wrap items-center justify-between gap-2 text-xs">
                <span className="font-semibold text-slate-700 dark:text-slate-200">
                  {t('selectedCount')} {selectedMessages.length} 条消息
                </span>
                <div className="flex flex-wrap items-center gap-2">
                  <button
                    type="button"
                    disabled={selectedMessages.length === 0}
                    onClick={() =>
                      setForwardModalState({
                        open: true,
                        mode: 'single',
                        messages: selectedMessages,
                      })
                    }
                    className="inline-flex items-center gap-1.5 rounded-xl bg-indigo-600 px-3 py-1.5 font-semibold text-white hover:bg-indigo-500 disabled:opacity-45"
                  >
                    <Forward className="h-3.5 w-3.5" />
                    {t('forwardSingle')}
                  </button>
                  <button
                    type="button"
                    disabled={selectedMessages.length === 0}
                    onClick={() =>
                      setForwardModalState({
                        open: true,
                        mode: 'merged',
                        messages: selectedMessages,
                      })
                    }
                    className="inline-flex items-center gap-1.5 rounded-xl bg-violet-600 px-3 py-1.5 font-semibold text-white hover:bg-violet-500 disabled:opacity-45"
                  >
                    <Layers className="h-3.5 w-3.5" />
                    {t('forwardMerged')}
                  </button>
                  <button
                    type="button"
                    disabled={selectedMessages.length === 0}
                    onClick={() => void handleCopySelected()}
                    className="inline-flex items-center gap-1.5 rounded-xl border border-slate-200 bg-white px-3 py-1.5 font-medium text-slate-700 hover:bg-slate-50 disabled:opacity-45 dark:border-slate-700 dark:bg-slate-800 dark:text-slate-200"
                  >
                    <Copy className="h-3.5 w-3.5" />
                    {t('copySelected')}
                  </button>
                  <button
                    type="button"
                    onClick={() => {
                      setSelectMode(false);
                      setSelectedKeys([]);
                    }}
                    className="rounded-xl border border-slate-200 px-3 py-1.5 font-medium text-slate-500 hover:bg-slate-100 dark:border-slate-700 dark:text-slate-300 dark:hover:bg-slate-800"
                  >
                    {t('cancelSelect')}
                  </button>
                </div>
              </div>
            </div>
          ) : (
            <div className="shrink-0 border-t border-slate-200/85 bg-white/90 px-3 py-3 backdrop-blur-md sm:px-5 sm:py-3.5 dark:border-slate-800/85 dark:bg-slate-900/90">
              <div className="mx-auto max-w-3xl">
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

                {/* 引用回复预览条 */}
                {replyTarget && activeConversationId && (
                  <div className="mb-2 flex items-center justify-between gap-2 rounded-xl border border-indigo-200/80 bg-indigo-50/70 px-3 py-1.5 text-xs text-indigo-900 dark:border-indigo-800/60 dark:bg-indigo-950/40 dark:text-indigo-200">
                    <div className="flex min-w-0 items-center gap-2">
                      <Reply className="h-3.5 w-3.5 shrink-0 text-indigo-500" />
                      <span className="shrink-0 font-semibold">
                        回复 {replyTarget.senderName}
                        {replyTarget.seq > 0 ? ` #${replyTarget.seq}` : ''}：
                      </span>
                      <span className="truncate opacity-80">{replyTarget.preview}</span>
                    </div>
                    <button
                      type="button"
                      onClick={() => setReplyTarget(activeConversationId, null)}
                      className="shrink-0 rounded p-0.5 hover:bg-indigo-100 dark:hover:bg-indigo-900/60"
                      title="取消引用"
                    >
                      <X className="h-3.5 w-3.5" />
                    </button>
                  </div>
                )}

                {/* 上传进度条（带百分比条） */}
                {uploadState && (
                  <div className="mb-2 rounded-xl border border-indigo-200/80 bg-indigo-50/80 px-3 py-2 text-[11px] text-indigo-700 dark:border-indigo-800/60 dark:bg-indigo-950/50 dark:text-indigo-300">
                    <div className="flex items-center justify-between gap-2">
                      <span className="inline-flex min-w-0 items-center gap-2">
                        <Loader2 className="h-3.5 w-3.5 shrink-0 animate-spin" />
                        <span className="truncate font-medium">{uploadState.fileName}</span>
                        <span className="shrink-0 opacity-80">
                          · {UPLOAD_STAGE_LABEL[uploadState.stage]}
                        </span>
                      </span>
                      <span className="font-mono font-semibold">{uploadState.percent}%</span>
                    </div>
                    <div className="mt-1.5 h-1.5 w-full overflow-hidden rounded-full bg-indigo-200/70 dark:bg-indigo-900/70">
                      <div
                        className="h-full rounded-full bg-indigo-600 transition-all duration-150 dark:bg-indigo-400"
                        style={{ width: `${uploadState.percent}%` }}
                      />
                    </div>
                  </div>
                )}

                {/* 秒传命中 / 提示 / 错误（含上传失败一键重试） */}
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
                    <div className="flex shrink-0 items-center gap-1.5">
                      {noticeBanner.tone === 'error' && failedUpload && (
                        <button
                          type="button"
                          onClick={() => void handleUploadFiles([failedUpload.file], failedUpload.kind)}
                          className="inline-flex items-center gap-1 rounded-md bg-rose-600 px-2 py-0.5 text-[10px] font-semibold text-white hover:bg-rose-500"
                        >
                          <RotateCcw className="h-3 w-3" />
                          重新上传
                        </button>
                      )}
                      <button
                        type="button"
                        onClick={() => {
                          setNoticeBanner(null);
                          setFailedUpload(null);
                        }}
                        className="opacity-70 hover:opacity-100"
                      >
                        <X className="h-3.5 w-3.5" />
                      </button>
                    </div>
                  </div>
                )}

                {/* 已选 @提及标签与成员选择器 */}
                {isGroupConv && (mentionedUserIds.length > 0 || mentionAll || mentionPickerOpen) && (
                  <div className="mb-2 space-y-1.5">
                    {(mentionedUserIds.length > 0 || mentionAll) && (
                      <div className="flex flex-wrap items-center gap-1.5">
                        <span className="text-[11px] text-slate-400">将 @提及：</span>
                        {mentionAll && (
                          <span className="inline-flex items-center gap-1 rounded-full bg-amber-100 px-2 py-0.5 text-[11px] font-semibold text-amber-800 dark:bg-amber-950/70 dark:text-amber-300">
                            @所有人
                            <button type="button" onClick={() => setMentionAll(false)}>
                              <X className="h-3 w-3" />
                            </button>
                          </span>
                        )}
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
                        {isGroupAdminOrOwner && (
                          <button
                            type="button"
                            onClick={handleToggleMentionAll}
                            className={`inline-flex items-center gap-1 rounded-full px-2.5 py-1 text-[11px] font-semibold transition ${
                              mentionAll
                                ? 'bg-amber-500 text-white'
                                : 'border border-amber-300 bg-amber-50 text-amber-800 hover:bg-amber-100 dark:border-amber-700 dark:bg-amber-950/60 dark:text-amber-200'
                            }`}
                          >
                            @所有人
                          </button>
                        )}
                        {mentionableMembers.length === 0 ? (
                          <span className="text-[11px] text-slate-400">暂无其他群成员可 @提及</span>
                        ) : (
                          mentionableMembers.map((member) => {
                            const p = userProfiles[member.user_id];
                            const label =
                              groupMeta?.nickByUid?.[member.user_id] ||
                              p?.nickname ||
                              p?.username ||
                              `用户 ${member.user_id}`;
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
                  <div className="flex shrink-0 items-center gap-0.5">
                    <button
                      type="button"
                      disabled={Boolean(uploadState)}
                      onClick={() => imageInputRef.current?.click()}
                      className="inline-flex h-10 w-9 items-center justify-center rounded-xl text-slate-400 transition hover:bg-slate-200/70 hover:text-indigo-600 disabled:opacity-40 dark:hover:bg-slate-800 dark:hover:text-indigo-300"
                      title="发送图片（支持粘贴截图 / 拖拽 & SHA256 秒传）"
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
                          mentionPickerOpen || mentionedUserIds.length > 0 || mentionAll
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
                    onChange={(e) => handleDraftChange(e.target.value)}
                    onKeyDown={handleKeyDown}
                    onPaste={handlePaste}
                    placeholder={`发送消息给 ${headerTitle}... (支持粘贴图片/拖拽文件，Enter 发送)`}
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
                  <span className="inline-flex items-center gap-1 truncate">
                    <CornerDownLeft className="h-3 w-3 shrink-0" /> Enter 发送 · Shift+Enter 换行 · 粘贴截图/拖入文件
                  </span>
                  <span className="hidden shrink-0 font-mono sm:inline">
                    local_seq={activeConv.localSeq} · read_seq={activeConv.readSeq}
                  </span>
                </div>
              </div>
            </div>
          )}
        </>
      )}

      <ImageLightbox image={lightboxImage} onClose={() => setLightboxImage(null)} />

      <ForwardModal
        open={forwardModalState.open}
        mode={forwardModalState.mode}
        sourceTitle={headerTitle}
        messages={forwardModalState.messages}
        resolveSenderName={resolveSenderDisplayName}
        onClose={() => setForwardModalState((s) => ({ ...s, open: false }))}
        onForwarded={(summary) => {
          setNoticeBanner({ tone: 'info', text: summary });
          setSelectMode(false);
          setSelectedKeys([]);
        }}
      />

      <ForwardDetailModal bundle={viewingBundle} onClose={() => setViewingBundle(null)} />
    </main>
  );
}
