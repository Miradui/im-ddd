import { useState, type FormEvent, type MouseEvent } from 'react';
import {
  AlertCircle,
  Bell,
  BellOff,
  Loader2,
  LogOut,
  MessageSquare,
  MessageSquarePlus,
  Moon,
  Pin,
  PinOff,
  Radio,
  Search,
  Settings,
  Sun,
  UserPlus,
  Users,
  UsersRound,
} from 'lucide-react';
import { ApiError } from '@/core/api/http-client';
import {
  logoutCurrentSession,
  lookupAndOpenDirectChat,
  refreshFriendRequests,
  refreshFriends,
  refreshGroups,
  selectConversation,
  updateConversationSettings,
} from '@/core/runtime';
import { ContactsPanel } from '@/features/contacts/ContactsPanel';
import { GroupsPanel } from '@/features/groups/GroupsPanel';
import { useI18n } from '@/features/shared/i18n';
import {
  formatConversationTime,
  getAvatarGradient,
  getAvatarInitial,
} from '@/features/shared/ui-utils';
import { useAuthStore } from '@/stores/authStore';
import { useConversationStore } from '@/stores/conversationStore';
import { useExperienceStore } from '@/stores/experienceStore';
import { useMessageStore } from '@/stores/messageStore';
import { useSocialStore } from '@/stores/socialStore';

type SidebarTab = 'chats' | 'contacts' | 'groups';

function ConversationPreview({
  id,
  preview,
  draft,
  isActive,
  selfUserId,
  readSeq,
  isGroup,
}: {
  id: string;
  preview: string;
  draft: string;
  isActive: boolean;
  selfUserId: string;
  readSeq: number;
  isGroup: boolean;
}) {
  const pendingText = useMessageStore((state) => {
    const latest = state.byConversation[id]?.at(-1);
    return latest?.seq === 0 ? latest.text : '';
  });
  const hasUnreadMention = useMessageStore((state) => {
    if (!isGroup || isActive) return false;
    const list = state.byConversation[id];
    if (!list || list.length === 0) return false;
    for (let i = list.length - 1; i >= 0; i -= 1) {
      const m = list[i];
      if (m.seq > 0 && m.seq <= readSeq) break;
      if (
        m.status !== 'recalled' &&
        m.senderId !== selfUserId &&
        (m.mentionAll || m.mentionedUserIds?.includes(selfUserId))
      ) {
        return true;
      }
    }
    return false;
  });

  if (!isActive && draft.trim()) {
    return (
      <>
        <span className="mr-1 font-semibold text-rose-500">[草稿]</span>
        <span>{draft.trim()}</span>
      </>
    );
  }

  return (
    <>
      {hasUnreadMention && (
        <span className="mr-1 font-semibold text-amber-600 dark:text-amber-400">[有人@我]</span>
      )}
      <span>{pendingText || preview || '点击开始发送消息...'}</span>
    </>
  );
}

interface ConversationSidebarProps {
  darkMode: boolean;
  onToggleDarkMode: () => void;
  onOpenSearch: () => void;
  onOpenSettings: () => void;
  onOpenUserProfile: (userId: string) => void;
  onConversationPicked?: () => void;
  className?: string;
}

export function ConversationSidebar({
  darkMode,
  onToggleDarkMode,
  onOpenSearch,
  onOpenSettings,
  onOpenUserProfile,
  onConversationPicked,
  className = '',
}: ConversationSidebarProps) {
  const { t } = useI18n();
  const profile = useAuthStore((s) => s.profile);
  const deviceId = useAuthStore((s) => s.deviceId);
  const conversations = useConversationStore((s) => s.conversations);
  const orderedIds = useConversationStore((s) => s.orderedIds);
  const activeConversationId = useConversationStore((s) => s.activeConversationId);

  const friendRequests = useSocialStore((s) => s.friendRequests);
  const groupsById = useSocialStore((s) => s.groupsById);
  const groupCount = useSocialStore((s) => s.groups.length);
  const friendMetaByUid = useExperienceStore((s) => s.friendMetaByUid);

  const [activeTab, setActiveTab] = useState<SidebarTab>('chats');
  const [targetUsername, setTargetUsername] = useState('');
  const [lookingUp, setLookingUp] = useState(false);
  const [lookupError, setLookupError] = useState<string | null>(null);
  const [loggingOut, setLoggingOut] = useState(false);
  const [updatingConvId, setUpdatingConvId] = useState<string | null>(null);

  const handleTogglePin = async (e: MouseEvent, convId: string, currentPinned: boolean) => {
    e.stopPropagation();
    if (updatingConvId === convId) return;
    setUpdatingConvId(convId);
    try {
      await updateConversationSettings(convId, { is_pinned: !currentPinned });
    } catch {
      // 静默忽略瞬时网络错误
    } finally {
      setUpdatingConvId(null);
    }
  };

  const handleToggleMute = async (e: MouseEvent, convId: string, currentMuted: boolean) => {
    e.stopPropagation();
    if (updatingConvId === convId) return;
    setUpdatingConvId(convId);
    try {
      await updateConversationSettings(convId, { is_muted: !currentMuted });
    } catch {
      // 静默忽略瞬时网络错误
    } finally {
      setUpdatingConvId(null);
    }
  };

  const selfUserId = profile?.user_id ?? '';
  const totalUnread = orderedIds.reduce(
    (sum, id) => sum + (conversations[id]?.unreadCount ?? 0),
    0,
  );
  const pendingRequestCount = friendRequests.filter(
    (r) => r.status === 'PENDING' && r.to_user_id === selfUserId,
  ).length;

  const handleSelectTab = (tab: SidebarTab) => {
    setActiveTab(tab);
    if (tab === 'contacts') {
      void Promise.all([refreshFriendRequests(), refreshFriends()]);
    } else if (tab === 'groups') {
      void refreshGroups();
    }
  };

  const handleStartDirectChat = async (e: FormEvent) => {
    e.preventDefault();
    const trimmed = targetUsername.trim();
    if (!trimmed) {
      return;
    }
    setLookupError(null);
    setLookingUp(true);
    try {
      await lookupAndOpenDirectChat(trimmed);
      setTargetUsername('');
      onConversationPicked?.();
    } catch (err) {
      if (err instanceof ApiError) {
        setLookupError(err.message);
      } else if (err instanceof Error) {
        setLookupError(err.message);
      } else {
        setLookupError('查找用户失败，请检查用户名是否正确');
      }
    } finally {
      setLookingUp(false);
    }
  };

  const handlePickConversation = async (id: string) => {
    await selectConversation(id);
    onConversationPicked?.();
  };

  const handleLogout = async () => {
    setLoggingOut(true);
    try {
      await logoutCurrentSession();
    } finally {
      setLoggingOut(false);
    }
  };

  const selfName = profile?.nickname || profile?.username || '用户';

  return (
    <aside
      className={`flex h-full w-full shrink-0 flex-col border-r border-slate-200/85 bg-white md:w-80 dark:border-slate-800/85 dark:bg-slate-900/95 ${className}`}
    >
      {/* 当前用户信息栏 */}
      <div className="flex items-center justify-between gap-2 border-b border-slate-200/80 px-4 py-3.5 dark:border-slate-800/80">
        <div className="flex min-w-0 items-center gap-3">
          <button
            type="button"
            onClick={() => selfUserId && onOpenUserProfile(selfUserId)}
            className={`flex h-10 w-10 shrink-0 items-center justify-center rounded-2xl bg-gradient-to-br text-sm font-bold text-white shadow-xs transition hover:opacity-90 ${getAvatarGradient(profile?.user_id ?? selfName)}`}
            title="查看个人资料"
          >
            {getAvatarInitial(selfName)}
          </button>
          <div className="min-w-0">
            <div className="flex items-center gap-1.5">
              <p className="truncate text-sm font-semibold">{selfName}</p>
              {totalUnread > 0 && (
                <span className="rounded-full bg-rose-500 px-1.5 py-0.5 text-[10px] font-bold leading-none text-white">
                  {totalUnread > 99 ? '99+' : totalUnread}
                </span>
              )}
            </div>
            <p className="truncate font-mono text-[11px] text-slate-500 dark:text-slate-400">
              @{profile?.username} · {deviceId}
            </p>
          </div>
        </div>

        <div className="flex shrink-0 items-center gap-0.5">
          <button
            type="button"
            onClick={onOpenSettings}
            className="inline-flex h-8 w-8 items-center justify-center rounded-lg text-slate-500 transition hover:bg-slate-100 hover:text-indigo-600 dark:text-slate-400 dark:hover:bg-slate-800 dark:hover:text-indigo-300"
            title="偏好设置、缓存管理与快捷键 (⌘/)"
          >
            <Settings className="h-4 w-4" />
          </button>
          <button
            type="button"
            onClick={onToggleDarkMode}
            className="inline-flex h-8 w-8 items-center justify-center rounded-lg text-slate-500 transition hover:bg-slate-100 hover:text-slate-800 dark:text-slate-400 dark:hover:bg-slate-800 dark:hover:text-slate-200"
            title={darkMode ? '切换浅色主题' : '切换深色主题'}
          >
            {darkMode ? <Sun className="h-4 w-4" /> : <Moon className="h-4 w-4" />}
          </button>
          <button
            type="button"
            onClick={handleLogout}
            disabled={loggingOut}
            className="inline-flex h-8 w-8 items-center justify-center rounded-lg text-slate-500 transition hover:bg-rose-50 hover:text-rose-600 disabled:opacity-50 dark:text-slate-400 dark:hover:bg-rose-950/60 dark:hover:text-rose-400"
            title="退出登录"
          >
            {loggingOut ? (
              <Loader2 className="h-4 w-4 animate-spin" />
            ) : (
              <LogOut className="h-4 w-4" />
            )}
          </button>
        </div>
      </div>

      {/* 全局历史消息搜索入口（Cmd/Ctrl + K） */}
      <div className="border-b border-slate-200/80 px-3 pt-2.5 pb-2 dark:border-slate-800/80">
        <button
          type="button"
          onClick={onOpenSearch}
          className="flex w-full items-center justify-between gap-2 rounded-xl border border-slate-200/90 bg-slate-50/90 px-3 py-2 text-xs text-slate-500 transition hover:border-indigo-300 hover:bg-white hover:text-slate-700 dark:border-slate-800 dark:bg-slate-950/70 dark:text-slate-400 dark:hover:border-indigo-700/70 dark:hover:bg-slate-900 dark:hover:text-slate-200"
          title="全局历史消息搜索 (⌘K / Ctrl+K)"
        >
          <span className="inline-flex items-center gap-2 truncate">
            <Search className="h-3.5 w-3.5 shrink-0 text-indigo-500" />
            <span className="truncate">{t('searchPlaceholder')}</span>
          </span>
          <kbd className="shrink-0 rounded-md border border-slate-200 bg-white px-1.5 py-0.5 font-mono text-[10px] font-medium text-slate-400 shadow-2xs dark:border-slate-700 dark:bg-slate-800 dark:text-slate-400">
            ⌘K
          </kbd>
        </button>
      </div>

      {/* 三态导航 Tab：消息 / 联系人 / 群组 */}
      <div className="border-b border-slate-200/80 px-3 py-2 dark:border-slate-800/80">
        <div className="grid grid-cols-3 gap-1 rounded-xl bg-slate-100/90 p-1 dark:bg-slate-950/80">
          <button
            type="button"
            onClick={() => handleSelectTab('chats')}
            className={`relative flex items-center justify-center gap-1.5 rounded-lg py-1.5 text-xs font-semibold transition ${
              activeTab === 'chats'
                ? 'bg-white text-indigo-600 shadow-2xs dark:bg-slate-800 dark:text-indigo-300'
                : 'text-slate-500 hover:text-slate-800 dark:text-slate-400 dark:hover:text-slate-200'
            }`}
          >
            <MessageSquare className="h-3.5 w-3.5" />
            <span>{t('tabChats')}</span>
            {totalUnread > 0 && (
              <span className="inline-flex h-4 min-w-4 items-center justify-center rounded-full bg-rose-500 px-1 text-[10px] font-bold leading-none text-white">
                {totalUnread > 99 ? '99+' : totalUnread}
              </span>
            )}
          </button>

          <button
            type="button"
            onClick={() => handleSelectTab('contacts')}
            className={`relative flex items-center justify-center gap-1.5 rounded-lg py-1.5 text-xs font-semibold transition ${
              activeTab === 'contacts'
                ? 'bg-white text-indigo-600 shadow-2xs dark:bg-slate-800 dark:text-indigo-300'
                : 'text-slate-500 hover:text-slate-800 dark:text-slate-400 dark:hover:text-slate-200'
            }`}
          >
            <Users className="h-3.5 w-3.5" />
            <span>{t('tabContacts')}</span>
            {pendingRequestCount > 0 && (
              <span className="inline-flex h-4 min-w-4 items-center justify-center rounded-full bg-rose-500 px-1 text-[10px] font-bold leading-none text-white">
                {pendingRequestCount > 99 ? '99+' : pendingRequestCount}
              </span>
            )}
          </button>

          <button
            type="button"
            onClick={() => handleSelectTab('groups')}
            className={`relative flex items-center justify-center gap-1.5 rounded-lg py-1.5 text-xs font-semibold transition ${
              activeTab === 'groups'
                ? 'bg-white text-indigo-600 shadow-2xs dark:bg-slate-800 dark:text-indigo-300'
                : 'text-slate-500 hover:text-slate-800 dark:text-slate-400 dark:hover:text-slate-200'
            }`}
          >
            <UsersRound className="h-3.5 w-3.5" />
            <span>{t('tabGroups')}</span>
            {groupCount > 0 && (
              <span className="font-mono text-[10px] opacity-60">{groupCount}</span>
            )}
          </button>
        </div>
      </div>

      {/* Tab 内容体 */}
      {activeTab === 'contacts' ? (
        <ContactsPanel
          onOpenChat={() => {
            setActiveTab('chats');
            onConversationPicked?.();
          }}
          onOpenUserProfile={onOpenUserProfile}
        />
      ) : activeTab === 'groups' ? (
        <GroupsPanel
          onOpenChat={() => {
            setActiveTab('chats');
            onConversationPicked?.();
          }}
        />
      ) : (
        <>
          {/* 新建单聊输入框 */}
          <div className="border-b border-slate-200/80 p-3 dark:border-slate-800/80">
            <form onSubmit={handleStartDirectChat} className="flex items-center gap-2">
              <div className="relative flex-1">
                <Search className="pointer-events-none absolute left-3 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-slate-400" />
                <input
                  type="text"
                  value={targetUsername}
                  onChange={(e) => {
                    setTargetUsername(e.target.value);
                    if (lookupError) setLookupError(null);
                  }}
                  placeholder="输入用户名开启单聊..."
                  className="w-full rounded-xl border border-slate-200 bg-slate-50 py-2 pl-8.5 pr-3 text-xs outline-none transition placeholder:text-slate-400 focus:border-indigo-500 focus:bg-white focus:ring-2 focus:ring-indigo-500/20 dark:border-slate-800 dark:bg-slate-950/70 dark:focus:border-indigo-400 dark:focus:bg-slate-950"
                />
              </div>
              <button
                type="submit"
                disabled={lookingUp || !targetUsername.trim()}
                className="inline-flex h-8.5 shrink-0 items-center gap-1 rounded-xl bg-indigo-600 px-3 text-xs font-medium text-white shadow-xs transition hover:bg-indigo-500 disabled:cursor-not-allowed disabled:opacity-50"
                title="新建单聊"
              >
                {lookingUp ? (
                  <Loader2 className="h-3.5 w-3.5 animate-spin" />
                ) : (
                  <UserPlus className="h-3.5 w-3.5" />
                )}
                <span>单聊</span>
              </button>
            </form>

            {lookupError && (
              <div className="mt-2 flex items-center gap-1.5 rounded-lg bg-rose-50 px-2.5 py-1.5 text-[11px] text-rose-600 dark:bg-rose-950/50 dark:text-rose-300">
                <AlertCircle className="h-3.5 w-3.5 shrink-0" />
                <span className="truncate">{lookupError}</span>
              </div>
            )}
          </div>

          {/* 单聊与群聊统一会话列表 */}
          <div className="flex-1 overflow-y-auto px-2 py-2">
            {orderedIds.length === 0 ? (
              <div className="flex h-full flex-col items-center justify-center px-6 text-center">
                <div className="flex h-12 w-12 items-center justify-center rounded-2xl bg-slate-100 text-slate-400 dark:bg-slate-800/80 dark:text-slate-500">
                  <MessageSquarePlus className="h-6 w-6" />
                </div>
                <p className="mt-3 text-sm font-medium text-slate-700 dark:text-slate-300">
                  暂无会话
                </p>
                <p className="mt-1 text-xs leading-relaxed text-slate-500 dark:text-slate-400">
                  可在上方输入用户名发起单聊，或切换到「联系人 / 群组」管理好友与建群。
                </p>
              </div>
            ) : (
              <ul className="space-y-1">
                {orderedIds.map((id) => {
                  const conv = conversations[id];
                  if (!conv) return null;
                  const active = id === activeConversationId;
                  const isGroup = conv.convType === 'group';
                  const groupMeta = isGroup ? groupsById[conv.peerId] : undefined;
                  const isReadFanout =
                    isGroup && (conv.fanoutMode === 'read' || groupMeta?.fanout_mode === 2);
                  const remark = !isGroup ? friendMetaByUid[conv.peerId]?.remark : undefined;
                  const displayTitle =
                    remark ||
                    (isGroup ? groupMeta?.name : undefined) ||
                    conv.title ||
                    conv.username ||
                    (isGroup ? `群聊 ${conv.peerId}` : `用户 ${conv.peerId}`);

                  return (
                    <li key={id} className="group/item relative">
                      <div
                        role="button"
                        tabIndex={0}
                        onClick={() => void handlePickConversation(id)}
                        onKeyDown={(e) => {
                          if (e.key === 'Enter' || e.key === ' ') {
                            e.preventDefault();
                            void handlePickConversation(id);
                          }
                        }}
                        className={`flex w-full cursor-pointer items-center gap-3 rounded-2xl px-3 py-2.5 text-left transition ${
                          active
                            ? 'bg-indigo-50 text-indigo-950 shadow-2xs ring-1 ring-indigo-500/15 dark:bg-indigo-950/60 dark:text-indigo-50 dark:ring-indigo-500/30'
                            : conv.isPinned
                              ? 'bg-slate-50/90 text-slate-800 ring-1 ring-slate-200/70 hover:bg-slate-100/90 dark:bg-slate-800/40 dark:text-slate-100 dark:ring-slate-700/50 dark:hover:bg-slate-800/75'
                              : 'text-slate-700 hover:bg-slate-100/85 dark:text-slate-200 dark:hover:bg-slate-800/60'
                        }`}
                      >
                        <div
                          className={`relative flex h-11 w-11 shrink-0 items-center justify-center rounded-2xl bg-gradient-to-br text-sm font-bold text-white shadow-2xs ${
                            isReadFanout
                              ? 'from-violet-600 to-fuchsia-600'
                              : getAvatarGradient(conv.peerId || conv.conversationId)
                          }`}
                        >
                          {isGroup ? (
                            <Users className="h-5 w-5" />
                          ) : (
                            getAvatarInitial(displayTitle)
                          )}
                          {conv.isPinned && (
                            <span
                              className="absolute -top-1 -right-1 flex h-4 w-4 items-center justify-center rounded-full bg-amber-400 text-amber-950 shadow-xs ring-2 ring-white dark:ring-slate-900"
                              title="已置顶"
                            >
                              <Pin className="h-2.5 w-2.5" />
                            </span>
                          )}
                        </div>

                        <div className="min-w-0 flex-1">
                          <div className="flex items-center justify-between gap-1.5">
                            <div className="flex min-w-0 items-center gap-1.5">
                              <span className="truncate text-sm font-semibold">{displayTitle}</span>
                              {isReadFanout ? (
                                <span className="inline-flex shrink-0 items-center gap-0.5 rounded-md bg-violet-500/15 px-1.5 py-0.2 text-[10px] font-bold text-violet-700 dark:bg-violet-500/25 dark:text-violet-300">
                                  <Radio className="h-2.5 w-2.5" />
                                  大群
                                </span>
                              ) : isGroup ? (
                                <span className="shrink-0 rounded-md bg-emerald-500/10 px-1.5 py-0.2 text-[10px] font-semibold text-emerald-700 dark:bg-emerald-500/20 dark:text-emerald-300">
                                  群
                                </span>
                              ) : null}
                              {conv.isMuted && (
                                <span
                                  className="inline-flex shrink-0 text-slate-400 dark:text-slate-500"
                                  title="已开启消息免打扰"
                                >
                                  <BellOff className="h-3 w-3" />
                                </span>
                              )}
                            </div>

                            {/* 默认展示时间，悬停展示置顶/免打扰快捷按钮 */}
                            <div className="relative flex shrink-0 items-center">
                              <span className="font-mono text-[11px] text-slate-400 transition group-hover/item:opacity-0 dark:text-slate-500">
                                {formatConversationTime(conv.lastMessageAtMs)}
                              </span>
                              <div className="pointer-events-none absolute right-0 flex items-center gap-0.5 opacity-0 transition group-hover/item:pointer-events-auto group-hover/item:opacity-100">
                                <button
                                  type="button"
                                  onClick={(e) => void handleTogglePin(e, id, conv.isPinned)}
                                  className={`inline-flex h-6 w-6 items-center justify-center rounded-lg transition ${
                                    conv.isPinned
                                      ? 'bg-amber-100 text-amber-700 hover:bg-amber-200 dark:bg-amber-950/70 dark:text-amber-300'
                                      : 'bg-white/90 text-slate-500 shadow-2xs hover:bg-indigo-50 hover:text-indigo-600 dark:bg-slate-800 dark:text-slate-300 dark:hover:bg-slate-700'
                                  }`}
                                  title={conv.isPinned ? '取消置顶' : '置顶会话'}
                                >
                                  {conv.isPinned ? (
                                    <PinOff className="h-3 w-3" />
                                  ) : (
                                    <Pin className="h-3 w-3" />
                                  )}
                                </button>
                                <button
                                  type="button"
                                  onClick={(e) => void handleToggleMute(e, id, conv.isMuted)}
                                  className={`inline-flex h-6 w-6 items-center justify-center rounded-lg transition ${
                                    conv.isMuted
                                      ? 'bg-slate-200 text-slate-700 hover:bg-slate-300 dark:bg-slate-700 dark:text-slate-200'
                                      : 'bg-white/90 text-slate-500 shadow-2xs hover:bg-indigo-50 hover:text-indigo-600 dark:bg-slate-800 dark:text-slate-300 dark:hover:bg-slate-700'
                                  }`}
                                  title={conv.isMuted ? '关闭免打扰' : '消息免打扰'}
                                >
                                  {conv.isMuted ? (
                                    <Bell className="h-3 w-3" />
                                  ) : (
                                    <BellOff className="h-3 w-3" />
                                  )}
                                </button>
                              </div>
                            </div>
                          </div>

                          <div className="mt-0.5 flex items-center justify-between gap-2">
                            <p className="truncate text-xs text-slate-500 dark:text-slate-400">
                              <ConversationPreview
                                id={id}
                                preview={conv.lastMessagePreview}
                                draft={conv.draft}
                                isActive={active}
                                selfUserId={selfUserId}
                                readSeq={conv.readSeq}
                                isGroup={isGroup}
                              />
                            </p>
                            {conv.unreadCount > 0 && (
                              <span
                                className={`inline-flex h-5 min-w-5 shrink-0 items-center justify-center rounded-full px-1.5 text-[11px] font-bold shadow-2xs ${
                                  conv.isMuted
                                    ? 'bg-slate-300 text-slate-700 dark:bg-slate-700 dark:text-slate-200'
                                    : 'bg-rose-500 text-white'
                                }`}
                              >
                                {conv.unreadCount > 99 ? '99+' : conv.unreadCount}
                              </span>
                            )}
                          </div>
                        </div>
                      </div>
                    </li>
                  );
                })}
              </ul>
            )}
          </div>
        </>
      )}
    </aside>
  );
}
