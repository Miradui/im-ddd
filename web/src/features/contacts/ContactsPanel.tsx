import { useState, type FormEvent } from 'react';
import {
  AlertCircle,
  Ban,
  Check,
  CheckCircle2,
  FolderPlus,
  Loader2,
  MessageSquare,
  RefreshCw,
  ShieldCheck,
  Tag,
  UserPlus,
  Users,
  UserX,
  X,
} from 'lucide-react';
import { ApiError } from '@/core/api/http-client';
import {
  blockUser,
  decideFriendRequest,
  openDirectChatByUserId,
  refreshFriendRequests,
  refreshFriends,
  removeFriend,
  sendFriendRequestByUsername,
  unblockUser,
} from '@/core/runtime';
import { getAvatarGradient, getAvatarInitial } from '@/features/shared/ui-utils';
import { useAuthStore } from '@/stores/authStore';
import { useConversationStore } from '@/stores/conversationStore';
import { useExperienceStore } from '@/stores/experienceStore';
import { useSocialStore } from '@/stores/socialStore';

interface ContactsPanelProps {
  onOpenChat: () => void;
  onOpenUserProfile?: (userId: string) => void;
}

function getErrorMessage(err: unknown, fallback: string): string {
  if (err instanceof ApiError || err instanceof Error) {
    return err.message || fallback;
  }
  return fallback;
}

export function ContactsPanel({ onOpenChat, onOpenUserProfile }: ContactsPanelProps) {
  const selfUserId = useAuthStore((s) => s.profile?.user_id ?? '');
  const friends = useSocialStore((s) => s.friends);
  const friendRequests = useSocialStore((s) => s.friendRequests);
  const loadingFriends = useSocialStore((s) => s.loadingFriends);
  const loadingRequests = useSocialStore((s) => s.loadingRequests);
  const userProfiles = useConversationStore((s) => s.userProfiles);
  const friendMetaByUid = useExperienceStore((s) => s.friendMetaByUid);
  const friendGroups = useExperienceStore((s) => s.friendGroups);
  const addFriendGroup = useExperienceStore((s) => s.addFriendGroup);

  const [targetUsername, setTargetUsername] = useState('');
  const [greeting, setGreeting] = useState('');
  const [submitting, setSubmitting] = useState(false);
  const [feedback, setFeedback] = useState<{ type: 'error' | 'success'; text: string } | null>(null);
  const [busyKey, setBusyKey] = useState<string | null>(null);
  const [activeGroup, setActiveGroup] = useState<string>('ALL');
  const [addingGroup, setAddingGroup] = useState(false);
  const [newGroupName, setNewGroupName] = useState('');

  const pendingIncoming = friendRequests.filter(
    (r) => r.status === 'PENDING' && r.to_user_id === selfUserId,
  );
  const pendingOutgoing = friendRequests.filter(
    (r) => r.status === 'PENDING' && r.from_user_id === selfUserId,
  );

  const filteredFriends = friends.filter((f) => {
    if (activeGroup === 'ALL') return true;
    const g = friendMetaByUid[f.user_id]?.group || '';
    if (activeGroup === 'UNGROUPED') return !g;
    return g === activeGroup;
  });

  const handleSendRequest = async (e: FormEvent) => {
    e.preventDefault();
    const trimmed = targetUsername.trim();
    if (!trimmed || submitting) {
      return;
    }
    setFeedback(null);
    setSubmitting(true);
    try {
      const peer = await sendFriendRequestByUsername(trimmed, greeting);
      setTargetUsername('');
      setGreeting('');
      setFeedback({
        type: 'success',
        text: `已向 ${peer.nickname || peer.username} 发送好友申请`,
      });
    } catch (err) {
      setFeedback({
        type: 'error',
        text: getErrorMessage(err, '发送好友申请失败'),
      });
    } finally {
      setSubmitting(false);
    }
  };

  const handleDecide = async (requestId: string, accept: boolean) => {
    setFeedback(null);
    setBusyKey(`req:${requestId}`);
    try {
      await decideFriendRequest(requestId, accept);
      setFeedback({
        type: 'success',
        text: accept ? '已通过好友申请' : '已拒绝该好友申请',
      });
    } catch (err) {
      setFeedback({
        type: 'error',
        text: getErrorMessage(err, '处理好友申请失败'),
      });
    } finally {
      setBusyKey(null);
    }
  };

  const handleToggleBlock = async (userId: string, isBlocked: boolean) => {
    setFeedback(null);
    setBusyKey(`block:${userId}`);
    try {
      if (isBlocked) {
        await unblockUser(userId);
        setFeedback({ type: 'success', text: '已取消拉黑该用户' });
      } else {
        await blockUser(userId);
        setFeedback({ type: 'success', text: '已拉黑该用户，对方发送消息将被拦截' });
      }
    } catch (err) {
      setFeedback({
        type: 'error',
        text: getErrorMessage(err, isBlocked ? '取消拉黑失败' : '拉黑失败'),
      });
    } finally {
      setBusyKey(null);
    }
  };

  const handleRemoveFriend = async (userId: string) => {
    setFeedback(null);
    setBusyKey(`del:${userId}`);
    try {
      await removeFriend(userId);
      setFeedback({ type: 'success', text: '已删除该好友' });
    } catch (err) {
      setFeedback({
        type: 'error',
        text: getErrorMessage(err, '删除好友失败'),
      });
    } finally {
      setBusyKey(null);
    }
  };

  const handleOpenDirectChat = async (userId: string) => {
    await openDirectChatByUserId(userId);
    onOpenChat();
  };

  const handleRefresh = () => {
    void Promise.all([refreshFriendRequests(), refreshFriends()]);
  };

  const handleCreateGroup = (e: FormEvent) => {
    e.preventDefault();
    const trimmed = newGroupName.trim();
    if (!trimmed) return;
    addFriendGroup(trimmed);
    setActiveGroup(trimmed);
    setNewGroupName('');
    setAddingGroup(false);
  };

  return (
    <div className="flex flex-1 flex-col overflow-hidden">
      {/* 添加好友表单 */}
      <div className="border-b border-slate-200/80 p-3 dark:border-slate-800/80">
        <form onSubmit={handleSendRequest} className="space-y-2">
          <div className="flex items-center gap-2">
            <input
              type="text"
              value={targetUsername}
              onChange={(e) => {
                setTargetUsername(e.target.value);
                if (feedback) setFeedback(null);
              }}
              placeholder="输入用户名添加好友..."
              className="w-full rounded-xl border border-slate-200 bg-slate-50 px-3 py-2 text-xs outline-none transition placeholder:text-slate-400 focus:border-indigo-500 focus:bg-white focus:ring-2 focus:ring-indigo-500/20 dark:border-slate-800 dark:bg-slate-950/70 dark:focus:border-indigo-400 dark:focus:bg-slate-950"
            />
            <button
              type="submit"
              disabled={submitting || !targetUsername.trim()}
              className="inline-flex h-8.5 shrink-0 items-center gap-1 rounded-xl bg-indigo-600 px-3 text-xs font-medium text-white shadow-xs transition hover:bg-indigo-500 disabled:cursor-not-allowed disabled:opacity-50"
            >
              {submitting ? (
                <Loader2 className="h-3.5 w-3.5 animate-spin" />
              ) : (
                <UserPlus className="h-3.5 w-3.5" />
              )}
              <span>申请</span>
            </button>
          </div>
          <input
            type="text"
            value={greeting}
            onChange={(e) => setGreeting(e.target.value)}
            placeholder="验证留言（可选，如：你好，交个朋友）"
            className="w-full rounded-xl border border-slate-200/80 bg-slate-50/70 px-3 py-1.5 text-[11px] outline-none transition placeholder:text-slate-400 focus:border-indigo-500 focus:bg-white dark:border-slate-800 dark:bg-slate-950/50 dark:focus:border-indigo-400"
          />
        </form>

        {feedback && (
          <div
            className={`mt-2 flex items-center gap-1.5 rounded-lg px-2.5 py-1.5 text-[11px] ${
              feedback.type === 'error'
                ? 'bg-rose-50 text-rose-600 dark:bg-rose-950/50 dark:text-rose-300'
                : 'bg-emerald-50 text-emerald-700 dark:bg-emerald-950/50 dark:text-emerald-300'
            }`}
          >
            {feedback.type === 'error' ? (
              <AlertCircle className="h-3.5 w-3.5 shrink-0" />
            ) : (
              <CheckCircle2 className="h-3.5 w-3.5 shrink-0" />
            )}
            <span className="truncate">{feedback.text}</span>
          </div>
        )}
      </div>

      <div className="flex-1 space-y-4 overflow-y-auto px-2.5 py-3">
        {/* 待审批好友申请 */}
        {(pendingIncoming.length > 0 || pendingOutgoing.length > 0) && (
          <section className="space-y-1.5">
            <div className="flex items-center justify-between px-1.5">
              <span className="text-[11px] font-semibold uppercase tracking-wider text-slate-400">
                新的朋友 ({pendingIncoming.length + pendingOutgoing.length})
              </span>
              {pendingIncoming.length > 0 && (
                <span className="rounded-full bg-rose-500 px-1.5 py-0.5 text-[10px] font-bold leading-none text-white">
                  {pendingIncoming.length} 待处理
                </span>
              )}
            </div>

            <ul className="space-y-1.5">
              {pendingIncoming.map((req) => {
                const sender = userProfiles[req.from_user_id];
                const name = sender?.nickname || sender?.username || `用户 ${req.from_user_id}`;
                const busy = busyKey === `req:${req.request_id}`;
                return (
                  <li
                    key={req.request_id}
                    className="rounded-2xl border border-amber-200/80 bg-amber-50/50 p-2.5 dark:border-amber-800/50 dark:bg-amber-950/25"
                  >
                    <div className="flex items-center gap-2.5">
                      <div
                        className={`flex h-9 w-9 shrink-0 items-center justify-center rounded-xl bg-gradient-to-br text-xs font-bold text-white ${getAvatarGradient(req.from_user_id)}`}
                      >
                        {getAvatarInitial(name)}
                      </div>
                      <div className="min-w-0 flex-1">
                        <p className="truncate text-xs font-semibold text-slate-800 dark:text-slate-100">
                          {name}
                        </p>
                        <p className="truncate text-[11px] text-slate-500 dark:text-slate-400">
                          {req.message || '请求添加你为好友'}
                        </p>
                      </div>
                    </div>
                    <div className="mt-2 flex items-center justify-end gap-1.5">
                      <button
                        type="button"
                        disabled={busy}
                        onClick={() => void handleDecide(req.request_id, false)}
                        className="inline-flex items-center gap-1 rounded-lg border border-slate-200 bg-white px-2.5 py-1 text-[11px] font-medium text-slate-600 transition hover:border-rose-300 hover:bg-rose-50 hover:text-rose-600 disabled:opacity-50 dark:border-slate-700 dark:bg-slate-900 dark:text-slate-300 dark:hover:bg-rose-950/60 dark:hover:text-rose-300"
                      >
                        <X className="h-3 w-3" />
                        拒绝
                      </button>
                      <button
                        type="button"
                        disabled={busy}
                        onClick={() => void handleDecide(req.request_id, true)}
                        className="inline-flex items-center gap-1 rounded-lg bg-emerald-600 px-2.5 py-1 text-[11px] font-medium text-white transition hover:bg-emerald-500 disabled:opacity-50"
                      >
                        {busy ? (
                          <Loader2 className="h-3 w-3 animate-spin" />
                        ) : (
                          <Check className="h-3 w-3" />
                        )}
                        同意
                      </button>
                    </div>
                  </li>
                );
              })}

              {pendingOutgoing.map((req) => {
                const target = userProfiles[req.to_user_id];
                const name = target?.nickname || target?.username || `用户 ${req.to_user_id}`;
                return (
                  <li
                    key={req.request_id}
                    className="flex items-center justify-between gap-2 rounded-2xl border border-slate-200/75 bg-slate-50/70 px-2.5 py-2 dark:border-slate-800 dark:bg-slate-900/60"
                  >
                    <div className="flex min-w-0 items-center gap-2.5">
                      <div
                        className={`flex h-8 w-8 shrink-0 items-center justify-center rounded-xl bg-gradient-to-br text-xs font-bold text-white ${getAvatarGradient(req.to_user_id)}`}
                      >
                        {getAvatarInitial(name)}
                      </div>
                      <div className="min-w-0">
                        <p className="truncate text-xs font-medium text-slate-700 dark:text-slate-200">
                          {name}
                        </p>
                        <p className="truncate text-[10px] text-slate-400">
                          {req.message || '已发出好友申请'}
                        </p>
                      </div>
                    </div>
                    <span className="shrink-0 rounded-md bg-slate-200/80 px-1.5 py-0.5 text-[10px] font-medium text-slate-500 dark:bg-slate-800 dark:text-slate-400">
                      待对方通过
                    </span>
                  </li>
                );
              })}
            </ul>
          </section>
        )}

        {/* 好友分组筛选条 */}
        <section className="space-y-1.5">
          <div className="flex flex-wrap items-center gap-1 px-1">
            {[
              { key: 'ALL', label: `全部 (${friends.length})` },
              ...friendGroups.map((g) => ({ key: g, label: g })),
              { key: 'UNGROUPED', label: '未分组' },
            ].map((tab) => (
              <button
                key={tab.key}
                type="button"
                onClick={() => setActiveGroup(tab.key)}
                className={`rounded-full px-2 py-0.5 text-[10px] font-medium transition ${
                  activeGroup === tab.key
                    ? 'bg-indigo-600 text-white'
                    : 'bg-slate-100 text-slate-600 hover:bg-slate-200 dark:bg-slate-800 dark:text-slate-300'
                }`}
              >
                {tab.label}
              </button>
            ))}
            <button
              type="button"
              onClick={() => setAddingGroup((v) => !v)}
              className="inline-flex items-center gap-0.5 rounded-full border border-dashed border-slate-300 px-2 py-0.5 text-[10px] text-slate-500 hover:border-indigo-400 hover:text-indigo-600 dark:border-slate-700 dark:text-slate-400"
              title="新建好友分组"
            >
              <FolderPlus className="h-2.5 w-2.5" />
              分组
            </button>
          </div>

          {addingGroup && (
            <form onSubmit={handleCreateGroup} className="flex items-center gap-1.5 px-1">
              <input
                type="text"
                value={newGroupName}
                onChange={(e) => setNewGroupName(e.target.value)}
                placeholder="新分组名称..."
                className="flex-1 rounded-lg border border-slate-200 bg-slate-50 px-2.5 py-1 text-[11px] outline-none focus:border-indigo-500 dark:border-slate-700 dark:bg-slate-950"
              />
              <button
                type="submit"
                className="rounded-lg bg-indigo-600 px-2.5 py-1 text-[11px] font-medium text-white"
              >
                添加
              </button>
            </form>
          )}
        </section>

        {/* 好友列表 */}
        <section className="space-y-1.5">
          <div className="flex items-center justify-between px-1.5">
            <span className="text-[11px] font-semibold uppercase tracking-wider text-slate-400">
              好友列表 ({filteredFriends.length})
            </span>
            <button
              type="button"
              onClick={handleRefresh}
              disabled={loadingFriends || loadingRequests}
              className="inline-flex items-center gap-1 rounded-md px-1.5 py-0.5 text-[11px] text-slate-400 transition hover:bg-slate-100 hover:text-slate-700 disabled:opacity-40 dark:hover:bg-slate-800 dark:hover:text-slate-200"
              title="刷新联系人"
            >
              <RefreshCw
                className={`h-3 w-3 ${loadingFriends || loadingRequests ? 'animate-spin' : ''}`}
              />
              刷新
            </button>
          </div>

          {filteredFriends.length === 0 ? (
            <div className="flex flex-col items-center justify-center rounded-2xl border border-dashed border-slate-200/80 px-4 py-8 text-center dark:border-slate-800">
              <Users className="h-6 w-6 text-slate-400" />
              <p className="mt-2 text-xs font-medium text-slate-600 dark:text-slate-300">
                {friends.length === 0 ? '暂无好友' : '该分组下暂无好友'}
              </p>
              <p className="mt-1 text-[11px] text-slate-400">
                {friends.length === 0
                  ? '在上方输入用户名发送好友申请'
                  : '点击好友资料卡即可设置备注与分组'}
              </p>
            </div>
          ) : (
            <ul className="space-y-1.5">
              {filteredFriends.map((friend) => {
                const profile = userProfiles[friend.user_id];
                const meta = friendMetaByUid[friend.user_id];
                const displayName =
                  meta?.remark ||
                  friend.remark ||
                  profile?.nickname ||
                  profile?.username ||
                  `用户 ${friend.user_id}`;
                const blockBusy = busyKey === `block:${friend.user_id}`;
                const delBusy = busyKey === `del:${friend.user_id}`;

                return (
                  <li
                    key={friend.user_id}
                    className="rounded-2xl border border-slate-200/75 bg-white p-2.5 transition hover:border-indigo-300/60 dark:border-slate-800/80 dark:bg-slate-900/70 dark:hover:border-indigo-500/40"
                  >
                    <div className="flex items-center gap-2.5">
                      <button
                        type="button"
                        onClick={() => onOpenUserProfile?.(friend.user_id)}
                        className={`flex h-9 w-9 shrink-0 items-center justify-center rounded-xl bg-gradient-to-br text-xs font-bold text-white shadow-2xs transition hover:scale-105 ${getAvatarGradient(friend.user_id)}`}
                        title="查看资料卡并编辑备注/分组"
                      >
                        {getAvatarInitial(displayName)}
                      </button>
                      <div className="min-w-0 flex-1">
                        <div className="flex items-center gap-1.5">
                          <button
                            type="button"
                            onClick={() => onOpenUserProfile?.(friend.user_id)}
                            className="truncate text-left text-xs font-semibold text-slate-800 hover:text-indigo-600 dark:text-slate-100 dark:hover:text-indigo-400"
                          >
                            {displayName}
                          </button>
                          {meta?.group && (
                            <span className="shrink-0 rounded-md bg-indigo-50 px-1.5 py-0.2 text-[10px] font-medium text-indigo-700 dark:bg-indigo-950/70 dark:text-indigo-300">
                              {meta.group}
                            </span>
                          )}
                          {friend.is_blocked && (
                            <span className="shrink-0 rounded-md bg-rose-100 px-1.5 py-0.5 text-[10px] font-semibold text-rose-700 dark:bg-rose-950/70 dark:text-rose-300">
                              已拉黑
                            </span>
                          )}
                        </div>
                        <p className="truncate font-mono text-[10px] text-slate-400">
                          {profile?.username ? `@${profile.username}` : `ID: ${friend.user_id}`}
                        </p>
                      </div>
                    </div>

                    <div className="mt-2 flex items-center justify-end gap-1.5">
                      {onOpenUserProfile && (
                        <button
                          type="button"
                          onClick={() => onOpenUserProfile(friend.user_id)}
                          className="inline-flex items-center gap-1 rounded-lg bg-slate-100 px-2 py-1 text-[11px] font-medium text-slate-600 transition hover:bg-indigo-50 hover:text-indigo-600 dark:bg-slate-800 dark:text-slate-300"
                          title="编辑备注与分组"
                        >
                          <Tag className="h-3 w-3" />
                          备注
                        </button>
                      )}
                      <button
                        type="button"
                        onClick={() => void handleOpenDirectChat(friend.user_id)}
                        className="inline-flex items-center gap-1 rounded-lg bg-indigo-50 px-2 py-1 text-[11px] font-medium text-indigo-700 transition hover:bg-indigo-100 dark:bg-indigo-950/60 dark:text-indigo-300 dark:hover:bg-indigo-900/70"
                        title="发起单聊"
                      >
                        <MessageSquare className="h-3 w-3" />
                        单聊
                      </button>
                      <button
                        type="button"
                        disabled={blockBusy}
                        onClick={() => void handleToggleBlock(friend.user_id, friend.is_blocked)}
                        className={`inline-flex items-center gap-1 rounded-lg px-2 py-1 text-[11px] font-medium transition disabled:opacity-50 ${
                          friend.is_blocked
                            ? 'bg-emerald-50 text-emerald-700 hover:bg-emerald-100 dark:bg-emerald-950/50 dark:text-emerald-300'
                            : 'bg-amber-50 text-amber-700 hover:bg-amber-100 dark:bg-amber-950/50 dark:text-amber-300'
                        }`}
                        title={friend.is_blocked ? '取消拉黑' : '拉黑该用户'}
                      >
                        {blockBusy ? (
                          <Loader2 className="h-3 w-3 animate-spin" />
                        ) : friend.is_blocked ? (
                          <ShieldCheck className="h-3 w-3" />
                        ) : (
                          <Ban className="h-3 w-3" />
                        )}
                        {friend.is_blocked ? '取消拉黑' : '拉黑'}
                      </button>
                      <button
                        type="button"
                        disabled={delBusy}
                        onClick={() => void handleRemoveFriend(friend.user_id)}
                        className="inline-flex items-center gap-1 rounded-lg bg-slate-100 px-2 py-1 text-[11px] font-medium text-slate-600 transition hover:bg-rose-50 hover:text-rose-600 disabled:opacity-50 dark:bg-slate-800 dark:text-slate-300 dark:hover:bg-rose-950/60 dark:hover:text-rose-300"
                        title="删除好友"
                      >
                        {delBusy ? (
                          <Loader2 className="h-3 w-3 animate-spin" />
                        ) : (
                          <UserX className="h-3 w-3" />
                        )}
                        删好友
                      </button>
                    </div>
                  </li>
                );
              })}
            </ul>
          )}
        </section>
      </div>
    </div>
  );
}
