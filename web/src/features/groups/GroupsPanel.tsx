import { useState, type FormEvent } from 'react';
import {
  AlertCircle,
  Check,
  Loader2,
  Plus,
  Radio,
  RefreshCw,
  UserPlus,
  Users,
  VolumeX,
  X,
} from 'lucide-react';
import { ApiError, type GroupInfoDTO, type UserProfileDTO } from '@/core/api/http-client';
import {
  createGroupAndOpen,
  getHttpClient,
  openGroupChat,
  refreshGroups,
} from '@/core/runtime';
import { getAvatarGradient, getAvatarInitial } from '@/features/shared/ui-utils';
import { useAuthStore } from '@/stores/authStore';
import { useConversationStore } from '@/stores/conversationStore';
import { useSocialStore } from '@/stores/socialStore';

interface GroupsPanelProps {
  onOpenChat: () => void;
}

function getErrorMessage(err: unknown, fallback: string): string {
  if (err instanceof ApiError || err instanceof Error) {
    return err.message || fallback;
  }
  return fallback;
}

export function GroupsPanel({ onOpenChat }: GroupsPanelProps) {
  const selfUserId = useAuthStore((s) => s.profile?.user_id ?? '');
  const groups = useSocialStore((s) => s.groups);
  const friends = useSocialStore((s) => s.friends);
  const loadingGroups = useSocialStore((s) => s.loadingGroups);
  const userProfiles = useConversationStore((s) => s.userProfiles);
  const upsertProfiles = useConversationStore((s) => s.upsertProfiles);

  const [modalOpen, setModalOpen] = useState(false);
  const [groupName, setGroupName] = useState('');
  const [selectedIds, setSelectedIds] = useState<string[]>([]);
  const [extraUsers, setExtraUsers] = useState<UserProfileDTO[]>([]);
  const [usernameInput, setUsernameInput] = useState('');
  const [lookingUp, setLookingUp] = useState(false);
  const [creating, setCreating] = useState(false);
  const [modalError, setModalError] = useState<string | null>(null);

  const openCreateModal = () => {
    setGroupName('');
    setSelectedIds([]);
    setExtraUsers([]);
    setUsernameInput('');
    setModalError(null);
    setModalOpen(true);
  };

  const toggleFriendSelection = (userId: string) => {
    setSelectedIds((prev) =>
      prev.includes(userId) ? prev.filter((id) => id !== userId) : [...prev, userId],
    );
  };

  const handleAddByUsername = async () => {
    const trimmed = usernameInput.trim();
    if (!trimmed || lookingUp) {
      return;
    }
    setModalError(null);
    setLookingUp(true);
    try {
      const res = await getHttpClient().lookupUserByUsername(trimmed);
      const user = res.profile;
      if (!user || !user.user_id) {
        setModalError(`未找到用户 "${trimmed}"`);
        return;
      }
      if (user.user_id === selfUserId) {
        setModalError('您作为群主会自动加入群聊，无需重复添加');
        return;
      }
      upsertProfiles([user]);
      setExtraUsers((prev) =>
        prev.some((u) => u.user_id === user.user_id) ? prev : [...prev, user],
      );
      setSelectedIds((prev) => (prev.includes(user.user_id) ? prev : [...prev, user.user_id]));
      setUsernameInput('');
    } catch (err) {
      setModalError(getErrorMessage(err, `查找用户 "${trimmed}" 失败`));
    } finally {
      setLookingUp(false);
    }
  };

  const handleCreateGroup = async (e: FormEvent) => {
    e.preventDefault();
    if (!groupName.trim() || creating) {
      return;
    }
    setModalError(null);
    setCreating(true);
    try {
      await createGroupAndOpen(groupName.trim(), selectedIds);
      setModalOpen(false);
      onOpenChat();
    } catch (err) {
      setModalError(getErrorMessage(err, '创建群聊失败'));
    } finally {
      setCreating(false);
    }
  };

  const handleEnterGroup = async (group: GroupInfoDTO) => {
    await openGroupChat(group);
    onOpenChat();
  };

  const nonFriendExtraUsers = extraUsers.filter(
    (u) => !friends.some((f) => f.user_id === u.user_id),
  );

  return (
    <div className="flex flex-1 flex-col overflow-hidden">
      {/* 顶部建群操作栏 */}
      <div className="flex items-center justify-between gap-2 border-b border-slate-200/80 p-3 dark:border-slate-800/80">
        <button
          type="button"
          onClick={openCreateModal}
          className="inline-flex flex-1 items-center justify-center gap-1.5 rounded-xl bg-indigo-600 px-3 py-2 text-xs font-semibold text-white shadow-xs transition hover:bg-indigo-500"
        >
          <Plus className="h-3.5 w-3.5" />
          创建群聊
        </button>
        <button
          type="button"
          onClick={() => void refreshGroups()}
          disabled={loadingGroups}
          className="inline-flex h-8.5 w-8.5 shrink-0 items-center justify-center rounded-xl border border-slate-200 bg-white text-slate-500 transition hover:bg-slate-100 hover:text-slate-700 disabled:opacity-40 dark:border-slate-800 dark:bg-slate-900 dark:text-slate-400 dark:hover:bg-slate-800"
          title="刷新群组列表"
        >
          <RefreshCw className={`h-3.5 w-3.5 ${loadingGroups ? 'animate-spin' : ''}`} />
        </button>
      </div>

      {/* 我的群列表 */}
      <div className="flex-1 overflow-y-auto px-2.5 py-2.5">
        <div className="mb-1.5 px-1.5 text-[11px] font-semibold uppercase tracking-wider text-slate-400">
          我的群组 ({groups.length})
        </div>

        {groups.length === 0 ? (
          <div className="flex flex-col items-center justify-center rounded-2xl border border-dashed border-slate-200/80 px-4 py-10 text-center dark:border-slate-800">
            <Users className="h-6 w-6 text-slate-400" />
            <p className="mt-2 text-xs font-medium text-slate-600 dark:text-slate-300">
              暂未加入任何群聊
            </p>
            <p className="mt-1 text-[11px] text-slate-400">
              点击上方「创建群聊」发起普通群或大群读扩散演示
            </p>
          </div>
        ) : (
          <ul className="space-y-1.5">
            {groups.map((group) => {
              const isReadFanout = group.fanout_mode === 2;
              return (
                <li key={group.group_id}>
                  <button
                    type="button"
                    onClick={() => void handleEnterGroup(group)}
                    className="group flex w-full items-center gap-3 rounded-2xl border border-slate-200/75 bg-white px-3 py-2.5 text-left transition hover:border-indigo-300/70 hover:bg-indigo-50/35 dark:border-slate-800/80 dark:bg-slate-900/70 dark:hover:border-indigo-500/40 dark:hover:bg-indigo-950/30"
                  >
                    <div
                      className={`relative flex h-10 w-10 shrink-0 items-center justify-center rounded-2xl bg-gradient-to-br text-white shadow-2xs ${
                        isReadFanout
                          ? 'from-violet-600 to-fuchsia-600'
                          : getAvatarGradient(group.group_id)
                      }`}
                    >
                      <Users className="h-4.5 w-4.5" />
                    </div>

                    <div className="min-w-0 flex-1">
                      <div className="flex items-center justify-between gap-1.5">
                        <span className="truncate text-xs font-semibold text-slate-800 dark:text-slate-100">
                          {group.name || `群聊 ${group.group_id}`}
                        </span>
                        {group.mute_all && (
                          <span
                            className="inline-flex shrink-0 items-center gap-0.5 rounded bg-amber-100 px-1 py-0.5 text-[10px] font-medium text-amber-700 dark:bg-amber-950/70 dark:text-amber-300"
                            title="全员禁言中"
                          >
                            <VolumeX className="h-2.5 w-2.5" />
                          </span>
                        )}
                      </div>

                      <div className="mt-1 flex items-center gap-1.5">
                        <span className="font-mono text-[10px] text-slate-500 dark:text-slate-400">
                          {group.member_count} 人
                        </span>
                        <span
                          className={`inline-flex items-center gap-0.5 rounded-md px-1.5 py-0.2 text-[10px] font-semibold ${
                            isReadFanout
                              ? 'bg-violet-100 text-violet-700 dark:bg-violet-950/70 dark:text-violet-300'
                              : 'bg-emerald-100 text-emerald-700 dark:bg-emerald-950/60 dark:text-emerald-300'
                          }`}
                        >
                          {isReadFanout && <Radio className="h-2.5 w-2.5" />}
                          {isReadFanout ? '读扩散' : '写扩散'}
                        </span>
                      </div>
                    </div>
                  </button>
                </li>
              );
            })}
          </ul>
        )}
      </div>

      {/* 一键建群弹窗 */}
      {modalOpen && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-slate-950/55 p-4 backdrop-blur-xs">
          <div className="w-full max-w-md overflow-hidden rounded-3xl border border-slate-200/80 bg-white shadow-2xl dark:border-slate-800 dark:bg-slate-900">
            <div className="flex items-center justify-between border-b border-slate-200/80 px-5 py-4 dark:border-slate-800">
              <div className="flex items-center gap-2">
                <div className="flex h-8 w-8 items-center justify-center rounded-xl bg-indigo-500/15 text-indigo-600 dark:text-indigo-400">
                  <Users className="h-4 w-4" />
                </div>
                <div>
                  <h3 className="text-sm font-bold">创建群聊</h3>
                  <p className="text-[11px] text-slate-500 dark:text-slate-400">
                    支持勾选好友或输入用户名添加初始成员
                  </p>
                </div>
              </div>
              <button
                type="button"
                onClick={() => setModalOpen(false)}
                className="inline-flex h-8 w-8 items-center justify-center rounded-lg text-slate-400 transition hover:bg-slate-100 hover:text-slate-700 dark:hover:bg-slate-800 dark:hover:text-slate-200"
              >
                <X className="h-4 w-4" />
              </button>
            </div>

            <form onSubmit={handleCreateGroup} className="space-y-4 p-5">
              <div>
                <label className="mb-1.5 block text-xs font-semibold text-slate-700 dark:text-slate-300">
                  群聊名称
                </label>
                <input
                  type="text"
                  required
                  value={groupName}
                  onChange={(e) => setGroupName(e.target.value)}
                  placeholder="例如：架构师交流群"
                  className="w-full rounded-xl border border-slate-200 bg-slate-50 px-3.5 py-2.5 text-sm outline-none transition focus:border-indigo-500 focus:bg-white focus:ring-2 focus:ring-indigo-500/20 dark:border-slate-800 dark:bg-slate-950/70 dark:focus:border-indigo-400 dark:focus:bg-slate-950"
                />
              </div>

              {/* 按用户名添加初始成员 */}
              <div>
                <label className="mb-1.5 block text-xs font-semibold text-slate-700 dark:text-slate-300">
                  按用户名添加成员（可选）
                </label>
                <div className="flex items-center gap-2">
                  <input
                    type="text"
                    value={usernameInput}
                    onChange={(e) => {
                      setUsernameInput(e.target.value);
                      if (modalError) setModalError(null);
                    }}
                    onKeyDown={(e) => {
                      if (e.key === 'Enter') {
                        e.preventDefault();
                        void handleAddByUsername();
                      }
                    }}
                    placeholder="输入用户名，如 bob"
                    className="flex-1 rounded-xl border border-slate-200 bg-slate-50 px-3 py-2 text-xs outline-none transition focus:border-indigo-500 focus:bg-white dark:border-slate-800 dark:bg-slate-950/70 dark:focus:border-indigo-400"
                  />
                  <button
                    type="button"
                    disabled={lookingUp || !usernameInput.trim()}
                    onClick={() => void handleAddByUsername()}
                    className="inline-flex h-8.5 items-center gap-1 rounded-xl border border-slate-200 bg-white px-3 text-xs font-medium text-slate-700 transition hover:border-indigo-400 hover:bg-indigo-50 disabled:opacity-50 dark:border-slate-700 dark:bg-slate-800 dark:text-slate-200"
                  >
                    {lookingUp ? (
                      <Loader2 className="h-3.5 w-3.5 animate-spin" />
                    ) : (
                      <UserPlus className="h-3.5 w-3.5 text-indigo-500" />
                    )}
                    添加
                  </button>
                </div>

                {nonFriendExtraUsers.length > 0 && (
                  <div className="mt-2 flex flex-wrap gap-1.5">
                    {nonFriendExtraUsers.map((u) => {
                      const active = selectedIds.includes(u.user_id);
                      return (
                        <button
                          key={u.user_id}
                          type="button"
                          onClick={() => toggleFriendSelection(u.user_id)}
                          className={`inline-flex items-center gap-1 rounded-full px-2.5 py-1 text-[11px] font-medium transition ${
                            active
                              ? 'bg-indigo-600 text-white'
                              : 'bg-slate-100 text-slate-500 dark:bg-slate-800 dark:text-slate-400'
                          }`}
                        >
                          <span>{u.nickname || u.username}</span>
                          <X className="h-3 w-3" />
                        </button>
                      );
                    })}
                  </div>
                )}
              </div>

              {/* 勾选好友 */}
              <div>
                <div className="mb-1.5 flex items-center justify-between">
                  <span className="text-xs font-semibold text-slate-700 dark:text-slate-300">
                    从好友中勾选初始成员
                  </span>
                  <span className="font-mono text-[11px] text-indigo-600 dark:text-indigo-400">
                    已选 {selectedIds.length} 人
                  </span>
                </div>
                <div className="max-h-44 space-y-1 overflow-y-auto rounded-2xl border border-slate-200/80 bg-slate-50/70 p-2 dark:border-slate-800 dark:bg-slate-950/60">
                  {friends.length === 0 ? (
                    <p className="py-4 text-center text-xs text-slate-400">
                      暂无好友，可直接在上方按用户名添加成员
                    </p>
                  ) : (
                    friends.map((friend) => {
                      const profile = userProfiles[friend.user_id];
                      const name =
                        friend.remark ||
                        profile?.nickname ||
                        profile?.username ||
                        `用户 ${friend.user_id}`;
                      const checked = selectedIds.includes(friend.user_id);
                      return (
                        <button
                          key={friend.user_id}
                          type="button"
                          onClick={() => toggleFriendSelection(friend.user_id)}
                          className={`flex w-full items-center justify-between rounded-xl px-2.5 py-2 text-left transition ${
                            checked
                              ? 'bg-indigo-50 text-indigo-900 dark:bg-indigo-950/70 dark:text-indigo-100'
                              : 'hover:bg-white dark:hover:bg-slate-900'
                          }`}
                        >
                          <div className="flex min-w-0 items-center gap-2.5">
                            <div
                              className={`flex h-7 w-7 shrink-0 items-center justify-center rounded-lg bg-gradient-to-br text-[11px] font-bold text-white ${getAvatarGradient(friend.user_id)}`}
                            >
                              {getAvatarInitial(name)}
                            </div>
                            <div className="min-w-0">
                              <p className="truncate text-xs font-medium">{name}</p>
                              {profile?.username && (
                                <p className="truncate font-mono text-[10px] text-slate-400">
                                  @{profile.username}
                                </p>
                              )}
                            </div>
                          </div>
                          <div
                            className={`flex h-5 w-5 shrink-0 items-center justify-center rounded-md border transition ${
                              checked
                                ? 'border-indigo-600 bg-indigo-600 text-white'
                                : 'border-slate-300 bg-white dark:border-slate-700 dark:bg-slate-900'
                            }`}
                          >
                            {checked && <Check className="h-3 w-3" />}
                          </div>
                        </button>
                      );
                    })
                  )}
                </div>
              </div>

              {modalError && (
                <div className="flex items-center gap-1.5 rounded-xl bg-rose-50 px-3 py-2 text-xs text-rose-600 dark:bg-rose-950/60 dark:text-rose-300">
                  <AlertCircle className="h-4 w-4 shrink-0" />
                  <span>{modalError}</span>
                </div>
              )}

              <div className="flex items-center justify-end gap-2 pt-1">
                <button
                  type="button"
                  onClick={() => setModalOpen(false)}
                  className="rounded-xl border border-slate-200 px-4 py-2 text-xs font-medium text-slate-600 transition hover:bg-slate-100 dark:border-slate-700 dark:text-slate-300 dark:hover:bg-slate-800"
                >
                  取消
                </button>
                <button
                  type="submit"
                  disabled={creating || !groupName.trim()}
                  className="inline-flex items-center gap-1.5 rounded-xl bg-indigo-600 px-4 py-2 text-xs font-semibold text-white shadow-xs transition hover:bg-indigo-500 disabled:cursor-not-allowed disabled:opacity-50"
                >
                  {creating && <Loader2 className="h-3.5 w-3.5 animate-spin" />}
                  立即创建
                </button>
              </div>
            </form>
          </div>
        </div>
      )}
    </div>
  );
}
