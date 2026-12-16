import { useEffect, useState } from 'react';
import { Ban, Check, MessageSquare, ShieldCheck, Tag, X } from 'lucide-react';
import { blockUser, openDirectChatByUserId, unblockUser } from '@/core/runtime';
import { getAvatarGradient, getAvatarInitial } from '@/features/shared/ui-utils';
import { useAuthStore } from '@/stores/authStore';
import { useConversationStore } from '@/stores/conversationStore';
import { useExperienceStore } from '@/stores/experienceStore';
import { useSocialStore } from '@/stores/socialStore';

interface UserProfileModalProps {
  userId: string | null;
  groupId?: string | null;
  onClose: () => void;
}

export function UserProfileModal({ userId, groupId, onClose }: UserProfileModalProps) {
  const selfUserId = useAuthStore((s) => s.profile?.user_id ?? '');
  const selfProfile = useAuthStore((s) => s.profile);
  const profiles = useConversationStore((s) => s.userProfiles);
  const friends = useSocialStore((s) => s.friends);
  const friendMetaByUid = useExperienceStore((s) => s.friendMetaByUid);
  const friendGroups = useExperienceStore((s) => s.friendGroups);
  const groupMetaById = useExperienceStore((s) => s.groupMetaById);
  const setFriendMeta = useExperienceStore((s) => s.setFriendMeta);

  const [remarkInput, setRemarkInput] = useState('');
  const [groupInput, setGroupInput] = useState('');
  const [savedNotice, setSavedNotice] = useState(false);
  const [busy, setBusy] = useState(false);

  const meta = userId ? friendMetaByUid[userId] : undefined;

  useEffect(() => {
    if (userId) {
      setRemarkInput(meta?.remark ?? '');
      setGroupInput(meta?.group ?? '');
      setSavedNotice(false);
    }
  }, [userId, meta?.remark, meta?.group]);

  if (!userId) return null;

  const isSelf = userId === selfUserId;
  const profile = isSelf ? selfProfile : profiles[userId];
  const friendEntry = friends.find((f) => f.user_id === userId);
  const groupNick = groupId ? groupMetaById[groupId]?.nickByUid?.[userId] : undefined;
  const displayName =
    meta?.remark || profile?.nickname || profile?.username || `用户 ${userId}`;

  const handleSaveMeta = () => {
    setFriendMeta(userId, { remark: remarkInput, group: groupInput });
    setSavedNotice(true);
    setTimeout(() => setSavedNotice(false), 2000);
  };

  const handleToggleBlock = async () => {
    if (!friendEntry || busy) return;
    setBusy(true);
    try {
      if (friendEntry.is_blocked) {
        await unblockUser(userId);
      } else {
        await blockUser(userId);
      }
    } finally {
      setBusy(false);
    }
  };

  const handleStartChat = async () => {
    if (isSelf) return;
    await openDirectChatByUserId(userId);
    onClose();
  };

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-slate-950/55 p-4 backdrop-blur-xs"
      role="dialog"
      aria-modal="true"
      aria-label="用户资料卡"
      onClick={onClose}
    >
      <div
        className="w-full max-w-sm overflow-hidden rounded-2xl border border-slate-200 bg-white shadow-2xl dark:border-slate-800 dark:bg-slate-900"
        onClick={(e) => e.stopPropagation()}
      >
        <div className="flex items-start justify-between border-b border-slate-200/80 p-4 dark:border-slate-800/80">
          <div className="flex items-center gap-3">
            <div
              className={`flex h-12 w-12 items-center justify-center rounded-2xl bg-gradient-to-br text-base font-bold text-white shadow-sm ${getAvatarGradient(userId)}`}
            >
              {getAvatarInitial(displayName)}
            </div>
            <div className="min-w-0">
              <h3 className="truncate text-sm font-bold">{displayName}</h3>
              {profile?.username && (
                <p className="font-mono text-xs text-slate-500 dark:text-slate-400">
                  @{profile.username}
                </p>
              )}
              <p className="font-mono text-[10px] text-slate-400">UID: {userId}</p>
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

        <div className="space-y-3 p-4 text-xs">
          {profile?.bio && (
            <div className="rounded-xl bg-slate-50 p-2.5 text-slate-600 dark:bg-slate-950/60 dark:text-slate-300">
              <span className="font-semibold text-slate-500 dark:text-slate-400">简介：</span>
              {profile.bio}
            </div>
          )}

          {groupNick && (
            <div className="flex items-center justify-between rounded-xl border border-indigo-200/70 bg-indigo-50/50 px-3 py-2 dark:border-indigo-900/50 dark:bg-indigo-950/30">
              <span className="text-slate-500 dark:text-slate-400">本群昵称</span>
              <span className="font-semibold text-indigo-700 dark:text-indigo-300">
                {groupNick}
              </span>
            </div>
          )}

          {!isSelf && (
            <div className="space-y-2 rounded-xl border border-slate-200/80 p-3 dark:border-slate-800">
              <div className="flex items-center gap-1.5 text-[11px] font-semibold text-slate-600 dark:text-slate-300">
                <Tag className="h-3.5 w-3.5 text-indigo-500" />
                <span>备注与分组（本地持久化）</span>
              </div>
              <input
                type="text"
                value={remarkInput}
                onChange={(e) => setRemarkInput(e.target.value)}
                placeholder="输入好友备注名..."
                className="w-full rounded-lg border border-slate-200 bg-slate-50 px-2.5 py-1.5 text-xs outline-none focus:border-indigo-500 dark:border-slate-700 dark:bg-slate-950"
              />
              <div className="flex items-center gap-2">
                <select
                  value={groupInput}
                  onChange={(e) => setGroupInput(e.target.value)}
                  className="flex-1 rounded-lg border border-slate-200 bg-slate-50 px-2.5 py-1.5 text-xs outline-none focus:border-indigo-500 dark:border-slate-700 dark:bg-slate-950"
                >
                  <option value="">未分组</option>
                  {friendGroups.map((g) => (
                    <option key={g} value={g}>
                      {g}
                    </option>
                  ))}
                </select>
                <button
                  type="button"
                  onClick={handleSaveMeta}
                  className="inline-flex items-center gap-1 rounded-lg bg-indigo-600 px-3 py-1.5 text-xs font-semibold text-white hover:bg-indigo-500"
                >
                  {savedNotice ? <Check className="h-3.5 w-3.5" /> : null}
                  {savedNotice ? '已保存' : '保存'}
                </button>
              </div>
            </div>
          )}

          {!isSelf && (
            <div className="flex items-center gap-2 pt-1">
              <button
                type="button"
                onClick={() => void handleStartChat()}
                className="inline-flex flex-1 items-center justify-center gap-1.5 rounded-xl bg-indigo-600 px-3 py-2 text-xs font-semibold text-white hover:bg-indigo-500"
              >
                <MessageSquare className="h-3.5 w-3.5" />
                发消息
              </button>
              {friendEntry && (
                <button
                  type="button"
                  disabled={busy}
                  onClick={() => void handleToggleBlock()}
                  className={`inline-flex items-center justify-center gap-1 rounded-xl border px-3 py-2 text-xs font-medium transition disabled:opacity-50 ${
                    friendEntry.is_blocked
                      ? 'border-emerald-300 bg-emerald-50 text-emerald-700 dark:border-emerald-800 dark:bg-emerald-950/50 dark:text-emerald-300'
                      : 'border-rose-300 bg-rose-50 text-rose-700 dark:border-rose-800 dark:bg-rose-950/50 dark:text-rose-300'
                  }`}
                >
                  {friendEntry.is_blocked ? (
                    <>
                      <ShieldCheck className="h-3.5 w-3.5" />
                      取消拉黑
                    </>
                  ) : (
                    <>
                      <Ban className="h-3.5 w-3.5" />
                      拉黑
                    </>
                  )}
                </button>
              )}
            </div>
          )}
        </div>
      </div>
    </div>
  );
}
