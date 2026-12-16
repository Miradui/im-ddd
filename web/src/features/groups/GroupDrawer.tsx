import { useEffect, useMemo, useState, type FormEvent } from 'react';
import {
  AlertCircle,
  Bell,
  Check,
  CheckCircle2,
  Copy,
  Crown,
  Loader2,
  LogOut,
  Megaphone,
  Pencil,
  QrCode,
  Radio,
  RefreshCw,
  Shield,
  ShieldAlert,
  UserMinus,
  UserPlus,
  Users,
  Volume2,
  VolumeX,
  X,
} from 'lucide-react';
import { ApiError } from '@/core/api/http-client';
import {
  inviteGroupMemberByUsername,
  inviteGroupMembers,
  kickGroupMember,
  leaveGroup,
  muteGroupMember,
  refreshGroupDetail,
  setGroupMuteAll,
  transferGroupOwner,
} from '@/core/runtime';
import {
  formatMessageTime,
  formatRemainingMute,
  getAvatarGradient,
  getAvatarInitial,
} from '@/features/shared/ui-utils';
import { useAuthStore } from '@/stores/authStore';
import { useConversationStore } from '@/stores/conversationStore';
import { useExperienceStore } from '@/stores/experienceStore';
import { useSocialStore } from '@/stores/socialStore';

const TEN_MINUTES_MS = 10 * 60 * 1000;
const EMPTY_MEMBERS: never[] = [];
const EMPTY_NOTICES: never[] = [];

interface GroupDrawerProps {
  open: boolean;
  groupId: string | null;
  onClose: () => void;
  onOpenUserProfile?: (userId: string) => void;
}

function getErrorMessage(err: unknown, fallback: string): string {
  if (err instanceof ApiError || err instanceof Error) {
    return err.message || fallback;
  }
  return fallback;
}

function GroupQrSvg({ value }: { value: string }) {
  const cells = useMemo(() => {
    const size = 15;
    let hash = 2166136261;
    for (let i = 0; i < value.length; i += 1) {
      hash ^= value.charCodeAt(i);
      hash = Math.imul(hash, 16777619);
    }
    const grid: boolean[] = [];
    for (let r = 0; r < size; r += 1) {
      for (let c = 0; c < size; c += 1) {
        const inCorner =
          (r < 4 && c < 4) || (r < 4 && c >= size - 4) || (r >= size - 4 && c < 4);
        if (inCorner) {
          const lr = r < 4 ? r : r - (size - 4);
          const lc = c < 4 ? c : c - (size - 4);
          grid.push(lr === 0 || lr === 3 || lc === 0 || lc === 3 || (lr === 1 && lc === 1) || (lr === 2 && lc === 2));
        } else {
          hash = Math.imul(hash ^ ((r * 31 + c * 17) + 1), 16777619);
          grid.push(((hash >>> 24) & 1) === 1);
        }
      }
    }
    return { size, grid };
  }, [value]);

  return (
    <svg
      viewBox={`0 0 ${cells.size} ${cells.size}`}
      className="h-24 w-24 rounded-lg bg-white p-1.5 ring-1 ring-slate-200 dark:ring-slate-700"
      aria-label={`群邀请二维码 ${value}`}
    >
      {cells.grid.map((filled, idx) =>
        filled ? (
          <rect
            key={idx}
            x={idx % cells.size}
            y={Math.floor(idx / cells.size)}
            width={1}
            height={1}
            fill="#0f172a"
          />
        ) : null,
      )}
    </svg>
  );
}

export function GroupDrawer({ open, groupId, onClose, onOpenUserProfile }: GroupDrawerProps) {
  const selfUserId = useAuthStore((s) => s.profile?.user_id ?? '');
  const selfProfile = useAuthStore((s) => s.profile);
  const group = useSocialStore((s) => (groupId ? s.groupsById[groupId] : undefined));
  const members = useSocialStore((s) =>
    groupId ? (s.groupMembersByGroupId[groupId] ?? EMPTY_MEMBERS) : EMPTY_MEMBERS,
  );
  const loadingMembers = useSocialStore((s) =>
    groupId ? Boolean(s.loadingMembersByGroupId[groupId]) : false,
  );
  const friends = useSocialStore((s) => s.friends);
  const userProfiles = useConversationStore((s) => s.userProfiles);

  const groupMeta = useExperienceStore((s) => (groupId ? s.groupMetaById[groupId] : undefined));
  const groupNotices = useExperienceStore((s) =>
    groupId ? (s.groupNoticesById[groupId] ?? EMPTY_NOTICES) : EMPTY_NOTICES,
  );
  const setGroupAnnouncement = useExperienceStore((s) => s.setGroupAnnouncement);
  const setGroupNickname = useExperienceStore((s) => s.setGroupNickname);
  const setGroupInviteApproval = useExperienceStore((s) => s.setGroupInviteApproval);
  const addPendingGroupInvite = useExperienceStore((s) => s.addPendingGroupInvite);
  const removePendingGroupInvite = useExperienceStore((s) => s.removePendingGroupInvite);
  const pushGroupNotice = useExperienceStore((s) => s.pushGroupNotice);

  const [inviteUsername, setInviteUsername] = useState('');
  const [inviting, setInviting] = useState(false);
  const [togglingMuteAll, setTogglingMuteAll] = useState(false);
  const [leaving, setLeaving] = useState(false);
  const [busyUid, setBusyUid] = useState<string | null>(null);
  const [feedback, setFeedback] = useState<{ type: 'error' | 'success'; text: string } | null>(null);

  const [editingAnnouncement, setEditingAnnouncement] = useState(false);
  const [announcementDraft, setAnnouncementDraft] = useState('');
  const [myNickDraft, setMyNickDraft] = useState('');
  const [showQr, setShowQr] = useState(false);
  const [copiedInvite, setCopiedInvite] = useState(false);

  useEffect(() => {
    if (open && groupId) {
      setFeedback(null);
      setAnnouncementDraft(groupMeta?.announcement?.text ?? '');
      setMyNickDraft(groupMeta?.nickByUid?.[selfUserId] ?? '');
      void refreshGroupDetail(groupId);
    }
  }, [open, groupId, groupMeta?.announcement?.text, groupMeta?.nickByUid, selfUserId]);

  if (!open || !groupId) {
    return null;
  }

  const selfMember = members.find((m) => m.user_id === selfUserId);
  const selfRole = selfMember?.role ?? (group?.owner_id === selfUserId ? 3 : 1);
  const isOwner = selfRole === 3 || group?.owner_id === selfUserId;
  const isAdminOrOwner = isOwner || selfRole === 2;
  const isReadFanout = group?.fanout_mode === 2;
  const inviteApprovalRequired = Boolean(groupMeta?.inviteApprovalRequired);
  const pendingInvites = groupMeta?.pendingInvites ?? [];

  const memberIdSet = new Set(members.map((m) => m.user_id));
  const invitableFriends = friends.filter((f) => !memberIdSet.has(f.user_id));
  const inviteCardCode = `im-ddd://group/${groupId}`;

  const recordNotice = (eventType: string, text: string) => {
    pushGroupNotice(groupId, {
      id: `${eventType}-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`,
      eventType,
      text,
      occurredAtMs: Date.now(),
    });
  };

  const handleSaveAnnouncement = (e: FormEvent) => {
    e.preventDefault();
    const text = announcementDraft.trim();
    const updater = selfProfile?.nickname || selfProfile?.username || selfUserId;
    setGroupAnnouncement(
      groupId,
      text
        ? { text, updatedBy: selfUserId, updatedByName: updater, updatedAtMs: Date.now() }
        : undefined,
    );
    if (text) {
      recordNotice('ANNOUNCEMENT', `${updater} 发布了新群公告`);
    }
    setEditingAnnouncement(false);
    setFeedback({ type: 'success', text: text ? '群公告已发布' : '群公告已清空' });
  };

  const handleSaveMyNickname = (e: FormEvent) => {
    e.preventDefault();
    setGroupNickname(groupId, selfUserId, myNickDraft);
    setFeedback({
      type: 'success',
      text: myNickDraft.trim() ? `已设置本群昵称为「${myNickDraft.trim()}」` : '已恢复默认昵称',
    });
  };

  const handleInviteByUsername = async (e: FormEvent) => {
    e.preventDefault();
    const trimmed = inviteUsername.trim();
    if (!trimmed || inviting) {
      return;
    }
    setFeedback(null);

    if (inviteApprovalRequired && !isAdminOrOwner) {
      const requesterName = selfProfile?.nickname || selfProfile?.username || selfUserId;
      addPendingGroupInvite(groupId, {
        id: `inv-${Date.now()}`,
        userId: `username:${trimmed}`,
        username: trimmed,
        nickname: trimmed,
        requestedBy: selfUserId,
        requestedByName: requesterName,
        createdAtMs: Date.now(),
      });
      setInviteUsername('');
      setFeedback({
        type: 'success',
        text: `已提交「${trimmed}」的入群申请，等待群主或管理员审批`,
      });
      return;
    }

    setInviting(true);
    try {
      const updated = await inviteGroupMemberByUsername(groupId, trimmed);
      setInviteUsername('');
      recordNotice('INVITE', `已邀请 ${trimmed} 加入群聊`);
      setFeedback({
        type: 'success',
        text:
          updated.fanout_mode === 2 && !isReadFanout
            ? `已邀请 ${trimmed}，群人数达到阈值，已自动切换为 ReadFanout 大群读扩散！`
            : `已邀请 ${trimmed} 加入群聊`,
      });
    } catch (err) {
      setFeedback({
        type: 'error',
        text: getErrorMessage(err, '邀请成员失败'),
      });
    } finally {
      setInviting(false);
    }
  };

  const handleApprovePendingInvite = async (inviteId: string, username: string) => {
    setBusyUid(`approve:${inviteId}`);
    setFeedback(null);
    try {
      await inviteGroupMemberByUsername(groupId, username);
      removePendingGroupInvite(groupId, inviteId);
      recordNotice('INVITE_APPROVED', `管理员已同意 ${username} 入群`);
      setFeedback({ type: 'success', text: `已审批通过并邀请 ${username} 入群` });
    } catch (err) {
      setFeedback({ type: 'error', text: getErrorMessage(err, '审批入群失败') });
    } finally {
      setBusyUid(null);
    }
  };

  const handleQuickInviteFriend = async (userId: string, label: string) => {
    setFeedback(null);
    setBusyUid(`invite:${userId}`);
    try {
      const updated = await inviteGroupMembers(groupId, [userId]);
      recordNotice('INVITE', `已邀请 ${label} 加入群聊`);
      setFeedback({
        type: 'success',
        text:
          updated.fanout_mode === 2 && !isReadFanout
            ? `已邀请 ${label}，已自动切换为 ReadFanout 大群读扩散！`
            : `已邀请 ${label} 加入群聊`,
      });
    } catch (err) {
      setFeedback({
        type: 'error',
        text: getErrorMessage(err, '邀请好友失败'),
      });
    } finally {
      setBusyUid(null);
    }
  };

  const handleToggleMuteAll = async () => {
    if (!group || togglingMuteAll) {
      return;
    }
    setFeedback(null);
    setTogglingMuteAll(true);
    try {
      const next = !group.mute_all;
      await setGroupMuteAll(groupId, next);
      recordNotice('MUTE_ALL', next ? '已开启全员禁言' : '已关闭全员禁言');
      setFeedback({
        type: 'success',
        text: next ? '已开启全员禁言（普通成员无法发言）' : '已关闭全员禁言',
      });
    } catch (err) {
      setFeedback({
        type: 'error',
        text: getErrorMessage(err, '更新全员禁言状态失败'),
      });
    } finally {
      setTogglingMuteAll(false);
    }
  };

  const handleMuteMember = async (targetUserId: string, currentlyMuted: boolean) => {
    setFeedback(null);
    setBusyUid(`mute:${targetUserId}`);
    try {
      await muteGroupMember(groupId, targetUserId, currentlyMuted ? 0 : TEN_MINUTES_MS);
      recordNotice(
        'MUTE_MEMBER',
        currentlyMuted ? `已解除成员 ${targetUserId} 禁言` : `已将成员 ${targetUserId} 禁言 10 分钟`,
      );
      setFeedback({
        type: 'success',
        text: currentlyMuted ? '已解除该成员禁言' : '已将该成员禁言 10 分钟',
      });
    } catch (err) {
      setFeedback({
        type: 'error',
        text: getErrorMessage(err, currentlyMuted ? '解除禁言失败' : '禁言失败'),
      });
    } finally {
      setBusyUid(null);
    }
  };

  const handleKickMember = async (targetUserId: string) => {
    setFeedback(null);
    setBusyUid(`kick:${targetUserId}`);
    try {
      await kickGroupMember(groupId, targetUserId);
      recordNotice('KICK', `已将成员 ${targetUserId} 移出群聊`);
      setFeedback({ type: 'success', text: '已将该成员移出群聊' });
    } catch (err) {
      setFeedback({
        type: 'error',
        text: getErrorMessage(err, '踢出成员失败'),
      });
    } finally {
      setBusyUid(null);
    }
  };

  const handleTransferOwner = async (newOwnerId: string, label: string) => {
    setFeedback(null);
    setBusyUid(`transfer:${newOwnerId}`);
    try {
      await transferGroupOwner(groupId, newOwnerId);
      recordNotice('TRANSFER', `群主权限已转让给 ${label}`);
      setFeedback({ type: 'success', text: `已将群主权限转让给 ${label}` });
    } catch (err) {
      setFeedback({
        type: 'error',
        text: getErrorMessage(err, '转让群主失败'),
      });
    } finally {
      setBusyUid(null);
    }
  };

  const handleLeaveGroup = async () => {
    if (leaving) {
      return;
    }
    setFeedback(null);
    setLeaving(true);
    try {
      await leaveGroup(groupId);
      onClose();
    } catch (err) {
      setFeedback({
        type: 'error',
        text: getErrorMessage(err, '退出群聊失败（群主需先转让群主）'),
      });
    } finally {
      setLeaving(false);
    }
  };

  const handleCopyInviteCode = async () => {
    try {
      await navigator.clipboard.writeText(inviteCardCode);
      setCopiedInvite(true);
      setTimeout(() => setCopiedInvite(false), 2000);
    } catch {
      // ignore
    }
  };

  const nowMs = Date.now();

  return (
    <aside className="flex h-full w-[340px] shrink-0 flex-col border-l border-slate-200/85 bg-white dark:border-slate-800/85 dark:bg-slate-900/95">
      {/* 标题栏 */}
      <div className="flex h-16 shrink-0 items-center justify-between border-b border-slate-200/80 px-4 dark:border-slate-800/80">
        <div className="flex items-center gap-2">
          <div className="flex h-7 w-7 items-center justify-center rounded-lg bg-indigo-500/10 text-indigo-600 dark:bg-indigo-500/20 dark:text-indigo-400">
            <Users className="h-4 w-4" />
          </div>
          <div>
            <h2 className="text-xs font-bold tracking-wide">群管理与成员</h2>
            <p className="max-w-[190px] truncate font-mono text-[10px] text-slate-400">
              grp:{groupId}
            </p>
          </div>
        </div>
        <div className="flex items-center gap-1">
          <button
            type="button"
            onClick={() => void refreshGroupDetail(groupId)}
            disabled={loadingMembers}
            className="inline-flex h-7 w-7 items-center justify-center rounded-lg text-slate-400 transition hover:bg-slate-100 hover:text-slate-700 disabled:opacity-40 dark:hover:bg-slate-800 dark:hover:text-slate-200"
            title="刷新群信息与成员"
          >
            <RefreshCw className={`h-3.5 w-3.5 ${loadingMembers ? 'animate-spin' : ''}`} />
          </button>
          <button
            type="button"
            onClick={onClose}
            className="inline-flex h-7 w-7 items-center justify-center rounded-lg text-slate-400 transition hover:bg-slate-100 hover:text-slate-700 dark:hover:bg-slate-800 dark:hover:text-slate-200"
            title="关闭群管理抽屉"
          >
            <X className="h-4 w-4" />
          </button>
        </div>
      </div>

      {/* 内容区 */}
      <div className="flex-1 space-y-4 overflow-y-auto p-4">
        {/* 群概览与二维码邀请卡 */}
        <section className="rounded-2xl border border-slate-200/80 bg-slate-50/70 p-3 dark:border-slate-800 dark:bg-slate-950/70">
          <div className="flex items-start justify-between gap-2">
            <div className="min-w-0">
              <p className="truncate text-sm font-bold text-slate-800 dark:text-slate-100">
                {group?.name || `群聊 ${groupId}`}
              </p>
              <p className="mt-0.5 font-mono text-[11px] text-slate-500 dark:text-slate-400">
                成员 {group?.member_count ?? members.length} / {group?.max_members ?? '--'}
              </p>
            </div>
            <span
              className={`inline-flex shrink-0 items-center gap-1 rounded-full px-2.5 py-1 text-[10px] font-bold ${
                isReadFanout
                  ? 'bg-violet-500/15 text-violet-700 ring-1 ring-violet-500/30 dark:bg-violet-500/20 dark:text-violet-300'
                  : 'bg-emerald-500/15 text-emerald-700 ring-1 ring-emerald-500/30 dark:bg-emerald-500/20 dark:text-emerald-300'
              }`}
            >
              {isReadFanout && <Radio className="h-3 w-3 animate-pulse" />}
              {isReadFanout ? 'ReadFanout 大群读扩散' : 'WriteFanout 写扩散'}
            </span>
          </div>

          <div className="mt-2.5 flex items-center justify-between gap-2 border-t border-slate-200/70 pt-2 dark:border-slate-800">
            <button
              type="button"
              onClick={() => setShowQr((v) => !v)}
              className="inline-flex items-center gap-1 text-[11px] font-medium text-indigo-600 hover:underline dark:text-indigo-400"
            >
              <QrCode className="h-3.5 w-3.5" />
              {showQr ? '收起群二维码名片' : '展开群二维码名片'}
            </button>
            <button
              type="button"
              onClick={() => void handleCopyInviteCode()}
              className="inline-flex items-center gap-1 rounded-md bg-white px-2 py-0.5 text-[10px] font-medium text-slate-600 ring-1 ring-slate-200 hover:bg-slate-50 dark:bg-slate-900 dark:text-slate-300 dark:ring-slate-700"
            >
              {copiedInvite ? <Check className="h-3 w-3 text-emerald-500" /> : <Copy className="h-3 w-3" />}
              {copiedInvite ? '已复制' : '复制邀请码'}
            </button>
          </div>

          {showQr && (
            <div className="mt-2.5 flex items-center gap-3 rounded-xl bg-white p-2.5 dark:bg-slate-900">
              <GroupQrSvg value={inviteCardCode} />
              <div className="min-w-0 flex-1 text-[11px]">
                <p className="font-semibold text-slate-800 dark:text-slate-100">群邀请名片</p>
                <p className="mt-0.5 break-all font-mono text-[10px] text-slate-400">
                  {inviteCardCode}
                </p>
                <p className="mt-1 text-[10px] text-slate-500">
                  扫码或发送邀请码即可加入群聊
                </p>
              </div>
            </div>
          )}
        </section>

        {feedback && (
          <div
            className={`flex items-center gap-1.5 rounded-xl px-3 py-2 text-xs ${
              feedback.type === 'error'
                ? 'bg-rose-50 text-rose-600 dark:bg-rose-950/60 dark:text-rose-300'
                : 'bg-emerald-50 text-emerald-700 dark:bg-emerald-950/60 dark:text-emerald-300'
            }`}
          >
            {feedback.type === 'error' ? (
              <AlertCircle className="h-3.5 w-3.5 shrink-0" />
            ) : (
              <CheckCircle2 className="h-3.5 w-3.5 shrink-0" />
            )}
            <span>{feedback.text}</span>
          </div>
        )}

        {/* 群公告 */}
        <section className="rounded-2xl border border-slate-200/80 bg-white p-3 dark:border-slate-800 dark:bg-slate-950/60">
          <div className="mb-1.5 flex items-center justify-between">
            <span className="inline-flex items-center gap-1.5 text-xs font-semibold text-slate-800 dark:text-slate-100">
              <Megaphone className="h-3.5 w-3.5 text-amber-500" />
              群公告
            </span>
            {isAdminOrOwner && (
              <button
                type="button"
                onClick={() => {
                  setAnnouncementDraft(groupMeta?.announcement?.text ?? '');
                  setEditingAnnouncement((v) => !v);
                }}
                className="inline-flex items-center gap-1 text-[11px] font-medium text-indigo-600 hover:underline dark:text-indigo-400"
              >
                <Pencil className="h-3 w-3" />
                {editingAnnouncement ? '取消' : '编辑'}
              </button>
            )}
          </div>
          {editingAnnouncement ? (
            <form onSubmit={handleSaveAnnouncement} className="space-y-2">
              <textarea
                rows={3}
                value={announcementDraft}
                onChange={(e) => setAnnouncementDraft(e.target.value)}
                placeholder="输入群公告内容..."
                className="w-full rounded-xl border border-slate-200 bg-slate-50 p-2 text-xs outline-none focus:border-indigo-500 dark:border-slate-700 dark:bg-slate-900"
              />
              <div className="flex justify-end">
                <button
                  type="submit"
                  className="rounded-lg bg-indigo-600 px-3 py-1 text-xs font-semibold text-white hover:bg-indigo-500"
                >
                  发布公告
                </button>
              </div>
            </form>
          ) : groupMeta?.announcement ? (
            <div className="text-xs leading-relaxed text-slate-600 dark:text-slate-300">
              <p className="whitespace-pre-wrap">{groupMeta.announcement.text}</p>
              <p className="mt-1 text-[10px] text-slate-400">
                由 {groupMeta.announcement.updatedByName} 更新于{' '}
                {formatMessageTime(groupMeta.announcement.updatedAtMs)}
              </p>
            </div>
          ) : (
            <p className="text-[11px] text-slate-400">
              {isAdminOrOwner ? '暂无群公告，点击右上角发布' : '暂无群公告'}
            </p>
          )}
        </section>

        {/* 我在本群的昵称 */}
        <section className="rounded-2xl border border-slate-200/80 bg-white p-3 dark:border-slate-800 dark:bg-slate-950/60">
          <p className="mb-1.5 text-xs font-semibold text-slate-800 dark:text-slate-100">
            我在本群的昵称
          </p>
          <form onSubmit={handleSaveMyNickname} className="flex items-center gap-2">
            <input
              type="text"
              value={myNickDraft}
              onChange={(e) => setMyNickDraft(e.target.value)}
              placeholder="留空则使用默认昵称..."
              className="flex-1 rounded-xl border border-slate-200 bg-slate-50 px-2.5 py-1.5 text-xs outline-none focus:border-indigo-500 dark:border-slate-700 dark:bg-slate-900"
            />
            <button
              type="submit"
              className="rounded-xl bg-slate-800 px-3 py-1.5 text-xs font-medium text-white hover:bg-slate-700 dark:bg-indigo-600 dark:hover:bg-indigo-500"
            >
              保存
            </button>
          </form>
        </section>

        {/* 邀请新成员与入群审批 */}
        <section className="space-y-2">
          <span className="text-[11px] font-semibold uppercase tracking-wider text-slate-400">
            邀请新成员
          </span>
          <form onSubmit={handleInviteByUsername} className="flex items-center gap-2">
            <input
              type="text"
              value={inviteUsername}
              onChange={(e) => setInviteUsername(e.target.value)}
              placeholder={
                inviteApprovalRequired && !isAdminOrOwner
                  ? '输入用户名提交入群申请...'
                  : '输入用户名邀请入群...'
              }
              className="flex-1 rounded-xl border border-slate-200 bg-slate-50 px-3 py-2 text-xs outline-none transition focus:border-indigo-500 focus:bg-white focus:ring-2 focus:ring-indigo-500/20 dark:border-slate-800 dark:bg-slate-950/70 dark:focus:border-indigo-400"
            />
            <button
              type="submit"
              disabled={inviting || !inviteUsername.trim()}
              className="inline-flex h-8.5 shrink-0 items-center gap-1 rounded-xl bg-indigo-600 px-3 text-xs font-medium text-white shadow-xs transition hover:bg-indigo-500 disabled:opacity-50"
            >
              {inviting ? (
                <Loader2 className="h-3.5 w-3.5 animate-spin" />
              ) : (
                <UserPlus className="h-3.5 w-3.5" />
              )}
              {inviteApprovalRequired && !isAdminOrOwner ? '申请' : '邀请'}
            </button>
          </form>

          {isAdminOrOwner && pendingInvites.length > 0 && (
            <div className="space-y-1.5 rounded-xl border border-amber-200 bg-amber-50/60 p-2.5 dark:border-amber-800/60 dark:bg-amber-950/30">
              <p className="flex items-center gap-1 text-[11px] font-semibold text-amber-800 dark:text-amber-300">
                <ShieldAlert className="h-3.5 w-3.5" />
                待审批入群邀请 ({pendingInvites.length})
              </p>
              {pendingInvites.map((inv) => (
                <div
                  key={inv.id}
                  className="flex items-center justify-between gap-2 rounded-lg bg-white px-2.5 py-1.5 text-[11px] dark:bg-slate-900"
                >
                  <div className="min-w-0">
                    <p className="truncate font-semibold">@{inv.username}</p>
                    <p className="text-[10px] text-slate-400">邀请人：{inv.requestedByName}</p>
                  </div>
                  <div className="flex shrink-0 items-center gap-1">
                    <button
                      type="button"
                      onClick={() => removePendingGroupInvite(groupId, inv.id)}
                      className="rounded border border-slate-200 px-1.5 py-0.5 text-[10px] text-slate-500 hover:bg-rose-50 hover:text-rose-600 dark:border-slate-700"
                    >
                      拒绝
                    </button>
                    <button
                      type="button"
                      disabled={busyUid === `approve:${inv.id}`}
                      onClick={() => void handleApprovePendingInvite(inv.id, inv.username)}
                      className="rounded bg-emerald-600 px-2 py-0.5 text-[10px] font-semibold text-white hover:bg-emerald-500 disabled:opacity-50"
                    >
                      同意
                    </button>
                  </div>
                </div>
              ))}
            </div>
          )}

          {invitableFriends.length > 0 && (
            <div className="space-y-1">
              <p className="text-[10px] text-slate-400">快捷邀请好友：</p>
              <div className="flex flex-wrap gap-1.5">
                {invitableFriends.slice(0, 8).map((friend) => {
                  const p = userProfiles[friend.user_id];
                  const label = friend.remark || p?.nickname || p?.username || friend.user_id;
                  const busy = busyUid === `invite:${friend.user_id}`;
                  return (
                    <button
                      key={friend.user_id}
                      type="button"
                      disabled={busy}
                      onClick={() => void handleQuickInviteFriend(friend.user_id, label)}
                      className="inline-flex items-center gap-1 rounded-full border border-slate-200 bg-white px-2.5 py-1 text-[11px] font-medium text-slate-700 transition hover:border-indigo-400 hover:bg-indigo-50 hover:text-indigo-700 disabled:opacity-50 dark:border-slate-700 dark:bg-slate-900 dark:text-slate-300 dark:hover:border-indigo-500 dark:hover:bg-indigo-950/50"
                    >
                      {busy ? (
                        <Loader2 className="h-3 w-3 animate-spin" />
                      ) : (
                        <UserPlus className="h-3 w-3 text-indigo-500" />
                      )}
                      {label}
                    </button>
                  );
                })}
              </div>
            </div>
          )}
        </section>

        {/* 群权限开关：全员禁言 & 入群审批 */}
        <section className="space-y-3 rounded-2xl border border-slate-200/80 bg-white p-3 dark:border-slate-800 dark:bg-slate-950/60">
          <div className="flex items-center justify-between gap-3">
            <div>
              <p className="text-xs font-semibold text-slate-800 dark:text-slate-100">全员禁言</p>
              <p className="text-[11px] text-slate-400">开启后仅群主和管理员可发送消息</p>
            </div>
            <button
              type="button"
              role="switch"
              aria-checked={Boolean(group?.mute_all)}
              disabled={!isAdminOrOwner || togglingMuteAll}
              onClick={() => void handleToggleMuteAll()}
              className={`relative inline-flex h-6 w-11 shrink-0 items-center rounded-full transition disabled:cursor-not-allowed disabled:opacity-45 ${
                group?.mute_all ? 'bg-amber-500' : 'bg-slate-300 dark:bg-slate-700'
              }`}
              title={isAdminOrOwner ? '切换全员禁言' : '仅群主或管理员可操作'}
            >
              <span
                className={`inline-block h-4.5 w-4.5 transform rounded-full bg-white shadow-xs transition ${
                  group?.mute_all ? 'translate-x-5.5' : 'translate-x-1'
                }`}
              />
            </button>
          </div>

          <div className="flex items-center justify-between gap-3 border-t border-slate-100 pt-2.5 dark:border-slate-800">
            <div>
              <p className="text-xs font-semibold text-slate-800 dark:text-slate-100">
                入群需管理员审批
              </p>
              <p className="text-[11px] text-slate-400">普通成员邀请新人需经群主/管理员确认</p>
            </div>
            <button
              type="button"
              role="switch"
              aria-checked={inviteApprovalRequired}
              disabled={!isAdminOrOwner}
              onClick={() => setGroupInviteApproval(groupId, !inviteApprovalRequired)}
              className={`relative inline-flex h-6 w-11 shrink-0 items-center rounded-full transition disabled:cursor-not-allowed disabled:opacity-45 ${
                inviteApprovalRequired ? 'bg-indigo-600' : 'bg-slate-300 dark:bg-slate-700'
              }`}
              title={isAdminOrOwner ? '切换入群审批开关' : '仅群主或管理员可操作'}
            >
              <span
                className={`inline-block h-4.5 w-4.5 transform rounded-full bg-white shadow-xs transition ${
                  inviteApprovalRequired ? 'translate-x-5.5' : 'translate-x-1'
                }`}
              />
            </button>
          </div>
        </section>

        {/* 群管理动态 / 通知日志 */}
        {groupNotices.length > 0 && (
          <section className="space-y-1.5 rounded-2xl border border-slate-200/80 bg-slate-50/70 p-3 dark:border-slate-800 dark:bg-slate-950/60">
            <p className="flex items-center gap-1.5 text-[11px] font-semibold text-slate-600 dark:text-slate-300">
              <Bell className="h-3.5 w-3.5 text-indigo-500" />
              最近群管理动态
            </p>
            <ul className="space-y-1 text-[11px] text-slate-500 dark:text-slate-400">
              {groupNotices.slice(0, 6).map((n) => (
                <li key={n.id} className="flex items-start justify-between gap-2">
                  <span className="truncate">{n.text}</span>
                  <span className="shrink-0 font-mono text-[10px] opacity-70">
                    {formatMessageTime(n.occurredAtMs)}
                  </span>
                </li>
              ))}
            </ul>
          </section>
        )}

        {/* 成员列表 */}
        <section className="space-y-2">
          <div className="flex items-center justify-between">
            <span className="text-[11px] font-semibold uppercase tracking-wider text-slate-400">
              群成员 ({members.length})
            </span>
            {loadingMembers && <Loader2 className="h-3.5 w-3.5 animate-spin text-indigo-500" />}
          </div>

          <ul className="space-y-1.5">
            {members.map((member) => {
              const profile = userProfiles[member.user_id];
              const isSelf = member.user_id === selfUserId;
              const groupNick = groupMeta?.nickByUid?.[member.user_id];
              const name =
                groupNick || profile?.nickname || profile?.username || `用户 ${member.user_id}`;
              const muteText = formatRemainingMute(member.muted_until_ms, nowMs);
              const isMuted = Boolean(muteText);
              const canManageTarget = !isSelf && isAdminOrOwner && selfRole > member.role;
              const canTransfer = !isSelf && isOwner;

              return (
                <li
                  key={member.user_id}
                  className="rounded-2xl border border-slate-200/75 bg-white p-2.5 dark:border-slate-800/80 dark:bg-slate-950/60"
                >
                  <div className="flex items-center gap-2.5">
                    <button
                      type="button"
                      onClick={() => onOpenUserProfile?.(member.user_id)}
                      className={`flex h-8.5 w-8.5 shrink-0 items-center justify-center rounded-xl bg-gradient-to-br text-xs font-bold text-white transition hover:scale-105 ${getAvatarGradient(member.user_id)}`}
                    >
                      {getAvatarInitial(name)}
                    </button>
                    <div className="min-w-0 flex-1">
                      <div className="flex flex-wrap items-center gap-1.5">
                        <button
                          type="button"
                          onClick={() => onOpenUserProfile?.(member.user_id)}
                          className="truncate text-xs font-semibold text-slate-800 hover:text-indigo-600 dark:text-slate-100 dark:hover:text-indigo-400"
                        >
                          {name}
                          {isSelf ? ' (我)' : ''}
                        </button>
                        {member.role === 3 && (
                          <span className="inline-flex items-center gap-0.5 rounded-md bg-amber-100 px-1.5 py-0.2 text-[10px] font-bold text-amber-800 dark:bg-amber-950/80 dark:text-amber-300">
                            <Crown className="h-2.5 w-2.5" />
                            群主
                          </span>
                        )}
                        {member.role === 2 && (
                          <span className="inline-flex items-center gap-0.5 rounded-md bg-indigo-100 px-1.5 py-0.2 text-[10px] font-bold text-indigo-700 dark:bg-indigo-950/80 dark:text-indigo-300">
                            <Shield className="h-2.5 w-2.5" />
                            管理员
                          </span>
                        )}
                        {member.role === 1 && (
                          <span className="rounded-md bg-slate-100 px-1.5 py-0.2 text-[10px] font-medium text-slate-500 dark:bg-slate-800 dark:text-slate-400">
                            成员
                          </span>
                        )}
                      </div>
                      <div className="mt-0.5 flex items-center gap-1.5">
                        <span className="truncate font-mono text-[10px] text-slate-400">
                          {profile?.username ? `@${profile.username}` : `ID:${member.user_id}`}
                        </span>
                        {muteText && (
                          <span className="rounded bg-rose-100 px-1.5 py-0.2 text-[10px] font-medium text-rose-700 dark:bg-rose-950/70 dark:text-rose-300">
                            {muteText}
                          </span>
                        )}
                      </div>
                    </div>
                  </div>

                  {(canManageTarget || canTransfer) && (
                    <div className="mt-2 flex flex-wrap items-center justify-end gap-1.5 border-t border-slate-100 pt-2 dark:border-slate-800/80">
                      {canManageTarget && (
                        <>
                          <button
                            type="button"
                            disabled={busyUid === `mute:${member.user_id}`}
                            onClick={() => void handleMuteMember(member.user_id, isMuted)}
                            className={`inline-flex items-center gap-1 rounded-lg px-2 py-1 text-[10px] font-medium transition disabled:opacity-50 ${
                              isMuted
                                ? 'bg-emerald-50 text-emerald-700 hover:bg-emerald-100 dark:bg-emerald-950/60 dark:text-emerald-300'
                                : 'bg-amber-50 text-amber-700 hover:bg-amber-100 dark:bg-amber-950/60 dark:text-amber-300'
                            }`}
                          >
                            {busyUid === `mute:${member.user_id}` ? (
                              <Loader2 className="h-3 w-3 animate-spin" />
                            ) : isMuted ? (
                              <Volume2 className="h-3 w-3" />
                            ) : (
                              <VolumeX className="h-3 w-3" />
                            )}
                            {isMuted ? '解除禁言' : '禁言10分钟'}
                          </button>

                          <button
                            type="button"
                            disabled={busyUid === `kick:${member.user_id}`}
                            onClick={() => void handleKickMember(member.user_id)}
                            className="inline-flex items-center gap-1 rounded-lg bg-rose-50 px-2 py-1 text-[10px] font-medium text-rose-600 transition hover:bg-rose-100 disabled:opacity-50 dark:bg-rose-950/60 dark:text-rose-300"
                          >
                            {busyUid === `kick:${member.user_id}` ? (
                              <Loader2 className="h-3 w-3 animate-spin" />
                            ) : (
                              <UserMinus className="h-3 w-3" />
                            )}
                            踢出
                          </button>
                        </>
                      )}

                      {canTransfer && (
                        <button
                          type="button"
                          disabled={busyUid === `transfer:${member.user_id}`}
                          onClick={() => void handleTransferOwner(member.user_id, name)}
                          className="inline-flex items-center gap-1 rounded-lg bg-slate-100 px-2 py-1 text-[10px] font-medium text-slate-600 transition hover:bg-amber-50 hover:text-amber-700 disabled:opacity-50 dark:bg-slate-800 dark:text-slate-300 dark:hover:bg-amber-950/60 dark:hover:text-amber-300"
                        >
                          {busyUid === `transfer:${member.user_id}` ? (
                            <Loader2 className="h-3 w-3 animate-spin" />
                          ) : (
                            <Crown className="h-3 w-3" />
                          )}
                          转群主
                        </button>
                      )}
                    </div>
                  )}
                </li>
              );
            })}
          </ul>
        </section>
      </div>

      {/* 底部退出群聊按钮 */}
      <div className="shrink-0 border-t border-slate-200/80 p-3 dark:border-slate-800/80">
        <button
          type="button"
          disabled={leaving}
          onClick={() => void handleLeaveGroup()}
          className="flex w-full items-center justify-center gap-1.5 rounded-xl border border-rose-200 bg-rose-50 px-3 py-2 text-xs font-semibold text-rose-600 transition hover:bg-rose-100 disabled:opacity-50 dark:border-rose-900/60 dark:bg-rose-950/50 dark:text-rose-300 dark:hover:bg-rose-950/80"
        >
          {leaving ? <Loader2 className="h-3.5 w-3.5 animate-spin" /> : <LogOut className="h-3.5 w-3.5" />}
          退出群聊
        </button>
      </div>
    </aside>
  );
}
