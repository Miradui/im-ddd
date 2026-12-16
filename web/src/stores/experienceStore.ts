import { create } from 'zustand';

export type ThemePreference = 'light' | 'dark' | 'system';
export type LocalePreference = 'zh-CN' | 'en-US';

export interface ReplyTarget {
  msgId: string;
  seq: number;
  senderId: string;
  senderName: string;
  msgType: string;
  preview: string;
}

export interface FriendMeta {
  remark?: string;
  group?: string;
}

export interface GroupAnnouncement {
  text: string;
  updatedBy: string;
  updatedByName: string;
  updatedAtMs: number;
}

export interface PendingGroupInvite {
  id: string;
  userId: string;
  username: string;
  nickname: string;
  requestedBy: string;
  requestedByName: string;
  createdAtMs: number;
}

export interface PinnedGroupMessage {
  msgId: string;
  seq: number;
  senderName: string;
  preview: string;
  pinnedBy: string;
  pinnedAtMs: number;
}

export interface GroupMeta {
  announcement?: GroupAnnouncement;
  nickByUid?: Record<string, string>;
  inviteApprovalRequired?: boolean;
  pendingInvites?: PendingGroupInvite[];
  pinnedMsg?: PinnedGroupMessage;
}

export interface GroupAdminNotice {
  id: string;
  eventType: string;
  text: string;
  occurredAtMs: number;
}

interface PersistedAccountUX {
  reactionsByMsg: Record<string, Record<string, string[]>>;
  friendMetaByUid: Record<string, FriendMeta>;
  friendGroups: string[];
  groupMetaById: Record<string, GroupMeta>;
  groupNoticesById: Record<string, GroupAdminNotice[]>;
}

const GLOBAL_PREFS_KEY = 'im_ddd_global_prefs_v1';
const DEFAULT_FRIEND_GROUPS = ['常用', '同事', '朋友'];

interface GlobalPrefs {
  theme: ThemePreference;
  locale: LocalePreference;
  desktopNotifications: boolean;
}

function getStorage(): Storage | null {
  try {
    if (typeof window !== 'undefined' && window.localStorage) {
      return window.localStorage;
    }
  } catch {
    // ignore private browsing restrictions
  }
  return null;
}

function loadGlobalPrefs(): GlobalPrefs {
  const storage = getStorage();
  if (!storage) {
    return { theme: 'system', locale: 'zh-CN', desktopNotifications: false };
  }
  try {
    const raw = storage.getItem(GLOBAL_PREFS_KEY);
    if (raw) {
      const parsed = JSON.parse(raw) as Partial<GlobalPrefs>;
      const theme: ThemePreference =
        parsed.theme === 'light' || parsed.theme === 'dark' || parsed.theme === 'system'
          ? parsed.theme
          : 'system';
      const locale: LocalePreference = parsed.locale === 'en-US' ? 'en-US' : 'zh-CN';
      return {
        theme,
        locale,
        desktopNotifications: Boolean(parsed.desktopNotifications),
      };
    }
  } catch {
    // ignore corrupt prefs
  }
  return { theme: 'system', locale: 'zh-CN', desktopNotifications: false };
}

function saveGlobalPrefs(prefs: GlobalPrefs): void {
  const storage = getStorage();
  if (!storage) return;
  try {
    storage.setItem(GLOBAL_PREFS_KEY, JSON.stringify(prefs));
  } catch {
    // ignore quota errors
  }
}

function accountStorageKey(userId: string): string {
  return `im_ddd_ux_v1:${userId}`;
}

function emptyAccountUX(): PersistedAccountUX {
  return {
    reactionsByMsg: {},
    friendMetaByUid: {},
    friendGroups: [...DEFAULT_FRIEND_GROUPS],
    groupMetaById: {},
    groupNoticesById: {},
  };
}

function loadAccountUX(userId: string): PersistedAccountUX {
  if (!userId) return emptyAccountUX();
  const storage = getStorage();
  if (!storage) return emptyAccountUX();
  try {
    const raw = storage.getItem(accountStorageKey(userId));
    if (!raw) return emptyAccountUX();
    const parsed = JSON.parse(raw) as Partial<PersistedAccountUX>;
    return {
      reactionsByMsg: parsed.reactionsByMsg ?? {},
      friendMetaByUid: parsed.friendMetaByUid ?? {},
      friendGroups:
        Array.isArray(parsed.friendGroups) && parsed.friendGroups.length > 0
          ? parsed.friendGroups
          : [...DEFAULT_FRIEND_GROUPS],
      groupMetaById: parsed.groupMetaById ?? {},
      groupNoticesById: parsed.groupNoticesById ?? {},
    };
  } catch {
    return emptyAccountUX();
  }
}

function saveAccountUX(userId: string, data: PersistedAccountUX): void {
  if (!userId) return;
  const storage = getStorage();
  if (!storage) return;
  try {
    storage.setItem(accountStorageKey(userId), JSON.stringify(data));
  } catch {
    // ignore quota errors
  }
}

export interface ExperienceState {
  accountUserId: string;
  theme: ThemePreference;
  locale: LocalePreference;
  desktopNotifications: boolean;
  reactionsByMsg: Record<string, Record<string, string[]>>;
  friendMetaByUid: Record<string, FriendMeta>;
  friendGroups: string[];
  groupMetaById: Record<string, GroupMeta>;
  groupNoticesById: Record<string, GroupAdminNotice[]>;
  replyTargetByConv: Record<string, ReplyTarget | null>;

  hydrateForAccount: (userId: string) => void;
  setTheme: (theme: ThemePreference) => void;
  setLocale: (locale: LocalePreference) => void;
  setDesktopNotifications: (enabled: boolean) => void;

  setReplyTarget: (conversationId: string, target: ReplyTarget | null) => void;
  toggleReaction: (msgKey: string, emoji: string, userId: string) => void;

  setFriendMeta: (userId: string, patch: FriendMeta) => void;
  addFriendGroup: (groupName: string) => void;

  setGroupAnnouncement: (groupId: string, announcement: GroupAnnouncement | undefined) => void;
  setGroupNickname: (groupId: string, userId: string, nickname: string) => void;
  setGroupInviteApproval: (groupId: string, required: boolean) => void;
  addPendingGroupInvite: (groupId: string, invite: PendingGroupInvite) => void;
  removePendingGroupInvite: (groupId: string, inviteId: string) => void;
  setGroupPinnedMsg: (groupId: string, pinned: PinnedGroupMessage | undefined) => void;
  pushGroupNotice: (groupId: string, notice: GroupAdminNotice) => void;

  resetAccountState: () => void;
}

const initialGlobal = loadGlobalPrefs();

function persistAccount(state: ExperienceState): void {
  if (!state.accountUserId) return;
  saveAccountUX(state.accountUserId, {
    reactionsByMsg: state.reactionsByMsg,
    friendMetaByUid: state.friendMetaByUid,
    friendGroups: state.friendGroups,
    groupMetaById: state.groupMetaById,
    groupNoticesById: state.groupNoticesById,
  });
}

export const useExperienceStore = create<ExperienceState>((set, get) => ({
  accountUserId: '',
  theme: initialGlobal.theme,
  locale: initialGlobal.locale,
  desktopNotifications: initialGlobal.desktopNotifications,
  ...emptyAccountUX(),
  replyTargetByConv: {},

  hydrateForAccount: (userId) => {
    const loaded = loadAccountUX(userId);
    set({
      accountUserId: userId,
      ...loaded,
      replyTargetByConv: {},
    });
  },

  setTheme: (theme) => {
    set({ theme });
    const s = get();
    saveGlobalPrefs({
      theme,
      locale: s.locale,
      desktopNotifications: s.desktopNotifications,
    });
  },

  setLocale: (locale) => {
    set({ locale });
    const s = get();
    saveGlobalPrefs({
      theme: s.theme,
      locale,
      desktopNotifications: s.desktopNotifications,
    });
  },

  setDesktopNotifications: (desktopNotifications) => {
    set({ desktopNotifications });
    const s = get();
    saveGlobalPrefs({
      theme: s.theme,
      locale: s.locale,
      desktopNotifications,
    });
  },

  setReplyTarget: (conversationId, target) => {
    set((state) => ({
      replyTargetByConv: {
        ...state.replyTargetByConv,
        [conversationId]: target,
      },
    }));
  },

  toggleReaction: (msgKey, emoji, userId) => {
    if (!msgKey || !emoji || !userId) return;
    set((state) => {
      const prevForMsg = state.reactionsByMsg[msgKey] ?? {};
      const prevUsers = prevForMsg[emoji] ?? [];
      const exists = prevUsers.includes(userId);
      const nextUsers = exists
        ? prevUsers.filter((id) => id !== userId)
        : [...prevUsers, userId];
      const nextForMsg = { ...prevForMsg };
      if (nextUsers.length === 0) {
        delete nextForMsg[emoji];
      } else {
        nextForMsg[emoji] = nextUsers;
      }
      const nextReactions = { ...state.reactionsByMsg };
      if (Object.keys(nextForMsg).length === 0) {
        delete nextReactions[msgKey];
      } else {
        nextReactions[msgKey] = nextForMsg;
      }
      const nextState = { ...state, reactionsByMsg: nextReactions };
      persistAccount(nextState);
      return { reactionsByMsg: nextReactions };
    });
  },

  setFriendMeta: (userId, patch) => {
    if (!userId) return;
    set((state) => {
      const prev = state.friendMetaByUid[userId] ?? {};
      const merged: FriendMeta = {
        remark: patch.remark !== undefined ? patch.remark.trim() || undefined : prev.remark,
        group: patch.group !== undefined ? patch.group.trim() || undefined : prev.group,
      };
      const next = { ...state.friendMetaByUid, [userId]: merged };
      const nextState = { ...state, friendMetaByUid: next };
      persistAccount(nextState);
      return { friendMetaByUid: next };
    });
  },

  addFriendGroup: (groupName) => {
    const trimmed = groupName.trim();
    if (!trimmed) return;
    set((state) => {
      if (state.friendGroups.includes(trimmed)) return state;
      const next = [...state.friendGroups, trimmed];
      const nextState = { ...state, friendGroups: next };
      persistAccount(nextState);
      return { friendGroups: next };
    });
  },

  setGroupAnnouncement: (groupId, announcement) => {
    if (!groupId) return;
    set((state) => {
      const prev = state.groupMetaById[groupId] ?? {};
      const next = {
        ...state.groupMetaById,
        [groupId]: { ...prev, announcement },
      };
      const nextState = { ...state, groupMetaById: next };
      persistAccount(nextState);
      return { groupMetaById: next };
    });
  },

  setGroupNickname: (groupId, userId, nickname) => {
    if (!groupId || !userId) return;
    set((state) => {
      const prev = state.groupMetaById[groupId] ?? {};
      const nextNicks = { ...(prev.nickByUid ?? {}) };
      const trimmed = nickname.trim();
      if (trimmed) {
        nextNicks[userId] = trimmed;
      } else {
        delete nextNicks[userId];
      }
      const next = {
        ...state.groupMetaById,
        [groupId]: { ...prev, nickByUid: nextNicks },
      };
      const nextState = { ...state, groupMetaById: next };
      persistAccount(nextState);
      return { groupMetaById: next };
    });
  },

  setGroupInviteApproval: (groupId, required) => {
    if (!groupId) return;
    set((state) => {
      const prev = state.groupMetaById[groupId] ?? {};
      const next = {
        ...state.groupMetaById,
        [groupId]: { ...prev, inviteApprovalRequired: required },
      };
      const nextState = { ...state, groupMetaById: next };
      persistAccount(nextState);
      return { groupMetaById: next };
    });
  },

  addPendingGroupInvite: (groupId, invite) => {
    if (!groupId) return;
    set((state) => {
      const prev = state.groupMetaById[groupId] ?? {};
      const existing = prev.pendingInvites ?? [];
      if (existing.some((x) => x.userId === invite.userId)) {
        return state;
      }
      const next = {
        ...state.groupMetaById,
        [groupId]: { ...prev, pendingInvites: [invite, ...existing] },
      };
      const nextState = { ...state, groupMetaById: next };
      persistAccount(nextState);
      return { groupMetaById: next };
    });
  },

  removePendingGroupInvite: (groupId, inviteId) => {
    if (!groupId) return;
    set((state) => {
      const prev = state.groupMetaById[groupId] ?? {};
      const nextInvites = (prev.pendingInvites ?? []).filter((x) => x.id !== inviteId);
      const next = {
        ...state.groupMetaById,
        [groupId]: { ...prev, pendingInvites: nextInvites },
      };
      const nextState = { ...state, groupMetaById: next };
      persistAccount(nextState);
      return { groupMetaById: next };
    });
  },

  setGroupPinnedMsg: (groupId, pinnedMsg) => {
    if (!groupId) return;
    set((state) => {
      const prev = state.groupMetaById[groupId] ?? {};
      const next = {
        ...state.groupMetaById,
        [groupId]: { ...prev, pinnedMsg },
      };
      const nextState = { ...state, groupMetaById: next };
      persistAccount(nextState);
      return { groupMetaById: next };
    });
  },

  pushGroupNotice: (groupId, notice) => {
    if (!groupId) return;
    set((state) => {
      const prev = state.groupNoticesById[groupId] ?? [];
      const nextList = [notice, ...prev].slice(0, 50);
      const next = { ...state.groupNoticesById, [groupId]: nextList };
      const nextState = { ...state, groupNoticesById: next };
      persistAccount(nextState);
      return { groupNoticesById: next };
    });
  },

  resetAccountState: () => {
    set({
      accountUserId: '',
      ...emptyAccountUX(),
      replyTargetByConv: {},
    });
  },
}));
