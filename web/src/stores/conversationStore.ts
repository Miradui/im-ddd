import { create } from 'zustand';
import {
  makeGroupConversationId,
  makeSingleConversationId,
  parseGroupConversationId,
  parseSingleConversationPeerId,
  type ConversationDTO,
  type GroupInfoDTO,
  type UserProfileDTO,
} from '@/core/api/http-client';
import type { ChatMessage, MessageRecalledEvent, ReadReceiptEvent } from '@/core/im-client';
import type { FanoutModeValue, StoredConversation } from '@/core/storage/db';

export interface ConversationView {
  conversationId: string;
  convType: 'single' | 'group';
  fanoutMode: FanoutModeValue;
  peerId: string;
  title: string;
  username: string;
  avatar: string;
  localSeq: number;
  serverMaxSeq: number;
  minVisibleSeq: number;
  readSeq: number;
  peerReadSeq: number;
  unreadCount: number;
  isPinned: boolean;
  isMuted: boolean;
  draft: string;
  lastMessagePreview: string;
  previewSeq?: number;
  lastMessageAtMs: number;
  syncVersion: number;
}

function sortConversationIds(map: Record<string, ConversationView>): string[] {
  return Object.values(map)
    .sort((a, b) => {
      if (a.isPinned !== b.isPinned) {
        return a.isPinned ? -1 : 1;
      }
      if (b.lastMessageAtMs !== a.lastMessageAtMs) {
        return b.lastMessageAtMs - a.lastMessageAtMs;
      }
      return a.conversationId.localeCompare(b.conversationId);
    })
    .map((c) => c.conversationId);
}

export interface ConversationState {
  conversations: Record<string, ConversationView>;
  orderedIds: string[];
  activeConversationId: string | null;
  userProfiles: Record<string, UserProfileDTO>;
  memberReadSeqs: Record<string, Record<string, number>>;
  unreadAnchorByConv: Record<string, { readSeq: number; unreadCount: number }>;
  syncVersion: number;

  setActiveConversation: (conversationId: string | null) => void;
  clearUnreadAnchor: (conversationId: string) => void;
  setConversationDraft: (conversationId: string, draft: string) => void;
  upsertProfiles: (profiles: readonly UserProfileDTO[]) => void;
  openDirectChat: (selfUserId: string, peer: UserProfileDTO) => string;
  openGroupChat: (group: GroupInfoDTO) => string;
  syncGroupMetadata: (groups: readonly GroupInfoDTO[]) => void;
  updateGroupFanoutMode: (groupId: string, fanoutMode: FanoutModeValue) => void;
  updateServerMaxSeq: (
    conversationId: string,
    maxSeq: number,
    fanoutMode?: FanoutModeValue,
  ) => void;
  removeConversation: (conversationId: string) => void;
  hydrateFromDb: (storedList: readonly StoredConversation[]) => void;
  applySyncedConversations: (
    dtos: readonly ConversationDTO[],
    latestVersion: number,
    profiles: readonly UserProfileDTO[],
    selfUserId: string,
  ) => void;
  onMessageActivity: (params: {
    message: ChatMessage;
    selfUserId: string;
    localSeq?: number;
    isSelfSync?: boolean;
  }) => void;
  updateLocalSeq: (conversationId: string, localSeq: number) => void;
  applyLocalMarkRead: (conversationId: string, readSeq: number, unreadCount: number) => void;
  applyReadReceipt: (event: ReadReceiptEvent, selfUserId: string) => void;
  applyMessageRecalled: (event: MessageRecalledEvent) => void;
  applyConversationSettings: (
    conversationId: string,
    settings: { isPinned?: boolean; isMuted?: boolean; draft?: string },
  ) => void;
  applyConversationCleared: (conversationId: string, minVisibleSeq: number) => void;
  reset: () => void;
}

export const useConversationStore = create<ConversationState>((set, get) => ({
  conversations: {},
  orderedIds: [],
  activeConversationId: null,
  userProfiles: {},
  memberReadSeqs: {},
  unreadAnchorByConv: {},
  syncVersion: 0,

  setActiveConversation: (conversationId) =>
    set((state) => {
      const nextAnchors = { ...state.unreadAnchorByConv };
      if (state.activeConversationId && state.activeConversationId !== conversationId) {
        delete nextAnchors[state.activeConversationId];
      }
      if (conversationId) {
        const conv = state.conversations[conversationId];
        if (conv && conv.unreadCount > 0 && !nextAnchors[conversationId]) {
          nextAnchors[conversationId] = {
            readSeq: conv.readSeq,
            unreadCount: conv.unreadCount,
          };
        }
      }
      return {
        activeConversationId: conversationId,
        unreadAnchorByConv: nextAnchors,
      };
    }),

  clearUnreadAnchor: (conversationId) =>
    set((state) => {
      if (!state.unreadAnchorByConv[conversationId]) return state;
      const next = { ...state.unreadAnchorByConv };
      delete next[conversationId];
      return { unreadAnchorByConv: next };
    }),

  setConversationDraft: (conversationId, draft) =>
    set((state) => {
      const conv = state.conversations[conversationId];
      if (!conv || conv.draft === draft) return state;
      return {
        conversations: {
          ...state.conversations,
          [conversationId]: {
            ...conv,
            draft,
          },
        },
      };
    }),

  upsertProfiles: (profiles) => {
    if (profiles.length === 0) {
      return;
    }
    set((state) => {
      const nextProfiles = { ...state.userProfiles };
      for (const p of profiles) {
        nextProfiles[p.user_id] = p;
      }

      // 同步刷新已有单聊会话的昵称/用户名/头像
      const nextConvs = { ...state.conversations };
      let convChanged = false;
      for (const conv of Object.values(nextConvs)) {
        const profile = nextProfiles[conv.peerId];
        if (profile && conv.convType === 'single') {
          const nextTitle = profile.nickname || profile.username || conv.title;
          if (
            nextTitle !== conv.title ||
            profile.username !== conv.username ||
            profile.avatar !== conv.avatar
          ) {
            nextConvs[conv.conversationId] = {
              ...conv,
              title: nextTitle,
              username: profile.username,
              avatar: profile.avatar,
            };
            convChanged = true;
          }
        }
      }

      return {
        userProfiles: nextProfiles,
        conversations: convChanged ? nextConvs : state.conversations,
      };
    });
  },

  openDirectChat: (selfUserId, peer) => {
    const convId = makeSingleConversationId(selfUserId, peer.user_id);
    set((state) => {
      const nextProfiles = {
        ...state.userProfiles,
        [peer.user_id]: peer,
      };
      const existing = state.conversations[convId];
      const nextConv: ConversationView = existing
        ? {
            ...existing,
            peerId: peer.user_id,
            title: peer.nickname || peer.username || existing.title,
            username: peer.username || existing.username,
            avatar: peer.avatar || existing.avatar,
          }
        : {
            conversationId: convId,
            convType: 'single',
            fanoutMode: 'write',
            peerId: peer.user_id,
            title: peer.nickname || peer.username || `用户 ${peer.user_id}`,
            username: peer.username,
            avatar: peer.avatar,
            localSeq: 0,
            serverMaxSeq: 0,
            minVisibleSeq: 0,
            readSeq: 0,
            peerReadSeq: 0,
            unreadCount: 0,
            isPinned: false,
            isMuted: false,
            draft: '',
            lastMessagePreview: '',
            lastMessageAtMs: Date.now(),
            syncVersion: 0,
          };

      const nextConvs = {
        ...state.conversations,
        [convId]: nextConv,
      };

      return {
        userProfiles: nextProfiles,
        conversations: nextConvs,
        orderedIds: sortConversationIds(nextConvs),
        activeConversationId: convId,
      };
    });
    return convId;
  },

  openGroupChat: (group) => {
    const convId = makeGroupConversationId(group.group_id);
    const fanoutMode: FanoutModeValue = group.fanout_mode === 2 ? 'read' : 'write';
    set((state) => {
      const existing = state.conversations[convId];
      const nextConv: ConversationView = existing
        ? {
            ...existing,
            convType: 'group',
            fanoutMode,
            peerId: group.group_id,
            title: group.name || existing.title || `群聊 ${group.group_id}`,
            avatar: group.avatar || existing.avatar,
          }
        : {
            conversationId: convId,
            convType: 'group',
            fanoutMode,
            peerId: group.group_id,
            title: group.name || `群聊 ${group.group_id}`,
            username: '',
            avatar: group.avatar || '',
            localSeq: 0,
            serverMaxSeq: 0,
            minVisibleSeq: 0,
            readSeq: 0,
            peerReadSeq: 0,
            unreadCount: 0,
            isPinned: false,
            isMuted: false,
            draft: '',
            lastMessagePreview: '',
            lastMessageAtMs: Date.now(),
            syncVersion: 0,
          };

      const nextConvs = {
        ...state.conversations,
        [convId]: nextConv,
      };

      return {
        conversations: nextConvs,
        orderedIds: sortConversationIds(nextConvs),
        activeConversationId: convId,
      };
    });
    return convId;
  },

  syncGroupMetadata: (groups) => {
    if (groups.length === 0) {
      return;
    }
    set((state) => {
      const nextConvs = { ...state.conversations };
      let changed = false;
      for (const group of groups) {
        let convId: string;
        try {
          convId = makeGroupConversationId(group.group_id);
        } catch {
          continue;
        }
        const existing = nextConvs[convId];
        if (!existing) {
          continue;
        }
        const nextFanout: FanoutModeValue = group.fanout_mode === 2 ? 'read' : 'write';
        const nextTitle = group.name || existing.title;
        const nextAvatar = group.avatar || existing.avatar;
        if (
          existing.title !== nextTitle ||
          existing.avatar !== nextAvatar ||
          existing.fanoutMode !== nextFanout ||
          existing.peerId !== group.group_id
        ) {
          nextConvs[convId] = {
            ...existing,
            convType: 'group',
            peerId: group.group_id,
            title: nextTitle,
            avatar: nextAvatar,
            fanoutMode: nextFanout,
          };
          changed = true;
        }
      }
      return changed ? { conversations: nextConvs } : state;
    });
  },

  updateGroupFanoutMode: (groupId, fanoutMode) => {
    let convId: string;
    try {
      convId = makeGroupConversationId(groupId);
    } catch {
      return;
    }
    set((state) => {
      const existing = state.conversations[convId];
      if (!existing || existing.fanoutMode === fanoutMode) {
        return state;
      }
      return {
        conversations: {
          ...state.conversations,
          [convId]: {
            ...existing,
            fanoutMode,
          },
        },
      };
    });
  },

  updateServerMaxSeq: (conversationId, maxSeq, fanoutMode) => {
    set((state) => {
      const existing = state.conversations[conversationId];
      if (!existing) {
        return state;
      }
      const nextServerMax = Math.max(existing.serverMaxSeq, maxSeq);
      const nextFanout = fanoutMode ?? existing.fanoutMode;
      if (nextServerMax === existing.serverMaxSeq && nextFanout === existing.fanoutMode) {
        return state;
      }
      return {
        conversations: {
          ...state.conversations,
          [conversationId]: {
            ...existing,
            serverMaxSeq: nextServerMax,
            unreadCount: Math.max(0, nextServerMax - existing.readSeq),
            fanoutMode: nextFanout,
          },
        },
      };
    });
  },

  removeConversation: (conversationId) => {
    set((state) => {
      if (!state.conversations[conversationId]) {
        return state;
      }
      const nextConvs = { ...state.conversations };
      delete nextConvs[conversationId];
      return {
        conversations: nextConvs,
        orderedIds: sortConversationIds(nextConvs),
        activeConversationId:
          state.activeConversationId === conversationId ? null : state.activeConversationId,
      };
    });
  },

  hydrateFromDb: (storedList) => {
    if (storedList.length === 0) {
      return;
    }
    set((state) => {
      const nextConvs = { ...state.conversations };
      for (const item of storedList) {
        const existing = nextConvs[item.conversationId];
        const isGroup = item.convType === 'group' || item.conversationId.startsWith('grp:');
        const targetId =
          item.targetId ||
          (isGroup ? (parseGroupConversationId(item.conversationId) ?? '') : '');
        const profile = isGroup ? undefined : state.userProfiles[targetId];
        nextConvs[item.conversationId] = {
          conversationId: item.conversationId,
          convType: isGroup ? 'group' : 'single',
          fanoutMode: item.fanoutMode ?? existing?.fanoutMode ?? 'write',
          peerId: targetId,
          title: isGroup
            ? (existing?.title || item.title || (targetId ? `群聊 ${targetId}` : item.conversationId))
            : (profile?.nickname ||
                profile?.username ||
                item.title ||
                existing?.title ||
                (targetId ? `用户 ${targetId}` : item.conversationId)),
          username: isGroup ? '' : (profile?.username || existing?.username || ''),
          avatar: (isGroup ? '' : profile?.avatar) || item.avatarUrl || existing?.avatar || '',
          localSeq: Math.max(existing?.localSeq ?? 0, item.localSeq),
          serverMaxSeq: Math.max(existing?.serverMaxSeq ?? 0, item.serverMaxSeq),
          minVisibleSeq: Math.max(existing?.minVisibleSeq ?? 0, item.minVisibleSeq ?? 0),
          readSeq: Math.max(existing?.readSeq ?? 0, item.readSeq),
          peerReadSeq: Math.max(existing?.peerReadSeq ?? 0, item.peerReadSeq ?? 0),
          unreadCount: item.unreadCount,
          isPinned: item.isPinned,
          isMuted: item.isMuted,
          draft: item.draft ?? existing?.draft ?? '',
          lastMessagePreview: item.lastMessagePreview,
          previewSeq: item.previewSeq,
          lastMessageAtMs: Math.max(existing?.lastMessageAtMs ?? 0, item.lastMessageAtMs),
          syncVersion: existing?.syncVersion ?? 0,
        };
      }
      return {
        conversations: nextConvs,
        orderedIds: sortConversationIds(nextConvs),
      };
    });
  },

  applySyncedConversations: (dtos, latestVersion, profiles, selfUserId) => {
    set((state) => {
      const nextProfiles = { ...state.userProfiles };
      for (const p of profiles) {
        nextProfiles[p.user_id] = p;
      }

      const nextConvs = { ...state.conversations };
      for (const dto of dtos) {
        const existing = nextConvs[dto.conversation_id];
        const isGroup = dto.conv_type === 2 || dto.conversation_id.startsWith('grp:');
        const peerId = isGroup
          ? (dto.peer_id && dto.peer_id !== '0'
              ? String(dto.peer_id)
              : (parseGroupConversationId(dto.conversation_id) ?? existing?.peerId ?? ''))
          : (dto.peer_id && dto.peer_id !== '0'
              ? String(dto.peer_id)
              : (parseSingleConversationPeerId(dto.conversation_id, selfUserId) ??
                existing?.peerId ??
                ''));
        const profile = !isGroup && peerId ? nextProfiles[peerId] : undefined;
        const maxSeq = Number(dto.max_seq ?? 0);
        const minVisibleSeq = Math.max(existing?.minVisibleSeq ?? 0, Number(dto.min_visible_seq ?? 0));
        const serverMaxSeq = Math.max(existing?.serverMaxSeq ?? 0, maxSeq);
        const readSeq = Math.max(existing?.readSeq ?? 0, Number(dto.read_seq ?? 0), minVisibleSeq);
        const previewSeq = Math.max(existing?.previewSeq ?? 0, maxSeq);
        const fanoutMode: FanoutModeValue =
          dto.fanout_mode === 2
            ? 'read'
            : dto.fanout_mode === 1
              ? 'write'
              : (existing?.fanoutMode ?? 'write');

        nextConvs[dto.conversation_id] = {
          conversationId: dto.conversation_id,
          convType: isGroup ? 'group' : 'single',
          fanoutMode,
          peerId,
          title: isGroup
            ? (existing?.title || (peerId ? `群聊 ${peerId}` : dto.conversation_id))
            : (profile?.nickname ||
                profile?.username ||
                existing?.title ||
                (peerId ? `用户 ${peerId}` : dto.conversation_id)),
          username: isGroup ? '' : (profile?.username || existing?.username || ''),
          avatar: (isGroup ? '' : profile?.avatar) || existing?.avatar || '',
          localSeq: Math.max(existing?.localSeq ?? 0, minVisibleSeq),
          serverMaxSeq,
          minVisibleSeq,
          readSeq,
          peerReadSeq: existing?.peerReadSeq ?? 0,
          unreadCount: Math.max(0, serverMaxSeq - readSeq),
          isPinned: Boolean(dto.is_pinned),
          isMuted: Boolean(dto.is_muted),
          draft: dto.draft ?? existing?.draft ?? '',
          previewSeq,
          lastMessagePreview: previewSeq <= minVisibleSeq ? '' : previewSeq > maxSeq
            ? existing?.lastMessagePreview ?? '' : dto.last_msg_preview ?? '',
          lastMessageAtMs: Math.max(existing?.lastMessageAtMs ?? 0, Number(dto.last_msg_at_ms ?? 0)),
          syncVersion: Math.max(existing?.syncVersion ?? 0, Number(dto.sync_version ?? 0)),
        };
      }

      return {
        userProfiles: nextProfiles,
        conversations: nextConvs,
        orderedIds: sortConversationIds(nextConvs),
        syncVersion: Math.max(state.syncVersion, latestVersion),
      };
    });
  },

  onMessageActivity: ({ message, selfUserId, localSeq, isSelfSync }) => {
    set((state) => {
      const convId = message.conversationId;
      const existing = state.conversations[convId];
      const isGroup = message.convType === 'group' || convId.startsWith('grp:');
      const peerId = isGroup
        ? (parseGroupConversationId(convId) || existing?.peerId || '')
        : (existing?.peerId ||
            parseSingleConversationPeerId(convId, selfUserId) ||
            (message.senderId !== selfUserId ? message.senderId : ''));
      const profile = !isGroup && peerId ? state.userProfiles[peerId] : undefined;
      const isFromPeer = message.senderId !== selfUserId && !isSelfSync;
      const serverMaxSeq = Math.max(existing?.serverMaxSeq ?? 0, message.seq);
      const readSeq = Math.max(existing?.readSeq ?? 0, isFromPeer ? 0 : message.seq);
      // Unconfirmed bubbles are rendered separately and never replace the committed preview.
      const keepPreview = !message.seq || message.seq < (existing?.previewSeq ?? 0);

      const nextConv: ConversationView = {
        conversationId: convId,
        convType: isGroup ? 'group' : 'single',
        fanoutMode: existing?.fanoutMode ?? 'write',
        peerId,
        title: isGroup
          ? (existing?.title || (peerId ? `群聊 ${peerId}` : convId))
          : (profile?.nickname ||
              profile?.username ||
              existing?.title ||
              (peerId ? `用户 ${peerId}` : convId)),
        username: isGroup ? '' : (profile?.username || existing?.username || ''),
        avatar: (isGroup ? '' : profile?.avatar) || existing?.avatar || '',
        localSeq: Math.max(existing?.localSeq ?? 0, localSeq ?? 0),
        serverMaxSeq,
        minVisibleSeq: existing?.minVisibleSeq ?? 0,
        readSeq,
        peerReadSeq: existing?.peerReadSeq ?? 0,
        unreadCount: Math.max(0, serverMaxSeq - readSeq),
        isPinned: existing?.isPinned ?? false,
        isMuted: existing?.isMuted ?? false,
        draft: existing?.draft ?? '',
        previewSeq: keepPreview ? existing?.previewSeq : message.seq,
        lastMessagePreview: keepPreview ? existing?.lastMessagePreview ?? '' :
          message.status === 'recalled'
            ? '[消息已撤回]'
            : message.text,
        lastMessageAtMs: Math.max(existing?.lastMessageAtMs ?? 0, message.createdAtMs),
        syncVersion: existing?.syncVersion ?? 0,
      };

      const nextConvs = {
        ...state.conversations,
        [convId]: nextConv,
      };

      return {
        conversations: nextConvs,
        orderedIds: sortConversationIds(nextConvs),
      };
    });
  },

  updateLocalSeq: (conversationId, localSeq) => {
    const existing = get().conversations[conversationId];
    if (!existing) {
      return;
    }
    if (localSeq <= existing.localSeq && localSeq <= existing.serverMaxSeq) {
      return;
    }
    set((state) => {
      const conv = state.conversations[conversationId];
      if (!conv) return state;
      return {
        conversations: {
          ...state.conversations,
          [conversationId]: {
            ...conv,
            localSeq: Math.max(conv.localSeq, localSeq),
            serverMaxSeq: Math.max(conv.serverMaxSeq, localSeq),
          },
        },
      };
    });
  },

  applyLocalMarkRead: (conversationId, readSeq, unreadCount) => {
    set((state) => {
      const conv = state.conversations[conversationId];
      if (!conv || readSeq < conv.readSeq) return state;
      return {
        conversations: {
          ...state.conversations,
          [conversationId]: {
            ...conv,
            readSeq: Math.max(conv.readSeq, readSeq),
            unreadCount: Math.max(0, unreadCount, conv.serverMaxSeq - readSeq),
          },
        },
      };
    });
  },

  applyReadReceipt: (event, selfUserId) => {
    set((state) => {
      const conv = state.conversations[event.conversationId];
      if (!conv) return state;

      if (event.isSelfSync || event.readerUserId === selfUserId) {
        if (event.readSeq <= conv.readSeq) return state;
        return {
          conversations: {
            ...state.conversations,
            [event.conversationId]: {
              ...conv,
              readSeq: Math.max(conv.readSeq, event.readSeq),
              unreadCount: Math.max(0, conv.serverMaxSeq - event.readSeq),
            },
          },
        };
      }

      const prevMembers = state.memberReadSeqs[event.conversationId] ?? {};
      const nextMemberRead = Math.max(prevMembers[event.readerUserId] ?? 0, event.readSeq);
      return {
        conversations: {
          ...state.conversations,
          [event.conversationId]: {
            ...conv,
            peerReadSeq: Math.max(conv.peerReadSeq, event.readSeq),
          },
        },
        memberReadSeqs: {
          ...state.memberReadSeqs,
          [event.conversationId]: {
            ...prevMembers,
            [event.readerUserId]: nextMemberRead,
          },
        },
      };
    });
  },

  applyMessageRecalled: (event) => {
    set((state) => {
      const conv = state.conversations[event.conversationId];
      if (!conv) return state;
      if (event.seq <= conv.minVisibleSeq || event.seq < (conv.previewSeq ?? conv.serverMaxSeq)) {
        return state;
      }
      return {
        conversations: {
          ...state.conversations,
          [event.conversationId]: {
            ...conv,
            lastMessagePreview: '[消息已撤回]',
            previewSeq: event.seq,
          },
        },
      };
    });
  },

  applyConversationSettings: (conversationId, settings) => {
    set((state) => {
      const conv = state.conversations[conversationId];
      if (!conv) return state;
      const nextConv: ConversationView = {
        ...conv,
        isPinned: settings.isPinned ?? conv.isPinned,
        isMuted: settings.isMuted ?? conv.isMuted,
        draft: settings.draft ?? conv.draft,
      };
      const nextConvs = {
        ...state.conversations,
        [conversationId]: nextConv,
      };
      return {
        conversations: nextConvs,
        orderedIds: sortConversationIds(nextConvs),
      };
    });
  },

  applyConversationCleared: (conversationId, minVisibleSeq) => {
    set((state) => {
      const conv = state.conversations[conversationId];
      if (!conv) return state;
      const nextMinVisible = Math.max(conv.minVisibleSeq, minVisibleSeq);
      const readSeq = Math.max(conv.readSeq, nextMinVisible);
      return {
        conversations: {
          ...state.conversations,
          [conversationId]: {
            ...conv,
            minVisibleSeq: nextMinVisible,
            localSeq: Math.max(conv.localSeq, nextMinVisible),
            serverMaxSeq: Math.max(conv.serverMaxSeq, nextMinVisible),
            readSeq,
            unreadCount: Math.max(0, conv.serverMaxSeq - readSeq),
            lastMessagePreview: (conv.previewSeq ?? 0) > nextMinVisible ? conv.lastMessagePreview : '',
          },
        },
      };
    });
  },

  reset: () =>
    set({
      conversations: {},
      orderedIds: [],
      activeConversationId: null,
      userProfiles: {},
      memberReadSeqs: {},
      unreadAnchorByConv: {},
      syncVersion: 0,
    }),
}));
