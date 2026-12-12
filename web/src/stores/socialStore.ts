import { create } from 'zustand';
import type {
  FriendItemDTO,
  FriendRequestDTO,
  GroupInfoDTO,
  GroupMemberDTO,
} from '@/core/api/http-client';

export interface SocialState {
  friends: FriendItemDTO[];
  friendRequests: FriendRequestDTO[];
  groups: GroupInfoDTO[];
  groupsById: Record<string, GroupInfoDTO>;
  groupMembersByGroupId: Record<string, GroupMemberDTO[]>;
  loadingFriends: boolean;
  loadingRequests: boolean;
  loadingGroups: boolean;
  loadingMembersByGroupId: Record<string, boolean>;

  setFriends: (friends: FriendItemDTO[]) => void;
  setFriendRequests: (requests: FriendRequestDTO[]) => void;
  setGroups: (groups: GroupInfoDTO[]) => void;
  upsertGroup: (group: GroupInfoDTO) => void;
  removeGroup: (groupId: string) => void;
  setGroupMembers: (groupId: string, members: GroupMemberDTO[]) => void;
  updateGroupFanoutMode: (groupId: string, fanoutMode: number) => void;
  updateGroupMuteAll: (groupId: string, muteAll: boolean) => void;
  setLoadingFriends: (loading: boolean) => void;
  setLoadingRequests: (loading: boolean) => void;
  setLoadingGroups: (loading: boolean) => void;
  setLoadingGroupMembers: (groupId: string, loading: boolean) => void;
  reset: () => void;
}

function indexGroups(groups: readonly GroupInfoDTO[]): Record<string, GroupInfoDTO> {
  const map: Record<string, GroupInfoDTO> = {};
  for (const g of groups) {
    map[g.group_id] = g;
  }
  return map;
}

export const useSocialStore = create<SocialState>((set) => ({
  friends: [],
  friendRequests: [],
  groups: [],
  groupsById: {},
  groupMembersByGroupId: {},
  loadingFriends: false,
  loadingRequests: false,
  loadingGroups: false,
  loadingMembersByGroupId: {},

  setFriends: (friends) =>
    set({
      friends: [...friends].sort((a, b) => Number(b.updated_at ?? 0) - Number(a.updated_at ?? 0)),
    }),

  setFriendRequests: (requests) =>
    set({
      friendRequests: [...requests].sort(
        (a, b) => Number(b.created_at ?? 0) - Number(a.created_at ?? 0),
      ),
    }),

  setGroups: (groups) =>
    set({
      groups: [...groups],
      groupsById: indexGroups(groups),
    }),

  upsertGroup: (group) =>
    set((state) => {
      const nextById = {
        ...state.groupsById,
        [group.group_id]: group,
      };
      const exists = state.groups.some((g) => g.group_id === group.group_id);
      const nextGroups = exists
        ? state.groups.map((g) => (g.group_id === group.group_id ? group : g))
        : [group, ...state.groups];
      return {
        groups: nextGroups,
        groupsById: nextById,
      };
    }),

  removeGroup: (groupId) =>
    set((state) => {
      const nextById = { ...state.groupsById };
      delete nextById[groupId];
      const nextMembers = { ...state.groupMembersByGroupId };
      delete nextMembers[groupId];
      return {
        groups: state.groups.filter((g) => g.group_id !== groupId),
        groupsById: nextById,
        groupMembersByGroupId: nextMembers,
      };
    }),

  setGroupMembers: (groupId, members) =>
    set((state) => {
      const sorted = [...members].sort((a, b) => {
        if (b.role !== a.role) {
          return b.role - a.role;
        }
        return Number(a.joined_at_ms ?? 0) - Number(b.joined_at_ms ?? 0);
      });
      return {
        groupMembersByGroupId: {
          ...state.groupMembersByGroupId,
          [groupId]: sorted,
        },
      };
    }),

  updateGroupFanoutMode: (groupId, fanoutMode) =>
    set((state) => {
      const existing = state.groupsById[groupId];
      if (!existing || existing.fanout_mode === fanoutMode) {
        return state;
      }
      const updated: GroupInfoDTO = { ...existing, fanout_mode: fanoutMode };
      return {
        groups: state.groups.map((g) => (g.group_id === groupId ? updated : g)),
        groupsById: {
          ...state.groupsById,
          [groupId]: updated,
        },
      };
    }),

  updateGroupMuteAll: (groupId, muteAll) =>
    set((state) => {
      const existing = state.groupsById[groupId];
      if (!existing || existing.mute_all === muteAll) {
        return state;
      }
      const updated: GroupInfoDTO = { ...existing, mute_all: muteAll };
      return {
        groups: state.groups.map((g) => (g.group_id === groupId ? updated : g)),
        groupsById: {
          ...state.groupsById,
          [groupId]: updated,
        },
      };
    }),

  setLoadingFriends: (loading) => set({ loadingFriends: loading }),
  setLoadingRequests: (loading) => set({ loadingRequests: loading }),
  setLoadingGroups: (loading) => set({ loadingGroups: loading }),
  setLoadingGroupMembers: (groupId, loading) =>
    set((state) => ({
      loadingMembersByGroupId: {
        ...state.loadingMembersByGroupId,
        [groupId]: loading,
      },
    })),

  reset: () =>
    set({
      friends: [],
      friendRequests: [],
      groups: [],
      groupsById: {},
      groupMembersByGroupId: {},
      loadingFriends: false,
      loadingRequests: false,
      loadingGroups: false,
      loadingMembersByGroupId: {},
    }),
}));
