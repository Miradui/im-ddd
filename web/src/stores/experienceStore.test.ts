import { beforeEach, describe, expect, it } from 'vitest';
import { translate } from '@/features/shared/i18n';
import { useExperienceStore } from '@/stores/experienceStore';

describe('experienceStore & i18n (M7 preferences, reactions, friend/group metadata)', () => {
  beforeEach(() => {
    useExperienceStore.getState().resetAccountState();
    useExperienceStore.getState().setTheme('system');
    useExperienceStore.getState().setLocale('zh-CN');
    useExperienceStore.getState().setDesktopNotifications(false);
  });

  it('toggles reactions per message and cleans up empty reaction entries', () => {
    const store = useExperienceStore.getState();
    store.hydrateForAccount('1001');
    store.toggleReaction('msg-1', '👍', '1001');
    store.toggleReaction('msg-1', '👍', '1002');
    expect(useExperienceStore.getState().reactionsByMsg['msg-1']?.['👍']).toEqual(['1001', '1002']);

    store.toggleReaction('msg-1', '👍', '1001');
    expect(useExperienceStore.getState().reactionsByMsg['msg-1']?.['👍']).toEqual(['1002']);

    store.toggleReaction('msg-1', '👍', '1002');
    expect(useExperienceStore.getState().reactionsByMsg['msg-1']).toBeUndefined();
  });

  it('manages friend remarks, custom friend groups, and group metadata isolated per account', () => {
    const store = useExperienceStore.getState();
    store.hydrateForAccount('1001');
    store.addFriendGroup('项目组');
    store.setFriendMeta('2002', { remark: '架构师老王', group: '项目组' });
    store.setGroupAnnouncement('9001', {
      text: '周五发布 M7',
      updatedBy: '1001',
      updatedByName: 'Alice',
      updatedAtMs: 1_700_000_000_000,
    });
    store.setGroupNickname('9001', '1001', 'Alice-主程');
    store.setGroupInviteApproval('9001', true);
    store.addPendingGroupInvite('9001', {
      id: 'inv-1',
      userId: '3003',
      username: 'charlie',
      nickname: 'Charlie',
      requestedBy: '2002',
      requestedByName: 'Bob',
      createdAtMs: 1_700_000_001_000,
    });

    const state1 = useExperienceStore.getState();
    expect(state1.friendGroups).toContain('项目组');
    expect(state1.friendMetaByUid['2002']).toEqual({ remark: '架构师老王', group: '项目组' });
    expect(state1.groupMetaById['9001']?.announcement?.text).toBe('周五发布 M7');
    expect(state1.groupMetaById['9001']?.nickByUid?.['1001']).toBe('Alice-主程');
    expect(state1.groupMetaById['9001']?.inviteApprovalRequired).toBe(true);
    expect(state1.groupMetaById['9001']?.pendingInvites).toHaveLength(1);

    // 切换账号后数据严格隔离
    store.hydrateForAccount('9999');
    expect(useExperienceStore.getState().friendMetaByUid['2002']).toBeUndefined();
    expect(useExperienceStore.getState().groupMetaById['9001']).toBeUndefined();
  });

  it('translates UI strings across zh-CN and en-US', () => {
    expect(translate('zh-CN', 'jumpBottom')).toBe('回到底部');
    expect(translate('en-US', 'jumpBottom')).toBe('Jump to bottom');
    expect(translate('en-US', 'recalledOriginal')).toBe('Original message recalled');
  });
});
