import { afterEach, describe, expect, it, vi } from 'vitest';
import { createIMDatabase, type IMDatabase } from '@/core/storage/db';
import { DEFAULT_GATEWAY_ENDPOINTS, IMClient } from '@/core/im-client';
import { useMessageStore } from '@/stores/messageStore';
import { useSocialStore } from '@/stores/socialStore';
import { useAuthStore } from '@/stores/authStore';
import { bootstrapSession, fetchAvailableGateways, getHttpClient, getIMClient, refreshGroups, selectConversation, teardownSession } from './runtime';

vi.mock('@/core/storage/db', () => ({ createIMDatabase: vi.fn() }));

function signIn(id: string) {
  useAuthStore.getState().setSession({
    profile: { user_id: id, username: id, nickname: id, avatar: '', bio: '' },
    accessToken: `test-${id}`, refreshToken: '', accessExpiresAt: 0,
  });
}

function database(name: string, open = async () => {}) {
  return { name, open, close: vi.fn(), getAllConversations: async () => [] } as unknown as IMDatabase;
}

const primary = [{ id: 'gw-2', url: '/ws-gw2' }];

afterEach(async () => {
  await teardownSession();
  vi.useRealTimers();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
  vi.mocked(createIMDatabase).mockReset();
});

describe('gateway discovery and session startup', () => {
  it('aborts a stalled discovery request before falling back to defaults', async () => {
    vi.useFakeTimers();
    const aborted = vi.fn();
    vi.stubGlobal('fetch', (_url: string, init: RequestInit) => new Promise((_resolve, reject) => {
      init.signal!.addEventListener('abort', () => { aborted(); reject(new Error('timeout')); });
    }));
    const endpoints = fetchAvailableGateways();
    await vi.advanceTimersByTimeAsync(3000);
    expect(await endpoints).toEqual(DEFAULT_GATEWAY_ENDPOINTS);
    expect(aborted).toHaveBeenCalledOnce();
  });

  it.each(['1', '2'])('ignores late discovery after signing back in as %s', async (id) => {
    const connect = vi.spyOn(IMClient.prototype, 'connect').mockImplementation(() => {});
    vi.stubGlobal('fetch', async () => new Response('{}'));
    let release!: () => void;
    vi.spyOn(getHttpClient(), 'listGateways').mockReturnValueOnce(new Promise((resolve) => {
      release = () => resolve({ gateways: [{ id: 'gw-1', url: '/ws-gw1' }] });
    }));
    signIn('1');
    const old = bootstrapSession();
    await teardownSession();
    const current = database('current');
    vi.mocked(createIMDatabase).mockReturnValue(current);
    signIn(id);
    await bootstrapSession(primary);
    release();
    await old;
    expect(createIMDatabase).toHaveBeenCalledOnce();
    expect(current.close).not.toHaveBeenCalled();
    expect(getIMClient().getSession()?.userId).toBe(id);
    expect(connect).toHaveBeenCalledExactlyOnceWith('gw-2');
  });

  it('discards an old database that finishes opening after the next session', async () => {
    let finish!: () => void;
    const oldDb = database('old', () => new Promise<void>((resolve) => { finish = resolve; }));
    const newDb = database('new');
    vi.mocked(createIMDatabase).mockReturnValueOnce(oldDb).mockReturnValueOnce(newDb);
    vi.spyOn(IMClient.prototype, 'connect').mockImplementation(() => {});
    vi.stubGlobal('fetch', async () => new Response('{}'));
    signIn('1');
    const old = bootstrapSession(primary);
    await teardownSession();
    signIn('2');
    await Promise.all([bootstrapSession(primary), bootstrapSession()]);
    finish();
    await old;
    expect(oldDb.close).toHaveBeenCalledOnce();
    expect(getIMClient().getDatabase()).toBe(newDb);
    expect(getIMClient().getSession()?.userId).toBe('2');
    expect(getIMClient().connect).toHaveBeenCalledOnce();
  });
});

describe('account changes during asynchronous work', () => {
  it('retires the old database before manual sync while the next database opens', async () => {
    vi.spyOn(IMClient.prototype, 'connect').mockImplementation(() => {});
    vi.stubGlobal('fetch', async () => new Response('{}'));
    let finish!: () => void;
    const first = database('first');
    const second = database('second', () => new Promise<void>((resolve) => { finish = resolve; }));
    vi.mocked(createIMDatabase).mockReturnValueOnce(first).mockReturnValueOnce(second);
    signIn('1');
    await bootstrapSession(primary);
    await teardownSession();
    signIn('2');
    const sync = vi.spyOn(getHttpClient(), 'syncConversations');
    const opening = bootstrapSession(primary);
    await getIMClient().syncAll('manual');
    expect(first.close).toHaveBeenCalledOnce();
    expect(getIMClient().getDatabase()).toBeNull();
    expect(sync).not.toHaveBeenCalled();
    finish();
    await opening;
    expect(getIMClient().getDatabase()).toBe(second);
  });

  it('ignores late sync, history and group responses while allowing a fresh sync', async () => {
    vi.spyOn(IMClient.prototype, 'connect').mockImplementation(() => {});
    vi.stubGlobal('fetch', async () => new Response('{}'));
    const first = database('first');
    const second = Object.assign(database('second'), { upsertConversations: vi.fn() });
    vi.mocked(createIMDatabase).mockReturnValueOnce(first).mockReturnValueOnce(second);
    signIn('1');
    await bootstrapSession(primary);
    let release!: () => void;
    const pending = new Promise<void>((resolve) => { release = resolve; });
    vi.spyOn(getHttpClient(), 'syncConversations').mockImplementation(async () => {
      await pending;
      return { conversations: [{ conversation_id: 'grp:10', conv_type: 2 } as import('./api/http-client').ConversationDTO], latest_version: 1, has_more: false };
    });
    vi.spyOn(getIMClient(), 'loadConversationMessages').mockImplementation(async () => {
      await pending;
      return [{ conversationId: 'c2c:1_3', text: 'old-read' } as import('./im-client').ChatMessage];
    });
    vi.spyOn(getHttpClient(), 'listGroups').mockImplementation(async () => {
      await pending;
      return { groups: [{ group_id: '10' } as import('./api/http-client').GroupInfoDTO] };
    });
    const old = Promise.all([getIMClient().syncAll(), selectConversation('c2c:1_3'), refreshGroups()]);
    await teardownSession();
    signIn('2');
    await bootstrapSession(primary);
    const sync = vi.spyOn(getHttpClient(), 'syncConversations').mockResolvedValue({ conversations: [], latest_version: 0, has_more: false });
    const current = getIMClient().syncAll();
    release();
    await Promise.all([old, current]);
    expect(sync).toHaveBeenCalledOnce();
    expect(second.upsertConversations).not.toHaveBeenCalled();
    expect(useSocialStore.getState().groups).toEqual([]);
    expect(useMessageStore.getState().byConversation['c2c:1_3']).toBeUndefined();
  });
});
