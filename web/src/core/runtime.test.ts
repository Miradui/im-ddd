import { afterEach, describe, expect, it, vi } from 'vitest';
import { createIMDatabase, type IMDatabase } from '@/core/storage/db';
import { DEFAULT_GATEWAY_ENDPOINTS, IMClient } from '@/core/im-client';
import { useConversationStore } from '@/stores/conversationStore';
import { useMessageStore } from '@/stores/messageStore';
import { useSocialStore } from '@/stores/socialStore';
import { useAuthStore } from '@/stores/authStore';
import {
  bootstrapSession,
  createGroupAndOpen,
  fetchAvailableGateways,
  getHttpClient,
  getIMClient,
  inviteGroupMembers,
  refreshGroups,
  searchHistoryMessages,
  sendChatFileMessage,
  sendChatImageMessage,
  selectConversation,
  teardownSession,
} from './runtime';

vi.mock('@/core/storage/db', () => ({ createIMDatabase: vi.fn() }));

function signIn(id: string) {
  useAuthStore.getState().setSession({
    profile: { user_id: id, username: id, nickname: id, avatar: '', bio: '' },
    accessToken: `test-${id}`, refreshToken: '', accessExpiresAt: 0,
  });
}

function database(name: string, open = async () => {}) {
  return { name, open, close: vi.fn(), getAllConversations: async () => [], getAllRecalls: async () => [], restoreOutgoing: async () => [] } as unknown as IMDatabase;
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
  it('waits for persisted recall markers before allowing a search during startup', async () => {
    vi.stubGlobal('fetch', async () => new Response('{}'));
    vi.spyOn(IMClient.prototype, 'connect').mockImplementation(() => {});
    let finish!: () => void;
    const db = database('restoring', () => new Promise<void>((resolve) => { finish = resolve; }));
    db.getAllRecalls = async () => [{ conversationId: 'grp:10', seq: 1, msgId: '42', operatorId: '1', recalledAtMs: 123 }];
    vi.mocked(createIMDatabase).mockReturnValue(db);
    signIn('1');
    const search = vi.spyOn(getHttpClient(), 'searchMessages').mockResolvedValue({
      hits: [{ message: { conversation_id: 'grp:10', seq: 1, msg_id: '42', status: 1 } as import('./api/http-client').MessageDTO,
        highlight: 'old body' }], next_cursor: '',
    });
    const opening = bootstrapSession(primary);
    const result = searchHistoryMessages({ q: 'old' });
    expect(search).not.toHaveBeenCalled();
    finish();
    await opening;
    expect((await result).hits).toEqual([]);
    expect(search).toHaveBeenCalledOnce();
  });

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
  it.each([sendChatFileMessage, sendChatImageMessage])('drops a late upload before sending as another user', async (send) => {
    signIn('1');
    let release!: () => void;
    const presign = vi.spyOn(getHttpClient(), 'presignMediaUpload').mockReturnValue(new Promise((resolve) => {
      release = () => resolve({ media_id: 'old', instant_hit: true, upload_url: '', expires_at_ms: 0 });
    }));
    const upload = send('grp:10', 'group', '10', new File(['data'], 'old.txt'));
    await vi.waitFor(() => expect(presign).toHaveBeenCalledOnce());
    await teardownSession();
    signIn('2');
    const file = vi.spyOn(getIMClient(), 'sendFileMessage');
    const image = vi.spyOn(getIMClient(), 'sendImageMessage');
    release();
    await expect(upload).rejects.toMatchObject({ name: 'AbortError' });
    expect(file).not.toHaveBeenCalled();
    expect(image).not.toHaveBeenCalled();
  });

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

it.each(['1', '2'])('discards old group mutations after a new login as %s', async (id) => {
  signIn('1');
  let release!: () => void;
  const delayed = new Promise<void>((resolve) => { release = resolve; });
  const response = delayed.then(() => ({
    group: {
      group_id: '10', name: 'old', owner_id: '1', avatar: '', member_count: 2,
      max_members: 100, fanout_mode: 1, mute_all: false, status: 'active',
    },
  }));
  vi.spyOn(getHttpClient(), 'createGroup').mockReturnValue(response);
  vi.spyOn(getHttpClient(), 'inviteGroupMembers').mockReturnValue(response);
  const created = createGroupAndOpen('old', ['3']);
  const invited = inviteGroupMembers('10', ['3']);
  await teardownSession();
  signIn(id);
  const loadGroup = vi.spyOn(getHttpClient(), 'getGroup');
  release();
  await Promise.all([created, invited].map((request) =>
    expect(request).rejects.toMatchObject({ name: 'AbortError' }),
  ));
  expect(loadGroup).not.toHaveBeenCalled();
  expect(useSocialStore.getState().groups).toEqual([]);
  expect(useConversationStore.getState().activeConversationId).toBeNull();
});
