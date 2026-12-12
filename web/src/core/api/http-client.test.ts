import { describe, expect, it, vi } from 'vitest';
import {
  computeFileSha256,
  IMHttpClient,
  makeGroupConversationId,
  makeSingleConversationId,
  parseGroupConversationId,
  parseSingleConversationPeerId,
  PLATFORM_WEB,
  uploadMediaFile,
} from '@/core/api/http-client';

describe('makeSingleConversationId', () => {
  it('orders 64-bit Snowflake IDs by BigInt value rather than lexicographical order', () => {
    // 9 < 10 numerically, even though "9" > "10" lexicographically
    expect(makeSingleConversationId('9', '10')).toBe('c2c:9_10');
    expect(makeSingleConversationId('10', '9')).toBe('c2c:9_10');

    // Beyond Number.MAX_SAFE_INTEGER (2^53 - 1 = 9007199254740991)
    const idA = '7283910421889024002';
    const idB = '7283910421889024001';
    expect(makeSingleConversationId(idA, idB)).toBe(`c2c:${idB}_${idA}`);
    expect(makeSingleConversationId(idB, idA)).toBe(`c2c:${idB}_${idA}`);
  });

  it('rejects non-numeric or non-positive user IDs', () => {
    expect(() => makeSingleConversationId('abc', '123')).toThrow();
    expect(() => makeSingleConversationId('0', '123')).toThrow();
    expect(() => makeSingleConversationId('-5', '123')).toThrow();
  });

  it('extracts peer ID from c2c conversation ID', () => {
    expect(parseSingleConversationPeerId('c2c:1001_2002', '1001')).toBe('2002');
    expect(parseSingleConversationPeerId('c2c:1001_2002', '2002')).toBe('1001');
    expect(parseSingleConversationPeerId('grp:9001', '1001')).toBeNull();
  });

  it('builds and parses grp:<group_id> conversation IDs safely', () => {
    expect(makeGroupConversationId('7283910421889029999')).toBe('grp:7283910421889029999');
    expect(parseGroupConversationId('grp:7283910421889029999')).toBe('7283910421889029999');
    expect(parseGroupConversationId('c2c:1001_2002')).toBeNull();
    expect(() => makeGroupConversationId('0')).toThrow();
    expect(() => makeGroupConversationId('abc')).toThrow();
  });
});

describe('IMHttpClient', () => {
  it('attaches Bearer token and retries once after single-flight 401 refresh', async () => {
    let accessToken = 'expired-token';
    let refreshToken = 'refresh-1';
    const onTokensRefreshed = vi.fn((t: { access_token: string; refresh_token: string }) => {
      accessToken = t.access_token;
      refreshToken = t.refresh_token;
    });

    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      const authHeader = (init?.headers as Record<string, string>)?.Authorization;

      if (url === '/api/v1/auth/refresh') {
        const body = JSON.parse(String(init?.body)) as {
          refresh_token: string;
          device_id: string;
          platform: number;
        };
        expect(body).toEqual({
          refresh_token: 'refresh-1',
          device_id: 'web-dev1',
          platform: PLATFORM_WEB,
        });
        return new Response(
          JSON.stringify({
            access_token: 'fresh-token',
            refresh_token: 'refresh-2',
            access_expires_at: 9999999999,
          }),
          { status: 200, headers: { 'content-type': 'application/json' } },
        );
      }

      if (url === '/api/v1/users/me') {
        if (authHeader === 'Bearer expired-token') {
          return new Response(JSON.stringify({ error: 'token expired' }), {
            status: 401,
            headers: { 'content-type': 'application/json' },
          });
        }
        expect(authHeader).toBe('Bearer fresh-token');
        return new Response(
          JSON.stringify({
            profile: {
              user_id: '7283910421889024001',
              username: 'alice',
              nickname: 'Alice',
              avatar: '',
              bio: '',
            },
          }),
          { status: 200, headers: { 'content-type': 'application/json' } },
        );
      }

      return new Response('not found', { status: 404 });
    });

    const client = new IMHttpClient({
      fetchImpl: fetchMock as unknown as typeof fetch,
      authHooks: {
        getAccessToken: () => accessToken,
        getRefreshToken: () => refreshToken,
        getDeviceId: () => 'web-dev1',
        onTokensRefreshed,
      },
    });

    const res = await client.getMe();
    expect(res.profile.user_id).toBe('7283910421889024001');
    expect(onTokensRefreshed).toHaveBeenCalledTimes(1);
    expect(accessToken).toBe('fresh-token');
    expect(refreshToken).toBe('refresh-2');
  });

  it('calls exact M1 REST endpoints for markRead and syncMessages', async () => {
    const calls: Array<{ url: string; method?: string; body?: unknown }> = [];
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      calls.push({
        url,
        method: init?.method,
        body: init?.body ? JSON.parse(String(init.body)) : undefined,
      });

      if (url.includes('/read')) {
        return new Response(JSON.stringify({ read_seq: 5, unread_count: 0 }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        });
      }
      return new Response(JSON.stringify({ messages: [], has_more: false }), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      });
    });

    const client = new IMHttpClient({
      fetchImpl: fetchMock as unknown as typeof fetch,
      authHooks: {
        getAccessToken: () => 'tok-1',
        getRefreshToken: () => 'ref-1',
        getDeviceId: () => 'web-dev1',
      },
    });

    const readRes = await client.markRead('c2c:1001_1002', 5, 'web-dev1');
    expect(readRes).toEqual({ read_seq: 5, unread_count: 0 });

    const msgRes = await client.syncMessages('c2c:1001_1002', 2, 4, 50);
    expect(msgRes).toEqual({ messages: [], has_more: false });

    expect(calls[0]).toEqual({
      url: '/api/v1/conversations/c2c%3A1001_1002/read',
      method: 'POST',
      body: { read_seq: 5, device_id: 'web-dev1' },
    });
    expect(calls[1]).toEqual({
      url: '/api/v1/conversations/c2c%3A1001_1002/messages?from_seq=2&to_seq=4&limit=50',
      method: 'GET',
      body: undefined,
    });
  });

  it('calls exact M2 social, block, and group management REST endpoints', async () => {
    const calls: Array<{ url: string; method?: string; body?: unknown }> = [];
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      calls.push({
        url,
        method: init?.method,
        body: init?.body ? JSON.parse(String(init.body)) : undefined,
      });

      if (url === '/api/v1/friends/requests' && init?.method === 'POST') {
        return new Response(
          JSON.stringify({
            request: {
              request_id: '5001',
              from_user_id: '1001',
              to_user_id: '1002',
              message: 'hi',
              status: 'PENDING',
              created_at: 1734000000000,
            },
          }),
          { status: 200, headers: { 'content-type': 'application/json' } },
        );
      }
      if (url === '/api/v1/groups' && init?.method === 'POST') {
        return new Response(
          JSON.stringify({
            group: {
              group_id: '9001',
              name: 'Core Group',
              avatar: '',
              owner_id: '1001',
              member_count: 2,
              max_members: 500,
              fanout_mode: 1,
              mute_all: false,
              status: 'ACTIVE',
            },
          }),
          { status: 200, headers: { 'content-type': 'application/json' } },
        );
      }
      return new Response(JSON.stringify({ ok: true }), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      });
    });

    const client = new IMHttpClient({
      fetchImpl: fetchMock as unknown as typeof fetch,
      authHooks: {
        getAccessToken: () => 'tok-1',
        getRefreshToken: () => 'ref-1',
        getDeviceId: () => 'web-dev1',
      },
    });

    await client.sendFriendRequest('1002', 'hi');
    await client.decideFriendRequest('5001', true);
    await client.blockUser('1002');
    await client.unblockUser('1002');
    await client.createGroup({ name: 'Core Group', member_ids: ['1002'] });
    await client.muteGroupMember('9001', '1002', 1734000600000);
    await client.setGroupMuteAll('9001', true);
    await client.transferGroupOwner('9001', '1002');
    await client.leaveGroup('9001');

    expect(calls).toEqual([
      { url: '/api/v1/friends/requests', method: 'POST', body: { to_user_id: '1002', message: 'hi' } },
      { url: '/api/v1/friends/requests/5001/decide', method: 'POST', body: { accept: true } },
      { url: '/api/v1/blocks/1002', method: 'POST', body: {} },
      { url: '/api/v1/blocks/1002', method: 'DELETE', body: undefined },
      {
        url: '/api/v1/groups',
        method: 'POST',
        body: { name: 'Core Group', member_ids: ['1002'] },
      },
      {
        url: '/api/v1/groups/9001/mute-member',
        method: 'POST',
        body: { target_user_id: '1002', muted_until_ms: 1734000600000 },
      },
      { url: '/api/v1/groups/9001/mute-all', method: 'PATCH', body: { mute_all: true } },
      {
        url: '/api/v1/groups/9001/transfer-owner',
        method: 'POST',
        body: { new_owner_id: '1002' },
      },
      { url: '/api/v1/groups/9001/leave', method: 'POST', body: {} },
    ]);
  });

  it('calls exact M3 REST endpoints for recall, media, search, settings, and clear', async () => {
    const calls: Array<{ url: string; method?: string; body?: unknown }> = [];
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      calls.push({
        url,
        method: init?.method,
        body: typeof init?.body === 'string' ? JSON.parse(init.body) : undefined,
      });

      if (url.endsWith('/recall')) {
        return new Response(JSON.stringify({ ok: true, recalled_at_ms: 1734100001000 }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        });
      }
      if (url === '/api/v1/media/presign') {
        return new Response(
          JSON.stringify({
            media_id: 'med-101',
            instant_hit: false,
            upload_url: 'https://minio.local/upload/med-101',
            expires_at_ms: 1734100600000,
          }),
          { status: 200, headers: { 'content-type': 'application/json' } },
        );
      }
      if (url.endsWith('/complete')) {
        return new Response(JSON.stringify({ ok: true }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        });
      }
      if (url.endsWith('/url')) {
        return new Response(
          JSON.stringify({
            download_url: 'https://minio.local/download/med-101',
            expires_at_ms: 1734100600000,
          }),
          { status: 200, headers: { 'content-type': 'application/json' } },
        );
      }
      if (url.startsWith('/api/v1/search/messages')) {
        return new Response(JSON.stringify({ hits: [], next_cursor: 'cur-2' }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        });
      }
      if (url.endsWith('/settings')) {
        return new Response(
          JSON.stringify({
            conversation: {
              conversation_id: 'c2c:1001_1002',
              conv_type: 1,
              fanout_mode: 1,
              peer_id: '1002',
              read_seq: 5,
              max_seq: 5,
              min_visible_seq: 0,
              unread_count: 0,
              is_pinned: true,
              is_muted: true,
              draft: 'wip',
              last_msg_id: '9001',
              last_msg_preview: 'hi',
              last_msg_at_ms: 1734100000000,
              sync_version: 2,
            },
          }),
          { status: 200, headers: { 'content-type': 'application/json' } },
        );
      }
      if (url.endsWith('/clear')) {
        return new Response(JSON.stringify({ min_visible_seq: 12 }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        });
      }
      return new Response('not found', { status: 404 });
    });

    const client = new IMHttpClient({
      fetchImpl: fetchMock as unknown as typeof fetch,
      authHooks: {
        getAccessToken: () => 'tok-m3',
        getRefreshToken: () => 'ref-m3',
        getDeviceId: () => 'web-dev1',
      },
    });

    const recallRes = await client.recallMessage('7283910421889029999');
    expect(recallRes).toEqual({ ok: true, recalled_at_ms: 1734100001000 });

    const presignRes = await client.presignMediaUpload({
      kind: 'image',
      file_name: 'photo.png',
      mime_type: 'image/png',
      size_bytes: 1024,
      sha256: 'a'.repeat(64),
    });
    expect(presignRes.media_id).toBe('med-101');

    const completeRes = await client.completeMediaUpload('med-101', { width: 800, height: 600 });
    expect(completeRes.ok).toBe(true);

    const urlRes = await client.getMediaDownloadUrl('med-101');
    expect(urlRes.download_url).toBe('https://minio.local/download/med-101');

    const searchRes = await client.searchMessages({
      q: 'hello',
      conv_id: 'c2c:1001_1002',
      limit: 20,
      cursor: 'cur-1',
    });
    expect(searchRes.next_cursor).toBe('cur-2');

    const settingsRes = await client.updateConversationSettings('c2c:1001_1002', {
      is_pinned: true,
      is_muted: true,
      draft: 'wip',
    });
    expect(settingsRes.conversation.is_pinned).toBe(true);

    const clearRes = await client.clearConversationHistory('c2c:1001_1002');
    expect(clearRes.min_visible_seq).toBe(12);

    expect(calls).toEqual([
      { url: '/api/v1/messages/7283910421889029999/recall', method: 'POST', body: {} },
      {
        url: '/api/v1/media/presign',
        method: 'POST',
        body: {
          kind: 'image',
          file_name: 'photo.png',
          mime_type: 'image/png',
          size_bytes: 1024,
          sha256: 'a'.repeat(64),
        },
      },
      {
        url: '/api/v1/media/med-101/complete',
        method: 'POST',
        body: { meta_json: { width: 800, height: 600 } },
      },
      { url: '/api/v1/media/med-101/url', method: 'GET', body: undefined },
      {
        url: '/api/v1/search/messages?q=hello&conv_id=c2c%3A1001_1002&limit=20&cursor=cur-1',
        method: 'GET',
        body: undefined,
      },
      {
        url: '/api/v1/conversations/c2c%3A1001_1002/settings',
        method: 'PATCH',
        body: { is_pinned: true, is_muted: true, draft: 'wip' },
      },
      { url: '/api/v1/conversations/c2c%3A1001_1002/clear', method: 'POST', body: {} },
    ]);
  });
});

describe('computeFileSha256 & uploadMediaFile', () => {
  it('computes lowercase 64-hex SHA-256 digest via WebCrypto', async () => {
    const blob = new Blob(['hello im-ddd'], { type: 'text/plain' });
    const digest = await computeFileSha256(blob);
    expect(digest).toMatch(/^[0-9a-f]{64}$/);

    // Same content yields identical digest
    const digest2 = await computeFileSha256(new Blob(['hello im-ddd'], { type: 'text/plain' }));
    expect(digest2).toBe(digest);
  });

  it('uploads via presign -> PUT upload_url -> completeUpload when instant_hit is false', async () => {
    const calls: Array<{ url: string; method?: string; hasAuth: boolean }> = [];
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      const headers = (init?.headers ?? {}) as Record<string, string>;
      calls.push({ url, method: init?.method, hasAuth: Boolean(headers.Authorization) });

      if (url === '/api/v1/media/presign') {
        return new Response(
          JSON.stringify({
            media_id: 'media-fresh-1',
            instant_hit: false,
            upload_url: 'https://minio.local/bucket/obj-1?X-Amz-Signature=abc',
            expires_at_ms: Date.now() + 300_000,
          }),
          { status: 200, headers: { 'content-type': 'application/json' } },
        );
      }
      if (url.startsWith('https://minio.local/')) {
        expect(init?.method).toBe('PUT');
        expect(headers['Content-Type']).toBe('image/png');
        return new Response(null, { status: 200 });
      }
      if (url === '/api/v1/media/media-fresh-1/complete') {
        const body = JSON.parse(String(init?.body)) as { meta_json?: Record<string, unknown> };
        expect(body.meta_json).toMatchObject({
          file_name: 'shot.png',
          mime_type: 'image/png',
          width: 640,
          height: 480,
        });
        return new Response(JSON.stringify({ ok: true }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        });
      }
      return new Response('unexpected', { status: 500 });
    });

    const client = new IMHttpClient({
      fetchImpl: fetchMock as unknown as typeof fetch,
      authHooks: {
        getAccessToken: () => 'jwt-1',
        getRefreshToken: () => 'ref-1',
        getDeviceId: () => 'web-1',
      },
    });

    const blob = new Blob([new Uint8Array([1, 2, 3, 4])], { type: 'image/png' });
    const stages: string[] = [];
    const result = await uploadMediaFile(client, blob, {
      kind: 'image',
      fileName: 'shot.png',
      mimeType: 'image/png',
      dimensions: { width: 640, height: 480 },
      onProgress: (s) => stages.push(s),
    });

    expect(result).toMatchObject({
      mediaId: 'media-fresh-1',
      instantHit: false,
      width: 640,
      height: 480,
      sizeBytes: 4,
    });
    expect(stages).toEqual(['hashing', 'presigning', 'uploading', 'completing', 'done']);
    expect(calls).toEqual([
      { url: '/api/v1/media/presign', method: 'POST', hasAuth: true },
      {
        url: 'https://minio.local/bucket/obj-1?X-Amz-Signature=abc',
        method: 'PUT',
        hasAuth: false,
      },
      { url: '/api/v1/media/media-fresh-1/complete', method: 'POST', hasAuth: true },
    ]);
  });

  it('skips PUT upload_url and completeUpload when SHA-256 instant_hit is true', async () => {
    const calls: Array<{ url: string; method?: string }> = [];
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      calls.push({ url, method: init?.method });

      if (url === '/api/v1/media/presign') {
        const body = JSON.parse(String(init?.body)) as { sha256: string; kind: string };
        expect(body.sha256).toMatch(/^[0-9a-f]{64}$/);
        expect(body.kind).toBe('file');
        return new Response(
          JSON.stringify({
            media_id: 'media-instant-777',
            instant_hit: true,
            upload_url: 'https://minio.local/should-never-be-called',
            expires_at_ms: Date.now() + 300_000,
          }),
          { status: 200, headers: { 'content-type': 'application/json' } },
        );
      }
      throw new Error(`Unexpected network call during instant_hit: ${init?.method} ${url}`);
    });

    const client = new IMHttpClient({
      fetchImpl: fetchMock as unknown as typeof fetch,
      authHooks: {
        getAccessToken: () => 'jwt-1',
        getRefreshToken: () => 'ref-1',
        getDeviceId: () => 'web-1',
      },
    });

    const blob = new Blob(['duplicate-pdf-content'], { type: 'application/pdf' });
    const result = await uploadMediaFile(client, blob, {
      kind: 'file',
      fileName: 'spec.pdf',
      mimeType: 'application/pdf',
    });

    expect(result).toMatchObject({
      mediaId: 'media-instant-777',
      instantHit: true,
      fileName: 'spec.pdf',
      width: 0,
      height: 0,
    });
    // Strictly only the single presign call; PUT & complete were skipped!
    expect(calls).toEqual([{ url: '/api/v1/media/presign', method: 'POST' }]);
  });
});
