import { randomUUID } from 'node:crypto';
import { expect, test, type Page } from '@playwright/test';
import { fromBinary } from '@bufbuild/protobuf';
import { Command, FrameSchema, SendMsgReqSchema } from '../src/gen/proto/gateway/v1/frame_pb';

async function register(page: Page, gateway: string) {
  const username = `e2e_${randomUUID().slice(0, 8)}`;
  await page.goto('/');
  await page.getByText('新用户注册', { exact: true }).click();
  await page.getByText('调试选项', { exact: true }).click();
  await page.getByText(gateway, { exact: true }).first().click();
  await page.locator('#auth-username').fill(username);
  await page.locator('#auth-password').fill(randomUUID());
  await page.locator('form button[type=submit]').click();
  await connected(page, gateway);
  return username;
}

async function connected(page: Page, gateway: string) {
  const drawer = page.locator('aside').filter({ hasText: 'IM DevTools' });
  await expect(drawer.getByText('已连接', { exact: true })).toBeVisible();
  await expect(drawer.getByText(gateway, { exact: true })).toBeVisible();
}

async function openChat(page: Page, peer: string) {
  const lookup = page.getByPlaceholder('输入用户名开启单聊...');
  await lookup.fill(peer);
  await lookup.press('Enter');
  await expect(page.locator('main textarea')).toBeVisible();
}

async function send(page: Page, text: string) {
  const input = page.locator('main textarea');
  await input.fill(text);
  await input.press('Enter');
}

async function localState(page: Page) {
  return page.evaluate(async () => {
    const [name] = (await indexedDB.databases()).map((db) => db.name).filter((n) => n?.startsWith('im_ddd_'));
    if (!name) return null;
    const read = <T>(request: IDBRequest<T>) => new Promise<T>((resolve, reject) => {
      request.onsuccess = () => resolve(request.result);
      request.onerror = () => reject(request.error);
    });
    const db = await read(indexedDB.open(name));
    try {
      const tx = db.transaction(['messages', 'pendingOutbox', 'conversations']);
      const [messages, pending, conversations] = await Promise.all([
        read(tx.objectStore('messages').getAll()), read(tx.objectStore('pendingOutbox').count()),
        read(tx.objectStore('conversations').getAll()),
      ]);
      return { seqs: messages.map((m) => m.seq).sort((a, b) => a - b), pending, local: conversations[0]?.localSeq };
    } finally {
      db.close();
    }
  });
}

test('lost ACK survives reload and retries with one committed message', async ({ page, browser, baseURL }) => {
  const peer = await browser.newPage({ baseURL });
  const attempts: { clientMsgId: string; requestId: string; conversationId: string; connection: number }[] = [];
  let connections = 0;
  let dropped = false;
  await page.routeWebSocket(/\/ws-gw[12]$/, (socket) => {
    const connection = ++connections;
    const server = socket.connectToServer();
    socket.onMessage((data) => {
      if (typeof data !== 'string') {
        const frame = fromBinary(FrameSchema, data);
        if (frame.command === Command.SEND_MSG_REQ) {
          const { clientMsgId, conversationId } = fromBinary(SendMsgReqSchema, frame.payload);
          attempts.push({ clientMsgId, conversationId, requestId: frame.requestId, connection });
        }
      }
      server.send(data);
    });
    server.onMessage((data) => {
      if (!dropped && typeof data !== 'string' && fromBinary(FrameSchema, data).command === Command.SEND_MSG_ACK) {
        dropped = true;
        return;
      }
      socket.send(data);
    });
  });
  const alice = await register(page, 'gw-1');
  const bob = await register(peer, 'gw-2');
  await openChat(page, bob);
  await openChat(peer, alice);
  const text = `reload-${randomUUID()}`;
  await send(page, text);
  await expect.poll(() => dropped).toBe(true);
  await expect.poll(() => localState(page)).toMatchObject({ pending: 1, seqs: [0] });
  // Prevent HTTP reconciliation from settling the send before the outbox retries.
  await page.route('**/api/v1/conversations/*/messages?*', (route) => route.abort());
  const beforeReload = connections;
  await page.reload();
  await connected(page, 'gw-1');
  await openChat(page, bob);
  await expect.poll(() => attempts.length).toBe(2);
  expect(attempts[0].connection).toBeLessThanOrEqual(beforeReload);
  expect(attempts[1].connection).toBeGreaterThan(beforeReload);
  expect(attempts[1].clientMsgId).toBe(attempts[0].clientMsgId);
  expect(attempts[1].requestId).not.toBe(attempts[0].requestId);
  await expect.poll(() => localState(page)).toEqual({ pending: 0, seqs: [1], local: 1 });
  await expect(page.locator('main').getByText(text, { exact: true })).toHaveCount(1);
  await expect(page.locator('main').getByText('发送中', { exact: true })).toHaveCount(0);
  await expect(peer.locator('main').getByText(text, { exact: true })).toHaveCount(1);
  // Query the real timeline through the recipient's authenticated SDK, bypassing the UI cache.
  const history = await peer.evaluate(async (id) => {
    const modulePath = '/src/core/runtime.ts';
    const { getHttpClient } = await import(modulePath);
    return getHttpClient().syncMessages(id, 1, 0, 50);
  }, attempts[0].conversationId);
  expect(history.messages).toHaveLength(1);
  expect(history.messages[0]).toMatchObject({ seq: 1, client_msg_id: attempts[0].clientMsgId, text });
  expect(history.has_more).toBe(false);
  await peer.reload();
  await connected(peer, 'gw-2');
  await openChat(peer, alice);
  await expect.poll(() => localState(peer)).toEqual({ pending: 0, seqs: [1], local: 1 });
  await expect(peer.locator('main').getByText(text, { exact: true })).toHaveCount(1);
  await peer.close();
});

test('repairs a missing push and reconnects to the other gateway', async ({ page, browser, baseURL }) => {
  const peer = await browser.newPage({ baseURL });
  const alice = await register(page, 'gw-1');
  const bob = await register(peer, 'gw-2');
  await openChat(page, bob);
  await openChat(peer, alice);
  await send(page, 'before');
  await expect.poll(() => localState(peer)).toMatchObject({ local: 1 });
  const drop = peer.locator('aside').getByRole('button', { name: /丢弃下一条 Push/ });
  await drop.click();
  await expect(drop).toContainText('ARMED');
  await send(page, 'missing');
  await expect(drop).toContainText('OFF');
  const pull = peer.waitForResponse((res) => res.url().includes('/messages?from_seq=2&to_seq=2') && res.ok());
  await send(page, 'after');
  expect((await (await pull).json()).messages).toMatchObject([{ seq: 2, text: 'missing' }]);
  await expect.poll(() => localState(peer)).toEqual({ pending: 0, seqs: [1, 2, 3], local: 3 });
  await expect(peer.locator('main').getByText('missing', { exact: true })).toHaveCount(1);
  await peer.getByRole('button', { name: /手动断连重连/ }).click();
  await connected(peer, 'gw-1');
  await send(page, 'reconnected');
  await expect.poll(() => localState(peer)).toMatchObject({ seqs: [1, 2, 3, 4], local: 4 });
  await peer.close();
});

test('cold start drains twenty history pages and reuses the saved cursor', async ({ page }) => {
  const conversationId = 'grp:91001';
  const starts: number[] = [];
  await page.route('**/api/v1/conversations/sync?*', async (route) => {
    await route.fulfill({ json: {
      conversations: [{
        conversation_id: conversationId, conv_type: 2, peer_id: '91001', fanout_mode: 1,
        max_seq: 1000, read_seq: 0, min_visible_seq: 0, unread_count: 1000,
        last_msg_preview: 'offline-1000', sync_version: 1,
      }],
      latest_version: 1, has_more: false,
    } });
  });
  await page.route('**/api/v1/conversations/*/messages?*', async (route) => {
    const { pathname, searchParams: params } = new URL(route.request().url());
    expect(decodeURIComponent(pathname)).toBe(`/api/v1/conversations/${conversationId}/messages`);
    expect(params.get('to_seq')).toBe('1000');
    expect(params.get('limit')).toBe('50');
    const start = Number(params.get('from_seq'));
    const end = Math.min(start + Number(params.get('limit')) - 1, 1000);
    starts.push(start);
    const messages = Array.from({ length: end - start + 1 }, (_, index) => {
      const seq = start + index;
      return {
        msg_id: String(10_000 + seq), client_msg_id: `offline-${seq}`, sender_id: '9001',
        conversation_id: conversationId, conv_type: 2, seq, msg_type: 1,
        text: `offline-${seq}`, status: 1, created_at_ms: 1_800_000_000_000 + seq,
      };
    });
    await route.fulfill({ json: { messages, has_more: end < 1000 } });
  });
  await register(page, 'gw-2');
  const expected = { seqs: Array.from({ length: 1000 }, (_, i) => i + 1), pending: 0, local: 1000 };
  await expect.poll(() => localState(page)).toEqual(expected);
  expect(starts).toEqual(Array.from({ length: 20 }, (_, i) => 1 + 50 * i));
  const synced = page.waitForResponse((res) => res.url().includes('/conversations/sync?'));
  await page.reload();
  await synced;
  await connected(page, 'gw-2');
  await expect(page.getByText(/Phase 1 完成/).first()).toBeVisible();
  await expect.poll(() => localState(page)).toEqual(expected);
  expect(starts).toHaveLength(20);
});

test('recall remains terminal across stale history, search, refresh and the conversation preview', async ({ page, browser, baseURL }) => {
  const peer = await browser.newPage({ baseURL });
  let replay: (() => void) | undefined;
  let recallDelivered = false;
  await peer.routeWebSocket(/\/ws-gw[12]$/, (socket) => {
    const server = socket.connectToServer();
    server.onMessage((data) => {
      if (typeof data !== 'string') {
        const { command } = fromBinary(FrameSchema, data);
        if (command === Command.PUSH_MSG && !recallDelivered) {
          replay = () => socket.send(data);
          return;
        }
        if (command === Command.RECALL_NOTIFY) recallDelivered = true;
      }
      socket.send(data);
    });
  });
  const alice = await register(page, 'gw-1');
  const bob = await register(peer, 'gw-2');
  await openChat(page, bob);
  await openChat(peer, alice);

  const token = `recall${randomUUID().replaceAll('-', '')}`;
  await send(page, token);
  await expect.poll(() => Boolean(replay)).toBe(true);
  const conversationId = await page.evaluate(async () => {
    const modulePath = '/src/core/runtime.ts';
    const { getIMClient } = await import(modulePath);
    return (await getIMClient().getDatabase()!.getAllConversations())[0]?.conversationId ?? '';
  });
  expect(conversationId).toMatch(/^c2c:/);
  const bubble = page.locator('.group\\/msg').filter({ hasText: token });
  await expect(bubble).toHaveCount(1);
  const state = () => peer.evaluate(async () => {
    const modulePath = '/src/core/runtime.ts';
    const { getIMClient } = await import(modulePath);
    const db = getIMClient().getDatabase();
    const [markers, messages, conversations] = await Promise.all([
      db.getAllRecalls(), db.messages.toArray(), db.getAllConversations(),
    ]);
    return { markers, messages, local: conversations[0]?.localSeq ?? 0, preview: conversations[0]?.lastMessagePreview };
  });
  const rawSearch = () => peer.evaluate(async (q) => {
    const modulePath = '/src/core/runtime.ts';
    const { getHttpClient } = await import(modulePath);
    return (await getHttpClient().searchMessages({ q })).hits ?? [];
  }, token);
  // Wait for the actual search index to refresh before testing the live modal.
  await expect.poll(rawSearch).toHaveLength(1);
  const staleHistory = await peer.evaluate(async (id) => {
    const modulePath = '/src/core/runtime.ts';
    const { getHttpClient } = await import(modulePath);
    return getHttpClient().syncMessages(id, 1, 1, 50);
  }, conversationId);
  expect(staleHistory.messages).toMatchObject([{ seq: 1, text: token }]);
  const msgId = staleHistory.messages[0].msg_id;

  const openSearch = async (target: Page) => {
    await target.locator('button[title^="全局历史消息搜索"]').click();
    return target.getByRole('dialog');
  };
  const search = await openSearch(peer);
  const query = search.getByPlaceholder('搜索全部会话的历史消息、文件名...');
  await query.fill(token);
  await expect(search.getByRole('listitem')).toContainText(token);

  await bubble.hover();
  await bubble.getByRole('button', { name: '撤回' }).click();
  await expect(page.locator('main').getByText('你撤回了一条消息')).toBeVisible();
  await expect.poll(() => recallDelivered).toBe(true);
  const markers = [{ conversationId, msgId, seq: 1 }];
  await expect.poll(state).toMatchObject({ markers, messages: [], local: 0 });
  await expect(search.getByRole('listitem')).toHaveCount(0);
  await query.press('Escape');
  replay!();
  replay!();
  const terminal = {
    markers, messages: [{ msgId, seq: 1, status: 'recalled', payloadJson: '{}' }], local: 1, preview: '[消息已撤回]',
  };
  await expect.poll(state).toMatchObject(terminal);
  await expect(peer.locator('main').getByText('对方撤回了一条消息')).toBeVisible();
  await expect(page.locator('main').getByText(token, { exact: true })).toHaveCount(0);
  await expect(peer.locator('main').getByText(token, { exact: true })).toHaveCount(0);

  const history = await peer.evaluate(async (id) => {
    const modulePath = '/src/core/runtime.ts';
    const { getHttpClient } = await import(modulePath);
    return getHttpClient().syncMessages(id, 1, 0, 50);
  }, conversationId);
  expect(history.messages).toHaveLength(1);
  expect(history.messages[0]).toMatchObject({ msg_id: msgId, seq: 1, status: 2, recalled_by: expect.any(String) });
  expect(JSON.stringify(history)).not.toContain(token);
  await expect.poll(rawSearch).toHaveLength(0);
  await expect.poll(() => peer.evaluate(async () => {
    const modulePath = '/src/core/runtime.ts';
    const { getHttpClient } = await import(modulePath);
    return (await getHttpClient().syncConversations()).conversations;
  })).toMatchObject([{ conversation_id: conversationId, max_seq: 1, last_msg_preview: '[消息已撤回]' }]);

  for (const target of [page, peer]) {
    const dialog = await openSearch(target);
    await dialog.getByPlaceholder('搜索全部会话的历史消息、文件名...').fill(token);
    await expect(dialog.getByText(`未找到包含「${token}」的消息`)).toBeVisible({ timeout: 20_000 });
    await target.keyboard.press('Escape');
  }

  await peer.reload();
  await connected(peer, 'gw-2');
  await openChat(peer, alice);
  await peer.route('**/api/v1/conversations/*/messages?*', (route) => route.fulfill({ json: staleHistory }));
  const replayed = await peer.evaluate(async (id) => {
    const modulePath = '/src/core/runtime.ts';
    const { getIMClient } = await import(modulePath);
    return getIMClient().pullMessageRange(id, 1, 1, 'manual');
  }, conversationId);
  expect(replayed).toMatchObject([{ msgId, seq: 1, status: 'recalled', text: '' }]);
  await expect.poll(state).toMatchObject(terminal);
  await expect(peer.locator('main').getByText('对方撤回了一条消息')).toBeVisible();
  await expect(peer.locator('main').getByText(token, { exact: true })).toHaveCount(0);
  await expect(peer.getByRole('listitem').getByText('[消息已撤回]', { exact: true })).toBeVisible();
  await peer.close();
});
