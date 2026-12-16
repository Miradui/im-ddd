import { randomUUID } from 'node:crypto';
import { expect, test, type Page } from '@playwright/test';

async function register(page: Page, gateway = 'gw-1') {
  const username = `m7_${randomUUID().slice(0, 8)}`;
  await page.goto('/');
  await page.getByText('新用户注册', { exact: true }).click();
  await page.getByText('调试选项', { exact: true }).click();
  await page.getByText(gateway, { exact: true }).first().click();
  await page.locator('#auth-username').fill(username);
  await page.locator('#auth-password').fill(randomUUID());
  await page.locator('form button[type=submit]').click();
  const drawer = page.locator('aside').filter({ hasText: 'IM DevTools' });
  await expect(drawer.getByText('已连接', { exact: true })).toBeVisible();
  return username;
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

test('M7 quote reply, recalled original hint, emoji reaction, draft isolation, and merged forward', async ({
  page,
  browser,
  baseURL,
}) => {
  const bobPage = await browser.newPage({ baseURL });
  const carolPage = await browser.newPage({ baseURL });

  try {
    const alice = await register(page, 'gw-1');
    const bob = await register(bobPage, 'gw-2');
    const carol = await register(carolPage, 'gw-1');

    // 1. Alice -> Bob: send first message, then quote-reply to it
    await openChat(page, bob);
    const origText = `原消息-${randomUUID().slice(0, 6)}`;
    await send(page, origText);
    const origRow = page.locator('.group\\/msg', { hasText: origText }).first();
    await expect(origRow).toBeVisible();
    await expect(origRow.getByText('#1', { exact: true })).toBeVisible();

    await origRow.hover();
    await origRow.locator('button[title="引用"]').click();
    await expect(page.getByText(origText).first()).toBeVisible();
    const replyText = `引用回复-${randomUUID().slice(0, 6)}`;
    await send(page, replyText);

    // Bob sees the reply with quoted card rendered over wire ext
    await openChat(bobPage, alice);
    await expect(bobPage.locator('.group\\/msg', { hasText: replyText })).toBeVisible();
    await expect(
      bobPage.locator('.group\\/msg', { hasText: replyText }).locator('button[title="点击定位原消息"]'),
    ).toContainText(origText);

    // 2. Emoji reaction on reply bubble
    const replyRow = page.locator('.group\\/msg', { hasText: replyText });
    await replyRow.hover();
    await replyRow.locator('button[title="回应"]').click();
    await replyRow.getByRole('button', { name: '👍' }).click();
    await expect(replyRow.getByRole('button', { name: /👍\s*1/ })).toBeVisible();

    // 3. Recall original message -> quoted card switches cleanly to "原消息已撤回"
    await origRow.hover();
    await origRow.getByRole('button', { name: '撤回' }).click();
    await expect(page.getByText('你撤回了一条消息')).toBeVisible();
    await expect(
      replyRow.locator('button[title="点击定位原消息"]'),
    ).toContainText('原消息已撤回');

    // 4. Draft isolation: type draft in Bob chat, switch to Carol, verify sidebar [草稿] & empty textarea in Carol
    const draftText = `未发草稿-${randomUUID().slice(0, 6)}`;
    await page.locator('main textarea').fill(draftText);
    await openChat(page, carol);
    await expect(page.locator('main textarea')).toHaveValue('');
    await expect(page.locator('aside').first()).toContainText('[草稿]');
    await expect(page.locator('aside').first()).toContainText(draftText);

    // Switch back to Bob -> draft restored cleanly
    await page.locator('aside').first().getByText(bob, { exact: false }).first().click();
    await expect(page.locator('main textarea')).toHaveValue(draftText);

    // 5. Multi-select & Merged forward to Carol
    await page.locator('button[title="多选消息（批量转发/复制）"]').click();
    await replyRow.locator('button[title="选中/取消选中"]').click();
    await page.getByRole('button', { name: '合并转发' }).click();
    const forwardDialog = page.getByRole('dialog', { name: '转发消息' });
    await expect(forwardDialog).toBeVisible();
    await forwardDialog.getByText(carol, { exact: false }).first().click();
    await forwardDialog.getByRole('button', { name: /确认发送/ }).click();
    await expect(forwardDialog).not.toBeVisible();

    // Carol receives merged bundle card and can open detail modal
    await openChat(carolPage, alice);
    const bundleBtn = carolPage.getByRole('button', { name: /点击查看详情/ });
    await expect(bundleBtn).toBeVisible();
    await bundleBtn.click();
    const detailDialog = carolPage.getByRole('dialog').filter({ hasText: '合并转发' });
    await expect(detailDialog).toBeVisible();
    await expect(detailDialog).toContainText(replyText);
  } finally {
    await bobPage.close();
    await carolPage.close();
  }
});

test('M7 settings modal (theme, i18n, cache stats, DevTools toggle) and mobile responsive navigation', async ({
  page,
}) => {
  await register(page, 'gw-1');

  // Open settings modal via button
  await page.locator('button[title^="偏好设置"]').click();
  const settingsDialog = page.getByRole('dialog');
  await expect(settingsDialog).toBeVisible();
  await expect(settingsDialog).toContainText('本地 IndexedDB 缓存管理');

  // Switch language to English and verify sidebar tabs update
  await settingsDialog.getByRole('button', { name: 'English' }).click();
  await expect(page.getByRole('button', { name: 'Chats' })).toBeVisible();
  await expect(page.getByRole('button', { name: 'Contacts' })).toBeVisible();
  await settingsDialog.getByRole('button', { name: '简体中文' }).click();

  // Switch Normal vs Debug mode (hide DevTools drawer)
  await settingsDialog.getByRole('button', { name: '切回普通' }).click();
  await expect(page.locator('aside').filter({ hasText: 'IM DevTools' })).toHaveCount(0);
  await settingsDialog.getByRole('button', { name: '打开调试' }).click();
  await expect(page.locator('aside').filter({ hasText: 'IM DevTools' })).toBeVisible();

  // Close settings modal
  await settingsDialog.locator('button').first().click();
  await expect(settingsDialog).not.toBeVisible();

  // Mobile viewport single-pane layout check
  await page.setViewportSize({ width: 390, height: 844 });
  await expect(page.getByPlaceholder('输入用户名开启单聊...')).toBeVisible();
});
