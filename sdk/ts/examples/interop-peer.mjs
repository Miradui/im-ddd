/**
 * Live cross-SDK interoperability test peer running on built @im-ddd/sdk (zero React, Node 22 native WebSocket).
 * Connects to gateway-1, exchanges messages & read receipts with the Go SDK client on gateway-2,
 * then disconnects and verifies offline gap catch-up via syncAll().
 */
import assert from 'node:assert/strict';
import { IMSDK, makeSingleConversationId } from '../dist/index.js';

const apiBaseUrl = process.env.API_BASE_URL || 'http://127.0.0.1:8080';
const wsUrl = process.env.WS_URL || 'ws://127.0.0.1:8881/ws';
const tsUser = process.env.TS_USER || 'm9_ts_interop';
const goUser = process.env.GO_USER || 'm9_go_interop';
const password = process.env.IM_PASS || 'Passw0rd!';
const mode = process.env.MODE || 'phase1';

async function waitFor(predicate, timeoutMs, label) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((r) => setTimeout(r, 30));
  }
  throw new Error(`Timed out waiting for ${label}`);
}

async function main() {
  const sdk = new IMSDK({
    apiBaseUrl,
    wsUrls: [wsUrl],
    platform: 'desktop',
    deviceId: `ts-interop-${mode}-${Date.now()}`,
    autoReconnect: false,
  });

  try {
    await sdk.http.register(tsUser, password, tsUser);
  } catch {
    // already exists
  }

  const sess = await sdk.login(tsUser, password);
  const peer = await sdk.http.lookupUser(goUser);
  const convId = makeSingleConversationId(sess.userId, peer.user_id);

  if (mode === 'phase1') {
    const received = [];
    const receipts = [];
    sdk.on('message', (m) => {
      if (m.conversationId === convId && m.senderId === peer.user_id) {
        received.push(m);
      }
    });
    sdk.on('readReceipt', (r) => {
      if (r.conversationId === convId && r.readerUserId === peer.user_id) {
        receipts.push(r);
      }
    });

    await sdk.connect();
    const sent = await sdk.sendText(convId, 'single', peer.user_id, 'hello-from-ts-sdk', {
      ext: { sdk: 'ts', runtime: 'node-headless', m9_future_flag: 'v2' },
    });
    console.log(`[ts-interop] sent seq=${sent.seq} msgId=${sent.msgId}`);

    await waitFor(() => received.some((m) => m.text === 'hello-from-go-sdk'), 10_000, 'Go SDK reply');
    await waitFor(() => receipts.some((r) => r.readSeq >= sent.seq), 10_000, 'Go SDK read receipt');

    const reply = received.find((m) => m.text === 'hello-from-go-sdk');
    assert.equal(reply.ext?.sdk, 'go', 'expected ext.sdk=go on Go reply');
    await sdk.markRead(convId, reply.seq);
    console.log(
      `[ts-interop] phase1 OK: received Go reply seq=${reply.seq} ext=${JSON.stringify(reply.ext)} and readReceipt seq=${receipts[receipts.length - 1].readSeq}`,
    );
    sdk.disconnect();
    return;
  }

  if (mode === 'phase2-catchup') {
    const pulled = await sdk.syncAll();
    const convMsgs = await sdk.storage.getMessages(convId, 100);
    const texts = convMsgs.map((m) => m.text);
    assert.ok(texts.includes('offline-from-go-1'), `missing offline-from-go-1 in ${JSON.stringify(texts)}`);
    assert.ok(texts.includes('offline-from-go-2'), `missing offline-from-go-2 in ${JSON.stringify(texts)}`);

    // Verify strictly monotonic seqs with zero duplicates
    for (let i = 1; i < convMsgs.length; i++) {
      assert.ok(convMsgs[i].seq > convMsgs[i - 1].seq, 'seqs must be strictly monotonic');
    }
    console.log(
      `[ts-interop] phase2-catchup OK: pulled=${pulled.length} stored=${convMsgs.length} latestSeq=${convMsgs[convMsgs.length - 1].seq}`,
    );
    return;
  }

  throw new Error(`Unknown MODE=${mode}`);
}

main().catch((err) => {
  console.error('[ts-interop] FAILED:', err);
  process.exit(1);
});
