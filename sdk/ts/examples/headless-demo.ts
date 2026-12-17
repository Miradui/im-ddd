/**
 * Zero-React headless Node.js example using @im-ddd/sdk.
 *
 * Usage:
 *   API_BASE_URL=http://127.0.0.1:8080 WS_URL=ws://127.0.0.1:8881/ws \
 *   IM_USER=alice IM_PASS=secret123 PEER_USER=bob \
 *   npx tsx examples/headless-demo.ts
 */
import { IMSDK, makeSingleConversationId } from '../src/index.js';

async function main(): Promise<void> {
  const apiBaseUrl = process.env.API_BASE_URL ?? 'http://127.0.0.1:8080';
  const wsUrl = process.env.WS_URL;
  const username = process.env.IM_USER ?? 'm9_ts_bot';
  const password = process.env.IM_PASS ?? 'Passw0rd!';
  const peerUsername = process.env.PEER_USER;

  const sdk = new IMSDK({
    apiBaseUrl,
    wsUrls: wsUrl ? [wsUrl] : undefined,
    platform: 'desktop',
    deviceId: `node-headless-${Date.now()}`,
  });

  sdk.on('stateChange', ({ prev, next, gatewayUrl }) => {
    console.log(`[sdk] state ${prev} -> ${next}${gatewayUrl ? ` (${gatewayUrl})` : ''}`);
  });
  sdk.on('message', (msg) => {
    console.log(
      `[sdk] recv conv=${msg.conversationId} seq=${msg.seq} from=${msg.senderId} text=${JSON.stringify(msg.text)} ext=${JSON.stringify(msg.ext ?? {})}`,
    );
  });
  sdk.on('readReceipt', (rr) => {
    console.log(`[sdk] read-receipt conv=${rr.conversationId} by=${rr.readerUserId} readSeq=${rr.readSeq}`);
  });

  try {
    await sdk.http.register(username, password, username);
  } catch {
    // already registered
  }

  const session = await sdk.login(username, password);
  console.log(`[sdk] logged in userId=${session.userId} wsEndpoints=${session.wsEndpoints.join(',')}`);
  await sdk.connect();

  if (peerUsername) {
    const peer = await sdk.http.lookupUser(peerUsername);
    const convId = makeSingleConversationId(session.userId, peer.user_id);
    const sent = await sdk.sendText(convId, 'single', peer.user_id, `hello from @im-ddd/sdk (${username})`, {
      ext: { sdk: 'ts', runtime: 'node-headless' },
    });
    console.log(`[sdk] sent seq=${sent.seq} msgId=${sent.msgId}`);
  }

  // Wait briefly if running as a short smoke demo
  const waitMs = Number(process.env.DEMO_WAIT_MS ?? '1000');
  await new Promise((r) => setTimeout(r, waitMs));
  sdk.disconnect();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
