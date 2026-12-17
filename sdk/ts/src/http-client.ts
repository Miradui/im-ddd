import type {
  AuthSession,
  ConvType,
  IMConversation,
  IMMessage,
  MediaUploadInput,
  MediaUploadResult,
} from './interfaces.js';

export class IMHttpError extends Error {
  readonly status: number;
  readonly body: string;

  constructor(status: number, body: string, message?: string) {
    super(message || `HTTP ${status}: ${body}`);
    this.name = 'IMHttpError';
    this.status = status;
    this.body = body;
  }
}

export function makeSingleConversationId(uidA: string, uidB: string): string {
  const a = BigInt(uidA);
  const b = BigInt(uidB);
  return a <= b ? `c2c:${a}_${b}` : `c2c:${b}_${a}`;
}

export class IMHttpClient {
  private readonly baseUrl: string;
  private readonly fetchImpl: typeof fetch;
  private accessToken = '';

  constructor(baseUrl: string, fetchImpl?: typeof fetch) {
    this.baseUrl = baseUrl.replace(/\/+$/, '');
    this.fetchImpl = fetchImpl ?? globalThis.fetch.bind(globalThis);
  }

  setAccessToken(token: string): void {
    this.accessToken = token;
  }

  private async request<T>(method: string, path: string, body?: unknown, auth = true): Promise<T> {
    const headers: Record<string, string> = { Accept: 'application/json' };
    if (body !== undefined) {
      headers['Content-Type'] = 'application/json';
    }
    if (auth && this.accessToken) {
      headers.Authorization = `Bearer ${this.accessToken}`;
    }
    const resp = await this.fetchImpl(`${this.baseUrl}${path}`, {
      method,
      headers,
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
    const text = await resp.text();
    if (!resp.ok) {
      throw new IMHttpError(resp.status, text);
    }
    return (text ? JSON.parse(text) : {}) as T;
  }

  async register(username: string, password: string, nickname?: string): Promise<{ user_id: string; username: string }> {
    return this.request('POST', '/api/v1/auth/register', { username, password, nickname: nickname || username }, false);
  }

  async login(
    username: string,
    password: string,
    deviceId: string,
    platform = 'web',
  ): Promise<AuthSession> {
    const res = await this.request<{
      user_id?: string | number;
      access_token: string;
      refresh_token: string;
      ws_endpoints?: Array<string | { id?: string; url?: string; ws_addr?: string; ws_url?: string }>;
      profile?: { user_id?: string | number; username?: string; nickname?: string };
      user?: { user_id?: string | number; username?: string; nickname?: string };
    }>('POST', '/api/v1/auth/login', { username, password, device_id: deviceId, platform }, false);

    const prof = res.profile ?? res.user;
    const uid = String(prof?.user_id ?? res.user_id ?? '');
    this.accessToken = res.access_token;
    const wsEndpoints = Array.isArray(res.ws_endpoints)
      ? res.ws_endpoints
          .map((e) => (typeof e === 'string' ? e : e.url || e.ws_url || e.ws_addr || ''))
          .filter(Boolean)
      : [];
    return {
      userId: uid,
      username: prof?.username || username,
      nickname: prof?.nickname || username,
      deviceId,
      accessToken: res.access_token,
      refreshToken: res.refresh_token,
      wsEndpoints,
    };
  }

  async listGateways(): Promise<Array<{ gateway_id: string; ws_addr: string }>> {
    const res = await this.request<{
      gateways?: Array<{ id?: string; gateway_id?: string; url?: string; ws_addr?: string }>;
    }>('GET', '/api/v1/gateways', undefined, false);
    return (res.gateways ?? [])
      .map((g) => ({
        gateway_id: g.id || g.gateway_id || '',
        ws_addr: g.url || g.ws_addr || '',
      }))
      .filter((g) => Boolean(g.ws_addr));
  }

  async lookupUser(username: string): Promise<{ user_id: string; username: string; nickname: string }> {
    const res = await this.request<{
      profile?: { user_id?: string | number; username?: string; nickname?: string };
      user?: { user_id?: string | number; username?: string; nickname?: string };
      user_id?: string | number;
      username?: string;
      nickname?: string;
    }>('GET', `/api/v1/users/lookup?username=${encodeURIComponent(username)}`);
    const u = res.profile ?? res.user ?? res;
    return {
      user_id: String(u.user_id ?? ''),
      username: u.username ?? username,
      nickname: u.nickname ?? username,
    };
  }

  async syncConversations(version = 0, limit = 100): Promise<{ conversations: IMConversation[]; latestVersion: number }> {
    const res = await this.request<{
      conversations?: Array<Record<string, any>>;
      latest_version?: number;
    }>('GET', `/api/v1/conversations/sync?version=${version}&limit=${limit}`);
    const conversations: IMConversation[] = (res.conversations ?? []).map((c) => ({
      conversationId: String(c.conversation_id),
      convType: Number(c.conv_type) === 2 ? 'group' : 'single',
      peerId: String(c.peer_id ?? c.target_id ?? ''),
      localSeq: Number(c.read_seq ?? 0),
      serverMaxSeq: Number(c.max_seq ?? 0),
      readSeq: Number(c.read_seq ?? 0),
      unreadCount: Number(c.unread_count ?? 0),
      minVisibleSeq: Number(c.min_visible_seq ?? 0),
      lastMessagePreview: String(c.last_msg_preview ?? ''),
      lastMessageAtMs: Number(c.last_msg_at_ms ?? c.last_msg_time_ms ?? 0),
    }));
    return { conversations, latestVersion: Number(res.latest_version ?? version) };
  }

  async syncMessages(
    conversationId: string,
    startSeq: number,
    endSeq: number,
    limit = 100,
  ): Promise<{ messages: IMMessage[]; hasMore: boolean }> {
    const q = new URLSearchParams({
      start_seq: String(Math.max(1, startSeq)),
      end_seq: String(Math.max(0, endSeq)),
      limit: String(limit),
    });
    const res = await this.request<{ messages?: Array<Record<string, any>>; has_more?: boolean }>(
      'GET',
      `/api/v1/conversations/${encodeURIComponent(conversationId)}/messages?${q.toString()}`,
    );
    const messages: IMMessage[] = (res.messages ?? []).map((m) => {
      const isRecalled = Number(m.status) === 2;
      const rawExt = m.payload?.ext;
      const ext = !isRecalled && rawExt && Object.keys(rawExt).length > 0 ? { ...rawExt } : undefined;
      return {
        clientMsgId: String(m.client_msg_id || `msg:${m.msg_id}`),
        msgId: String(m.msg_id ?? ''),
        conversationId: String(m.conversation_id ?? conversationId),
        convType: (Number(m.conv_type) === 2 ? 'group' : 'single') as ConvType,
        seq: Number(m.seq ?? 0),
        senderId: String(m.sender_id ?? ''),
        msgType: 'text',
        text: isRecalled ? '' : String(m.text || m.payload?.text?.content || ''),
        ext,
        status: isRecalled ? 'recalled' : 'sent',
        recalledBy: isRecalled && m.recalled_by ? String(m.recalled_by) : undefined,
        recalledAtMs: isRecalled && m.recalled_at_ms ? Number(m.recalled_at_ms) : undefined,
        createdAtMs: Number(m.created_at_ms ?? Date.now()),
      };
    });
    return { messages, hasMore: Boolean(res.has_more) };
  }

  async markRead(conversationId: string, readSeq: number): Promise<void> {
    await this.request('POST', `/api/v1/conversations/${encodeURIComponent(conversationId)}/read`, {
      read_seq: readSeq,
    });
  }

  async recallMessage(msgId: string, conversationId: string): Promise<void> {
    await this.request('POST', `/api/v1/messages/${encodeURIComponent(msgId)}/recall`, {
      conversation_id: conversationId,
    });
  }

  async uploadMedia(input: MediaUploadInput): Promise<MediaUploadResult> {
    const hashBuf = await crypto.subtle.digest('SHA-256', input.bytes.slice().buffer);
    const sha256 = Array.from(new Uint8Array(hashBuf))
      .map((b) => b.toString(16).padStart(2, '0'))
      .join('');

    const presign = await this.request<{
      media_id: string;
      object_key: string;
      upload_url?: string;
      instant_hit?: boolean;
    }>('POST', '/api/v1/media/presign', {
      kind: input.kind || (input.mimeType.startsWith('image/') ? 'image' : 'file'),
      file_name: input.fileName,
      mime_type: input.mimeType,
      size_bytes: input.bytes.byteLength,
      sha256,
    });

    if (presign.instant_hit) {
      return {
        mediaId: presign.media_id,
        objectKey: presign.object_key,
        sha256,
        instantHit: true,
        sizeBytes: input.bytes.byteLength,
      };
    }

    if (!presign.upload_url) {
      throw new Error('media presign returned no upload_url');
    }
    const putResp = await this.fetchImpl(presign.upload_url, {
      method: 'PUT',
      headers: { 'Content-Type': input.mimeType },
      body: input.bytes.slice(),
    });
    if (!putResp.ok) {
      throw new IMHttpError(putResp.status, await putResp.text(), 'media PUT upload failed');
    }
    await this.request('POST', `/api/v1/media/${encodeURIComponent(presign.media_id)}/complete`, {});
    return {
      mediaId: presign.media_id,
      objectKey: presign.object_key,
      sha256,
      instantHit: false,
      sizeBytes: input.bytes.byteLength,
    };
  }
}
