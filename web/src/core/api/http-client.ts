/**
 * 控制面 REST API 客户端（纯 TypeScript，零 React 依赖）
 *
 * 契约对齐说明：
 * - 所有 64 位 Snowflake ID（user_id, msg_id, sender_id, peer_id, last_msg_id）在 JSON 中均为 string。
 * - 自动附带 Authorization: Bearer <access_token>，遇到 401 时执行单飞 RefreshToken 续签并重试一次。
 */

export const PLATFORM_WEB = 1;

export interface UserProfileDTO {
  user_id: string;
  username: string;
  nickname: string;
  avatar: string;
  bio: string;
}

export interface RegisterRequest {
  username: string;
  password: string;
  nickname: string;
}

export interface RegisterResponse {
  profile: UserProfileDTO;
}

export interface LoginRequest {
  username: string;
  password: string;
  device_id: string;
  platform: number;
}

export interface GatewayEndpointDTO {
  id: string;
  url: string;
  grpc_addr?: string;
}

export interface GatewaysResponse {
  gateways: GatewayEndpointDTO[];
}

export interface LoginResponse {
  profile: UserProfileDTO;
  access_token: string;
  refresh_token: string;
  access_expires_at: number;
  ws_endpoints?: GatewayEndpointDTO[];
}

export interface RefreshRequest {
  refresh_token: string;
  device_id: string;
  platform: number;
}

export interface RefreshResponse {
  access_token: string;
  refresh_token: string;
  access_expires_at: number;
}

export interface LogoutResponse {
  ok: boolean;
}

export interface ProfileEnvelope {
  profile: UserProfileDTO;
}

export interface BatchUsersResponse {
  profiles: UserProfileDTO[];
}

export interface ConversationDTO {
  conversation_id: string;
  conv_type: number;
  fanout_mode: number;
  peer_id: string;
  read_seq: number;
  max_seq: number;
  min_visible_seq: number;
  unread_count: number;
  is_pinned: boolean;
  is_muted: boolean;
  draft?: string;
  last_msg_id: string;
  last_msg_preview: string;
  last_msg_at_ms: number;
  sync_version: number;
}

export interface SyncConversationsResponse {
  conversations: ConversationDTO[];
  latest_version: number;
  has_more: boolean;
}

export interface MarkReadRequest {
  read_seq: number;
  device_id: string;
}

export interface MarkReadResponse {
  read_seq: number;
  unread_count: number;
}

export interface TextBodyDTO {
  content: string;
  mentioned_user_ids?: string[];
  mention_all?: boolean;
}

export interface ImageBodyDTO {
  media_id: string;
  width: number;
  height: number;
  mime_type: string;
  size_bytes: number;
}

export interface VoiceBodyDTO {
  media_id: string;
  duration_sec: number;
  size_bytes: number;
}

export interface FileBodyDTO {
  media_id: string;
  file_name: string;
  mime_type: string;
  size_bytes: number;
}

export interface SystemBodyDTO {
  event_code: string;
  params_json?: unknown;
}

export interface MessagePayloadDTO {
  text?: TextBodyDTO;
  image?: ImageBodyDTO;
  voice?: VoiceBodyDTO;
  file?: FileBodyDTO;
  system?: SystemBodyDTO;
  ext?: Record<string, string>;
}

export interface MessageDTO {
  msg_id: string;
  conversation_id: string;
  conv_type: number;
  seq: number;
  sender_id: string;
  client_msg_id: string;
  msg_type: number;
  text?: string;
  payload?: MessagePayloadDTO;
  status: number;
  recalled_by?: string;
  recalled_at_ms?: number;
  created_at_ms: number;
}

export interface SyncMessagesResponse {
  messages: MessageDTO[];
  has_more: boolean;
}

export interface RecallMessageResponse {
  ok: boolean;
  recalled_at_ms: number;
}

export type MediaKind = 'image' | 'file' | 'voice' | 'video';

export interface PresignMediaRequest {
  kind: MediaKind;
  file_name: string;
  mime_type: string;
  size_bytes: number;
  sha256: string;
}

export interface PresignMediaResponse {
  media_id: string;
  instant_hit: boolean;
  upload_url: string;
  expires_at_ms: number;
}

export interface MediaDownloadUrlResponse {
  download_url: string;
  expires_at_ms: number;
}

export interface SearchMessagesParams {
  q: string;
  conv_id?: string;
  limit?: number;
  cursor?: string;
}

export interface SearchMessageHitDTO {
  message: MessageDTO;
  highlight: string;
}

export interface SearchMessagesResponse {
  hits: SearchMessageHitDTO[];
  next_cursor: string;
}

export interface UpdateConversationSettingsRequest {
  is_pinned?: boolean;
  is_muted?: boolean;
  draft?: string;
}

export interface ConversationEnvelope {
  conversation: ConversationDTO;
}

export interface ClearConversationResponse {
  min_visible_seq: number;
}

export type FriendRequestStatus = 'PENDING' | 'ACCEPTED' | 'REJECTED' | (string & {});

export interface FriendRequestDTO {
  request_id: string;
  from_user_id: string;
  to_user_id: string;
  message: string;
  status: FriendRequestStatus;
  created_at: number;
}

export interface FriendRequestEnvelope {
  request: FriendRequestDTO;
}

export interface ListFriendRequestsResponse {
  requests: FriendRequestDTO[];
}

export interface FriendItemDTO {
  user_id: string;
  remark: string;
  is_blocked: boolean;
  updated_at: number;
}

export interface ListFriendsResponse {
  friends: FriendItemDTO[];
}

export interface OkResponse {
  ok: boolean;
}

/** 1 = WriteFanout (普通群), 2 = ReadFanout (大群读扩散) */
export type GroupFanoutMode = 1 | 2;

/** 1 = Member, 2 = Admin, 3 = Owner */
export type GroupRoleCode = 1 | 2 | 3;

export interface GroupInfoDTO {
  group_id: string;
  name: string;
  avatar: string;
  owner_id: string;
  member_count: number;
  max_members: number;
  fanout_mode: number;
  mute_all: boolean;
  status: string;
}

export interface GroupEnvelope {
  group: GroupInfoDTO;
}

export interface ListGroupsResponse {
  groups: GroupInfoDTO[];
}

export interface GroupMemberDTO {
  user_id: string;
  role: number;
  muted_until_ms: number;
  joined_at_ms: number;
}

export interface ListGroupMembersResponse {
  members: GroupMemberDTO[];
}

export interface CreateGroupRequest {
  name: string;
  avatar?: string;
  member_ids: string[];
}

export class ApiError extends Error {
  readonly status: number;
  readonly code?: string | number;

  constructor(status: number, message: string, code?: string | number) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.code = code;
  }
}

/**
 * 基于 BigInt 精确比较两个 64 位 Snowflake user_id，构造标准单聊会话 ID：
 * `c2c:<min(u1,u2)>_<max(u1,u2)>`
 */
export function makeSingleConversationId(userIdA: string, userIdB: string): string {
  const aTrim = userIdA.trim();
  const bTrim = userIdB.trim();
  if (!/^\d+$/.test(aTrim) || !/^\d+$/.test(bTrim)) {
    throw new Error(`Invalid numeric user IDs for single conversation: "${userIdA}", "${userIdB}"`);
  }
  const a = BigInt(aTrim);
  const b = BigInt(bTrim);
  if (a <= 0n || b <= 0n) {
    throw new Error(`User IDs must be positive integers: "${userIdA}", "${userIdB}"`);
  }
  const minId = a <= b ? a : b;
  const maxId = a <= b ? b : a;
  return `c2c:${minId.toString()}_${maxId.toString()}`;
}

/**
 * 从单聊会话 ID（c2c:<u1>_<u2>）中解析对方的 user_id。
 */
export function parseSingleConversationPeerId(
  conversationId: string,
  selfUserId: string,
): string | null {
  if (!conversationId.startsWith('c2c:')) {
    return null;
  }
  const body = conversationId.slice(4);
  const parts = body.split('_');
  if (parts.length !== 2 || !parts[0] || !parts[1]) {
    return null;
  }
  if (parts[0] === selfUserId) {
    return parts[1];
  }
  if (parts[1] === selfUserId) {
    return parts[0];
  }
  return parts[0];
}

/**
 * 构造标准群聊会话 ID：`grp:<group_id>`
 */
export function makeGroupConversationId(groupId: string): string {
  const trimmed = groupId.trim();
  if (!/^\d+$/.test(trimmed)) {
    throw new Error(`Invalid numeric group ID for group conversation: "${groupId}"`);
  }
  if (BigInt(trimmed) <= 0n) {
    throw new Error(`Group ID must be a positive integer: "${groupId}"`);
  }
  return `grp:${trimmed}`;
}

/**
 * 从群聊会话 ID（grp:<group_id>）中解析 group_id。
 */
export function parseGroupConversationId(conversationId: string): string | null {
  if (!conversationId.startsWith('grp:')) {
    return null;
  }
  const groupId = conversationId.slice(4).trim();
  return groupId ? groupId : null;
}

export interface AuthTokenHooks {
  getAccessToken: () => string | null;
  getRefreshToken: () => string | null;
  getDeviceId: () => string;
  onTokensRefreshed?: (tokens: RefreshResponse) => void;
  onAuthExpired?: () => void;
}

export interface IMHttpClientOptions {
  readonly baseUrl?: string;
  readonly fetchImpl?: typeof fetch;
  readonly authHooks?: AuthTokenHooks;
}

const NO_REFRESH_PATHS = new Set([
  '/api/v1/auth/login',
  '/api/v1/auth/register',
  '/api/v1/auth/refresh',
]);

export class IMHttpClient {
  private readonly baseUrl: string;
  private readonly fetchImpl: typeof fetch;
  private authHooks: AuthTokenHooks | null;
  private refreshInFlight: Promise<string | null> | null = null;

  constructor(options: IMHttpClientOptions = {}) {
    this.baseUrl = (options.baseUrl ?? '').replace(/\/+$/, '');
    this.fetchImpl = options.fetchImpl ?? ((input, init) => globalThis.fetch(input, init));
    this.authHooks = options.authHooks ?? null;
  }

  setAuthHooks(hooks: AuthTokenHooks | null): void {
    this.authHooks = hooks;
  }

  getFetchImpl(): typeof fetch {
    return this.fetchImpl;
  }

  async listGateways(signal?: AbortSignal): Promise<GatewaysResponse> {
    return this.request<GatewaysResponse>('/api/v1/gateways', {
      signal,
      method: 'GET',
      requireAuth: false,
    });
  }

  async register(req: RegisterRequest): Promise<RegisterResponse> {
    return this.request<RegisterResponse>('/api/v1/auth/register', {
      method: 'POST',
      body: req,
      requireAuth: false,
    });
  }

  async login(req: Omit<LoginRequest, 'platform'> & { platform?: number }): Promise<LoginResponse> {
    return this.request<LoginResponse>('/api/v1/auth/login', {
      method: 'POST',
      body: {
        ...req,
        platform: req.platform ?? PLATFORM_WEB,
      },
      requireAuth: false,
    });
  }

  async refresh(
    req: Omit<RefreshRequest, 'platform'> & { platform?: number },
  ): Promise<RefreshResponse> {
    return this.request<RefreshResponse>('/api/v1/auth/refresh', {
      method: 'POST',
      body: {
        ...req,
        platform: req.platform ?? PLATFORM_WEB,
      },
      requireAuth: false,
    });
  }

  async logout(): Promise<LogoutResponse> {
    return this.request<LogoutResponse>('/api/v1/auth/logout', {
      method: 'POST',
      body: {},
      requireAuth: true,
    });
  }

  async getMe(): Promise<ProfileEnvelope> {
    return this.request<ProfileEnvelope>('/api/v1/users/me', {
      method: 'GET',
      requireAuth: true,
    });
  }

  async lookupUserByUsername(username: string): Promise<ProfileEnvelope> {
    const query = new URLSearchParams({ username: username.trim() });
    return this.request<ProfileEnvelope>(`/api/v1/users/lookup?${query.toString()}`, {
      method: 'GET',
      requireAuth: true,
    });
  }

  async batchGetUsers(userIds: readonly string[]): Promise<BatchUsersResponse> {
    if (userIds.length === 0) {
      return { profiles: [] };
    }
    const deduped = Array.from(new Set(userIds.filter((id) => id && id !== '0')));
    if (deduped.length === 0) {
      return { profiles: [] };
    }
    return this.request<BatchUsersResponse>('/api/v1/users/batch', {
      method: 'POST',
      body: { user_ids: deduped },
      requireAuth: true,
    });
  }

  async syncConversations(sinceVer = 0, limit = 50): Promise<SyncConversationsResponse> {
    const query = new URLSearchParams({
      since_ver: String(Math.max(0, Math.floor(sinceVer))),
      limit: String(Math.max(1, Math.min(200, Math.floor(limit)))),
    });
    return this.request<SyncConversationsResponse>(
      `/api/v1/conversations/sync?${query.toString()}`,
      {
        method: 'GET',
        requireAuth: true,
      },
    );
  }

  async markRead(convId: string, readSeq: number, deviceId: string): Promise<MarkReadResponse> {
    const encodedId = encodeURIComponent(convId);
    return this.request<MarkReadResponse>(`/api/v1/conversations/${encodedId}/read`, {
      method: 'POST',
      body: {
        read_seq: readSeq,
        device_id: deviceId,
      } satisfies MarkReadRequest,
      requireAuth: true,
    });
  }

  async syncMessages(
    convId: string,
    fromSeq = 1,
    toSeq = 0,
    limit = 50,
  ): Promise<SyncMessagesResponse> {
    const encodedId = encodeURIComponent(convId);
    const query = new URLSearchParams({
      from_seq: String(Math.max(1, Math.floor(fromSeq))),
      to_seq: String(Math.max(0, Math.floor(toSeq))),
      limit: String(Math.max(1, Math.min(200, Math.floor(limit)))),
    });
    return this.request<SyncMessagesResponse>(
      `/api/v1/conversations/${encodedId}/messages?${query.toString()}`,
      {
        method: 'GET',
        requireAuth: true,
      },
    );
  }

  // ==================== 好友与黑名单 REST API ====================

  async sendFriendRequest(toUserId: string, message: string): Promise<FriendRequestEnvelope> {
    return this.request<FriendRequestEnvelope>('/api/v1/friends/requests', {
      method: 'POST',
      body: {
        to_user_id: toUserId,
        message,
      },
      requireAuth: true,
    });
  }

  async decideFriendRequest(requestId: string, accept: boolean): Promise<FriendRequestEnvelope> {
    const encodedId = encodeURIComponent(requestId);
    return this.request<FriendRequestEnvelope>(`/api/v1/friends/requests/${encodedId}/decide`, {
      method: 'POST',
      body: { accept },
      requireAuth: true,
    });
  }

  async listFriendRequests(): Promise<ListFriendRequestsResponse> {
    return this.request<ListFriendRequestsResponse>('/api/v1/friends/requests', {
      method: 'GET',
      requireAuth: true,
    });
  }

  async listFriends(): Promise<ListFriendsResponse> {
    return this.request<ListFriendsResponse>('/api/v1/friends', {
      method: 'GET',
      requireAuth: true,
    });
  }

  async removeFriend(userId: string): Promise<OkResponse> {
    const encodedId = encodeURIComponent(userId);
    return this.request<OkResponse>(`/api/v1/friends/${encodedId}`, {
      method: 'DELETE',
      requireAuth: true,
    });
  }

  async blockUser(userId: string): Promise<OkResponse> {
    const encodedId = encodeURIComponent(userId);
    return this.request<OkResponse>(`/api/v1/blocks/${encodedId}`, {
      method: 'POST',
      body: {},
      requireAuth: true,
    });
  }

  async unblockUser(userId: string): Promise<OkResponse> {
    const encodedId = encodeURIComponent(userId);
    return this.request<OkResponse>(`/api/v1/blocks/${encodedId}`, {
      method: 'DELETE',
      requireAuth: true,
    });
  }

  // ==================== 群组管理 REST API ====================

  async createGroup(req: CreateGroupRequest): Promise<GroupEnvelope> {
    return this.request<GroupEnvelope>('/api/v1/groups', {
      method: 'POST',
      body: {
        name: req.name,
        ...(req.avatar ? { avatar: req.avatar } : {}),
        member_ids: req.member_ids,
      },
      requireAuth: true,
    });
  }

  async listGroups(): Promise<ListGroupsResponse> {
    return this.request<ListGroupsResponse>('/api/v1/groups', {
      method: 'GET',
      requireAuth: true,
    });
  }

  async getGroup(groupId: string): Promise<GroupEnvelope> {
    const encodedId = encodeURIComponent(groupId);
    return this.request<GroupEnvelope>(`/api/v1/groups/${encodedId}`, {
      method: 'GET',
      requireAuth: true,
    });
  }

  async listGroupMembers(groupId: string): Promise<ListGroupMembersResponse> {
    const encodedId = encodeURIComponent(groupId);
    return this.request<ListGroupMembersResponse>(`/api/v1/groups/${encodedId}/members`, {
      method: 'GET',
      requireAuth: true,
    });
  }

  async inviteGroupMembers(groupId: string, memberIds: readonly string[]): Promise<GroupEnvelope> {
    const encodedId = encodeURIComponent(groupId);
    return this.request<GroupEnvelope>(`/api/v1/groups/${encodedId}/members`, {
      method: 'POST',
      body: { member_ids: Array.from(new Set(memberIds)) },
      requireAuth: true,
    });
  }

  async kickGroupMember(groupId: string, uid: string): Promise<OkResponse> {
    const encodedGroupId = encodeURIComponent(groupId);
    const encodedUid = encodeURIComponent(uid);
    return this.request<OkResponse>(`/api/v1/groups/${encodedGroupId}/members/${encodedUid}`, {
      method: 'DELETE',
      requireAuth: true,
    });
  }

  async leaveGroup(groupId: string): Promise<OkResponse> {
    const encodedId = encodeURIComponent(groupId);
    return this.request<OkResponse>(`/api/v1/groups/${encodedId}/leave`, {
      method: 'POST',
      body: {},
      requireAuth: true,
    });
  }

  async muteGroupMember(
    groupId: string,
    targetUserId: string,
    mutedUntilMs: number,
  ): Promise<OkResponse> {
    const encodedId = encodeURIComponent(groupId);
    return this.request<OkResponse>(`/api/v1/groups/${encodedId}/mute-member`, {
      method: 'POST',
      body: {
        target_user_id: targetUserId,
        muted_until_ms: mutedUntilMs,
      },
      requireAuth: true,
    });
  }

  async setGroupMuteAll(groupId: string, muteAll: boolean): Promise<OkResponse> {
    const encodedId = encodeURIComponent(groupId);
    return this.request<OkResponse>(`/api/v1/groups/${encodedId}/mute-all`, {
      method: 'PATCH',
      body: { mute_all: muteAll },
      requireAuth: true,
    });
  }

  async transferGroupOwner(groupId: string, newOwnerId: string): Promise<OkResponse> {
    const encodedId = encodeURIComponent(groupId);
    return this.request<OkResponse>(`/api/v1/groups/${encodedId}/transfer-owner`, {
      method: 'POST',
      body: { new_owner_id: newOwnerId },
      requireAuth: true,
    });
  }

  // ==================== M3 撤回 / 富媒体 / 搜索 / 会话设置 REST API ====================

  async recallMessage(msgId: string): Promise<RecallMessageResponse> {
    const encodedId = encodeURIComponent(msgId);
    return this.request<RecallMessageResponse>(`/api/v1/messages/${encodedId}/recall`, {
      method: 'POST',
      body: {},
      requireAuth: true,
    });
  }

  async presignMediaUpload(req: PresignMediaRequest): Promise<PresignMediaResponse> {
    return this.request<PresignMediaResponse>('/api/v1/media/presign', {
      method: 'POST',
      body: req,
      requireAuth: true,
    });
  }

  async completeMediaUpload(
    mediaId: string,
    metaJson?: Record<string, unknown>,
  ): Promise<OkResponse> {
    const encodedId = encodeURIComponent(mediaId);
    return this.request<OkResponse>(`/api/v1/media/${encodedId}/complete`, {
      method: 'POST',
      body: metaJson !== undefined ? { meta_json: metaJson } : {},
      requireAuth: true,
    });
  }

  async getMediaDownloadUrl(mediaId: string): Promise<MediaDownloadUrlResponse> {
    const encodedId = encodeURIComponent(mediaId);
    return this.request<MediaDownloadUrlResponse>(`/api/v1/media/${encodedId}/url`, {
      method: 'GET',
      requireAuth: true,
    });
  }

  async searchMessages(params: SearchMessagesParams): Promise<SearchMessagesResponse> {
    const query = new URLSearchParams();
    query.set('q', params.q.trim());
    if (params.conv_id) {
      query.set('conv_id', params.conv_id);
    }
    const limit = params.limit ?? 20;
    query.set('limit', String(Math.max(1, Math.min(100, Math.floor(limit)))));
    if (params.cursor) {
      query.set('cursor', params.cursor);
    }
    return this.request<SearchMessagesResponse>(`/api/v1/search/messages?${query.toString()}`, {
      method: 'GET',
      requireAuth: true,
    });
  }

  async updateConversationSettings(
    convId: string,
    settings: UpdateConversationSettingsRequest,
  ): Promise<ConversationEnvelope> {
    const encodedId = encodeURIComponent(convId);
    return this.request<ConversationEnvelope>(`/api/v1/conversations/${encodedId}/settings`, {
      method: 'PATCH',
      body: settings,
      requireAuth: true,
    });
  }

  async clearConversationHistory(convId: string): Promise<ClearConversationResponse> {
    const encodedId = encodeURIComponent(convId);
    return this.request<ClearConversationResponse>(`/api/v1/conversations/${encodedId}/clear`, {
      method: 'POST',
      body: {},
      requireAuth: true,
    });
  }

  /**
   * 尝试执行一次单飞 RefreshToken 续签，成功返回最新 access_token，否则返回 null。
   */
  async tryRefreshAccessToken(): Promise<string | null> {
    if (!this.authHooks) {
      return null;
    }
    if (this.refreshInFlight) {
      return this.refreshInFlight;
    }

    const refreshToken = this.authHooks.getRefreshToken();
    const deviceId = this.authHooks.getDeviceId();
    if (!refreshToken || !deviceId) {
      return null;
    }

    this.refreshInFlight = (async () => {
      try {
        const refreshed = await this.refresh({
          refresh_token: refreshToken,
          device_id: deviceId,
          platform: PLATFORM_WEB,
        });
        this.authHooks?.onTokensRefreshed?.(refreshed);
        return refreshed.access_token;
      } catch {
        this.authHooks?.onAuthExpired?.();
        return null;
      } finally {
        this.refreshInFlight = null;
      }
    })();

    return this.refreshInFlight;
  }

  private async request<T>(
    path: string,
    options: {
      method: 'GET' | 'POST' | 'PATCH' | 'PUT' | 'DELETE';
      body?: unknown;
      requireAuth: boolean;
      retried?: boolean;
      signal?: AbortSignal;
    },
  ): Promise<T> {
    const headers: Record<string, string> = {
      Accept: 'application/json',
    };

    if (options.body !== undefined) {
      headers['Content-Type'] = 'application/json';
    }

    if (options.requireAuth) {
      const token = this.authHooks?.getAccessToken();
      if (token) {
        headers.Authorization = `Bearer ${token}`;
      }
    }

    const url = `${this.baseUrl}${path}`;
    const response = await this.fetchImpl(url, {
      method: options.method,
      signal: options.signal,
      headers,
      body: options.body !== undefined ? JSON.stringify(options.body) : undefined,
    });

    const pathname = path.split('?')[0];
    if (
      response.status === 401 &&
      options.requireAuth &&
      !options.retried &&
      !NO_REFRESH_PATHS.has(pathname)
    ) {
      const newToken = await this.tryRefreshAccessToken();
      if (newToken) {
        return this.request<T>(path, { ...options, retried: true });
      }
    }

    const contentType = response.headers.get('content-type') ?? '';
    let parsed: unknown = null;
    if (contentType.includes('application/json')) {
      try {
        parsed = await response.json();
      } catch {
        parsed = null;
      }
    } else {
      const text = await response.text();
      parsed = text ? { message: text } : null;
    }

    if (!response.ok) {
      const errObj = (parsed && typeof parsed === 'object' ? parsed : {}) as Record<
        string,
        unknown
      >;
      const msg =
        (typeof errObj.error === 'string' && errObj.error) ||
        (typeof errObj.message === 'string' && errObj.message) ||
        `HTTP ${response.status} ${response.statusText}`;
      const code =
        typeof errObj.code === 'string' || typeof errObj.code === 'number'
          ? errObj.code
          : undefined;
      throw new ApiError(response.status, msg, code);
    }

    return parsed as T;
  }
}

export type MediaUploadStage = 'hashing' | 'presigning' | 'uploading' | 'completing' | 'done';

export interface UploadMediaFileOptions {
  kind?: MediaKind;
  fileName?: string;
  mimeType?: string;
  dimensions?: { width: number; height: number };
  fetchImpl?: typeof fetch;
  onProgress?: (stage: MediaUploadStage) => void;
  onPercent?: (percent: number) => void;
}

export interface UploadMediaResult {
  mediaId: string;
  instantHit: boolean;
  kind: MediaKind;
  fileName: string;
  mimeType: string;
  sizeBytes: number;
  sha256: string;
  width: number;
  height: number;
}

/**
 * 基于 WebCrypto `crypto.subtle.digest('SHA-256', ...)` 计算文件/Blob 的 64 位小写 Hex SHA-256 摘要，
 * 用于服务端媒体去重与 SHA-256 秒传。
 */
export async function computeFileSha256(file: File | Blob): Promise<string> {
  const subtle = globalThis.crypto?.subtle;
  if (!subtle || typeof subtle.digest !== 'function') {
    throw new Error('WebCrypto crypto.subtle.digest is unavailable in this environment');
  }
  const buffer = await file.arrayBuffer();
  const digest = await subtle.digest('SHA-256', buffer);
  const bytes = new Uint8Array(digest);
  let hex = '';
  for (let i = 0; i < bytes.length; i += 1) {
    hex += bytes[i].toString(16).padStart(2, '0');
  }
  return hex;
}

/**
 * 尝试在浏览器环境中探测图片原始宽高（非图片或无 DOM/ImageBitmap 环境时安全返回 0x0）。
 */
export async function probeImageDimensions(
  file: File | Blob,
): Promise<{ width: number; height: number }> {
  if (typeof globalThis.createImageBitmap === 'function') {
    try {
      const bitmap = await globalThis.createImageBitmap(file);
      const width = bitmap.width || 0;
      const height = bitmap.height || 0;
      bitmap.close();
      return { width, height };
    } catch {
      // 回退到 HTMLImageElement 探测
    }
  }

  if (
    typeof globalThis.Image === 'function' &&
    typeof globalThis.URL !== 'undefined' &&
    typeof globalThis.URL.createObjectURL === 'function'
  ) {
    return new Promise((resolve) => {
      const objectUrl = globalThis.URL.createObjectURL(file);
      const img = new globalThis.Image();
      img.onload = () => {
        globalThis.URL.revokeObjectURL(objectUrl);
        resolve({ width: img.naturalWidth || 0, height: img.naturalHeight || 0 });
      };
      img.onerror = () => {
        globalThis.URL.revokeObjectURL(objectUrl);
        resolve({ width: 0, height: 0 });
      };
      img.src = objectUrl;
    });
  }

  return { width: 0, height: 0 };
}

function inferMediaKind(mimeType: string): MediaKind {
  const lower = mimeType.toLowerCase();
  if (lower.startsWith('image/')) {
    return 'image';
  }
  if (lower.startsWith('audio/')) {
    return 'voice';
  }
  if (lower.startsWith('video/')) {
    return 'video';
  }
  return 'file';
}

/**
 * 富媒体直传封装：
 * 1. 计算文件 SHA-256（图片同时探测宽高）；
 * 2. 请求 POST /api/v1/media/presign；
 * 3. 若 instant_hit=true（SHA-256 秒传命中），跳过 PUT 直传 MinIO 与 completeUpload；
 * 4. 否则 PUT upload_url 直传对象存储，成功后调用 POST /api/v1/media/{media_id}/complete 确认落盘。
 */
export async function uploadMediaFile(
  httpClient: IMHttpClient,
  file: File | Blob,
  options: UploadMediaFileOptions = {},
): Promise<UploadMediaResult> {
  const fileName =
    options.fileName ??
    (typeof File !== 'undefined' && file instanceof File && file.name ? file.name : 'file');
  const mimeType = options.mimeType || file.type || 'application/octet-stream';
  const kind: MediaKind = options.kind ?? inferMediaKind(mimeType);
  const sizeBytes = file.size;

  options.onProgress?.('hashing');
  const [sha256, dimensions] = await Promise.all([
    computeFileSha256(file),
    options.dimensions
      ? Promise.resolve(options.dimensions)
      : kind === 'image'
        ? probeImageDimensions(file)
        : Promise.resolve({ width: 0, height: 0 }),
  ]);

  options.onProgress?.('presigning');
  const presign = await httpClient.presignMediaUpload({
    kind,
    file_name: fileName,
    mime_type: mimeType,
    size_bytes: sizeBytes,
    sha256,
  });

  if (!presign.instant_hit) {
    if (!presign.upload_url) {
      throw new ApiError(500, '服务端未返回有效的预签名上传地址');
    }

    options.onProgress?.('uploading');
    options.onPercent?.(0);
    if (!options.fetchImpl && options.onPercent && typeof XMLHttpRequest !== 'undefined') {
      await new Promise<void>((resolve, reject) => {
        const xhr = new XMLHttpRequest();
        xhr.open('PUT', presign.upload_url, true);
        xhr.setRequestHeader('Content-Type', mimeType);
        xhr.upload.onprogress = (ev) => {
          if (ev.lengthComputable && ev.total > 0) {
            options.onPercent?.(Math.min(99, Math.round((ev.loaded / ev.total) * 100)));
          }
        };
        xhr.onload = () => {
          if (xhr.status >= 200 && xhr.status < 300) {
            options.onPercent?.(100);
            resolve();
          } else {
            reject(
              new ApiError(
                xhr.status || 500,
                `对象存储直传失败 (HTTP ${xhr.status} ${xhr.statusText})`,
              ),
            );
          }
        };
        xhr.onerror = () => reject(new ApiError(0, '对象存储直传网络错误'));
        xhr.onabort = () => reject(new DOMException('上传已取消', 'AbortError'));
        xhr.send(file);
      });
    } else {
      const fetchImpl = options.fetchImpl ?? httpClient.getFetchImpl();
      const putResp = await fetchImpl(presign.upload_url, {
        method: 'PUT',
        headers: {
          'Content-Type': mimeType,
        },
        body: file,
      });
      if (!putResp.ok) {
        throw new ApiError(
          putResp.status,
          `对象存储直传失败 (HTTP ${putResp.status} ${putResp.statusText})`,
        );
      }
      options.onPercent?.(100);
    }

    options.onProgress?.('completing');
    const metaJson: Record<string, unknown> = {
      file_name: fileName,
      mime_type: mimeType,
      size_bytes: sizeBytes,
      ...(dimensions.width > 0 ? { width: dimensions.width } : {}),
      ...(dimensions.height > 0 ? { height: dimensions.height } : {}),
    };
    await httpClient.completeMediaUpload(presign.media_id, metaJson);
  }

  options.onProgress?.('done');
  return {
    mediaId: presign.media_id,
    instantHit: Boolean(presign.instant_hit),
    kind,
    fileName,
    mimeType,
    sizeBytes,
    sha256,
    width: dimensions.width,
    height: dimensions.height,
  };
}
