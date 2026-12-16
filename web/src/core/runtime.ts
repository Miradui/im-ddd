import { trimAuthField } from '@/core/api/auth-input';
import {
  IMHttpClient,
  makeGroupConversationId,
  parseGroupConversationId,
  parseSingleConversationPeerId,
  PLATFORM_WEB,
  uploadMediaFile,
  type GatewayEndpointDTO,
  type GroupInfoDTO,
  type LoginResponse,
  type MediaUploadStage,
  type RegisterRequest,
  type SearchMessageHitDTO,
  type SearchMessagesParams,
  type SearchMessagesResponse,
  type UpdateConversationSettingsRequest,
  type UserProfileDTO,
} from '@/core/api/http-client';
import {
  DEFAULT_GATEWAY_ENDPOINTS,
  IMClient,
  normalizeGatewayEndpoints,
  rotateGatewayEndpointsBySeed,
  type ChatMessage,
  type SystemNotifyEvent,
} from '@/core/im-client';
import type { GatewayEndpoint } from '@/core/transport/ws-client';
import { MessageStatus } from '@/gen/proto/common/v1/types_pb';
import { useAuthStore } from '@/stores/authStore';
import { useConnectionStore } from '@/stores/connectionStore';
import { useConversationStore } from '@/stores/conversationStore';
import { useExperienceStore } from '@/stores/experienceStore';
import { useMessageStore } from '@/stores/messageStore';
import { useSocialStore } from '@/stores/socialStore';

// Each login lifetime owns its transport, in-flight sync, cache and database.
// Retired clients never receive the next account's HTTP hooks or event listeners.
function createSessionClients() {
  const httpClient = new IMHttpClient();
  const imClient = new IMClient({ httpClient });
  httpClient.setAuthHooks({
    getAccessToken: () => useAuthStore.getState().accessToken,
    getRefreshToken: () => useAuthStore.getState().refreshToken,
    getDeviceId: () => useAuthStore.getState().deviceId,
    onTokensRefreshed: (tokens) => {
      useAuthStore.getState().updateTokens(tokens);
      imClient.setAccessToken(tokens.access_token);
    },
    onAuthExpired: () => {
      void teardownSession(true);
    },
  });
  return { httpClient, imClient };
}

let { httpClient, imClient } = createSessionClients();

let boundUnsubs: Array<() => void> = [];
let activeSessionKey: string | null = null;
let bootstrapPromise: Promise<void> | null = null;
let activeBootstrap: AbortController | null = null;
const readsInFlight = new Map<string, { queued: boolean }>();
const fetchingUserProfiles = new Set<string>();
const mediaUrlCache = new Map<string, { url: string; expiresAtMs: number }>();
const inflightMediaUrlRequests = new Map<string, Promise<string>>();

export function getHttpClient(): IMHttpClient {
  return httpClient;
}

export function getIMClient(): IMClient {
  return imClient;
}

export async function ensureUserProfilesLoaded(userIds: readonly string[]): Promise<void> {
  const owner = imClient;
  const existingMap = useConversationStore.getState().userProfiles;
  const missing = Array.from(
    new Set(
      userIds.filter(
        (id) => id && id !== '0' && !existingMap[id] && !fetchingUserProfiles.has(id),
      ),
    ),
  );
  if (missing.length === 0) {
    return;
  }

  for (const id of missing) {
    fetchingUserProfiles.add(id);
  }
  try {
    const resp = await httpClient.batchGetUsers(missing);
    if (owner !== imClient) return;
    if (resp.profiles?.length) {
      useConversationStore.getState().upsertProfiles(resp.profiles);
    }
  } catch {
    // 忽略资料补拉瞬时错误，保留 userId 兜底展示
  } finally {
    if (owner === imClient) {
      for (const id of missing) fetchingUserProfiles.delete(id);
    }
  }
}

export async function markConversationRead(
  conversationId: string,
  targetSeq: number,
): Promise<void> {
  const owner = imClient;
  if (!conversationId || targetSeq <= 0) {
    return;
  }
  const current = readsInFlight.get(conversationId);
  if (current) {
    current.queued = true;
    return;
  }
  const request = { queued: false };
  readsInFlight.set(conversationId, request);
  const result = await owner.markRead(conversationId, targetSeq);
  if (owner !== imClient || readsInFlight.get(conversationId) !== request) return;
  readsInFlight.delete(conversationId);
  if (result) {
    useConversationStore
      .getState()
      .applyLocalMarkRead(conversationId, result.readSeq, result.unreadCount);
  }
  // Re-evaluate the active conversation and its latest continuous position, even
  // if a reconnect arrived before the previous attempt reported a failure.
  if (request.queued) reconcileProgress(conversationId);
}

// ==================== 社交与群组刷新函数 ====================

export async function refreshFriends(): Promise<void> {
  const owner = imClient;
  const social = useSocialStore.getState();
  social.setLoadingFriends(true);
  try {
    const resp = await httpClient.listFriends();
    if (owner !== imClient) return;
    const list = resp.friends ?? [];
    useSocialStore.getState().setFriends(list);
    await ensureUserProfilesLoaded(list.map((f) => f.user_id));
  } catch {
    // 保留现有数据
  } finally {
    if (owner === imClient) useSocialStore.getState().setLoadingFriends(false);
  }
}

export async function refreshFriendRequests(): Promise<void> {
  const owner = imClient;
  const social = useSocialStore.getState();
  social.setLoadingRequests(true);
  try {
    const resp = await httpClient.listFriendRequests();
    if (owner !== imClient) return;
    const list = resp.requests ?? [];
    useSocialStore.getState().setFriendRequests(list);
    const ids = list.flatMap((r) => [r.from_user_id, r.to_user_id]);
    await ensureUserProfilesLoaded(ids);
  } catch {
    // 保留现有数据
  } finally {
    if (owner === imClient) useSocialStore.getState().setLoadingRequests(false);
  }
}

export async function refreshGroups(): Promise<void> {
  const owner = imClient;
  const social = useSocialStore.getState();
  social.setLoadingGroups(true);
  try {
    const resp = await httpClient.listGroups();
    if (owner !== imClient) return;
    const list = resp.groups ?? [];
    useSocialStore.getState().setGroups(list);
    useConversationStore.getState().syncGroupMetadata(list);
  } catch {
    // 保留现有数据
  } finally {
    if (owner === imClient) useSocialStore.getState().setLoadingGroups(false);
  }
}

export async function refreshGroupDetail(groupId: string): Promise<GroupInfoDTO | null> {
  const owner = imClient;
  if (!groupId) {
    return null;
  }
  useSocialStore.getState().setLoadingGroupMembers(groupId, true);
  try {
    const [groupRes, membersRes] = await Promise.all([
      httpClient.getGroup(groupId),
      httpClient.listGroupMembers(groupId),
    ]);
    if (owner !== imClient) return null;
    const group = groupRes.group ?? null;
    if (group) {
      useSocialStore.getState().upsertGroup(group);
      useConversationStore.getState().syncGroupMetadata([group]);
    }
    const members = membersRes.members ?? [];
    useSocialStore.getState().setGroupMembers(groupId, members);
    await ensureUserProfilesLoaded(members.map((m) => m.user_id));
    return owner === imClient ? group : null;
  } catch {
    return null;
  } finally {
    if (owner === imClient) useSocialStore.getState().setLoadingGroupMembers(groupId, false);
  }
}

export async function refreshSocialData(): Promise<void> {
  await Promise.all([refreshFriends(), refreshFriendRequests(), refreshGroups()]);
}

function handleSystemNotifyEvent(event: SystemNotifyEvent, selfUserId: string): void {
  const typeUpper = event.eventType.toUpperCase();
  const params = event.params;

  // 1. 好友与黑名单事件
  if (
    typeUpper.includes('FRIEND') ||
    typeUpper.includes('RELATION') ||
    typeUpper.includes('BLOCK')
  ) {
    void refreshFriendRequests();
    void refreshFriends();
    return;
  }

  // 2. 大群扩散模式切换事件（WriteFanout <-> ReadFanout）
  const rawGroupId = params.group_id ?? params.groupId;
  const groupId = rawGroupId !== undefined && rawGroupId !== null ? String(rawGroupId) : '';
  const rawNewMode = params.new_mode ?? params.newMode ?? params.fanout_mode ?? params.fanoutMode;
  if (
    typeUpper.includes('SCALE_MODE') ||
    typeUpper.includes('FANOUT') ||
    rawNewMode !== undefined
  ) {
    const numericMode =
      rawNewMode === 2 || rawNewMode === '2' || String(rawNewMode).toUpperCase().includes('READ')
        ? 2
        : rawNewMode === 1 || rawNewMode === '1' || String(rawNewMode).toUpperCase().includes('WRITE')
          ? 1
          : 0;
    if (groupId && numericMode > 0) {
      useSocialStore.getState().updateGroupFanoutMode(groupId, numericMode);
      useConversationStore
        .getState()
        .updateGroupFanoutMode(groupId, numericMode === 2 ? 'read' : 'write');
      useExperienceStore.getState().pushGroupNotice(groupId, {
        id: `${event.occurredAtMs}-${event.eventType}`,
        eventType: event.eventType,
        text: numericMode === 2 ? '群扩散模式已切换为 ReadFanout（大群读扩散）' : '群扩散模式已切回 WriteFanout（写扩散）',
        occurredAtMs: event.occurredAtMs || Date.now(),
      });
    }
    void refreshGroups();
    if (groupId) {
      void refreshGroupDetail(groupId);
    }
    return;
  }

  // 3. 群成员 / 建群 / 禁言 / 踢人 / 退群 / 转让群主事件
  if (typeUpper.includes('GROUP')) {
    const action = String(params.action ?? '').toUpperCase();
    if (groupId) {
      useExperienceStore.getState().pushGroupNotice(groupId, {
        id: `${event.occurredAtMs}-${action || event.eventType}`,
        eventType: action || event.eventType,
        text: `群管理动态：${action || event.eventType}`,
        occurredAtMs: event.occurredAtMs || Date.now(),
      });
    }
    const memberIds = Array.isArray(params.member_ids)
      ? params.member_ids.map(String)
      : Array.isArray(params.memberIds)
        ? params.memberIds.map(String)
        : [];
    const targetUid = String(params.target_user_id ?? params.targetUserId ?? '');

    if (
      groupId &&
      (action === 'KICKED' || typeUpper.includes('KICKED')) &&
      (memberIds.includes(selfUserId) || targetUid === selfUserId)
    ) {
      useSocialStore.getState().removeGroup(groupId);
      useConversationStore.getState().removeConversation(makeGroupConversationId(groupId));
    }

    void refreshGroups();
    void imClient.syncAll('manual');
    if (groupId) {
      const activeId = useConversationStore.getState().activeConversationId;
      if (
        activeId === makeGroupConversationId(groupId) ||
        Boolean(useSocialStore.getState().groupMembersByGroupId[groupId])
      ) {
        void refreshGroupDetail(groupId);
      }
    }
    return;
  }

  // 兜底刷新
  void refreshSocialData();
}

function reconcileProgress(conversationId: string): void {
  const localSeq = imClient.getGapTracker().getLocalSeq(conversationId);
  const store = useConversationStore.getState();
  const conv = store.conversations[conversationId];
  if (!conv) return;
  store.updateLocalSeq(conversationId, localSeq);
  if (store.activeConversationId === conversationId && localSeq > conv.readSeq) {
    void markConversationRead(conversationId, localSeq);
  }
}

function bindClientToStores(selfUserId: string): void {
  for (const unsub of boundUnsubs) {
    unsub();
  }
  boundUnsubs = [];

  boundUnsubs.push(useConnectionStore.getState().bindClient(imClient));

  // A self receipt may arrive before the first message or conversation snapshot.
  const earlyReads = new Map<string, number>();
  const reconcile = (id: string) => {
    const store = useConversationStore.getState();
    const readSeq = earlyReads.get(id);
    if (readSeq !== undefined && store.conversations[id]) {
      store.applyLocalMarkRead(id, readSeq, 0);
      earlyReads.delete(id);
    }
    reconcileProgress(id);
  };

  boundUnsubs.push(
    imClient.on('authenticated', () => {
      void refreshSocialData();
    }),

    imClient.on('conversationsSynced', ({ conversations, latestVersion, profiles }) => {
      for (const conv of conversations) {
        const floor = conv.min_visible_seq ?? 0;
        if (floor > 0) useMessageStore.getState().hideHistoryThrough(conv.conversation_id, floor);
      }
      useConversationStore
        .getState()
        .applySyncedConversations(conversations, latestVersion, profiles, selfUserId);

      // 立刻用本地已拉到的群元信息补全群名与扩散模式
      const cachedGroups = useSocialStore.getState().groups;
      if (cachedGroups.length > 0) {
        useConversationStore.getState().syncGroupMetadata(cachedGroups);
      }

      for (const conv of conversations) reconcile(conv.conversation_id);
      const activeId = useConversationStore.getState().activeConversationId;
      if (activeId && !conversations.some((conv) => conv.conversation_id === activeId)) reconcile(activeId);
    }),

    imClient.on('historyCleared', ({ conversationId, floor, pendingIds }) => {
      useMessageStore.getState().clearConversation(conversationId, floor, pendingIds);
      useConversationStore.getState().applyConversationCleared(conversationId, floor);
      reconcile(conversationId);
    }),

    imClient.on('messageUpserted', ({ message, isSelfSync }) => {
      useMessageStore.getState().upsertMessage(message);

      const localSeq = imClient.getGapTracker().getLocalSeq(message.conversationId);
      useConversationStore.getState().onMessageActivity({
        message,
        selfUserId,
        localSeq,
        isSelfSync,
      });

      const isGroup = message.convType === 'group' || message.conversationId.startsWith('grp:');
      if (isGroup) {
        if (message.senderId && message.senderId !== selfUserId) {
          void ensureUserProfilesLoaded([message.senderId]);
        }
        const groupId = parseGroupConversationId(message.conversationId);
        if (groupId && !useSocialStore.getState().groupsById[groupId]) {
          void refreshGroups();
        }
      } else {
        const peerId = parseSingleConversationPeerId(message.conversationId, selfUserId);
        if (peerId) {
          void ensureUserProfilesLoaded([peerId]);
        }
      }

      reconcile(message.conversationId);

      // 桌面通知（当开启通知且非本人发送、非免打扰，且页面隐藏或非当前会话时触发）
      if (
        message.senderId !== selfUserId &&
        message.status === 'sent' &&
        useExperienceStore.getState().desktopNotifications &&
        typeof window !== 'undefined' &&
        'Notification' in window &&
        window.Notification.permission === 'granted'
      ) {
        const convState = useConversationStore.getState();
        const conv = convState.conversations[message.conversationId];
        const isDifferentConv = convState.activeConversationId !== message.conversationId;
        const isPageHidden = typeof document !== 'undefined' && document.hidden;
        if (!conv?.isMuted && (isDifferentConv || isPageHidden)) {
          const sender = convState.userProfiles[message.senderId];
          const title = conv?.title || sender?.nickname || sender?.username || '新消息';
          const body = message.text || (message.msgType === 'image' ? '[图片]' : '[新消息]');
          try {
            const n = new window.Notification(title, {
              body,
              tag: message.conversationId,
            });
            n.onclick = () => {
              window.focus();
              void selectConversation(message.conversationId);
              n.close();
            };
          } catch {
            // 忽略浏览器通知限制
          }
        }
      }
    }),

    imClient.on('messageAck', (ack) => {
      useMessageStore.getState().markMessageAck(ack);
      if (ack.hidden) return;
      const confirmed = useMessageStore.getState().byConversation[ack.conversationId]
        ?.findLast((msg) => msg.seq === ack.seq && msg.senderId === selfUserId);
      if (confirmed) {
        useConversationStore.getState().onMessageActivity({ message: confirmed, selfUserId });
      }
      useConversationStore.getState().updateServerMaxSeq(ack.conversationId, ack.seq);
      const conv = useConversationStore.getState().conversations[ack.conversationId];
      if (conv && ack.seq > conv.readSeq) {
        useConversationStore.getState().applyLocalMarkRead(ack.conversationId, ack.seq, 0);
      }
      reconcile(ack.conversationId);
    }),

    imClient.on('messageFailed', ({ conversationId, clientMsgId, reason }) => {
      useMessageStore.getState().markMessageFailed(conversationId, clientMsgId, reason);
    }),

    imClient.on('messageRecalled', (event) => {
      useMessageStore.getState().markMessageRecalled(event);
      useConversationStore.getState().applyMessageRecalled(event);
      if (event.operatorId && event.operatorId !== selfUserId) {
        void ensureUserProfilesLoaded([event.operatorId]);
      }
    }),

    imClient.on('messagesSynced', ({ conversationId, messages, localSeq }) => {
      useMessageStore.getState().upsertMessages(conversationId, messages);

      // 群消息批量懒加载发送者昵称
      if (conversationId.startsWith('grp:')) {
        const senderIds = messages
          .map((m) => m.senderId)
          .filter((id) => id && id !== selfUserId);
        if (senderIds.length > 0) {
          void ensureUserProfilesLoaded(senderIds);
        }
      }

      const lastMsg = messages[messages.length - 1];
      if (lastMsg) {
        useConversationStore.getState().onMessageActivity({
          message: lastMsg,
          selfUserId,
          localSeq,
        });
        const own = messages.findLast((msg) => msg.senderId === selfUserId);
        if (own && own !== lastMsg) {
          useConversationStore.getState().applyLocalMarkRead(conversationId, own.seq, 0);
        }
      }

      reconcile(conversationId);
    }),

    imClient.on('syncNotify', ({ conversationId, maxSeq }) => {
      useConversationStore.getState().updateServerMaxSeq(conversationId, maxSeq, 'read');
      const groupId = parseGroupConversationId(conversationId);
      if (groupId) {
        useSocialStore.getState().updateGroupFanoutMode(groupId, 2);
      }
    }),

    imClient.on('systemNotify', (event) => {
      handleSystemNotifyEvent(event, selfUserId);
    }),

    imClient.on('readReceipt', (event) => {
      useConversationStore.getState().applyReadReceipt(event, selfUserId);
      if (event.isSelfSync || event.readerUserId === selfUserId) {
        if (!useConversationStore.getState().conversations[event.conversationId]) {
          earlyReads.set(event.conversationId, Math.max(earlyReads.get(event.conversationId) ?? 0, event.readSeq));
        }
      }
    }),
  );
}

/**
 * 拉取当前在线的 Gateway 节点列表（失败或为空时回退本地默认节点）。
 */
export async function fetchAvailableGateways(signal?: AbortSignal): Promise<GatewayEndpoint[]> {
  const request = new AbortController();
  const abort = () => request.abort();
  signal?.addEventListener('abort', abort, { once: true });
  const timeout = setTimeout(abort, 3000);
  try {
    const res = await httpClient.listGateways(request.signal);
    if (res.gateways && res.gateways.length > 0) {
      return normalizeGatewayEndpoints(res.gateways);
    }
  } catch {
    // 后端未启动或网络波动时静默回退默认列表
  } finally {
    clearTimeout(timeout);
    signal?.removeEventListener('abort', abort);
  }
  return [...DEFAULT_GATEWAY_ENDPOINTS];
}

/**
 * 启动已登录用户的 IM 运行时：初始化隔离 IndexedDB、解析在线网关、绑定事件并建立连接。
 * 默认使用自动选择（优先消费登录响应的负载均衡顺序，页面刷新时从 /api/v1/gateways 拉取并按 deviceId 散列分配）。
 */
export async function bootstrapSession(
  initialWsEndpoints?: readonly GatewayEndpointDTO[],
): Promise<void> {
  const { profile, accessToken, deviceId, selectedGatewayId } = useAuthStore.getState();
  if (!profile || !accessToken) {
    return;
  }

  const sessionKey = `${profile.user_id}:${deviceId}`;
  if (bootstrapPromise && activeSessionKey === sessionKey) {
    return bootstrapPromise;
  }
  if (
    activeSessionKey === sessionKey &&
    imClient.getStatus() !== 'idle' &&
    imClient.getStatus() !== 'disconnected'
  ) {
    return;
  }

  activeBootstrap?.abort();
  const bootstrap = new AbortController();
  activeBootstrap = bootstrap;
  const { signal } = bootstrap;
  activeSessionKey = sessionKey;
  readsInFlight.clear();

  const run = async (): Promise<void> => {
    useExperienceStore.getState().hydrateForAccount(profile.user_id);
    bindClientToStores(profile.user_id);

    let resolvedEndpoints: GatewayEndpoint[];
    if (initialWsEndpoints && initialWsEndpoints.length > 0) {
      resolvedEndpoints = normalizeGatewayEndpoints(initialWsEndpoints);
    } else {
      const discovered = await fetchAvailableGateways(signal);
      if (signal.aborted) return;
      resolvedEndpoints = rotateGatewayEndpointsBySeed(discovered, deviceId);
    }

    const storedConversations = await imClient.initSession({
      userId: profile.user_id,
      deviceId,
      accessToken,
    }, signal);

    if (signal.aborted) {
      return;
    }

    useConversationStore.getState().hydrateFromDb(storedConversations);
    const targetGateway = imClient.setGatewayEndpoints(resolvedEndpoints, selectedGatewayId);
    imClient.connect(targetGateway.id);

    // 异步刷新自身最新 Profile 与社交/群组基础数据
    void httpClient
      .getMe()
      .then((res) => {
        if (!signal.aborted && res.profile) {
          useAuthStore.getState().updateProfile(res.profile);
        }
      })
      .catch(() => {
        // 忽略首次拉取资料失败，401 已由 httpClient 处理
      });

    void refreshSocialData();
  };

  bootstrapPromise = run().finally(() => {
    if (activeBootstrap === bootstrap) bootstrapPromise = null;
  });

  return bootstrapPromise;
}

export async function loginWithPassword(
  username: string,
  password: string,
  gatewayId?: string | null,
): Promise<LoginResponse> {
  const { deviceId, setSelectedGatewayId, setSession } = useAuthStore.getState();
  if (gatewayId !== undefined) {
    setSelectedGatewayId(gatewayId);
  }

  const resp = await httpClient.login({
    username: trimAuthField(username),
    password,
    device_id: deviceId,
    platform: PLATFORM_WEB,
  });

  setSession({
    profile: resp.profile,
    accessToken: resp.access_token,
    refreshToken: resp.refresh_token,
    accessExpiresAt: resp.access_expires_at,
  });

  await bootstrapSession(resp.ws_endpoints);
  return resp;
}

export async function registerAndLogin(
  req: RegisterRequest,
  gatewayId?: string | null,
): Promise<LoginResponse> {
  await httpClient.register({
    username: trimAuthField(req.username),
    password: req.password,
    nickname: trimAuthField(req.nickname) || trimAuthField(req.username),
  });
  return loginWithPassword(trimAuthField(req.username), req.password, gatewayId);
}

export async function teardownSession(expired = false): Promise<void> {
  activeSessionKey = null;
  bootstrapPromise = null;
  activeBootstrap?.abort();
  activeBootstrap = null;
  readsInFlight.clear();
  fetchingUserProfiles.clear();
  mediaUrlCache.clear();
  inflightMediaUrlRequests.clear();

  for (const unsub of boundUnsubs) {
    unsub();
  }
  boundUnsubs = [];

  httpClient.setAuthHooks(null);
  imClient.destroy();
  ({ httpClient, imClient } = createSessionClients());

  useConversationStore.getState().reset();
  useMessageStore.getState().reset();
  useSocialStore.getState().reset();
  useExperienceStore.getState().resetAccountState();
  useConnectionStore.getState().reset();
  useAuthStore.getState().clearSession();

  if (expired) {
    useAuthStore.getState().setAuthError('登录凭证已过期，请重新登录');
  }
}

export async function logoutCurrentSession(): Promise<void> {
  const owner = imClient;
  try {
    if (useAuthStore.getState().accessToken) {
      await httpClient.logout();
    }
  } catch {
    // 即使网络异常或 token 失效也保证本地彻底退出
  } finally {
    if (owner === imClient) await teardownSession(false);
  }
}

export async function selectConversation(conversationId: string): Promise<void> {
  const owner = imClient;
  const convStore = useConversationStore.getState();
  convStore.setActiveConversation(conversationId);

  const groupId = parseGroupConversationId(conversationId);
  if (groupId) {
    void refreshGroupDetail(groupId);
  }

  const conv = convStore.conversations[conversationId];
  const msgStore = useMessageStore.getState();
  msgStore.setLoading(conversationId, true);

  try {
    const messages = await imClient.loadConversationMessages(
      conversationId,
      conv?.serverMaxSeq ?? 0,
      conv?.minVisibleSeq ?? 0,
    );
    if (owner !== imClient) return;
    msgStore.upsertMessages(conversationId, messages);

    if (groupId && messages.length > 0) {
      const selfId = useAuthStore.getState().profile?.user_id ?? '';
      void ensureUserProfilesLoaded(
        messages.map((m) => m.senderId).filter((id) => id && id !== selfId),
      );
    }

    reconcileProgress(conversationId);
  } finally {
    if (owner === imClient) msgStore.setLoading(conversationId, false);
  }
}

export async function lookupAndOpenDirectChat(username: string): Promise<UserProfileDTO> {
  const selfProfile = useAuthStore.getState().profile;
  if (!selfProfile) {
    throw new Error('请先登录');
  }
  const trimmed = username.trim();
  if (!trimmed) {
    throw new Error('请输入对方用户名');
  }
  if (trimmed === selfProfile.username) {
    throw new Error('暂不支持与自己开启单聊，请使用另一标签页登录其他账号');
  }

  const res = await httpClient.lookupUserByUsername(trimmed);
  const peer = res.profile;
  if (!peer || !peer.user_id) {
    throw new Error(`未找到用户 "${trimmed}"`);
  }
  if (peer.user_id === selfProfile.user_id) {
    throw new Error('不能与自己发起单聊');
  }

  const convId = useConversationStore.getState().openDirectChat(selfProfile.user_id, peer);
  await selectConversation(convId);
  return peer;
}

export async function openDirectChatByUserId(userId: string): Promise<void> {
  const selfProfile = useAuthStore.getState().profile;
  if (!selfProfile) {
    throw new Error('请先登录');
  }
  await ensureUserProfilesLoaded([userId]);
  const cached = useConversationStore.getState().userProfiles[userId];
  const peer: UserProfileDTO = cached ?? {
    user_id: userId,
    username: '',
    nickname: `用户 ${userId}`,
    avatar: '',
    bio: '',
  };
  const convId = useConversationStore.getState().openDirectChat(selfProfile.user_id, peer);
  await selectConversation(convId);
}

// ==================== 好友与黑名单操作 ====================

export async function sendFriendRequestByUsername(
  username: string,
  message: string,
): Promise<UserProfileDTO> {
  const selfProfile = useAuthStore.getState().profile;
  if (!selfProfile) {
    throw new Error('请先登录');
  }
  const trimmed = username.trim();
  if (!trimmed) {
    throw new Error('请输入对方用户名');
  }
  const lookup = await httpClient.lookupUserByUsername(trimmed);
  const peer = lookup.profile;
  if (!peer || !peer.user_id) {
    throw new Error(`未找到用户 "${trimmed}"`);
  }
  if (peer.user_id === selfProfile.user_id) {
    throw new Error('不能添加自己为好友');
  }
  useConversationStore.getState().upsertProfiles([peer]);
  await httpClient.sendFriendRequest(peer.user_id, message.trim() || `你好，我是 ${selfProfile.nickname || selfProfile.username}`);
  await refreshFriendRequests();
  return peer;
}

export async function decideFriendRequest(requestId: string, accept: boolean): Promise<void> {
  await httpClient.decideFriendRequest(requestId, accept);
  await Promise.all([refreshFriendRequests(), refreshFriends()]);
}

export async function removeFriend(userId: string): Promise<void> {
  await httpClient.removeFriend(userId);
  await refreshFriends();
}

export async function blockUser(userId: string): Promise<void> {
  await httpClient.blockUser(userId);
  await refreshFriends();
}

export async function unblockUser(userId: string): Promise<void> {
  await httpClient.unblockUser(userId);
  await refreshFriends();
}

// ==================== 群组操作 ====================

function assertCurrentSession(owner: IMClient): void {
  if (owner !== imClient) throw new DOMException('登录会话已切换', 'AbortError');
}

export async function createGroupAndOpen(
  name: string,
  memberIds: readonly string[],
  avatar?: string,
): Promise<GroupInfoDTO> {
  const trimmedName = name.trim();
  if (!trimmedName) {
    throw new Error('请输入群聊名称');
  }
  const owner = imClient;
  const res = await httpClient.createGroup({
    name: trimmedName,
    avatar,
    member_ids: Array.from(new Set(memberIds.filter(Boolean))),
  });
  assertCurrentSession(owner);
  const group = res.group;
  useSocialStore.getState().upsertGroup(group);
  const convId = useConversationStore.getState().openGroupChat(group);
  await selectConversation(convId);
  assertCurrentSession(owner);
  return group;
}

export async function openGroupChat(group: GroupInfoDTO): Promise<void> {
  useSocialStore.getState().upsertGroup(group);
  const convId = useConversationStore.getState().openGroupChat(group);
  await selectConversation(convId);
}

export async function inviteGroupMemberByUsername(
  groupId: string,
  username: string,
): Promise<GroupInfoDTO> {
  const trimmed = username.trim();
  if (!trimmed) {
    throw new Error('请输入要邀请的用户名');
  }
  const owner = imClient;
  const lookup = await httpClient.lookupUserByUsername(trimmed);
  assertCurrentSession(owner);
  const peer = lookup.profile;
  if (!peer || !peer.user_id) {
    throw new Error(`未找到用户 "${trimmed}"`);
  }
  useConversationStore.getState().upsertProfiles([peer]);
  return inviteGroupMembers(groupId, [peer.user_id]);
}

export async function inviteGroupMembers(
  groupId: string,
  memberIds: readonly string[],
): Promise<GroupInfoDTO> {
  const owner = imClient;
  const res = await httpClient.inviteGroupMembers(groupId, memberIds);
  assertCurrentSession(owner);
  const group = res.group;
  useSocialStore.getState().upsertGroup(group);
  useConversationStore.getState().syncGroupMetadata([group]);
  await refreshGroupDetail(groupId);
  assertCurrentSession(owner);
  return group;
}

export async function kickGroupMember(groupId: string, uid: string): Promise<void> {
  const owner = imClient;
  await httpClient.kickGroupMember(groupId, uid);
  if (owner !== imClient) return;
  await refreshGroupDetail(groupId);
}

export async function muteGroupMember(
  groupId: string,
  targetUserId: string,
  durationMs: number,
): Promise<void> {
  const mutedUntilMs = durationMs > 0 ? Date.now() + durationMs : 0;
  const owner = imClient;
  await httpClient.muteGroupMember(groupId, targetUserId, mutedUntilMs);
  if (owner !== imClient) return;
  await refreshGroupDetail(groupId);
}

export async function setGroupMuteAll(groupId: string, muteAll: boolean): Promise<void> {
  const owner = imClient;
  await httpClient.setGroupMuteAll(groupId, muteAll);
  if (owner !== imClient) return;
  useSocialStore.getState().updateGroupMuteAll(groupId, muteAll);
  await refreshGroupDetail(groupId);
}

export async function transferGroupOwner(groupId: string, newOwnerId: string): Promise<void> {
  const owner = imClient;
  await httpClient.transferGroupOwner(groupId, newOwnerId);
  if (owner !== imClient) return;
  await refreshGroupDetail(groupId);
}

export async function leaveGroup(groupId: string): Promise<void> {
  const owner = imClient;
  await httpClient.leaveGroup(groupId);
  if (owner !== imClient) return;
  useSocialStore.getState().removeGroup(groupId);
  useConversationStore.getState().removeConversation(makeGroupConversationId(groupId));
}

// ==================== 消息发送 ====================

export async function sendDirectTextMessage(
  conversationId: string,
  peerId: string,
  text: string,
): Promise<ChatMessage> {
  return imClient.sendTextMessage(peerId, text, { conversationId, convType: 'single' });
}

export async function sendChatTextMessage(
  conversationId: string,
  convType: 'single' | 'group',
  targetId: string,
  text: string,
  options?: {
    mentionedUserIds?: readonly string[];
    mentionAll?: boolean;
    ext?: Record<string, string>;
  },
): Promise<ChatMessage> {
  return imClient.sendTextMessage(targetId, text, {
    conversationId,
    convType,
    mentionedUserIds: options?.mentionedUserIds,
    mentionAll: options?.mentionAll,
    ext: options?.ext,
  });
}

export async function retryFailedMessage(
  conversationId: string,
  targetId: string,
  failedMsg: ChatMessage,
): Promise<ChatMessage> {
  const ext = failedMsg.ext ? { ...failedMsg.ext } : undefined;
  if (failedMsg.msgType === 'image' && failedMsg.image) {
    return imClient.sendImageMessage(targetId, failedMsg.image, {
      conversationId,
      convType: failedMsg.convType,
      retryClientMsgId: failedMsg.clientMsgId,
      ext,
    });
  }
  if (failedMsg.msgType === 'file' && failedMsg.file) {
    return imClient.sendFileMessage(targetId, failedMsg.file, {
      conversationId,
      convType: failedMsg.convType,
      retryClientMsgId: failedMsg.clientMsgId,
      ext,
    });
  }
  return imClient.sendTextMessage(targetId, failedMsg.text, {
    conversationId,
    convType: failedMsg.convType,
    retryClientMsgId: failedMsg.clientMsgId,
    mentionedUserIds: failedMsg.mentionedUserIds,
    mentionAll: failedMsg.mentionAll,
    ext,
  });
}

// ==================== M3 撤回 / 富媒体 / 搜索 / 会话设置 ====================

export async function recallChatMessage(conversationId: string, msg: ChatMessage): Promise<void> {
  if (!msg.msgId || msg.msgId === '0') {
    throw new Error('该消息尚未确认落盘，暂不可撤回');
  }
  await imClient.recallMessage(conversationId, msg.msgId, msg.seq);
}

export async function sendChatImageMessage(
  conversationId: string,
  convType: 'single' | 'group',
  targetId: string,
  file: File,
  onProgress?: (stage: MediaUploadStage) => void,
  onPercent?: (percent: number) => void,
  ext?: Record<string, string>,
): Promise<{ message: ChatMessage; instantHit: boolean }> {
  const owner = imClient;
  const uploaded = await uploadMediaFile(httpClient, file, {
    kind: 'image',
    onProgress,
    onPercent,
  });
  assertCurrentSession(owner);
  const message = await owner.sendImageMessage(
    targetId,
    {
      mediaId: uploaded.mediaId,
      width: uploaded.width,
      height: uploaded.height,
      mimeType: uploaded.mimeType,
      sizeBytes: uploaded.sizeBytes,
    },
    { conversationId, convType, ext },
  );
  return { message, instantHit: uploaded.instantHit };
}

export async function sendChatFileMessage(
  conversationId: string,
  convType: 'single' | 'group',
  targetId: string,
  file: File,
  onProgress?: (stage: MediaUploadStage) => void,
  onPercent?: (percent: number) => void,
  ext?: Record<string, string>,
): Promise<{ message: ChatMessage; instantHit: boolean }> {
  const owner = imClient;
  const uploaded = await uploadMediaFile(httpClient, file, {
    kind: 'file',
    onProgress,
    onPercent,
  });
  assertCurrentSession(owner);
  const message = await owner.sendFileMessage(
    targetId,
    {
      mediaId: uploaded.mediaId,
      fileName: uploaded.fileName,
      mimeType: uploaded.mimeType,
      sizeBytes: uploaded.sizeBytes,
    },
    { conversationId, convType, ext },
  );
  return { message, instantHit: uploaded.instantHit };
}

export async function forwardExistingMessage(
  targetConvId: string,
  targetConvType: 'single' | 'group',
  targetPeerId: string,
  sourceMsg: ChatMessage,
): Promise<ChatMessage> {
  if (sourceMsg.msgType === 'image' && sourceMsg.image) {
    return imClient.sendImageMessage(targetPeerId, sourceMsg.image, {
      conversationId: targetConvId,
      convType: targetConvType,
    });
  }
  if (sourceMsg.msgType === 'file' && sourceMsg.file) {
    return imClient.sendFileMessage(targetPeerId, sourceMsg.file, {
      conversationId: targetConvId,
      convType: targetConvType,
    });
  }
  return imClient.sendTextMessage(targetPeerId, sourceMsg.text || '[消息]', {
    conversationId: targetConvId,
    convType: targetConvType,
    ext: sourceMsg.ext ? { ...sourceMsg.ext } : undefined,
  });
}

export async function loadOlderConversationMessages(
  conversationId: string,
  beforeSeq: number,
  limit = 50,
): Promise<{ loaded: number; hasMore: boolean }> {
  const owner = imClient;
  const conv = useConversationStore.getState().conversations[conversationId];
  const res = await imClient.loadOlderMessages(
    conversationId,
    beforeSeq,
    conv?.minVisibleSeq ?? 0,
    limit,
  );
  if (owner !== imClient) return { loaded: 0, hasMore: false };
  if (res.messages.length > 0) {
    useMessageStore.getState().upsertMessages(conversationId, res.messages);
    if (conversationId.startsWith('grp:')) {
      const selfId = useAuthStore.getState().profile?.user_id ?? '';
      void ensureUserProfilesLoaded(
        res.messages.map((m) => m.senderId).filter((id) => id && id !== selfId),
      );
    }
  }
  return { loaded: res.messages.length, hasMore: res.hasMore };
}

export function saveConversationDraft(conversationId: string, draft: string): void {
  useConversationStore.getState().setConversationDraft(conversationId, draft);
  void imClient.saveLocalDraft(conversationId, draft);
}

export interface LocalCacheStats {
  conversations: number;
  messages: number;
  pendingOutbox: number;
  recalls: number;
  approxBytes: number;
}

export async function getLocalCacheStats(): Promise<LocalCacheStats> {
  const db = imClient.getDatabase();
  if (!db) {
    return { conversations: 0, messages: 0, pendingOutbox: 0, recalls: 0, approxBytes: 0 };
  }
  return db.getCacheStats();
}

export async function pruneInactiveLocalCache(): Promise<number> {
  const db = imClient.getDatabase();
  if (!db) return 0;
  const activeId = useConversationStore.getState().activeConversationId;
  const deleted = await db.pruneInactiveMessages(activeId);
  const msgState = useMessageStore.getState();
  for (const convId of Object.keys(msgState.byConversation)) {
    if (convId !== activeId) {
      msgState.evictConversation(convId);
    }
  }
  return deleted;
}

export async function resetAndResyncLocalCache(): Promise<void> {
  const db = imClient.getDatabase();
  if (!db) return;
  await db.clearAllCachedMessages();
  useMessageStore.getState().reset();
  await imClient.syncAll('manual');
  const activeId = useConversationStore.getState().activeConversationId;
  if (activeId) {
    await selectConversation(activeId);
  }
}

/**
 * 懒加载并缓存媒体临时签名下载 URL（距过期不足 30 秒自动刷新，同 mediaId 并发单飞去重）。
 */
export async function getCachedMediaDownloadUrl(mediaId: string): Promise<string> {
  const trimmed = mediaId.trim();
  if (!trimmed) {
    throw new Error('mediaId is required');
  }
  const now = Date.now();
  const cached = mediaUrlCache.get(trimmed);
  if (cached && cached.expiresAtMs - 30_000 > now) {
    return cached.url;
  }

  const inflight = inflightMediaUrlRequests.get(trimmed);
  if (inflight) {
    return inflight;
  }

  const req = httpClient
    .getMediaDownloadUrl(trimmed)
    .then((res) => {
      const expiresAtMs =
        res.expires_at_ms && res.expires_at_ms > now ? res.expires_at_ms : now + 5 * 60 * 1000;
      mediaUrlCache.set(trimmed, { url: res.download_url, expiresAtMs });
      return res.download_url;
    })
    .finally(() => {
      inflightMediaUrlRequests.delete(trimmed);
    });

  inflightMediaUrlRequests.set(trimmed, req);
  return req;
}

export async function updateConversationSettings(
  conversationId: string,
  settings: UpdateConversationSettingsRequest,
): Promise<void> {
  const updated = await imClient.updateConversationSettings(conversationId, settings);
  useConversationStore.getState().applyConversationSettings(conversationId, {
    isPinned: updated?.is_pinned ?? settings.is_pinned,
    isMuted: updated?.is_muted ?? settings.is_muted,
    draft: updated?.draft ?? settings.draft,
  });
}

export async function clearConversationHistory(conversationId: string): Promise<number> {
  const owner = imClient;
  const minVisibleSeq = await owner.clearConversationHistory(conversationId);
  assertCurrentSession(owner);
  return minVisibleSeq;
}

export async function searchHistoryMessages(
  params: SearchMessagesParams,
): Promise<SearchMessagesResponse> {
  const owner = imClient;
  if (bootstrapPromise) await bootstrapPromise;
  assertCurrentSession(owner);
  if (!owner.getDatabase()) throw new Error('本地历史消息尚未加载');
  const res = await httpClient.searchMessages(params);
  assertCurrentSession(owner);
  const hits = (res.hits ?? []).filter(isVisibleSearchHit);
  const senderIds = hits
    .map((h) => h.message?.sender_id)
    .filter((id): id is string => Boolean(id && id !== '0'));
  if (senderIds.length > 0) {
    void ensureUserProfilesLoaded(senderIds);
  }
  return {
    hits,
    next_cursor: res.next_cursor ?? '',
  };
}

export function isVisibleSearchHit({ message }: SearchMessageHitDTO): boolean {
  return message.status !== MessageStatus.RECALLED && !imClient.isRecalled(message.conversation_id, message.seq) &&
    message.seq > (useConversationStore.getState().conversations[message.conversation_id]?.minVisibleSeq ?? 0);
}

export async function jumpToSearchHit(hit: SearchMessageHitDTO): Promise<void> {
  const convId = hit.message?.conversation_id;
  if (!convId) {
    return;
  }
  const convStore = useConversationStore.getState();
  const selfId = useAuthStore.getState().profile?.user_id ?? '';

  if (!convStore.conversations[convId]) {
    const groupId = parseGroupConversationId(convId);
    if (groupId) {
      const group = useSocialStore.getState().groupsById[groupId];
      if (group) {
        convStore.openGroupChat(group);
      } else {
        const fetched = await refreshGroupDetail(groupId);
        if (fetched) {
          convStore.openGroupChat(fetched);
        }
      }
    } else {
      const peerId = parseSingleConversationPeerId(convId, selfId);
      if (peerId && selfId) {
        await openDirectChatByUserId(peerId);
        useMessageStore.getState().setHighlightedMsgId(hit.message.msg_id || null);
        return;
      }
    }
  }

  await selectConversation(convId);
  if (hit.message.msg_id) {
    useMessageStore.getState().setHighlightedMsgId(hit.message.msg_id);
  }
}
