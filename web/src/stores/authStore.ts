import { create } from 'zustand';
import type { RefreshResponse, UserProfileDTO } from '@/core/api/http-client';

const STORAGE_AUTH_KEY = 'im_ddd_tab_auth_v1';
const STORAGE_DEVICE_KEY = 'im_ddd_tab_device_id_v1';
const STORAGE_GATEWAY_KEY = 'im_ddd_tab_gateway_v1';

interface PersistedAuthSession {
  profile: UserProfileDTO;
  accessToken: string;
  refreshToken: string;
  accessExpiresAt: number;
}

function getSessionStorage(): Storage | null {
  try {
    if (typeof window !== 'undefined' && window.sessionStorage) {
      return window.sessionStorage;
    }
  } catch {
    // 忽略无痕/受限环境异常
  }
  return null;
}

function generateDeviceId(): string {
  if (typeof globalThis.crypto !== 'undefined' && typeof globalThis.crypto.randomUUID === 'function') {
    return `web-${globalThis.crypto.randomUUID().slice(0, 8)}`;
  }
  return `web-${Math.random().toString(36).slice(2, 10)}`;
}

function loadOrCreateDeviceId(): string {
  const storage = getSessionStorage();
  if (!storage) {
    return generateDeviceId();
  }
  const existing = storage.getItem(STORAGE_DEVICE_KEY);
  if (existing && existing.trim().length > 0) {
    return existing;
  }
  const created = generateDeviceId();
  storage.setItem(STORAGE_DEVICE_KEY, created);
  return created;
}

function loadSelectedGatewayId(): string | null {
  const storage = getSessionStorage();
  const saved = storage?.getItem(STORAGE_GATEWAY_KEY)?.trim();
  if (saved && saved !== 'auto') {
    return saved;
  }
  return null;
}

function loadPersistedSession(): PersistedAuthSession | null {
  const storage = getSessionStorage();
  if (!storage) {
    return null;
  }
  const raw = storage.getItem(STORAGE_AUTH_KEY);
  if (!raw) {
    return null;
  }
  try {
    const parsed = JSON.parse(raw) as Partial<PersistedAuthSession>;
    if (
      parsed &&
      parsed.profile &&
      typeof parsed.profile.user_id === 'string' &&
      typeof parsed.accessToken === 'string' &&
      parsed.accessToken.length > 0 &&
      typeof parsed.refreshToken === 'string'
    ) {
      return {
        profile: parsed.profile,
        accessToken: parsed.accessToken,
        refreshToken: parsed.refreshToken,
        accessExpiresAt: Number(parsed.accessExpiresAt ?? 0),
      };
    }
  } catch {
    storage.removeItem(STORAGE_AUTH_KEY);
  }
  return null;
}

function savePersistedSession(session: PersistedAuthSession | null): void {
  const storage = getSessionStorage();
  if (!storage) {
    return;
  }
  if (!session) {
    storage.removeItem(STORAGE_AUTH_KEY);
    return;
  }
  storage.setItem(STORAGE_AUTH_KEY, JSON.stringify(session));
}

export interface AuthState {
  profile: UserProfileDTO | null;
  accessToken: string | null;
  refreshToken: string | null;
  accessExpiresAt: number;
  deviceId: string;
  /** 手动覆盖的 Gateway ID；null 表示由服务端/客户端自动分配 */
  selectedGatewayId: string | null;
  isAuthenticated: boolean;
  authError: string | null;

  setSession: (session: {
    profile: UserProfileDTO;
    accessToken: string;
    refreshToken: string;
    accessExpiresAt: number;
  }) => void;
  updateProfile: (profile: UserProfileDTO) => void;
  updateTokens: (tokens: RefreshResponse) => void;
  setSelectedGatewayId: (gatewayId: string | null) => void;
  setAuthError: (error: string | null) => void;
  clearSession: () => void;
}

const initialSession = loadPersistedSession();

export const useAuthStore = create<AuthState>((set, get) => ({
  profile: initialSession?.profile ?? null,
  accessToken: initialSession?.accessToken ?? null,
  refreshToken: initialSession?.refreshToken ?? null,
  accessExpiresAt: initialSession?.accessExpiresAt ?? 0,
  deviceId: loadOrCreateDeviceId(),
  selectedGatewayId: loadSelectedGatewayId(),
  isAuthenticated: Boolean(initialSession),
  authError: null,

  setSession: ({ profile, accessToken, refreshToken, accessExpiresAt }) => {
    savePersistedSession({ profile, accessToken, refreshToken, accessExpiresAt });
    set({
      profile,
      accessToken,
      refreshToken,
      accessExpiresAt,
      isAuthenticated: true,
      authError: null,
    });
  },

  updateProfile: (profile) => {
    const state = get();
    if (state.accessToken && state.refreshToken) {
      savePersistedSession({
        profile,
        accessToken: state.accessToken,
        refreshToken: state.refreshToken,
        accessExpiresAt: state.accessExpiresAt,
      });
    }
    set({ profile });
  },

  updateTokens: (tokens) => {
    const state = get();
    if (state.profile) {
      savePersistedSession({
        profile: state.profile,
        accessToken: tokens.access_token,
        refreshToken: tokens.refresh_token,
        accessExpiresAt: tokens.access_expires_at,
      });
    }
    set({
      accessToken: tokens.access_token,
      refreshToken: tokens.refresh_token,
      accessExpiresAt: tokens.access_expires_at,
    });
  },

  setSelectedGatewayId: (gatewayId) => {
    const storage = getSessionStorage();
    const normalized = gatewayId?.trim() || null;
    if (!normalized || normalized === 'auto') {
      storage?.removeItem(STORAGE_GATEWAY_KEY);
      set({ selectedGatewayId: null });
      return;
    }
    storage?.setItem(STORAGE_GATEWAY_KEY, normalized);
    set({ selectedGatewayId: normalized });
  },

  setAuthError: (authError) => set({ authError }),

  clearSession: () => {
    savePersistedSession(null);
    set({
      profile: null,
      accessToken: null,
      refreshToken: null,
      accessExpiresAt: 0,
      isAuthenticated: false,
      authError: null,
    });
  },
}));
