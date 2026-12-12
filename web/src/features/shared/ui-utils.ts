import type { ConnectionStatus } from '@/core/transport/ws-client';

export interface StatusVisualMeta {
  readonly label: string;
  readonly shortLabel: string;
  readonly dotClass: string;
  readonly badgeClass: string;
}

export const CONNECTION_STATUS_META: Record<ConnectionStatus, StatusVisualMeta> = {
  idle: {
    label: '待机就绪',
    shortLabel: '待机',
    dotClass: 'bg-slate-400',
    badgeClass:
      'border-slate-200 bg-slate-100 text-slate-600 dark:border-slate-700 dark:bg-slate-800/70 dark:text-slate-300',
  },
  connecting: {
    label: '正在连接',
    shortLabel: '连接中',
    dotClass: 'bg-amber-500 animate-pulse',
    badgeClass:
      'border-amber-200 bg-amber-50 text-amber-700 dark:border-amber-800/60 dark:bg-amber-950/50 dark:text-amber-300',
  },
  authenticating: {
    label: '鉴权握手中',
    shortLabel: '鉴权中',
    dotClass: 'bg-sky-500 animate-pulse',
    badgeClass:
      'border-sky-200 bg-sky-50 text-sky-700 dark:border-sky-800/60 dark:bg-sky-950/50 dark:text-sky-300',
  },
  connected: {
    label: '已连接',
    shortLabel: '在线',
    dotClass: 'bg-emerald-500',
    badgeClass:
      'border-emerald-200 bg-emerald-50 text-emerald-700 dark:border-emerald-800/60 dark:bg-emerald-950/50 dark:text-emerald-300',
  },
  reconnecting: {
    label: '断线重连中',
    shortLabel: '重连中',
    dotClass: 'bg-amber-500 animate-ping',
    badgeClass:
      'border-amber-200 bg-amber-50 text-amber-700 dark:border-amber-800/60 dark:bg-amber-950/50 dark:text-amber-300',
  },
  disconnected: {
    label: '已断开',
    shortLabel: '离线',
    dotClass: 'bg-slate-400',
    badgeClass:
      'border-slate-200 bg-slate-100 text-slate-600 dark:border-slate-700 dark:bg-slate-800/70 dark:text-slate-300',
  },
  kicked: {
    label: '异端登录踢下线',
    shortLabel: '已下线',
    dotClass: 'bg-rose-500',
    badgeClass:
      'border-rose-200 bg-rose-50 text-rose-700 dark:border-rose-800/60 dark:bg-rose-950/50 dark:text-rose-300',
  },
};

const AVATAR_GRADIENTS = [
  'from-indigo-500 to-blue-600',
  'from-violet-500 to-purple-600',
  'from-emerald-500 to-teal-600',
  'from-sky-500 to-cyan-600',
  'from-amber-500 to-orange-600',
  'from-rose-500 to-pink-600',
  'from-fuchsia-500 to-indigo-600',
] as const;

export function getAvatarGradient(seed: string): string {
  let hash = 0;
  for (let i = 0; i < seed.length; i += 1) {
    hash = (hash * 31 + seed.charCodeAt(i)) | 0;
  }
  return AVATAR_GRADIENTS[Math.abs(hash) % AVATAR_GRADIENTS.length];
}

export function getAvatarInitial(name: string): string {
  const trimmed = name.trim();
  if (!trimmed) {
    return '?';
  }
  const first = Array.from(trimmed)[0] ?? '?';
  return first.toUpperCase();
}

export function formatConversationTime(tsMs: number): string {
  if (!tsMs || tsMs <= 0) {
    return '';
  }
  const date = new Date(tsMs);
  const now = new Date();
  const sameDay =
    date.getFullYear() === now.getFullYear() &&
    date.getMonth() === now.getMonth() &&
    date.getDate() === now.getDate();

  if (sameDay) {
    return date.toLocaleTimeString('zh-CN', { hour: '2-digit', minute: '2-digit', hour12: false });
  }
  return `${date.getMonth() + 1}/${date.getDate()}`;
}

export function formatMessageTime(tsMs: number): string {
  if (!tsMs || tsMs <= 0) {
    return '';
  }
  const date = new Date(tsMs);
  return date.toLocaleTimeString('zh-CN', {
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hour12: false,
  });
}

export function formatLogTime(tsMs: number): string {
  const date = new Date(tsMs);
  const hh = String(date.getHours()).padStart(2, '0');
  const mm = String(date.getMinutes()).padStart(2, '0');
  const ss = String(date.getSeconds()).padStart(2, '0');
  const ms = String(date.getMilliseconds()).padStart(3, '0');
  return `${hh}:${mm}:${ss}.${ms}`;
}

/**
 * 将服务端返回的发送拦截原因转换为清晰的中文提示，同时保留关键语义。
 */
export function formatSendErrorReason(rawReason?: string): string {
  if (!rawReason) {
    return '发送失败，请点击重试';
  }
  const lower = rawReason.toLowerCase();
  if (lower.includes('blocked')) {
    return `对方已将您拉黑 (${rawReason})`;
  }
  if (lower.includes('mute_all') || lower.includes('all muted') || lower.includes('group muted')) {
    return `全员禁言中，暂时无法发言 (${rawReason})`;
  }
  if (lower.includes('muted') || lower.includes('mute')) {
    return `您已被禁言，暂时无法发言 (${rawReason})`;
  }
  if (lower.includes('not a member') || lower.includes('not member') || lower.includes('kicked')) {
    return `您已不在该群聊中 (${rawReason})`;
  }
  if (lower.includes('not friend') || lower.includes('not_friend')) {
    return `你们还不是好友，无法发送消息 (${rawReason})`;
  }
  return rawReason;
}

export function formatRemainingMute(mutedUntilMs: number, nowMs = Date.now()): string | null {
  if (!mutedUntilMs || mutedUntilMs <= nowMs) {
    return null;
  }
  const remainSec = Math.ceil((mutedUntilMs - nowMs) / 1000);
  if (remainSec < 60) {
    return `禁言剩余 ${remainSec} 秒`;
  }
  const remainMin = Math.ceil(remainSec / 60);
  if (remainMin < 60) {
    return `禁言剩余 ${remainMin} 分钟`;
  }
  const remainHours = Math.ceil(remainMin / 60);
  return `禁言剩余 ${remainHours} 小时`;
}

export function formatFileSize(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes <= 0) {
    return '0 B';
  }
  const units = ['B', 'KB', 'MB', 'GB'];
  let val = bytes;
  let idx = 0;
  while (val >= 1024 && idx < units.length - 1) {
    val /= 1024;
    idx += 1;
  }
  return idx === 0 ? `${Math.round(val)} B` : `${val.toFixed(val >= 10 ? 1 : 2)} ${units[idx]}`;
}
