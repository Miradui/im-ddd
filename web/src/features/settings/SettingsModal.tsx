import { useEffect, useState } from 'react';
import {
  Bell,
  Database,
  Globe,
  Keyboard,
  Loader2,
  Monitor,
  Moon,
  RefreshCw,
  Sun,
  Terminal,
  Trash2,
  X,
} from 'lucide-react';
import {
  getLocalCacheStats,
  pruneInactiveLocalCache,
  resetAndResyncLocalCache,
  type LocalCacheStats,
} from '@/core/runtime';
import { useI18n } from '@/features/shared/i18n';
import { formatFileSize } from '@/features/shared/ui-utils';
import { useExperienceStore, type ThemePreference } from '@/stores/experienceStore';

interface SettingsModalProps {
  open: boolean;
  devToolsOpen: boolean;
  onToggleDevTools: () => void;
  onClose: () => void;
}

export function SettingsModal({
  open,
  devToolsOpen,
  onToggleDevTools,
  onClose,
}: SettingsModalProps) {
  const { locale, setLocale, t } = useI18n();
  const theme = useExperienceStore((s) => s.theme);
  const setTheme = useExperienceStore((s) => s.setTheme);
  const desktopNotifications = useExperienceStore((s) => s.desktopNotifications);
  const setDesktopNotifications = useExperienceStore((s) => s.setDesktopNotifications);

  const [cacheStats, setCacheStats] = useState<LocalCacheStats | null>(null);
  const [busyAction, setBusyAction] = useState<'prune' | 'resync' | null>(null);
  const [feedback, setFeedback] = useState<string | null>(null);
  const [notifStatus, setNotifStatus] = useState<string>(() =>
    typeof window !== 'undefined' && 'Notification' in window
      ? window.Notification.permission
      : 'unsupported',
  );

  const refreshStats = async () => {
    const stats = await getLocalCacheStats();
    setCacheStats(stats);
  };

  useEffect(() => {
    if (open) {
      setFeedback(null);
      void refreshStats();
    }
  }, [open]);

  if (!open) return null;

  const handleToggleNotification = async () => {
    if (typeof window === 'undefined' || !('Notification' in window)) {
      setFeedback('当前浏览器不支持桌面 Notification API');
      return;
    }
    if (desktopNotifications) {
      setDesktopNotifications(false);
      setFeedback('已关闭桌面消息通知');
      return;
    }
    if (window.Notification.permission === 'granted') {
      setDesktopNotifications(true);
      setNotifStatus('granted');
      setFeedback('已开启桌面消息通知');
      return;
    }
    const perm = await window.Notification.requestPermission();
    setNotifStatus(perm);
    if (perm === 'granted') {
      setDesktopNotifications(true);
      setFeedback('已授权并开启桌面消息通知');
    } else {
      setDesktopNotifications(false);
      setFeedback('桌面通知权限被拒绝，请在浏览器地址栏设置中允许');
    }
  };

  const handlePruneCache = async () => {
    setBusyAction('prune');
    setFeedback(null);
    try {
      const deleted = await pruneInactiveLocalCache();
      await refreshStats();
      setFeedback(`已清理非当前会话本地消息缓存 ${deleted} 条（服务端历史不受影响）`);
    } finally {
      setBusyAction(null);
    }
  };

  const handleResetResync = async () => {
    setBusyAction('resync');
    setFeedback(null);
    try {
      await resetAndResyncLocalCache();
      await refreshStats();
      setFeedback('已重建本地消息缓存并从服务端完成增量同步');
    } finally {
      setBusyAction(null);
    }
  };

  const themeOptions: Array<{ key: ThemePreference; label: string; icon: typeof Sun }> = [
    { key: 'light', label: t('themeLight'), icon: Sun },
    { key: 'dark', label: t('themeDark'), icon: Moon },
    { key: 'system', label: t('themeSystem'), icon: Monitor },
  ];

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-slate-950/55 p-4 backdrop-blur-xs"
      role="dialog"
      aria-modal="true"
      aria-label={t('shortcutsTitle')}
      onClick={onClose}
    >
      <div
        className="flex max-h-[88vh] w-full max-w-lg flex-col overflow-hidden rounded-2xl border border-slate-200 bg-white shadow-2xl dark:border-slate-800 dark:bg-slate-900"
        onClick={(e) => e.stopPropagation()}
      >
        <div className="flex items-center justify-between border-b border-slate-200 px-5 py-3.5 dark:border-slate-800">
          <h3 className="text-sm font-bold">{t('shortcutsTitle')}</h3>
          <button
            type="button"
            onClick={onClose}
            className="rounded-lg p-1.5 text-slate-400 hover:bg-slate-100 dark:hover:bg-slate-800"
          >
            <X className="h-4 w-4" />
          </button>
        </div>

        <div className="flex-1 space-y-4 overflow-y-auto p-5 text-xs">
          {/* 主题与多语言 */}
          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
            <div className="rounded-xl border border-slate-200/80 p-3 dark:border-slate-800">
              <p className="mb-2 font-semibold text-slate-700 dark:text-slate-200">外观主题</p>
              <div className="grid grid-cols-3 gap-1">
                {themeOptions.map(({ key, label, icon: Icon }) => (
                  <button
                    key={key}
                    type="button"
                    onClick={() => setTheme(key)}
                    className={`inline-flex items-center justify-center gap-1 rounded-lg px-2 py-1.5 font-medium transition ${
                      theme === key
                        ? 'bg-indigo-600 text-white'
                        : 'bg-slate-100 text-slate-600 hover:bg-slate-200 dark:bg-slate-800 dark:text-slate-300'
                    }`}
                  >
                    <Icon className="h-3.5 w-3.5" />
                    <span>{label}</span>
                  </button>
                ))}
              </div>
            </div>

            <div className="rounded-xl border border-slate-200/80 p-3 dark:border-slate-800">
              <p className="mb-2 flex items-center gap-1.5 font-semibold text-slate-700 dark:text-slate-200">
                <Globe className="h-3.5 w-3.5 text-indigo-500" />
                界面语言 / Language
              </p>
              <div className="grid grid-cols-2 gap-1.5">
                <button
                  type="button"
                  onClick={() => setLocale('zh-CN')}
                  className={`rounded-lg px-2.5 py-1.5 font-medium transition ${
                    locale === 'zh-CN'
                      ? 'bg-indigo-600 text-white'
                      : 'bg-slate-100 text-slate-600 dark:bg-slate-800 dark:text-slate-300'
                  }`}
                >
                  简体中文
                </button>
                <button
                  type="button"
                  onClick={() => setLocale('en-US')}
                  className={`rounded-lg px-2.5 py-1.5 font-medium transition ${
                    locale === 'en-US'
                      ? 'bg-indigo-600 text-white'
                      : 'bg-slate-100 text-slate-600 dark:bg-slate-800 dark:text-slate-300'
                  }`}
                >
                  English
                </button>
              </div>
            </div>
          </div>

          {/* 桌面通知与普通/调试模式切换 */}
          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
            <div className="flex items-center justify-between rounded-xl border border-slate-200/80 p-3 dark:border-slate-800">
              <div>
                <p className="flex items-center gap-1.5 font-semibold text-slate-700 dark:text-slate-200">
                  <Bell className="h-3.5 w-3.5 text-indigo-500" />
                  {t('notificationsTitle')}
                </p>
                <p className="mt-0.5 text-[11px] text-slate-400">权限状态：{notifStatus}</p>
              </div>
              <button
                type="button"
                onClick={() => void handleToggleNotification()}
                className={`rounded-lg px-3 py-1.5 font-semibold transition ${
                  desktopNotifications
                    ? 'bg-emerald-600 text-white'
                    : 'bg-slate-100 text-slate-600 hover:bg-slate-200 dark:bg-slate-800 dark:text-slate-300'
                }`}
              >
                {desktopNotifications ? '已开启' : '开启'}
              </button>
            </div>

            <div className="flex items-center justify-between rounded-xl border border-slate-200/80 p-3 dark:border-slate-800">
              <div>
                <p className="flex items-center gap-1.5 font-semibold text-slate-700 dark:text-slate-200">
                  <Terminal className="h-3.5 w-3.5 text-indigo-500" />
                  工作区视图
                </p>
                <p className="mt-0.5 text-[11px] text-slate-400">
                  {devToolsOpen ? t('debugMode') : t('normalMode')}
                </p>
              </div>
              <button
                type="button"
                onClick={onToggleDevTools}
                className={`rounded-lg px-3 py-1.5 font-semibold transition ${
                  devToolsOpen
                    ? 'bg-indigo-600 text-white'
                    : 'bg-slate-100 text-slate-600 hover:bg-slate-200 dark:bg-slate-800 dark:text-slate-300'
                }`}
              >
                {devToolsOpen ? '切回普通' : '打开调试'}
              </button>
            </div>
          </div>

          {/* IndexedDB 缓存管理 */}
          <div className="rounded-xl border border-slate-200/80 p-3.5 dark:border-slate-800">
            <div className="mb-2 flex items-center justify-between">
              <p className="flex items-center gap-1.5 font-semibold text-slate-700 dark:text-slate-200">
                <Database className="h-3.5 w-3.5 text-indigo-500" />
                {t('cacheTitle')}
              </p>
              <span className="font-mono text-[11px] text-slate-500">
                ≈ {formatFileSize(cacheStats?.approxBytes ?? 0)}
              </span>
            </div>
            <div className="mb-3 grid grid-cols-4 gap-2 text-center">
              <div className="rounded-lg bg-slate-50 p-2 dark:bg-slate-950/60">
                <p className="font-mono text-sm font-bold">{cacheStats?.conversations ?? 0}</p>
                <p className="text-[10px] text-slate-400">会话</p>
              </div>
              <div className="rounded-lg bg-slate-50 p-2 dark:bg-slate-950/60">
                <p className="font-mono text-sm font-bold">{cacheStats?.messages ?? 0}</p>
                <p className="text-[10px] text-slate-400">消息</p>
              </div>
              <div className="rounded-lg bg-slate-50 p-2 dark:bg-slate-950/60">
                <p className="font-mono text-sm font-bold">{cacheStats?.pendingOutbox ?? 0}</p>
                <p className="text-[10px] text-slate-400">待发队列</p>
              </div>
              <div className="rounded-lg bg-slate-50 p-2 dark:bg-slate-950/60">
                <p className="font-mono text-sm font-bold">{cacheStats?.recalls ?? 0}</p>
                <p className="text-[10px] text-slate-400">撤回标记</p>
              </div>
            </div>
            <div className="flex flex-wrap items-center gap-2">
              <button
                type="button"
                disabled={busyAction !== null}
                onClick={() => void handlePruneCache()}
                className="inline-flex items-center gap-1.5 rounded-lg border border-slate-200 bg-white px-3 py-1.5 font-medium text-slate-700 hover:bg-slate-50 disabled:opacity-50 dark:border-slate-700 dark:bg-slate-800 dark:text-slate-200"
              >
                {busyAction === 'prune' ? (
                  <Loader2 className="h-3.5 w-3.5 animate-spin" />
                ) : (
                  <Trash2 className="h-3.5 w-3.5" />
                )}
                清理非当前会话缓存
              </button>
              <button
                type="button"
                disabled={busyAction !== null}
                onClick={() => void handleResetResync()}
                className="inline-flex items-center gap-1.5 rounded-lg border border-amber-300 bg-amber-50 px-3 py-1.5 font-medium text-amber-800 hover:bg-amber-100 disabled:opacity-50 dark:border-amber-800 dark:bg-amber-950/50 dark:text-amber-300"
              >
                {busyAction === 'resync' ? (
                  <Loader2 className="h-3.5 w-3.5 animate-spin" />
                ) : (
                  <RefreshCw className="h-3.5 w-3.5" />
                )}
                重置缓存并重新同步
              </button>
            </div>
          </div>

          {/* 快捷键速查 */}
          <div className="rounded-xl border border-slate-200/80 p-3.5 dark:border-slate-800">
            <p className="mb-2 flex items-center gap-1.5 font-semibold text-slate-700 dark:text-slate-200">
              <Keyboard className="h-3.5 w-3.5 text-indigo-500" />
              全局快捷键
            </p>
            <div className="grid grid-cols-1 gap-1.5 text-[11px] sm:grid-cols-2">
              {[
                ['⌘K / Ctrl+K', '打开全局历史搜索'],
                ['⌘/ / Ctrl+/', '打开偏好设置与快捷键'],
                ['⌘⇧D / Ctrl+Shift+D', '展开/收起 DevTools 调试抽屉'],
                ['Alt+↑ / Alt+↓', '切换上/下一个会话'],
                ['Enter / Shift+Enter', '发送消息 / 换行'],
                ['Esc', '取消引用、多选或关闭弹窗'],
              ].map(([k, desc]) => (
                <div
                  key={k}
                  className="flex items-center justify-between rounded-lg bg-slate-50 px-2.5 py-1.5 dark:bg-slate-950/60"
                >
                  <span className="text-slate-500 dark:text-slate-400">{desc}</span>
                  <kbd className="rounded bg-white px-1.5 py-0.5 font-mono text-[10px] font-semibold text-slate-700 ring-1 ring-slate-200 dark:bg-slate-800 dark:text-slate-200 dark:ring-slate-700">
                    {k}
                  </kbd>
                </div>
              ))}
            </div>
          </div>

          {feedback && (
            <div className="rounded-xl border border-indigo-200 bg-indigo-50 px-3 py-2 text-xs text-indigo-700 dark:border-indigo-900/60 dark:bg-indigo-950/40 dark:text-indigo-300">
              {feedback}
            </div>
          )}
        </div>
      </div>
    </div>
  );
}
