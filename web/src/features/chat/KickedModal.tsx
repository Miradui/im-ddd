import { LogOut, RefreshCw, ShieldAlert } from 'lucide-react';
import { getIMClient, logoutCurrentSession } from '@/core/runtime';
import { formatMessageTime } from '@/features/shared/ui-utils';
import { useConnectionStore } from '@/stores/connectionStore';

export function KickedModal() {
  const kickedInfo = useConnectionStore((s) => s.kickedInfo);
  const clearKicked = useConnectionStore((s) => s.clearKicked);

  if (!kickedInfo) {
    return null;
  }

  const handleReconnect = () => {
    clearKicked();
    getIMClient().connect();
  };

  const handleLogout = () => {
    void logoutCurrentSession();
  };

  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-slate-950/60 p-4 backdrop-blur-xs">
      <div className="w-full max-w-sm rounded-3xl border border-rose-200/80 bg-white p-6 shadow-2xl dark:border-rose-900/70 dark:bg-slate-900">
        <div className="flex h-12 w-12 items-center justify-center rounded-2xl bg-rose-500/10 text-rose-600 dark:bg-rose-500/20 dark:text-rose-400">
          <ShieldAlert className="h-6 w-6" />
        </div>
        <h3 className="mt-4 text-base font-bold text-slate-900 dark:text-slate-100">
          账号在其他设备登录
        </h3>
        <p className="mt-2 text-xs leading-relaxed text-slate-600 dark:text-slate-400">
          当前长连接已被服务端强制下线（收到 <code className="font-mono">KICK_NOTIFY</code>）。
        </p>

        <div className="mt-3 space-y-1 rounded-xl bg-slate-50 p-3 font-mono text-[11px] text-slate-600 dark:bg-slate-950 dark:text-slate-300">
          <div>原因：{kickedInfo.reason || '同端互踢'}</div>
          <div>触发设备：{kickedInfo.byDevice}</div>
          <div>时间：{formatMessageTime(kickedInfo.kickedAtMs)}</div>
        </div>

        <div className="mt-5 flex items-center gap-2.5">
          <button
            type="button"
            onClick={handleReconnect}
            className="inline-flex flex-1 items-center justify-center gap-1.5 rounded-xl bg-indigo-600 px-3.5 py-2 text-xs font-semibold text-white transition hover:bg-indigo-500"
          >
            <RefreshCw className="h-3.5 w-3.5" />
            重新连接
          </button>
          <button
            type="button"
            onClick={handleLogout}
            className="inline-flex flex-1 items-center justify-center gap-1.5 rounded-xl border border-slate-200 bg-white px-3.5 py-2 text-xs font-semibold text-slate-700 transition hover:bg-slate-50 dark:border-slate-700 dark:bg-slate-800 dark:text-slate-200 dark:hover:bg-slate-700"
          >
            <LogOut className="h-3.5 w-3.5" />
            返回登录
          </button>
        </div>
      </div>
    </div>
  );
}
