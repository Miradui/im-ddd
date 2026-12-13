import { trimAuthField } from '@/core/api/auth-input';
import { useEffect, useState, type FormEvent } from 'react';
import {
  AlertCircle,
  ArrowRight,
  ChevronDown,
  Cpu,
  Loader2,
  Lock,
  Moon,
  Radio,
  Server,
  Sparkles,
  Sun,
  User,
  UserPlus,
} from 'lucide-react';
import { ApiError } from '@/core/api/http-client';
import { DEFAULT_GATEWAY_ENDPOINTS } from '@/core/im-client';
import { fetchAvailableGateways, loginWithPassword, registerAndLogin } from '@/core/runtime';
import type { GatewayEndpoint } from '@/core/transport/ws-client';
import { useAuthStore } from '@/stores/authStore';
import { validateLoginForm, validateRegisterForm } from './validation';

type AuthTab = 'login' | 'register';

interface AuthPageProps {
  darkMode: boolean;
  onToggleDarkMode: () => void;
}

export function AuthPage({ darkMode, onToggleDarkMode }: AuthPageProps) {
  const deviceId = useAuthStore((s) => s.deviceId);
  const selectedGatewayId = useAuthStore((s) => s.selectedGatewayId);
  const setSelectedGatewayId = useAuthStore((s) => s.setSelectedGatewayId);
  const storeError = useAuthStore((s) => s.authError);
  const setAuthError = useAuthStore((s) => s.setAuthError);

  const [tab, setTab] = useState<AuthTab>('login');
  const [username, setUsername] = useState('');
  const [nickname, setNickname] = useState('');
  const [password, setPassword] = useState('');
  const [submitting, setSubmitting] = useState(false);
  const [localError, setLocalError] = useState<string | null>(null);
  const [showAdvanced, setShowAdvanced] = useState(false);
  const [availableGateways, setAvailableGateways] = useState<readonly GatewayEndpoint[]>(
    DEFAULT_GATEWAY_ENDPOINTS,
  );

  useEffect(() => {
    if (!showAdvanced) {
      return;
    }
    let cancelled = false;
    void fetchAvailableGateways().then((gateways) => {
      if (!cancelled) {
        setAvailableGateways(gateways);
      }
    });
    return () => {
      cancelled = true;
    };
  }, [showAdvanced]);

  const errorMessage = localError ?? storeError;

  const handleSwitchTab = (next: AuthTab) => {
    setTab(next);
    setLocalError(null);
    setAuthError(null);
  };

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    setLocalError(null);
    setAuthError(null);

    const trimmedUser = trimAuthField(username);
    const trimmedNickname = trimAuthField(nickname);
    const validationError =
      tab === 'login'
        ? validateLoginForm({ username, password })
        : validateRegisterForm({ username, password, nickname });
    if (validationError) {
      setLocalError(validationError);
      return;
    }

    setSubmitting(true);
    try {
      if (tab === 'login') {
        await loginWithPassword(trimmedUser, password, selectedGatewayId);
      } else {
        await registerAndLogin(
          {
            username: trimmedUser,
            password,
            nickname: trimmedNickname || trimmedUser,
          },
          selectedGatewayId,
        );
      }
    } catch (err) {
      if (err instanceof ApiError) {
        setLocalError(err.message);
      } else if (err instanceof Error) {
        setLocalError(err.message);
      } else {
        setLocalError(tab === 'login' ? '登录失败，请检查服务是否启动' : '注册失败，请稍后重试');
      }
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div className="relative flex min-h-screen flex-col items-center justify-center overflow-hidden bg-slate-50 px-4 py-10 text-slate-900 transition-colors dark:bg-slate-950 dark:text-slate-100">
      {/* 柔和背景光斑 */}
      <div className="pointer-events-none absolute inset-0 overflow-hidden">
        <div className="absolute -top-40 left-1/2 h-96 w-[38rem] -translate-x-1/2 rounded-full bg-indigo-500/15 blur-3xl dark:bg-indigo-500/20" />
        <div className="absolute -bottom-40 right-1/4 h-80 w-80 rounded-full bg-sky-400/15 blur-3xl dark:bg-cyan-500/15" />
      </div>

      {/* 右上角主题切换 */}
      <button
        type="button"
        onClick={onToggleDarkMode}
        className="fixed right-5 top-5 z-20 inline-flex h-10 w-10 items-center justify-center rounded-xl border border-slate-200/90 bg-white/85 text-slate-600 shadow-xs backdrop-blur-md transition hover:bg-slate-100 dark:border-slate-800 dark:bg-slate-900/80 dark:text-slate-300 dark:hover:bg-slate-800"
        title={darkMode ? '切换浅色主题' : '切换深色主题'}
        aria-label="切换主题"
      >
        {darkMode ? <Sun className="h-4 w-4" /> : <Moon className="h-4 w-4" />}
      </button>

      {/* 主卡片 */}
      <div className="relative z-10 w-full max-w-md">
        {/* 品牌头部 */}
        <div className="mb-6 flex flex-col items-center text-center">
          <div className="flex h-12 w-12 items-center justify-center rounded-2xl bg-gradient-to-br from-indigo-600 to-blue-600 text-white shadow-lg shadow-indigo-500/25">
            <Radio className="h-6 w-6" />
          </div>
          <h1 className="mt-4 text-2xl font-bold tracking-tight">im-ddd</h1>
          <p className="mt-1 text-sm text-slate-500 dark:text-slate-400">
            分布式 DDD 实时通讯系统 · Web 客户端
          </p>
        </div>

        <div className="rounded-3xl border border-slate-200/90 bg-white/95 p-6 shadow-xl shadow-slate-900/5 backdrop-blur-xl dark:border-slate-800/90 dark:bg-slate-900/90 dark:shadow-black/30 sm:p-7">
          {/* 双 Tab 切换 */}
          <div className="grid grid-cols-2 rounded-2xl bg-slate-100 p-1 dark:bg-slate-950/80">
            <button
              type="button"
              onClick={() => handleSwitchTab('login')}
              className={`rounded-xl py-2 text-sm font-semibold transition ${
                tab === 'login'
                  ? 'bg-white text-indigo-600 shadow-xs dark:bg-slate-800 dark:text-indigo-300'
                  : 'text-slate-500 hover:text-slate-800 dark:text-slate-400 dark:hover:text-slate-200'
              }`}
            >
              账号登录
            </button>
            <button
              type="button"
              onClick={() => handleSwitchTab('register')}
              className={`rounded-xl py-2 text-sm font-semibold transition ${
                tab === 'register'
                  ? 'bg-white text-indigo-600 shadow-xs dark:bg-slate-800 dark:text-indigo-300'
                  : 'text-slate-500 hover:text-slate-800 dark:text-slate-400 dark:hover:text-slate-200'
              }`}
            >
              新用户注册
            </button>
          </div>

          {/* 错误提示 */}
          {errorMessage && (
            <div role="alert" className="mt-4 flex items-start gap-2.5 rounded-xl border border-rose-200 bg-rose-50 px-3.5 py-2.5 text-xs text-rose-700 dark:border-rose-900/70 dark:bg-rose-950/50 dark:text-rose-300">
              <AlertCircle className="mt-0.5 h-4 w-4 shrink-0" />
              <span className="leading-relaxed">{errorMessage}</span>
            </div>
          )}

          {/* 表单 */}
          <form method="post" onInput={() => setLocalError(null)} onSubmit={handleSubmit} className="mt-5 space-y-4">
            <div>
              <label
                htmlFor="auth-username"
                className="mb-1.5 block text-xs font-medium text-slate-600 dark:text-slate-300"
              >
                用户名
              </label>
              <div className="relative">
                <User className="pointer-events-none absolute left-3.5 top-1/2 h-4 w-4 -translate-y-1/2 text-slate-400" />
                <input
                  id="auth-username"
                  name="username"
                  required
                  spellCheck={false}
                  autoCorrect="off"
                  autoCapitalize="none"
                  type="text"
                  autoComplete="username"
                  value={username}
                  onChange={(e) => setUsername(e.target.value)}
                  placeholder={
                    tab === 'register'
                      ? '3–32 位字母、数字或下划线（如 alice）'
                      : '例如 alice 或 bob'
                  }
                  className="w-full rounded-xl border border-slate-200 bg-slate-50/70 py-2.5 pl-10 pr-3.5 text-sm outline-none transition placeholder:text-slate-400 focus:border-indigo-500 focus:bg-white focus:ring-2 focus:ring-indigo-500/20 dark:border-slate-800 dark:bg-slate-950/60 dark:focus:border-indigo-400 dark:focus:bg-slate-950"
                />
              </div>
            </div>

            {tab === 'register' && (
              <div>
                <label
                  htmlFor="auth-nickname"
                  className="mb-1.5 block text-xs font-medium text-slate-600 dark:text-slate-300"
                >
                  显示昵称
                </label>
                <div className="relative">
                  <Sparkles className="pointer-events-none absolute left-3.5 top-1/2 h-4 w-4 -translate-y-1/2 text-slate-400" />
                  <input
                    id="auth-nickname"
                    name="nickname"
                    autoComplete="nickname"
                    type="text"
                    value={nickname}
                    onChange={(e) => setNickname(e.target.value)}
                    placeholder="选填，默认使用用户名（最多 128 字）"
                    className="w-full rounded-xl border border-slate-200 bg-slate-50/70 py-2.5 pl-10 pr-3.5 text-sm outline-none transition placeholder:text-slate-400 focus:border-indigo-500 focus:bg-white focus:ring-2 focus:ring-indigo-500/20 dark:border-slate-800 dark:bg-slate-950/60 dark:focus:border-indigo-400 dark:focus:bg-slate-950"
                  />
                </div>
              </div>
            )}

            <div>
              <label
                htmlFor="auth-password"
                className="mb-1.5 block text-xs font-medium text-slate-600 dark:text-slate-300"
              >
                密码{tab === 'register' && '（6–72 字节）'}
              </label>
              <div className="relative">
                <Lock className="pointer-events-none absolute left-3.5 top-1/2 h-4 w-4 -translate-y-1/2 text-slate-400" />
                <input
                  id="auth-password"
                  name="password"
                  required
                  type="password"
                  autoComplete={tab === 'login' ? 'current-password' : 'new-password'}
                  value={password}
                  onChange={(e) => setPassword(e.target.value)}
                  placeholder="请输入密码"
                  className="w-full rounded-xl border border-slate-200 bg-slate-50/70 py-2.5 pl-10 pr-3.5 text-sm outline-none transition placeholder:text-slate-400 focus:border-indigo-500 focus:bg-white focus:ring-2 focus:ring-indigo-500/20 dark:border-slate-800 dark:bg-slate-950/60 dark:focus:border-indigo-400 dark:focus:bg-slate-950"
                />
              </div>
            </div>

            <button
              type="submit"
              disabled={submitting}
              className="mt-2 inline-flex w-full items-center justify-center gap-2 rounded-xl bg-gradient-to-r from-indigo-600 to-blue-600 px-4 py-2.5 text-sm font-semibold text-white shadow-md shadow-indigo-500/25 transition hover:from-indigo-500 hover:to-blue-500 disabled:cursor-not-allowed disabled:opacity-60"
            >
              {submitting ? (
                <>
                  <Loader2 className="h-4 w-4 animate-spin" />
                  {tab === 'login' ? '正在登录并接入网关...' : '正在注册并登录...'}
                </>
              ) : (
                <>
                  {tab === 'login' ? (
                    <>
                      登录并进入工作台 <ArrowRight className="h-4 w-4" />
                    </>
                  ) : (
                    <>
                      <UserPlus className="h-4 w-4" /> 注册并立即登录
                    </>
                  )}
                </>
              )}
            </button>
          </form>

          {/* 底部：高级连接选项（默认折叠，正常情况自动分配 Gateway） */}
          <div className="mt-6 border-t border-slate-200/80 pt-4 dark:border-slate-800">
            <button
              type="button"
              aria-expanded={showAdvanced}
              onClick={() => setShowAdvanced((prev) => !prev)}
              className="flex w-full items-center justify-between rounded-xl px-2 py-1.5 text-xs text-slate-500 transition hover:bg-slate-100/80 hover:text-slate-700 dark:text-slate-400 dark:hover:bg-slate-800/60 dark:hover:text-slate-200"
            >
              <span className="flex items-center gap-1.5 font-medium">
                <Server className="h-3.5 w-3.5 text-indigo-500" />
                {selectedGatewayId ? (
                  <>
                    调试节点覆盖：<span className="font-mono text-indigo-600 dark:text-indigo-400">{selectedGatewayId}</span>
                  </>
                ) : (
                  'Gateway 自动分配（负载均衡）'
                )}
              </span>
              <span className="inline-flex items-center gap-1 text-[11px] text-slate-400">
                调试选项
                <ChevronDown
                  className={`h-3.5 w-3.5 transition-transform ${showAdvanced ? 'rotate-180' : ''}`}
                />
              </span>
            </button>

            {showAdvanced && (
              <div className="mt-3 space-y-3 rounded-2xl border border-slate-200/80 bg-slate-50/70 p-3.5 dark:border-slate-800/80 dark:bg-slate-950/50">
                <div className="flex items-center justify-between">
                  <span className="text-[11px] font-medium text-slate-600 dark:text-slate-300">
                    接入节点策略
                  </span>
                  <span className="font-mono text-[10px] text-slate-400">WS Binary Protobuf</span>
                </div>

                <div className="grid grid-cols-3 gap-2">
                  <button
                    type="button"
                    onClick={() => setSelectedGatewayId(null)}
                    className={`flex flex-col rounded-xl border px-2.5 py-2 text-left transition ${
                      selectedGatewayId === null
                        ? 'border-indigo-500 bg-indigo-50/80 text-indigo-700 ring-1 ring-indigo-500/20 dark:border-indigo-400/80 dark:bg-indigo-950/60 dark:text-indigo-200'
                        : 'border-slate-200 bg-white/80 text-slate-600 hover:bg-slate-100 dark:border-slate-800 dark:bg-slate-900/60 dark:text-slate-400 dark:hover:bg-slate-800/70'
                    }`}
                  >
                    <div className="flex items-center justify-between">
                      <span className="text-xs font-bold">自动</span>
                      <span
                        className={`h-2 w-2 rounded-full ${
                          selectedGatewayId === null
                            ? 'bg-indigo-500 dark:bg-indigo-400'
                            : 'bg-slate-300 dark:bg-slate-700'
                        }`}
                      />
                    </div>
                    <span className="mt-0.5 text-[10px] opacity-75">服务端分配</span>
                  </button>

                  {availableGateways.map((gw) => {
                    const active = selectedGatewayId === gw.id;
                    return (
                      <button
                        key={gw.id}
                        type="button"
                        onClick={() => setSelectedGatewayId(gw.id)}
                        className={`flex flex-col rounded-xl border px-2.5 py-2 text-left transition ${
                          active
                            ? 'border-indigo-500 bg-indigo-50/80 text-indigo-700 ring-1 ring-indigo-500/20 dark:border-indigo-400/80 dark:bg-indigo-950/60 dark:text-indigo-200'
                            : 'border-slate-200 bg-white/80 text-slate-600 hover:bg-slate-100 dark:border-slate-800 dark:bg-slate-900/60 dark:text-slate-400 dark:hover:bg-slate-800/70'
                        }`}
                      >
                        <div className="flex items-center justify-between">
                          <span className="font-mono text-xs font-bold">{gw.id}</span>
                          <span
                            className={`h-2 w-2 rounded-full ${
                              active
                                ? 'bg-indigo-500 dark:bg-indigo-400'
                                : 'bg-slate-300 dark:bg-slate-700'
                            }`}
                          />
                        </div>
                        <span className="mt-0.5 truncate font-mono text-[10px] opacity-75">
                          {gw.url}
                        </span>
                      </button>
                    );
                  })}
                </div>

                {/* Tab 级 device_id 展示 */}
                <div className="rounded-xl border border-slate-200/80 bg-white/80 px-3 py-2 dark:border-slate-800/80 dark:bg-slate-900/70">
                  <div className="flex items-center justify-between gap-2 text-xs">
                    <span className="flex items-center gap-1.5 text-slate-500 dark:text-slate-400">
                      <Cpu className="h-3.5 w-3.5 text-emerald-500" />
                      本标签页 device_id
                    </span>
                    <code className="rounded-md bg-slate-100 px-2 py-0.5 font-mono text-[11px] font-semibold text-slate-700 dark:bg-slate-950 dark:text-emerald-300">
                      {deviceId}
                    </code>
                  </div>
                  <p className="mt-1 text-[11px] leading-relaxed text-slate-500 dark:text-slate-400">
                    基于 <code className="font-mono">sessionStorage</code> 隔离：多开标签页可自动分散到不同 Gateway，或在登录后通过右上角 DevTools 手动切换节点。
                  </p>
                </div>
              </div>
            )}
          </div>
        </div>
      </div>
    </div>
  );
}
