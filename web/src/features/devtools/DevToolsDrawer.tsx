import { useState } from 'react';
import {
  Activity,
  ArrowLeftRight,
  Cpu,
  Flame,
  Radio,
  RefreshCw,
  Server,
  Terminal,
  Trash2,
  Unplug,
  X,
} from 'lucide-react';
import { getIMClient } from '@/core/runtime';
import { CONNECTION_STATUS_META, formatLogTime } from '@/features/shared/ui-utils';
import { useAuthStore } from '@/stores/authStore';
import { useConnectionStore } from '@/stores/connectionStore';
import { useConversationStore } from '@/stores/conversationStore';
import { useSocialStore } from '@/stores/socialStore';

interface DevToolsDrawerProps {
  open: boolean;
  onClose: () => void;
}

export function DevToolsDrawer({ open, onClose }: DevToolsDrawerProps) {
  const deviceId = useAuthStore((s) => s.deviceId);
  const userId = useAuthStore((s) => s.profile?.user_id ?? '--');

  const gatewayId = useConnectionStore((s) => s.gatewayId);
  const serverGatewayId = useConnectionStore((s) => s.serverGatewayId);
  const availableGateways = useConnectionStore((s) => s.availableGateways);
  const status = useConnectionStore((s) => s.status);
  const connId = useConnectionStore((s) => s.connId);
  const rttMs = useConnectionStore((s) => s.rttMs);
  const reconnectAttempt = useConnectionStore((s) => s.reconnectAttempt);
  const dropNextPush = useConnectionStore((s) => s.dropNextPush);
  const logs = useConnectionStore((s) => s.logs);
  const clearLogs = useConnectionStore((s) => s.clearLogs);

  const activeConv = useConversationStore((s) =>
    s.activeConversationId ? s.conversations[s.activeConversationId] : undefined,
  );
  const activeGroup = useSocialStore((s) =>
    activeConv?.convType === 'group' ? s.groupsById[activeConv.peerId] : undefined,
  );

  const [syncing, setSyncing] = useState(false);

  if (!open) {
    return null;
  }

  const client = getIMClient();
  const displayGateway = serverGatewayId ?? gatewayId;
  const nextGateway =
    availableGateways.find((g) => g.id !== displayGateway) ??
    availableGateways.find((g) => g.id !== gatewayId) ??
    null;
  const isGw1 = displayGateway.includes('1');
  const statusMeta = CONNECTION_STATUS_META[status];
  const missingRanges = activeConv
    ? client.getGapTracker().getMissingRanges(activeConv.conversationId)
    : [];
  const resolvedConvType = activeConv
    ? activeConv.convType === 'group'
      ? 'Group'
      : 'Single'
    : null;
  const isReadFanout = Boolean(
    activeConv &&
      (activeConv.fanoutMode === 'read' || activeGroup?.fanout_mode === 2),
  );
  const resolvedFanoutMode = activeConv ? (isReadFanout ? 'ReadFanout' : 'WriteFanout') : null;

  const handleSwitchOtherGateway = () => {
    client.switchToOtherGateway();
  };

  const handleSimulateDrop = () => {
    client.simulateDropAndReconnect();
  };

  const handleToggleDropNextPush = () => {
    client.setDropNextPush(!dropNextPush);
  };

  const handleManualSync = async () => {
    setSyncing(true);
    try {
      await client.syncAll('manual');
    } finally {
      setSyncing(false);
    }
  };

  return (
    <aside className="flex h-full w-[360px] shrink-0 flex-col border-l border-slate-200/85 bg-white dark:border-slate-800/85 dark:bg-slate-900/95">
      {/* 标题栏 */}
      <div className="flex h-16 shrink-0 items-center justify-between border-b border-slate-200/80 px-4 dark:border-slate-800/80">
        <div className="flex items-center gap-2">
          <div className="flex h-7 w-7 items-center justify-center rounded-lg bg-indigo-500/10 text-indigo-600 dark:bg-indigo-500/20 dark:text-indigo-400">
            <Terminal className="h-4 w-4" />
          </div>
          <div>
            <h2 className="text-xs font-bold tracking-wide">IM DevTools</h2>
            <p className="font-mono text-[10px] text-slate-400">分布式连接与保序观测器</p>
          </div>
        </div>
        <button
          type="button"
          onClick={onClose}
          className="inline-flex h-7 w-7 items-center justify-center rounded-lg text-slate-400 transition hover:bg-slate-100 hover:text-slate-700 dark:hover:bg-slate-800 dark:hover:text-slate-200"
          title="收起 DevTools"
        >
          <X className="h-4 w-4" />
        </button>
      </div>

      {/* 指标卡片与操作区 */}
      <div className="space-y-4 overflow-y-auto p-4">
        {/* 连接遥测 */}
        <section className="space-y-2">
          <div className="flex items-center justify-between">
            <span className="text-[11px] font-semibold uppercase tracking-wider text-slate-400">
              实时连接遥测
            </span>
            <span
              className={`inline-flex items-center gap-1.5 rounded-full border px-2 py-0.5 text-[10px] font-medium ${statusMeta.badgeClass}`}
            >
              <span className={`h-1.5 w-1.5 rounded-full ${statusMeta.dotClass}`} />
              {statusMeta.label}
              {reconnectAttempt > 0 ? ` (#${reconnectAttempt})` : ''}
            </span>
          </div>

          <div className="grid grid-cols-2 gap-2">
            <div className="rounded-xl border border-slate-200/80 bg-slate-50/70 p-2.5 dark:border-slate-800 dark:bg-slate-950/70">
              <div className="flex items-center gap-1 text-[10px] text-slate-400">
                <Server className="h-3 w-3" />
                gateway_id
              </div>
              <div className="mt-1">
                <span
                  className={`inline-flex items-center rounded-md px-2 py-0.5 font-mono text-xs font-bold ${
                    isGw1
                      ? 'bg-emerald-500/15 text-emerald-700 dark:text-emerald-300'
                      : 'bg-violet-500/15 text-violet-700 dark:text-violet-300'
                  }`}
                >
                  {displayGateway}
                </span>
              </div>
            </div>

            <div className="rounded-xl border border-slate-200/80 bg-slate-50/70 p-2.5 dark:border-slate-800 dark:bg-slate-950/70">
              <div className="flex items-center gap-1 text-[10px] text-slate-400">
                <Activity className="h-3 w-3" />
                心跳 RTT
              </div>
              <div className="mt-1 font-mono text-sm font-bold text-slate-800 dark:text-slate-100">
                {rttMs !== null ? `${rttMs} ms` : '-- ms'}
              </div>
            </div>

            <div className="col-span-2 rounded-xl border border-slate-200/80 bg-slate-50/70 p-2.5 dark:border-slate-800 dark:bg-slate-950/70">
              <div className="flex items-center justify-between gap-2 text-[11px]">
                <span className="text-slate-400">conn_id</span>
                <span className="truncate font-mono text-slate-700 dark:text-slate-200">
                  {connId ?? 'unassigned'}
                </span>
              </div>
              <div className="mt-1.5 flex items-center justify-between gap-2 text-[11px]">
                <span className="flex items-center gap-1 text-slate-400">
                  <Cpu className="h-3 w-3" /> device_id
                </span>
                <span className="truncate font-mono text-emerald-600 dark:text-emerald-400">
                  {deviceId}
                </span>
              </div>
              <div className="mt-1.5 flex items-center justify-between gap-2 text-[11px]">
                <span className="text-slate-400">user_id</span>
                <span className="truncate font-mono text-slate-600 dark:text-slate-300">
                  {userId}
                </span>
              </div>
            </div>
          </div>
        </section>

        {/* 一键操作按钮 */}
        <section className="space-y-2">
          <span className="text-[11px] font-semibold uppercase tracking-wider text-slate-400">
            故障演练与同步控制
          </span>
          <div className="grid grid-cols-1 gap-2">
            <button
              type="button"
              onClick={handleSwitchOtherGateway}
              disabled={!nextGateway}
              className="flex items-center justify-between rounded-xl border border-slate-200 bg-white px-3 py-2 text-xs font-medium text-slate-700 transition hover:border-indigo-400 hover:bg-indigo-50/50 disabled:cursor-not-allowed disabled:opacity-50 dark:border-slate-800 dark:bg-slate-950/60 dark:text-slate-200 dark:hover:border-indigo-500/60 dark:hover:bg-indigo-950/40"
            >
              <span className="flex items-center gap-2">
                <ArrowLeftRight className="h-3.5 w-3.5 text-indigo-500" />
                切换至另一个 Gateway 节点
              </span>
              <span className="font-mono text-[10px] text-slate-400">
                {nextGateway ? `-> ${nextGateway.id}` : '单节点'}
              </span>
            </button>

            <button
              type="button"
              onClick={handleSimulateDrop}
              className="flex items-center justify-between rounded-xl border border-slate-200 bg-white px-3 py-2 text-xs font-medium text-slate-700 transition hover:border-amber-400 hover:bg-amber-50/50 dark:border-slate-800 dark:bg-slate-950/60 dark:text-slate-200 dark:hover:border-amber-500/60 dark:hover:bg-amber-950/40"
            >
              <span className="flex items-center gap-2">
                <Unplug className="h-3.5 w-3.5 text-amber-500" />
                手动断连重连
              </span>
              <span className="font-mono text-[10px] text-slate-400">failover</span>
            </button>

            <button
              type="button"
              onClick={handleToggleDropNextPush}
              className={`flex items-center justify-between rounded-xl border px-3 py-2 text-xs font-medium transition ${
                dropNextPush
                  ? 'border-amber-500 bg-amber-50 text-amber-800 shadow-xs dark:border-amber-500/80 dark:bg-amber-950/60 dark:text-amber-200'
                  : 'border-slate-200 bg-white text-slate-700 hover:border-rose-400 hover:bg-rose-50/40 dark:border-slate-800 dark:bg-slate-950/60 dark:text-slate-200 dark:hover:border-rose-500/60 dark:hover:bg-rose-950/30'
              }`}
            >
              <span className="flex items-center gap-2">
                <Flame
                  className={`h-3.5 w-3.5 ${dropNextPush ? 'animate-pulse text-amber-600 dark:text-amber-400' : 'text-rose-500'}`}
                />
                丢弃下一条 Push 测试空洞补拉
              </span>
              <span className="rounded px-1.5 py-0.5 font-mono text-[10px] font-bold">
                {dropNextPush ? 'ARMED' : 'OFF'}
              </span>
            </button>

            <button
              type="button"
              onClick={() => void handleManualSync()}
              disabled={syncing}
              className="flex items-center justify-between rounded-xl border border-slate-200 bg-white px-3 py-2 text-xs font-medium text-slate-700 transition hover:border-emerald-400 hover:bg-emerald-50/40 disabled:opacity-50 dark:border-slate-800 dark:bg-slate-950/60 dark:text-slate-200 dark:hover:border-emerald-500/60 dark:hover:bg-emerald-950/30"
            >
              <span className="flex items-center gap-2">
                <RefreshCw className={`h-3.5 w-3.5 text-emerald-500 ${syncing ? 'animate-spin' : ''}`} />
                手动触发 Sync
              </span>
              <span className="font-mono text-[10px] text-slate-400">2-phase</span>
            </button>
          </div>
        </section>

        {/* 当前会话水位线 */}
        <section className="space-y-2">
          <div className="flex items-center justify-between">
            <span className="text-[11px] font-semibold uppercase tracking-wider text-slate-400">
              当前会话 Seq 水位线
            </span>
            {activeConv && (
              <span className="max-w-[150px] truncate font-mono text-[10px] text-indigo-500">
                {activeConv.conversationId}
              </span>
            )}
          </div>

          {activeConv ? (
            <div className="grid grid-cols-2 gap-2">
              <div className="rounded-xl border border-slate-200/80 bg-slate-50/70 px-3 py-2 dark:border-slate-800 dark:bg-slate-950/70">
                <div className="font-mono text-[10px] text-slate-400">conv_type</div>
                <div className="mt-1">
                  <span
                    className={`inline-flex items-center rounded-md px-2 py-0.5 font-mono text-xs font-bold ${
                      resolvedConvType === 'Group'
                        ? 'bg-indigo-500/15 text-indigo-700 dark:text-indigo-300'
                        : 'bg-sky-500/15 text-sky-700 dark:text-sky-300'
                    }`}
                  >
                    {resolvedConvType}
                  </span>
                </div>
              </div>
              <div className="rounded-xl border border-slate-200/80 bg-slate-50/70 px-3 py-2 dark:border-slate-800 dark:bg-slate-950/70">
                <div className="font-mono text-[10px] text-slate-400">fanout_mode</div>
                <div className="mt-1">
                  <span
                    className={`inline-flex items-center gap-1 rounded-md px-2 py-0.5 font-mono text-xs font-bold ${
                      isReadFanout
                        ? 'bg-violet-500/20 text-violet-700 ring-1 ring-violet-500/30 dark:text-violet-300'
                        : 'bg-emerald-500/15 text-emerald-700 dark:text-emerald-300'
                    }`}
                  >
                    {isReadFanout && <Radio className="h-3 w-3 animate-pulse" />}
                    {resolvedFanoutMode}
                  </span>
                </div>
              </div>
              <div className="rounded-xl border border-slate-200/80 bg-slate-50/70 px-3 py-2 dark:border-slate-800 dark:bg-slate-950/70">
                <div className="font-mono text-[10px] text-slate-400">local_seq</div>
                <div className="mt-0.5 font-mono text-base font-bold text-indigo-600 dark:text-indigo-400">
                  {activeConv.localSeq}
                </div>
              </div>
              <div className="rounded-xl border border-slate-200/80 bg-slate-50/70 px-3 py-2 dark:border-slate-800 dark:bg-slate-950/70">
                <div className="font-mono text-[10px] text-slate-400">server_max_seq</div>
                <div className="mt-0.5 font-mono text-base font-bold text-slate-800 dark:text-slate-100">
                  {activeConv.serverMaxSeq}
                </div>
              </div>
              <div className="rounded-xl border border-slate-200/80 bg-slate-50/70 px-3 py-2 dark:border-slate-800 dark:bg-slate-950/70">
                <div className="font-mono text-[10px] text-slate-400">read_seq</div>
                <div className="mt-0.5 font-mono text-base font-bold text-emerald-600 dark:text-emerald-400">
                  {activeConv.readSeq}
                </div>
              </div>
              <div className="rounded-xl border border-slate-200/80 bg-slate-50/70 px-3 py-2 dark:border-slate-800 dark:bg-slate-950/70">
                <div className="font-mono text-[10px] text-slate-400">peer_read_seq</div>
                <div className="mt-0.5 font-mono text-base font-bold text-sky-600 dark:text-sky-400">
                  {activeConv.peerReadSeq}
                </div>
              </div>
              {missingRanges.length > 0 && (
                <div className="col-span-2 rounded-xl border border-amber-300/70 bg-amber-50 px-3 py-1.5 font-mono text-[11px] text-amber-800 dark:border-amber-800 dark:bg-amber-950/50 dark:text-amber-300">
                  待补空洞: {missingRanges.map((r) => `[${r.from}..${r.to}]`).join(', ')}
                </div>
              )}
            </div>
          ) : (
            <div className="rounded-xl border border-dashed border-slate-200 px-3 py-3 text-center text-xs text-slate-400 dark:border-slate-800">
              选中左侧会话后展示水位线指标
            </div>
          )}
        </section>

        {/* 实时协议事件流日志 */}
        <section className="flex flex-col space-y-2">
          <div className="flex items-center justify-between">
            <span className="text-[11px] font-semibold uppercase tracking-wider text-slate-400">
              协议事件流日志 ({logs.length})
            </span>
            <button
              type="button"
              onClick={clearLogs}
              disabled={logs.length === 0}
              className="inline-flex items-center gap-1 rounded-md px-1.5 py-0.5 text-[11px] text-slate-400 transition hover:bg-slate-100 hover:text-slate-700 disabled:opacity-40 dark:hover:bg-slate-800 dark:hover:text-slate-200"
            >
              <Trash2 className="h-3 w-3" /> 清空
            </button>
          </div>

          <div className="h-64 overflow-y-auto rounded-xl border border-slate-800 bg-slate-950 p-2.5 font-mono text-[11px] text-slate-200">
            {logs.length === 0 ? (
              <div className="flex h-full items-center justify-center text-slate-500">
                等待协议帧事件...
              </div>
            ) : (
              <ul className="space-y-1.5">
                {logs.map((entry) => {
                  const isReadFanoutSync =
                    entry.message.includes('[READ-FANOUT SyncNotify -> Pull]') ||
                    entry.message.includes('SYNC_NOTIFY');
                  const isSystemNotify = entry.message.includes('SYSTEM_NOTIFY');
                  const tagColor = isReadFanoutSync
                    ? 'text-violet-300'
                    : entry.level === 'error'
                      ? 'text-rose-400'
                      : entry.level === 'warn'
                        ? 'text-amber-400'
                        : isSystemNotify
                          ? 'text-amber-300'
                          : entry.category === 'protocol'
                            ? 'text-cyan-400'
                            : entry.category === 'sync'
                              ? 'text-emerald-400'
                              : entry.category === 'chaos'
                                ? 'text-fuchsia-400'
                                : 'text-sky-400';

                  return (
                    <li
                      key={entry.id}
                      className={`break-all leading-relaxed ${
                        isReadFanoutSync
                          ? 'rounded-r-md border-l-2 border-violet-400 bg-violet-950/75 px-1.5 py-0.5 text-violet-100'
                          : ''
                      }`}
                    >
                      <span className="text-slate-500">[{formatLogTime(entry.timestampMs)}]</span>{' '}
                      <span className={`font-semibold ${tagColor}`}>[{entry.category}]</span>{' '}
                      <span className={isReadFanoutSync ? 'font-medium text-violet-100' : 'text-slate-200'}>
                        {entry.message}
                      </span>
                    </li>
                  );
                })}
              </ul>
            )}
          </div>
        </section>
      </div>
    </aside>
  );
}
