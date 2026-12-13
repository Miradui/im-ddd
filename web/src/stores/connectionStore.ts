import { create } from 'zustand';
import {
  DEFAULT_GATEWAY_ENDPOINTS,
  type ClientLogEvent,
  type IMClient,
  type KickedEvent,
} from '@/core/im-client';
import type { ConnectionStatus, GatewayEndpoint } from '@/core/transport/ws-client';

const MAX_DEVTOOLS_LOGS = 250;

export interface ConnectionState {
  gatewayId: string;
  serverGatewayId: string | null;
  availableGateways: readonly GatewayEndpoint[];
  status: ConnectionStatus;
  connId: string | null;
  rttMs: number | null;
  reconnectAttempt: number;
  dropNextPush: boolean;
  kickedInfo: KickedEvent | null;
  lastSyncAtMs: number | null;
  logs: ClientLogEvent[];

  setStatus: (status: ConnectionStatus, reconnectAttempt?: number) => void;
  setGatewayId: (gatewayId: string) => void;
  setConnId: (connId: string | null) => void;
  setRttMs: (rttMs: number | null) => void;
  clearKicked: () => void;
  appendLog: (entry: ClientLogEvent) => void;
  clearLogs: () => void;
  reset: () => void;
  bindClient: (client: IMClient) => () => void;
}

export const useConnectionStore = create<ConnectionState>((set) => ({
  gatewayId: DEFAULT_GATEWAY_ENDPOINTS[0].id,
  serverGatewayId: null,
  availableGateways: DEFAULT_GATEWAY_ENDPOINTS,
  status: 'idle',
  connId: null,
  rttMs: null,
  reconnectAttempt: 0,
  dropNextPush: false,
  kickedInfo: null,
  lastSyncAtMs: null,
  logs: [],

  setStatus: (status, reconnectAttempt) =>
    set((state) => ({
      status,
      reconnectAttempt: reconnectAttempt ?? state.reconnectAttempt,
    })),

  setGatewayId: (gatewayId) => set({ gatewayId }),

  setConnId: (connId) => set({ connId }),

  setRttMs: (rttMs) => set({ rttMs }),

  clearKicked: () => set({ kickedInfo: null }),

  appendLog: (entry) =>
    set((state) => {
      const next = [entry, ...state.logs];
      if (next.length > MAX_DEVTOOLS_LOGS) {
        next.length = MAX_DEVTOOLS_LOGS;
      }
      return { logs: next };
    }),

  clearLogs: () => set({ logs: [] }),

  reset: () =>
    set({
      serverGatewayId: null,
      status: 'idle',
      connId: null,
      rttMs: null,
      reconnectAttempt: 0,
      dropNextPush: false,
      kickedInfo: null,
      lastSyncAtMs: null,
      logs: [],
    }),

  bindClient: (client) => {
    set({
      gatewayId: client.getCurrentGateway().id,
      serverGatewayId: client.getServerGatewayId(),
      availableGateways: client.getAvailableGateways(),
      status: client.getStatus(),
      connId: client.getConnId(),
      rttMs: client.getRttMs(),
      dropNextPush: client.isDropNextPushEnabled(),
    });

    const unsubs = [
      client.on('statusChange', (event) => {
        set((state) => ({
          status: event.status,
          gatewayId: event.gatewayId,
          reconnectAttempt: event.attempt,
          connId:
            event.status === 'disconnected' || event.status === 'reconnecting'
              ? null
              : state.connId,
          kickedInfo: event.status === 'connecting' ? null : state.kickedInfo,
        }));
      }),
      client.on('gatewaySwitched', (event) => {
        set({
          gatewayId: event.toGatewayId,
          serverGatewayId: null,
          connId: null,
        });
      }),
      client.on('gatewaysUpdated', (event) => {
        set({
          availableGateways: event.gateways,
          gatewayId: event.currentGatewayId,
        });
      }),
      client.on('authenticated', (event) => {
        set({
          serverGatewayId: event.gatewayId,
          connId: event.connId,
          kickedInfo: null,
        });
      }),
      client.on('rttUpdate', (event) => {
        set({ rttMs: event.rttMs });
      }),
      client.on('dropNextPushChanged', (event) => {
        set({ dropNextPush: event.enabled });
      }),
      client.on('conversationsSynced', () => {
        set({ lastSyncAtMs: Date.now() });
      }),
      client.on('kicked', (event) => {
        set({
          kickedInfo: event,
          connId: null,
          status: 'kicked',
        });
      }),
      client.on('log', (entry) => {
        set((state) => {
          const next = [entry, ...state.logs];
          if (next.length > MAX_DEVTOOLS_LOGS) {
            next.length = MAX_DEVTOOLS_LOGS;
          }
          return { logs: next };
        });
      }),
    ];

    return () => {
      for (const unsub of unsubs) {
        unsub();
      }
    };
  },
}));
