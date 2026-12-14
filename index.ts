/// <reference types="node" />

/**
 * L5 Pi Coding Agent extension composition root (Spec §2.2, §3.8.B).
 *
 * Strictly L5: imports ONLY from L0 (`./src/types.ts`), L3 (`./src/runtime.ts`),
 * L4 (`./src/pi-adapter.ts`), and `@earendil-works/pi-coding-agent`.
 *
 * Guarantees zero I/O at cold startup (`models: toProviderModelConfigs(runtime.peekCachedModels())`),
 * shares a single `LgsvrRuntime` across `/reload` and in-process subagents via
 * `globalThis[Symbol.for('pi-agy-lgsvr.singleton')]` in production, suppresses
 * redundant cache-warming turns, and provides `/agy-lgsvr` management commands.
 */

import type {
  ExtensionAPI,
  ExtensionCommandContext,
  ExtensionContext,
  ProviderConfig,
} from '@earendil-works/pi-coding-agent';
import {
  createRefreshModels,
  createStreamSimple,
  PROVIDER_API,
  PROVIDER_API_KEY,
  PROVIDER_BASE_URL,
  PROVIDER_ID,
  toProviderModelConfigs,
} from './src/pi-adapter.ts';
import { LgsvrRuntime } from './src/runtime.ts';
import type { RuntimeStatus } from './src/runtime.ts';
import { redactSecrets } from './src/types.ts';
import type { CatalogModel, TestHostOverrides } from './src/types.ts';

export { PROVIDER_API, PROVIDER_ID };

const SINGLETON_KEY = Symbol.for('pi-agy-lgsvr.singleton');
const COMMAND_NAME = 'agy-lgsvr';
const SUBCOMMANDS = ['status', 'quota', 'refresh', 'models', 'reset', 'help'] as const;

const COMMAND_USAGE = [
  'Usage: /agy-lgsvr <subcommand>',
  '  status                   Show runtime, server, MCP bridge, and live session status',
  '  quota [remaining|used]   Display model quota (TTL-cached; default: remaining)',
  '  refresh                  Force-refresh live model catalog from language_server.exe',
  '  models                   List available models and capabilities',
  '  reset [sessionId]        Reset one session (or all live sessions if omitted)',
  '  help                     Show this help message',
].join('\n');

interface LgsvrSingletonState {
  runtime: LgsvrRuntime;
  activeSessions: Set<string>;
  uiSessions: Set<string>;
  mountedInstances: Set<symbol>;
  uiOwnerByRawSessionId: Map<string, symbol>;
  rawSessionOwners: Map<string, Set<symbol>>;
  contextTokens: WeakMap<object, string>;
  nextContextSeq: number;
}

function createSingletonState(testHost?: TestHostOverrides): LgsvrSingletonState {
  return {
    runtime: new LgsvrRuntime(undefined, testHost),
    activeSessions: new Set<string>(),
    uiSessions: new Set<string>(),
    mountedInstances: new Set<symbol>(),
    uiOwnerByRawSessionId: new Map<string, symbol>(),
    rawSessionOwners: new Map<string, Set<symbol>>(),
    contextTokens: new WeakMap<object, string>(),
    nextContextSeq: 1,
  };
}

function extractRawSessionId(ctx: Partial<ExtensionContext> | undefined): string | undefined {
  const sessionManager = ctx?.sessionManager;
  if (sessionManager && typeof sessionManager.getSessionId === 'function') {
    const rawId = sessionManager.getSessionId();
    if (typeof rawId === 'string' && rawId.trim().length > 0) {
      return rawId.trim();
    }
  }
  return undefined;
}

function registerRawSessionOwner(
  state: LgsvrSingletonState,
  rawSid: string,
  instanceId: symbol,
): void {
  let owners = state.rawSessionOwners.get(rawSid);
  if (owners === undefined) {
    owners = new Set<symbol>();
    state.rawSessionOwners.set(rawSid, owners);
  }
  owners.add(instanceId);
}

function unregisterRawSessionOwner(
  state: LgsvrSingletonState,
  rawSid: string,
  instanceId: symbol,
): boolean {
  if (state.uiOwnerByRawSessionId.get(rawSid) === instanceId) {
    state.uiOwnerByRawSessionId.delete(rawSid);
  }
  const owners = state.rawSessionOwners.get(rawSid);
  if (owners !== undefined) {
    owners.delete(instanceId);
    if (owners.size === 0) {
      state.rawSessionOwners.delete(rawSid);
      return true;
    }
    return false;
  }
  return !state.uiOwnerByRawSessionId.has(rawSid);
}

function acquireExtensionState(testHost?: TestHostOverrides): LgsvrSingletonState {
  if (testHost !== undefined) {
    return createSingletonState(testHost);
  }

  const globalStore = globalThis as unknown as Record<symbol, unknown>;
  const existing = globalStore[SINGLETON_KEY] as LgsvrSingletonState | undefined;
  if (existing && typeof existing === 'object' && existing.runtime) {
    if (!existing.runtime.getStatus().disposed) {
      return existing;
    }
  }

  const created = createSingletonState();
  globalStore[SINGLETON_KEY] = created;
  return created;
}

function resolveSessionKey(
  state: LgsvrSingletonState,
  ctx: Partial<ExtensionContext> | undefined,
  instancePrefix: string,
): string {
  const sessionManager = ctx?.sessionManager;
  if (sessionManager && typeof sessionManager.getSessionId === 'function') {
    const rawId = sessionManager.getSessionId();
    if (typeof rawId === 'string' && rawId.trim().length > 0) {
      return `${instancePrefix}:session:${rawId.trim()}`;
    }
  }
  if (ctx && typeof ctx === 'object') {
    let token = state.contextTokens.get(ctx);
    if (token === undefined) {
      token = `ctx:${state.nextContextSeq}`;
      state.nextContextSeq += 1;
      state.contextTokens.set(ctx, token);
    }
    return `${instancePrefix}:${token}`;
  }
  return `${instancePrefix}:default`;
}

function formatRuntimeStatus(status: RuntimeStatus): string {
  const lines = [
    'antigravity-lgsvr status:',
    `- running: ${status.running ? 'yes' : 'no'}${status.disposed ? ' (disposed)' : ''}`,
    `- server: ${status.serverBaseUrl ?? 'not started'}`,
    `- mcpBridge: ${status.mcpUrl ?? 'not started'}`,
    `- liveSessions: ${status.liveSessionCount} (parked: ${status.parkedSessionCount})`,
    `- activeTurns: ${status.activeTurnCount}`,
    `- cachedModels: ${status.cachedModelCount}`,
  ];

  if (status.sessions.length > 0) {
    lines.push('- sessions:');
    for (const s of status.sessions) {
      lines.push(
        `  - ${s.sessionId}: cascade=${s.cascadeId}, model=${s.modelId}, steps=${s.lastStepCount}, anchors=${s.anchorCount}, activeTurn=${s.hasActiveTurn ? 'yes' : 'no'}, parkedCalls=${s.parkedCallCount}${s.dirty ? ', dirty' : ''}`,
      );
    }
  }

  return lines.join('\n');
}

function formatModelsList(models: readonly CatalogModel[]): string {
  if (models.length === 0) {
    return 'No models available.';
  }
  const lines = [`Available models (${models.length}):`];
  for (const model of models) {
    const caps: string[] = [];
    if (model.supportsImages) {
      caps.push('image');
    }
    if (model.supportsThinking) {
      caps.push('reasoning');
    }
    const capsLabel = caps.length > 0 ? ` [${caps.join(', ')}]` : '';
    lines.push(
      `- ${model.id}: ${model.name} (ctx=${model.contextWindow}, maxOut=${model.maxOutputTokens})${capsLabel}`,
    );
  }
  return lines.join('\n');
}

function notify(
  ctx: ExtensionCommandContext,
  message: string,
  level: 'info' | 'warning' | 'error' = 'info',
): void {
  ctx.ui.notify(message, level);
}

/**
 * Pi Coding Agent extension factory for `antigravity-lgsvr`.
 *
 * @param pi - Pi ExtensionAPI instance
 * @param testHost - `@internal` offline test hook (never read from env or public config)
 */
export default function agyLgsvrExtension(
  pi: ExtensionAPI,
  testHost?: TestHostOverrides,
): void {
  const state = acquireExtensionState(testHost);
  const runtime = state.runtime;
  const instanceId = Symbol('pi-agy-lgsvr-instance');
  const instancePrefix = `inst:${state.nextContextSeq}`;
  state.nextContextSeq += 1;
  state.mountedInstances.add(instanceId);
  const instanceOwnedKeys = new Set<string>();
  const ownedRawSessionIds = new Set<string>();
  const subagentNamespacedSessionIds = new Set<string>();
  let instanceHasUI: boolean | undefined = undefined;

  const baseStreamSimple = createStreamSimple(runtime);
  const streamSimple: typeof baseStreamSimple = (model, context, options) => {
    let effectiveOptions = options;
    const incomingSid =
      typeof options?.sessionId === 'string' && options.sessionId.trim().length > 0
        ? options.sessionId.trim()
        : undefined;

    if (incomingSid !== undefined) {
      const uiOwner = state.uiOwnerByRawSessionId.get(incomingSid);
      const borrowsLiveUiSession =
        uiOwner !== undefined && (instanceHasUI === false || uiOwner !== instanceId);

      if (borrowsLiveUiSession) {
        const namespacedSid = `${instancePrefix}:${incomingSid}`;
        subagentNamespacedSessionIds.add(namespacedSid);
        effectiveOptions = {
          ...options,
          sessionId: namespacedSid,
        };
      } else {
        ownedRawSessionIds.add(incomingSid);
        registerRawSessionOwner(state, incomingSid, instanceId);
        if (instanceHasUI === true && uiOwner === undefined) {
          state.uiOwnerByRawSessionId.set(incomingSid, instanceId);
        }
      }
    }

    return baseStreamSimple(model, context, effectiveOptions);
  };
  const refreshModels = createRefreshModels(runtime);

  const baseProviderConfig: ProviderConfig = {
    name: 'Antigravity Language Server',
    api: PROVIDER_API,
    baseUrl: PROVIDER_BASE_URL,
    apiKey: PROVIDER_API_KEY,
    models: toProviderModelConfigs(runtime.peekCachedModels()),
    streamSimple,
    refreshModels,
  };

  pi.registerProvider(PROVIDER_ID, baseProviderConfig);

  pi.on('session_start', (_event, ctx) => {
    state.mountedInstances.add(instanceId);
    if (typeof ctx?.hasUI === 'boolean') {
      instanceHasUI = ctx.hasUI;
    }
    const rawSid = extractRawSessionId(ctx);
    if (rawSid !== undefined) {
      if (ctx?.hasUI === true) {
        for (const prevSid of ownedRawSessionIds) {
          if (prevSid !== rawSid && state.uiOwnerByRawSessionId.get(prevSid) === instanceId) {
            state.uiOwnerByRawSessionId.delete(prevSid);
          }
        }
        state.uiOwnerByRawSessionId.set(rawSid, instanceId);
        ownedRawSessionIds.add(rawSid);
        registerRawSessionOwner(state, rawSid, instanceId);
      } else if (!state.uiOwnerByRawSessionId.has(rawSid)) {
        ownedRawSessionIds.add(rawSid);
        registerRawSessionOwner(state, rawSid, instanceId);
      }
    }
    const key = resolveSessionKey(state, ctx, instancePrefix);
    instanceOwnedKeys.add(key);
    state.activeSessions.add(key);
    if (ctx?.hasUI !== false) {
      state.uiSessions.add(key);
    }
  });

  pi.on('session_shutdown', async (event, ctx) => {
    const key = resolveSessionKey(state, ctx, instancePrefix);
    state.activeSessions.delete(key);
    state.uiSessions.delete(key);
    for (const ownedKey of instanceOwnedKeys) {
      state.activeSessions.delete(ownedKey);
      state.uiSessions.delete(ownedKey);
    }
    instanceOwnedKeys.clear();
    state.mountedInstances.delete(instanceId);

    const ctxRawSid = extractRawSessionId(ctx);
    if (ctxRawSid !== undefined) {
      const uiOwner = state.uiOwnerByRawSessionId.get(ctxRawSid);
      if (uiOwner === undefined || uiOwner === instanceId) {
        ownedRawSessionIds.add(ctxRawSid);
      }
    }

    const releasedRawSids: string[] = [];
    for (const rawSid of ownedRawSessionIds) {
      if (unregisterRawSessionOwner(state, rawSid, instanceId)) {
        releasedRawSids.push(rawSid);
      }
    }
    ownedRawSessionIds.clear();

    const namespacedToReset = Array.from(subagentNamespacedSessionIds);
    subagentNamespacedSessionIds.clear();
    if (namespacedToReset.length > 0) {
      await Promise.all(
        namespacedToReset.map((sid) => runtime.resetSession(sid).catch(() => undefined)),
      );
    }

    const reason = event?.reason;
    const isReplacementOrReload =
      reason === 'new' || reason === 'resume' || reason === 'fork' || reason === 'reload';

    if (isReplacementOrReload) {
      if (reason !== 'reload' && releasedRawSids.length > 0) {
        await Promise.all(
          releasedRawSids.map((sid) => runtime.teardownSessionTurn(sid).catch(() => undefined)),
        );
      }
      return;
    }

    // Non-UI subagent shutdown must never dispose the shared runtime while any UI session,
    // sibling active session/instance, active turn, or parked session exists (Spec §3.8.B).
    if (ctx?.hasUI === false) {
      if (releasedRawSids.length > 0) {
        await Promise.all(
          releasedRawSids.map((sid) => runtime.teardownSessionTurn(sid).catch(() => undefined)),
        );
      }
      const status = runtime.getStatus();
      if (
        state.uiSessions.size > 0 ||
        state.activeSessions.size > 0 ||
        state.mountedInstances.size > 0 ||
        status.activeTurnCount > 0 ||
        status.parkedSessionCount > 0
      ) {
        return;
      }
    }

    if (
      (reason === 'quit' || reason === undefined) &&
      state.uiSessions.size === 0 &&
      state.activeSessions.size === 0
    ) {
      state.mountedInstances.clear();
      state.uiOwnerByRawSessionId.clear();
      state.rawSessionOwners.clear();
      await runtime.dispose();
      return;
    }

    if (releasedRawSids.length > 0) {
      await Promise.all(
        releasedRawSids.map((sid) => runtime.teardownSessionTurn(sid).catch(() => undefined)),
      );
    }
  });

  pi.on('cache_warming_decision', (_event, ctx) => {
    if (ctx?.model?.provider === PROVIDER_ID) {
      return { action: 'stop' };
    }
    return undefined;
  });

  pi.registerCommand(COMMAND_NAME, {
    description: 'Manage Antigravity Language Server runtime (status, quota, refresh, models, reset)',
    getArgumentCompletions(argumentPrefix: string) {
      const trimmed = argumentPrefix.trimStart();
      const parts = trimmed.split(/\s+/);
      if (parts.length <= 1) {
        const prefix = (parts[0] ?? '').toLowerCase();
        return SUBCOMMANDS.filter((cmd) => cmd.startsWith(prefix)).map((cmd) => ({
          value: cmd,
          label: cmd,
        }));
      }
      if (parts[0]?.toLowerCase() === 'quota' && parts.length === 2) {
        const modePrefix = (parts[1] ?? '').toLowerCase();
        return (['remaining', 'used'] as const)
          .filter((mode) => mode.startsWith(modePrefix))
          .map((mode) => ({
            value: `quota ${mode}`,
            label: `quota ${mode}`,
          }));
      }
      return null;
    },
    async handler(args: string, ctx: ExtensionCommandContext): Promise<void> {
      const tokens = args.trim().length > 0 ? args.trim().split(/\s+/) : [];
      const subcommand = (tokens[0] ?? 'status').toLowerCase();

      try {
        switch (subcommand) {
          case 'status': {
            notify(ctx, formatRuntimeStatus(runtime.getStatus()), 'info');
            return;
          }

          case 'quota': {
            const rawMode = tokens[1]?.toLowerCase();
            if (rawMode !== undefined && rawMode !== 'remaining' && rawMode !== 'used') {
              notify(
                ctx,
                `Invalid quota display mode "${tokens[1]}". Expected "remaining" or "used".`,
                'warning',
              );
              return;
            }
            const mode = rawMode === 'used' ? 'used' : 'remaining';
            const quota = await runtime.getQuota({ force: false, mode });
            notify(ctx, `Model quota (${mode}):\n${quota.summary}`, 'info');
            return;
          }

          case 'refresh': {
            const models = await runtime.listModels({ force: true });
            const providerModels = toProviderModelConfigs(models);
            pi.registerProvider(PROVIDER_ID, {
              ...baseProviderConfig,
              models: providerModels,
            });
            notify(
              ctx,
              `Refreshed ${models.length} model(s) from antigravity-lgsvr.\n${formatModelsList(models)}`,
              'info',
            );
            return;
          }

          case 'models': {
            const models = await runtime.listModels();
            notify(ctx, formatModelsList(models), 'info');
            return;
          }

          case 'reset': {
            const targetSessionId = tokens[1];
            await runtime.resetSession(targetSessionId);
            const msg = targetSessionId
              ? `Reset session "${targetSessionId}".`
              : 'Reset all live antigravity-lgsvr sessions.';
            notify(ctx, msg, 'info');
            return;
          }

          case 'help': {
            notify(ctx, COMMAND_USAGE, 'info');
            return;
          }

          default: {
            notify(
              ctx,
              `Unknown subcommand "${tokens[0] ?? subcommand}".\n\n${COMMAND_USAGE}`,
              'warning',
            );
            return;
          }
        }
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        notify(ctx, `agy-lgsvr ${subcommand} failed: ${redactSecrets(message)}`, 'error');
      }
    },
  });
}
