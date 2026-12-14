/// <reference types="node" />

/**
 * L5 Pi Coding Agent extension composition root (Spec §2.2, §3.8.B).
 *
 * Strictly L5: imports ONLY from L0 (`./src/types.ts`), L3 (`./src/runtime.ts`),
 * L4 (`./src/pi-adapter.ts`), and `@earendil-works/pi-coding-agent`.
 *
 * Guarantees zero I/O at cold startup (`models: toProviderModelConfigs(runtime.peekCachedModels())`),
 * shares a single `LgsvrRuntime` across `/reload` and in-process subagents via
 * `globalThis[Symbol.for('pi-agy-lgsvr.singleton')]` in production, scopes session
 * lifecycle and shared-`sessionId` subagent turns per `AgentSession` runner across
 * both shared `ModelRuntime` and shared `ResourceLoader` SDK modes, suppresses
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

interface RunnerState {
  readonly runnerId: symbol;
  readonly mountId: symbol;
  readonly prefix: string;
  hasUI: boolean | undefined;
  readonly ownedKeys: Set<string>;
  readonly ownedRawSessionIds: Set<string>;
  readonly subagentNamespacedSessionIds: Set<string>;
}

interface LgsvrSingletonState {
  runtime: LgsvrRuntime;
  activeSessions: Set<string>;
  uiSessions: Set<string>;
  mountedInstances: Set<symbol>;
  unstartedMounts: Set<symbol>;
  runners: Map<symbol, RunnerState>;
  uiOwnerByRawSessionId: Map<string, symbol>;
  rawSessionOwners: Map<string, Set<symbol>>;
  runnerByModelRegistry: WeakMap<object, symbol>;
  runnerBySessionManager: WeakMap<object, Map<string, symbol>>;
  runnerByMountHasUI: Map<string, symbol>;
  contextTokens: WeakMap<object, string>;
  nextSeq: number;
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    return false;
  }
  const proto: unknown = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function createSingletonState(testHost?: TestHostOverrides): LgsvrSingletonState {
  return {
    runtime: new LgsvrRuntime(undefined, testHost),
    activeSessions: new Set<string>(),
    uiSessions: new Set<string>(),
    mountedInstances: new Set<symbol>(),
    unstartedMounts: new Set<symbol>(),
    runners: new Map<symbol, RunnerState>(),
    uiOwnerByRawSessionId: new Map<string, symbol>(),
    rawSessionOwners: new Map<string, Set<symbol>>(),
    runnerByModelRegistry: new WeakMap<object, symbol>(),
    runnerBySessionManager: new WeakMap<object, Map<string, symbol>>(),
    runnerByMountHasUI: new Map<string, symbol>(),
    contextTokens: new WeakMap<object, string>(),
    nextSeq: 1,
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
  runnerId: symbol,
): void {
  let owners = state.rawSessionOwners.get(rawSid);
  if (owners === undefined) {
    owners = new Set<symbol>();
    state.rawSessionOwners.set(rawSid, owners);
  }
  owners.add(runnerId);
}

function unregisterRawSessionOwner(
  state: LgsvrSingletonState,
  rawSid: string,
  runnerId: symbol,
): boolean {
  if (state.uiOwnerByRawSessionId.get(rawSid) === runnerId) {
    state.uiOwnerByRawSessionId.delete(rawSid);
  }
  const owners = state.rawSessionOwners.get(rawSid);
  if (owners !== undefined) {
    owners.delete(runnerId);
    if (owners.size === 0) {
      state.rawSessionOwners.delete(rawSid);
      return true;
    }
    return false;
  }
  return !state.uiOwnerByRawSessionId.has(rawSid);
}

function resolveRunnerIdForCreate(
  state: LgsvrSingletonState,
  mountId: symbol,
  ctx: Partial<ExtensionContext> | undefined,
): symbol {
  const modelRegistry = ctx?.modelRegistry as unknown;
  if (modelRegistry !== null && typeof modelRegistry === 'object') {
    let id = state.runnerByModelRegistry.get(modelRegistry);
    if (id === undefined) {
      id = Symbol('pi-agy-lgsvr-runner');
      state.runnerByModelRegistry.set(modelRegistry, id);
    }
    return id;
  }

  const sessionManager = ctx?.sessionManager as unknown;
  if (sessionManager !== null && typeof sessionManager === 'object') {
    let perManager = state.runnerBySessionManager.get(sessionManager);
    if (perManager === undefined) {
      perManager = new Map<string, symbol>();
      state.runnerBySessionManager.set(sessionManager, perManager);
    }
    const subKey = `${String(mountId)}:${Boolean(ctx?.hasUI)}`;
    let id = perManager.get(subKey);
    if (id === undefined) {
      id = Symbol('pi-agy-lgsvr-runner');
      perManager.set(subKey, id);
    }
    return id;
  }

  const mountHasUiKey = `${String(mountId)}:${Boolean(ctx?.hasUI)}`;
  let id = state.runnerByMountHasUI.get(mountHasUiKey);
  if (id === undefined) {
    id = Symbol('pi-agy-lgsvr-runner');
    state.runnerByMountHasUI.set(mountHasUiKey, id);
  }
  return id;
}

function getOrCreateRunner(
  state: LgsvrSingletonState,
  mountId: symbol,
  ctx: Partial<ExtensionContext> | undefined,
): RunnerState {
  const runnerId = resolveRunnerIdForCreate(state, mountId, ctx);
  let runner = state.runners.get(runnerId);
  if (runner === undefined) {
    const seq = state.nextSeq;
    state.nextSeq += 1;
    runner = {
      runnerId,
      mountId,
      prefix: `runner:${seq}`,
      hasUI: typeof ctx?.hasUI === 'boolean' ? ctx.hasUI : undefined,
      ownedKeys: new Set<string>(),
      ownedRawSessionIds: new Set<string>(),
      subagentNamespacedSessionIds: new Set<string>(),
    };
    state.runners.set(runnerId, runner);
  } else if (typeof ctx?.hasUI === 'boolean') {
    runner.hasUI = ctx.hasUI;
  }
  return runner;
}

function findRunnerForShutdown(
  state: LgsvrSingletonState,
  mountId: symbol,
  ctx: Partial<ExtensionContext> | undefined,
): RunnerState | undefined {
  const modelRegistry = ctx?.modelRegistry as unknown;
  if (modelRegistry !== null && typeof modelRegistry === 'object') {
    const id = state.runnerByModelRegistry.get(modelRegistry);
    return id !== undefined ? state.runners.get(id) : undefined;
  }

  const sessionManager = ctx?.sessionManager as unknown;
  if (sessionManager !== null && typeof sessionManager === 'object') {
    const perManager = state.runnerBySessionManager.get(sessionManager);
    const id = perManager?.get(`${String(mountId)}:${Boolean(ctx?.hasUI)}`);
    return id !== undefined ? state.runners.get(id) : undefined;
  }

  if (typeof ctx?.hasUI === 'boolean') {
    const id = state.runnerByMountHasUI.get(`${String(mountId)}:${ctx.hasUI}`);
    if (id !== undefined) {
      const found = state.runners.get(id);
      if (found !== undefined) {
        return found;
      }
    }
    const matching: RunnerState[] = [];
    for (const r of state.runners.values()) {
      if (r.mountId === mountId && r.hasUI === ctx.hasUI) {
        matching.push(r);
      }
    }
    return matching.length === 1 ? matching[0] : undefined;
  }

  const fallbackId = state.runnerByMountHasUI.get(`${String(mountId)}:false`);
  if (fallbackId !== undefined) {
    const found = state.runners.get(fallbackId);
    if (found !== undefined) {
      return found;
    }
  }
  const onMount: RunnerState[] = [];
  for (const r of state.runners.values()) {
    if (r.mountId === mountId) {
      onMount.push(r);
    }
  }
  return onMount.length === 1 ? onMount[0] : undefined;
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

function resolveRunnerSessionKey(
  state: LgsvrSingletonState,
  runnerPrefix: string,
  ctx: Partial<ExtensionContext> | undefined,
): string {
  const rawId = extractRawSessionId(ctx);
  if (rawId !== undefined) {
    return `${runnerPrefix}:session:${rawId}`;
  }
  if (ctx && typeof ctx === 'object') {
    let token = state.contextTokens.get(ctx);
    if (token === undefined) {
      token = `ctx:${state.nextSeq}`;
      state.nextSeq += 1;
      state.contextTokens.set(ctx, token);
    }
    return `${runnerPrefix}:${token}`;
  }
  return `${runnerPrefix}:default`;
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
  const mountSeq = state.nextSeq;
  state.nextSeq += 1;
  const mountId = Symbol(`pi-agy-lgsvr-mount-${mountSeq}`);
  state.mountedInstances.add(mountId);
  state.unstartedMounts.add(mountId);

  const baseStreamSimple = createStreamSimple(runtime);
  const streamSimple: typeof baseStreamSimple = (model, context, options) => {
    // When `options.onPayload` is present (Pi AgentSession across both shared ModelRuntime
    // and shared ResourceLoader modes), `before_provider_request` resolves the exact calling
    // AgentSession runner via its own `ExtensionContext`.
    if (options?.onPayload !== undefined) {
      return baseStreamSimple(model, context, options);
    }

    let effectiveOptions = options;
    const incomingSid =
      typeof options?.sessionId === 'string' && options.sessionId.trim().length > 0
        ? options.sessionId.trim()
        : undefined;

    if (incomingSid !== undefined && state.mountedInstances.has(mountId)) {
      let mountNonUiRunner: RunnerState | undefined;
      let mountHasAnyUiRunner = false;
      const mountRunners: RunnerState[] = [];
      for (const r of state.runners.values()) {
        if (r.mountId === mountId) {
          mountRunners.push(r);
          if (r.hasUI === false) {
            mountNonUiRunner ??= r;
          } else {
            mountHasAnyUiRunner = true;
          }
        }
      }

      if (
        mountNonUiRunner !== undefined &&
        !mountHasAnyUiRunner &&
        state.uiOwnerByRawSessionId.has(incomingSid)
      ) {
        const namespacedSid = `${mountNonUiRunner.prefix}:${incomingSid}`;
        mountNonUiRunner.subagentNamespacedSessionIds.add(namespacedSid);
        effectiveOptions = {
          ...options,
          sessionId: namespacedSid,
        };
      } else if (mountRunners.length === 1) {
        const soleRunner = mountRunners[0]!;
        const uiOwner = state.uiOwnerByRawSessionId.get(incomingSid);
        if (uiOwner === undefined || uiOwner === soleRunner.runnerId) {
          soleRunner.ownedRawSessionIds.add(incomingSid);
          registerRawSessionOwner(state, incomingSid, soleRunner.runnerId);
          if (soleRunner.hasUI === true && uiOwner === undefined) {
            state.uiOwnerByRawSessionId.set(incomingSid, soleRunner.runnerId);
          }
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

  pi.on('before_provider_request', (event, ctx) => {
    if (ctx?.model?.provider !== PROVIDER_ID) {
      return undefined;
    }
    const payload = event?.payload;
    if (!isPlainRecord(payload)) {
      return undefined;
    }
    const rawPayloadSid = payload['sessionId'];
    if (typeof rawPayloadSid !== 'string' || rawPayloadSid.trim().length === 0) {
      return undefined;
    }

    state.unstartedMounts.delete(mountId);
    state.mountedInstances.add(mountId);
    const runner = getOrCreateRunner(state, mountId, ctx);

    const rawSid = rawPayloadSid.trim().replace(/^runner:\d+:/, '');
    let uiOwner = state.uiOwnerByRawSessionId.get(rawSid);
    if (ctx.hasUI === true && uiOwner === undefined) {
      state.uiOwnerByRawSessionId.set(rawSid, runner.runnerId);
      uiOwner = runner.runnerId;
    }

    let resolvedSid = rawSid;
    if (uiOwner !== undefined) {
      if (ctx.hasUI === true && uiOwner === runner.runnerId) {
        resolvedSid = rawSid;
        runner.ownedRawSessionIds.add(rawSid);
        registerRawSessionOwner(state, rawSid, runner.runnerId);
      } else {
        resolvedSid = `${runner.prefix}:${rawSid}`;
        runner.subagentNamespacedSessionIds.add(resolvedSid);
      }
    } else {
      runner.ownedRawSessionIds.add(rawSid);
      registerRawSessionOwner(state, rawSid, runner.runnerId);
    }

    payload['sessionId'] = resolvedSid;
    return {
      ...payload,
      sessionId: resolvedSid,
    };
  });

  pi.on('session_start', (_event, ctx) => {
    state.unstartedMounts.delete(mountId);
    state.mountedInstances.add(mountId);
    const runner = getOrCreateRunner(state, mountId, ctx);

    const rawSid = extractRawSessionId(ctx);
    if (rawSid !== undefined) {
      if (ctx?.hasUI === true) {
        for (const prevSid of runner.ownedRawSessionIds) {
          if (prevSid !== rawSid && state.uiOwnerByRawSessionId.get(prevSid) === runner.runnerId) {
            state.uiOwnerByRawSessionId.delete(prevSid);
          }
        }
        state.uiOwnerByRawSessionId.set(rawSid, runner.runnerId);
        runner.ownedRawSessionIds.add(rawSid);
        registerRawSessionOwner(state, rawSid, runner.runnerId);
      } else if (!state.uiOwnerByRawSessionId.has(rawSid)) {
        runner.ownedRawSessionIds.add(rawSid);
        registerRawSessionOwner(state, rawSid, runner.runnerId);
      }
    }

    const key = resolveRunnerSessionKey(state, runner.prefix, ctx);
    runner.ownedKeys.add(key);
    state.activeSessions.add(key);
    if (ctx?.hasUI !== false) {
      state.uiSessions.add(key);
    }
  });

  pi.on('session_shutdown', async (event, ctx) => {
    state.unstartedMounts.delete(mountId);
    const runner = findRunnerForShutdown(state, mountId, ctx);

    const releasedRawSids: string[] = [];
    let namespacedToReset: string[] = [];

    if (runner !== undefined) {
      state.runners.delete(runner.runnerId);
      for (const [k, id] of state.runnerByMountHasUI) {
        if (id === runner.runnerId) {
          state.runnerByMountHasUI.delete(k);
        }
      }

      const key = resolveRunnerSessionKey(state, runner.prefix, ctx);
      state.activeSessions.delete(key);
      state.uiSessions.delete(key);
      for (const ownedKey of runner.ownedKeys) {
        state.activeSessions.delete(ownedKey);
        state.uiSessions.delete(ownedKey);
      }
      runner.ownedKeys.clear();

      const ctxRawSid = extractRawSessionId(ctx);
      if (ctxRawSid !== undefined) {
        const uiOwner = state.uiOwnerByRawSessionId.get(ctxRawSid);
        if (uiOwner === undefined || uiOwner === runner.runnerId) {
          runner.ownedRawSessionIds.add(ctxRawSid);
        }
      }

      for (const rawSid of runner.ownedRawSessionIds) {
        if (unregisterRawSessionOwner(state, rawSid, runner.runnerId)) {
          releasedRawSids.push(rawSid);
        }
      }
      runner.ownedRawSessionIds.clear();

      namespacedToReset = Array.from(runner.subagentNamespacedSessionIds);
      runner.subagentNamespacedSessionIds.clear();
    }

    let mountHasRemainingRunners = false;
    for (const r of state.runners.values()) {
      if (r.mountId === mountId) {
        mountHasRemainingRunners = true;
        break;
      }
    }
    if (!mountHasRemainingRunners && !state.unstartedMounts.has(mountId)) {
      state.mountedInstances.delete(mountId);
    }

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

    const hasRemainingSiblings =
      state.uiSessions.size > 0 ||
      state.activeSessions.size > 0 ||
      state.runners.size > 0 ||
      state.mountedInstances.size > 0;

    // Non-UI subagent shutdown must never dispose the shared runtime while any UI session,
    // sibling active session/runner/mount, active turn, or parked session exists (Spec §3.8.B).
    if (ctx?.hasUI === false) {
      if (releasedRawSids.length > 0) {
        await Promise.all(
          releasedRawSids.map((sid) => runtime.teardownSessionTurn(sid).catch(() => undefined)),
        );
      }
      const status = runtime.getStatus();
      if (hasRemainingSiblings || status.activeTurnCount > 0 || status.parkedSessionCount > 0) {
        return;
      }
    }

    if ((reason === 'quit' || reason === undefined) && !hasRemainingSiblings) {
      state.mountedInstances.clear();
      state.unstartedMounts.clear();
      state.runners.clear();
      state.runnerByMountHasUI.clear();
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
