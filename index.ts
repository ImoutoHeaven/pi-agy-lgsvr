/// <reference types="node" />

/**
 * L5 Pi Coding Agent extension composition root (Spec §2.2, §3.8.B).
 *
 * Strictly L5: imports ONLY from L0 (`./src/types.ts`), L3 (`./src/runtime.ts`),
 * L3.5 (`./src/daemon.ts`), L4 (`./src/pi-adapter.ts`), `@earendil-works/pi-coding-agent`,
 * and Node built-ins.
 *
 * Guarantees zero network / server-spawn I/O at cold startup (`models: toProviderModelConfigs(runtime.peekCachedModels())`),
 * shares a single `LgsvrRuntime` across `/reload` and in-process subagents via
 * `globalThis[Symbol.for('pi-agy-lgsvr.singleton')]` in production, lazily activates
 * mounts and prunes invalidated SDK `AgentSession.dispose()` runners, matches
 * `before_provider_request` via `LGSVR_TURN_PAYLOAD_BRAND` (supporting virtual models
 * while ignoring cross-provider payloads and skipping ephemeral compaction ownership),
 * suppresses redundant cache-warming turns, and provides `/agy-lgsvr` commands.
 */

import { AsyncLocalStorage } from 'node:async_hooks';
import { BorderedLoader } from '@earendil-works/pi-coding-agent';
import type {
  ExtensionAPI,
  ExtensionCommandContext,
  ExtensionContext,
  ProviderConfig,
} from '@earendil-works/pi-coding-agent';
import { DaemonRuntimeClient } from './src/daemon.ts';
import {
  createRefreshModels,
  createStreamSimple,
  LGSVR_TURN_PAYLOAD_BRAND,
  PROVIDER_API,
  PROVIDER_API_KEY,
  PROVIDER_BASE_URL,
  PROVIDER_ID,
  toProviderModelConfigs,
} from './src/pi-adapter.ts';
import { LgsvrRuntime } from './src/runtime.ts';
import { isPlainRecord, redactSecrets, reportError } from './src/types.ts';
import type {
  CatalogModel,
  RuntimeLike,
  RuntimeStatus,
  TestHostOverrides,
} from './src/types.ts';

export { PROVIDER_API, PROVIDER_ID };

const SINGLETON_KEY = Symbol.for('pi-agy-lgsvr.singleton');
const QUOTA_STATUS_KEY = 'agy-lgsvr-quota';
const lgsvrOnPayloadAls = new AsyncLocalStorage<LgsvrSingletonState>();
const COMMAND_NAME = 'agy-lgsvr';
const SUBCOMMANDS = ['status', 'quota', 'refresh', 'models', 'reset', 'help'] as const;

const COMMAND_USAGE = [
  'Usage: /agy-lgsvr <subcommand>',
  '  status                   Show runtime, server, MCP bridge, and live session status',
  '  quota [remaining|used]   Display live model quota (persists mode; default: remaining)',
  '  refresh                  Force-refresh live model catalog from language_server.exe',
  '  models                   List available models and capabilities',
  '  reset [sessionId|--all]  Reset current/specified session (or --all on connected daemons)',
  '  help                     Show this help message',
].join('\n');

interface RunnerState {
  readonly runnerId: symbol;
  readonly mountId: symbol;
  readonly prefix: string;
  hasUI: boolean | undefined;
  ctxProbe: Partial<ExtensionContext> | undefined;
  readonly ownedKeys: Set<string>;
  readonly ownedRawSessionIds: Set<string>;
  readonly subagentNamespacedSessionIds: Set<string>;
}

interface DetachedRunnerCleanupBatch {
  namespacedToReset: string[];
  releasedRawSids: string[];
}

interface LgsvrSingletonState {
  runtime: RuntimeLike;
  localActiveTurns: number;
  activeSessions: Set<string>;
  uiSessions: Set<string>;
  mountedInstances: Set<symbol>;
  mountTeardowns: Map<symbol, () => void>;
  runners: Map<symbol, RunnerState>;
  uiOwnerByRawSessionId: Map<string, symbol>;
  rawSessionOwners: Map<string, Set<symbol>>;
  runnerByModelRegistry: WeakMap<object, symbol>;
  runnerBySessionManager: WeakMap<object, Map<string, symbol>>;
  runnerByMountHasUI: Map<string, symbol>;
  contextTokens: WeakMap<object, string>;
  lgsvrPayloads: WeakSet<object>;
  warnedQuotaKeys: Set<string>;
  lastRegisteredMountId: symbol | undefined;
  nextSeq: number;
}

function createSingletonState(testHost?: TestHostOverrides): LgsvrSingletonState {
  return {
    runtime:
      testHost !== undefined
        ? new LgsvrRuntime(undefined, testHost)
        : new DaemonRuntimeClient(undefined),
    localActiveTurns: 0,
    activeSessions: new Set<string>(),
    uiSessions: new Set<string>(),
    mountedInstances: new Set<symbol>(),
    mountTeardowns: new Map<symbol, () => void>(),
    runners: new Map<symbol, RunnerState>(),
    uiOwnerByRawSessionId: new Map<string, symbol>(),
    rawSessionOwners: new Map<string, Set<symbol>>(),
    runnerByModelRegistry: new WeakMap<object, symbol>(),
    runnerBySessionManager: new WeakMap<object, Map<string, symbol>>(),
    runnerByMountHasUI: new Map<string, symbol>(),
    contextTokens: new WeakMap<object, string>(),
    lgsvrPayloads: new WeakSet<object>(),
    warnedQuotaKeys: new Set<string>(),
    lastRegisteredMountId: undefined,
    nextSeq: 1,
  };
}

function brandLgsvrPayload<T extends Record<string, unknown>>(
  state: LgsvrSingletonState,
  payload: T,
): T {
  Object.defineProperty(payload, LGSVR_TURN_PAYLOAD_BRAND, {
    value: true,
    enumerable: false,
    configurable: true,
  });
  state.lgsvrPayloads.add(payload);
  return payload;
}

function isLgsvrTurnPayloadShape(payload: Record<string, unknown>): boolean {
  return (
    typeof payload['ephemeral'] === 'boolean' &&
    typeof payload['modelId'] === 'string' &&
    typeof payload['systemPrompt'] === 'string' &&
    Array.isArray(payload['tools']) &&
    Array.isArray(payload['messages'])
  );
}

function isBrandedLgsvrPayload(
  state: LgsvrSingletonState,
  payload: unknown,
): payload is Record<string, unknown> {
  if (!isPlainRecord(payload)) {
    return false;
  }
  return (
    (payload as unknown as Record<symbol, unknown>)[LGSVR_TURN_PAYLOAD_BRAND] === true ||
    state.lgsvrPayloads.has(payload) ||
    (lgsvrOnPayloadAls.getStore() === state && isLgsvrTurnPayloadShape(payload))
  );
}

function isRunnerContextInvalidated(probe: Partial<ExtensionContext> | undefined): boolean {
  if (!probe || typeof probe !== 'object') {
    return false;
  }
  try {
    void probe.hasUI;
    return false;
  } catch {
    return true;
  }
}

function isInvalidatedExtensionApiError(err: unknown): boolean {
  if (!(err instanceof Error)) {
    return false;
  }
  const msg = err.message;
  return (
    msg.includes('stale after session replacement or reload') ||
    msg.includes('API is no longer active')
  );
}

function readCtxHasUI(ctx: Partial<ExtensionContext> | undefined): boolean | undefined {
  if (!ctx || typeof ctx !== 'object') {
    return undefined;
  }
  try {
    return typeof ctx.hasUI === 'boolean' ? ctx.hasUI : undefined;
  } catch {
    return undefined;
  }
}

function readCtxModelRegistry(ctx: Partial<ExtensionContext> | undefined): object | undefined {
  if (!ctx || typeof ctx !== 'object') {
    return undefined;
  }
  try {
    const mr = ctx.modelRegistry as unknown;
    return mr !== null && typeof mr === 'object' ? mr : undefined;
  } catch {
    return undefined;
  }
}

function readCtxSessionManager(
  ctx: Partial<ExtensionContext> | undefined,
): ExtensionContext['sessionManager'] | undefined {
  if (!ctx || typeof ctx !== 'object') {
    return undefined;
  }
  try {
    const sm = ctx.sessionManager;
    return sm && typeof sm === 'object' ? sm : undefined;
  } catch {
    return undefined;
  }
}

function extractRawSessionId(ctx: Partial<ExtensionContext> | undefined): string | undefined {
  const sessionManager = readCtxSessionManager(ctx);
  if (sessionManager && typeof sessionManager.getSessionId === 'function') {
    try {
      const rawId = sessionManager.getSessionId();
      if (typeof rawId === 'string' && rawId.trim().length > 0) {
        return rawId.trim();
      }
    } catch (err) {
      if (!isRunnerContextInvalidated(ctx)) reportError('extension: read session id', err);
      return undefined;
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
  const modelRegistry = readCtxModelRegistry(ctx);
  if (modelRegistry !== undefined) {
    let id = state.runnerByModelRegistry.get(modelRegistry);
    if (id === undefined) {
      id = Symbol('pi-agy-lgsvr-runner');
      state.runnerByModelRegistry.set(modelRegistry, id);
    }
    return id;
  }

  const hasUI = Boolean(readCtxHasUI(ctx));
  const sessionManager = readCtxSessionManager(ctx) as unknown as object | undefined;
  if (sessionManager !== undefined) {
    let perManager = state.runnerBySessionManager.get(sessionManager);
    if (perManager === undefined) {
      perManager = new Map<string, symbol>();
      state.runnerBySessionManager.set(sessionManager, perManager);
    }
    const subKey = `${String(mountId)}:${hasUI}`;
    let id = perManager.get(subKey);
    if (id === undefined) {
      id = Symbol('pi-agy-lgsvr-runner');
      perManager.set(subKey, id);
    }
    return id;
  }

  const mountHasUiKey = `${String(mountId)}:${hasUI}`;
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
  const hasUI = readCtxHasUI(ctx);
  let runner = state.runners.get(runnerId);
  if (runner === undefined) {
    const seq = state.nextSeq;
    state.nextSeq += 1;
    runner = {
      runnerId,
      mountId,
      prefix: `runner:${seq}`,
      hasUI,
      ctxProbe: ctx && typeof ctx === 'object' ? ctx : undefined,
      ownedKeys: new Set<string>(),
      ownedRawSessionIds: new Set<string>(),
      subagentNamespacedSessionIds: new Set<string>(),
    };
    state.runners.set(runnerId, runner);
  } else {
    if (hasUI !== undefined) {
      runner.hasUI = hasUI;
    }
    if (ctx && typeof ctx === 'object') {
      runner.ctxProbe = ctx;
    }
  }
  return runner;
}

function findRunnerForShutdown(
  state: LgsvrSingletonState,
  mountId: symbol,
  ctx: Partial<ExtensionContext> | undefined,
): RunnerState | undefined {
  const modelRegistry = readCtxModelRegistry(ctx);
  if (modelRegistry !== undefined) {
    const id = state.runnerByModelRegistry.get(modelRegistry);
    return id !== undefined ? state.runners.get(id) : undefined;
  }

  const hasUI = readCtxHasUI(ctx);
  const sessionManager = readCtxSessionManager(ctx) as unknown as object | undefined;
  if (sessionManager !== undefined) {
    const perManager = state.runnerBySessionManager.get(sessionManager);
    const id = perManager?.get(`${String(mountId)}:${Boolean(hasUI)}`);
    return id !== undefined ? state.runners.get(id) : undefined;
  }

  if (hasUI !== undefined) {
    const id = state.runnerByMountHasUI.get(`${String(mountId)}:${hasUI}`);
    if (id !== undefined) {
      const found = state.runners.get(id);
      if (found !== undefined) {
        return found;
      }
    }
    const matching: RunnerState[] = [];
    for (const r of state.runners.values()) {
      if (r.mountId === mountId && r.hasUI === hasUI) {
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

function syncMountLiveness(state: LgsvrSingletonState, targetMountId: symbol): void {
  for (const r of state.runners.values()) {
    if (r.mountId === targetMountId) {
      return;
    }
  }
  state.mountedInstances.delete(targetMountId);
  const teardown = state.mountTeardowns.get(targetMountId);
  if (teardown !== undefined) {
    state.mountTeardowns.delete(targetMountId);
    teardown();
  }
}

function detachRunnerFromState(
  state: LgsvrSingletonState,
  runner: RunnerState,
  ctx?: Partial<ExtensionContext>,
): DetachedRunnerCleanupBatch {
  state.runners.delete(runner.runnerId);
  for (const [k, id] of state.runnerByMountHasUI) {
    if (id === runner.runnerId) {
      state.runnerByMountHasUI.delete(k);
    }
  }

  if (ctx !== undefined) {
    const key = resolveRunnerSessionKey(state, runner.prefix, ctx);
    state.activeSessions.delete(key);
    state.uiSessions.delete(key);
  }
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

  const releasedRawSids: string[] = [];
  for (const rawSid of runner.ownedRawSessionIds) {
    if (unregisterRawSessionOwner(state, rawSid, runner.runnerId)) {
      releasedRawSids.push(rawSid);
    }
  }
  runner.ownedRawSessionIds.clear();

  const namespacedToReset = Array.from(runner.subagentNamespacedSessionIds);
  runner.subagentNamespacedSessionIds.clear();

  syncMountLiveness(state, runner.mountId);

  return { namespacedToReset, releasedRawSids };
}

function detachStaleRunnersSync(state: LgsvrSingletonState): DetachedRunnerCleanupBatch {
  const staleRunners: RunnerState[] = [];
  for (const runner of state.runners.values()) {
    if (isRunnerContextInvalidated(runner.ctxProbe)) {
      staleRunners.push(runner);
    }
  }

  const namespacedToReset: string[] = [];
  const releasedRawSids: string[] = [];
  for (const runner of staleRunners) {
    const detached = detachRunnerFromState(state, runner);
    namespacedToReset.push(...detached.namespacedToReset);
    releasedRawSids.push(...detached.releasedRawSids);
  }

  return { namespacedToReset, releasedRawSids };
}

function startDetachedRunnerCleanup(
  runtime: RuntimeLike,
  batch: DetachedRunnerCleanupBatch,
  options?: { teardownRawSids?: boolean },
): Promise<void> {
  const tasks: Promise<unknown>[] = [];
  if (options?.teardownRawSids !== false && batch.releasedRawSids.length > 0) {
    for (const sid of batch.releasedRawSids) {
      tasks.push(
        runtime.teardownSessionTurn(sid).catch((err) => reportError('extension: teardown released session', err)),
      );
    }
  }
  if (batch.namespacedToReset.length > 0) {
    for (const sid of batch.namespacedToReset) {
      tasks.push(
        runtime.resetSession(sid).catch((err) => reportError('extension: reset released session', err)),
      );
    }
  }
  return tasks.length > 0 ? Promise.all(tasks).then(() => undefined) : Promise.resolve();
}

function pruneStaleRunners(state: LgsvrSingletonState): Promise<void> {
  const batch = detachStaleRunnersSync(state);
  return startDetachedRunnerCleanup(state.runtime, batch);
}

function clearAllSingletonTracking(state: LgsvrSingletonState): void {
  const teardowns = Array.from(state.mountTeardowns.values());
  state.mountTeardowns.clear();
  for (const teardown of teardowns) {
    teardown();
  }
  state.activeSessions.clear();
  state.uiSessions.clear();
  state.mountedInstances.clear();
  state.runners.clear();
  state.runnerByMountHasUI.clear();
  state.uiOwnerByRawSessionId.clear();
  state.rawSessionOwners.clear();
  state.warnedQuotaKeys.clear();
  state.lastRegisteredMountId = undefined;
}

function resolveRunnerOwnedSessionIdForTeardown(
  state: LgsvrSingletonState,
  mountId: symbol,
  ctx: Partial<ExtensionContext> | undefined,
): string | undefined {
  const rawSid = extractRawSessionId(ctx);
  if (rawSid === undefined) {
    return undefined;
  }
  const runner = findRunnerForShutdown(state, mountId, ctx);
  const hasUI = readCtxHasUI(ctx);

  if (runner !== undefined) {
    const namespacedSid = `${runner.prefix}:${rawSid}`;
    if (runner.subagentNamespacedSessionIds.has(namespacedSid)) {
      return namespacedSid;
    }
    const uiOwner = state.uiOwnerByRawSessionId.get(rawSid);
    if (uiOwner !== undefined && uiOwner !== runner.runnerId) {
      return namespacedSid;
    }
    if (runner.ownedRawSessionIds.has(rawSid) || uiOwner === runner.runnerId) {
      return rawSid;
    }
    if (hasUI === false || runner.hasUI === false) {
      return undefined;
    }
    return rawSid;
  }

  if (hasUI === false) {
    return undefined;
  }
  return state.uiOwnerByRawSessionId.has(rawSid) ? undefined : rawSid;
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

function collectTrackedSessionIds(
  state: LgsvrSingletonState,
  ctx?: Partial<ExtensionContext>,
): string[] {
  const ids = new Set<string>();
  for (const runner of state.runners.values()) {
    for (const sid of runner.ownedRawSessionIds) {
      ids.add(sid);
    }
    for (const sid of runner.subagentNamespacedSessionIds) {
      ids.add(sid);
    }
  }
  const ctxSid = extractRawSessionId(ctx);
  if (ctxSid !== undefined) {
    ids.add(ctxSid);
  }
  return Array.from(ids);
}

function formatRuntimeStatus(status: RuntimeStatus): string {
  const lines = [
    'antigravity-lgsvr status:',
    `- running: ${status.running ? 'yes' : 'no'}${status.disposed ? ' (disposed)' : ''}`,
  ];

  if (status.daemon !== undefined) {
    const activeDaemons =
      status.daemon.activeDaemonCount !== undefined && status.daemon.activeDaemonCount > 1
        ? `, activeDaemons=${status.daemon.activeDaemonCount}`
        : '';
    lines.push(
      `- daemon: pid=${status.daemon.pid}, port=${status.daemon.port}, toolsetKey=${status.daemon.toolsetKey}, leaseCount=${status.daemon.leaseCount}${activeDaemons}`,
    );
  }

  lines.push(
    `- server: ${status.serverBaseUrl ?? 'not started'}`,
    `- mcpBridge: ${status.mcpUrl ?? 'not started'}`,
    `- liveSessions: ${status.liveSessionCount} (parked: ${status.parkedSessionCount})`,
    `- activeTurns: ${status.activeTurnCount}`,
    `- cachedModels: ${status.cachedModelCount}`,
  );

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

type LoaderOutcome<T> =
  | { status: 'ok'; value: T }
  | { status: 'canceled' }
  | { status: 'error'; error: unknown };

async function runWithLoader<T>(
  ctx: ExtensionCommandContext,
  label: string,
  run: (signal?: AbortSignal) => Promise<T>,
): Promise<{ canceled: true } | { canceled: false; value: T }> {
  if (ctx?.hasUI === true && typeof ctx?.ui?.custom === 'function') {
    const outcome = await ctx.ui.custom<LoaderOutcome<T>>((tui, theme, _kb, done) => {
      const loader = new BorderedLoader(tui, theme, label);
      let settled = false;
      const finish = (res: LoaderOutcome<T>): void => {
        if (settled) {
          return;
        }
        settled = true;
        done(res);
      };
      loader.onAbort = () => finish({ status: 'canceled' });
      void run(loader.signal).then(
        (value) =>
          finish(loader.signal.aborted ? { status: 'canceled' } : { status: 'ok', value }),
        (error: unknown) =>
          finish(loader.signal.aborted ? { status: 'canceled' } : { status: 'error', error }),
      );
      return loader;
    });
    if (!outcome || outcome.status === 'canceled') {
      return { canceled: true };
    }
    if (outcome.status === 'error') {
      throw outcome.error;
    }
    return { canceled: false, value: outcome.value };
  }
  return { canceled: false, value: await run() };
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
  const isolatedState = testHost !== undefined ? createSingletonState(testHost) : undefined;
  const getState = (): LgsvrSingletonState =>
    isolatedState !== undefined ? isolatedState : acquireExtensionState();

  const initialState = getState();
  const mountSeq = initialState.nextSeq;
  initialState.nextSeq += 1;
  const mountId = Symbol(`pi-agy-lgsvr-mount-${mountSeq}`);
  let mountShutDown = false;

  const streamSimple: NonNullable<ProviderConfig['streamSimple']> = (model, context, options) => {
    const state = getState();
    const baseStreamSimple = createStreamSimple(state.runtime);
    const staleBatch = detachStaleRunnersSync(state);
    void startDetachedRunnerCleanup(state.runtime, staleBatch);

    let effectiveOptions = options;

    // When `options.onPayload` is present (Pi AgentSession across both shared ModelRuntime
    // and shared ResourceLoader modes, including virtual models), record payload identity in
    // `state.lgsvrPayloads` and let `before_provider_request` resolve the calling runner.
    if (options?.onPayload !== undefined) {
      const origOnPayload = options.onPayload;
      effectiveOptions = {
        ...options,
        onPayload: (payload, payloadModel) => {
          if (isPlainRecord(payload)) {
            brandLgsvrPayload(state, payload);
          }
          return lgsvrOnPayloadAls.run(state, () => origOnPayload(payload, payloadModel));
        },
      };
    } else {
      const incomingSid =
        typeof options?.sessionId === 'string' && options.sessionId.trim().length > 0
          ? options.sessionId.trim()
          : undefined;
      const isEphemeralOption =
        options?.cacheRetention === 'none' || options?.disableContinuation === true;

      if (!mountShutDown) {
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

        if (mountRunners.length > 0) {
          state.mountedInstances.add(mountId);
        }

        if (incomingSid !== undefined) {
          if (
            mountNonUiRunner !== undefined &&
            !mountHasAnyUiRunner &&
            state.uiOwnerByRawSessionId.has(incomingSid)
          ) {
            const namespacedSid = `${mountNonUiRunner.prefix}:${incomingSid}`;
            if (!isEphemeralOption) {
              mountNonUiRunner.subagentNamespacedSessionIds.add(namespacedSid);
            }
            effectiveOptions = {
              ...options,
              sessionId: namespacedSid,
            };
          } else if (!isEphemeralOption && mountRunners.length === 1) {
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
      }
    }

    state.localActiveTurns += 1;
    let stream: ReturnType<typeof baseStreamSimple>;
    try {
      stream = baseStreamSimple(model, context, effectiveOptions);
    } catch (err) {
      state.localActiveTurns = Math.max(0, state.localActiveTurns - 1);
      throw err;
    }
    const releaseLocalTurn = (): void => {
      state.localActiveTurns = Math.max(0, state.localActiveTurns - 1);
    };
    void stream.result().then(releaseLocalTurn, releaseLocalTurn);
    return stream;
  };

  const refreshModels: NonNullable<ProviderConfig['refreshModels']> = (context) =>
    createRefreshModels(getState().runtime)(context);

  const initialProviderModels = toProviderModelConfigs(initialState.runtime.peekCachedModels());

  const baseProviderConfig: ProviderConfig = {
    name: 'Antigravity Language Server',
    api: PROVIDER_API,
    baseUrl: PROVIDER_BASE_URL,
    apiKey: PROVIDER_API_KEY,
    models: initialProviderModels,
    streamSimple,
    refreshModels,
  };

  let lastRegisteredModelsKey = JSON.stringify(initialProviderModels);
  let registerCount = 0;
  const registerProviderModels = (models: readonly CatalogModel[], force = false): void => {
    const providerModels = toProviderModelConfigs(models);
    const nextKey = JSON.stringify(providerModels);
    if (!force && nextKey === lastRegisteredModelsKey) {
      return;
    }
    pi.registerProvider(PROVIDER_ID, {
      ...baseProviderConfig,
      models: providerModels,
    });
    lastRegisteredModelsKey = nextKey;
    registerCount += 1;
    getState().lastRegisteredMountId = mountId;
  };
  pi.registerProvider(PROVIDER_ID, baseProviderConfig);
  initialState.lastRegisteredMountId = mountId;

  let unsubscribeModels: (() => void) | undefined;
  let subscribedState: LgsvrSingletonState | undefined;

  const teardownModelSubscription = (): void => {
    const prevState = subscribedState;
    subscribedState = undefined;
    if (prevState !== undefined && prevState.mountTeardowns.get(mountId) === teardownModelSubscription) {
      prevState.mountTeardowns.delete(mountId);
    }
    if (unsubscribeModels !== undefined) {
      const fn = unsubscribeModels;
      unsubscribeModels = undefined;
      fn();
    }
  };

  const ensureModelSubscription = (targetState: LgsvrSingletonState): void => {
    if (mountShutDown) {
      return;
    }
    if (unsubscribeModels !== undefined && subscribedState === targetState) {
      targetState.mountTeardowns.set(mountId, teardownModelSubscription);
      return;
    }
    teardownModelSubscription();
    subscribedState = targetState;
    targetState.mountTeardowns.set(mountId, teardownModelSubscription);
    unsubscribeModels = targetState.runtime.onModelsChanged((models) => {
      if (mountShutDown || unsubscribeModels === undefined) {
        teardownModelSubscription();
        return;
      }
      const staleBatch = detachStaleRunnersSync(targetState);
      void startDetachedRunnerCleanup(targetState.runtime, staleBatch);
      if (mountShutDown || unsubscribeModels === undefined) {
        return;
      }
      try {
        // Side-effect-free liveness probe so disposed cold mounts unsubscribe even on unchanged catalogs.
        if (typeof pi.getFlag === 'function') {
          pi.getFlag('__pi_agy_lgsvr_liveness_probe__');
        }
        registerProviderModels(models);
      } catch (err) {
        if (isInvalidatedExtensionApiError(err)) {
          teardownModelSubscription();
          return;
        }
        throw err;
      }
    });
  };

  ensureModelSubscription(initialState);

  const updateQuotaStatus = (ctx: Partial<ExtensionContext> | undefined): void => {
    if (!ctx || typeof ctx !== 'object' || isRunnerContextInvalidated(ctx)) {
      return;
    }
    if (readCtxHasUI(ctx) === false) {
      return;
    }
    const ui = ctx.ui;
    if (!ui || typeof ui.setStatus !== 'function') {
      return;
    }
    const model = ctx.model;
    if (model?.provider !== PROVIDER_ID) {
      ui.setStatus(QUOTA_STATUS_KEY, undefined);
      return;
    }
    const pill = getState().runtime.getQuotaStatusPill(model.id);
    ui.setStatus(QUOTA_STATUS_KEY, pill?.text);
  };

  pi.on('before_provider_request', (event, ctx) => {
    const state = getState();
    const payload = event?.payload;
    if (!isBrandedLgsvrPayload(state, payload)) {
      return undefined;
    }

    const staleBatch = detachStaleRunnersSync(state);
    void startDetachedRunnerCleanup(state.runtime, staleBatch);

    const rawPayloadSid = payload['sessionId'];
    if (typeof rawPayloadSid !== 'string' || rawPayloadSid.trim().length === 0) {
      return undefined;
    }

    mountShutDown = false;
    state.mountedInstances.add(mountId);
    ensureModelSubscription(state);
    const runner = getOrCreateRunner(state, mountId, ctx);
    const hasUI = readCtxHasUI(ctx);
    const isEphemeral = payload['ephemeral'] === true;

    const rawSid = rawPayloadSid.trim().replace(/^runner:\d+:/, '');
    let uiOwner = state.uiOwnerByRawSessionId.get(rawSid);
    if (!isEphemeral && hasUI === true && uiOwner === undefined) {
      state.uiOwnerByRawSessionId.set(rawSid, runner.runnerId);
      uiOwner = runner.runnerId;
    }

    let resolvedSid = rawSid;
    if (uiOwner !== undefined) {
      if (hasUI === true && uiOwner === runner.runnerId) {
        resolvedSid = rawSid;
        if (!isEphemeral) {
          runner.ownedRawSessionIds.add(rawSid);
          registerRawSessionOwner(state, rawSid, runner.runnerId);
        }
      } else {
        resolvedSid = `${runner.prefix}:${rawSid}`;
        if (!isEphemeral) {
          runner.subagentNamespacedSessionIds.add(resolvedSid);
        }
      }
    } else if (!isEphemeral) {
      runner.ownedRawSessionIds.add(rawSid);
      registerRawSessionOwner(state, rawSid, runner.runnerId);
    }

    payload['sessionId'] = resolvedSid;
    return brandLgsvrPayload(state, {
      ...payload,
      sessionId: resolvedSid,
    });
  });

  pi.on('session_start', (_event, ctx) => {
    const state = getState();
    const staleBatch = detachStaleRunnersSync(state);
    void startDetachedRunnerCleanup(state.runtime, staleBatch);

    mountShutDown = false;
    state.mountedInstances.add(mountId);
    ensureModelSubscription(state);
    const runner = getOrCreateRunner(state, mountId, ctx);
    const hasUI = readCtxHasUI(ctx);

    const rawSid = extractRawSessionId(ctx);
    if (rawSid !== undefined) {
      if (hasUI === true) {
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
    if (hasUI !== false) {
      state.uiSessions.add(key);
    }

    updateQuotaStatus(ctx);
  });

  pi.on('model_select', (_event, ctx) => {
    updateQuotaStatus(ctx);
  });

  pi.on('agent_settled', (_event, ctx) => {
    if (
      !ctx ||
      typeof ctx !== 'object' ||
      readCtxHasUI(ctx) !== true ||
      isRunnerContextInvalidated(ctx)
    ) {
      return;
    }
    if (ctx.model?.provider !== PROVIDER_ID) {
      return;
    }
    const state = getState();
    const runtime = state.runtime;
    if (!runtime.getStatus().running) {
      return;
    }

    void runtime
      .getQuota({ force: false })
      .then((quota) => {
        if (isRunnerContextInvalidated(ctx) || ctx.model?.provider !== PROVIDER_ID) {
          return;
        }
        updateQuotaStatus(ctx);

        const activeModelId = ctx.model.id;
        const pill = runtime.getQuotaStatusPill(activeModelId);
        if (!pill || pill.level === 'normal') {
          return;
        }

        const matchedModel = quota.models.find(
          (m) =>
            m.id === activeModelId ||
            m.modelEnum === activeModelId ||
            (m.rawVariantsById !== undefined && Object.hasOwn(m.rawVariantsById, activeModelId)) ||
            Object.values(m.effortVariants ?? {}).includes(activeModelId),
        );
        const canonicalModelId = matchedModel?.id ?? activeModelId;
        const resetKey = matchedModel?.quota?.resetTime ?? 'unknown';
        const warn20Key = `${canonicalModelId}|${resetKey}|20`;
        const warn5Key = `${canonicalModelId}|${resetKey}|5`;

        if (pill.remainingPct <= 5) {
          state.warnedQuotaKeys.add(warn20Key);
          if (!state.warnedQuotaKeys.has(warn5Key)) {
            state.warnedQuotaKeys.add(warn5Key);
            if (typeof ctx.ui?.notify === 'function') {
              ctx.ui.notify(
                `${matchedModel?.name ?? canonicalModelId} quota critically low (${pill.remainingPct}% remaining)`,
                'error',
              );
            }
          }
          return;
        }

        if (pill.remainingPct <= 20 && !state.warnedQuotaKeys.has(warn20Key)) {
          state.warnedQuotaKeys.add(warn20Key);
          if (typeof ctx.ui?.notify === 'function') {
            ctx.ui.notify(
              `${matchedModel?.name ?? canonicalModelId} quota low (${pill.remainingPct}% remaining)`,
              'warning',
            );
          }
        }
      })
      .catch((err) => reportError('extension: refresh quota', err));
  });

  const handleSessionBoundaryTeardown = async (
    _event: unknown,
    ctx: ExtensionContext,
  ): Promise<void> => {
    const state = getState();
    const resolvedSid = resolveRunnerOwnedSessionIdForTeardown(state, mountId, ctx);
    if (resolvedSid !== undefined) {
      await state.runtime
        .teardownSessionTurn(resolvedSid)
        .catch((err) => reportError('extension: teardown session', err));
    }
  };

  pi.on('session_tree', handleSessionBoundaryTeardown);
  pi.on('session_compact', handleSessionBoundaryTeardown);

  pi.on('session_shutdown', async (event, ctx) => {
    const state = getState();
    await pruneStaleRunners(state);

    const runner = findRunnerForShutdown(state, mountId, ctx);
    const detachedBatch: DetachedRunnerCleanupBatch =
      runner !== undefined
        ? detachRunnerFromState(state, runner, ctx)
        : { namespacedToReset: [], releasedRawSids: [] };

    syncMountLiveness(state, mountId);

    const reason = event?.reason;
    const isReplacementOrReload =
      reason === 'new' || reason === 'resume' || reason === 'fork' || reason === 'reload';

    if (!isReplacementOrReload && !state.mountedInstances.has(mountId)) {
      mountShutDown = true;
    }

    if (reason === 'reload' || mountShutDown || !state.mountedInstances.has(mountId)) {
      teardownModelSubscription();
    }

    if (isReplacementOrReload) {
      await startDetachedRunnerCleanup(state.runtime, detachedBatch, {
        teardownRawSids: reason !== 'reload',
      });
      return;
    }

    const hasUI = readCtxHasUI(ctx);

    if (hasUI === false) {
      await startDetachedRunnerCleanup(state.runtime, detachedBatch, { teardownRawSids: true });
      const hasRemainingSiblings =
        state.uiSessions.size > 0 ||
        state.activeSessions.size > 0 ||
        state.runners.size > 0 ||
        state.mountedInstances.size > 0;
      const status = state.runtime.getStatus();
      // In daemon mode, ignore daemon-wide parkedSessionCount/activeTurnCount so
      // headless child processes release their lease when local work is done.
      const hasActiveWork =
        status.daemon !== undefined
          ? state.localActiveTurns > 0
          : status.activeTurnCount > 0 || status.parkedSessionCount > 0;
      if (hasRemainingSiblings || hasActiveWork) {
        return;
      }
      if (reason === 'quit' || reason === undefined) {
        clearAllSingletonTracking(state);
        await state.runtime.dispose();
      }
      return;
    }

    if (
      (reason === 'quit' || reason === undefined) &&
      state.uiSessions.size === 0 &&
      state.activeSessions.size === 0
    ) {
      await startDetachedRunnerCleanup(state.runtime, detachedBatch, { teardownRawSids: false });
      clearAllSingletonTracking(state);
      await state.runtime.dispose();
      return;
    }

    await startDetachedRunnerCleanup(state.runtime, detachedBatch, { teardownRawSids: true });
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
      if (parts[0]?.toLowerCase() === 'reset' && parts.length === 2) {
        const argPrefix = (parts[1] ?? '').toLowerCase();
        if ('--all'.startsWith(argPrefix)) {
          return [{ value: 'reset --all', label: 'reset --all' }];
        }
      }
      return null;
    },
    async handler(args: string, ctx: ExtensionCommandContext): Promise<void> {
      const state = getState();
      const runtime = state.runtime;
      const tokens = args.trim().length > 0 ? args.trim().split(/\s+/) : [];
      const subcommand = (tokens[0] ?? 'status').toLowerCase();

      try {
        switch (subcommand) {
          case 'status': {
            const cached = runtime.getStatus();
            const status =
              cached.daemon !== undefined && typeof runtime.refreshStatus === 'function'
                ? await runtime.refreshStatus()
                : cached;
            notify(ctx, formatRuntimeStatus(status), 'info');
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
            const outcome = await runWithLoader(ctx, 'Fetching quota…', (signal) =>
              runtime.getQuota({ force: true, mode: rawMode, signal }),
            );
            if (outcome.canceled) {
              return;
            }
            if (rawMode === 'remaining' || rawMode === 'used') {
              runtime.setQuotaDisplayMode(rawMode);
            }
            notify(ctx, outcome.value.summary, outcome.value.level);
            updateQuotaStatus(ctx);
            return;
          }

          case 'refresh': {
            const beforeRefreshCount = registerCount;
            const outcome = await runWithLoader(ctx, 'Refreshing models…', (signal) =>
              runtime.listModels({ force: true, signal }),
            );
            if (outcome.canceled) {
              return;
            }
            const models = outcome.value;
            if (registerCount === beforeRefreshCount || state.lastRegisteredMountId !== mountId) {
              registerProviderModels(models, true);
            }
            updateQuotaStatus(ctx);
            notify(
              ctx,
              `Refreshed ${models.length} model(s) from antigravity-lgsvr.\n${formatModelsList(models)}`,
              'info',
            );
            return;
          }

          case 'models': {
            const outcome = await runWithLoader(ctx, 'Loading models…', (signal) =>
              runtime.listModels({ signal }),
            );
            if (outcome.canceled) {
              return;
            }
            notify(ctx, formatModelsList(outcome.value), 'info');
            return;
          }

          case 'reset': {
            const targetArg = tokens[1];
            if (targetArg === '--all') {
              await runtime.resetSession(undefined);
              notify(ctx, 'Reset all live antigravity-lgsvr sessions.', 'info');
              return;
            }
            if (targetArg !== undefined) {
              await runtime.resetSession(targetArg);
              notify(ctx, `Reset session "${targetArg}".`, 'info');
              return;
            }
            if (runtime.getStatus().daemon !== undefined) {
              const localSessionIds = collectTrackedSessionIds(state, ctx);
              if (localSessionIds.length === 0) {
                notify(
                  ctx,
                  'No local sessions tracked in this Pi process. Use "/agy-lgsvr reset --all" to reset all daemon sessions.',
                  'info',
                );
                return;
              }
              for (const sid of localSessionIds) {
                await runtime.resetSession(sid);
              }
              notify(
                ctx,
                localSessionIds.length === 1
                  ? `Reset local session "${localSessionIds[0]}".`
                  : `Reset ${localSessionIds.length} local session(s): ${localSessionIds.join(', ')}.`,
                'info',
              );
              return;
            }
            await runtime.resetSession(undefined);
            notify(ctx, 'Reset all live antigravity-lgsvr sessions.', 'info');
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
