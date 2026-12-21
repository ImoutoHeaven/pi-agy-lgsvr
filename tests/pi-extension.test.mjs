import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readFileSync, realpathSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, beforeEach, describe, it } from 'node:test';
import { normalizeContext } from '@earendil-works/pi-ai';
import { initTheme } from '@earendil-works/pi-coding-agent';
import agyLgsvrExtension, { PROVIDER_API, PROVIDER_ID } from '../index.ts';
import { createFakeLgsvr, DEFAULT_FAKE_MODELS } from './fake-lgsvr.mjs';

const SINGLETON_KEY = Symbol.for('pi-agy-lgsvr.singleton');

function withFlashOverrides(overrides) {
  return {
    ...DEFAULT_FAKE_MODELS,
    'gemini-3-flash': {
      ...DEFAULT_FAKE_MODELS['gemini-3-flash'],
      ...overrides,
    },
  };
}

function createMockPi() {
  const providers = new Map();
  const providerHistory = [];
  const commands = new Map();
  const eventHandlers = new Map();

  const api = {
    registerProvider(name, config) {
      providers.set(name, config);
      providerHistory.push({ name, config });
    },
    unregisterProvider(name) {
      providers.delete(name);
    },
    registerCommand(name, options) {
      commands.set(name, options);
    },
    on(event, handler) {
      if (!eventHandlers.has(event)) {
        eventHandlers.set(event, []);
      }
      eventHandlers.get(event).push(handler);
      return () => {
        const list = eventHandlers.get(event);
        if (!list) return;
        const idx = list.indexOf(handler);
        if (idx !== -1) list.splice(idx, 1);
      };
    },
  };

  return {
    api,
    providers,
    providerHistory,
    commands,
    eventHandlers,
    async emit(event, payload = { type: event }, ctx = {}) {
      const handlers = eventHandlers.get(event) ?? [];
      const results = [];
      for (const h of handlers) {
        results.push(await h(payload, ctx));
      }
      return results;
    },
  };
}

function createSessionCtx(sessionId, hasUI, modelProvider = PROVIDER_ID) {
  return {
    hasUI,
    model: modelProvider ? { id: 'gemini-3-flash', provider: modelProvider, api: PROVIDER_API } : undefined,
    sessionManager: {
      getSessionId() {
        return sessionId;
      },
    },
  };
}

function createMockCommandContext() {
  const notifications = [];
  return {
    notifications,
    ctx: {
      ui: {
        notify(message, type = 'info') {
          notifications.push({ message, type });
        },
      },
    },
  };
}

async function cleanupGlobalSingleton() {
  const existing = globalThis[SINGLETON_KEY];
  if (existing?.runtime) {
    await existing.runtime.dispose();
  }
  delete globalThis[SINGLETON_KEY];
}

describe('L5 Pi Coding Agent Extension Lifecycle & /agy-lgsvr Suite (100% offline)', () => {
  let prevHomeEnv;
  let suiteHomeDir;

  before(() => {
    prevHomeEnv = process.env.PI_AGY_LGSVR_HOME;
    suiteHomeDir = mkdtempSync(join(realpathSync(tmpdir()), 'pi-agy-ext-home-'));
    process.env.PI_AGY_LGSVR_HOME = suiteHomeDir;
  });

  beforeEach(() => {
    if (suiteHomeDir) {
      rmSync(join(suiteHomeDir, 'quota-display.json'), { force: true });
      rmSync(join(suiteHomeDir, 'model-catalog.json'), { force: true });
    }
  });

  after(async () => {
    await cleanupGlobalSingleton();
    if (prevHomeEnv === undefined) {
      delete process.env.PI_AGY_LGSVR_HOME;
    } else {
      process.env.PI_AGY_LGSVR_HOME = prevHomeEnv;
    }
    if (suiteHomeDir) {
      rmSync(suiteHomeDir, { recursive: true, force: true });
    }
  });

  it('enforces pure L5 DAG boundaries in index.ts', () => {
    const indexSource = readFileSync(new URL('../index.ts', import.meta.url), 'utf8');
    const importLines = indexSource
      .split(/\r?\n/)
      .filter((line) => /^\s*(?:import|export)\b.*?\bfrom\s+['"]/.test(line));

    assert.ok(
      importLines.some((line) => /['"]\.\/src\/daemon\.ts['"]/.test(line)),
      'index.ts must import DaemonRuntimeClient from ./src/daemon.ts',
    );
    for (const line of importLines) {
      assert.doesNotMatch(line, /\/connect-client\.ts|\/doorstop\.ts|\/mcp-bridge\.ts/);
      assert.doesNotMatch(line, /\/server-process\.ts|\/catalog\.ts|\/turn-coordinator\.ts/);
      assert.doesNotMatch(line, /@earendil-works\/pi-ai/);
      assert.doesNotMatch(line, /['"]node:fs['"]/);
    }
  });

  it('shares globalThis[Symbol.for("pi-agy-lgsvr.singleton")] across /reload and subagents, protects UI sessions from subagent shutdown, and recreates after final quit', async () => {
    await cleanupGlobalSingleton();
    try {
      const mainPi = createMockPi();
      agyLgsvrExtension(mainPi.api);

      const singleton1 = globalThis[SINGLETON_KEY];
      assert.ok(singleton1, 'production load must populate globalThis singleton');
      const initialRuntime = singleton1.runtime;
      assert.equal(initialRuntime.getStatus().running, false, 'zero cold-start I/O');
      assert.equal(initialRuntime.getStatus().disposed, false);

      const mainCtx = createSessionCtx('ui-main-1', true);
      await mainPi.emit('session_start', { type: 'session_start', reason: 'startup' }, mainCtx);

      // Load an in-process subagent (hasUI: false) sharing the global singleton
      const subPi = createMockPi();
      agyLgsvrExtension(subPi.api);
      assert.equal(globalThis[SINGLETON_KEY].runtime, singleton1.runtime);

      const subCtx = createSessionCtx('sub-agent-1', false);
      await subPi.emit('session_start', { type: 'session_start', reason: 'startup' }, subCtx);

      // Subagent finishes with reason: 'quit' and hasUI: false -> MUST NOT dispose shared runtime
      await subPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, subCtx);
      assert.equal(
        singleton1.runtime.getStatus().disposed,
        false,
        'subagent shutdown must not dispose shared runtime while UI session is active',
      );

      // Main UI session performs /reload -> MUST NOT dispose shared runtime
      await mainPi.emit(
        'session_shutdown',
        { type: 'session_shutdown', reason: 'reload' },
        mainCtx,
      );
      assert.equal(singleton1.runtime.getStatus().disposed, false);

      const reloadedMainPi = createMockPi();
      agyLgsvrExtension(reloadedMainPi.api);
      assert.equal(
        globalThis[SINGLETON_KEY].runtime,
        singleton1.runtime,
        '/reload must reuse existing live LgsvrRuntime instance',
      );
      await reloadedMainPi.emit(
        'session_start',
        { type: 'session_start', reason: 'reload' },
        mainCtx,
      );

      // Session replacements ('new', 'resume', 'fork') keep runtime alive and rotate session keys cleanly
      const nextCtx = createSessionCtx('ui-main-2', true);
      await reloadedMainPi.emit(
        'session_shutdown',
        { type: 'session_shutdown', reason: 'new' },
        mainCtx,
      );
      assert.equal(singleton1.runtime.getStatus().disposed, false);
      await reloadedMainPi.emit(
        'session_start',
        { type: 'session_start', reason: 'new' },
        nextCtx,
      );

      // Warm peekCachedModels() populates initial models on reloaded extension instances
      const origPeek = initialRuntime.peekCachedModels.bind(initialRuntime);
      initialRuntime.peekCachedModels = () => [
        {
          id: 'gemini-3-flash',
          modelEnum: 'MODEL_M18',
          name: 'Gemini 3 Flash',
          contextWindow: 1_048_576,
          maxOutputTokens: 65_536,
          supportsImages: true,
          supportsThinking: true,
          thinkingLevel: 'medium',
        },
      ];
      const warmReloadPi = createMockPi();
      agyLgsvrExtension(warmReloadPi.api);
      assert.equal(warmReloadPi.providers.get(PROVIDER_ID).models.length, 1);
      assert.equal(warmReloadPi.providers.get(PROVIDER_ID).models[0].id, 'gemini-3-flash');
      initialRuntime.peekCachedModels = origPeek;
      await warmReloadPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'reload' });

      // Final UI quit disposes shared runtime
      await reloadedMainPi.emit(
        'session_shutdown',
        { type: 'session_shutdown', reason: 'quit' },
        nextCtx,
      );
      assert.equal(singleton1.runtime.getStatus().disposed, true);

      // Subsequent activation re-allocates a fresh non-disposed runtime on globalThis
      const freshPi = createMockPi();
      agyLgsvrExtension(freshPi.api);
      assert.equal(initialRuntime.getStatus().disposed, true);
      assert.notEqual(globalThis[SINGLETON_KEY].runtime, initialRuntime);
      assert.equal(globalThis[SINGLETON_KEY].runtime.getStatus().disposed, false);
    } finally {
      await cleanupGlobalSingleton();
    }
  });

  it('disposes shared runtime on final quit after headless/RPC session switches ("new" | "resume" | "fork") across fresh ExtensionRunner mounts', async () => {
    await cleanupGlobalSingleton();
    try {
      const pi1 = createMockPi();
      agyLgsvrExtension(pi1.api);

      const sharedState = globalThis[SINGLETON_KEY];
      assert.ok(sharedState);
      const sharedRuntime = sharedState.runtime;

      // Offline stub for refresh on sharedRuntime without spawning language_server.exe
      sharedRuntime.listModels = async () => [
        {
          id: 'gemini-3-flash',
          modelEnum: 'MODEL_M18',
          name: 'Gemini 3 Flash',
          contextWindow: 1_048_576,
          maxOutputTokens: 65_536,
          supportsImages: true,
          supportsThinking: true,
          thinkingLevel: 'medium',
        },
      ];

      const headlessCtx1 = createSessionCtx('rpc-sess-1', false);
      await pi1.emit('session_start', { type: 'session_start', reason: 'startup' }, headlessCtx1);

      const refreshCtx = createMockCommandContext();
      await pi1.commands.get('agy-lgsvr').handler('refresh', refreshCtx.ctx);
      assert.equal(pi1.providers.get(PROVIDER_ID).models.length, 1);

      // Outgoing runner shuts down permanently for session switch ('new')
      await pi1.emit('session_shutdown', { type: 'session_shutdown', reason: 'new' }, headlessCtx1);
      assert.equal(
        sharedRuntime.getStatus().disposed,
        false,
        'headless session switch ("new") must not dispose runtime',
      );
      assert.equal(
        sharedState.mountedInstances.size,
        0,
        'outgoing ExtensionRunner instanceId must not leak in mountedInstances across "new"',
      );

      // Fresh ExtensionRunner mounts for the replacement headless/RPC session
      const pi2 = createMockPi();
      agyLgsvrExtension(pi2.api);
      assert.equal(globalThis[SINGLETON_KEY].runtime, sharedRuntime);

      const headlessCtx2 = createSessionCtx('rpc-sess-2', false);
      await pi2.emit('session_start', { type: 'session_start', reason: 'new' }, headlessCtx2);

      // Also verify 'fork' -> fresh runner -> final 'quit'
      await pi2.emit('session_shutdown', { type: 'session_shutdown', reason: 'fork' }, headlessCtx2);
      assert.equal(sharedRuntime.getStatus().disposed, false);

      const pi3 = createMockPi();
      agyLgsvrExtension(pi3.api);
      const headlessCtx3 = createSessionCtx('rpc-sess-3', false);
      await pi3.emit('session_start', { type: 'session_start', reason: 'fork' }, headlessCtx3);

      // Final headless/RPC quit must dispose sharedRuntime cleanly
      await pi3.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, headlessCtx3);
      assert.equal(
        sharedRuntime.getStatus().disposed,
        true,
        'final headless/RPC quit after session switch must dispose runtime',
      );
    } finally {
      await cleanupGlobalSingleton();
    }
  });

  it('isolates session keys per mounted ExtensionRunner when an in-process subagent shares the parent UI sessionId', async () => {
    await cleanupGlobalSingleton();
    try {
      const piUi = createMockPi();
      agyLgsvrExtension(piUi.api);

      const sharedState = globalThis[SINGLETON_KEY];
      assert.ok(sharedState);
      const sharedRuntime = sharedState.runtime;

      const piSub = createMockPi();
      agyLgsvrExtension(piSub.api);
      assert.equal(globalThis[SINGLETON_KEY].runtime, sharedRuntime);

      const uiCtx = createSessionCtx('shared-sid', true);
      const subCtx = createSessionCtx('shared-sid', false);

      await piUi.emit('session_start', { type: 'session_start', reason: 'startup' }, uiCtx);
      await piSub.emit('session_start', { type: 'session_start', reason: 'startup' }, subCtx);

      assert.equal(sharedState.uiSessions.size, 1);
      assert.equal(sharedState.activeSessions.size, 2);

      // Subagent shuts down with the same sessionId -> MUST NOT delete parent UI session key or dispose runtime
      await piSub.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, subCtx);
      assert.equal(
        sharedRuntime.getStatus().disposed,
        false,
        'subagent sharing parent sessionId must not dispose runtime',
      );
      assert.equal(
        sharedState.uiSessions.size,
        1,
        'subagent shutdown must not remove parent UI session entry',
      );
      assert.equal(sharedState.activeSessions.size, 1);

      // Subsequent second subagent with the same sessionId also leaves parent UI session intact
      const piSub2 = createMockPi();
      agyLgsvrExtension(piSub2.api);
      await piSub2.emit('session_start', { type: 'session_start', reason: 'startup' }, subCtx);
      await piSub2.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, subCtx);
      assert.equal(sharedRuntime.getStatus().disposed, false);
      assert.equal(sharedState.uiSessions.size, 1);

      // Parent UI session quits -> now disposes sharedRuntime cleanly
      await piUi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, uiCtx);
      assert.equal(sharedRuntime.getStatus().disposed, true);
    } finally {
      await cleanupGlobalSingleton();
    }
  });

  it('keeps testHost activations completely isolated from globalThis singleton and stops cache warming only for antigravity-lgsvr models', async () => {
    await cleanupGlobalSingleton();
    let fake = null;
    try {
      const mockPi = createMockPi();
      agyLgsvrExtension(mockPi.api, {
        async startServer(mcpUrl, mcpToken) {
          fake = await createFakeLgsvr({ mcpUrl, mcpToken });
          return fake.toServerHandle();
        },
      });

      assert.equal(
        globalThis[SINGLETON_KEY],
        undefined,
        'testHost activation must not touch globalThis singleton',
      );

      // cache_warming_decision stops warming for antigravity-lgsvr models and ignores other providers
      const [ownDecision] = await mockPi.emit(
        'cache_warming_decision',
        {
          type: 'cache_warming_decision',
          action: 'warm',
          warmCost: 0.01,
          missCost: 0.1,
          continuationProbability: 0.8,
        },
        createSessionCtx('sess-cw-1', true, PROVIDER_ID),
      );
      assert.deepEqual(ownDecision, { action: 'stop' });

      const [otherDecision] = await mockPi.emit(
        'cache_warming_decision',
        {
          type: 'cache_warming_decision',
          action: 'warm',
          warmCost: 0.01,
          missCost: 0.1,
          continuationProbability: 0.8,
        },
        createSessionCtx('sess-cw-2', true, 'anthropic'),
      );
      assert.equal(otherDecision, undefined);

      const [noModelDecision] = await mockPi.emit(
        'cache_warming_decision',
        {
          type: 'cache_warming_decision',
          action: 'warm',
          warmCost: 0.01,
          missCost: 0.1,
          continuationProbability: 0.8,
        },
        {},
      );
      assert.equal(noModelDecision, undefined);

      await mockPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' });
    } finally {
      if (fake) {
        await fake.close();
      }
      await cleanupGlobalSingleton();
    }
  });

  it('executes /agy-lgsvr commands with TTL-cached quota vs forced refresh, activeTurns status, reset, completions, and secret redaction', async () => {
    let fake = null;
    let startCount = 0;
    let disposeCount = 0;
    let failNextStart = false;

    const mockPi = createMockPi();
    agyLgsvrExtension(mockPi.api, {
      async startServer(mcpUrl, mcpToken) {
        if (failNextStart) {
          failNextStart = false;
          throw new Error(
            'Spawn failed with --csrf_token=secret_cli_csrf_777 and ya29.a0AfH6S_oauth_secret=',
          );
        }
        startCount += 1;
        fake = await createFakeLgsvr({ mcpUrl, mcpToken });
        const rawHandle = fake.toServerHandle();
        return {
          ...rawHandle,
          async dispose() {
            disposeCount += 1;
            await rawHandle.dispose();
          },
        };
      },
    });

    try {
      const cmd = mockPi.commands.get('agy-lgsvr');
      assert.ok(cmd, '/agy-lgsvr command must be registered');

      // Argument completions
      assert.deepEqual(
        cmd.getArgumentCompletions('r').map((c) => c.value),
        ['refresh', 'reset'],
      );
      assert.deepEqual(
        cmd.getArgumentCompletions('quota ').map((c) => c.value),
        ['quota remaining', 'quota used'],
      );
      assert.equal(cmd.getArgumentCompletions('quota used extra'), null);

      // Error secret redaction on command failure
      failNextStart = true;
      const errOut = createMockCommandContext();
      await cmd.handler('models', errOut.ctx);
      assert.equal(errOut.notifications[0].type, 'error');
      assert.doesNotMatch(errOut.notifications[0].message, /secret_cli_csrf_777/);
      assert.doesNotMatch(errOut.notifications[0].message, /ya29\.a0AfH6S_oauth_secret/);

      // Cold status reports activeTurns: 0 without starting language_server
      const status0 = createMockCommandContext();
      await cmd.handler('status', status0.ctx);
      assert.equal(startCount, 0);
      assert.match(status0.notifications[0].message, /running: no/);
      assert.match(status0.notifications[0].message, /activeTurns: 0/);

      // First /agy-lgsvr quota forces live GetAvailableModels call
      const quota1 = createMockCommandContext();
      await cmd.handler('quota', quota1.ctx);
      assert.equal(startCount, 1);
      assert.match(quota1.notifications[0].message, /85% remaining/);
      assert.match(quota1.notifications[0].message, /60% remaining/);
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'GetAvailableModels').length,
        1,
      );

      // Second /agy-lgsvr quota used forces fresh GetAvailableModels call and persists 'used' mode
      const quota2 = createMockCommandContext();
      await cmd.handler('quota used', quota2.ctx);
      assert.match(quota2.notifications[0].message, /15% used/);
      assert.match(quota2.notifications[0].message, /40% used/);
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'GetAvailableModels').length,
        2,
        'manual /agy-lgsvr quota must pass force: true to GetAvailableModels',
      );

      // Invalid quota mode
      const quotaBad = createMockCommandContext();
      await cmd.handler('quota invalid', quotaBad.ctx);
      assert.equal(quotaBad.notifications[0].type, 'warning');
      assert.match(quotaBad.notifications[0].message, /Invalid quota display mode/);

      // /agy-lgsvr refresh forces a live GetAvailableModels call and updates registered provider models
      const refreshOut = createMockCommandContext();
      await cmd.handler('refresh', refreshOut.ctx);
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'GetAvailableModels').length,
        3,
        '/agy-lgsvr refresh must force GetAvailableModels({ force: true })',
      );
      assert.equal(mockPi.providers.get(PROVIDER_ID).models.length, 3);

      // /agy-lgsvr models lists cached models
      const modelsOut = createMockCommandContext();
      await cmd.handler('models', modelsOut.ctx);
      assert.match(modelsOut.notifications[0].message, /claude-opus-5-5-high/);
      assert.match(modelsOut.notifications[0].message, /gemini-3-flash/);

      // Run one live turn so status shows live session + activeTurns: 0, then reset
      const providerCfg = mockPi.providers.get(PROVIDER_ID);
      const stream = providerCfg.streamSimple(
        {
          id: 'gemini-3-flash',
          name: 'Gemini 3 Flash',
          api: PROVIDER_API,
          provider: PROVIDER_ID,
          baseUrl: 'lgsvr://local',
          input: ['text', 'image'],
          reasoning: true,
          cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
          contextWindow: 1_048_576,
          maxTokens: 65_536,
        },
        normalizeContext({
          messages: [{ role: 'user', content: 'Hello extension', timestamp: Date.now() }],
        }),
        { sessionId: 'sess-ext-1' },
      );
      for await (const _ev of stream) {
        // drain
      }
      await stream.result();

      const status1 = createMockCommandContext();
      await cmd.handler('', status1.ctx);
      assert.match(status1.notifications[0].message, /running: yes/);
      assert.match(status1.notifications[0].message, /liveSessions: 1/);
      assert.match(status1.notifications[0].message, /activeTurns: 0/);
      assert.match(status1.notifications[0].message, /sess-ext-1/);

      const resetOne = createMockCommandContext();
      await cmd.handler('reset sess-ext-1', resetOne.ctx);
      assert.match(resetOne.notifications[0].message, /Reset session "sess-ext-1"/);

      const resetAll = createMockCommandContext();
      await cmd.handler('reset', resetAll.ctx);
      assert.match(resetAll.notifications[0].message, /Reset all live antigravity-lgsvr sessions/);

      const helpOut = createMockCommandContext();
      await cmd.handler('help', helpOut.ctx);
      assert.match(helpOut.notifications[0].message, /Usage: \/agy-lgsvr/);

      const unknownOut = createMockCommandContext();
      await cmd.handler('bogus', unknownOut.ctx);
      assert.equal(unknownOut.notifications[0].type, 'warning');
      assert.match(unknownOut.notifications[0].message, /Unknown subcommand "bogus"/);

      await mockPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' });
      assert.equal(disposeCount, 1);
    } finally {
      if (disposeCount === 0) {
        await mockPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' });
      }
      if (fake) {
        await fake.close();
      }
    }
  });

  it('isolates shared-sessionId subagent streamSimple calls from live UI sessions and tears down parked turns on /new or subagent quit', async () => {
    await cleanupGlobalSingleton();
    let fake = null;

    try {
      const prodMainPi = createMockPi();
      agyLgsvrExtension(prodMainPi.api);
      const sharedState = globalThis[SINGLETON_KEY];
      await sharedState.runtime.dispose();

      // Re-create offline-backed LgsvrRuntime inside globalThis[SINGLETON_KEY] so subsequent production mounts share it!
      const { LgsvrRuntime } = await import('../src/runtime.ts');
      sharedState.runtime = new LgsvrRuntime(
        { microSettleMs: 15, sseKeepaliveMs: 5_000 },
        {
          async startServer(mcpUrl, mcpToken) {
            fake = await createFakeLgsvr({ mcpUrl, mcpToken });
            return fake.toServerHandle();
          },
        },
      );

      const uiPi = createMockPi();
      agyLgsvrExtension(uiPi.api);
      const uiCtx = createSessionCtx('shared-ui-sid', true);
      await uiPi.emit('session_start', { type: 'session_start', reason: 'startup' }, uiCtx);

      const subPi = createMockPi();
      agyLgsvrExtension(subPi.api);
      const subCtx = createSessionCtx('shared-ui-sid', false); // Subagent borrows parent's 'shared-ui-sid'!
      await subPi.emit('session_start', { type: 'session_start', reason: 'startup' }, subCtx);

      const model = {
        id: 'gemini-3-flash',
        name: 'Gemini 3 Flash',
        api: PROVIDER_API,
        provider: PROVIDER_ID,
        baseUrl: 'lgsvr://local',
        input: ['text', 'image'],
        reasoning: true,
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
        contextWindow: 1_048_576,
        maxTokens: 65_536,
      };
      const toolDef = {
        name: 'read_file',
        description: 'Read file',
        parameters: { type: 'object', properties: { path: { type: 'string' } } },
      };

      // 1. Parent UI parks a tool call on 'shared-ui-sid'
      await sharedState.runtime.listModels();
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-ui-park', name: 'read_file', args: { path: 'ui.txt' } }]],
      });
      const uiParkedRes = await uiPi.providers
        .get(PROVIDER_ID)
        .streamSimple(
          model,
          normalizeContext({
            tools: [toolDef],
            messages: [{ role: 'user', content: 'Park UI', timestamp: 10 }],
          }),
          { sessionId: 'shared-ui-sid' },
        )
        .result();
      assert.equal(uiParkedRes.stopReason, 'toolUse');
      assert.equal(sharedState.runtime.getStatus().parkedSessionCount, 1);

      // 2. Subagent calls streamSimple WITH THE EXACT SAME `{ sessionId: 'shared-ui-sid' }`!
      // Because `index.ts` namespaces it to `inst:<N>:shared-ui-sid`, it does NOT clobber UI's parked turn!
      fake.enqueueScenario({ text: ['Subagent isolated reply'] });
      const subRes = await subPi.providers
        .get(PROVIDER_ID)
        .streamSimple(
          model,
          normalizeContext({
            tools: [toolDef],
            messages: [{ role: 'user', content: 'Subagent work', timestamp: 11 }],
          }),
          { sessionId: 'shared-ui-sid' },
        )
        .result();
      assert.equal(subRes.stopReason, 'stop');
      assert.equal(sharedState.runtime.getStatus().liveSessionCount, 2);
      assert.equal(sharedState.runtime.getStatus().parkedSessionCount, 1);

      // 3. Subagent shuts down -> resets its namespaced session while UI's parked turn remains intact!
      await subPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, subCtx);
      assert.equal(sharedState.runtime.getStatus().liveSessionCount, 1);
      assert.equal(sharedState.runtime.getStatus().parkedSessionCount, 1);
      assert.equal(sharedState.runtime.getStatus().sessions[0].sessionId, 'shared-ui-sid');

      // 4. Parent UI runs `/new` (`session_shutdown` with `reason: 'new'`) while 'shared-ui-sid' is STILL parked!
      // `index.ts` MUST invoke `teardownSessionTurn('shared-ui-sid')` so `parkedSessionCount` drops to 0 immediately!
      await uiPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'new' }, uiCtx);
      assert.equal(sharedState.runtime.getStatus().disposed, false);
      assert.equal(sharedState.runtime.getStatus().parkedSessionCount, 0);

      // 5. Standalone subagent with its own sessionId parks a turn and quits while a UI session is active -> tears down its parked turn too!
      const uiCtx2 = createSessionCtx('ui-sid-2', true);
      await uiPi.emit('session_start', { type: 'session_start', reason: 'new' }, uiCtx2);

      const subOwnPi = createMockPi();
      agyLgsvrExtension(subOwnPi.api);
      const subOwnCtx = createSessionCtx('sub-own-sid', false);
      await subOwnPi.emit('session_start', { type: 'session_start', reason: 'startup' }, subOwnCtx);

      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-sub-own', name: 'read_file', args: { path: 'sub.txt' } }]],
      });
      const subParked = await subOwnPi.providers
        .get(PROVIDER_ID)
        .streamSimple(
          model,
          normalizeContext({
            tools: [toolDef],
            messages: [{ role: 'user', content: 'Subagent own parked', timestamp: 20 }],
          }),
          { sessionId: 'sub-own-sid' },
        )
        .result();
      assert.equal(subParked.stopReason, 'toolUse');
      assert.equal(sharedState.runtime.getStatus().parkedSessionCount, 1);

      await subOwnPi.emit(
        'session_shutdown',
        { type: 'session_shutdown', reason: 'quit' },
        subOwnCtx,
      );
      assert.equal(sharedState.runtime.getStatus().disposed, false);
      assert.equal(sharedState.runtime.getStatus().parkedSessionCount, 0);
    } finally {
      await seedCleanup();
    }

    async function seedCleanup() {
      await cleanupGlobalSingleton();
      if (fake) {
        await fake.close();
      }
    }
  });

  it('Mode A (shared ModelRuntime): preserves parent UI Step 1 continuation after subagent provider overwrite + quit, and namespaces subagents after /agy-lgsvr refresh + pre-aborted turns', async () => {
    await cleanupGlobalSingleton();
    let fake = null;

    const sharedModelRuntime = new Map();
    function createSharedRuntimePi() {
      const base = createMockPi();
      const origRegister = base.api.registerProvider.bind(base.api);
      base.api.registerProvider = (name, config) => {
        origRegister(name, config);
        sharedModelRuntime.set(name, config);
      };
      return base;
    }

    function makeRunnerOnPayload(runnerPi, runnerCtx) {
      return async (payload) => {
        let current = payload;
        const results = await runnerPi.emit(
          'before_provider_request',
          { type: 'before_provider_request', payload: current },
          runnerCtx,
        );
        for (const res of results) {
          if (res !== undefined) {
            current = res;
          }
        }
        return current;
      };
    }

    try {
      const seedPi = createMockPi();
      agyLgsvrExtension(seedPi.api);
      const sharedState = globalThis[SINGLETON_KEY];
      await seedPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' });

      const { LgsvrRuntime } = await import('../src/runtime.ts');
      sharedState.runtime = new LgsvrRuntime(
        { microSettleMs: 15, sseKeepaliveMs: 5_000 },
        {
          async startServer(mcpUrl, mcpToken) {
            fake = await createFakeLgsvr({ mcpUrl, mcpToken });
            return fake.toServerHandle();
          },
        },
      );

      const model = {
        id: 'gemini-3-flash',
        name: 'Gemini 3 Flash',
        api: PROVIDER_API,
        provider: PROVIDER_ID,
        baseUrl: 'lgsvr://local',
        input: ['text', 'image'],
        reasoning: true,
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
        contextWindow: 1_048_576,
        maxTokens: 65_536,
      };
      const toolDef = {
        name: 'read_file',
        description: 'Read file',
        parameters: { type: 'object', properties: { path: { type: 'string' } } },
      };

      const piUi = createSharedRuntimePi();
      agyLgsvrExtension(piUi.api);
      const uiCtx = { ...createSessionCtx('ui-sid', true), modelRegistry: {} };
      await piUi.emit('session_start', { type: 'session_start', reason: 'startup' }, uiCtx);

      await sharedState.runtime.listModels();

      // 1. UI parks 'ui-sid' on tool_use
      const userMsg1 = { role: 'user', content: 'Inspect ui.txt', timestamp: 100 };
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-mode-a-1', name: 'read_file', args: { path: 'ui.txt' } }]],
        postToolText: ['UI Step 1 resumed cleanly.'],
      });
      const uiTurn1 = await sharedModelRuntime
        .get(PROVIDER_ID)
        .streamSimple(
          model,
          normalizeContext({ tools: [toolDef], messages: [userMsg1] }),
          { sessionId: 'ui-sid', onPayload: makeRunnerOnPayload(piUi, uiCtx) },
        )
        .result();
      assert.equal(uiTurn1.stopReason, 'toolUse');
      assert.equal(sharedState.runtime.getStatus().parkedSessionCount, 1);

      // 2. Subagent mounts onto the same shared ModelRuntime (overwriting streamSimple with piSub's closure!),
      // runs its own turn on 'sub-sid', and shuts down.
      const piSub = createSharedRuntimePi();
      agyLgsvrExtension(piSub.api);
      const subCtx = { ...createSessionCtx('sub-sid', false), modelRegistry: {} };
      await piSub.emit('session_start', { type: 'session_start', reason: 'startup' }, subCtx);

      fake.enqueueScenario({ text: ['Subagent standalone reply.'] });
      const subTurn = await sharedModelRuntime
        .get(PROVIDER_ID)
        .streamSimple(
          model,
          normalizeContext({
            tools: [toolDef],
            messages: [{ role: 'user', content: 'Run subagent', timestamp: 101 }],
          }),
          { sessionId: 'sub-sid', onPayload: makeRunnerOnPayload(piSub, subCtx) },
        )
        .result();
      assert.equal(subTurn.stopReason, 'stop');
      await piSub.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, subCtx);

      // 3. Parent UI resumes Step 1 on 'ui-sid' through the shared ModelRuntime provider left behind by piSub!
      const startCallsBeforeResume = fake.rpcLog.filter((r) => r.method === 'StartCascade').length;
      const uiTurn2 = await sharedModelRuntime
        .get(PROVIDER_ID)
        .streamSimple(
          model,
          normalizeContext({
            tools: [toolDef],
            messages: [
              userMsg1,
              uiTurn1,
              {
                role: 'toolResult',
                toolCallId: 'tc-mode-a-1',
                toolName: 'read_file',
                content: [{ type: 'text', text: 'ui.txt contents' }],
                isError: false,
                timestamp: 102,
              },
            ],
          }),
          { sessionId: 'ui-sid', onPayload: makeRunnerOnPayload(piUi, uiCtx) },
        )
        .result();
      assert.equal(uiTurn2.stopReason, 'stop');
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'StartCascade').length,
        startCallsBeforeResume,
        'UI Step 1 resume through shared ModelRuntime must hit parked cascade without starting a new cascade',
      );
      assert.equal(sharedState.runtime.getStatus().parkedSessionCount, 0);

      // 4. Park 'ui-sid' again, mount a shared-sessionId subagent, then run /agy-lgsvr refresh on piUi
      // (so sharedModelRuntime reverts to piUi's closure!) and verify both pre-aborted and live subagent turns stay isolated!
      const userMsg2 = { role: 'user', content: 'Park UI second time', timestamp: 200 };
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-mode-a-2', name: 'read_file', args: { path: 'ui2.txt' } }]],
        postToolText: ['UI second resume ok.'],
      });
      const uiPark2 = await sharedModelRuntime
        .get(PROVIDER_ID)
        .streamSimple(
          model,
          normalizeContext({
            tools: [toolDef],
            messages: [
              userMsg1,
              uiTurn1,
              {
                role: 'toolResult',
                toolCallId: 'tc-mode-a-1',
                toolName: 'read_file',
                content: [{ type: 'text', text: 'ui.txt contents' }],
                isError: false,
                timestamp: 102,
              },
              uiTurn2,
              userMsg2,
            ],
          }),
          { sessionId: 'ui-sid', onPayload: makeRunnerOnPayload(piUi, uiCtx) },
        )
        .result();
      assert.equal(uiPark2.stopReason, 'toolUse');
      assert.equal(sharedState.runtime.getStatus().parkedSessionCount, 1);

      const piSubShared = createSharedRuntimePi();
      agyLgsvrExtension(piSubShared.api);
      const subSharedCtx = { ...createSessionCtx('ui-sid', false), modelRegistry: {} };
      await piSubShared.emit(
        'session_start',
        { type: 'session_start', reason: 'startup' },
        subSharedCtx,
      );

      // /agy-lgsvr refresh on piUi overwrites sharedModelRuntime back to piUi's streamSimple closure
      // even when the catalog changes and piSubShared's onModelsChanged listener runs after piUi's.
      fake.setModels(withFlashOverrides({ maxOutputTokens: 32_768 }));
      const refreshCmdCtx = createMockCommandContext();
      await piUi.commands.get('agy-lgsvr').handler('refresh', refreshCmdCtx.ctx);
      assert.equal(
        sharedModelRuntime.get(PROVIDER_ID).streamSimple,
        piUi.providers.get(PROVIDER_ID).streamSimple,
        'explicit /agy-lgsvr refresh on UI mount must reclaim sharedModelRuntime after changed-catalog fan-out',
      );
      fake.setModels(DEFAULT_FAKE_MODELS);

      // Pre-aborted subagent turn borrowing 'ui-sid' must run onPayload first and NOT tear down UI's parked turn!
      const preAborted = new AbortController();
      preAborted.abort();
      const subAborted = await sharedModelRuntime
        .get(PROVIDER_ID)
        .streamSimple(
          model,
          normalizeContext({
            tools: [toolDef],
            messages: [{ role: 'user', content: 'Aborted subagent', timestamp: 201 }],
          }),
          {
            sessionId: 'ui-sid',
            signal: preAborted.signal,
            onPayload: makeRunnerOnPayload(piSubShared, subSharedCtx),
          },
        )
        .result();
      assert.equal(subAborted.stopReason, 'aborted');
      assert.equal(
        sharedState.runtime.getStatus().parkedSessionCount,
        1,
        'pre-aborted subagent turn must not cancel parent UI parked turn',
      );

      // Live subagent turn borrowing 'ui-sid' after piUi refresh must still namespace to runner:<N>:ui-sid!
      fake.enqueueScenario({ text: ['Subagent isolated after refresh.'] });
      const subAfterRefresh = await sharedModelRuntime
        .get(PROVIDER_ID)
        .streamSimple(
          model,
          normalizeContext({
            tools: [toolDef],
            messages: [{ role: 'user', content: 'Live subagent after refresh', timestamp: 202 }],
          }),
          { sessionId: 'ui-sid', onPayload: makeRunnerOnPayload(piSubShared, subSharedCtx) },
        )
        .result();
      assert.equal(subAfterRefresh.stopReason, 'stop');
      assert.equal(sharedState.runtime.getStatus().parkedSessionCount, 1);
      assert.ok(
        sharedState.runtime
          .getStatus()
          .sessions.some((s) => /^runner:\d+:ui-sid$/.test(s.sessionId)),
      );

      await piSubShared.emit(
        'session_shutdown',
        { type: 'session_shutdown', reason: 'quit' },
        subSharedCtx,
      );
      assert.equal(sharedState.runtime.getStatus().disposed, false);
      assert.equal(sharedState.runtime.getStatus().parkedSessionCount, 1);

      await piUi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, uiCtx);
      assert.equal(sharedState.runtime.getStatus().disposed, true);
    } finally {
      await cleanupGlobalSingleton();
      if (fake) {
        await fake.close();
      }
    }
  });

  it('Mode B (shared ResourceLoader single mount): isolates UI and subagent runners sharing one agyLgsvrExtension(sharedPi) mount', async () => {
    await cleanupGlobalSingleton();
    let fake = null;

    function makeRunnerOnPayload(sharedPi, runnerCtx) {
      return async (payload) => {
        let current = payload;
        const results = await sharedPi.emit(
          'before_provider_request',
          { type: 'before_provider_request', payload: current },
          runnerCtx,
        );
        for (const res of results) {
          if (res !== undefined) {
            current = res;
          }
        }
        return current;
      };
    }

    try {
      const seedPi = createMockPi();
      agyLgsvrExtension(seedPi.api);
      const sharedState = globalThis[SINGLETON_KEY];
      await seedPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' });

      const { LgsvrRuntime } = await import('../src/runtime.ts');
      sharedState.runtime = new LgsvrRuntime(
        { microSettleMs: 15, sseKeepaliveMs: 5_000 },
        {
          async startServer(mcpUrl, mcpToken) {
            fake = await createFakeLgsvr({ mcpUrl, mcpToken });
            return fake.toServerHandle();
          },
        },
      );

      // Single extension factory call shared across parent UI AgentSession and child subagent AgentSession!
      const sharedPi = createMockPi();
      agyLgsvrExtension(sharedPi.api);

      const sharedSessionManager = {
        getSessionId() {
          return 'ui-sid';
        },
      };
      const uiCtx = {
        hasUI: true,
        model: { id: 'gemini-3-flash', provider: PROVIDER_ID, api: PROVIDER_API },
        modelRegistry: {},
        sessionManager: sharedSessionManager,
      };
      const subCtx = {
        hasUI: false,
        model: { id: 'gemini-3-flash', provider: PROVIDER_ID, api: PROVIDER_API },
        modelRegistry: {},
        sessionManager: sharedSessionManager,
      };

      await sharedPi.emit('session_start', { type: 'session_start', reason: 'startup' }, uiCtx);
      await sharedPi.emit('session_start', { type: 'session_start', reason: 'startup' }, subCtx);

      const model = {
        id: 'gemini-3-flash',
        name: 'Gemini 3 Flash',
        api: PROVIDER_API,
        provider: PROVIDER_ID,
        baseUrl: 'lgsvr://local',
        input: ['text', 'image'],
        reasoning: true,
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
        contextWindow: 1_048_576,
        maxTokens: 65_536,
      };
      const toolDef = {
        name: 'read_file',
        description: 'Read file',
        parameters: { type: 'object', properties: { path: { type: 'string' } } },
      };

      await sharedState.runtime.listModels();
      const providerCfg = sharedPi.providers.get(PROVIDER_ID);

      // 1. Park 'ui-sid' on uiCtx
      const uiPrompt = { role: 'user', content: 'Mode B park UI', timestamp: 300 };
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-mode-b-1', name: 'read_file', args: { path: 'b.txt' } }]],
        postToolText: ['Mode B UI completed after subagent quit.'],
      });
      const uiParked = await providerCfg
        .streamSimple(
          model,
          normalizeContext({ tools: [toolDef], messages: [uiPrompt] }),
          { sessionId: 'ui-sid', onPayload: makeRunnerOnPayload(sharedPi, uiCtx) },
        )
        .result();
      assert.equal(uiParked.stopReason, 'toolUse');
      assert.equal(sharedState.runtime.getStatus().parkedSessionCount, 1);

      // 2. Run a turn on subCtx sharing 'ui-sid' on the same sharedPi mount -> namespaced to runner:<N>:ui-sid
      fake.enqueueScenario({ text: ['Mode B subagent reply.'] });
      const subReply = await providerCfg
        .streamSimple(
          model,
          normalizeContext({
            tools: [toolDef],
            messages: [{ role: 'user', content: 'Mode B subagent work', timestamp: 301 }],
          }),
          { sessionId: 'ui-sid', onPayload: makeRunnerOnPayload(sharedPi, subCtx) },
        )
        .result();
      assert.equal(subReply.stopReason, 'stop');
      assert.equal(sharedState.runtime.getStatus().parkedSessionCount, 1);

      // 3. Emit session_shutdown(quit) for subCtx on sharedPi -> UI parked turn and runtime MUST survive!
      await sharedPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, subCtx);
      assert.equal(
        sharedState.runtime.getStatus().disposed,
        false,
        'Mode B subagent shutdown must not dispose runtime while UI runner remains open',
      );
      assert.equal(
        sharedState.runtime.getStatus().parkedSessionCount,
        1,
        'Mode B subagent shutdown must not tear down UI runner parked turn',
      );
      assert.equal(sharedState.mountedInstances.size, 1);

      // 4. Resume 'ui-sid' Step 1 to completion on uiCtx
      const uiDone = await providerCfg
        .streamSimple(
          model,
          normalizeContext({
            tools: [toolDef],
            messages: [
              uiPrompt,
              uiParked,
              {
                role: 'toolResult',
                toolCallId: 'tc-mode-b-1',
                toolName: 'read_file',
                content: [{ type: 'text', text: 'b.txt data' }],
                isError: false,
                timestamp: 302,
              },
            ],
          }),
          { sessionId: 'ui-sid', onPayload: makeRunnerOnPayload(sharedPi, uiCtx) },
        )
        .result();
      assert.equal(uiDone.stopReason, 'stop');
      assert.equal(sharedState.runtime.getStatus().parkedSessionCount, 0);

      // 5. Emit session_shutdown(quit) on uiCtx -> now disposes shared runtime cleanly!
      await sharedPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, uiCtx);
      assert.equal(sharedState.runtime.getStatus().disposed, true);
    } finally {
      await cleanupGlobalSingleton();
      if (fake) {
        await fake.close();
      }
    }
  });

  it('prunes unbound SDK subagents disposed via AgentSession.dispose() (without session_shutdown) and cold unused mounts on UI and headless quit', async () => {
    await cleanupGlobalSingleton();
    let fake = null;

    function createInvalidatableSubagentCtx(sessionId) {
      let invalidated = false;
      const mr = {};
      const sm = {
        getSessionId() {
          return sessionId;
        },
      };
      return {
        invalidate() {
          invalidated = true;
        },
        ctx: {
          get hasUI() {
            if (invalidated) {
              throw new Error('ExtensionRunner has been invalidated');
            }
            return false;
          },
          get model() {
            if (invalidated) {
              throw new Error('ExtensionRunner has been invalidated');
            }
            return { id: 'gemini-3-flash', provider: PROVIDER_ID, api: PROVIDER_API };
          },
          get modelRegistry() {
            if (invalidated) {
              throw new Error('ExtensionRunner has been invalidated');
            }
            return mr;
          },
          get sessionManager() {
            if (invalidated) {
              throw new Error('ExtensionRunner has been invalidated');
            }
            return sm;
          },
        },
      };
    }

    function makeRunnerOnPayload(runnerPi, runnerCtx) {
      return async (payload) => {
        let current = payload;
        const results = await runnerPi.emit(
          'before_provider_request',
          { type: 'before_provider_request', payload: current },
          runnerCtx,
        );
        for (const res of results) {
          if (res !== undefined) {
            current = res;
          }
        }
        return current;
      };
    }

    const model = {
      id: 'gemini-3-flash',
      name: 'Gemini 3 Flash',
      api: PROVIDER_API,
      provider: PROVIDER_ID,
      baseUrl: 'lgsvr://local',
      input: ['text', 'image'],
      reasoning: true,
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
      contextWindow: 1_048_576,
      maxTokens: 65_536,
    };

    try {
      // --- Part 1: Interactive UI top-level session + unbound SDK subagent + cold unused mount ---
      const seedPi = createMockPi();
      agyLgsvrExtension(seedPi.api);
      let sharedState = globalThis[SINGLETON_KEY];
      await seedPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' });

      const { LgsvrRuntime } = await import('../src/runtime.ts');
      sharedState = globalThis[SINGLETON_KEY];
      sharedState.runtime = new LgsvrRuntime(
        { microSettleMs: 15, sseKeepaliveMs: 5_000 },
        {
          async startServer(mcpUrl, mcpToken) {
            fake = await createFakeLgsvr({ mcpUrl, mcpToken });
            return fake.toServerHandle();
          },
        },
      );

      // Cold unused mount that never starts or runs a request (zero footprint)
      const unusedPi = createMockPi();
      agyLgsvrExtension(unusedPi.api);
      assert.equal(sharedState.mountedInstances.size, 0);

      const uiPi = createMockPi();
      agyLgsvrExtension(uiPi.api);
      const uiCtx = { ...createSessionCtx('ui-sdk-sid', true), modelRegistry: {} };
      await uiPi.emit('session_start', { type: 'session_start', reason: 'startup' }, uiCtx);

      // Unbound SDK subagent: never emits session_start, runs a turn via before_provider_request borrowing 'ui-sdk-sid',
      // and then calls AgentSession.dispose() (invalidating ExtensionRunner without emitting session_shutdown!)
      const sdkSubPi = createMockPi();
      agyLgsvrExtension(sdkSubPi.api);
      const sdkSub1 = createInvalidatableSubagentCtx('ui-sdk-sid');

      await sharedState.runtime.listModels();
      fake.enqueueScenario({ text: ['SDK subagent reply'] });
      const sdkSubTurn = await sdkSubPi.providers
        .get(PROVIDER_ID)
        .streamSimple(
          model,
          normalizeContext({
            messages: [{ role: 'user', content: 'SDK subagent task', timestamp: 400 }],
          }),
          { sessionId: 'ui-sdk-sid', onPayload: makeRunnerOnPayload(sdkSubPi, sdkSub1.ctx) },
        )
        .result();
      assert.equal(sdkSubTurn.stopReason, 'stop');
      assert.equal(sharedState.runtime.getStatus().liveSessionCount, 1);
      assert.match(sharedState.runtime.getStatus().sessions[0].sessionId, /^runner:\d+:ui-sdk-sid$/);

      // Simulate AgentSession.dispose() -> invalidates runner context without emitting session_shutdown
      sdkSub1.invalidate();

      // UI session quits -> prunes invalidated subagent runner (resetting its namespaced session) and disposes runtime!
      await uiPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, uiCtx);
      assert.equal(sharedState.runtime.getStatus().disposed, true);
      assert.ok(
        fake.rpcLog.some((r) => r.method === 'DeleteCascadeTrajectory'),
        'pruneStaleRunners must reset invalidated SDK subagent namespaced trajectory',
      );
      await fake.close();
      fake = null;

      // --- Part 2: Headless top-level session + unbound SDK subagent + cold unused mount activating after prior dispose ---
      // Activate cold unusedPi dynamically after runtime1 disposed -> binds cleanly to fresh singleton!
      const headlessCtx = { ...createSessionCtx('headless-top-sid', false), modelRegistry: {} };
      await unusedPi.emit(
        'session_start',
        { type: 'session_start', reason: 'startup' },
        headlessCtx,
      );
      const freshState = globalThis[SINGLETON_KEY];
      assert.notEqual(freshState, sharedState);
      assert.equal(freshState.runtime.getStatus().disposed, false);

      await freshState.runtime.dispose();
      freshState.runtime = new LgsvrRuntime(
        { microSettleMs: 15, sseKeepaliveMs: 5_000 },
        {
          async startServer(mcpUrl, mcpToken) {
            fake = await createFakeLgsvr({ mcpUrl, mcpToken });
            return fake.toServerHandle();
          },
        },
      );

      const coldUnused2 = createMockPi();
      agyLgsvrExtension(coldUnused2.api);

      const sdkSubPi2 = createMockPi();
      agyLgsvrExtension(sdkSubPi2.api);
      const sdkSub2 = createInvalidatableSubagentCtx('sdk-own-sid');

      await freshState.runtime.listModels();
      fake.enqueueScenario({ text: ['Headless SDK subagent'] });
      const sdkSubTurn2 = await sdkSubPi2.providers
        .get(PROVIDER_ID)
        .streamSimple(
          model,
          normalizeContext({
            messages: [{ role: 'user', content: 'Headless subagent task', timestamp: 410 }],
          }),
          { sessionId: 'sdk-own-sid', onPayload: makeRunnerOnPayload(sdkSubPi2, sdkSub2.ctx) },
        )
        .result();
      assert.equal(sdkSubTurn2.stopReason, 'stop');

      // Dispose unbound SDK subagent without session_shutdown, then quit top-level headless session
      sdkSub2.invalidate();
      await unusedPi.emit(
        'session_shutdown',
        { type: 'session_shutdown', reason: 'quit' },
        headlessCtx,
      );
      assert.equal(
        freshState.runtime.getStatus().disposed,
        true,
        'headless top-level quit must dispose runtime after pruning invalidated SDK subagent and ignoring cold unused mounts',
      );
    } finally {
      await cleanupGlobalSingleton();
      if (fake) {
        await fake.close();
      }
    }
  });

  it('matches before_provider_request by LGSVR_TURN_PAYLOAD_BRAND (supporting virtual models while ignoring cross-provider payloads) and skips ephemeral compaction ownership', async () => {
    await cleanupGlobalSingleton();
    let fake = null;

    function makeRunnerOnPayload(runnerPi, runnerCtx) {
      return async (payload) => {
        // Verify LGSVR_TURN_PAYLOAD_BRAND is non-enumerable (invisible to Object.keys / JSON.stringify)
        assert.equal(Object.keys(payload).includes('LGSVR_TURN_PAYLOAD_BRAND'), false);
        let current = payload;
        const results = await runnerPi.emit(
          'before_provider_request',
          { type: 'before_provider_request', payload: current },
          runnerCtx,
        );
        for (const res of results) {
          if (res !== undefined) {
            current = res;
          }
        }
        return current;
      };
    }

    const model = {
      id: 'gemini-3-flash',
      name: 'Gemini 3 Flash',
      api: PROVIDER_API,
      provider: PROVIDER_ID,
      baseUrl: 'lgsvr://local',
      input: ['text', 'image'],
      reasoning: true,
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
      contextWindow: 1_048_576,
      maxTokens: 65_536,
    };

    try {
      const seedPi = createMockPi();
      agyLgsvrExtension(seedPi.api);
      await seedPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' });

      const { LgsvrRuntime } = await import('../src/runtime.ts');
      const sharedState = globalThis[SINGLETON_KEY];
      sharedState.runtime = new LgsvrRuntime(
        { microSettleMs: 15, sseKeepaliveMs: 5_000 },
        {
          async startServer(mcpUrl, mcpToken) {
            fake = await createFakeLgsvr({ mcpUrl, mcpToken });
            return fake.toServerHandle();
          },
        },
      );

      // UI runner whose active ctx.model is a virtual model (`provider: 'router'`)!
      const uiPi = createMockPi();
      agyLgsvrExtension(uiPi.api);
      const uiVirtualCtx = {
        ...createSessionCtx('virt-ui-sid', true, 'router'),
        modelRegistry: {},
      };
      await uiPi.emit('session_start', { type: 'session_start', reason: 'startup' }, uiVirtualCtx);

      // Subagent runner ALSO using virtual model (`provider: 'router'`) while borrowing 'virt-ui-sid'!
      const subPi = createMockPi();
      agyLgsvrExtension(subPi.api);
      const subVirtualCtx = {
        ...createSessionCtx('virt-ui-sid', false, 'router'),
        modelRegistry: {},
      };
      await subPi.emit(
        'session_start',
        { type: 'session_start', reason: 'startup' },
        subVirtualCtx,
      );

      await sharedState.runtime.listModels();

      // 1. Virtual-model subagent turn borrowing 'virt-ui-sid' MUST still be namespaced via LGSVR_TURN_PAYLOAD_BRAND!
      fake.enqueueScenario({ text: ['Virtual model subagent reply'] });
      const subRes = await subPi.providers
        .get(PROVIDER_ID)
        .streamSimple(
          model,
          normalizeContext({
            messages: [{ role: 'user', content: 'Virtual subagent turn', timestamp: 500 }],
          }),
          { sessionId: 'virt-ui-sid', onPayload: makeRunnerOnPayload(subPi, subVirtualCtx) },
        )
        .result();
      assert.equal(subRes.stopReason, 'stop');
      assert.equal(sharedState.runtime.getStatus().sessions.length, 1);
      assert.match(
        sharedState.runtime.getStatus().sessions[0].sessionId,
        /^runner:\d+:virt-ui-sid$/,
      );

      // 2. Non-branded cross-provider payload (e.g. auxiliary Anthropic/OpenAI request while ctx.model.provider === 'antigravity-lgsvr')
      // MUST be completely ignored by before_provider_request!
      const agyModelCtx = {
        ...createSessionCtx('virt-ui-sid', false, PROVIDER_ID),
        modelRegistry: {},
      };
      const foreignPayload = {
        model: 'claude-sonnet-4-20250514',
        max_tokens: 1024,
        sessionId: 'virt-ui-sid',
      };
      const [foreignResult] = await subPi.emit(
        'before_provider_request',
        { type: 'before_provider_request', payload: foreignPayload },
        agyModelCtx,
      );
      assert.equal(foreignResult, undefined);
      assert.equal(
        foreignPayload.sessionId,
        'virt-ui-sid',
        'cross-provider unbranded payload must not be mutated',
      );

      // 3. Ephemeral compaction request (`cacheRetention: 'none'`, random compaction sessionId)
      // MUST NOT pollute uiOwnerByRawSessionId, rawSessionOwners, ownedRawSessionIds, or subagentNamespacedSessionIds!
      fake.enqueueScenario({ text: ['Compaction summary'] });
      const compactRes = await uiPi.providers
        .get(PROVIDER_ID)
        .streamSimple(
          model,
          normalizeContext({
            messages: [{ role: 'user', content: 'Summarize conversation', timestamp: 501 }],
          }),
          {
            sessionId: 'compaction-ephemeral-uuid-999',
            cacheRetention: 'none',
            onPayload: makeRunnerOnPayload(uiPi, uiVirtualCtx),
          },
        )
        .result();
      assert.equal(compactRes.stopReason, 'stop');
      assert.equal(
        sharedState.uiOwnerByRawSessionId.has('compaction-ephemeral-uuid-999'),
        false,
        'ephemeral compaction turn must not register rawSid in uiOwnerByRawSessionId',
      );
      assert.equal(
        sharedState.rawSessionOwners.has('compaction-ephemeral-uuid-999'),
        false,
        'ephemeral compaction turn must not register rawSid in rawSessionOwners',
      );

      // 4. Upstream before_provider_request handler registered BEFORE agyLgsvrExtension returning a spread clone
      // (`{ ...event.payload, systemPrompt: 'rewritten' }`, dropping non-enumerable symbols & object identity)
      // MUST STILL be recognized via AsyncLocalStorage + structural shape on a shared-sessionId subagent!
      const upstreamSubPi = createMockPi();
      upstreamSubPi.api.on('before_provider_request', (ev) => {
        if (ev?.payload && typeof ev.payload === 'object') {
          return {
            ...ev.payload,
            systemPrompt: 'rewritten by upstream extension',
          };
        }
        return undefined;
      });
      agyLgsvrExtension(upstreamSubPi.api);
      const upstreamSubCtx = {
        ...createSessionCtx('virt-ui-sid', false, 'router'),
        modelRegistry: {},
      };
      await upstreamSubPi.emit(
        'session_start',
        { type: 'session_start', reason: 'startup' },
        upstreamSubCtx,
      );

      let observedRewrittenPayload = null;
      fake.enqueueScenario({ text: ['Upstream spread subagent reply'] });
      const upstreamRes = await upstreamSubPi.providers
        .get(PROVIDER_ID)
        .streamSimple(
          model,
          normalizeContext({
            systemPrompt: 'original system prompt',
            messages: [{ role: 'user', content: 'Upstream clone subagent turn', timestamp: 502 }],
          }),
          {
            sessionId: 'virt-ui-sid',
            onPayload: async (payload) => {
              let current = payload;
              const handlers = upstreamSubPi.eventHandlers.get('before_provider_request') ?? [];
              for (const h of handlers) {
                const res = await h({ type: 'before_provider_request', payload: current }, upstreamSubCtx);
                if (res !== undefined) {
                  current = res;
                }
              }
              observedRewrittenPayload = current;
              return current;
            },
          },
        )
        .result();
      assert.equal(upstreamRes.stopReason, 'stop');
      assert.ok(observedRewrittenPayload);
      assert.equal(observedRewrittenPayload.systemPrompt, 'rewritten by upstream extension');
      assert.match(
        observedRewrittenPayload.sessionId,
        /^runner:\d+:virt-ui-sid$/,
        'spread-cloned payload from upstream before_provider_request must still be namespaced',
      );

      await upstreamSubPi.emit(
        'session_shutdown',
        { type: 'session_shutdown', reason: 'quit' },
        upstreamSubCtx,
      );

      await subPi.emit(
        'session_shutdown',
        { type: 'session_shutdown', reason: 'quit' },
        subVirtualCtx,
      );
      await uiPi.emit(
        'session_shutdown',
        { type: 'session_shutdown', reason: 'quit' },
        uiVirtualCtx,
      );
      assert.equal(sharedState.runtime.getStatus().disposed, true);
    } finally {
      await cleanupGlobalSingleton();
      if (fake) {
        await fake.close();
      }
    }
  });

  it('does not leak mountedInstances when a cold unused mount overwrites shared streamSimple and executes raw streamSimple without onPayload before headless quit', async () => {
    await cleanupGlobalSingleton();
    let fake = null;

    const sharedModelRuntime = new Map();
    function createSharedRuntimePi() {
      const base = createMockPi();
      const origRegister = base.api.registerProvider.bind(base.api);
      base.api.registerProvider = (name, config) => {
        origRegister(name, config);
        sharedModelRuntime.set(name, config);
      };
      return base;
    }

    try {
      const seedPi = createMockPi();
      agyLgsvrExtension(seedPi.api);
      await seedPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' });

      const { LgsvrRuntime } = await import('../src/runtime.ts');
      const sharedState = globalThis[SINGLETON_KEY];
      sharedState.runtime = new LgsvrRuntime(
        { microSettleMs: 15, sseKeepaliveMs: 5_000 },
        {
          async startServer(mcpUrl, mcpToken) {
            fake = await createFakeLgsvr({ mcpUrl, mcpToken });
            return fake.toServerHandle();
          },
        },
      );

      // Active headless top-level runner
      const headlessPi = createSharedRuntimePi();
      agyLgsvrExtension(headlessPi.api);
      const headlessCtx = { ...createSessionCtx('headless-raw-sid', false), modelRegistry: {} };
      await headlessPi.emit(
        'session_start',
        { type: 'session_start', reason: 'startup' },
        headlessCtx,
      );
      assert.equal(sharedState.mountedInstances.size, 1);

      // Cold unused mount overwrites sharedModelRuntime's registered provider, never emits session_start or session_shutdown
      const coldUnusedPi = createSharedRuntimePi();
      agyLgsvrExtension(coldUnusedPi.api);
      assert.equal(sharedState.mountedInstances.size, 1);

      const model = {
        id: 'gemini-3-flash',
        name: 'Gemini 3 Flash',
        api: PROVIDER_API,
        provider: PROVIDER_ID,
        baseUrl: 'lgsvr://local',
        input: ['text', 'image'],
        reasoning: true,
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
        contextWindow: 1_048_576,
        maxTokens: 65_536,
      };

      await sharedState.runtime.listModels();
      fake.enqueueScenario({ text: ['Raw streamSimple through cold mount closure'] });

      // Raw streamSimple call without onPayload invokes coldUnusedPi's overwritten streamSimple closure!
      const rawRes = await sharedModelRuntime
        .get(PROVIDER_ID)
        .streamSimple(
          model,
          normalizeContext({
            messages: [{ role: 'user', content: 'Raw call without onPayload', timestamp: 600 }],
          }),
          { sessionId: 'headless-raw-sid' },
        )
        .result();
      assert.equal(rawRes.stopReason, 'stop');
      assert.equal(
        sharedState.mountedInstances.size,
        1,
        'cold mount without active RunnerState must not be added to mountedInstances on raw streamSimple',
      );

      // Headless top-level session quits -> mountedInstances hits 0 and runtime disposes cleanly!
      await headlessPi.emit(
        'session_shutdown',
        { type: 'session_shutdown', reason: 'quit' },
        headlessCtx,
      );
      assert.equal(sharedState.mountedInstances.size, 0);
      assert.equal(sharedState.runtime.getStatus().disposed, true);
    } finally {
      await cleanupGlobalSingleton();
      if (fake) {
        await fake.close();
      }
    }
  });

  it('initiates teardownSessionTurn on tick 0 ahead of async resetSession RPCs when pruning multiple invalidated SDK subagents so an immediately resuming session is not canceled', async () => {
    await cleanupGlobalSingleton();
    let fake = null;

    function createInvalidatableSubagentCtx(sessionId) {
      let invalidated = false;
      const mr = {};
      const sm = {
        getSessionId() {
          return sessionId;
        },
      };
      return {
        invalidate() {
          invalidated = true;
        },
        ctx: {
          get hasUI() {
            if (invalidated) {
              throw new Error('ExtensionRunner has been invalidated');
            }
            return false;
          },
          get model() {
            if (invalidated) {
              throw new Error('ExtensionRunner has been invalidated');
            }
            return { id: 'gemini-3-flash', provider: PROVIDER_ID, api: PROVIDER_API };
          },
          get modelRegistry() {
            if (invalidated) {
              throw new Error('ExtensionRunner has been invalidated');
            }
            return mr;
          },
          get sessionManager() {
            if (invalidated) {
              throw new Error('ExtensionRunner has been invalidated');
            }
            return sm;
          },
        },
      };
    }

    function makeRunnerOnPayload(runnerPi, runnerCtx) {
      return async (payload) => {
        let current = payload;
        const results = await runnerPi.emit(
          'before_provider_request',
          { type: 'before_provider_request', payload: current },
          runnerCtx,
        );
        for (const res of results) {
          if (res !== undefined) {
            current = res;
          }
        }
        return current;
      };
    }

    const model = {
      id: 'gemini-3-flash',
      name: 'Gemini 3 Flash',
      api: PROVIDER_API,
      provider: PROVIDER_ID,
      baseUrl: 'lgsvr://local',
      input: ['text', 'image'],
      reasoning: true,
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
      contextWindow: 1_048_576,
      maxTokens: 65_536,
    };
    const toolDef = {
      name: 'read_file',
      description: 'Read file',
      parameters: { type: 'object', properties: { path: { type: 'string' } } },
    };

    try {
      const seedPi = createMockPi();
      agyLgsvrExtension(seedPi.api);
      await seedPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' });

      const { LgsvrRuntime } = await import('../src/runtime.ts');
      const sharedState = globalThis[SINGLETON_KEY];
      sharedState.runtime = new LgsvrRuntime(
        { microSettleMs: 15, sseKeepaliveMs: 5_000 },
        {
          async startServer(mcpUrl, mcpToken) {
            fake = await createFakeLgsvr({ mcpUrl, mcpToken });
            return fake.toServerHandle();
          },
        },
      );

      // UI session owns 'ui-sid'
      const uiPi = createMockPi();
      agyLgsvrExtension(uiPi.api);
      const uiCtx = { ...createSessionCtx('ui-sid', true), modelRegistry: {} };
      await uiPi.emit('session_start', { type: 'session_start', reason: 'startup' }, uiCtx);

      await sharedState.runtime.listModels();

      // Unbound SDK Subagent A borrows 'ui-sid' -> populates subagentNamespacedSessionIds ('runner:<A>:ui-sid')
      const subAPi = createMockPi();
      agyLgsvrExtension(subAPi.api);
      const subA = createInvalidatableSubagentCtx('ui-sid');
      fake.enqueueScenario({ text: ['Subagent A finished'] });
      const subARes = await subAPi.providers
        .get(PROVIDER_ID)
        .streamSimple(
          model,
          normalizeContext({
            tools: [toolDef],
            messages: [{ role: 'user', content: 'Subagent A work', timestamp: 700 }],
          }),
          { sessionId: 'ui-sid', onPayload: makeRunnerOnPayload(subAPi, subA.ctx) },
        )
        .result();
      assert.equal(subARes.stopReason, 'stop');

      // Unbound SDK Subagent B runs on its own 'task-sid' and parks on tool_use -> populates ownedRawSessionIds ('task-sid')
      const subBPi = createMockPi();
      agyLgsvrExtension(subBPi.api);
      const subB = createInvalidatableSubagentCtx('task-sid');
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-stale-b', name: 'read_file', args: { path: 'stale.txt' } }]],
      });
      const subBRes = await subBPi.providers
        .get(PROVIDER_ID)
        .streamSimple(
          model,
          normalizeContext({
            tools: [toolDef],
            messages: [{ role: 'user', content: 'Subagent B park task-sid', timestamp: 701 }],
          }),
          { sessionId: 'task-sid', onPayload: makeRunnerOnPayload(subBPi, subB.ctx) },
        )
        .result();
      assert.equal(subBRes.stopReason, 'toolUse');
      assert.equal(sharedState.runtime.getStatus().parkedSessionCount, 1);

      // Both SDK Subagents A and B are disposed via AgentSession.dispose() without session_shutdown!
      subA.invalidate();
      subB.invalidate();

      // Session C immediately resumes 'task-sid' and parks a brand-new tool_use turn!
      const sessionCPi = createMockPi();
      agyLgsvrExtension(sessionCPi.api);
      const sessionCCtx = { ...createSessionCtx('task-sid', false), modelRegistry: {} };
      await sessionCPi.emit(
        'session_start',
        { type: 'session_start', reason: 'resume' },
        sessionCCtx,
      );

      const cPrompt = { role: 'user', content: 'Session C fresh turn on task-sid', timestamp: 702 };
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-fresh-c', name: 'read_file', args: { path: 'fresh.txt' } }]],
        postToolText: ['Session C Step 1 completed cleanly!'],
      });
      const cTurn1 = await sessionCPi.providers
        .get(PROVIDER_ID)
        .streamSimple(
          model,
          normalizeContext({ tools: [toolDef], messages: [cPrompt] }),
          { sessionId: 'task-sid', onPayload: makeRunnerOnPayload(sessionCPi, sessionCCtx) },
        )
        .result();
      assert.equal(cTurn1.stopReason, 'toolUse');

      // Allow any in-flight async DeleteCascadeTrajectory / CancelCascadeInvocation promises to settle
      await new Promise((resolve) => setTimeout(resolve, 40));

      assert.equal(
        sharedState.runtime.getStatus().parkedSessionCount,
        1,
        'Session C fresh parked turn must NOT be canceled by late teardownSessionTurn queued behind async resetSession',
      );

      // Session C resumes Step 1 with toolResult for tc-fresh-c and succeeds without starting a new cascade!
      const startCascadesBeforeStep1 = fake.rpcLog.filter(
        (r) => r.method === 'StartCascade',
      ).length;
      const cTurn2 = await sessionCPi.providers
        .get(PROVIDER_ID)
        .streamSimple(
          model,
          normalizeContext({
            tools: [toolDef],
            messages: [
              cPrompt,
              cTurn1,
              {
                role: 'toolResult',
                toolCallId: 'tc-fresh-c',
                toolName: 'read_file',
                content: [{ type: 'text', text: 'fresh.txt contents' }],
                isError: false,
                timestamp: 703,
              },
            ],
          }),
          { sessionId: 'task-sid', onPayload: makeRunnerOnPayload(sessionCPi, sessionCCtx) },
        )
        .result();
      assert.equal(cTurn2.stopReason, 'stop');
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'StartCascade').length,
        startCascadesBeforeStep1,
        'Session C Step 1 must resume its parked cascade directly',
      );
      assert.equal(sharedState.runtime.getStatus().parkedSessionCount, 0);

      await sessionCPi.emit(
        'session_shutdown',
        { type: 'session_shutdown', reason: 'quit' },
        sessionCCtx,
      );
      await uiPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, uiCtx);
      assert.equal(sharedState.runtime.getStatus().disposed, true);
    } finally {
      await cleanupGlobalSingleton();
      if (fake) {
        await fake.close();
      }
    }
  });

  it('updates status bar pill on session_start, model_select, and /agy-lgsvr commands, clears on other providers, and handles headless ctx.ui cleanly', async () => {
    let fake = null;
    const mockPi = createMockPi();
    agyLgsvrExtension(mockPi.api, {
      async startServer(mcpUrl, mcpToken) {
        fake = await createFakeLgsvr({ mcpUrl, mcpToken });
        return fake.toServerHandle();
      },
    });

    try {
      const statusCalls = [];
      const notifications = [];
      const uiCtx = {
        ...createSessionCtx('pill-sess-1', true, PROVIDER_ID),
        ui: {
          notify(message, type = 'info') {
            notifications.push({ message, type });
          },
          setStatus(key, text) {
            statusCalls.push({ key, text });
          },
        },
      };

      // Cold session_start: no cached models yet -> pill is undefined
      await mockPi.emit('session_start', { type: 'session_start', reason: 'startup' }, uiCtx);
      assert.deepEqual(statusCalls.at(-1), { key: 'agy-lgsvr-quota', text: undefined });

      // /agy-lgsvr quota populates cache and updates pill to AGY 85%
      await mockPi.commands.get('agy-lgsvr').handler('quota', uiCtx);
      assert.deepEqual(statusCalls.at(-1), { key: 'agy-lgsvr-quota', text: 'AGY 85%' });

      // Switching to a non-antigravity-lgsvr provider clears the pill
      const otherProviderCtx = {
        ...uiCtx,
        model: { id: 'gpt-5', provider: 'openai', api: 'openai-responses' },
      };
      await mockPi.emit('model_select', { type: 'model_select' }, otherProviderCtx);
      assert.deepEqual(statusCalls.at(-1), { key: 'agy-lgsvr-quota', text: undefined });

      // Switching back restores the pill
      await mockPi.emit('model_select', { type: 'model_select' }, uiCtx);
      assert.deepEqual(statusCalls.at(-1), { key: 'agy-lgsvr-quota', text: 'AGY 85%' });

      // /agy-lgsvr quota used updates pill to AGY 15%
      await mockPi.commands.get('agy-lgsvr').handler('quota used', uiCtx);
      assert.deepEqual(statusCalls.at(-1), { key: 'agy-lgsvr-quota', text: 'AGY 15%' });

      // Headless ctx without setStatus or custom works cleanly
      const headlessOut = createMockCommandContext();
      const headlessCtx = {
        ...createSessionCtx('headless-pill', false, PROVIDER_ID),
        ui: headlessOut.ctx.ui,
      };
      await mockPi.emit('session_start', { type: 'session_start', reason: 'startup' }, headlessCtx);
      await mockPi.emit('model_select', { type: 'model_select' }, headlessCtx);
      await mockPi.commands.get('agy-lgsvr').handler('refresh', headlessOut.ctx);
      assert.equal(headlessOut.notifications.at(-1).type, 'info');

      await mockPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, headlessCtx);
      await mockPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, uiCtx);
    } finally {
      if (fake) {
        await fake.close();
      }
    }
  });

  it('emits singleton-scoped <=20% and <=5% proactive alerts once per reset window on agent_settled, never cold-starts, and re-checks provider after async resolve', async () => {
    await cleanupGlobalSingleton();
    let fake = null;
    let startCount = 0;

    try {
      const uiPi1 = createMockPi();
      agyLgsvrExtension(uiPi1.api);
      const sharedState = globalThis[SINGLETON_KEY];
      await sharedState.runtime.dispose();

      const mutableModels = {
        'gemini-3-flash': {
          displayName: 'Gemini 3 Flash',
          model: 'MODEL_M18',
          maxTokens: 1_048_576,
          maxOutputTokens: 65_536,
          supportsImages: true,
          supportsThinking: true,
          thinkingLevel: 'medium',
          quotaInfo: { remainingFraction: 0.15, resetTime: '2026-12-15T00:00:00Z' },
        },
      };
      const { LgsvrRuntime } = await import('../src/runtime.ts');
      sharedState.runtime = new LgsvrRuntime(
        { quotaTtlMs: 0 },
        {
          async startServer(mcpUrl, mcpToken) {
            startCount += 1;
            fake = await createFakeLgsvr({
              mcpUrl,
              mcpToken,
              models: mutableModels,
            });
            return fake.toServerHandle();
          },
        },
      );

      const statusCalls = [];
      const notifications = [];
      const uiCtx = {
        ...createSessionCtx('proactive-sess', true, PROVIDER_ID),
        ui: {
          notify(message, type = 'info') {
            notifications.push({ message, type });
          },
          setStatus(key, text) {
            statusCalls.push({ key, text });
          },
        },
      };

      // 1. Cold runtime: agent_settled MUST NOT cold-start the server
      await uiPi1.emit('agent_settled', { type: 'agent_settled' }, uiCtx);
      await new Promise((r) => setTimeout(r, 20));
      assert.equal(startCount, 0);
      assert.equal(notifications.length, 0);

      // 2. Warm up runtime via listModels
      await sharedState.runtime.listModels({ force: true });
      assert.equal(startCount, 1);

      // 3. First agent_settled at 15% emits warning once and sets pill
      await uiPi1.emit('agent_settled', { type: 'agent_settled' }, uiCtx);
      await new Promise((r) => setTimeout(r, 40));
      assert.deepEqual(statusCalls.at(-1), { key: 'agy-lgsvr-quota', text: 'AGY 15%' });
      assert.equal(notifications.length, 1);
      assert.equal(notifications[0].type, 'warning');

      // 4. Second agent_settled at same resetTime does NOT re-emit
      await uiPi1.emit('agent_settled', { type: 'agent_settled' }, uiCtx);
      await new Promise((r) => setTimeout(r, 40));
      assert.equal(notifications.length, 1);

      // 5. After /reload (new mount sharing singleton warnedQuotaKeys), still does NOT re-emit
      await uiPi1.emit('session_shutdown', { type: 'session_shutdown', reason: 'reload' }, uiCtx);
      const uiPi2 = createMockPi();
      agyLgsvrExtension(uiPi2.api);
      await uiPi2.emit('session_start', { type: 'session_start', reason: 'reload' }, uiCtx);
      await uiPi2.emit('agent_settled', { type: 'agent_settled' }, uiCtx);
      await new Promise((r) => setTimeout(r, 40));
      assert.equal(notifications.length, 1);

      // 6. Drop to 4% in same reset window -> emits error once
      mutableModels['gemini-3-flash'].quotaInfo.remainingFraction = 0.04;
      fake.setModels(mutableModels);
      await uiPi2.emit('agent_settled', { type: 'agent_settled' }, uiCtx);
      await new Promise((r) => setTimeout(r, 40));
      assert.equal(notifications.length, 2);
      assert.equal(notifications[1].type, 'error');
      assert.deepEqual(statusCalls.at(-1), { key: 'agy-lgsvr-quota', text: 'AGY 4%' });

      // 7. New reset window jumping straight to 3% -> emits ONLY error (no separate warning)
      mutableModels['gemini-3-flash'].quotaInfo.resetTime = '2026-12-16T00:00:00Z';
      mutableModels['gemini-3-flash'].quotaInfo.remainingFraction = 0.03;
      fake.setModels(mutableModels);
      await uiPi2.emit('agent_settled', { type: 'agent_settled' }, uiCtx);
      await new Promise((r) => setTimeout(r, 40));
      assert.equal(notifications.length, 3);
      assert.equal(notifications[2].type, 'error');

      // 8. Provider switches away while getQuota is in flight -> no status/notify after resolve
      mutableModels['gemini-3-flash'].quotaInfo.resetTime = '2026-12-17T00:00:00Z';
      fake.setModels(mutableModels);
      const origGetQuota = sharedState.runtime.getQuota.bind(sharedState.runtime);
      let releaseQuota;
      sharedState.runtime.getQuota = (opts) =>
        new Promise((resolve) => {
          releaseQuota = () => resolve(origGetQuota(opts));
        });
      const statusCountBefore = statusCalls.length;
      const notifyCountBefore = notifications.length;
      await uiPi2.emit('agent_settled', { type: 'agent_settled' }, uiCtx);
      uiCtx.model = { id: 'gpt-5', provider: 'openai', api: 'openai-responses' };
      releaseQuota();
      await new Promise((r) => setTimeout(r, 40));
      assert.equal(statusCalls.length, statusCountBefore);
      assert.equal(notifications.length, notifyCountBefore);

      await uiPi2.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, uiCtx);
    } finally {
      await cleanupGlobalSingleton();
      if (fake) {
        await fake.close();
      }
    }
  });

  it('wraps /agy-lgsvr quota and /agy-lgsvr refresh in guarded BorderedLoader when ctx.hasUI && ctx.ui.custom', async () => {
    initTheme(undefined, false);
    let fake = null;
    const mockPi = createMockPi();
    agyLgsvrExtension(mockPi.api, {
      async startServer(mcpUrl, mcpToken) {
        fake = await createFakeLgsvr({ mcpUrl, mcpToken });
        return fake.toServerHandle();
      },
    });

    try {
      let customCallCount = 0;
      const notifications = [];
      const mockTui = { requestRender() {} };
      const mockTheme = { fg(_color, text) { return text; } };

      const makeUiCommandCtx = (abortImmediately = false) => ({
        hasUI: true,
        model: { id: 'gemini-3-flash', provider: PROVIDER_ID, api: PROVIDER_API },
        ui: {
          notify(message, type = 'info') {
            notifications.push({ message, type });
          },
          setStatus() {},
          async custom(factory) {
            customCallCount += 1;
            return await new Promise((resolve) => {
              const component = factory(mockTui, mockTheme, {}, (result) => {
                component.dispose?.();
                resolve(result);
              });
              if (abortImmediately) {
                component.handleInput('\x1b');
              }
            });
          },
        },
      });

      await mockPi.commands.get('agy-lgsvr').handler('quota', makeUiCommandCtx(false));
      await mockPi.commands.get('agy-lgsvr').handler('refresh', makeUiCommandCtx(false));
      await mockPi.commands.get('agy-lgsvr').handler('models', makeUiCommandCtx(false));
      assert.equal(customCallCount, 3);
      assert.equal(notifications.length, 3);
      assert.equal(notifications[0].type, 'info');
      assert.equal(notifications[1].type, 'info');
      assert.equal(notifications[2].type, 'info');

      // Canceling via BorderedLoader onAbort exits silently without error notification
      await mockPi.commands.get('agy-lgsvr').handler('quota', makeUiCommandCtx(true));
      await mockPi.commands.get('agy-lgsvr').handler('models', makeUiCommandCtx(true));
      assert.equal(customCallCount, 5);
      assert.equal(notifications.length, 3);
    } finally {
      await mockPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' });
      if (fake) {
        await fake.close();
      }
    }
  });

  it('auto-registers provider models via onModelsChanged and unsubscribes only on mount teardown', async () => {
    await cleanupGlobalSingleton();
    let fake = null;

    try {
      const basePi = createMockPi();
      agyLgsvrExtension(basePi.api);
      const sharedState = globalThis[SINGLETON_KEY];
      await sharedState.runtime.dispose();

      const { LgsvrRuntime } = await import('../src/runtime.ts');
      sharedState.runtime = new LgsvrRuntime(undefined, {
        async startServer(mcpUrl, mcpToken) {
          fake = await createFakeLgsvr({ mcpUrl, mcpToken });
          return fake.toServerHandle();
        },
      });

      const uiPi = createMockPi();
      agyLgsvrExtension(uiPi.api);
      const uiCtx = createSessionCtx('auto-reg-sid', true, PROVIDER_ID);
      await uiPi.emit('session_start', { type: 'session_start', reason: 'startup' }, uiCtx);

      const historyBefore = uiPi.providerHistory.length;
      await sharedState.runtime.listModels({ force: true });
      assert.equal(uiPi.providerHistory.length, historyBefore + 1);
      assert.equal(uiPi.providers.get(PROVIDER_ID).models.length, 3);

      // Quota-only or identical catalog updates must not re-register the provider
      await sharedState.runtime.listModels({ force: true });
      assert.equal(uiPi.providerHistory.length, historyBefore + 1);

      // Session replacement ('new') unsubscribes the outgoing ExtensionRunner mount cleanly
      // (Pi 1.9.1 disposes & invalidates the outgoing runner immediately after session_shutdown).
      await uiPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'new' }, uiCtx);
      const historyAfterNew = uiPi.providerHistory.length;
      fake.setModels(withFlashOverrides({ maxOutputTokens: 32_768 }));
      await sharedState.runtime.listModels({ force: true });
      assert.equal(uiPi.providerHistory.length, historyAfterNew);

      // If a legacy in-place host reuses the same mount and emits session_start('new'), it re-subscribes.
      await uiPi.emit('session_start', { type: 'session_start', reason: 'new' }, uiCtx);
      await sharedState.runtime.listModels({ force: true });
      assert.equal(uiPi.providerHistory.length, historyAfterNew + 1);

      // Mount teardown ('reload') must unsubscribe cleanly
      await uiPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'reload' }, uiCtx);
      const historyAfterReload = uiPi.providerHistory.length;
      fake.setModels(DEFAULT_FAKE_MODELS);
      await sharedState.runtime.listModels({ force: true });
      assert.equal(uiPi.providerHistory.length, historyAfterReload);
    } finally {
      await cleanupGlobalSingleton();
      if (fake) {
        await fake.close();
      }
    }
  });

  it('tears down parked turns on session_tree and session_compact while respecting subagent runner isolation', async () => {
    await cleanupGlobalSingleton();
    let fake = null;

    try {
      const seedPi = createMockPi();
      agyLgsvrExtension(seedPi.api);
      const sharedState = globalThis[SINGLETON_KEY];
      await sharedState.runtime.dispose();

      const { LgsvrRuntime } = await import('../src/runtime.ts');
      sharedState.runtime = new LgsvrRuntime(
        { microSettleMs: 15, sseKeepaliveMs: 5_000 },
        {
          async startServer(mcpUrl, mcpToken) {
            fake = await createFakeLgsvr({ mcpUrl, mcpToken });
            return fake.toServerHandle();
          },
        },
      );

      const uiPi = createMockPi();
      agyLgsvrExtension(uiPi.api);
      const subPi = createMockPi();
      agyLgsvrExtension(subPi.api);

      const uiCtx = { ...createSessionCtx('shared-tree-sid', true, PROVIDER_ID), modelRegistry: {} };
      const subCtx = { ...createSessionCtx('shared-tree-sid', false, PROVIDER_ID), modelRegistry: {} };

      await uiPi.emit('session_start', { type: 'session_start', reason: 'startup' }, uiCtx);
      await subPi.emit('session_start', { type: 'session_start', reason: 'startup' }, subCtx);
      await sharedState.runtime.listModels({ force: true });

      const model = {
        id: 'gemini-3-flash',
        name: 'Gemini 3 Flash',
        api: PROVIDER_API,
        provider: PROVIDER_ID,
        baseUrl: 'lgsvr://local',
        input: ['text', 'image'],
        reasoning: true,
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
        contextWindow: 1_048_576,
        maxTokens: 65_536,
      };
      const toolDef = {
        name: 'read_file',
        description: 'Read a file',
        parameters: { type: 'object', properties: { path: { type: 'string' } }, required: ['path'] },
      };

      const makeOnPayload = (piHarness, ctx) => async (payload) => {
        const res = await piHarness.emit('before_provider_request', { payload }, ctx);
        return res.find((r) => r !== undefined) ?? payload;
      };

      // Park UI turn
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-ui-tree', name: 'read_file', args: { path: 'ui.txt' } }]],
        postToolText: ['UI resumed after subagent session_tree'],
      });
      const uiPrompt = { role: 'user', content: 'UI parked turn', timestamp: 800 };
      const uiTurn1 = await uiPi.providers
        .get(PROVIDER_ID)
        .streamSimple(model, normalizeContext({ tools: [toolDef], messages: [uiPrompt] }), {
          sessionId: 'shared-tree-sid',
          onPayload: makeOnPayload(uiPi, uiCtx),
        })
        .result();
      assert.equal(uiTurn1.stopReason, 'toolUse');

      // Park subagent turn sharing the same raw sessionId
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-sub-tree', name: 'read_file', args: { path: 'sub.txt' } }]],
        postToolText: ['Subagent unused'],
      });
      const subPrompt = { role: 'user', content: 'Subagent parked turn', timestamp: 801 };
      const subTurn1 = await subPi.providers
        .get(PROVIDER_ID)
        .streamSimple(model, normalizeContext({ tools: [toolDef], messages: [subPrompt] }), {
          sessionId: 'shared-tree-sid',
          onPayload: makeOnPayload(subPi, subCtx),
        })
        .result();
      assert.equal(subTurn1.stopReason, 'toolUse');
      assert.equal(sharedState.runtime.getStatus().parkedSessionCount, 2);

      // Subagent emits session_tree -> tears down ONLY subagent's namespaced parked turn!
      await subPi.emit('session_tree', { type: 'session_tree' }, subCtx);
      assert.equal(sharedState.runtime.getStatus().parkedSessionCount, 1);

      // UI resumes Step 1 on its intact parked turn
      const uiTurn2 = await uiPi.providers
        .get(PROVIDER_ID)
        .streamSimple(
          model,
          normalizeContext({
            tools: [toolDef],
            messages: [
              uiPrompt,
              uiTurn1,
              {
                role: 'toolResult',
                toolCallId: 'tc-ui-tree',
                toolName: 'read_file',
                content: [{ type: 'text', text: 'ui.txt content' }],
                isError: false,
                timestamp: 802,
              },
            ],
          }),
          {
            sessionId: 'shared-tree-sid',
            onPayload: makeOnPayload(uiPi, uiCtx),
          },
        )
        .result();
      assert.equal(uiTurn2.stopReason, 'stop');
      assert.equal(sharedState.runtime.getStatus().parkedSessionCount, 0);

      // Park another UI turn and emit session_compact -> tears down UI parked turn
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-ui-compact', name: 'read_file', args: { path: 'c.txt' } }]],
        postToolText: ['unused'],
      });
      const uiTurn3 = await uiPi.providers
        .get(PROVIDER_ID)
        .streamSimple(
          model,
          normalizeContext({
            tools: [toolDef],
            messages: [
              uiPrompt,
              uiTurn1,
              {
                role: 'toolResult',
                toolCallId: 'tc-ui-tree',
                toolName: 'read_file',
                content: [{ type: 'text', text: 'ui.txt content' }],
                isError: false,
                timestamp: 802,
              },
              uiTurn2,
              { role: 'user', content: 'Park before compact', timestamp: 803 },
            ],
          }),
          {
            sessionId: 'shared-tree-sid',
            onPayload: makeOnPayload(uiPi, uiCtx),
          },
        )
        .result();
      assert.equal(uiTurn3.stopReason, 'toolUse');
      assert.equal(sharedState.runtime.getStatus().parkedSessionCount, 1);

      await uiPi.emit('session_compact', { type: 'session_compact' }, uiCtx);
      assert.equal(sharedState.runtime.getStatus().parkedSessionCount, 0);

      await subPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, subCtx);
      await uiPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, uiCtx);
    } finally {
      await cleanupGlobalSingleton();
      if (fake) {
        await fake.close();
      }
    }
  });

  it('persists cold-start /agy-lgsvr quota used to quota-display.json, reads it on subsequent cold-start /agy-lgsvr quota, and guards undefined custom loader outcome', async () => {
    const tempHome = mkdtempSync(join(realpathSync(tmpdir()), 'pi-agy-lgsvr-quota-cold-'));
    const prevEnv = process.env.PI_AGY_LGSVR_QUOTA_DISPLAY;
    delete process.env.PI_AGY_LGSVR_QUOTA_DISPLAY;
    let fake1;
    let fake2;
    let pi1;
    let pi2;

    try {
      // Cold-start instance 1: /agy-lgsvr quota used must start server, then persist quota-display.json
      pi1 = createMockPi();
      agyLgsvrExtension(pi1.api, {
        async startServer(mcpUrl, mcpToken) {
          fake1 = await createFakeLgsvr({ mcpUrl, mcpToken });
          return { ...fake1.toServerHandle(), persistentHomeDir: tempHome };
        },
      });

      const cmd1 = pi1.commands.get('agy-lgsvr');
      const { ctx: cmdCtx1, notifications: notes1 } = createMockCommandContext();
      await cmd1.handler('quota used', cmdCtx1);

      const persistedPath = join(tempHome, 'quota-display.json');
      assert.equal(existsSync(persistedPath), true, 'cold-start /agy-lgsvr quota used must persist quota-display.json');
      assert.equal(JSON.parse(readFileSync(persistedPath, 'utf8')).mode, 'used');
      assert.match(notes1.at(-1)?.message ?? '', /15%\s+used/i);

      // Guard: ctx.ui.custom resolving undefined cancels cleanly without throwing
      const cancelNotes = [];
      await cmd1.handler('quota', {
        hasUI: true,
        ui: {
          notify(message, type = 'info') {
            cancelNotes.push({ message, type });
          },
          async custom() {
            return undefined;
          },
        },
      });
      assert.equal(cancelNotes.length, 0);

      await pi1.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, {});
      pi1 = undefined;

      // Cold-start instance 2: /agy-lgsvr quota (no arg) must read 'used' from quota-display.json after startup
      pi2 = createMockPi();
      agyLgsvrExtension(pi2.api, {
        async startServer(mcpUrl, mcpToken) {
          fake2 = await createFakeLgsvr({ mcpUrl, mcpToken });
          return { ...fake2.toServerHandle(), persistentHomeDir: tempHome };
        },
      });

      const cmd2 = pi2.commands.get('agy-lgsvr');
      const { ctx: cmdCtx2, notifications: notes2 } = createMockCommandContext();
      await cmd2.handler('quota', cmdCtx2);
      assert.match(notes2.at(-1)?.message ?? '', /15%\s+used/i);

      await pi2.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, {});
      pi2 = undefined;
    } finally {
      if (pi1) await pi1.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, {});
      if (pi2) await pi2.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, {});
      if (prevEnv === undefined) {
        delete process.env.PI_AGY_LGSVR_QUOTA_DISPLAY;
      } else {
        process.env.PI_AGY_LGSVR_QUOTA_DISPLAY = prevEnv;
      }
      if (fake1) await fake1.close();
      if (fake2) await fake2.close();
      rmSync(tempHome, { recursive: true, force: true });
    }
  });

  it('prevents hasUI: false subagents from mutating or clearing the primary UI quota status pill on session_start/model_select', async () => {
    let fake;
    let pi;
    const statusMap = new Map();
    const sharedUi = {
      notify() {},
      setStatus(key, text) {
        if (text === undefined) {
          statusMap.delete(key);
        } else {
          statusMap.set(key, text);
        }
      },
    };
    const uiCtx = {
      hasUI: true,
      model: { id: 'gemini-3-flash', provider: PROVIDER_ID, api: PROVIDER_API },
      sessionManager: { getSessionId: () => 'ui-pill-sid' },
      ui: sharedUi,
    };

    try {
      pi = createMockPi();
      agyLgsvrExtension(pi.api, {
        async startServer(mcpUrl, mcpToken) {
          fake = await createFakeLgsvr({ mcpUrl, mcpToken });
          return fake.toServerHandle();
        },
      });

      await pi.commands.get('agy-lgsvr').handler('refresh', uiCtx);
      assert.equal(statusMap.get('agy-lgsvr-quota'), 'AGY 85%');

      // Non-UI subagent (hasUI: false) on another provider fires session_start and model_select
      const subCtx = {
        hasUI: false,
        model: { id: 'gpt-4o', provider: 'openai', api: 'openai-responses' },
        sessionManager: { getSessionId: () => 'sub-pill-sid' },
        ui: sharedUi,
      };
      await pi.emit('session_start', { type: 'session_start', reason: 'startup' }, subCtx);
      await pi.emit('model_select', { type: 'model_select' }, subCtx);
      assert.equal(
        statusMap.get('agy-lgsvr-quota'),
        'AGY 85%',
        'non-UI subagent must not clear primary UI quota status pill',
      );
      await pi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, subCtx);
    } finally {
      if (pi) await pi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, uiCtx);
      if (fake) await fake.close();
    }
  });

  it('prevents stale/invalidated ExtensionRunner mounts from throwing on catalog refresh after session switch or direct dispose', async () => {
    await cleanupGlobalSingleton();
    let fake = null;
    const origConsoleError = console.error;
    const consoleErrors = [];
    console.error = (...args) => {
      consoleErrors.push(args.map((a) => String(a)).join(' '));
    };

    try {
      const seedPi = createMockPi();
      agyLgsvrExtension(seedPi.api);
      const sharedState = globalThis[SINGLETON_KEY];
      await sharedState.runtime.dispose();

      const { LgsvrRuntime } = await import('../src/runtime.ts');
      sharedState.runtime = new LgsvrRuntime(undefined, {
        async startServer(mcpUrl, mcpToken) {
          fake = await createFakeLgsvr({ mcpUrl, mcpToken });
          return fake.toServerHandle();
        },
      });

      // 1. Outgoing runner on /resume is disposed & invalidated by Pi 1.9.1 right after session_shutdown
      for (const reason of ['new', 'resume', 'fork']) {
        const oldPi = createMockPi();
        let invalidated = false;
        const origRegister = oldPi.api.registerProvider;
        oldPi.api.registerProvider = (name, config) => {
          if (invalidated) {
            throw new Error(
              'This extension ctx is stale after session replacement or reload. Do not use a captured pi or command ctx.',
            );
          }
          return origRegister(name, config);
        };
        agyLgsvrExtension(oldPi.api);
        const oldCtx = createSessionCtx(`switch-${reason}-sid`, true, PROVIDER_ID);
        await oldPi.emit('session_start', { type: 'session_start', reason: 'startup' }, oldCtx);
        await oldPi.emit('session_shutdown', { type: 'session_shutdown', reason }, oldCtx);
        invalidated = true;

        // Fresh mount after replacement
        const newPi = createMockPi();
        agyLgsvrExtension(newPi.api);
        const newCtx = createSessionCtx(`switch-${reason}-next-sid`, true, PROVIDER_ID);
        await newPi.emit('session_start', { type: 'session_start', reason }, newCtx);

        await sharedState.runtime.listModels({ force: true });
        assert.equal(newPi.providers.get(PROVIDER_ID).models.length, 3);
        assert.deepEqual(consoleErrors, [], `stale listener must not error after ${reason}`);
        await newPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'reload' }, newCtx);
      }

      // 2. Direct SDK AgentSession.dispose() WITHOUT session_shutdown:
      //    (a) Mount with an invalidated runner probe self-unsubscribes even on unchanged/quota-only updates
      const sdkProbePi = createMockPi();
      let sdkProbeInvalidated = false;
      let sdkProbeRegisterCallsAfterInvalidation = 0;
      const origSdkProbeRegister = sdkProbePi.api.registerProvider;
      sdkProbePi.api.registerProvider = (name, config) => {
        if (sdkProbeInvalidated) {
          sdkProbeRegisterCallsAfterInvalidation += 1;
          throw new Error(
            'This extension ctx is stale after session replacement or reload. Do not use a captured pi or command ctx.',
          );
        }
        return origSdkProbeRegister(name, config);
      };
      agyLgsvrExtension(sdkProbePi.api);
      const sdkProbeCtx = {
        get hasUI() {
          if (sdkProbeInvalidated) throw new Error('This extension ctx is stale after session replacement or reload.');
          return false;
        },
        sessionManager: { getSessionId: () => 'sdk-direct-dispose-sid' },
      };
      await sdkProbePi.emit('session_start', { type: 'session_start', reason: 'startup' }, sdkProbeCtx);
      sdkProbeInvalidated = true;

      // Unchanged/quota-only refresh still detects the invalidated runner probe and tears down the subscription immediately
      await sharedState.runtime.listModels({ force: true });
      assert.equal(sdkProbeRegisterCallsAfterInvalidation, 0);
      assert.equal(sharedState.activeSessions.size, 0);
      assert.equal(sharedState.runners.size, 0);
      assert.deepEqual(consoleErrors, []);

      // Subsequent changed refresh never invokes the torn-down stale listener
      fake.setModels(withFlashOverrides({ maxOutputTokens: 32_768 }));
      await sharedState.runtime.listModels({ force: true });
      assert.equal(sdkProbeRegisterCallsAfterInvalidation, 0);
      assert.deepEqual(consoleErrors, []);

      //    (b) Cold mount without session_start whose getFlag throws stale API error self-unsubscribes on unchanged refresh
      fake.setModels(DEFAULT_FAKE_MODELS);
      await sharedState.runtime.listModels({ force: true });
      const sdkColdFlagPi = createMockPi();
      let sdkColdFlagInvalidated = false;
      let sdkColdFlagCalls = 0;
      let sdkColdFlagRegisterCalls = 0;
      const origColdFlagRegister = sdkColdFlagPi.api.registerProvider;
      sdkColdFlagPi.api.registerProvider = (name, config) => {
        if (sdkColdFlagInvalidated) {
          sdkColdFlagRegisterCalls += 1;
          throw new Error(
            'This extension ctx is stale after session replacement or reload. Do not use a captured pi or command ctx.',
          );
        }
        return origColdFlagRegister(name, config);
      };
      sdkColdFlagPi.api.getFlag = () => {
        if (sdkColdFlagInvalidated) {
          sdkColdFlagCalls += 1;
          throw new Error(
            'This extension ctx is stale after session replacement or reload. Do not use a captured pi or command ctx.',
          );
        }
        return undefined;
      };
      agyLgsvrExtension(sdkColdFlagPi.api);
      sdkColdFlagInvalidated = true;

      await sharedState.runtime.listModels({ force: true });
      assert.equal(sdkColdFlagCalls, 1);
      assert.equal(sdkColdFlagRegisterCalls, 0);
      assert.deepEqual(consoleErrors, []);

      fake.setModels(withFlashOverrides({ maxOutputTokens: 32_768 }));
      await sharedState.runtime.listModels({ force: true });
      assert.equal(sdkColdFlagCalls, 1);
      assert.equal(sdkColdFlagRegisterCalls, 0);
      assert.deepEqual(consoleErrors, []);

      //    (c) Cold mount without session_start or getFlag catches stale registerProvider error on changed refresh and self-unsubscribes
      fake.setModels(DEFAULT_FAKE_MODELS);
      await sharedState.runtime.listModels({ force: true });
      const sdkPi = createMockPi();
      let sdkInvalidated = false;
      let sdkRegisterCallsAfterInvalidation = 0;
      const origSdkRegister = sdkPi.api.registerProvider;
      sdkPi.api.registerProvider = (name, config) => {
        if (sdkInvalidated) {
          sdkRegisterCallsAfterInvalidation += 1;
          throw new Error(
            'This extension ctx is stale after session replacement or reload. Do not use a captured pi or command ctx.',
          );
        }
        return origSdkRegister(name, config);
      };
      agyLgsvrExtension(sdkPi.api);
      sdkInvalidated = true;

      // First changed refresh catches the stale API error, self-unsubscribes, and logs nothing
      fake.setModels(withFlashOverrides({ maxOutputTokens: 32_768 }));
      await sharedState.runtime.listModels({ force: true });
      assert.equal(sdkRegisterCallsAfterInvalidation, 1);
      assert.deepEqual(consoleErrors, []);

      // Second distinct non-default refresh proves the stale listener was unsubscribed (not merely deduped)
      fake.setModels(withFlashOverrides({ maxOutputTokens: 16_384 }));
      await sharedState.runtime.listModels({ force: true });
      assert.equal(sdkRegisterCallsAfterInvalidation, 1);
      assert.deepEqual(consoleErrors, []);
    } finally {
      console.error = origConsoleError;
      await cleanupGlobalSingleton();
      if (fake) {
        await fake.close();
      }
    }
  });

  it('keeps DaemonRuntimeClient cold-start zero-I/O across init, teardownSessionTurn, and /agy-lgsvr status', async () => {
    await cleanupGlobalSingleton();
    try {
      const pi = createMockPi();
      agyLgsvrExtension(pi.api);

      const singleton = globalThis[SINGLETON_KEY];
      assert.ok(singleton);
      const runtime = singleton.runtime;
      assert.equal(runtime.getStatus().running, false);
      assert.equal(runtime.getStatus().disposed, false);
      assert.equal(runtime.getStatus().daemon, undefined);

      // Cold teardownSessionTurn and /agy-lgsvr status must not spawn a daemon
      await runtime.teardownSessionTurn('cold-unconnected-sid');
      const statusOut = createMockCommandContext();
      await pi.commands.get('agy-lgsvr').handler('status', statusOut.ctx);
      assert.equal(runtime.getStatus().running, false);
      assert.equal(runtime.getStatus().daemon, undefined);
      assert.match(statusOut.notifications[0].message, /running: no/);
      assert.doesNotMatch(statusOut.notifications[0].message, /- daemon:/);
    } finally {
      await cleanupGlobalSingleton();
    }
  });

  it('disposes headless daemon-mode client on session_shutdown even when daemon reports parkedSessionCount > 0, and recreates singleton after quit', async () => {
    await cleanupGlobalSingleton();
    try {
      const pi = createMockPi();
      agyLgsvrExtension(pi.api);
      const sharedState = globalThis[SINGLETON_KEY];
      await sharedState.runtime.dispose();

      let disposed = false;
      let disposeCalls = 0;
      sharedState.runtime = {
        getStatus() {
          return {
            running: !disposed,
            disposed,
            mcpUrl: 'http://127.0.0.1:4321/mcp',
            serverBaseUrl: 'http://127.0.0.1:4322',
            liveSessionCount: 2,
            parkedSessionCount: 1, // simulates a parked parent TUI on the shared daemon
            activeTurnCount: 1, // simulates sibling process activity on the shared daemon
            cachedModelCount: 3,
            sessions: [],
            daemon: {
              pid: 42424,
              port: 43210,
              buildHash: 'deadbeef',
              leaseCount: 2,
              toolsetKey: '0123456789abcdef',
            },
          };
        },
        peekCachedModels() {
          return [];
        },
        onModelsChanged() {
          return () => {};
        },
        async listModels() {
          return [];
        },
        async getQuota() {
          return { models: [], summary: '', level: 'info' };
        },
        getQuotaStatusPill() {
          return null;
        },
        getQuotaDisplayMode() {
          return 'remaining';
        },
        setQuotaDisplayMode() {},
        async teardownSessionTurn() {},
        async resetSession() {},
        async *runTurn() {},
        async dispose() {
          disposeCalls += 1;
          disposed = true;
        },
      };

      const headlessPi = createMockPi();
      agyLgsvrExtension(headlessPi.api);
      const headlessCtx = createSessionCtx('subagent-child-1', false);
      await headlessPi.emit('session_start', { type: 'session_start', reason: 'startup' }, headlessCtx);

      // Headless child quits -> MUST call dispose() to release its lease even though daemon reports parkedSessionCount: 1
      await headlessPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' }, headlessCtx);
      assert.equal(disposeCalls, 1);
      assert.equal(disposed, true);

      // Next activation recreates a fresh non-disposed singleton
      const freshPi = createMockPi();
      agyLgsvrExtension(freshPi.api);
      assert.notEqual(globalThis[SINGLETON_KEY], sharedState);
      assert.equal(globalThis[SINGLETON_KEY].runtime.getStatus().disposed, false);
    } finally {
      await cleanupGlobalSingleton();
    }
  });

  it('scopes /agy-lgsvr reset locally in daemon mode, supports --all and <sessionId>, and refreshes daemon fields in /agy-lgsvr status', async () => {
    await cleanupGlobalSingleton();
    try {
      const seedPi = createMockPi();
      agyLgsvrExtension(seedPi.api);
      const sharedState = globalThis[SINGLETON_KEY];
      await sharedState.runtime.dispose();

      const resetCalls = [];
      let refreshStatusCalls = 0;
      let activeDaemonCount = 1;
      let connected = true;

      const makeStatus = () => ({
        running: connected,
        disposed: false,
        mcpUrl: connected ? 'http://127.0.0.1:4321/mcp' : null,
        serverBaseUrl: connected ? 'http://127.0.0.1:4322' : null,
        liveSessionCount: connected ? 2 : 0,
        parkedSessionCount: 0,
        activeTurnCount: 0,
        cachedModelCount: 3,
        sessions: [],
        ...(connected
          ? {
              daemon: {
                pid: 51515,
                port: 44444,
                buildHash: 'cafebabe',
                leaseCount: 3,
                toolsetKey: 'fedcba9876543210',
                activeDaemonCount,
              },
            }
          : {}),
      });

      sharedState.runtime = {
        getStatus: makeStatus,
        async refreshStatus() {
          refreshStatusCalls += 1;
          return makeStatus();
        },
        peekCachedModels() {
          return [];
        },
        onModelsChanged() {
          return () => {};
        },
        async listModels() {
          return [];
        },
        async getQuota() {
          return { models: [], summary: '', level: 'info' };
        },
        getQuotaStatusPill() {
          return null;
        },
        getQuotaDisplayMode() {
          return 'remaining';
        },
        setQuotaDisplayMode() {},
        async teardownSessionTurn() {},
        async resetSession(sessionId) {
          resetCalls.push(sessionId);
        },
        async *runTurn() {},
        async dispose() {},
      };

      const pi = createMockPi();
      agyLgsvrExtension(pi.api);
      const cmd = pi.commands.get('agy-lgsvr');

      // 1. Connected /agy-lgsvr status calls refreshStatus() and displays daemon fields (omitting activeDaemons when <= 1)
      const status1 = createMockCommandContext();
      await cmd.handler('status', status1.ctx);
      assert.equal(refreshStatusCalls, 1);
      assert.match(
        status1.notifications[0].message,
        /daemon: pid=51515, port=44444, toolsetKey=fedcba9876543210, leaseCount=3/,
      );
      assert.doesNotMatch(status1.notifications[0].message, /activeDaemons=/);

      // 2. When activeDaemonCount > 1, status displays activeDaemons
      activeDaemonCount = 3;
      const status2 = createMockCommandContext();
      await cmd.handler('status', status2.ctx);
      assert.equal(refreshStatusCalls, 2);
      assert.match(status2.notifications[0].message, /activeDaemons=3/);

      // 3. When unconnected (daemon: undefined), status uses cached getStatus() without calling refreshStatus()
      connected = false;
      const status3 = createMockCommandContext();
      await cmd.handler('status', status3.ctx);
      assert.equal(refreshStatusCalls, 2);
      assert.doesNotMatch(status3.notifications[0].message, /- daemon:/);
      connected = true;

      // 4. No-arg /agy-lgsvr reset in daemon mode with no tracked local sessions does NOT wipe sibling sessions
      const resetEmpty = createMockCommandContext();
      await cmd.handler('reset', resetEmpty.ctx);
      assert.deepEqual(resetCalls, []);
      assert.match(resetEmpty.notifications[0].message, /No local sessions tracked/);

      // 5. With a tracked local session, no-arg /agy-lgsvr reset resets ONLY that local session
      const uiCtx = createSessionCtx('local-tui-sid', true);
      await pi.emit('session_start', { type: 'session_start', reason: 'startup' }, uiCtx);
      const resetLocal = createMockCommandContext();
      await cmd.handler('reset', resetLocal.ctx);
      assert.deepEqual(resetCalls, ['local-tui-sid']);
      assert.match(resetLocal.notifications[0].message, /Reset local session "local-tui-sid"/);

      // 6. Explicit sessionId resets that specific session
      const resetExplicit = createMockCommandContext();
      await cmd.handler('reset explicit-sid', resetExplicit.ctx);
      assert.deepEqual(resetCalls, ['local-tui-sid', 'explicit-sid']);

      // 7. --all invokes resetSession(undefined) to reset all daemon sessions
      const resetAll = createMockCommandContext();
      await cmd.handler('reset --all', resetAll.ctx);
      assert.deepEqual(resetCalls, ['local-tui-sid', 'explicit-sid', undefined]);
      assert.match(resetAll.notifications[0].message, /Reset all live antigravity-lgsvr sessions/);
    } finally {
      await cleanupGlobalSingleton();
    }
  });

  it('skips redundant pi.registerProvider on quota-only onModelsChanged while updating UI quota pill and re-registers on real model changes', async () => {
    await cleanupGlobalSingleton();
    const prevEnv = process.env.PI_AGY_LGSVR_QUOTA_DISPLAY;
    delete process.env.PI_AGY_LGSVR_QUOTA_DISPLAY;
    let fake = null;

    try {
      const seedPi = createMockPi();
      agyLgsvrExtension(seedPi.api);
      const sharedState = globalThis[SINGLETON_KEY];
      await sharedState.runtime.dispose();

      const { LgsvrRuntime } = await import('../src/runtime.ts');
      sharedState.runtime = new LgsvrRuntime({ quotaTtlMs: 0 }, {
        async startServer(mcpUrl, mcpToken) {
          fake = await createFakeLgsvr({ mcpUrl, mcpToken });
          return fake.toServerHandle();
        },
      });

      // Populate live catalog first so the warm mount starts with identical cached models
      await sharedState.runtime.listModels({ force: true });

      const statusCalls = [];
      const warmPi = createMockPi();
      agyLgsvrExtension(warmPi.api);
      const warmCtx = {
        ...createSessionCtx('warm-dedup-sid', true, PROVIDER_ID),
        ui: {
          notify() {},
          setStatus(key, text) {
            statusCalls.push({ key, text });
          },
        },
      };
      await warmPi.emit('session_start', { type: 'session_start', reason: 'startup' }, warmCtx);
      assert.equal(warmPi.providerHistory.length, 1);
      assert.equal(sharedState.runtime.getQuotaStatusPill('gemini-3-flash', 'remaining')?.text, 'AGY 85%');

      const quota42 = {
        remainingFraction: 0.42,
        resetTime: '2026-12-15T01:00:00Z',
      };

      // Quota-only update must refresh the UI pill via /agy-lgsvr quota remaining without calling pi.registerProvider again
      fake.setModels(withFlashOverrides({ quotaInfo: quota42 }));
      await warmPi.commands.get('agy-lgsvr').handler('quota remaining', warmCtx);
      assert.equal(warmPi.providerHistory.length, 1);
      assert.equal(sharedState.runtime.getQuotaStatusPill('gemini-3-flash', 'remaining')?.remainingPct, 42);
      assert.deepEqual(statusCalls.at(-1), { key: 'agy-lgsvr-quota', text: 'AGY 42%' });

      // Real model config change (e.g. contextWindow) must re-register once, then dedupe repeats
      fake.setModels(withFlashOverrides({ maxTokens: 524_288, quotaInfo: quota42 }));
      await sharedState.runtime.listModels({ force: true });
      assert.equal(warmPi.providerHistory.length, 2);
      assert.equal(
        warmPi.providers.get(PROVIDER_ID).models.find((m) => m.id === 'gemini-3-flash')?.contextWindow,
        524_288,
      );

      await sharedState.runtime.listModels({ force: true });
      assert.equal(warmPi.providerHistory.length, 2);

      // Explicit /agy-lgsvr refresh registers once on changed models (no double registration via listener + command)
      fake.setModels(withFlashOverrides({ maxTokens: 262_144, quotaInfo: quota42 }));
      await warmPi.commands.get('agy-lgsvr').handler('refresh', warmCtx);
      assert.equal(warmPi.providerHistory.length, 3);
      assert.equal(
        warmPi.providers.get(PROVIDER_ID).models.find((m) => m.id === 'gemini-3-flash')?.contextWindow,
        262_144,
      );
    } finally {
      if (prevEnv === undefined) {
        delete process.env.PI_AGY_LGSVR_QUOTA_DISPLAY;
      } else {
        process.env.PI_AGY_LGSVR_QUOTA_DISPLAY = prevEnv;
      }
      await cleanupGlobalSingleton();
      if (fake) {
        await fake.close();
      }
    }
  });
});
