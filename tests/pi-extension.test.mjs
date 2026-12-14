import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { describe, it } from 'node:test';
import { normalizeContext } from '@earendil-works/pi-ai';
import agyLgsvrExtension, { PROVIDER_API, PROVIDER_ID } from '../index.ts';
import { createFakeLgsvr } from './fake-lgsvr.mjs';

const SINGLETON_KEY = Symbol.for('pi-agy-lgsvr.singleton');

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
  it('enforces pure L5 DAG boundaries in index.ts', () => {
    const indexSource = readFileSync(new URL('../index.ts', import.meta.url), 'utf8');
    const importLines = indexSource
      .split(/\r?\n/)
      .filter((line) => /^\s*(?:import|export)\b.*?\bfrom\s+['"]/.test(line));

    for (const line of importLines) {
      assert.doesNotMatch(line, /\/connect-client\.ts|\/doorstop\.ts|\/mcp-bridge\.ts/);
      assert.doesNotMatch(line, /\/server-process\.ts|\/catalog\.ts|\/turn-coordinator\.ts/);
      assert.doesNotMatch(line, /@earendil-works\/pi-ai/);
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

      // First /agy-lgsvr quota populates TTL cache via 1 GetAvailableModels call
      const quota1 = createMockCommandContext();
      await cmd.handler('quota', quota1.ctx);
      assert.equal(startCount, 1);
      assert.match(quota1.notifications[0].message, /85% remaining/);
      assert.match(quota1.notifications[0].message, /60% remaining/);
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'GetAvailableModels').length,
        1,
      );

      // Second /agy-lgsvr quota used serves from TTL cache (still 1 GetAvailableModels call!)
      const quota2 = createMockCommandContext();
      await cmd.handler('quota used', quota2.ctx);
      assert.match(quota2.notifications[0].message, /15% used/);
      assert.match(quota2.notifications[0].message, /40% used/);
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'GetAvailableModels').length,
        1,
        '/agy-lgsvr quota must use ModelCatalogCache TTL without forcing GetAvailableModels',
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
        2,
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
});
