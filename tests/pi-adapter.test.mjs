import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { normalizeContext } from '@earendil-works/pi-ai';
import agyLgsvrExtension, { PROVIDER_API, PROVIDER_ID } from '../index.ts';
import { createFakeLgsvr } from './fake-lgsvr.mjs';

/**
 * Minimal mock Pi 1.9.1 ExtensionAPI capturing provider registrations,
 * slash commands, and lifecycle event handlers.
 */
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
    async emit(event, payload = { type: event, reason: 'quit' }) {
      const handlers = eventHandlers.get(event) ?? [];
      for (const h of handlers) {
        await h(payload, {});
      }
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

function makeModel(id, overrides = {}) {
  return {
    id,
    name: id,
    api: PROVIDER_API,
    provider: PROVIDER_ID,
    baseUrl: 'lgsvr://local',
    input: ['text', 'image'],
    reasoning: true,
    cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
    contextWindow: 1_048_576,
    maxTokens: 65_536,
    ...overrides,
  };
}

async function collectStream(stream) {
  const events = [];
  for await (const ev of stream) {
    events.push(ev);
  }
  const finalMessage = await stream.result();
  return { events, finalMessage };
}

async function setupExtensionWithFake(fakeOptions = {}) {
  let fake = null;
  let startCount = 0;
  let disposeCount = 0;

  const mockPi = createMockPi();

  agyLgsvrExtension(mockPi.api, {
    async startServer(mcpUrl, mcpToken) {
      startCount += 1;
      fake = await createFakeLgsvr({
        ...fakeOptions,
        mcpUrl,
        mcpToken,
      });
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

  const provider = () => mockPi.providers.get(PROVIDER_ID);
  const command = () => mockPi.commands.get('agy-lgsvr');

  return {
    mockPi,
    provider,
    command,
    get fake() {
      return fake;
    },
    get startCount() {
      return startCount;
    },
    get disposeCount() {
      return disposeCount;
    },
    async cleanup() {
      await mockPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' });
      if (fake) {
        await fake.close();
      }
    },
  };
}

describe('L4/L5 Pi Adapter & Extension E2E (100% offline)', () => {
  it('registers antigravity-lgsvr with zero cold-start I/O, supports offline fallback, and syncs live catalog via refreshModels', async () => {
    const env = await setupExtensionWithFake();
    try {
      const cfg = env.provider();
      assert.ok(cfg, 'provider must be registered');
      assert.equal(cfg.api, PROVIDER_API);
      assert.equal(cfg.baseUrl, 'lgsvr://local');
      assert.equal(cfg.apiKey, 'local-lgsvr');
      assert.deepEqual(cfg.models, [], 'cold start must register empty models array');
      assert.equal(env.startCount, 0, 'cold start must not launch language_server');

      // Offline/cache-only refreshModels returns static fallback without starting server
      const offlineModels = await cfg.refreshModels({
        allowNetwork: false,
        signal: new AbortController().signal,
        publish: async () => false,
      });
      assert.equal(env.startCount, 0, 'allowNetwork=false must not launch language_server');
      assert.ok(offlineModels.length >= 2);
      const fallbackFlash = offlineModels.find((m) => m.id === 'gemini-3-flash');
      assert.ok(fallbackFlash);
      assert.equal(fallbackFlash.contextWindow, 1_048_576);
      assert.equal(fallbackFlash.maxTokens, 65_536);

      // Live refreshModels launches fake server and maps capabilities + 1M context
      const liveModels = await cfg.refreshModels({
        allowNetwork: true,
        force: true,
        signal: new AbortController().signal,
        publish: async () => false,
      });
      assert.equal(env.startCount, 1);
      assert.equal(liveModels.length, 3);

      const opus = liveModels.find((m) => m.id === 'claude-opus-5-5-high');
      assert.ok(opus);
      assert.equal(opus.name, 'Claude Opus 5.5 High');
      assert.equal(opus.contextWindow, 1_048_576);
      assert.equal(opus.maxTokens, 65_536);
      assert.deepEqual(opus.input, ['text', 'image']);
      assert.equal(opus.reasoning, true);
      assert.ok(opus.thinkingLevelMap);

      const textOnly = liveModels.find((m) => m.id === 'text-only-model');
      assert.ok(textOnly);
      assert.deepEqual(textOnly.input, ['text']);
      assert.equal(textOnly.reasoning, false);
      assert.equal(textOnly.contextWindow, 262_144);
      assert.equal(textOnly.maxTokens, 16_384);
    } finally {
      await env.cleanup();
    }
  });

  it('streams full thinking + text lifecycle (start -> thinking_* -> text_* -> done)', async () => {
    const env = await setupExtensionWithFake({
      scenarioHandler: async (ctx) => {
        const userText = (ctx.request.items ?? []).map((i) => i.text).join('\n');
        assert.match(userText, /<system_instructions>\nYou are a helpful bot\.\n<\/system_instructions>/);
        assert.match(userText, /Hello world/);

        const userIdx = ctx.appendStep({
          type: 'CORTEX_STEP_TYPE_USER_INPUT',
          status: 'CORTEX_STEP_STATUS_DONE',
        });
        ctx.pushUpdate({
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [userIdx],
              steps: [ctx.cascade.steps[userIdx]],
            },
          },
        });

        const pIdx = ctx.appendStep({
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_GENERATING',
          plannerResponse: { thinking: 'Step 1. ' },
        });
        ctx.pushUpdate({
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: { indices: [pIdx], steps: [ctx.cascade.steps[pIdx]] },
          },
        });

        ctx.updateStep(pIdx, {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_GENERATING',
          plannerResponse: { thinking: 'Step 1. Step 2.', response: 'Hi ' },
        });
        ctx.pushUpdate({
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: { indices: [pIdx], steps: [ctx.cascade.steps[pIdx]] },
          },
        });

        ctx.updateStep(pIdx, {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { thinking: 'Step 1. Step 2.', response: 'Hi there!' },
        });
        ctx.pushUpdate({
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: { indices: [pIdx], steps: [ctx.cascade.steps[pIdx]] },
          },
        });

        ctx.addUsage({
          inputTokens: 120,
          outputTokens: 45,
          cacheReadTokens: 20,
          cacheCreationTokens: 10,
          thinkingOutputTokens: 15,
        });
        ctx.pushUpdate({ status: 'CASCADE_RUN_STATUS_IDLE' });
      },
    });

    try {
      const cfg = env.provider();
      const context = normalizeContext({
        systemPrompt: 'You are a helpful bot.',
        messages: [{ role: 'user', content: 'Hello world', timestamp: Date.now() }],
      });

      const stream = cfg.streamSimple(makeModel('gemini-3-flash'), context, {
        sessionId: 'sess-stream-1',
        reasoning: 'medium',
      });
      const { events, finalMessage } = await collectStream(stream);

      const types = events.map((e) => e.type);
      assert.deepEqual(types, [
        'start',
        'thinking_start',
        'thinking_delta',
        'thinking_delta',
        'thinking_end',
        'text_start',
        'text_delta',
        'text_delta',
        'text_end',
        'done',
      ]);

      const doneEv = events[events.length - 1];
      assert.equal(doneEv.reason, 'stop');
      assert.equal(finalMessage.stopReason, 'stop');
      assert.equal(finalMessage.content.length, 2);
      assert.deepEqual(finalMessage.content[0], {
        type: 'thinking',
        thinking: 'Step 1. Step 2.',
      });
      assert.deepEqual(finalMessage.content[1], {
        type: 'text',
        text: 'Hi there!',
      });
      assert.equal(finalMessage.usage.input, 120);
      assert.equal(finalMessage.usage.output, 45);
      assert.equal(finalMessage.usage.cacheRead, 20);
      assert.equal(finalMessage.usage.cacheWrite, 10);
      assert.equal(finalMessage.usage.reasoning, 15);
    } finally {
      await env.cleanup();
    }
  });

  it('handles parallel tool calls and multi-turn toolResult (including image & isError) via parked MCP bridge', async () => {
    let observedToolResults = null;

    const env = await setupExtensionWithFake({
      scenarioHandler: async () => {
        throw new Error('Unexpected fallback scenario');
      },
    });

    try {
      const cfg = env.provider();
      // Trigger start via refreshModels first so we can enqueue a scenario on env.fake
      await cfg.refreshModels({
        allowNetwork: true,
        force: true,
        signal: new AbortController().signal,
        publish: async () => false,
      });

      env.fake.enqueueScenario({
        preToolThinking: ['Planning tool calls...'],
        preToolText: ['Running two tools now.'],
        toolBatches: [
          [
            { id: 'call_img', name: 'capture_screen', args: { area: 'top' } },
            { id: 'call_err', name: 'run_check', args: { strict: true } },
          ],
        ],
        onToolResults(results) {
          observedToolResults = results;
        },
        postToolText: ['All tools processed successfully.'],
      });

      const tools = [
        {
          name: 'capture_screen',
          description: 'Capture screenshot',
          parameters: {
            type: 'object',
            properties: { area: { type: 'string' } },
            required: ['area'],
          },
        },
        {
          name: 'run_check',
          description: 'Run check',
          parameters: {
            type: 'object',
            properties: { strict: { type: 'boolean' } },
          },
        },
      ];

      const userMsg = { role: 'user', content: 'Inspect the UI and run check.', timestamp: 1000 };
      const ctx1 = normalizeContext({
        systemPrompt: 'Use tools carefully.',
        tools,
        messages: [userMsg],
      });

      const stream1 = cfg.streamSimple(makeModel('claude-opus-5-5-high'), ctx1, {
        sessionId: 'sess-tools-1',
        reasoning: 'high',
      });
      const turn1 = await collectStream(stream1);

      assert.equal(turn1.finalMessage.stopReason, 'toolUse');
      const tcStartEvents = turn1.events.filter((e) => e.type === 'toolcall_start');
      const tcDeltaEvents = turn1.events.filter((e) => e.type === 'toolcall_delta');
      const tcEndEvents = turn1.events.filter((e) => e.type === 'toolcall_end');
      assert.equal(tcStartEvents.length, 2);
      assert.equal(tcDeltaEvents.length, 2);
      assert.equal(tcEndEvents.length, 2);

      const toolCalls = turn1.finalMessage.content.filter((b) => b.type === 'toolCall');
      assert.equal(toolCalls.length, 2);
      assert.deepEqual(
        toolCalls.map((t) => t.id).sort(),
        ['call_err', 'call_img'],
      );

      // Turn 2: return toolResult messages (one with image + text, one with isError: true)
      const imgData = Buffer.from('fake-png-bytes').toString('base64');
      const ctx2 = normalizeContext({
        systemPrompt: 'Use tools carefully.',
        tools,
        messages: [
          userMsg,
          turn1.finalMessage,
          {
            role: 'toolResult',
            toolCallId: 'call_img',
            toolName: 'capture_screen',
            content: [
              { type: 'text', text: 'Captured top area' },
              { type: 'image', data: imgData, mimeType: 'image/png' },
            ],
            isError: false,
            timestamp: 1001,
          },
          {
            role: 'toolResult',
            toolCallId: 'call_err',
            toolName: 'run_check',
            content: [{ type: 'text', text: 'Check failed with exit code 1' }],
            isError: true,
            timestamp: 1002,
          },
        ],
      });

      const stream2 = cfg.streamSimple(makeModel('claude-opus-5-5-high'), ctx2, {
        sessionId: 'sess-tools-1',
        reasoning: 'high',
      });
      const turn2 = await collectStream(stream2);

      assert.equal(turn2.finalMessage.stopReason, 'stop');
      const finalText = turn2.finalMessage.content
        .filter((b) => b.type === 'text')
        .map((b) => b.text)
        .join('');
      assert.equal(finalText, 'All tools processed successfully.');

      // Verify Step 1 parked continuation was used (only 1 StartCascade and 1 SendUserCascadeMessage)
      const startCalls = env.fake.rpcLog.filter((r) => r.method === 'StartCascade');
      const sendCalls = env.fake.rpcLog.filter((r) => r.method === 'SendUserCascadeMessage');
      assert.equal(startCalls.length, 1);
      assert.equal(sendCalls.length, 1);

      // Verify fake-lgsvr received both MCP tool results accurately
      assert.ok(Array.isArray(observedToolResults));
      const imgRes = observedToolResults.find((r) => r.id === 'call_img');
      assert.ok(imgRes);
      assert.equal(imgRes.error, null);
      assert.equal(imgRes.result.content[0].text, 'Captured top area');
      assert.equal(imgRes.result.content[1].type, 'image');
      assert.equal(imgRes.result.content[1].data, imgData);
      assert.equal(imgRes.result.content[1].mimeType, 'image/png');

      const errRes = observedToolResults.find((r) => r.id === 'call_err');
      assert.ok(errRes);
      assert.equal(errRes.error, null);
      assert.equal(errRes.result.isError, true);
      assert.equal(errRes.result.content[0].text, 'Check failed with exit code 1');
    } finally {
      await env.cleanup();
    }
  });

  it('encodes user image attachments into media and rejects images on non-image models', async () => {
    const env = await setupExtensionWithFake();
    try {
      const cfg = env.provider();
      const b64 = Buffer.from('hello-image').toString('base64');

      // 1. Image-capable model succeeds and passes media to SendUserCascadeMessage
      const imgContext = normalizeContext({
        messages: [
          {
            role: 'user',
            content: [
              { type: 'text', text: 'Describe this image' },
              { type: 'image', data: b64, mimeType: 'image/png' },
            ],
            timestamp: Date.now(),
          },
        ],
      });

      const okStream = cfg.streamSimple(makeModel('gemini-3-flash'), imgContext, {
        sessionId: 'sess-img-ok',
      });
      const okTurn = await collectStream(okStream);
      assert.equal(okTurn.finalMessage.stopReason, 'stop');

      const sendReq = env.fake.rpcLog.find((r) => r.method === 'SendUserCascadeMessage');
      assert.ok(sendReq);
      assert.deepEqual(sendReq.body.media, [{ mimeType: 'image/png', inlineData: b64 }]);

      // 2. Non-image model rejects image attachments cleanly with stopReason: 'error'
      const badStream = cfg.streamSimple(
        makeModel('text-only-model', { input: ['text'], reasoning: false }),
        imgContext,
        { sessionId: 'sess-img-reject' },
      );
      const badTurn = await collectStream(badStream);
      assert.equal(badTurn.finalMessage.stopReason, 'error');
      assert.match(badTurn.finalMessage.errorMessage ?? '', /does not support image/i);
      const lastEv = badTurn.events[badTurn.events.length - 1];
      assert.equal(lastEv.type, 'error');
      assert.equal(lastEv.reason, 'error');
    } finally {
      await env.cleanup();
    }
  });

  it('handles AbortSignal cancellation (aborted) and backend errors with secret redaction (error)', async () => {
    const env = await setupExtensionWithFake();
    try {
      const cfg = env.provider();
      await cfg.refreshModels({
        allowNetwork: true,
        force: true,
        signal: new AbortController().signal,
        publish: async () => false,
      });

      // 1. Pre-aborted signal terminates immediately with stopReason: 'aborted'
      const preAborted = new AbortController();
      preAborted.abort();
      const ctx = normalizeContext({
        messages: [{ role: 'user', content: 'Cancel me', timestamp: Date.now() }],
      });
      const preStream = cfg.streamSimple(makeModel('gemini-3-flash'), ctx, {
        sessionId: 'sess-abort-pre',
        signal: preAborted.signal,
      });
      const preRes = await collectStream(preStream);
      assert.equal(preRes.finalMessage.stopReason, 'aborted');
      assert.equal(preRes.events[preRes.events.length - 1].type, 'error');
      assert.equal(preRes.events[preRes.events.length - 1].reason, 'aborted');

      // 2. Mid-turn abort terminates with stopReason: 'aborted'
      env.fake.enqueueScenario({
        delayMs: 500,
        text: ['Should not complete'],
      });
      const midAbort = new AbortController();
      const midStream = cfg.streamSimple(makeModel('gemini-3-flash'), ctx, {
        sessionId: 'sess-abort-mid',
        signal: midAbort.signal,
      });
      setTimeout(() => midAbort.abort(), 30);
      const midRes = await collectStream(midStream);
      assert.equal(midRes.finalMessage.stopReason, 'aborted');
      assert.equal(midRes.events[midRes.events.length - 1].reason, 'aborted');

      // 3. Backend error step propagates as stopReason: 'error' and redacts secrets
      env.fake.enqueueScenario({
        errorStep: {
          code: 'INTERNAL',
          message:
            'Upstream failed with Bearer supersecrettoken12345 and ya29.a0AfH6SMB_secret_oauth_token',
        },
      });
      const errStream = cfg.streamSimple(makeModel('gemini-3-flash'), ctx, {
        sessionId: 'sess-backend-err',
      });
      const errRes = await collectStream(errStream);
      assert.equal(errRes.finalMessage.stopReason, 'error');
      assert.equal(errRes.events[errRes.events.length - 1].type, 'error');
      assert.equal(errRes.events[errRes.events.length - 1].reason, 'error');
      assert.ok(errRes.finalMessage.errorMessage);
      assert.doesNotMatch(errRes.finalMessage.errorMessage, /supersecrettoken12345/);
      assert.doesNotMatch(errRes.finalMessage.errorMessage, /ya29\.a0AfH6SMB_secret_oauth_token/);
    } finally {
      await env.cleanup();
    }
  });

  it('executes /agy-lgsvr slash commands (status, quota, refresh, models, reset, help) and disposes on session_shutdown', async () => {
    const env = await setupExtensionWithFake();
    try {
      const cmd = env.command();
      assert.ok(cmd, '/agy-lgsvr command must be registered');

      // Tab completion
      const rootCompletions = cmd.getArgumentCompletions('q');
      assert.deepEqual(
        rootCompletions.map((c) => c.value),
        ['quota'],
      );
      const quotaCompletions = cmd.getArgumentCompletions('quota u');
      assert.deepEqual(
        quotaCompletions.map((c) => c.value),
        ['quota used'],
      );

      // 1. status before start (zero I/O)
      const cStatus0 = createMockCommandContext();
      await cmd.handler('status', cStatus0.ctx);
      assert.equal(env.startCount, 0);
      assert.match(cStatus0.notifications[0].message, /running: no/);

      // 2. refresh (starts server, fetches live catalog, re-registers provider models)
      const cRefresh = createMockCommandContext();
      await cmd.handler('refresh', cRefresh.ctx);
      assert.equal(env.startCount, 1);
      assert.match(cRefresh.notifications[0].message, /Refreshed 3 model\(s\)/);
      assert.equal(env.provider().models.length, 3);

      // 3. models
      const cModels = createMockCommandContext();
      await cmd.handler('models', cModels.ctx);
      assert.match(cModels.notifications[0].message, /claude-opus-5-5-high/);
      assert.match(cModels.notifications[0].message, /gemini-3-flash/);

      // 4. quota (remaining, used, and invalid mode)
      const cQuotaRem = createMockCommandContext();
      await cmd.handler('quota', cQuotaRem.ctx);
      assert.match(cQuotaRem.notifications[0].message, /85% remaining/);
      assert.match(cQuotaRem.notifications[0].message, /60% remaining/);

      const cQuotaUsed = createMockCommandContext();
      await cmd.handler('quota used', cQuotaUsed.ctx);
      assert.match(cQuotaUsed.notifications[0].message, /15% used/);
      assert.match(cQuotaUsed.notifications[0].message, /40% used/);

      const cQuotaBad = createMockCommandContext();
      await cmd.handler('quota bogus', cQuotaBad.ctx);
      assert.equal(cQuotaBad.notifications[0].type, 'warning');
      assert.match(cQuotaBad.notifications[0].message, /Invalid quota display mode/);

      // 5. Run a turn so a live session exists, check status, then reset
      const cfg = env.provider();
      const ctx = normalizeContext({
        messages: [{ role: 'user', content: 'Ping', timestamp: Date.now() }],
      });
      await collectStream(
        cfg.streamSimple(makeModel('gemini-3-flash'), ctx, { sessionId: 'sess-cmd-1' }),
      );

      const cStatus1 = createMockCommandContext();
      await cmd.handler('', cStatus1.ctx);
      assert.match(cStatus1.notifications[0].message, /running: yes/);
      assert.match(cStatus1.notifications[0].message, /liveSessions: 1/);
      assert.match(cStatus1.notifications[0].message, /sess-cmd-1/);

      const cReset = createMockCommandContext();
      await cmd.handler('reset sess-cmd-1', cReset.ctx);
      assert.match(cReset.notifications[0].message, /Reset session "sess-cmd-1"/);

      const cStatus2 = createMockCommandContext();
      await cmd.handler('status', cStatus2.ctx);
      assert.match(cStatus2.notifications[0].message, /liveSessions: 0/);

      // 6. help & unknown subcommand
      const cHelp = createMockCommandContext();
      await cmd.handler('help', cHelp.ctx);
      assert.match(cHelp.notifications[0].message, /Usage: \/agy-lgsvr/);

      const cUnknown = createMockCommandContext();
      await cmd.handler('nope', cUnknown.ctx);
      assert.equal(cUnknown.notifications[0].type, 'warning');
      assert.match(cUnknown.notifications[0].message, /Unknown subcommand "nope"/);

      // 7. session_shutdown disposes runtime & serverHandle
      assert.equal(env.disposeCount, 0);
      await env.mockPi.emit('session_shutdown', { type: 'session_shutdown', reason: 'quit' });
      assert.equal(env.disposeCount, 1);

      const cStatusAfter = createMockCommandContext();
      await cmd.handler('status', cStatusAfter.ctx);
      assert.match(cStatusAfter.notifications[0].message, /running: no \(disposed\)/);
    } finally {
      await env.cleanup();
    }
  });
});
