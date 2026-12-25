import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, realpathSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, it } from 'node:test';
import {
  isContextOverflow,
  isRetryableAssistantError,
  normalizeContext,
} from '@earendil-works/pi-ai';
import agyLgsvrExtension, { PROVIDER_API, PROVIDER_ID } from '../index.ts';
import * as piAdapterModule from '../src/pi-adapter.ts';
import {
  buildRuntimeTurnRequest,
  createRefreshModels,
  createStreamSimple,
  formatPiErrorMessage,
  normalizePiMessages,
  toProviderModelConfigs,
} from '../src/pi-adapter.ts';
import { LgsvrRuntime } from '../src/runtime.ts';
import { classifyCascadeError } from '../src/turn-coordinator.ts';
import { LgsvrError } from '../src/types.ts';
import { createFakeLgsvr } from './fake-lgsvr.mjs';

function createMockPi() {
  const providers = new Map();
  const commands = new Map();
  const eventHandlers = new Map();

  const api = {
    registerProvider(name, config) {
      providers.set(name, config);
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
    commands,
    eventHandlers,
    async emit(event, payload = { type: event, reason: 'quit' }, ctx = {}) {
      const handlers = eventHandlers.get(event) ?? [];
      const results = [];
      for (const h of handlers) {
        results.push(await h(payload, ctx));
      }
      return results;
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

function makeErrorAssistantMessage(errorMessage) {
  return {
    role: 'assistant',
    content: [],
    api: PROVIDER_API,
    provider: PROVIDER_ID,
    model: 'gemini-3-flash',
    usage: {
      input: 0,
      output: 0,
      cacheRead: 0,
      cacheWrite: 0,
      totalTokens: 0,
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
    },
    stopReason: 'error',
    errorMessage,
    timestamp: Date.now(),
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

  return {
    mockPi,
    provider,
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

describe('L4 Pi 1.9.1 Adapter Unit & E2E Suite (100% offline)', () => {
  it('enforces pure L4 DAG boundaries and omits deleted legacy exports', () => {
    assert.equal('getFallbackProviderModels' in piAdapterModule, false);
    assert.equal('redactAdapterSecrets' in piAdapterModule, false);

    const adapterSource = readFileSync(
      new URL('../src/pi-adapter.ts', import.meta.url),
      'utf8',
    );
    const importLines = adapterSource
      .split(/\r?\n/)
      .filter((line) => /^\s*(?:import|export)\b.*?\bfrom\s+['"]/.test(line));
    for (const line of importLines) {
      assert.doesNotMatch(line, /@earendil-works\/pi-coding-agent/);
      assert.doesNotMatch(line, /\.\/catalog\.ts/);
      assert.doesNotMatch(line, /\.\/runtime\.ts/);
    }
  });

  it('maps CatalogModel[] to LgsvrProviderModelConfig[] with wire-honest pinned thinkingLevelMap', () => {
    const configs = toProviderModelConfigs([
      {
        id: 'claude-opus-5-5-high',
        modelEnum: 'MODEL_OPUS_HIGH',
        name: 'Claude Opus 5.5 High',
        contextWindow: 1_048_576,
        maxOutputTokens: 65_536,
        supportsImages: true,
        supportsThinking: true,
        thinkingLevel: 'THINKING_LEVEL_HIGH',
      },
      {
        id: 'gemini-3-flash',
        modelEnum: 'MODEL_FLASH',
        name: 'Gemini 3 Flash',
        contextWindow: 512, // < 1024 -> defaults to 1_000_000
        maxOutputTokens: 2_000_000, // clamped to contextWindow
        supportsImages: true,
        supportsThinking: true,
        thinkingLevel: 'medium',
      },
      {
        id: 'unpinned-reasoning',
        modelEnum: 'MODEL_UNPINNED',
        name: 'Unpinned Reasoning',
        contextWindow: 200_000,
        maxOutputTokens: 32_768,
        supportsImages: false,
        supportsThinking: true,
        thinkingLevel: 'THINKING_LEVEL_UNSPECIFIED',
      },
      {
        id: 'non-reasoning',
        modelEnum: 'MODEL_TEXT',
        name: 'Non Reasoning',
        contextWindow: 128_000,
        maxOutputTokens: 16_384,
        supportsImages: false,
        supportsThinking: false,
        thinkingLevel: 'high',
      },
    ]);

    assert.equal(configs.length, 4);

    assert.deepEqual(configs[0].thinkingLevelMap, {
      off: null,
      minimal: null,
      low: null,
      medium: null,
      high: 'high',
      xhigh: null,
      max: null,
    });
    assert.deepEqual(configs[0].input, ['text', 'image']);
    assert.equal(configs[0].reasoning, true);

    assert.equal(configs[1].contextWindow, 1_000_000);
    assert.equal(configs[1].maxTokens, 1_000_000);
    assert.deepEqual(configs[1].thinkingLevelMap, {
      off: null,
      minimal: null,
      low: null,
      medium: 'medium',
      high: null,
      xhigh: null,
      max: null,
    });

    assert.equal(configs[2].reasoning, true);
    assert.deepEqual(configs[2].thinkingLevelMap, {
      off: null,
      minimal: null,
      low: null,
      medium: 'medium',
      high: null,
      xhigh: null,
      max: null,
    });
    assert.deepEqual(configs[2].input, ['text']);

    assert.equal(configs[3].reasoning, false);
    assert.equal('thinkingLevelMap' in configs[3], false);
  });

  it('emits multi-tier thinkingLevelMap for grouped effortVariants and defaults missing thinkingLevel to medium', () => {
    const configs = toProviderModelConfigs([
      {
        id: 'claude-opus-5-5',
        modelEnum: 'MODEL_OPUS_HIGH',
        name: 'Claude Opus 5.5',
        contextWindow: 1_048_576,
        maxOutputTokens: 65_536,
        supportsImages: true,
        supportsThinking: true,
        thinkingLevel: 'high',
        defaultEffort: 'high',
        effortVariants: {
          low: 'MODEL_OPUS_LOW',
          medium: 'MODEL_OPUS_MED',
          high: 'MODEL_OPUS_HIGH',
          max: 'MODEL_OPUS_MAX',
        },
      },
      {
        id: 'missing-thinking-level',
        modelEnum: 'MODEL_MISSING_TIER',
        name: 'Missing Thinking Level',
        contextWindow: 200_000,
        maxOutputTokens: 32_768,
        supportsImages: false,
        supportsThinking: true,
      },
    ]);

    assert.equal(configs.length, 2);
    assert.deepEqual(configs[0].thinkingLevelMap, {
      off: null,
      minimal: null,
      low: 'low',
      medium: 'medium',
      high: 'high',
      xhigh: null,
      max: 'max',
    });
    assert.deepEqual(configs[1].thinkingLevelMap, {
      off: null,
      minimal: null,
      low: null,
      medium: 'medium',
      high: null,
      xhigh: null,
      max: null,
    });
  });

  it('createRefreshModels uses peekCachedModels() with zero I/O when allowNetwork is false and returns [] when live catalog is empty', async () => {
    let listModelsCalls = 0;
    let cached = [];
    let live = [];

    const stubRuntime = {
      peekCachedModels() {
        return cached;
      },
      async listModels(opts) {
        listModelsCalls += 1;
        assert.equal(opts?.force, true);
        return live;
      },
    };

    const refreshModels = createRefreshModels(stubRuntime);

    // Cold cache + allowNetwork: false -> [] with zero I/O
    const coldOffline = await refreshModels({
      allowNetwork: false,
      signal: new AbortController().signal,
      publish: async () => false,
    });
    assert.deepEqual(coldOffline, []);
    assert.equal(listModelsCalls, 0);

    // Live catalog empty -> [] (no invented fallback models)
    const emptyLive = await refreshModels({
      allowNetwork: true,
      force: true,
      signal: new AbortController().signal,
      publish: async () => false,
    });
    assert.deepEqual(emptyLive, []);
    assert.equal(listModelsCalls, 1);

    // Warm cache + allowNetwork: false -> returns cached models without calling listModels
    cached = [
      {
        id: 'gemini-3-flash',
        modelEnum: 'MODEL_M18',
        name: 'Gemini 3 Flash',
        contextWindow: 1_048_576,
        maxOutputTokens: 65_536,
        supportsImages: true,
        supportsThinking: true,
        thinkingLevel: 'low',
      },
    ];
    const warmOffline = await refreshModels({
      allowNetwork: false,
      signal: new AbortController().signal,
      publish: async () => false,
    });
    assert.equal(listModelsCalls, 1);
    assert.equal(warmOffline.length, 1);
    assert.equal(warmOffline[0].id, 'gemini-3-flash');
    assert.equal(warmOffline[0].thinkingLevelMap?.low, 'low');
  });

  it('normalizes transcripts: folds leading system prompts, renders mid-conversation system updates without XML, drops error/aborted assistants, and synthesizes orphaned toolResults', () => {
    const toolA = {
      name: 'read_file',
      description: 'Read a file',
      parameters: { type: 'object', properties: { path: { type: 'string' } } },
    };
    const toolB = {
      name: 'write_file',
      description: 'Write a file',
      parameters: { type: 'object', properties: { path: { type: 'string' } } },
    };

    const rawTranscript = {
      messages: [
        {
          role: 'system',
          content: 'Base system instructions.',
          sections: { mode: 'Initial mode' },
          toolsAdded: [toolA],
          timestamp: 1,
        },
        {
          role: 'system',
          content: 'Second leading system note.',
          timestamp: 2,
        },
        {
          role: 'user',
          content: 'Start working',
          timestamp: 3,
        },
        // Dropped aborted assistant (even if it had partial toolCalls)
        {
          role: 'assistant',
          content: [
            { type: 'text', text: 'Partial aborted text' },
            { type: 'toolCall', id: 'aborted_tc', name: 'read_file', arguments: { path: 'x' } },
          ],
          api: PROVIDER_API,
          provider: PROVIDER_ID,
          model: 'gemini-3-flash',
          usage: {
            input: 0,
            output: 0,
            cacheRead: 0,
            cacheWrite: 0,
            totalTokens: 0,
            cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
          },
          stopReason: 'aborted',
          timestamp: 4,
        },
        // Valid assistant issuing two toolCalls, where only tc_1 gets a toolResult before mid-convo system message
        {
          role: 'assistant',
          content: [
            { type: 'thinking', thinking: 'Checking files' },
            { type: 'toolCall', id: 'tc_1', name: 'read_file', arguments: { path: 'a.txt' } },
            { type: 'toolCall', id: 'tc_2', name: 'read_file', arguments: { path: 'b.txt' } },
          ],
          api: PROVIDER_API,
          provider: PROVIDER_ID,
          model: 'gemini-3-flash',
          usage: {
            input: 10,
            output: 5,
            cacheRead: 0,
            cacheWrite: 0,
            totalTokens: 15,
            cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
          },
          stopReason: 'toolUse',
          timestamp: 5,
        },
        {
          role: 'toolResult',
          toolCallId: 'tc_1',
          toolName: 'read_file',
          content: [{ type: 'text', text: 'Contents of a.txt' }],
          isError: false,
          timestamp: 6,
        },
        // Empty tool-only mid-conversation system delta (adds toolB, removes nothing; no text/sections)
        {
          role: 'system',
          content: '',
          toolsAdded: [toolB],
          timestamp: 7,
        },
        // Non-empty mid-conversation system update (must NOT be folded into leading systemPrompt, and must emit zero XML in L4)
        {
          role: 'system',
          content: 'Mid-turn policy update.',
          sections: { mode: 'Strict mode' },
          timestamp: 8,
        },
        // Dropped error assistant
        {
          role: 'assistant',
          content: [{ type: 'text', text: 'Failed attempt' }],
          api: PROVIDER_API,
          provider: PROVIDER_ID,
          model: 'gemini-3-flash',
          usage: {
            input: 0,
            output: 0,
            cacheRead: 0,
            cacheWrite: 0,
            totalTokens: 0,
            cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
          },
          stopReason: 'error',
          errorMessage: '503 service unavailable',
          timestamp: 9,
        },
        // Valid assistant with orphaned toolCall followed by user message
        {
          role: 'assistant',
          content: [
            { type: 'toolCall', id: 'tc_3', name: 'write_file', arguments: { path: 'c.txt' } },
          ],
          api: PROVIDER_API,
          provider: PROVIDER_ID,
          model: 'gemini-3-flash',
          usage: {
            input: 12,
            output: 6,
            cacheRead: 0,
            cacheWrite: 0,
            totalTokens: 18,
            cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
          },
          stopReason: 'toolUse',
          timestamp: 10,
        },
        {
          role: 'user',
          content: 'Continue please',
          timestamp: 11,
        },
      ],
    };

    const req = buildRuntimeTurnRequest(makeModel('gemini-3-flash'), rawTranscript, {
      sessionId: 'sess-norm-1',
    });

    // Leading systemPrompt includes only leading contiguous system messages (timestamps 1 & 2), NOT mid-turn timestamp 8
    assert.match(req.systemPrompt, /Base system instructions\./);
    assert.match(req.systemPrompt, /Second leading system note\./);
    assert.match(req.systemPrompt, /Initial mode/);
    assert.doesNotMatch(req.systemPrompt, /Mid-turn policy update/);
    assert.doesNotMatch(req.systemPrompt, /Strict mode/);

    // Active tools resolved across the full transcript include both toolA and toolB
    assert.deepEqual(
      req.tools.map((t) => t.name),
      ['read_file', 'write_file'],
    );

    const msgs = normalizePiMessages(rawTranscript.messages);
    assert.deepEqual(
      msgs.map((m) =>
        m.role === 'toolResult'
          ? `${m.role}:${m.toolCallId}:${m.isError}`
          : m.role === 'user'
            ? `${m.role}:${Boolean(m.systemUpdate)}`
            : `${m.role}:${m.toolCalls.map((t) => t.id).join(',')}`,
      ),
      [
        'user:false',
        'assistant:tc_1,tc_2',
        'toolResult:tc_1:false',
        'toolResult:tc_2:true',
        'user:true',
        'assistant:tc_3',
        'toolResult:tc_3:true',
        'user:false',
      ],
    );

    const synth2 = msgs[3];
    assert.equal(synth2.role, 'toolResult');
    assert.equal(synth2.toolName, 'read_file');
    assert.equal(
      synth2.content[0].text,
      'Tool execution was interrupted before a result was recorded.',
    );

    const sysUpdate = msgs[4];
    assert.equal(sysUpdate.role, 'user');
    assert.equal(sysUpdate.systemUpdate, true);
    assert.match(sysUpdate.text, /Mid-turn policy update\./);
    assert.match(sysUpdate.text, /Updated system prompt section "mode":\n\nStrict mode/);
    assert.doesNotMatch(sysUpdate.text, /<system_update>|<system_instructions>/i);
  });

  it('supports onPayload (in-place mutation, returned replacement, structural validation), onResponse, onProviderStreamEvent, and Step 0 pre-aborted session cleanup', async () => {
    const capturedRequests = [];
    let step0CleanedSession = null;

    const mockRuntime = {
      async *runTurn(request) {
        capturedRequests.push(request);
        if (request.signal?.aborted) {
          step0CleanedSession = request.sessionId ?? null;
          throw new LgsvrError('canceled', 'Step 0 canceled parked turn', { retryable: false });
        }
        yield { type: 'thinking_delta', delta: 'hm' };
        yield { type: 'text_delta', delta: 'ok' };
        yield {
          type: 'done',
          stopReason: 'stop',
          usage: { input: 5, output: 2, cacheRead: 0, cacheWrite: 0, totalTokens: 7 },
          finalStepCount: 2,
          finalMetaCount: 1,
        };
      },
    };

    const streamSimple = createStreamSimple(mockRuntime);
    const context = normalizeContext({
      systemPrompt: 'Original prompt',
      messages: [{ role: 'user', content: 'Hi', timestamp: 1 }],
    });

    // 1. In-place onPayload mutation + onResponse + onProviderStreamEvent ordering
    const callOrder = [];
    const controller = new AbortController();
    const res1 = await collectStream(
      streamSimple(makeModel('gemini-3-flash'), context, {
        sessionId: 'sess-cb-1',
        signal: controller.signal,
        onPayload(payload) {
          callOrder.push('onPayload');
          assert.equal(payload.signal, controller.signal);
          payload.systemPrompt = 'Mutated in place';
          return undefined;
        },
        onResponse(resp) {
          callOrder.push(`onResponse:${resp.status}`);
          assert.deepEqual(resp, { status: 200, headers: {} });
        },
        onProviderStreamEvent(ev) {
          callOrder.push(`providerEvent:${ev.type}`);
        },
      }),
    );

    assert.equal(res1.finalMessage.stopReason, 'stop');
    assert.equal(capturedRequests[0].systemPrompt, 'Mutated in place');
    assert.equal(capturedRequests[0].signal, controller.signal);
    assert.deepEqual(callOrder, [
      'onPayload',
      'onResponse:200',
      'providerEvent:thinking_delta',
      'providerEvent:text_delta',
      'providerEvent:done',
    ]);

    // 2. Returned replacement omitting sessionId/ephemeral preserves original sessionId & signal
    const res2 = await collectStream(
      streamSimple(makeModel('gemini-3-flash'), context, {
        sessionId: 'sess-cb-2',
        signal: controller.signal,
        onPayload(payload) {
          return {
            modelId: payload.modelId,
            systemPrompt: 'Replaced payload',
            tools: payload.tools,
            messages: payload.messages,
          };
        },
      }),
    );
    assert.equal(res2.finalMessage.stopReason, 'stop');
    assert.equal(capturedRequests[1].sessionId, 'sess-cb-2');
    assert.equal(capturedRequests[1].ephemeral, false);
    assert.equal(capturedRequests[1].systemPrompt, 'Replaced payload');
    assert.equal(capturedRequests[1].signal, controller.signal);

    // 3. Invalid onPayload structure rejects with non-retryable stopReason: 'error'
    const badRes = await collectStream(
      streamSimple(makeModel('gemini-3-flash'), context, {
        sessionId: 'sess-cb-bad',
        onPayload() {
          return { modelId: '', systemPrompt: 123, tools: 'nope', messages: null };
        },
      }),
    );
    assert.equal(badRes.finalMessage.stopReason, 'error');
    assert.equal(isRetryableAssistantError(badRes.finalMessage), false);
    assert.equal(isContextOverflow(badRes.finalMessage), false);

    // 4. Pre-aborted signal on ephemeral turn short-circuits without invoking runtime.runTurn
    const beforeCount = capturedRequests.length;
    const preAborted = new AbortController();
    preAborted.abort();
    const ephAbortRes = await collectStream(
      streamSimple(makeModel('gemini-3-flash'), context, {
        signal: preAborted.signal,
      }),
    );
    assert.equal(ephAbortRes.finalMessage.stopReason, 'aborted');
    assert.equal(capturedRequests.length, beforeCount);

    // 5. Pre-aborted signal on persistent sessionId turn passes through to runtime.runTurn (Step 0)
    const persAbortRes = await collectStream(
      streamSimple(makeModel('gemini-3-flash'), context, {
        sessionId: 'sess-parked-cleanup',
        signal: preAborted.signal,
      }),
    );
    assert.equal(persAbortRes.finalMessage.stopReason, 'aborted');
    assert.equal(step0CleanedSession, 'sess-parked-cleanup');
  });

  it('formatPiErrorMessage guarantees exact classification under Pi 1.9.1 isContextOverflow and isRetryableAssistantError with full secret redaction', () => {
    // 1. Context overflow bucket
    const overflowErr = new LgsvrError(
      'invalid_argument',
      'context window exceeded: Service unavailable: prompt has 1,200,000 tokens (rate limit header 429, too many requests, Bearer secret_tok_123)',
      { retryable: false },
    );
    const overflowMsg = formatPiErrorMessage(overflowErr);
    const overflowAssistant = makeErrorAssistantMessage(overflowMsg);
    assert.equal(isContextOverflow(overflowAssistant), true);
    assert.equal(isRetryableAssistantError(overflowAssistant), false);
    assert.doesNotMatch(overflowMsg, /secret_tok_123/);

    // 2. Retryable transient bucket (rate limit, unavailable, malformed_response)
    const retryableCases = [
      new LgsvrError(
        'resource_exhausted',
        'Quota exceeded for quota metric "Requests per minute" on billing project p1 (insufficient_quota / available balance / GoUsageLimitError / "code": 1308 / Monthly Google AI Ultra allowance reached / subscription_sharing_usage_limit_exceeded / prompt is too long / ya29.a0AfH6S_secret_token=)',
        { retryable: true, httpStatus: 429 },
      ),
      new LgsvrError(
        'unavailable',
        '503 service unavailable: upstream overloaded; FreeUsageLimitError Monthly usage limit reached out of budget --csrf_token=my_csrf_secret_999',
        { retryable: true, httpStatus: 503 },
      ),
      new LgsvrError(
        'unavailable',
        'provider stopped with: malformed_response: quota exceeded for billing token limit exceeded',
        { retryable: true },
      ),
    ];

    for (const err of retryableCases) {
      const msg = formatPiErrorMessage(err);
      const probe = makeErrorAssistantMessage(msg);
      assert.equal(isContextOverflow(probe), false, `Expected non-overflow for: ${msg}`);
      assert.equal(isRetryableAssistantError(probe), true, `Expected retryable for: ${msg}`);
      assert.doesNotMatch(msg, /ya29\.a0AfH6S_secret_token|my_csrf_secret_999/);
    }

    // 3. Non-retryable permanent bucket (must NEVER trigger retry or overflow compaction)
    const permanentCases = [
      new LgsvrError(
        'unauthenticated',
        'upstream request failed: HTTP 500 / 429 / 502 / 503 / 504 / 520 / 524 / 525 internal error server error service temporarily unavailable overloaded rate limit too many requests x-codeium-csrf-token: secret_csrf_abc',
        { retryable: false, httpStatus: 401 },
      ),
      new LgsvrError(
        'resource_exhausted',
        'Monthly quota exhausted until 2026-12-31 (429 rate_limit ResourceExhausted subscription_sharing_usage_unavailable subscription_sharing_user_unavailable retry delay please retry your request)',
        { retryable: false, httpStatus: 429 },
      ),
      new LgsvrError(
        'protocol_error',
        '413 request_too_large: prompt is too long, too many tokens, context window exceeded, socket hang up, ECONNRESET, ETIMEDOUT, EPIPE, ENOTFOUND, EAI_AGAIN, fetch failed, timeout, terminated, pending stream has been canceled, provider stopped with: malformed_response, https://example.test/cb?access_token=oauth_secret_xyz',
        { retryable: false },
      ),
      new Error('Connection refused on 127.0.0.1:500 with stream ended before message_stop'),
    ];

    for (const err of permanentCases) {
      const msg = formatPiErrorMessage(err);
      const probe = makeErrorAssistantMessage(msg);
      assert.equal(isContextOverflow(probe), false, `Expected non-overflow for permanent: ${msg}`);
      assert.equal(
        isRetryableAssistantError(probe),
        false,
        `Expected non-retryable for permanent: ${msg}`,
      );
      assert.doesNotMatch(msg, /secret_csrf_abc|oauth_secret_xyz/);
    }

    // 4. Silent context truncation protocol_error passes through verbatim and stays non-overflow / non-retryable
    const standardTruncErr = new LgsvrError(
      'protocol_error',
      'Upstream language_server silently truncated conversation history (startStepIndex=4, truncationReason=TRUNCATION_REASON_MAX_TOKEN_LIMIT, estimatedTokensUsed=260000, maxContextTokens=1048576); verify context-1m doorstop patches and resend to replay cleanly',
      { retryable: false },
    );
    const standardTruncMsg = formatPiErrorMessage(standardTruncErr);
    assert.equal(standardTruncMsg, standardTruncErr.message);
    const standardTruncProbe = makeErrorAssistantMessage(standardTruncMsg);
    assert.equal(isContextOverflow(standardTruncProbe), false);
    assert.equal(isRetryableAssistantError(standardTruncProbe), false);

    // Custom truncationReason containing retryable/overflow tokens + HTTP 500/503 stays non-overflow / non-retryable
    const hostileTruncErr = new LgsvrError(
      'protocol_error',
      'Upstream language_server silently truncated conversation history (truncationReason=503 service unavailable 429 rate limit exceeded prompt is too long please retry your request); verify context-1m doorstop patches and resend to replay cleanly',
      { retryable: false },
    );
    const hostileTruncMsg = formatPiErrorMessage(hostileTruncErr);
    const hostileTruncProbe = makeErrorAssistantMessage(hostileTruncMsg);
    assert.equal(isContextOverflow(hostileTruncProbe), false);
    assert.equal(isRetryableAssistantError(hostileTruncProbe), false);

    // 5. OneHarness malformed function call error unmasks generic placeholder and is retryable
    const malformedCallClassified = classifyCascadeError({
      errorCode: 'UNKNOWN',
      userErrorMessage: 'Agent execution terminated due to error.',
      shortError:
        'agent executor error: generating and executing: A response attempt was discarded because it contained an improperly formatted function call: Malformed function call: call:default_api:team{action: wait ,ms=240000}\nOutput retries exhausted after 0 attempts',
    });
    const malformedCallMsg = formatPiErrorMessage(malformedCallClassified);
    const malformedCallProbe = makeErrorAssistantMessage(malformedCallMsg);
    assert.equal(isRetryableAssistantError(malformedCallProbe), true);
    assert.equal(isContextOverflow(malformedCallProbe), false);
    assert.match(malformedCallMsg, /Malformed function call/);
    assert.doesNotMatch(malformedCallMsg, /Agent execution (?:halted|terminated) due to error/i);

    // 6. Content safety filter block with generic userErrorMessage unmasks real reason and stays non-retryable
    const safetyClassified = classifyCascadeError({
      userErrorMessage: 'Agent execution terminated due to error.',
      shortError: 'A response attempt was blocked by content safety filters',
    });
    const safetyMsg = formatPiErrorMessage(safetyClassified);
    const safetyProbe = makeErrorAssistantMessage(safetyMsg);
    assert.equal(isRetryableAssistantError(safetyProbe), false);
    assert.equal(isContextOverflow(safetyProbe), false);
    assert.match(safetyMsg, /content safety filters/);
  });

  it('preserves retryable, overflow, and canceled classification for cross-reload LgsvrError instances in streamSimple', async () => {
    const { LgsvrError: ReloadedLgsvrError } = await import('../src/types.ts?reload-adapter-test=1');
    assert.notEqual(ReloadedLgsvrError, LgsvrError);

    const model = makeModel('gemini-3-flash');
    const context = normalizeContext({
      systemPrompt: 'System',
      messages: [{ role: 'user', content: 'Hi', timestamp: 1 }],
    });

    const malformedRes = await collectStream(
      createStreamSimple({
        async *runTurn() {
          yield {
            type: 'error',
            error: new ReloadedLgsvrError(
              'unavailable',
              'provider stopped with: malformed_response: agent executor error: Malformed function call\nOutput retries exhausted after 0 attempts',
              { retryable: true },
            ),
          };
        },
      })(model, context, { sessionId: 'sess-reload-malformed' }),
    );
    assert.equal(malformedRes.finalMessage.stopReason, 'error');
    assert.equal(isRetryableAssistantError(malformedRes.finalMessage), true);
    assert.equal(isContextOverflow(malformedRes.finalMessage), false);
    assert.doesNotMatch(malformedRes.finalMessage.errorMessage ?? '', /provider halted with: invalid_payload/i);

    const overflowRes = await collectStream(
      createStreamSimple({
        async *runTurn() {
          yield {
            type: 'error',
            error: new ReloadedLgsvrError(
              'invalid_argument',
              'context window exceeded: prompt is too long',
              { retryable: false },
            ),
          };
        },
      })(model, context, { sessionId: 'sess-reload-overflow' }),
    );
    assert.equal(overflowRes.finalMessage.stopReason, 'error');
    assert.equal(isContextOverflow(overflowRes.finalMessage), true);
    assert.equal(isRetryableAssistantError(overflowRes.finalMessage), false);

    const canceledRes = await collectStream(
      createStreamSimple({
        async *runTurn() {
          throw new ReloadedLgsvrError('canceled', 'Upstream turn canceled', { retryable: false });
        },
      })(model, context, { sessionId: 'sess-reload-cancel' }),
    );
    assert.equal(canceledRes.finalMessage.stopReason, 'aborted');
    assert.equal(canceledRes.finalMessage.errorMessage, 'Upstream turn canceled');
  });

  it('streams full thinking + text lifecycle and refreshes live catalog end-to-end against fake-lgsvr', async () => {
    const env = await setupExtensionWithFake({
      scenarioHandler: async (ctx) => {
        const userText = (ctx.request.items ?? []).map((i) => i.text).join('\n');
        assert.doesNotMatch(userText, /<\/?system_instructions>/i);
        assert.match(userText, /Hello world/);
        const sections =
          ctx.request.cascadeConfig?.plannerConfig?.promptSectionCustomizationConfig
            ?.appendPromptSections;
        assert.equal(sections?.length, 1);
        assert.equal(sections[0].title, 'acp_system_prompt');
        assert.match(sections[0].content, /^You are a helpful bot\./);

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
      assert.deepEqual(cfg.models, [], 'cold start registers empty models array');
      assert.equal(env.startCount, 0);

      // allowNetwork=false on cold cache returns [] without starting language_server
      const coldOffline = await cfg.refreshModels({
        allowNetwork: false,
        signal: new AbortController().signal,
        publish: async () => false,
      });
      assert.equal(env.startCount, 0);
      assert.deepEqual(coldOffline, []);

      // allowNetwork=true populates live models with wire-honest thinkingLevelMap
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
      assert.deepEqual(opus.thinkingLevelMap, {
        off: null,
        minimal: null,
        low: null,
        medium: null,
        high: 'high',
        xhigh: null,
        max: null,
      });

      const textOnly = liveModels.find((m) => m.id === 'text-only-model');
      assert.ok(textOnly);
      assert.equal(textOnly.reasoning, false);
      assert.equal('thinkingLevelMap' in textOnly, false);

      // allowNetwork=false after population returns cached live models with zero extra RPCs
      const getModelsCallsBefore = env.fake.rpcLog.filter(
        (r) => r.method === 'GetAvailableModels',
      ).length;
      const warmOffline = await cfg.refreshModels({
        allowNetwork: false,
        signal: new AbortController().signal,
        publish: async () => false,
      });
      assert.equal(warmOffline.length, 3);
      assert.equal(
        env.fake.rpcLog.filter((r) => r.method === 'GetAvailableModels').length,
        getModelsCallsBefore,
      );

      const context = normalizeContext({
        systemPrompt: 'You are a helpful bot.',
        messages: [{ role: 'user', content: 'Hello world', timestamp: Date.now() }],
      });

      const stream = cfg.streamSimple(makeModel('gemini-3-flash'), context, {
        sessionId: 'sess-stream-1',
        reasoning: 'medium',
      });
      const { events, finalMessage } = await collectStream(stream);

      assert.deepEqual(
        events.map((e) => e.type),
        [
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
        ],
      );

      assert.equal(finalMessage.stopReason, 'stop');
      assert.deepEqual(finalMessage.content, [
        { type: 'thinking', thinking: 'Step 1. Step 2.' },
        { type: 'text', text: 'Hi there!' },
      ]);
      assert.equal(finalMessage.usage.input, 120);
      assert.equal(finalMessage.usage.output, 45);
      assert.equal(finalMessage.usage.cacheRead, 20);
      assert.equal(finalMessage.usage.cacheWrite, 10);
      assert.equal(finalMessage.usage.reasoning, 15);
    } finally {
      await env.cleanup();
    }
  });

  it('handles parallel tool calls, multi-turn image/error toolResults, image capability checks, abort, and backend error redaction', async () => {
    let observedToolResults = null;
    const env = await setupExtensionWithFake();

    try {
      const cfg = env.provider();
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

      const userMsg = { role: 'user', content: 'Inspect UI and check.', timestamp: 1000 };
      const ctx1 = normalizeContext({
        systemPrompt: 'Use tools carefully.',
        tools,
        messages: [userMsg],
      });

      const turn1 = await collectStream(
        cfg.streamSimple(makeModel('claude-opus-5-5-high'), ctx1, {
          sessionId: 'sess-tools-1',
          reasoning: 'high',
        }),
      );
      assert.equal(turn1.finalMessage.stopReason, 'toolUse');
      assert.equal(
        turn1.finalMessage.content.filter((b) => b.type === 'toolCall').length,
        2,
      );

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

      const turn2 = await collectStream(
        cfg.streamSimple(makeModel('claude-opus-5-5-high'), ctx2, {
          sessionId: 'sess-tools-1',
          reasoning: 'high',
        }),
      );
      assert.equal(turn2.finalMessage.stopReason, 'stop');
      assert.ok(Array.isArray(observedToolResults));
      assert.equal(observedToolResults.length, 2);

      // Image-capable model passes media; non-image model rejects cleanly as non-retryable error
      const imgContext = normalizeContext({
        messages: [
          {
            role: 'user',
            content: [
              { type: 'text', text: 'Describe this image' },
              { type: 'image', data: imgData, mimeType: 'image/png' },
            ],
            timestamp: Date.now(),
          },
        ],
      });

      const badTurn = await collectStream(
        cfg.streamSimple(
          makeModel('text-only-model', { input: ['text'], reasoning: false }),
          imgContext,
          { sessionId: 'sess-img-reject' },
        ),
      );
      assert.equal(badTurn.finalMessage.stopReason, 'error');
      assert.match(badTurn.finalMessage.errorMessage ?? '', /image/i);
      assert.equal(isRetryableAssistantError(badTurn.finalMessage), false);

      // Mid-turn abort -> stopReason: 'aborted'
      env.fake.enqueueScenario({
        delayMs: 400,
        text: ['Should not complete'],
      });
      const midAbort = new AbortController();
      const midPromise = collectStream(
        cfg.streamSimple(
          makeModel('gemini-3-flash'),
          normalizeContext({
            messages: [{ role: 'user', content: 'Abort me', timestamp: Date.now() }],
          }),
          { sessionId: 'sess-abort-mid', signal: midAbort.signal },
        ),
      );
      setTimeout(() => midAbort.abort(), 30);
      const midRes = await midPromise;
      assert.equal(midRes.finalMessage.stopReason, 'aborted');

      // Backend error redacts secrets
      env.fake.enqueueScenario({
        errorStep: {
          code: 'PERMISSION_DENIED',
          message:
            'Auth denied with Bearer supersecrettoken12345 and ya29.a0AfH6SMB_secret_oauth_token=',
        },
      });
      const errRes = await collectStream(
        cfg.streamSimple(
          makeModel('gemini-3-flash'),
          normalizeContext({
            messages: [{ role: 'user', content: 'Trigger error', timestamp: Date.now() }],
          }),
          { sessionId: 'sess-backend-err' },
        ),
      );
      assert.equal(errRes.finalMessage.stopReason, 'error');
      assert.doesNotMatch(errRes.finalMessage.errorMessage ?? '', /supersecrettoken12345/);
      assert.doesNotMatch(
        errRes.finalMessage.errorMessage ?? '',
        /ya29\.a0AfH6SMB_secret_oauth_token/,
      );
      assert.equal(isRetryableAssistantError(errRes.finalMessage), false);

      // Step 0 E2E: park a tool call on a persistent session, then invoke streamSimple with a pre-aborted signal
      env.fake.enqueueScenario({
        toolBatches: [[{ id: 'call_parked_abort', name: 'run_check', args: { strict: false } }]],
        postToolText: ['Unreachable'],
      });
      const parkedTurn = await collectStream(
        cfg.streamSimple(
          makeModel('gemini-3-flash'),
          normalizeContext({
            tools,
            messages: [{ role: 'user', content: 'Park a tool call', timestamp: 2000 }],
          }),
          { sessionId: 'sess-step0-e2e' },
        ),
      );
      assert.equal(parkedTurn.finalMessage.stopReason, 'toolUse');

      const step0Aborted = new AbortController();
      step0Aborted.abort();
      const step0Res = await collectStream(
        cfg.streamSimple(
          makeModel('gemini-3-flash'),
          normalizeContext({
            tools,
            messages: [{ role: 'user', content: 'Aborted retry', timestamp: 2001 }],
          }),
          { sessionId: 'sess-step0-e2e', signal: step0Aborted.signal },
        ),
      );
      assert.equal(step0Res.finalMessage.stopReason, 'aborted');
      assert.ok(
        env.fake.rpcLog.some((r) => r.method === 'CancelCascadeInvocation'),
        'Step 0 pre-aborted persistent turn must cancel the parked cascade invocation',
      );
    } finally {
      await env.cleanup();
    }
  });

  it('closes runTurn iterator before stream.result() resolves and tears down parked turn when onProviderStreamEvent throws on tool_use', async () => {
    let fake = null;
    const runtime = new LgsvrRuntime(
      { microSettleMs: 15, sseKeepaliveMs: 5_000 },
      {
        async startServer(mcpUrl, mcpToken) {
          fake = await createFakeLgsvr({ mcpUrl, mcpToken });
          return fake.toServerHandle();
        },
      },
    );

    try {
      await runtime.listModels();
      const streamSimple = createStreamSimple(runtime);

      // 1. activeTurnCount MUST already be 0 synchronously when `await stream.result()` resolves!
      fake.enqueueScenario({ text: ['Immediate drain check'] });
      const s1 = streamSimple(
        makeModel('gemini-3-flash'),
        normalizeContext({
          messages: [{ role: 'user', content: 'Check drain', timestamp: 3000 }],
        }),
        { sessionId: 'sess-drain-check' },
      );
      const msg1 = await s1.result();
      assert.equal(msg1.stopReason, 'stop');
      assert.equal(runtime.getStatus().activeTurnCount, 0);

      // 2. If onProviderStreamEvent throws right after runTurn yields `tool_use` on a persistent session,
      // createStreamSimple MUST tear down the abandoned parked turn before resolving stream.result()!
      const toolDef = {
        name: 'run_check',
        description: 'Run check',
        parameters: { type: 'object', properties: {} },
      };
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-throw-handoff', name: 'run_check', args: {} }]],
      });
      const cancelsBefore = fake.rpcLog.filter(
        (r) => r.method === 'CancelCascadeInvocation',
      ).length;

      const s2 = streamSimple(
        makeModel('gemini-3-flash'),
        normalizeContext({
          tools: [toolDef],
          messages: [{ role: 'user', content: 'Trigger tool_use throw', timestamp: 3001 }],
        }),
        {
          sessionId: 'sess-abandoned-tooluse',
          onProviderStreamEvent(ev) {
            if (ev.type === 'tool_use') {
              throw new Error('observer callback blew up before toolUse handoff');
            }
          },
        },
      );
      const msg2 = await s2.result();
      assert.equal(msg2.stopReason, 'error');
      assert.equal(runtime.getStatus().parkedSessionCount, 0);
      assert.equal(runtime.getStatus().activeTurnCount, 0);
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'CancelCascadeInvocation').length,
        cancelsBefore + 1,
      );
    } finally {
      await runtime.dispose();
      if (fake) {
        await fake.close();
      }
    }
  });

  it('preserves original reasoningEffort when onPayload replacement omits reasoningEffort, and suppresses start event when aborted during onResponse', async () => {
    let fake;
    const runtime = new LgsvrRuntime(
      { microSettleMs: 10 },
      {
        async startServer(mcpUrl, mcpToken) {
          fake = await createFakeLgsvr({ mcpUrl, mcpToken });
          return fake.toServerHandle();
        },
      },
    );

    try {
      await runtime.listModels();

      const seenTurnRequests = [];
      const origRunTurn = runtime.runTurn.bind(runtime);
      runtime.runTurn = function wrappedRunTurn(req) {
        seenTurnRequests.push(req);
        return origRunTurn(req);
      };

      const streamSimple = createStreamSimple(runtime);

      // 1. onPayload replacement omits reasoningEffort -> original 'high' must be preserved!
      fake.enqueueScenario({ text: ['high effort reply'] });
      const s1 = streamSimple(
        makeModel('claude-opus-5-5-high', { reasoning: true }),
        normalizeContext({
          messages: [{ role: 'user', content: 'Use high effort', timestamp: 4000 }],
        }),
        {
          reasoning: 'high',
          onPayload(payload) {
            const { reasoningEffort: _omitted, ...rest } = payload;
            return rest;
          },
        },
      );
      const msg1 = await s1.result();
      assert.equal(msg1.stopReason, 'stop');
      assert.equal(seenTurnRequests[0]?.reasoningEffort, 'high');

      // 2. Abort during onResponse -> must NOT push 'start' event and must end as 'aborted'
      const ac = new AbortController();
      fake.enqueueScenario({ text: ['should not stream'] });
      const s2 = streamSimple(
        makeModel('claude-opus-5-5-high', { reasoning: true }),
        normalizeContext({
          messages: [{ role: 'user', content: 'Abort in onResponse', timestamp: 4001 }],
        }),
        {
          signal: ac.signal,
          async onResponse() {
            ac.abort(new Error('aborted inside onResponse'));
          },
        },
      );
      const seenEventTypes = [];
      for await (const ev of s2) {
        seenEventTypes.push(ev.type);
      }
      const msg2 = await s2.result();
      assert.equal(msg2.stopReason, 'aborted');
      assert.equal(
        seenEventTypes.includes('start'),
        false,
        'must not emit start event when signal aborts during onResponse',
      );
    } finally {
      await runtime.dispose();
      if (fake) {
        await fake.close();
      }
    }
  });

  it('assigns non-zero partial.usage before toolcall_* and done (reason: toolUse) on tool_use turns', async () => {
    let fake;
    const runtime = new LgsvrRuntime(
      { microSettleMs: 10 },
      {
        async startServer(mcpUrl, mcpToken) {
          fake = await createFakeLgsvr({ mcpUrl, mcpToken });
          return fake.toServerHandle();
        },
      },
    );

    try {
      await runtime.listModels();
      const streamSimple = createStreamSimple(runtime);

      fake.enqueueScenario({
        preToolText: ['Checking file...'],
        preToolUsage: {
          inputTokens: 500,
          outputTokens: 85,
          cacheReadTokens: 120,
          cacheCreationTokens: 30,
          thinkingOutputTokens: 25,
        },
        toolBatches: [[{ id: 'tc-usage-1', name: 'read_file', args: { path: 'package.json' } }]],
      });

      const stream = streamSimple(
        makeModel('claude-opus-5-5-high', { reasoning: true }),
        normalizeContext({
          messages: [{ role: 'user', content: 'Read package.json', timestamp: 5000 }],
          tools: [
            {
              name: 'read_file',
              description: 'Read a file',
              parameters: {
                type: 'object',
                properties: { path: { type: 'string' } },
                required: ['path'],
              },
            },
          ],
        }),
        {},
      );

      const expectedUsage = {
        input: 500,
        output: 85,
        cacheRead: 120,
        cacheWrite: 30,
        reasoning: 25,
        totalTokens: 735,
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
      };

      const seenToolCallUsage = [];
      for await (const ev of stream) {
        if (
          ev.type === 'toolcall_start' ||
          ev.type === 'toolcall_delta' ||
          ev.type === 'toolcall_end'
        ) {
          seenToolCallUsage.push({ type: ev.type, usage: structuredClone(ev.partial.usage) });
        }
      }

      const finalMsg = await stream.result();
      assert.equal(finalMsg.stopReason, 'toolUse');
      assert.deepEqual(finalMsg.usage, expectedUsage);
      assert.equal(seenToolCallUsage.length, 3);
      for (const entry of seenToolCallUsage) {
        assert.deepEqual(
          entry.usage,
          expectedUsage,
          `${entry.type} partial.usage must already reflect tool_use usage`,
        );
      }
    } finally {
      await runtime.dispose();
      if (fake) {
        await fake.close();
      }
    }
  });

  it('hydrates refreshModels({ allowNetwork: false }) from disk-seeded runtime with zero server spawn and isolates ambient PI_AGY_LGSVR_HOME', async () => {
    const home = mkdtempSync(join(realpathSync(tmpdir()), 'pi-agy-adapter-cat-'));
    let fakeA;
    let fakeB;
    try {
      // 1. Runtime A populates model-catalog.json on disk
      const rtA = new LgsvrRuntime(
        { isolatedHome: home, microSettleMs: 10 },
        {
          async startServer(mcpUrl, mcpToken) {
            fakeA = await createFakeLgsvr({ mcpUrl, mcpToken });
            return fakeA.toServerHandle();
          },
        },
      );
      try {
        const liveA = await rtA.listModels();
        assert.ok(liveA.length >= 2);
      } finally {
        await rtA.dispose();
        if (fakeA) await fakeA.close();
      }

      // 2. Fresh Runtime B serves disk-seeded models on allowNetwork=false with zero server spawn
      let startCountB = 0;
      const rtB = new LgsvrRuntime(
        { isolatedHome: home, microSettleMs: 10 },
        {
          async startServer(mcpUrl, mcpToken) {
            startCountB += 1;
            fakeB = await createFakeLgsvr({ mcpUrl, mcpToken });
            return fakeB.toServerHandle();
          },
        },
      );
      try {
        const refreshModels = createRefreshModels(rtB);
        const coldModels = await refreshModels({
          allowNetwork: false,
          signal: new AbortController().signal,
          publish: async () => false,
        });
        assert.equal(startCountB, 0, 'allowNetwork=false must not spawn language_server');
        assert.ok(coldModels.length >= 2, 'allowNetwork=false returns disk-seeded models');

        const liveModels = await refreshModels({
          allowNetwork: true,
          signal: new AbortController().signal,
          publish: async () => false,
        });
        assert.equal(startCountB, 1, 'allowNetwork=true spawns server and refreshes live models');
        assert.equal(liveModels.length, coldModels.length);
      } finally {
        await rtB.dispose();
        if (fakeB) await fakeB.close();
      }

      // 3. Mock-host runtime without isolatedHome stays isolated under ambient PI_AGY_LGSVR_HOME
      const prevEnv = process.env.PI_AGY_LGSVR_HOME;
      process.env.PI_AGY_LGSVR_HOME = home;
      try {
        let startCountC = 0;
        const rtC = new LgsvrRuntime(
          { microSettleMs: 10 },
          {
            async startServer(mcpUrl, mcpToken) {
              startCountC += 1;
              const f = await createFakeLgsvr({ mcpUrl, mcpToken });
              return f.toServerHandle();
            },
          },
        );
        try {
          const refreshC = createRefreshModels(rtC);
          const coldC = await refreshC({
            allowNetwork: false,
            signal: new AbortController().signal,
            publish: async () => false,
          });
          assert.deepEqual(coldC, []);
          assert.equal(startCountC, 0);
        } finally {
          await rtC.dispose();
        }
      } finally {
        if (prevEnv === undefined) {
          delete process.env.PI_AGY_LGSVR_HOME;
        } else {
          process.env.PI_AGY_LGSVR_HOME = prevEnv;
        }
      }
    } finally {
      rmSync(home, { recursive: true, force: true });
    }
  });
});
