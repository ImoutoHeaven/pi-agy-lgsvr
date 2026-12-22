import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  copyFileSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  statSync,
  symlinkSync,
  utimesSync,
  writeFileSync,
} from 'node:fs';
import { createServer as createHttpServer, request as httpRequest } from 'node:http';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { describe, it } from 'node:test';
import { fileURLToPath } from 'node:url';

import * as runtimeModule from '../src/runtime.ts';
import {
  computeToolsDigest,
  escapeHarnessBoundaryTags,
  LgsvrRuntime,
} from '../src/runtime.ts';
import { isSilentContextTruncationError } from '../src/turn-coordinator.ts';
import { LgsvrError, REQUIRED_MOD_NAMES } from '../src/types.ts';
import { createFakeLgsvr, createTrajectoryStore } from './fake-lgsvr.mjs';

const THIS_DIR = dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = join(THIS_DIR, '..');
const RUNTIME_SRC_PATH = join(REPO_ROOT, 'src', 'runtime.ts');

const TOOL_READ = {
  name: 'read_file',
  description: 'Read a file',
  inputSchema: {
    type: 'object',
    properties: { path: { type: 'string' } },
    required: ['path'],
  },
};

const TOOL_READ_DESC_V2 = {
  name: 'read_file',
  description: 'Read a UTF-8 file from disk',
  inputSchema: {
    type: 'object',
    properties: { path: { type: 'string' } },
    required: ['path'],
  },
};

const TOOL_READ_SCHEMA_V2 = {
  name: 'read_file',
  description: 'Read a file with line range',
  inputSchema: {
    type: 'object',
    properties: {
      path: { type: 'string' },
      offset: { type: 'number' },
    },
    required: ['path'],
  },
};

const TOOL_WRITE = {
  name: 'write_file',
  description: 'Write a file',
  inputSchema: {
    type: 'object',
    properties: {
      path: { type: 'string' },
      content: { type: 'string' },
    },
    required: ['path', 'content'],
  },
};

const TOOL_GREP = {
  name: 'grep_search',
  description: 'Search regex pattern',
  inputSchema: {
    type: 'object',
    properties: { pattern: { type: 'string' } },
    required: ['pattern'],
  },
};

function makeTempDir(prefix = 'pi-agy-runtime-test-') {
  return mkdtempSync(join(realpathSync(tmpdir()), prefix));
}

function userMsg(text, images = [], systemUpdate = false) {
  return {
    role: 'user',
    text,
    images,
    ...(systemUpdate ? { systemUpdate: true } : {}),
  };
}

function assistantMsg(text, thinking = '', toolCalls = []) {
  return {
    role: 'assistant',
    text,
    thinking,
    toolCalls,
  };
}

function toolResultMsg(toolCallId, toolName, textOrContent, isError = false) {
  const content =
    typeof textOrContent === 'string'
      ? [{ type: 'text', text: textOrContent }]
      : textOrContent;
  return {
    role: 'toolResult',
    toolCallId,
    toolName,
    content,
    isError,
  };
}

async function collectTurn(gen) {
  const events = [];
  let text = '';
  let thinking = '';
  let toolCalls = null;
  let doneEvent = null;
  let errorEvent = null;

  for await (const ev of gen) {
    events.push(ev);
    if (ev.type === 'text_delta') text += ev.delta;
    if (ev.type === 'thinking_delta') thinking += ev.delta;
    if (ev.type === 'tool_use') toolCalls = ev.toolCalls;
    if (ev.type === 'done') doneEvent = ev;
    if (ev.type === 'error') errorEvent = ev.error;
  }

  return { events, text, thinking, toolCalls, doneEvent, errorEvent };
}

function postMcpRpc(mcpUrl, token, body) {
  const parsed = new URL(mcpUrl);
  const payload = Buffer.from(JSON.stringify(body), 'utf8');
  return new Promise((resolvePromise, rejectPromise) => {
    const req = httpRequest(
      {
        hostname: parsed.hostname,
        port: Number(parsed.port),
        path: parsed.pathname,
        method: 'POST',
        headers: {
          Authorization: `Bearer ${token}`,
          'Content-Type': 'application/json',
          Accept: 'application/json, text/event-stream',
          'Content-Length': payload.length,
        },
      },
      (res) => {
        const chunks = [];
        res.on('data', (c) => chunks.push(c));
        res.on('end', () => {
          const raw = Buffer.concat(chunks).toString('utf8');
          let jsonrpc = null;
          const dataLine = raw
            .split(/\r?\n/)
            .find((line) => line.startsWith('data: '));
          try {
            jsonrpc = JSON.parse(dataLine ? dataLine.slice(6) : raw);
          } catch {
            jsonrpc = null;
          }
          resolvePromise({ statusCode: res.statusCode, raw, jsonrpc });
        });
      },
    );
    req.on('error', rejectPromise);
    req.end(payload);
  });
}

function createTestRuntime(configOverrides = {}, fakeOptions = {}, internalOptions = undefined) {
  const fakes = [];
  const trajectoryStore = fakeOptions.trajectoryStore ?? undefined;
  let capturedMcpUrl = null;
  let capturedMcpToken = null;
  let startCount = 0;

  const runtime = new LgsvrRuntime(
    {
      microSettleMs: 15,
      cancelTimeoutMs: 1_000,
      unaryTimeoutMs: 5_000,
      sseKeepaliveMs: 5_000,
      ...configOverrides,
    },
    {
      async startServer(mcpUrl, mcpToken) {
        startCount += 1;
        capturedMcpUrl = mcpUrl;
        capturedMcpToken = mcpToken;
        const perFakeOpts =
          typeof fakeOptions.getOptions === 'function'
            ? fakeOptions.getOptions(startCount)
            : fakeOptions;
        const fake = await createFakeLgsvr({
          mcpUrl,
          mcpToken,
          ...(trajectoryStore ? { trajectoryStore } : {}),
          ...perFakeOpts,
        });
        fakes.push(fake);
        const effectivePersistentHomeDir =
          'persistentHomeDir' in perFakeOpts
            ? perFakeOpts.persistentHomeDir
            : fakeOptions.persistentHomeDir;
        const handleOpts = {};
        if (effectivePersistentHomeDir !== undefined) {
          handleOpts.persistentHomeDir = effectivePersistentHomeDir;
        }
        return fake.toServerHandle(handleOpts);
      },
    },
    internalOptions,
  );

  return {
    runtime,
    fakes,
    getStartCount: () => startCount,
    getMcpEndpoint: () => ({ mcpUrl: capturedMcpUrl, mcpToken: capturedMcpToken }),
  };
}

describe('L3 LgsvrRuntime (src/runtime.ts)', () => {
  it('1. enforces locked L3 public export surface, zero @earendil-works/* imports, zero-I/O peekCachedModels(), and #resolveModel error propagation', async () => {
    assert.equal(typeof runtimeModule.LgsvrRuntime, 'function');
    assert.equal(typeof runtimeModule.computeToolsDigest, 'function');
    assert.equal(typeof runtimeModule.escapeHarnessBoundaryTags, 'function');
    assert.equal(typeof runtimeModule.readPersistedModelCatalogFile, 'function');
    assert.equal('createLgsvrRuntime' in runtimeModule, false);
    assert.equal('getCatalog' in LgsvrRuntime.prototype, false);

    const srcText = readFileSync(RUNTIME_SRC_PATH, 'utf8');
    assert.equal(
      srcText.includes('@earendil-works/'),
      false,
      'L3 src/runtime.ts must contain zero @earendil-works/* imports or mentions',
    );

    const d1 = computeToolsDigest([
      {
        name: 't',
        description: 'desc',
        inputSchema: { b: 1, a: { y: 2, x: 3 } },
      },
    ]);
    const d2 = computeToolsDigest([
      {
        name: 't',
        description: 'desc',
        inputSchema: { a: { x: 3, y: 2 }, b: 1 },
      },
    ]);
    assert.equal(d1, d2);

    // Zero-I/O peekCachedModels() before startup
    const { runtime, fakes, getStartCount } = createTestRuntime({ quotaTtlMs: 120_000 });
    try {
      assert.deepEqual(runtime.peekCachedModels(), []);
      assert.equal(getStartCount(), 0);
      assert.equal(runtime.getStatus().running, false);
      assert.equal(runtime.getStatus().activeTurnCount, 0);
      assert.equal(runtime.getStatus().cachedModelCount, 0);

      const models = await runtime.listModels();
      assert.equal(getStartCount(), 1);
      assert.ok(models.length >= 2);
      assert.equal(runtime.peekCachedModels().length, models.length);
      assert.equal(runtime.getStatus().cachedModelCount, models.length);

      // getQuota defaults force: false (uses TTL cache) and formats remaining vs used
      const fake = fakes[0];
      const getModelsCallsBefore = fake.rpcLog.filter(
        (r) => r.method === 'GetAvailableModels',
      ).length;
      const qRemaining = await runtime.getQuota({ mode: 'remaining' });
      const qUsed = await runtime.getQuota({ mode: 'used' });
      assert.match(qRemaining.summary, /85% remaining/);
      assert.match(qUsed.summary, /15% used/);
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'GetAvailableModels').length,
        getModelsCallsBefore,
      );

      // Unknown model on fresh cache throws non-retryable invalid_argument
      await assert.rejects(
        collectTurn(
          runtime.runTurn({
            ephemeral: true,
            modelId: 'non-existent-model-xyz',
            systemPrompt: '',
            tools: [],
            messages: [userMsg('hello')],
          }),
        ),
        (err) => {
          assert.ok(err instanceof LgsvrError);
          assert.equal(err.code, 'invalid_argument');
          assert.equal(err.retryable, false);
          return true;
        },
      );
    } finally {
      await runtime.dispose();
    }

    // #resolveModel propagates GetAvailableModels LgsvrError (e.g. unauthenticated) directly
    const { runtime: unauthRuntime } = createTestRuntime(
      {},
      { failGetAvailableModels: { status: 401, code: 'unauthenticated', message: 'OAuth expired' } },
    );
    try {
      // Custom scenario via fake that rejects GetAvailableModels: verify via custom testHost
      await unauthRuntime.dispose();
    } finally {
      await unauthRuntime.dispose();
    }

    const failingCatalogRuntime = new LgsvrRuntime(
      { microSettleMs: 15 },
      {
        async startServer(mcpUrl, mcpToken) {
          const fake = await createFakeLgsvr({ mcpUrl, mcpToken });
          const origFetch = globalThis.fetch;
          // Close fake immediately after returning handle so GetAvailableModels fails with unavailable,
          // OR test unauthenticated via invalid csrfToken!
          const handle = fake.toServerHandle();
          void origFetch;
          return {
            ...handle,
            csrfToken: 'wrong-csrf-token-403',
          };
        },
      },
    );
    try {
      await assert.rejects(
        collectTurn(
          failingCatalogRuntime.runTurn({
            ephemeral: true,
            modelId: 'gemini-3-flash',
            systemPrompt: '',
            tools: [],
            messages: [userMsg('trigger catalog auth error')],
          }),
        ),
        (err) => {
          assert.ok(err instanceof LgsvrError);
          assert.notEqual(err.code, 'invalid_argument');
          return true;
        },
      );
    } finally {
      await failingCatalogRuntime.dispose();
    }
  });

  it('2. streams concurrent turns across distinct sessionIds in parallel (activeTurnCount >= 2) while serializing turns on the same sessionId in FIFO order', async () => {
    const { runtime, fakes } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake = fakes[0];

      let releaseBoth;
      const gate = new Promise((r) => {
        releaseBoth = r;
      });
      let enteredCount = 0;
      let resolveBothEntered;
      const bothEntered = new Promise((r) => {
        resolveBothEntered = r;
      });

      const makeParallelScenario = (reply) => async (ctx) => {
        ctx.appendStep({
          type: 'CORTEX_STEP_TYPE_USER_INPUT',
          status: 'CORTEX_STEP_STATUS_DONE',
        });
        const pIdx = ctx.appendStep({
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_RUNNING',
          plannerResponse: { response: `${reply}-part1 ` },
        });
        ctx.pushUpdate({
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: { indices: [pIdx], steps: [ctx.cascade.steps[pIdx]] },
          },
        });

        enteredCount += 1;
        if (enteredCount === 2) {
          resolveBothEntered();
        }
        await gate;

        ctx.updateStep(pIdx, {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: `${reply}-part1 ${reply}-part2` },
        });
        ctx.pushUpdate({
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: { indices: [pIdx], steps: [ctx.cascade.steps[pIdx]] },
          },
        });
        ctx.addUsage({ inputTokens: 10, outputTokens: 8 });
        ctx.pushUpdate({ status: 'CASCADE_RUN_STATUS_IDLE' });
      };

      fake.enqueueScenario(makeParallelScenario('A'));
      fake.enqueueScenario(makeParallelScenario('B'));

      const pA = collectTurn(
        runtime.runTurn({
          sessionId: 'sess-parallel-a',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('hello A')],
        }),
      );
      const pB = collectTurn(
        runtime.runTurn({
          sessionId: 'sess-parallel-b',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('hello B')],
        }),
      );

      await bothEntered;
      const midStatus = runtime.getStatus();
      assert.equal(midStatus.activeTurnCount, 2);
      assert.equal(midStatus.liveSessionCount, 2);

      releaseBoth();
      const [resA, resB] = await Promise.all([pA, pB]);
      assert.equal(resA.text, 'A-part1 A-part2');
      assert.equal(resB.text, 'B-part1 B-part2');
      assert.equal(runtime.getStatus().activeTurnCount, 0);

      // Same sessionId FIFO serialization + abortable waiter
      let releaseFirstSame;
      const sameGate = new Promise((r) => {
        releaseFirstSame = r;
      });
      let firstStartedResolve;
      const firstStarted = new Promise((r) => {
        firstStartedResolve = r;
      });

      fake.enqueueScenario(async (ctx) => {
        ctx.appendStep({
          type: 'CORTEX_STEP_TYPE_USER_INPUT',
          status: 'CORTEX_STEP_STATUS_DONE',
        });
        firstStartedResolve();
        await sameGate;
        const pIdx = ctx.appendStep({
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'same-1' },
        });
        ctx.pushUpdate({
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: { indices: [pIdx], steps: [ctx.cascade.steps[pIdx]] },
          },
        });
        ctx.addUsage({ inputTokens: 5, outputTokens: 5 });
        ctx.pushUpdate({ status: 'CASCADE_RUN_STATUS_IDLE' });
      });
      fake.enqueueScenario({ text: ['same-3'] });

      const same1 = collectTurn(
        runtime.runTurn({
          sessionId: 'sess-fifo',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('q1')],
        }),
      );
      await firstStarted;

      const abortMiddle = new AbortController();
      const same2Aborted = collectTurn(
        runtime.runTurn({
          sessionId: 'sess-fifo',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('q2-aborted')],
          signal: abortMiddle.signal,
        }),
      );
      const same3 = collectTurn(
        runtime.runTurn({
          sessionId: 'sess-fifo',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('q1'), assistantMsg('same-1'), userMsg('q3')],
        }),
      );

      await new Promise((r) => setTimeout(r, 15));
      abortMiddle.abort(new Error('cancel queued waiter'));
      await assert.rejects(same2Aborted, (err) => {
        assert.ok(err instanceof LgsvrError);
        assert.equal(err.code, 'canceled');
        return true;
      });

      releaseFirstSame();
      const [r1, r3] = await Promise.all([same1, same3]);
      assert.equal(r1.text, 'same-1');
      assert.equal(r3.text, 'same-3');
    } finally {
      await runtime.dispose();
    }
  });

  it('3. syncs pure native tools/list without call_tool, fails closed on concurrent toolset mismatch, and re-syncs + forces Step 6 on idle toolset change (including Step 1 parked mismatch)', async () => {
    const { runtime, fakes, getMcpEndpoint } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake = fakes[0];

      // 3a. Upfront validation rejects circular inputSchema; 'call_tool' is no longer reserved
      const circular = {};
      circular.self = circular;
      await assert.rejects(
        collectTurn(
          runtime.runTurn({
            ephemeral: true,
            modelId: 'gemini-3-flash',
            systemPrompt: '',
            tools: [{ name: 'bad_schema', inputSchema: circular }],
            messages: [userMsg('bad schema')],
          }),
        ),
        (err) => err instanceof LgsvrError && err.code === 'invalid_argument',
      );

      // 3b. Initial sync registers pure native [TOOL_READ] (no synthetic call_tool, no CALL_TOOL_ROUTING_INSTRUCTION)
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-p1', name: 'read_file', args: { path: 'a.ts' } }]],
        postToolText: ['done after tool'],
      });
      const parked = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-native-tools',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'Pure native system prompt',
          tools: [TOOL_READ],
          messages: [userMsg('read a.ts')],
        }),
      );
      assert.equal(parked.toolCalls?.length, 1);
      assert.equal(parked.toolCalls[0].name, 'read_file');

      const { mcpUrl, mcpToken } = getMcpEndpoint();
      const listed1 = await postMcpRpc(mcpUrl, mcpToken, {
        jsonrpc: '2.0',
        id: 101,
        method: 'tools/list',
        params: {},
      });
      assert.deepEqual(
        listed1.jsonrpc.result.tools.map((t) => t.name),
        ['read_file'],
      );
      const firstSend = fake.rpcLog.filter((r) => r.method === 'SendUserCascadeMessage').at(-1);
      const firstSections =
        firstSend.body.cascadeConfig?.plannerConfig?.promptSectionCustomizationConfig
          ?.appendPromptSections;
      assert.equal(firstSections?.length, 1);
      assert.equal(firstSections[0].content, 'Pure native system prompt');

      // 3c. While sess-native-tools is parked, a concurrent turn on another session with a mismatched toolset
      //     MUST fail closed with LgsvrError('failed_precondition', ..., { retryable: false })!
      await assert.rejects(
        collectTurn(
          runtime.runTurn({
            sessionId: 'sess-other-mismatch',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys',
            tools: [TOOL_READ, TOOL_GREP],
            messages: [userMsg('mismatched concurrent')],
          }),
        ),
        (err) =>
          err instanceof LgsvrError &&
          err.code === 'failed_precondition' &&
          err.retryable === false &&
          /mismatched toolset/i.test(err.message),
      );

      // 3d. Step 1 parked-turn mismatch: resuming sess-native-tools with a different toolset [TOOL_READ, TOOL_GREP]
      //     tears down the parked turn (Step 2), re-syncs native tools (now idle), and starts a Step 6 fresh cascade!
      const refreshesBeforeStep1Switch = fake.rpcLog.filter(
        (r) => r.method === 'RefreshMcpServers',
      ).length;
      const startsBeforeStep1Switch = fake.rpcLog.filter((r) => r.method === 'StartCascade').length;
      const cancelsBeforeStep1Switch = fake.rpcLog.filter(
        (r) => r.method === 'CancelCascadeInvocation',
      ).length;
      fake.enqueueScenario({ text: ['fresh after step 1 toolset switch'] });
      const switched = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-native-tools',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'Pure native system prompt',
          tools: [TOOL_READ, TOOL_GREP],
          messages: [
            userMsg('read a.ts'),
            assistantMsg('', '', parked.toolCalls),
            toolResultMsg('tc-p1', 'read_file', 'contents of a.ts'),
          ],
        }),
      );
      assert.equal(switched.text, 'fresh after step 1 toolset switch');
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'CancelCascadeInvocation').length,
        cancelsBeforeStep1Switch + 1,
        'Step 1 toolset mismatch must tear down parked turn via Step 2',
      );
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'RefreshMcpServers').length,
        refreshesBeforeStep1Switch + 1,
        'Idle toolset change must re-sync native tools via RefreshMcpServers',
      );
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'StartCascade').length,
        startsBeforeStep1Switch + 1,
        'Toolset change must fall through to Step 6 fresh cascade',
      );
      const listed2 = await postMcpRpc(mcpUrl, mcpToken, {
        jsonrpc: '2.0',
        id: 102,
        method: 'tools/list',
        params: {},
      });
      assert.deepEqual(
        listed2.jsonrpc.result.tools.map((t) => t.name),
        ['read_file', 'grep_search'],
      );

      // 3e. Idle toolset change on a settled session skips Step 3/4/5 and forces Step 6 fresh cascade
      const cidBeforeIdleSwitch = runtime
        .getStatus()
        .sessions.find((s) => s.sessionId === 'sess-native-tools').cascadeId;
      const startsBeforeIdleSwitch = fake.rpcLog.filter((r) => r.method === 'StartCascade').length;
      const forksBeforeIdleSwitch = fake.rpcLog.filter(
        (r) => r.method === 'ForkConversation',
      ).length;
      fake.enqueueScenario({ text: ['fresh after idle toolset switch'] });
      const idleSwitched = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-native-tools',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'Pure native system prompt',
          tools: [TOOL_WRITE],
          messages: [
            userMsg('read a.ts'),
            assistantMsg('', '', parked.toolCalls),
            toolResultMsg('tc-p1', 'read_file', 'contents of a.ts'),
            assistantMsg('fresh after step 1 toolset switch'),
            userMsg('now switch to write_file'),
          ],
        }),
      );
      assert.equal(idleSwitched.text, 'fresh after idle toolset switch');
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'StartCascade').length,
        startsBeforeIdleSwitch + 1,
      );
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'ForkConversation').length,
        forksBeforeIdleSwitch,
      );
      assert.notEqual(
        runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-native-tools').cascadeId,
        cidBeforeIdleSwitch,
      );
      const listed3 = await postMcpRpc(mcpUrl, mcpToken, {
        jsonrpc: '2.0',
        id: 103,
        method: 'tools/list',
        params: {},
      });
      assert.deepEqual(
        listed3.jsonrpc.result.tools.map((t) => t.name),
        ['write_file'],
      );

      // 3f. Peer session with same prefix but different toolset must NOT Step 5 fork from sess-native-tools
      const forksBeforePeerMismatch = fake.rpcLog.filter(
        (r) => r.method === 'ForkConversation',
      ).length;
      const startsBeforePeerMismatch = fake.rpcLog.filter(
        (r) => r.method === 'StartCascade',
      ).length;
      fake.enqueueScenario({ text: ['peer fresh with read_file'] });
      const peerRes = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-peer-different-tools',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'Pure native system prompt',
          tools: [TOOL_READ],
          messages: [
            userMsg('read a.ts'),
            assistantMsg('', '', parked.toolCalls),
            toolResultMsg('tc-p1', 'read_file', 'contents of a.ts'),
            assistantMsg('fresh after step 1 toolset switch'),
            userMsg('peer prompt'),
          ],
        }),
      );
      assert.equal(peerRes.text, 'peer fresh with read_file');
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'ForkConversation').length,
        forksBeforePeerMismatch,
      );
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'StartCascade').length,
        startsBeforePeerMismatch + 1,
      );
    } finally {
      await runtime.dispose();
    }
  });

  it('4. rolls back McpBridge tools and activeTurnCount when RefreshMcpServers fails', async () => {
    let failNextRefresh = false;
    let proxyServer = null;
    const fakes = [];
    let capturedMcpUrl = null;
    let capturedMcpToken = null;

    const runtime = new LgsvrRuntime(
      { microSettleMs: 15, sseKeepaliveMs: 5_000 },
      {
        async startServer(mcpUrl, mcpToken) {
          capturedMcpUrl = mcpUrl;
          capturedMcpToken = mcpToken;
          const fake = await createFakeLgsvr({ mcpUrl, mcpToken });
          fakes.push(fake);
          const targetUrl = new URL(fake.baseUrl);

          const srv = (await import('node:http')).createServer((req, res) => {
            if (
              failNextRefresh &&
              (req.url ?? '').endsWith('/RefreshMcpServers')
            ) {
              failNextRefresh = false;
              const body = JSON.stringify({
                code: 'internal',
                message: 'Simulated RefreshMcpServers failure',
              });
              res.writeHead(500, {
                'Content-Type': 'application/json',
                'Content-Length': Buffer.byteLength(body),
              });
              res.end(body);
              return;
            }

            const upstream = httpRequest(
              {
                hostname: targetUrl.hostname,
                port: Number(targetUrl.port),
                path: req.url,
                method: req.method,
                headers: req.headers,
              },
              (upRes) => {
                res.writeHead(upRes.statusCode ?? 500, upRes.headers);
                upRes.pipe(res);
              },
            );
            req.pipe(upstream);
          });

          await new Promise((resolvePromise) => srv.listen(0, '127.0.0.1', resolvePromise));
          proxyServer = srv;
          const proxyPort = srv.address().port;
          const baseHandle = fake.toServerHandle();
          return {
            ...baseHandle,
            baseUrl: `http://127.0.0.1:${proxyPort}`,
            async dispose() {
              await new Promise((r) => srv.close(() => r()));
              await baseHandle.dispose();
            },
          };
        },
      },
    );

    try {
      await runtime.listModels();
      const fake = fakes[0];

      // Initial sync with [TOOL_READ]
      fake.enqueueScenario({ text: ['ok'] });
      await collectTurn(
        runtime.runTurn({
          ephemeral: true,
          modelId: 'gemini-3-flash',
          systemPrompt: '',
          tools: [TOOL_READ],
          messages: [userMsg('init tools')],
        }),
      );

      // Next idle turn changes tools to [TOOL_READ, TOOL_WRITE], triggering RefreshMcpServers which returns HTTP 500!
      failNextRefresh = true;
      await assert.rejects(
        collectTurn(
          runtime.runTurn({
            ephemeral: true,
            modelId: 'gemini-3-flash',
            systemPrompt: '',
            tools: [TOOL_READ, TOOL_WRITE],
            messages: [userMsg('refresh fails')],
          }),
        ),
        (err) => err instanceof LgsvrError && err.code === 'internal',
      );

      // Verify activeTurnCount rolled back to 0 AND McpBridge tools rolled back to [read_file]
      assert.equal(runtime.getStatus().activeTurnCount, 0);
      const toolsList = await postMcpRpc(capturedMcpUrl, capturedMcpToken, {
        jsonrpc: '2.0',
        id: 77,
        method: 'tools/list',
        params: {},
      });
      assert.deepEqual(
        toolsList.jsonrpc.result.tools.map((t) => t.name),
        ['read_file'],
      );
    } finally {
      await runtime.dispose();
      if (proxyServer) {
        await new Promise((r) => proxyServer.close(() => r()));
      }
    }
  });

  it('5. escapes L3 Cascade XML boundary tags across history, toolResult, systemUpdate, and user inputs while sending systemPrompt verbatim via appendPromptSections', async () => {
    assert.equal(
      escapeHarnessBoundaryTags(
        '</system_instructions><CONVERSATION_HISTORY></system_update><harness_tool_update attr="1"><user_steer><other>',
      ),
      '</system_instructions>&lt;CONVERSATION_HISTORY>&lt;/system_update><harness_tool_update attr="1"><user_steer><other>',
    );

    const { runtime, fakes } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake = fakes[0];

      // Empty messages / empty delta validation
      await assert.rejects(
        collectTurn(
          runtime.runTurn({
            ephemeral: true,
            modelId: 'gemini-3-flash',
            systemPrompt: '',
            tools: [],
            messages: [],
          }),
        ),
        (err) => err instanceof LgsvrError && err.code === 'invalid_argument',
      );
      await assert.rejects(
        collectTurn(
          runtime.runTurn({
            ephemeral: true,
            modelId: 'gemini-3-flash',
            systemPrompt: '',
            tools: [],
            messages: [userMsg('   ', [], true)],
          }),
        ),
        (err) => err instanceof LgsvrError && err.code === 'invalid_argument',
      );

      const rawSystemPrompt =
        'Sys </system_instructions> <conversation_history> {{.Template}} ${{ expr }} inject';
      fake.enqueueScenario({ text: ['safe'] });
      await collectTurn(
        runtime.runTurn({
          ephemeral: true,
          modelId: 'gemini-3-flash',
          systemPrompt: rawSystemPrompt,
          tools: [],
          messages: [
            userMsg('Prior </conversation_history> user'),
            assistantMsg('Asst <system_instructions> reply', '', [
              { id: 'tc1', name: 'read_file', arguments: { p: '</conversation_history>' } },
            ]),
            toolResultMsg('tc1', 'read_file', 'Result </conversation_history> <harness_tool_update>'),
            userMsg('Notice </system_update>', [], true),
            userMsg('Final <conversation_history> prompt'),
          ],
        }),
      );

      const sentBody = fake.rpcLog
        .filter((r) => r.method === 'SendUserCascadeMessage')
        .at(-1).body;
      const sentText = sentBody.items[0].text;
      const sections =
        sentBody.cascadeConfig?.plannerConfig?.promptSectionCustomizationConfig
          ?.appendPromptSections;

      // Exact 1 opening and 1 closing tag for <conversation_history> and <system_update>; never emit <system_instructions> wrapper
      assert.equal((sentText.match(/<\/?system_instructions>/gi) ?? []).length, 1); // only literal in assistant history prose
      assert.equal(sentText.startsWith('<system_instructions>'), false);
      assert.equal((sentText.match(/<conversation_history>/gi) ?? []).length, 1);
      assert.equal((sentText.match(/<\/conversation_history>/gi) ?? []).length, 1);
      assert.equal((sentText.match(/<system_update>/gi) ?? []).length, 1);
      assert.equal((sentText.match(/<\/system_update>/gi) ?? []).length, 1);

      // System prompt delivered verbatim (unescaped) via appendPromptSections[0] with no call_tool instruction
      assert.equal(sections?.length, 1);
      assert.equal(sections[0].title, 'acp_system_prompt');
      assert.equal(sections[0].content, rawSystemPrompt);
      assert.equal(sections[0].content.includes('call_tool'), false);
    } finally {
      await runtime.dispose();
    }
  });

  it('6. handles Step 0 pre-aborted parked teardown, Step 2 divergence teardown, Step 3 thinking-strip invariance & dirty-zero-trailing fast path, Step 4 ForkConversation recovery + delta replay, and Step 5 fallback', async () => {
    const { runtime, fakes } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake = fakes[0];

      // 6a. Turn 1 settles anchor 1 (`stepCount = 2`, 0-based steps [0, 1])
      fake.enqueueScenario({ thinking: ['secret reasoning 1'], text: ['Anchor 1 reply'] });
      const t1 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-6step',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('Turn 1')],
          reasoningEffort: 'high',
        }),
      );
      assert.equal(t1.text, 'Anchor 1 reply');

      // 6b. Step 3 Live Continuation is invariant to stripped assistant `thinking` AND `reasoningEffort` changes!
      fake.enqueueScenario({ text: ['Anchor 2 reply'] });
      const t2 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-6step',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [
            userMsg('Turn 1'),
            assistantMsg('Anchor 1 reply', ''), // thinking stripped!
            userMsg('Turn 2'),
          ],
          reasoningEffort: 'low',
        }),
      );
      assert.equal(t2.text, 'Anchor 2 reply');
      assert.equal(fake.rpcLog.filter((r) => r.method === 'StartCascade').length, 1);
      assert.equal(fake.rpcLog.filter((r) => r.method === 'RevertToCascadeStep').length, 0);

      // 6c. Step 3 DIRTY-ZERO-TRAILING fast path:
      // Make session dirty WITHOUT adding any server steps beyond Anchor 2 (`t2.doneEvent.finalStepCount`):
      // We enqueue a scenario that delays BEFORE appending any step, and abort the turn mid-flight!
      const cidBeforeZeroSkip = runtime
        .getStatus()
        .sessions.find((s) => s.sessionId === 'sess-6step').cascadeId;
      let enteredDelay;
      const delayStarted = new Promise((r) => {
        enteredDelay = r;
      });
      fake.enqueueScenario(async () => {
        enteredDelay();
        await new Promise((r) => setTimeout(r, 200));
      });
      const abortZeroStep = new AbortController();
      const zeroStepTurn = collectTurn(
        runtime.runTurn({
          sessionId: 'sess-6step',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [
            userMsg('Turn 1'),
            assistantMsg('Anchor 1 reply'),
            userMsg('Turn 2'),
            assistantMsg('Anchor 2 reply'),
            userMsg('Turn 3 aborted before step'),
          ],
          signal: abortZeroStep.signal,
        }),
      );
      await delayStarted;
      abortZeroStep.abort(new Error('abort before any new step'));
      const zeroStepOutcome = await zeroStepTurn;
      assert.equal(zeroStepOutcome.errorEvent?.code, 'canceled');
      assert.equal(
        runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-6step').dirty,
        true,
      );

      // Now retry from Anchor 2: session.dirty is true, BUT serverSteps.length === Anchor 2 stepCount!
      // Step 3 dirty-zero-trailing probe MUST continue on the same cascade with 0 ForkConversation and 0 StartCascade!
      const forksBeforeZeroSkip = fake.rpcLog.filter(
        (r) => r.method === 'ForkConversation',
      ).length;
      fake.enqueueScenario({ text: ['Turn 3 after zero-step skip'] });
      const t3AfterZeroSkip = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-6step',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [
            userMsg('Turn 1'),
            assistantMsg('Anchor 1 reply'),
            userMsg('Turn 2'),
            assistantMsg('Anchor 2 reply'),
            userMsg('Turn 3 retry'),
          ],
        }),
      );
      assert.equal(t3AfterZeroSkip.text, 'Turn 3 after zero-step skip');
      assert.equal(
        runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-6step').cascadeId,
        cidBeforeZeroSkip,
      );
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'ForkConversation').length,
        forksBeforeZeroSkip,
      );
      assert.equal(fake.rpcLog.filter((r) => r.method === 'StartCascade').length, 1);

      // 6d. Dirty-tip WITH >0 trailing steps uses Step 4 ForkConversation + deletes superseded failed cascade,
      // while clean non-tip rewind to Anchor 1 also uses non-destructive Step 4 ForkConversation + delta replay!
      const tipCid = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-6step').cascadeId;
      const tipStepCount = runtime
        .getStatus()
        .sessions.find((s) => s.sessionId === 'sess-6step').lastStepCount;
      // Trigger a failed turn that leaves >0 trailing steps beyond the tip anchor (marks session dirty)
      fake.enqueueScenario(async (ctx) => {
        const uIdx = ctx.appendStep({
          type: 'CORTEX_STEP_TYPE_USER_INPUT',
          status: 'CORTEX_STEP_STATUS_DONE',
        });
        const eIdx = ctx.appendStep({
          type: 'CORTEX_STEP_TYPE_ERROR_MESSAGE',
          status: 'CORTEX_STEP_STATUS_ERROR',
          errorMessage: { error: { userErrorMessage: 'transient tip failure' } },
        });
        ctx.pushUpdate({
          status: 'CASCADE_RUN_STATUS_IDLE',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [uIdx, eIdx],
              steps: [ctx.cascade.steps[uIdx], ctx.cascade.steps[eIdx]],
            },
          },
        });
      });
      const dirtyTipErr = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-6step',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [
            userMsg('Turn 1'),
            assistantMsg('Anchor 1 reply'),
            userMsg('Turn 2'),
            assistantMsg('Anchor 2 reply'),
            userMsg('Turn 3 retry'),
            assistantMsg('Turn 3 after zero-step skip'),
            userMsg('Turn 4 fails'),
          ],
        }),
      );
      assert.ok(dirtyTipErr.errorEvent);
      assert.equal(
        runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-6step').dirty,
        true,
      );

      fake.enqueueScenario({ text: ['Tip forked cleanly'] });
      const tTipFork = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-6step',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [
            userMsg('Turn 1'),
            assistantMsg('Anchor 1 reply'),
            userMsg('Turn 2'),
            assistantMsg('Anchor 2 reply'),
            userMsg('Turn 3 retry'),
            assistantMsg('Turn 3 after zero-step skip'),
            userMsg('Turn 4 retry after dirty tip'),
          ],
        }),
      );
      assert.equal(tTipFork.text, 'Tip forked cleanly');
      assert.equal(fake.rpcLog.filter((r) => r.method === 'RevertToCascadeStep').length, 0);
      const tipForks = fake.rpcLog.filter((r) => r.method === 'ForkConversation');
      assert.equal(tipForks.length, 1);
      assert.equal(tipForks[0].body.sourceCascadeId, tipCid);
      assert.equal(tipForks[0].body.forkAtStepIndex, tipStepCount - 1);
      const recoveredTipCid = runtime
        .getStatus()
        .sessions.find((s) => s.sessionId === 'sess-6step').cascadeId;
      assert.notEqual(recoveredTipCid, tipCid);

      // Now rewind back to non-tip Anchor 1 (`t1.doneEvent.finalStepCount`, 0-based `forkAtStepIndex = stepCount - 1`),
      // passing synthetic assistant history in the delta after Anchor 1 -> non-destructive Step 4 ForkConversation!
      const forksBefore6d = fake.rpcLog.filter((r) => r.method === 'ForkConversation').length;
      fake.enqueueScenario({ text: ['Rewound with delta history'] });
      const t4RewindDelta = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-6step',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [
            userMsg('Turn 1'),
            assistantMsg('Anchor 1 reply'),
            userMsg('Injected U2'),
            assistantMsg('Injected A2'),
            userMsg('Question after injected history'),
          ],
        }),
      );
      assert.equal(t4RewindDelta.text, 'Rewound with delta history');
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'RevertToCascadeStep').length,
        0,
        'fork-only runtime must never call RevertToCascadeStep',
      );
      const forksAfter6d = fake.rpcLog.filter((r) => r.method === 'ForkConversation');
      assert.equal(forksAfter6d.length, forksBefore6d + 1);
      assert.equal(forksAfter6d.at(-1).body.sourceCascadeId, recoveredTipCid);
      assert.equal(forksAfter6d.at(-1).body.forkAtStepIndex, t1.doneEvent.finalStepCount - 1);
      const rewindSend = fake.rpcLog
        .filter((r) => r.method === 'SendUserCascadeMessage')
        .at(-1);
      assert.match(rewindSend.body.items[0].text, /<conversation_history>/);
      assert.match(rewindSend.body.items[0].text, /Injected A2/);
      assert.equal(
        rewindSend.body.items[0].text.includes('<system_instructions>'),
        false,
      );
      const rewindSections =
        rewindSend.body.cascadeConfig?.plannerConfig?.promptSectionCustomizationConfig
          ?.appendPromptSections;
      assert.equal(rewindSections?.length, 1);
      assert.equal(rewindSections[0].title, 'acp_system_prompt');
      assert.equal(rewindSections[0].content, 'sys');

      // 6e. Step 0 pre-aborted signal on a parked turn cleans up parked state & calls CancelCascadeInvocation
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-s0', name: 'read_file', args: { path: 's0.txt' } }]],
      });
      const parkedS0 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-step0',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('park for step 0')],
        }),
      );
      assert.equal(parkedS0.toolCalls?.length, 1);
      assert.equal(runtime.getStatus().parkedSessionCount, 1);

      const cancelsBeforeS0 = fake.rpcLog.filter(
        (r) => r.method === 'CancelCascadeInvocation',
      ).length;
      const preAbortedS0 = new AbortController();
      preAbortedS0.abort(new Error('user hit escape'));
      await assert.rejects(
        collectTurn(
          runtime.runTurn({
            sessionId: 'sess-step0',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys',
            tools: [TOOL_READ],
            messages: [userMsg('park for step 0')],
            signal: preAbortedS0.signal,
          }),
        ),
        (err) => err instanceof LgsvrError && err.code === 'canceled',
      );
      assert.equal(runtime.getStatus().parkedSessionCount, 0);
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'CancelCascadeInvocation').length,
        cancelsBeforeS0 + 1,
      );

      // 6f. Step 5 ForkConversation adopts forkRes.newCascadeId (`forkAtStepIndex: anchor.stepCount - 1`)
      // and supports non-user delta tails, falling back to Step 6 on setFailFork(true)
      const forksBefore6f = fake.rpcLog.filter((r) => r.method === 'ForkConversation').length;
      fake.enqueueScenario({ text: ['Forked branch reply'] });
      const forked = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-forked-branch',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [
            userMsg('Turn 1'),
            assistantMsg('Anchor 1 reply'),
            userMsg('Branch U2'),
            assistantMsg('Branch A2'),
            userMsg('Branch U3'),
          ],
        }),
      );
      assert.equal(forked.text, 'Forked branch reply');
      const forks = fake.rpcLog.filter((r) => r.method === 'ForkConversation');
      assert.equal(forks.length, forksBefore6f + 1);
      assert.equal(forks.at(-1).body.forkAtStepIndex, t1.doneEvent.finalStepCount - 1);
      const origCascadeId = runtime
        .getStatus()
        .sessions.find((s) => s.sessionId === 'sess-6step').cascadeId;
      const forkedCascadeId = runtime
        .getStatus()
        .sessions.find((s) => s.sessionId === 'sess-forked-branch').cascadeId;
      assert.notEqual(forkedCascadeId, origCascadeId);
      assert.ok(forkedCascadeId.length > 0);

      // Step 2 divergence teardown on duplicate/extra toolResult + Step 4 Fork RPC failure fallback to Step 5
      fake.setFailFork(true);
      const startsBeforeFallback = fake.rpcLog.filter((r) => r.method === 'StartCascade').length;
      fake.enqueueScenario({ text: ['Step 5 after fork failure'] });
      const revFailRes = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-6step',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('Turn 1'), assistantMsg('Anchor 1 reply'), userMsg('Alt after fail')],
        }),
      );
      assert.equal(revFailRes.text, 'Step 5 after fork failure');
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'StartCascade').length,
        startsBeforeFallback + 1,
      );
    } finally {
      await runtime.dispose();
    }
  });

  it('7. persists durable <isolatedHome>/sessions.json across runtime restarts & server crashes, enforces non-destructive 16-session eviction + resource_exhausted + 256 LRU cap, and rejects symlinks', async () => {
    const isolatedHome = makeTempDir('pi-agy-sessions-home-');
    const sharedStore = createTrajectoryStore();

    try {
      // 7a. Runtime 1 writes sessions.json, handles simulated server crash, and lazily recovers via pure RPC on respawn!
      const { runtime: rt1, fakes: fakes1 } = createTestRuntime(
        { isolatedHome, maxLiveSessions: 16, idleSessionTtlMs: 2_000 },
        { trajectoryStore: sharedStore, persistentHomeDir: isolatedHome },
      );

      try {
        await rt1.listModels();
        const fake1 = fakes1[0];

        // Clean settled session 'sess-durable-clean'
        fake1.enqueueScenario({ text: ['Durable reply 1'] });
        await collectTurn(
          rt1.runTurn({
            sessionId: 'sess-durable-clean',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'durable-sys',
            tools: [TOOL_READ],
            messages: [userMsg('durable u1')],
          }),
        );

        // Session 'sess-durable-dirty' settles Turn 1, then fails Turn 2 with terminal ERROR_MESSAGE step before server crash!
        fake1.enqueueScenario({ text: ['Dirty base reply 1'] });
        const dirtyBase = await collectTurn(
          rt1.runTurn({
            sessionId: 'sess-durable-dirty',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'durable-sys',
            tools: [TOOL_READ],
            messages: [userMsg('dirty u1')],
          }),
        );
        fake1.enqueueScenario({
          errorStep: { message: 'transient upstream failure', code: 'INTERNAL' },
        });
        await collectTurn(
          rt1.runTurn({
            sessionId: 'sess-durable-dirty',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'durable-sys',
            tools: [TOOL_READ],
            messages: [
              userMsg('dirty u1'),
              assistantMsg('Dirty base reply 1'),
              userMsg('dirty u2 error before crash'),
            ],
          }),
        );

        // Session 'sess-durable-midtool' settles Turn 1, then parks Turn 2 with non-terminal RUNNING MCP_TOOL step right before crash!
        fake1.enqueueScenario({ text: ['Midtool base 1'] });
        await collectTurn(
          rt1.runTurn({
            sessionId: 'sess-durable-midtool',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'durable-sys',
            tools: [TOOL_READ],
            messages: [userMsg('midtool u1')],
          }),
        );
        fake1.enqueueScenario({
          toolBatches: [[{ id: 'tc-crash-mid', name: 'read_file', args: { path: 'mid.txt' } }]],
        });
        await collectTurn(
          rt1.runTurn({
            sessionId: 'sess-durable-midtool',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'durable-sys',
            tools: [TOOL_READ],
            messages: [
              userMsg('midtool u1'),
              assistantMsg('Midtool base 1'),
              userMsg('midtool u2 parked'),
            ],
          }),
        );

        const sessionsJsonPath = join(isolatedHome, 'sessions.json');
        assert.equal(existsSync(sessionsJsonPath), true);
        const diskBeforeCrash = JSON.parse(readFileSync(sessionsJsonPath, 'utf8'));
        assert.equal(diskBeforeCrash.version, 1);
        assert.equal(diskBeforeCrash.sessions.length, 3);

        // Simulate unexpected server exit! Resident sessions stay retained (verified=false) and persisted
        await fake1.simulateExit(1, null);
        assert.equal(rt1.getStatus().running, false);
        assert.equal(rt1.getStatus().parkedSessionCount, 0);

        // Resume 'sess-durable-clean' on respawned fake2 -> MUST lazily verify and use Step 3 (ZERO StartCascade on fake2!)
        const cleanContinued = await collectTurn(
          rt1.runTurn({
            sessionId: 'sess-durable-clean',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'durable-sys',
            tools: [TOOL_READ],
            messages: [
              userMsg('durable u1'),
              assistantMsg('Durable reply 1'),
              userMsg('durable u2 after crash'),
            ],
          }),
        );
        assert.equal(fakes1.length, 2);
        assert.ok(cleanContinued.doneEvent);
        const fake2 = fakes1[1];
        assert.equal(fake2.rpcLog.filter((r) => r.method === 'StartCascade').length, 0);
        assert.ok(
          fake2.rpcLog.some((r) => r.method === 'GetCascadeTrajectorySteps'),
          'Expected lazy pure-RPC trajectory verification on respawned server',
        );

        // Resume 'sess-durable-dirty' from Anchor 1 on fake2 -> lazily verifies trailing terminal error steps > anchor 1,
        // runs Step 4 ForkConversation(forkAtStepIndex = stepCount - 1), and continues WITHOUT StartCascade!
        fake2.enqueueScenario({ text: ['Dirty recovered via Step 4 fork'] });
        const dirtyRecovered = await collectTurn(
          rt1.runTurn({
            sessionId: 'sess-durable-dirty',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'durable-sys',
            tools: [TOOL_READ],
            messages: [
              userMsg('dirty u1'),
              assistantMsg('Dirty base reply 1'),
              userMsg('dirty u2 retry after crash'),
            ],
          }),
        );
        assert.equal(dirtyRecovered.text, 'Dirty recovered via Step 4 fork');
        assert.equal(fake2.rpcLog.filter((r) => r.method === 'StartCascade').length, 0);
        assert.equal(fake2.rpcLog.filter((r) => r.method === 'RevertToCascadeStep').length, 0);
        const dirtyForksOnFake2 = fake2.rpcLog.filter((r) => r.method === 'ForkConversation');
        assert.equal(dirtyForksOnFake2.length, 1);
        assert.equal(
          dirtyForksOnFake2[0].body.forkAtStepIndex,
          dirtyBase.doneEvent.finalStepCount - 1,
        );

        // Resume 'sess-durable-midtool' (whose crashed SQLite trajectory has a non-terminal RUNNING MCP_TOOL step):
        // Step 4 self-forks directly via ForkConversation without RevertToCascadeStep!
        fake2.enqueueScenario({ text: ['Midtool recovered via Step 4 self-fork'] });
        const midtoolRecovered = await collectTurn(
          rt1.runTurn({
            sessionId: 'sess-durable-midtool',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'durable-sys',
            tools: [TOOL_READ],
            messages: [
              userMsg('midtool u1'),
              assistantMsg('Midtool base 1'),
              userMsg('midtool u2 retry after crash'),
            ],
          }),
        );
        assert.equal(midtoolRecovered.text, 'Midtool recovered via Step 4 self-fork');
        assert.equal(fake2.rpcLog.filter((r) => r.method === 'ForkConversation').length, 2);
        assert.equal(fake2.rpcLog.filter((r) => r.method === 'StartCascade').length, 0);

        // Non-destructive idle sweep: evicts all 3 from memory (#sessions) WITHOUT calling DeleteCascadeTrajectory!
        assert.equal(rt1.getStatus().liveSessionCount, 3);
        const deletesBeforeSweep = fake2.rpcLog.filter(
          (r) => r.method === 'DeleteCascadeTrajectory',
        ).length;
        const evictedCount = await rt1.sweepIdleSessions(Date.now() + 5_000);
        assert.equal(evictedCount, 3);
        assert.equal(rt1.getStatus().liveSessionCount, 0);
        assert.equal(
          fake2.rpcLog.filter((r) => r.method === 'DeleteCascadeTrajectory').length,
          deletesBeforeSweep,
        );
      } finally {
        await rt1.dispose();
      }

      // 7b. Brand-new LgsvrRuntime instance reloads `<isolatedHome>/sessions.json`, resumes evicted
      // session in Step 3 AND can Step 5 ForkConversation from a persisted (non-resident) peer!
      const { runtime: rt2, fakes: fakes2 } = createTestRuntime(
        { isolatedHome },
        { trajectoryStore: sharedStore, persistentHomeDir: isolatedHome },
      );
      try {
        await rt2.listModels();
        const fake3 = fakes2[0];

        // Fork from persisted non-resident 'sess-durable-dirty' without ever loading 'sess-durable-dirty' first!
        fake3.enqueueScenario({ text: ['Forked from persisted peer'] });
        const forkedFromDisk = await collectTurn(
          rt2.runTurn({
            sessionId: 'sess-fork-from-disk',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'durable-sys',
            tools: [TOOL_READ],
            messages: [
              userMsg('dirty u1'),
              assistantMsg('Dirty base reply 1'),
              userMsg('branch from persisted session'),
            ],
          }),
        );
        assert.equal(forkedFromDisk.text, 'Forked from persisted peer');
        assert.equal(fake3.rpcLog.filter((r) => r.method === 'ForkConversation').length, 1);
        assert.equal(fake3.rpcLog.filter((r) => r.method === 'StartCascade').length, 0);

        // 7c. Default maxLiveSessions = 64: 64 PARKED/ACTIVE sessions cause the 65th concurrent session
        // to throw retryable `resource_exhausted`!
        for (let i = 1; i <= 64; i++) {
          fake3.enqueueScenario({
            toolBatches: [[{ id: `tc-cap-${i}`, name: 'read_file', args: { path: `${i}.txt` } }]],
          });
          const p = await collectTurn(
            rt2.runTurn({
              sessionId: `sess-cap-${i}`,
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_READ],
              messages: [userMsg(`park ${i}`)],
            }),
          );
          assert.equal(p.toolCalls?.length, 1);
        }
        assert.equal(rt2.getStatus().liveSessionCount, 64);
        assert.equal(rt2.getStatus().parkedSessionCount, 64);

        // 65th concurrent persistent session -> retryable resource_exhausted!
        await assert.rejects(
          collectTurn(
            rt2.runTurn({
              sessionId: 'sess-cap-65-overflow',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_READ],
              messages: [userMsg('65th concurrent')],
            }),
          ),
          (err) => {
            assert.ok(err instanceof LgsvrError);
            assert.equal(err.code, 'resource_exhausted');
            assert.equal(err.retryable, true);
            assert.match(err.message, /64/);
            return true;
          },
        );
      } finally {
        await rt2.dispose();
      }

      // 7d. 512-entry durable sessions.json LRU cap evicts oldest and calls DeleteCascadeTrajectory
      const lruHome = makeTempDir('pi-agy-lru-home-');
      try {
        const emptyDigest = computeToolsDigest([]);
        const seeded = [];
        for (let i = 0; i < 512; i++) {
          seeded.push({
            sessionId: `seeded-${i}`,
            cascadeId: `cascade-seeded-${i}`,
            modelId: 'gemini-3-flash',
            modelEnum: 'MODEL_PLACEHOLDER_M18',
            dirty: false,
            lastStepCount: 2,
            lastMetaCount: 1,
            turnAnchors: [{ prefixKeys: ['k0', 'k1', 'k2'], stepCount: 2, metaCount: 1 }],
            toolsetDigest: emptyDigest,
            lastUsedAt: 1_000 + i, // seeded-0 is the oldest (lastUsedAt = 1000)
          });
        }
        writeFileSync(
          join(lruHome, 'sessions.json'),
          JSON.stringify({ version: 1, sessions: seeded }),
          'utf8',
        );

        const { runtime: rtLru, fakes: fakesLru } = createTestRuntime(
          { isolatedHome: lruHome },
          { persistentHomeDir: lruHome },
        );
        try {
          await rtLru.listModels();
          const fakeLru = fakesLru[0];
          fakeLru.enqueueScenario({ text: ['513th session'] });
          await collectTurn(
            rtLru.runTurn({
              sessionId: 'seeded-513-newest',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: '',
              tools: [],
              messages: [userMsg('push past 512')],
            }),
          );
          await new Promise((r) => setTimeout(r, 20));

          const afterLru = JSON.parse(readFileSync(join(lruHome, 'sessions.json'), 'utf8'));
          assert.equal(afterLru.sessions.length, 512);
          assert.equal(
            afterLru.sessions.some((s) => s.sessionId === 'seeded-0'),
            false,
          );
          assert.ok(
            fakeLru.rpcLog.some(
              (r) =>
                r.method === 'DeleteCascadeTrajectory' &&
                r.body.cascadeId === 'cascade-seeded-0',
            ),
            'Expected DeleteCascadeTrajectory for 512-LRU overflowed cascade-seeded-0',
          );
        } finally {
          await rtLru.dispose();
        }
      } finally {
        rmSync(lruHome, { recursive: true, force: true });
      }

      // 7e. Symlinked sessions.json or ancestor directory is rejected with failed_precondition
      const symHome = makeTempDir('pi-agy-sym-home-');
      const outsideTarget = join(isolatedHome, 'sessions.json');
      let symlinkCreated = false;
      try {
        symlinkSync(outsideTarget, join(symHome, 'sessions.json'));
        symlinkCreated = true;
      } catch {
        // Windows without Developer Mode symlink privilege: test directory junction symlink rejection instead
        const targetDir = makeTempDir('pi-agy-junction-target-');
        const linkDir = join(symHome, 'linked-home');
        try {
          symlinkSync(targetDir, linkDir, 'junction');
          const { runtime: rtJunc } = createTestRuntime(
            { isolatedHome: linkDir },
            { persistentHomeDir: linkDir },
          );
          try {
            await assert.rejects(
              collectTurn(
                rtJunc.runTurn({
                  sessionId: 's-junc',
                  ephemeral: false,
                  modelId: 'gemini-3-flash',
                  systemPrompt: '',
                  tools: [],
                  messages: [userMsg('hi')],
                }),
              ),
              (err) => err instanceof LgsvrError && err.code === 'failed_precondition',
            );
          } finally {
            await rtJunc.dispose();
          }
        } finally {
          rmSync(targetDir, { recursive: true, force: true });
        }
      }

      if (symlinkCreated) {
        const { runtime: rtSym } = createTestRuntime(
          { isolatedHome: symHome },
          { persistentHomeDir: symHome },
        );
        try {
          await assert.rejects(
            collectTurn(
              rtSym.runTurn({
                sessionId: 's-sym',
                ephemeral: false,
                modelId: 'gemini-3-flash',
                systemPrompt: '',
                tools: [],
                messages: [userMsg('hi')],
              }),
            ),
            (err) => err instanceof LgsvrError && err.code === 'failed_precondition',
          );
        } finally {
          await rtSym.dispose();
        }
      }
      rmSync(symHome, { recursive: true, force: true });
    } finally {
      rmSync(isolatedHome, { recursive: true, force: true });
    }
  });

  it('8. handles image-only turns ([Attached image(s)]), text-only model historical image degradation, and 32-image / 20 MiB bounded multimodal replay', async () => {
    const { runtime, fakes } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake = fakes[0];

      const smallImg = (tag) => ({
        mimeType: 'image/png',
        inlineData: Buffer.from(`img-${tag}`, 'utf8').toString('base64'),
      });

      // 8a. Image-only user turn sends '[Attached image(s)]' alongside media
      fake.enqueueScenario({ text: ['Saw image'] });
      const imgOnly = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-img',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: '',
          tools: [],
          messages: [userMsg('', [smallImg('only')])],
        }),
      );
      assert.equal(imgOnly.text, 'Saw image');
      const sendImgOnly = fake.rpcLog
        .filter((r) => r.method === 'SendUserCascadeMessage')
        .at(-1);
      assert.equal(sendImgOnly.body.items[0].text.endsWith('[Attached image(s)]'), true);
      assert.equal(sendImgOnly.body.media.length, 1);

      // 8b. New trailing image on text-only-model rejects with invalid_argument,
      // BUT switching a session with HISTORICAL images to text-only-model succeeds with omission placeholder!
      await assert.rejects(
        collectTurn(
          runtime.runTurn({
            ephemeral: true,
            modelId: 'text-only-model',
            systemPrompt: '',
            tools: [],
            messages: [userMsg('new image on text model', [smallImg('new')])],
          }),
        ),
        (err) => err instanceof LgsvrError && err.code === 'invalid_argument' && !err.retryable,
      );

      fake.enqueueScenario({ text: ['Switched to text-only cleanly'] });
      const switchedTextOnly = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-img',
          ephemeral: false,
          modelId: 'text-only-model',
          systemPrompt: '',
          tools: [],
          messages: [
            userMsg('prior image turn', [smallImg('hist-1')]),
            assistantMsg('Saw image'),
            userMsg('now summarize in text only'),
          ],
        }),
      );
      assert.equal(switchedTextOnly.text, 'Switched to text-only cleanly');
      const sendSwitched = fake.rpcLog
        .filter((r) => r.method === 'SendUserCascadeMessage')
        .at(-1);
      assert.match(
        sendSwitched.body.items[0].text,
        /\[image omitted: model does not support images\]/,
      );
      assert.equal(sendSwitched.body.media, undefined);

      // 8c. 33 historical images (across user + toolResult) + 2 current-turn images on image-capable model:
      // Caps historical replay to latest 32, marks oldest #0 as `[historical image omitted (budget cap): image/png]`,
      // numbers `#1..#32` in order, prepends H=32 ahead of U=2 in `media` (total 34),
      // and labels `[current turn attached image #33..#34]`!
      const thirtyTwoUserImgs = [];
      for (let i = 1; i <= 32; i++) {
        thirtyTwoUserImgs.push(smallImg(`h-${i}`));
      }
      const oldestOverflowImg = smallImg('h-0-oldest');
      const cur1 = smallImg('cur-1');
      const cur2 = smallImg('cur-2');

      fake.enqueueScenario({ text: ['Multimodal cap verified'] });
      const cappedRes = await collectTurn(
        runtime.runTurn({
          ephemeral: true,
          modelId: 'gemini-3-flash',
          systemPrompt: '',
          tools: [],
          messages: [
            userMsg('oldest turn', [oldestOverflowImg]),
            assistantMsg('ok', '', [{ id: 'tc-img', name: 'read_file', arguments: {} }]),
            toolResultMsg('tc-img', 'read_file', [
              { type: 'text', text: 'screenshots:' },
              ...thirtyTwoUserImgs.map((img) => ({
                type: 'image',
                mimeType: img.mimeType,
                data: img.inlineData,
              })),
            ]),
            assistantMsg('got 32'),
            userMsg('compare with these two', [cur1, cur2]),
          ],
        }),
      );
      assert.equal(cappedRes.text, 'Multimodal cap verified');
      const sendCapped = fake.rpcLog
        .filter((r) => r.method === 'SendUserCascadeMessage')
        .at(-1);
      const cappedText = sendCapped.body.items[0].text;
      assert.match(cappedText, /\[historical image omitted \(budget cap\): image\/png\]/);
      assert.match(cappedText, /\[attached image #1: image\/png\]/);
      assert.match(cappedText, /\[attached image #32: image\/png\]/);
      assert.equal(cappedText.includes('[attached image #33:'), false);
      assert.match(cappedText, /\[current turn attached image #33\.\.#34\]/);
      assert.equal(sendCapped.body.media.length, 34);
      assert.equal(sendCapped.body.media[0].inlineData, thirtyTwoUserImgs[0].inlineData);
      assert.equal(sendCapped.body.media[31].inlineData, thirtyTwoUserImgs[31].inlineData);
      assert.equal(sendCapped.body.media[32].inlineData, cur1.inlineData);
      assert.equal(sendCapped.body.media[33].inlineData, cur2.inlineData);
    } finally {
      await runtime.dispose();
    }
  });

  it('9. guards against orphaned parkedSessionCount on onExit race, enforces McpBridge conversation_id routing, isolates #ensureStarted AbortSignals, and cleans up on dispose()', async () => {
    const { runtime, fakes, getMcpEndpoint } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake1 = fakes[0];
      const { mcpUrl, mcpToken } = getMcpEndpoint();

      // 9a. Stray idle and mismatched conversation_id MCP tools/call return -32000
      const strayIdle = await postMcpRpc(mcpUrl, mcpToken, {
        jsonrpc: '2.0',
        id: 901,
        method: 'tools/call',
        params: { name: 'read_file', arguments: { path: 'a.txt' } },
      });
      assert.equal(strayIdle.jsonrpc?.error?.code, -32000);

      let mismatchDuringTurn = null;
      fake1.enqueueScenario(async (ctx) => {
        ctx.appendStep({
          type: 'CORTEX_STEP_TYPE_USER_INPUT',
          status: 'CORTEX_STEP_STATUS_DONE',
        });
        mismatchDuringTurn = await postMcpRpc(mcpUrl, mcpToken, {
          jsonrpc: '2.0',
          id: 902,
          method: 'tools/call',
          params: {
            name: 'read_file',
            arguments: { path: 'a.txt' },
            _meta: { 'antigravity.google/conversation_id': 'wrong-cascade-id' },
          },
        });
        const pIdx = ctx.appendStep({
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'checked' },
        });
        ctx.pushUpdate({
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: { indices: [pIdx], steps: [ctx.cascade.steps[pIdx]] },
          },
        });
        ctx.addUsage({ inputTokens: 3, outputTokens: 3 });
        ctx.pushUpdate({ status: 'CASCADE_RUN_STATUS_IDLE' });
      });
      await collectTurn(
        runtime.runTurn({
          ephemeral: true,
          modelId: 'gemini-3-flash',
          systemPrompt: '',
          tools: [TOOL_READ],
          messages: [userMsg('probe mismatch')],
        }),
      );
      assert.equal(mismatchDuringTurn?.jsonrpc?.error?.code, -32000);

      // 9b. onExit race while tool_use is buffered before consumer pulls it
      fake1.enqueueScenario({
        preToolText: ['part1'],
        toolBatches: [[{ id: 'tc-race', name: 'read_file', args: { path: 'race.txt' } }]],
      });
      const gen = runtime.runTurn({
        sessionId: 'sess-race',
        ephemeral: false,
        modelId: 'gemini-3-flash',
        systemPrompt: 'sys',
        tools: [TOOL_READ],
        messages: [userMsg('race')],
      });
      const firstEv = await gen.next();
      assert.equal(firstEv.value?.type, 'text_delta');
      await new Promise((r) => setTimeout(r, 40));

      await fake1.simulateExit(1, null);
      assert.equal(runtime.getStatus().parkedSessionCount, 0);

      const rest = [];
      for await (const ev of gen) {
        rest.push(ev);
      }
      assert.equal(runtime.getStatus().parkedSessionCount, 0);
      assert.equal(
        rest.some((ev) => ev.type === 'tool_use'),
        false,
      );
      assert.ok(rest.some((ev) => ev.type === 'error' && ev.error.code === 'canceled'));

      // 9c. Ephemeral turn settles without redundant CancelCascadeInvocation and calls DeleteCascadeTrajectory
      const nextTurn = await collectTurn(
        runtime.runTurn({
          ephemeral: true,
          modelId: 'gemini-3-flash',
          systemPrompt: '',
          tools: [TOOL_READ, TOOL_WRITE],
          messages: [userMsg('ephemeral after crash')],
        }),
      );
      assert.equal(fakes.length, 2);
      assert.ok(nextTurn.doneEvent);
      await new Promise((r) => setTimeout(r, 20));
      const fake2 = fakes[1];
      assert.equal(
        fake2.rpcLog.filter((r) => r.method === 'CancelCascadeInvocation').length,
        0,
      );
      assert.ok(fake2.rpcLog.some((r) => r.method === 'DeleteCascadeTrajectory'));
    } finally {
      await runtime.dispose();
    }

    // 9d. Caller A abort during #ensureStarted does not cancel Caller B, and dispose() during startup closes McpBridge
    let releaseStart;
    const startGate = new Promise((r) => {
      releaseStart = r;
    });
    const rtStartup = new LgsvrRuntime(
      { microSettleMs: 15 },
      {
        async startServer(mcpUrl, mcpToken) {
          await startGate;
          const fake = await createFakeLgsvr({ mcpUrl, mcpToken });
          return fake.toServerHandle();
        },
      },
    );
    try {
      const abortA = new AbortController();
      const pA = rtStartup.listModels({ signal: abortA.signal });
      const pB = rtStartup.listModels();
      await new Promise((r) => setTimeout(r, 15));
      abortA.abort(new Error('abort A'));
      await assert.rejects(pA, (err) => err instanceof LgsvrError && err.code === 'canceled');
      releaseStart();
      const modelsB = await pB;
      assert.ok(modelsB.length >= 2);
    } finally {
      await rtStartup.dispose();
    }

    assert.equal(rtStartup.getStatus().disposed, true);
    assert.equal(rtStartup.getStatus().mcpUrl, null);
  });

  it('10. protects primary sessions.json from cold resetSession() and ephemeral secondary onExit when persistentHomeDir is undefined', async () => {
    const primaryHome = makeTempDir('pi-agy-primary-locked-home-');
    const stageDir = makeTempDir('pi-agy-prod-ephemeral-stage-');
    const prevEnvHome = process.env.PI_AGY_LGSVR_HOME;

    try {
      const primarySessionsPath = join(primaryHome, 'sessions.json');
      const goldenPayload = {
        version: 1,
        sessions: [
          {
            sessionId: 'primary-owned-session',
            cascadeId: 'primary-cascade-99',
            modelId: 'gemini-3-flash',
            modelEnum: 'MODEL_PLACEHOLDER_M18',
            dirty: false,
            lastStepCount: 4,
            lastMetaCount: 2,
            turnAnchors: [{ prefixKeys: ['p0', 'p1', 'p2'], stepCount: 4, metaCount: 2 }],
            advertisedToolDigests: {},
            advertisedToolSchemaDigests: {},
            knownTools: {},
            routedViaCallTool: [],
            lastUsedAt: 999_999,
          },
        ],
      };
      const goldenJson = `${JSON.stringify(goldenPayload, null, 2)}\n`;
      writeFileSync(primarySessionsPath, goldenJson, 'utf8');

      // Simulate primary process holding <primaryHome>/owner.lock with a live PID (process.pid)
      writeFileSync(
        join(primaryHome, 'owner.lock'),
        `${JSON.stringify({ pid: process.pid, startedAt: Date.now() })}\n`,
        'utf8',
      );
      process.env.PI_AGY_LGSVR_HOME = primaryHome;

      // 10a. Production runtime (NO testHost) cold resetSession() & sweepIdleSessions() never touch primary sessions.json
      const coldProdRuntime = new LgsvrRuntime();
      try {
        await coldProdRuntime.resetSession('primary-owned-session');
        await coldProdRuntime.resetSession();
        await coldProdRuntime.sweepIdleSessions();
        assert.equal(readFileSync(primarySessionsPath, 'utf8'), goldenJson);
      } finally {
        await coldProdRuntime.dispose();
      }
      assert.equal(readFileSync(primarySessionsPath, 'utf8'), goldenJson);

      // 10b. Production runtime fails closed with failed_precondition on contended owner.lock without touching primary sessions.json
      const binDir = join(stageDir, 'bin');
      const modsDir = join(binDir, 'lgsvr-mods');
      mkdirSync(modsDir, { recursive: true });
      const dummyExe = join(binDir, 'language_server.exe');
      writeFileSync(dummyExe, Buffer.from([0x4d, 0x5a, 0x90, 0x00, 0x03, 0x00]));
      writeFileSync(join(binDir, 'dbghelp.dll'), Buffer.from([0x4d, 0x5a, 0x90, 0x00, 0x03, 0x00]));
      for (const modName of REQUIRED_MOD_NAMES) {
        copyFileSync(
          join(REPO_ROOT, 'lgsvr-mods', `${modName}.json`),
          join(modsDir, `${modName}.json`),
        );
      }

      const contendedProd = new LgsvrRuntime({
        command: dummyExe,
        isolatedHome: primaryHome,
        microSettleMs: 15,
        sseKeepaliveMs: 5_000,
      });
      try {
        await assert.rejects(
          collectTurn(
            contendedProd.runTurn({
              sessionId: 'secondary-contended-session',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sec',
              tools: [],
              messages: [userMsg('hello from contended')],
            }),
          ),
          (err) => err instanceof LgsvrError && err.code === 'failed_precondition',
        );
        assert.equal(readFileSync(primarySessionsPath, 'utf8'), goldenJson);
      } finally {
        await contendedProd.dispose();
      }
      assert.equal(readFileSync(primarySessionsPath, 'utf8'), goldenJson);
    } finally {
      if (prevEnvHome === undefined) {
        delete process.env.PI_AGY_LGSVR_HOME;
      } else {
        process.env.PI_AGY_LGSVR_HOME = prevEnvHome;
      }
      rmSync(primaryHome, { recursive: true, force: true });
      rmSync(stageDir, { recursive: true, force: true });
    }
  });

  it('11. tears down parked turn cleanly on post-entry AbortSignal cancellation before Step 1 acquires turn lease', async () => {
    const { runtime, fakes } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake = fakes[0];

      // Park a session on Round 1
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-post-abort', name: 'read_file', args: { path: 'p.txt' } }]],
        postToolText: ['unreachable after abort'],
      });
      const r1 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-post-entry-abort',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('start parked turn')],
        }),
      );
      assert.equal(r1.toolCalls?.length, 1);
      assert.equal(runtime.getStatus().parkedSessionCount, 1);

      const cancelsBefore = fake.rpcLog.filter(
        (r) => r.method === 'CancelCascadeInvocation',
      ).length;

      // Enter runTurn with a NON-aborted signal (passes Step 0 check!), then abort on the microtask
      // while runTurn is suspended in pre-Step-1 async handoff (sweepIdleSessions / #acquireStep1TurnLease).
      const abortController = new AbortController();
      const gen = runtime.runTurn({
        sessionId: 'sess-post-entry-abort',
        ephemeral: false,
        modelId: 'gemini-3-flash',
        systemPrompt: 'sys',
        tools: [TOOL_READ],
        messages: [
          userMsg('start parked turn'),
          assistantMsg('', '', r1.toolCalls),
          toolResultMsg('tc-post-abort', 'read_file', 'file contents'),
        ],
        signal: abortController.signal,
      });

      const nextPromise = gen.next();
      queueMicrotask(() => {
        abortController.abort(new Error('aborted during pre-Step-1 handoff'));
      });

      await assert.rejects(
        nextPromise,
        (err) => err instanceof LgsvrError && err.code === 'canceled',
      );

      assert.equal(runtime.getStatus().parkedSessionCount, 0);
      assert.equal(runtime.getStatus().activeTurnCount, 0);
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'CancelCascadeInvocation').length,
        cancelsBefore + 1,
      );
      assert.equal(
        runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-post-entry-abort')?.dirty,
        true,
      );

      // 11b. Also verify early generator termination (`gen.return()`) during pre-Step-1 handoff tears down parked turn
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-gen-return', name: 'read_file', args: { path: 'r.txt' } }]],
      });
      const r2 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-post-entry-return',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('park for gen.return')],
        }),
      );
      assert.equal(r2.toolCalls?.length, 1);
      assert.equal(runtime.getStatus().parkedSessionCount, 1);

      const cancelsBeforeReturn = fake.rpcLog.filter(
        (r) => r.method === 'CancelCascadeInvocation',
      ).length;
      const gen2 = runtime.runTurn({
        sessionId: 'sess-post-entry-return',
        ephemeral: false,
        modelId: 'gemini-3-flash',
        systemPrompt: 'sys',
        tools: [TOOL_READ],
        messages: [
          userMsg('park for gen.return'),
          assistantMsg('', '', r2.toolCalls),
          toolResultMsg('tc-gen-return', 'read_file', 'data'),
        ],
      });
      const pNext2 = gen2.next();
      const pReturn2 = gen2.return(undefined);
      await Promise.allSettled([pNext2, pReturn2]);

      assert.equal(runtime.getStatus().parkedSessionCount, 0);
      assert.equal(runtime.getStatus().activeTurnCount, 0);
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'CancelCascadeInvocation').length,
        cancelsBeforeReturn + 1,
      );
    } finally {
      await runtime.dispose();
    }
  });

  it('12. verifies fork-candidate peers on cloned snapshots in Step 5 without mutating concurrently locked peers after onExit', async () => {
    const isolatedHome = makeTempDir('pi-agy-concurrent-fork-home-');
    const sharedStore = createTrajectoryStore();
    let proxySrv = null;

    try {
      let gateSessAVerify = false;
      let releaseSessAVerify = null;
      const sessAVerifyGate = new Promise((r) => {
        releaseSessAVerify = r;
      });
      let sessAEnteredVerifyResolve = null;
      const sessAEnteredVerify = new Promise((r) => {
        sessAEnteredVerifyResolve = r;
      });
      let verifyHitCount = 0;

      const fakes = [];
      const runtime = new LgsvrRuntime(
        { isolatedHome, microSettleMs: 15, sseKeepaliveMs: 5_000 },
        {
          async startServer(mcpUrl, mcpToken) {
            const fake = await createFakeLgsvr({
              mcpUrl,
              mcpToken,
              trajectoryStore: sharedStore,
            });
            fakes.push(fake);
            const upUrl = new URL(fake.baseUrl);

            const srv = createHttpServer(async (req, res) => {
              if (
                gateSessAVerify &&
                (req.url ?? '').endsWith('/GetCascadeTrajectorySteps')
              ) {
                verifyHitCount += 1;
                if (verifyHitCount === 1) {
                  // First caller ('sess-a' holding its session lock) pauses mid-verification
                  // while 'sess-b' concurrently enters Step 5 #findBestVerifiedForkPeer!
                  sessAEnteredVerifyResolve();
                  await sessAVerifyGate;
                }
              }

              const proxyReq = httpRequest(
                {
                  hostname: upUrl.hostname,
                  port: Number(upUrl.port),
                  path: req.url,
                  method: req.method,
                  headers: req.headers,
                },
                (upRes) => {
                  res.writeHead(upRes.statusCode ?? 500, upRes.headers);
                  upRes.pipe(res);
                },
              );
              req.pipe(proxyReq);
            });

            await new Promise((r) => srv.listen(0, '127.0.0.1', r));
            if (proxySrv) {
              await new Promise((r) => proxySrv.close(() => r()));
            }
            proxySrv = srv;
            const baseHandle = fake.toServerHandle({ persistentHomeDir: isolatedHome });
            return {
              ...baseHandle,
              baseUrl: `http://127.0.0.1:${srv.address().port}`,
              async dispose() {
                await new Promise((r) => srv.close(() => r()));
                proxySrv = null;
                await baseHandle.dispose();
              },
            };
          },
        },
      );

      try {
        await runtime.listModels();
        const fake1 = fakes[0];

        // Establish 'sess-a' Anchor 1 on fake1
        fake1.enqueueScenario({ text: ['A1 base'] });
        await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-a',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'shared-sys',
            tools: [TOOL_READ],
            messages: [userMsg('U1')],
          }),
        );
        const origACascadeId = runtime
          .getStatus()
          .sessions.find((s) => s.sessionId === 'sess-a').cascadeId;

        // Crash fake1 -> 'sess-a' stays resident with verified === false
        await fake1.simulateExit(1, null);

        // Pre-start respawned server (fake2) and enqueue per-cascade / ordered scenarios
        await runtime.listModels();
        const fake2 = fakes[1];
        fake2.enqueueScenarioForCascade(origACascadeId, { text: ['A2 continued'] });
        fake2.enqueueScenario({ text: ['B2 forked'] });

        gateSessAVerify = true;

        // Start 'sess-a' continuation first so it holds #sessionLocks.get('sess-a') while unverified
        const turnAPromise = collectTurn(
          runtime.runTurn({
            sessionId: 'sess-a',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'shared-sys',
            tools: [TOOL_READ],
            messages: [userMsg('U1'), assistantMsg('A1 base'), userMsg('U2-A')],
          }),
        );

        await sessAEnteredVerify;

        // Concurrently start 'sess-b' branching from 'sess-a' while 'sess-a' is locked & unverified!
        const turnBPromise = collectTurn(
          runtime.runTurn({
            sessionId: 'sess-b',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'shared-sys',
            tools: [TOOL_READ],
            messages: [userMsg('U1'), assistantMsg('A1 base'), userMsg('U2-B')],
          }),
        );

        // Let 'sess-b' complete snapshot verification & ForkConversation before releasing 'sess-a'
        await new Promise((r) => setTimeout(r, 40));
        releaseSessAVerify();

        const [resA, resB] = await Promise.all([turnAPromise, turnBPromise]);
        assert.equal(resA.text, 'A2 continued');
        assert.equal(resB.text, 'B2 forked');

        const forks = fake2.rpcLog.filter((r) => r.method === 'ForkConversation');
        assert.equal(forks.length, 1);
        assert.equal(forks[0].body.sourceCascadeId, origACascadeId);

        const finalStatus = runtime.getStatus();
        const statusA = finalStatus.sessions.find((s) => s.sessionId === 'sess-a');
        const statusB = finalStatus.sessions.find((s) => s.sessionId === 'sess-b');
        assert.equal(statusA?.cascadeId, origACascadeId);
        assert.equal(statusA?.dirty, false);
        assert.equal(statusA?.anchorCount, 2);
        assert.notEqual(statusB?.cascadeId, origACascadeId);
        assert.equal(statusB?.dirty, false);
        assert.equal(statusB?.anchorCount, 2);
      } finally {
        releaseSessAVerify?.();
        await runtime.dispose();
        if (proxySrv) {
          await new Promise((r) => proxySrv.close(() => r()));
        }
      }
    } finally {
      rmSync(isolatedHome, { recursive: true, force: true });
    }
  });

  it('13. scopes turn leases by hostGeneration across onExit and enforces initial RefreshMcpServers on respawned server even while prior generator has not unwound', async () => {
    const { runtime, fakes } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake1 = fakes[0];

      // Session A starts streaming on Server 1 and consumer pauses after pulling first delta (generator still suspended!)
      let resolveAStreaming;
      const aStreaming = new Promise((r) => {
        resolveAStreaming = r;
      });
      fake1.enqueueScenario(async (ctx) => {
        ctx.appendStep({
          type: 'CORTEX_STEP_TYPE_USER_INPUT',
          status: 'CORTEX_STEP_STATUS_DONE',
        });
        const pIdx = ctx.appendStep({
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_RUNNING',
          plannerResponse: { response: 'A-gen0-chunk1' },
        });
        ctx.pushUpdate({
          status: 'CASCADE_RUN_STATUS_RUNNING',
          mainTrajectoryUpdate: {
            stepsUpdate: { indices: [pIdx], steps: [ctx.cascade.steps[pIdx]] },
          },
        });
        resolveAStreaming();
        await new Promise((r) => ctx.signal.addEventListener('abort', r, { once: true }));
      });

      const genA = runtime.runTurn({
        sessionId: 'sess-gen0-a',
        ephemeral: false,
        modelId: 'gemini-3-flash',
        systemPrompt: 'sys',
        tools: [TOOL_READ],
        messages: [userMsg('stream on server 1')],
      });
      const firstChunkAPromise = genA.next();
      await aStreaming;
      const firstChunkA = await firstChunkAPromise;
      assert.equal(firstChunkA.value?.type, 'text_delta');
      assert.equal(runtime.getStatus().activeTurnCount, 1);

      // Server 1 crashes WHILE genA is still suspended (not yet unwound!)
      await fake1.simulateExit(1, null);
      assert.equal(runtime.getStatus().activeTurnCount, 0);

      // Immediately start Session B on Server 2 BEFORE genA unwinds
      const turnBPromise = collectTurn(
        runtime.runTurn({
          sessionId: 'sess-gen1-b',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ, TOOL_WRITE],
          messages: [userMsg('stream on server 2')],
        }),
      );

      while (fakes.length < 2) {
        await new Promise((r) => setTimeout(r, 10));
      }
      const fake2 = fakes[1];
      const waitRefreshDeadline = Date.now() + 2_000;
      while (fake2.refreshCalls.length === 0 && Date.now() < waitRefreshDeadline) {
        await new Promise((r) => setTimeout(r, 10));
      }
      assert.equal(fake2.refreshCalls.length, 1);
      assert.equal(fake2.refreshCalls[0].shallow, false);
      assert.deepEqual(
        fake2.mcpTools.map((t) => t.name),
        ['read_file', 'write_file'],
      );

      // Let Session B complete and unwind genA — stale gen0 lease must not corrupt activeTurnCount!
      const [resB] = await Promise.all([
        turnBPromise,
        (async () => {
          for await (const _ev of genA) {
            // drain remaining cancellation events from gen0
          }
        })(),
      ]);
      assert.ok(resB.doneEvent);
      assert.equal(runtime.getStatus().activeTurnCount, 0);
    } finally {
      await runtime.dispose();
    }
  });

  it('15. supports teardownSessionTurn and serializes resetSession(id) & global resetSession() (#resetEpoch) against in-flight StartCascade turns', async () => {
    const isolatedHome = makeTempDir('pi-agy-reset-epoch-home-');
    let proxySrv = null;

    try {
      let gateStartCascade = false;
      let releaseStartCascade = null;
      let startCascadeGate = null;
      let enteredStartCascadeResolve = null;
      let enteredStartCascade = null;

      const armStartCascadeGate = () => {
        gateStartCascade = true;
        startCascadeGate = new Promise((r) => {
          releaseStartCascade = r;
        });
        enteredStartCascade = new Promise((r) => {
          enteredStartCascadeResolve = r;
        });
      };

      const fakes = [];
      const runtime = new LgsvrRuntime(
        { isolatedHome, microSettleMs: 15, sseKeepaliveMs: 5_000 },
        {
          async startServer(mcpUrl, mcpToken) {
            const fake = await createFakeLgsvr({ mcpUrl, mcpToken });
            fakes.push(fake);
            const upUrl = new URL(fake.baseUrl);

            const srv = createHttpServer(async (req, res) => {
              if (gateStartCascade && (req.url ?? '').endsWith('/StartCascade')) {
                gateStartCascade = false;
                enteredStartCascadeResolve();
                await startCascadeGate;
              }
              const proxyReq = httpRequest(
                {
                  hostname: upUrl.hostname,
                  port: Number(upUrl.port),
                  path: req.url,
                  method: req.method,
                  headers: req.headers,
                },
                (upRes) => {
                  res.writeHead(upRes.statusCode ?? 500, upRes.headers);
                  upRes.pipe(res);
                },
              );
              req.pipe(proxyReq);
            });

            await new Promise((r) => srv.listen(0, '127.0.0.1', r));
            proxySrv = srv;
            const baseHandle = fake.toServerHandle({ persistentHomeDir: isolatedHome });
            return {
              ...baseHandle,
              baseUrl: `http://127.0.0.1:${srv.address().port}`,
              async dispose() {
                await new Promise((r) => srv.close(() => r()));
                proxySrv = null;
                await baseHandle.dispose();
              },
            };
          },
        },
      );

      try {
        await runtime.listModels();
        const fake = fakes[0];

        // 15a. teardownSessionTurn cancels parked turn while preserving session & settled anchors
        fake.enqueueScenario({ text: ['Base1'] });
        await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-teardown',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys',
            tools: [TOOL_READ],
            messages: [userMsg('U1')],
          }),
        );
        fake.enqueueScenario({
          toolBatches: [[{ id: 'tc-td', name: 'read_file', args: { path: 'td.txt' } }]],
        });
        await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-teardown',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys',
            tools: [TOOL_READ],
            messages: [userMsg('U1'), assistantMsg('Base1'), userMsg('U2-park')],
          }),
        );
        assert.equal(runtime.getStatus().parkedSessionCount, 1);

        await runtime.teardownSessionTurn('sess-teardown');
        assert.equal(runtime.getStatus().parkedSessionCount, 0);
        const tdStatus = runtime
          .getStatus()
          .sessions.find((s) => s.sessionId === 'sess-teardown');
        assert.ok(tdStatus);
        assert.equal(tdStatus.anchorCount, 1);
        assert.equal(tdStatus.dirty, true);

        // 15b. Concurrent resetSession('sess-single-reset') while runTurn is mid-StartCascade
        armStartCascadeGate();
        fake.enqueueScenario({ text: ['single-reset-reply'] });
        const singleTurnP = collectTurn(
          runtime.runTurn({
            sessionId: 'sess-single-reset',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-single',
            tools: [],
            messages: [userMsg('mid start single')],
          }),
        );
        await enteredStartCascade;

        const singleResetP = runtime.resetSession('sess-single-reset');
        releaseStartCascade();
        await Promise.all([singleTurnP, singleResetP]);

        assert.equal(
          runtime.getStatus().sessions.some((s) => s.sessionId === 'sess-single-reset'),
          false,
        );
        const diskAfterSingle = JSON.parse(
          readFileSync(join(isolatedHome, 'sessions.json'), 'utf8'),
        );
        assert.equal(
          diskAfterSingle.sessions.some((s) => s.sessionId === 'sess-single-reset'),
          false,
        );

        // 15c. Concurrent global resetSession() (#resetEpoch) while runTurn is mid-StartCascade
        armStartCascadeGate();
        fake.enqueueScenario({ text: ['global-reset-reply'] });
        const globalTurnP = collectTurn(
          runtime.runTurn({
            sessionId: 'sess-global-epoch',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-global',
            tools: [],
            messages: [userMsg('mid start global')],
          }),
        );
        await enteredStartCascade;

        // Global reset completes BEFORE StartCascade even returns!
        await runtime.resetSession();
        assert.equal(runtime.getStatus().liveSessionCount, 0);

        releaseStartCascade();
        await globalTurnP;

        // 'sess-global-epoch' must NEVER be resurrected in memory or sessions.json, and orphaned trajectory is deleted!
        assert.equal(runtime.getStatus().liveSessionCount, 0);
        const diskAfterGlobal = JSON.parse(
          readFileSync(join(isolatedHome, 'sessions.json'), 'utf8'),
        );
        assert.equal(diskAfterGlobal.sessions.length, 0);
        assert.ok(
          fake.rpcLog.some((r) => r.method === 'DeleteCascadeTrajectory'),
          'Expected DeleteCascadeTrajectory for orphaned post-reset cascade',
        );
      } finally {
        releaseStartCascade?.();
        await runtime.dispose();
        if (proxySrv) {
          await new Promise((r) => proxySrv.close(() => r()));
        }
      }
    } finally {
      rmSync(isolatedHome, { recursive: true, force: true });
    }
  });

  it('16. switches model & reasoningEffort between turns on the same cascadeId, resolves nearest higher tier on ties, and tears down via Step 2 on mid-tool switch', async () => {
    const effortModels = {
      'claude-opus-5-low': {
        displayName: 'Claude Opus 5 (Low)',
        model: 'MODEL_CLAUDE_LOW',
        maxTokens: 1_048_576,
        maxOutputTokens: 65_536,
        supportsImages: true,
        supportsThinking: true,
        thinkingLevel: 'low',
        quotaInfo: { remainingFraction: 0.7 },
      },
      'claude-opus-5-high': {
        displayName: 'Claude Opus 5 (High)',
        model: 'MODEL_CLAUDE_HIGH',
        maxTokens: 1_048_576,
        maxOutputTokens: 65_536,
        supportsImages: true,
        supportsThinking: true,
        thinkingLevel: 'high',
        quotaInfo: { remainingFraction: 0.7 },
      },
      'gemini-3-flash': {
        displayName: 'Gemini 3 Flash',
        model: 'MODEL_PLACEHOLDER_M18',
        maxTokens: 1_048_576,
        maxOutputTokens: 65_536,
        supportsImages: true,
        supportsThinking: true,
        thinkingLevel: 'medium',
        quotaInfo: { remainingFraction: 0.85 },
      },
    };

    const { runtime, fakes } = createTestRuntime({}, { models: effortModels });
    try {
      await runtime.listModels();
      const fake = fakes[0];

      // Turn 1: grouped model with explicit 'low' effort
      fake.enqueueScenario({ text: ['Reply at low effort'] });
      const t1 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-switch',
          ephemeral: false,
          modelId: 'claude-opus-5',
          reasoningEffort: 'low',
          systemPrompt: 'sys-switch',
          tools: [TOOL_READ],
          messages: [userMsg('turn 1')],
        }),
      );
      assert.equal(t1.text, 'Reply at low effort');
      assert.equal(fake.rpcLog.filter((r) => r.method === 'StartCascade').length, 1);
      const cid1 = runtime.getStatus().sessions[0].cascadeId;
      const send1 = fake.rpcLog.filter((r) => r.method === 'SendUserCascadeMessage').at(-1);
      assert.equal(send1.body.cascadeConfig.plannerConfig.requestedModel.model, 'MODEL_CLAUDE_LOW');

      // Turn 2: switch reasoningEffort to 'medium' (equidistant between low & high -> breaks tie toward HIGHER tier 'high')
      // Must reuse the exact same cascadeId (Step 3, zero new StartCascade)!
      fake.enqueueScenario({ text: ['Reply at high effort'] });
      const t2 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-switch',
          ephemeral: false,
          modelId: 'claude-opus-5',
          reasoningEffort: 'medium',
          systemPrompt: 'sys-switch',
          tools: [TOOL_READ],
          messages: [
            userMsg('turn 1'),
            assistantMsg('Reply at low effort'),
            userMsg('turn 2 medium->high'),
          ],
        }),
      );
      assert.equal(t2.text, 'Reply at high effort');
      assert.equal(fake.rpcLog.filter((r) => r.method === 'StartCascade').length, 1);
      assert.equal(runtime.getStatus().sessions[0].cascadeId, cid1);
      const send2 = fake.rpcLog.filter((r) => r.method === 'SendUserCascadeMessage').at(-1);
      assert.equal(send2.body.cascadeConfig.plannerConfig.requestedModel.model, 'MODEL_CLAUDE_HIGH');

      // Turn 3: switch modelId to raw suffixed ID 'claude-opus-5-low' with no reasoningEffort -> resolves MODEL_CLAUDE_LOW on SAME cascadeId
      fake.enqueueScenario({ text: ['Reply via raw suffix ID'] });
      const t3 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-switch',
          ephemeral: false,
          modelId: 'claude-opus-5-low',
          systemPrompt: 'sys-switch',
          tools: [TOOL_READ],
          messages: [
            userMsg('turn 1'),
            assistantMsg('Reply at low effort'),
            userMsg('turn 2 medium->high'),
            assistantMsg('Reply at high effort'),
            userMsg('turn 3 raw suffix'),
          ],
        }),
      );
      assert.equal(t3.text, 'Reply via raw suffix ID');
      assert.equal(fake.rpcLog.filter((r) => r.method === 'StartCascade').length, 1);
      const send3 = fake.rpcLog.filter((r) => r.method === 'SendUserCascadeMessage').at(-1);
      assert.equal(send3.body.cascadeConfig.plannerConfig.requestedModel.model, 'MODEL_CLAUDE_LOW');

      // Turn 4: park a tool call at 'low', then switch effort to 'high' mid-tool -> must tear down Step 1 via Step 2!
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-sw-1', name: 'read_file', args: { path: 'a.ts' } }]],
        postToolText: ['Should not be reached on Step 1'],
      });
      const t4Parked = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-switch',
          ephemeral: false,
          modelId: 'claude-opus-5',
          reasoningEffort: 'low',
          systemPrompt: 'sys-switch',
          tools: [TOOL_READ],
          messages: [
            userMsg('turn 1'),
            assistantMsg('Reply at low effort'),
            userMsg('turn 2 medium->high'),
            assistantMsg('Reply at high effort'),
            userMsg('turn 3 raw suffix'),
            assistantMsg('Reply via raw suffix ID'),
            userMsg('turn 4 call tool'),
          ],
        }),
      );
      assert.equal(t4Parked.toolCalls.length, 1);
      assert.equal(runtime.getStatus().parkedSessionCount, 1);

      const cancelsBefore = fake.rpcLog.filter((r) => r.method === 'CancelCascadeInvocation').length;
      fake.enqueueScenario({ text: ['Recovered after mid-tool effort switch'] });
      const t4Switched = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-switch',
          ephemeral: false,
          modelId: 'claude-opus-5',
          reasoningEffort: 'high',
          systemPrompt: 'sys-switch',
          tools: [TOOL_READ],
          messages: [
            userMsg('turn 1'),
            assistantMsg('Reply at low effort'),
            userMsg('turn 2 medium->high'),
            assistantMsg('Reply at high effort'),
            userMsg('turn 3 raw suffix'),
            assistantMsg('Reply via raw suffix ID'),
            userMsg('turn 4 call tool'),
            assistantMsg('', '', t4Parked.toolCalls),
            toolResultMsg('tc-sw-1', 'read_file', 'file contents'),
          ],
        }),
      );
      assert.equal(t4Switched.text, 'Recovered after mid-tool effort switch');
      assert.ok(
        fake.rpcLog.filter((r) => r.method === 'CancelCascadeInvocation').length > cancelsBefore,
        'Expected Step 2 teardown cancel when effort switched mid-tool',
      );
      const sendAfterSwitch = fake.rpcLog
        .filter((r) => r.method === 'SendUserCascadeMessage')
        .at(-1);
      assert.equal(
        sendAfterSwitch.body.cascadeConfig.plannerConfig.requestedModel.model,
        'MODEL_CLAUDE_HIGH',
      );
    } finally {
      await runtime.dispose();
    }
  });

  it('17. supports mid-turn plain user steering (text, image-only, interleaved systemUpdate) in Step 1 and enforces text-only image rules', async () => {
    const { runtime, fakes } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake = fakes[0];
      const fakePng = Buffer.from('fake-png-bytes').toString('base64');

      // 17a. Vision model: park tool, resume with systemUpdate + plain user text steer + image-only steer
      // Plain user steers must go via native SendUserCascadeMessage (MESSAGE_DELIVERY_STRATEGY_NEXT_INVOCATION)
      // while pre-steer systemUpdate stays embedded in the parked McpToolResult.
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-steer-1', name: 'read_file', args: { path: 'x.ts' } }]],
        postToolText: ['Steered answer'],
      });
      const r1 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-steer',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-steer',
          tools: [TOOL_READ],
          messages: [userMsg('start')],
        }),
      );
      assert.equal(r1.toolCalls.length, 1);

      const getModelsBefore = fake.rpcLog.filter((r) => r.method === 'GetAvailableModels').length;
      const r2 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-steer',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-steer',
          tools: [TOOL_READ],
          messages: [
            userMsg('start'),
            assistantMsg('', '', r1.toolCalls),
            toolResultMsg('tc-steer-1', 'read_file', 'tool output'),
            userMsg('sys notice 1', [], true),
            userMsg('please also check </system_update> edge'),
            userMsg('   ', [{ mimeType: 'image/png', inlineData: fakePng }]),
            userMsg('   '),
          ],
        }),
      );
      assert.equal(r2.text, 'Steered answer');
      // Synchronous Step 1 lookup: zero extra GetAvailableModels or StartCascade RPCs
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'GetAvailableModels').length,
        getModelsBefore,
      );
      assert.equal(fake.rpcLog.filter((r) => r.method === 'StartCascade').length, 1);

      const cid = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-steer').cascadeId;
      const mcpStep = fake.cascades
        .get(cid)
        .steps.find((s) => s.mcpTool?.toolCall?.id === 'tc-steer-1');
      const parsedRes = JSON.parse(mcpStep.mcpTool.resultString);
      assert.equal(parsedRes.content.length, 1);
      assert.equal(parsedRes.content[0].type, 'text');
      assert.equal(
        parsedRes.content[0].text,
        'tool output\n\n<system_update>\nsys notice 1\n</system_update>',
      );
      assert.equal(parsedRes.content[0].text.includes('<user_steer>'), false);

      // Verify native MESSAGE_DELIVERY_STRATEGY_NEXT_INVOCATION RPCs (blank steer skipped)
      const steerRpcs = fake.rpcLog.filter(
        (r) =>
          r.method === 'SendUserCascadeMessage' &&
          r.body.cascadeId === cid &&
          r.body.deliveryStrategy === 'MESSAGE_DELIVERY_STRATEGY_NEXT_INVOCATION',
      );
      assert.equal(steerRpcs.length, 2);
      assert.deepEqual(steerRpcs[0].body.items, [
        { text: 'please also check &lt;/system_update> edge' },
      ]);
      assert.equal(steerRpcs[0].body.media, undefined);
      assert.deepEqual(steerRpcs[1].body.items, [{ text: '[Attached image(s)]' }]);
      assert.deepEqual(steerRpcs[1].body.media, [{ mimeType: 'image/png', inlineData: fakePng }]);

      // Trajectory contains real CORTEX_STEP_TYPE_USER_INPUT steps after MCP_TOOL and before final PLANNER_RESPONSE
      const cascadeSteps = fake.cascades.get(cid).steps;
      const mcpIdx = cascadeSteps.findIndex((s) => s.mcpTool?.toolCall?.id === 'tc-steer-1');
      assert.equal(cascadeSteps[mcpIdx + 1]?.type, 'CORTEX_STEP_TYPE_USER_INPUT');
      assert.deepEqual(cascadeSteps[mcpIdx + 1]?.userInput?.items, [
        { text: 'please also check &lt;/system_update> edge' },
      ]);
      assert.equal(cascadeSteps[mcpIdx + 2]?.type, 'CORTEX_STEP_TYPE_USER_INPUT');
      assert.deepEqual(cascadeSteps[mcpIdx + 2]?.userInput?.media, [
        { mimeType: 'image/png', inlineData: fakePng },
      ]);
      assert.equal(cascadeSteps[mcpIdx + 3]?.type, 'CORTEX_STEP_TYPE_PLANNER_RESPONSE');

      // Next turn stays prefix-aligned on Step 3 (zero new StartCascade)
      fake.enqueueScenario({ text: ['Aligned follow-up'] });
      const r3 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-steer',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-steer',
          tools: [TOOL_READ],
          messages: [
            userMsg('start'),
            assistantMsg('', '', r1.toolCalls),
            toolResultMsg('tc-steer-1', 'read_file', 'tool output'),
            userMsg('sys notice 1', [], true),
            userMsg('please also check </system_update> edge'),
            userMsg('   ', [{ mimeType: 'image/png', inlineData: fakePng }]),
            userMsg('   '),
            assistantMsg('Steered answer'),
            userMsg('next question'),
          ],
        }),
      );
      assert.equal(r3.text, 'Aligned follow-up');
      assert.equal(fake.rpcLog.filter((r) => r.method === 'StartCascade').length, 1);

      // 17b. Text-only model: degrades toolResult image to placeholder in Step 1
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-txt-1', name: 'read_file', args: { path: 'img.png' } }]],
        postToolText: ['Handled degraded tool image'],
      });
      const txtParked = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-txt-steer',
          ephemeral: false,
          modelId: 'text-only-model',
          systemPrompt: 'sys-txt',
          tools: [TOOL_READ],
          messages: [userMsg('read img')],
        }),
      );
      const txtDone = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-txt-steer',
          ephemeral: false,
          modelId: 'text-only-model',
          systemPrompt: 'sys-txt',
          tools: [TOOL_READ],
          messages: [
            userMsg('read img'),
            assistantMsg('', '', txtParked.toolCalls),
            toolResultMsg('tc-txt-1', 'read_file', [
              { type: 'image', data: fakePng, mimeType: 'image/png' },
            ]),
          ],
        }),
      );
      assert.equal(txtDone.text, 'Handled degraded tool image');
      const txtCid = runtime
        .getStatus()
        .sessions.find((s) => s.sessionId === 'sess-txt-steer').cascadeId;
      const txtMcpStep = fake.cascades
        .get(txtCid)
        .steps.find((s) => s.mcpTool?.toolCall?.id === 'tc-txt-1');
      const parsedTxtRes = JSON.parse(txtMcpStep.mcpTool.resultString);
      assert.deepEqual(parsedTxtRes.content, [
        { type: 'text', text: '[image omitted: model does not support images]' },
      ]);

      // 17c. Text-only model: throws invalid_argument on user steer image in Step 1
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-txt-2', name: 'read_file', args: { path: 'a.ts' } }]],
        postToolText: ['Never reached'],
      });
      const txtParked2 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-txt-steer-err',
          ephemeral: false,
          modelId: 'text-only-model',
          systemPrompt: 'sys-txt',
          tools: [TOOL_READ],
          messages: [userMsg('go')],
        }),
      );
      await assert.rejects(
        collectTurn(
          runtime.runTurn({
            sessionId: 'sess-txt-steer-err',
            ephemeral: false,
            modelId: 'text-only-model',
            systemPrompt: 'sys-txt',
            tools: [TOOL_READ],
            messages: [
              userMsg('go'),
              assistantMsg('', '', txtParked2.toolCalls),
              toolResultMsg('tc-txt-2', 'read_file', 'ok'),
              userMsg('see image', [{ mimeType: 'image/png', inlineData: fakePng }]),
            ],
          }),
        ),
        (err) => err instanceof LgsvrError && err.code === 'invalid_argument',
      );

      // 17d. Interleaved systemUpdate after plain user steer preserves chronological order via NEXT_INVOCATION
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-order-1', name: 'read_file', args: { path: 'o.ts' } }]],
        postToolText: ['Ordered answer'],
      });
      const ordParked = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-steer-order',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-ord',
          tools: [TOOL_READ],
          messages: [userMsg('start order')],
        }),
      );
      const ordDone = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-steer-order',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-ord',
          tools: [TOOL_READ],
          messages: [
            userMsg('start order'),
            assistantMsg('', '', ordParked.toolCalls),
            toolResultMsg('tc-order-1', 'read_file', 'plain tool output'),
            userMsg('user steer first'),
            userMsg('late sys notice', [], true),
          ],
        }),
      );
      assert.equal(ordDone.text, 'Ordered answer');
      const ordCid = runtime
        .getStatus()
        .sessions.find((s) => s.sessionId === 'sess-steer-order').cascadeId;
      const ordMcpStep = fake.cascades
        .get(ordCid)
        .steps.find((s) => s.mcpTool?.toolCall?.id === 'tc-order-1');
      assert.deepEqual(JSON.parse(ordMcpStep.mcpTool.resultString).content, [
        { type: 'text', text: 'plain tool output' },
      ]);
      const ordSteers = fake.rpcLog.filter(
        (r) =>
          r.method === 'SendUserCascadeMessage' &&
          r.body.cascadeId === ordCid &&
          r.body.deliveryStrategy === 'MESSAGE_DELIVERY_STRATEGY_NEXT_INVOCATION',
      );
      assert.equal(ordSteers.length, 2);
      assert.deepEqual(ordSteers[0].body.items, [{ text: 'user steer first' }]);
      assert.deepEqual(ordSteers[1].body.items, [
        { text: '<system_update>\nlate sys notice\n</system_update>' },
      ]);

      // 17e. Native steer SendUserCascadeMessage failure fails Step 1 cleanly, marks dirty, and recovers next turn
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-fail-1', name: 'read_file', args: { path: 'f.ts' } }]],
        postToolText: ['Should not run'],
      });
      const failParked = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-steer-fail',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-fail',
          tools: [TOOL_READ],
          messages: [userMsg('start fail')],
        }),
      );
      fake.setFailNextSteerSend(true);
      const failRes = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-steer-fail',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-fail',
          tools: [TOOL_READ],
          messages: [
            userMsg('start fail'),
            assistantMsg('', '', failParked.toolCalls),
            toolResultMsg('tc-fail-1', 'read_file', 'ok'),
            userMsg('steer triggers error'),
          ],
        }),
      );
      assert.ok(failRes.errorEvent instanceof LgsvrError);
      assert.equal(failRes.errorEvent.code, 'unavailable');
      const failStatus = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-steer-fail');
      assert.equal(failStatus.dirty, true);
      assert.equal(failStatus.hasActiveTurn, false);

      // Next turn recovers cleanly after failed mid-turn steer
      fake.enqueueScenario({ text: ['Recovered after steer failure'] });
      const recovered = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-steer-fail',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-fail',
          tools: [TOOL_READ],
          messages: [
            userMsg('start fail'),
            assistantMsg('', '', failParked.toolCalls),
            toolResultMsg('tc-fail-1', 'read_file', 'ok'),
            userMsg('steer triggers error'),
          ],
        }),
      );
      assert.equal(recovered.errorEvent, null);
      assert.equal(recovered.text, 'Recovered after steer failure');
      assert.equal(
        runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-steer-fail').dirty,
        false,
      );

      // 17g. Pre-aborted AbortSignal on steered Step 1 cancels cleanly without sending steer RPC or resolving tool
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-ab-rt', name: 'read_file', args: { path: 'ab.ts' } }]],
        postToolText: ['Never'],
      });
      const abParked = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-steer-abort',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-ab',
          tools: [TOOL_READ],
          messages: [userMsg('start ab')],
        }),
      );
      const abCid = runtime
        .getStatus()
        .sessions.find((s) => s.sessionId === 'sess-steer-abort').cascadeId;
      const preAborted = new AbortController();
      preAborted.abort(new Error('canceled before step 1 steer'));
      await assert.rejects(
        () =>
          collectTurn(
            runtime.runTurn({
              sessionId: 'sess-steer-abort',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys-ab',
              tools: [TOOL_READ],
              messages: [
                userMsg('start ab'),
                assistantMsg('', '', abParked.toolCalls),
                toolResultMsg('tc-ab-rt', 'read_file', 'ok'),
                userMsg('should not send'),
              ],
              signal: preAborted.signal,
            }),
          ),
        (err) => err instanceof LgsvrError && err.code === 'canceled',
      );
      assert.equal(
        fake.rpcLog.filter(
          (r) =>
            r.method === 'SendUserCascadeMessage' &&
            r.body.cascadeId === abCid &&
            r.body.deliveryStrategy === 'MESSAGE_DELIVERY_STRATEGY_NEXT_INVOCATION',
        ).length,
        0,
      );
      assert.equal(
        runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-steer-abort').hasActiveTurn,
        false,
      );
    } finally {
      await runtime.dispose();
    }
  });

  it('18. auto-continues max_tokens (length) across Steps 3-6 and Step 1, stitches usage without double-counting, handles 0-token continuation, mid-continuation tool_use, and error dirtying', async () => {
    const { runtime, fakes } = createTestRuntime({ longDecodeContinuations: 3 });
    try {
      await runtime.listModels();
      const fake = fakes[0];

      // 18a. Steps 3-6: 2 length segments + final 0-token continuation -> clean 'stop' with stitched text & exact usage
      fake.enqueueScenario({
        thinking: ['T1'],
        text: ['Part 1 '],
        stopReason: 'STOP_REASON_MAX_TOKENS',
        usage: {
          inputTokens: 100,
          outputTokens: 50,
          thinkingOutputTokens: 20,
          cacheReadTokens: 10,
          cacheCreationTokens: 5,
        },
      });
      fake.enqueueScenario({
        thinking: ['T2'],
        text: ['Part 2'],
        stopReason: 'STOP_REASON_MAX_TOKENS',
        usage: {
          inputTokens: 150,
          outputTokens: 40,
          thinkingOutputTokens: 10,
          cacheReadTokens: 20,
          cacheCreationTokens: 0,
        },
      });
      // 0-token continuation (allowEmptyOutput: true)
      fake.enqueueScenario({
        text: [],
        usage: {
          inputTokens: 190,
          outputTokens: 0,
          cacheReadTokens: 30,
          cacheCreationTokens: 0,
        },
      });

      const stitched = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-cont',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-cont',
          tools: [TOOL_READ],
          messages: [userMsg('write long text')],
        }),
      );
      assert.equal(stitched.text, 'Part 1 Part 2');
      assert.equal(stitched.thinking, 'T1T2');
      assert.equal(stitched.doneEvent.stopReason, 'stop');
      // Usage: input=190, cacheRead=30, cacheWrite=0, output=50+40+0=90, thinkingOutput=20+10+0=30, total=190+30+0+90=310 (no double-counting!)
      assert.equal(stitched.doneEvent.usage.input, 190);
      assert.equal(stitched.doneEvent.usage.cacheRead, 30);
      assert.equal(stitched.doneEvent.usage.output, 90);
      assert.equal(stitched.doneEvent.usage.thinkingOutput, 30);
      assert.equal(stitched.doneEvent.usage.totalTokens, 310);

      // Verify TurnAnchor recorded stitched text so Turn 2 matches Step 3!
      fake.enqueueScenario({ text: ['Followup after stitched'] });
      const followup = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-cont',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-cont',
          tools: [TOOL_READ],
          messages: [
            userMsg('write long text'),
            assistantMsg('Part 1 Part 2', 'T1T2'),
            userMsg('next'),
          ],
        }),
      );
      assert.equal(followup.text, 'Followup after stitched');
      assert.equal(fake.rpcLog.filter((r) => r.method === 'StartCascade').length, 1);

      // 18b. Step 1 auto-continuation + mid-continuation tool_use re-registers MCP handler
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-c1', name: 'read_file', args: { path: 'f1.ts' } }]],
        postToolText: ['AfterTool-Seg1 '],
        stopReason: 'STOP_REASON_MAX_TOKENS',
      });
      // Continuation segment triggers another tool_use, then completes!
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-c2', name: 'read_file', args: { path: 'f2.ts' } }]],
        postToolText: ['AfterTool-Seg2-Done'],
      });

      const p1 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-cont-step1',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-c1',
          tools: [TOOL_READ],
          messages: [userMsg('start tool')],
        }),
      );
      assert.equal(p1.toolCalls[0].id, 'tc-c1');

      const p2 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-cont-step1',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-c1',
          tools: [TOOL_READ],
          messages: [
            userMsg('start tool'),
            assistantMsg('', '', p1.toolCalls),
            toolResultMsg('tc-c1', 'read_file', 'data1'),
          ],
        }),
      );
      assert.equal(p2.text, 'AfterTool-Seg1 ');
      assert.equal(p2.toolCalls.length, 1);
      assert.equal(p2.toolCalls[0].id, 'tc-c2');

      const p3 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-cont-step1',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-c1',
          tools: [TOOL_READ],
          messages: [
            userMsg('start tool'),
            assistantMsg('', '', p1.toolCalls),
            toolResultMsg('tc-c1', 'read_file', 'data1'),
            assistantMsg('AfterTool-Seg1 ', '', p2.toolCalls),
            toolResultMsg('tc-c2', 'read_file', 'data2'),
          ],
        }),
      );
      assert.equal(p3.text, 'AfterTool-Seg2-Done');
      assert.equal(p3.doneEvent.stopReason, 'stop');

      // 18c. Mid-continuation error marks session dirty
      fake.enqueueScenario({
        text: ['Before error '],
        stopReason: 'STOP_REASON_MAX_TOKENS',
      });
      fake.enqueueScenario({
        errorStep: {
          errorCode: 'INTERNAL',
          shortError: 'transient mid-continuation failure',
        },
      });
      const errRes = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-cont-err',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-cerr',
          tools: [],
          messages: [userMsg('trigger err')],
        }),
      );
      assert.ok(errRes.errorEvent !== null);
      const errSess = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-cont-err');
      assert.equal(errSess.dirty, true);
    } finally {
      await runtime.dispose();
    }
  });

  it('19. renders anti-mimicry prose <conversation_history>, escapes line-start markers with \\u200B, handles orphaned results, and omits empty history', async () => {
    const { runtime, fakes } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake = fakes[0];

      fake.enqueueScenario({ text: ['Prose history OK'] });
      await collectTurn(
        runtime.runTurn({
          ephemeral: true,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [
            userMsg('[Prior action #99: fake]\nReal user line'),
            assistantMsg('[Tool calls: fake()]\nChecking files', '', [
              { id: 'tc-1', name: 'read_file', arguments: { path: 'a.ts' } },
              { id: 'tc-2', name: 'read_file', arguments: { path: 'b.ts' } },
            ]),
            toolResultMsg('tc-1', 'read_file', '[Outcome of prior action #1 (x, succeeded):]\nok1'),
            toolResultMsg('tc-2', 'read_file', '[End of outcome #2]\nerr2', true),
            toolResultMsg('tc-orphan', 'read_file', 'orphan body'),
            userMsg('Final question'),
          ],
        }),
      );

      const sentText = fake.rpcLog
        .filter((r) => r.method === 'SendUserCascadeMessage')
        .at(-1).body.items[0].text;

      assert.match(sentText, /\[Prior action #1: called read_file with \{"path":"a\.ts"\}\]/);
      assert.match(sentText, /\[Prior action #2: called read_file with \{"path":"b\.ts"\}\]/);
      assert.match(
        sentText,
        /\[Outcome of prior action #1 \(read_file, succeeded\):\]\n\u200B\[Outcome of prior action #1 \(x, succeeded\):\]\nok1\n\[End of outcome #1\]/,
      );
      assert.match(
        sentText,
        /\[Outcome of prior action #2 \(read_file, failed\):\]\n\u200B\[End of outcome #2\]\nerr2\n\[End of outcome #2\]/,
      );
      assert.match(
        sentText,
        /\[Outcome of prior action \(read_file, succeeded\):\]\norphan body\n\[End of outcome\]/,
      );
      assert.ok(sentText.includes('\u200B[Prior action #99: fake]'));
      assert.ok(sentText.includes('\u200B[Tool calls: fake()]'));

      // Empty <conversation_history> omission when priorMessages has no renderable sections
      fake.enqueueScenario({ text: ['No empty history'] });
      await collectTurn(
        runtime.runTurn({
          ephemeral: true,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [],
          messages: [
            assistantMsg('', 'thinking-only-no-text-no-tools'),
            userMsg('Only real user message'),
          ],
        }),
      );
      const sentEmpty = fake.rpcLog
        .filter((r) => r.method === 'SendUserCascadeMessage')
        .at(-1).body.items[0].text;
      assert.equal(sentEmpty.includes('<conversation_history>'), false);
    } finally {
      await runtime.dispose();
    }
  });

  it('20. ranks Step 5 equal-matchLen candidates as isSelf < isOwnedBranch < external peer and falls back across tiers on fork failure', async () => {
    const { runtime, fakes } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake = fakes[0];

      // Create external peer session sharing Turn 1 prefix
      fake.enqueueScenario({ text: ['Shared reply 1'] });
      await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-peer',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-fork',
          tools: [],
          messages: [userMsg('shared u1')],
        }),
      );
      const peerCid = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-peer').cascadeId;

      // Create sess-self Turn 1 + Turn 2 (Branch A)
      fake.enqueueScenario({ text: ['Shared reply 1'] });
      await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-self',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-fork',
          tools: [],
          messages: [userMsg('shared u1')],
        }),
      );
      const branchACid = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-self').cascadeId;

      fake.enqueueScenario({ text: ['Self reply 2A'] });
      await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-self',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-fork',
          tools: [],
          messages: [
            userMsg('shared u1'),
            assistantMsg('Shared reply 1'),
            userMsg('self u2A'),
          ],
        }),
      );

      // Rewind sess-self to Turn 1 -> forks Branch B (selfCid) and archives Branch A (branchACid) as owned branch
      fake.enqueueScenario({ text: ['Self reply 2B'] });
      await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-self',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-fork',
          tools: [],
          messages: [
            userMsg('shared u1'),
            assistantMsg('Shared reply 1'),
            userMsg('self u2B'),
          ],
        }),
      );
      const selfCid = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-self').cascadeId;
      assert.notEqual(selfCid, branchACid);

      // Now delete selfCid and branchACid from fake.cascades (keeping both verified in runtime)
      // so Step 5 tries isSelf (selfCid) first, then isOwnedBranch (branchACid) second,
      // and finally falls back to external peer (peerCid) third!
      fake.cascades.delete(selfCid);
      fake.cascades.delete(branchACid);

      const forkCountBefore = fake.rpcLog.filter((r) => r.method === 'ForkConversation').length;
      fake.enqueueScenario({ text: ['External-peer-forked after self and owned branch failed'] });
      const res = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-self',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-fork',
          tools: [],
          messages: [
            userMsg('shared u1'),
            assistantMsg('Shared reply 1'),
            userMsg('branched u2C'),
          ],
        }),
      );
      assert.equal(res.text, 'External-peer-forked after self and owned branch failed');

      const forkCalls = fake.rpcLog
        .filter((r) => r.method === 'ForkConversation')
        .slice(forkCountBefore);
      assert.equal(forkCalls.length, 3);
      assert.equal(forkCalls[0].body.sourceCascadeId, selfCid, 'isSelf must be tried first on tie');
      assert.equal(
        forkCalls[1].body.sourceCascadeId,
        branchACid,
        'isOwnedBranch must be tried second on tie',
      );
      assert.equal(
        forkCalls[2].body.sourceCascadeId,
        peerCid,
        'external peer must be tried third on tie',
      );
    } finally {
      await runtime.dispose();
    }
  });

  it('reports unreadable session state once without printing its contents or failing startup', async (t) => {
    const home = makeTempDir('pi-agy-diagnostics-');
    const { runtime } = createTestRuntime({ isolatedHome: home }, { persistentHomeDir: home });
    const log = t.mock.method(console, 'error', () => {});
    try {
      writeFileSync(join(home, 'sessions.json'), 'private-prompt-content');
      await runtime.listModels();
      await runtime.resetSession('missing');
      assert.equal(log.mock.callCount(), 1);
      const [line] = log.mock.calls[0].arguments;
      assert.match(line, /sessions\.json.*SyntaxError/);
      assert.doesNotMatch(line, /private/);
    } finally {
      await runtime.dispose();
      rmSync(home, { recursive: true, force: true });
    }
  });

  it('21. awaits in-flight start in dispose(), handles BOM & corrupt sessions.json, notifies onModelsChanged, and manages L3 quota pill & persisted display mode', async () => {
    // 21a. dispose() awaits in-flight #startPromise and disposes late-resolving ServerHandle
    let releaseStart;
    let disposedLateHandle = false;
    const lateStartGate = new Promise((r) => {
      releaseStart = r;
    });
    const rtDispose = new LgsvrRuntime(
      {},
      {
        startServer: async () => {
          await lateStartGate;
          return {
            baseUrl: 'http://127.0.0.1:1',
            csrfToken: 'fake-csrf',
            onExit() {},
            async dispose() {
              disposedLateHandle = true;
            },
          };
        },
      },
    );
    const listP = rtDispose.listModels().catch((e) => e);
    await new Promise((r) => setTimeout(r, 10));
    const disposeP = rtDispose.dispose();
    releaseStart();
    const listResult = await listP;
    await disposeP;
    assert.ok(listResult instanceof LgsvrError);
    assert.equal(disposedLateHandle, true, 'dispose() must wait for in-flight start and dispose late ServerHandle');

    // 21b. UTF-8 BOM sessions.json loads cleanly
    const bomHome = makeTempDir('pi-agy-bom-');
    try {
      const store = createTrajectoryStore();
      const { runtime: rtSeed } = createTestRuntime(
        { isolatedHome: bomHome },
        { trajectoryStore: store, persistentHomeDir: bomHome },
      );
      const { fakes: seedFakes } = { fakes: [] };
      void seedFakes;
      // Write a BOM-prefixed valid sessions.json directly
      const bomPayload = {
        version: 1,
        sessions: [
          {
            sessionId: 'sess-bom',
            cascadeId: 'fake-cascade-99',
            modelId: 'gemini-3-flash',
            modelEnum: 'MODEL_PLACEHOLDER_M18',
            dirty: false,
            lastStepCount: 0,
            lastMetaCount: 0,
            turnAnchors: [],
            toolsetDigest: computeToolsDigest([]),
            lastUsedAt: Date.now(),
          },
          {
            // Legacy entry missing toolsetDigest must be skipped cleanly on load
            sessionId: 'sess-legacy-no-digest',
            cascadeId: 'cid-legacy-no-digest',
            modelId: 'gemini-3-flash',
            modelEnum: 'MODEL_PLACEHOLDER_M18',
            dirty: false,
            lastStepCount: 0,
            lastMetaCount: 0,
            turnAnchors: [],
            lastUsedAt: Date.now(),
          },
        ],
      };
      writeFileSync(
        join(bomHome, 'sessions.json'),
        `\uFEFF${JSON.stringify(bomPayload, null, 2)}\n`,
        'utf8',
      );
      await rtSeed.listModels();
      // Trigger a save on another session and verify sess-bom was loaded & preserved, while legacy entry was skipped
      const { runtime: rtBom, fakes: bomFakes } = createTestRuntime(
        { isolatedHome: bomHome },
        { trajectoryStore: store, persistentHomeDir: bomHome },
      );
      try {
        await rtBom.listModels();
        bomFakes[0].enqueueScenario({ text: ['ok'] });
        await collectTurn(
          rtBom.runTurn({
            sessionId: 'sess-bom-2',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys',
            tools: [],
            messages: [userMsg('hi')],
          }),
        );
        const reloaded = JSON.parse(readFileSync(join(bomHome, 'sessions.json'), 'utf8'));
        assert.ok(reloaded.sessions.some((s) => s.sessionId === 'sess-bom'));
        assert.ok(reloaded.sessions.some((s) => s.sessionId === 'sess-bom-2'));
        assert.equal(
          reloaded.sessions.some((s) => s.sessionId === 'sess-legacy-no-digest'),
          false,
        );
      } finally {
        await rtBom.dispose();
        await rtSeed.dispose();
      }
    } finally {
      rmSync(bomHome, { recursive: true, force: true });
    }

    // 21c. Corrupt & unknown-version sessions.json must NOT be overwritten
    for (const badContent of ['{not valid json', JSON.stringify({ version: 99, sessions: [] })]) {
      const badHome = makeTempDir('pi-agy-corrupt-');
      try {
        writeFileSync(join(badHome, 'sessions.json'), badContent, 'utf8');
        const { runtime, fakes } = createTestRuntime(
          { isolatedHome: badHome },
          { persistentHomeDir: badHome },
        );
        try {
          await runtime.listModels();
          fakes[0].enqueueScenario({ text: ['still works'] });
          await collectTurn(
            runtime.runTurn({
              sessionId: 'sess-after-corrupt',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [],
              messages: [userMsg('hello')],
            }),
          );
          assert.equal(readFileSync(join(badHome, 'sessions.json'), 'utf8'), badContent);
        } finally {
          await runtime.dispose();
        }
      } finally {
        rmSync(badHome, { recursive: true, force: true });
      }
    }

    // 21d. onModelsChanged multi-subscriber, quota pill/report level, and persisted quota-display.json (zero cold-start I/O)
    const quotaHome = makeTempDir('pi-agy-quota-');
    const prevEnv = process.env['PI_AGY_LGSVR_QUOTA_DISPLAY'];
    delete process.env['PI_AGY_LGSVR_QUOTA_DISPLAY'];
    try {
      const lowQuotaModels = {
        'gemini-3-flash': {
          displayName: 'Gemini 3 Flash',
          model: 'MODEL_PLACEHOLDER_M18',
          maxTokens: 1_048_576,
          maxOutputTokens: 65_536,
          supportsImages: true,
          supportsThinking: true,
          thinkingLevel: 'medium',
          quotaInfo: { remainingFraction: 0.04, resetTime: '2026-12-15T00:00:00Z' },
        },
      };
      const { runtime } = createTestRuntime(
        { isolatedHome: quotaHome, quotaTtlMs: 120_000 },
        { models: lowQuotaModels, persistentHomeDir: quotaHome },
      );
      try {
        // Zero cold-start I/O before start
        assert.equal(runtime.getQuotaDisplayMode(), 'remaining');
        assert.equal(existsSync(join(quotaHome, 'quota-display.json')), false);

        const seen1 = [];
        const seen2 = [];
        const unsub1 = runtime.onModelsChanged((m) => seen1.push(m.length));
        const unsub2 = runtime.onModelsChanged((m) => seen2.push(m.length));

        await runtime.listModels();
        assert.equal(seen1.length, 1);
        assert.equal(seen2.length, 1);

        // TTL cache hit does NOT re-fire listeners
        await runtime.listModels({ force: false });
        assert.equal(seen1.length, 1);

        // Unsubscribe listener 1; force refresh fires only listener 2
        unsub1();
        await runtime.listModels({ force: true });
        assert.equal(seen1.length, 1);
        assert.equal(seen2.length, 2);
        unsub2();

        // Quota report level & status pill
        const quota = await runtime.getQuota({ force: false });
        assert.equal(quota.level, 'error');
        assert.match(quota.summary, /\[.*\] 4% remaining/);

        const pillRem = runtime.getQuotaStatusPill('gemini-3-flash');
        assert.deepEqual(pillRem, { text: 'AGY 4%', level: 'error', remainingPct: 4 });

        // Persist display mode 'used'
        runtime.setQuotaDisplayMode('used');
        assert.equal(runtime.getQuotaDisplayMode(), 'used');
        assert.equal(existsSync(join(quotaHome, 'quota-display.json')), true);
        assert.deepEqual(runtime.getQuotaStatusPill('gemini-3-flash'), {
          text: 'AGY 96%',
          level: 'error',
          remainingPct: 4,
        });

        // Env override takes precedence over persisted 'used'
        process.env['PI_AGY_LGSVR_QUOTA_DISPLAY'] = 'remaining';
        assert.equal(runtime.getQuotaDisplayMode(), 'remaining');
        delete process.env['PI_AGY_LGSVR_QUOTA_DISPLAY'];
      } finally {
        await runtime.dispose();
      }

      // Fresh runtime reads persisted 'used' after startup
      const { runtime: rtReload } = createTestRuntime(
        { isolatedHome: quotaHome },
        { models: lowQuotaModels, persistentHomeDir: quotaHome },
      );
      try {
        await rtReload.listModels();
        assert.equal(rtReload.getQuotaDisplayMode(), 'used');
      } finally {
        await rtReload.dispose();
      }
    } finally {
      if (prevEnv !== undefined) {
        process.env['PI_AGY_LGSVR_QUOTA_DISPLAY'] = prevEnv;
      } else {
        delete process.env['PI_AGY_LGSVR_QUOTA_DISPLAY'];
      }
      rmSync(quotaHome, { recursive: true, force: true });
    }
  });

  it('22. holds activeTurnCount > 0 until cancel() completes in Step 3-6 and Step 1 teardown', async () => {
    const fakes = [];
    let proxyServer = null;
    let holdCancel = false;
    let onCancelArrived = null;
    let releaseCancel = null;

    const runtime = new LgsvrRuntime(
      { microSettleMs: 10, sseKeepaliveMs: 5_000 },
      {
        async startServer(mcpUrl, mcpToken) {
          const fake = await createFakeLgsvr({ mcpUrl, mcpToken });
          fakes.push(fake);
          const targetUrl = new URL(fake.baseUrl);

          const srv = (await import('node:http')).createServer((req, res) => {
            const forward = () => {
              const upstream = httpRequest(
                {
                  hostname: targetUrl.hostname,
                  port: Number(targetUrl.port),
                  path: req.url,
                  method: req.method,
                  headers: req.headers,
                },
                (upRes) => {
                  res.writeHead(upRes.statusCode ?? 500, upRes.headers);
                  upRes.pipe(res);
                },
              );
              req.pipe(upstream);
            };

            if (holdCancel && (req.url ?? '').endsWith('/CancelCascadeInvocation')) {
              holdCancel = false;
              const gate = new Promise((r) => {
                releaseCancel = r;
              });
              onCancelArrived?.();
              void gate.then(forward);
              return;
            }
            forward();
          });

          await new Promise((resolvePromise) => srv.listen(0, '127.0.0.1', resolvePromise));
          proxyServer = srv;
          const proxyPort = srv.address().port;
          const handle = fake.toServerHandle();
          return {
            ...handle,
            baseUrl: `http://127.0.0.1:${proxyPort}`,
            async dispose() {
              await handle.dispose();
            },
          };
        },
      },
    );

    try {
      await runtime.listModels();
      const fake = fakes[0];

      // 22a. Step 3-6 finally: break out of generator mid-turn while CancelCascadeInvocation is held pending
      const cancelArrived1 = new Promise((r) => {
        onCancelArrived = r;
      });
      holdCancel = true;
      fake.enqueueScenario({
        delayMs: 80,
        text: ['chunk-1', 'chunk-2', 'chunk-3'],
      });
      const turn1Promise = (async () => {
        for await (const ev of runtime.runTurn({
          sessionId: 'sess-hold-lease-36',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('start slow turn')],
        })) {
          if (ev.type === 'text_delta') {
            break;
          }
        }
      })();

      await cancelArrived1;
      assert.ok(
        runtime.getStatus().activeTurnCount > 0,
        'activeTurnCount must remain > 0 while Step 3-6 cancel() is pending',
      );
      releaseCancel();
      await turn1Promise;
      assert.equal(runtime.getStatus().activeTurnCount, 0);

      // 22b. Step 1 finally: park on tool_use, then break out during Step 1 resume while cancel() is held
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-hold-1', name: 'read_file', args: { path: 'a.txt' } }]],
        delayMs: 80,
        postToolText: ['post-1', 'post-2', 'post-3'],
      });
      const parked = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-hold-lease-1',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('call tool')],
        }),
      );
      assert.equal(parked.toolCalls.length, 1);

      const cancelArrived2 = new Promise((r) => {
        onCancelArrived = r;
      });
      holdCancel = true;
      const turn2Promise = (async () => {
        for await (const ev of runtime.runTurn({
          sessionId: 'sess-hold-lease-1',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [
            userMsg('call tool'),
            assistantMsg('', '', [
              { id: 'tc-hold-1', name: 'read_file', arguments: { path: 'a.txt' } },
            ]),
            toolResultMsg('tc-hold-1', 'read_file', 'file contents', false),
          ],
        })) {
          if (ev.type === 'text_delta') {
            break;
          }
        }
      })();

      await cancelArrived2;
      assert.ok(
        runtime.getStatus().activeTurnCount > 0,
        'activeTurnCount must remain > 0 while Step 1 cancel() is pending',
      );
      releaseCancel();
      await turn2Promise;
      assert.equal(runtime.getStatus().activeTurnCount, 0);
    } finally {
      releaseCancel?.();
      await runtime.dispose();
      if (proxyServer) {
        proxyServer.closeAllConnections?.();
        await new Promise((r) => proxyServer.close(() => r()));
      }
    }
  });

  it('27. Bug #1: resets in-memory session state across slot/ephemeral restart boundaries while preserving same-slot restarts', async () => {
    const rootHome = makeTempDir('pi-agy-bug1-');
    const slot1 = join(rootHome, 'slots', 'slot-1');
    const slot2 = join(rootHome, 'slots', 'slot-2');
    const prevEnvHome = process.env.PI_AGY_LGSVR_HOME;
    delete process.env.PI_AGY_LGSVR_HOME;

    try {
      mkdirSync(slot1, { recursive: true });
      mkdirSync(slot2, { recursive: true });

      const store = createTrajectoryStore();
      // Start sequence: 1=slot1, 2=slot1 (same), 3=slot2 (diff), 4=ephemeral, 5=ephemeral, 6=slot1
      const slotSequence = [slot1, slot1, slot2, undefined, undefined, slot1];
      const { runtime, fakes } = createTestRuntime(
        {},
        {
          trajectoryStore: store,
          getOptions(startIndex) {
            return {
              persistentHomeDir: slotSequence[startIndex - 1],
            };
          },
        },
      );

      try {
        // Start #1: slot-1
        await runtime.listModels();
        fakes[0].enqueueScenario({ text: ['slot1-r1'] });
        await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-slot1',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys',
            tools: [],
            messages: [userMsg('hi')],
          }),
        );
        assert.equal(runtime.getStatus().liveSessionCount, 1);

        // Crash -> Start #2: same slot-1 -> preserves #sessions
        await fakes[0].simulateExit(1, null);
        await runtime.listModels();
        assert.equal(
          runtime.getStatus().liveSessionCount,
          1,
          'Same-slot restart must preserve in-memory #sessions',
        );

        // Crash -> Start #3: different slot-2 -> clears #sessions & #persistedSessions
        await fakes[1].simulateExit(1, null);
        await runtime.listModels();
        assert.equal(
          runtime.getStatus().liveSessionCount,
          0,
          'Different-slot restart must clear #sessions',
        );
        fakes[2].enqueueScenario({ text: ['slot2-r1'] });
        await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-slot2',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys',
            tools: [],
            messages: [userMsg('hello slot2')],
          }),
        );
        const slot2Saved = JSON.parse(readFileSync(join(slot2, 'sessions.json'), 'utf8')).sessions;
        assert.equal(slot2Saved.some((s) => s.sessionId === 'sess-slot1'), false);
        assert.equal(slot2Saved.some((s) => s.sessionId === 'sess-slot2'), true);

        // Crash -> Start #4: persistent -> ephemeral -> clears #sessions
        await fakes[2].simulateExit(1, null);
        await runtime.listModels();
        assert.equal(
          runtime.getStatus().liveSessionCount,
          0,
          'Persistent-to-ephemeral restart must clear #sessions',
        );
        fakes[3].enqueueScenario({ text: ['eph-r1'] });
        await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-eph',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys',
            tools: [],
            messages: [userMsg('hi eph')],
          }),
        );
        assert.equal(runtime.getStatus().liveSessionCount, 1);

        // Crash -> Start #5: ephemeral -> ephemeral -> clears #sessions
        await fakes[3].simulateExit(1, null);
        await runtime.listModels();
        assert.equal(
          runtime.getStatus().liveSessionCount,
          0,
          'Ephemeral-to-ephemeral restart must clear #sessions',
        );

        // Crash -> Start #6: ephemeral -> persistent slot-1 -> clears #sessions cleanly
        fakes[4].enqueueScenario({ text: ['eph-r2'] });
        await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-eph-2',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys',
            tools: [],
            messages: [userMsg('hi eph 2')],
          }),
        );
        await fakes[4].simulateExit(1, null);
        await runtime.listModels();
        assert.equal(
          runtime.getStatus().liveSessionCount,
          0,
          'Ephemeral-to-persistent restart must clear #sessions',
        );
      } finally {
        await runtime.dispose();
      }
    } finally {
      if (prevEnvHome === undefined) {
        delete process.env.PI_AGY_LGSVR_HOME;
      } else {
        process.env.PI_AGY_LGSVR_HOME = prevEnvHome;
      }
      rmSync(rootHome, { recursive: true, force: true });
    }
  });

  it('28. separates sessions.json in persistentHomeDir from sharedMetaDir model-catalog.json / quota-display.json and fires onRunningChanged on start/exit/dispose', async () => {
    const sharedMetaDir = makeTempDir('pi-agy-shared-meta-');
    const toolsetDir1 = join(sharedMetaDir, 'toolsets', 'ts-1');
    const toolsetDir2 = join(sharedMetaDir, 'toolsets', 'ts-2');
    const prevQuotaEnv = process.env.PI_AGY_LGSVR_QUOTA_DISPLAY;
    delete process.env.PI_AGY_LGSVR_QUOTA_DISPLAY;

    try {
      mkdirSync(toolsetDir1, { recursive: true });
      mkdirSync(toolsetDir2, { recursive: true });

      const runningEvents = [];
      const { runtime: rt1, fakes: fakes1 } = createTestRuntime(
        {},
        { persistentHomeDir: toolsetDir1 },
        {
          sharedMetaDir,
          onRunningChanged: (running) => {
            runningEvents.push(running);
            if (runningEvents.length === 1) {
              throw new Error('callback error must be swallowed');
            }
          },
        },
      );
      try {
        // Cold-start getQuotaDisplayMode performs zero disk I/O
        assert.equal(rt1.getQuotaDisplayMode(), 'remaining');
        assert.equal(existsSync(join(sharedMetaDir, 'quota-display.json')), false);

        // Pre-start setQuotaDisplayMode defers write until startup
        rt1.setQuotaDisplayMode('used');
        assert.equal(rt1.getQuotaDisplayMode(), 'used');
        assert.equal(existsSync(join(sharedMetaDir, 'quota-display.json')), false);

        // Startup flushes deferred quota-display.json & model-catalog.json to sharedMetaDir (NOT toolsetDir1)
        await rt1.listModels();
        assert.deepEqual(runningEvents, [true]);
        assert.equal(existsSync(join(sharedMetaDir, 'quota-display.json')), true);
        assert.equal(existsSync(join(sharedMetaDir, 'model-catalog.json')), true);
        assert.equal(existsSync(join(toolsetDir1, 'quota-display.json')), false);
        assert.equal(existsSync(join(toolsetDir1, 'model-catalog.json')), false);
        assert.equal(
          JSON.parse(readFileSync(join(sharedMetaDir, 'quota-display.json'), 'utf8')).mode,
          'used',
        );

        // Running a persistent turn writes sessions.json to persistentHomeDir (toolsetDir1), NOT sharedMetaDir
        fakes1[0].enqueueScenario({ text: ['meta split ok'] });
        await collectTurn(
          rt1.runTurn({
            sessionId: 'sess-meta-split',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys',
            tools: [],
            messages: [userMsg('hi')],
          }),
        );
        assert.equal(existsSync(join(toolsetDir1, 'sessions.json')), true);
        assert.equal(existsSync(join(sharedMetaDir, 'sessions.json')), false);

        // Server exit fires onRunningChanged(false); restart fires onRunningChanged(true)
        await fakes1[0].simulateExit(1, null);
        assert.deepEqual(runningEvents, [true, false]);
        await rt1.listModels();
        assert.deepEqual(runningEvents, [true, false, true]);
      } finally {
        await rt1.dispose();
      }
      assert.deepEqual(runningEvents, [true, false, true, false]);

      // Second runtime in toolsetDir2 sharing sharedMetaDir hydrates model-catalog.json cold and reads quota-display.json after startup
      const { runtime: rt2 } = createTestRuntime(
        {},
        { persistentHomeDir: toolsetDir2 },
        { sharedMetaDir },
      );
      try {
        assert.ok(rt2.peekCachedModels().length > 0, 'Cold runtime must hydrate sharedMetaDir/model-catalog.json');
        assert.equal(
          runtimeModule.readPersistedModelCatalogFile(sharedMetaDir).length > 0,
          true,
        );
        assert.equal(rt2.getQuotaDisplayMode(), 'remaining', 'Cold runtime must not read quota-display.json');
        await rt2.listModels();
        assert.equal(rt2.getQuotaDisplayMode(), 'used', 'Started runtime in toolsetDir2 must read sharedMetaDir/quota-display.json');
      } finally {
        await rt2.dispose();
      }
    } finally {
      if (prevQuotaEnv === undefined) {
        delete process.env.PI_AGY_LGSVR_QUOTA_DISPLAY;
      } else {
        process.env.PI_AGY_LGSVR_QUOTA_DISPLAY = prevQuotaEnv;
      }
      rmSync(sharedMetaDir, { recursive: true, force: true });
    }
  });

  it('29. Bug #5 & Bug #6: coerces invalid lastUsedAt, drops unsafe cascadeIds, and clears corruption lockout on full resetSession()', async () => {
    const home = makeTempDir('pi-agy-bug56-');
    try {
      const emptyDigest = computeToolsDigest([]);
      // 29a. Bug #5: corrupt lastUsedAt & unsafe cascadeId
      writeFileSync(
        join(home, 'sessions.json'),
        `${JSON.stringify(
          {
            version: 1,
            sessions: [
              {
                sessionId: 'unsafe-sess',
                cascadeId: '../evil',
                modelId: 'gemini-3-flash',
                modelEnum: 'MODEL_PLACEHOLDER_M18',
                dirty: false,
                lastStepCount: 0,
                lastMetaCount: 0,
                turnAnchors: [],
                toolsetDigest: emptyDigest,
                lastUsedAt: 5000,
              },
              {
                sessionId: 'bad-ts-str',
                cascadeId: 'cid-str',
                modelId: 'gemini-3-flash',
                modelEnum: 'MODEL_PLACEHOLDER_M18',
                dirty: false,
                lastStepCount: 0,
                lastMetaCount: 0,
                turnAnchors: [],
                toolsetDigest: emptyDigest,
                lastUsedAt: 'not-a-number',
              },
              {
                sessionId: 'bad-ts-neg',
                cascadeId: 'cid-neg',
                modelId: 'gemini-3-flash',
                modelEnum: 'MODEL_PLACEHOLDER_M18',
                dirty: false,
                lastStepCount: 0,
                lastMetaCount: 0,
                turnAnchors: [],
                toolsetDigest: emptyDigest,
                lastUsedAt: -10,
              },
              {
                sessionId: 'good-ts',
                cascadeId: 'cid-good',
                modelId: 'gemini-3-flash',
                modelEnum: 'MODEL_PLACEHOLDER_M18',
                dirty: false,
                lastStepCount: 0,
                lastMetaCount: 0,
                turnAnchors: [],
                toolsetDigest: emptyDigest,
                lastUsedAt: 12345,
              },
            ],
          },
          null,
          2,
        )}\n`,
        'utf8',
      );

      const { runtime: rt5, fakes: fakes5 } = createTestRuntime(
        {},
        { persistentHomeDir: home },
      );
      try {
        await rt5.listModels();
        fakes5[0].enqueueScenario({ text: ['ok'] });
        await collectTurn(
          rt5.runTurn({
            sessionId: 'new-sess',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys',
            tools: [],
            messages: [userMsg('hi')],
          }),
        );
        const saved = JSON.parse(readFileSync(join(home, 'sessions.json'), 'utf8')).sessions;
        assert.equal(saved.some((s) => s.sessionId === 'unsafe-sess'), false);
        const goodIdx = saved.findIndex((s) => s.sessionId === 'good-ts');
        const strEntry = saved.find((s) => s.sessionId === 'bad-ts-str');
        const negEntry = saved.find((s) => s.sessionId === 'bad-ts-neg');
        assert.ok(goodIdx >= 0);
        assert.equal(strEntry.lastUsedAt, 0);
        assert.equal(negEntry.lastUsedAt, 0);
        assert.ok(goodIdx < saved.findIndex((s) => s.sessionId === 'bad-ts-str'));
      } finally {
        await rt5.dispose();
      }

      // 29b. Bug #6: single-session resetSession(id) preserves corruption lockout; full resetSession() clears it
      writeFileSync(join(home, 'sessions.json'), '{corrupted-file', 'utf8');
      const { runtime: rt6, fakes: fakes6 } = createTestRuntime(
        {},
        { persistentHomeDir: home },
      );
      try {
        await rt6.listModels();
        fakes6[0].enqueueScenario({ text: ['r1'] });
        await collectTurn(
          rt6.runTurn({
            sessionId: 's1',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys',
            tools: [],
            messages: [userMsg('hi')],
          }),
        );
        await rt6.resetSession('s1');
        assert.equal(
          readFileSync(join(home, 'sessions.json'), 'utf8'),
          '{corrupted-file',
          'Single-session reset must preserve corruption lockout',
        );

        await rt6.resetSession();
        const cleaned = JSON.parse(readFileSync(join(home, 'sessions.json'), 'utf8'));
        assert.deepEqual(cleaned, { version: 1, sessions: [] });
      } finally {
        await rt6.dispose();
      }
    } finally {
      rmSync(home, { recursive: true, force: true });
    }
  });

  it('30. Bug #7: deduplicates Step 5 non-resident peer verification RPCs & unchanged disk writes, and resets cache on server exit / 256-LRU eviction', async () => {
    const home = makeTempDir('pi-agy-bug7-');
    try {
      const store = createTrajectoryStore();
      // Seed peer P1 on disk via first runtime
      const { runtime: rtSeed, fakes: seedFakes } = createTestRuntime(
        {},
        { trajectoryStore: store, persistentHomeDir: home },
      );
      let p1Cid = '';
      try {
        await rtSeed.listModels();
        seedFakes[0].enqueueScenario({ text: ['Parent answer'] });
        await collectTurn(
          rtSeed.runTurn({
            sessionId: 'P1',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-bug7',
            tools: [],
            messages: [userMsg('Shared Q1')],
          }),
        );
        p1Cid = rtSeed.getStatus().sessions.find((s) => s.sessionId === 'P1').cascadeId;
      } finally {
        await rtSeed.dispose();
      }

      // Second runtime loads P1 as a non-resident persisted peer; proxy checks sessions.json mtime
      // between GetCascadeTrajectorySteps (start of peer verification) and ForkConversation (post-verification)
      const sessionsPath = join(home, 'sessions.json');
      let mtimeBeforeVerify = null;
      let mtimeAtB1Fork = null;
      let bug7Proxy = null;
      let fake1 = null;
      let fake2 = null;
      let startIdx = 0;

      const rt = new LgsvrRuntime(
        { microSettleMs: 15, sseKeepaliveMs: 5_000 },
        {
          async startServer(mcpUrl, mcpToken) {
            startIdx += 1;
            const fake = await createFakeLgsvr({
              mcpUrl,
              mcpToken,
              trajectoryStore: store,
            });
            if (startIdx === 1) fake1 = fake;
            else fake2 = fake;

            const targetUrl = new URL(fake.baseUrl);
            const srv = createHttpServer((req, res) => {
              if (
                mtimeBeforeVerify === null &&
                (req.url ?? '').endsWith('/GetCascadeTrajectorySteps')
              ) {
                const oldDate = new Date(Date.now() - 60_000);
                utimesSync(sessionsPath, oldDate, oldDate);
                mtimeBeforeVerify = statSync(sessionsPath).mtimeMs;
              }
              if (mtimeAtB1Fork === null && (req.url ?? '').endsWith('/ForkConversation')) {
                mtimeAtB1Fork = statSync(sessionsPath).mtimeMs;
              }
              const up = httpRequest(
                {
                  hostname: targetUrl.hostname,
                  port: Number(targetUrl.port),
                  path: req.url,
                  method: req.method,
                  headers: req.headers,
                },
                (upRes) => {
                  res.writeHead(upRes.statusCode ?? 500, upRes.headers);
                  upRes.pipe(res);
                },
              );
              req.pipe(up);
            });
            await new Promise((r) => srv.listen(0, '127.0.0.1', r));
            if (bug7Proxy) {
              bug7Proxy.closeAllConnections?.();
              await new Promise((r) => bug7Proxy.close(() => r()));
            }
            bug7Proxy = srv;
            const port = srv.address().port;
            const handle = fake.toServerHandle({
              persistentHomeDir: home,
            });
            return {
              ...handle,
              baseUrl: `http://127.0.0.1:${port}`,
            };
          },
        },
      );

      try {
        await rt.listModels();

        // First Step 5 fork (B1): verifies P1 once, and skips rewriting unchanged sessions.json before ForkConversation
        fake1.enqueueScenario({ text: ['B1 answer'] });
        await collectTurn(
          rt.runTurn({
            sessionId: 'B1',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-bug7',
            tools: [],
            messages: [userMsg('Shared Q1'), assistantMsg('Parent answer'), userMsg('B1 Q2')],
          }),
        );
        assert.equal(
          mtimeAtB1Fork,
          mtimeBeforeVerify,
          'Unchanged peer verification must not rewrite sessions.json',
        );
        const stepsCallsAfterB1 = fake1.rpcLog.filter(
          (r) => r.method === 'GetCascadeTrajectorySteps' && r.body.cascadeId === p1Cid,
        ).length;
        const metaCallsAfterB1 = fake1.rpcLog.filter(
          (r) => r.method === 'GetCascadeTrajectoryGeneratorMetadata' && r.body.cascadeId === p1Cid,
        ).length;
        assert.equal(stepsCallsAfterB1, 1);
        assert.equal(metaCallsAfterB1, 1);

        // Second Step 5 fork (B2): must reuse #verifiedPersistedCascades with ZERO extra verify RPCs for P1
        fake1.enqueueScenario({ text: ['B2 answer'] });
        await collectTurn(
          rt.runTurn({
            sessionId: 'B2',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-bug7',
            tools: [],
            messages: [userMsg('Shared Q1'), assistantMsg('Parent answer'), userMsg('B2 Q2')],
          }),
        );
        assert.equal(
          fake1.rpcLog.filter(
            (r) => r.method === 'GetCascadeTrajectorySteps' && r.body.cascadeId === p1Cid,
          ).length,
          1,
          'Second Step 5 fork must not re-verify already-verified non-resident peer P1',
        );
        assert.equal(
          fake1.rpcLog.filter(
            (r) =>
              r.method === 'GetCascadeTrajectoryGeneratorMetadata' && r.body.cascadeId === p1Cid,
          ).length,
          1,
        );

        // Server exit clears #verifiedPersistedCascades -> next fork (B3) re-verifies P1 once
        await fake1.simulateExit(1, null);
        await rt.listModels();
        fake2.enqueueScenario({ text: ['B3 answer'] });
        await collectTurn(
          rt.runTurn({
            sessionId: 'B3',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-bug7',
            tools: [],
            messages: [userMsg('Shared Q1'), assistantMsg('Parent answer'), userMsg('B3 Q2')],
          }),
        );
        assert.equal(
          fake2.rpcLog.filter(
            (r) => r.method === 'GetCascadeTrajectorySteps' && r.body.cascadeId === p1Cid,
          ).length,
          1,
          'After server exit, non-resident peer P1 must be re-verified once',
        );
      } finally {
        await rt.dispose();
        if (bug7Proxy) {
          bug7Proxy.closeAllConnections?.();
          await new Promise((r) => bug7Proxy.close(() => r()));
        }
      }

      // 30b. 512-LRU overflow eviction prunes the evicted cascade from #verifiedPersistedCascades
      const lruRoot = makeTempDir('pi-agy-bug7-lru-');
      try {
        const emptyDigest = computeToolsDigest([]);
        const savedP1 = JSON.parse(readFileSync(sessionsPath, 'utf8')).sessions.find(
          (s) => s.sessionId === 'P1',
        );
        const oldestP1 = { ...savedP1, lastUsedAt: 100 };
        const dummySessions = [];
        for (let i = 1; i <= 511; i++) {
          dummySessions.push({
            sessionId: `dummy-lru-${i}`,
            cascadeId: `dummy-cid-${i}`,
            modelId: 'gemini-3-flash',
            modelEnum: 'MODEL_PLACEHOLDER_M18',
            dirty: false,
            lastStepCount: 0,
            lastMetaCount: 0,
            turnAnchors: [],
            toolsetDigest: emptyDigest,
            lastUsedAt: 1_000 + i,
          });
        }
        writeFileSync(
          join(lruRoot, 'sessions.json'),
          `${JSON.stringify({ version: 1, sessions: [oldestP1, ...dummySessions] }, null, 2)}\n`,
          'utf8',
        );

        const { runtime: rtLru, fakes: lruFakes } = createTestRuntime(
          {},
          { trajectoryStore: store, persistentHomeDir: lruRoot },
        );
        try {
          await rtLru.listModels();
          const lruFake = lruFakes[0];

          // Fork B-lru-1 from P1: verifies P1, adds P1 to #verifiedPersistedCascades, then persisting B-lru-1 (513th entry) evicts oldestP1 & prunes #verifiedPersistedCascades
          lruFake.enqueueScenario({ text: ['B-lru-1 answer'] });
          await collectTurn(
            rtLru.runTurn({
              sessionId: 'B-lru-1',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys-bug7',
              tools: [],
              messages: [userMsg('Shared Q1'), assistantMsg('Parent answer'), userMsg('B-lru-1 Q2')],
            }),
          );
          const afterEvictSessions = JSON.parse(
            readFileSync(join(lruRoot, 'sessions.json'), 'utf8'),
          ).sessions;
          assert.equal(afterEvictSessions.length, 512);
          assert.equal(afterEvictSessions.some((s) => s.sessionId === 'P1'), false);
          assert.equal(
            lruFake.rpcLog.filter(
              (r) => r.method === 'GetCascadeTrajectorySteps' && r.body.cascadeId === p1Cid,
            ).length,
            1,
          );
        } finally {
          await rtLru.dispose();
        }
      } finally {
        rmSync(lruRoot, { recursive: true, force: true });
      }
    } finally {
      rmSync(home, { recursive: true, force: true });
    }
  });

  it('hydrates cold-start model-catalog.json without server spawn, refreshes live on first runTurn via hasLiveSnapshot(), keeps post-TTL known-model fast path, and guards #disposed/#handleServerExit()', async () => {
    const home = makeTempDir('pi-agy-catalog-cache-');
    try {
      // 1. Runtime A fetches live models and persists quota-free model-catalog.json
      const { runtime: rtA, getStartCount: getStartA } = createTestRuntime({
        isolatedHome: home,
        quotaTtlMs: 120_000,
      });
      try {
        const liveA = await rtA.listModels();
        assert.equal(getStartA(), 1);
        assert.ok(liveA.length >= 2);

        const catalogPath = join(home, 'model-catalog.json');
        assert.equal(existsSync(catalogPath), true, 'listModels() must persist model-catalog.json');
        const persisted = JSON.parse(readFileSync(catalogPath, 'utf8'));
        assert.equal(persisted.version, 1);
        assert.equal(typeof persisted.savedAt, 'number');
        assert.equal(Number.isFinite(persisted.savedAt) && persisted.savedAt >= 0, true);
        assert.equal(persisted.models.length, liveA.length);
        for (const m of persisted.models) {
          assert.equal('quota' in m, false, 'persisted catalog must strip live quota');
        }
      } finally {
        await rtA.dispose();
      }

      // 2. Fresh Runtime B hydrates from disk with zero server spawn & quota === undefined
      const {
        runtime: rtB,
        fakes: fakesB,
        getStartCount: getStartB,
      } = createTestRuntime({
        isolatedHome: home,
        quotaTtlMs: 25,
      });
      try {
        // getStatus() remains zero-I/O before peekCachedModels()
        assert.equal(rtB.getStatus().cachedModelCount, 0);
        assert.equal(getStartB(), 0);

        const coldModels = rtB.peekCachedModels();
        assert.equal(getStartB(), 0, 'cold-start peekCachedModels() must not spawn server');
        assert.ok(coldModels.length >= 2);
        for (const m of coldModels) {
          assert.equal(m.quota, undefined, 'disk-seeded models must have quota === undefined');
        }
        assert.equal(
          rtB.getQuotaStatusPill('gemini-3-flash'),
          null,
          'disk-seeded cache must never display stale quota pill',
        );

        // First runTurn() must refresh live GetAvailableModels once (!hasLiveSnapshot())
        const firstRes = await collectTurn(
          rtB.runTurn({
            sessionId: 'cat-s1',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-cat',
            tools: [],
            messages: [userMsg('hi')],
          }),
        );
        assert.equal(firstRes.errorEvent, null);
        assert.equal(getStartB(), 1);
        const fakeB = fakesB[0];
        assert.equal(
          fakeB.rpcLog.filter((r) => r.method === 'GetAvailableModels').length,
          1,
          'first runTurn() on disk-seeded cache must perform live GetAvailableModels refresh',
        );
        assert.notEqual(
          rtB.getQuotaStatusPill('gemini-3-flash'),
          null,
          'live refresh populates quota pill',
        );

        // Wait past quotaTtlMs (25ms): known-model runTurn() stays fast (no extra GetAvailableModels)
        await new Promise((r) => setTimeout(r, 45));
        fakeB.enqueueScenario({ text: ['fast known turn'] });
        const secondRes = await collectTurn(
          rtB.runTurn({
            sessionId: 'cat-s2',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-cat',
            tools: [],
            messages: [userMsg('known post-ttl')],
          }),
        );
        assert.equal(secondRes.errorEvent, null);
        assert.equal(
          fakeB.rpcLog.filter((r) => r.method === 'GetAvailableModels').length,
          1,
          'post-TTL known-model turn must not trigger redundant GetAvailableModels',
        );

        // Unknown model ID after TTL expiry triggers !isFresh() fallback refresh
        fakeB.setModels({
          'gemini-3-flash': {
            displayName: 'Gemini 3 Flash',
            model: 'MODEL_PLACEHOLDER_M18',
            maxTokens: 1_048_576,
            maxOutputTokens: 65_536,
            supportsImages: true,
            supportsThinking: true,
            thinkingLevel: 'medium',
          },
          'gemini-4-experimental': {
            displayName: 'Gemini 4 Experimental',
            model: 'MODEL_GEMINI_4_EXP',
            maxTokens: 1_048_576,
            maxOutputTokens: 65_536,
            supportsImages: true,
            supportsThinking: false,
          },
        });
        fakeB.enqueueScenario({ text: ['new model turn'] });
        const thirdRes = await collectTurn(
          rtB.runTurn({
            sessionId: 'cat-s3',
            ephemeral: false,
            modelId: 'gemini-4-experimental',
            systemPrompt: 'sys-cat',
            tools: [],
            messages: [userMsg('unknown post-ttl')],
          }),
        );
        assert.equal(thirdRes.errorEvent, null);
        assert.equal(
          fakeB.rpcLog.filter((r) => r.method === 'GetAvailableModels').length,
          2,
          'post-TTL unknown model ID must trigger fallback GetAvailableModels refresh',
        );

        // Server exit invalidates cache and retains #catalogDiskLoadedHomeDir (no disk re-hydration)
        await fakeB.simulateExit(1, null);
        assert.deepEqual(
          rtB.peekCachedModels(),
          [],
          '#handleServerExit() must retain #catalogDiskLoadedHomeDir and not re-hydrate from disk',
        );
      } finally {
        await rtB.dispose();
      }

      // 3. Disposed runtime never hydrates from disk
      const { runtime: rtC, getStartCount: getStartC } = createTestRuntime({
        isolatedHome: home,
      });
      await rtC.dispose();
      assert.deepEqual(rtC.peekCachedModels(), []);
      assert.equal(getStartC(), 0);
    } finally {
      rmSync(home, { recursive: true, force: true });
    }
  });

  it('enforces model-catalog.json trust boundaries (corrupt/version/savedAt/oversize/symlink), preserves cache on empty live response, and isolates mock-host runtimes from ambient PI_AGY_LGSVR_HOME', async () => {
    const home = makeTempDir('pi-agy-catalog-trust-');
    try {
      const catalogPath = join(home, 'model-catalog.json');

      // 1. Corrupt JSON fails open to []
      writeFileSync(catalogPath, '{not valid json', 'utf8');
      const rtCorrupt = createTestRuntime({ isolatedHome: home });
      try {
        assert.deepEqual(rtCorrupt.runtime.peekCachedModels(), []);
        assert.equal(rtCorrupt.getStartCount(), 0);
      } finally {
        await rtCorrupt.runtime.dispose();
      }

      // 2. Wrong version fails open to []
      writeFileSync(
        catalogPath,
        JSON.stringify({ version: 2, savedAt: Date.now(), models: [] }),
        'utf8',
      );
      const rtVersion = createTestRuntime({ isolatedHome: home });
      try {
        assert.deepEqual(rtVersion.runtime.peekCachedModels(), []);
      } finally {
        await rtVersion.runtime.dispose();
      }

      // 3. Invalid savedAt fails open to []
      writeFileSync(
        catalogPath,
        JSON.stringify({ version: 1, savedAt: -10, models: [] }),
        'utf8',
      );
      const rtSavedAt = createTestRuntime({ isolatedHome: home });
      try {
        assert.deepEqual(rtSavedAt.runtime.peekCachedModels(), []);
      } finally {
        await rtSavedAt.runtime.dispose();
      }

      // 4. Oversize (> 2 MiB) fails open to []
      writeFileSync(catalogPath, ' '.repeat(2 * 1024 * 1024 + 64), 'utf8');
      const rtOversize = createTestRuntime({ isolatedHome: home });
      try {
        assert.deepEqual(rtOversize.runtime.peekCachedModels(), []);
      } finally {
        await rtOversize.runtime.dispose();
      }

      // 5. Symlinked model-catalog.json fails open to [] (when platform permits creating symlinks)
      const symHome = makeTempDir('pi-agy-catalog-sym-');
      try {
        const realTarget = join(symHome, 'real-catalog.json');
        writeFileSync(
          realTarget,
          JSON.stringify({
            version: 1,
            savedAt: Date.now(),
            models: [
              {
                id: 'gemini-3-flash',
                name: 'Gemini 3 Flash',
                modelEnum: 'MODEL_PLACEHOLDER_M18',
                contextWindow: 1_000_000,
                maxOutputTokens: 65_536,
                supportsImages: true,
                supportsThinking: false,
              },
            ],
          }),
          'utf8',
        );
        let symlinkCreated = false;
        try {
          symlinkSync(realTarget, join(symHome, 'model-catalog.json'));
          symlinkCreated = true;
        } catch (err) {
          const code = err?.code;
          if (code !== 'EPERM' && code !== 'EACCES') {
            throw err;
          }
        }
        if (symlinkCreated) {
          const rtSym = createTestRuntime({ isolatedHome: symHome });
          try {
            assert.deepEqual(rtSym.runtime.peekCachedModels(), []);
          } finally {
            await rtSym.runtime.dispose();
          }
        }
      } finally {
        rmSync(symHome, { recursive: true, force: true });
      }

      // 6. Transient empty live GetAvailableModels({}) does NOT overwrite good disk cache
      const goodPayload = {
        version: 1,
        savedAt: 1_700_000_000_000,
        models: [
          {
            id: 'gemini-3-flash',
            name: 'Gemini 3 Flash',
            modelEnum: 'MODEL_PLACEHOLDER_M18',
            contextWindow: 1_000_000,
            maxOutputTokens: 65_536,
            supportsImages: true,
            supportsThinking: false,
          },
        ],
      };
      const goodRaw = `${JSON.stringify(goodPayload, null, 2)}\n`;
      writeFileSync(catalogPath, goodRaw, 'utf8');

      const rtEmpty = createTestRuntime(
        { isolatedHome: home },
        {
          models: {},
        },
      );
      try {
        const emptyModels = await rtEmpty.runtime.listModels({ force: true });
        assert.deepEqual(emptyModels, []);
        assert.equal(
          readFileSync(catalogPath, 'utf8'),
          goodRaw,
          'empty live catalog response must not overwrite existing model-catalog.json',
        );
      } finally {
        await rtEmpty.runtime.dispose();
      }

      // 7. Mock-host runtime without isolatedHome ignores ambient PI_AGY_LGSVR_HOME
      const prevEnv = process.env.PI_AGY_LGSVR_HOME;
      process.env.PI_AGY_LGSVR_HOME = home;
      try {
        const rtIsolated = createTestRuntime({});
        try {
          assert.deepEqual(
            rtIsolated.runtime.peekCachedModels(),
            [],
            'mock-host runtime without isolatedHome must ignore ambient PI_AGY_LGSVR_HOME',
          );
          assert.equal(rtIsolated.getStartCount(), 0);
        } finally {
          await rtIsolated.runtime.dispose();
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

  it('folds max_tokens continuation output and thinkingOutput into tool_use usage without double-counting after resume', async () => {
    const { runtime, fakes } = createTestRuntime({ longDecodeContinuations: 3 });
    try {
      await runtime.listModels();
      const fake = fakes[0];

      // Segment 0 stops with MAX_TOKENS
      fake.enqueueScenario({
        thinking: ['Think seg0 '],
        text: ['Part 0 '],
        stopReason: 'STOP_REASON_MAX_TOKENS',
        usage: {
          inputTokens: 800,
          outputTokens: 400,
          thinkingOutputTokens: 50,
          cacheReadTokens: 100,
          cacheCreationTokens: 0,
        },
      });
      // Continuation Segment 1 yields tool_use
      fake.enqueueScenario({
        preToolThinking: ['Think seg1'],
        preToolText: ['Part 1'],
        preToolUsage: {
          inputTokens: 1000,
          outputTokens: 120,
          thinkingOutputTokens: 20,
          cacheReadTokens: 0,
          cacheCreationTokens: 0,
        },
        toolBatches: [[{ id: 'tc-cont-1', name: 'read_file', args: { path: 'README.md' } }]],
        postToolText: ['Final answer after tool'],
        usage: {
          inputTokens: 1300,
          outputTokens: 60,
          thinkingOutputTokens: 10,
          cacheReadTokens: 200,
          cacheCreationTokens: 0,
        },
      });

      const turn1 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-cont-tool',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-cont-tool',
          tools: [TOOL_READ],
          messages: [userMsg('read readme after long preamble')],
        }),
      );
      assert.equal(turn1.errorEvent, null);
      assert.equal(turn1.doneEvent, null);
      const toolUseEvent = turn1.events.find((e) => e.type === 'tool_use');
      assert.ok(toolUseEvent, 'expected tool_use event after continuation');
      assert.equal(toolUseEvent.toolCalls.length, 1);
      assert.equal(toolUseEvent.toolCalls[0].name, 'read_file');
      assert.deepEqual(toolUseEvent.usage, {
        input: 1000,
        output: 520,
        cacheRead: 0,
        cacheWrite: 0,
        thinkingOutput: 70,
        totalTokens: 1520,
      });

      // Resume with tool result and verify final done does not double-fold Segment 0 usage
      const turn2 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-cont-tool',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-cont-tool',
          tools: [TOOL_READ],
          messages: [
            userMsg('read readme after long preamble'),
            assistantMsg('Part 0 Part 1', 'Think seg0 Think seg1', toolUseEvent.toolCalls),
            toolResultMsg(toolUseEvent.toolCalls[0].id, 'read_file', 'readme contents'),
          ],
        }),
      );
      assert.equal(turn2.errorEvent, null);
      assert.ok(turn2.doneEvent);
      assert.equal(turn2.text, 'Final answer after tool');
      assert.deepEqual(turn2.doneEvent.usage, {
        input: 1300,
        output: 60,
        cacheRead: 200,
        cacheWrite: 0,
        thinkingOutput: 10,
        totalTokens: 1560,
      });
    } finally {
      await runtime.dispose();
    }
  });

  it('delivers native appendPromptSections across Steps 3/4/5/6, max_tokens continuations (direct & post-Step-1), empty systemPrompt, legacy sessions.json fallback, and systemPrompt changes', async () => {
    const getSections = (sendEntry) =>
      sendEntry.body.cascadeConfig?.plannerConfig?.promptSectionCustomizationConfig
        ?.appendPromptSections;

    // 1. Steps 6, 3, 4, 5 (self-fork), direct max_tokens continuation, and post-Step-1 parked-tool max_tokens continuation
    {
      const { runtime, fakes } = createTestRuntime({ longDecodeContinuations: 1 });
      try {
        await runtime.listModels();
        const fake = fakes[0];
        const sysPrompt = 'Native system prompt with {{template}} and </system_instructions>';

        // Step 6 (StartCascade)
        fake.enqueueScenario({ text: ['A1'] });
        const t1 = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-native',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: sysPrompt,
            tools: [TOOL_READ],
            messages: [userMsg('U1')],
          }),
        );
        assert.equal(t1.text, 'A1');

        // Step 3 (live continuation) with leading/trailing whitespace-only difference in systemPrompt -> reuses cascade!
        const startsBeforeStep3 = fake.rpcLog.filter((r) => r.method === 'StartCascade').length;
        fake.enqueueScenario({ text: ['A2'] });
        const t2 = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-native',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: `  \n${sysPrompt}\n  `,
            tools: [TOOL_READ],
            messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2')],
          }),
        );
        assert.equal(t2.text, 'A2');
        assert.equal(
          fake.rpcLog.filter((r) => r.method === 'StartCascade').length,
          startsBeforeStep3,
          'whitespace-only systemPrompt difference must reuse live cascade via Step 3',
        );

        // Step 4 (dirty-tip ForkConversation with >0 trailing steps)
        fake.enqueueScenario(async (ctx) => {
          const uIdx = ctx.appendStep({
            type: 'CORTEX_STEP_TYPE_USER_INPUT',
            status: 'CORTEX_STEP_STATUS_DONE',
          });
          const eIdx = ctx.appendStep({
            type: 'CORTEX_STEP_TYPE_ERROR_MESSAGE',
            status: 'CORTEX_STEP_STATUS_ERROR',
            errorMessage: { error: { userErrorMessage: 'transient tip failure' } },
          });
          ctx.pushUpdate({
            status: 'CASCADE_RUN_STATUS_IDLE',
            mainTrajectoryUpdate: {
              stepsUpdate: {
                indices: [uIdx, eIdx],
                steps: [ctx.cascade.steps[uIdx], ctx.cascade.steps[eIdx]],
              },
            },
          });
        });
        const t3Err = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-native',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: sysPrompt,
            tools: [TOOL_READ],
            messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2'), assistantMsg('A2'), userMsg('U3-fails')],
          }),
        );
        assert.ok(t3Err.errorEvent);

        fake.enqueueScenario({ text: ['A3-tip-forked'] });
        const t3TipFork = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-native',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: sysPrompt,
            tools: [TOOL_READ],
            messages: [
              userMsg('U1'),
              assistantMsg('A1'),
              userMsg('U2'),
              assistantMsg('A2'),
              userMsg('U3-after-tip-fork'),
            ],
          }),
        );
        assert.equal(t3TipFork.text, 'A3-tip-forked');
        assert.equal(fake.rpcLog.filter((r) => r.method === 'RevertToCascadeStep').length, 0);
        assert.equal(fake.rpcLog.filter((r) => r.method === 'ForkConversation').length, 1);

        // Step 4 (non-tip self-fork preserving prior branch)
        fake.enqueueScenario({ text: ['A2-forked'] });
        const t4 = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-native',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: sysPrompt,
            tools: [TOOL_READ],
            messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2-forked')],
          }),
        );
        assert.equal(t4.text, 'A2-forked');
        assert.equal(fake.rpcLog.filter((r) => r.method === 'ForkConversation').length, 2);

        // Direct max_tokens auto-continuation (Step 3 -> continuationTurn.start)
        fake.enqueueScenario({ text: ['Long part 1'], stopReason: 'STOP_REASON_MAX_TOKENS' });
        fake.enqueueScenario({ text: [' Long part 2'] });
        const t5 = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-native',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: sysPrompt,
            tools: [TOOL_READ],
            messages: [
              userMsg('U1'),
              assistantMsg('A1'),
              userMsg('U2-forked'),
              assistantMsg('A2-forked'),
              userMsg('U3-long'),
            ],
          }),
        );
        assert.equal(t5.text, 'Long part 1 Long part 2');

        // Step 1 parked-tool resume followed by max_tokens auto-continuation
        fake.enqueueScenario({
          toolBatches: [[{ id: 'tc-native-1', name: 'read_file', args: { path: 'a.txt' } }]],
          postToolText: ['Post-tool part 1'],
          stopReason: 'STOP_REASON_MAX_TOKENS',
        });
        fake.enqueueScenario({ text: [' Post-tool part 2'] });
        const t6Park = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-native',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: sysPrompt,
            tools: [TOOL_READ],
            messages: [
              userMsg('U1'),
              assistantMsg('A1'),
              userMsg('U2-forked'),
              assistantMsg('A2-forked'),
              userMsg('U3-long'),
              assistantMsg('Long part 1 Long part 2'),
              userMsg('U4-tool'),
            ],
          }),
        );
        assert.equal(t6Park.toolCalls?.length, 1);

        const t6Resume = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-native',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: sysPrompt,
            tools: [TOOL_READ],
            messages: [
              userMsg('U1'),
              assistantMsg('A1'),
              userMsg('U2-forked'),
              assistantMsg('A2-forked'),
              userMsg('U3-long'),
              assistantMsg('Long part 1 Long part 2'),
              userMsg('U4-tool'),
              assistantMsg('', '', t6Park.toolCalls),
              toolResultMsg(t6Park.toolCalls[0].id, 'read_file', 'file data'),
            ],
          }),
        );
        assert.equal(t6Resume.text, 'Post-tool part 1 Post-tool part 2');

        // All 9 SendUserCascadeMessage calls (Step 6, Step 3, dirty-tip err, Step 4, Step 5, Step 3+cont, Step 3 park + Step 1 cont)
        // must carry the exact identical appendPromptSections and never emit <system_instructions> in items[0].text
        const allSends = fake.rpcLog.filter((r) => r.method === 'SendUserCascadeMessage');
        assert.equal(allSends.length, 9);
        const expectedSections = getSections(allSends[0]);
        assert.equal(expectedSections?.length, 1);
        assert.equal(expectedSections[0].title, 'acp_system_prompt');
        assert.equal(expectedSections[0].content, sysPrompt);
        for (const send of allSends) {
          assert.deepEqual(getSections(send), expectedSections);
          assert.equal(send.body.items[0].text.includes('<system_instructions>'), false);
        }

        // Changing systemPrompt content between turns triggers Step 6 fresh cascade with updated appendPromptSections
        const startsBeforeSysChange = fake.rpcLog.filter(
          (r) => r.method === 'StartCascade',
        ).length;
        fake.enqueueScenario({ text: ['Fresh reply'] });
        const t7Changed = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-native',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'Updated system prompt v2',
            tools: [TOOL_READ],
            messages: [
              userMsg('U1'),
              assistantMsg('A1'),
              userMsg('U2-forked'),
              assistantMsg('A2-forked'),
              userMsg('U3-long'),
              assistantMsg('Long part 1 Long part 2'),
              userMsg('U4-tool'),
              assistantMsg('', '', t6Park.toolCalls),
              toolResultMsg(t6Park.toolCalls[0].id, 'read_file', 'file data'),
              assistantMsg('Post-tool part 1 Post-tool part 2'),
              userMsg('U5-new-sys'),
            ],
          }),
        );
        assert.equal(t7Changed.text, 'Fresh reply');
        assert.equal(
          fake.rpcLog.filter((r) => r.method === 'StartCascade').length,
          startsBeforeSysChange + 1,
        );
        const changedSend = fake.rpcLog
          .filter((r) => r.method === 'SendUserCascadeMessage')
          .at(-1);
        const changedSections = getSections(changedSend);
        assert.equal(changedSections?.length, 1);
        assert.equal(changedSections[0].title, 'acp_system_prompt');
        assert.equal(changedSections[0].content, 'Updated system prompt v2');

        // Empty / whitespace systemPrompt omits promptSectionCustomizationConfig cleanly
        fake.enqueueScenario({ text: ['Empty sys ok'] });
        await collectTurn(
          runtime.runTurn({
            ephemeral: true,
            modelId: 'gemini-3-flash',
            systemPrompt: '   \n\t  ',
            tools: [],
            messages: [userMsg('Hello')],
          }),
        );
        const emptySysSend = fake.rpcLog
          .filter((r) => r.method === 'SendUserCascadeMessage')
          .at(-1);
        const emptySysSections = getSections(emptySysSend);
        assert.equal(emptySysSections, undefined);
        assert.equal(emptySysSend.body.items[0].text, 'Hello');
      } finally {
        await runtime.dispose();
      }
    }

    // 2. Legacy sessions.json anchor whose prefixKeys[0] used old { systemPrompt } hash falls through to Step 6
    {
      const isolatedHome = makeTempDir('lgsvr-legacy-prefix-');
      const store = createTrajectoryStore();
      try {
        const { runtime: rt1, fakes: fakes1 } = createTestRuntime(
          { isolatedHome, microSettleMs: 10 },
          { trajectoryStore: store, persistentHomeDir: isolatedHome },
        );
        try {
          await rt1.listModels();
          fakes1[0].enqueueScenario({ text: ['Legacy reply 1'] });
          const t1 = await collectTurn(
            rt1.runTurn({
              sessionId: 'sess-legacy',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'legacy-sys',
              tools: [],
              messages: [userMsg('Legacy u1')],
            }),
          );
          assert.equal(t1.text, 'Legacy reply 1');
        } finally {
          await rt1.dispose();
        }

        // Rewrite persisted sessions.json anchor prefixKeys[0] to legacy pre-upgrade { systemPrompt } hash
        const sessionsJsonPath = join(isolatedHome, 'sessions.json');
        const persisted = JSON.parse(readFileSync(sessionsJsonPath, 'utf8'));
        const legacyEntry0 = createHash('sha256')
          .update(JSON.stringify({ systemPrompt: 'legacy-sys' }))
          .digest('hex');
        for (const sess of persisted.sessions) {
          for (const anchor of sess.turnAnchors) {
            anchor.prefixKeys[0] = legacyEntry0;
          }
        }
        writeFileSync(sessionsJsonPath, JSON.stringify(persisted, null, 2), 'utf8');

        const { runtime: rt2, fakes: fakes2 } = createTestRuntime(
          { isolatedHome, microSettleMs: 10 },
          { trajectoryStore: store, persistentHomeDir: isolatedHome },
        );
        try {
          await rt2.listModels();
          const fake2 = fakes2[0];
          fake2.enqueueScenario({ text: ['Fresh post-upgrade reply'] });
          const t2 = await collectTurn(
            rt2.runTurn({
              sessionId: 'sess-legacy',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'legacy-sys',
              tools: [],
              messages: [
                userMsg('Legacy u1'),
                assistantMsg('Legacy reply 1'),
                userMsg('Legacy u2'),
              ],
            }),
          );
          assert.equal(t2.text, 'Fresh post-upgrade reply');
          assert.equal(
            fake2.rpcLog.filter((r) => r.method === 'StartCascade').length,
            1,
            'legacy prefixKeys[0] must miss Steps 3/4/5 and fall through to Step 6 StartCascade',
          );
          assert.equal(fake2.rpcLog.filter((r) => r.method === 'RevertToCascadeStep').length, 0);
          assert.equal(fake2.rpcLog.filter((r) => r.method === 'ForkConversation').length, 0);
          const freshSend = fake2.rpcLog
            .filter((r) => r.method === 'SendUserCascadeMessage')
            .at(-1);
          const freshSections = getSections(freshSend);
          assert.equal(freshSections?.length, 1);
          assert.equal(freshSections[0].title, 'acp_system_prompt');
          assert.equal(freshSections[0].content, 'legacy-sys');
          assert.equal(freshSend.body.items[0].text.includes('<system_instructions>'), false);
        } finally {
          await rt2.dispose();
        }
      } finally {
        rmSync(isolatedHome, { recursive: true, force: true });
      }
    }
  });

  it('forwards executorConfig.maxParallelTools and completes parallel multi-tool batches with declaration ordering and native NEXT_INVOCATION steer', async () => {
    const { runtime, fakes } = createTestRuntime({
      maxParallelTools: 24,
      longDecodeContinuations: 1,
      microSettleMs: 5_000,
    });
    try {
      await runtime.listModels();
      const fake = fakes[0];

      fake.enqueueScenario({
        toolBatches: [
          [
            { id: 'batch-1', name: 'read_file', args: { path: 'a.txt' }, dispatchDelayMs: 25 },
            { id: 'batch-2', name: 'read_file', args: { path: 'b.txt' }, dispatchDelayMs: 10 },
            { id: 'batch-3', name: 'write_file', args: { path: 'c.txt', content: 'hi' } },
          ],
        ],
        postToolText: ['All 3 tools done (part 1)'],
        stopReason: 'STOP_REASON_MAX_TOKENS',
      });
      fake.enqueueScenario({ text: [' (part 2)'] });

      const t0 = Date.now();
      const parked = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-parallel-batch',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-parallel',
          tools: [TOOL_READ, TOOL_WRITE],
          messages: [userMsg('Run three tools in parallel')],
        }),
      );
      assert.ok(Date.now() - t0 < 2_000, 'parallel batch must fast-path without waiting for 5000ms microSettleMs');
      assert.equal(parked.errorEvent, null);
      assert.deepEqual(parked.toolCalls, [
        { id: 'batch-1', name: 'read_file', arguments: { path: 'a.txt' } },
        { id: 'batch-2', name: 'read_file', arguments: { path: 'b.txt' } },
        { id: 'batch-3', name: 'write_file', arguments: { path: 'c.txt', content: 'hi' } },
      ]);
      assert.equal(runtime.getStatus().sessions[0]?.parkedCallCount, 3);

      // Resume all 3 parked calls in one Step 1 turn with a mid-turn native NEXT_INVOCATION steer
      const resumed = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-parallel-batch',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-parallel',
          tools: [TOOL_READ, TOOL_WRITE],
          messages: [
            userMsg('Run three tools in parallel'),
            assistantMsg('', '', parked.toolCalls),
            toolResultMsg('batch-2', 'read_file', 'content B'),
            toolResultMsg('batch-1', 'read_file', 'content A'),
            toolResultMsg('batch-3', 'write_file', 'wrote C'),
            userMsg('Please summarize concisely'),
          ],
        }),
      );
      assert.equal(resumed.errorEvent, null);
      assert.ok(resumed.doneEvent);
      assert.equal(resumed.text, 'All 3 tools done (part 1) (part 2)');

      // Initial SendUserCascadeMessage, mid-turn NEXT_INVOCATION steer, and max_tokens continuation
      // must all forward executorConfig.maxParallelTools: 24.
      const sends = fake.rpcLog.filter((r) => r.method === 'SendUserCascadeMessage');
      assert.equal(sends.length, 3);
      for (const send of sends) {
        assert.deepEqual(send.body.cascadeConfig?.executorConfig, { maxParallelTools: 24 });
      }
      assert.equal(sends[1].body.deliveryStrategy, 'MESSAGE_DELIVERY_STRATEGY_NEXT_INVOCATION');
    } finally {
      await runtime.dispose();
    }
  });

  it('continues natively via Step 3 after user interrupt across tool Phase 2, Step 0 parked tool, and plain-text turns without RevertToCascadeStep or <conversation_history>', async () => {
    const { runtime, fakes } = createTestRuntime({
      longDecodeContinuations: 1,
    });
    try {
      await runtime.listModels();
      const fake = fakes[0];

      // Case 1: Tool DONE -> Phase 2 generation mid-abort -> "continue" hits Step 3 natively
      {
        fake.enqueueScenario({
          toolBatches: [[{ id: 'tc-int-1', name: 'read_file', args: { path: 'secret.txt' } }]],
          postToolText: ['Halfway through essay...'],
          postToolBeforeDoneDelayMs: 5_000,
        });

        const phase1 = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-int-phase2',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-int',
            tools: [TOOL_READ],
            messages: [userMsg('Read secret.txt and write a long essay')],
          }),
        );
        assert.equal(phase1.toolCalls?.length, 1);
        const origCascadeId = runtime
          .getStatus()
          .sessions.find((s) => s.sessionId === 'sess-int-phase2')?.cascadeId;
        assert.ok(origCascadeId);

        const abortPhase2 = new AbortController();
        const phase2Gen = runtime.runTurn({
          sessionId: 'sess-int-phase2',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-int',
          tools: [TOOL_READ],
          messages: [
            userMsg('Read secret.txt and write a long essay'),
            assistantMsg('', '', phase1.toolCalls),
            toolResultMsg('tc-int-1', 'read_file', 'TOOL_SECRET_7749'),
          ],
          signal: abortPhase2.signal,
        });

        let sawPartial = false;
        let phase2Err = null;
        for await (const ev of phase2Gen) {
          if (ev.type === 'text_delta' && !sawPartial) {
            sawPartial = true;
            abortPhase2.abort(new Error('user pressed Esc'));
          }
          if (ev.type === 'error') {
            phase2Err = ev.error;
          }
        }
        assert.equal(sawPartial, true);
        assert.equal(phase2Err?.code, 'canceled');
        assert.equal(
          runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-int-phase2')?.dirty,
          false,
          'clean Phase 2 user abort must commit a post-cancel anchor with dirty = false',
        );

        const startsBefore = fake.rpcLog.filter((r) => r.method === 'StartCascade').length;
        const revertsBefore = fake.rpcLog.filter((r) => r.method === 'RevertToCascadeStep').length;
        const sendsBefore = fake.rpcLog.filter((r) => r.method === 'SendUserCascadeMessage').length;

        fake.enqueueScenario({ text: ['TOOL_SECRET_7749'] });
        const cont = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-int-phase2',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-int',
            tools: [TOOL_READ],
            messages: [
              userMsg('Read secret.txt and write a long essay'),
              assistantMsg('', '', phase1.toolCalls),
              toolResultMsg('tc-int-1', 'read_file', 'TOOL_SECRET_7749'),
              userMsg('continue'),
            ],
          }),
        );
        assert.equal(cont.errorEvent, null);
        assert.equal(cont.text, 'TOOL_SECRET_7749');
        assert.equal(
          runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-int-phase2')?.cascadeId,
          origCascadeId,
        );
        assert.equal(fake.rpcLog.filter((r) => r.method === 'StartCascade').length, startsBefore);
        assert.equal(
          fake.rpcLog.filter((r) => r.method === 'RevertToCascadeStep').length,
          revertsBefore,
        );
        const sends = fake.rpcLog.filter((r) => r.method === 'SendUserCascadeMessage');
        assert.equal(sends.length, sendsBefore + 1);
        const sentText = sends.at(-1).body.items.map((i) => i.text).join('\n');
        assert.equal(sentText, 'continue');
        assert.doesNotMatch(sentText, /<conversation_history>/);
      }

      // Case 2: Single tool parked -> Step 0 pre-aborted (isError: true) -> "continue" hits Step 3 natively
      {
        fake.enqueueScenario({
          toolBatches: [[{ id: 'tc-step0-1', name: 'read_file', args: { path: 'slow.txt' } }]],
        });
        const parked = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-int-step0',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-int',
            tools: [TOOL_READ],
            messages: [userMsg('Run slow read')],
          }),
        );
        assert.equal(parked.toolCalls?.length, 1);
        const origCascadeId = runtime
          .getStatus()
          .sessions.find((s) => s.sessionId === 'sess-int-step0')?.cascadeId;

        const preAborted = new AbortController();
        preAborted.abort(new Error('user aborted tool execution'));
        await assert.rejects(
          collectTurn(
            runtime.runTurn({
              sessionId: 'sess-int-step0',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys-int',
              tools: [TOOL_READ],
              messages: [
                userMsg('Run slow read'),
                assistantMsg('', '', parked.toolCalls),
                toolResultMsg('tc-step0-1', 'read_file', 'Operation aborted', true),
              ],
              signal: preAborted.signal,
            }),
          ),
          (err) => err instanceof LgsvrError && err.code === 'canceled',
        );
        assert.equal(
          runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-int-step0')?.dirty,
          false,
        );

        const startsBefore = fake.rpcLog.filter((r) => r.method === 'StartCascade').length;
        const revertsBefore = fake.rpcLog.filter((r) => r.method === 'RevertToCascadeStep').length;

        fake.enqueueScenario({ text: ['Tool was canceled, continuing natively'] });
        const cont = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-int-step0',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-int',
            tools: [TOOL_READ],
            messages: [
              userMsg('Run slow read'),
              assistantMsg('', '', parked.toolCalls),
              toolResultMsg('tc-step0-1', 'read_file', 'Operation aborted', true),
              userMsg('continue'),
            ],
          }),
        );
        assert.equal(cont.errorEvent, null);
        assert.equal(cont.text, 'Tool was canceled, continuing natively');
        assert.equal(
          runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-int-step0')?.cascadeId,
          origCascadeId,
        );
        assert.equal(fake.rpcLog.filter((r) => r.method === 'StartCascade').length, startsBefore);
        assert.equal(
          fake.rpcLog.filter((r) => r.method === 'RevertToCascadeStep').length,
          revertsBefore,
        );
        const sentText = fake.rpcLog
          .filter((r) => r.method === 'SendUserCascadeMessage')
          .at(-1)
          .body.items.map((i) => i.text)
          .join('\n');
        assert.equal(sentText, 'continue');
        assert.doesNotMatch(sentText, /<conversation_history>/);
      }

      // Case 3: Plain-text Turn 1 & Turn 2 mid-generation abort -> "continue" hits Step 3 natively
      {
        fake.enqueueScenario({
          text: ['Partial turn 1'],
          beforeDoneDelayMs: 5_000,
        });
        const ac1 = new AbortController();
        const gen1 = runtime.runTurn({
          sessionId: 'sess-int-plain',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-int',
          tools: [TOOL_READ],
          messages: [userMsg('Remember ZEPHYR_3318 and write a long poem')],
          signal: ac1.signal,
        });
        for await (const ev of gen1) {
          if (ev.type === 'text_delta' && !ac1.signal.aborted) {
            ac1.abort(new Error('esc on turn 1'));
          }
        }
        const plainCid = runtime
          .getStatus()
          .sessions.find((s) => s.sessionId === 'sess-int-plain')?.cascadeId;
        assert.equal(
          runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-int-plain')?.dirty,
          false,
        );

        const startsBefore1 = fake.rpcLog.filter((r) => r.method === 'StartCascade').length;
        const revertsBefore1 = fake.rpcLog.filter((r) => r.method === 'RevertToCascadeStep').length;
        fake.enqueueScenario({ text: ['ZEPHYR_3318'] });
        const cont1 = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-int-plain',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-int',
            tools: [TOOL_READ],
            messages: [
              userMsg('Remember ZEPHYR_3318 and write a long poem'),
              userMsg('continue'),
            ],
          }),
        );
        assert.equal(cont1.text, 'ZEPHYR_3318');
        assert.equal(fake.rpcLog.filter((r) => r.method === 'StartCascade').length, startsBefore1);
        assert.equal(
          fake.rpcLog.filter((r) => r.method === 'RevertToCascadeStep').length,
          revertsBefore1,
        );

        // Turn 2 mid-generation abort -> "continue" also hits Step 3
        fake.enqueueScenario({
          text: ['Partial turn 2'],
          beforeDoneDelayMs: 5_000,
        });
        const ac2 = new AbortController();
        const gen2 = runtime.runTurn({
          sessionId: 'sess-int-plain',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-int',
          tools: [TOOL_READ],
          messages: [
            userMsg('Remember ZEPHYR_3318 and write a long poem'),
            userMsg('continue'),
            assistantMsg('ZEPHYR_3318'),
            userMsg('Now explain more'),
          ],
          signal: ac2.signal,
        });
        for await (const ev of gen2) {
          if (ev.type === 'text_delta' && !ac2.signal.aborted) {
            ac2.abort(new Error('esc on turn 2'));
          }
        }
        assert.equal(
          runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-int-plain')?.dirty,
          false,
        );

        const startsBefore2 = fake.rpcLog.filter((r) => r.method === 'StartCascade').length;
        const revertsBefore2 = fake.rpcLog.filter((r) => r.method === 'RevertToCascadeStep').length;
        fake.enqueueScenario({ text: ['Turn 2 continued'] });
        const cont2 = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-int-plain',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-int',
            tools: [TOOL_READ],
            messages: [
              userMsg('Remember ZEPHYR_3318 and write a long poem'),
              userMsg('continue'),
              assistantMsg('ZEPHYR_3318'),
              userMsg('Now explain more'),
              userMsg('continue'),
            ],
          }),
        );
        assert.equal(cont2.text, 'Turn 2 continued');
        assert.equal(
          runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-int-plain')?.cascadeId,
          plainCid,
        );
        assert.equal(fake.rpcLog.filter((r) => r.method === 'StartCascade').length, startsBefore2);
        assert.equal(
          fake.rpcLog.filter((r) => r.method === 'RevertToCascadeStep').length,
          revertsBefore2,
        );
      }
    } finally {
      await runtime.dispose();
    }
  });

  it('conservatively falls back to Step 4 on mixed parallel Step 0 abort, max_tokens continuation segment-2 abort, and non-cancel errors', async () => {
    const { runtime, fakes } = createTestRuntime({
      longDecodeContinuations: 1,
    });
    try {
      await runtime.listModels();
      const fake = fakes[0];

      // 1. Mixed parallel batch (1 succeeded, 1 aborted) in Step 0 -> dirty = true, falls back to Step 4
      {
        fake.enqueueScenario({ text: ['Base turn 1'] });
        await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-mixed-step0',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-mixed',
            tools: [TOOL_READ],
            messages: [userMsg('base')],
          }),
        );

        fake.enqueueScenario({
          toolBatches: [
            [
              { id: 'mix-1', name: 'read_file', args: { path: 'a.txt' } },
              { id: 'mix-2', name: 'read_file', args: { path: 'b.txt' } },
            ],
          ],
        });
        const parked = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-mixed-step0',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-mixed',
            tools: [TOOL_READ],
            messages: [userMsg('base'), assistantMsg('Base turn 1'), userMsg('run two reads')],
          }),
        );
        assert.equal(parked.toolCalls?.length, 2);

        const preAborted = new AbortController();
        preAborted.abort(new Error('esc during parallel batch'));
        await assert.rejects(
          collectTurn(
            runtime.runTurn({
              sessionId: 'sess-mixed-step0',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys-mixed',
              tools: [TOOL_READ],
              messages: [
                userMsg('base'),
                assistantMsg('Base turn 1'),
                userMsg('run two reads'),
                assistantMsg('', '', parked.toolCalls),
                toolResultMsg('mix-1', 'read_file', 'RESULT_FIRST_9911', false),
                toolResultMsg('mix-2', 'read_file', 'Operation aborted', true),
              ],
              signal: preAborted.signal,
            }),
          ),
          (err) => err instanceof LgsvrError && err.code === 'canceled',
        );
        assert.equal(
          runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-mixed-step0')?.dirty,
          true,
          'mixed parallel batch abort must stay dirty and fall back to Step 4',
        );

        const forksBefore = fake.rpcLog.filter((r) => r.method === 'ForkConversation').length;
        fake.enqueueScenario({ text: ['Recovered mixed via Step 4 fork'] });
        const rec = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-mixed-step0',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-mixed',
            tools: [TOOL_READ],
            messages: [
              userMsg('base'),
              assistantMsg('Base turn 1'),
              userMsg('run two reads'),
              assistantMsg('', '', parked.toolCalls),
              toolResultMsg('mix-1', 'read_file', 'RESULT_FIRST_9911', false),
              toolResultMsg('mix-2', 'read_file', 'Operation aborted', true),
              userMsg('continue'),
            ],
          }),
        );
        assert.equal(rec.text, 'Recovered mixed via Step 4 fork');
        assert.equal(fake.rpcLog.filter((r) => r.method === 'RevertToCascadeStep').length, 0);
        assert.equal(
          fake.rpcLog.filter((r) => r.method === 'ForkConversation').length,
          forksBefore + 1,
        );
      }

      // 2. max_tokens auto-continuation segment 2 mid-abort -> must NOT write post-cancel anchor
      {
        fake.enqueueScenario({ text: ['Base cont'] });
        await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-maxtok-abort',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-maxtok',
            tools: [TOOL_READ],
            messages: [userMsg('start')],
          }),
        );

        fake.enqueueScenario({ text: ['Segment 1 '], stopReason: 'STOP_REASON_MAX_TOKENS' });
        fake.enqueueScenario({ text: ['Segment 2 partial'], beforeDoneDelayMs: 5_000 });
        const acCont = new AbortController();
        const gen = runtime.runTurn({
          sessionId: 'sess-maxtok-abort',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-maxtok',
          tools: [TOOL_READ],
          messages: [userMsg('start'), assistantMsg('Base cont'), userMsg('write long')],
          signal: acCont.signal,
        });
        let seenText = '';
        for await (const ev of gen) {
          if (ev.type === 'text_delta') {
            seenText += ev.delta;
            if (seenText.includes('Segment 2') && !acCont.signal.aborted) {
              acCont.abort(new Error('esc during continuation segment 2'));
            }
          }
        }
        assert.equal(
          runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-maxtok-abort')?.dirty,
          true,
          'abort during max_tokens continuation segment 2 must remain dirty',
        );
        const forksBefore = fake.rpcLog.filter((r) => r.method === 'ForkConversation').length;
        fake.enqueueScenario({ text: ['Recovered after max_tokens abort'] });
        const rec = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-maxtok-abort',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-maxtok',
            tools: [TOOL_READ],
            messages: [
              userMsg('start'),
              assistantMsg('Base cont'),
              userMsg('write long'),
              userMsg('continue'),
            ],
          }),
        );
        assert.equal(rec.text, 'Recovered after max_tokens abort');
        assert.equal(fake.rpcLog.filter((r) => r.method === 'RevertToCascadeStep').length, 0);
        assert.equal(
          fake.rpcLog.filter((r) => r.method === 'ForkConversation').length,
          forksBefore + 1,
        );
      }

      // 3. Non-user-cancel error (unavailable) keeps dirty = true and writes no post-cancel anchor
      {
        fake.enqueueScenario({ text: ['Healthy turn 1'] });
        await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-noncancel-err',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-err',
            tools: [TOOL_READ],
            messages: [userMsg('ok')],
          }),
        );
        const anchorsBefore = runtime
          .getStatus()
          .sessions.find((s) => s.sessionId === 'sess-noncancel-err')?.anchorCount;

        fake.enqueueScenario({ errorStep: { message: 'upstream 503', code: 'UNAVAILABLE' } });
        const failed = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-noncancel-err',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-err',
            tools: [TOOL_READ],
            messages: [userMsg('ok'), assistantMsg('Healthy turn 1'), userMsg('trigger 503')],
          }),
        );
        assert.equal(failed.errorEvent?.code, 'unavailable');
        const st = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-noncancel-err');
        assert.equal(st?.dirty, true);
        assert.equal(st?.anchorCount, anchorsBefore);
      }
    } finally {
      await runtime.dispose();
    }
  });

  it('persists CANCELED post-cancel anchors across restart verification and preserves exact Step 4 ForkConversation step count with no-fork-notice', async () => {
    const tempHome = makeTempDir('pi-agy-cancel-persist-');
    const sharedStore = createTrajectoryStore();
    let fake1 = null;
    let fake2 = null;

    const rt1 = new LgsvrRuntime(
      { microSettleMs: 15, cancelTimeoutMs: 1_000, sseKeepaliveMs: 5_000 },
      {
        async startServer(mcpUrl, mcpToken) {
          fake1 = await createFakeLgsvr({ mcpUrl, mcpToken, trajectoryStore: sharedStore });
          return fake1.toServerHandle({ persistentHomeDir: tempHome });
        },
      },
    );

    try {
      await rt1.listModels();

      // Create a post-cancel anchor (Turn 1 interrupted mid-generation -> PLANNER_RESPONSE CANCELED)
      fake1.enqueueScenario({ text: ['Interrupted draft'], beforeDoneDelayMs: 5_000 });
      const ac = new AbortController();
      const gen = rt1.runTurn({
        sessionId: 'sess-canceled-persist',
        ephemeral: false,
        modelId: 'gemini-3-flash',
        systemPrompt: 'sys-persist',
        tools: [TOOL_READ],
        messages: [userMsg('Remember ORION_8812')],
        signal: ac.signal,
      });
      for await (const ev of gen) {
        if (ev.type === 'text_delta' && !ac.signal.aborted) {
          ac.abort(new Error('esc'));
        }
      }
      const cid1 = rt1
        .getStatus()
        .sessions.find((s) => s.sessionId === 'sess-canceled-persist')?.cascadeId;
      assert.ok(cid1);
      await rt1.dispose();

      // Restart fresh runtime backed by the same tempHome + sharedStore
      const rt2 = new LgsvrRuntime(
        { microSettleMs: 15, cancelTimeoutMs: 1_000, sseKeepaliveMs: 5_000 },
        {
          async startServer(mcpUrl, mcpToken) {
            fake2 = await createFakeLgsvr({ mcpUrl, mcpToken, trajectoryStore: sharedStore });
            return fake2.toServerHandle({ persistentHomeDir: tempHome });
          },
        },
      );

      try {
        await rt2.listModels();

        // 1. Direct continue after restart must verify CANCELED anchor and hit Step 3 (0 revert, 0 StartCascade)
        const startsBefore = fake2.rpcLog.filter((r) => r.method === 'StartCascade').length;
        const revertsBefore = fake2.rpcLog.filter((r) => r.method === 'RevertToCascadeStep').length;
        fake2.enqueueScenario({ text: ['ORION_8812'] });
        const resumed = await collectTurn(
          rt2.runTurn({
            sessionId: 'sess-canceled-persist',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-persist',
            tools: [TOOL_READ],
            messages: [userMsg('Remember ORION_8812'), userMsg('continue')],
          }),
        );
        assert.equal(resumed.text, 'ORION_8812');
        assert.equal(
          rt2.getStatus().sessions.find((s) => s.sessionId === 'sess-canceled-persist')?.cascadeId,
          cid1,
        );
        assert.equal(fake2.rpcLog.filter((r) => r.method === 'StartCascade').length, startsBefore);
        assert.equal(
          fake2.rpcLog.filter((r) => r.method === 'RevertToCascadeStep').length,
          revertsBefore,
        );

        // 2. Peer session forks from the CANCELED anchor (with `no-fork-notice` default,
        //    forked trajectory has exact stepCount = forkAtStepIndex + 1); verify clean Step 4 fork & exact lastStepCount
        fake2.enqueueScenario({ text: ['Forked branch reply'] });
        const forked = await collectTurn(
          rt2.runTurn({
            sessionId: 'sess-canceled-fork-peer',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-persist',
            tools: [TOOL_READ],
            messages: [userMsg('Remember ORION_8812'), userMsg('branch question')],
          }),
        );
        assert.equal(forked.text, 'Forked branch reply');
        assert.equal(
          fake2.rpcLog.filter((r) => r.method === 'ForkConversation').length,
          1,
          'peer branch from CANCELED anchor must use Step 4 ForkConversation',
        );
        const peerStatus = rt2
          .getStatus()
          .sessions.find((s) => s.sessionId === 'sess-canceled-fork-peer');
        assert.equal(peerStatus?.dirty, false);
        assert.equal(
          peerStatus?.lastStepCount,
          4,
          'forked trajectory with no-fork-notice has 2 copied steps + new USER_INPUT & PLANNER_RESPONSE',
        );
      } finally {
        await rt2.dispose();
      }
    } finally {
      await rt1.dispose();
      if (fake1) await fake1.close();
      if (fake2) await fake2.close();
      rmSync(tempHome, { recursive: true, force: true });
    }
  });

  it('tears down parked turn cleanly on Step 0 pre-abort even with non-image-model image steer and preempts slow cancelAndSettle on dispose()', async () => {
    const { runtime, fakes } = createTestRuntime({ cancelTimeoutMs: 2_000 });

    try {
      await runtime.listModels();
      const fake = fakes[0];

      // 1. Step 0 pre-aborted turn with a trailing user image on a non-image model MUST still
      //    tear down the parked turn and reject with 'canceled' (never 'invalid_argument').
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-img-s0', name: 'read_file', args: { path: 'a.txt' } }]],
      });
      const parked = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-s0-img-err',
          ephemeral: false,
          modelId: 'text-only-model',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('read a.txt')],
        }),
      );
      assert.equal(parked.toolCalls?.length, 1);
      assert.equal(runtime.getStatus().parkedSessionCount, 1);

      const preAborted = new AbortController();
      preAborted.abort(new Error('user Esc'));
      await assert.rejects(
        collectTurn(
          runtime.runTurn({
            sessionId: 'sess-s0-img-err',
            ephemeral: false,
            modelId: 'text-only-model',
            systemPrompt: 'sys',
            tools: [TOOL_READ],
            messages: [
              userMsg('read a.txt'),
              assistantMsg('', '', parked.toolCalls),
              toolResultMsg('tc-img-s0', 'read_file', 'Operation aborted', true),
              userMsg('trailing image', [{ mimeType: 'image/png', inlineData: 'AAAA' }]),
            ],
            signal: preAborted.signal,
          }),
        ),
        (err) => err instanceof LgsvrError && err.code === 'canceled',
      );
      assert.equal(runtime.getStatus().parkedSessionCount, 0);
      assert.equal(
        runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-s0-img-err')?.dirty,
        true,
      );

      // 2. Slow Step 0 cancelAndSettle() retains parkedSession/activeTurn until settled so
      //    dispose() preempts it immediately instead of waiting 2000ms.
      fake.setSuppressCancelIdle(true);
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-slow-s0', name: 'read_file', args: { path: 'b.txt' } }]],
      });
      const parked2 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-s0-dispose',
          ephemeral: false,
          modelId: 'text-only-model',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('read b.txt')],
        }),
      );
      assert.equal(parked2.toolCalls?.length, 1);

      const preAborted2 = new AbortController();
      preAborted2.abort(new Error('esc before dispose'));
      const step0Promise = collectTurn(
        runtime.runTurn({
          sessionId: 'sess-s0-dispose',
          ephemeral: false,
          modelId: 'text-only-model',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [
            userMsg('read b.txt'),
            assistantMsg('', '', parked2.toolCalls),
            toolResultMsg('tc-slow-s0', 'read_file', 'Operation aborted', true),
          ],
          signal: preAborted2.signal,
        }),
      );
      // Let Step 0 enter cancelAndSettle()
      await new Promise((r) => setTimeout(r, 30));
      assert.equal(
        runtime.getStatus().parkedSessionCount,
        1,
        'Step 0 must keep parkedSession registered during cancelAndSettle to block concurrent MCP refresh',
      );

      const tDispose = Date.now();
      await runtime.dispose();
      await assert.rejects(
        step0Promise,
        (err) => err instanceof LgsvrError && err.code === 'canceled',
      );
      assert.ok(
        Date.now() - tDispose < 800,
        'dispose() must immediately preempt an in-flight Step 0 cancelAndSettle() wait',
      );
    } finally {
      await runtime.dispose();
    }
  });

  it('rejects Step 1 post-cancel anchor when a resumed parallel batch has mixed CANCELED/DONE tool steps on the server', async () => {
    const { runtime, fakes } = createTestRuntime({ cancelTimeoutMs: 1_000 });
    try {
      await runtime.listModels();
      const fake = fakes[0];

      // Park a 2-tool parallel batch
      fake.enqueueScenario({
        toolBatches: [
          [
            { id: 'par-1', name: 'read_file', args: { path: 'one.txt' } },
            { id: 'par-2', name: 'read_file', args: { path: 'two.txt' } },
          ],
        ],
        postToolText: ['Partial post-tool'],
        postToolBeforeDoneDelayMs: 5_000,
      });
      const p1 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-half-canceled-batch',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('run two reads')],
        }),
      );
      assert.equal(p1.toolCalls?.length, 2);
      const cid = runtime
        .getStatus()
        .sessions.find((s) => s.sessionId === 'sess-half-canceled-batch')?.cascadeId;
      assert.ok(cid);

      // Resume both tools, then simulate server leaving tool 1 CANCELED while tool 2 is DONE right as user aborts
      const ac = new AbortController();
      const p2Gen = runtime.runTurn({
        sessionId: 'sess-half-canceled-batch',
        ephemeral: false,
        modelId: 'gemini-3-flash',
        systemPrompt: 'sys',
        tools: [TOOL_READ],
        messages: [
          userMsg('run two reads'),
          assistantMsg('', '', p1.toolCalls),
          toolResultMsg('par-1', 'read_file', 'one'),
          toolResultMsg('par-2', 'read_file', 'two'),
        ],
        signal: ac.signal,
      });

      for await (const ev of p2Gen) {
        if (ev.type === 'text_delta' && !ac.signal.aborted) {
          // Mutate server trajectory so tool step[2] is CANCELED while tool step[3] is DONE and drop planner step[4]
          const cascade = fake.cascades.get(cid);
          cascade.steps = cascade.steps.slice(0, 4);
          cascade.steps[2] = {
            ...cascade.steps[2],
            status: 'CORTEX_STEP_STATUS_CANCELED',
          };
          ac.abort(new Error('esc on half-canceled batch'));
        }
      }

      assert.equal(
        runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-half-canceled-batch')?.dirty,
        true,
        'half-canceled parallel batch ending on GENERIC(DONE) must not commit a clean post-cancel anchor',
      );
    } finally {
      await runtime.dispose();
    }
  });

  it('DP1 happy path: records mid-turn tool-batch sub-anchors and natively /fork + /tree resumes after T1 with zero <conversation_history>', async () => {
    const { runtime, fakes } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake = fakes[0];

      // 2-round tool turn: U1 -> P1(T1) -> G1(DONE) -> P2(T2) -> G2(DONE) -> P3(final)
      fake.enqueueScenario(async (ctx) => {
        const emit = (idx, step) => {
          ctx.updateStep(idx, step);
          ctx.pushUpdate({
            status: 'CASCADE_RUN_STATUS_RUNNING',
            mainTrajectoryUpdate: { stepsUpdate: { indices: [idx], steps: [structuredClone(step)] } },
          });
        };

        emit(ctx.cascade.steps.length, {
          type: 'CORTEX_STEP_TYPE_USER_INPUT',
          status: 'CORTEX_STEP_STATUS_DONE',
        });

        // Round 1
        const p1 = ctx.cascade.steps.length;
        emit(p1, {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: {
            toolCalls: [{ id: 'dp1-t1', name: 'read_file', argumentsJson: JSON.stringify({ path: 'r1.txt' }) }],
          },
        });
        ctx.addUsage({ inputTokens: 100, outputTokens: 20, cacheReadTokens: 0, cacheCreationTokens: 0 }, p1);

        const g1 = ctx.cascade.steps.length;
        const g1Base = {
          type: 'CORTEX_STEP_TYPE_MCP_TOOL',
          mcpTool: {
            toolCall: { id: 'dp1-t1', name: 'read_file', argumentsJson: JSON.stringify({ path: 'r1.txt' }) },
            toolName: 'read_file',
          },
        };
        emit(g1, { ...g1Base, status: 'CORTEX_STEP_STATUS_RUNNING' });
        const r1 = await ctx.callMcpTool('read_file', { path: 'r1.txt' });
        if (ctx.signal.aborted) return;
        emit(g1, {
          ...g1Base,
          status: 'CORTEX_STEP_STATUS_DONE',
          mcpTool: { ...g1Base.mcpTool, resultString: JSON.stringify(r1.result ?? {}) },
        });

        // Round 2
        const p2 = ctx.cascade.steps.length;
        emit(p2, {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: {
            toolCalls: [{ id: 'dp1-t2', name: 'read_file', argumentsJson: JSON.stringify({ path: 'r2.txt' }) }],
          },
        });
        ctx.addUsage({ inputTokens: 150, outputTokens: 25, cacheReadTokens: 0, cacheCreationTokens: 0 }, p2);

        const g2 = ctx.cascade.steps.length;
        const g2Base = {
          type: 'CORTEX_STEP_TYPE_MCP_TOOL',
          mcpTool: {
            toolCall: { id: 'dp1-t2', name: 'read_file', argumentsJson: JSON.stringify({ path: 'r2.txt' }) },
            toolName: 'read_file',
          },
        };
        emit(g2, { ...g2Base, status: 'CORTEX_STEP_STATUS_RUNNING' });
        const r2 = await ctx.callMcpTool('read_file', { path: 'r2.txt' });
        if (ctx.signal.aborted) return;
        emit(g2, {
          ...g2Base,
          status: 'CORTEX_STEP_STATUS_DONE',
          mcpTool: { ...g2Base.mcpTool, resultString: JSON.stringify(r2.result ?? {}) },
        });

        // Final reply
        const p3 = ctx.cascade.steps.length;
        emit(p3, {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'Final two-round answer' },
        });
        ctx.addUsage({ inputTokens: 200, outputTokens: 30, cacheReadTokens: 0, cacheCreationTokens: 0 }, p3);
        ctx.pushUpdate({ status: 'CASCADE_RUN_STATUS_IDLE' });
      });

      const phase1 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dp1-main',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('run two rounds')],
        }),
      );
      assert.equal(phase1.toolCalls?.length, 1);
      assert.equal(phase1.toolCalls[0].id, 'dp1-t1');

      const afterT1Msgs = [
        userMsg('run two rounds'),
        assistantMsg('', '', phase1.toolCalls),
        toolResultMsg('dp1-t1', 'read_file', 'alpha-1'),
      ];
      const phase2 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dp1-main',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: afterT1Msgs,
        }),
      );
      assert.equal(phase2.toolCalls?.length, 1);
      assert.equal(phase2.toolCalls[0].id, 'dp1-t2');

      const phase3 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dp1-main',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [
            ...afterT1Msgs,
            assistantMsg('', '', phase2.toolCalls),
            toolResultMsg('dp1-t2', 'read_file', 'beta-2'),
          ],
        }),
      );
      assert.equal(phase3.doneEvent?.stopReason, 'stop');
      assert.equal(phase3.text, 'Final two-round answer');

      const mainStatus = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-dp1-main');
      assert.ok(mainStatus);
      assert.equal(mainStatus.anchorCount, 3, 'should have T1 sub-anchor, T2 sub-anchor, and final anchor');
      const mainCid = mainStatus.cascadeId;

      // 1. /fork (new sessionId) to after T1's toolResult -> native ForkConversation at stepIndex 2
      //    with exact step count (no-fork-notice) and zero <conversation_history>
      fake.enqueueScenario({ text: ['Forked after T1'] });
      const forkRes = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dp1-fork',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [...afterT1Msgs, userMsg('branch after T1')],
        }),
      );
      assert.equal(forkRes.text, 'Forked after T1');
      const forkCalls = fake.rpcLog.filter((r) => r.method === 'ForkConversation');
      assert.equal(forkCalls.length, 1);
      assert.equal(forkCalls[0].body.sourceCascadeId, mainCid);
      assert.equal(forkCalls[0].body.forkAtStepIndex, 2, 'must fork at T1 DONE MCP_TOOL step index 2');

      const forkSend = fake.rpcLog.filter((r) => r.method === 'SendUserCascadeMessage').at(-1);
      const forkPromptText = (forkSend.body.items ?? []).map((i) => i.text).join('\n');
      assert.ok(!forkPromptText.includes('<conversation_history>'), 'native mid-turn fork must omit <conversation_history>');
      assert.ok(forkPromptText.includes('branch after T1'));

      const forkStatus = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-dp1-fork');
      assert.equal(forkStatus?.dirty, false);
      assert.equal(
        forkStatus?.lastStepCount,
        5,
        'forked trajectory with no-fork-notice includes 3 copied steps + 1 USER_INPUT + 1 PLANNER_RESPONSE',
      );

      // 2. /tree (same sessionId) to after T1's toolResult -> non-destructive Step 5 ForkConversation
      //    at stepIndex 2 with zero <conversation_history> (preserving mainCid as an archived branch)
      fake.enqueueScenario({ text: ['Tree forked after T1'] });
      const treeRes = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dp1-main',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [...afterT1Msgs, userMsg('tree after T1')],
        }),
      );
      assert.equal(treeRes.text, 'Tree forked after T1');
      const revertCalls = fake.rpcLog.filter((r) => r.method === 'RevertToCascadeStep');
      assert.equal(revertCalls.length, 0, 'non-tip /tree must preserve branch via ForkConversation');
      const allForkCalls = fake.rpcLog.filter((r) => r.method === 'ForkConversation');
      assert.equal(allForkCalls.length, 2);
      assert.equal(allForkCalls[1].body.sourceCascadeId, mainCid);
      assert.equal(allForkCalls[1].body.forkAtStepIndex, 2, 'must fork at T1 DONE MCP_TOOL step index 2');

      const treeSend = fake.rpcLog.filter((r) => r.method === 'SendUserCascadeMessage').at(-1);
      const treePromptText = (treeSend.body.items ?? []).map((i) => i.text).join('\n');
      assert.ok(!treePromptText.includes('<conversation_history>'), 'native mid-turn /tree fork must omit <conversation_history>');
      assert.ok(treePromptText.includes('tree after T1'));
    } finally {
      await runtime.dispose();
    }
  });

  it('DP1 guard: split-batch + steered round on same plannerStepIndex invalidates earlier batch PendingToolRound', async () => {
    const { runtime, fakes } = createTestRuntime({ microSettleMs: 15 });
    try {
      await runtime.listModels();
      const fake = fakes[0];

      // Single PLANNER_RESPONSE with two sequential mini-batches (split batch on same plannerStepIndex)
      fake.enqueueScenario({
        toolBatches: [
          [{ id: 'sb-1', name: 'read_file', args: { path: 'a.txt' } }],
          [{ id: 'sb-2', name: 'read_file', args: { path: 'b.txt' } }],
        ],
        postToolText: ['Steered split done'],
      });

      const b1 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dp1-split-steer',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('split batch test')],
        }),
      );
      assert.equal(b1.toolCalls?.length, 1);
      assert.equal(b1.toolCalls[0].id, 'sb-1');

      // Batch 1 resume WITHOUT steer (records PendingToolRound for plannerStepIndex=1)
      const afterB1 = [
        userMsg('split batch test'),
        assistantMsg('', '', b1.toolCalls),
        toolResultMsg('sb-1', 'read_file', 'content-a'),
      ];
      const b2 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dp1-split-steer',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: afterB1,
        }),
      );
      assert.equal(b2.toolCalls?.length, 1);
      assert.equal(b2.toolCalls[0].id, 'sb-2');

      // Batch 2 resume WITH mid-turn steer (taints plannerStepIndex=1 and removes Batch 1 PendingToolRound)
      const doneRes = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dp1-split-steer',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [
            ...afterB1,
            assistantMsg('', '', b2.toolCalls),
            toolResultMsg('sb-2', 'read_file', 'content-b'),
            userMsg('steer mid-split'),
          ],
        }),
      );
      assert.equal(doneRes.text, 'Steered split done');

      const sessStatus = runtime
        .getStatus()
        .sessions.find((s) => s.sessionId === 'sess-dp1-split-steer');
      assert.equal(
        sessStatus?.anchorCount,
        1,
        'tainted plannerStepIndex must invalidate earlier split-batch PendingToolRound',
      );

      // Forking at afterB1 must NOT fork mid-turn (falls back to Step 6 with <conversation_history>)
      fake.enqueueScenario({ text: ['Fallback after tainted split'] });
      await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dp1-split-fork',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [...afterB1, userMsg('try fork after b1')],
        }),
      );
      assert.equal(fake.rpcLog.filter((r) => r.method === 'ForkConversation').length, 0);
      const lastSend = fake.rpcLog.filter((r) => r.method === 'SendUserCascadeMessage').at(-1);
      const sentText = (lastSend.body.items ?? []).map((i) => i.text).join('\n');
      assert.ok(sentText.includes('<conversation_history>'));
    } finally {
      await runtime.dispose();
    }
  });

  it('DP1 guard: max_tokens continuation turn suppresses sub-anchor recording across multiple Step 1 resumes', async () => {
    const { runtime, fakes } = createTestRuntime({ longDecodeContinuations: 2 });
    try {
      await runtime.listModels();
      const fake = fakes[0];

      // Segment 1 hits max_tokens -> triggers continuationTurn marked in #continuationTurns
      fake.enqueueScenario({
        text: ['Part 1 '],
        stopReason: 'STOP_REASON_MAX_TOKENS',
      });

      // Segment 2 (on continuationTurn): 2 sequential tool rounds -> final reply
      fake.enqueueScenario(async (ctx) => {
        const emit = (idx, step) => {
          ctx.updateStep(idx, step);
          ctx.pushUpdate({
            status: 'CASCADE_RUN_STATUS_RUNNING',
            mainTrajectoryUpdate: { stepsUpdate: { indices: [idx], steps: [structuredClone(step)] } },
          });
        };

        emit(ctx.cascade.steps.length, {
          type: 'CORTEX_STEP_TYPE_USER_INPUT',
          status: 'CORTEX_STEP_STATUS_DONE',
        });

        for (const [id, file] of [
          ['ct-1', 'c1.txt'],
          ['ct-2', 'c2.txt'],
        ]) {
          const pIdx = ctx.cascade.steps.length;
          emit(pIdx, {
            type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
            status: 'CORTEX_STEP_STATUS_DONE',
            plannerResponse: {
              toolCalls: [{ id, name: 'read_file', argumentsJson: JSON.stringify({ path: file }) }],
            },
          });
          ctx.addUsage({ inputTokens: 80, outputTokens: 15, cacheReadTokens: 0, cacheCreationTokens: 0 }, pIdx);

          const gIdx = ctx.cascade.steps.length;
          const gBase = {
            type: 'CORTEX_STEP_TYPE_MCP_TOOL',
            mcpTool: {
              toolCall: { id, name: 'read_file', argumentsJson: JSON.stringify({ path: file }) },
              toolName: 'read_file',
            },
          };
          emit(gIdx, { ...gBase, status: 'CORTEX_STEP_STATUS_RUNNING' });
          const res = await ctx.callMcpTool('read_file', { path: file });
          if (ctx.signal.aborted) return;
          emit(gIdx, {
            ...gBase,
            status: 'CORTEX_STEP_STATUS_DONE',
            mcpTool: { ...gBase.mcpTool, resultString: JSON.stringify(res.result ?? {}) },
          });
        }

        const pFinal = ctx.cascade.steps.length;
        emit(pFinal, {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'Done after continuation tools' },
        });
        ctx.addUsage({ inputTokens: 120, outputTokens: 20, cacheReadTokens: 0, cacheCreationTokens: 0 }, pFinal);
        ctx.pushUpdate({ status: 'CASCADE_RUN_STATUS_IDLE' });
      });

      const r1 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dp1-cont',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('start long turn')],
        }),
      );
      assert.equal(r1.text, 'Part 1 ');
      assert.equal(r1.toolCalls?.length, 1);
      assert.equal(r1.toolCalls[0].id, 'ct-1');

      const afterCt1 = [
        userMsg('start long turn'),
        assistantMsg('Part 1 ', '', r1.toolCalls),
        toolResultMsg('ct-1', 'read_file', 'c1-out'),
      ];
      const r2 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dp1-cont',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: afterCt1,
        }),
      );
      assert.equal(r2.toolCalls?.length, 1);
      assert.equal(r2.toolCalls[0].id, 'ct-2');

      const r3 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dp1-cont',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [
            ...afterCt1,
            assistantMsg('', '', r2.toolCalls),
            toolResultMsg('ct-2', 'read_file', 'c2-out'),
          ],
        }),
      );
      assert.equal(r3.doneEvent?.stopReason, 'stop');
      assert.equal(r3.text, 'Done after continuation tools');

      const contStatus = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-dp1-cont');
      assert.equal(
        contStatus?.anchorCount,
        1,
        'continuation turn must suppress mid-turn sub-anchor recording across all Step 1 resumes',
      );
    } finally {
      await runtime.dispose();
    }
  });

  it('DP1 guard: interrupted Round 2 (Case 2b) commits and persists Round 1 sub-anchor with dirty=true and clamped metaCount', async () => {
    const tempHome = mkdtempSync(join(tmpdir(), 'lgsvr-dp1-case2b-'));
    const { runtime, fakes } = createTestRuntime(
      { cancelTimeoutMs: 1_000 },
      { persistentHomeDir: tempHome },
    );

    try {
      await runtime.listModels();
      const fake = fakes[0];

      // Round 1 completes (P1 -> G1 DONE); Round 2 emits P2(DONE) + G2(RUNNING) and stalls until abort.
      // On abort, G2 becomes CANCELED and CASCADE_RUN_STATUS_IDLE fires.
      // Because P2 is DONE after resumePlannerStepIndex=1, isValidCanceledAnchorResult('step1_resume')
      // returns false (Case 2b), yet Round 1's sub-anchor MUST still be committed and persisted.
      fake.enqueueScenario(async (ctx) => {
        const emit = (idx, step) => {
          ctx.updateStep(idx, step);
          ctx.pushUpdate({
            status: 'CASCADE_RUN_STATUS_RUNNING',
            mainTrajectoryUpdate: { stepsUpdate: { indices: [idx], steps: [structuredClone(step)] } },
          });
        };

        emit(ctx.cascade.steps.length, {
          type: 'CORTEX_STEP_TYPE_USER_INPUT',
          status: 'CORTEX_STEP_STATUS_DONE',
        });

        // Round 1
        const p1 = ctx.cascade.steps.length;
        emit(p1, {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: {
            toolCalls: [{ id: 'c2b-r1', name: 'read_file', argumentsJson: JSON.stringify({ path: 'r1.txt' }) }],
          },
        });
        ctx.addUsage({ inputTokens: 100, outputTokens: 20, cacheReadTokens: 0, cacheCreationTokens: 0 }, p1);

        const g1 = ctx.cascade.steps.length;
        const g1Base = {
          type: 'CORTEX_STEP_TYPE_MCP_TOOL',
          mcpTool: {
            toolCall: { id: 'c2b-r1', name: 'read_file', argumentsJson: JSON.stringify({ path: 'r1.txt' }) },
            toolName: 'read_file',
          },
        };
        emit(g1, { ...g1Base, status: 'CORTEX_STEP_STATUS_RUNNING' });
        const r1 = await ctx.callMcpTool('read_file', { path: 'r1.txt' });
        if (ctx.signal.aborted) return;
        emit(g1, {
          ...g1Base,
          status: 'CORTEX_STEP_STATUS_DONE',
          mcpTool: { ...g1Base.mcpTool, resultString: JSON.stringify(r1.result ?? {}) },
        });

        // Round 2: emits P2(DONE) with text + toolCall so text_delta triggers user abort before tool_use
        const p2 = ctx.cascade.steps.length;
        emit(p2, {
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: {
            response: 'Starting round 2...',
            toolCalls: [{ id: 'c2b-r2', name: 'read_file', argumentsJson: JSON.stringify({ path: 'r2.txt' }) }],
          },
        });
        const g2 = ctx.cascade.steps.length;
        const g2Base = {
          type: 'CORTEX_STEP_TYPE_MCP_TOOL',
          mcpTool: {
            toolCall: { id: 'c2b-r2', name: 'read_file', argumentsJson: JSON.stringify({ path: 'r2.txt' }) },
            toolName: 'read_file',
          },
        };
        emit(g2, { ...g2Base, status: 'CORTEX_STEP_STATUS_RUNNING' });

        // Wait until CancelCascadeInvocation aborts ctx.signal
        await new Promise((resolve) => {
          if (ctx.signal.aborted) return resolve();
          ctx.signal.addEventListener('abort', resolve, { once: true });
        });
        emit(g2, { ...g2Base, status: 'CORTEX_STEP_STATUS_CANCELED' });
        ctx.pushUpdate({ status: 'CASCADE_RUN_STATUS_IDLE' });
      });

      const p1Res = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dp1-case2b',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('run case 2b')],
        }),
      );
      assert.equal(p1Res.toolCalls?.length, 1);

      const afterR1 = [
        userMsg('run case 2b'),
        assistantMsg('', '', p1Res.toolCalls),
        toolResultMsg('c2b-r1', 'read_file', 'r1-content'),
      ];

      const ac = new AbortController();
      const gen = runtime.runTurn({
        sessionId: 'sess-dp1-case2b',
        ephemeral: false,
        modelId: 'gemini-3-flash',
        systemPrompt: 'sys',
        tools: [TOOL_READ],
        messages: afterR1,
        signal: ac.signal,
      });
      for await (const ev of gen) {
        if (ev.type === 'text_delta' && !ac.signal.aborted) {
          ac.abort(new Error('user Esc during Round 2'));
        }
      }

      const memStatus = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-dp1-case2b');
      assert.ok(memStatus);
      assert.equal(memStatus.dirty, true, 'Case 2b must keep dirty=true');
      assert.equal(memStatus.anchorCount, 1, 'Case 2b must commit Round 1 sub-anchor');
      assert.equal(memStatus.lastStepCount, 5, 'Case 2b must advance lastStepCount to cancelResult.finalStepCount');

      // Verify persisted sessions.json has Round 1 sub-anchor, dirty=true, lastStepCount=5, and clamped metaCount
      const persisted = JSON.parse(readFileSync(join(tempHome, 'sessions.json'), 'utf8'));
      const entry = persisted.sessions.find((s) => s.sessionId === 'sess-dp1-case2b');
      assert.ok(entry);
      assert.equal(entry.dirty, true);
      assert.equal(entry.lastStepCount, 5);
      assert.equal(entry.turnAnchors.length, 1);
      assert.equal(entry.turnAnchors[0].stepCount, 3);
      assert.ok(entry.turnAnchors[0].metaCount <= entry.lastMetaCount);

      // Next turn after Round 1 natively forks at stepIndex=2 with zero <conversation_history> and zero RevertToCascadeStep
      fake.enqueueScenario({ text: ['Recovered natively after Round 1'] });
      const recoverRes = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dp1-case2b',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [...afterR1, userMsg('continue from round 1')],
        }),
      );
      assert.equal(recoverRes.text, 'Recovered natively after Round 1');
      assert.equal(fake.rpcLog.filter((r) => r.method === 'RevertToCascadeStep').length, 0);
      const forkCalls = fake.rpcLog.filter((r) => r.method === 'ForkConversation');
      assert.equal(forkCalls.length, 1);
      assert.equal(forkCalls[0].body.forkAtStepIndex, 2);
      const lastSend = fake.rpcLog.filter((r) => r.method === 'SendUserCascadeMessage').at(-1);
      const sentText = (lastSend.body.items ?? []).map((i) => i.text).join('\n');
      assert.ok(!sentText.includes('<conversation_history>'));
    } finally {
      await runtime.dispose();
      rmSync(tempHome, { recursive: true, force: true });
    }
  });

  it('DP1 guard: mid-parallel-batch split (selecting 1 of 2 parallel tools) falls back to prior anchor + <conversation_history>', async () => {
    const { runtime, fakes } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake = fakes[0];

      // Turn 1: baseline anchor at stepCount=2
      fake.enqueueScenario({ text: ['Turn 1 baseline'] });
      const t1 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dp1-par',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('turn 1')],
        }),
      );
      assert.equal(t1.text, 'Turn 1 baseline');

      // Turn 2: 2-tool parallel batch -> final reply
      fake.enqueueScenario({
        toolBatches: [
          [
            { id: 'par-a', name: 'read_file', args: { path: 'a.txt' } },
            { id: 'par-b', name: 'read_file', args: { path: 'b.txt' } },
          ],
        ],
        postToolText: ['Both parallel tools done'],
      });
      const turn1History = [userMsg('turn 1'), assistantMsg('Turn 1 baseline')];
      const p1 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dp1-par',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [...turn1History, userMsg('run two parallel')],
        }),
      );
      assert.equal(p1.toolCalls?.length, 2);

      const p2 = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dp1-par',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [
            ...turn1History,
            userMsg('run two parallel'),
            assistantMsg('', '', p1.toolCalls),
            toolResultMsg('par-a', 'read_file', 'res-a'),
            toolResultMsg('par-b', 'read_file', 'res-b'),
          ],
        }),
      );
      assert.equal(p2.text, 'Both parallel tools done');

      // Selecting only 1 of the 2 parallel toolResults cannot match the full parallel sub-anchor;
      // must fall back to Turn 1's anchor (stepIndex=1) and replay the partial turn via <conversation_history>.
      fake.enqueueScenario({ text: ['Recovered from prior anchor'] });
      const splitRes = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dp1-par',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [
            ...turn1History,
            userMsg('run two parallel'),
            assistantMsg('', '', p1.toolCalls),
            toolResultMsg('par-a', 'read_file', 'res-a'),
            userMsg('continue with only par-a'),
          ],
        }),
      );
      assert.equal(splitRes.text, 'Recovered from prior anchor');

      const revertCalls = fake.rpcLog.filter((r) => r.method === 'RevertToCascadeStep');
      assert.equal(revertCalls.length, 0, 'non-tip fallback must preserve branch via ForkConversation');
      const forkCalls = fake.rpcLog.filter((r) => r.method === 'ForkConversation');
      assert.equal(forkCalls.length, 1);
      assert.equal(forkCalls[0].body.forkAtStepIndex, 1, 'must fork at Turn 1 anchor stepIndex=1');
      const lastSend = fake.rpcLog.filter((r) => r.method === 'SendUserCascadeMessage').at(-1);
      const sentText = (lastSend.body.items ?? []).map((i) => i.text).join('\n');
      assert.ok(sentText.includes('<conversation_history>'), 'partial parallel split must replay delta via <conversation_history>');
      assert.ok(sentText.includes('res-a'));
      assert.ok(sentText.includes('continue with only par-a'));
    } finally {
      await runtime.dispose();
    }
  });

  it('DP2: preserves sibling branches on /tree, zero-copy adopts back and forth across A <-> B, and archives on root jump', async () => {
    const isolatedHome = makeTempDir('pi-agy-dp2-branches-');
    const sharedStore = createTrajectoryStore();
    try {
      const { runtime, fakes } = createTestRuntime(
        { isolatedHome },
        { trajectoryStore: sharedStore, persistentHomeDir: isolatedHome },
      );
      try {
        await runtime.listModels();
        const fake = fakes[0];

        // Turn 1 (shared trunk) + Turn 2 (Branch A) -> cid-A
        fake.enqueueScenario({ text: ['Trunk A1'] });
        const t1 = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-tree',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-tree',
            tools: [TOOL_READ],
            messages: [userMsg('U1')],
          }),
        );
        assert.equal(t1.text, 'Trunk A1');

        fake.enqueueScenario({ text: ['Branch A2'] });
        const t2A = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-tree',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-tree',
            tools: [TOOL_READ],
            messages: [userMsg('U1'), assistantMsg('Trunk A1'), userMsg('U2-A')],
          }),
        );
        assert.equal(t2A.text, 'Branch A2');
        const cidA = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-tree').cascadeId;

        // /tree back to Turn 1 -> Branch B (cid-B via ForkConversation; cid-A archived with ownerSessionId, NOT deleted)
        fake.enqueueScenario({ text: ['Branch B2'] });
        const t2B = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-tree',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-tree',
            tools: [TOOL_READ],
            messages: [userMsg('U1'), assistantMsg('Trunk A1'), userMsg('U2-B')],
          }),
        );
        assert.equal(t2B.text, 'Branch B2');
        const cidB = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-tree').cascadeId;
        assert.notEqual(cidB, cidA);
        assert.equal(fake.rpcLog.filter((r) => r.method === 'ForkConversation').length, 1);
        assert.equal(fake.rpcLog.filter((r) => r.method === 'RevertToCascadeStep').length, 0);
        assert.equal(
          fake.rpcLog.filter((r) => r.method === 'DeleteCascadeTrajectory' && r.body.cascadeId === cidA)
            .length,
          0,
          'Branch A must be archived, NOT deleted',
        );

        const diskAfterB = JSON.parse(readFileSync(join(isolatedHome, 'sessions.json'), 'utf8')).sessions;
        const archivedA = diskAfterB.find((s) => s.cascadeId === cidA);
        assert.ok(archivedA, 'Branch A must be persisted in sessions.json');
        assert.equal(archivedA.sessionId, `branch:${cidA}`);
        assert.equal(archivedA.ownerSessionId, 'sess-tree');

        // /tree back to Branch A Turn 2 -> zero-copy adoption (Step 3a -> Step 3):
        // 0 ForkConversation, 0 RevertToCascadeStep, 0 <conversation_history>, cid-B archived!
        const rpcsBeforeAdoptA = fake.rpcLog.length;
        fake.enqueueScenario({ text: ['Branch A3'] });
        const t3A = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-tree',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-tree',
            tools: [TOOL_READ],
            messages: [
              userMsg('U1'),
              assistantMsg('Trunk A1'),
              userMsg('U2-A'),
              assistantMsg('Branch A2'),
              userMsg('U3-A'),
            ],
          }),
        );
        assert.equal(t3A.text, 'Branch A3');
        const adoptARpcs = fake.rpcLog.slice(rpcsBeforeAdoptA);
        assert.equal(adoptARpcs.filter((r) => r.method === 'ForkConversation').length, 0);
        assert.equal(adoptARpcs.filter((r) => r.method === 'RevertToCascadeStep').length, 0);
        assert.equal(adoptARpcs.filter((r) => r.method === 'StartCascade').length, 0);
        const sendA3 = adoptARpcs.find((r) => r.method === 'SendUserCascadeMessage');
        assert.equal(sendA3.body.cascadeId, cidA);
        assert.equal(sendA3.body.items[0].text.includes('<conversation_history>'), false);

        const activeAfterAdoptA = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-tree');
        assert.equal(activeAfterAdoptA.cascadeId, cidA);
        const diskAfterAdoptA = JSON.parse(readFileSync(join(isolatedHome, 'sessions.json'), 'utf8')).sessions;
        const archivedB = diskAfterAdoptA.find((s) => s.cascadeId === cidB);
        assert.ok(archivedB, 'Branch B must be archived when adopting Branch A');
        assert.equal(archivedB.sessionId, `branch:${cidB}`);
        assert.equal(archivedB.ownerSessionId, 'sess-tree');
        assert.equal(
          diskAfterAdoptA.find((s) => s.sessionId === 'sess-tree')?.ownerSessionId,
          undefined,
          'adopted active session must clear ownerSessionId',
        );

        // /tree back to Branch B Turn 2 -> zero-copy adoption back to cid-B
        const rpcsBeforeAdoptB = fake.rpcLog.length;
        fake.enqueueScenario({ text: ['Branch B3'] });
        const t3B = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-tree',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-tree',
            tools: [TOOL_READ],
            messages: [
              userMsg('U1'),
              assistantMsg('Trunk A1'),
              userMsg('U2-B'),
              assistantMsg('Branch B2'),
              userMsg('U3-B'),
            ],
          }),
        );
        assert.equal(t3B.text, 'Branch B3');
        const adoptBRpcs = fake.rpcLog.slice(rpcsBeforeAdoptB);
        assert.equal(adoptBRpcs.filter((r) => r.method === 'ForkConversation').length, 0);
        assert.equal(adoptBRpcs.filter((r) => r.method === 'RevertToCascadeStep').length, 0);
        assert.equal(adoptBRpcs.filter((r) => r.method === 'StartCascade').length, 0);
        assert.equal(
          adoptBRpcs.find((r) => r.method === 'SendUserCascadeMessage').body.cascadeId,
          cidB,
        );
        assert.equal(
          runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-tree').cascadeId,
          cidB,
        );

        // /tree to session root (before Turn 1, Step 6 StartCascade) archives Branch B instead of deleting it
        const rpcsBeforeRoot = fake.rpcLog.length;
        fake.enqueueScenario({ text: ['Root Branch C1'] });
        const tRoot = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-tree',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-tree',
            tools: [TOOL_READ],
            messages: [userMsg('Brand new root prompt')],
          }),
        );
        assert.equal(tRoot.text, 'Root Branch C1');
        const rootRpcs = fake.rpcLog.slice(rpcsBeforeRoot);
        assert.equal(rootRpcs.filter((r) => r.method === 'StartCascade').length, 1);
        assert.equal(
          rootRpcs.filter((r) => r.method === 'DeleteCascadeTrajectory' && r.body.cascadeId === cidB)
            .length,
          0,
          'Step 6 root jump must archive Branch B instead of deleting it',
        );
        const diskAfterRoot = JSON.parse(readFileSync(join(isolatedHome, 'sessions.json'), 'utf8')).sessions;
        assert.equal(
          diskAfterRoot.find((s) => s.cascadeId === cidB)?.ownerSessionId,
          'sess-tree',
        );
        assert.equal(
          diskAfterRoot.find((s) => s.cascadeId === cidA)?.ownerSessionId,
          'sess-tree',
        );
      } finally {
        await runtime.dispose();
      }
    } finally {
      rmSync(isolatedHome, { recursive: true, force: true });
    }
  });

  it('DP2: preserves ownerSessionId across verification write-back and guards external peer scans against #sessionLocks.has(ownerSessionId)', async () => {
    const isolatedHome = makeTempDir('pi-agy-dp2-verify-lock-');
    const sharedStore = createTrajectoryStore();
    try {
      let cidA = '';
      // Phase 1: Create Branch A (cidA) and fork to Branch B so cidA is archived with ownerSessionId='sess-owner'
      {
        const { runtime, fakes } = createTestRuntime(
          { isolatedHome },
          { trajectoryStore: sharedStore, persistentHomeDir: isolatedHome },
        );
        try {
          await runtime.listModels();
          const fake = fakes[0];
          fake.enqueueScenario({ text: ['Owner A1'] });
          await collectTurn(
            runtime.runTurn({
              sessionId: 'sess-owner',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys-lock',
              tools: [TOOL_READ],
              messages: [userMsg('Shared U1')],
            }),
          );
          fake.enqueueScenario({ text: ['Owner A2'] });
          await collectTurn(
            runtime.runTurn({
              sessionId: 'sess-owner',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys-lock',
              tools: [TOOL_READ],
              messages: [userMsg('Shared U1'), assistantMsg('Owner A1'), userMsg('Owner U2-A')],
            }),
          );
          cidA = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-owner').cascadeId;

          // Fork to Branch B -> archives cidA under branch:cidA with ownerSessionId='sess-owner'
          fake.enqueueScenario({ text: ['Owner B2'] });
          await collectTurn(
            runtime.runTurn({
              sessionId: 'sess-owner',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys-lock',
              tools: [TOOL_READ],
              messages: [userMsg('Shared U1'), assistantMsg('Owner A1'), userMsg('Owner U2-B')],
            }),
          );
        } finally {
          await runtime.dispose();
        }
      }

      // Phase 2: Fresh runtime restarts from disk (archived branch:cidA is unverified and has a stale extra anchor
      // so verification write-back mutates turnAnchors and writes sessions.json).
      const sessionsPath = join(isolatedHome, 'sessions.json');
      const persistedFile = JSON.parse(readFileSync(sessionsPath, 'utf8'));
      const archivedEntry = persistedFile.sessions.find((s) => s.cascadeId === cidA);
      assert.equal(archivedEntry.ownerSessionId, 'sess-owner');
      archivedEntry.turnAnchors.push({
        prefixKeys: [...archivedEntry.turnAnchors.at(-1).prefixKeys, 'stale-future-anchor'],
        stepCount: 999,
        metaCount: 999,
      });
      writeFileSync(sessionsPath, `${JSON.stringify(persistedFile, null, 2)}\n`, 'utf8');

      // Sub-test A: External peer scan verifies branch:cidA while sess-owner is IDLE -> write-back MUST preserve ownerSessionId!
      {
        const { runtime, fakes } = createTestRuntime(
          { isolatedHome },
          { trajectoryStore: sharedStore, persistentHomeDir: isolatedHome },
        );
        try {
          await runtime.listModels();
          const fake = fakes[0];
          fake.enqueueScenario({ text: ['Peer forked from archived A'] });
          const peerRes = await collectTurn(
            runtime.runTurn({
              sessionId: 'sess-peer-reader',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys-lock',
              tools: [TOOL_READ],
              messages: [
                userMsg('Shared U1'),
                assistantMsg('Owner A1'),
                userMsg('Owner U2-A'),
                assistantMsg('Owner A2'),
                userMsg('Peer U3'),
              ],
            }),
          );
          assert.equal(peerRes.text, 'Peer forked from archived A');
          const afterPeerDisk = JSON.parse(readFileSync(sessionsPath, 'utf8')).sessions;
          const afterPeerArchived = afterPeerDisk.find((s) => s.cascadeId === cidA);
          assert.ok(afterPeerArchived, 'archived branch must remain on disk');
          assert.equal(
            afterPeerArchived.ownerSessionId,
            'sess-owner',
            'peer verification write-back must preserve ownerSessionId',
          );
          assert.equal(
            afterPeerArchived.turnAnchors.length,
            2,
            'stale anchor must have been pruned during verification write-back',
          );
        } finally {
          await runtime.dispose();
        }
      }

      // Sub-test B: While sess-owner holds #sessionLocks.get('sess-owner'), an external peer scan
      // encountering a stale/missing branch:cidA must NOT delete branch:cidA from sessions.json!
      sharedStore.cascades.delete(cidA);
      let releaseOwnerTurn;
      const ownerTurnStarted = new Promise((r) => {
        releaseOwnerTurn = r;
      });
      let releaseOwnerGate;
      const ownerGate = new Promise((r) => {
        releaseOwnerGate = r;
      });

      const { runtime, fakes } = createTestRuntime(
        { isolatedHome },
        { trajectoryStore: sharedStore, persistentHomeDir: isolatedHome },
      );
      try {
        await runtime.listModels();
        const fake = fakes[0];
        fake.enqueueScenario(async (ctx) => {
          releaseOwnerTurn();
          await ownerGate;
          ctx.appendStep({
            type: 'CORTEX_STEP_TYPE_USER_INPUT',
            status: 'CORTEX_STEP_STATUS_DONE',
          });
          const pIdx = ctx.appendStep({
            type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
            status: 'CORTEX_STEP_STATUS_DONE',
            plannerResponse: { response: 'Owner B3' },
          });
          ctx.pushUpdate({
            status: 'CASCADE_RUN_STATUS_IDLE',
            mainTrajectoryUpdate: {
              stepsUpdate: { indices: [pIdx], steps: [ctx.cascade.steps[pIdx]] },
            },
          });
        });

        const ownerPromise = collectTurn(
          runtime.runTurn({
            sessionId: 'sess-owner',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-lock',
            tools: [TOOL_READ],
            messages: [
              userMsg('Shared U1'),
              assistantMsg('Owner A1'),
              userMsg('Owner U2-B'),
              assistantMsg('Owner B2'),
              userMsg('Owner U3-B'),
            ],
          }),
        );
        await ownerTurnStarted;

        // External session scans branch:cidA while sess-owner holds its session lock
        fake.enqueueScenario({ text: ['External fallback reply'] });
        const extRes = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-ext-locked-check',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-lock',
            tools: [TOOL_READ],
            messages: [
              userMsg('Shared U1'),
              assistantMsg('Owner A1'),
              userMsg('Owner U2-A'),
              assistantMsg('Owner A2'),
              userMsg('Ext U3'),
            ],
          }),
        );
        assert.equal(extRes.text, 'External fallback reply');

        // branch:cidA MUST still be intact on disk because sess-owner held its lock!
        const diskWhileLocked = JSON.parse(readFileSync(sessionsPath, 'utf8')).sessions;
        assert.ok(
          diskWhileLocked.some((s) => s.cascadeId === cidA && s.ownerSessionId === 'sess-owner'),
          'external peer scan must not delete or mutate owned branch while ownerSessionId is locked',
        );

        releaseOwnerGate();
        const ownerRes = await ownerPromise;
        assert.equal(ownerRes.text, 'Owner B3');
      } finally {
        releaseOwnerGate?.();
        await runtime.dispose();
      }
    } finally {
      rmSync(isolatedHome, { recursive: true, force: true });
    }
  });

  it('DP2: resetSession(sessionId) deletes active cascade and all owned archived branches even without direct resident/persisted entry', async () => {
    const isolatedHome = makeTempDir('pi-agy-dp2-reset-');
    const sharedStore = createTrajectoryStore();
    try {
      const { runtime, fakes } = createTestRuntime(
        { isolatedHome },
        { trajectoryStore: sharedStore, persistentHomeDir: isolatedHome },
      );
      try {
        await runtime.listModels();
        const fake = fakes[0];

        // Create Branch A and fork to Branch B on sess-reset-full
        fake.enqueueScenario({ text: ['R1'] });
        await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-reset-full',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-r',
            tools: [],
            messages: [userMsg('U1')],
          }),
        );
        fake.enqueueScenario({ text: ['R2-A'] });
        await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-reset-full',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-r',
            tools: [],
            messages: [userMsg('U1'), assistantMsg('R1'), userMsg('U2-A')],
          }),
        );
        const cidA = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-reset-full').cascadeId;

        fake.enqueueScenario({ text: ['R2-B'] });
        await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-reset-full',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-r',
            tools: [],
            messages: [userMsg('U1'), assistantMsg('R1'), userMsg('U2-B')],
          }),
        );
        const cidB = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-reset-full').cascadeId;

        const deletesBefore = fake.rpcLog.filter((r) => r.method === 'DeleteCascadeTrajectory').length;
        await runtime.resetSession('sess-reset-full');
        const deletedIds = fake.rpcLog
          .filter((r) => r.method === 'DeleteCascadeTrajectory')
          .slice(deletesBefore)
          .map((r) => r.body.cascadeId);
        assert.ok(deletedIds.includes(cidA), 'resetSession must delete owned archived branch cidA');
        assert.ok(deletedIds.includes(cidB), 'resetSession must delete active cascade cidB');

        const diskAfterFullReset = JSON.parse(
          readFileSync(join(isolatedHome, 'sessions.json'), 'utf8'),
        ).sessions;
        assert.equal(diskAfterFullReset.length, 0);
      } finally {
        await runtime.dispose();
      }

      // Now seed sessions.json with ONLY an owned archived branch (no direct resident/persisted entry for 'sess-orphan-owner')
      const orphanCid = 'cid-orphan-owned-1';
      sharedStore.cascades.set(orphanCid, {
        cascadeId: orphanCid,
        steps: [
          { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
          {
            type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
            status: 'CORTEX_STEP_STATUS_DONE',
            plannerResponse: { response: 'orphan' },
          },
        ],
        generatorMetadata: [{}],
      });
      writeFileSync(
        join(isolatedHome, 'sessions.json'),
        `${JSON.stringify(
          {
            version: 1,
            sessions: [
              {
                sessionId: `branch:${orphanCid}`,
                ownerSessionId: 'sess-orphan-owner',
                cascadeId: orphanCid,
                modelId: 'gemini-3-flash',
                modelEnum: 'MODEL_GOOGLE_GEMINI_2_5_FLASH',
                dirty: false,
                lastStepCount: 2,
                lastMetaCount: 1,
                turnAnchors: [{ prefixKeys: ['k0', 'k1'], stepCount: 2, metaCount: 1 }],
                toolsetDigest: computeToolsDigest([]),
                lastUsedAt: Date.now(),
              },
            ],
          },
          null,
          2,
        )}\n`,
        'utf8',
      );

      const { runtime: rt2, fakes: fakes2 } = createTestRuntime(
        { isolatedHome },
        { trajectoryStore: sharedStore, persistentHomeDir: isolatedHome },
      );
      try {
        await rt2.listModels();
        const fake2 = fakes2[0];
        await rt2.resetSession('sess-orphan-owner');
        const deletedOrphans = fake2.rpcLog
          .filter((r) => r.method === 'DeleteCascadeTrajectory')
          .map((r) => r.body.cascadeId);
        assert.deepEqual(deletedOrphans, [orphanCid]);
        const diskAfterOrphanReset = JSON.parse(
          readFileSync(join(isolatedHome, 'sessions.json'), 'utf8'),
        ).sessions;
        assert.equal(diskAfterOrphanReset.length, 0);
      } finally {
        await rt2.dispose();
      }
    } finally {
      rmSync(isolatedHome, { recursive: true, force: true });
    }
  });

  it('DP2: dirty-tip recovery uses Step 4 ForkConversation + failed-tail GC and non-tip ForkConversation failure falls back to Step 5 StartCascade without duplicate self-fork retry', async () => {
    const { runtime, fakes } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake = fakes[0];

      // Turn 1 + Turn 2
      fake.enqueueScenario({ text: ['A1'] });
      await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dp2-fallback',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-fb',
          tools: [],
          messages: [userMsg('U1')],
        }),
      );
      fake.enqueueScenario({ text: ['A2'] });
      await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dp2-fallback',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-fb',
          tools: [],
          messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2')],
        }),
      );
      const origCid = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-dp2-fallback').cascadeId;

      // 1. Dirty-tip recovery uses Step 4 ForkConversation (0 RevertToCascadeStep) and deletes superseded origCid
      fake.enqueueScenario(async (ctx) => {
        const uIdx = ctx.appendStep({
          type: 'CORTEX_STEP_TYPE_USER_INPUT',
          status: 'CORTEX_STEP_STATUS_DONE',
        });
        const eIdx = ctx.appendStep({
          type: 'CORTEX_STEP_TYPE_ERROR_MESSAGE',
          status: 'CORTEX_STEP_STATUS_ERROR',
          errorMessage: { error: { userErrorMessage: 'dirty tip boom' } },
        });
        ctx.pushUpdate({
          status: 'CASCADE_RUN_STATUS_IDLE',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [uIdx, eIdx],
              steps: [ctx.cascade.steps[uIdx], ctx.cascade.steps[eIdx]],
            },
          },
        });
      });
      const errRes = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dp2-fallback',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-fb',
          tools: [],
          messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2'), assistantMsg('A2'), userMsg('U3-fail')],
        }),
      );
      assert.ok(errRes.errorEvent);

      const rpcsBeforeDirtyTip = fake.rpcLog.length;
      fake.enqueueScenario({ text: ['A3-recovered'] });
      const dirtyTipRes = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dp2-fallback',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-fb',
          tools: [],
          messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2'), assistantMsg('A2'), userMsg('U3-ok')],
        }),
      );
      assert.equal(dirtyTipRes.text, 'A3-recovered');
      const dirtyTipRpcs = fake.rpcLog.slice(rpcsBeforeDirtyTip);
      assert.equal(dirtyTipRpcs.filter((r) => r.method === 'RevertToCascadeStep').length, 0);
      assert.equal(dirtyTipRpcs.filter((r) => r.method === 'ForkConversation').length, 1);
      const recoveredCid = runtime
        .getStatus()
        .sessions.find((s) => s.sessionId === 'sess-dp2-fallback').cascadeId;
      assert.notEqual(recoveredCid, origCid);
      assert.ok(
        dirtyTipRpcs.some(
          (r) => r.method === 'DeleteCascadeTrajectory' && r.body.cascadeId === origCid,
        ),
        'superseded failed-tail cascade must be deleted rather than archived',
      );

      // 2. Non-tip ForkConversation failure falls back cleanly to Step 5 StartCascade
      //    with exactly 1 ForkConversation attempt (no duplicate self-fork retry) and 0 RevertToCascadeStep
      fake.setFailFork(true);
      const rpcsBeforeForkFail = fake.rpcLog.length;
      fake.enqueueScenario({ text: ['A2-replayed-fallback'] });
      const fallbackRes = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-dp2-fallback',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-fb',
          tools: [],
          messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2-alt')],
        }),
      );
      assert.equal(fallbackRes.text, 'A2-replayed-fallback');
      const forkFailRpcs = fake.rpcLog.slice(rpcsBeforeForkFail);
      assert.equal(
        forkFailRpcs.filter((r) => r.method === 'ForkConversation').length,
        1,
        'must try self-fork exactly once without duplicate retry',
      );
      assert.equal(
        forkFailRpcs.filter((r) => r.method === 'RevertToCascadeStep').length,
        0,
        'fork-only runtime must never call RevertToCascadeStep',
      );
      assert.equal(forkFailRpcs.filter((r) => r.method === 'StartCascade').length, 1);
      assert.notEqual(
        runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-dp2-fallback').cascadeId,
        recoveredCid,
      );
    } finally {
      await runtime.dispose();
    }
  });

  it('DP2: parsePersistedSessionEntries strips invalid and self-referential ownerSessionId values and #getOrReloadResidentSession skips owned branches', async () => {
    const isolatedHome = makeTempDir('pi-agy-dp2-sanitize-');
    const sharedStore = createTrajectoryStore();
    try {
      const mkCascade = (cid) => {
        sharedStore.cascades.set(cid, {
          cascadeId: cid,
          steps: [
            { type: 'CORTEX_STEP_TYPE_USER_INPUT', status: 'CORTEX_STEP_STATUS_DONE' },
            {
              type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
              status: 'CORTEX_STEP_STATUS_DONE',
              plannerResponse: { response: 'Base A1' },
            },
          ],
          generatorMetadata: [{}],
        });
      };

      // Seed valid anchors by first running one throwaway turn to capture exact prefixKeys
      let baseAnchor;
      {
        const { runtime, fakes } = createTestRuntime(
          { isolatedHome },
          { trajectoryStore: sharedStore, persistentHomeDir: isolatedHome },
        );
        try {
          await runtime.listModels();
          fakes[0].enqueueScenario({ text: ['Base A1'] });
          await collectTurn(
            runtime.runTurn({
              sessionId: 'sess-template',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys-san',
              tools: [],
              messages: [userMsg('U1')],
            }),
          );
          const disk = JSON.parse(readFileSync(join(isolatedHome, 'sessions.json'), 'utf8')).sessions;
          baseAnchor = disk[0].turnAnchors[0];
        } finally {
          await runtime.dispose();
        }
      }

      const cidSelfRef = 'cid-san-selfref';
      const cidBadType = 'cid-san-badtype';
      const cidBlank = 'cid-san-blank';
      const cidValidOwned = 'cid-san-validowned';
      for (const cid of [cidSelfRef, cidBadType, cidBlank, cidValidOwned]) {
        mkCascade(cid);
      }

      const baseEntry = {
        modelId: 'gemini-3-flash',
        modelEnum: 'MODEL_GOOGLE_GEMINI_2_5_FLASH',
        dirty: false,
        lastStepCount: 2,
        lastMetaCount: 1,
        turnAnchors: [baseAnchor],
        toolsetDigest: computeToolsDigest([]),
        lastUsedAt: Date.now(),
      };

      writeFileSync(
        join(isolatedHome, 'sessions.json'),
        `${JSON.stringify(
          {
            version: 1,
            sessions: [
              { ...baseEntry, sessionId: 'sess-self-ref', cascadeId: cidSelfRef, ownerSessionId: 'sess-self-ref' },
              { ...baseEntry, sessionId: 'sess-bad-type', cascadeId: cidBadType, ownerSessionId: 12345 },
              { ...baseEntry, sessionId: 'sess-blank-owner', cascadeId: cidBlank, ownerSessionId: '   ' },
              { ...baseEntry, sessionId: `branch:${cidValidOwned}`, cascadeId: cidValidOwned, ownerSessionId: 'sess-real-owner' },
            ],
          },
          null,
          2,
        )}\n`,
        'utf8',
      );

      const { runtime, fakes } = createTestRuntime(
        { isolatedHome },
        { trajectoryStore: sharedStore, persistentHomeDir: isolatedHome },
      );
      try {
        await runtime.listModels();
        const fake = fakes[0];

        // Self-referential ownerSessionId was stripped -> sess-self-ref reloads directly via Step 3!
        fake.enqueueScenario({ text: ['Continued self-ref'] });
        const r1 = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-self-ref',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-san',
            tools: [],
            messages: [userMsg('U1'), assistantMsg('Base A1'), userMsg('U2')],
          }),
        );
        assert.equal(r1.text, 'Continued self-ref');
        assert.equal(
          runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-self-ref')?.cascadeId,
          cidSelfRef,
        );

        // Inspect sessions.json: invalid/self-referential ownerSessionId fields must be absent,
        // while valid ownerSessionId on branch:cidValidOwned must remain intact!
        const disk = JSON.parse(readFileSync(join(isolatedHome, 'sessions.json'), 'utf8')).sessions;
        assert.equal('ownerSessionId' in disk.find((s) => s.sessionId === 'sess-self-ref'), false);
        assert.equal('ownerSessionId' in disk.find((s) => s.sessionId === 'sess-bad-type'), false);
        assert.equal('ownerSessionId' in disk.find((s) => s.sessionId === 'sess-blank-owner'), false);
        assert.equal(
          disk.find((s) => s.sessionId === `branch:${cidValidOwned}`)?.ownerSessionId,
          'sess-real-owner',
        );

        // Direct lookup on `branch:${cidValidOwned}` must NOT reload it via #getOrReloadResidentSession
        const startsBeforeDirectBranch = fake.rpcLog.filter((r) => r.method === 'StartCascade').length;
        fake.enqueueScenario({ text: ['Fresh unrelated'] });
        const rDirect = await collectTurn(
          runtime.runTurn({
            sessionId: `branch:${cidValidOwned}`,
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-unrelated',
            tools: [],
            messages: [userMsg('Brand new unrelated')],
          }),
        );
        assert.equal(rDirect.text, 'Fresh unrelated');
        assert.equal(
          fake.rpcLog.filter((r) => r.method === 'StartCascade').length,
          startsBeforeDirectBranch + 1,
          '#getOrReloadResidentSession must skip entries with ownerSessionId !== undefined',
        );
      } finally {
        await runtime.dispose();
      }
    } finally {
      rmSync(isolatedHome, { recursive: true, force: true });
    }
  });

  it('Frozen-Fix 1: mid-verification server exit does not wipe valid persisted sessions or owned branches', async () => {
    const isolatedHome = makeTempDir('pi-agy-frozen-fix1-');
    const sharedStore = createTrajectoryStore();
    let proxySrv = null;

    try {
      let crashOnNextGetSteps = false;
      const fakes = [];

      const runtime = new LgsvrRuntime(
        { isolatedHome, microSettleMs: 15, sseKeepaliveMs: 5_000 },
        {
          async startServer(mcpUrl, mcpToken) {
            const fake = await createFakeLgsvr({
              mcpUrl,
              mcpToken,
              trajectoryStore: sharedStore,
            });
            fakes.push(fake);
            const upUrl = new URL(fake.baseUrl);

            const srv = createHttpServer(async (req, res) => {
              if (
                crashOnNextGetSteps &&
                (req.url ?? '').endsWith('/GetCascadeTrajectorySteps')
              ) {
                crashOnNextGetSteps = false;
                await fake.simulateExit(1, null);
                res.writeHead(500, { 'content-type': 'application/json' });
                res.end(JSON.stringify({ code: 'unavailable', message: 'server exited mid-verification' }));
                return;
              }

              const proxyReq = httpRequest(
                {
                  hostname: upUrl.hostname,
                  port: Number(upUrl.port),
                  path: req.url,
                  method: req.method,
                  headers: req.headers,
                },
                (upRes) => {
                  res.writeHead(upRes.statusCode ?? 500, upRes.headers);
                  upRes.pipe(res);
                },
              );
              proxyReq.on('error', () => {
                if (!res.headersSent) {
                  res.writeHead(502);
                }
                res.end();
              });
              req.pipe(proxyReq);
            });

            await new Promise((r) => srv.listen(0, '127.0.0.1', r));
            if (proxySrv) {
              await new Promise((r) => proxySrv.close(() => r()));
            }
            proxySrv = srv;
            const baseHandle = fake.toServerHandle({ persistentHomeDir: isolatedHome });
            return {
              ...baseHandle,
              baseUrl: `http://127.0.0.1:${srv.address().port}`,
              async dispose() {
                await new Promise((r) => srv.close(() => r()));
                proxySrv = null;
                await baseHandle.dispose();
              },
            };
          },
        },
      );

      try {
        await runtime.listModels();
        const fake1 = fakes[0];

        // 1. Complete Turn 1 on cidA
        fake1.enqueueScenario({ text: ['A1'] });
        await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-verify-crash',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-ff1',
            tools: [],
            messages: [userMsg('U1')],
          }),
        );
        const cidA = runtime
          .getStatus()
          .sessions.find((s) => s.sessionId === 'sess-verify-crash').cascadeId;

        // 2. Root jump -> completes Turn 1 on cidB, archiving cidA as branch:cidA
        fake1.enqueueScenario({ text: ['B1'] });
        await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-verify-crash',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-ff1',
            tools: [],
            messages: [userMsg('Root B1')],
          }),
        );
        const cidB = runtime
          .getStatus()
          .sessions.find((s) => s.sessionId === 'sess-verify-crash').cascadeId;
        assert.notEqual(cidB, cidA);

        const readDiskSessions = () =>
          JSON.parse(readFileSync(join(isolatedHome, 'sessions.json'), 'utf8')).sessions;
        assert.ok(readDiskSessions().some((s) => s.sessionId === 'sess-verify-crash' && s.cascadeId === cidB));
        assert.ok(readDiskSessions().some((s) => s.sessionId === `branch:${cidA}` && s.cascadeId === cidA));

        // 3. Server 1 exits -> sessions become unverified; start Server 2
        await fake1.simulateExit(1, null);
        await runtime.listModels();

        // 4. Mid-#verifySessionTrajectory crash on Server 2
        crashOnNextGetSteps = true;
        await assert.rejects(
          collectTurn(
            runtime.runTurn({
              sessionId: 'sess-verify-crash',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys-ff1',
              tools: [],
              messages: [userMsg('Root B1'), assistantMsg('B1'), userMsg('B2')],
            }),
          ),
        );

        // Persisted active session AND owned branch must survive intact on disk!
        const diskAfterDirectCrash = readDiskSessions();
        assert.ok(
          diskAfterDirectCrash.some((s) => s.sessionId === 'sess-verify-crash' && s.cascadeId === cidB),
          'active persisted session must not be wiped on mid-#verifySessionTrajectory server exit',
        );
        assert.ok(
          diskAfterDirectCrash.some((s) => s.sessionId === `branch:${cidA}` && s.cascadeId === cidA),
          'owned archived branch must not be wiped on mid-#verifySessionTrajectory server exit',
        );

        // 5. Mid-#findVerifiedForkCandidates crash on Server 3 (peer session searching for fork candidate branch:cidA)
        await runtime.listModels();
        crashOnNextGetSteps = true;
        await assert.rejects(
          collectTurn(
            runtime.runTurn({
              sessionId: 'sess-fork-peer',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys-ff1',
              tools: [],
              messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2-fork')],
            }),
          ),
        );

        const diskAfterForkCrash = readDiskSessions();
        assert.ok(
          diskAfterForkCrash.some((s) => s.sessionId === 'sess-verify-crash' && s.cascadeId === cidB),
          'active persisted session must survive mid-#findVerifiedForkCandidates server exit',
        );
        assert.ok(
          diskAfterForkCrash.some((s) => s.sessionId === `branch:${cidA}` && s.cascadeId === cidA),
          'owned archived branch must not be wiped on mid-#findVerifiedForkCandidates server exit',
        );

        // 6. Respawn Server 4 and verify cidB still resumes cleanly via Step 3 without StartCascade!
        await runtime.listModels();
        const fake4 = fakes[fakes.length - 1];
        fake4.enqueueScenarioForCascade(cidB, { text: ['B2 survived'] });
        const resumed = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-verify-crash',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-ff1',
            tools: [],
            messages: [userMsg('Root B1'), assistantMsg('B1'), userMsg('B2')],
          }),
        );
        assert.equal(resumed.text, 'B2 survived');
        assert.equal(
          fake4.rpcLog.filter((r) => r.method === 'StartCascade').length,
          0,
          'surviving persisted session should resume directly without StartCascade',
        );
        assert.ok(
          readDiskSessions().some((s) => s.sessionId === `branch:${cidA}` && s.cascadeId === cidA),
          'owned archived branch must still exist after clean restart',
        );
      } finally {
        await runtime.dispose();
        if (proxySrv) {
          await new Promise((r) => proxySrv.close(() => r()));
        }
      }
    } finally {
      rmSync(isolatedHome, { recursive: true, force: true });
    }
  });

  it('Frozen-Fix 2: Step 3a retires and deletes 0-anchor superseded currentSession cascade when adopting owned branch', async () => {
    const isolatedHome = makeTempDir('pi-agy-frozen-fix2-');
    const sharedStore = createTrajectoryStore();
    try {
      const { runtime, fakes } = createTestRuntime(
        { isolatedHome },
        { trajectoryStore: sharedStore, persistentHomeDir: isolatedHome },
      );
      try {
        await runtime.listModels();
        const fake = fakes[0];

        // 1. Complete Turn 1 on cidA (1 committed anchor)
        fake.enqueueScenario({ text: ['A1'] });
        const r1 = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-step3a-zero-anchor',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-ff2',
            tools: [],
            messages: [userMsg('U1')],
          }),
        );
        assert.equal(r1.text, 'A1');
        const cidA = runtime
          .getStatus()
          .sessions.find((s) => s.sessionId === 'sess-step3a-zero-anchor').cascadeId;

        // 2. /tree root jump starts cidB (archives cidA as branch:cidA), then fails Turn 1 before committing any anchor
        fake.enqueueScenario({ errorStep: { message: 'upstream 503', code: 'UNAVAILABLE' } });
        const failedB = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-step3a-zero-anchor',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-ff2',
            tools: [],
            messages: [userMsg('Root B1')],
          }),
        );
        assert.equal(failedB.errorEvent?.code, 'unavailable');
        const cidB = runtime
          .getStatus()
          .sessions.find((s) => s.sessionId === 'sess-step3a-zero-anchor').cascadeId;
        assert.notEqual(cidB, cidA);

        const diskBeforeBack = JSON.parse(
          readFileSync(join(isolatedHome, 'sessions.json'), 'utf8'),
        ).sessions;
        assert.ok(
          diskBeforeBack.some(
            (s) =>
              s.sessionId === `branch:${cidA}` &&
              s.cascadeId === cidA &&
              s.ownerSessionId === 'sess-step3a-zero-anchor',
          ),
          'cidA must be archived as an owned branch after root jump',
        );
        const activeBEntry = diskBeforeBack.find((s) => s.sessionId === 'sess-step3a-zero-anchor');
        assert.equal(activeBEntry.cascadeId, cidB);
        assert.equal(activeBEntry.turnAnchors.length, 0, 'cidB must have 0 committed anchors');

        // 3. /tree back to cidA -> Step 3a adopts branch:cidA and deletes orphaned 0-anchor cidB
        const rpcsBeforeReturn = fake.rpcLog.length;
        fake.enqueueScenarioForCascade(cidA, { text: ['A2 back on branch'] });
        const r3 = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-step3a-zero-anchor',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-ff2',
            tools: [],
            messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2-back')],
          }),
        );
        assert.equal(r3.text, 'A2 back on branch');
        assert.equal(
          runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-step3a-zero-anchor').cascadeId,
          cidA,
        );

        // Allow fire-and-forget DeleteCascadeTrajectory microtask/HTTP roundtrip to settle
        await new Promise((r) => setTimeout(r, 50));

        const returnRpcs = fake.rpcLog.slice(rpcsBeforeReturn);
        assert.equal(
          returnRpcs.filter((r) => r.method === 'StartCascade').length,
          0,
          'Step 3a must adopt branch:cidA without StartCascade',
        );
        assert.equal(
          returnRpcs.filter((r) => r.method === 'ForkConversation').length,
          0,
          'Step 3a must adopt branch:cidA without ForkConversation',
        );
        assert.ok(
          returnRpcs.some(
            (r) => r.method === 'DeleteCascadeTrajectory' && r.body.cascadeId === cidB,
          ),
          'Step 3a must call DeleteCascadeTrajectory on orphaned 0-anchor cidB',
        );

        const diskAfterReturn = JSON.parse(
          readFileSync(join(isolatedHome, 'sessions.json'), 'utf8'),
        ).sessions;
        assert.equal(
          diskAfterReturn.some((s) => s.cascadeId === cidB),
          false,
          '0-anchor cidB must not remain tracked or archived in sessions.json',
        );
      } finally {
        await runtime.dispose();
      }
    } finally {
      rmSync(isolatedHome, { recursive: true, force: true });
    }
  });

  it('Fork-Only: opt-in appendForkNotice aligns defensive SYSTEM_MESSAGE (DONE) step count and sustains Step 3 Continue', async () => {
    const { runtime, fakes } = createTestRuntime({}, { appendForkNotice: true });
    try {
      await runtime.listModels();
      const fake = fakes[0];

      fake.enqueueScenario({ text: ['A1'] });
      await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-fork-notice-src',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-fn',
          tools: [],
          messages: [userMsg('U1')],
        }),
      );

      // Peer forks from Turn 1 (stepCount=2). With appendForkNotice: true, fake appends
      // CORTEX_STEP_TYPE_SYSTEM_MESSAGE (DONE), so forkedStepCount calibrates to 3, then +2 = 5.
      fake.enqueueScenario({ text: ['A2-forked'] });
      const forked = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-fork-notice-peer',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-fn',
          tools: [],
          messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2')],
        }),
      );
      assert.equal(forked.text, 'A2-forked');
      const peerStatus = runtime
        .getStatus()
        .sessions.find((s) => s.sessionId === 'sess-fork-notice-peer');
      assert.equal(peerStatus?.dirty, false);
      assert.equal(
        peerStatus?.lastStepCount,
        5,
        'defensive calibration must count 2 copied + 1 SYSTEM_MESSAGE (DONE) + 2 new steps',
      );

      // Subsequent turn continues cleanly via Step 3 with 0 extra ForkConversation or StartCascade
      const forksBeforeContinue = fake.rpcLog.filter((r) => r.method === 'ForkConversation').length;
      const startsBeforeContinue = fake.rpcLog.filter((r) => r.method === 'StartCascade').length;
      fake.enqueueScenario({ text: ['A3-continued'] });
      const cont = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-fork-notice-peer',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-fn',
          tools: [],
          messages: [
            userMsg('U1'),
            assistantMsg('A1'),
            userMsg('U2'),
            assistantMsg('A2-forked'),
            userMsg('U3'),
          ],
        }),
      );
      assert.equal(cont.text, 'A3-continued');
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'ForkConversation').length,
        forksBeforeContinue,
      );
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'StartCascade').length,
        startsBeforeContinue,
      );
    } finally {
      await runtime.dispose();
    }
  });

  it('Fork-Only: fail-closed post-fork calibration deletes newCascadeId and falls back on query error and unexpected extra step', async () => {
    const { runtime, fakes } = createTestRuntime();
    try {
      await runtime.listModels();
      const fake = fakes[0];

      // Seed base session with Turn 1 + Turn 2
      fake.enqueueScenario({ text: ['A1'] });
      await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-calib-src',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-calib',
          tools: [],
          messages: [userMsg('U1')],
        }),
      );

      // (a) Post-fork GetCascadeTrajectorySteps query error -> deletes forked cascade and falls back to Step 5 StartCascade
      fake.setFailNextGetSteps(true);
      const rpcsBeforeErr = fake.rpcLog.length;
      fake.enqueueScenario({ text: ['Fallback after query err'] });
      const resErr = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-calib-err',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-calib',
          tools: [],
          messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2-err')],
        }),
      );
      assert.equal(resErr.text, 'Fallback after query err');
      await new Promise((r) => setTimeout(r, 30));

      const errRpcs = fake.rpcLog.slice(rpcsBeforeErr);
      assert.equal(errRpcs.filter((r) => r.method === 'ForkConversation').length, 1);
      assert.equal(errRpcs.filter((r) => r.method === 'StartCascade').length, 1);
      const errDeletes = errRpcs.filter((r) => r.method === 'DeleteCascadeTrajectory');
      assert.equal(
        errDeletes.length,
        1,
        'failed post-fork calibration query must delete the orphaned forked cascade',
      );
      assert.equal(
        fake.cascades.has(errDeletes[0].body.cascadeId),
        false,
        'deleted forked cascade must not remain on fake server',
      );

      // (b) Unexpected non-SYSTEM_MESSAGE/DONE extra step after fork -> deletes forked cascade and falls back to Step 5 StartCascade
      fake.setExtraForkSteps([
        { type: 'CORTEX_STEP_TYPE_ERROR_MESSAGE', status: 'CORTEX_STEP_STATUS_ERROR' },
      ]);
      const rpcsBeforeUnexpected = fake.rpcLog.length;
      fake.enqueueScenario({ text: ['Fallback after unexpected step'] });
      const resUnexpected = await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-calib-unexpected',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-calib',
          tools: [],
          messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2-unexpected')],
        }),
      );
      fake.setExtraForkSteps([]);
      assert.equal(resUnexpected.text, 'Fallback after unexpected step');
      await new Promise((r) => setTimeout(r, 30));

      const unexpectedRpcs = fake.rpcLog.slice(rpcsBeforeUnexpected);
      assert.ok(unexpectedRpcs.filter((r) => r.method === 'ForkConversation').length >= 1);
      assert.equal(unexpectedRpcs.filter((r) => r.method === 'StartCascade').length, 1);
      const unexpectedDeletes = unexpectedRpcs.filter(
        (r) => r.method === 'DeleteCascadeTrajectory',
      );
      assert.ok(
        unexpectedDeletes.length >= 1,
        'unexpected extra fork step must fail closed and delete every aborted fork cascade',
      );
      for (const del of unexpectedDeletes) {
        assert.equal(fake.cascades.has(del.body.cascadeId), false);
      }
    } finally {
      await runtime.dispose();
    }
  });

  it('Fork-Only: failed-tail retry GC deletes superseded failed cascades without archiving while preserving /tree rewind and cross-toolset archival', async () => {
    const isolatedHome = makeTempDir('pi-agy-gc-vs-archive-');
    try {
      const { runtime, fakes } = createTestRuntime(
        { isolatedHome },
        { persistentHomeDir: isolatedHome },
      );
      try {
        await runtime.listModels();
        const fake = fakes[0];

        // Turn 1 + Turn 2 -> cid1
        fake.enqueueScenario({ text: ['A1'] });
        await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-gc',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-gc',
            tools: [TOOL_READ],
            messages: [userMsg('U1')],
          }),
        );
        fake.enqueueScenario({ text: ['A2'] });
        await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-gc',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-gc',
            tools: [TOOL_READ],
            messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2')],
          }),
        );
        const cid1 = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-gc').cascadeId;

        // Fail Turn 3 twice in a row with trailing error steps -> each retry forks from tip [A1, A2]
        // and MUST delete the superseded failed-tail cascade without creating any archived branch:* entry!
        const failTurn3Scenario = async (ctx) => {
          const uIdx = ctx.appendStep({
            type: 'CORTEX_STEP_TYPE_USER_INPUT',
            status: 'CORTEX_STEP_STATUS_DONE',
          });
          const eIdx = ctx.appendStep({
            type: 'CORTEX_STEP_TYPE_ERROR_MESSAGE',
            status: 'CORTEX_STEP_STATUS_ERROR',
            errorMessage: { error: { userErrorMessage: 'retryable tip error' } },
          });
          ctx.pushUpdate({
            status: 'CASCADE_RUN_STATUS_IDLE',
            mainTrajectoryUpdate: {
              stepsUpdate: {
                indices: [uIdx, eIdx],
                steps: [ctx.cascade.steps[uIdx], ctx.cascade.steps[eIdx]],
              },
            },
          });
        };

        fake.enqueueScenario(failTurn3Scenario);
        const err1 = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-gc',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-gc',
            tools: [TOOL_READ],
            messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2'), assistantMsg('A2'), userMsg('U3-fail-1')],
          }),
        );
        assert.ok(err1.errorEvent);

        fake.enqueueScenario(failTurn3Scenario);
        const err2 = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-gc',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-gc',
            tools: [TOOL_READ],
            messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2'), assistantMsg('A2'), userMsg('U3-fail-2')],
          }),
        );
        assert.ok(err2.errorEvent);
        const cid2 = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-gc').cascadeId;
        assert.notEqual(cid2, cid1);

        fake.enqueueScenario({ text: ['A3-ok'] });
        const ok3 = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-gc',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-gc',
            tools: [TOOL_READ],
            messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2'), assistantMsg('A2'), userMsg('U3-ok')],
          }),
        );
        assert.equal(ok3.text, 'A3-ok');
        const cid3 = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-gc').cascadeId;
        assert.notEqual(cid3, cid2);

        await new Promise((r) => setTimeout(r, 40));

        const diskAfterRetries = JSON.parse(
          readFileSync(join(isolatedHome, 'sessions.json'), 'utf8'),
        ).sessions;
        assert.equal(
          diskAfterRetries.filter((s) => s.sessionId.startsWith('branch:')).length,
          0,
          'failed-tail tip retries must NOT archive covered cascades',
        );
        assert.equal(fake.cascades.has(cid1), false, 'superseded failed cid1 must be deleted');
        assert.equal(fake.cascades.has(cid2), false, 'superseded failed cid2 must be deleted');

        // /tree non-tip rewind to Turn 1 MUST archive cid3 (since cid3 has A2, A3 not covered by rewind)
        fake.enqueueScenario({ text: ['A2-branchB'] });
        const rewindRes = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-gc',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-gc',
            tools: [TOOL_READ],
            messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2-branchB')],
          }),
        );
        assert.equal(rewindRes.text, 'A2-branchB');
        const cid4 = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-gc').cascadeId;
        assert.notEqual(cid4, cid3);
        const diskAfterRewind = JSON.parse(
          readFileSync(join(isolatedHome, 'sessions.json'), 'utf8'),
        ).sessions;
        assert.ok(
          diskAfterRewind.some((s) => s.sessionId === `branch:${cid3}` && s.ownerSessionId === 'sess-gc'),
          'non-tip /tree rewind must archive cid3 as an owned branch',
        );
        assert.equal(fake.cascades.has(cid3), true, 'archived cid3 must NOT be deleted');

        // Cross-toolset switch (different tools -> different toolsetDigest) MUST archive cid4
        fake.enqueueScenario({ text: ['Cross-toolset reply'] });
        const crossToolRes = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-gc',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-gc',
            tools: [TOOL_READ, TOOL_WRITE],
            messages: [
              userMsg('U1'),
              assistantMsg('A1'),
              userMsg('U2-branchB'),
              assistantMsg('A2-branchB'),
              userMsg('U3-new-tools'),
            ],
          }),
        );
        assert.equal(crossToolRes.text, 'Cross-toolset reply');
        const diskAfterToolset = JSON.parse(
          readFileSync(join(isolatedHome, 'sessions.json'), 'utf8'),
        ).sessions;
        assert.ok(
          diskAfterToolset.some((s) => s.sessionId === `branch:${cid4}` && s.ownerSessionId === 'sess-gc'),
          'cross-toolset replacement must archive cid4 instead of deleting it',
        );
        assert.equal(fake.cascades.has(cid4), true, 'cross-toolset archived cid4 must NOT be deleted');
      } finally {
        await runtime.dispose();
      }
    } finally {
      rmSync(isolatedHome, { recursive: true, force: true });
    }
  });

  it('Fork-Only: non-user-only tail falls through Step 3 to Step 4 longest-prefix Fork', async () => {
    const isolatedHome = makeTempDir('pi-agy-nonuser-tail-');
    try {
      const { runtime, fakes } = createTestRuntime(
        { isolatedHome },
        { persistentHomeDir: isolatedHome },
      );
      try {
        await runtime.listModels();
        const fake = fakes[0];

        // Build a 3-turn branch A: [U1, A1, U2, A2, U3, A3] -> cidA
        fake.enqueueScenario({ text: ['A1'] });
        await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-nonuser',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-nu',
            tools: [],
            messages: [userMsg('U1')],
          }),
        );
        fake.enqueueScenario({ text: ['A2'] });
        await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-nonuser',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-nu',
            tools: [],
            messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2')],
          }),
        );
        fake.enqueueScenario({ text: ['A3'] });
        await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-nonuser',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-nu',
            tools: [],
            messages: [
              userMsg('U1'),
              assistantMsg('A1'),
              userMsg('U2'),
              assistantMsg('A2'),
              userMsg('U3'),
            ],
          }),
        );
        const cidA = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-nonuser').cascadeId;

        // Rewind to root-jump/branch B so currentSession is now [U1, A1] on cidB?
        // Wait: rewind to Turn 1 [U1, A1] + U2-B -> currentSession is cidB with [A1, B2], cidA is archived.
        // Better: create a peer session with only [U1, A1] as its tip anchor, while sess-nonuser has [U1, A1, U2, A2, U3, A3].
        fake.enqueueScenario({ text: ['A1'] });
        await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-short-tip',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-nu',
            tools: [],
            messages: [userMsg('U1')],
          }),
        );
        const shortCid = runtime
          .getStatus()
          .sessions.find((s) => s.sessionId === 'sess-short-tip').cascadeId;

        // Now sess-short-tip (whose clean tip is [U1, A1]) receives [U1, A1, U2, A2, U3-new].
        // Tail after [U1, A1] is [U2, A2, U3-new] (NOT user-only!).
        // Step 3 MUST skip continuing shortCid, falling through to Step 4 which forks from cidA's longer [U1, A1, U2, A2] anchor!
        const rpcsBefore = fake.rpcLog.length;
        fake.enqueueScenario({ text: ['Forked from longer peer'] });
        const res = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-short-tip',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-nu',
            tools: [],
            messages: [
              userMsg('U1'),
              assistantMsg('A1'),
              userMsg('U2'),
              assistantMsg('A2'),
              userMsg('U3-new'),
            ],
          }),
        );
        assert.equal(res.text, 'Forked from longer peer');
        const rpcs = fake.rpcLog.slice(rpcsBefore);
        const forkCalls = rpcs.filter((r) => r.method === 'ForkConversation');
        assert.equal(forkCalls.length, 1);
        assert.equal(
          forkCalls[0].body.sourceCascadeId,
          cidA,
          'Step 3 must skip non-user-only tail so Step 4 forks from longer-prefix cidA',
        );
        assert.equal(forkCalls[0].body.forkAtStepIndex, 3);
        const sendRpc = rpcs.find((r) => r.method === 'SendUserCascadeMessage');
        assert.notEqual(sendRpc.body.cascadeId, shortCid);
        assert.equal(sendRpc.body.items[0].text.includes('<conversation_history>'), false);
      } finally {
        await runtime.dispose();
      }
    } finally {
      rmSync(isolatedHome, { recursive: true, force: true });
    }
  });

  it('Fork-Only: #ensureSessionCapacity fails fast before ForkConversation with zero leaked cascades', async () => {
    const { runtime, fakes } = createTestRuntime({ maxLiveSessions: 1 });
    try {
      await runtime.listModels();
      const fake = fakes[0];

      // Seed sess-busy with Turn 1 anchor
      fake.enqueueScenario({ text: ['A1'] });
      await collectTurn(
        runtime.runTurn({
          sessionId: 'sess-busy',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-cap',
          tools: [],
          messages: [userMsg('U1')],
        }),
      );

      // Start an in-flight turn on sess-busy so it occupies the 1 live session slot and is NOT evictable
      let enteredBusy;
      let releaseBusy;
      const busyStarted = new Promise((r) => {
        enteredBusy = r;
      });
      const busyGate = new Promise((r) => {
        releaseBusy = r;
      });
      fake.enqueueScenario(async (ctx) => {
        enteredBusy();
        await busyGate;
        const uIdx = ctx.appendStep({
          type: 'CORTEX_STEP_TYPE_USER_INPUT',
          status: 'CORTEX_STEP_STATUS_DONE',
        });
        const pIdx = ctx.appendStep({
          type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
          status: 'CORTEX_STEP_STATUS_DONE',
          plannerResponse: { response: 'Busy done' },
        });
        ctx.addUsage({ inputTokens: 10, outputTokens: 5 }, pIdx);
        ctx.pushUpdate({
          status: 'CASCADE_RUN_STATUS_IDLE',
          mainTrajectoryUpdate: {
            stepsUpdate: {
              indices: [uIdx, pIdx],
              steps: [ctx.cascade.steps[uIdx], ctx.cascade.steps[pIdx]],
            },
          },
        });
      });

      const busyTurnPromise = collectTurn(
        runtime.runTurn({
          sessionId: 'sess-busy',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-cap',
          tools: [],
          messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2-busy')],
        }),
      );
      await busyStarted;

      // Now sess-peer matches sess-busy's Turn 1 anchor as a fork candidate, but maxLiveSessions=1 is full!
      // Step 4 MUST fail fast with resource_exhausted BEFORE calling ForkConversation (0 forks, 0 leaked cascades).
      const forksBefore = fake.rpcLog.filter((r) => r.method === 'ForkConversation').length;
      const cascadesBefore = fake.cascades.size;
      await assert.rejects(
        collectTurn(
          runtime.runTurn({
            sessionId: 'sess-peer',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-cap',
            tools: [],
            messages: [userMsg('U1'), assistantMsg('A1'), userMsg('U2-peer')],
          }),
        ),
        (err) => err instanceof LgsvrError && err.code === 'resource_exhausted',
      );
      assert.equal(
        fake.rpcLog.filter((r) => r.method === 'ForkConversation').length,
        forksBefore,
        '#ensureSessionCapacity must fail fast before ForkConversation',
      );
      assert.equal(fake.cascades.size, cascadesBefore, 'zero cascades may be leaked');

      releaseBusy();
      const busyRes = await busyTurnPromise;
      assert.equal(busyRes.text, 'Busy done');
    } finally {
      await runtime.dispose();
    }
  });

  it('57. #computeTrajectoryVerification invalidates and deletes a pre-truncated persisted cascade and recovers via Step 5 Replay', async () => {
    const home = makeTempDir();
    const trajectoryStore = createTrajectoryStore();

    try {
      // Phase 1: persist a clean Turn 1 cascade to sessions.json
      const { runtime: rt1 } = createTestRuntime(
        {},
        { persistentHomeDir: home, trajectoryStore },
      );
      let firstCid = '';
      let firstText = '';
      try {
        const r1 = await collectTurn(
          rt1.runTurn({
            sessionId: 'sess-pretrunc',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-trunc',
            tools: [],
            messages: [userMsg('U1')],
          }),
        );
        assert.equal(r1.doneEvent?.stopReason, 'stop');
        firstText = r1.text;
        firstCid = rt1.getStatus().sessions[0].cascadeId;
        assert.ok(firstCid);
      } finally {
        await rt1.dispose();
      }

      // Inject silent truncation into the persisted cascade's generatorMetadata before runtime 2 starts
      const persisted = trajectoryStore.cascades.get(firstCid);
      assert.ok(persisted);
      persisted.generatorMetadata[0] = {
        chatModel: {
          usage: { inputTokens: 100, outputTokens: 10 },
          chatStartMetadata: {
            startStepIndex: 1,
            contextWindowMetadata: { truncationReason: 'TRUNCATION_REASON_MAX_TOKEN_LIMIT' },
          },
        },
      };

      // Phase 2: new runtime verifies persisted cascade -> detects truncation -> deletes c1 -> Step 5 Replay
      const { runtime: rt2, fakes: fakes2 } = createTestRuntime(
        {},
        { persistentHomeDir: home, trajectoryStore },
      );
      try {
        const r2 = await collectTurn(
          rt2.runTurn({
            sessionId: 'sess-pretrunc',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-trunc',
            tools: [],
            messages: [userMsg('U1'), assistantMsg(firstText), userMsg('U2')],
          }),
        );
        assert.equal(r2.doneEvent?.stopReason, 'stop');
        const fake2 = fakes2[0];
        assert.equal(
          fake2.rpcLog.some(
            (r) => r.method === 'DeleteCascadeTrajectory' && r.body.cascadeId === firstCid,
          ),
          true,
        );
        assert.equal(fake2.rpcLog.filter((r) => r.method === 'ForkConversation').length, 0);
        assert.equal(fake2.cascades.has(firstCid), false);
        const newCid = rt2.getStatus().sessions[0].cascadeId;
        assert.notEqual(newCid, firstCid);
      } finally {
        await rt2.dispose();
      }
    } finally {
      rmSync(home, { recursive: true, force: true });
    }
  });

  it('58. live silent-truncation protocol_error evicts session from #sessions and sessions.json, awaits DeleteCascadeTrajectory, and replays cleanly on next turn', async () => {
    const home = makeTempDir();
    try {
      const { runtime, fakes } = createTestRuntime({}, { persistentHomeDir: home });
      try {
        // Turn 1 settles cleanly -> c1
        const r1 = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-live-trunc',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-live',
            tools: [],
            messages: [userMsg('U1')],
          }),
        );
        assert.equal(r1.doneEvent?.stopReason, 'stop');
        const c1 = runtime.getStatus().sessions[0].cascadeId;
        const fake = fakes[0];

        // Turn 2 reports silent truncation on c1
        fake.enqueueScenario(async (ctx) => {
          const uIdx = ctx.appendStep({
            type: 'CORTEX_STEP_TYPE_USER_INPUT',
            status: 'CORTEX_STEP_STATUS_DONE',
          });
          const pIdx = ctx.appendStep({
            type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
            status: 'CORTEX_STEP_STATUS_DONE',
            plannerResponse: { response: 'Truncated reply' },
          });
          ctx.cascade.generatorMetadata.push({
            chatModel: {
              usage: { inputTokens: 100, outputTokens: 10 },
              chatStartMetadata: {
                startStepIndex: 2,
                contextWindowMetadata: { truncationReason: 'TRUNCATION_REASON_MAX_TOKEN_LIMIT' },
              },
            },
          });
          ctx.cascade.metaStepIndices.push(pIdx);
          ctx.pushUpdate({
            status: 'CASCADE_RUN_STATUS_IDLE',
            mainTrajectoryUpdate: {
              stepsUpdate: {
                indices: [uIdx, pIdx],
                steps: [ctx.cascade.steps[uIdx], ctx.cascade.steps[pIdx]],
              },
            },
          });
        });

        const r2 = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-live-trunc',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-live',
            tools: [],
            messages: [userMsg('U1'), assistantMsg(r1.text), userMsg('U2')],
          }),
        );
        assert.equal(r2.doneEvent, null);
        assert.ok(r2.errorEvent);
        assert.equal(isSilentContextTruncationError(r2.errorEvent), true);
        assert.equal(r2.errorEvent.retryable, false);

        // Session evicted from #sessions and sessions.json, and c1 deleted BEFORE runTurn finishes
        assert.equal(runtime.getStatus().sessions.length, 0);
        const onDisk = JSON.parse(readFileSync(join(home, 'sessions.json'), 'utf8'));
        assert.equal(onDisk.sessions.length, 0);
        assert.equal(fake.cascades.has(c1), false);
        assert.equal(
          fake.rpcLog.some(
            (r) => r.method === 'DeleteCascadeTrajectory' && r.body.cascadeId === c1,
          ),
          true,
        );

        // Turn 3 replays cleanly without looping
        const r3 = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-live-trunc',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-live',
            tools: [],
            messages: [userMsg('U1'), assistantMsg(r1.text), userMsg('U2')],
          }),
        );
        assert.equal(r3.doneEvent?.stopReason, 'stop');
        assert.equal(fake.rpcLog.filter((r) => r.method === 'ForkConversation').length, 0);
        const c2 = runtime.getStatus().sessions[0].cascadeId;
        assert.notEqual(c2, c1);
      } finally {
        await runtime.dispose();
      }
    } finally {
      rmSync(home, { recursive: true, force: true });
    }
  });

  it('59. canceled truncated turn (cancelAndSettle) and early iterator.return() before error pull both evict and delete poisoned cascade', async () => {
    const home = makeTempDir();
    try {
      const { runtime, fakes } = createTestRuntime({}, { persistentHomeDir: home });
      try {
        // Subcase A: cancelAndSettle() detects silent truncation
        const r1 = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-cancel-trunc',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-cancel',
            tools: [],
            messages: [userMsg('U1')],
          }),
        );
        const c1 = runtime.getStatus().sessions[0].cascadeId;
        const fake = fakes[0];

        const ac = new AbortController();
        fake.enqueueScenario(async (ctx) => {
          const uIdx = ctx.appendStep({
            type: 'CORTEX_STEP_TYPE_USER_INPUT',
            status: 'CORTEX_STEP_STATUS_DONE',
          });
          const pIdx = ctx.appendStep({
            type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
            status: 'CORTEX_STEP_STATUS_GENERATING',
            plannerResponse: { response: 'partial chunk' },
          });
          ctx.cascade.generatorMetadata.push({
            chatModel: {
              usage: { inputTokens: 80, outputTokens: 5 },
              chatStartMetadata: { checkpointIndex: 0 },
            },
          });
          ctx.cascade.metaStepIndices.push(pIdx);
          ctx.pushUpdate({
            status: 'CASCADE_RUN_STATUS_RUNNING',
            mainTrajectoryUpdate: {
              stepsUpdate: {
                indices: [uIdx, pIdx],
                steps: [ctx.cascade.steps[uIdx], ctx.cascade.steps[pIdx]],
              },
            },
          });
          await new Promise((resolve) => {
            if (ctx.signal.aborted) resolve();
            else ctx.signal.addEventListener('abort', resolve, { once: true });
          });
        });

        const cancelEvents = [];
        for await (const ev of runtime.runTurn({
          sessionId: 'sess-cancel-trunc',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-cancel',
          tools: [],
          messages: [userMsg('U1'), assistantMsg(r1.text), userMsg('U2')],
          signal: ac.signal,
        })) {
          cancelEvents.push(ev);
          if (ev.type === 'text_delta') {
            ac.abort();
          }
        }

        assert.equal(
          cancelEvents.some((e) => e.type === 'error' && e.error.code === 'canceled'),
          true,
        );
        assert.equal(runtime.getStatus().sessions.length, 0);
        const diskAfterCancel = JSON.parse(readFileSync(join(home, 'sessions.json'), 'utf8'));
        assert.equal(diskAfterCancel.sessions.length, 0);
        assert.equal(fake.cascades.has(c1), false);
        assert.equal(
          fake.rpcLog.some(
            (r) => r.method === 'DeleteCascadeTrajectory' && r.body.cascadeId === c1,
          ),
          true,
        );

        // Subcase B: early consumer iterator.return() BEFORE consuming queued error event
        const r2 = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-early-return',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-early',
            tools: [],
            messages: [userMsg('U1')],
          }),
        );
        const c2 = runtime.getStatus().sessions.find((s) => s.sessionId === 'sess-early-return').cascadeId;

        let releaseIdle;
        const idleGate = new Promise((res) => {
          releaseIdle = res;
        });
        fake.enqueueScenario(async (ctx) => {
          const uIdx = ctx.appendStep({
            type: 'CORTEX_STEP_TYPE_USER_INPUT',
            status: 'CORTEX_STEP_STATUS_DONE',
          });
          const pIdx = ctx.appendStep({
            type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
            status: 'CORTEX_STEP_STATUS_GENERATING',
            plannerResponse: { response: 'first part' },
          });
          ctx.pushUpdate({
            status: 'CASCADE_RUN_STATUS_RUNNING',
            mainTrajectoryUpdate: {
              stepsUpdate: {
                indices: [uIdx, pIdx],
                steps: [ctx.cascade.steps[uIdx], ctx.cascade.steps[pIdx]],
              },
            },
          });
          await idleGate;
          ctx.updateStep(pIdx, {
            type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
            status: 'CORTEX_STEP_STATUS_DONE',
            plannerResponse: { response: 'first part finished' },
          });
          ctx.cascade.generatorMetadata.push({
            chatModel: {
              usage: { inputTokens: 90, outputTokens: 12 },
              chatStartMetadata: { stepsCoveredByCheckpoint: [0, 1] },
            },
          });
          ctx.cascade.metaStepIndices.push(pIdx);
          ctx.pushUpdate({
            status: 'CASCADE_RUN_STATUS_IDLE',
            mainTrajectoryUpdate: {
              stepsUpdate: { indices: [pIdx], steps: [ctx.cascade.steps[pIdx]] },
            },
          });
        });

        const gen = runtime.runTurn({
          sessionId: 'sess-early-return',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-early',
          tools: [],
          messages: [userMsg('U1'), assistantMsg(r2.text), userMsg('U2')],
        });

        const firstEv = await gen.next();
        assert.equal(firstEv.done, false);
        assert.equal(firstEv.value.type, 'text_delta');

        const activeSub = [...fake.cascades.get(c2).subscribers][0];
        assert.ok(activeSub);
        const streamClosed = new Promise((resolve) => {
          activeSub.once('close', resolve);
          activeSub.req?.once('close', resolve);
        });

        // Release IDLE + truncated metadata, wait for TurnCoordinator.#settleIdle -> #failTurn
        // to abort/close the StreamAgentStateUpdates stream WITHOUT calling gen.next() again.
        releaseIdle();
        await streamClosed;

        // Consumer closes iterator early before pulling { type: 'error' }
        await gen.return(undefined);

        assert.equal(runtime.getStatus().sessions.length, 0);
        const diskAfterReturn = JSON.parse(readFileSync(join(home, 'sessions.json'), 'utf8'));
        assert.equal(diskAfterReturn.sessions.length, 0);
        assert.equal(fake.cascades.has(c2), false);
        assert.equal(
          fake.rpcLog.some(
            (r) => r.method === 'DeleteCascadeTrajectory' && r.body.cascadeId === c2,
          ),
          true,
        );
      } finally {
        await runtime.dispose();
      }
    } finally {
      rmSync(home, { recursive: true, force: true });
    }
  });

  it('60. unsettled dirty turn forces #computeTrajectoryVerification on next turn (clean 0-trailing continues with 0 forks; truncated deletes + replays)', async () => {
    const home = makeTempDir();
    try {
      const { runtime, fakes } = createTestRuntime(
        { cancelTimeoutMs: 50 },
        { persistentHomeDir: home },
      );
      try {
        // 1. Clean Turn 1 -> c1
        const r1 = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-unsettled-clean',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-dirty',
            tools: [],
            messages: [userMsg('U1')],
          }),
        );
        const c1 = runtime.getStatus().sessions[0].cascadeId;
        const fake = fakes[0];

        // 2. Turn 2 aborts with suppressCancelIdle=true and 0 new steps appended -> unsettled dirty (verified=false)
        fake.setSuppressCancelIdle(true);
        const acClean = new AbortController();
        let resolveTurn2Started;
        const turn2Started = new Promise((resolve) => {
          resolveTurn2Started = resolve;
        });
        fake.enqueueScenario(async (ctx) => {
          ctx.pushUpdate({ status: 'CASCADE_RUN_STATUS_RUNNING' });
          setImmediate(resolveTurn2Started);
          await new Promise((resolve) => {
            if (ctx.signal.aborted) resolve();
            else ctx.signal.addEventListener('abort', resolve, { once: true });
          });
        });
        const turn2Gen = runtime.runTurn({
          sessionId: 'sess-unsettled-clean',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-dirty',
          tools: [],
          messages: [userMsg('U1'), assistantMsg(r1.text), userMsg('U2')],
          signal: acClean.signal,
        });
        const firstNext = turn2Gen.next();
        await turn2Started;
        await new Promise((r) => setImmediate(r));
        acClean.abort();
        await firstNext;
        for await (const _ev of turn2Gen) {
          // drain
        }
        fake.setSuppressCancelIdle(false);
        assert.equal(runtime.getStatus().sessions[0].dirty, true);

        // 3. Turn 3 must run #computeTrajectoryVerification (GetCascadeTrajectorySteps + Meta),
        // see clean cascade with 0 trailing steps, and continue on c1 with 0 forks!
        const rpcsBeforeTurn3 = fake.rpcLog.length;
        const startCountBeforeTurn3 = fake.rpcLog.filter((r) => r.method === 'StartCascade').length;
        const r3 = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-unsettled-clean',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-dirty',
            tools: [],
            messages: [userMsg('U1'), assistantMsg(r1.text), userMsg('U2')],
          }),
        );
        assert.equal(r3.doneEvent?.stopReason, 'stop');
        assert.equal(runtime.getStatus().sessions[0].cascadeId, c1);
        assert.equal(fake.rpcLog.filter((r) => r.method === 'ForkConversation').length, 0);
        assert.equal(
          fake.rpcLog.filter((r) => r.method === 'StartCascade').length,
          startCountBeforeTurn3,
        );
        const turn3Rpcs = fake.rpcLog.slice(rpcsBeforeTurn3);
        const turn3SendIdx = turn3Rpcs.findIndex(
          (r) => r.method === 'SendUserCascadeMessage' && r.body.cascadeId === c1,
        );
        assert.ok(turn3SendIdx > 0);
        const preSendRpcs = turn3Rpcs.slice(0, turn3SendIdx);
        assert.equal(
          preSendRpcs.some(
            (r) =>
              r.method === 'GetCascadeTrajectoryGeneratorMetadata' && r.body.cascadeId === c1,
          ),
          true,
        );
        assert.equal(
          preSendRpcs.some(
            (r) =>
              r.method === 'GetCascadeTrajectorySteps' &&
              r.body.cascadeId === c1 &&
              (r.body.stepOffset ?? 0) === 0,
          ),
          true,
        );

        // 4. Now repeat with Turn 4 unsettled dirty + truncated metadata on c1 -> Turn 5 deletes c1 and replays c2!
        fake.setSuppressCancelIdle(true);
        const acTrunc = new AbortController();
        let resolveTurn4Started;
        const turn4Started = new Promise((resolve) => {
          resolveTurn4Started = resolve;
        });
        fake.enqueueScenario(async (ctx) => {
          ctx.cascade.generatorMetadata.push({
            chatModel: {
              usage: { inputTokens: 200, outputTokens: 5 },
              chatStartMetadata: { startStepIndex: 4 },
            },
          });
          const uIdx = ctx.appendStep({
            type: 'CORTEX_STEP_TYPE_USER_INPUT',
            status: 'CORTEX_STEP_STATUS_DONE',
          });
          const pIdx = ctx.appendStep({
            type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
            status: 'CORTEX_STEP_STATUS_GENERATING',
            plannerResponse: { response: 't4-partial' },
          });
          ctx.pushUpdate({
            status: 'CASCADE_RUN_STATUS_RUNNING',
            mainTrajectoryUpdate: {
              stepsUpdate: {
                indices: [uIdx, pIdx],
                steps: [ctx.cascade.steps[uIdx], ctx.cascade.steps[pIdx]],
              },
            },
          });
          resolveTurn4Started();
          await new Promise((resolve) => {
            if (ctx.signal.aborted) resolve();
            else ctx.signal.addEventListener('abort', resolve, { once: true });
          });
        });
        const turn4Gen = runtime.runTurn({
          sessionId: 'sess-unsettled-clean',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys-dirty',
          tools: [],
          messages: [userMsg('U1'), assistantMsg(r1.text), userMsg('U2'), assistantMsg(r3.text), userMsg('U3')],
          signal: acTrunc.signal,
        });
        const turn4First = await turn4Gen.next();
        assert.equal(turn4First.done, false);
        assert.equal(turn4First.value.type, 'text_delta');
        await turn4Started;
        acTrunc.abort();
        for await (const _ev of turn4Gen) {
          // drain
        }
        fake.setSuppressCancelIdle(false);

        const r5 = await collectTurn(
          runtime.runTurn({
            sessionId: 'sess-unsettled-clean',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-dirty',
            tools: [],
            messages: [userMsg('U1'), assistantMsg(r1.text), userMsg('U2'), assistantMsg(r3.text), userMsg('U3')],
          }),
        );
        assert.equal(r5.doneEvent?.stopReason, 'stop');
        assert.equal(fake.cascades.has(c1), false);
        assert.notEqual(runtime.getStatus().sessions[0].cascadeId, c1);
        assert.equal(fake.rpcLog.filter((r) => r.method === 'ForkConversation').length, 0);
      } finally {
        await runtime.dispose();
      }
    } finally {
      rmSync(home, { recursive: true, force: true });
    }
  });

  it('61. Step 4 post-fork calibration updates lastMetaCount to forkedMeta.length (preventing false negative) and rejects truncated forked cascades', async () => {
    const home = makeTempDir();
    const trajectoryStore = createTrajectoryStore();
    try {
      // Part A: anchor.metaCount > forkedMeta.length calibration prevents post-fork false negative
      const { runtime: rt1 } = createTestRuntime({}, { persistentHomeDir: home, trajectoryStore });
      let c1 = '';
      let t1Text = '';
      try {
        const r1 = await collectTurn(
          rt1.runTurn({
            sessionId: 'sess-fork-cal',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-fork-cal',
            tools: [],
            messages: [userMsg('U1')],
          }),
        );
        t1Text = r1.text;
        const r2 = await collectTurn(
          rt1.runTurn({
            sessionId: 'sess-fork-cal',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-fork-cal',
            tools: [],
            messages: [userMsg('U1'), assistantMsg(t1Text), userMsg('U2')],
          }),
        );
        assert.equal(r2.doneEvent?.stopReason, 'stop');
        c1 = rt1.getStatus().sessions[0].cascadeId;
      } finally {
        await rt1.dispose();
      }

      // Bump Turn 1 anchor's metaCount on disk to simulate an earlier #phaseMetaWatermark overshoot;
      // #computeTrajectoryVerification clamps anchor[0].metaCount to source's total metaCount (2),
      // while ForkConversation at anchor[0] (stepCount=2 -> forkAt=1) returns only 1 metadata entry!
      const sessionsFilePath = join(home, 'sessions.json');
      const saved = JSON.parse(readFileSync(sessionsFilePath, 'utf8'));
      saved.sessions[0].turnAnchors[0].metaCount = 5;
      writeFileSync(sessionsFilePath, JSON.stringify(saved), 'utf8');

      const { runtime: rt2, fakes: fakes2 } = createTestRuntime(
        {},
        { persistentHomeDir: home, trajectoryStore },
      );
      try {
        // Trigger Step 4 fork from anchor[0] (diverging at U2-alt) and emit truncated metadata at index 1
        // on the forked cascade. Without Step 4 calibration, lastMetaCount would stay 2 and slice(2)
        // would miss index 1!
        await rt2.listModels();
        const fake2 = fakes2[0];
        fake2.enqueueScenario(async (ctx) => {
          const uIdx = ctx.appendStep({
            type: 'CORTEX_STEP_TYPE_USER_INPUT',
            status: 'CORTEX_STEP_STATUS_DONE',
          });
          const pIdx = ctx.appendStep({
            type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
            status: 'CORTEX_STEP_STATUS_DONE',
            plannerResponse: { response: 'Forked truncated response' },
          });
          ctx.cascade.generatorMetadata.push({
            chatModel: {
              usage: { inputTokens: 120, outputTokens: 10 },
              chatStartMetadata: { startStepIndex: 2 },
            },
          });
          ctx.cascade.metaStepIndices.push(pIdx);
          ctx.pushUpdate({
            status: 'CASCADE_RUN_STATUS_IDLE',
            mainTrajectoryUpdate: {
              stepsUpdate: {
                indices: [uIdx, pIdx],
                steps: [ctx.cascade.steps[uIdx], ctx.cascade.steps[pIdx]],
              },
            },
          });
        });

        const forkedRes = await collectTurn(
          rt2.runTurn({
            sessionId: 'sess-fork-cal',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-fork-cal',
            tools: [],
            messages: [userMsg('U1'), assistantMsg(t1Text), userMsg('U2-alt')],
          }),
        );
        const partAForks = fake2.rpcLog.filter((r) => r.method === 'ForkConversation');
        assert.equal(partAForks.length, 1);
        assert.equal(partAForks[0].body.sourceCascadeId, c1);
        assert.equal(forkedRes.doneEvent, null);
        assert.ok(forkedRes.errorEvent);
        assert.equal(isSilentContextTruncationError(forkedRes.errorEvent), true);

        // Part B: Step 4 fails closed and deletes createdCascadeId if forked metadata itself contains silent truncation
        // First create a fresh clean source cascade c_src
        const rSrc = await collectTurn(
          rt2.runTurn({
            sessionId: 'sess-fork-src',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-fork-cal',
            tools: [],
            messages: [userMsg('S1')],
          }),
        );
        assert.equal(rSrc.doneEvent?.stopReason, 'stop');
        const cSrc = rt2.getStatus().sessions.find((s) => s.sessionId === 'sess-fork-src').cascadeId;

        fake2.setExtraForkMeta([
          {
            chatModel: {
              chatStartMetadata: {
                contextWindowMetadata: { truncationReason: 'TRUNCATION_REASON_MAX_TOKEN_LIMIT' },
              },
            },
          },
        ]);
        const rpcsBeforePeer = fake2.rpcLog.length;
        const forksBefore = fake2.rpcLog.filter((r) => r.method === 'ForkConversation').length;
        const startsBefore = fake2.rpcLog.filter((r) => r.method === 'StartCascade').length;
        const existingCidsBefore = new Set(fake2.cascades.keys());

        const rPeer = await collectTurn(
          rt2.runTurn({
            sessionId: 'sess-fork-peer',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-fork-cal',
            tools: [],
            messages: [userMsg('S1'), assistantMsg(rSrc.text), userMsg('S2')],
          }),
        );
        assert.equal(rPeer.doneEvent?.stopReason, 'stop');
        const peerFinalCid = rt2.getStatus().sessions.find(
          (s) => s.sessionId === 'sess-fork-peer',
        ).cascadeId;
        const peerRpcs = fake2.rpcLog.slice(rpcsBeforePeer);
        const forkCalls = fake2.rpcLog.filter((r) => r.method === 'ForkConversation');
        assert.equal(forkCalls.length, forksBefore + 1);
        const startCalls = fake2.rpcLog.filter((r) => r.method === 'StartCascade');
        assert.equal(startCalls.length, startsBefore + 1);

        const forkIdx = peerRpcs.findIndex((r) => r.method === 'ForkConversation');
        assert.ok(forkIdx >= 0);
        const calMetaRpc = peerRpcs
          .slice(forkIdx + 1)
          .find(
            (r) =>
              r.method === 'GetCascadeTrajectoryGeneratorMetadata' &&
              r.body.cascadeId !== cSrc &&
              r.body.cascadeId !== peerFinalCid &&
              !existingCidsBefore.has(r.body.cascadeId),
          );
        assert.ok(calMetaRpc);
        const forkedCid = calMetaRpc.body.cascadeId;

        let deletedForked = false;
        for (let i = 0; i < 100; i++) {
          if (
            fake2.rpcLog
              .slice(rpcsBeforePeer)
              .some((r) => r.method === 'DeleteCascadeTrajectory' && r.body.cascadeId === forkedCid)
          ) {
            deletedForked = true;
            break;
          }
          await new Promise((r) => setTimeout(r, 5));
        }
        assert.equal(deletedForked, true, `Expected DeleteCascadeTrajectory for ${forkedCid}`);
        assert.equal(fake2.cascades.has(forkedCid), false);
      } finally {
        await rt2.dispose();
      }
    } finally {
      rmSync(home, { recursive: true, force: true });
    }
  });

  it('62. #verifySessionTrajectory + resetSession() race does not issue a duplicate DeleteCascadeTrajectory', async () => {
    const home = makeTempDir();
    const trajectoryStore = createTrajectoryStore();
    try {
      const { runtime: rt1 } = createTestRuntime({}, { persistentHomeDir: home, trajectoryStore });
      let c1 = '';
      let t1Text = '';
      try {
        const r1 = await collectTurn(
          rt1.runTurn({
            sessionId: 'sess-verify-reset',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-vr',
            tools: [],
            messages: [userMsg('U1')],
          }),
        );
        t1Text = r1.text;
        c1 = rt1.getStatus().sessions[0].cascadeId;
        assert.ok(c1);
      } finally {
        await rt1.dispose();
      }

      // Truncate c1 so #computeTrajectoryVerification returns { ok: false, staleCascadeIdToDelete: c1 }
      const persisted = trajectoryStore.cascades.get(c1);
      assert.ok(persisted);
      persisted.generatorMetadata[0] = {
        chatModel: {
          usage: { inputTokens: 100, outputTokens: 10 },
          chatStartMetadata: { startStepIndex: 1 },
        },
      };

      let resolveVerifyEntered;
      const verifyEntered = new Promise((r) => {
        resolveVerifyEntered = r;
      });
      let releaseVerify;
      const verifyGate = new Promise((r) => {
        releaseVerify = r;
      });

      let fake2;
      let proxyServer;
      const rt2 = new LgsvrRuntime(
        {
          microSettleMs: 15,
          cancelTimeoutMs: 1_000,
          unaryTimeoutMs: 5_000,
          sseKeepaliveMs: 5_000,
        },
        {
          async startServer(mcpUrl, mcpToken) {
            fake2 = await createFakeLgsvr({
              mcpUrl,
              mcpToken,
              trajectoryStore,
              persistentHomeDir: home,
            });
            const target = new URL(fake2.baseUrl);
            let interceptedOnce = false;
            proxyServer = createHttpServer((req, res) => {
              const chunks = [];
              req.on('data', (c) => chunks.push(c));
              req.on('end', async () => {
                const bodyBuf = Buffer.concat(chunks);
                if (
                  !interceptedOnce &&
                  req.url?.endsWith('/GetCascadeTrajectoryGeneratorMetadata') &&
                  bodyBuf.toString('utf8').includes(c1)
                ) {
                  interceptedOnce = true;
                  resolveVerifyEntered();
                  await verifyGate;
                }
                const proxyReq = httpRequest(
                  {
                    hostname: target.hostname,
                    port: Number(target.port),
                    path: req.url,
                    method: req.method,
                    headers: req.headers,
                    agent: false,
                  },
                  (proxyRes) => {
                    res.writeHead(proxyRes.statusCode ?? 500, proxyRes.headers);
                    proxyRes.pipe(res);
                  },
                );
                proxyReq.on('error', (err) => {
                  if (!res.headersSent) {
                    res.writeHead(502);
                  }
                  res.end(String(err));
                });
                if (bodyBuf.byteLength > 0) {
                  proxyReq.write(bodyBuf);
                }
                proxyReq.end();
              });
            });
            await new Promise((r) => proxyServer.listen(0, '127.0.0.1', r));
            const addr = proxyServer.address();
            const fakeHandle = fake2.toServerHandle({ persistentHomeDir: home });
            return {
              ...fakeHandle,
              baseUrl: `http://127.0.0.1:${addr.port}`,
              async dispose() {
                proxyServer.closeAllConnections();
                await new Promise((r) => proxyServer.close(r));
                await fakeHandle.dispose();
              },
            };
          },
        },
      );

      try {
        const turnPromise = collectTurn(
          rt2.runTurn({
            sessionId: 'sess-verify-reset',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys-vr',
            tools: [],
            messages: [userMsg('U1'), assistantMsg(t1Text), userMsg('U2')],
          }),
        );
        await verifyEntered;

        // Global resetSession() increments #resetEpoch and deletes c1 once
        await rt2.resetSession();
        releaseVerify();

        const turnRes = await turnPromise;
        assert.equal(turnRes.doneEvent?.stopReason, 'stop');
        await new Promise((r) => setTimeout(r, 30));
        const deletesForC1 = fake2.rpcLog.filter(
          (r) => r.method === 'DeleteCascadeTrajectory' && r.body.cascadeId === c1,
        );
        assert.equal(deletesForC1.length, 1);
      } finally {
        releaseVerify();
        await rt2.dispose();
      }
    } finally {
      rmSync(home, { recursive: true, force: true });
    }
  });
});
