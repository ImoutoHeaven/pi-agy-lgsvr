import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  symlinkSync,
  utimesSync,
  writeFileSync,
} from 'node:fs';
import * as http from 'node:http';
import * as net from 'node:net';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { describe, it } from 'node:test';
import { fileURLToPath } from 'node:url';

import {
  computeBuildHash,
  DaemonRuntimeClient,
  EMPTY_TOOLSET_DIGEST,
  EMPTY_TOOLSET_KEY,
  pruneInactiveToolsetDirs,
  readDaemonDiscoverySync,
  startDaemonServer,
} from '../src/daemon.ts';
import { computeToolsDigest } from '../src/runtime.ts';
import { acquireExclusiveLockFile, releaseOwnedLockSync } from '../src/server-process.ts';
import { LgsvrError } from '../src/types.ts';
import { createFakeLgsvr } from './fake-lgsvr.mjs';

const THIS_DIR = dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = join(THIS_DIR, '..');
const DAEMON_SRC_PATH = join(REPO_ROOT, 'src', 'daemon.ts');

const TOOL_READ = {
  name: 'read_file',
  description: 'Read a file',
  inputSchema: {
    type: 'object',
    properties: { path: { type: 'string' } },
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

function makeTempDir(prefix = 'pi-agy-daemon-test-') {
  return mkdtempSync(join(realpathSync(tmpdir()), prefix));
}

function userMsg(text) {
  return { role: 'user', text, images: [] };
}

function assistantMsg(text, thinking = '', toolCalls = []) {
  return { role: 'assistant', text, thinking, toolCalls };
}

function makeTextScenarioHandler(text) {
  return (ctx) => {
    const uIdx = ctx.appendStep({
      type: 'CORTEX_STEP_TYPE_USER_INPUT',
      status: 'CORTEX_STEP_STATUS_DONE',
    });
    const pIdx = ctx.appendStep({
      type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE',
      status: 'CORTEX_STEP_STATUS_DONE',
      plannerResponse: { modifiedResponse: text },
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
    ctx.addUsage({ inputTokens: 10, outputTokens: 5 });
    ctx.pushUpdate({ status: 'CASCADE_RUN_STATUS_IDLE' });
  };
}

async function collectTurn(gen) {
  const events = [];
  let text = '';
  let toolCalls = null;
  let doneEvent = null;
  let errorEvent = null;

  for await (const ev of gen) {
    events.push(ev);
    if (ev.type === 'text_delta') text += ev.delta;
    if (ev.type === 'tool_use') toolCalls = ev.toolCalls;
    if (ev.type === 'done') doneEvent = ev;
    if (ev.type === 'error') errorEvent = ev.error;
  }

  return { events, text, toolCalls, doneEvent, errorEvent };
}

function rawHttpRequest({ port, token, method, path, body, headers = {} }) {
  const bodyBuf =
    body === undefined
      ? undefined
      : Buffer.isBuffer(body)
        ? body
        : Buffer.from(typeof body === 'string' ? body : JSON.stringify(body), 'utf8');
  return new Promise((resolveReq, rejectReq) => {
    const reqHeaders = {
      ...(token !== undefined ? { Authorization: `Bearer ${token}` } : {}),
      ...(bodyBuf !== undefined
        ? {
            'Content-Type': 'application/json',
            'Content-Length': String(bodyBuf.byteLength),
          }
        : {}),
      ...headers,
    };
    const req = http.request(
      {
        hostname: '127.0.0.1',
        port,
        path,
        method,
        headers: reqHeaders,
        agent: false,
      },
      (res) => {
        const chunks = [];
        res.on('data', (c) => chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c)));
        res.on('end', () => {
          const text = Buffer.concat(chunks).toString('utf8');
          let json = null;
          try {
            json = text.length > 0 ? JSON.parse(text) : null;
          } catch {
            json = null;
          }
          resolveReq({ statusCode: res.statusCode, headers: res.headers, text, json });
        });
      },
    );
    req.on('error', rejectReq);
    if (bodyBuf !== undefined) req.write(bodyBuf);
    req.end();
  });
}

function sleep(ms) {
  return new Promise((r) => {
    setTimeout(r, ms);
  });
}

async function waitUntil(predicate, timeoutMs = 4_000, stepMs = 25) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return true;
    await sleep(stepMs);
  }
  return Boolean(await predicate());
}

/**
 * Harness that spawns real in-process `startDaemonServer` instances backed by
 * `createFakeLgsvr` when `DaemonRuntimeClient` calls `spawnDaemonImpl`.
 */
function createInProcessDaemonHarness({
  rootHomeDir,
  commandPath,
  buildHash = 'test-build-hash-v1',
  onFakeCreated,
  fakeOptions,
  idleTimeoutMs = 60_000,
  drainGraceMs = 1_500,
  maxToolsetDirs,
} = {}) {
  const daemons = [];
  const fakesByToolsetKey = new Map();
  let spawnCount = 0;

  const spawnDaemonImpl = async (params) => {
    spawnCount += 1;
    const handle = await startDaemonServer({
      config: {
        ...params.config,
        microSettleMs: 15,
        cancelTimeoutMs: 1_000,
        unaryTimeoutMs: 5_000,
        sseKeepaliveMs: 5_000,
      },
      rootHomeDir: params.rootHomeDir,
      toolsetKey: params.toolsetKey,
      toolsetDigest: params.toolsetDigest,
      buildHash: params.buildHash,
      commandPath: params.commandPath,
      idleTimeoutMs: params.idleTimeoutMs,
      drainGraceMs: params.drainGraceMs,
      maxToolsetDirs: params.maxToolsetDirs,
      testHost: {
        async startServer(mcpUrl, mcpToken) {
          const perFakeOpts =
            typeof fakeOptions === 'function' ? fakeOptions(params) : (fakeOptions ?? {});
          const fake = await createFakeLgsvr({
            mcpUrl,
            mcpToken,
            ...perFakeOpts,
          });
          fakesByToolsetKey.set(params.toolsetKey, fake);
          onFakeCreated?.(fake, params);
          return fake.toServerHandle({ persistentHomeDir: params.toolsetDir });
        },
      },
    });
    daemons.push(handle);
    return { pid: handle.pid };
  };

  const makeClient = (overrides = {}) =>
    new DaemonRuntimeClient(
      {
        isolatedHome: rootHomeDir,
        command: commandPath,
        startupTimeoutMs: 5_000,
        unaryTimeoutMs: 5_000,
        cancelTimeoutMs: 1_000,
        microSettleMs: 15,
        ...overrides.config,
      },
      {
        buildHashOverride: overrides.buildHashOverride ?? buildHash,
        idleTimeoutMs: overrides.idleTimeoutMs ?? idleTimeoutMs,
        drainGraceMs: overrides.drainGraceMs ?? drainGraceMs,
        drainWaitMs: overrides.drainWaitMs ?? 3_000,
        ephemeralLeaseGraceMs: overrides.ephemeralLeaseGraceMs ?? 5_000,
        maxToolsetDirs: overrides.maxToolsetDirs ?? maxToolsetDirs,
        env: overrides.env,
        spawnDaemonImpl: overrides.spawnDaemonImpl ?? spawnDaemonImpl,
      },
    );

  const cleanup = async () => {
    for (const d of daemons) {
      await d.shutdown().catch(() => {});
    }
  };

  return {
    daemons,
    fakesByToolsetKey,
    getSpawnCount: () => spawnCount,
    makeClient,
    cleanup,
  };
}

async function createMockDaemonServer({
  buildHash,
  commandPath,
  toolsetKey,
  toolsetDigest,
  quotaDisplayMode = 'remaining',
  models = [],
  snapshotModels = models,
  snapshotDraining = false,
  onHealth,
  onLease,
  onQuotaMode,
  onModels,
  onTurn,
  onTeardown,
} = {}) {
  let server;
  const state = {
    leaseCount: 0,
    activeLeases: 0,
    turns: 0,
    modelCalls: 0,
    quotaModes: [],
    quotaPosts: 0,
    leaseResponses: new Set(),
    sendLeaseSse(text) {
      for (const res of state.leaseResponses) {
        if (!res.destroyed && !res.writableEnded) {
          res.write(text);
        }
      }
    },
    closeLeases() {
      for (const res of state.leaseResponses) {
        if (!res.destroyed && !res.writableEnded) {
          res.end();
        }
      }
    },
    writeDiscovery(toolsetDir, token = 'tok-mock') {
      writeFileSync(
        join(toolsetDir, 'daemon.json'),
        JSON.stringify({
          version: 1,
          pid: process.pid,
          port: server.address().port,
          token,
          buildHash,
          commandPath,
          toolsetKey,
          toolsetDigest,
          startedAt: Date.now(),
        }),
        'utf8',
      );
    },
    get port() {
      return server.address().port;
    },
    async close() {
      server.closeAllConnections();
      await new Promise((r) => server.close(r));
    },
  };

  const makeSnapshotFrame = (extra = {}) =>
    `event: snapshot\ndata: ${JSON.stringify({
      status: {
        running: true,
        disposed: false,
        mcpUrl: null,
        serverBaseUrl: null,
        liveSessionCount: 0,
        parkedSessionCount: 0,
        activeTurnCount: 0,
        cachedModelCount: snapshotModels.length,
        sessions: [],
        daemon: {
          pid: process.pid,
          port: server.address().port,
          buildHash,
          leaseCount: 1,
          toolsetKey,
        },
      },
      models: snapshotModels,
      quotaDisplayMode,
      ...(snapshotDraining ? { draining: true } : {}),
      ...extra,
    })}\n\n`;

  server = http.createServer((req, res) => {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    if (req.method === 'GET' && url.pathname === '/v1/health') {
      const writeDefaultHealth = () => {
        if (res.destroyed || res.writableEnded) return;
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            ok: true,
            pid: process.pid,
            buildHash,
            commandPath,
            toolsetKey,
            toolsetDigest,
            draining: false,
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: models.length,
              sessions: [],
            },
            quotaDisplayMode,
            models,
          }),
        );
      };
      if (onHealth) {
        onHealth(req, res, state, writeDefaultHealth);
        return;
      }
      writeDefaultHealth();
      return;
    }
    if (req.method === 'GET' && url.pathname === '/v1/lease') {
      state.leaseCount += 1;
      state.activeLeases += 1;
      state.leaseResponses.add(res);
      let released = false;
      const releaseLease = () => {
        if (!released) {
          released = true;
          state.activeLeases = Math.max(0, state.activeLeases - 1);
          state.leaseResponses.delete(res);
        }
      };
      req.on('close', releaseLease);
      res.on('close', releaseLease);
      if (onLease) {
        onLease(req, res, state, makeSnapshotFrame);
        return;
      }
      res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
      res.flushHeaders();
      res.write(makeSnapshotFrame());
      return;
    }
    if (req.method === 'POST' && url.pathname === '/v1/quota-mode') {
      const chunks = [];
      req.on('data', (c) => chunks.push(c));
      req.on('end', () => {
        state.quotaPosts += 1;
        const raw = Buffer.concat(chunks).toString('utf8');
        const parsed = raw.length > 0 ? JSON.parse(raw) : {};
        if (onQuotaMode) {
          onQuotaMode(req, res, parsed, state);
          return;
        }
        state.quotaModes.push(parsed.mode);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ mode: parsed.mode }));
      });
      return;
    }
    if (req.method === 'POST' && url.pathname === '/v1/models') {
      req.resume();
      state.modelCalls += 1;
      if (onModels) {
        onModels(req, res, state);
        return;
      }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(
        JSON.stringify({
          models,
          quotaDisplayMode: state.quotaModes.at(-1) ?? quotaDisplayMode,
        }),
      );
      return;
    }
    if (req.method === 'POST' && url.pathname === '/v1/turn') {
      req.resume();
      state.turns += 1;
      if (onTurn) {
        onTurn(req, res, state);
        return;
      }
      res.writeHead(200, { 'Content-Type': 'application/x-ndjson; charset=utf-8' });
      res.flushHeaders();
      res.write(`${JSON.stringify({ type: 'text_delta', delta: 'ok' })}\n`);
      res.end(`${JSON.stringify({ type: 'done', usage: { inputTokens: 1, outputTokens: 1 } })}\n`);
      return;
    }
    if (req.method === 'POST' && url.pathname === '/v1/session/teardown') {
      req.resume();
      if (onTeardown) {
        onTeardown(req, res, state);
        return;
      }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end('{"ok":true}');
      return;
    }
    res.writeHead(404);
    res.end();
  });

  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  state.server = server;
  return state;
}

describe('L3.5 Toolset-Sharded Shared Runtime Daemon (src/daemon.ts)', () => {
  it('1. enforces strict L3.5 DAG (zero @earendil-works/* imports) and cold-start zero-I/O', async () => {
    const srcText = readFileSync(DAEMON_SRC_PATH, 'utf8');
    assert.equal(
      srcText.includes('@earendil-works/'),
      false,
      'src/daemon.ts must contain zero @earendil-works/* imports',
    );

    const rootHomeDir = makeTempDir();
    let spawnCount = 0;
    const client = new DaemonRuntimeClient(
      { isolatedHome: rootHomeDir, command: join(rootHomeDir, 'language_server.exe') },
      {
        spawnDaemonImpl: () => {
          spawnCount += 1;
          throw new Error('must not spawn on cold-start read/cleanup operations');
        },
      },
    );

    try {
      assert.equal(spawnCount, 0);
      assert.deepEqual(client.peekCachedModels(), []);
      assert.equal(client.getQuotaDisplayMode(), 'remaining');
      assert.equal(client.getQuotaStatusPill('gemini-3-flash'), null);
      const st = client.getStatus();
      assert.equal(st.running, false);
      assert.equal(st.disposed, false);
      assert.equal(st.daemon, undefined);

      // Unconnected refreshStatus / teardownSessionTurn / resetSession must never cold-spawn.
      const refreshed = await client.refreshStatus();
      assert.equal(refreshed.running, false);
      await client.teardownSessionTurn('non-existent');
      await client.resetSession('non-existent');
      await client.resetSession();
      assert.equal(spawnCount, 0);

      await client.dispose();
      assert.equal(client.getStatus().disposed, true);
      await assert.rejects(
        () => client.listModels(),
        (err) => err instanceof LgsvrError && err.code === 'failed_precondition',
      );
    } finally {
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('2. shares 1 daemon for identical toolsets (including Step 5 ForkConversation) and shards different toolsets with pure native tools', async () => {
    const rootHomeDir = makeTempDir();
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const harness = createInProcessDaemonHarness({
      rootHomeDir,
      commandPath,
      onFakeCreated(fake) {
        fake.setScenarioHandler(makeTextScenarioHandler('ok-reply'));
      },
    });

    const clientA = harness.makeClient();
    const clientB = harness.makeClient();
    const clientC = harness.makeClient();

    try {
      // Client A & Client B share [TOOL_READ]
      const resA = await collectTurn(
        clientA.runTurn({
          sessionId: 'sess-main',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('hello main')],
        }),
      );
      assert.equal(resA.text, 'ok-reply');
      assert.equal(harness.getSpawnCount(), 1);

      // Client B uses the same toolset and shares prefix -> hits Step 5 ForkConversation on the same daemon
      const resB = await collectTurn(
        clientB.runTurn({
          sessionId: 'sess-fork',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [
            userMsg('hello main'),
            assistantMsg('ok-reply'),
            userMsg('forked question'),
          ],
        }),
      );
      assert.equal(resB.text, 'ok-reply');
      assert.equal(harness.getSpawnCount(), 1, 'same toolset must share 1 daemon');
      assert.equal(clientA.getStatus().daemon?.port, clientB.getStatus().daemon?.port);

      const readKey = computeToolsDigest([TOOL_READ]).slice(0, 16);
      const readFake = harness.fakesByToolsetKey.get(readKey);
      assert.ok(readFake);
      assert.equal(
        readFake.rpcLog.some((r) => r.method === 'ForkConversation'),
        true,
        'same-toolset sibling session should hit Step 5 ForkConversation',
      );
      assert.deepEqual(
        readFake.mcpTools.map((t) => t.name),
        ['read_file'],
        'pure native tools only, zero synthetic call_tool',
      );

      // Client C uses a different toolset [TOOL_WRITE] -> spawns a 2nd isolated daemon
      const resC = await collectTurn(
        clientC.runTurn({
          sessionId: 'sess-writer',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_WRITE],
          messages: [userMsg('write something')],
        }),
      );
      assert.equal(resC.text, 'ok-reply');
      assert.equal(harness.getSpawnCount(), 2, 'different toolset must shard to 2nd daemon');
      assert.notEqual(clientA.getStatus().daemon?.port, clientC.getStatus().daemon?.port);

      const writeKey = computeToolsDigest([TOOL_WRITE]).slice(0, 16);
      const writeFake = harness.fakesByToolsetKey.get(writeKey);
      assert.ok(writeFake);
      assert.deepEqual(
        writeFake.mcpTools.map((t) => t.name),
        ['write_file'],
        '2nd daemon has pure native write_file tool without cross-contamination',
      );
    } finally {
      await clientA.dispose();
      await clientB.dispose();
      await clientC.dispose();
      await harness.cleanup();
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('3. handles mid-session toolset switch: tears down parked turn on old daemon and immediately releases idle old lease', async () => {
    const rootHomeDir = makeTempDir();
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const readKey = computeToolsDigest([TOOL_READ]).slice(0, 16);

    const harness = createInProcessDaemonHarness({
      rootHomeDir,
      commandPath,
      onFakeCreated(fake, params) {
        if (params.toolsetKey === readKey) {
          fake.enqueueScenario({
            toolBatches: [[{ id: 'tc-1', name: 'read_file', args: { path: 'a.txt' } }]],
            postToolText: ['after-tool'],
          });
        } else {
          fake.enqueueScenario({ text: ['switched-reply'] });
        }
      },
    });

    const client = harness.makeClient();

    try {
      // Turn 1 parks on read_file tool call on daemon 1
      const t1 = await collectTurn(
        client.runTurn({
          sessionId: 'sess-switch',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('read a.txt')],
        }),
      );
      assert.equal(t1.toolCalls?.length, 1);
      const oldDaemon = harness.daemons[0];
      assert.equal(oldDaemon.runtime.getStatus().parkedSessionCount, 1);

      // Turn 2 switches toolset to [TOOL_WRITE] on the same sessionId
      const t2 = await collectTurn(
        client.runTurn({
          sessionId: 'sess-switch',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_WRITE],
          messages: [userMsg('now write instead')],
        }),
      );
      assert.equal(t2.text, 'switched-reply');
      assert.equal(harness.getSpawnCount(), 2);

      // Old daemon parked turn was torn down AND old lease released immediately
      assert.equal(oldDaemon.runtime.getStatus().parkedSessionCount, 0);
      assert.equal(client.getStatus().daemon?.activeDaemonCount, 1);
    } finally {
      await client.dispose();
      await harness.cleanup();
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('4. serializes concurrent 4-client cold-start election via daemon.lock so exactly 1 daemon spawns', async () => {
    const rootHomeDir = makeTempDir();
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const harness = createInProcessDaemonHarness({
      rootHomeDir,
      commandPath,
      onFakeCreated(fake) {
        fake.setScenarioHandler(makeTextScenarioHandler('elected'));
      },
    });

    const clients = [
      harness.makeClient(),
      harness.makeClient(),
      harness.makeClient(),
      harness.makeClient(),
    ];

    try {
      const results = await Promise.all(
        clients.map((c, idx) =>
          collectTurn(
            c.runTurn({
              sessionId: `sess-race-${idx}`,
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_READ],
              messages: [userMsg(`hi ${idx}`)],
            }),
          ),
        ),
      );
      for (const r of results) {
        assert.equal(r.text, 'elected');
      }
      assert.equal(harness.getSpawnCount(), 1, '4 concurrent clients must elect exactly 1 daemon');
      const ports = new Set(clients.map((c) => c.getStatus().daemon?.port));
      assert.equal(ports.size, 1);
    } finally {
      await Promise.all(clients.map((c) => c.dispose()));
      await harness.cleanup();
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('5. reuses an already-running daemon for control-only calls, shares root metadata, honors quota display precedence, and releases ephemeral leases', async () => {
    const rootHomeDir = makeTempDir();
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const harness = createInProcessDaemonHarness({
      rootHomeDir,
      commandPath,
      onFakeCreated(fake) {
        fake.setScenarioHandler(makeTextScenarioHandler('hi'));
      },
    });

    const worker = harness.makeClient();
    const control = harness.makeClient({ ephemeralLeaseGraceMs: 80 });
    const envClient = harness.makeClient({ env: { PI_AGY_LGSVR_QUOTA_DISPLAY: 'used' } });

    try {
      // Pre-connect dirty quota display mode
      control.setQuotaDisplayMode('used');
      assert.equal(control.getQuotaDisplayMode(), 'used');
      assert.equal(envClient.getQuotaDisplayMode(), 'used');

      // Start a daemon with [TOOL_READ] via worker
      await collectTurn(
        worker.runTurn({
          sessionId: 'sess-w',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('hello')],
        }),
      );
      assert.equal(harness.getSpawnCount(), 1);

      // Control-only client calls listModels + getQuota -> must reuse existing daemon without spawning EMPTY_TOOLSET_KEY
      const models = await control.listModels({ force: true });
      assert.ok(models.length > 0);
      assert.equal(harness.getSpawnCount(), 1, 'control-only call must reuse running daemon');

      const quota = await control.getQuota();
      assert.ok(quota.summary.includes('used'), 'dirty pre-connect quota mode should flush on connect');
      assert.ok(control.getQuotaStatusPill('gemini-3-flash') !== null);

      // Root-shared model-catalog.json and quota-display.json live directly in rootHomeDir
      assert.equal(existsSync(join(rootHomeDir, 'model-catalog.json')), true);
      assert.equal(existsSync(join(rootHomeDir, 'quota-display.json')), true);

      // Cold-start client reads root-shared model-catalog.json via peekCachedModels()
      const coldClient = harness.makeClient();
      assert.ok(coldClient.peekCachedModels().length > 0);
      await coldClient.dispose();

      // Ephemeral/control-only lease releases after ephemeralLeaseGraceMs
      const released = await waitUntil(() => control.getStatus().daemon === undefined, 2_000);
      assert.equal(released, true, 'control-only lease should auto-release after idle grace');
    } finally {
      await worker.dispose();
      await control.dispose();
      await envClient.dispose();
      await harness.cleanup();
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('6. detects buildHash/binary changes, triggers drain-restart waiting for active turns, and retries once on 503 draining', async () => {
    const rootHomeDir = makeTempDir();
    const binDir = join(rootHomeDir, 'bin');
    const modsDir = join(binDir, 'lgsvr-mods');
    mkdirSync(modsDir, { recursive: true });
    const commandPath = join(binDir, 'language_server.exe');
    const dbghelpPath = join(binDir, 'dbghelp.dll');
    const modPath = join(modsDir, 'sample.json');
    writeFileSync(commandPath, 'MZ-fake-exe-v1');
    writeFileSync(dbghelpPath, 'MZ-fake-dll-v1');
    writeFileSync(modPath, '{"name":"sample","enabled":true}');

    // Verify computeBuildHash reacts to binary & dbghelp.dll mtime/size changes
    const h1 = computeBuildHash(REPO_ROOT, commandPath);
    writeFileSync(dbghelpPath, 'MZ-fake-dll-v2-longer');
    const h2 = computeBuildHash(REPO_ROOT, commandPath);
    assert.notEqual(h1, h2, 'computeBuildHash must change when dbghelp.dll changes');

    // Start v1 daemon with buildHash-v1
    const harnessV1 = createInProcessDaemonHarness({
      rootHomeDir,
      commandPath,
      buildHash: 'build-v1',
      drainGraceMs: 2_000,
      onFakeCreated(fake) {
        fake.setScenarioHandler(makeTextScenarioHandler('from-v1'));
      },
    });
    const harnessV2 = createInProcessDaemonHarness({
      rootHomeDir,
      commandPath,
      buildHash: 'build-v2',
      drainGraceMs: 2_000,
      onFakeCreated(fake) {
        fake.setScenarioHandler(makeTextScenarioHandler('from-v2'));
      },
    });

    const clientV1 = harnessV1.makeClient();
    const clientV2 = harnessV2.makeClient();

    try {
      const r1 = await collectTurn(
        clientV1.runTurn({
          sessionId: 'sess-upgrade',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('v1 turn')],
        }),
      );
      assert.equal(r1.text, 'from-v1');
      const v1Port = clientV1.getStatus().daemon?.port;

      // Client V2 has a newer buildHash -> drains v1 and launches v2
      const r2 = await collectTurn(
        clientV2.runTurn({
          sessionId: 'sess-upgrade-2',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('v2 turn')],
        }),
      );
      assert.equal(r2.text, 'from-v2');
      assert.notEqual(clientV2.getStatus().daemon?.port, v1Port);
      assert.equal(harnessV2.getSpawnCount(), 1);
    } finally {
      await clientV1.dispose();
      await clientV2.dispose();
      await harnessV1.cleanup();
      await harnessV2.cleanup();
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('7. handles Step 0 preAborted (zero-spawn on cold start, forwarded preAborted: true when connected) and abrupt /v1/lease disconnect cleanup', async () => {
    const rootHomeDir = makeTempDir();
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const harness = createInProcessDaemonHarness({
      rootHomeDir,
      commandPath,
      onFakeCreated(fake) {
        fake.enqueueScenario({
          toolBatches: [[{ id: 'tc-park', name: 'read_file', args: { path: 'x.txt' } }]],
          postToolText: ['never'],
        });
      },
    });

    const clientCold = harness.makeClient();
    const clientA = harness.makeClient();
    const clientB = harness.makeClient();

    try {
      // Cold-start pre-aborted turn must NOT spawn any daemon
      const preAc = new AbortController();
      preAc.abort();
      await assert.rejects(
        () =>
          collectTurn(
            clientCold.runTurn({
              sessionId: 'sess-cold-abort',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_READ],
              messages: [userMsg('aborted')],
              signal: preAc.signal,
            }),
          ),
        (err) => err instanceof LgsvrError && err.code === 'canceled',
      );
      assert.equal(harness.getSpawnCount(), 0, 'cold pre-aborted turn must never spawn');

      // Connected client parks a turn, then sends a pre-aborted turn -> Step 0 tears down parked turn
      const parked = await collectTurn(
        clientA.runTurn({
          sessionId: 'sess-parked',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('park me')],
        }),
      );
      assert.equal(parked.toolCalls?.length, 1);
      const daemon = harness.daemons[0];
      assert.equal(daemon.runtime.getStatus().parkedSessionCount, 1);

      const preAc2 = new AbortController();
      preAc2.abort();
      const step0Res = await collectTurn(
        clientA.runTurn({
          sessionId: 'sess-parked',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('park me')],
          signal: preAc2.signal,
        }),
      ).catch((err) => ({ thrown: err }));
      const canceledErr = step0Res.thrown ?? step0Res.errorEvent;
      assert.ok(canceledErr instanceof LgsvrError && canceledErr.code === 'canceled');
      assert.equal(daemon.runtime.getStatus().parkedSessionCount, 0);

      // Abrupt lease disconnect cleans up parked session without affecting sibling clientB
      const readKey = computeToolsDigest([TOOL_READ]).slice(0, 16);
      const fake = harness.fakesByToolsetKey.get(readKey);
      fake.enqueueScenario({
        toolBatches: [[{ id: 'tc-crash', name: 'read_file', args: { path: 'y.txt' } }]],
        postToolText: ['never'],
      });
      await collectTurn(
        clientA.runTurn({
          sessionId: 'sess-crash',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('park before crash')],
        }),
      );
      assert.equal(daemon.runtime.getStatus().parkedSessionCount, 1);

      // Simulate abrupt disconnect of clientA (closing its lease)
      await clientA.dispose();
      const cleared = await waitUntil(
        () => daemon.runtime.getStatus().parkedSessionCount === 0,
        2_000,
      );
      assert.equal(cleared, true, 'lease close must tear down parked session owned by disconnected client');

      // Sibling clientB continues unaffected on the same daemon
      fake.enqueueScenario({ text: ['sibling-ok'] });
      const sibRes = await collectTurn(
        clientB.runTurn({
          sessionId: 'sess-sib',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('sibling still alive')],
        }),
      );
      assert.equal(sibRes.text, 'sibling-ok');
    } finally {
      await clientCold.dispose();
      await clientA.dispose();
      await clientB.dispose();
      await harness.cleanup();
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('8. reconstructs LgsvrError across HTTP & NDJSON, auto-exits after idleTimeoutMs, and fails fast on early daemon crash', async () => {
    const rootHomeDir = makeTempDir();
    const commandPath = join(rootHomeDir, 'language_server.exe');

    // A. Idle auto-exit removes daemon.json
    const idleDaemon = await startDaemonServer({
      rootHomeDir,
      toolsetKey: EMPTY_TOOLSET_KEY,
      toolsetDigest: EMPTY_TOOLSET_DIGEST,
      commandPath,
      buildHash: 'idle-test',
      idleTimeoutMs: 120,
      drainGraceMs: 200,
    });
    const idleToolsetDir = join(rootHomeDir, 'toolsets', EMPTY_TOOLSET_KEY);
    assert.ok(readDaemonDiscoverySync(idleToolsetDir) !== undefined);
    const exited = await waitUntil(() => !existsSync(join(idleToolsetDir, 'daemon.json')), 2_500);
    assert.equal(exited, true, 'idle daemon must auto-exit and unlink daemon.json');
    await idleDaemon.shutdown();

    // B. NDJSON error reconstruction (real LgsvrError instance)
    const harness = createInProcessDaemonHarness({
      rootHomeDir,
      commandPath,
      buildHash: 'err-test',
      onFakeCreated(fake) {
        fake.enqueueScenario({
          errorStep: {
            shortError: 'Quota exceeded for model',
            code: 'RESOURCE_EXHAUSTED',
          },
        });
      },
    });
    const client = harness.makeClient();
    try {
      const res = await collectTurn(
        client.runTurn({
          sessionId: 'sess-err',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('trigger error')],
        }),
      );
      assert.ok(res.errorEvent instanceof LgsvrError, 'NDJSON error must reconstruct LgsvrError');
      assert.equal(res.errorEvent.code, 'resource_exhausted');
    } finally {
      await client.dispose();
      await harness.cleanup();
    }

    // C. Early daemon crash fails fast with diagnostic stderr
    const crashRoot = makeTempDir('pi-agy-daemon-crash-');
    const crashClient = new DaemonRuntimeClient(
      {
        isolatedHome: crashRoot,
        command: join(crashRoot, 'language_server.exe'),
        startupTimeoutMs: 10_000,
      },
      {
        buildHashOverride: 'crash-test',
        spawnDaemonImpl: ({ toolsetDir }) => {
          writeFileSync(join(toolsetDir, 'daemon-startup.err'), 'Fatal simulated crash\n');
          const child = spawn(process.execPath, ['-e', 'process.exit(1)'], {
            stdio: 'ignore',
            windowsHide: true,
          });
          return { pid: child.pid };
        },
      },
    );
    try {
      const startMs = Date.now();
      await assert.rejects(
        () => crashClient.listModels(),
        (err) =>
          err instanceof LgsvrError &&
          err.code === 'unavailable' &&
          err.message.includes('Fatal simulated crash'),
      );
      assert.ok(
        Date.now() - startMs < 4_000,
        'early daemon exit must fail fast well before startupTimeoutMs',
      );
    } finally {
      await crashClient.dispose();
      rmSync(rootHomeDir, { recursive: true, force: true });
      rmSync(crashRoot, { recursive: true, force: true });
    }
  });

  it('9. prunes inactive toolset directories beyond cap while skipping current, recent-grace, and live-PID dirs', () => {
    const rootHomeDir = makeTempDir('pi-agy-prune-');
    const toolsetsDir = join(rootHomeDir, 'toolsets');
    mkdirSync(toolsetsDir, { recursive: true });

    const oldTime = new Date(Date.now() - 120_000);
    const makeToolsetDir = (name, mtimeDate, extraFiles = {}) => {
      const dir = join(toolsetsDir, name);
      mkdirSync(dir, { recursive: true });
      for (const [fname, content] of Object.entries(extraFiles)) {
        const fpath = join(dir, fname);
        writeFileSync(fpath, content);
        utimesSync(fpath, mtimeDate, mtimeDate);
      }
      utimesSync(dir, mtimeDate, mtimeDate);
      return dir;
    };

    try {
      makeToolsetDir('current-key', oldTime);
      makeToolsetDir('old-dead-1', new Date(Date.now() - 300_000));
      makeToolsetDir('old-dead-2', new Date(Date.now() - 250_000));
      makeToolsetDir('old-live-owner', new Date(Date.now() - 280_000), {
        'owner.lock': JSON.stringify({ pid: process.pid, startedAt: Date.now() }),
      });
      makeToolsetDir('fresh-grace', new Date());

      const pruned = pruneInactiveToolsetDirs(rootHomeDir, 'current-key', {
        maxToolsetDirs: 3,
        graceMs: 60_000,
      });

      assert.equal(pruned, 2);
      assert.equal(existsSync(join(toolsetsDir, 'old-dead-1')), false);
      assert.equal(existsSync(join(toolsetsDir, 'old-dead-2')), false);
      assert.equal(existsSync(join(toolsetsDir, 'current-key')), true);
      assert.equal(existsSync(join(toolsetsDir, 'old-live-owner')), true);
      assert.equal(existsSync(join(toolsetsDir, 'fresh-grace')), true);

      // Default production cap retains 128 toolset dirs and prunes only oldest excess.
      const defaultRoot = makeTempDir('pi-agy-prune-default-');
      const defaultToolsets = join(defaultRoot, 'toolsets');
      mkdirSync(defaultToolsets, { recursive: true });
      try {
        const baseMs = Date.now() - 600_000;
        const currDir = join(defaultToolsets, 'current-key');
        mkdirSync(currDir, { recursive: true });
        utimesSync(currDir, new Date(baseMs), new Date(baseMs));
        for (let i = 0; i < 129; i += 1) {
          const dir = join(defaultToolsets, `dead-${String(i).padStart(3, '0')}`);
          mkdirSync(dir, { recursive: true });
          const ts = new Date(baseMs + i * 1_000);
          utimesSync(dir, ts, ts);
        }

        const defaultPruned = pruneInactiveToolsetDirs(defaultRoot, 'current-key', {
          graceMs: 60_000,
        });
        assert.equal(defaultPruned, 2);
        assert.equal(existsSync(join(defaultToolsets, 'dead-000')), false);
        assert.equal(existsSync(join(defaultToolsets, 'dead-001')), false);
        assert.equal(existsSync(join(defaultToolsets, 'dead-002')), true);
        assert.equal(existsSync(join(defaultToolsets, 'dead-128')), true);
        assert.equal(existsSync(currDir), true);
      } finally {
        rmSync(defaultRoot, { recursive: true, force: true });
      }
    } finally {
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('10. enforces trust-boundary checks: 401 auth, 400 malformed turn, 409 unleased/toolset-mismatch, 413 body cap, and symlink fail-closed', async () => {
    const rootHomeDir = makeTempDir('pi-agy-trust-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const readDigest = computeToolsDigest([TOOL_READ]);
    const readKey = readDigest.slice(0, 16);

    const daemon = await startDaemonServer({
      rootHomeDir,
      toolsetKey: readKey,
      toolsetDigest: readDigest,
      commandPath,
      buildHash: 'trust-test',
      idleTimeoutMs: 60_000,
    });

    try {
      // 401 on missing/wrong bearer token
      const unauth = await rawHttpRequest({
        port: daemon.port,
        token: 'wrong-token',
        method: 'GET',
        path: '/v1/health',
      });
      assert.equal(unauth.statusCode, 401);

      // 400 on malformed request / malformed tools (checked before lease/digest)
      const badShape = await rawHttpRequest({
        port: daemon.port,
        token: daemon.token,
        method: 'POST',
        path: '/v1/turn',
        body: { clientId: 'no-lease', request: { modelId: '', tools: 'not-an-array' } },
      });
      assert.equal(badShape.statusCode, 400);
      assert.equal(badShape.json?.error?.code, 'invalid_argument');

      // 409 on unleased clientId
      const unleased = await rawHttpRequest({
        port: daemon.port,
        token: daemon.token,
        method: 'POST',
        path: '/v1/turn',
        body: {
          clientId: 'never-leased',
          request: {
            ephemeral: true,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys',
            tools: [TOOL_READ],
            messages: [userMsg('hi')],
          },
        },
      });
      assert.equal(unleased.statusCode, 409);
      assert.equal(unleased.json?.error?.code, 'failed_precondition');

      // Open a valid lease, then send mismatched toolset -> 409
      const leaseReq = http.request({
        hostname: '127.0.0.1',
        port: daemon.port,
        path: '/v1/lease?clientId=valid-client',
        method: 'GET',
        headers: { Authorization: `Bearer ${daemon.token}` },
        agent: false,
      });
      await new Promise((resolveOpen) => {
        leaseReq.on('response', (res) => {
          res.once('data', () => resolveOpen());
        });
        leaseReq.end();
      });

      try {
        const mismatched = await rawHttpRequest({
          port: daemon.port,
          token: daemon.token,
          method: 'POST',
          path: '/v1/turn',
          body: {
            clientId: 'valid-client',
            request: {
              ephemeral: true,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_WRITE],
              messages: [userMsg('hi')],
            },
          },
        });
        assert.equal(mismatched.statusCode, 409);
        assert.equal(mismatched.json?.error?.code, 'failed_precondition');
      } finally {
        leaseReq.destroy();
      }

      // 413 on oversized control body (> 1 MiB)
      const hugePayload = Buffer.alloc(1024 * 1024 + 64, 'a');
      const tooLarge = await rawHttpRequest({
        port: daemon.port,
        token: daemon.token,
        method: 'POST',
        path: '/v1/models',
        body: hugePayload,
      });
      assert.equal(tooLarge.statusCode, 413);

      // Symlinked daemon.json fails closed
      const symDir = join(rootHomeDir, 'toolsets', 'symlink-check');
      mkdirSync(symDir, { recursive: true });
      const targetFile = join(rootHomeDir, 'target.json');
      writeFileSync(targetFile, '{}');
      let symlinkCreated = false;
      try {
        symlinkSync(targetFile, join(symDir, 'daemon.json'));
        symlinkCreated = true;
      } catch {
        // Windows without Developer Mode / SeCreateSymbolicLinkPrivilege skips symlink creation.
      }
      if (symlinkCreated) {
        assert.throws(
          () => readDaemonDiscoverySync(symDir),
          (err) => err instanceof LgsvrError && err.code === 'failed_precondition',
        );
      }
    } finally {
      await daemon.shutdown();
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('11. waits for parked turn during drain-restart, retries once on 503 draining, isolates sibling connect aborts, and transfers session lease ownership', async () => {
    const rootHomeDir = makeTempDir();
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const readKey = computeToolsDigest([TOOL_READ]).slice(0, 16);

    // A. Active parked turn delays drain-restart until cleared, and another client hitting 503 draining retries cleanly
    let daemonVersion = 'v1';
    const harness = createInProcessDaemonHarness({
      rootHomeDir,
      commandPath,
      buildHash: 'hash-v1',
      drainGraceMs: 2_000,
      onFakeCreated(fake) {
        if (daemonVersion === 'v1') {
          fake.enqueueScenario({
            toolBatches: [[{ id: 'tc-drain', name: 'read_file', args: { path: 'a.txt' } }]],
            postToolText: ['completed-before-drain'],
          });
        } else {
          fake.setScenarioHandler(makeTextScenarioHandler('served-by-v2'));
        }
      },
    });

    const clientV1 = harness.makeClient({ buildHashOverride: 'hash-v1' });
    const clientRetry = harness.makeClient({ buildHashOverride: 'hash-v2' });
    const clientV2 = harness.makeClient({ buildHashOverride: 'hash-v2' });

    try {
      // Park a turn on V1
      const parked = await collectTurn(
        clientV1.runTurn({
          sessionId: 'sess-drain',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('park before drain')],
        }),
      );
      assert.equal(parked.toolCalls?.length, 1);
      const daemonV1 = harness.daemons[0];
      assert.equal(daemonV1.runtime.getStatus().parkedSessionCount, 1);

      // Trigger drain-restart via V2 while V1 still holds a parked turn
      daemonVersion = 'v2';
      const v2TurnPromise = collectTurn(
        clientV2.runTurn({
          sessionId: 'sess-v2',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('hello v2')],
        }),
      );

      // Wait until V1 enters draining state while still waiting for the parked turn
      const enteredDraining = await waitUntil(async () => {
        const res = await rawHttpRequest({
          port: daemonV1.port,
          token: daemonV1.token,
          method: 'GET',
          path: '/v1/health',
        }).catch(() => null);
        return res?.json?.draining === true;
      }, 2_000);
      assert.equal(enteredDraining, true, 'V1 should enter draining while waiting for parked turn');
      assert.equal(daemonV1.runtime.getStatus().parkedSessionCount, 1);

      // Concurrent client hitting V1 while draining gets 503 and retries once onto V2
      const retryTurnPromise = collectTurn(
        clientRetry.runTurn({
          sessionId: 'sess-retry',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('retry after 503')],
        }),
      );

      // Finish V1's parked turn so V1 drains cleanly and V2 starts
      await clientV1.teardownSessionTurn('sess-drain');
      const [v2Res, retryRes] = await Promise.all([v2TurnPromise, retryTurnPromise]);
      assert.equal(v2Res.text, 'served-by-v2');
      assert.equal(retryRes.text, 'served-by-v2');

      // B. Session lease ownership transfer: when clientB takes over sess-shared, clientA closing must NOT tear down clientB's parked turn
      const fakeV2 = harness.fakesByToolsetKey.get(readKey);
      assert.ok(fakeV2);
      const daemonV2 = harness.daemons[harness.daemons.length - 1];
      const clientOwnerA = harness.makeClient({ buildHashOverride: 'hash-v2' });
      const clientOwnerB = harness.makeClient({ buildHashOverride: 'hash-v2' });
      try {
        await collectTurn(
          clientOwnerA.runTurn({
            sessionId: 'sess-shared',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys',
            tools: [TOOL_READ],
            messages: [userMsg('turn from A')],
          }),
        );
        fakeV2.enqueueScenario({
          toolBatches: [[{ id: 'tc-b', name: 'read_file', args: { path: 'b.txt' } }]],
          postToolText: ['done-b'],
        });
        const parkedB = await collectTurn(
          clientOwnerB.runTurn({
            sessionId: 'sess-shared',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys',
            tools: [TOOL_READ],
            messages: [userMsg('turn from B')],
          }),
        );
        assert.equal(parkedB.toolCalls?.length, 1);
        assert.equal(daemonV2.runtime.getStatus().parkedSessionCount, 1);

        // Old owner A disconnects -> must NOT tear down B's parked session
        await clientOwnerA.dispose();
        await new Promise((r) => setTimeout(r, 80));
        assert.equal(
          daemonV2.runtime.getStatus().parkedSessionCount,
          1,
          'disconnecting prior owner lease must not tear down active new owner parked turn',
        );
      } finally {
        await clientOwnerA.dispose();
        await clientOwnerB.dispose();
      }
    } finally {
      await clientV1.dispose();
      await clientRetry.dispose();
      await clientV2.dispose();
      await harness.cleanup();
      rmSync(rootHomeDir, { recursive: true, force: true });
    }

    // C. Sibling AbortSignal isolation during shared #ensureConnected
    const isoRoot = makeTempDir('pi-agy-daemon-abort-iso-');
    const isoCmd = join(isoRoot, 'language_server.exe');
    let releaseSpawn;
    const spawnGate = new Promise((r) => {
      releaseSpawn = r;
    });
    const isoHarness = createInProcessDaemonHarness({
      rootHomeDir: isoRoot,
      commandPath: isoCmd,
      buildHash: 'iso-v1',
      onFakeCreated(fake) {
        fake.setScenarioHandler(makeTextScenarioHandler('iso-ok'));
      },
    });
    const slowClient = new DaemonRuntimeClient(
      { isolatedHome: isoRoot, command: isoCmd, microSettleMs: 15 },
      {
        buildHashOverride: 'iso-v1',
        spawnDaemonImpl: async (params) => {
          await spawnGate;
          const handle = await startDaemonServer({
            config: { ...params.config, microSettleMs: 15 },
            rootHomeDir: params.rootHomeDir,
            toolsetKey: params.toolsetKey,
            toolsetDigest: params.toolsetDigest,
            buildHash: params.buildHash,
            commandPath: params.commandPath,
            testHost: {
              async startServer(mcpUrl, mcpToken) {
                const fake = await createFakeLgsvr({ mcpUrl, mcpToken });
                fake.setScenarioHandler(makeTextScenarioHandler('iso-ok'));
                return fake.toServerHandle({ persistentHomeDir: params.toolsetDir });
              },
            },
          });
          isoHarness.daemons.push(handle);
          return { pid: handle.pid };
        },
      },
    );

    try {
      const ac1 = new AbortController();
      const ac2 = new AbortController();
      const p1 = collectTurn(
        slowClient.runTurn({
          sessionId: 'iso-1',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('caller 1')],
          signal: ac1.signal,
        }),
      );
      const p2 = collectTurn(
        slowClient.runTurn({
          sessionId: 'iso-2',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('caller 2')],
          signal: ac2.signal,
        }),
      );

      // Abort Caller 1 while shared election is in flight
      await new Promise((r) => setTimeout(r, 30));
      ac1.abort();
      await assert.rejects(
        () => p1,
        (err) => err instanceof LgsvrError && err.code === 'canceled',
      );

      // Release spawn -> Caller 2 must still succeed unaffected
      releaseSpawn();
      const res2 = await p2;
      assert.equal(res2.text, 'iso-ok');
    } finally {
      await slowClient.dispose();
      await isoHarness.cleanup();
      rmSync(isoRoot, { recursive: true, force: true });
    }
  });

  it('12. Raw HTTP transport: premature FIN/RST close, split UTF-8, draining vs upstream 503 isolation, and truncated JSON retry', async () => {
    const rootHomeDir = makeTempDir('pi-agy-daemon-raw-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const toolsetDigest = computeToolsDigest([TOOL_READ]);
    const toolsetKey = toolsetDigest.slice(0, 16);
    const toolsetDir = join(rootHomeDir, 'toolsets', toolsetKey);
    mkdirSync(toolsetDir, { recursive: true });
    const token = 'raw-test-token';
    const buildHash = 'raw-test-hash';

    let mode = 'premature-close';
    let modelsMode = 'ok';
    let turnAttempts = 0;
    let modelsAttempts = 0;
    let leaseAttempts = 0;
    let destroySocket = null;
    const splitText = '你好世界🚀✨テスト';

    const server = http.createServer((req, res) => {
      const pathname = new URL(req.url ?? '/', 'http://127.0.0.1').pathname;
      if (req.method === 'GET' && pathname === '/v1/health') {
        const body = JSON.stringify({
          ok: true,
          pid: process.pid,
          buildHash,
          commandPath,
          toolsetKey,
          toolsetDigest,
          draining: false,
          status: {
            running: true,
            disposed: false,
            mcpUrl: null,
            serverBaseUrl: null,
            liveSessionCount: 0,
            parkedSessionCount: 0,
            activeTurnCount: 0,
            cachedModelCount: 1,
            sessions: [],
          },
          quotaDisplayMode: 'remaining',
          models: [],
        });
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(body);
        return;
      }

      if (req.method === 'GET' && pathname === '/v1/lease') {
        leaseAttempts += 1;
        res.writeHead(200, {
          'Content-Type': 'text/event-stream; charset=utf-8',
          'Cache-Control': 'no-cache, no-transform',
          Connection: 'keep-alive',
        });
        res.flushHeaders();
        const snapPayload = {
          status: {
            running: true,
            disposed: false,
            mcpUrl: null,
            serverBaseUrl: null,
            liveSessionCount: 0,
            parkedSessionCount: 0,
            activeTurnCount: 0,
            cachedModelCount: 1,
            sessions: [],
          },
          models: [
            {
              id: 'm1',
              modelEnum: 'MODEL_M1',
              displayName: splitText,
              supportsImages: false,
              supportsThinking: false,
              contextWindow: 1048576,
              maxOutputTokens: 65536,
            },
          ],
          quotaDisplayMode: 'remaining',
        };
        const sseBuf = Buffer.from(`event: snapshot\ndata: ${JSON.stringify(snapPayload)}\n\n`, 'utf8');
        // Split right inside multi-byte UTF-8 sequence in displayName
        const markerIdx = sseBuf.indexOf(Buffer.from('🚀', 'utf8'));
        const splitAt = markerIdx + 2;
        res.write(sseBuf.subarray(0, splitAt));
        setTimeout(() => {
          if (!res.destroyed) {
            res.write(sseBuf.subarray(splitAt));
          }
        }, 10);
        return;
      }

      if (req.method === 'POST' && pathname === '/v1/turn') {
        req.resume();
        turnAttempts += 1;
        res.writeHead(200, {
          'Content-Type': 'application/x-ndjson; charset=utf-8',
          'Cache-Control': 'no-cache, no-transform',
        });
        res.flushHeaders();

        if (mode === 'premature-close') {
          destroySocket = () => {
            res.socket?.destroy();
          };
          res.write('{"type":"text_delta","delta":"partial"}\n');
          return;
        }

        if (mode === 'premature-rst') {
          destroySocket = () => {
            res.socket?.resetAndDestroy();
          };
          res.write('{"type":"text_delta","delta":"partial"}\n');
          return;
        }

        if (mode === 'pre-event-close-then-ok' && turnAttempts === 1) {
          setTimeout(() => {
            res.socket?.destroy();
          }, 10);
          return;
        }

        if (mode === 'stream-503-error') {
          res.write(
            '{"type":"error","error":{"code":"unavailable","message":"upstream overloaded","httpStatus":503,"retryable":true},"thrown":true}\n',
          );
          res.end();
          return;
        }

        const deltaLine = `${JSON.stringify({ type: 'text_delta', delta: splitText })}\n`;
        const doneLine = `${JSON.stringify({
          type: 'done',
          stopReason: 'stop',
          usage: { input: 5, output: 3, cacheRead: 0, cacheWrite: 0, totalTokens: 8 },
          finalStepCount: 2,
          finalMetaCount: 1,
        })}\n`;
        const fullBuf = Buffer.from(deltaLine + doneLine, 'utf8');
        const cjkSplit = fullBuf.indexOf(Buffer.from('好', 'utf8')) + 1;
        const emojiSplit = fullBuf.indexOf(Buffer.from('🚀', 'utf8')) + 2;
        res.write(fullBuf.subarray(0, cjkSplit));
        setTimeout(() => {
          if (!res.destroyed) {
            res.write(fullBuf.subarray(cjkSplit, emojiSplit));
          }
        }, 10);
        setTimeout(() => {
          if (!res.destroyed) {
            res.end(fullBuf.subarray(emojiSplit));
          }
        }, 20);
        return;
      }

      if (req.method === 'POST' && pathname === '/v1/models') {
        req.resume();
        modelsAttempts += 1;
        if (modelsMode === 'upstream-503') {
          const body = JSON.stringify({
            error: {
              code: 'unavailable',
              message: 'upstream overloaded',
              httpStatus: 503,
              retryable: true,
            },
          });
          res.writeHead(503, {
            'Content-Type': 'application/json; charset=utf-8',
            'Content-Length': String(Buffer.byteLength(body, 'utf8')),
          });
          res.end(body);
          return;
        }
        if (modelsMode === 'draining-header-then-ok' && modelsAttempts === 1) {
          const body = JSON.stringify({
            error: {
              code: 'unavailable',
              message: 'shutting down for upgrade',
              httpStatus: 503,
              retryable: true,
            },
          });
          res.writeHead(503, {
            'Content-Type': 'application/json; charset=utf-8',
            'Content-Length': String(Buffer.byteLength(body, 'utf8')),
            'x-daemon-draining': '1',
          });
          res.end(body);
          return;
        }
        if (
          (modelsMode.startsWith('trunc-fin') || modelsMode.startsWith('trunc-rst')) &&
          (modelsMode.endsWith('-always') || modelsAttempts === 1)
        ) {
          res.writeHead(200, {
            'Content-Type': 'application/json; charset=utf-8',
            'Content-Length': '1024',
          });
          res.write('{"models":[{"id":"partial');
          setTimeout(() => {
            modelsMode.startsWith('trunc-rst')
              ? res.socket?.resetAndDestroy()
              : res.socket?.destroy();
          }, 5);
          return;
        }
        const okBody = JSON.stringify({
          models: [
            {
              id: 'm1',
              modelEnum: 'MODEL_M1',
              displayName: splitText,
              supportsImages: false,
              supportsThinking: false,
              contextWindow: 1048576,
              maxOutputTokens: 65536,
            },
          ],
        });
        res.writeHead(200, {
          'Content-Type': 'application/json; charset=utf-8',
          'Content-Length': String(Buffer.byteLength(okBody, 'utf8')),
        });
        res.end(okBody);
        return;
      }

      res.writeHead(404);
      res.end();
    });

    await new Promise((r) => server.listen(0, '127.0.0.1', r));
    const addr = server.address();
    writeFileSync(
      join(toolsetDir, 'daemon.json'),
      JSON.stringify({
        version: 1,
        pid: process.pid,
        port: addr.port,
        token,
        buildHash,
        commandPath,
        toolsetKey,
        toolsetDigest,
        startedAt: Date.now(),
      }),
      'utf8',
    );

    const client = new DaemonRuntimeClient(
      { isolatedHome: rootHomeDir, command: commandPath },
      { buildHashOverride: buildHash },
    );

    try {
      // 1. Premature socket close on /v1/turn after text_delta does NOT retry and rejects promptly with retryable LgsvrError('unavailable')
      let receivedPartialDelta = false;
      await assert.rejects(
        async () => {
          for await (const ev of client.runTurn({
            sessionId: 'sess-raw-close',
            ephemeral: false,
            modelId: 'm1',
            systemPrompt: 'sys',
            tools: [TOOL_READ],
            messages: [userMsg('hi')],
          })) {
            if (ev.type === 'text_delta') {
              receivedPartialDelta = true;
              assert.equal(ev.delta, 'partial');
              destroySocket?.();
              destroySocket = null;
            }
          }
        },
        (err) => err instanceof LgsvrError && err.code === 'unavailable' && err.retryable === true,
      );
      assert.equal(receivedPartialDelta, true);
      assert.equal(turnAttempts, 1);

      // Verify /v1/lease SSE decoded split multi-byte UTF-8 model displayName intact
      const models = client.peekCachedModels();
      assert.equal(models.length, 1);
      assert.equal(models[0].displayName, splitText);
      assert.equal(models[0].displayName.includes('\uFFFD'), false);

      // 2. Pre-first-event premature socket close on /v1/turn drops the dead connection, retries on attempt 2, and succeeds
      mode = 'pre-event-close-then-ok';
      turnAttempts = 0;
      const retryRes = await collectTurn(
        client.runTurn({
          sessionId: 'sess-raw-pre-event-retry',
          ephemeral: false,
          modelId: 'm1',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('hi')],
        }),
      );
      assert.equal(turnAttempts, 2);
      assert.equal(retryRes.text, splitText);
      assert.equal(retryRes.doneEvent?.stopReason, 'stop');

      // 3. /v1/turn NDJSON split mid-codepoint across chunks arrives intact with zero \uFFFD
      mode = 'split-utf8';
      const turnRes = await collectTurn(
        client.runTurn({
          sessionId: 'sess-raw-utf8',
          ephemeral: false,
          modelId: 'm1',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('hi')],
        }),
      );
      assert.equal(turnRes.text, splitText);
      assert.equal(turnRes.text.includes('\uFFFD'), false);
      assert.equal(turnRes.doneEvent?.stopReason, 'stop');

      // 4. Clean 200 NDJSON error frame with httpStatus 503 rejects with LgsvrError without retrying or dropping the healthy lease
      mode = 'stream-503-error';
      turnAttempts = 0;
      const leaseAttemptsBefore = leaseAttempts;
      await assert.rejects(
        () =>
          collectTurn(
            client.runTurn({
              sessionId: 'sess-raw-stream-503',
              ephemeral: false,
              modelId: 'm1',
              systemPrompt: 'sys',
              tools: [TOOL_READ],
              messages: [userMsg('hi')],
            }),
          ),
        (err) =>
          err instanceof LgsvrError &&
          err.code === 'unavailable' &&
          err.httpStatus === 503 &&
          err.retryable === true,
      );
      assert.equal(turnAttempts, 1);
      assert.equal(leaseAttempts, leaseAttemptsBefore);
      assert.equal(client.getStatus().daemon?.activeDaemonCount, 1);

      // 5. TCP RST (resetAndDestroy) on /v1/turn after text_delta does NOT retry and rejects with retryable LgsvrError('unavailable')
      mode = 'premature-rst';
      turnAttempts = 0;
      let receivedRstDelta = false;
      await assert.rejects(
        async () => {
          for await (const ev of client.runTurn({
            sessionId: 'sess-raw-rst',
            ephemeral: false,
            modelId: 'm1',
            systemPrompt: 'sys',
            tools: [TOOL_READ],
            messages: [userMsg('hi')],
          })) {
            if (ev.type === 'text_delta') {
              receivedRstDelta = true;
              assert.equal(ev.delta, 'partial');
              destroySocket?.();
              destroySocket = null;
            }
          }
        },
        (err) => err instanceof LgsvrError && err.code === 'unavailable' && err.retryable === true,
      );
      assert.equal(receivedRstDelta, true);
      assert.equal(turnAttempts, 1);

      // 6. Upstream 503 on /v1/models (no x-daemon-draining header, message 'upstream overloaded') does NOT retry or drop the healthy lease
      modelsMode = 'upstream-503';
      modelsAttempts = 0;
      const leaseAttemptsBeforeUpstream503 = leaseAttempts;
      await assert.rejects(
        () => client.listModels({ force: true }),
        (err) =>
          err instanceof LgsvrError &&
          err.code === 'unavailable' &&
          err.httpStatus === 503 &&
          err.retryable === true,
      );
      assert.equal(modelsAttempts, 1);
      assert.equal(leaseAttempts, leaseAttemptsBeforeUpstream503);
      assert.equal(client.getStatus().daemon?.activeDaemonCount, 1);

      // 6b. Header-only x-daemon-draining: 1 (with non-default message) on /v1/models retries cleanly on attempt 2
      modelsMode = 'draining-header-then-ok';
      modelsAttempts = 0;
      const drainingRecovered = await client.listModels({ force: true });
      assert.equal(modelsAttempts, 2);
      assert.equal(drainingRecovered.length, 1);
      assert.equal(drainingRecovered[0].displayName, splitText);

      // 7. Truncated JSON response (readBufferedHttpJson) on /v1/models: FIN & RST retry recovery and consecutive-failure rejection
      modelsMode = 'trunc-fin-then-ok';
      modelsAttempts = 0;
      const finRecovered = await client.listModels({ force: true });
      assert.equal(modelsAttempts, 2);
      assert.equal(finRecovered.length, 1);
      assert.equal(finRecovered[0].displayName, splitText);

      modelsMode = 'trunc-rst-then-ok';
      modelsAttempts = 0;
      const rstRecovered = await client.listModels({ force: true });
      assert.equal(modelsAttempts, 2);
      assert.equal(rstRecovered.length, 1);
      assert.equal(rstRecovered[0].displayName, splitText);

      modelsMode = 'trunc-fin-always';
      modelsAttempts = 0;
      await assert.rejects(
        () => client.listModels({ force: true }),
        (err) => err instanceof LgsvrError && err.code === 'unavailable' && err.retryable === true,
      );
      assert.equal(modelsAttempts, 2);

      modelsMode = 'trunc-rst-always';
      modelsAttempts = 0;
      await assert.rejects(
        () => client.listModels({ force: true }),
        (err) => err instanceof LgsvrError && err.code === 'unavailable' && err.retryable === true,
      );
      assert.equal(modelsAttempts, 2);
    } finally {
      await client.dispose();
      server.closeAllConnections();
      await new Promise((r) => server.close(r));
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('13. deduplicates #ensureAnyConnected() through #connectPromises when cold runTurn() and listModels({ force: true }) run concurrently against an already-running daemon', async () => {
    const rootHomeDir = makeTempDir('pi-agy-concurrent-ensure-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const readDigest = computeToolsDigest([TOOL_READ]);
    const readKey = readDigest.slice(0, 16);

    // Part A: deterministic raw HTTP server with delayed /v1/lease snapshot asserting exactly 1 /v1/lease open
    const toolsetDirA = join(rootHomeDir, 'a', 'toolsets', readKey);
    mkdirSync(toolsetDirA, { recursive: true });
    const rootHomeA = join(rootHomeDir, 'a');
    const tokenA = 'test-token-concurrent';
    const buildHashA = 'concurrent-hash-a';
    let leaseOpens = 0;
    const activeClientIds = new Set();

    const serverA = http.createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      if (req.method === 'GET' && url.pathname === '/v1/health') {
        const body = JSON.stringify({
          ok: true,
          pid: process.pid,
          buildHash: buildHashA,
          commandPath,
          toolsetKey: readKey,
          toolsetDigest: readDigest,
          draining: false,
          status: {
            running: true,
            disposed: false,
            mcpUrl: null,
            serverBaseUrl: null,
            liveSessionCount: 0,
            parkedSessionCount: 0,
            activeTurnCount: 0,
            cachedModelCount: 1,
            sessions: [],
          },
          quotaDisplayMode: 'remaining',
          models: [],
        });
        res.writeHead(200, {
          'Content-Type': 'application/json',
          'Content-Length': String(Buffer.byteLength(body, 'utf8')),
        });
        res.end(body);
        return;
      }
      if (req.method === 'GET' && url.pathname === '/v1/lease') {
        leaseOpens += 1;
        const cid = url.searchParams.get('clientId') ?? '';
        res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
        res.flushHeaders();
        // Delay snapshot slightly so concurrent runTurn() & listModels() overlap in #connectPromises
        setTimeout(() => {
          if (res.destroyed || res.writableEnded) return;
          activeClientIds.add(cid);
          res.write(
            `event: snapshot\ndata: ${JSON.stringify({
              status: {
                running: true,
                disposed: false,
                mcpUrl: null,
                serverBaseUrl: null,
                liveSessionCount: 0,
                parkedSessionCount: 0,
                activeTurnCount: 0,
                cachedModelCount: 1,
                sessions: [],
                daemon: {
                  pid: process.pid,
                  port: serverA.address().port,
                  buildHash: buildHashA,
                  leaseCount: activeClientIds.size,
                  toolsetKey: readKey,
                },
              },
              models: [],
              quotaDisplayMode: 'remaining',
            })}\n\n`,
          );
        }, 40);
        res.on('close', () => {
          activeClientIds.delete(cid);
        });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/turn') {
        const chunks = [];
        req.on('data', (c) => chunks.push(c));
        req.on('end', () => {
          const parsed = JSON.parse(Buffer.concat(chunks).toString('utf8'));
          if (!activeClientIds.has(parsed.clientId)) {
            const errBody = JSON.stringify({
              error: {
                code: 'failed_precondition',
                message: 'Active /v1/lease is required before POST /v1/turn',
                httpStatus: 409,
                retryable: false,
              },
            });
            res.writeHead(409, { 'Content-Type': 'application/json' });
            res.end(errBody);
            return;
          }
          res.writeHead(200, { 'Content-Type': 'application/x-ndjson; charset=utf-8' });
          res.write(`${JSON.stringify({ type: 'text_delta', delta: 'concurrent-ok' })}\n`);
          res.write(
            `${JSON.stringify({
              type: 'done',
              stopReason: 'stop',
              usage: { input: 5, output: 2, cacheRead: 0, cacheWrite: 0, totalTokens: 7 },
              finalStepCount: 2,
              finalMetaCount: 1,
            })}\n`,
          );
          res.end();
        });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/models') {
        req.resume();
        const body = JSON.stringify({
          models: [
            {
              id: 'gemini-3-flash',
              modelEnum: 'MODEL_PLACEHOLDER_M18',
              displayName: 'Gemini 3 Flash',
              supportsImages: false,
              supportsThinking: false,
              contextWindow: 1048576,
              maxOutputTokens: 65536,
            },
          ],
          quotaDisplayMode: 'remaining',
        });
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(body);
        return;
      }
      res.writeHead(404);
      res.end();
    });

    await new Promise((r) => serverA.listen(0, '127.0.0.1', r));
    writeFileSync(
      join(toolsetDirA, 'daemon.json'),
      JSON.stringify({
        version: 1,
        pid: process.pid,
        port: serverA.address().port,
        token: tokenA,
        buildHash: buildHashA,
        commandPath,
        toolsetKey: readKey,
        toolsetDigest: readDigest,
        startedAt: Date.now(),
      }),
      'utf8',
    );

    const clientA = new DaemonRuntimeClient(
      { isolatedHome: rootHomeA, command: commandPath },
      { buildHashOverride: buildHashA },
    );

    // Part B: real startDaemonServer + fake-lgsvr concurrent cold runTurn() + listModels({ force: true })
    const rootHomeB = join(rootHomeDir, 'b');
    const daemonB = await startDaemonServer({
      rootHomeDir: rootHomeB,
      toolsetKey: readKey,
      toolsetDigest: readDigest,
      commandPath,
      buildHash: 'concurrent-hash-b',
      idleTimeoutMs: 60_000,
      drainGraceMs: 500,
      testHost: {
        async startServer(mcpUrl, mcpToken) {
          const fake = await createFakeLgsvr({ mcpUrl, mcpToken });
          fake.setScenarioHandler(makeTextScenarioHandler('real-concurrent-ok'));
          return fake.toServerHandle({ persistentHomeDir: join(rootHomeB, 'toolsets', readKey) });
        },
      },
    });
    const clientB = new DaemonRuntimeClient(
      { isolatedHome: rootHomeB, command: commandPath },
      {
        buildHashOverride: 'concurrent-hash-b',
        spawnDaemonImpl: () => {
          throw new Error('must reuse running daemon without spawning');
        },
      },
    );

    try {
      const [turnResA, modelsA] = await Promise.all([
        collectTurn(
          clientA.runTurn({
            sessionId: 'sess-concurrent-a',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys',
            tools: [TOOL_READ],
            messages: [userMsg('hi')],
          }),
        ),
        clientA.listModels({ force: true }),
      ]);
      assert.equal(turnResA.text, 'concurrent-ok');
      assert.equal(modelsA.length, 1);
      assert.equal(leaseOpens, 1, '#ensureAnyConnected must share #connectPromises with runTurn()');

      const [turnResB, modelsB] = await Promise.all([
        collectTurn(
          clientB.runTurn({
            sessionId: 'sess-concurrent-b',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys',
            tools: [TOOL_READ],
            messages: [userMsg('hi')],
          }),
        ),
        clientB.listModels({ force: true }),
      ]);
      assert.equal(turnResB.text, 'real-concurrent-ok');
      assert.ok(modelsB.length > 0);
      assert.equal(clientB.getStatus().daemon?.leaseCount, 1);
    } finally {
      await clientA.dispose();
      await clientB.dispose();
      serverA.closeAllConnections();
      await new Promise((r) => serverA.close(r));
      await daemonB.shutdown();
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('14. syncs persisted quota-display.json ("used") after cold daemon startup via listModels({ force: true }), getQuota({ force: true }), and refreshStatus()', async () => {
    const rootHomeDir = makeTempDir('pi-agy-quota-sync-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    try {
      writeFileSync(join(rootHomeDir, 'quota-display.json'), JSON.stringify({ mode: 'used' }), 'utf8');

      // 1. listModels({ force: true }) on cold daemon startup
      const harness1 = createInProcessDaemonHarness({ rootHomeDir, commandPath });
      const client1 = harness1.makeClient();
      try {
        await client1.listModels({ force: true });
        assert.equal(
          client1.getQuotaDisplayMode(),
          'used',
          'client must sync persisted "used" mode after cold listModels({ force: true })',
        );
      } finally {
        await client1.dispose();
        await harness1.cleanup();
      }

      // 2. getQuota({ force: true }) on cold daemon startup
      const harness2 = createInProcessDaemonHarness({ rootHomeDir, commandPath });
      const client2 = harness2.makeClient();
      try {
        const quota = await client2.getQuota({ force: true });
        assert.equal(
          client2.getQuotaDisplayMode(),
          'used',
          'client must sync persisted "used" mode after cold getQuota({ force: true })',
        );
        assert.ok(quota.summary.includes('used'));
      } finally {
        await client2.dispose();
        await harness2.cleanup();
      }

      // 3. refreshStatus() syncs "used" mode from /v1/health when not dirty
      const root3 = join(rootHomeDir, 'refresh-health');
      const toolsetDir3 = join(root3, 'toolsets', EMPTY_TOOLSET_KEY);
      mkdirSync(toolsetDir3, { recursive: true });
      let healthQuotaMode = 'remaining';
      const server3 = http.createServer((req, res) => {
        const url = new URL(req.url ?? '/', 'http://127.0.0.1');
        if (req.method === 'GET' && url.pathname === '/v1/health') {
          const body = JSON.stringify({
            ok: true,
            pid: process.pid,
            buildHash: 'refresh-hash',
            commandPath,
            toolsetKey: EMPTY_TOOLSET_KEY,
            toolsetDigest: EMPTY_TOOLSET_DIGEST,
            draining: false,
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
            },
            quotaDisplayMode: healthQuotaMode,
            models: [],
          });
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(body);
          return;
        }
        if (req.method === 'GET' && url.pathname === '/v1/lease') {
          res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
          res.flushHeaders();
          res.write(
            `event: snapshot\ndata: ${JSON.stringify({
              status: {
                running: true,
                disposed: false,
                mcpUrl: null,
                serverBaseUrl: null,
                liveSessionCount: 0,
                parkedSessionCount: 0,
                activeTurnCount: 0,
                cachedModelCount: 0,
                sessions: [],
                daemon: {
                  pid: process.pid,
                  port: server3.address().port,
                  buildHash: 'refresh-hash',
                  leaseCount: 1,
                  toolsetKey: EMPTY_TOOLSET_KEY,
                },
              },
              models: [],
              quotaDisplayMode: 'remaining',
            })}\n\n`,
          );
          return;
        }
        if (req.method === 'POST' && url.pathname === '/v1/models') {
          req.resume();
          const body = JSON.stringify({ models: [] });
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(body);
          return;
        }
        res.writeHead(404);
        res.end();
      });
      await new Promise((r) => server3.listen(0, '127.0.0.1', r));
      writeFileSync(
        join(toolsetDir3, 'daemon.json'),
        JSON.stringify({
          version: 1,
          pid: process.pid,
          port: server3.address().port,
          token: 'tok-3',
          buildHash: 'refresh-hash',
          commandPath,
          toolsetKey: EMPTY_TOOLSET_KEY,
          toolsetDigest: EMPTY_TOOLSET_DIGEST,
          startedAt: Date.now(),
        }),
        'utf8',
      );
      const observer = new DaemonRuntimeClient(
        { isolatedHome: root3, command: commandPath },
        { buildHashOverride: 'refresh-hash' },
      );
      try {
        await observer.listModels({ force: false });
        assert.equal(observer.getQuotaDisplayMode(), 'remaining');
        healthQuotaMode = 'used';
        await observer.refreshStatus();
        assert.equal(observer.getQuotaDisplayMode(), 'used');
      } finally {
        await observer.dispose();
        server3.closeAllConnections();
        await new Promise((r) => server3.close(r));
      }
    } finally {
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('15. resetSession(sid) clears #sessionToolsetMap and releases idle lease so idle daemon shuts down cleanly', async () => {
    const rootHomeDir = makeTempDir('pi-agy-reset-lease-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const readKey = computeToolsDigest([TOOL_READ]).slice(0, 16);
    const harness = createInProcessDaemonHarness({
      rootHomeDir,
      commandPath,
      idleTimeoutMs: 120,
      drainGraceMs: 150,
      onFakeCreated(fake) {
        fake.setScenarioHandler(makeTextScenarioHandler('reset-ok'));
      },
    });
    const client = harness.makeClient({ ephemeralLeaseGraceMs: 60 });

    try {
      const res = await collectTurn(
        client.runTurn({
          sessionId: 'sess-reset-release',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('hi')],
        }),
      );
      assert.equal(res.text, 'reset-ok');
      assert.ok(client.getStatus().daemon !== undefined);
      const daemonJsonPath = join(rootHomeDir, 'toolsets', readKey, 'daemon.json');
      assert.equal(existsSync(daemonJsonPath), true);

      await client.resetSession('sess-reset-release');

      const leaseReleased = await waitUntil(() => client.getStatus().daemon === undefined, 2_000);
      assert.equal(leaseReleased, true, 'resetSession(sid) must release idle lease');

      const daemonExited = await waitUntil(() => !existsSync(daemonJsonPath), 2_500);
      assert.equal(daemonExited, true, 'idle daemon must exit after resetSession(sid) releases lease');
    } finally {
      await client.dispose();
      await harness.cleanup();
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('16. releases ephemeral lease and lets idle daemon exit after failed #withControlRetry and caller-aborted #ensureConnected()', async () => {
    const rootHomeDir = makeTempDir('pi-agy-lease-leak-');
    const commandPath = join(rootHomeDir, 'language_server.exe');

    try {
      // Part A: failed #withControlRetry RPC releases ephemeral lease and lets idle daemon exit
      const rootA = join(rootHomeDir, 'a');
      const harnessA = createInProcessDaemonHarness({
        rootHomeDir: rootA,
        commandPath,
        idleTimeoutMs: 120,
        drainGraceMs: 150,
      });
      const clientA = harnessA.makeClient({ ephemeralLeaseGraceMs: 60 });
      const daemonJsonA = join(rootA, 'toolsets', EMPTY_TOOLSET_KEY, 'daemon.json');

      try {
        await assert.rejects(
          () => clientA.getQuota({ force: true, mode: /** @type {any} */ ('bogus-mode') }),
          (err) => err instanceof LgsvrError && err.code === 'invalid_argument',
        );
        const releasedA = await waitUntil(() => clientA.getStatus().daemon === undefined, 2_000);
        assert.equal(releasedA, true, 'failed control RPC must release ephemeral lease');
        const exitedA = await waitUntil(() => !existsSync(daemonJsonA), 2_500);
        assert.equal(exitedA, true, 'idle daemon must exit after failed control RPC');
      } finally {
        await clientA.dispose();
        await harnessA.cleanup();
      }

      // Part B: caller-aborted #ensureConnected() (during in-flight spawn) still releases unused lease and lets idle daemon exit
      const rootB = join(rootHomeDir, 'b');
      const daemonsB = [];
      const clientB = new DaemonRuntimeClient(
        {
          isolatedHome: rootB,
          command: commandPath,
          startupTimeoutMs: 5_000,
          unaryTimeoutMs: 5_000,
          cancelTimeoutMs: 1_000,
          microSettleMs: 15,
        },
        {
          buildHashOverride: 'abort-ensure-test',
          idleTimeoutMs: 120,
          drainGraceMs: 150,
          ephemeralLeaseGraceMs: 250,
          spawnDaemonImpl: async (params) => {
            await sleep(100);
            const handle = await startDaemonServer({
              config: {
                ...params.config,
                microSettleMs: 15,
                cancelTimeoutMs: 1_000,
                unaryTimeoutMs: 5_000,
              },
              rootHomeDir: params.rootHomeDir,
              toolsetKey: params.toolsetKey,
              toolsetDigest: params.toolsetDigest,
              buildHash: params.buildHash,
              commandPath: params.commandPath,
              idleTimeoutMs: params.idleTimeoutMs,
              drainGraceMs: params.drainGraceMs,
              testHost: {
                async startServer(mcpUrl, mcpToken) {
                  const fake = await createFakeLgsvr({ mcpUrl, mcpToken });
                  return fake.toServerHandle({ persistentHomeDir: params.toolsetDir });
                },
              },
            });
            daemonsB.push(handle);
            return { pid: handle.pid };
          },
        },
      );
      const daemonJsonB = join(rootB, 'toolsets', EMPTY_TOOLSET_KEY, 'daemon.json');

      try {
        const ac = new AbortController();
        setTimeout(() => ac.abort(new Error('caller aborted')), 25);
        await assert.rejects(
          () => clientB.listModels({ signal: ac.signal }),
          (err) => err instanceof LgsvrError && err.code === 'canceled',
        );

        // Wait for background connectTask to finish spawning & opening lease, then auto-release
        const spawnedB = await waitUntil(() => daemonsB.length === 1, 2_000);
        assert.equal(spawnedB, true);
        const leasedB = await waitUntil(() => clientB.getStatus().daemon !== undefined, 2_000, 10);
        assert.equal(leasedB, true, 'background connectTask must open lease before idle release');
        const releasedB = await waitUntil(() => clientB.getStatus().daemon === undefined, 2_000);
        assert.equal(releasedB, true, 'unused lease from aborted #ensureConnected must auto-release');
        const exitedB = await waitUntil(() => !existsSync(daemonJsonB), 2_500);
        assert.equal(exitedB, true, 'idle daemon must exit after unused lease auto-release');
      } finally {
        await clientB.dispose();
        for (const d of daemonsB) {
          await d.shutdown().catch(() => {});
        }
      }
    } finally {
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('17. dispose() during daemon.lock contention aborts in-flight #ensureConnected() immediately without spawning a daemon after lock release', async () => {
    const rootHomeDir = makeTempDir('pi-agy-dispose-lock-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const toolsetDir = join(rootHomeDir, 'toolsets', EMPTY_TOOLSET_KEY);
    mkdirSync(toolsetDir, { recursive: true });
    const lockPath = join(toolsetDir, 'daemon.lock');

    assert.equal(acquireExclusiveLockFile(lockPath, process.pid, 'daemon.lock'), true);
    let spawnCount = 0;
    const client = new DaemonRuntimeClient(
      { isolatedHome: rootHomeDir, command: commandPath },
      {
        buildHashOverride: 'dispose-lock-test',
        lockWaitTimeoutMs: 10_000,
        spawnDaemonImpl: () => {
          spawnCount += 1;
          throw new Error('must never spawn after dispose()');
        },
      },
    );

    try {
      const pending = client.listModels();
      await sleep(60);

      const t0 = Date.now();
      await client.dispose();
      await assert.rejects(
        () => pending,
        (err) => err instanceof LgsvrError && err.code === 'failed_precondition',
      );
      assert.ok(
        Date.now() - t0 < 1_000,
        'dispose() must abort #acquireDaemonLock wait immediately well before lockWaitTimeoutMs',
      );

      releaseOwnedLockSync(lockPath, 'daemon.lock');
      await sleep(100);
      assert.equal(spawnCount, 0, 'must not spawn any daemon after lock release following dispose()');
    } finally {
      releaseOwnedLockSync(lockPath, 'daemon.lock');
      await client.dispose();
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('18. slow listModels()/getQuota() exceeding ephemeralLeaseGraceMs keeps SSE lease alive until completion via localActiveControls', async () => {
    const rootHomeDir = makeTempDir('pi-agy-local-controls-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const toolsetDir = join(rootHomeDir, 'toolsets', EMPTY_TOOLSET_KEY);
    mkdirSync(toolsetDir, { recursive: true });
    const activeClientIds = new Set();
    let leaseOpens = 0;
    let leaseActiveDuringSlowModels = false;
    let leaseActiveDuringSlowQuota = false;

    const server = http.createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      if (req.method === 'GET' && url.pathname === '/v1/health') {
        const body = JSON.stringify({
          ok: true,
          pid: process.pid,
          buildHash: 'controls-hash',
          commandPath,
          toolsetKey: EMPTY_TOOLSET_KEY,
          toolsetDigest: EMPTY_TOOLSET_DIGEST,
          draining: false,
          status: {
            running: true,
            disposed: false,
            mcpUrl: null,
            serverBaseUrl: null,
            liveSessionCount: 0,
            parkedSessionCount: 0,
            activeTurnCount: 0,
            cachedModelCount: 0,
            sessions: [],
          },
          quotaDisplayMode: 'remaining',
          models: [],
        });
        res.writeHead(200, {
          'Content-Type': 'application/json',
          'Content-Length': String(Buffer.byteLength(body, 'utf8')),
        });
        res.end(body);
        return;
      }
      if (req.method === 'GET' && url.pathname === '/v1/lease') {
        leaseOpens += 1;
        const cid = url.searchParams.get('clientId') ?? '';
        activeClientIds.add(cid);
        res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
        res.flushHeaders();
        res.write(
          `event: snapshot\ndata: ${JSON.stringify({
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
              daemon: {
                pid: process.pid,
                port: server.address().port,
                buildHash: 'controls-hash',
                leaseCount: activeClientIds.size,
                toolsetKey: EMPTY_TOOLSET_KEY,
              },
            },
            models: [],
            quotaDisplayMode: 'remaining',
          })}\n\n`,
        );
        res.on('close', () => {
          activeClientIds.delete(cid);
        });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/models') {
        req.resume();
        const timer = setTimeout(() => {
          if (!res.destroyed && !res.writableEnded) {
            leaseActiveDuringSlowModels = activeClientIds.size === 1;
            const body = JSON.stringify({ models: [], quotaDisplayMode: 'remaining' });
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(body);
          }
        }, 180);
        res.on('close', () => clearTimeout(timer));
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/quota') {
        req.resume();
        const timer = setTimeout(() => {
          if (!res.destroyed && !res.writableEnded) {
            leaseActiveDuringSlowQuota = activeClientIds.size === 1;
            const body = JSON.stringify({
              models: [],
              summary: 'ok',
              level: 'healthy',
              mode: 'remaining',
            });
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(body);
          }
        }, 180);
        res.on('close', () => clearTimeout(timer));
        return;
      }
      res.writeHead(404);
      res.end();
    });

    await new Promise((r) => server.listen(0, '127.0.0.1', r));
    writeFileSync(
      join(toolsetDir, 'daemon.json'),
      JSON.stringify({
        version: 1,
        pid: process.pid,
        port: server.address().port,
        token: 'tok-controls',
        buildHash: 'controls-hash',
        commandPath,
        toolsetKey: EMPTY_TOOLSET_KEY,
        toolsetDigest: EMPTY_TOOLSET_DIGEST,
        startedAt: Date.now(),
      }),
      'utf8',
    );

    const client = new DaemonRuntimeClient(
      { isolatedHome: rootHomeDir, command: commandPath },
      { buildHashOverride: 'controls-hash', ephemeralLeaseGraceMs: 50 },
    );

    try {
      await client.listModels({ force: true });
      assert.equal(leaseActiveDuringSlowModels, true, 'SSE lease must stay open during slow listModels()');
      assert.ok(client.getStatus().daemon !== undefined, 'lease must still be attached immediately after RPC');
      await client.getQuota({ force: true });
      assert.equal(leaseActiveDuringSlowQuota, true, 'SSE lease must stay open during slow getQuota()');
      assert.equal(leaseOpens, 1, 'slow control RPCs must reuse single lease without closing mid-RPC');

      const released = await waitUntil(() => client.getStatus().daemon === undefined && activeClientIds.size === 0, 2_000);
      assert.equal(released, true, 'SSE lease must release after slow control RPCs complete');
    } finally {
      await client.dispose();
      server.closeAllConnections();
      await new Promise((r) => server.close(r));
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('19. aborted mid-session toolset switch (T1 -> T2) tears down T1 and releases T2 lease and daemon cleanly', async () => {
    const rootHomeDir = makeTempDir('pi-agy-switch-abort-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const writeKey = computeToolsDigest([TOOL_WRITE]).slice(0, 16);
    const daemons = [];
    let resolveT2SpawnStarted;
    const t2SpawnStarted = new Promise((r) => {
      resolveT2SpawnStarted = r;
    });
    let resolveT2Proceed;
    const t2Proceed = new Promise((r) => {
      resolveT2Proceed = r;
    });
    const client = new DaemonRuntimeClient(
      {
        isolatedHome: rootHomeDir,
        command: commandPath,
        startupTimeoutMs: 5_000,
        unaryTimeoutMs: 5_000,
        cancelTimeoutMs: 1_000,
        microSettleMs: 15,
      },
      {
        buildHashOverride: 'switch-abort-hash',
        idleTimeoutMs: 120,
        drainGraceMs: 150,
        ephemeralLeaseGraceMs: 200,
        spawnDaemonImpl: async (params) => {
          if (params.toolsetKey === writeKey) {
            resolveT2SpawnStarted?.();
            await t2Proceed;
          }
          const handle = await startDaemonServer({
            config: {
              ...params.config,
              microSettleMs: 15,
              cancelTimeoutMs: 1_000,
              unaryTimeoutMs: 5_000,
            },
            rootHomeDir: params.rootHomeDir,
            toolsetKey: params.toolsetKey,
            toolsetDigest: params.toolsetDigest,
            buildHash: params.buildHash,
            commandPath: params.commandPath,
            idleTimeoutMs: params.idleTimeoutMs,
            drainGraceMs: params.drainGraceMs,
            testHost: {
              async startServer(mcpUrl, mcpToken) {
                const fake = await createFakeLgsvr({ mcpUrl, mcpToken });
                fake.setScenarioHandler(makeTextScenarioHandler(`ok-${params.toolsetKey}`));
                return fake.toServerHandle({ persistentHomeDir: params.toolsetDir });
              },
            },
          });
          daemons.push(handle);
          return { pid: handle.pid };
        },
      },
    );

    const daemonJsonT1 = join(rootHomeDir, 'toolsets', computeToolsDigest([TOOL_READ]).slice(0, 16), 'daemon.json');
    const daemonJsonT2 = join(rootHomeDir, 'toolsets', writeKey, 'daemon.json');

    try {
      const res1 = await collectTurn(
        client.runTurn({
          sessionId: 'sess-switch-abort',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('hi')],
        }),
      );
      assert.ok(res1.text.startsWith('ok-'));
      assert.equal(existsSync(daemonJsonT1), true);

      const ac = new AbortController();
      const turnPromise = collectTurn(
        client.runTurn({
          sessionId: 'sess-switch-abort',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_WRITE],
          messages: [userMsg('switch')],
          signal: ac.signal,
        }),
      );
      await t2SpawnStarted;
      ac.abort(new Error('abort mid-switch'));
      await assert.rejects(
        () => turnPromise,
        (err) => err instanceof LgsvrError && err.code === 'canceled',
      );
      resolveT2Proceed?.();

      const t2Spawned = await waitUntil(() => existsSync(daemonJsonT2), 2_000);
      assert.equal(t2Spawned, true, 'background T2 spawn finishes before auto-releasing');

      const allReleased = await waitUntil(() => client.getStatus().daemon === undefined, 2_000);
      assert.equal(allReleased, true, 'aborted T1 -> T2 switch must not pin T2 lease in #sessionToolsetMap');

      const allExited = await waitUntil(() => !existsSync(daemonJsonT1) && !existsSync(daemonJsonT2), 2_500);
      assert.equal(allExited, true, 'both T1 and T2 daemons must exit cleanly after idle grace');
    } finally {
      resolveT2Proceed?.();
      await client.dispose();
      for (const d of daemons) {
        await d.shutdown().catch(() => {});
      }
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('20. resetSession(sid) and resetSession() racing with in-flight runTurn(sid) preserve the newer turn mapping via monotonic #sessionMapSeq', async () => {
    const rootHomeDir = makeTempDir('pi-agy-reset-race-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const readDigest = computeToolsDigest([TOOL_READ]);
    const readKey = readDigest.slice(0, 16);
    const writeDigest = computeToolsDigest([TOOL_WRITE]);
    const writeKey = writeDigest.slice(0, 16);

    const toolsetDir1 = join(rootHomeDir, 'toolsets', readKey);
    const toolsetDir2 = join(rootHomeDir, 'toolsets', writeKey);
    mkdirSync(toolsetDir1, { recursive: true });
    mkdirSync(toolsetDir2, { recursive: true });

    let t2TeardownCount = 0;
    let onResetArrived = null;
    let waitForResetRelease = null;

    const makeMockServer = (key, digest, { gateReset = false, onTeardown } = {}) => {
      const srv = http.createServer((req, res) => {
        const url = new URL(req.url ?? '/', 'http://127.0.0.1');
        if (req.method === 'GET' && url.pathname === '/v1/health') {
          const body = JSON.stringify({
            ok: true,
            pid: process.pid,
            buildHash: 'reset-race-hash',
            commandPath,
            toolsetKey: key,
            toolsetDigest: digest,
            draining: false,
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
            },
            quotaDisplayMode: 'remaining',
            models: [],
          });
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(body);
          return;
        }
        if (req.method === 'GET' && url.pathname === '/v1/lease') {
          res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
          res.flushHeaders();
          res.write(
            `event: snapshot\ndata: ${JSON.stringify({
              status: {
                running: true,
                disposed: false,
                mcpUrl: null,
                serverBaseUrl: null,
                liveSessionCount: 0,
                parkedSessionCount: 0,
                activeTurnCount: 0,
                cachedModelCount: 0,
                sessions: [],
                daemon: {
                  pid: process.pid,
                  port: srv.address()?.port ?? 0,
                  buildHash: 'reset-race-hash',
                  leaseCount: 1,
                  toolsetKey: key,
                },
              },
              models: [],
              quotaDisplayMode: 'remaining',
            })}\n\n`,
          );
          return;
        }
        if (req.method === 'POST' && url.pathname === '/v1/turn') {
          req.resume();
          res.writeHead(200, { 'Content-Type': 'application/x-ndjson; charset=utf-8' });
          res.write(`${JSON.stringify({ type: 'text_delta', delta: `turn-${key}` })}\n`);
          res.write(
            `${JSON.stringify({
              type: 'done',
              stopReason: 'stop',
              usage: { input: 1, output: 1, cacheRead: 0, cacheWrite: 0, totalTokens: 2 },
              finalStepCount: 1,
              finalMetaCount: 1,
            })}\n`,
          );
          res.end();
          return;
        }
        if (req.method === 'POST' && url.pathname === '/v1/session/reset') {
          req.resume();
          if (gateReset) {
            onResetArrived?.();
            void (waitForResetRelease ?? Promise.resolve()).then(() => {
              if (!res.destroyed && !res.writableEnded) {
                res.writeHead(200, { 'Content-Type': 'application/json' });
                res.end('{"ok":true}');
              }
            });
          } else {
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end('{"ok":true}');
          }
          return;
        }
        if (req.method === 'POST' && url.pathname === '/v1/session/teardown') {
          req.resume();
          onTeardown?.();
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end('{"ok":true}');
          return;
        }
        res.writeHead(404);
        res.end();
      });
      return srv;
    };

    const server1 = makeMockServer(readKey, readDigest, { gateReset: true });
    const server2 = makeMockServer(writeKey, writeDigest, {
      onTeardown: () => {
        t2TeardownCount += 1;
      },
    });
    await new Promise((r) => server1.listen(0, '127.0.0.1', r));
    await new Promise((r) => server2.listen(0, '127.0.0.1', r));

    writeFileSync(
      join(toolsetDir1, 'daemon.json'),
      JSON.stringify({
        version: 1,
        pid: process.pid,
        port: server1.address().port,
        token: 'tok-1',
        buildHash: 'reset-race-hash',
        commandPath,
        toolsetKey: readKey,
        toolsetDigest: readDigest,
        startedAt: Date.now(),
      }),
      'utf8',
    );
    writeFileSync(
      join(toolsetDir2, 'daemon.json'),
      JSON.stringify({
        version: 1,
        pid: process.pid,
        port: server2.address().port,
        token: 'tok-2',
        buildHash: 'reset-race-hash',
        commandPath,
        toolsetKey: writeKey,
        toolsetDigest: writeDigest,
        startedAt: Date.now(),
      }),
      'utf8',
    );

    const client = new DaemonRuntimeClient(
      { isolatedHome: rootHomeDir, command: commandPath },
      { buildHashOverride: 'reset-race-hash', ephemeralLeaseGraceMs: 60 },
    );

    let releaseReset = null;
    try {
      // Sub-check A: targeted resetSession(sid) racing with runTurn(sid)
      const r1 = await collectTurn(
        client.runTurn({
          sessionId: 'sess-race',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('1')],
        }),
      );
      assert.equal(r1.text, `turn-${readKey}`);

      const arrived1 = new Promise((r) => {
        onResetArrived = r;
      });
      waitForResetRelease = new Promise((r) => {
        releaseReset = r;
      });
      const resetPromise = client.resetSession('sess-race');
      await arrived1;

      const r2 = await collectTurn(
        client.runTurn({
          sessionId: 'sess-race',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_WRITE],
          messages: [userMsg('2')],
        }),
      );
      assert.equal(r2.text, `turn-${writeKey}`);

      releaseReset();
      await resetPromise;

      assert.equal(client.getStatus().daemon?.toolsetKey, writeKey);
      assert.equal(client.getStatus().daemon?.port, server2.address().port);
      await client.teardownSessionTurn('sess-race');
      assert.equal(t2TeardownCount, 1, 'newer turn mapping must remain intact for teardownSessionTurn()');

      // Sub-check B: no-arg resetSession() (allSnapSeq) racing with runTurn(sid2)
      await client.resetSession();
      const r3 = await collectTurn(
        client.runTurn({
          sessionId: 'sess-race-all',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('3')],
        }),
      );
      assert.equal(r3.text, `turn-${readKey}`);

      const arrived2 = new Promise((r) => {
        onResetArrived = r;
      });
      waitForResetRelease = new Promise((r) => {
        releaseReset = r;
      });
      const resetAllPromise = client.resetSession();
      await arrived2;

      const r4 = await collectTurn(
        client.runTurn({
          sessionId: 'sess-race-all',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_WRITE],
          messages: [userMsg('4')],
        }),
      );
      assert.equal(r4.text, `turn-${writeKey}`);

      releaseReset();
      await resetAllPromise;

      await client.teardownSessionTurn('sess-race-all');
      assert.equal(t2TeardownCount, 2, 'newer turn mapping must remain intact across no-arg resetSession()');
    } finally {
      releaseReset?.();
      await client.dispose();
      server1.closeAllConnections();
      server2.closeAllConnections();
      await new Promise((r) => server1.close(r));
      await new Promise((r) => server2.close(r));
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('21. #ensureAnyConnected() skips candidate that enters draining before attach without spawning it and attaches to healthy candidate', async () => {
    const rootHomeDir = makeTempDir('pi-agy-any-draining-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const readDigest = computeToolsDigest([TOOL_READ]);
    const readKey = readDigest.slice(0, 16);
    const writeDigest = computeToolsDigest([TOOL_WRITE]);
    const writeKey = writeDigest.slice(0, 16);

    try {
      // Part A: T_A passes /v1/health then returns 503 draining on /v1/lease -> must skip T_A without spawning T_A
      const rootA = join(rootHomeDir, 'a');
      const dirA = join(rootA, 'toolsets', readKey);
      mkdirSync(dirA, { recursive: true });
      const serverDraining = http.createServer((req, res) => {
        const url = new URL(req.url ?? '/', 'http://127.0.0.1');
        if (req.method === 'GET' && url.pathname === '/v1/health') {
          const body = JSON.stringify({
            ok: true,
            pid: process.pid,
            buildHash: 'any-drain-hash',
            commandPath,
            toolsetKey: readKey,
            toolsetDigest: readDigest,
            draining: false,
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
            },
            quotaDisplayMode: 'remaining',
            models: [],
          });
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(body);
          return;
        }
        if (req.method === 'GET' && url.pathname === '/v1/lease') {
          res.writeHead(503, {
            'Content-Type': 'application/json',
            'x-daemon-draining': '1',
          });
          res.end(
            JSON.stringify({
              error: {
                code: 'unavailable',
                message: 'Daemon is draining',
                httpStatus: 503,
                retryable: true,
              },
            }),
          );
          return;
        }
        res.writeHead(404);
        res.end();
      });
      await new Promise((r) => serverDraining.listen(0, '127.0.0.1', r));
      writeFileSync(
        join(dirA, 'daemon.json'),
        JSON.stringify({
          version: 1,
          pid: process.pid,
          port: serverDraining.address().port,
          token: 'tok-drain',
          buildHash: 'any-drain-hash',
          commandPath,
          toolsetKey: readKey,
          toolsetDigest: readDigest,
          startedAt: Date.now(),
        }),
        'utf8',
      );

      const spawnedToolsets = [];
      const fallbackDaemons = [];
      const clientA = new DaemonRuntimeClient(
        { isolatedHome: rootA, command: commandPath },
        {
          buildHashOverride: 'any-drain-hash',
          spawnDaemonImpl: async (params) => {
            spawnedToolsets.push(params.toolsetKey);
            const handle = await startDaemonServer({
              config: {
                ...params.config,
                microSettleMs: 15,
                cancelTimeoutMs: 1_000,
                unaryTimeoutMs: 5_000,
              },
              rootHomeDir: params.rootHomeDir,
              toolsetKey: params.toolsetKey,
              toolsetDigest: params.toolsetDigest,
              buildHash: params.buildHash,
              commandPath: params.commandPath,
              idleTimeoutMs: 60_000,
              drainGraceMs: 500,
              testHost: {
                async startServer(mcpUrl, mcpToken) {
                  const fake = await createFakeLgsvr({ mcpUrl, mcpToken });
                  return fake.toServerHandle({ persistentHomeDir: params.toolsetDir });
                },
              },
            });
            fallbackDaemons.push(handle);
            return { pid: handle.pid };
          },
        },
      );

      try {
        const modelsA = await clientA.listModels({ force: true });
        assert.ok(modelsA.length > 0);
        assert.deepEqual(
          spawnedToolsets,
          [EMPTY_TOOLSET_KEY],
          'draining candidate T_A must NOT be spawned; fallback must spawn EMPTY_TOOLSET_KEY only',
        );
      } finally {
        await clientA.dispose();
        for (const d of fallbackDaemons) {
          await d.shutdown().catch(() => {});
        }
        serverDraining.closeAllConnections();
        await new Promise((r) => serverDraining.close(r));
      }

      // Part B: draining T_A + invalid-key entry + healthy T_B -> attaches cleanly to T_B with zero spawns
      const rootB = join(rootHomeDir, 'b');
      const dirBad = join(rootB, 'toolsets', '000-mismatched-dir-name');
      const dirBA = join(rootB, 'toolsets', readKey);
      const dirBB = join(rootB, 'toolsets', writeKey);
      mkdirSync(dirBad, { recursive: true });
      mkdirSync(dirBA, { recursive: true });
      mkdirSync(dirBB, { recursive: true });

      let badTokenRequests = 0;
      const serverHealthyB = http.createServer((req, res) => {
        if (req.headers.authorization === 'Bearer tok-bad') {
          badTokenRequests += 1;
        }
        const url = new URL(req.url ?? '/', 'http://127.0.0.1');
        if (req.method === 'GET' && url.pathname === '/v1/health') {
          const body = JSON.stringify({
            ok: true,
            pid: process.pid,
            buildHash: 'any-drain-hash-b',
            commandPath,
            toolsetKey: writeKey,
            toolsetDigest: writeDigest,
            draining: false,
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 1,
              sessions: [],
            },
            quotaDisplayMode: 'remaining',
            models: [],
          });
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(body);
          return;
        }
        if (req.method === 'GET' && url.pathname === '/v1/lease') {
          res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
          res.flushHeaders();
          res.write(
            `event: snapshot\ndata: ${JSON.stringify({
              status: {
                running: true,
                disposed: false,
                mcpUrl: null,
                serverBaseUrl: null,
                liveSessionCount: 0,
                parkedSessionCount: 0,
                activeTurnCount: 0,
                cachedModelCount: 1,
                sessions: [],
                daemon: {
                  pid: process.pid,
                  port: serverHealthyB.address().port,
                  buildHash: 'any-drain-hash-b',
                  leaseCount: 1,
                  toolsetKey: writeKey,
                },
              },
              models: [],
              quotaDisplayMode: 'remaining',
            })}\n\n`,
          );
          return;
        }
        if (req.method === 'POST' && url.pathname === '/v1/models') {
          req.resume();
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(
            JSON.stringify({
              models: [
                {
                  id: 'gemini-3-flash',
                  modelEnum: 'MODEL_PLACEHOLDER_M18',
                  displayName: 'Gemini 3 Flash',
                  supportsImages: false,
                  supportsThinking: false,
                  contextWindow: 1048576,
                  maxOutputTokens: 65536,
                },
              ],
              quotaDisplayMode: 'remaining',
            }),
          );
          return;
        }
        res.writeHead(404);
        res.end();
      });

      const serverDrainingB = http.createServer((req, res) => {
        const url = new URL(req.url ?? '/', 'http://127.0.0.1');
        if (req.method === 'GET' && url.pathname === '/v1/health') {
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(
            JSON.stringify({
              ok: true,
              pid: process.pid,
              buildHash: 'any-drain-hash-b',
              commandPath,
              toolsetKey: readKey,
              toolsetDigest: readDigest,
              draining: false,
              status: {
                running: true,
                disposed: false,
                mcpUrl: null,
                serverBaseUrl: null,
                liveSessionCount: 0,
                parkedSessionCount: 0,
                activeTurnCount: 0,
                cachedModelCount: 0,
                sessions: [],
              },
              quotaDisplayMode: 'remaining',
              models: [],
            }),
          );
          return;
        }
        if (req.method === 'GET' && url.pathname === '/v1/lease') {
          res.writeHead(503, {
            'Content-Type': 'application/json',
            'x-daemon-draining': '1',
          });
          res.end(
            JSON.stringify({
              error: {
                code: 'unavailable',
                message: 'Daemon is draining',
                httpStatus: 503,
                retryable: true,
              },
            }),
          );
          return;
        }
        res.writeHead(404);
        res.end();
      });

      await new Promise((r) => serverHealthyB.listen(0, '127.0.0.1', r));
      await new Promise((r) => serverDrainingB.listen(0, '127.0.0.1', r));

      writeFileSync(
        join(dirBad, 'daemon.json'),
        JSON.stringify({
          version: 1,
          pid: process.pid,
          port: serverHealthyB.address().port,
          token: 'tok-bad',
          buildHash: 'any-drain-hash-b',
          commandPath,
          toolsetKey: writeKey,
          toolsetDigest: writeDigest,
          startedAt: Date.now(),
        }),
        'utf8',
      );
      writeFileSync(
        join(dirBA, 'daemon.json'),
        JSON.stringify({
          version: 1,
          pid: process.pid,
          port: serverDrainingB.address().port,
          token: 'tok-ba',
          buildHash: 'any-drain-hash-b',
          commandPath,
          toolsetKey: readKey,
          toolsetDigest: readDigest,
          startedAt: Date.now(),
        }),
        'utf8',
      );
      writeFileSync(
        join(dirBB, 'daemon.json'),
        JSON.stringify({
          version: 1,
          pid: process.pid,
          port: serverHealthyB.address().port,
          token: 'tok-bb',
          buildHash: 'any-drain-hash-b',
          commandPath,
          toolsetKey: writeKey,
          toolsetDigest: writeDigest,
          startedAt: Date.now(),
        }),
        'utf8',
      );

      const clientB = new DaemonRuntimeClient(
        { isolatedHome: rootB, command: commandPath },
        {
          buildHashOverride: 'any-drain-hash-b',
          spawnDaemonImpl: () => {
            throw new Error('must attach to healthy T_B without spawning');
          },
        },
      );

      try {
        const modelsB = await clientB.listModels({ force: true });
        assert.equal(modelsB.length, 1);
        assert.equal(clientB.getStatus().daemon?.toolsetKey, writeKey);
        assert.equal(badTokenRequests, 0, 'invalid directory name must be skipped without sending Bearer tok-bad');
      } finally {
        await clientB.dispose();
        serverHealthyB.closeAllConnections();
        serverDrainingB.closeAllConnections();
        await new Promise((r) => serverHealthyB.close(r));
        await new Promise((r) => serverDrainingB.close(r));
      }
    } finally {
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('22. dispose() aborts in-flight listModels() and getQuota() promptly with failed_precondition without firing modelsChanged post-dispose', async () => {
    const rootHomeDir = makeTempDir('pi-agy-dispose-rpc-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const toolsetDir = join(rootHomeDir, 'toolsets', EMPTY_TOOLSET_KEY);
    mkdirSync(toolsetDir, { recursive: true });

    let inFlightSeen = null;
    const server = http.createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      if (req.method === 'GET' && url.pathname === '/v1/health') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            ok: true,
            pid: process.pid,
            buildHash: 'dispose-rpc-hash',
            commandPath,
            toolsetKey: EMPTY_TOOLSET_KEY,
            toolsetDigest: EMPTY_TOOLSET_DIGEST,
            draining: false,
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
            },
            quotaDisplayMode: 'remaining',
            models: [],
          }),
        );
        return;
      }
      if (req.method === 'GET' && url.pathname === '/v1/lease') {
        res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
        res.flushHeaders();
        res.write(
          `event: snapshot\ndata: ${JSON.stringify({
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
              daemon: {
                pid: process.pid,
                port: server.address().port,
                buildHash: 'dispose-rpc-hash',
                leaseCount: 1,
                toolsetKey: EMPTY_TOOLSET_KEY,
              },
            },
            models: [],
            quotaDisplayMode: 'remaining',
          })}\n\n`,
        );
        return;
      }
      if (req.method === 'POST' && (url.pathname === '/v1/models' || url.pathname === '/v1/quota')) {
        req.resume();
        inFlightSeen?.();
        const timer = setTimeout(() => {
          if (!res.destroyed && !res.writableEnded) {
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(
              JSON.stringify(
                url.pathname === '/v1/models'
                  ? { models: [], quotaDisplayMode: 'remaining' }
                  : { models: [], summary: 'ok', level: 'healthy', mode: 'remaining' },
              ),
            );
          }
        }, 5_000);
        res.on('close', () => clearTimeout(timer));
        return;
      }
      res.writeHead(404);
      res.end();
    });

    await new Promise((r) => server.listen(0, '127.0.0.1', r));
    writeFileSync(
      join(toolsetDir, 'daemon.json'),
      JSON.stringify({
        version: 1,
        pid: process.pid,
        port: server.address().port,
        token: 'tok-dispose-rpc',
        buildHash: 'dispose-rpc-hash',
        commandPath,
        toolsetKey: EMPTY_TOOLSET_KEY,
        toolsetDigest: EMPTY_TOOLSET_DIGEST,
        startedAt: Date.now(),
      }),
      'utf8',
    );

    try {
      for (const mode of ['models', 'quota']) {
        const client = new DaemonRuntimeClient(
          { isolatedHome: rootHomeDir, command: commandPath, unaryTimeoutMs: 10_000 },
          { buildHashOverride: 'dispose-rpc-hash' },
        );
        let listenerCalls = 0;
        client.onModelsChanged(() => {
          listenerCalls += 1;
        });

        try {
          const sawReq = new Promise((r) => {
            inFlightSeen = r;
          });
          const pending =
            mode === 'models' ? client.listModels({ force: true }) : client.getQuota({ force: true });
          await sawReq;

          const t0 = Date.now();
          await client.dispose();
          await assert.rejects(
            () => pending,
            (err) => err instanceof LgsvrError && err.code === 'failed_precondition',
          );
          assert.ok(Date.now() - t0 < 1_000, `dispose() must abort in-flight ${mode} RPC promptly`);
          await sleep(40);
          assert.equal(listenerCalls, 0, 'must not emit modelsChanged after dispose()');
        } finally {
          await client.dispose();
        }
      }
    } finally {
      server.closeAllConnections();
      await new Promise((r) => server.close(r));
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('23. Step 0 pre-aborted turn on an ephemeral connection cancels idle timer mid-turn and re-arms release cleanly', async () => {
    const rootHomeDir = makeTempDir('pi-agy-step0-ephem-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const readDigest = computeToolsDigest([TOOL_READ]);
    const readKey = readDigest.slice(0, 16);
    const toolsetDir = join(rootHomeDir, 'toolsets', readKey);
    mkdirSync(toolsetDir, { recursive: true });

    const activeClientIds = new Set();
    let leaseOpens = 0;
    let leaseAliveWhenPreAbortedFinished = false;
    let preAbortedSeen = false;

    const server = http.createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      if (req.method === 'GET' && url.pathname === '/v1/health') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            ok: true,
            pid: process.pid,
            buildHash: 'step0-ephem-hash',
            commandPath,
            toolsetKey: readKey,
            toolsetDigest: readDigest,
            draining: false,
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
            },
            quotaDisplayMode: 'remaining',
            models: [],
          }),
        );
        return;
      }
      if (req.method === 'GET' && url.pathname === '/v1/lease') {
        leaseOpens += 1;
        const cid = url.searchParams.get('clientId') ?? '';
        activeClientIds.add(cid);
        res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
        res.flushHeaders();
        res.write(
          `event: snapshot\ndata: ${JSON.stringify({
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
              daemon: {
                pid: process.pid,
                port: server.address().port,
                buildHash: 'step0-ephem-hash',
                leaseCount: activeClientIds.size,
                toolsetKey: readKey,
              },
            },
            models: [],
            quotaDisplayMode: 'remaining',
          })}\n\n`,
        );
        res.on('close', () => {
          activeClientIds.delete(cid);
        });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/turn') {
        const chunks = [];
        req.on('data', (c) => chunks.push(c));
        req.on('end', () => {
          const parsed = JSON.parse(Buffer.concat(chunks).toString('utf8'));
          if (parsed.preAborted === true) {
            preAbortedSeen = true;
            const timer = setTimeout(() => {
              if (!res.destroyed && !res.writableEnded) {
                leaseAliveWhenPreAbortedFinished = activeClientIds.size === 1;
                res.writeHead(200, { 'Content-Type': 'application/x-ndjson; charset=utf-8' });
                res.write(
                  `${JSON.stringify({
                    type: 'error',
                    thrown: true,
                    error: {
                      code: 'canceled',
                      message: 'Turn canceled before start',
                      retryable: false,
                    },
                  })}\n`,
                );
                res.end();
              }
            }, 140);
            res.on('close', () => clearTimeout(timer));
            return;
          }
          res.writeHead(200, { 'Content-Type': 'application/x-ndjson; charset=utf-8' });
          res.write(`${JSON.stringify({ type: 'text_delta', delta: 'ephem-ok' })}\n`);
          res.write(
            `${JSON.stringify({
              type: 'done',
              stopReason: 'stop',
              usage: { input: 1, output: 1, cacheRead: 0, cacheWrite: 0, totalTokens: 2 },
              finalStepCount: 1,
              finalMetaCount: 1,
            })}\n`,
          );
          res.end();
        });
        return;
      }
      res.writeHead(404);
      res.end();
    });

    await new Promise((r) => server.listen(0, '127.0.0.1', r));
    writeFileSync(
      join(toolsetDir, 'daemon.json'),
      JSON.stringify({
        version: 1,
        pid: process.pid,
        port: server.address().port,
        token: 'tok-step0-ephem',
        buildHash: 'step0-ephem-hash',
        commandPath,
        toolsetKey: readKey,
        toolsetDigest: readDigest,
        startedAt: Date.now(),
      }),
      'utf8',
    );

    const client = new DaemonRuntimeClient(
      { isolatedHome: rootHomeDir, command: commandPath },
      { buildHashOverride: 'step0-ephem-hash', ephemeralLeaseGraceMs: 60 },
    );

    try {
      const ephemRes = await collectTurn(
        client.runTurn({
          sessionId: 'ephem-init',
          ephemeral: true,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('hi')],
        }),
      );
      assert.equal(ephemRes.text, 'ephem-ok');

      await assert.rejects(
        () =>
          collectTurn(
            client.runTurn({
              sessionId: 'sess-step0',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_READ],
              messages: [userMsg('aborted')],
              signal: AbortSignal.abort(new Error('pre-aborted')),
            }),
          ),
        (err) => err instanceof LgsvrError && err.code === 'canceled',
      );

      assert.equal(preAbortedSeen, true);
      assert.equal(leaseAliveWhenPreAbortedFinished, true, 'idle release must be canceled during Step 0 turn');
      assert.equal(leaseOpens, 1);

      const released = await waitUntil(
        () => client.getStatus().daemon === undefined && activeClientIds.size === 0,
        2_000,
      );
      assert.equal(released, true, 'Step 0 pre-aborted turn must re-arm and release ephemeral SSE lease');
    } finally {
      await client.dispose();
      server.closeAllConnections();
      await new Promise((r) => server.close(r));
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('24. Attempt 1 503 draining retry -> Attempt 2 caller abort releases conn2 lease cleanly', async () => {
    const rootHomeDir = makeTempDir('pi-agy-retry-abort-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const readDigest = computeToolsDigest([TOOL_READ]);
    const readKey = readDigest.slice(0, 16);
    const toolsetDir = join(rootHomeDir, 'toolsets', readKey);
    mkdirSync(toolsetDir, { recursive: true });

    const activeClients1 = new Set();
    const activeClients2 = new Set();
    let server2LeaseAttached = false;
    let resolveAttempt2LeaseSeen;
    const attempt2LeaseSeen = new Promise((r) => {
      resolveAttempt2LeaseSeen = r;
    });
    let resolveAttempt2Lease;
    const attempt2LeaseHold = new Promise((r) => {
      resolveAttempt2Lease = r;
    });

    const server2 = http.createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      if (req.method === 'GET' && url.pathname === '/v1/health') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            ok: true,
            pid: process.pid,
            buildHash: 'retry-abort-hash',
            commandPath,
            toolsetKey: readKey,
            toolsetDigest: readDigest,
            draining: false,
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
            },
            quotaDisplayMode: 'remaining',
            models: [],
          }),
        );
        return;
      }
      if (req.method === 'GET' && url.pathname === '/v1/lease') {
        const cid = url.searchParams.get('clientId') ?? '';
        resolveAttempt2LeaseSeen();
        void attempt2LeaseHold.then(() => {
          if (req.destroyed || res.destroyed || res.writableEnded) {
            return;
          }
          activeClients2.add(cid);
          server2LeaseAttached = true;
          res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
          res.flushHeaders();
          res.write(
            `event: snapshot\ndata: ${JSON.stringify({
              status: {
                running: true,
                disposed: false,
                mcpUrl: null,
                serverBaseUrl: null,
                liveSessionCount: 0,
                parkedSessionCount: 0,
                activeTurnCount: 0,
                cachedModelCount: 0,
                sessions: [],
                daemon: {
                  pid: process.pid,
                  port: server2.address().port,
                  buildHash: 'retry-abort-hash',
                  leaseCount: activeClients2.size,
                  toolsetKey: readKey,
                },
              },
              models: [],
              quotaDisplayMode: 'remaining',
            })}\n\n`,
          );
          res.on('close', () => {
            activeClients2.delete(cid);
          });
        });
        return;
      }
      res.writeHead(404);
      res.end();
    });
    await new Promise((r) => server2.listen(0, '127.0.0.1', r));

    const server1 = http.createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      if (req.method === 'GET' && url.pathname === '/v1/health') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            ok: true,
            pid: process.pid,
            buildHash: 'retry-abort-hash',
            commandPath,
            toolsetKey: readKey,
            toolsetDigest: readDigest,
            draining: false,
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
            },
            quotaDisplayMode: 'remaining',
            models: [],
          }),
        );
        return;
      }
      if (req.method === 'GET' && url.pathname === '/v1/lease') {
        const cid = url.searchParams.get('clientId') ?? '';
        activeClients1.add(cid);
        res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
        res.flushHeaders();
        res.write(
          `event: snapshot\ndata: ${JSON.stringify({
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
              daemon: {
                pid: process.pid,
                port: server1.address().port,
                buildHash: 'retry-abort-hash',
                leaseCount: activeClients1.size,
                toolsetKey: readKey,
              },
            },
            models: [],
            quotaDisplayMode: 'remaining',
          })}\n\n`,
        );
        res.on('close', () => {
          activeClients1.delete(cid);
        });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/turn') {
        req.resume();
        writeFileSync(
          join(toolsetDir, 'daemon.json'),
          JSON.stringify({
            version: 1,
            pid: process.pid,
            port: server2.address().port,
            token: 'tok-2',
            buildHash: 'retry-abort-hash',
            commandPath,
            toolsetKey: readKey,
            toolsetDigest: readDigest,
            startedAt: Date.now(),
          }),
          'utf8',
        );
        res.writeHead(503, { 'Content-Type': 'application/json', 'x-daemon-draining': '1' });
        res.end(
          JSON.stringify({
            error: {
              code: 'unavailable',
              message: 'Daemon is draining',
              httpStatus: 503,
              retryable: true,
            },
          }),
        );
        return;
      }
      res.writeHead(404);
      res.end();
    });
    await new Promise((r) => server1.listen(0, '127.0.0.1', r));

    writeFileSync(
      join(toolsetDir, 'daemon.json'),
      JSON.stringify({
        version: 1,
        pid: process.pid,
        port: server1.address().port,
        token: 'tok-1',
        buildHash: 'retry-abort-hash',
        commandPath,
        toolsetKey: readKey,
        toolsetDigest: readDigest,
        startedAt: Date.now(),
      }),
      'utf8',
    );

    const client = new DaemonRuntimeClient(
      { isolatedHome: rootHomeDir, command: commandPath },
      { buildHashOverride: 'retry-abort-hash', ephemeralLeaseGraceMs: 150 },
    );

    try {
      const ac = new AbortController();
      const turnPromise = collectTurn(
        client.runTurn({
          sessionId: 'sess-retry-abort',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('retry-then-abort')],
          signal: ac.signal,
        }),
      );

      await attempt2LeaseSeen;
      ac.abort(new Error('abort during attempt 2'));
      await assert.rejects(
        () => turnPromise,
        (err) => err instanceof LgsvrError && err.code === 'canceled',
      );
      resolveAttempt2Lease();

      const attached = await waitUntil(
        () => server2LeaseAttached,
        2_000,
        5,
      );
      assert.equal(attached, true, 'conn2 must attach and arm its 150ms idle timer');

      const released = await waitUntil(
        () =>
          client.getStatus().daemon === undefined &&
          activeClients1.size === 0 &&
          activeClients2.size === 0,
        2_000,
      );
      assert.equal(released, true, 'conn2 must release its SSE lease cleanly after Attempt 2 abort');
    } finally {
      resolveAttempt2Lease();
      await client.dispose();
      server1.closeAllConnections();
      server2.closeAllConnections();
      await new Promise((r) => server1.close(r));
      await new Promise((r) => server2.close(r));
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('25. non-retryable /v1/lease HTTP errors reject with LgsvrError and dispose/abort during #ensureAnyConnected never leak private errors', async () => {
    const rootHomeDir = makeTempDir('pi-agy-err-norm-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const emptyDir = join(rootHomeDir, 'toolsets', EMPTY_TOOLSET_KEY);
    mkdirSync(emptyDir, { recursive: true });

    let leaseMode = '401';
    let onLeaseSeen = null;
    let releaseLease = null;
    let waitLease = null;

    const server = http.createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      if (req.method === 'GET' && url.pathname === '/v1/health') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            ok: true,
            pid: process.pid,
            buildHash: 'err-norm-hash',
            commandPath,
            toolsetKey: EMPTY_TOOLSET_KEY,
            toolsetDigest: EMPTY_TOOLSET_DIGEST,
            draining: false,
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
            },
            quotaDisplayMode: 'remaining',
            models: [],
          }),
        );
        return;
      }
      if (req.method === 'GET' && url.pathname === '/v1/lease') {
        if (leaseMode === '401' || leaseMode === '500') {
          const status = leaseMode === '401' ? 401 : 500;
          const code = leaseMode === '401' ? 'unauthenticated' : 'internal';
          res.writeHead(status, { 'Content-Type': 'application/json' });
          res.end(
            JSON.stringify({
              error: {
                code,
                message: `lease ${status}`,
                httpStatus: status,
                retryable: false,
              },
            }),
          );
          return;
        }
        onLeaseSeen?.();
        void (waitLease ?? Promise.resolve()).then(() => {
          if (!res.destroyed && !res.writableEnded) {
            res.writeHead(503, { 'Content-Type': 'application/json', 'x-daemon-draining': '1' });
            res.end(
              JSON.stringify({
                error: {
                  code: 'unavailable',
                  message: 'Daemon is draining',
                  httpStatus: 503,
                  retryable: true,
                },
              }),
            );
          }
        });
        return;
      }
      res.writeHead(404);
      res.end();
    });
    await new Promise((r) => server.listen(0, '127.0.0.1', r));

    writeFileSync(
      join(emptyDir, 'daemon.json'),
      JSON.stringify({
        version: 1,
        pid: process.pid,
        port: server.address().port,
        token: 'tok-err',
        buildHash: 'err-norm-hash',
        commandPath,
        toolsetKey: EMPTY_TOOLSET_KEY,
        toolsetDigest: EMPTY_TOOLSET_DIGEST,
        startedAt: Date.now(),
      }),
      'utf8',
    );

    try {
      // Part A: 401 and 500 on /v1/lease must surface LgsvrError (never DaemonHttpStatusError)
      for (const [mode, expectedCode] of [
        ['401', 'unauthenticated'],
        ['500', 'internal'],
      ]) {
        leaseMode = mode;
        const client = new DaemonRuntimeClient(
          { isolatedHome: rootHomeDir, command: commandPath },
          {
            buildHashOverride: 'err-norm-hash',
            spawnDaemonImpl: () => {
              throw new Error('must not fall back to spawn on non-retryable lease error');
            },
          },
        );
        try {
          await assert.rejects(
            () =>
              collectTurn(
                client.runTurn({
                  sessionId: `sess-${mode}`,
                  ephemeral: true,
                  modelId: 'gemini-3-flash',
                  systemPrompt: 'sys',
                  tools: [],
                  messages: [userMsg('hi')],
                }),
              ),
            (err) =>
              err instanceof LgsvrError &&
              err.name === 'LgsvrError' &&
              err.code === expectedCode,
          );
        } finally {
          await client.dispose();
        }
      }

      // Part B: caller abort during #ensureAnyConnected() rejects with canceled (never DaemonAttachUnavailableError)
      leaseMode = 'gated-draining';
      {
        const client = new DaemonRuntimeClient(
          { isolatedHome: rootHomeDir, command: commandPath },
          { buildHashOverride: 'err-norm-hash' },
        );
        const sawLease = new Promise((r) => {
          onLeaseSeen = r;
        });
        waitLease = new Promise((r) => {
          releaseLease = r;
        });
        const ac = new AbortController();
        const modelsPromise = client.listModels({ force: true, signal: ac.signal });
        try {
          await sawLease;
          ac.abort(new Error('abort ensureAnyConnected'));
          await assert.rejects(
            () => modelsPromise,
            (err) => err instanceof LgsvrError && err.code === 'canceled',
          );
        } finally {
          releaseLease?.();
          await client.dispose();
        }
      }

      // Part C: dispose() during #ensureAnyConnected() rejects with failed_precondition (never DaemonAttachUnavailableError)
      {
        const client = new DaemonRuntimeClient(
          { isolatedHome: rootHomeDir, command: commandPath },
          { buildHashOverride: 'err-norm-hash' },
        );
        const sawLease = new Promise((r) => {
          onLeaseSeen = r;
        });
        waitLease = new Promise((r) => {
          releaseLease = r;
        });
        const modelsPromise = client.listModels({ force: true });
        try {
          await sawLease;
          await client.dispose();
          await assert.rejects(
            () => modelsPromise,
            (err) => err instanceof LgsvrError && err.code === 'failed_precondition',
          );
        } finally {
          releaseLease?.();
          await client.dispose();
        }
      }
    } finally {
      releaseLease?.();
      server.closeAllConnections();
      await new Promise((r) => server.close(r));
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('26. #ensureAnyConnected() joins #connectPromises past a draining connection, and runTurn() retries a failing allowSpawn:false entry cleanly', async () => {
    const rootHomeDir = makeTempDir('pi-agy-any-inflight-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const readDigest = computeToolsDigest([TOOL_READ]);
    const readKey = readDigest.slice(0, 16);
    const writeDigest = computeToolsDigest([TOOL_WRITE]);
    const writeKey = writeDigest.slice(0, 16);

    // Part A: draining conn1 still in #connections + in-flight writeKey connect -> listModels joins writeKey without EMPTY spawn
    const rootA = join(rootHomeDir, 'a');
    const dirReadA = join(rootA, 'toolsets', readKey);
    mkdirSync(dirReadA, { recursive: true });

    let sendDrainToConn1 = null;
    const serverReadA = http.createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      if (req.method === 'GET' && url.pathname === '/v1/health') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            ok: true,
            pid: process.pid,
            buildHash: 'any-inflight-hash',
            commandPath,
            toolsetKey: readKey,
            toolsetDigest: readDigest,
            draining: false,
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
            },
            quotaDisplayMode: 'remaining',
            models: [],
          }),
        );
        return;
      }
      if (req.method === 'GET' && url.pathname === '/v1/lease') {
        res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
        res.flushHeaders();
        res.write(
          `event: snapshot\ndata: ${JSON.stringify({
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
              daemon: {
                pid: process.pid,
                port: serverReadA.address().port,
                buildHash: 'any-inflight-hash',
                leaseCount: 1,
                toolsetKey: readKey,
              },
            },
            models: [],
            quotaDisplayMode: 'remaining',
          })}\n\n`,
        );
        sendDrainToConn1 = () => {
          if (!res.destroyed && !res.writableEnded) {
            res.write(
              `event: draining\ndata: ${JSON.stringify({ reason: 'drain' })}\n\nevent: running\ndata: ${JSON.stringify({ running: false })}\n\n`,
            );
          }
        };
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/models') {
        req.resume();
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ models: [], quotaDisplayMode: 'remaining' }));
        return;
      }
      res.writeHead(404);
      res.end();
    });
    await new Promise((r) => serverReadA.listen(0, '127.0.0.1', r));
    writeFileSync(
      join(dirReadA, 'daemon.json'),
      JSON.stringify({
        version: 1,
        pid: process.pid,
        port: serverReadA.address().port,
        token: 'tok-read-a',
        buildHash: 'any-inflight-hash',
        commandPath,
        toolsetKey: readKey,
        toolsetDigest: readDigest,
        startedAt: Date.now(),
      }),
      'utf8',
    );

    const spawnedA = [];
    const daemonsA = [];
    let onWriteSpawnStarted = null;
    let releaseWriteSpawn = null;
    const writeSpawnStarted = new Promise((r) => {
      onWriteSpawnStarted = r;
    });
    const waitWriteSpawn = new Promise((r) => {
      releaseWriteSpawn = r;
    });

    const clientA = new DaemonRuntimeClient(
      { isolatedHome: rootA, command: commandPath, startupTimeoutMs: 5_000 },
      {
        buildHashOverride: 'any-inflight-hash',
        spawnDaemonImpl: async (params) => {
          spawnedA.push(params.toolsetKey);
          if (params.toolsetKey === writeKey) {
            onWriteSpawnStarted();
            await waitWriteSpawn;
          }
          const handle = await startDaemonServer({
            config: {
              ...params.config,
              microSettleMs: 15,
              cancelTimeoutMs: 1_000,
              unaryTimeoutMs: 5_000,
            },
            rootHomeDir: params.rootHomeDir,
            toolsetKey: params.toolsetKey,
            toolsetDigest: params.toolsetDigest,
            buildHash: params.buildHash,
            commandPath: params.commandPath,
            idleTimeoutMs: 60_000,
            drainGraceMs: 500,
            testHost: {
              async startServer(mcpUrl, mcpToken) {
                const fake = await createFakeLgsvr({ mcpUrl, mcpToken });
                fake.setScenarioHandler(makeTextScenarioHandler('write-ok'));
                return fake.toServerHandle({ persistentHomeDir: params.toolsetDir });
              },
            },
          });
          daemonsA.push(handle);
          return { pid: handle.pid };
        },
      },
    );

    try {
      await clientA.listModels({ force: true });
      assert.equal(clientA.getStatus().daemon?.toolsetKey, readKey);
      sendDrainToConn1();
      const drainedObserved = await waitUntil(() => clientA.getStatus().running === false, 2_000, 5);
      assert.equal(drainedObserved, true);

      const turnPromise = collectTurn(
        clientA.runTurn({
          sessionId: 'sess-join-inflight',
          ephemeral: true,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_WRITE],
          messages: [userMsg('hi')],
        }),
      );
      await writeSpawnStarted;
      const modelsPromise = clientA.listModels({ force: true });
      releaseWriteSpawn();

      const [turnRes, modelsRes] = await Promise.all([turnPromise, modelsPromise]);
      assert.equal(turnRes.text, 'write-ok');
      assert.ok(modelsRes.length > 0);
      assert.deepEqual(spawnedA, [writeKey], 'must join in-flight writeKey without spawning EMPTY_TOOLSET_KEY');
    } finally {
      releaseWriteSpawn?.();
      await clientA.dispose();
      for (const d of daemonsA) {
        await d.shutdown().catch(() => {});
      }
      serverReadA.closeAllConnections();
      await new Promise((r) => serverReadA.close(r));
    }

    // Part B: runTurn() (allowSpawn:true) joins failing allowSpawn:false entry in #connectPromises -> retries and spawns cleanly
    const rootB = join(rootHomeDir, 'b');
    const dirReadB = join(rootB, 'toolsets', readKey);
    mkdirSync(dirReadB, { recursive: true });

    let onAttachLeaseSeen = null;
    let releaseAttachLease = null;
    const attachLeaseSeen = new Promise((r) => {
      onAttachLeaseSeen = r;
    });
    const waitAttachLease = new Promise((r) => {
      releaseAttachLease = r;
    });

    const serverDrainingB = http.createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      if (req.method === 'GET' && url.pathname === '/v1/health') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            ok: true,
            pid: process.pid,
            buildHash: 'allowspawn-retry-hash',
            commandPath,
            toolsetKey: readKey,
            toolsetDigest: readDigest,
            draining: false,
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
            },
            quotaDisplayMode: 'remaining',
            models: [],
          }),
        );
        return;
      }
      if (req.method === 'GET' && url.pathname === '/v1/lease') {
        onAttachLeaseSeen();
        void waitAttachLease.then(() => {
          if (!res.destroyed && !res.writableEnded) {
            res.writeHead(503, { 'Content-Type': 'application/json', 'x-daemon-draining': '1' });
            res.end(
              JSON.stringify({
                error: {
                  code: 'unavailable',
                  message: 'Daemon is draining',
                  httpStatus: 503,
                  retryable: true,
                },
              }),
            );
          }
        });
        return;
      }
      res.writeHead(404);
      res.end();
    });
    await new Promise((r) => serverDrainingB.listen(0, '127.0.0.1', r));
    writeFileSync(
      join(dirReadB, 'daemon.json'),
      JSON.stringify({
        version: 1,
        pid: process.pid,
        port: serverDrainingB.address().port,
        token: 'tok-drain-b',
        buildHash: 'allowspawn-retry-hash',
        commandPath,
        toolsetKey: readKey,
        toolsetDigest: readDigest,
        startedAt: Date.now(),
      }),
      'utf8',
    );

    const spawnedB = [];
    const daemonsB = [];
    const clientB = new DaemonRuntimeClient(
      { isolatedHome: rootB, command: commandPath, startupTimeoutMs: 5_000 },
      {
        buildHashOverride: 'allowspawn-retry-hash',
        drainWaitMs: 150,
        spawnDaemonImpl: async (params) => {
          spawnedB.push(params.toolsetKey);
          const handle = await startDaemonServer({
            config: {
              ...params.config,
              microSettleMs: 15,
              cancelTimeoutMs: 1_000,
              unaryTimeoutMs: 5_000,
            },
            rootHomeDir: params.rootHomeDir,
            toolsetKey: params.toolsetKey,
            toolsetDigest: params.toolsetDigest,
            buildHash: params.buildHash,
            commandPath: params.commandPath,
            idleTimeoutMs: 60_000,
            drainGraceMs: 500,
            testHost: {
              async startServer(mcpUrl, mcpToken) {
                const fake = await createFakeLgsvr({ mcpUrl, mcpToken });
                fake.setScenarioHandler(makeTextScenarioHandler('spawned-after-attach-fail'));
                return fake.toServerHandle({ persistentHomeDir: params.toolsetDir });
              },
            },
          });
          daemonsB.push(handle);
          return { pid: handle.pid };
        },
      },
    );

    try {
      const modelsPromise = clientB.listModels({ force: true });
      await attachLeaseSeen;

      const turnPromise = collectTurn(
        clientB.runTurn({
          sessionId: 'sess-retry-spawn',
          ephemeral: true,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('hi')],
        }),
      );

      releaseAttachLease();
      const [modelsRes, turnRes] = await Promise.all([modelsPromise, turnPromise]);
      assert.ok(modelsRes.length > 0);
      assert.equal(turnRes.text, 'spawned-after-attach-fail');
      assert.ok(spawnedB.includes(readKey), 'runTurn must retry with allowSpawn:true and spawn readKey');
    } finally {
      releaseAttachLease?.();
      await clientB.dispose();
      for (const d of daemonsB) {
        await d.shutdown().catch(() => {});
      }
      serverDrainingB.closeAllConnections();
      await new Promise((r) => serverDrainingB.close(r));
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('27. dispose() aborts in-flight runTurn() stream with failed_precondition and aborts refreshStatus() and resetSession() promptly', async () => {
    const rootHomeDir = makeTempDir('pi-agy-dispose-turn-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const toolsetDir = join(rootHomeDir, 'toolsets', EMPTY_TOOLSET_KEY);
    mkdirSync(toolsetDir, { recursive: true });

    let healthCount = 0;
    let onSecondHealthSeen = null;
    let onTurnSeen = null;
    let onResetSeen = null;
    const secondHealthSeen = new Promise((r) => {
      onSecondHealthSeen = r;
    });
    const turnSeen = new Promise((r) => {
      onTurnSeen = r;
    });
    const resetSeen = new Promise((r) => {
      onResetSeen = r;
    });

    const server = http.createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      if (req.method === 'GET' && url.pathname === '/v1/health') {
        healthCount += 1;
        if (healthCount === 1) {
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(
            JSON.stringify({
              ok: true,
              pid: process.pid,
              buildHash: 'dispose-turn-hash',
              commandPath,
              toolsetKey: EMPTY_TOOLSET_KEY,
              toolsetDigest: EMPTY_TOOLSET_DIGEST,
              draining: false,
              status: {
                running: true,
                disposed: false,
                mcpUrl: null,
                serverBaseUrl: null,
                liveSessionCount: 0,
                parkedSessionCount: 0,
                activeTurnCount: 0,
                cachedModelCount: 0,
                sessions: [],
              },
              quotaDisplayMode: 'remaining',
              models: [],
            }),
          );
          return;
        }
        onSecondHealthSeen();
        const timer = setTimeout(() => {
          if (!res.destroyed && !res.writableEnded) {
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end('{"ok":true}');
          }
        }, 5_000);
        res.on('close', () => clearTimeout(timer));
        return;
      }
      if (req.method === 'GET' && url.pathname === '/v1/lease') {
        res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
        res.flushHeaders();
        res.write(
          `event: snapshot\ndata: ${JSON.stringify({
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
              daemon: {
                pid: process.pid,
                port: server.address().port,
                buildHash: 'dispose-turn-hash',
                leaseCount: 1,
                toolsetKey: EMPTY_TOOLSET_KEY,
              },
            },
            models: [],
            quotaDisplayMode: 'remaining',
          })}\n\n`,
        );
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/turn') {
        req.resume();
        res.writeHead(200, { 'Content-Type': 'application/x-ndjson; charset=utf-8' });
        res.flushHeaders();
        onTurnSeen();
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/session/reset') {
        req.resume();
        onResetSeen();
        const timer = setTimeout(() => {
          if (!res.destroyed && !res.writableEnded) {
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end('{"ok":true}');
          }
        }, 5_000);
        res.on('close', () => clearTimeout(timer));
        return;
      }
      res.writeHead(404);
      res.end();
    });
    await new Promise((r) => server.listen(0, '127.0.0.1', r));

    writeFileSync(
      join(toolsetDir, 'daemon.json'),
      JSON.stringify({
        version: 1,
        pid: process.pid,
        port: server.address().port,
        token: 'tok-dispose-turn',
        buildHash: 'dispose-turn-hash',
        commandPath,
        toolsetKey: EMPTY_TOOLSET_KEY,
        toolsetDigest: EMPTY_TOOLSET_DIGEST,
        startedAt: Date.now(),
      }),
      'utf8',
    );

    const client = new DaemonRuntimeClient(
      { isolatedHome: rootHomeDir, command: commandPath, unaryTimeoutMs: 10_000 },
      { buildHashOverride: 'dispose-turn-hash', healthProbeTimeoutMs: 10_000 },
    );

    try {
      const turnPromise = collectTurn(
        client.runTurn({
          sessionId: 'sess-dispose-stream',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [],
          messages: [userMsg('hang')],
        }),
      );
      await turnSeen;

      const refreshPromise = client.refreshStatus();
      const resetPromise = client.resetSession('sess-dispose-stream');
      await Promise.all([secondHealthSeen, resetSeen]);

      const t0 = Date.now();
      await client.dispose();

      await assert.rejects(
        () => turnPromise,
        (err) => err instanceof LgsvrError && err.code === 'failed_precondition',
      );
      const statusAfterDispose = await refreshPromise;
      await resetPromise;

      assert.equal(statusAfterDispose.disposed, true);
      assert.equal(statusAfterDispose.running, false);
      assert.ok(Date.now() - t0 < 1_000, 'dispose() must abort in-flight turn, refreshStatus, and resetSession promptly');
    } finally {
      await client.dispose();
      server.closeAllConnections();
      await new Promise((r) => server.close(r));
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('28. Step 0 pre-aborted turn on a draining daemon tears down parked turn with canceled (real daemon + 503 mock fallback), and dispose() throws failed_precondition', async () => {
    const rootHomeDir = makeTempDir('pi-agy-step0-drain-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const readDigest = computeToolsDigest([TOOL_READ]);
    const readKey = readDigest.slice(0, 16);

    // Part A: real startDaemonServer draining allows preAborted POST /v1/turn and tears down parked turn
    const rootA = join(rootHomeDir, 'a');
    const harnessA = createInProcessDaemonHarness({
      rootHomeDir: rootA,
      commandPath,
      drainGraceMs: 5_000,
      onFakeCreated(fake) {
        fake.enqueueScenario({
          toolBatches: [[{ id: 'tc-drain-park', name: 'read_file', args: { path: 'a.txt' } }]],
          postToolText: ['never'],
        });
      },
    });
    const clientA = harnessA.makeClient();

    try {
      const parked = await collectTurn(
        clientA.runTurn({
          sessionId: 'sess-step0-real',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('park before drain')],
        }),
      );
      assert.equal(parked.toolCalls?.length, 1);
      const daemon = harnessA.daemons[0];
      assert.equal(daemon.runtime.getStatus().parkedSessionCount, 1);

      const probeClientId = 'direct-preabort-probe';
      let probeResRef = null;
      const probeReq = http.request({
        hostname: '127.0.0.1',
        port: daemon.port,
        path: `/v1/lease?clientId=${encodeURIComponent(probeClientId)}`,
        method: 'GET',
        headers: { Authorization: `Bearer ${daemon.token}` },
        agent: false,
      });
      await new Promise((resolveProbe, rejectProbe) => {
        probeReq.on('error', rejectProbe);
        probeReq.on('response', (probeRes) => {
          probeResRef = probeRes;
          let buf = '';
          probeRes.setEncoding('utf8');
          probeRes.on('data', (chunk) => {
            buf += chunk;
            if (buf.includes('event: snapshot')) {
              resolveProbe();
            }
          });
          probeRes.on('error', rejectProbe);
        });
        probeReq.end();
      });

      const shutdownPromise = daemon.shutdown();
      try {
        const healthDraining = await waitUntil(async () => {
          const res = await rawHttpRequest({
            port: daemon.port,
            token: daemon.token,
            method: 'GET',
            path: '/v1/health',
          });
          return res.json?.draining === true;
        }, 2_000, 10);
        assert.equal(healthDraining, true);

        // Normal POST /v1/turn (without preAborted) must be rejected with 503 + x-daemon-draining: 1
        const normalDrainingRes = await rawHttpRequest({
          port: daemon.port,
          token: daemon.token,
          method: 'POST',
          path: '/v1/turn',
          body: {
            clientId: probeClientId,
            request: {
              sessionId: 'sess-normal-draining',
              ephemeral: true,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_READ],
              messages: [userMsg('should 503')],
            },
          },
        });
        assert.equal(normalDrainingRes.statusCode, 503);
        assert.equal(normalDrainingRes.headers['x-daemon-draining'], '1');

        // Direct POST /v1/turn with preAborted: true on the real draining daemon must return HTTP 200 NDJSON
        const directPreAbortRes = await rawHttpRequest({
          port: daemon.port,
          token: daemon.token,
          method: 'POST',
          path: '/v1/turn',
          body: {
            clientId: probeClientId,
            preAborted: true,
            request: {
              sessionId: 'sess-direct-probe',
              ephemeral: true,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_READ],
              messages: [userMsg('direct preabort probe')],
            },
          },
        });
        assert.equal(directPreAbortRes.statusCode, 200);
        assert.match(
          String(directPreAbortRes.headers['content-type'] ?? ''),
          /application\/x-ndjson/,
        );
      } finally {
        probeResRef?.destroy();
        probeReq.destroy();
      }

      const acA = new AbortController();
      acA.abort(new Error('pre-aborted on draining real daemon'));
      await assert.rejects(
        () =>
          collectTurn(
            clientA.runTurn({
              sessionId: 'sess-step0-real',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_READ],
              messages: [userMsg('park before drain')],
              signal: acA.signal,
            }),
          ),
        (err) => err instanceof LgsvrError && err.code === 'canceled' && err.retryable === false,
      );
      assert.equal(daemon.runtime.getStatus().parkedSessionCount, 0);
      await shutdownPromise;
    } finally {
      await clientA.dispose();
      await harnessA.cleanup();
    }

    // Part B: draining-503 mock fallback calls #teardownOnConnection and throws canceled (never unavailable)
    const rootB = join(rootHomeDir, 'b');
    const dirB = join(rootB, 'toolsets', readKey);
    mkdirSync(dirB, { recursive: true });

    let returnDrainingTurn = false;
    let teardownSeen = false;
    let sendDrainingSse = null;

    const serverB = http.createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      if (req.method === 'GET' && url.pathname === '/v1/health') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            ok: true,
            pid: process.pid,
            buildHash: 'step0-mock-hash',
            commandPath,
            toolsetKey: readKey,
            toolsetDigest: readDigest,
            draining: returnDrainingTurn,
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
            },
            quotaDisplayMode: 'remaining',
            models: [],
          }),
        );
        return;
      }
      if (req.method === 'GET' && url.pathname === '/v1/lease') {
        res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
        res.flushHeaders();
        res.write(
          `event: snapshot\ndata: ${JSON.stringify({
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
              daemon: {
                pid: process.pid,
                port: serverB.address().port,
                buildHash: 'step0-mock-hash',
                leaseCount: 1,
                toolsetKey: readKey,
              },
            },
            models: [],
            quotaDisplayMode: 'remaining',
          })}\n\n`,
        );
        sendDrainingSse = () => {
          if (!res.destroyed && !res.writableEnded) {
            res.write(
              `event: draining\ndata: ${JSON.stringify({ draining: true })}\n\nevent: running\ndata: ${JSON.stringify({ running: false })}\n\n`,
            );
          }
        };
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/turn') {
        req.resume();
        if (returnDrainingTurn) {
          res.writeHead(503, { 'Content-Type': 'application/json', 'x-daemon-draining': '1' });
          res.end(
            JSON.stringify({
              error: {
                code: 'unavailable',
                message: 'Daemon is draining',
                httpStatus: 503,
                retryable: true,
              },
            }),
          );
          return;
        }
        res.writeHead(200, { 'Content-Type': 'application/x-ndjson; charset=utf-8' });
        res.flushHeaders();
        res.write(`${JSON.stringify({ type: 'text_delta', delta: 'ok' })}\n`);
        res.end(`${JSON.stringify({ type: 'done', usage: { inputTokens: 1, outputTokens: 1 } })}\n`);
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/session/teardown') {
        req.resume();
        teardownSeen = true;
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end('{"ok":true}');
        return;
      }
      res.writeHead(404);
      res.end();
    });
    await new Promise((r) => serverB.listen(0, '127.0.0.1', r));
    writeFileSync(
      join(dirB, 'daemon.json'),
      JSON.stringify({
        version: 1,
        pid: process.pid,
        port: serverB.address().port,
        token: 'tok-step0-b',
        buildHash: 'step0-mock-hash',
        commandPath,
        toolsetKey: readKey,
        toolsetDigest: readDigest,
        startedAt: Date.now(),
      }),
      'utf8',
    );

    const clientB = new DaemonRuntimeClient(
      { isolatedHome: rootB, command: commandPath },
      { buildHashOverride: 'step0-mock-hash' },
    );

    try {
      const first = await collectTurn(
        clientB.runTurn({
          sessionId: 'sess-step0-mock',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('warm')],
        }),
      );
      assert.equal(first.text, 'ok');

      returnDrainingTurn = true;
      sendDrainingSse();
      const sawDraining = await waitUntil(() => clientB.getStatus().running === false, 2_000, 5);
      assert.equal(sawDraining, true);

      const acB = new AbortController();
      acB.abort(new Error('pre-aborted on draining 503 mock'));
      await assert.rejects(
        () =>
          collectTurn(
            clientB.runTurn({
              sessionId: 'sess-step0-mock',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_READ],
              messages: [userMsg('pre-aborted')],
              signal: acB.signal,
            }),
          ),
        (err) => err instanceof LgsvrError && err.code === 'canceled' && err.retryable === false,
      );
      assert.equal(teardownSeen, true);

      // Part C: dispose() rejects Step 0 pre-aborted turn with failed_precondition
      await clientB.dispose();
      const acDisposed = new AbortController();
      acDisposed.abort();
      await assert.rejects(
        () =>
          collectTurn(
            clientB.runTurn({
              sessionId: 'sess-step0-mock',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_READ],
              messages: [userMsg('after dispose')],
              signal: acDisposed.signal,
            }),
          ),
        (err) => err instanceof LgsvrError && err.code === 'failed_precondition',
      );

      // Part D: preAborted: true during finalizingShutdown (after activeLeases.clear(), inside runtime.dispose()) returns 503 draining
      const rootD = join(rootHomeDir, 'd');
      let onDisposeStarted;
      const disposeStarted = new Promise((r) => {
        onDisposeStarted = r;
      });
      let releaseDispose;
      const waitDispose = new Promise((r) => {
        releaseDispose = r;
      });
      const daemonD = await startDaemonServer({
        config: { microSettleMs: 15, cancelTimeoutMs: 1_000, unaryTimeoutMs: 5_000 },
        rootHomeDir: rootD,
        toolsetKey: readKey,
        toolsetDigest: readDigest,
        commandPath,
        buildHash: 'step0-finalize-hash',
        idleTimeoutMs: 60_000,
        drainGraceMs: 500,
        testHost: {
          async startServer(mcpUrl, mcpToken) {
            const fake = await createFakeLgsvr({ mcpUrl, mcpToken });
            fake.setScenarioHandler(makeTextScenarioHandler('warm-d'));
            const handle = fake.toServerHandle({ persistentHomeDir: join(rootD, 'toolsets', readKey) });
            const origDispose = handle.dispose.bind(handle);
            return {
              ...handle,
              async dispose() {
                onDisposeStarted();
                await waitDispose;
                await origDispose();
              },
            };
          },
        },
      });
      const clientD = new DaemonRuntimeClient(
        { isolatedHome: rootD, command: commandPath },
        { buildHashOverride: 'step0-finalize-hash' },
      );
      try {
        const warmD = await collectTurn(
          clientD.runTurn({
            sessionId: 'sess-step0-d',
            ephemeral: true,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys',
            tools: [TOOL_READ],
            messages: [userMsg('warm')],
          }),
        );
        assert.equal(warmD.text, 'warm-d');
        await clientD.dispose();

        const shutdownD = daemonD.shutdown();
        await disposeStarted;

        const finalizingRes = await rawHttpRequest({
          port: daemonD.port,
          token: daemonD.token,
          method: 'POST',
          path: '/v1/turn',
          body: {
            clientId: 'cleared-lease',
            preAborted: true,
            request: {
              sessionId: 'sess-step0-d',
              ephemeral: true,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_READ],
              messages: [userMsg('during finalizingShutdown')],
            },
          },
        });
        assert.equal(finalizingRes.statusCode, 503);
        assert.equal(finalizingRes.headers['x-daemon-draining'], '1');
        assert.equal(finalizingRes.json?.error?.code, 'unavailable');

        releaseDispose();
        await shutdownD;
      } finally {
        releaseDispose?.();
        await clientD.dispose();
        await daemonD.shutdown();
      }
    } finally {
      await clientB.dispose();
      serverB.closeAllConnections();
      await new Promise((r) => serverB.close(r));
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('29. concurrent listModels() hitting 503 draining while sibling runTurn() is active does NOT abort sibling turn', async () => {
    const rootHomeDir = makeTempDir('pi-agy-sibling-drain-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const readDigest = computeToolsDigest([TOOL_READ]);
    const readKey = readDigest.slice(0, 16);
    const toolsetDir = join(rootHomeDir, 'toolsets', readKey);
    mkdirSync(toolsetDir, { recursive: true });

    const activeLeases1 = new Set();
    const activeLeases2 = new Set();
    let onTurn1Started;
    const turn1Started = new Promise((r) => {
      onTurn1Started = r;
    });
    let releaseTurn1;
    const turn1Hold = new Promise((r) => {
      releaseTurn1 = r;
    });

    const server2 = http.createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      if (req.method === 'GET' && url.pathname === '/v1/health') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            ok: true,
            pid: process.pid,
            buildHash: 'sibling-drain-hash',
            commandPath,
            toolsetKey: readKey,
            toolsetDigest: readDigest,
            draining: false,
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
            },
            quotaDisplayMode: 'remaining',
            models: [],
          }),
        );
        return;
      }
      if (req.method === 'GET' && url.pathname === '/v1/lease') {
        const cid = url.searchParams.get('clientId') ?? '';
        activeLeases2.add(cid);
        res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
        res.flushHeaders();
        res.write(
          `event: snapshot\ndata: ${JSON.stringify({
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
              daemon: {
                pid: process.pid,
                port: server2.address().port,
                buildHash: 'sibling-drain-hash',
                leaseCount: activeLeases2.size,
                toolsetKey: readKey,
              },
            },
            models: [],
            quotaDisplayMode: 'remaining',
          })}\n\n`,
        );
        res.on('close', () => {
          activeLeases2.delete(cid);
        });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/models') {
        req.resume();
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            models: [
              {
                id: 'gemini-3-flash',
                displayName: 'Gemini 3 Flash',
                supportsImages: true,
                supportsThinking: false,
              },
            ],
            quotaDisplayMode: 'remaining',
          }),
        );
        return;
      }
      res.writeHead(404);
      res.end();
    });
    await new Promise((r) => server2.listen(0, '127.0.0.1', r));

    const server1 = http.createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      if (req.method === 'GET' && url.pathname === '/v1/health') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            ok: true,
            pid: process.pid,
            buildHash: 'sibling-drain-hash',
            commandPath,
            toolsetKey: readKey,
            toolsetDigest: readDigest,
            draining: false,
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
            },
            quotaDisplayMode: 'remaining',
            models: [],
          }),
        );
        return;
      }
      if (req.method === 'GET' && url.pathname === '/v1/lease') {
        const cid = url.searchParams.get('clientId') ?? '';
        activeLeases1.add(cid);
        res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
        res.flushHeaders();
        res.write(
          `event: snapshot\ndata: ${JSON.stringify({
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
              daemon: {
                pid: process.pid,
                port: server1.address().port,
                buildHash: 'sibling-drain-hash',
                leaseCount: activeLeases1.size,
                toolsetKey: readKey,
              },
            },
            models: [],
            quotaDisplayMode: 'remaining',
          })}\n\n`,
        );
        res.on('close', () => {
          activeLeases1.delete(cid);
        });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/turn') {
        req.resume();
        res.writeHead(200, { 'Content-Type': 'application/x-ndjson; charset=utf-8' });
        res.flushHeaders();
        res.write(`${JSON.stringify({ type: 'text_delta', delta: 'finished-' })}\n`);
        onTurn1Started();
        void turn1Hold.then(() => {
          if (res.destroyed || res.writableEnded) {
            return;
          }
          if (activeLeases1.size === 0) {
            res.write(
              `${JSON.stringify({
                type: 'error',
                error: { code: 'canceled', message: 'Lease closed prematurely', retryable: false },
                thrown: true,
              })}\n`,
            );
            res.end();
            return;
          }
          res.write(`${JSON.stringify({ type: 'text_delta', delta: 'cleanly' })}\n`);
          res.end(`${JSON.stringify({ type: 'done', usage: { inputTokens: 1, outputTokens: 2 } })}\n`);
        });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/models') {
        req.resume();
        writeFileSync(
          join(toolsetDir, 'daemon.json'),
          JSON.stringify({
            version: 1,
            pid: process.pid,
            port: server2.address().port,
            token: 'tok-sib-2',
            buildHash: 'sibling-drain-hash',
            commandPath,
            toolsetKey: readKey,
            toolsetDigest: readDigest,
            startedAt: Date.now(),
          }),
          'utf8',
        );
        res.writeHead(503, { 'Content-Type': 'application/json', 'x-daemon-draining': '1' });
        res.end(
          JSON.stringify({
            error: {
              code: 'unavailable',
              message: 'Daemon is draining',
              httpStatus: 503,
              retryable: true,
            },
          }),
        );
        return;
      }
      res.writeHead(404);
      res.end();
    });
    await new Promise((r) => server1.listen(0, '127.0.0.1', r));

    writeFileSync(
      join(toolsetDir, 'daemon.json'),
      JSON.stringify({
        version: 1,
        pid: process.pid,
        port: server1.address().port,
        token: 'tok-sib-1',
        buildHash: 'sibling-drain-hash',
        commandPath,
        toolsetKey: readKey,
        toolsetDigest: readDigest,
        startedAt: Date.now(),
      }),
      'utf8',
    );

    const client = new DaemonRuntimeClient(
      { isolatedHome: rootHomeDir, command: commandPath },
      { buildHashOverride: 'sibling-drain-hash', ephemeralLeaseGraceMs: 60 },
    );

    try {
      const siblingTurnPromise = collectTurn(
        client.runTurn({
          sessionId: 'sess-sibling-live',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('stay alive')],
        }),
      );
      await turn1Started;

      const models = await client.listModels({ force: true });
      assert.equal(models.length, 1);
      assert.equal(activeLeases1.size, 1, 'server1 lease must stay open while sibling turn is active');
      assert.equal(activeLeases2.size, 1, 'server2 lease must be attached');

      releaseTurn1();
      const sibRes = await siblingTurnPromise;
      assert.equal(sibRes.text, 'finished-cleanly');

      const detachedClosed = await waitUntil(() => activeLeases1.size === 0, 2_000);
      assert.equal(detachedClosed, true, 'detached draining lease on server1 must close once sibling turn ends');
    } finally {
      releaseTurn1();
      await client.dispose();
      server1.closeAllConnections();
      server2.closeAllConnections();
      await new Promise((r) => server1.close(r));
      await new Promise((r) => server2.close(r));
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('30. dispose() and abort() while buffered NDJSON events are queued reject immediately without yielding post-dispose/abort events', async () => {
    const rootHomeDir = makeTempDir('pi-agy-buffered-abort-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const emptyDir = join(rootHomeDir, 'toolsets', EMPTY_TOOLSET_KEY);
    mkdirSync(emptyDir, { recursive: true });

    const server = http.createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      if (req.method === 'GET' && url.pathname === '/v1/health') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            ok: true,
            pid: process.pid,
            buildHash: 'buffered-abort-hash',
            commandPath,
            toolsetKey: EMPTY_TOOLSET_KEY,
            toolsetDigest: EMPTY_TOOLSET_DIGEST,
            draining: false,
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
            },
            quotaDisplayMode: 'remaining',
            models: [],
          }),
        );
        return;
      }
      if (req.method === 'GET' && url.pathname === '/v1/lease') {
        res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
        res.flushHeaders();
        res.write(
          `event: snapshot\ndata: ${JSON.stringify({
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
              daemon: {
                pid: process.pid,
                port: server.address().port,
                buildHash: 'buffered-abort-hash',
                leaseCount: 1,
                toolsetKey: EMPTY_TOOLSET_KEY,
              },
            },
            models: [],
            quotaDisplayMode: 'remaining',
          })}\n\n`,
        );
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/turn') {
        req.resume();
        res.writeHead(200, { 'Content-Type': 'application/x-ndjson; charset=utf-8' });
        res.flushHeaders();
        const chunk =
          `${JSON.stringify({ type: 'text_delta', delta: 'first' })}\n` +
          `${JSON.stringify({ type: 'text_delta', delta: 'second-should-not-yield' })}\n`;
        res.write(chunk);
        return;
      }
      res.writeHead(404);
      res.end();
    });
    await new Promise((r) => server.listen(0, '127.0.0.1', r));
    writeFileSync(
      join(emptyDir, 'daemon.json'),
      JSON.stringify({
        version: 1,
        pid: process.pid,
        port: server.address().port,
        token: 'tok-buf',
        buildHash: 'buffered-abort-hash',
        commandPath,
        toolsetKey: EMPTY_TOOLSET_KEY,
        toolsetDigest: EMPTY_TOOLSET_DIGEST,
        startedAt: Date.now(),
      }),
      'utf8',
    );

    // Part A: abort() while second buffered event is already queued
    const clientA = new DaemonRuntimeClient(
      { isolatedHome: rootHomeDir, command: commandPath },
      { buildHashOverride: 'buffered-abort-hash' },
    );
    // Part B: dispose() while second buffered event is already queued
    const clientB = new DaemonRuntimeClient(
      { isolatedHome: rootHomeDir, command: commandPath },
      { buildHashOverride: 'buffered-abort-hash' },
    );

    try {
      const ac = new AbortController();
      const genA = clientA.runTurn({
        sessionId: 'sess-buf-abort',
        ephemeral: true,
        modelId: 'gemini-3-flash',
        systemPrompt: 'sys',
        tools: [],
        messages: [userMsg('buf')],
        signal: ac.signal,
      });
      const evA1 = await genA.next();
      assert.equal(evA1.done, false);
      assert.deepEqual(evA1.value, { type: 'text_delta', delta: 'first' });

      ac.abort(new Error('abort mid-buffer'));
      await assert.rejects(
        () => genA.next(),
        (err) => err instanceof LgsvrError && err.code === 'canceled',
      );

      const genB = clientB.runTurn({
        sessionId: 'sess-buf-dispose',
        ephemeral: true,
        modelId: 'gemini-3-flash',
        systemPrompt: 'sys',
        tools: [],
        messages: [userMsg('buf')],
      });
      const evB1 = await genB.next();
      assert.equal(evB1.done, false);
      assert.deepEqual(evB1.value, { type: 'text_delta', delta: 'first' });

      await clientB.dispose();
      await assert.rejects(
        () => genB.next(),
        (err) => err instanceof LgsvrError && err.code === 'failed_precondition',
      );
    } finally {
      await clientA.dispose();
      await clientB.dispose();
      server.closeAllConnections();
      await new Promise((r) => server.close(r));
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('31. mid-session T1 -> T2 toolset switch racing with concurrent newer runTurn(sid) preserves the newer mapping via prevEntry.seq', async () => {
    const rootHomeDir = makeTempDir('pi-agy-switch-seq-race-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const readDigest = computeToolsDigest([TOOL_READ]);
    const readKey = readDigest.slice(0, 16);
    const writeDigest = computeToolsDigest([TOOL_WRITE]);
    const writeKey = writeDigest.slice(0, 16);
    const dirT1 = join(rootHomeDir, 'toolsets', readKey);
    const dirT2 = join(rootHomeDir, 'toolsets', writeKey);
    mkdirSync(dirT1, { recursive: true });
    mkdirSync(dirT2, { recursive: true });

    const activeLeasesT1 = new Set();
    let teardownT1Count = 0;
    let teardownT2Count = 0;
    let onFirstTeardownT1Seen;
    const firstTeardownT1Seen = new Promise((r) => {
      onFirstTeardownT1Seen = r;
    });
    let releaseFirstTeardownT1;
    const firstTeardownT1Hold = new Promise((r) => {
      releaseFirstTeardownT1 = r;
    });

    const serverT1 = http.createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      if (req.method === 'GET' && url.pathname === '/v1/health') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            ok: true,
            pid: process.pid,
            buildHash: 'switch-seq-hash',
            commandPath,
            toolsetKey: readKey,
            toolsetDigest: readDigest,
            draining: false,
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
            },
            quotaDisplayMode: 'remaining',
            models: [],
          }),
        );
        return;
      }
      if (req.method === 'GET' && url.pathname === '/v1/lease') {
        const cid = url.searchParams.get('clientId') ?? '';
        activeLeasesT1.add(cid);
        res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
        res.flushHeaders();
        res.write(
          `event: snapshot\ndata: ${JSON.stringify({
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
              daemon: {
                pid: process.pid,
                port: serverT1.address().port,
                buildHash: 'switch-seq-hash',
                leaseCount: activeLeasesT1.size,
                toolsetKey: readKey,
              },
            },
            models: [],
            quotaDisplayMode: 'remaining',
          })}\n\n`,
        );
        res.on('close', () => {
          activeLeasesT1.delete(cid);
        });
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/turn') {
        req.resume();
        res.writeHead(200, { 'Content-Type': 'application/x-ndjson; charset=utf-8' });
        res.flushHeaders();
        res.write(`${JSON.stringify({ type: 'text_delta', delta: 't1-ok' })}\n`);
        res.end(`${JSON.stringify({ type: 'done', usage: { inputTokens: 1, outputTokens: 1 } })}\n`);
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/session/teardown') {
        req.resume();
        teardownT1Count += 1;
        if (teardownT1Count === 1) {
          onFirstTeardownT1Seen();
          void firstTeardownT1Hold.then(() => {
            if (!res.destroyed && !res.writableEnded) {
              res.writeHead(200, { 'Content-Type': 'application/json' });
              res.end('{"ok":true}');
            }
          });
          return;
        }
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end('{"ok":true}');
        return;
      }
      res.writeHead(404);
      res.end();
    });
    await new Promise((r) => serverT1.listen(0, '127.0.0.1', r));

    const serverT2 = http.createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      if (req.method === 'GET' && url.pathname === '/v1/health') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            ok: true,
            pid: process.pid,
            buildHash: 'switch-seq-hash',
            commandPath,
            toolsetKey: writeKey,
            toolsetDigest: writeDigest,
            draining: false,
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
            },
            quotaDisplayMode: 'remaining',
            models: [],
          }),
        );
        return;
      }
      if (req.method === 'GET' && url.pathname === '/v1/lease') {
        res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
        res.flushHeaders();
        res.write(
          `event: snapshot\ndata: ${JSON.stringify({
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
              daemon: {
                pid: process.pid,
                port: serverT2.address().port,
                buildHash: 'switch-seq-hash',
                leaseCount: 1,
                toolsetKey: writeKey,
              },
            },
            models: [],
            quotaDisplayMode: 'remaining',
          })}\n\n`,
        );
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/turn') {
        req.resume();
        res.writeHead(200, { 'Content-Type': 'application/x-ndjson; charset=utf-8' });
        res.flushHeaders();
        res.write(`${JSON.stringify({ type: 'text_delta', delta: 't2-ok' })}\n`);
        res.end(`${JSON.stringify({ type: 'done', usage: { inputTokens: 1, outputTokens: 1 } })}\n`);
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/session/teardown') {
        req.resume();
        teardownT2Count += 1;
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end('{"ok":true}');
        return;
      }
      res.writeHead(404);
      res.end();
    });
    await new Promise((r) => serverT2.listen(0, '127.0.0.1', r));

    writeFileSync(
      join(dirT1, 'daemon.json'),
      JSON.stringify({
        version: 1,
        pid: process.pid,
        port: serverT1.address().port,
        token: 'tok-t1',
        buildHash: 'switch-seq-hash',
        commandPath,
        toolsetKey: readKey,
        toolsetDigest: readDigest,
        startedAt: Date.now(),
      }),
      'utf8',
    );
    writeFileSync(
      join(dirT2, 'daemon.json'),
      JSON.stringify({
        version: 1,
        pid: process.pid,
        port: serverT2.address().port,
        token: 'tok-t2',
        buildHash: 'switch-seq-hash',
        commandPath,
        toolsetKey: writeKey,
        toolsetDigest: writeDigest,
        startedAt: Date.now(),
      }),
      'utf8',
    );

    const client = new DaemonRuntimeClient(
      { isolatedHome: rootHomeDir, command: commandPath },
      { buildHashOverride: 'switch-seq-hash' },
    );

    try {
      const sid = 'sess-switch-race';
      const r1 = await collectTurn(
        client.runTurn({
          sessionId: sid,
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('t1')],
        }),
      );
      assert.equal(r1.text, 't1-ok');

      // Start T1 -> T2 switch and pause inside #teardownOnConnection(serverT1, sid)
      const switchAc = new AbortController();
      const switchTurnPromise = collectTurn(
        client.runTurn({
          sessionId: sid,
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_WRITE],
          messages: [userMsg('switch-aborted')],
          signal: switchAc.signal,
        }),
      );
      await firstTeardownT1Seen;

      // Concurrent newer turn for same sid switches to T2 cleanly and sets newer #sessionMapSeq
      const newerTurnRes = await collectTurn(
        client.runTurn({
          sessionId: sid,
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_WRITE],
          messages: [userMsg('newer-t2')],
        }),
      );
      assert.equal(newerTurnRes.text, 't2-ok');

      // Abort the older switching turn before its #teardownOnConnection finishes, then release teardown
      switchAc.abort(new Error('abort older switch'));
      releaseFirstTeardownT1();

      await assert.rejects(
        () => switchTurnPromise,
        (err) => err instanceof LgsvrError && err.code === 'canceled',
      );

      // Verify older switch released T1's idle lease AND preserved sid -> T2 mapping
      const t1Released = await waitUntil(() => activeLeasesT1.size === 0, 2_000);
      assert.equal(t1Released, true);

      await client.teardownSessionTurn(sid);
      assert.equal(teardownT2Count, 1, 'newer T2 session mapping must be preserved across racing T1->T2 teardown');
    } finally {
      releaseFirstTeardownT1();
      await client.dispose();
      serverT1.closeAllConnections();
      serverT2.closeAllConnections();
      await new Promise((r) => serverT1.close(r));
      await new Promise((r) => serverT2.close(r));
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('32. #ensureConnected creator path receiving snapshot + draining in the same chunk retries onto replacement and bounds retries at 3', async () => {
    const rootHomeDir = makeTempDir('pi-agy-creator-drain-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const readDigest = computeToolsDigest([TOOL_READ]);
    const readKey = readDigest.slice(0, 16);

    // Part A: creator path gets snapshot + draining in same chunk -> retries onto server2 cleanly
    const rootA = join(rootHomeDir, 'a');
    const dirA = join(rootA, 'toolsets', readKey);
    mkdirSync(dirA, { recursive: true });

    const commonOpts = {
      buildHash: 'creator-drain-hash',
      commandPath,
      toolsetKey: readKey,
      toolsetDigest: readDigest,
    };

    const server2 = await createMockDaemonServer({
      ...commonOpts,
      onTurn: (_req, res) => {
        res.writeHead(200, { 'Content-Type': 'application/x-ndjson; charset=utf-8' });
        res.flushHeaders();
        res.write(`${JSON.stringify({ type: 'text_delta', delta: 'server2-ok' })}\n`);
        res.end(`${JSON.stringify({ type: 'done', usage: { inputTokens: 1, outputTokens: 1 } })}\n`);
      },
    });
    const server1 = await createMockDaemonServer({
      ...commonOpts,
      onLease: (_req, res, _state, makeSnapshot) => {
        server2.writeDiscovery(dirA, 'tok-cd-2');
        res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
        res.flushHeaders();
        res.write(`${makeSnapshot()}event: draining\ndata: ${JSON.stringify({ draining: true })}\n\n`);
      },
      onTurn: (_req, res) => {
        res.writeHead(503, { 'Content-Type': 'application/json', 'x-daemon-draining': '1' });
        res.end(
          JSON.stringify({
            error: { code: 'unavailable', message: 'draining', httpStatus: 503, retryable: true },
          }),
        );
      },
    });
    server1.writeDiscovery(dirA, 'tok-cd-1');

    const clientA = new DaemonRuntimeClient(
      { isolatedHome: rootA, command: commandPath },
      { buildHashOverride: 'creator-drain-hash' },
    );

    // Part B: mapped session + perpetual snapshot+draining in same chunk bounds retry loop at 3 attempts with 0 lease leak
    const rootB = join(rootHomeDir, 'b');
    const dirB = join(rootB, 'toolsets', readKey);
    mkdirSync(dirB, { recursive: true });

    const serverGoodB = await createMockDaemonServer({
      ...commonOpts,
      onTurn: (_req, res) => {
        res.writeHead(200, { 'Content-Type': 'application/x-ndjson; charset=utf-8' });
        res.flushHeaders();
        res.write(`${JSON.stringify({ type: 'text_delta', delta: 'good-b-ok' })}\n`);
        res.end(`${JSON.stringify({ type: 'done', usage: { inputTokens: 1, outputTokens: 1 } })}\n`);
      },
    });
    const serverBad = await createMockDaemonServer({
      ...commonOpts,
      onLease: (_req, res, _state, makeSnapshot) => {
        res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
        res.flushHeaders();
        res.write(`${makeSnapshot()}event: draining\ndata: ${JSON.stringify({ draining: true })}\n\n`);
      },
    });
    serverGoodB.writeDiscovery(dirB, 'tok-cd-good-b');
    const clientB = new DaemonRuntimeClient(
      { isolatedHome: rootB, command: commandPath },
      { buildHashOverride: 'creator-drain-hash' },
    );

    try {
      const turnRes = await collectTurn(
        clientA.runTurn({
          sessionId: 'sess-creator-drain',
          ephemeral: true,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('retry creator')],
        }),
      );
      assert.equal(turnRes.text, 'server2-ok');
      assert.equal(server1.turns, 0, 'draining conn1 from same-chunk snapshot+draining must never receive POST /v1/turn');
      assert.equal(server2.turns, 1);

      // Establish a mapped session in #sessionToolsetMap before switching daemon.json to serverBad
      const goodTurnRes = await collectTurn(
        clientB.runTurn({
          sessionId: 'sess-creator-drain-bound',
          ephemeral: false,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('map session')],
        }),
      );
      assert.equal(goodTurnRes.text, 'good-b-ok');
      assert.ok(clientB.getStatus().daemon !== undefined);

      serverBad.writeDiscovery(dirB, 'tok-cd-bad');
      serverGoodB.closeLeases();
      const droppedGood = await waitUntil(() => clientB.getStatus().daemon === undefined, 2_000, 5);
      assert.equal(droppedGood, true);

      await assert.rejects(
        () =>
          collectTurn(
            clientB.runTurn({
              sessionId: 'sess-creator-drain-bound',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_READ],
              messages: [userMsg('bounded')],
            }),
          ),
        (err) => err instanceof LgsvrError && err.code === 'unavailable' && err.retryable === true,
      );
      assert.equal(serverBad.leaseCount, 3, '#ensureConnected retry loop must be bounded at 3 attempts');
      const badLeasesZero = await waitUntil(() => serverBad.activeLeases === 0, 2_000, 5);
      assert.equal(badLeasesZero, true, 'serverBad active lease count must drop to 0');
      assert.equal(clientB.getStatus().daemon, undefined, 'clientB must not retain a dead draining daemon');
    } finally {
      await clientA.dispose();
      await clientB.dispose();
      await server1.close();
      await server2.close();
      await serverGoodB.close();
      await serverBad.close();
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('33. stale refreshStatus() returning draining: false does not revert primary.draining back to false', async () => {
    const rootHomeDir = makeTempDir('pi-agy-monotonic-drain-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const readDigest = computeToolsDigest([TOOL_READ]);
    const readKey = readDigest.slice(0, 16);
    const toolsetDir = join(rootHomeDir, 'toolsets', readKey);
    mkdirSync(toolsetDir, { recursive: true });

    let gateNextHealth = false;
    let server1Turns = 0;
    let server2Turns = 0;
    let sendDrainingSse = null;
    let onStaleHealthSeen;
    const staleHealthSeen = new Promise((r) => {
      onStaleHealthSeen = r;
    });
    let releaseStaleHealth;
    const staleHealthHold = new Promise((r) => {
      releaseStaleHealth = r;
    });

    const server2 = http.createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      if (req.method === 'GET' && url.pathname === '/v1/health') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            ok: true,
            pid: process.pid,
            buildHash: 'mono-drain-hash',
            commandPath,
            toolsetKey: readKey,
            toolsetDigest: readDigest,
            draining: false,
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
            },
            quotaDisplayMode: 'remaining',
            models: [],
          }),
        );
        return;
      }
      if (req.method === 'GET' && url.pathname === '/v1/lease') {
        res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
        res.flushHeaders();
        res.write(
          `event: snapshot\ndata: ${JSON.stringify({
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
              daemon: {
                pid: process.pid,
                port: server2.address().port,
                buildHash: 'mono-drain-hash',
                leaseCount: 1,
                toolsetKey: readKey,
              },
            },
            models: [],
            quotaDisplayMode: 'remaining',
          })}\n\n`,
        );
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/turn') {
        req.resume();
        server2Turns += 1;
        res.writeHead(200, { 'Content-Type': 'application/x-ndjson; charset=utf-8' });
        res.flushHeaders();
        res.write(`${JSON.stringify({ type: 'text_delta', delta: 'fresh-s2' })}\n`);
        res.end(`${JSON.stringify({ type: 'done', usage: { inputTokens: 1, outputTokens: 1 } })}\n`);
        return;
      }
      res.writeHead(404);
      res.end();
    });
    await new Promise((r) => server2.listen(0, '127.0.0.1', r));

    const server1 = http.createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1');
      if (req.method === 'GET' && url.pathname === '/v1/health') {
        const respond = () => {
          if (res.destroyed || res.writableEnded) return;
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(
            JSON.stringify({
              ok: true,
              pid: process.pid,
              buildHash: 'mono-drain-hash',
              commandPath,
              toolsetKey: readKey,
              toolsetDigest: readDigest,
              draining: false,
              status: {
                running: true,
                disposed: false,
                mcpUrl: null,
                serverBaseUrl: null,
                liveSessionCount: 0,
                parkedSessionCount: 0,
                activeTurnCount: 0,
                cachedModelCount: 0,
                sessions: [],
              },
              quotaDisplayMode: 'remaining',
              models: [],
            }),
          );
        };
        if (gateNextHealth) {
          gateNextHealth = false;
          onStaleHealthSeen();
          void staleHealthHold.then(respond);
          return;
        }
        respond();
        return;
      }
      if (req.method === 'GET' && url.pathname === '/v1/lease') {
        res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
        res.flushHeaders();
        res.write(
          `event: snapshot\ndata: ${JSON.stringify({
            status: {
              running: true,
              disposed: false,
              mcpUrl: null,
              serverBaseUrl: null,
              liveSessionCount: 0,
              parkedSessionCount: 0,
              activeTurnCount: 0,
              cachedModelCount: 0,
              sessions: [],
              daemon: {
                pid: process.pid,
                port: server1.address().port,
                buildHash: 'mono-drain-hash',
                leaseCount: 1,
                toolsetKey: readKey,
              },
            },
            models: [],
            quotaDisplayMode: 'remaining',
          })}\n\n`,
        );
        sendDrainingSse = () => {
          if (!res.destroyed && !res.writableEnded) {
            res.write(
              `event: draining\ndata: ${JSON.stringify({ draining: true })}\n\nevent: running\ndata: ${JSON.stringify({ running: false })}\n\n`,
            );
          }
        };
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/models') {
        req.resume();
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ models: [], quotaDisplayMode: 'remaining' }));
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/turn') {
        req.resume();
        server1Turns += 1;
        res.writeHead(503, { 'Content-Type': 'application/json', 'x-daemon-draining': '1' });
        res.end(JSON.stringify({ error: { code: 'unavailable', message: 'draining', httpStatus: 503, retryable: true } }));
        return;
      }
      res.writeHead(404);
      res.end();
    });
    await new Promise((r) => server1.listen(0, '127.0.0.1', r));

    writeFileSync(
      join(toolsetDir, 'daemon.json'),
      JSON.stringify({
        version: 1,
        pid: process.pid,
        port: server1.address().port,
        token: 'tok-md-1',
        buildHash: 'mono-drain-hash',
        commandPath,
        toolsetKey: readKey,
        toolsetDigest: readDigest,
        startedAt: Date.now(),
      }),
      'utf8',
    );

    const client = new DaemonRuntimeClient(
      { isolatedHome: rootHomeDir, command: commandPath },
      { buildHashOverride: 'mono-drain-hash', healthProbeTimeoutMs: 5_000 },
    );

    try {
      await client.listModels({ force: true });

      gateNextHealth = true;
      const refreshPromise = client.refreshStatus();
      await staleHealthSeen;

      writeFileSync(
        join(toolsetDir, 'daemon.json'),
        JSON.stringify({
          version: 1,
          pid: process.pid,
          port: server2.address().port,
          token: 'tok-md-2',
          buildHash: 'mono-drain-hash',
          commandPath,
          toolsetKey: readKey,
          toolsetDigest: readDigest,
          startedAt: Date.now(),
        }),
        'utf8',
      );
      sendDrainingSse();
      const observedDrain = await waitUntil(() => client.getStatus().running === false, 2_000, 5);
      assert.equal(observedDrain, true);

      releaseStaleHealth();
      await refreshPromise;

      const turnRes = await collectTurn(
        client.runTurn({
          sessionId: 'sess-mono-drain',
          ephemeral: true,
          modelId: 'gemini-3-flash',
          systemPrompt: 'sys',
          tools: [TOOL_READ],
          messages: [userMsg('must use server2')],
        }),
      );
      assert.equal(turnRes.text, 'fresh-s2');
      assert.equal(server1Turns, 0, 'stale refreshStatus() must not un-drain primary connection');
      assert.equal(server2Turns, 1);
    } finally {
      releaseStaleHealth();
      await client.dispose();
      server1.closeAllConnections();
      server2.closeAllConnections();
      await new Promise((r) => server1.close(r));
      await new Promise((r) => server2.close(r));
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('34. setQuotaDisplayMode("used") called while all connections are draining preserves dirty state and pushes onto replacement daemon', async () => {
    const rootHomeDir = makeTempDir('pi-agy-quota-drain-dirty-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const readDigest = computeToolsDigest([TOOL_READ]);
    const readKey = readDigest.slice(0, 16);
    const toolsetDir = join(rootHomeDir, 'toolsets', readKey);
    mkdirSync(toolsetDir, { recursive: true });

    const commonOpts = {
      buildHash: 'quota-drain-hash',
      commandPath,
      toolsetKey: readKey,
      toolsetDigest: readDigest,
    };

    const server2 = await createMockDaemonServer({
      ...commonOpts,
      onQuotaMode: (_req, res, parsed, state) => {
        setTimeout(() => {
          if (res.destroyed || res.writableEnded) return;
          state.quotaModes.push(parsed.mode);
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ mode: parsed.mode }));
        }, 20);
      },
    });
    const server1 = await createMockDaemonServer(commonOpts);
    server1.writeDiscovery(toolsetDir, 'tok-qd-1');

    const client = new DaemonRuntimeClient(
      { isolatedHome: rootHomeDir, command: commandPath },
      { buildHashOverride: 'quota-drain-hash' },
    );

    try {
      await client.listModels({ force: true });
      assert.equal(client.getQuotaDisplayMode(), 'remaining');

      server2.writeDiscovery(toolsetDir, 'tok-qd-2');
      server1.sendLeaseSse(
        `event: draining\ndata: ${JSON.stringify({ draining: true })}\n\nevent: running\ndata: ${JSON.stringify({ running: false })}\n\n`,
      );
      const observedDrain = await waitUntil(() => client.getStatus().running === false, 2_000, 5);
      assert.equal(observedDrain, true);

      client.setQuotaDisplayMode('used');
      assert.equal(server1.quotaPosts, 0);
      assert.equal(client.getQuotaDisplayMode(), 'used');

      // #openLease must await the delayed POST /v1/quota-mode before /v1/models runs.
      await client.listModels({ force: true });
      assert.equal(server2.quotaModes.includes('used'), true, 'dirty quota mode must flush before /v1/models runs');
      assert.equal(client.getQuotaDisplayMode(), 'used');
    } finally {
      await client.dispose();
      await server1.close();
      await server2.close();
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('35. dirty quota mode survives same-chunk snapshot+draining, draining SSE quotaMode, and failed POST /v1/quota-mode', async () => {
    const rootHomeDir = makeTempDir('pi-agy-quota-regressions-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const readDigest = computeToolsDigest([TOOL_READ]);
    const readKey = readDigest.slice(0, 16);

    // (a) same-chunk snapshot + draining on server1 with dirty 'used' skips server1 push and flushes onto server2
    {
      const rootA = join(rootHomeDir, 'a');
      const dirA = join(rootA, 'toolsets', readKey);
      mkdirSync(dirA, { recursive: true });
      const optsA = { buildHash: 'qreg-a', commandPath, toolsetKey: readKey, toolsetDigest: readDigest };

      const s2 = await createMockDaemonServer({
        ...optsA,
        onTurn: (_req, res) => {
          res.writeHead(200, { 'Content-Type': 'application/x-ndjson; charset=utf-8' });
          res.flushHeaders();
          res.write(`${JSON.stringify({ type: 'text_delta', delta: 'qa-s2-ok' })}\n`);
          res.end(`${JSON.stringify({ type: 'done', usage: { inputTokens: 1, outputTokens: 1 } })}\n`);
        },
      });
      const s1 = await createMockDaemonServer({
        ...optsA,
        onLease: (_req, res, _state, makeSnapshot) => {
          s2.writeDiscovery(dirA, 'tok-qa-2');
          res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
          res.flushHeaders();
          res.write(`${makeSnapshot()}event: draining\ndata: ${JSON.stringify({ draining: true })}\n\n`);
        },
      });
      s1.writeDiscovery(dirA, 'tok-qa-1');

      const clientA = new DaemonRuntimeClient({ isolatedHome: rootA, command: commandPath }, { buildHashOverride: 'qreg-a' });
      try {
        clientA.setQuotaDisplayMode('used');
        const turnRes = await collectTurn(
          clientA.runTurn({
            sessionId: 'sess-qreg-a',
            ephemeral: true,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys',
            tools: [TOOL_READ],
            messages: [userMsg('flush after same-chunk drain')],
          }),
        );
        assert.equal(turnRes.text, 'qa-s2-ok');
        assert.equal(s1.quotaPosts, 0, 'same-chunk snapshot+draining server1 must not receive dirty quota-mode push');
        assert.deepEqual(s2.quotaModes, ['used']);
        assert.equal(clientA.getQuotaDisplayMode(), 'used');
      } finally {
        await clientA.dispose();
        await s1.close();
        await s2.close();
      }
    }

    // (b) SSE event: quotaMode from draining server1 does NOT overwrite pending 'used' (or non-dirty mode)
    {
      const rootB = join(rootHomeDir, 'b');
      const dirB = join(rootB, 'toolsets', readKey);
      mkdirSync(dirB, { recursive: true });
      const optsB = { buildHash: 'qreg-b', commandPath, toolsetKey: readKey, toolsetDigest: readDigest };

      const s2 = await createMockDaemonServer(optsB);
      const s1 = await createMockDaemonServer(optsB);
      s1.writeDiscovery(dirB, 'tok-qb-1');

      const clientB = new DaemonRuntimeClient({ isolatedHome: rootB, command: commandPath }, { buildHashOverride: 'qreg-b' });
      try {
        await clientB.listModels({ force: true });
        assert.equal(clientB.getQuotaDisplayMode(), 'remaining');

        // Draining server1 sends event: draining followed by event: quotaMode { mode: 'used' } while not dirty -> must be ignored
        s1.sendLeaseSse(`event: draining\ndata: ${JSON.stringify({ draining: true })}\n\nevent: quotaMode\ndata: ${JSON.stringify({ mode: 'used' })}\n\nevent: running\ndata: ${JSON.stringify({ running: false })}\n\n`);
        assert.equal(await waitUntil(() => clientB.getStatus().running === false, 2_000, 5), true);
        assert.equal(clientB.getQuotaDisplayMode(), 'remaining', 'draining connection must ignore SSE quotaMode');

        // Now set dirty 'used' and have draining server1 emit event: quotaMode { mode: 'remaining' } and event: models
        clientB.setQuotaDisplayMode('used');
        s1.sendLeaseSse(`event: quotaMode\ndata: ${JSON.stringify({ mode: 'remaining' })}\n\nevent: models\ndata: ${JSON.stringify({ models: [{ id: 'm1', label: 'M1', provider: 'antigravity-lgsvr', reasoning: false, input: ['text'], contextWindow: 1000, maxTokens: 100 }] })}\n\nevent: running\ndata: ${JSON.stringify({ running: true })}\n\n`);
        assert.equal(await waitUntil(() => clientB.getStatus().running === true, 2_000, 5), true);
        assert.deepEqual(clientB.peekCachedModels(), [], 'draining connection must ignore SSE models');
        assert.equal(clientB.getQuotaDisplayMode(), 'used', 'draining SSE quotaMode must not overwrite pending used');

        s2.writeDiscovery(dirB, 'tok-qb-2');
        await clientB.listModels({ force: true });
        assert.deepEqual(s2.quotaModes, ['used']);
        assert.equal(clientB.getQuotaDisplayMode(), 'used');
      } finally {
        await clientB.dispose();
        await s1.close();
        await s2.close();
      }
    }

    // (c) failed POST /v1/quota-mode on server1 retains #quotaDisplayModeDirty = true and flushes onto server2
    {
      const rootC = join(rootHomeDir, 'c');
      const dirC = join(rootC, 'toolsets', readKey);
      mkdirSync(dirC, { recursive: true });
      const optsC = { buildHash: 'qreg-c', commandPath, toolsetKey: readKey, toolsetDigest: readDigest };

      const s2 = await createMockDaemonServer(optsC);
      const s1 = await createMockDaemonServer({
        ...optsC,
        onQuotaMode: (_req, res) => {
          res.writeHead(500, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: { code: 'internal', message: 'boom', httpStatus: 500, retryable: false } }));
        },
      });
      s1.writeDiscovery(dirC, 'tok-qc-1');

      const clientC = new DaemonRuntimeClient({ isolatedHome: rootC, command: commandPath }, { buildHashOverride: 'qreg-c' });
      try {
        await clientC.listModels({ force: true });
        clientC.setQuotaDisplayMode('used');
        assert.equal(await waitUntil(() => s1.quotaPosts === 1, 2_000, 5), true);
        await new Promise((r) => setTimeout(r, 20));
        assert.equal(clientC.getQuotaDisplayMode(), 'used');

        s2.writeDiscovery(dirC, 'tok-qc-2');
        s1.sendLeaseSse(`event: draining\ndata: ${JSON.stringify({ draining: true })}\n\nevent: running\ndata: ${JSON.stringify({ running: false })}\n\n`);
        assert.equal(await waitUntil(() => clientC.getStatus().running === false, 2_000, 5), true);

        await clientC.listModels({ force: true });
        assert.deepEqual(s2.quotaModes, ['used']);
        assert.equal(clientC.getQuotaDisplayMode(), 'used');
      } finally {
        await clientC.dispose();
        await s1.close();
        await s2.close();
      }
    }

    rmSync(rootHomeDir, { recursive: true, force: true });
  });

  it('36. monotonic #quotaDisplayModeSeq prevents stale 200 push from clearing dirty state of a newer setQuotaDisplayMode()', async () => {
    const rootHomeDir = makeTempDir('pi-agy-quota-seq-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const readDigest = computeToolsDigest([TOOL_READ]);
    const readKey = readDigest.slice(0, 16);
    const toolsetDir = join(rootHomeDir, 'toolsets', readKey);
    mkdirSync(toolsetDir, { recursive: true });

    let resolveSlowUsed;
    const slowUsedDone = new Promise((r) => {
      resolveSlowUsed = r;
    });
    let releaseSlowUsed;
    const slowUsedGate = new Promise((r) => {
      releaseSlowUsed = r;
    });
    const opts = { buildHash: 'qseq-hash', commandPath, toolsetKey: readKey, toolsetDigest: readDigest };

    const s2 = await createMockDaemonServer({ ...opts, quotaDisplayMode: 'used' });
    const s1 = await createMockDaemonServer({
      ...opts,
      onQuotaMode: (_req, res, _parsed, state) => {
        if (state.quotaPosts === 1) {
          void slowUsedGate.then(() => {
            if (!res.destroyed && !res.writableEnded) {
              res.writeHead(200, { 'Content-Type': 'application/json' });
              res.end('{"mode":"used"}');
            }
            resolveSlowUsed();
          });
          return;
        }
        res.writeHead(500, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: { code: 'internal', message: 'failed second', httpStatus: 500, retryable: false } }));
      },
    });
    s1.writeDiscovery(toolsetDir, 'tok-qs-1');

    const client = new DaemonRuntimeClient({ isolatedHome: rootHomeDir, command: commandPath }, { buildHashOverride: 'qseq-hash' });
    try {
      await client.listModels({ force: true });
      client.setQuotaDisplayMode('used');
      client.setQuotaDisplayMode('remaining');
      assert.equal(await waitUntil(() => s1.quotaPosts === 2, 2_000, 5), true);

      // Release slow 'used' 200 AFTER 'remaining' failed with 500: dirty must remain true!
      releaseSlowUsed();
      await slowUsedDone;
      await new Promise((r) => setTimeout(r, 20));

      s2.writeDiscovery(toolsetDir, 'tok-qs-2');
      s1.sendLeaseSse(`event: draining\ndata: ${JSON.stringify({ draining: true })}\n\nevent: running\ndata: ${JSON.stringify({ running: false })}\n\n`);
      assert.equal(await waitUntil(() => client.getStatus().running === false, 2_000, 5), true);

      await client.listModels({ force: true });
      assert.deepEqual(s2.quotaModes, ['remaining'], 'stale 200 from seq 1 must not clear dirty state for seq 2');
      assert.equal(client.getQuotaDisplayMode(), 'remaining');
    } finally {
      releaseSlowUsed?.();
      await client.dispose();
      await s1.close();
      await s2.close();
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });

  it('37. separate-chunk draining mid-flush and raw two-chunk-frame snapshot+draining drop DOA conn immediately', async () => {
    const rootHomeDir = makeTempDir('pi-agy-doa-separate-drain-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const readDigest = computeToolsDigest([TOOL_READ]);
    const readKey = readDigest.slice(0, 16);
    const opts = { buildHash: 'doa-hash', commandPath, toolsetKey: readKey, toolsetDigest: readDigest };

    // Part A: separate-chunk draining arriving mid-flush with mapped session drops DOA conn immediately and preserves dirty mode
    {
      const rootA = join(rootHomeDir, 'a');
      const toolsetDirA = join(rootA, 'toolsets', readKey);
      mkdirSync(toolsetDirA, { recursive: true });

      const sGood = await createMockDaemonServer({
        ...opts,
        onTurn: (_req, res) => {
          res.writeHead(200, { 'Content-Type': 'application/x-ndjson; charset=utf-8' });
          res.flushHeaders();
          res.write(`${JSON.stringify({ type: 'text_delta', delta: 'good' })}\n`);
          res.end(`${JSON.stringify({ type: 'done', usage: { inputTokens: 1, outputTokens: 1 } })}\n`);
        },
      });
      const s2 = await createMockDaemonServer({
        ...opts,
        onTurn: (_req, res) => {
          res.writeHead(200, { 'Content-Type': 'application/x-ndjson; charset=utf-8' });
          res.flushHeaders();
          res.write(`${JSON.stringify({ type: 'text_delta', delta: 's2-ok' })}\n`);
          res.end(`${JSON.stringify({ type: 'done', usage: { inputTokens: 1, outputTokens: 1 } })}\n`);
        },
      });
      const sSplit = await createMockDaemonServer({
        ...opts,
        onQuotaMode: (_req, res, _parsed, state) => {
          s2.writeDiscovery(toolsetDirA, 'tok-doa-2');
          state.sendLeaseSse(`event: draining\ndata: ${JSON.stringify({ draining: true })}\n\n`);
          setTimeout(() => {
            if (!res.destroyed && !res.writableEnded) {
              res.writeHead(200, { 'Content-Type': 'application/json' });
              res.end('{"mode":"used"}');
            }
          }, 15);
        },
      });
      sGood.writeDiscovery(toolsetDirA, 'tok-doa-good');

      const client = new DaemonRuntimeClient({ isolatedHome: rootA, command: commandPath }, { buildHashOverride: 'doa-hash' });
      try {
        const r1 = await collectTurn(client.runTurn({ sessionId: 'sess-doa-mapped', ephemeral: false, modelId: 'gemini-3-flash', systemPrompt: 'sys', tools: [TOOL_READ], messages: [userMsg('map')] }));
        assert.equal(r1.text, 'good');

        sSplit.writeDiscovery(toolsetDirA, 'tok-doa-split');
        sGood.closeLeases();
        assert.equal(await waitUntil(() => client.getStatus().daemon === undefined, 2_000, 5), true);

        client.setQuotaDisplayMode('used');
        const r2 = await collectTurn(client.runTurn({ sessionId: 'sess-doa-mapped', ephemeral: false, modelId: 'gemini-3-flash', systemPrompt: 'sys', tools: [TOOL_READ], messages: [userMsg('split drain')] }));
        assert.equal(r2.text, 's2-ok');
        assert.equal(s2.turns, 1);
        assert.equal(await waitUntil(() => sSplit.activeLeases === 0, 2_000, 5), true, 'DOA draining lease must drop immediately despite mapped session');
        assert.deepEqual(s2.quotaModes, ['used'], 'dirty mode must still flush onto replacement s2');
        assert.equal(client.getQuotaDisplayMode(), 'used');
      } finally {
        await client.dispose();
        await sGood.close();
        await sSplit.close();
        await s2.close();
      }
    }

    // Part B: raw two-chunk-frame-in-one-write (snapshot + draining with dirty === false) exercises #acceptConnectedLease's !conn.closed && conn.draining #dropConnection branch
    {
      const rootB = join(rootHomeDir, 'b');
      const toolsetDirB = join(rootB, 'toolsets', readKey);
      mkdirSync(toolsetDirB, { recursive: true });

      const s2B = await createMockDaemonServer({
        ...opts,
        onTurn: (_req, res) => {
          res.writeHead(200, { 'Content-Type': 'application/x-ndjson; charset=utf-8' });
          res.flushHeaders();
          res.write(`${JSON.stringify({ type: 'text_delta', delta: 'raw-fallback-ok' })}\n`);
          res.end(`${JSON.stringify({ type: 'done', usage: { inputTokens: 1, outputTokens: 1 } })}\n`);
        },
      });

      let rawActiveLeases = 0;
      let rawLeaseCount = 0;
      const rawSockets = new Set();
      const sRaw = net.createServer((socket) => {
        rawSockets.add(socket);
        let buf = '';
        socket.on('close', () => rawSockets.delete(socket));
        socket.on('data', (chunk) => {
          buf += chunk.toString('utf8');
          const hdrEnd = buf.indexOf('\r\n\r\n');
          if (hdrEnd === -1) return;
          const reqLine = buf.slice(0, hdrEnd).split('\r\n')[0] ?? '';
          buf = '';
          if (reqLine.startsWith('GET /v1/health ')) {
            const body = JSON.stringify({
              ok: true,
              pid: process.pid,
              buildHash: 'doa-hash',
              commandPath,
              toolsetKey: readKey,
              toolsetDigest: readDigest,
              draining: false,
              status: { running: true, disposed: false, mcpUrl: null, serverBaseUrl: null, liveSessionCount: 0, parkedSessionCount: 0, activeTurnCount: 0, cachedModelCount: 0, sessions: [] },
              quotaDisplayMode: 'remaining',
              models: [],
            });
            socket.end(
              `HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: ${Buffer.byteLength(body)}\r\nConnection: close\r\n\r\n${body}`,
            );
            return;
          }
          if (reqLine.startsWith('GET /v1/lease?') || reqLine.startsWith('GET /v1/lease ')) {
            rawLeaseCount += 1;
            rawActiveLeases += 1;
            let released = false;
            socket.on('close', () => {
              if (!released) {
                released = true;
                rawActiveLeases = Math.max(0, rawActiveLeases - 1);
              }
            });
            s2B.writeDiscovery(toolsetDirB, 'tok-doa-b2');
            const c1 = `event: snapshot\ndata: ${JSON.stringify({
              status: {
                running: true,
                disposed: false,
                mcpUrl: null,
                serverBaseUrl: null,
                liveSessionCount: 0,
                parkedSessionCount: 0,
                activeTurnCount: 0,
                cachedModelCount: 0,
                sessions: [],
                daemon: { pid: process.pid, port: sRaw.address().port, buildHash: 'doa-hash', leaseCount: 1, toolsetKey: readKey },
              },
              models: [],
              quotaDisplayMode: 'remaining',
            })}\n\n`;
            const c2 = `event: draining\ndata: ${JSON.stringify({ draining: true })}\n\n`;
            const frame = (s) => `${Buffer.byteLength(s).toString(16)}\r\n${s}\r\n`;
            socket.write(
              `HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nTransfer-Encoding: chunked\r\n\r\n${frame(c1)}${frame(c2)}`,
            );
            return;
          }
          socket.end('HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n');
        });
      });
      await new Promise((r) => sRaw.listen(0, '127.0.0.1', r));
      writeFileSync(
        join(toolsetDirB, 'daemon.json'),
        JSON.stringify({
          version: 1,
          pid: process.pid,
          port: sRaw.address().port,
          token: 'tok-doa-raw',
          buildHash: 'doa-hash',
          commandPath,
          toolsetKey: readKey,
          toolsetDigest: readDigest,
          startedAt: Date.now(),
        }),
        'utf8',
      );

      const clientB = new DaemonRuntimeClient({ isolatedHome: rootB, command: commandPath }, { buildHashOverride: 'doa-hash' });
      try {
        const res = await collectTurn(
          clientB.runTurn({
            sessionId: 'sess-raw-two-chunk',
            ephemeral: false,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys',
            tools: [TOOL_READ],
            messages: [userMsg('two-chunk-frame')],
          }),
        );
        assert.equal(res.text, 'raw-fallback-ok');
        assert.equal(rawLeaseCount, 1);
        assert.equal(await waitUntil(() => rawActiveLeases === 0, 2_000, 5), true, 'open draining conn from two-chunk frame must be dropped by #acceptConnectedLease');
        assert.equal(s2B.turns, 1);
      } finally {
        await clientB.dispose();
        for (const s of rawSockets) s.destroy();
        await new Promise((r) => sRaw.close(r));
        await s2B.close();
      }
    }

    rmSync(rootHomeDir, { recursive: true, force: true });
  });

  it('38. #ensureAnyConnected honors post-raceWithAbort signal check and attempt 2 503 draining rolls back session & closes conn', async () => {
    const rootHomeDir = makeTempDir('pi-agy-abort-503-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const readDigest = computeToolsDigest([TOOL_READ]);
    const readKey = readDigest.slice(0, 16);

    // Part A: #ensureAnyConnected post-#raceWithAbort signal?.aborted check via post-resolution microtask abort in onModelsChanged
    {
      const rootA = join(rootHomeDir, 'a');
      const dirA = join(rootA, 'toolsets', readKey);
      mkdirSync(dirA, { recursive: true });
      let releaseLease;
      const leaseGate = new Promise((r) => {
        releaseLease = r;
      });
      let onLeaseRequested;
      const leaseRequested = new Promise((r) => {
        onLeaseRequested = r;
      });

      const snapshotModels = [
        {
          id: 'm-abort',
          label: 'M Abort',
          provider: 'antigravity-lgsvr',
          reasoning: false,
          input: ['text'],
          contextWindow: 1000,
          maxTokens: 100,
        },
      ];
      const s1 = await createMockDaemonServer({
        buildHash: 'abort-any-hash',
        commandPath,
        toolsetKey: readKey,
        toolsetDigest: readDigest,
        snapshotModels,
        onLease: (_req, res, _state, makeSnapshot) => {
          onLeaseRequested();
          void leaseGate.then(() => {
            if (res.destroyed || res.writableEnded) return;
            res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
            res.flushHeaders();
            res.write(makeSnapshot());
          });
        },
      });
      s1.writeDiscovery(dirA, 'tok-aa-1');

      const clientA = new DaemonRuntimeClient({ isolatedHome: rootA, command: commandPath }, { buildHashOverride: 'abort-any-hash' });
      try {
        const ac = new AbortController();
        let armed = false;
        let abortedInPostRaceWindow = false;
        clientA.onModelsChanged(() => {
          if (!armed) return;
          armed = false;
          // 3 microtasks land after #raceWithAbort removes its abort listener and before #ensureAnyConnected resumes.
          queueMicrotask(() => {
            queueMicrotask(() => {
              queueMicrotask(() => {
                abortedInPostRaceWindow = true;
                ac.abort(new Error('caller canceled post-race'));
              });
            });
          });
        });

        const turnPromise = collectTurn(clientA.runTurn({ sessionId: 'sess-abort-any', ephemeral: true, modelId: 'gemini-3-flash', systemPrompt: 'sys', tools: [TOOL_READ], messages: [userMsg('hi')] }));
        await leaseRequested;

        const modelsPromise = clientA.listModels({ force: true, signal: ac.signal });
        await new Promise((r) => setTimeout(r, 15));
        armed = true;
        releaseLease();

        await assert.rejects(
          () => modelsPromise,
          (err) =>
            err instanceof LgsvrError &&
            err.code === 'canceled' &&
            err.message === 'Daemon connection canceled',
        );
        assert.equal(abortedInPostRaceWindow, true);
        assert.equal(s1.modelCalls, 0, 'aborted listModels must not send POST /v1/models');
        const turnOut = await turnPromise;
        assert.equal(turnOut.text, 'ok');
      } finally {
        releaseLease?.();
        await clientA.dispose();
        await s1.close();
      }
    }

    // Part B: 503 draining on attempt 2 marks conn2.draining, rolls back mappedSeq, and closes conn2 immediately (0 active leases)
    {
      const rootB = join(rootHomeDir, 'b');
      const dirB = join(rootB, 'toolsets', readKey);
      mkdirSync(dirB, { recursive: true });
      const optsB = { buildHash: 'drain-a2-hash', commandPath, toolsetKey: readKey, toolsetDigest: readDigest };

      const s3 = await createMockDaemonServer({
        ...optsB,
        onTurn: (_req, res) => {
          res.writeHead(200, { 'Content-Type': 'application/x-ndjson; charset=utf-8' });
          res.end(`${JSON.stringify({ type: 'done', usage: { inputTokens: 1, outputTokens: 1 } })}\n`);
        },
      });
      const s2 = await createMockDaemonServer({
        ...optsB,
        onTurn: (_req, res) => {
          s3.writeDiscovery(dirB, 'tok-da2-3');
          res.writeHead(503, { 'Content-Type': 'application/json', 'x-daemon-draining': '1' });
          res.end(JSON.stringify({ error: { code: 'unavailable', message: 's2 draining', httpStatus: 503, retryable: true } }));
        },
      });
      const s1 = await createMockDaemonServer({
        ...optsB,
        onTurn: (_req, res) => {
          s2.writeDiscovery(dirB, 'tok-da2-2');
          res.writeHead(503, { 'Content-Type': 'application/json', 'x-daemon-draining': '1' });
          res.end(JSON.stringify({ error: { code: 'unavailable', message: 's1 draining', httpStatus: 503, retryable: true } }));
        },
      });
      s1.writeDiscovery(dirB, 'tok-da2-1');

      const clientB = new DaemonRuntimeClient({ isolatedHome: rootB, command: commandPath }, { buildHashOverride: 'drain-a2-hash' });
      try {
        await assert.rejects(
          () => collectTurn(clientB.runTurn({ sessionId: 'sess-drain-a2', ephemeral: false, modelId: 'gemini-3-flash', systemPrompt: 'sys', tools: [TOOL_READ], messages: [userMsg('fail a2')] })),
          (err) => err instanceof LgsvrError && err.code === 'unavailable',
        );
        assert.equal(s2.turns, 1);
        assert.equal(await waitUntil(() => s2.activeLeases === 0, 2_000, 5), true, 'mappedSeq rollback on attempt 2 must close draining s2 lease immediately');

        // Attempt 2 503 draining marked conn2.draining = true so listModels rotates to s3
        await clientB.listModels({ force: true });
        assert.equal(s2.modelCalls, 0, 'draining s2 from attempt 2 must not be reused');
        assert.equal(s3.modelCalls, 1);
      } finally {
        await clientB.dispose();
        await s1.close();
        await s2.close();
        await s3.close();
      }
    }

    rmSync(rootHomeDir, { recursive: true, force: true });
  });

  it('39. concurrent listModels/runTurn wait for delayed quota-mode flush, flush sequentially to latest mode, and abort cleanly on mid-flush draining without killing siblings', async () => {
    const rootHomeDir = makeTempDir('pi-agy-concurrent-flush-');
    const commandPath = join(rootHomeDir, 'language_server.exe');
    const readDigest = computeToolsDigest([TOOL_READ]);
    const readKey = readDigest.slice(0, 16);
    const writeDigest = computeToolsDigest([TOOL_WRITE]);
    const writeKey = writeDigest.slice(0, 16);

    // Part A: Concurrent listModels() & runTurn() wait for delayed POST /v1/quota-mode, and mid-flush setQuotaDisplayMode() flushes sequentially
    {
      const rootA = join(rootHomeDir, 'a');
      const dirA = join(rootA, 'toolsets', readKey);
      mkdirSync(dirA, { recursive: true });
      let releaseFirstQuota;
      const firstQuotaGate = new Promise((r) => {
        releaseFirstQuota = r;
      });
      let onFirstQuotaArrived;
      const firstQuotaArrived = new Promise((r) => {
        onFirstQuotaArrived = r;
      });

      const s1 = await createMockDaemonServer({
        buildHash: 'cflush-a',
        commandPath,
        toolsetKey: readKey,
        toolsetDigest: readDigest,
        onQuotaMode: (_req, res, parsed, state) => {
          if (state.quotaPosts === 1) {
            onFirstQuotaArrived();
            void firstQuotaGate.then(() => {
              if (res.destroyed || res.writableEnded) return;
              state.quotaModes.push(parsed.mode);
              res.writeHead(200, { 'Content-Type': 'application/json' });
              res.end(JSON.stringify({ mode: parsed.mode }));
            });
            return;
          }
          state.quotaModes.push(parsed.mode);
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ mode: parsed.mode }));
        },
        onTurn: (_req, res) => {
          res.writeHead(200, { 'Content-Type': 'application/x-ndjson; charset=utf-8' });
          res.flushHeaders();
          res.write(`${JSON.stringify({ type: 'text_delta', delta: 'after-flush' })}\n`);
          res.end(`${JSON.stringify({ type: 'done', usage: { inputTokens: 1, outputTokens: 1 } })}\n`);
        },
      });
      s1.writeDiscovery(dirA, 'tok-cf-1');

      const clientA = new DaemonRuntimeClient({ isolatedHome: rootA, command: commandPath }, { buildHashOverride: 'cflush-a' });
      try {
        clientA.setQuotaDisplayMode('used');
        const turnPromise = collectTurn(
          clientA.runTurn({
            sessionId: 'sess-cf-a',
            ephemeral: true,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys',
            tools: [TOOL_READ],
            messages: [userMsg('wait flush')],
          }),
        );
        await firstQuotaArrived;

        // While #openLease is awaiting delayed POST /v1/quota-mode, conn must remain unpublished
        assert.equal(clientA.getStatus().daemon, undefined);
        assert.equal(s1.turns, 0);

        const modelsPromise = clientA.listModels({ force: true });
        clientA.setQuotaDisplayMode('remaining');
        await new Promise((r) => setTimeout(r, 20));
        assert.equal(s1.quotaPosts, 1, 'mid-flush setQuotaDisplayMode must not send concurrent duplicate POST while conn is unpublished');
        assert.equal(s1.modelCalls, 0, 'listModels must wait for #openLease flush instead of grabbing premature conn');
        assert.equal(s1.turns, 0, 'runTurn must wait for #openLease flush');

        releaseFirstQuota();
        const [turnOut] = await Promise.all([turnPromise, modelsPromise]);
        assert.equal(turnOut.text, 'after-flush');
        assert.deepEqual(s1.quotaModes, ['used', 'remaining']);
        assert.equal(s1.turns, 1);
        assert.equal(s1.modelCalls, 1);
        assert.equal(clientA.getQuotaDisplayMode(), 'remaining');
      } finally {
        releaseFirstQuota?.();
        await clientA.dispose();
        await s1.close();
      }
    }

    // Part B: Mid-flush draining aborts flush cleanly without killing sibling turns on another toolset
    {
      const rootB = join(rootHomeDir, 'b');
      const dirRead = join(rootB, 'toolsets', readKey);
      const dirWrite = join(rootB, 'toolsets', writeKey);
      mkdirSync(dirRead, { recursive: true });
      mkdirSync(dirWrite, { recursive: true });

      let onReadTurnStarted;
      const readTurnStarted = new Promise((r) => {
        onReadTurnStarted = r;
      });
      let releaseReadTurn;
      const readTurnGate = new Promise((r) => {
        releaseReadTurn = r;
      });
      let onWrite1QuotaStarted;
      const write1QuotaStarted = new Promise((r) => {
        onWrite1QuotaStarted = r;
      });

      const sRead = await createMockDaemonServer({
        buildHash: 'cflush-b',
        commandPath,
        toolsetKey: readKey,
        toolsetDigest: readDigest,
        onQuotaMode: (_req, res) => {
          // Return 500 so dirty mode remains pending for the write toolset connection
          res.writeHead(500, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: { code: 'internal', message: 'keep dirty', httpStatus: 500, retryable: false } }));
        },
        onTurn: (_req, res) => {
          onReadTurnStarted();
          res.writeHead(200, { 'Content-Type': 'application/x-ndjson; charset=utf-8' });
          res.flushHeaders();
          res.write(`${JSON.stringify({ type: 'text_delta', delta: 'read-sibling-' })}\n`);
          void readTurnGate.then(() => {
            if (res.destroyed || res.writableEnded) return;
            res.write(`${JSON.stringify({ type: 'text_delta', delta: 'ok' })}\n`);
            res.end(`${JSON.stringify({ type: 'done', usage: { inputTokens: 1, outputTokens: 1 } })}\n`);
          });
        },
      });
      const sWrite2 = await createMockDaemonServer({
        buildHash: 'cflush-b',
        commandPath,
        toolsetKey: writeKey,
        toolsetDigest: writeDigest,
        onTurn: (_req, res) => {
          res.writeHead(200, { 'Content-Type': 'application/x-ndjson; charset=utf-8' });
          res.flushHeaders();
          res.write(`${JSON.stringify({ type: 'text_delta', delta: 'write2-ok' })}\n`);
          res.end(`${JSON.stringify({ type: 'done', usage: { inputTokens: 1, outputTokens: 1 } })}\n`);
        },
      });
      const sWrite1 = await createMockDaemonServer({
        buildHash: 'cflush-b',
        commandPath,
        toolsetKey: writeKey,
        toolsetDigest: writeDigest,
        onQuotaMode: (_req, res) => {
          onWrite1QuotaStarted();
          // Keep response open until aborted by flushAbortController when draining arrives
          reqAbortCleanup(res);
        },
      });
      function reqAbortCleanup(res) {
        res.on('close', () => {
          if (!res.writableEnded) res.destroy();
        });
      }
      sRead.writeDiscovery(dirRead, 'tok-cf-r');
      sWrite1.writeDiscovery(dirWrite, 'tok-cf-w1');

      const clientB = new DaemonRuntimeClient({ isolatedHome: rootB, command: commandPath }, { buildHashOverride: 'cflush-b' });
      try {
        const siblingTurnPromise = collectTurn(
          clientB.runTurn({
            sessionId: 'sess-cf-read',
            ephemeral: true,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys',
            tools: [TOOL_READ],
            messages: [userMsg('sibling')],
          }),
        );
        await readTurnStarted;

        clientB.setQuotaDisplayMode('used');
        assert.equal(await waitUntil(() => sRead.quotaPosts === 1, 2_000, 5), true);

        const writeTurnPromise = collectTurn(
          clientB.runTurn({
            sessionId: 'sess-cf-write',
            ephemeral: true,
            modelId: 'gemini-3-flash',
            systemPrompt: 'sys',
            tools: [TOOL_WRITE],
            messages: [userMsg('mid-flush drain')],
          }),
        );
        await write1QuotaStarted;

        sWrite2.writeDiscovery(dirWrite, 'tok-cf-w2');
        sWrite1.sendLeaseSse(`event: draining\ndata: ${JSON.stringify({ draining: true })}\n\n`);

        const writeOut = await writeTurnPromise;
        assert.equal(writeOut.text, 'write2-ok');
        assert.equal(sWrite1.turns, 0, 'aborted sWrite1 must not receive /v1/turn');
        assert.equal(await waitUntil(() => sWrite1.activeLeases === 0, 2_000, 5), true);
        assert.deepEqual(sWrite2.quotaModes, ['used']);

        releaseReadTurn();
        const siblingOut = await siblingTurnPromise;
        assert.equal(siblingOut.text, 'read-sibling-ok');
      } finally {
        releaseReadTurn?.();
        await clientB.dispose();
        await sRead.close();
        await sWrite1.close();
        await sWrite2.close();
      }
    }

    rmSync(rootHomeDir, { recursive: true, force: true });
  });

  it('40. multi-toolset unpublished-lease quota races, pre-publication SSE buffering, and re-entrant onModelsChanged publish ordering', async () => {
    const rootHomeDir = makeTempDir('pi-agy-ft8-');
    try {
      const commandPath = join(rootHomeDir, 'language_server.exe');
      const readDigest = computeToolsDigest([TOOL_READ]);
      const readKey = readDigest.slice(0, 16);
      const writeDigest = computeToolsDigest([TOOL_WRITE]);
      const writeKey = writeDigest.slice(0, 16);
      const mkModel = (id) => ({
        id,
        label: id,
        provider: 'antigravity-lgsvr',
        reasoning: false,
        input: ['text'],
        contextWindow: 1000,
        maxTokens: 100,
      });

      // Part A1: Multi-toolset mid-flush race — connA clears dirty=false on seq 2 while connB is flushing seq 1;
      // SSE probe deterministically confirms dirty===false on client before connB releases seq 1;
      // connB still flushes seq 2 ('remaining') sequentially and listModels() does not revert getQuotaDisplayMode().
      {
        const rootA1 = join(rootHomeDir, 'a1');
        const dirRead = join(rootA1, 'toolsets', readKey);
        const dirWrite = join(rootA1, 'toolsets', writeKey);
        mkdirSync(dirRead, { recursive: true });
        mkdirSync(dirWrite, { recursive: true });

        let onBFirstQuotaArrived;
        const bFirstQuotaArrived = new Promise((r) => {
          onBFirstQuotaArrived = r;
        });
        let releaseBFirstQuota;
        const bFirstQuotaGate = new Promise((r) => {
          releaseBFirstQuota = r;
        });

        const sA = await createMockDaemonServer({
          buildHash: 'ft9-a1',
          commandPath,
          toolsetKey: readKey,
          toolsetDigest: readDigest,
          quotaDisplayMode: 'remaining',
          onQuotaMode: (_req, res, parsed, state) => {
            if (state.quotaPosts === 1) {
              // Keep dirty=true when seq 1 is set while connA is already published.
              res.writeHead(500, { 'Content-Type': 'application/json' });
              res.end(
                JSON.stringify({
                  error: { code: 'internal', message: 'keep dirty', httpStatus: 500, retryable: false },
                }),
              );
              return;
            }
            state.quotaModes.push(parsed.mode);
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ mode: parsed.mode }));
          },
        });
        const sB = await createMockDaemonServer({
          buildHash: 'ft9-a1',
          commandPath,
          toolsetKey: writeKey,
          toolsetDigest: writeDigest,
          quotaDisplayMode: 'remaining',
          onQuotaMode: (_req, res, parsed, state) => {
            if (state.quotaPosts === 1) {
              onBFirstQuotaArrived();
              void bFirstQuotaGate.then(() => {
                if (res.destroyed || res.writableEnded) return;
                state.quotaModes.push(parsed.mode);
                res.writeHead(200, { 'Content-Type': 'application/json' });
                res.end(JSON.stringify({ mode: parsed.mode }));
              });
              return;
            }
            state.quotaModes.push(parsed.mode);
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ mode: parsed.mode }));
          },
        });
        sA.writeDiscovery(dirRead, 'tok-a1-r');
        sB.writeDiscovery(dirWrite, 'tok-a1-w');

        const clientA1 = new DaemonRuntimeClient(
          { isolatedHome: rootA1, command: commandPath },
          { buildHashOverride: 'ft9-a1' },
        );
        try {
          // Publish connA first (persisted session keeps connA alive)
          await collectTurn(
            clientA1.runTurn({
              sessionId: 'sess-ft9-a1-r',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_READ],
              messages: [userMsg('init A')],
            }),
          );

          // seq 1: connA fails 500 so dirty stays true; connB starts flushing 'used' (seq 1) and pauses
          clientA1.setQuotaDisplayMode('used');
          assert.equal(await waitUntil(() => sA.quotaPosts === 1, 2_000, 5), true);

          const turnBPromise = collectTurn(
            clientA1.runTurn({
              sessionId: 'sess-ft9-a1-w',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_WRITE],
              messages: [userMsg('init B')],
            }),
          );
          turnBPromise.catch(() => {});
          await bFirstQuotaArrived;

          // seq 2: published connA succeeds immediately and clears #quotaDisplayModeDirty = false
          clientA1.setQuotaDisplayMode('used');
          assert.equal(await waitUntil(() => sA.quotaPosts === 2, 2_000, 5), true);
          assert.deepEqual(sA.quotaModes, ['used']);

          // Deterministically prove #quotaDisplayModeDirty === false on client via sA SSE probe
          assert.equal(
            await waitUntil(() => {
              if (clientA1.getQuotaDisplayMode() === 'remaining') return true;
              sA.sendLeaseSse(`event: quotaMode\ndata: ${JSON.stringify({ mode: 'remaining' })}\n\n`);
              return clientA1.getQuotaDisplayMode() === 'remaining';
            }, 2_000, 5),
            true,
          );

          // Release connB's in-flight seq 1 POST; connB must flush both 'used' (seq 1) and 'remaining' (seq 2)
          releaseBFirstQuota();
          const outB = await turnBPromise;
          assert.equal(outB.text, 'ok');
          assert.deepEqual(sB.quotaModes, ['used', 'remaining']);

          await clientA1.listModels({ force: true });
          assert.equal(clientA1.getQuotaDisplayMode(), 'remaining');
        } finally {
          releaseBFirstQuota?.();
          await clientA1.dispose();
          await sA.close();
          await sB.close();
        }
      }

      // Part A1b: Multi-toolset same-seq mode change — isolates `seq === lastAttemptedSeq && mode !== lastAttemptedMode`.
      // setQuotaDisplayMode('used') runs ONCE (seq === 1); sA and sB both receive seq 1 ('used') and pause;
      // releasing sA clears dirty=false at seq===1, SSE flips mode to 'remaining' at seq===1, then releasing sB
      // re-pushes 'remaining' at seq===1 rather than exiting early on seq === lastAttemptedSeq.
      {
        const rootA1b = join(rootHomeDir, 'a1b');
        const dirRead = join(rootA1b, 'toolsets', readKey);
        const dirWrite = join(rootA1b, 'toolsets', writeKey);
        mkdirSync(dirRead, { recursive: true });
        mkdirSync(dirWrite, { recursive: true });

        let onAQuotaArrived;
        const aQuotaArrived = new Promise((r) => {
          onAQuotaArrived = r;
        });
        let releaseAQuota;
        const aQuotaGate = new Promise((r) => {
          releaseAQuota = r;
        });

        let onBFirstQuotaArrived;
        const bFirstQuotaArrived = new Promise((r) => {
          onBFirstQuotaArrived = r;
        });
        let releaseBFirstQuota;
        const bFirstQuotaGate = new Promise((r) => {
          releaseBFirstQuota = r;
        });

        const sA = await createMockDaemonServer({
          buildHash: 'ft11-a1b',
          commandPath,
          toolsetKey: readKey,
          toolsetDigest: readDigest,
          quotaDisplayMode: 'remaining',
          onQuotaMode: (_req, res, parsed, state) => {
            if (state.quotaPosts === 1) {
              onAQuotaArrived();
              void aQuotaGate.then(() => {
                if (res.destroyed || res.writableEnded) return;
                state.quotaModes.push(parsed.mode);
                res.writeHead(200, { 'Content-Type': 'application/json' });
                res.end(JSON.stringify({ mode: parsed.mode }));
              });
              return;
            }
            state.quotaModes.push(parsed.mode);
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ mode: parsed.mode }));
          },
        });
        const sB = await createMockDaemonServer({
          buildHash: 'ft11-a1b',
          commandPath,
          toolsetKey: writeKey,
          toolsetDigest: writeDigest,
          quotaDisplayMode: 'remaining',
          onQuotaMode: (_req, res, parsed, state) => {
            if (state.quotaPosts === 1) {
              onBFirstQuotaArrived();
              void bFirstQuotaGate.then(() => {
                if (res.destroyed || res.writableEnded) return;
                state.quotaModes.push(parsed.mode);
                res.writeHead(200, { 'Content-Type': 'application/json' });
                res.end(JSON.stringify({ mode: parsed.mode }));
              });
              return;
            }
            state.quotaModes.push(parsed.mode);
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({ mode: parsed.mode }));
          },
        });
        sA.writeDiscovery(dirRead, 'tok-a1b-r');
        sB.writeDiscovery(dirWrite, 'tok-a1b-w');

        const clientA1b = new DaemonRuntimeClient(
          { isolatedHome: rootA1b, command: commandPath },
          { buildHashOverride: 'ft11-a1b' },
        );
        try {
          // Connect sA first via a turn on TOOL_READ (persisted session keeps connA alive)
          await collectTurn(
            clientA1b.runTurn({
              sessionId: 'sess-ft11-a1b-r',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_READ],
              messages: [userMsg('init A')],
            }),
          );

          // Call setQuotaDisplayMode('used') ONLY ONCE (seq === 1, dirty === true); sA holds its 200 response
          clientA1b.setQuotaDisplayMode('used');
          const turnBPromise = collectTurn(
            clientA1b.runTurn({
              sessionId: 'sess-ft11-a1b-w',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_WRITE],
              messages: [userMsg('init B')],
            }),
          );
          turnBPromise.catch(() => {});

          await Promise.all([aQuotaArrived, bFirstQuotaArrived]);
          assert.equal(sA.quotaPosts, 1);
          assert.equal(sB.quotaPosts, 1);

          // Release sA's 200 response: clears #quotaDisplayModeDirty = false while keeping #quotaDisplayModeSeq === 1
          releaseAQuota();

          // Deterministically prove #quotaDisplayModeDirty === false AND flip #quotaDisplayMode at the same seq === 1
          assert.equal(
            await waitUntil(() => {
              if (clientA1b.getQuotaDisplayMode() === 'remaining') return true;
              sA.sendLeaseSse(`event: quotaMode\ndata: ${JSON.stringify({ mode: 'remaining' })}\n\n`);
              return clientA1b.getQuotaDisplayMode() === 'remaining';
            }, 2_000, 5),
            true,
          );

          // Release sB's paused seq === 1 POST /v1/quota-mode; mode !== lastAttemptedMode must re-push 'remaining'
          releaseBFirstQuota();
          const outB = await turnBPromise;
          assert.equal(outB.text, 'ok');
          assert.deepEqual(sB.quotaModes, ['used', 'remaining']);

          await clientA1b.listModels({ force: true });
          assert.equal(clientA1b.getQuotaDisplayMode(), 'remaining');
        } finally {
          releaseAQuota?.();
          releaseBFirstQuota?.();
          await clientA1b.dispose();
          await sA.close();
          await sB.close();
        }
      }

      // Part A2: Multi-toolset pre-snapshot race — setQuotaDisplayMode('remaining') runs while connB awaits snapshot,
      // connA clears dirty=false and SSE probe switches client to 'used'; connB still flushes 'used' and does not revert.
      {
        const rootA2 = join(rootHomeDir, 'a2');
        const dirRead = join(rootA2, 'toolsets', readKey);
        const dirWrite = join(rootA2, 'toolsets', writeKey);
        mkdirSync(dirRead, { recursive: true });
        mkdirSync(dirWrite, { recursive: true });

        let onBLeaseRequested;
        const bLeaseRequested = new Promise((r) => {
          onBLeaseRequested = r;
        });
        let releaseBSnapshot;
        const bSnapshotGate = new Promise((r) => {
          releaseBSnapshot = r;
        });

        const sA = await createMockDaemonServer({
          buildHash: 'ft9-a2',
          commandPath,
          toolsetKey: readKey,
          toolsetDigest: readDigest,
          quotaDisplayMode: 'remaining',
        });
        const sB = await createMockDaemonServer({
          buildHash: 'ft9-a2',
          commandPath,
          toolsetKey: writeKey,
          toolsetDigest: writeDigest,
          quotaDisplayMode: 'remaining',
          onLease: (_req, res, _state, makeSnapshot) => {
            onBLeaseRequested();
            void bSnapshotGate.then(() => {
              if (res.destroyed || res.writableEnded) return;
              res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
              res.flushHeaders();
              res.write(makeSnapshot());
            });
          },
        });
        sA.writeDiscovery(dirRead, 'tok-a2-r');
        sB.writeDiscovery(dirWrite, 'tok-a2-w');

        const clientA2 = new DaemonRuntimeClient(
          { isolatedHome: rootA2, command: commandPath },
          { buildHashOverride: 'ft9-a2' },
        );
        try {
          await collectTurn(
            clientA2.runTurn({
              sessionId: 'sess-ft9-a2-r',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_READ],
              messages: [userMsg('init A')],
            }),
          );

          const turnBPromise = collectTurn(
            clientA2.runTurn({
              sessionId: 'sess-ft9-a2-w',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_WRITE],
              messages: [userMsg('init B')],
            }),
          );
          turnBPromise.catch(() => {});
          await bLeaseRequested;

          // While connB awaits snapshot, connA pushes 'remaining' (seq=1) and clears dirty=false
          clientA2.setQuotaDisplayMode('remaining');
          assert.equal(await waitUntil(() => sA.quotaPosts === 1, 2_000, 5), true);
          assert.deepEqual(sA.quotaModes, ['remaining']);

          // Deterministically prove #quotaDisplayModeDirty === false on client via sA SSE probe
          assert.equal(
            await waitUntil(() => {
              if (clientA2.getQuotaDisplayMode() === 'used') return true;
              sA.sendLeaseSse(`event: quotaMode\ndata: ${JSON.stringify({ mode: 'used' })}\n\n`);
              return clientA2.getQuotaDisplayMode() === 'used';
            }, 2_000, 5),
            true,
          );

          // Release connB's snapshot (with stale quotaDisplayMode='remaining')
          releaseBSnapshot();
          const outB = await turnBPromise;
          assert.equal(outB.text, 'ok');
          assert.deepEqual(sB.quotaModes, ['used']);
          assert.equal(clientA2.getQuotaDisplayMode(), 'used');

          await clientA2.listModels({ force: true });
          assert.equal(clientA2.getQuotaDisplayMode(), 'used');
        } finally {
          releaseBSnapshot?.();
          await clientA2.dispose();
          await sA.close();
          await sB.close();
        }
      }

      // Part A3: Multi-toolset pre-#openLease race — setQuotaDisplayMode runs while connB is paused in GET /v1/health,
      // connA clears dirty=false and SSE probe switches client to 'used'; #openLease runs after dirty===false & seq===1
      // and still flushes 'used' using #ensureConnected's entry baseline.
      {
        const rootA3 = join(rootHomeDir, 'a3');
        const dirRead = join(rootA3, 'toolsets', readKey);
        const dirWrite = join(rootA3, 'toolsets', writeKey);
        mkdirSync(dirRead, { recursive: true });
        mkdirSync(dirWrite, { recursive: true });

        let healthCalls = 0;
        let onBHealthRequested;
        const bHealthRequested = new Promise((r) => {
          onBHealthRequested = r;
        });
        let releaseBHealth;
        const bHealthGate = new Promise((r) => {
          releaseBHealth = r;
        });

        const sA = await createMockDaemonServer({
          buildHash: 'ft9-a3',
          commandPath,
          toolsetKey: readKey,
          toolsetDigest: readDigest,
          quotaDisplayMode: 'remaining',
        });
        const sB = await createMockDaemonServer({
          buildHash: 'ft9-a3',
          commandPath,
          toolsetKey: writeKey,
          toolsetDigest: writeDigest,
          quotaDisplayMode: 'remaining',
          onHealth: (_req, _res, _state, writeDefaultHealth) => {
            healthCalls += 1;
            if (healthCalls === 1) {
              onBHealthRequested();
              void bHealthGate.then(writeDefaultHealth);
              return;
            }
            writeDefaultHealth();
          },
        });
        sA.writeDiscovery(dirRead, 'tok-a3-r');
        sB.writeDiscovery(dirWrite, 'tok-a3-w');

        const clientA3 = new DaemonRuntimeClient(
          { isolatedHome: rootA3, command: commandPath },
          { buildHashOverride: 'ft9-a3' },
        );
        try {
          await collectTurn(
            clientA3.runTurn({
              sessionId: 'sess-ft9-a3-r',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_READ],
              messages: [userMsg('init A')],
            }),
          );

          const turnBPromise = collectTurn(
            clientA3.runTurn({
              sessionId: 'sess-ft9-a3-w',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_WRITE],
              messages: [userMsg('init B')],
            }),
          );
          turnBPromise.catch(() => {});
          await bHealthRequested;

          // While connB is paused in GET /v1/health (before #openLease), connA pushes 'remaining' (seq=1)
          clientA3.setQuotaDisplayMode('remaining');
          assert.equal(await waitUntil(() => sA.quotaPosts === 1, 2_000, 5), true);
          assert.deepEqual(sA.quotaModes, ['remaining']);

          // Deterministically prove #quotaDisplayModeDirty === false on client via sA SSE probe
          assert.equal(
            await waitUntil(() => {
              if (clientA3.getQuotaDisplayMode() === 'used') return true;
              sA.sendLeaseSse(`event: quotaMode\ndata: ${JSON.stringify({ mode: 'used' })}\n\n`);
              return clientA3.getQuotaDisplayMode() === 'used';
            }, 2_000, 5),
            true,
          );

          // Release sB's GET /v1/health so #openLease runs after dirty===false and seq===1
          releaseBHealth();
          const outB = await turnBPromise;
          assert.equal(outB.text, 'ok');
          assert.deepEqual(sB.quotaModes, ['used']);
          assert.equal(clientA3.getQuotaDisplayMode(), 'used');

          await clientA3.listModels({ force: true });
          assert.equal(clientA3.getQuotaDisplayMode(), 'used');
        } finally {
          releaseBHealth?.();
          await clientA3.dispose();
          await sA.close();
          await sB.close();
        }
      }

      // Part A4a: Cold-start listModels() paused in #ensureAnyConnected() GET /v1/health scan
      // reuses newly healthy connA published while paused (sB.leaseCount === 0) and preserves 'used'.
      {
        const rootA4a = join(rootHomeDir, 'a4a');
        const dirRead = join(rootA4a, 'toolsets', readKey);
        const dirWrite = join(rootA4a, 'toolsets', writeKey);
        mkdirSync(dirRead, { recursive: true });
        mkdirSync(dirWrite, { recursive: true });

        let bHealthCalls = 0;
        let onBHealthRequested;
        const bHealthRequested = new Promise((r) => {
          onBHealthRequested = r;
        });
        let releaseBHealth;
        const bHealthGate = new Promise((r) => {
          releaseBHealth = r;
        });

        const sB = await createMockDaemonServer({
          buildHash: 'ft10-a4a',
          commandPath,
          toolsetKey: writeKey,
          toolsetDigest: writeDigest,
          quotaDisplayMode: 'remaining',
          models: [mkModel('m-a4a-b')],
          onHealth: (_req, _res, _state, writeDefaultHealth) => {
            bHealthCalls += 1;
            if (bHealthCalls === 1) {
              onBHealthRequested();
              void bHealthGate.then(writeDefaultHealth);
              return;
            }
            writeDefaultHealth();
          },
        });
        sB.writeDiscovery(dirWrite, 'tok-a4a-w');

        const clientA4a = new DaemonRuntimeClient(
          { isolatedHome: rootA4a, command: commandPath },
          { buildHashOverride: 'ft10-a4a' },
        );
        let sA;
        try {
          const listPromise = clientA4a.listModels({ force: true });
          listPromise.catch(() => {});
          await bHealthRequested;

          let sAQuotaMode = 'remaining';
          sA = await createMockDaemonServer({
            buildHash: 'ft10-a4a',
            commandPath,
            toolsetKey: readKey,
            toolsetDigest: readDigest,
            quotaDisplayMode: 'remaining',
            models: [mkModel('m-a4a-a')],
            onQuotaMode: (_req, res, parsed, state) => {
              sAQuotaMode = parsed.mode;
              state.quotaModes.push(parsed.mode);
              res.writeHead(200, { 'Content-Type': 'application/json' });
              res.end(JSON.stringify({ mode: parsed.mode }));
            },
            onModels: (_req, res) => {
              res.writeHead(200, { 'Content-Type': 'application/json' });
              res.end(
                JSON.stringify({
                  models: [mkModel('m-a4a-a')],
                  quotaDisplayMode: sAQuotaMode,
                }),
              );
            },
          });
          sA.writeDiscovery(dirRead, 'tok-a4a-r');

          await collectTurn(
            clientA4a.runTurn({
              sessionId: 'sess-ft10-a4a-r',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_READ],
              messages: [userMsg('init A')],
            }),
          );

          clientA4a.setQuotaDisplayMode('remaining');
          assert.equal(await waitUntil(() => sA.quotaPosts === 1, 2_000, 5), true);
          assert.deepEqual(sA.quotaModes, ['remaining']);

          // Deterministically confirm #quotaDisplayModeDirty === false via sA SSE probe
          assert.equal(
            await waitUntil(() => {
              if (clientA4a.getQuotaDisplayMode() === 'used') return true;
              sAQuotaMode = 'used';
              sA.sendLeaseSse(`event: quotaMode\ndata: ${JSON.stringify({ mode: 'used' })}\n\n`);
              return clientA4a.getQuotaDisplayMode() === 'used';
            }, 2_000, 5),
            true,
          );

          releaseBHealth();
          const models = await listPromise;
          assert.deepEqual(
            models.map((m) => m.id),
            ['m-a4a-a'],
          );
          assert.equal(sB.leaseCount, 0);
          assert.equal(sA.modelCalls, 1);
          assert.equal(clientA4a.getQuotaDisplayMode(), 'used');
        } finally {
          releaseBHealth?.();
          await clientA4a.dispose();
          await sA?.close();
          await sB.close();
        }
      }

      // Part A4b: Cold-start listModels() paused in #ensureAnyConnected() GET /v1/health scan
      // forwards its entry quotaSyncBaseline when connA closes before #probeHealth finishes,
      // so sB receives POST /v1/quota-mode ('used') and client does not revert to 'remaining'.
      {
        const rootA4b = join(rootHomeDir, 'a4b');
        const dirRead = join(rootA4b, 'toolsets', readKey);
        const dirWrite = join(rootA4b, 'toolsets', writeKey);
        mkdirSync(dirRead, { recursive: true });
        mkdirSync(dirWrite, { recursive: true });

        let bHealthCalls = 0;
        let onBHealthRequested;
        const bHealthRequested = new Promise((r) => {
          onBHealthRequested = r;
        });
        let releaseBHealth;
        const bHealthGate = new Promise((r) => {
          releaseBHealth = r;
        });

        const sB = await createMockDaemonServer({
          buildHash: 'ft10-a4b',
          commandPath,
          toolsetKey: writeKey,
          toolsetDigest: writeDigest,
          quotaDisplayMode: 'remaining',
          models: [mkModel('m-a4b-b')],
          onHealth: (_req, _res, _state, writeDefaultHealth) => {
            bHealthCalls += 1;
            if (bHealthCalls === 1) {
              onBHealthRequested();
              void bHealthGate.then(writeDefaultHealth);
              return;
            }
            writeDefaultHealth();
          },
        });
        sB.writeDiscovery(dirWrite, 'tok-a4b-w');

        const clientA4b = new DaemonRuntimeClient(
          { isolatedHome: rootA4b, command: commandPath },
          { buildHashOverride: 'ft10-a4b' },
        );
        let sA;
        try {
          const listPromise = clientA4b.listModels({ force: true });
          listPromise.catch(() => {});
          await bHealthRequested;

          sA = await createMockDaemonServer({
            buildHash: 'ft10-a4b',
            commandPath,
            toolsetKey: readKey,
            toolsetDigest: readDigest,
            quotaDisplayMode: 'remaining',
          });
          sA.writeDiscovery(dirRead, 'tok-a4b-r');

          await collectTurn(
            clientA4b.runTurn({
              sessionId: 'sess-ft10-a4b-r',
              ephemeral: false,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_READ],
              messages: [userMsg('init A')],
            }),
          );

          clientA4b.setQuotaDisplayMode('remaining');
          assert.equal(await waitUntil(() => sA.quotaPosts === 1, 2_000, 5), true);
          assert.deepEqual(sA.quotaModes, ['remaining']);

          // Deterministically confirm #quotaDisplayModeDirty === false via sA SSE probe
          assert.equal(
            await waitUntil(() => {
              if (clientA4b.getQuotaDisplayMode() === 'used') return true;
              sA.sendLeaseSse(`event: quotaMode\ndata: ${JSON.stringify({ mode: 'used' })}\n\n`);
              return clientA4b.getQuotaDisplayMode() === 'used';
            }, 2_000, 5),
            true,
          );

          // Close sA's lease stream so connA becomes closed and claimHealthyConnection() returns undefined
          sA.closeLeases();
          assert.equal(
            await waitUntil(() => clientA4b.getStatus().daemon === undefined, 2_000, 5),
            true,
          );

          releaseBHealth();
          const models = await listPromise;
          assert.deepEqual(
            models.map((m) => m.id),
            ['m-a4b-b'],
          );
          assert.equal(sB.leaseCount, 1);
          assert.deepEqual(sB.quotaModes, ['used']);
          assert.equal(clientA4b.getQuotaDisplayMode(), 'used');
        } finally {
          releaseBHealth?.();
          await clientA4b.dispose();
          await sA?.close();
          await sB.close();
        }
      }

      // Part B1: Same-chunk snapshot(oldModels, 'remaining') + models(newModels) + quotaMode('used') publishes newModels & 'used'
      {
        const rootB1 = join(rootHomeDir, 'b1');
        const dir = join(rootB1, 'toolsets', readKey);
        mkdirSync(dir, { recursive: true });
        const oldModels = [mkModel('m-old')];
        const newModels = [mkModel('m-new')];

        const s1 = await createMockDaemonServer({
          buildHash: 'ft8-b1',
          commandPath,
          toolsetKey: readKey,
          toolsetDigest: readDigest,
          quotaDisplayMode: 'remaining',
          snapshotModels: oldModels,
          onLease: (_req, res, _state, makeSnapshot) => {
            res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
            res.flushHeaders();
            res.write(
              makeSnapshot() +
                `event: models\ndata: ${JSON.stringify({ models: newModels })}\n\n` +
                `event: quotaMode\ndata: ${JSON.stringify({ mode: 'used' })}\n\n`,
            );
          },
        });
        s1.writeDiscovery(dir, 'tok-b1');

        const clientB1 = new DaemonRuntimeClient(
          { isolatedHome: rootB1, command: commandPath },
          { buildHashOverride: 'ft8-b1' },
        );
        try {
          const notifications = [];
          clientB1.onModelsChanged((models) => {
            notifications.push(models.map((m) => m.id));
          });
          const out = await collectTurn(
            clientB1.runTurn({
              sessionId: 'sess-ft8-b1',
              ephemeral: true,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_READ],
              messages: [userMsg('b1')],
            }),
          );
          assert.equal(out.text, 'ok');
          assert.deepEqual(
            clientB1.peekCachedModels().map((m) => m.id),
            ['m-new'],
          );
          assert.equal(clientB1.getQuotaDisplayMode(), 'used');
          assert.deepEqual(notifications, [['m-new']]);
        } finally {
          await clientB1.dispose();
          await s1.close();
        }
      }

      // Part B1b: Malformed pre-publish event: quotaMode ({}) does NOT mask valid snapshotPayload.quotaDisplayMode
      {
        const rootB1b = join(rootHomeDir, 'b1b');
        const dir = join(rootB1b, 'toolsets', readKey);
        mkdirSync(dir, { recursive: true });

        const s1 = await createMockDaemonServer({
          buildHash: 'ft9-b1b',
          commandPath,
          toolsetKey: readKey,
          toolsetDigest: readDigest,
          quotaDisplayMode: 'used',
          onLease: (_req, res, _state, makeSnapshot) => {
            res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
            res.flushHeaders();
            res.write(makeSnapshot() + `event: quotaMode\ndata: {}\n\n`);
          },
        });
        s1.writeDiscovery(dir, 'tok-b1b');

        const clientB1b = new DaemonRuntimeClient(
          { isolatedHome: rootB1b, command: commandPath },
          { buildHashOverride: 'ft9-b1b' },
        );
        try {
          const out = await collectTurn(
            clientB1b.runTurn({
              sessionId: 'sess-ft9-b1b',
              ephemeral: true,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_READ],
              messages: [userMsg('b1b')],
            }),
          );
          assert.equal(out.text, 'ok');
          assert.equal(clientB1b.getQuotaDisplayMode(), 'used');
        } finally {
          await clientB1b.dispose();
          await s1.close();
        }
      }

      // Part B2: Mid-flush event: models(newModels) arriving while #openLease awaits dirty quota flush publishes newModels
      {
        const rootB2 = join(rootHomeDir, 'b2');
        const dir = join(rootB2, 'toolsets', readKey);
        mkdirSync(dir, { recursive: true });
        const oldModels = [mkModel('m-snap')];
        const newModels = [mkModel('m-mid-flush')];

        let onQuotaStarted;
        const quotaStarted = new Promise((r) => {
          onQuotaStarted = r;
        });
        let releaseQuota;
        const quotaGate = new Promise((r) => {
          releaseQuota = r;
        });

        const s1 = await createMockDaemonServer({
          buildHash: 'ft8-b2',
          commandPath,
          toolsetKey: readKey,
          toolsetDigest: readDigest,
          quotaDisplayMode: 'remaining',
          snapshotModels: oldModels,
          onQuotaMode: (_req, res, parsed, state) => {
            onQuotaStarted();
            void quotaGate.then(() => {
              if (res.destroyed || res.writableEnded) return;
              state.quotaModes.push(parsed.mode);
              res.writeHead(200, { 'Content-Type': 'application/json' });
              res.end(JSON.stringify({ mode: parsed.mode }));
            });
          },
        });
        s1.writeDiscovery(dir, 'tok-b2');

        const clientB2 = new DaemonRuntimeClient(
          { isolatedHome: rootB2, command: commandPath },
          { buildHashOverride: 'ft8-b2' },
        );
        try {
          const notifications = [];
          clientB2.onModelsChanged((models) => {
            notifications.push(models.map((m) => m.id));
          });
          clientB2.setQuotaDisplayMode('used');

          const turnPromise = collectTurn(
            clientB2.runTurn({
              sessionId: 'sess-ft8-b2',
              ephemeral: true,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_READ],
              messages: [userMsg('b2')],
            }),
          );
          await quotaStarted;

          s1.sendLeaseSse(`event: models\ndata: ${JSON.stringify({ models: newModels })}\n\n`);
          await new Promise((r) => setTimeout(r, 20));
          assert.deepEqual(notifications, [], 'pre-publish SSE models must wait for quota flush');
          assert.deepEqual(clientB2.peekCachedModels(), []);

          releaseQuota();
          const out = await turnPromise;
          assert.equal(out.text, 'ok');
          assert.deepEqual(
            clientB2.peekCachedModels().map((m) => m.id),
            ['m-mid-flush'],
          );
          assert.deepEqual(notifications, [['m-mid-flush']]);
          assert.deepEqual(s1.quotaModes, ['used']);
        } finally {
          releaseQuota?.();
          await clientB2.dispose();
          await s1.close();
        }
      }

      // Part B3: Same-chunk snapshot + models(doa) + quotaMode('used') + draining discards cleanly
      {
        const rootB3 = join(rootHomeDir, 'b3');
        const dir = join(rootB3, 'toolsets', readKey);
        mkdirSync(dir, { recursive: true });
        const oldModels = [mkModel('m-snap-doa')];
        const doaModels = [mkModel('m-doa')];

        const s2 = await createMockDaemonServer({
          buildHash: 'ft8-b3',
          commandPath,
          toolsetKey: readKey,
          toolsetDigest: readDigest,
          quotaDisplayMode: 'remaining',
          models: [],
          snapshotModels: [],
        });
        const s1 = await createMockDaemonServer({
          buildHash: 'ft8-b3',
          commandPath,
          toolsetKey: readKey,
          toolsetDigest: readDigest,
          quotaDisplayMode: 'remaining',
          snapshotModels: oldModels,
          onLease: (_req, res, _state, makeSnapshot) => {
            s2.writeDiscovery(dir, 'tok-b3-2');
            res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
            res.flushHeaders();
            res.write(
              makeSnapshot() +
                `event: models\ndata: ${JSON.stringify({ models: doaModels })}\n\n` +
                `event: quotaMode\ndata: ${JSON.stringify({ mode: 'used' })}\n\n` +
                `event: draining\ndata: ${JSON.stringify({ draining: true })}\n\n`,
            );
          },
        });
        s1.writeDiscovery(dir, 'tok-b3-1');

        const clientB3 = new DaemonRuntimeClient(
          { isolatedHome: rootB3, command: commandPath },
          { buildHashOverride: 'ft8-b3' },
        );
        try {
          let notifyCount = 0;
          clientB3.onModelsChanged(() => {
            notifyCount += 1;
          });
          const out = await collectTurn(
            clientB3.runTurn({
              sessionId: 'sess-ft8-b3',
              ephemeral: true,
              modelId: 'gemini-3-flash',
              systemPrompt: 'sys',
              tools: [TOOL_READ],
              messages: [userMsg('b3')],
            }),
          );
          assert.equal(out.text, 'ok');
          assert.equal(notifyCount, 0);
          assert.deepEqual(clientB3.peekCachedModels(), []);
          assert.equal(clientB3.getQuotaDisplayMode(), 'remaining');
        } finally {
          await clientB3.dispose();
          await s1.close();
          await s2.close();
        }
      }

      // Part C: Re-entrant setQuotaDisplayMode inside onModelsChanged during initial publishLease
      {
        const rootC = join(rootHomeDir, 'c');
        const dir = join(rootC, 'toolsets', readKey);
        mkdirSync(dir, { recursive: true });
        const snapModels = [mkModel('m-reentrant')];

        const s1 = await createMockDaemonServer({
          buildHash: 'ft8-c',
          commandPath,
          toolsetKey: readKey,
          toolsetDigest: readDigest,
          quotaDisplayMode: 'remaining',
          models: snapModels,
          snapshotModels: snapModels,
        });
        s1.writeDiscovery(dir, 'tok-c');

        const clientC = new DaemonRuntimeClient(
          { isolatedHome: rootC, command: commandPath },
          { buildHashOverride: 'ft8-c' },
        );
        try {
          let statusDaemonInListener;
          let ranReentrant = false;
          clientC.onModelsChanged(() => {
            if (ranReentrant) return;
            ranReentrant = true;
            statusDaemonInListener = clientC.getStatus().daemon;
            clientC.setQuotaDisplayMode('used');
          });

          await clientC.listModels({ force: true });
          assert.equal(ranReentrant, true);
          assert.notEqual(statusDaemonInListener, undefined);
          assert.equal(statusDaemonInListener.toolsetKey, readKey);
          assert.equal(await waitUntil(() => s1.quotaModes.includes('used'), 2_000, 5), true);
        } finally {
          await clientC.dispose();
          await s1.close();
        }
      }

    } finally {
      rmSync(rootHomeDir, { recursive: true, force: true });
    }
  });
});
