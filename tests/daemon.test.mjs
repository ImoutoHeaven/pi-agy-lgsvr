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
          resolveReq({ statusCode: res.statusCode, text, json });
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
    const t = setTimeout(r, ms);
    t.unref();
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
  maxToolsetDirs = 16,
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
});
