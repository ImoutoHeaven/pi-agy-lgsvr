import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs';
import * as net from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { ConnectClient } from '../src/connect-client.ts';
import { allocateEphemeralPort, startLanguageServer } from '../src/server-process.ts';
import { LgsvrError, REQUIRED_MOD_NAMES } from '../src/types.ts';

const MZ_STUB = Buffer.from([0x4d, 0x5a, 0x90, 0x00, 0x03, 0x00]);

const FAKE_SERVER_SCRIPT = `
import { appendFileSync, readFileSync, writeFileSync } from 'node:fs';
import * as http from 'node:http';
import { join } from 'node:path';

const REQUIRED_MODS = ${JSON.stringify(REQUIRED_MOD_NAMES)};
const argv = process.argv.slice(2);

function getArg(flag) {
  const idx = argv.indexOf(flag);
  return idx >= 0 && idx + 1 < argv.length ? argv[idx + 1] : undefined;
}

const port = Number(getArg('--http_server_port'));
const csrfToken = getArg('--csrf_token') ?? '';
const geminiDir = getArg('--gemini_dir') ?? '';
const modsDir = process.env.FAKE_MODS_DIR ?? '';
const logMode = process.env.FAKE_LOG_MODE ?? 'ok';
const authValid = process.env.FAKE_AUTH_VALID !== '0';
const dumpPath = process.env.FAKE_DUMP_PATH ?? '';

if (dumpPath) {
  let mcpConfig = null;
  try {
    mcpConfig = JSON.parse(readFileSync(join(geminiDir, 'antigravity', 'mcp_config.json'), 'utf8'));
  } catch {
    mcpConfig = null;
  }
  const envSnapshot = {};
  for (const key of [
    'AGY_DOORSTOP_LOG',
    'GEMINI_API_KEY',
    'gemini_api_key',
    'GOOGLE_API_KEY',
    'GEMINI_HOME',
    'ELECTRON_RUN_AS_NODE',
    'CHROME_CRASHPAD_PIPE_NAME',
  ]) {
    if (Object.prototype.hasOwnProperty.call(process.env, key)) {
      envSnapshot[key] = process.env[key];
    }
  }
  writeFileSync(
    dumpPath,
    JSON.stringify({ pid: process.pid, argv, env: envSnapshot, mcpConfig }, null, 2),
    'utf8',
  );
}

function writeDoorstopLog() {
  if (!modsDir) return;
  const logPath = join(modsDir, 'doorstop.log');
  if (logMode === 'ok') {
    const lines = REQUIRED_MODS.map(
      (name, idx) => \`[pid=\${process.pid}] [OK] \${name} (1 patch applied, first=0x\${(0x1000 + idx).toString(16)})\`,
    ).join('\\r\\n') + '\\r\\n';
    appendFileSync(logPath, lines, 'utf8');
  } else if (logMode === 'missing_one') {
    const lines = REQUIRED_MODS.slice(0, -1).map(
      (name) => \`[pid=\${process.pid}] [OK] \${name} (1 patch applied)\`,
    ).join('\\r\\n') + '\\r\\n';
    appendFileSync(logPath, lines, 'utf8');
  } else if (logMode === 'error') {
    const lines =
      REQUIRED_MODS.map((name) => \`[pid=\${process.pid}] [OK] \${name} (1 patch applied)\`).join('\\r\\n') +
      \`\\r\\n[pid=\${process.pid}] [ERROR] no-builtin-tools failed to patch\\r\\n\`;
    appendFileSync(logPath, lines, 'utf8');
  } else if (logMode === 'old_pid_only') {
    const fakeOldPid = process.pid + 99999;
    const lines = REQUIRED_MODS.map(
      (name) => \`[pid=\${fakeOldPid}] [OK] \${name} (1 patch applied)\`,
    ).join('\\r\\n') + '\\r\\n';
    appendFileSync(logPath, lines, 'utf8');
  }
}

const server = http.createServer((req, res) => {
  if (req.method === 'POST' && req.url === '/__crash') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end('{}');
    setTimeout(() => process.exit(42), 20);
    return;
  }

  if (req.method === 'POST' && req.url === '/exa.language_server_pb.LanguageServerService/GetAuthStatus') {
    const reqCsrf = req.headers['x-codeium-csrf-token'];
    if (reqCsrf !== csrfToken) {
      res.writeHead(401, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ code: 'unauthenticated', message: 'invalid csrf token' }));
      return;
    }
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ authResult: { hasValidAuth: authValid } }));
    return;
  }

  res.writeHead(404, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify({ code: 'not_found', message: 'unknown rpc' }));
});

server.on('error', (err) => {
  process.stderr.write(\`bind error: \${err.code ?? err.message}\\n\`);
  process.exit(1);
});

server.listen(port, '127.0.0.1', () => {
  writeDoorstopLog();
});
`;

function makeModJson(name) {
  return JSON.stringify(
    {
      name,
      enabled: true,
      patches: [
        {
          symbol: `example/${name}.Func`,
          match_mode: 'offset',
          offset: 0,
          expected: '48 83 ec 28',
          patch: '31 c0 c3 90',
        },
      ],
    },
    null,
    2,
  );
}

function createValidStage() {
  const root = mkdtempSync(join(tmpdir(), 'pi-agy-lgsvr-sp-'));
  const binDir = join(root, 'bin');
  const modsDir = join(binDir, 'lgsvr-mods');
  mkdirSync(modsDir, { recursive: true });

  writeFileSync(join(binDir, 'language_server.exe'), MZ_STUB);
  writeFileSync(join(binDir, 'dbghelp.dll'), MZ_STUB);

  for (const modName of REQUIRED_MOD_NAMES) {
    writeFileSync(join(modsDir, `${modName}.json`), makeModJson(modName), 'utf8');
  }

  const fakeScriptPath = join(root, 'fake-lgsvr-proc.mjs');
  writeFileSync(fakeScriptPath, FAKE_SERVER_SCRIPT, 'utf8');

  return {
    root,
    binDir,
    modsDir,
    commandPath: join(binDir, 'language_server.exe'),
    fakeScriptPath,
    cleanup() {
      rmSync(root, { recursive: true, force: true });
    },
  };
}

function createFakeSpawn(fakeScriptPath, extraEnv = {}, spawnedChildren = []) {
  return (_command, args, options) => {
    const child = spawn(process.execPath, [fakeScriptPath, ...args], {
      ...options,
      env: {
        ...options?.env,
        ...extraEnv,
      },
    });
    spawnedChildren.push(child);
    return child;
  };
}

function isPidAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 0) {
    return false;
  }
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return err && err.code === 'EPERM';
  }
}

async function waitUntilPidDead(pid, timeoutMs = 3_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (!isPidAlive(pid)) {
      return true;
    }
    await new Promise((r) => setTimeout(r, 30));
  }
  return !isPidAlive(pid);
}

function occupyPort() {
  return new Promise((resolveServer, rejectServer) => {
    const srv = net.createServer((socket) => {
      socket.destroy();
    });
    srv.unref();
    srv.once('error', rejectServer);
    srv.listen({ port: 0, host: '127.0.0.1', exclusive: true }, () => {
      const addr = srv.address();
      if (!addr || typeof addr === 'string') {
        srv.close(() => rejectServer(new Error('Failed to bind blocker port')));
        return;
      }
      resolveServer({
        port: addr.port,
        close: () => new Promise((r) => srv.close(() => r())),
      });
    });
  });
}

test('rejects doorstop preflight failure immediately without spawning child', async () => {
  const stage = createValidStage();
  let spawnCount = 0;
  try {
    unlinkSync(join(stage.binDir, 'dbghelp.dll'));

    await assert.rejects(
      () =>
        startLanguageServer({
          config: { command: stage.commandPath },
          mcpUrl: 'http://127.0.0.1:41234/mcp',
          mcpToken: 'test-mcp-token-secret',
          env: {},
          spawnImpl: (...args) => {
            spawnCount += 1;
            return spawn(...args);
          },
        }),
      (err) => {
        assert.ok(err instanceof LgsvrError);
        assert.equal(err.code, 'doorstop_misconfigured');
        return true;
      },
    );
    assert.equal(spawnCount, 0, 'spawnImpl must not be called when preflight fails');

    // Also verify AGY_DOORSTOP_DISABLE=1 fails closed without spawning.
    writeFileSync(join(stage.binDir, 'dbghelp.dll'), MZ_STUB);
    await assert.rejects(
      () =>
        startLanguageServer({
          config: { command: stage.commandPath },
          mcpUrl: 'http://127.0.0.1:41234/mcp',
          mcpToken: 'test-mcp-token-secret',
          env: { agy_doorstop_disable: '1' },
          spawnImpl: (...args) => {
            spawnCount += 1;
            return spawn(...args);
          },
        }),
      (err) => {
        assert.ok(err instanceof LgsvrError);
        assert.equal(err.code, 'doorstop_misconfigured');
        return true;
      },
    );
    assert.equal(spawnCount, 0);
  } finally {
    stage.cleanup();
  }
});

test('starts language server, writes mcp_config.json, omits --headless, verifies 16 [OK] logs, and disposes cleanly', async () => {
  const stage = createValidStage();
  const dumpPath = join(stage.root, 'child-dump.json');
  const spawnedChildren = [];
  let handle;
  try {
    const mcpUrl = 'http://127.0.0.1:45678/mcp';
    const mcpToken = 'mcp-secret-token-abcdef0123456789';

    handle = await startLanguageServer({
      config: { command: stage.commandPath, startupTimeoutMs: 8_000 },
      mcpUrl,
      mcpToken,
      env: {
        ...process.env,
        GEMINI_API_KEY: 'should-be-stripped',
        gemini_api_key: 'should-be-stripped-lower',
        GOOGLE_API_KEY: 'should-be-stripped-google',
        GEMINI_HOME: '/should/be/stripped',
        ELECTRON_RUN_AS_NODE: '1',
        CHROME_CRASHPAD_PIPE_NAME: 'strip-me',
      },
      pollIntervalMs: 30,
      spawnImpl: createFakeSpawn(
        stage.fakeScriptPath,
        {
          FAKE_MODS_DIR: stage.modsDir,
          FAKE_LOG_MODE: 'ok',
          FAKE_DUMP_PATH: dumpPath,
        },
        spawnedChildren,
      ),
    });

    assert.match(handle.baseUrl, /^http:\/\/127\.0\.0\.1:\d+$/);
    assert.match(handle.csrfToken, /^[0-9a-f]{64}$/);
    assert.equal(spawnedChildren.length, 1);

    const dump = JSON.parse(readFileSync(dumpPath, 'utf8'));
    // Verify launch arguments
    assert.ok(!dump.argv.includes('--headless'), 'must never pass --headless');
    assert.ok(dump.argv.includes('--standalone'));
    assert.equal(dump.argv[dump.argv.indexOf('--subclient_type') + 1], 'hub');
    assert.equal(dump.argv[dump.argv.indexOf('--app_data_dir') + 1], 'antigravity');
    assert.equal(dump.argv[dump.argv.indexOf('--csrf_token') + 1], handle.csrfToken);
    assert.equal(dump.argv[dump.argv.indexOf('--https_server_port') + 1], '0');
    assert.ok(dump.argv.includes('--disable_telemetry'));

    const isolatedHome = dump.argv[dump.argv.indexOf('--gemini_dir') + 1];
    assert.ok(isolatedHome && existsSync(isolatedHome), 'isolatedHome should exist while running');

    // Verify mcp_config.json written with Bearer token
    assert.deepEqual(dump.mcpConfig, {
      mcpServers: {
        host: {
          serverUrl: mcpUrl,
          headers: {
            Authorization: `Bearer ${mcpToken}`,
          },
        },
      },
    });

    // Verify env sanitization + AGY_DOORSTOP_LOG=1
    assert.equal(dump.env.AGY_DOORSTOP_LOG, '1');
    assert.equal(dump.env.GEMINI_API_KEY, undefined);
    assert.equal(dump.env.gemini_api_key, undefined);
    assert.equal(dump.env.GOOGLE_API_KEY, undefined);
    assert.equal(dump.env.GEMINI_HOME, undefined);
    assert.equal(dump.env.ELECTRON_RUN_AS_NODE, undefined);
    assert.equal(dump.env.CHROME_CRASHPAD_PIPE_NAME, undefined);

    // Verify ConnectClient can talk to the returned handle
    const client = new ConnectClient({ baseUrl: handle.baseUrl, csrfToken: handle.csrfToken });
    const authRes = await client.getAuthStatus({});
    assert.equal(authRes.authResult?.hasValidAuth, true);

    // Register onExit and verify normal dispose() does NOT trigger onExit
    let exitCallbackFired = false;
    handle.onExit(() => {
      exitCallbackFired = true;
    });

    // Idempotent dispose()
    await Promise.all([handle.dispose(), handle.dispose()]);
    await handle.dispose();

    assert.equal(exitCallbackFired, false, 'normal dispose() must not fire onExit');
    assert.equal(await waitUntilPidDead(dump.pid), true, 'child process must be terminated');
    assert.equal(existsSync(isolatedHome), false, 'auto-created isolatedHome must be removed');
    handle = undefined;
  } finally {
    if (handle) {
      await handle.dispose();
    }
    stage.cleanup();
  }
});

test('fails closed and kills child when doorstop.log is missing current PID [OK] or has [ERROR]', async () => {
  for (const mode of ['missing_one', 'old_pid_only', 'error']) {
    const stage = createValidStage();
    const spawnedChildren = [];
    try {
      await assert.rejects(
        () =>
          startLanguageServer({
            config: { command: stage.commandPath, startupTimeoutMs: 5_000 },
            mcpUrl: 'http://127.0.0.1:45678/mcp',
            mcpToken: 'mcp-token-fail-closed',
            pollIntervalMs: 30,
            spawnImpl: createFakeSpawn(
              stage.fakeScriptPath,
              {
                FAKE_MODS_DIR: stage.modsDir,
                FAKE_LOG_MODE: mode,
              },
              spawnedChildren,
            ),
          }),
        (err) => {
          assert.ok(err instanceof LgsvrError, `mode=${mode}: expected LgsvrError`);
          assert.equal(err.code, 'doorstop_misconfigured', `mode=${mode}: expected doorstop_misconfigured`);
          return true;
        },
      );

      assert.equal(spawnedChildren.length, 1, `mode=${mode}: should not retry on doorstop_misconfigured`);
      const childPid = spawnedChildren[0].pid;
      assert.equal(await waitUntilPidDead(childPid), true, `mode=${mode}: child must be killed`);
    } finally {
      stage.cleanup();
    }
  }
});

test('fails with unauthenticated when GetAuthStatus reports hasValidAuth=false', async () => {
  const stage = createValidStage();
  const spawnedChildren = [];
  try {
    await assert.rejects(
      () =>
        startLanguageServer({
          config: { command: stage.commandPath, startupTimeoutMs: 5_000 },
          mcpUrl: 'http://127.0.0.1:45678/mcp',
          mcpToken: 'mcp-token-unauth',
          pollIntervalMs: 30,
          spawnImpl: createFakeSpawn(
            stage.fakeScriptPath,
            {
              FAKE_MODS_DIR: stage.modsDir,
              FAKE_LOG_MODE: 'ok',
              FAKE_AUTH_VALID: '0',
            },
            spawnedChildren,
          ),
        }),
      (err) => {
        assert.ok(err instanceof LgsvrError);
        assert.equal(err.code, 'unauthenticated');
        return true;
      },
    );

    assert.equal(spawnedChildren.length, 1);
    assert.equal(await waitUntilPidDead(spawnedChildren[0].pid), true);
  } finally {
    stage.cleanup();
  }
});

test('retries up to 3 attempts on port bind race / early exit and succeeds on 3rd attempt', async () => {
  const stage = createValidStage();
  const blocker1 = await occupyPort();
  const blocker2 = await occupyPort();
  const spawnedChildren = [];
  let handle;
  try {
    let allocCalls = 0;
    const allocatePortImpl = async () => {
      allocCalls += 1;
      if (allocCalls === 1) return blocker1.port;
      if (allocCalls === 2) return blocker2.port;
      return allocateEphemeralPort();
    };

    handle = await startLanguageServer({
      config: { command: stage.commandPath, startupTimeoutMs: 5_000 },
      mcpUrl: 'http://127.0.0.1:45678/mcp',
      mcpToken: 'mcp-token-retry',
      pollIntervalMs: 30,
      allocatePortImpl,
      spawnImpl: createFakeSpawn(
        stage.fakeScriptPath,
        {
          FAKE_MODS_DIR: stage.modsDir,
          FAKE_LOG_MODE: 'ok',
        },
        spawnedChildren,
      ),
    });

    assert.equal(allocCalls, 3);
    assert.equal(spawnedChildren.length, 3);

    const client = new ConnectClient({ baseUrl: handle.baseUrl, csrfToken: handle.csrfToken });
    const authRes = await client.getAuthStatus({});
    assert.equal(authRes.authResult?.hasValidAuth, true);
  } finally {
    if (handle) {
      await handle.dispose();
    }
    await blocker1.close();
    await blocker2.close();
    stage.cleanup();
  }
});

test('invokes onExit callback when child process exits unexpectedly while running', async () => {
  const stage = createValidStage();
  const spawnedChildren = [];
  let handle;
  try {
    handle = await startLanguageServer({
      config: { command: stage.commandPath, startupTimeoutMs: 5_000 },
      mcpUrl: 'http://127.0.0.1:45678/mcp',
      mcpToken: 'mcp-token-crash',
      pollIntervalMs: 30,
      spawnImpl: createFakeSpawn(
        stage.fakeScriptPath,
        {
          FAKE_MODS_DIR: stage.modsDir,
          FAKE_LOG_MODE: 'ok',
        },
        spawnedChildren,
      ),
    });

    const exitPromise = new Promise((resolveExit) => {
      handle.onExit((code, signal) => {
        resolveExit({ code, signal });
      });
    });

    const res = await fetch(`${handle.baseUrl}/__crash`, { method: 'POST' });
    assert.equal(res.status, 200);

    const exitInfo = await exitPromise;
    assert.equal(exitInfo.code, 42);
    assert.equal(exitInfo.signal, null);

    // Calling dispose() after unexpected exit remains idempotent and clean.
    await handle.dispose();
    handle = undefined;
  } finally {
    if (handle) {
      await handle.dispose();
    }
    stage.cleanup();
  }
});

test('preserves user-supplied isolatedHome while removing mcp_config.json on dispose', async () => {
  const stage = createValidStage();
  const userHome = join(stage.root, 'user-isolated-home');
  mkdirSync(userHome, { recursive: true });
  let handle;
  try {
    handle = await startLanguageServer({
      config: {
        command: stage.commandPath,
        isolatedHome: userHome,
        startupTimeoutMs: 5_000,
      },
      mcpUrl: 'http://127.0.0.1:45678/mcp',
      mcpToken: 'mcp-token-user-home',
      pollIntervalMs: 30,
      spawnImpl: createFakeSpawn(stage.fakeScriptPath, {
        FAKE_MODS_DIR: stage.modsDir,
        FAKE_LOG_MODE: 'ok',
      }),
    });

    const mcpConfigPath = join(userHome, 'antigravity', 'mcp_config.json');
    assert.equal(existsSync(mcpConfigPath), true);

    await handle.dispose();
    handle = undefined;

    assert.equal(existsSync(mcpConfigPath), false, 'mcp_config.json must be removed on dispose');
    assert.equal(existsSync(userHome), true, 'user-supplied isolatedHome must be preserved');
  } finally {
    if (handle) {
      await handle.dispose();
    }
    stage.cleanup();
  }
});

test('catches child exit immediately after GetAuthStatus 200 and assertDoorstopLogApplied before returning handle', async () => {
  const stage = createValidStage();
  const spawnedChildren = [];
  const baseSpawn = createFakeSpawn(
    stage.fakeScriptPath,
    {
      FAKE_MODS_DIR: stage.modsDir,
      FAKE_LOG_MODE: 'ok',
    },
    spawnedChildren,
  );

  try {
    let attempt = 0;
    const handle = await startLanguageServer({
      config: { command: stage.commandPath, startupTimeoutMs: 5_000 },
      mcpUrl: 'http://127.0.0.1:45678/mcp',
      mcpToken: 'mcp-token-post-auth-crash',
      pollIntervalMs: 30,
      maxAttempts: 2,
      spawnImpl: (command, args, options) => {
        attempt += 1;
        const child = baseSpawn(command, args, options);
        if (attempt === 1) {
          const realPid = child.pid;
          let triggered = false;
          // `child.pid` is read right before `assertDoorstopLogApplied` after GetAuthStatus 200.
          // Simulate the child crashing in that exact window before startup completes.
          Object.defineProperty(child, 'pid', {
            configurable: true,
            get() {
              if (!triggered) {
                triggered = true;
                child.emit('exit', 77, null);
              }
              return realPid;
            },
          });
        }
        return child;
      },
    });

    try {
      // Attempt 1 must have been rejected as EarlyChildExitError and retried on attempt 2.
      assert.equal(spawnedChildren.length, 2);
      const client = new ConnectClient({ baseUrl: handle.baseUrl, csrfToken: handle.csrfToken });
      const authRes = await client.getAuthStatus({});
      assert.equal(authRes.authResult?.hasValidAuth, true);
    } finally {
      await handle.dispose();
      // Ensure attempt 1's real child process is terminated even though exit was simulated.
      if (spawnedChildren[0] && spawnedChildren[0].exitCode === null) {
        try {
          spawnedChildren[0].kill('SIGKILL');
        } catch {
          // Ignore.
        }
      }
    }
  } finally {
    stage.cleanup();
  }
});

test('does not drop onExit when child exits in the window before handle exit listener registration', async () => {
  const stage = createValidStage();
  const spawnedChildren = [];
  const baseSpawn = createFakeSpawn(
    stage.fakeScriptPath,
    {
      FAKE_MODS_DIR: stage.modsDir,
      FAKE_LOG_MODE: 'ok',
    },
    spawnedChildren,
  );
  let handle;
  try {
    handle = await startLanguageServer({
      config: { command: stage.commandPath, startupTimeoutMs: 5_000 },
      mcpUrl: 'http://127.0.0.1:45678/mcp',
      mcpToken: 'mcp-token-onexit-window',
      pollIntervalMs: 30,
      spawnImpl: (command, args, options) => {
        const child = baseSpawn(command, args, options);
        const origOff = child.off.bind(child);
        let simulated = false;
        // Intercept `cleanupStartupListeners()` detaching startup `'exit'` listener:
        // simulate the child having already exited right before `startLanguageServer`
        // mounts `child.once('exit', handleUnexpectedExit)`.
        child.off = (event, listener) => {
          const res = origOff(event, listener);
          if (event === 'exit' && !simulated) {
            simulated = true;
            Object.defineProperty(child, 'exitCode', {
              value: 88,
              configurable: true,
            });
            try {
              child.kill('SIGKILL');
            } catch {
              // Ignore.
            }
          }
          return res;
        };
        return child;
      },
    });

    const exitInfo = await new Promise((resolveExit) => {
      handle.onExit((code, signal) => {
        resolveExit({ code, signal });
      });
    });

    assert.equal(exitInfo.code, 88);
    assert.equal(exitInfo.signal, null);

    await handle.dispose();
    handle = undefined;
  } finally {
    if (handle) {
      await handle.dispose();
    }
    stage.cleanup();
  }
});
