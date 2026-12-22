import test from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import {
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  symlinkSync,
  unlinkSync,
  utimesSync,
  writeFileSync,
} from 'node:fs';
import * as net from 'node:net';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { ConnectClient } from '../src/connect-client.ts';
import {
  acquireExclusiveLockFile,
  acquireExclusiveOwnerLock,
  allocateEphemeralPort,
  assertSafePathNoSymlinks,
  isPidAliveSync,
  isSafeCascadeId,
  releaseOwnedLockSync,
  startLanguageServer,
  terminatePidTree,
} from '../src/server-process.ts';
import { LgsvrError, REQUIRED_MOD_NAMES } from '../src/types.ts';

const REPO_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const REAL_TMP = realpathSync(tmpdir());
const MZ_STUB = Buffer.from([0x4d, 0x5a, 0x90, 0x00, 0x03, 0x00]);

const FAKE_SERVER_SCRIPT = `
import { appendFileSync, existsSync, readFileSync, writeFileSync } from 'node:fs';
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
const configDir = join(geminiDir, getArg('--config_dir') ?? '');
const modsDir = process.env.FAKE_MODS_DIR ?? '';
const logMode = process.env.FAKE_LOG_MODE ?? 'ok';
const authValid = process.env.FAKE_AUTH_VALID !== '0';
const dumpPath = process.env.FAKE_DUMP_PATH ?? '';

if (dumpPath) {
  let mcpConfig = null;
  try {
    mcpConfig = JSON.parse(readFileSync(join(configDir, 'mcp_config.json'), 'utf8'));
  } catch {
    mcpConfig = null;
  }
  let userConfig = null;
  try {
    userConfig = JSON.parse(readFileSync(join(configDir, 'config.json'), 'utf8'));
  } catch {
    userConfig = null;
  }
  const geminiHasMcpConfig =
    existsSync(join(geminiDir, 'mcp_config.json')) ||
    existsSync(join(geminiDir, 'antigravity', 'mcp_config.json'));
  const geminiHasUserConfig =
    existsSync(join(geminiDir, 'config.json')) ||
    existsSync(join(geminiDir, 'antigravity', 'config.json'));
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
    JSON.stringify(
      {
        pid: process.pid,
        argv,
        geminiDir,
        configDir,
        geminiHasMcpConfig,
        geminiHasUserConfig,
        env: envSnapshot,
        mcpConfig,
        userConfig,
      },
      null,
      2,
    ),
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
    const lines = REQUIRED_MODS.filter((name) => name !== 'context-1m').map(
      (name) => \`[pid=\${process.pid}] [OK] \${name} (1 patch applied)\`,
    ).join('\\r\\n') + '\\r\\n';
    appendFileSync(logPath, lines, 'utf8');
  } else if (logMode === 'error') {
    const lines =
      REQUIRED_MODS.map((name) => \`[pid=\${process.pid}] [OK] \${name} (1 patch applied)\`).join('\\r\\n') +
      \`\\r\\n[pid=\${process.pid}] [ERROR] context-1m failed to patch\\r\\n\`;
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
    if (process.env.FAKE_AUTH_ERROR) {
      process.stderr.write('F1214 main.go:374] Language server failed - bad config ' + csrfToken + ' Bearer fake-token\\n' + 'x'.repeat(5000) + '\\n');
      res.writeHead(503, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ code: 'unavailable', message: 'auth still starting' }));
      return;
    }
    const reqCsrf = req.headers['x-codeium-csrf-token'];
    if (reqCsrf !== csrfToken) {
      res.writeHead(401, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ code: 'unauthenticated', message: 'invalid csrf token' }));
      return;
    }
    globalThis.__fakeAuthCalls = (globalThis.__fakeAuthCalls ?? 0) + 1;
    if (process.env.FAKE_AUTH_CALLS_PATH) {
      writeFileSync(process.env.FAKE_AUTH_CALLS_PATH, String(globalThis.__fakeAuthCalls), 'utf8');
    }
    if (process.env.FAKE_AUTH_SEQUENCE) {
      const seq = JSON.parse(process.env.FAKE_AUTH_SEQUENCE);
      const entry = seq[Math.min(globalThis.__fakeAuthCalls - 1, seq.length - 1)];
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify(entry));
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

function createIsolatedEnv(stage, overrides = {}) {
  const env = {};
  for (const [k, v] of Object.entries(process.env)) {
    if (
      k.toUpperCase() === 'PI_AGY_LGSVR_HOME' ||
      k.toUpperCase() === 'PI_AGY_LGSVR_COMMAND' ||
      k.toUpperCase() === 'AGY_DOORSTOP_DISABLE' ||
      k.toUpperCase() === 'USERPROFILE' ||
      k.toUpperCase() === 'HOME'
    ) {
      continue;
    }
    env[k] = v;
  }
  env.USERPROFILE = stage.fakeUserProfile;
  env.HOME = stage.fakeUserProfile;
  return { ...env, ...overrides };
}

function createValidStage() {
  const root = mkdtempSync(join(REAL_TMP, 'pi-agy-lgsvr-sp-'));
  const binDir = join(root, 'bin');
  const modsDir = join(binDir, 'lgsvr-mods');
  const fakeUserProfile = join(root, 'fake-user-home');
  const dummyDir = join(root, 'dummy-dir');
  mkdirSync(modsDir, { recursive: true });
  mkdirSync(fakeUserProfile, { recursive: true });
  mkdirSync(dummyDir, { recursive: true });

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
    fakeUserProfile,
    dummyDir,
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

function createSymlinkFileOrJunction(targetFile, linkPath, fallbackDir) {
  try {
    symlinkSync(targetFile, linkPath, 'file');
  } catch (err) {
    if (process.platform === 'win32' && err && (err.code === 'EPERM' || err.code === 'EACCES')) {
      symlinkSync(fallbackDir, linkPath, 'junction');
    } else {
      throw err;
    }
  }
  assert.equal(lstatSync(linkPath).isSymbolicLink(), true);
}

function createDirSymlink(targetDir, linkPath) {
  symlinkSync(targetDir, linkPath, process.platform === 'win32' ? 'junction' : 'dir');
  assert.equal(lstatSync(linkPath).isSymbolicLink(), true);
}

function isPidAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 0) {
    return false;
  }
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return Boolean(err && err.code === 'EPERM');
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

test('rejects doorstop preflight failure (missing dbghelp.dll, missing context-1m.json, or AGY_DOORSTOP_DISABLE=1) without spawning child', async () => {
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
          env: createIsolatedEnv(stage),
          spawnImpl: (...args) => {
            spawnCount += 1;
            return spawn(...args);
          },
        }),
      (err) => err instanceof LgsvrError && err.code === 'doorstop_misconfigured',
    );
    assert.equal(spawnCount, 0);

    writeFileSync(join(stage.binDir, 'dbghelp.dll'), MZ_STUB);
    await assert.rejects(
      () =>
        startLanguageServer({
          config: { command: stage.commandPath },
          mcpUrl: 'http://127.0.0.1:41234/mcp',
          mcpToken: 'test-mcp-token-secret',
          env: createIsolatedEnv(stage, { agy_doorstop_disable: '1' }),
          spawnImpl: (...args) => {
            spawnCount += 1;
            return spawn(...args);
          },
        }),
      (err) => err instanceof LgsvrError && err.code === 'doorstop_misconfigured',
    );
    assert.equal(spawnCount, 0);

    unlinkSync(join(stage.modsDir, 'context-1m.json'));
    await assert.rejects(
      () =>
        startLanguageServer({
          config: { command: stage.commandPath },
          mcpUrl: 'http://127.0.0.1:41234/mcp',
          mcpToken: 'test-mcp-token-secret',
          env: createIsolatedEnv(stage),
          spawnImpl: (...args) => {
            spawnCount += 1;
            return spawn(...args);
          },
        }),
      (err) =>
        err instanceof LgsvrError &&
        err.code === 'doorstop_misconfigured' &&
        /context-1m/.test(err.message),
    );
    assert.equal(spawnCount, 0);
  } finally {
    stage.cleanup();
  }
});

test('isolates mcp_config.json in per-spawn --config_dir, locks default <USERPROFILE>/.cache/antigravity-lgsvr, verifies 22 mods, detaches exit hook, and preserves durable state on dispose', async () => {
  const stage = createValidStage();
  const dumpPath = join(stage.root, 'child-dump.json');
  const spawnedChildren = [];
  const exitListenersBefore = process.listenerCount('exit');
  let handle;

  try {
    const mcpUrl = 'http://127.0.0.1:45678/mcp';
    const mcpToken = 'mcp-secret-token-abcdef0123456789';

    handle = await startLanguageServer({
      config: { command: stage.commandPath, startupTimeoutMs: 8_000 },
      mcpUrl,
      mcpToken,
      env: createIsolatedEnv(stage, {
        GEMINI_API_KEY: 'should-be-stripped',
        gemini_api_key: 'should-be-stripped-lower',
        GOOGLE_API_KEY: 'should-be-stripped-google',
        GEMINI_HOME: '/should/be/stripped',
        ELECTRON_RUN_AS_NODE: '1',
        CHROME_CRASHPAD_PIPE_NAME: 'strip-me',
      }),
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

    assert.equal(
      process.listenerCount('exit'),
      exitListenersBefore + 1,
      'process.once("exit") safety net must be attached while server is live',
    );

    const expectedDurableHome = resolve(
      join(stage.fakeUserProfile, '.cache', 'antigravity-lgsvr'),
    );
    assert.equal('rootHomeDir' in handle, false);
    assert.equal(handle.persistentHomeDir, expectedDurableHome);
    assert.equal('geminiDir' in handle, false);

    const dump = JSON.parse(readFileSync(dumpPath, 'utf8'));
    assert.ok(!dump.argv.includes('--headless'));
    assert.ok(dump.argv.includes('--standalone'));
    assert.equal(dump.argv[dump.argv.indexOf('--subclient_type') + 1], 'hub');
    assert.equal(dump.argv[dump.argv.indexOf('--app_data_dir') + 1], 'antigravity');
    assert.equal(dump.argv[dump.argv.indexOf('--gemini_dir') + 1], expectedDurableHome);

    const configName = dump.argv[dump.argv.indexOf('--config_dir') + 1];
    assert.match(configName, /^agy-lgsvr-cfg-[a-zA-Z0-9]+$/);
    const perSpawnConfigDir = join(expectedDurableHome, configName);
    assert.equal(existsSync(join(perSpawnConfigDir, 'mcp_config.json')), true);
    assert.equal(existsSync(join(perSpawnConfigDir, 'config.json')), true);

    // The persistent config locations must stay untouched.
    assert.equal(dump.geminiHasMcpConfig, false);
    assert.equal(dump.geminiHasUserConfig, false);
    assert.equal(existsSync(join(expectedDurableHome, 'mcp_config.json')), false);
    assert.equal(existsSync(join(expectedDurableHome, 'antigravity', 'mcp_config.json')), false);
    assert.equal(existsSync(join(expectedDurableHome, 'config.json')), false);
    assert.equal(existsSync(join(expectedDurableHome, 'antigravity', 'config.json')), false);

    // Owner lock exists with current PID
    const lockPath = join(expectedDurableHome, 'owner.lock');
    assert.equal(existsSync(lockPath), true);
    const lockJson = JSON.parse(readFileSync(lockPath, 'utf8'));
    assert.equal(lockJson.pid, process.pid);

    assert.deepEqual(dump.userConfig, {
      userSettings: {
        permissionPreset: 'AGENT_PERMISSION_PRESET_TURBO',
      },
    });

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

    assert.equal(dump.env.AGY_DOORSTOP_LOG, '1');
    assert.equal(dump.env.GEMINI_API_KEY, undefined);
    assert.equal(dump.env.gemini_api_key, undefined);
    assert.equal(dump.env.GOOGLE_API_KEY, undefined);
    assert.equal(dump.env.GEMINI_HOME, undefined);
    assert.equal(dump.env.ELECTRON_RUN_AS_NODE, undefined);
    assert.equal(dump.env.CHROME_CRASHPAD_PIPE_NAME, undefined);

    // Plant durable artifacts (sessions.json + conversations/cas.db) that must survive dispose()
    const sessionsPath = join(expectedDurableHome, 'sessions.json');
    const dbDir = join(expectedDurableHome, 'antigravity', 'conversations');
    const dbPath = join(dbDir, 'cas-1.db');
    mkdirSync(dbDir, { recursive: true });
    writeFileSync(sessionsPath, '{"version":1,"sessions":[]}\n', 'utf8');
    writeFileSync(dbPath, 'sqlite-bytes', 'utf8');

    let exitCallbackFired = false;
    handle.onExit(() => {
      exitCallbackFired = true;
    });

    await Promise.all([handle.dispose(), handle.dispose()]);
    await handle.dispose();
    handle = undefined;

    assert.equal(exitCallbackFired, false);
    assert.equal(await waitUntilPidDead(dump.pid), true);
    assert.equal(existsSync(perSpawnConfigDir), false, 'per-spawn --config_dir must be removed');
    assert.equal(existsSync(lockPath), false, 'owner.lock must be unlinked on dispose');
    assert.equal(existsSync(sessionsPath), true, 'durable sessions.json must be preserved');
    assert.equal(existsSync(dbPath), true, 'durable trajectory .db must be preserved');
    assert.equal(
      process.listenerCount('exit'),
      exitListenersBefore,
      'process.once("exit") listener must be detached on dispose',
    );
  } finally {
    if (handle) {
      await handle.dispose();
    }
    stage.cleanup();
  }
});

test('handles single-home owner.lock contention by failing closed with failed_precondition (without creating slots/) and reclaims stale ESRCH locks', async () => {
  const stage = createValidStage();
  const sharedEnvHome = join(stage.root, 'shared-pi-home');
  let handle1;
  let handle2;

  try {
    // 1. Primary runtime acquires sharedEnvHome/owner.lock via case-insensitive pi_agy_lgsvr_home
    handle1 = await startLanguageServer({
      config: { command: stage.commandPath, startupTimeoutMs: 6_000 },
      mcpUrl: 'http://127.0.0.1:41001/mcp',
      mcpToken: 'tok-primary',
      env: createIsolatedEnv(stage, { pi_agy_lgsvr_home: sharedEnvHome }),
      pollIntervalMs: 25,
      spawnImpl: createFakeSpawn(stage.fakeScriptPath, {
        FAKE_MODS_DIR: stage.modsDir,
        FAKE_LOG_MODE: 'ok',
      }),
    });

    assert.equal('rootHomeDir' in handle1, false);
    assert.equal(handle1.persistentHomeDir, resolve(sharedEnvHome));

    // 2. Explicit config.isolatedHome targeting locked sharedEnvHome MUST fail closed with failed_precondition
    await assert.rejects(
      () =>
        startLanguageServer({
          config: {
            command: stage.commandPath,
            isolatedHome: sharedEnvHome,
            startupTimeoutMs: 5_000,
          },
          mcpUrl: 'http://127.0.0.1:41002/mcp',
          mcpToken: 'tok-explicit-fail',
          env: createIsolatedEnv(stage),
          pollIntervalMs: 25,
          spawnImpl: createFakeSpawn(stage.fakeScriptPath, {
            FAKE_MODS_DIR: stage.modsDir,
            FAKE_LOG_MODE: 'ok',
          }),
        }),
      (err) =>
        err instanceof LgsvrError &&
        err.code === 'failed_precondition' &&
        err.retryable === false,
    );

    // 3. Env/default secondary runtime contending on sharedEnvHome ALSO fails closed (zero slot fallback)
    await assert.rejects(
      () =>
        startLanguageServer({
          config: { command: stage.commandPath, startupTimeoutMs: 5_000 },
          mcpUrl: 'http://127.0.0.1:41003/mcp',
          mcpToken: 'tok-secondary-fail',
          env: createIsolatedEnv(stage, { PI_AGY_LGSVR_HOME: sharedEnvHome }),
          pollIntervalMs: 25,
          spawnImpl: createFakeSpawn(stage.fakeScriptPath, {
            FAKE_MODS_DIR: stage.modsDir,
            FAKE_LOG_MODE: 'ok',
          }),
        }),
      (err) =>
        err instanceof LgsvrError &&
        err.code === 'failed_precondition' &&
        err.retryable === false,
    );
    assert.equal(existsSync(join(sharedEnvHome, 'slots')), false);

    await handle1.dispose();
    handle1 = undefined;
    assert.equal(existsSync(join(sharedEnvHome, 'owner.lock')), false);

    // 4. Stale dead-PID (ESRCH) owner.lock is reclaimed
    const deadPid = Number(
      execFileSync(process.execPath, ['-e', 'process.stdout.write(String(process.pid))'], {
        encoding: 'utf8',
      }).trim(),
    );
    assert.equal(await waitUntilPidDead(deadPid), true);

    const staleLockPath = join(sharedEnvHome, 'owner.lock');
    writeFileSync(
      staleLockPath,
      `${JSON.stringify({ pid: deadPid, startedAt: Date.now() - 60_000 })}\n`,
      'utf8',
    );

    handle2 = await startLanguageServer({
      config: {
        command: stage.commandPath,
        isolatedHome: sharedEnvHome,
        startupTimeoutMs: 6_000,
      },
      mcpUrl: 'http://127.0.0.1:41004/mcp',
      mcpToken: 'tok-reclaim',
      env: createIsolatedEnv(stage),
      pollIntervalMs: 25,
      spawnImpl: createFakeSpawn(stage.fakeScriptPath, {
        FAKE_MODS_DIR: stage.modsDir,
        FAKE_LOG_MODE: 'ok',
      }),
    });

    assert.equal(handle2.persistentHomeDir, resolve(sharedEnvHome));
    assert.equal(existsSync(join(sharedEnvHome, 'owner.lock.reclaim')), false);
    const reclaimedLock = JSON.parse(readFileSync(staleLockPath, 'utf8'));
    assert.equal(reclaimedLock.pid, process.pid);

    await handle2.dispose();
    handle2 = undefined;
    assert.equal(existsSync(staleLockPath), false);
  } finally {
    if (handle1) await handle1.dispose();
    if (handle2) await handle2.dispose();
    stage.cleanup();
  }
});

test('acquireExclusiveOwnerLock serializes stale lock reclamation via owner.lock.reclaim', async () => {
  const stage = createValidStage();
  try {
    const deadPid = Number(
      execFileSync(process.execPath, ['-e', 'process.stdout.write(String(process.pid))'], {
        encoding: 'utf8',
      }).trim(),
    );
    assert.equal(await waitUntilPidDead(deadPid), true);

    const lockDir = join(stage.root, 'reclaim-unit');
    mkdirSync(lockDir, { recursive: true });
    const lockPath = join(lockDir, 'owner.lock');
    const reclaimPath = join(lockDir, 'owner.lock.reclaim');

    // 1. Live reclaim guard blocks reclamation
    writeFileSync(lockPath, `${JSON.stringify({ pid: deadPid, startedAt: 1 })}\n`, 'utf8');
    writeFileSync(
      reclaimPath,
      `${JSON.stringify({ pid: process.pid, startedAt: Date.now() })}\n`,
      'utf8',
    );
    assert.equal(acquireExclusiveOwnerLock(lockDir, process.pid), false);
    assert.equal(JSON.parse(readFileSync(lockPath, 'utf8')).pid, deadPid);

    // 2. Fresh (< 10_000 ms) unparseable/empty reclaim guard blocks reclamation
    writeFileSync(reclaimPath, '', 'utf8');
    assert.equal(acquireExclusiveOwnerLock(lockDir, process.pid), false);
    assert.equal(JSON.parse(readFileSync(lockPath, 'utf8')).pid, deadPid);

    // 3. Stale (>= 10_000 ms) unparseable reclaim guard is cleared and lock is reclaimed
    const staleDate = new Date(Date.now() - 15_000);
    utimesSync(reclaimPath, staleDate, staleDate);
    assert.equal(acquireExclusiveOwnerLock(lockDir, process.pid), true);
    assert.equal(JSON.parse(readFileSync(lockPath, 'utf8')).pid, process.pid);
    assert.equal(existsSync(reclaimPath), false);

    // 4. Dead-PID reclaim guard is cleared and lock is reclaimed
    writeFileSync(lockPath, `${JSON.stringify({ pid: deadPid, startedAt: 1 })}\n`, 'utf8');
    writeFileSync(reclaimPath, `${JSON.stringify({ pid: deadPid, startedAt: 1 })}\n`, 'utf8');
    assert.equal(acquireExclusiveOwnerLock(lockDir, process.pid), true);
    assert.equal(JSON.parse(readFileSync(lockPath, 'utf8')).pid, process.pid);
    assert.equal(existsSync(reclaimPath), false);
  } finally {
    stage.cleanup();
  }
});

test('rejects symlinked isolatedHome, symlinked ancestor directory, symlinked antigravity subdir, and symlinked owner.lock with failed_precondition', async () => {
  const stage = createValidStage();
  let spawnCount = 0;
  try {
    const countingSpawn = (...args) => {
      spawnCount += 1;
      return spawn(...args);
    };

    // 1. Symlinked isolatedHome leaf
    const symHome = join(stage.root, 'sym-home');
    createDirSymlink(stage.dummyDir, symHome);
    await assert.rejects(
      () =>
        startLanguageServer({
          config: { command: stage.commandPath, isolatedHome: symHome },
          mcpUrl: 'http://127.0.0.1:42000/mcp',
          mcpToken: 'tok',
          env: createIsolatedEnv(stage),
          spawnImpl: countingSpawn,
        }),
      (err) => err instanceof LgsvrError && err.code === 'failed_precondition',
    );

    // 2. Symlinked ancestor directory above isolatedHome
    await assert.rejects(
      () =>
        startLanguageServer({
          config: { command: stage.commandPath, isolatedHome: join(symHome, 'nested-home') },
          mcpUrl: 'http://127.0.0.1:42000/mcp',
          mcpToken: 'tok',
          env: createIsolatedEnv(stage),
          spawnImpl: countingSpawn,
        }),
      (err) => err instanceof LgsvrError && err.code === 'failed_precondition',
    );

    // 3. Symlinked <isolatedHome>/antigravity directory
    const homeWithSymAgy = join(stage.root, 'home-sym-agy');
    mkdirSync(homeWithSymAgy, { recursive: true });
    createDirSymlink(stage.dummyDir, join(homeWithSymAgy, 'antigravity'));
    await assert.rejects(
      () =>
        startLanguageServer({
          config: { command: stage.commandPath, isolatedHome: homeWithSymAgy },
          mcpUrl: 'http://127.0.0.1:42000/mcp',
          mcpToken: 'tok',
          env: createIsolatedEnv(stage),
          spawnImpl: countingSpawn,
        }),
      (err) => err instanceof LgsvrError && err.code === 'failed_precondition',
    );

    // 4. Symlinked <isolatedHome>/owner.lock
    const homeWithSymLock = join(stage.root, 'home-sym-lock');
    mkdirSync(join(homeWithSymLock, 'antigravity'), { recursive: true });
    const targetLockFile = join(stage.root, 'real-lock.json');
    writeFileSync(targetLockFile, '{"pid":999999}\n', 'utf8');
    createSymlinkFileOrJunction(targetLockFile, join(homeWithSymLock, 'owner.lock'), stage.dummyDir);
    await assert.rejects(
      () =>
        startLanguageServer({
          config: { command: stage.commandPath, isolatedHome: homeWithSymLock },
          mcpUrl: 'http://127.0.0.1:42000/mcp',
          mcpToken: 'tok',
          env: createIsolatedEnv(stage),
          spawnImpl: countingSpawn,
        }),
      (err) => err instanceof LgsvrError && err.code === 'failed_precondition',
    );

    // 5. Symlinked <isolatedHome>/owner.lock.reclaim during stale lock reclamation
    const deadPid = Number(
      execFileSync(process.execPath, ['-e', 'process.stdout.write(String(process.pid))'], {
        encoding: 'utf8',
      }).trim(),
    );
    assert.equal(await waitUntilPidDead(deadPid), true);
    const homeWithSymReclaim = join(stage.root, 'home-sym-reclaim');
    mkdirSync(join(homeWithSymReclaim, 'antigravity'), { recursive: true });
    writeFileSync(
      join(homeWithSymReclaim, 'owner.lock'),
      `${JSON.stringify({ pid: deadPid, startedAt: 1 })}\n`,
      'utf8',
    );
    createSymlinkFileOrJunction(
      targetLockFile,
      join(homeWithSymReclaim, 'owner.lock.reclaim'),
      stage.dummyDir,
    );
    await assert.rejects(
      () =>
        startLanguageServer({
          config: { command: stage.commandPath, isolatedHome: homeWithSymReclaim },
          mcpUrl: 'http://127.0.0.1:42000/mcp',
          mcpToken: 'tok',
          env: createIsolatedEnv(stage),
          spawnImpl: countingSpawn,
        }),
      (err) => err instanceof LgsvrError && err.code === 'failed_precondition',
    );

    assert.equal(spawnCount, 0);
  } finally {
    stage.cleanup();
  }
});

test('fails closed and kills child when doorstop.log is missing 22nd mod [OK], has wrong PID, or has [ERROR]', async () => {
  for (const mode of ['missing_one', 'old_pid_only', 'error']) {
    const stage = createValidStage();
    const spawnedChildren = [];
    const exitListenersBefore = process.listenerCount('exit');
    try {
      await assert.rejects(
        () =>
          startLanguageServer({
            config: { command: stage.commandPath, startupTimeoutMs: 5_000 },
            mcpUrl: 'http://127.0.0.1:45678/mcp',
            mcpToken: 'mcp-token-fail-closed',
            env: createIsolatedEnv(stage),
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
        (err) => err instanceof LgsvrError && err.code === 'doorstop_misconfigured',
      );

      assert.equal(spawnedChildren.length, 1);
      assert.equal(await waitUntilPidDead(spawnedChildren[0].pid), true);
      assert.equal(process.listenerCount('exit'), exitListenersBefore);
    } finally {
      stage.cleanup();
    }
  }
});

test('early exit keeps an unterminated stderr diagnostic and redacts secrets', async () => {
  const stage = createValidStage();
  try {
    writeFileSync(stage.fakeScriptPath, "process.stderr.write('fatal: bad config Bearer hidden'); process.exitCode = 1;");
    await assert.rejects(startLanguageServer({
      config: { command: stage.commandPath },
      mcpUrl: 'http://127.0.0.1:45678/mcp',
      mcpToken: 'test-mcp',
      env: createIsolatedEnv(stage),
      maxAttempts: 1,
      spawnImpl: createFakeSpawn(stage.fakeScriptPath),
    }), /fatal: bad config Bearer \[REDACTED\]/);
  } finally {
    stage.cleanup();
  }
});

test('cleanup rejects a replaced config directory and releases the owner lock', async () => {
  const stage = createValidStage();
  let handle;
  try {
    const dumpPath = join(stage.root, 'dump.json');
    handle = await startLanguageServer({
      config: { command: stage.commandPath },
      mcpUrl: 'http://127.0.0.1:45678/mcp',
      mcpToken: 'test-mcp',
      env: createIsolatedEnv(stage),
      spawnImpl: createFakeSpawn(stage.fakeScriptPath, { FAKE_DUMP_PATH: dumpPath, FAKE_MODS_DIR: stage.modsDir }),
    });
    const { configDir, geminiDir } = JSON.parse(readFileSync(dumpPath, 'utf8'));
    const otherConfig = join(stage.dummyDir, 'mcp_config.json');
    writeFileSync(otherConfig, 'untouched');
    rmSync(configDir, { recursive: true });
    createDirSymlink(stage.dummyDir, configDir);
    await handle.dispose();
    assert.equal(readFileSync(otherConfig, 'utf8'), 'untouched');
    assert.equal(existsSync(join(geminiDir, 'owner.lock')), false);
  } finally {
    await handle?.dispose();
    stage.cleanup();
  }
});

test('readiness timeout preserves the probe error and redacted fatal line despite a long stack', async () => {
  const stage = createValidStage();
  try {
    await assert.rejects(startLanguageServer({
      config: { command: stage.commandPath, startupTimeoutMs: 1_500 },
      mcpUrl: 'http://127.0.0.1:45678/mcp',
      mcpToken: 'test-mcp',
      env: createIsolatedEnv(stage),
      spawnImpl: createFakeSpawn(stage.fakeScriptPath, { FAKE_AUTH_ERROR: '1' }, []),
    }), (err) => {
      assert.equal(err.code, 'unavailable');
      assert.match(err.message, /auth still starting/);
      assert.match(err.message, /bad config \[REDACTED\] Bearer \[REDACTED\]/);
      assert.doesNotMatch(err.message, /fake-token/);
      return true;
    });
  } finally {
    stage.cleanup();
  }
});

test('fails with unauthenticated when GetAuthStatus reports hasValidAuth=false', async () => {
  const stage = createValidStage();
  const callsPath = join(stage.root, 'auth-calls-bare-unauth.txt');
  const spawnedChildren = [];
  try {
    await assert.rejects(
      () =>
        startLanguageServer({
          config: { command: stage.commandPath, startupTimeoutMs: 5_000 },
          mcpUrl: 'http://127.0.0.1:45678/mcp',
          mcpToken: 'mcp-token-unauth',
          env: createIsolatedEnv(stage),
          pollIntervalMs: 30,
          spawnImpl: createFakeSpawn(
            stage.fakeScriptPath,
            {
              FAKE_MODS_DIR: stage.modsDir,
              FAKE_LOG_MODE: 'ok',
              FAKE_AUTH_VALID: '0',
              FAKE_AUTH_CALLS_PATH: callsPath,
            },
            spawnedChildren,
          ),
        }),
      (err) => err instanceof LgsvrError && err.code === 'unauthenticated',
    );

    assert.equal(Number(readFileSync(callsPath, 'utf8')), 3);
    assert.equal(spawnedChildren.length, 1);
    assert.equal(await waitUntilPidDead(spawnedChildren[0].pid), true);
  } finally {
    stage.cleanup();
  }
});

test('retries transient GetAuthStatus generalError + uiMessage probes and succeeds once hasValidAuth=true arrives', async () => {
  const stage = createValidStage();
  const callsPath = join(stage.root, 'auth-calls-transient-recover.txt');
  let handle;
  try {
    handle = await startLanguageServer({
      config: { command: stage.commandPath, startupTimeoutMs: 5_000 },
      mcpUrl: 'http://127.0.0.1:45678/mcp',
      mcpToken: 'mcp-token-transient-recover',
      env: createIsolatedEnv(stage),
      pollIntervalMs: 25,
      spawnImpl: createFakeSpawn(stage.fakeScriptPath, {
        FAKE_MODS_DIR: stage.modsDir,
        FAKE_LOG_MODE: 'ok',
        FAKE_AUTH_CALLS_PATH: callsPath,
        FAKE_AUTH_SEQUENCE: JSON.stringify([
          {
            authResult: {
              hasValidAuth: false,
              generalError: { code: 'TRANSIENT' },
              uiMessage: 'Waiting for OAuth refresh over proxy',
            },
          },
          {
            authResult: {
              hasValidAuth: false,
              generalError: {},
              uiMessage: 'Still syncing keyring',
            },
          },
          { authResult: { hasValidAuth: true } },
        ]),
      }),
    });
    assert.equal(Number(readFileSync(callsPath, 'utf8')), 3);
  } finally {
    await handle?.dispose();
    stage.cleanup();
  }
});

test('times out persistent transient GetAuthStatus generalError as retryable unavailable with redacted uiMessage', async () => {
  const stage = createValidStage();
  try {
    await assert.rejects(
      () =>
        startLanguageServer({
          config: { command: stage.commandPath, startupTimeoutMs: 1_200 },
          mcpUrl: 'http://127.0.0.1:45678/mcp',
          mcpToken: 'mcp-token-secret-xyz',
          env: createIsolatedEnv(stage),
          pollIntervalMs: 25,
          spawnImpl: createFakeSpawn(stage.fakeScriptPath, {
            FAKE_MODS_DIR: stage.modsDir,
            FAKE_LOG_MODE: 'ok',
            FAKE_AUTH_SEQUENCE: JSON.stringify([
              {
                authResult: {
                  hasValidAuth: false,
                  generalError: { reason: 'network_boot' },
                  uiMessage:
                    'Keyring refresh failed Bearer ya29.secret_tok_999 token mcp-token-secret-xyz',
                },
              },
            ]),
          }),
        }),
      (err) => {
        assert.ok(err instanceof LgsvrError);
        assert.equal(err.code, 'unavailable');
        assert.equal(err.retryable, true);
        assert.match(err.message, /GetAuthStatus transient failure:/);
        assert.match(err.message, /Keyring refresh failed/);
        assert.doesNotMatch(err.message, /ya29\.secret_tok_999/);
        assert.doesNotMatch(err.message, /mcp-token-secret-xyz/);
        return true;
      },
    );
  } finally {
    stage.cleanup();
  }
});

test('times out generalError.reason without uiMessage preserving reason, and empty generalError preserving fallback', async () => {
  const cases = [
    {
      name: 'generalError reason without uiMessage',
      payload: {
        authResult: {
          hasValidAuth: false,
          generalError: { reason: 'network_boot' },
        },
      },
      expectedMatch: /GetAuthStatus transient failure: network_boot/,
    },
    {
      name: 'empty generalError without uiMessage',
      payload: {
        authResult: {
          hasValidAuth: false,
          generalError: {},
        },
      },
      expectedMatch: /GetAuthStatus returned generalError/,
    },
  ];

  for (const tc of cases) {
    const stage = createValidStage();
    try {
      await assert.rejects(
        () =>
          startLanguageServer({
            config: { command: stage.commandPath, startupTimeoutMs: 1_200 },
            mcpUrl: 'http://127.0.0.1:45678/mcp',
            mcpToken: 'mcp-token-general-err',
            env: createIsolatedEnv(stage),
            pollIntervalMs: 25,
            spawnImpl: createFakeSpawn(stage.fakeScriptPath, {
              FAKE_MODS_DIR: stage.modsDir,
              FAKE_LOG_MODE: 'ok',
              FAKE_AUTH_SEQUENCE: JSON.stringify([tc.payload]),
            }),
          }),
        (err) => {
          assert.ok(err instanceof LgsvrError, tc.name);
          assert.equal(err.code, 'unavailable', tc.name);
          assert.equal(err.retryable, true, tc.name);
          assert.match(err.message, tc.expectedMatch, tc.name);
          return true;
        },
      );
    } finally {
      stage.cleanup();
    }
  }
});

test('resets consecutiveBareUnauth counter on transient generalError in interleaved probe sequence', async () => {
  const stage = createValidStage();
  const callsPath = join(stage.root, 'auth-calls-interleaved.txt');
  let handle;
  try {
    handle = await startLanguageServer({
      config: { command: stage.commandPath, startupTimeoutMs: 5_000 },
      mcpUrl: 'http://127.0.0.1:45678/mcp',
      mcpToken: 'mcp-token-interleaved',
      env: createIsolatedEnv(stage),
      pollIntervalMs: 25,
      spawnImpl: createFakeSpawn(stage.fakeScriptPath, {
        FAKE_MODS_DIR: stage.modsDir,
        FAKE_LOG_MODE: 'ok',
        FAKE_AUTH_CALLS_PATH: callsPath,
        FAKE_AUTH_SEQUENCE: JSON.stringify([
          { authResult: { hasValidAuth: false } },
          { authResult: { hasValidAuth: false } },
          { authResult: { hasValidAuth: false, generalError: { reason: 'network_boot' } } },
          { authResult: { hasValidAuth: false } },
          { authResult: { hasValidAuth: false } },
          { authResult: { hasValidAuth: true } },
        ]),
      }),
    });
    assert.equal(Number(readFileSync(callsPath, 'utf8')), 6);
  } finally {
    await handle?.dispose();
    stage.cleanup();
  }
});

test('treats transient transport/proxy uiMessages containing auth-like words as transient and recovers', async () => {
  const stage = createValidStage();
  const callsPath = join(stage.root, 'auth-calls-transient-transport.txt');
  let handle;
  try {
    handle = await startLanguageServer({
      config: { command: stage.commandPath, startupTimeoutMs: 5_000 },
      mcpUrl: 'http://127.0.0.1:45678/mcp',
      mcpToken: 'mcp-token-transient-transport',
      env: createIsolatedEnv(stage),
      pollIntervalMs: 25,
      spawnImpl: createFakeSpawn(stage.fakeScriptPath, {
        FAKE_MODS_DIR: stage.modsDir,
        FAKE_LOG_MODE: 'ok',
        FAKE_AUTH_CALLS_PATH: callsPath,
        FAKE_AUTH_SEQUENCE: JSON.stringify([
          {
            authResult: {
              hasValidAuth: false,
              uiMessage: 'Please sign in: dial tcp 142.250.72.10:443: i/o timeout',
            },
          },
          {
            authResult: {
              hasValidAuth: false,
              uiMessage:
                'Failed to refresh expired token: dial tcp 142.250.72.10:443: connection reset by peer',
            },
          },
          {
            authResult: {
              hasValidAuth: false,
              uiMessage: 'Proxy returned 407 Unauthorized while connecting to oauth2.googleapis.com',
            },
          },
          {
            authResult: {
              hasValidAuth: false,
              uiMessage: 'Please sign in to continue',
              generalError: {
                message: 'Post https://oauth2.googleapis.com/token: dial tcp 142.250.72.10:443: i/o timeout',
              },
            },
          },
          {
            authResult: {
              hasValidAuth: false,
              uiMessage: 'Please sign in: wsarecv: An existing connection was forcibly closed',
            },
          },
          {
            authResult: {
              hasValidAuth: false,
              uiMessage: 'Not logged in: lookup oauth2.googleapis.com: no such host',
            },
          },
          {
            authResult: {
              hasValidAuth: false,
              uiMessage: 'Login required: write tcp 127.0.0.1:50000->142.250.72.10:443: broken pipe',
            },
          },
          {
            authResult: {
              hasValidAuth: false,
              uiMessage: 'Refreshing expired token in background...',
            },
          },
          { authResult: { hasValidAuth: true } },
        ]),
      }),
    });
    assert.equal(Number(readFileSync(callsPath, 'utf8')), 9);
  } finally {
    await handle?.dispose();
    stage.cleanup();
  }
});

test('treats generalError with generic message and transient transport reason as recoverable until hasValidAuth=true', async () => {
  const stage = createValidStage();
  const callsPath = join(stage.root, 'auth-calls-general-both-transient.txt');
  let handle;
  try {
    handle = await startLanguageServer({
      config: { command: stage.commandPath, startupTimeoutMs: 5_000 },
      mcpUrl: 'http://127.0.0.1:45678/mcp',
      mcpToken: 'mcp-token-general-both-transient',
      env: createIsolatedEnv(stage),
      pollIntervalMs: 25,
      spawnImpl: createFakeSpawn(stage.fakeScriptPath, {
        FAKE_MODS_DIR: stage.modsDir,
        FAKE_LOG_MODE: 'ok',
        FAKE_AUTH_CALLS_PATH: callsPath,
        FAKE_AUTH_SEQUENCE: JSON.stringify([
          {
            authResult: {
              hasValidAuth: false,
              generalError: {
                message: 'Please sign in to continue',
                reason: 'dial tcp 142.250.72.10:443: i/o timeout',
              },
            },
          },
          { authResult: { hasValidAuth: true } },
        ]),
      }),
    });
    assert.equal(Number(readFileSync(callsPath, 'utf8')), 2);
  } finally {
    await handle?.dispose();
    stage.cleanup();
  }
});

test('allows up to 2 bare hasValidAuth=false boot-race probes and succeeds when probe #3 returns hasValidAuth=true', async () => {
  const stage = createValidStage();
  const callsPath = join(stage.root, 'auth-calls-bare-recover.txt');
  let handle;
  try {
    handle = await startLanguageServer({
      config: { command: stage.commandPath, startupTimeoutMs: 5_000 },
      mcpUrl: 'http://127.0.0.1:45678/mcp',
      mcpToken: 'mcp-token-bare-recover',
      env: createIsolatedEnv(stage),
      pollIntervalMs: 25,
      spawnImpl: createFakeSpawn(stage.fakeScriptPath, {
        FAKE_MODS_DIR: stage.modsDir,
        FAKE_LOG_MODE: 'ok',
        FAKE_AUTH_CALLS_PATH: callsPath,
        FAKE_AUTH_SEQUENCE: JSON.stringify([
          { authResult: { hasValidAuth: false } },
          { authResult: { hasValidAuth: false } },
          { authResult: { hasValidAuth: true } },
        ]),
      }),
    });
    assert.equal(Number(readFileSync(callsPath, 'utf8')), 3);
  } finally {
    await handle?.dispose();
    stage.cleanup();
  }
});

test('fails fast on probe #1 with non-retryable unauthenticated for permanent account blocks and terminal uiMessage', async () => {
  const cases = [
    {
      name: 'tosViolation oneof',
      payload: {
        authResult: {
          hasValidAuth: false,
          tosViolation: { reason: 'TOS violation Bearer secret_bearer_tos' },
        },
      },
      expectedMatch: /tosViolation.*TOS violation Bearer \[REDACTED\]/,
      forbidden: 'secret_bearer_tos',
    },
    {
      name: 'ineligible oneof',
      payload: {
        authResult: {
          hasValidAuth: false,
          ineligible: { message: 'Account ineligible for access mcp-token-perm-check' },
        },
      },
      expectedMatch: /ineligible.*Account ineligible for access \[REDACTED\]/,
      forbidden: 'mcp-token-perm-check',
    },
    {
      name: 'terminal uiMessage personal plans',
      payload: {
        authResult: {
          hasValidAuth: false,
          uiMessage: 'Personal plans are not allowed in this workspace (ya29.secret_oauth_1)',
        },
      },
      expectedMatch: /Personal plans are not allowed in this workspace/,
      forbidden: 'ya29.secret_oauth_1',
    },
    {
      name: 'terminal uiMessage invalid_grant',
      payload: {
        authResult: {
          hasValidAuth: false,
          generalError: { code: 'AUTH' },
          uiMessage: 'OAuth error: invalid_grant for Bearer secret_oauth_2',
        },
      },
      expectedMatch: /invalid_grant/,
      forbidden: 'secret_oauth_2',
    },
    {
      name: 'generic uiMessage with terminal generalError.reason invalid_grant',
      payload: {
        authResult: {
          hasValidAuth: false,
          generalError: { reason: 'invalid_grant' },
          uiMessage: 'Authentication check failed for Bearer secret_oauth_gen',
        },
      },
      expectedMatch: /Authentication check failed for Bearer \[REDACTED\] \(invalid_grant\)/,
      forbidden: 'secret_oauth_gen',
    },
    {
      name: 'generalError with both message and terminal reason invalid_grant',
      payload: {
        authResult: {
          hasValidAuth: false,
          generalError: {
            message: 'Authentication check failed',
            reason: 'invalid_grant',
          },
        },
      },
      expectedMatch: /Authentication check failed \(invalid_grant\)/,
    },
    {
      name: 'standalone generalError.message invalid_grant without uiMessage',
      payload: {
        authResult: {
          hasValidAuth: false,
          generalError: { message: 'invalid_grant Bearer secret_oauth_gen' },
        },
      },
      expectedMatch: /invalid_grant/,
      forbidden: 'secret_oauth_gen',
    },
    {
      name: 'long >512-byte uiMessage with pre-512 secret and invalid_grant past byte 512',
      payload: {
        authResult: {
          hasValidAuth: false,
          uiMessage: `OAuth failure Bearer secret_oauth_pre512 ${'detail padding '.repeat(35)}invalid_grant`,
        },
      },
      expectedMatch: /OAuth failure Bearer \[REDACTED\]/,
      forbidden: 'secret_oauth_pre512',
    },
  ];

  for (const tc of cases) {
    const stage = createValidStage();
    const callsPath = join(stage.root, 'auth-calls-perm.txt');
    const spawnedChildren = [];
    try {
      await assert.rejects(
        () =>
          startLanguageServer({
            config: { command: stage.commandPath, startupTimeoutMs: 5_000 },
            mcpUrl: 'http://127.0.0.1:45678/mcp',
            mcpToken: 'mcp-token-perm-check',
            env: createIsolatedEnv(stage),
            pollIntervalMs: 25,
            spawnImpl: createFakeSpawn(
              stage.fakeScriptPath,
              {
                FAKE_MODS_DIR: stage.modsDir,
                FAKE_LOG_MODE: 'ok',
                FAKE_AUTH_CALLS_PATH: callsPath,
                FAKE_AUTH_SEQUENCE: JSON.stringify([tc.payload]),
              },
              spawnedChildren,
            ),
          }),
        (err) => {
          assert.ok(err instanceof LgsvrError, tc.name);
          assert.equal(err.code, 'unauthenticated', tc.name);
          assert.equal(err.retryable, false, tc.name);
          assert.match(err.message, tc.expectedMatch, tc.name);
          if (tc.forbidden !== undefined) {
            assert.equal(err.message.includes(tc.forbidden), false, tc.name);
          }
          return true;
        },
      );
      assert.equal(Number(readFileSync(callsPath, 'utf8')), 1, `${tc.name}: expected fail-fast on probe #1`);
      assert.equal(spawnedChildren.length, 1, tc.name);
      assert.equal(await waitUntilPidDead(spawnedChildren[0].pid), true, tc.name);
    } finally {
      stage.cleanup();
    }
  }
});

test('executes up to 4 launch attempts (1 initial + 3 bind-race retries) by default and succeeds on 4th attempt', async () => {
  const stage = createValidStage();
  const blocker1 = await occupyPort();
  const blocker2 = await occupyPort();
  const blocker3 = await occupyPort();
  const spawnedChildren = [];
  let handle;
  try {
    let allocCalls = 0;
    const allocatePortImpl = async () => {
      allocCalls += 1;
      if (allocCalls === 1) return blocker1.port;
      if (allocCalls === 2) return blocker2.port;
      if (allocCalls === 3) return blocker3.port;
      return allocateEphemeralPort();
    };

    handle = await startLanguageServer({
      config: { command: stage.commandPath, startupTimeoutMs: 5_000 },
      mcpUrl: 'http://127.0.0.1:45678/mcp',
      mcpToken: 'mcp-token-retry-4',
      env: createIsolatedEnv(stage),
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

    assert.equal(allocCalls, 4);
    assert.equal(spawnedChildren.length, 4);

    const client = new ConnectClient({ baseUrl: handle.baseUrl, csrfToken: handle.csrfToken });
    const authRes = await client.getAuthStatus({});
    assert.equal(authRes.authResult?.hasValidAuth, true);
  } finally {
    if (handle) {
      await handle.dispose();
    }
    await blocker1.close();
    await blocker2.close();
    await blocker3.close();
    stage.cleanup();
  }
});

test('invokes onExit callback and cleans up --config_dir and owner.lock when child process exits unexpectedly', async () => {
  const stage = createValidStage();
  const dumpPath = join(stage.root, 'crash-dump.json');
  const explicitHome = join(stage.root, 'crash-home');
  let handle;
  try {
    handle = await startLanguageServer({
      config: {
        command: stage.commandPath,
        isolatedHome: explicitHome,
        startupTimeoutMs: 5_000,
      },
      mcpUrl: 'http://127.0.0.1:45678/mcp',
      mcpToken: 'mcp-token-crash',
      env: createIsolatedEnv(stage),
      pollIntervalMs: 30,
      spawnImpl: createFakeSpawn(stage.fakeScriptPath, {
        FAKE_MODS_DIR: stage.modsDir,
        FAKE_LOG_MODE: 'ok',
        FAKE_DUMP_PATH: dumpPath,
      }),
    });

    const dump = JSON.parse(readFileSync(dumpPath, 'utf8'));
    const lockPath = join(explicitHome, 'owner.lock');
    assert.equal(existsSync(dump.configDir), true);
    assert.equal(existsSync(lockPath), true);

    let lockHeldDuringOnExit = false;
    const exitPromise = new Promise((resolveExit) => {
      handle.onExit((code, signal) => {
        lockHeldDuringOnExit = existsSync(lockPath);
        resolveExit({ code, signal });
      });
    });

    const res = await fetch(`${handle.baseUrl}/__crash`, { method: 'POST' });
    assert.equal(res.status, 200);

    const exitInfo = await exitPromise;
    assert.equal(exitInfo.code, 42);
    assert.equal(exitInfo.signal, null);
    assert.equal(
      lockHeldDuringOnExit,
      true,
      'owner.lock must remain held while exitListeners run synchronously',
    );
    assert.equal(existsSync(dump.configDir), false);
    assert.equal(existsSync(lockPath), false);
    assert.equal(existsSync(explicitHome), true);

    await handle.dispose();
    handle = undefined;
  } finally {
    if (handle) {
      await handle.dispose();
    }
    stage.cleanup();
  }
});

test('synchronous process.once("exit") safety net terminates live child tree and cleans up --config_dir and owner.lock when parent exits without dispose()', async () => {
  const stage = createValidStage();
  try {
    const durableHome = join(stage.root, 'exit-hook-home');
    const childDumpPath = join(stage.root, 'grandchild-dump.json');
    const driverScriptPath = join(stage.root, 'parent-exit-driver.mjs');
    const serverProcessModuleUrl = new URL('../src/server-process.ts', import.meta.url).href;

    writeFileSync(
      driverScriptPath,
      `
      import { spawn } from 'node:child_process';
      import { startLanguageServer } from ${JSON.stringify(serverProcessModuleUrl)};

      await startLanguageServer({
        config: {
          command: ${JSON.stringify(stage.commandPath)},
          isolatedHome: ${JSON.stringify(durableHome)},
          startupTimeoutMs: 6000,
        },
        mcpUrl: 'http://127.0.0.1:45999/mcp',
        mcpToken: 'exit-hook-token',
        env: ${JSON.stringify(createIsolatedEnv(stage))},
        pollIntervalMs: 25,
        spawnImpl: (_cmd, args, opts) =>
          spawn(process.execPath, [${JSON.stringify(stage.fakeScriptPath)}, ...args], {
            ...opts,
            env: {
              ...opts?.env,
              FAKE_MODS_DIR: ${JSON.stringify(stage.modsDir)},
              FAKE_LOG_MODE: 'ok',
              FAKE_DUMP_PATH: ${JSON.stringify(childDumpPath)},
            },
          }),
      });

      // Exit abruptly without calling handle.dispose()!
      process.exit(0);
      `,
      'utf8',
    );

    execFileSync(process.execPath, [driverScriptPath], {
      cwd: REPO_ROOT,
      stdio: 'inherit',
    });

    const dump = JSON.parse(readFileSync(childDumpPath, 'utf8'));
    assert.equal(
      await waitUntilPidDead(dump.pid),
      true,
      'grandchild language_server fake must be killed by synchronous process exit hook',
    );
    assert.equal(existsSync(dump.configDir), false, 'per-spawn --config_dir must be removed');
    assert.equal(existsSync(join(durableHome, 'owner.lock')), false, 'owner.lock must be unlinked');
    assert.equal(existsSync(durableHome), true, 'durable isolatedHome must be preserved');
  } finally {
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
      env: createIsolatedEnv(stage),
      pollIntervalMs: 30,
      maxAttempts: 2,
      spawnImpl: (command, args, options) => {
        attempt += 1;
        const child = baseSpawn(command, args, options);
        if (attempt === 1) {
          const realPid = child.pid;
          let triggered = false;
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
      assert.equal(spawnedChildren.length, 2);
      const client = new ConnectClient({ baseUrl: handle.baseUrl, csrfToken: handle.csrfToken });
      const authRes = await client.getAuthStatus({});
      assert.equal(authRes.authResult?.hasValidAuth, true);
    } finally {
      await handle.dispose();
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
      env: createIsolatedEnv(stage),
      pollIntervalMs: 30,
      spawnImpl: (command, args, options) => {
        const child = baseSpawn(command, args, options);
        const origOff = child.off.bind(child);
        let simulated = false;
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

test('acquireExclusiveOwnerLock reclaims stale owner.lock when owner.lock.reclaim has a live PID but mtime >= 10_000 ms', () => {
  const dir = mkdtempSync(join(REAL_TMP, 'pi-agy-lgsvr-reclaim-age-'));
  try {
    const lockPath = join(dir, 'owner.lock');
    const reclaimPath = join(dir, 'owner.lock.reclaim');
    writeFileSync(lockPath, JSON.stringify({ pid: 999_999_991, createdAt: '2026-01-01T00:00:00Z' }), 'utf8');
    writeFileSync(reclaimPath, JSON.stringify({ pid: process.pid, createdAt: '2026-01-01T00:00:00Z' }), 'utf8');

    const oldDate = new Date(Date.now() - 15_000);
    utimesSync(reclaimPath, oldDate, oldDate);

    assert.equal(acquireExclusiveOwnerLock(dir, process.pid), true);
    assert.equal(existsSync(reclaimPath), false);
    const owner = JSON.parse(readFileSync(lockPath, 'utf8'));
    assert.equal(owner.pid, process.pid);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('isSafeCascadeId accepts ASCII alphanumerics, underscores, and hyphens and rejects traversal/control characters', () => {
  for (const valid of [
    'a',
    'cas-1_2',
    'ABC_09-xyz',
    '123e4567-e89b-12d3-a456-426614174000',
  ]) {
    assert.equal(isSafeCascadeId(valid), true, `expected valid cascadeId: ${valid}`);
  }

  for (const invalid of [
    '',
    '.',
    '..',
    '../evil',
    '..\\evil',
    'a/b',
    'a\\b',
    'a:b',
    'cas.db',
    'cas 1',
    'cas\0id',
    'cas\nid',
    'cas\tid',
  ]) {
    assert.equal(isSafeCascadeId(invalid), false, `expected invalid cascadeId: ${JSON.stringify(invalid)}`);
  }
});

test('exported L2 helpers: acquireExclusiveLockFile, releaseOwnedLockSync, assertSafePathNoSymlinks, isPidAliveSync, and terminatePidTree', async () => {
  const stage = createValidStage();
  try {
    const lockDir = join(stage.root, 'daemon-lock-helpers');
    mkdirSync(lockDir, { recursive: true });
    const daemonLock = join(lockDir, 'daemon.lock');

    // 1. acquireExclusiveLockFile + releaseOwnedLockSync on arbitrary lock filename
    assert.equal(acquireExclusiveLockFile(daemonLock, process.pid, 'daemon.lock'), true);
    assert.equal(existsSync(daemonLock), true);
    assert.equal(JSON.parse(readFileSync(daemonLock, 'utf8')).pid, process.pid);
    // Live contention returns false
    assert.equal(acquireExclusiveLockFile(daemonLock, process.pid, 'daemon.lock'), false);

    releaseOwnedLockSync(daemonLock, 'daemon.lock');
    assert.equal(existsSync(daemonLock), false);
    // Releasing an absent lock is a safe no-op
    releaseOwnedLockSync(daemonLock, 'daemon.lock');

    // 2. Dead-PID reclaim on arbitrary lock filename cleans <lockPath>.reclaim
    const deadPid = Number(
      execFileSync(process.execPath, ['-e', 'process.stdout.write(String(process.pid))'], {
        encoding: 'utf8',
      }).trim(),
    );
    assert.equal(await waitUntilPidDead(deadPid), true);
    assert.equal(isPidAliveSync(deadPid), false);
    assert.equal(isPidAliveSync(process.pid), true);
    assert.equal(isPidAliveSync(0), false);
    assert.equal(isPidAliveSync(-1), false);
    assert.equal(isPidAliveSync(1.5), false);

    writeFileSync(daemonLock, `${JSON.stringify({ pid: deadPid, startedAt: 1 })}\n`, 'utf8');
    assert.equal(acquireExclusiveLockFile(daemonLock, process.pid, 'daemon.lock'), true);
    assert.equal(JSON.parse(readFileSync(daemonLock, 'utf8')).pid, process.pid);
    assert.equal(existsSync(`${daemonLock}.reclaim`), false);
    releaseOwnedLockSync(daemonLock, 'daemon.lock');

    // 3. assertSafePathNoSymlinks accepts regular/missing paths and rejects symlinked ancestor/leaf
    assertSafePathNoSymlinks(daemonLock, 'daemon.lock');
    const symDir = join(stage.root, 'sym-helper-dir');
    createDirSymlink(stage.dummyDir, symDir);
    assert.throws(
      () => assertSafePathNoSymlinks(join(symDir, 'daemon.lock'), 'daemon.lock'),
      (err) => err instanceof LgsvrError && err.code === 'failed_precondition',
    );
    assert.throws(
      () => acquireExclusiveLockFile(join(symDir, 'daemon.lock'), process.pid, 'daemon.lock'),
      (err) => err instanceof LgsvrError && err.code === 'failed_precondition',
    );

    // 4. terminatePidTree terminates a live external process tree and is a safe no-op for dead/invalid/self PIDs
    await terminatePidTree(0);
    await terminatePidTree(-5);
    await terminatePidTree(deadPid);
    await terminatePidTree(process.pid);

    const sleeper = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], {
      stdio: 'ignore',
      windowsHide: true,
      detached: process.platform !== 'win32',
    });
    try {
      assert.ok(sleeper.pid && sleeper.pid > 0);
      assert.equal(isPidAliveSync(sleeper.pid), true);
      await terminatePidTree(sleeper.pid, 2_000);
      assert.equal(await waitUntilPidDead(sleeper.pid, 3_000), true);
      assert.equal(isPidAliveSync(sleeper.pid), false);
    } finally {
      if (sleeper.exitCode === null) {
        try {
          sleeper.kill('SIGKILL');
        } catch {
          // Ignore.
        }
      }
    }
  } finally {
    stage.cleanup();
  }
});

test('Bug #3: acquireExclusiveOwnerLock preserves fresh empty/corrupt owner.lock and reclaims stale (>= 10s) empty/corrupt owner.lock', () => {
  const dir = mkdtempSync(join(REAL_TMP, 'pi-agy-lgsvr-bug3-'));
  try {
    const lockPath = join(dir, 'owner.lock');
    const reclaimPath = join(dir, 'owner.lock.reclaim');

    // 1. Fresh empty owner.lock is NOT reclaimed
    writeFileSync(lockPath, '', 'utf8');
    assert.equal(acquireExclusiveOwnerLock(dir, process.pid), false);
    assert.equal(readFileSync(lockPath, 'utf8'), '');

    // 2. Stale (>= 10s) empty owner.lock IS reclaimed
    const staleDate = new Date(Date.now() - 15_000);
    utimesSync(lockPath, staleDate, staleDate);
    assert.equal(acquireExclusiveOwnerLock(dir, process.pid), true);
    assert.equal(JSON.parse(readFileSync(lockPath, 'utf8')).pid, process.pid);
    assert.equal(existsSync(reclaimPath), false);

    // 3. Fresh corrupt JSON owner.lock is NOT reclaimed
    writeFileSync(lockPath, '{not valid json', 'utf8');
    assert.equal(acquireExclusiveOwnerLock(dir, process.pid), false);
    assert.equal(readFileSync(lockPath, 'utf8'), '{not valid json');

    // 4. Stale (>= 10s) corrupt JSON owner.lock IS reclaimed
    utimesSync(lockPath, staleDate, staleDate);
    assert.equal(acquireExclusiveOwnerLock(dir, process.pid), true);
    assert.equal(JSON.parse(readFileSync(lockPath, 'utf8')).pid, process.pid);
    assert.equal(existsSync(reclaimPath), false);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('Bug #4: startLanguageServer sweeps orphaned agy-lgsvr-cfg-* directories on persistent slot while preserving unrelated dirs, symlinks, and new config dir', async () => {
  const stage = createValidStage();
  const persistentHome = join(stage.root, 'sweep-home');
  const dumpPath = join(stage.root, 'sweep-dump.json');
  let handle;
  try {
    mkdirSync(join(persistentHome, 'antigravity'), { recursive: true });
    const orphan1 = join(persistentHome, 'agy-lgsvr-cfg-old1');
    const orphan2 = join(persistentHome, 'agy-lgsvr-cfg-old2');
    const unrelatedDir = join(persistentHome, 'custom-dir');
    const symCfgDir = join(persistentHome, 'agy-lgsvr-cfg-sym');
    const symTargetFile = join(stage.dummyDir, 'mcp_config.json');

    mkdirSync(orphan1, { recursive: true });
    mkdirSync(orphan2, { recursive: true });
    mkdirSync(unrelatedDir, { recursive: true });
    writeFileSync(join(orphan1, 'mcp_config.json'), '{"secret":"old-bearer-token"}\n', 'utf8');
    writeFileSync(
      join(orphan1, 'config.json'),
      '{"userSettings":{"permissionPreset":"AGENT_PERMISSION_PRESET_TURBO"}}\n',
      'utf8',
    );
    writeFileSync(join(orphan2, 'mcp_config.json'), '{"secret":"old-bearer-token-2"}\n', 'utf8');
    writeFileSync(join(unrelatedDir, 'keep.txt'), 'keep-me', 'utf8');
    writeFileSync(symTargetFile, '{"untouched":true}\n', 'utf8');
    createDirSymlink(stage.dummyDir, symCfgDir);

    handle = await startLanguageServer({
      config: {
        command: stage.commandPath,
        isolatedHome: persistentHome,
        startupTimeoutMs: 6_000,
      },
      mcpUrl: 'http://127.0.0.1:45678/mcp',
      mcpToken: 'tok-sweep',
      env: createIsolatedEnv(stage),
      pollIntervalMs: 25,
      spawnImpl: createFakeSpawn(stage.fakeScriptPath, {
        FAKE_MODS_DIR: stage.modsDir,
        FAKE_LOG_MODE: 'ok',
        FAKE_DUMP_PATH: dumpPath,
      }),
    });

    const dump = JSON.parse(readFileSync(dumpPath, 'utf8'));
    assert.equal(existsSync(orphan1), false, 'orphaned agy-lgsvr-cfg-old1 must be removed');
    assert.equal(existsSync(orphan2), false, 'orphaned agy-lgsvr-cfg-old2 must be removed');
    assert.equal(existsSync(dump.configDir), true, 'active per-spawn config dir must survive');
    assert.equal(existsSync(join(persistentHome, 'antigravity')), true);
    assert.equal(readFileSync(join(unrelatedDir, 'keep.txt'), 'utf8'), 'keep-me');
    assert.equal(lstatSync(symCfgDir).isSymbolicLink(), true, 'symlinked dir must not be followed/removed');
    assert.equal(readFileSync(symTargetFile, 'utf8'), '{"untouched":true}\n');
  } finally {
    if (handle) {
      await handle.dispose();
    }
    stage.cleanup();
  }
});

test('terminatePidTree handles non-finite timeoutMs without hanging or throwing', async () => {
  const child = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], {
    stdio: 'ignore',
    windowsHide: true,
  });
  try {
    assert.ok(child.pid && child.pid > 0);
    await terminatePidTree(child.pid, Number.NaN);
    assert.equal(isPidAliveSync(child.pid), false);
  } finally {
    try {
      child.kill('SIGKILL');
    } catch {
      // ignore if already dead
    }
  }
});
