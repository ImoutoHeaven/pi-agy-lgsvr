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
  acquireExclusiveOwnerLock,
  allocateEphemeralPort,
  startLanguageServer,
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
  const geminiHasMcpConfig =
    existsSync(join(geminiDir, 'mcp_config.json')) ||
    existsSync(join(geminiDir, 'antigravity', 'mcp_config.json'));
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
      { pid: process.pid, argv, geminiDir, configDir, geminiHasMcpConfig, env: envSnapshot, mcpConfig },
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

test('isolates mcp_config.json in per-spawn --config_dir, locks default <USERPROFILE>/.pi/agent/antigravity-lgsvr, verifies 17 mods, detaches exit hook, and preserves durable state on dispose', async () => {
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
      join(stage.fakeUserProfile, '.pi', 'agent', 'antigravity-lgsvr'),
    );
    assert.equal(handle.persistentHomeDir, expectedDurableHome);

    const dump = JSON.parse(readFileSync(dumpPath, 'utf8'));
    assert.ok(!dump.argv.includes('--headless'));
    assert.ok(dump.argv.includes('--standalone'));
    assert.equal(dump.argv[dump.argv.indexOf('--subclient_type') + 1], 'hub');
    assert.equal(dump.argv[dump.argv.indexOf('--app_data_dir') + 1], 'antigravity');
    assert.equal(dump.argv[dump.argv.indexOf('--gemini_dir') + 1], expectedDurableHome);

    const configName = dump.argv[dump.argv.indexOf('--config_dir') + 1];
    assert.match(configName, /^pi-agy-lgsvr-cfg-[a-zA-Z0-9]+$/);
    const perSpawnConfigDir = join(expectedDurableHome, configName);
    assert.equal(existsSync(join(perSpawnConfigDir, 'mcp_config.json')), true);

    // The persistent config locations must stay untouched.
    assert.equal(dump.geminiHasMcpConfig, false);
    assert.equal(existsSync(join(expectedDurableHome, 'mcp_config.json')), false);
    assert.equal(existsSync(join(expectedDurableHome, 'antigravity', 'mcp_config.json')), false);

    // Owner lock exists with current PID
    const lockPath = join(expectedDurableHome, 'owner.lock');
    assert.equal(existsSync(lockPath), true);
    const lockJson = JSON.parse(readFileSync(lockPath, 'utf8'));
    assert.equal(lockJson.pid, process.pid);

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

test('handles owner.lock contention: allocates persistent slots/slot-1 for PI_AGY_LGSVR_HOME/default, fails closed with failed_precondition for explicit config.isolatedHome, and reclaims stale ESRCH locks', async () => {
  const stage = createValidStage();
  const sharedEnvHome = join(stage.root, 'shared-pi-home');
  const dump1Path = join(stage.root, 'dump1.json');
  const dump2Path = join(stage.root, 'dump2.json');
  let handle1;
  let handle2;
  let handle3;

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
        FAKE_DUMP_PATH: dump1Path,
      }),
    });

    assert.equal(handle1.persistentHomeDir, resolve(sharedEnvHome));
    const dump1 = JSON.parse(readFileSync(dump1Path, 'utf8'));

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

    // 3. Non-explicit secondary runtime contending on sharedEnvHome allocates persistent slots/slot-1
    handle2 = await startLanguageServer({
      config: { command: stage.commandPath, startupTimeoutMs: 6_000 },
      mcpUrl: 'http://127.0.0.1:41003/mcp',
      mcpToken: 'tok-secondary',
      env: createIsolatedEnv(stage, { PI_AGY_LGSVR_HOME: sharedEnvHome }),
      pollIntervalMs: 25,
      spawnImpl: createFakeSpawn(stage.fakeScriptPath, {
        FAKE_MODS_DIR: stage.modsDir,
        FAKE_LOG_MODE: 'ok',
        FAKE_DUMP_PATH: dump2Path,
      }),
    });

    const expectedSlot1 = resolve(join(sharedEnvHome, 'slots', 'slot-1'));
    assert.equal(handle2.persistentHomeDir, expectedSlot1);
    const dump2 = JSON.parse(readFileSync(dump2Path, 'utf8'));
    assert.equal(dump2.geminiDir, expectedSlot1);
    assert.notEqual(dump2.configDir, dump1.configDir);
    assert.equal(existsSync(join(expectedSlot1, 'antigravity')), true);
    assert.equal(existsSync(join(expectedSlot1, 'owner.lock')), true);

    const slotSessionsPath = join(expectedSlot1, 'sessions.json');
    writeFileSync(slotSessionsPath, '{"version":1,"sessions":[]}\n', 'utf8');

    // Disposing secondary slot handle releases slot-1/owner.lock and preserves persistent slot-1 data
    await handle2.dispose();
    handle2 = undefined;
    assert.equal(existsSync(expectedSlot1), true);
    assert.equal(existsSync(slotSessionsPath), true);
    assert.equal(existsSync(join(expectedSlot1, 'owner.lock')), false);
    assert.equal(existsSync(dump2.configDir), false);
    assert.equal(existsSync(join(sharedEnvHome, 'owner.lock')), true);
    assert.equal(existsSync(dump1.configDir), true);

    await handle1.dispose();
    handle1 = undefined;
    assert.equal(existsSync(join(sharedEnvHome, 'owner.lock')), false);

    // 4. Stale dead-PID (ESRCH) owner.lock is reclaimed even when config.isolatedHome is explicit!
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

    handle3 = await startLanguageServer({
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

    assert.equal(handle3.persistentHomeDir, resolve(sharedEnvHome));
    assert.equal(existsSync(join(sharedEnvHome, 'owner.lock.reclaim')), false);
    const reclaimedLock = JSON.parse(readFileSync(staleLockPath, 'utf8'));
    assert.equal(reclaimedLock.pid, process.pid);

    await handle3.dispose();
    handle3 = undefined;
    assert.equal(existsSync(staleLockPath), false);
  } finally {
    if (handle2) await handle2.dispose();
    if (handle1) await handle1.dispose();
    if (handle3) await handle3.dispose();
    stage.cleanup();
  }
});

test('falls back to ephemeral --gemini_dir only when primary home and all 8 persistent slots are occupied by live processes', async () => {
  const stage = createValidStage();
  const sharedEnvHome = join(stage.root, 'full-slots-home');
  const dumpPath = join(stage.root, 'ephemeral-dump.json');
  let handle;

  try {
    mkdirSync(join(sharedEnvHome, 'antigravity'), { recursive: true });
    writeFileSync(
      join(sharedEnvHome, 'owner.lock'),
      `${JSON.stringify({ pid: process.pid, startedAt: Date.now() })}\n`,
      'utf8',
    );

    for (let i = 1; i <= 8; i++) {
      const slotDir = join(sharedEnvHome, 'slots', `slot-${i}`);
      mkdirSync(join(slotDir, 'antigravity'), { recursive: true });
      writeFileSync(
        join(slotDir, 'owner.lock'),
        `${JSON.stringify({ pid: process.pid, startedAt: Date.now() })}\n`,
        'utf8',
      );
    }

    handle = await startLanguageServer({
      config: { command: stage.commandPath, startupTimeoutMs: 6_000 },
      mcpUrl: 'http://127.0.0.1:41010/mcp',
      mcpToken: 'tok-ephemeral-fallback',
      env: createIsolatedEnv(stage, { PI_AGY_LGSVR_HOME: sharedEnvHome }),
      pollIntervalMs: 25,
      spawnImpl: createFakeSpawn(stage.fakeScriptPath, {
        FAKE_MODS_DIR: stage.modsDir,
        FAKE_LOG_MODE: 'ok',
        FAKE_DUMP_PATH: dumpPath,
      }),
    });

    assert.equal(handle.persistentHomeDir, undefined);
    const dump = JSON.parse(readFileSync(dumpPath, 'utf8'));
    assert.notEqual(dump.geminiDir, resolve(sharedEnvHome));
    assert.ok(!dump.geminiDir.startsWith(resolve(join(sharedEnvHome, 'slots'))));
    assert.equal(existsSync(dump.geminiDir), true);

    await handle.dispose();
    handle = undefined;

    assert.equal(existsSync(dump.geminiDir), false, 'ephemeral --gemini_dir must be removed');
    assert.equal(existsSync(dump.configDir), false);
    assert.equal(existsSync(join(sharedEnvHome, 'owner.lock')), true);
    for (let i = 1; i <= 8; i++) {
      assert.equal(existsSync(join(sharedEnvHome, 'slots', `slot-${i}`, 'owner.lock')), true);
    }
  } finally {
    if (handle) await handle.dispose();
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

    // 6. Symlinked <resolvedHome>/slots directory during slot fallback
    const homeWithSymSlots = join(stage.root, 'home-sym-slots');
    mkdirSync(join(homeWithSymSlots, 'antigravity'), { recursive: true });
    writeFileSync(
      join(homeWithSymSlots, 'owner.lock'),
      `${JSON.stringify({ pid: process.pid, startedAt: Date.now() })}\n`,
      'utf8',
    );
    createDirSymlink(stage.dummyDir, join(homeWithSymSlots, 'slots'));
    await assert.rejects(
      () =>
        startLanguageServer({
          config: { command: stage.commandPath },
          mcpUrl: 'http://127.0.0.1:42000/mcp',
          mcpToken: 'tok',
          env: createIsolatedEnv(stage, { PI_AGY_LGSVR_HOME: homeWithSymSlots }),
          spawnImpl: countingSpawn,
        }),
      (err) => err instanceof LgsvrError && err.code === 'failed_precondition',
    );

    // 7. Symlinked <resolvedHome>/slots/slot-1 directory during slot fallback
    const homeWithSymSlot1 = join(stage.root, 'home-sym-slot1');
    mkdirSync(join(homeWithSymSlot1, 'antigravity'), { recursive: true });
    mkdirSync(join(homeWithSymSlot1, 'slots'), { recursive: true });
    writeFileSync(
      join(homeWithSymSlot1, 'owner.lock'),
      `${JSON.stringify({ pid: process.pid, startedAt: Date.now() })}\n`,
      'utf8',
    );
    createDirSymlink(stage.dummyDir, join(homeWithSymSlot1, 'slots', 'slot-1'));
    await assert.rejects(
      () =>
        startLanguageServer({
          config: { command: stage.commandPath },
          mcpUrl: 'http://127.0.0.1:42000/mcp',
          mcpToken: 'tok',
          env: createIsolatedEnv(stage, { PI_AGY_LGSVR_HOME: homeWithSymSlot1 }),
          spawnImpl: countingSpawn,
        }),
      (err) => err instanceof LgsvrError && err.code === 'failed_precondition',
    );

    assert.equal(spawnCount, 0);
  } finally {
    stage.cleanup();
  }
});

test('fails closed and kills child when doorstop.log is missing 17th mod [OK], has wrong PID, or has [ERROR]', async () => {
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
            },
            spawnedChildren,
          ),
        }),
      (err) => err instanceof LgsvrError && err.code === 'unauthenticated',
    );

    assert.equal(spawnedChildren.length, 1);
    assert.equal(await waitUntilPidDead(spawnedChildren[0].pid), true);
  } finally {
    stage.cleanup();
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
