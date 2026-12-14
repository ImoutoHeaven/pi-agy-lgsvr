/// <reference types="node" />

/**
 * L2 isolated `language_server.exe` process lifecycle & readiness manager (Spec §3.2).
 *
 * Strictly L2: depends only on `./types.ts`, `./doorstop.ts`, `./connect-client.ts`,
 * and Node built-in modules.
 */

import { spawn } from 'node:child_process';
import type { ChildProcess } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import {
  chmodSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  rmSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs';
import * as net from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { ConnectClient, redactSecrets } from './connect-client.ts';
import { assertDoorstopLogApplied, assertDoorstopPreflight, assertDoorstopReady } from './doorstop.ts';
import { DEFAULT_CONFIG, LgsvrError } from './types.ts';
import type { LgsvrConfig, LgsvrConfigInput, ServerHandle } from './types.ts';

const DEFAULT_MAX_LAUNCH_ATTEMPTS = 3;
const DEFAULT_POLL_INTERVAL_MS = 100;
const DEFAULT_SHUTDOWN_TIMEOUT_MS = 2_000;
const MAX_DIAGNOSTIC_BYTES = 4_096;

const STRIPPED_ENV_KEYS_UPPER = new Set([
  'GEMINI_API_KEY',
  'GOOGLE_API_KEY',
  'GEMINI_HOME',
  'ELECTRON_RUN_AS_NODE',
  'CHROME_CRASHPAD_PIPE_NAME',
  'AGY_DOORSTOP_LOG',
]);

export type ServerExitCallback = (code: number | null, signal: NodeJS.Signals | null) => void;

export interface StartLanguageServerOptions {
  config?: LgsvrConfigInput;
  mcpUrl: string;
  mcpToken: string;
  env?: NodeJS.ProcessEnv;
  signal?: AbortSignal;
  /**
   * @internal Optional spawn override for offline unit testing (e.g., launching a local
   * Node fake server). Never exposed on public `LgsvrConfig`.
   */
  spawnImpl?: typeof spawn;
  /** @internal Optional ephemeral port allocator override for offline unit testing. */
  allocatePortImpl?: () => Promise<number>;
  /** @internal Optional readiness poll interval override in milliseconds. */
  pollIntervalMs?: number;
  /** @internal Optional graceful-to-force shutdown timeout in milliseconds. */
  shutdownTimeoutMs?: number;
  /** @internal Optional max launch retry attempts (default 3). */
  maxAttempts?: number;
}

class EarlyChildExitError extends Error {
  readonly code: number | null;
  readonly signal: NodeJS.Signals | null;
  readonly diagnostic: string;

  constructor(code: number | null, signal: NodeJS.Signals | null, diagnostic: string) {
    super(`Language server exited early (code=${String(code)}, signal=${String(signal)})`);
    this.name = 'EarlyChildExitError';
    this.code = code;
    this.signal = signal;
    this.diagnostic = diagnostic;
  }
}

function resolveConfig(input?: LgsvrConfigInput): LgsvrConfig {
  if (!input) {
    return DEFAULT_CONFIG;
  }
  return {
    ...DEFAULT_CONFIG,
    ...input,
  };
}

function validateMcpInputs(mcpUrl: string, mcpToken: string): void {
  if (typeof mcpUrl !== 'string' || mcpUrl.trim().length === 0) {
    throw new LgsvrError('invalid_argument', 'mcpUrl must be a non-empty loopback URL');
  }
  let parsed: URL;
  try {
    parsed = new URL(mcpUrl);
  } catch (err) {
    throw new LgsvrError('invalid_argument', `Invalid mcpUrl: ${redactSecrets(mcpUrl)}`, {
      cause: err,
    });
  }
  if (parsed.protocol !== 'http:' || parsed.hostname !== '127.0.0.1') {
    throw new LgsvrError(
      'invalid_argument',
      `mcpUrl must target http://127.0.0.1 (got ${parsed.protocol}//${parsed.hostname})`,
    );
  }
  if (typeof mcpToken !== 'string' || mcpToken.trim().length === 0) {
    throw new LgsvrError('invalid_argument', 'mcpToken must be a non-empty string');
  }
}

function assertNotSymlinkDir(dirPath: string, label: string): void {
  const st = lstatSync(dirPath, { throwIfNoEntry: false });
  if (st === undefined) {
    return;
  }
  if (st.isSymbolicLink()) {
    throw new LgsvrError('failed_precondition', `Refusing symlink for ${label}: ${dirPath}`);
  }
  if (!st.isDirectory()) {
    throw new LgsvrError('failed_precondition', `Expected directory for ${label}: ${dirPath}`);
  }
}

function assertNotSymlinkFile(filePath: string, label: string): void {
  const st = lstatSync(filePath, { throwIfNoEntry: false });
  if (st === undefined) {
    return;
  }
  if (st.isSymbolicLink()) {
    throw new LgsvrError('failed_precondition', `Refusing symlink for ${label}: ${filePath}`);
  }
  if (!st.isFile()) {
    throw new LgsvrError('failed_precondition', `Expected regular file for ${label}: ${filePath}`);
  }
}

interface IsolatedHomeSetup {
  isolatedHome: string;
  mcpConfigPath: string;
  ownsIsolatedHome: boolean;
}

function prepareIsolatedHome(
  configuredHome: string | undefined,
  mcpUrl: string,
  mcpToken: string,
): IsolatedHomeSetup {
  let isolatedHome: string;
  let ownsIsolatedHome = false;

  if (configuredHome !== undefined && configuredHome.trim().length > 0) {
    isolatedHome = resolve(configuredHome.trim());
    assertNotSymlinkDir(isolatedHome, 'isolatedHome');
    mkdirSync(isolatedHome, { recursive: true, mode: 0o700 });
    assertNotSymlinkDir(isolatedHome, 'isolatedHome');
  } else {
    isolatedHome = mkdtempSync(join(tmpdir(), 'pi-agy-lgsvr-home-'));
    ownsIsolatedHome = true;
  }

  try {
    const antigravityDir = join(isolatedHome, 'antigravity');
    assertNotSymlinkDir(antigravityDir, 'antigravity config directory');
    mkdirSync(antigravityDir, { recursive: true, mode: 0o700 });
    assertNotSymlinkDir(antigravityDir, 'antigravity config directory');

    const mcpConfigPath = join(antigravityDir, 'mcp_config.json');
    assertNotSymlinkFile(mcpConfigPath, 'mcp_config.json');

    const mcpConfigContent = JSON.stringify(
      {
        mcpServers: {
          host: {
            serverUrl: mcpUrl,
            headers: {
              Authorization: `Bearer ${mcpToken}`,
            },
          },
        },
      },
      null,
      2,
    );

    writeFileSync(mcpConfigPath, `${mcpConfigContent}\n`, {
      encoding: 'utf8',
      mode: 0o600,
    });
    if (process.platform !== 'win32') {
      try {
        chmodSync(mcpConfigPath, 0o600);
      } catch {
        // Best-effort permission tightening.
      }
    }

    return {
      isolatedHome,
      mcpConfigPath,
      ownsIsolatedHome,
    };
  } catch (err) {
    if (ownsIsolatedHome) {
      try {
        rmSync(isolatedHome, { recursive: true, force: true });
      } catch {
        // Best-effort cleanup.
      }
    }
    throw err;
  }
}

function cleanupIsolatedHome(setup: IsolatedHomeSetup): void {
  try {
    const st = lstatSync(setup.mcpConfigPath, { throwIfNoEntry: false });
    if (st !== undefined && !st.isSymbolicLink() && st.isFile()) {
      try {
        writeFileSync(setup.mcpConfigPath, '{}\n', 'utf8');
      } catch {
        // Best-effort overwrite.
      }
      try {
        unlinkSync(setup.mcpConfigPath);
      } catch {
        // Best-effort unlink.
      }
    }
  } catch {
    // Best-effort cleanup.
  }

  if (setup.ownsIsolatedHome) {
    try {
      rmSync(setup.isolatedHome, { recursive: true, force: true });
    } catch {
      // Best-effort temp dir removal.
    }
  }
}

/**
 * Strips sensitive/interfering ambient environment variables (case-insensitively on Windows)
 * and enables `AGY_DOORSTOP_LOG=1` so `dbghelp.dll` writes attachment telemetry.
 */
export function buildLanguageServerEnv(
  baseEnv: NodeJS.ProcessEnv = process.env,
): NodeJS.ProcessEnv {
  const result: NodeJS.ProcessEnv = {};
  for (const [key, value] of Object.entries(baseEnv)) {
    if (value === undefined) {
      continue;
    }
    if (STRIPPED_ENV_KEYS_UPPER.has(key.toUpperCase())) {
      continue;
    }
    result[key] = value;
  }
  result['AGY_DOORSTOP_LOG'] = '1';
  return result;
}

/**
 * Builds the Spec §3.2 command-line argument list for `language_server.exe`.
 * Intentionally omits `--headless` so OS keyring authentication remains active.
 */
export function buildLanguageServerArgs(params: {
  port: number;
  csrfToken: string;
  isolatedHome: string;
  config: LgsvrConfig;
}): string[] {
  return [
    '--standalone',
    '--override_ide_name',
    'antigravity',
    '--subclient_type',
    'hub',
    '--override_ide_version',
    params.config.ideVersion,
    '--override_user_agent_name',
    'antigravity',
    '--http_server_port',
    String(params.port),
    '--https_server_port',
    '0',
    '--csrf_token',
    params.csrfToken,
    '--gemini_dir',
    params.isolatedHome,
    '--app_data_dir',
    'antigravity',
    '--cloud_code_endpoint',
    params.config.cloudCodeEndpoint,
    '--api_server_url',
    params.config.apiServerUrl,
    '--disable_telemetry',
  ];
}

/**
 * Reserves an available loopback port on `127.0.0.1` via bind-probe and releases it.
 */
export function allocateEphemeralPort(): Promise<number> {
  return new Promise<number>((resolvePort, rejectPort) => {
    const server = net.createServer();
    server.unref();
    server.once('error', (err) => {
      rejectPort(
        new LgsvrError('unavailable', `Failed to probe ephemeral loopback port: ${err.message}`, {
          cause: err,
        }),
      );
    });
    server.listen(0, '127.0.0.1', () => {
      const address = server.address();
      if (address === null || typeof address === 'string') {
        server.close(() => {
          rejectPort(new LgsvrError('internal', 'Failed to resolve ephemeral loopback port'));
        });
        return;
      }
      const { port } = address;
      server.close((closeErr) => {
        if (closeErr) {
          rejectPort(
            new LgsvrError(
              'unavailable',
              `Failed to release probed loopback port ${port}: ${closeErr.message}`,
              { cause: closeErr },
            ),
          );
          return;
        }
        resolvePort(port);
      });
    });
  });
}

function isChildAlive(child: ChildProcess): boolean {
  return child.exitCode === null && child.signalCode === null;
}

function waitForChildExit(child: ChildProcess, timeoutMs: number): Promise<boolean> {
  if (!isChildAlive(child)) {
    return Promise.resolve(true);
  }
  return new Promise<boolean>((resolveWait) => {
    let settled = false;
    const onDone = (): void => {
      if (settled) {
        return;
      }
      settled = true;
      clearTimeout(timer);
      child.off('exit', onDone);
      child.off('close', onDone);
      resolveWait(true);
    };
    const timer = setTimeout(() => {
      if (settled) {
        return;
      }
      settled = true;
      child.off('exit', onDone);
      child.off('close', onDone);
      resolveWait(!isChildAlive(child));
    }, Math.max(0, timeoutMs));
    timer.unref();
    child.once('exit', onDone);
    child.once('close', onDone);
  });
}

function runTaskkill(pid: number, force: boolean, timeoutMs: number): Promise<boolean> {
  return new Promise<boolean>((resolveKill) => {
    const args = force ? ['/T', '/F', '/PID', String(pid)] : ['/T', '/PID', String(pid)];
    let settled = false;
    let killer: ChildProcess;
    try {
      killer = spawn('taskkill', args, {
        stdio: 'ignore',
        windowsHide: true,
      });
    } catch {
      resolveKill(false);
      return;
    }

    const finish = (ok: boolean): void => {
      if (settled) {
        return;
      }
      settled = true;
      clearTimeout(timer);
      resolveKill(ok);
    };

    const timer = setTimeout(() => {
      try {
        killer.kill('SIGKILL');
      } catch {
        // Ignore.
      }
      finish(false);
    }, Math.max(200, timeoutMs));
    timer.unref();

    killer.once('error', () => finish(false));
    killer.once('exit', (code) => finish(code === 0));
  });
}

async function terminateProcessTree(child: ChildProcess, shutdownTimeoutMs: number): Promise<void> {
  child.stdout?.destroy();
  child.stderr?.destroy();

  if (!isChildAlive(child)) {
    return;
  }

  const pid = child.pid;
  if (pid === undefined || pid <= 0) {
    try {
      child.kill('SIGKILL');
    } catch {
      // Ignore.
    }
    return;
  }

  if (process.platform === 'win32') {
    // Attempt graceful tree stop first; if it succeeds, wait briefly before force-killing.
    const gracefulSent = await runTaskkill(pid, false, Math.min(500, shutdownTimeoutMs));
    if (gracefulSent && (await waitForChildExit(child, Math.min(300, shutdownTimeoutMs)))) {
      return;
    }
    if (!isChildAlive(child)) {
      return;
    }
    await runTaskkill(pid, true, shutdownTimeoutMs);
    if (await waitForChildExit(child, shutdownTimeoutMs)) {
      return;
    }
    try {
      child.kill('SIGKILL');
    } catch {
      // Ignore.
    }
    await waitForChildExit(child, 500);
    return;
  }

  // POSIX: signal the detached process group (-pid), falling back to child.kill.
  try {
    process.kill(-pid, 'SIGTERM');
  } catch {
    try {
      child.kill('SIGTERM');
    } catch {
      // Ignore.
    }
  }

  if (await waitForChildExit(child, shutdownTimeoutMs)) {
    return;
  }

  try {
    process.kill(-pid, 'SIGKILL');
  } catch {
    try {
      child.kill('SIGKILL');
    } catch {
      // Ignore.
    }
  }
  await waitForChildExit(child, 500);
}

function sleepInterruptible(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted || ms <= 0) {
    return Promise.resolve();
  }
  return new Promise<void>((resolveSleep) => {
    const onAbort = (): void => {
      clearTimeout(timer);
      resolveSleep();
    };
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolveSleep();
    }, ms);
    timer.unref();
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

function appendTail(current: string, chunk: Buffer | string): string {
  const text = typeof chunk === 'string' ? chunk : chunk.toString('utf8');
  const combined = current + text;
  if (combined.length <= MAX_DIAGNOSTIC_BYTES) {
    return combined;
  }
  return combined.slice(combined.length - MAX_DIAGNOSTIC_BYTES);
}

async function launchSingleAttempt(params: {
  commandPath: string;
  binDir: string;
  modsDir: string;
  logStartOffset: number;
  port: number;
  csrfToken: string;
  mcpToken: string;
  isolatedHome: string;
  config: LgsvrConfig;
  childEnv: NodeJS.ProcessEnv;
  spawnFn: typeof spawn;
  pollIntervalMs: number;
  shutdownTimeoutMs: number;
  signal?: AbortSignal;
}): Promise<{ child: ChildProcess; baseUrl: string }> {
  const {
    commandPath,
    binDir,
    modsDir,
    logStartOffset,
    port,
    csrfToken,
    mcpToken,
    isolatedHome,
    config,
    childEnv,
    spawnFn,
    pollIntervalMs,
    shutdownTimeoutMs,
    signal,
  } = params;

  const args = buildLanguageServerArgs({
    port,
    csrfToken,
    isolatedHome,
    config,
  });

  const baseUrl = `http://127.0.0.1:${port}`;
  const secretsToRedact = [csrfToken, mcpToken];

  let child: ChildProcess;
  try {
    child = spawnFn(commandPath, args, {
      cwd: binDir,
      env: childEnv,
      stdio: ['ignore', 'pipe', 'pipe'],
      windowsHide: true,
      detached: process.platform !== 'win32',
    });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    throw new LgsvrError(
      'unavailable',
      redactSecrets(`Failed to spawn language server: ${message}`, secretsToRedact),
      { retryable: true, cause: err },
    );
  }

  let diagnosticTail = '';
  const onData = (chunk: Buffer | string): void => {
    diagnosticTail = appendTail(diagnosticTail, chunk);
  };
  child.stdout?.on('data', onData);
  child.stderr?.on('data', onData);

  const probeAbort = new AbortController();
  const childState: {
    exited: boolean;
    exitCode: number | null;
    exitSignal: NodeJS.Signals | null;
    spawnError: Error | undefined;
  } = {
    exited: false,
    exitCode: null,
    exitSignal: null,
    spawnError: undefined,
  };

  const onChildError = (err: Error): void => {
    childState.spawnError = err;
    childState.exited = true;
    probeAbort.abort(err);
  };

  const onChildExit = (code: number | null, sig: NodeJS.Signals | null): void => {
    childState.exited = true;
    childState.exitCode = code;
    childState.exitSignal = sig;
    probeAbort.abort(new EarlyChildExitError(code, sig, diagnosticTail));
  };

  const onCallerAbort = (): void => {
    probeAbort.abort(signal?.reason);
  };

  child.once('error', onChildError);
  child.once('exit', onChildExit);
  if (signal) {
    if (signal.aborted) {
      probeAbort.abort(signal.reason);
    } else {
      signal.addEventListener('abort', onCallerAbort, { once: true });
    }
  }

  const cleanupStartupListeners = (): void => {
    child.off('error', onChildError);
    child.off('exit', onChildExit);
    if (signal) {
      signal.removeEventListener('abort', onCallerAbort);
    }
  };

  const throwIfChildExited = (): void => {
    if (childState.spawnError !== undefined) {
      throw new EarlyChildExitError(
        childState.exitCode,
        childState.exitSignal,
        redactSecrets(childState.spawnError.message, secretsToRedact),
      );
    }
    if (childState.exited || !isChildAlive(child)) {
      throw new EarlyChildExitError(
        childState.exited ? childState.exitCode : child.exitCode,
        childState.exited ? childState.exitSignal : child.signalCode,
        redactSecrets(diagnosticTail.trim(), secretsToRedact),
      );
    }
  };

  try {
    const client = new ConnectClient({
      baseUrl,
      csrfToken,
      unaryTimeoutMs: Math.min(2_000, config.startupTimeoutMs),
      maxFrameBytes: config.maxFrameBytes,
    });

    const deadline = Date.now() + config.startupTimeoutMs;

    while (true) {
      if (signal?.aborted) {
        throw new LgsvrError('canceled', 'Language server startup canceled', {
          retryable: false,
          cause: signal.reason,
        });
      }

      throwIfChildExited();

      const remainingMs = deadline - Date.now();
      if (remainingMs <= 0) {
        throw new LgsvrError(
          'unavailable',
          redactSecrets(
            `Language server failed to become ready within ${config.startupTimeoutMs}ms`,
            secretsToRedact,
          ),
          { retryable: true },
        );
      }

      try {
        const authRes = await client.getAuthStatus(
          {},
          {
            timeoutMs: Math.min(2_000, Math.max(100, remainingMs)),
            signal: probeAbort.signal,
          },
        );
        if (authRes.authResult?.hasValidAuth !== true) {
          throw new LgsvrError(
            'unauthenticated',
            'Language server does not have valid authentication (GetAuthStatus hasValidAuth !== true)',
            { retryable: false },
          );
        }
        break;
      } catch (err) {
        if (signal?.aborted) {
          throw new LgsvrError('canceled', 'Language server startup canceled', {
            retryable: false,
            cause: signal.reason,
          });
        }
        throwIfChildExited();
        if (err instanceof LgsvrError && err.code === 'unauthenticated') {
          throw err;
        }
        const sleepMs = Math.min(pollIntervalMs, Math.max(0, deadline - Date.now()));
        if (sleepMs > 0) {
          await sleepInterruptible(sleepMs, probeAbort.signal);
        }
      }
    }

    const childPid = child.pid;
    if (childPid === undefined || childPid <= 0) {
      throw new LgsvrError(
        'doorstop_misconfigured',
        'Unable to verify doorstop.log: child process PID is unavailable',
      );
    }

    // Fail-closed post-launch doorstop attachment verification (Spec §3.2, §3.3).
    assertDoorstopLogApplied(modsDir, childPid, logStartOffset);

    // Guard against the child crashing immediately after returning GetAuthStatus 200.
    throwIfChildExited();

    // Startup succeeded: detach startup-only listeners and keep draining stdio safely.
    cleanupStartupListeners();
    child.stdout?.off('data', onData);
    child.stderr?.off('data', onData);
    child.stdout?.resume();
    child.stderr?.resume();

    return { child, baseUrl };
  } catch (err) {
    cleanupStartupListeners();
    await terminateProcessTree(child, shutdownTimeoutMs);
    throw err;
  }
}

/**
 * Starts an isolated `language_server.exe` process with fail-closed doorstop verification,
 * loopback `mcp_config.json` provisioning, ephemeral port bind-probe (with up to 3 retries),
 * `GetAuthStatus` readiness polling, and post-launch `doorstop.log` verification.
 */
export async function startLanguageServer(
  options: StartLanguageServerOptions,
): Promise<ServerHandle> {
  if (options.signal?.aborted) {
    throw new LgsvrError('canceled', 'Language server startup canceled', {
      retryable: false,
      cause: options.signal.reason,
    });
  }

  validateMcpInputs(options.mcpUrl, options.mcpToken);

  const config = resolveConfig(options.config);
  const baseEnv = options.env ?? process.env;
  const spawnFn = options.spawnImpl ?? spawn;
  const allocatePort = options.allocatePortImpl ?? allocateEphemeralPort;
  const pollIntervalMs = options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
  const shutdownTimeoutMs = options.shutdownTimeoutMs ?? DEFAULT_SHUTDOWN_TIMEOUT_MS;
  const maxAttempts = Math.max(1, options.maxAttempts ?? DEFAULT_MAX_LAUNCH_ATTEMPTS);

  // 1. Fail-closed Doorstop preflight (no bypass path).
  const initialPreflight = assertDoorstopReady(config, baseEnv);

  // 2. Prepare isolated --gemini_dir & write <isolatedHome>/antigravity/mcp_config.json.
  const isolatedSetup = prepareIsolatedHome(
    config.isolatedHome,
    options.mcpUrl,
    options.mcpToken,
  );
  const childEnv = buildLanguageServerEnv(baseEnv);

  let launched: { child: ChildProcess; baseUrl: string; csrfToken: string } | undefined;

  try {
    let lastEarlyExit: EarlyChildExitError | undefined;

    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
      if (options.signal?.aborted) {
        throw new LgsvrError('canceled', 'Language server startup canceled', {
          retryable: false,
          cause: options.signal.reason,
        });
      }

      // Refresh logStartOffset before every spawn attempt (and verify doorstop.log is not a symlink).
      const attemptPreflight =
        attempt === 1
          ? initialPreflight
          : assertDoorstopPreflight(initialPreflight.binDir, baseEnv);

      const port = await allocatePort();
      const csrfToken = randomBytes(32).toString('hex');

      try {
        const result = await launchSingleAttempt({
          commandPath: initialPreflight.commandPath,
          binDir: initialPreflight.binDir,
          modsDir: attemptPreflight.modsDir,
          logStartOffset: attemptPreflight.logStartOffset,
          port,
          csrfToken,
          mcpToken: options.mcpToken,
          isolatedHome: isolatedSetup.isolatedHome,
          config,
          childEnv,
          spawnFn,
          pollIntervalMs,
          shutdownTimeoutMs,
          signal: options.signal,
        });
        launched = { ...result, csrfToken };
        break;
      } catch (err) {
        if (err instanceof EarlyChildExitError) {
          lastEarlyExit = err;
          if (attempt < maxAttempts) {
            continue;
          }
          const detail = err.diagnostic ? `: ${err.diagnostic}` : '';
          throw new LgsvrError(
            'unavailable',
            redactSecrets(
              `Language server exited early after ${maxAttempts} attempt(s) (code=${String(err.code)}, signal=${String(err.signal)})${detail}`,
              [csrfToken, options.mcpToken],
            ),
            { retryable: true, cause: err },
          );
        }
        throw err;
      }
    }

    if (!launched) {
      throw new LgsvrError(
        'unavailable',
        `Language server failed to start after ${maxAttempts} attempt(s)`,
        { retryable: true, cause: lastEarlyExit },
      );
    }
  } catch (err) {
    cleanupIsolatedHome(isolatedSetup);
    throw err;
  }

  const { child, baseUrl, csrfToken } = launched;
  const exitListeners = new Set<ServerExitCallback>();
  let disposing = false;
  let disposePromise: Promise<void> | undefined;
  let unexpectedExit: { code: number | null; signal: NodeJS.Signals | null } | undefined;

  const handleUnexpectedExit = (code: number | null, sig: NodeJS.Signals | null): void => {
    if (disposing || unexpectedExit !== undefined) {
      return;
    }
    unexpectedExit = { code, signal: sig };
    for (const listener of [...exitListeners]) {
      try {
        listener(code, sig);
      } catch {
        // Never allow a listener exception to crash the process.
      }
    }
  };

  child.once('exit', handleUnexpectedExit);
  if (!isChildAlive(child)) {
    handleUnexpectedExit(child.exitCode, child.signalCode);
  }
  // Prevent unhandled 'error' event on child after startup.
  child.on('error', () => {
    // Exit handler covers unexpected termination.
  });

  return {
    baseUrl,
    csrfToken,
    onExit(cb: ServerExitCallback): void {
      if (disposing) {
        return;
      }
      exitListeners.add(cb);
      if (unexpectedExit !== undefined) {
        const recorded = unexpectedExit;
        queueMicrotask(() => {
          if (!disposing && exitListeners.has(cb)) {
            try {
              cb(recorded.code, recorded.signal);
            } catch {
              // Ignore listener errors.
            }
          }
        });
      }
    },
    dispose(): Promise<void> {
      if (disposePromise !== undefined) {
        return disposePromise;
      }
      disposing = true;
      exitListeners.clear();
      child.off('exit', handleUnexpectedExit);
      disposePromise = (async () => {
        try {
          await terminateProcessTree(child, shutdownTimeoutMs);
        } finally {
          cleanupIsolatedHome(isolatedSetup);
        }
      })();
      return disposePromise;
    },
  };
}
