/// <reference types="node" />

/**
 * L2 isolated `language_server.exe` process lifecycle, per-spawn `--config_dir`
 * isolation, `<isolatedHome>/owner.lock` concurrency coordination, and readiness
 * manager (Spec §3.2).
 *
 * Strictly L2: depends only on `./types.ts`, `./doorstop.ts`, `./connect-client.ts`,
 * and Node built-in modules.
 */

import { spawn, spawnSync } from 'node:child_process';
import type { ChildProcess } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import {
  chmodSync,
  closeSync,
  constants,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  readdirSync,
  readFileSync,
  rmSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs';
import * as net from 'node:net';
import { homedir } from 'node:os';
import { basename, join, resolve } from 'node:path';
import { ConnectClient } from './connect-client.ts';
import {
  assertDoorstopLogApplied,
  assertDoorstopPreflight,
  assertDoorstopReady,
  assertNoSymlinkAncestors,
} from './doorstop.ts';
import {
  getEnvCaseInsensitive,
  isPlainRecord,
  LgsvrError,
  MAX_TIMEOUT_MS,
  redactSecrets,
  reportError,
  resolveConfig,
} from './types.ts';
import type {
  GetAuthStatusResponse,
  LgsvrConfig,
  LgsvrConfigInput,
  ServerHandle,
} from './types.ts';

const DEFAULT_MAX_LAUNCH_ATTEMPTS = 4;
const DEFAULT_POLL_INTERVAL_MS = 100;
const DEFAULT_SHUTDOWN_TIMEOUT_MS = 2_000;
const DEFAULT_PROBE_TIMEOUT_MS = 5_000;
const MAX_PROBE_DETAIL_CHARS = 512;
const BARE_UNAUTH_CONFIRM_PROBES = 3;
const PERMANENT_AUTH_ONEOF_KEYS = [
  'tosViolation',
  'ineligible',
  'verificationRequired',
  'projectRequired',
  'headlessAuthRequired',
  'licenseRequired',
] as const;
const HARD_TERMINAL_AUTH_MESSAGE_RE =
  /\b(?:invalid_grant|unauthorized_client|revoked|account suspended)\b|personal plans are not allowed|doesn'?t have access to antigravity|disabled by mdm policy/i;

const TRANSIENT_AUTH_TRANSPORT_RE =
  /\b(?:dial tcp|read tcp|write tcp|wsarecv|wsasend|connectex|forcibly closed|no such host|temporary failure in name resolution|broken pipe|network is unreachable|i\/o timeout|timed? out|timeout|deadline[ _-]?exceeded|connection (?:reset|refused|closed|aborted|lost)|econnreset|econnrefused|econnaborted|etimedout|epipe|enotfound|eai_again|eof|tls handshake|proxy|407|429|500|502|503|504|service unavailable|temporarily unavailable|too many requests|rate[ _-]?limit|try again later|refreshing|retrying)\b/i;

const SOFT_TERMINAL_AUTH_MESSAGE_RE =
  /\b(?:unauthenticated|unauthorized|not authorized|permission[ _-]?denied|access denied|login required|not logged in|logged out|not signed in|signed out|verification required|invalid[ _-]?(?:credentials?|oauth|token)|expired[ _-]?(?:token|credentials?|oauth)|(?:please|must|need to)\s+sign in|sign in (?:required|again|to continue))\b/i;
const MAX_DIAGNOSTIC_BYTES = 4_096;
const RECLAIM_STALE_MS = 10_000;
const RECLAIM_MAX_ATTEMPTS = 3;
const RECLAIM_RETRY_DELAY_MS = 15;
const SAFE_CASCADE_ID_RE = /^[A-Za-z0-9_-]+$/;
const ORPHAN_CONFIG_DIR_RE = /^agy-lgsvr-cfg-/;
const WINDOWS_TRANSIENT_FS_CODES = new Set(['EPERM', 'EACCES', 'EBUSY']);
const SLEEP_SYNC_BUFFER = new Int32Array(new SharedArrayBuffer(4));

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
  /** @internal Optional force shutdown timeout in milliseconds. */
  shutdownTimeoutMs?: number;
  /** @internal Optional max launch attempts (default 4: 1 initial + 3 retries). */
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

interface SpawnIsolationSetup {
  readonly geminiDir: string;
  readonly persistentHomeDir: string;
  readonly ownedLockPath: string;
  readonly perSpawnConfigDir: string;
  readonly mcpConfigPath: string;
}

function resolveHomeDir(baseEnv: NodeJS.ProcessEnv, hasCustomEnv: boolean): string {
  if (hasCustomEnv) {
    const keys =
      process.platform === 'win32' ? ['USERPROFILE', 'HOME'] : ['HOME', 'USERPROFILE'];
    for (const key of keys) {
      const candidate = getEnvCaseInsensitive(baseEnv, key)?.trim();
      if (candidate && candidate.length > 0) {
        return candidate;
      }
    }
  }
  return homedir();
}

export function resolveCandidateIsolatedHome(
  config: LgsvrConfig,
  baseEnv: NodeJS.ProcessEnv,
  hasCustomEnv: boolean,
): { resolvedHome: string; explicitIsolatedHome: boolean } {
  const fromConfig = config.isolatedHome?.trim();
  if (fromConfig && fromConfig.length > 0) {
    return {
      resolvedHome: resolve(fromConfig),
      explicitIsolatedHome: true,
    };
  }

  const fromEnv = getEnvCaseInsensitive(baseEnv, 'PI_AGY_LGSVR_HOME')?.trim();
  if (fromEnv && fromEnv.length > 0) {
    return {
      resolvedHome: resolve(fromEnv),
      explicitIsolatedHome: false,
    };
  }

  return {
    resolvedHome: resolve(
      join(resolveHomeDir(baseEnv, hasCustomEnv), '.cache', 'antigravity-lgsvr'),
    ),
    explicitIsolatedHome: false,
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

export function assertSafePathNoSymlinks(targetPath: string, label = 'path'): void {
  try {
    assertNoSymlinkAncestors(targetPath, label);
  } catch (err) {
    if (err instanceof LgsvrError) {
      throw new LgsvrError('failed_precondition', err.message, {
        retryable: false,
        cause: err,
      });
    }
    throw new LgsvrError(
      'failed_precondition',
      `Failed to inspect ${label}: ${targetPath}`,
      { retryable: false, cause: err },
    );
  }
}

function assertSafeExistingOrMissingDir(dirPath: string, label: string): void {
  assertSafePathNoSymlinks(dirPath, label);
  const st = lstatSync(dirPath, { throwIfNoEntry: false });
  if (st === undefined) {
    return;
  }
  if (st.isSymbolicLink()) {
    throw new LgsvrError('failed_precondition', `Refusing symlink for ${label}: ${dirPath}`, {
      retryable: false,
    });
  }
  if (!st.isDirectory()) {
    throw new LgsvrError('failed_precondition', `Expected directory for ${label}: ${dirPath}`, {
      retryable: false,
    });
  }
}

function assertSafeExistingDir(dirPath: string, label: string): void {
  assertSafePathNoSymlinks(dirPath, label);
  const st = lstatSync(dirPath, { throwIfNoEntry: false });
  if (st === undefined) {
    throw new LgsvrError('failed_precondition', `Missing ${label}: ${dirPath}`, {
      retryable: false,
    });
  }
  if (st.isSymbolicLink()) {
    throw new LgsvrError('failed_precondition', `Refusing symlink for ${label}: ${dirPath}`, {
      retryable: false,
    });
  }
  if (!st.isDirectory()) {
    throw new LgsvrError('failed_precondition', `Expected directory for ${label}: ${dirPath}`, {
      retryable: false,
    });
  }
}

function assertLockNotSymlinkOrDir(
  lockPath: string,
  label = 'owner.lock',
): ReturnType<typeof lstatSync> {
  const st = lstatSync(lockPath, { throwIfNoEntry: false });
  if (st === undefined) {
    return undefined;
  }
  if (st.isSymbolicLink()) {
    throw new LgsvrError('failed_precondition', `Refusing symlink for ${label}: ${lockPath}`, {
      retryable: false,
    });
  }
  if (!st.isFile()) {
    throw new LgsvrError(
      'failed_precondition',
      `Expected regular file for ${label}: ${lockPath}`,
      { retryable: false },
    );
  }
  return st;
}

function isWindowsTransientFsError(err: unknown): boolean {
  const code = (err as NodeJS.ErrnoException | undefined)?.code;
  return code !== undefined && WINDOWS_TRANSIENT_FS_CODES.has(code);
}

function sleepSyncMs(delayMs: number): void {
  if (delayMs <= 0) {
    return;
  }
  Atomics.wait(SLEEP_SYNC_BUFFER, 0, 0, delayMs);
}

export function isPidAliveSync(pid: number): boolean {
  if (!Number.isInteger(pid) || pid <= 0) {
    return false;
  }
  if (pid === process.pid) {
    return true;
  }
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return (err as NodeJS.ErrnoException | undefined)?.code !== 'ESRCH';
  }
}

function readLockFilePid(lockPath: string): number | undefined {
  let rawText: string;
  try {
    rawText = readFileSync(lockPath, 'utf8');
  } catch (err) {
    if ((err as NodeJS.ErrnoException)?.code !== 'ENOENT') {
      reportError('server: read owner lock', err);
    }
    return undefined;
  }

  // A competing owner may have created the file but not yet written its PID.
  if (!rawText.trim()) return undefined;
  let parsed: unknown;
  try {
    parsed = JSON.parse(rawText);
  } catch (err) {
    reportError('server: parse owner lock', err);
    return undefined;
  }

  if (!isPlainRecord(parsed)) {
    return undefined;
  }

  const pid = parsed['pid'];
  if (typeof pid !== 'number' || !Number.isInteger(pid) || pid <= 0) {
    return undefined;
  }
  return pid;
}

type LockCreateResult = 'acquired' | 'exists' | 'busy';

function tryCreateExclusiveLockFile(
  lockPath: string,
  pid: number,
  label: string,
  treatWindowsTransientAsBusy = false,
): LockCreateResult {
  assertLockNotSymlinkOrDir(lockPath, label);

  let fd: number;
  try {
    fd = openSync(lockPath, constants.O_CREAT | constants.O_EXCL | constants.O_WRONLY, 0o600);
  } catch (err) {
    const code = (err as NodeJS.ErrnoException | undefined)?.code;
    if (code === 'EEXIST') {
      assertLockNotSymlinkOrDir(lockPath, label);
      return 'exists';
    }
    if (treatWindowsTransientAsBusy && isWindowsTransientFsError(err)) {
      return 'busy';
    }
    const message = err instanceof Error ? err.message : String(err);
    throw new LgsvrError(
      'failed_precondition',
      `Failed to acquire ${label} at ${lockPath}: ${message}`,
      { retryable: false, cause: err },
    );
  }

  try {
    const payload = `${JSON.stringify({ pid, startedAt: Date.now() })}\n`;
    writeFileSync(fd, payload, { encoding: 'utf8' });
  } catch (err) {
    try {
      closeSync(fd);
    } catch (err) {
      reportError('server: close lock', err);
    }
    try {
      assertSafePathNoSymlinks(lockPath, label);
      unlinkSync(lockPath);
    } catch (err) {
      reportError('server: remove failed lock', err);
    }
    const message = err instanceof Error ? err.message : String(err);
    throw new LgsvrError(
      'failed_precondition',
      `Failed to write ${label} at ${lockPath}: ${message}`,
      { retryable: false, cause: err },
    );
  }

  closeSync(fd);
  if (process.platform !== 'win32') {
    try {
      chmodSync(lockPath, 0o600);
    } catch (err) {
      reportError('server: set lock permissions', err);
    }
  }
  return 'acquired';
}

function unlinkWithWindowsRetry(
  filePath: string,
  label: string,
  unlinkFn: typeof unlinkSync = unlinkSync,
): 'ok' | 'busy' {
  for (let attempt = 1; attempt <= RECLAIM_MAX_ATTEMPTS; attempt++) {
    try {
      assertSafePathNoSymlinks(filePath, label);
      unlinkFn(filePath);
      return 'ok';
    } catch (err) {
      const code = (err as NodeJS.ErrnoException | undefined)?.code;
      if (code === 'ENOENT') {
        return 'ok';
      }
      if (isWindowsTransientFsError(err)) {
        if (attempt < RECLAIM_MAX_ATTEMPTS) {
          sleepSyncMs(RECLAIM_RETRY_DELAY_MS);
          continue;
        }
        return 'busy';
      }
      const message = err instanceof Error ? err.message : String(err);
      throw new LgsvrError(
        'failed_precondition',
        `Failed to remove ${label} at ${filePath}: ${message}`,
        { retryable: false, cause: err },
      );
    }
  }
  return 'busy';
}

function safeUnlinkRegularFile(filePath: string, label: string): void {
  try {
    const st = lstatSync(filePath, { throwIfNoEntry: false });
    if (st !== undefined && !st.isSymbolicLink() && st.isFile()) {
      unlinkWithWindowsRetry(filePath, label);
    }
  } catch (err) {
    reportError('server: clean up lock', err);
  }
}

function isStaleDeadExternalLock(lockPath: string, label: string): boolean {
  const st = assertLockNotSymlinkOrDir(lockPath, label);
  if (st === undefined) {
    return true;
  }

  const pid = readLockFilePid(lockPath);
  if (pid === process.pid) {
    return false;
  }
  if (pid === undefined) {
    return Date.now() - Number(st.mtimeMs) >= RECLAIM_STALE_MS;
  }

  return !isPidAliveSync(pid);
}

function acquireReclaimGuard(reclaimPath: string, pid: number, reclaimLabel: string): boolean {
  assertSafePathNoSymlinks(reclaimPath, reclaimLabel);
  const firstAttempt = tryCreateExclusiveLockFile(reclaimPath, pid, reclaimLabel, true);
  if (firstAttempt === 'acquired') {
    return true;
  }
  if (firstAttempt === 'busy') {
    sleepSyncMs(RECLAIM_RETRY_DELAY_MS);
    return tryCreateExclusiveLockFile(reclaimPath, pid, reclaimLabel, true) === 'acquired';
  }

  const st = assertLockNotSymlinkOrDir(reclaimPath, reclaimLabel);
  if (st !== undefined) {
    const reclaimPid = readLockFilePid(reclaimPath);
    const isFresh = Date.now() - Number(st.mtimeMs) < RECLAIM_STALE_MS;
    if (isFresh && (reclaimPid === undefined || isPidAliveSync(reclaimPid))) {
      return false;
    }

    if (unlinkWithWindowsRetry(reclaimPath, reclaimLabel) === 'busy') {
      return false;
    }
  }

  return tryCreateExclusiveLockFile(reclaimPath, pid, reclaimLabel, true) === 'acquired';
}

/**
 * Atomically acquires `lockPath` for `pid`, reclaiming stale dead-PID locks
 * behind an exclusive `<lockPath>.reclaim` guard with Windows NTFS retry handling.
 */
export function acquireExclusiveLockFile(
  lockPath: string,
  pid: number = process.pid,
  label: string = basename(lockPath),
): boolean {
  assertSafePathNoSymlinks(lockPath, label);
  const firstAttempt = tryCreateExclusiveLockFile(lockPath, pid, label, true);
  if (firstAttempt === 'acquired') {
    return true;
  }
  if (firstAttempt === 'busy' || !isStaleDeadExternalLock(lockPath, label)) {
    return false;
  }

  const reclaimPath = `${lockPath}.reclaim`;
  const reclaimLabel = `${label}.reclaim`;
  if (!acquireReclaimGuard(reclaimPath, pid, reclaimLabel)) {
    return false;
  }

  try {
    for (let attempt = 1; attempt <= RECLAIM_MAX_ATTEMPTS; attempt++) {
      if (!isStaleDeadExternalLock(lockPath, label)) {
        return false;
      }

      const stBeforeUnlink = assertLockNotSymlinkOrDir(lockPath, label);
      if (stBeforeUnlink !== undefined) {
        if (unlinkWithWindowsRetry(lockPath, label) === 'busy') {
          if (attempt < RECLAIM_MAX_ATTEMPTS) {
            sleepSyncMs(RECLAIM_RETRY_DELAY_MS);
            continue;
          }
          return false;
        }
      }

      const createResult = tryCreateExclusiveLockFile(lockPath, pid, label, true);
      if (createResult === 'acquired') {
        return true;
      }
      if (createResult === 'exists' && !isStaleDeadExternalLock(lockPath, label)) {
        return false;
      }
      if (attempt < RECLAIM_MAX_ATTEMPTS) {
        sleepSyncMs(RECLAIM_RETRY_DELAY_MS);
      }
    }
    return false;
  } finally {
    safeUnlinkRegularFile(reclaimPath, reclaimLabel);
  }
}

/**
 * Atomically acquires `<dir>/owner.lock` for `pid`, reclaiming stale dead-PID locks
 * behind an exclusive `<dir>/owner.lock.reclaim` guard with Windows NTFS retry handling.
 */
export function acquireExclusiveOwnerLock(dir: string, pid: number = process.pid): boolean {
  return acquireExclusiveLockFile(join(dir, 'owner.lock'), pid, 'owner.lock');
}

function ensureHomeWithAntigravity(dirPath: string, label: string): void {
  assertSafeExistingOrMissingDir(dirPath, label);
  mkdirSync(dirPath, { recursive: true, mode: 0o700 });
  assertSafeExistingDir(dirPath, label);

  const antigravityDir = join(dirPath, 'antigravity');
  assertSafeExistingOrMissingDir(antigravityDir, `${label} antigravity directory`);
  mkdirSync(antigravityDir, { recursive: true, mode: 0o700 });
  assertSafeExistingDir(antigravityDir, `${label} antigravity directory`);
}

function writePrivateJsonFileSync(filePath: string, label: string, value: unknown): void {
  const content = `${JSON.stringify(value, null, 2)}\n`;
  assertSafePathNoSymlinks(filePath, label);
  writeFileSync(filePath, content, {
    flag: 'wx',
    encoding: 'utf8',
    mode: 0o600,
  });
  if (process.platform !== 'win32') {
    try {
      chmodSync(filePath, 0o600);
    } catch (err) {
      reportError(`server: set ${label} permissions`, err);
    }
  }
}

function prepareSpawnIsolation(params: {
  config: LgsvrConfig;
  baseEnv: NodeJS.ProcessEnv;
  hasCustomEnv: boolean;
  mcpUrl: string;
  mcpToken: string;
}): SpawnIsolationSetup {
  const { resolvedHome } = resolveCandidateIsolatedHome(
    params.config,
    params.baseEnv,
    params.hasCustomEnv,
  );

  ensureHomeWithAntigravity(resolvedHome, 'isolatedHome');

  if (!acquireExclusiveOwnerLock(resolvedHome, process.pid)) {
    throw new LgsvrError(
      'failed_precondition',
      `isolatedHome is already locked by another active runtime: ${resolvedHome}`,
      { retryable: false },
    );
  }

  const ownedLockPath = join(resolvedHome, 'owner.lock');
  let perSpawnConfigDir: string | undefined;
  try {
    sweepOrphanedConfigDirsSync(resolvedHome);
    perSpawnConfigDir = mkdtempSync(join(resolvedHome, 'agy-lgsvr-cfg-'));
    assertSafeExistingDir(perSpawnConfigDir, 'per-spawn config directory');
    if (process.platform !== 'win32') {
      try {
        chmodSync(perSpawnConfigDir, 0o700);
      } catch (err) {
        reportError('server: set config directory permissions', err);
      }
    }

    const userConfigPath = join(perSpawnConfigDir, 'config.json');
    writePrivateJsonFileSync(userConfigPath, 'user config', {
      userSettings: {
        permissionPreset: 'AGENT_PERMISSION_PRESET_TURBO',
      },
    });

    const mcpConfigPath = join(perSpawnConfigDir, 'mcp_config.json');
    writePrivateJsonFileSync(mcpConfigPath, 'MCP config', {
      mcpServers: {
        host: {
          serverUrl: params.mcpUrl,
          headers: {
            Authorization: `Bearer ${params.mcpToken}`,
          },
        },
      },
    });

    return {
      geminiDir: resolvedHome,
      persistentHomeDir: resolvedHome,
      ownedLockPath,
      perSpawnConfigDir,
      mcpConfigPath,
    };
  } catch (err) {
    if (perSpawnConfigDir !== undefined) {
      try {
        assertSafeExistingOrMissingDir(perSpawnConfigDir, 'per-spawn config directory');
        rmSync(perSpawnConfigDir, { recursive: true, force: true });
      } catch (err) {
        reportError('server: remove failed config directory', err);
      }
    }
    releaseOwnedLockSync(ownedLockPath, 'owner.lock');
    throw err;
  }
}

function cleanupSpawnIsolationSync(setup: SpawnIsolationSetup): void {
  try {
    assertSafeExistingOrMissingDir(setup.perSpawnConfigDir, 'per-spawn config directory');
    const mcpSt = lstatSync(setup.mcpConfigPath, { throwIfNoEntry: false });
    if (mcpSt !== undefined && !mcpSt.isSymbolicLink() && mcpSt.isFile() && mcpSt.nlink === 1) {
      try {
        writeFileSync(setup.mcpConfigPath, '{}\n', 'utf8');
      } catch (err) {
        reportError('server: clear MCP config', err);
      }
    }
  } catch (err) {
    reportError('server: inspect MCP config', err);
  }

  try {
    assertSafeExistingOrMissingDir(setup.perSpawnConfigDir, 'per-spawn config directory');
    rmSync(setup.perSpawnConfigDir, { recursive: true, force: true });
  } catch (err) {
    reportError('server: remove config directory', err);
  }

  releaseOwnedLockSync(setup.ownedLockPath, 'owner.lock');
}

export function releaseOwnedLockSync(lockPath: string, label: string = basename(lockPath)): void {
  try {
    assertSafePathNoSymlinks(lockPath, label);
    const lockSt = lstatSync(lockPath, { throwIfNoEntry: false });
    if (lockSt !== undefined && !lockSt.isSymbolicLink() && lockSt.isFile()) {
      if (unlinkWithWindowsRetry(lockPath, label) === 'busy') {
        reportError(
          `server: release ${label}`,
          new Error(`${label} remained busy after retries at ${lockPath}`),
        );
      }
    }
  } catch (err) {
    reportError(`server: release ${label}`, err);
  }
}

function sweepOrphanedConfigDirsSync(dir: string): void {
  let entries;
  try {
    entries = readdirSync(dir, { withFileTypes: true });
  } catch (err) {
    reportError('server: sweep orphaned config dir', err);
    return;
  }

  for (const entry of entries) {
    if (!ORPHAN_CONFIG_DIR_RE.test(entry.name)) {
      continue;
    }
    const entryPath = join(dir, entry.name);
    try {
      const st = lstatSync(entryPath, { throwIfNoEntry: false });
      if (st === undefined || st.isSymbolicLink() || !st.isDirectory()) {
        continue;
      }
      const mcpPath = join(entryPath, 'mcp_config.json');
      const mcpSt = lstatSync(mcpPath, { throwIfNoEntry: false });
      if (mcpSt !== undefined && !mcpSt.isSymbolicLink() && mcpSt.isFile() && mcpSt.nlink === 1) {
        try {
          writeFileSync(mcpPath, '{}\n', 'utf8');
        } catch (err) {
          reportError('server: scrub orphaned MCP config', err);
        }
      }
      rmSync(entryPath, { recursive: true, force: true });
    } catch (err) {
      reportError('server: sweep orphaned config dir', err);
    }
  }
}

export function isSafeCascadeId(cascadeId: string): boolean {
  return typeof cascadeId === 'string' && SAFE_CASCADE_ID_RE.test(cascadeId);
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
  geminiDir: string;
  configDir: string;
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
    params.geminiDir,
    '--config_dir',
    basename(params.configDir),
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

function normalizeShutdownTimeoutMs(timeoutMs: number): number {
  return typeof timeoutMs === 'number' && Number.isFinite(timeoutMs) && timeoutMs >= 0
    ? Math.min(MAX_TIMEOUT_MS, timeoutMs)
    : DEFAULT_SHUTDOWN_TIMEOUT_MS;
}

function waitForChildExit(child: ChildProcess, timeoutMs: number): Promise<boolean> {
  if (!isChildAlive(child)) {
    return Promise.resolve(true);
  }
  const safeTimeoutMs = normalizeShutdownTimeoutMs(timeoutMs);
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
    }, safeTimeoutMs);
    timer.unref();
    child.once('exit', onDone);
    child.once('close', onDone);
  });
}

function runForceTaskkill(pid: number, timeoutMs: number): Promise<boolean> {
  return new Promise<boolean>((resolveKill) => {
    let settled = false;
    let killer: ChildProcess;
    try {
      killer = spawn('taskkill', ['/T', '/F', '/PID', String(pid)], {
        stdio: 'ignore',
        windowsHide: true,
      });
    } catch (err) {
      reportKillError('server: start taskkill', err);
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
      } catch (err) {
        reportKillError('server: stop taskkill', err);
      }
      finish(false);
    }, Math.max(200, normalizeShutdownTimeoutMs(timeoutMs)));
    timer.unref();

    killer.once('error', (err) => {
      reportKillError('server: run taskkill', err);
      finish(false);
    });
    killer.once('exit', (code) => finish(code === 0));
  });
}

function terminateProcessTreeSync(child: ChildProcess | null): void {
  if (child === null || !isChildAlive(child)) {
    return;
  }
  const pid = child.pid;
  if (pid !== undefined && pid > 0) {
    if (process.platform === 'win32') {
      try {
        const result = spawnSync('taskkill', ['/T', '/F', '/PID', String(pid)], {
          stdio: 'ignore',
          windowsHide: true,
          timeout: 2_000,
        });
        if (result.error) reportKillError('server: terminate child tree', result.error);
      } catch (err) {
        reportKillError('server: terminate child tree', err);
      }
      try {
        if (isChildAlive(child)) {
          child.kill('SIGKILL');
        }
      } catch (err) {
        reportKillError('server: kill child', err);
      }
      return;
    }

    try {
      process.kill(-pid, 'SIGKILL');
      return;
    } catch (err) {
      reportKillError('server: kill process group', err);
    }
  }

  try {
    child.kill('SIGKILL');
  } catch (err) {
    reportKillError('server: kill child', err);
  }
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
    } catch (err) {
      reportKillError('server: stop child', err);
    }
    return;
  }

  if (process.platform === 'win32') {
    await runForceTaskkill(pid, shutdownTimeoutMs);
    if (await waitForChildExit(child, shutdownTimeoutMs)) {
      return;
    }
    try {
      child.kill('SIGKILL');
    } catch (err) {
      reportKillError('server: force stop child', err);
    }
    await waitForChildExit(child, 500);
    return;
  }

  // POSIX: signal the detached process group (-pid), falling back to child.kill.
  try {
    process.kill(-pid, 'SIGTERM');
  } catch (err) {
    reportKillError('server: terminate process group', err);
    try {
      child.kill('SIGTERM');
    } catch (err) {
      reportKillError('server: terminate child', err);
    }
  }

  if (await waitForChildExit(child, shutdownTimeoutMs)) {
    return;
  }

  try {
    process.kill(-pid, 'SIGKILL');
  } catch (err) {
    reportKillError('server: kill process group', err);
    try {
      child.kill('SIGKILL');
    } catch (err) {
      reportKillError('server: kill child', err);
    }
  }
  await waitForChildExit(child, 500);
}

async function waitForPidExit(pid: number, timeoutMs: number): Promise<boolean> {
  const safeTimeoutMs = normalizeShutdownTimeoutMs(timeoutMs);
  const deadline = Date.now() + safeTimeoutMs;
  while (isPidAliveSync(pid)) {
    if (Date.now() >= deadline) {
      return !isPidAliveSync(pid);
    }
    await new Promise<void>((resolveDelay) => {
      setTimeout(resolveDelay, 25);
    });
  }
  return true;
}

/**
 * Terminates an external process tree by PID (`taskkill /T /F /PID` on Windows,
 * process-group `SIGTERM` -> `SIGKILL` on POSIX).
 */
export async function terminatePidTree(
  pid: number,
  timeoutMs: number = DEFAULT_SHUTDOWN_TIMEOUT_MS,
): Promise<void> {
  if (!Number.isInteger(pid) || pid <= 0 || pid === process.pid || !isPidAliveSync(pid)) {
    return;
  }
  const safeTimeoutMs = normalizeShutdownTimeoutMs(timeoutMs);

  if (process.platform === 'win32') {
    await runForceTaskkill(pid, safeTimeoutMs);
    if (await waitForPidExit(pid, safeTimeoutMs)) {
      return;
    }
    try {
      process.kill(pid, 'SIGKILL');
    } catch (err) {
      reportKillError('server: force stop pid', err);
    }
    await waitForPidExit(pid, 500);
    return;
  }

  try {
    process.kill(-pid, 'SIGTERM');
  } catch (err) {
    reportKillError('server: terminate pid group', err);
    try {
      process.kill(pid, 'SIGTERM');
    } catch (err) {
      reportKillError('server: terminate pid', err);
    }
  }

  if (await waitForPidExit(pid, safeTimeoutMs)) {
    return;
  }

  try {
    process.kill(-pid, 'SIGKILL');
  } catch (err) {
    reportKillError('server: kill pid group', err);
    try {
      process.kill(pid, 'SIGKILL');
    } catch (err) {
      reportKillError('server: kill pid', err);
    }
  }
  await waitForPidExit(pid, 500);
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
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

function reportKillError(scope: string, err: unknown): void {
  if ((err as NodeJS.ErrnoException | null)?.code !== 'ESRCH') reportError(scope, err);
}

type AuthStatusFailure =
  | { kind: 'permanent'; detail: string }
  | { kind: 'transient'; detail: string }
  | { kind: 'bare_no_auth'; detail: string };

function isTerminalAuthMessage(fullMessage: string): boolean {
  if (HARD_TERMINAL_AUTH_MESSAGE_RE.test(fullMessage)) {
    return true;
  }
  if (TRANSIENT_AUTH_TRANSPORT_RE.test(fullMessage)) {
    return false;
  }
  return SOFT_TERMINAL_AUTH_MESSAGE_RE.test(fullMessage);
}

function extractRedactedRecordDetail(
  record: Record<string, unknown>,
  secretsToRedact: readonly string[],
): string {
  const msg =
    typeof record['message'] === 'string' && record['message'].trim().length > 0
      ? redactSecrets(record['message'], secretsToRedact).trim()
      : '';
  const reason =
    typeof record['reason'] === 'string' && record['reason'].trim().length > 0
      ? redactSecrets(record['reason'], secretsToRedact).trim()
      : '';
  if (msg.length > 0 && reason.length > 0 && msg !== reason) {
    return `${msg} (${reason})`;
  }
  return msg || reason;
}

function classifyAuthStatusFailure(
  authResult: GetAuthStatusResponse['authResult'],
  secretsToRedact: readonly string[],
): AuthStatusFailure {
  const fullUiMessage =
    typeof authResult?.uiMessage === 'string'
      ? redactSecrets(authResult.uiMessage.trim(), secretsToRedact)
      : '';

  for (const key of PERMANENT_AUTH_ONEOF_KEYS) {
    const record = authResult?.[key];
    if (isPlainRecord(record)) {
      const fullDetail = fullUiMessage || extractRedactedRecordDetail(record, secretsToRedact);
      const detail = fullDetail.slice(0, MAX_PROBE_DETAIL_CHARS);
      return {
        kind: 'permanent',
        detail:
          detail.length > 0
            ? `Language server does not have valid authentication (GetAuthStatus ${key}: ${detail})`
            : `Language server does not have valid authentication (GetAuthStatus ${key})`,
      };
    }
  }

  const generalErrorRecord = isPlainRecord(authResult?.generalError)
    ? authResult.generalError
    : undefined;
  const hasGeneralError = generalErrorRecord !== undefined;
  const generalErrorDetail = hasGeneralError
    ? extractRedactedRecordDetail(generalErrorRecord, secretsToRedact)
    : '';
  const combinedDetail = [fullUiMessage, generalErrorDetail]
    .filter((part) => part.length > 0)
    .join(' | ');

  if (combinedDetail.length > 0 && isTerminalAuthMessage(combinedDetail)) {
    const rawDetail =
      fullUiMessage.length > 0 &&
      generalErrorDetail.length > 0 &&
      fullUiMessage !== generalErrorDetail
        ? `${fullUiMessage} (${generalErrorDetail})`
        : fullUiMessage || generalErrorDetail;
    return {
      kind: 'permanent',
      detail: `Language server does not have valid authentication (GetAuthStatus: ${rawDetail.slice(0, MAX_PROBE_DETAIL_CHARS)})`,
    };
  }

  if (hasGeneralError || fullUiMessage.length > 0) {
    const rawDetail =
      fullUiMessage.length > 0 &&
      generalErrorDetail.length > 0 &&
      fullUiMessage !== generalErrorDetail
        ? `${fullUiMessage} (${generalErrorDetail})`
        : fullUiMessage || generalErrorDetail;
    return {
      kind: 'transient',
      detail:
        rawDetail.length > 0
          ? `GetAuthStatus transient failure: ${rawDetail.slice(0, MAX_PROBE_DETAIL_CHARS)}`
          : 'GetAuthStatus returned generalError',
    };
  }

  return {
    kind: 'bare_no_auth',
    detail: 'Language server does not have valid authentication (GetAuthStatus hasValidAuth !== true)',
  };
}

async function launchSingleAttempt(params: {
  commandPath: string;
  binDir: string;
  modsDir: string;
  logStartOffset: number;
  port: number;
  csrfToken: string;
  mcpToken: string;
  geminiDir: string;
  configDir: string;
  config: LgsvrConfig;
  childEnv: NodeJS.ProcessEnv;
  spawnFn: typeof spawn;
  onChildSpawned: (child: ChildProcess | null) => void;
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
    geminiDir,
    configDir,
    config,
    childEnv,
    spawnFn,
    onChildSpawned,
    pollIntervalMs,
    shutdownTimeoutMs,
    signal,
  } = params;

  const args = buildLanguageServerArgs({
    port,
    csrfToken,
    geminiDir,
    configDir,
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

  onChildSpawned(child);

  // A Go fatal line can precede a stack dump much larger than the diagnostic budget.
  let fatal = '';
  let lastError = '';
  let lastProbe = '';
  let lastLine = '';
  function captureLine(line: string): void {
    if (!line || line === 'ERROR: logging before google.Init:') return;
    lastLine = redactSecrets(line, secretsToRedact).slice(0, 1024);
    if (/\bF\d{4} |\bfatal(?: error)?:|Language server failed/i.test(line)) fatal = lastLine;
    else if (/\bE\d{4} |\berror:|failed/i.test(line)) lastError = lastLine;
  }
  function captureStream() {
    let pending = '';
    let oversized = false;
    const onData = (chunk: Buffer | string): void => {
      const lines = chunk.toString().split('\n');
      for (const [index, part] of lines.entries()) {
        if (pending.length + part.length > MAX_DIAGNOSTIC_BYTES) oversized = true;
        if (!oversized) pending += part;
        if (index < lines.length - 1) {
          if (!oversized) captureLine(pending.trim());
          pending = '';
          oversized = false;
        }
      }
    };
    const flush = (): void => {
      if (!oversized) captureLine(pending.trim());
    };
    return { onData, flush };
  }
  const stdout = captureStream();
  const stderr = captureStream();
  const diagnostic = (): string => {
    stdout.flush();
    stderr.flush();
    return fatal || lastError || lastLine;
  };
  child.stdout?.on('data', stdout.onData);
  child.stderr?.on('data', stderr.onData);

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
    probeAbort.abort(new EarlyChildExitError(code, sig, diagnostic()));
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
        diagnostic(),
      );
    }
  };

  try {
    const client = new ConnectClient({
      baseUrl,
      csrfToken,
      unaryTimeoutMs: Math.min(DEFAULT_PROBE_TIMEOUT_MS, config.startupTimeoutMs),
      maxFrameBytes: config.maxFrameBytes,
    });

    const deadline = Date.now() + config.startupTimeoutMs;
    let consecutiveBareUnauth = 0;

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
            [`Language server failed to become ready within ${config.startupTimeoutMs}ms`, lastProbe, diagnostic()]
              .filter(Boolean).join('; '),
            secretsToRedact,
          ),
          { retryable: true },
        );
      }

      try {
        const authRes = await client.getAuthStatus(
          {},
          {
            timeoutMs: Math.min(DEFAULT_PROBE_TIMEOUT_MS, Math.max(100, remainingMs)),
            signal: probeAbort.signal,
          },
        );
        if (authRes.authResult?.hasValidAuth === true) {
          break;
        }
        const failure = classifyAuthStatusFailure(authRes.authResult, secretsToRedact);
        if (failure.kind === 'permanent') {
          throw new LgsvrError('unauthenticated', failure.detail, { retryable: false });
        }
        if (failure.kind === 'bare_no_auth') {
          consecutiveBareUnauth += 1;
          if (consecutiveBareUnauth >= BARE_UNAUTH_CONFIRM_PROBES) {
            throw new LgsvrError('unauthenticated', failure.detail, { retryable: false });
          }
        } else {
          consecutiveBareUnauth = 0;
        }
        lastProbe = failure.detail;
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
        consecutiveBareUnauth = 0;
        lastProbe = redactSecrets(err instanceof Error ? err.message : String(err), secretsToRedact).slice(
          0,
          MAX_PROBE_DETAIL_CHARS,
        );
      }

      const sleepMs = Math.min(pollIntervalMs, Math.max(0, deadline - Date.now()));
      if (sleepMs > 0) {
        await sleepInterruptible(sleepMs, probeAbort.signal);
      }
    }

    const childPid = child.pid;
    if (childPid === undefined || childPid <= 0) {
      throw new LgsvrError(
        'doorstop_misconfigured',
        'Unable to verify doorstop.log: child process PID is unavailable',
      );
    }

    // Fail-closed post-launch doorstop attachment verification across all 22 mods (Spec §3.2, §3.3).
    assertDoorstopLogApplied(modsDir, childPid, logStartOffset);

    // Guard against the child crashing immediately after returning GetAuthStatus 200.
    throwIfChildExited();

    // Startup succeeded: detach startup-only listeners and keep draining stdio safely.
    cleanupStartupListeners();
    child.stdout?.off('data', stdout.onData);
    child.stderr?.off('data', stderr.onData);
    child.stdout?.resume();
    child.stderr?.resume();

    return { child, baseUrl };
  } catch (err) {
    cleanupStartupListeners();
    await terminateProcessTree(child, shutdownTimeoutMs);
    onChildSpawned(null);
    throw err;
  }
}

/**
 * Starts an isolated `language_server.exe` process with fail-closed 22-mod doorstop
 * verification, private per-spawn `--config_dir` (`mcp_config.json`, `config.json`), `<isolatedHome>/owner.lock`
 * single-home locking (reclaiming dead PIDs and failing closed on live contention),
 * up to 4 launch attempts (`1 + 3` retries), `GetAuthStatus` readiness polling, post-launch
 * `doorstop.log` verification, and a synchronous `process.once('exit')` cleanup safety net.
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
  const hasCustomEnv = options.env !== undefined;
  const baseEnv = options.env ?? process.env;
  const spawnFn = options.spawnImpl ?? spawn;
  const allocatePort = options.allocatePortImpl ?? allocateEphemeralPort;
  const pollIntervalMs = options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
  const shutdownTimeoutMs = normalizeShutdownTimeoutMs(
    options.shutdownTimeoutMs ?? DEFAULT_SHUTDOWN_TIMEOUT_MS,
  );
  const maxAttempts = Math.max(1, options.maxAttempts ?? DEFAULT_MAX_LAUNCH_ATTEMPTS);

  // 1. Fail-closed Doorstop preflight (no bypass path).
  const initialPreflight = assertDoorstopReady(config, baseEnv);

  // 2. Acquire durable `<isolatedHome>/owner.lock` (or ephemeral fallback) + private `--config_dir`.
  const isolation = prepareSpawnIsolation({
    config,
    baseEnv,
    hasCustomEnv,
    mcpUrl: options.mcpUrl,
    mcpToken: options.mcpToken,
  });

  let activeChild: ChildProcess | null = null;
  let cleanedUp = false;
  let exitHookAttached = false;

  const runIdempotentCleanupSync = (): void => {
    if (cleanedUp) {
      return;
    }
    cleanedUp = true;
    cleanupSpawnIsolationSync(isolation);
  };

  const detachProcessExitHook = (): void => {
    if (!exitHookAttached) {
      return;
    }
    exitHookAttached = false;
    process.off('exit', onProcessExit);
  };

  const onProcessExit = (): void => {
    detachProcessExitHook();
    terminateProcessTreeSync(activeChild);
    activeChild = null;
    runIdempotentCleanupSync();
  };

  process.once('exit', onProcessExit);
  exitHookAttached = true;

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
          geminiDir: isolation.geminiDir,
          configDir: isolation.perSpawnConfigDir,
          config,
          childEnv,
          spawnFn,
          onChildSpawned: (spawned) => {
            activeChild = spawned;
          },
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
    activeChild = null;
    detachProcessExitHook();
    runIdempotentCleanupSync();
    throw err;
  }

  const { child, baseUrl, csrfToken } = launched;
  activeChild = child;

  const exitListeners = new Set<ServerExitCallback>();
  let disposing = false;
  let disposePromise: Promise<void> | undefined;
  let unexpectedExit: { code: number | null; signal: NodeJS.Signals | null } | undefined;

  const handleUnexpectedExit = (code: number | null, sig: NodeJS.Signals | null): void => {
    if (disposing || unexpectedExit !== undefined) {
      return;
    }
    unexpectedExit = { code, signal: sig };
    activeChild = null;
    detachProcessExitHook();

    try {
      for (const listener of [...exitListeners]) {
        try {
          listener(code, sig);
        } catch (err) {
          reportError('server: notify exit listener', err);
        }
      }
    } finally {
      runIdempotentCleanupSync();
    }
  };

  child.once('exit', handleUnexpectedExit);
  if (!isChildAlive(child)) {
    handleUnexpectedExit(child.exitCode, child.signalCode);
  }
  // Prevent unhandled 'error' event on child after startup.
  child.on('error', (err) => {
    reportError('server: child process', err);
  });

  return {
    baseUrl,
    csrfToken,
    persistentHomeDir: isolation.persistentHomeDir,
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
            } catch (err) {
              reportError('server: notify late exit listener', err);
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
          activeChild = null;
          detachProcessExitHook();
          runIdempotentCleanupSync();
        }
      })();
      return disposePromise;
    },
  };
}
