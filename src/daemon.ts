/// <reference types="node" />

/**
 * L3.5 Toolset-Sharded Shared Runtime Daemon & Client (Spec §3.4, §3.6).
 *
 * Strictly L3.5: depends only on L0 (`./types.ts`), L1 (`./doorstop.ts`),
 * L2 (`./server-process.ts`, `./catalog.ts`), L3 (`./runtime.ts`), and Node built-ins.
 * Zero Pi AI/agent package imports.
 */

import { spawn } from 'node:child_process';
import { createHash, randomBytes, randomUUID, timingSafeEqual } from 'node:crypto';
import {
  chmodSync,
  closeSync,
  lstatSync,
  mkdirSync,
  openSync,
  readdirSync,
  readFileSync,
  renameSync,
  rmSync,
  statSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs';
import * as http from 'node:http';
import { dirname, join, relative, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { findCatalogModel, formatQuotaStatusPill } from './catalog.ts';
import { resolveLanguageServerCommand } from './doorstop.ts';
import { computeToolsDigest, LgsvrRuntime, readPersistedModelCatalogFile } from './runtime.ts';
import {
  acquireExclusiveLockFile,
  assertSafePathNoSymlinks,
  isPidAliveSync,
  releaseOwnedLockSync,
  resolveCandidateIsolatedHome,
  terminatePidTree,
} from './server-process.ts';
import {
  getEnvCaseInsensitive,
  isPlainRecord,
  LgsvrError,
  redactSecrets,
  reportError,
  resolveConfig,
} from './types.ts';
import type {
  CatalogModel,
  DaemonDiscoveryRecord,
  LgsvrConfig,
  LgsvrConfigInput,
  LgsvrErrorCode,
  PiToolDef,
  QuotaDisplayMode,
  QuotaStatusPill,
  RuntimeLike,
  RuntimeQuotaResult,
  RuntimeStatus,
  RuntimeTurnRequest,
  SerializedLgsvrError,
  TestHostOverrides,
  TurnEvent,
} from './types.ts';

const DEFAULT_PACKAGE_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const DAEMON_ENTRY_PATH = fileURLToPath(import.meta.url);
const DAEMON_CONFIG_ENV = 'PI_AGY_LGSVR_DAEMON_CONFIG';

export const EMPTY_TOOLSET_DIGEST = computeToolsDigest([]);
export const EMPTY_TOOLSET_KEY = EMPTY_TOOLSET_DIGEST.slice(0, 16);

const DEFAULT_IDLE_TIMEOUT_MS = 60_000;
const DEFAULT_DRAIN_GRACE_MS = 15_000;
const DEFAULT_CLIENT_DRAIN_WAIT_MS = 25_000;
const DEFAULT_MAX_TOOLSET_DIRS = 128;
const DEFAULT_TOOLSET_PRUNE_GRACE_MS = 60_000;
const DEFAULT_EPHEMERAL_LEASE_GRACE_MS = 5_000;
const DEFAULT_SSE_KEEPALIVE_MS = 15_000;
const DEFAULT_HEALTH_PROBE_TIMEOUT_MS = 1_500;
const DEFAULT_LOCK_WAIT_TIMEOUT_MS = 30_000;

const TURN_MAX_BODY_BYTES = 64 * 1024 * 1024; // 64 MiB
const CONTROL_MAX_BODY_BYTES = 1 * 1024 * 1024; // 1 MiB
const NTFS_MAX_RETRIES = 5;
const NTFS_RETRY_DELAY_MS = 15;
const WINDOWS_TRANSIENT_FS_CODES = new Set(['EPERM', 'EACCES', 'EBUSY']);
const SLEEP_SYNC_BUFFER = new Int32Array(new SharedArrayBuffer(4));
const DAEMON_DRAINING_HEADER = 'x-daemon-draining';
const DAEMON_DRAINING_MESSAGE = 'Daemon is draining';

const VALID_LGSVR_ERROR_CODES = new Set<string>([
  'unauthenticated',
  'invalid_argument',
  'failed_precondition',
  'resource_exhausted',
  'unavailable',
  'canceled',
  'internal',
  'doorstop_misconfigured',
  'protocol_error',
  'unknown',
]);

// ---------------------------------------------------------------------------
// NTFS-Safe Filesystem Helpers & Atomic `daemon.json`
// ---------------------------------------------------------------------------

function isWindowsTransientFsError(err: unknown): boolean {
  const code = (err as NodeJS.ErrnoException | undefined)?.code;
  return code !== undefined && WINDOWS_TRANSIENT_FS_CODES.has(code);
}

function sleepSyncMs(ms: number): void {
  if (ms > 0) {
    Atomics.wait(SLEEP_SYNC_BUFFER, 0, 0, ms);
  }
}

function sleepAsync(ms: number, signal?: AbortSignal): Promise<void> {
  if (ms <= 0 || signal?.aborted) {
    return Promise.resolve();
  }
  return new Promise<void>((resolveSleep) => {
    const onAbort = (): void => {
      clearTimeout(timer);
      resolveSleep();
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolveSleep();
    }, ms);
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

function readRegularFileWithRetrySync(filePath: string, label: string): string | undefined {
  for (let attempt = 1; attempt <= NTFS_MAX_RETRIES; attempt++) {
    assertSafePathNoSymlinks(filePath, label);
    const st = lstatSync(filePath, { throwIfNoEntry: false });
    if (st === undefined) {
      return undefined;
    }
    if (st.isSymbolicLink()) {
      throw new LgsvrError('failed_precondition', `Refusing symlink for ${label}: ${filePath}`, {
        retryable: false,
      });
    }
    if (!st.isFile()) {
      throw new LgsvrError('failed_precondition', `Expected regular file for ${label}: ${filePath}`, {
        retryable: false,
      });
    }
    try {
      return readFileSync(filePath, 'utf8');
    } catch (err) {
      const code = (err as NodeJS.ErrnoException | undefined)?.code;
      if (code === 'ENOENT') {
        return undefined;
      }
      if (isWindowsTransientFsError(err) && attempt < NTFS_MAX_RETRIES) {
        sleepSyncMs(NTFS_RETRY_DELAY_MS);
        continue;
      }
      throw err;
    }
  }
  return undefined;
}

function unlinkWithRetrySync(filePath: string, label: string): void {
  for (let attempt = 1; attempt <= NTFS_MAX_RETRIES; attempt++) {
    assertSafePathNoSymlinks(filePath, label);
    try {
      unlinkSync(filePath);
      return;
    } catch (err) {
      const code = (err as NodeJS.ErrnoException | undefined)?.code;
      if (code === 'ENOENT') {
        return;
      }
      if (isWindowsTransientFsError(err) && attempt < NTFS_MAX_RETRIES) {
        sleepSyncMs(NTFS_RETRY_DELAY_MS);
        continue;
      }
      throw err;
    }
  }
}

function parseDaemonDiscoveryRecord(raw: string): DaemonDiscoveryRecord | undefined {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw.replace(/^\uFEFF/, ''));
  } catch {
    return undefined;
  }
  if (!isPlainRecord(parsed) || parsed['version'] !== 1) {
    return undefined;
  }
  const pid = parsed['pid'];
  const port = parsed['port'];
  const token = parsed['token'];
  const buildHash = parsed['buildHash'];
  const commandPath = parsed['commandPath'];
  const toolsetKey = parsed['toolsetKey'];
  const toolsetDigest = parsed['toolsetDigest'];
  const startedAt = parsed['startedAt'];

  if (
    typeof pid !== 'number' ||
    !Number.isInteger(pid) ||
    pid <= 0 ||
    typeof port !== 'number' ||
    !Number.isInteger(port) ||
    port < 1 ||
    port > 65535 ||
    typeof token !== 'string' ||
    token.length === 0 ||
    typeof buildHash !== 'string' ||
    buildHash.length === 0 ||
    typeof commandPath !== 'string' ||
    commandPath.length === 0 ||
    typeof toolsetKey !== 'string' ||
    toolsetKey.length === 0 ||
    typeof toolsetDigest !== 'string' ||
    toolsetDigest.length === 0 ||
    typeof startedAt !== 'number' ||
    !Number.isFinite(startedAt)
  ) {
    return undefined;
  }

  return {
    version: 1,
    pid,
    port,
    token,
    buildHash,
    commandPath,
    toolsetKey,
    toolsetDigest,
    startedAt,
  };
}

export function readDaemonDiscoverySync(toolsetDir: string): DaemonDiscoveryRecord | undefined {
  const daemonPath = join(toolsetDir, 'daemon.json');
  const raw = readRegularFileWithRetrySync(daemonPath, 'daemon.json');
  if (raw === undefined) {
    return undefined;
  }
  return parseDaemonDiscoveryRecord(raw);
}

function writeDaemonDiscoveryAtomicSync(toolsetDir: string, record: DaemonDiscoveryRecord): void {
  assertSafePathNoSymlinks(toolsetDir, 'toolset directory');
  mkdirSync(toolsetDir, { recursive: true, mode: 0o700 });
  const daemonPath = join(toolsetDir, 'daemon.json');
  assertSafePathNoSymlinks(daemonPath, 'daemon.json');

  const tmpPath = join(
    toolsetDir,
    `daemon.json.${process.pid}.${randomBytes(4).toString('hex')}.tmp`,
  );
  assertSafePathNoSymlinks(tmpPath, 'daemon.json temp file');
  const payload = `${JSON.stringify(record, null, 2)}\n`;
  writeFileSync(tmpPath, payload, { flag: 'wx', encoding: 'utf8', mode: 0o600 });
  if (process.platform !== 'win32') {
    try {
      chmodSync(tmpPath, 0o600);
    } catch (err) {
      reportError('daemon: chmod daemon.json temp', err);
    }
  }

  let renamed = false;
  try {
    for (let attempt = 1; attempt <= NTFS_MAX_RETRIES; attempt++) {
      assertSafePathNoSymlinks(daemonPath, 'daemon.json');
      try {
        renameSync(tmpPath, daemonPath);
        renamed = true;
        break;
      } catch (err) {
        if (isWindowsTransientFsError(err) && attempt < NTFS_MAX_RETRIES) {
          sleepSyncMs(NTFS_RETRY_DELAY_MS);
          continue;
        }
        throw err;
      }
    }
    if (process.platform !== 'win32') {
      try {
        chmodSync(daemonPath, 0o600);
      } catch (err) {
        reportError('daemon: chmod daemon.json', err);
      }
    }
  } finally {
    if (!renamed) {
      try {
        unlinkWithRetrySync(tmpPath, 'daemon.json temp file');
      } catch {
        // Best-effort cleanup of temp file.
      }
    }
  }
}

function removeOwnedDaemonDiscoverySync(toolsetDir: string, expectedPid: number): void {
  try {
    const existing = readDaemonDiscoverySync(toolsetDir);
    if (existing !== undefined && existing.pid !== expectedPid) {
      return;
    }
    unlinkWithRetrySync(join(toolsetDir, 'daemon.json'), 'daemon.json');
  } catch (err) {
    reportError('daemon: remove daemon.json', err);
  }
}

function readLockPidSync(lockPath: string): number | undefined {
  try {
    const raw = readRegularFileWithRetrySync(lockPath, 'owner.lock');
    if (!raw || !raw.trim()) {
      return undefined;
    }
    const parsed: unknown = JSON.parse(raw);
    if (!isPlainRecord(parsed)) {
      return undefined;
    }
    const pid = parsed['pid'];
    return typeof pid === 'number' && Number.isInteger(pid) && pid > 0 ? pid : undefined;
  } catch {
    return undefined;
  }
}

// ---------------------------------------------------------------------------
// Inactive Toolset Directory LRU Pruning (Spec §3.4.A)
// ---------------------------------------------------------------------------

export function pruneInactiveToolsetDirs(
  rootHomeDir: string,
  currentToolsetKey: string,
  options?: { maxToolsetDirs?: number; graceMs?: number; now?: () => number },
): number {
  const maxDirs = Math.max(1, options?.maxToolsetDirs ?? DEFAULT_MAX_TOOLSET_DIRS);
  const graceMs = Math.max(0, options?.graceMs ?? DEFAULT_TOOLSET_PRUNE_GRACE_MS);
  const nowFn = options?.now ?? (() => Date.now());
  const toolsetsRoot = join(rootHomeDir, 'toolsets');

  try {
    assertSafePathNoSymlinks(toolsetsRoot, 'toolsets directory');
  } catch {
    return 0;
  }

  let entries;
  try {
    entries = readdirSync(toolsetsRoot, { withFileTypes: true });
  } catch {
    return 0;
  }

  interface Candidate {
    readonly key: string;
    readonly dirPath: string;
    readonly recency: number;
  }

  let totalDirs = 0;
  const candidates: Candidate[] = [];

  for (const entry of entries) {
    const dirPath = join(toolsetsRoot, entry.name);
    let dirStat;
    try {
      dirStat = lstatSync(dirPath, { throwIfNoEntry: false });
    } catch {
      continue;
    }
    if (dirStat === undefined || dirStat.isSymbolicLink() || !dirStat.isDirectory()) {
      continue;
    }
    totalDirs += 1;
    if (entry.name === currentToolsetKey) {
      continue;
    }

    let sessionsStat: ReturnType<typeof lstatSync> | undefined;
    let daemonStat: ReturnType<typeof lstatSync> | undefined;
    try {
      sessionsStat = lstatSync(join(dirPath, 'sessions.json'), { throwIfNoEntry: false });
    } catch {
      sessionsStat = undefined;
    }
    try {
      daemonStat = lstatSync(join(dirPath, 'daemon.json'), { throwIfNoEntry: false });
    } catch {
      daemonStat = undefined;
    }
    const recency = Math.max(
      dirStat.mtimeMs,
      sessionsStat && !sessionsStat.isSymbolicLink() ? sessionsStat.mtimeMs : 0,
      daemonStat && !daemonStat.isSymbolicLink() ? daemonStat.mtimeMs : 0,
    );
    candidates.push({ key: entry.name, dirPath, recency });
  }

  const toPrune = totalDirs - maxDirs;
  if (toPrune <= 0) {
    return 0;
  }

  candidates.sort((a, b) => a.recency - b.recency);

  let pruned = 0;
  const nowMs = nowFn();

  for (const candidate of candidates) {
    if (pruned >= toPrune) {
      break;
    }
    if (nowMs - candidate.recency < graceMs) {
      continue;
    }
    try {
      assertSafePathNoSymlinks(candidate.dirPath, 'candidate toolset directory');
    } catch {
      continue;
    }

    const lockPath = join(candidate.dirPath, 'daemon.lock');
    let locked = false;
    try {
      locked = acquireExclusiveLockFile(lockPath, process.pid, 'daemon.lock');
    } catch {
      continue;
    }
    if (!locked) {
      continue;
    }

    let removed = false;
    try {
      assertSafePathNoSymlinks(candidate.dirPath, 'candidate toolset directory');
      const daemonRec = readDaemonDiscoverySync(candidate.dirPath);
      if (daemonRec !== undefined && isPidAliveSync(daemonRec.pid)) {
        continue;
      }
      const ownerPid = readLockPidSync(join(candidate.dirPath, 'owner.lock'));
      if (ownerPid !== undefined && isPidAliveSync(ownerPid)) {
        continue;
      }
      rmSync(candidate.dirPath, { recursive: true, force: true });
      removed = true;
      pruned += 1;
    } catch {
      // Ignore transient errors on Windows/concurrent access.
    } finally {
      if (!removed) {
        releaseOwnedLockSync(lockPath, 'daemon.lock');
      }
    }
  }

  return pruned;
}

// ---------------------------------------------------------------------------
// Lazy Build Fingerprint (Spec §3.4.A)
// ---------------------------------------------------------------------------

function hashFileContentIfPresent(hash: ReturnType<typeof createHash>, root: string, filePath: string): void {
  const st = lstatSync(filePath, { throwIfNoEntry: false });
  if (st === undefined || st.isSymbolicLink() || !st.isFile()) {
    return;
  }
  const rel = relative(root, filePath).split('\\').join('/');
  hash.update(`file:${rel}\0`);
  hash.update(readFileSync(filePath, 'utf8'), 'utf8');
  hash.update('\0');
}

function hashFileStat(hash: ReturnType<typeof createHash>, label: string, filePath: string): void {
  const st = statSync(filePath, { throwIfNoEntry: false });
  if (st === undefined || !st.isFile()) {
    hash.update(`stat:${label}\0missing\0`);
    return;
  }
  hash.update(`stat:${label}\0${st.size}\0${st.mtimeMs}\0`);
}

/**
 * Computes a deterministic SHA-256 fingerprint over package sources, repo mods,
 * and deployed binary + sibling `dbghelp.dll` + deployed `lgsvr-mods/*.json` metadata.
 */
export function computeBuildHash(
  packageRoot: string = DEFAULT_PACKAGE_ROOT,
  commandPath?: string,
): string {
  const root = resolve(packageRoot);
  const hash = createHash('sha256');

  const sourceFiles: string[] = [];
  for (const fixed of ['package.json', 'index.ts']) {
    const full = join(root, fixed);
    if (lstatSync(full, { throwIfNoEntry: false })?.isFile()) {
      sourceFiles.push(full);
    }
  }

  const srcDir = join(root, 'src');
  try {
    for (const entry of readdirSync(srcDir)) {
      if (entry.endsWith('.ts')) {
        sourceFiles.push(join(srcDir, entry));
      }
    }
  } catch {
    // src directory absent in minimal test roots
  }

  const modsDir = join(root, 'lgsvr-mods');
  try {
    for (const entry of readdirSync(modsDir)) {
      if (entry.toLowerCase().endsWith('.json')) {
        sourceFiles.push(join(modsDir, entry));
      }
    }
  } catch {
    // lgsvr-mods absent in minimal test roots
  }

  sourceFiles.sort((a, b) => {
    const relA = relative(root, a).split('\\').join('/');
    const relB = relative(root, b).split('\\').join('/');
    return relA < relB ? -1 : relA > relB ? 1 : 0;
  });

  for (const filePath of sourceFiles) {
    hashFileContentIfPresent(hash, root, filePath);
  }

  if (commandPath !== undefined && commandPath.trim().length > 0) {
    const resolvedCmd = resolve(commandPath);
    hashFileStat(hash, 'command', resolvedCmd);
    const binDir = dirname(resolvedCmd);
    hashFileStat(hash, 'dbghelp', join(binDir, 'dbghelp.dll'));

    const deployedModsDir = join(binDir, 'lgsvr-mods');
    try {
      const deployedJson = readdirSync(deployedModsDir)
        .filter((f) => f.toLowerCase().endsWith('.json'))
        .sort();
      for (const name of deployedJson) {
        hashFileStat(hash, `deployed-mod:${name}`, join(deployedModsDir, name));
      }
    } catch {
      hash.update('stat:deployed-mods\0missing\0');
    }
  }

  return hash.digest('hex');
}

// ---------------------------------------------------------------------------
// Error Serialization & Trust-Boundary Validation
// ---------------------------------------------------------------------------

export function serializeLgsvrError(err: unknown): SerializedLgsvrError {
  if (err instanceof LgsvrError) {
    return {
      code: err.code,
      message: redactSecrets(err.message),
      ...(err.httpStatus !== undefined ? { httpStatus: err.httpStatus } : {}),
      retryable: err.retryable,
    };
  }
  const message = err instanceof Error ? err.message : String(err);
  return {
    code: 'internal',
    message: redactSecrets(message),
    retryable: false,
  };
}

export function deserializeLgsvrError(raw: unknown, fallbackHttpStatus?: number): LgsvrError {
  if (!isPlainRecord(raw)) {
    return new LgsvrError('internal', 'Malformed error payload from daemon', {
      ...(fallbackHttpStatus !== undefined ? { httpStatus: fallbackHttpStatus } : {}),
      retryable: false,
    });
  }
  const rawCode = raw['code'];
  const code: LgsvrErrorCode =
    typeof rawCode === 'string' && VALID_LGSVR_ERROR_CODES.has(rawCode)
      ? (rawCode as LgsvrErrorCode)
      : 'internal';
  const message =
    typeof raw['message'] === 'string' && raw['message'].length > 0
      ? raw['message']
      : `Daemon error (${code})`;
  const rawHttpStatus = raw['httpStatus'];
  const httpStatus =
    typeof rawHttpStatus === 'number' && Number.isInteger(rawHttpStatus)
      ? rawHttpStatus
      : fallbackHttpStatus;
  const retryable = typeof raw['retryable'] === 'boolean' ? raw['retryable'] : undefined;
  return new LgsvrError(code, message, {
    ...(httpStatus !== undefined ? { httpStatus } : {}),
    ...(retryable !== undefined ? { retryable } : {}),
  });
}

function httpStatusForError(err: SerializedLgsvrError): number {
  if (err.httpStatus !== undefined && err.httpStatus >= 400 && err.httpStatus <= 599) {
    return err.httpStatus;
  }
  switch (err.code) {
    case 'invalid_argument':
      return 400;
    case 'unauthenticated':
      return 401;
    case 'failed_precondition':
      return 409;
    case 'resource_exhausted':
      return 429;
    case 'unavailable':
      return 503;
    case 'canceled':
      return 499;
    default:
      return 500;
  }
}

function isValidToolsArray(value: unknown): value is PiToolDef[] {
  if (!Array.isArray(value)) {
    return false;
  }
  for (const item of value) {
    if (!isPlainRecord(item)) {
      return false;
    }
    if (typeof item['name'] !== 'string' || item['name'].trim().length === 0) {
      return false;
    }
    if (item['description'] !== undefined && typeof item['description'] !== 'string') {
      return false;
    }
    if (!isPlainRecord(item['inputSchema'])) {
      return false;
    }
  }
  return true;
}

function isValidTurnRequest(value: unknown): value is Omit<RuntimeTurnRequest, 'signal'> {
  if (!isPlainRecord(value)) {
    return false;
  }
  if (typeof value['ephemeral'] !== 'boolean') {
    return false;
  }
  if (value['sessionId'] !== undefined && typeof value['sessionId'] !== 'string') {
    return false;
  }
  if (typeof value['modelId'] !== 'string' || value['modelId'].trim().length === 0) {
    return false;
  }
  if (value['reasoningEffort'] !== undefined && typeof value['reasoningEffort'] !== 'string') {
    return false;
  }
  if (typeof value['systemPrompt'] !== 'string') {
    return false;
  }
  if (!isValidToolsArray(value['tools'])) {
    return false;
  }
  if (!Array.isArray(value['messages'])) {
    return false;
  }
  return true;
}

function verifyBearerToken(authHeader: string | undefined, expectedTokenBuf: Buffer): boolean {
  if (typeof authHeader !== 'string') {
    return false;
  }
  const match = /^Bearer\s+(\S+)$/i.exec(authHeader.trim());
  if (!match?.[1]) {
    return false;
  }
  const actualBuf = Buffer.from(match[1], 'utf8');
  if (actualBuf.byteLength !== expectedTokenBuf.byteLength) {
    return false;
  }
  return timingSafeEqual(actualBuf, expectedTokenBuf);
}

class BodyTooLargeError extends Error {
  constructor(limitBytes: number) {
    super(`Request body exceeded ${limitBytes} bytes`);
    this.name = 'BodyTooLargeError';
  }
}

function readRequestBody(req: http.IncomingMessage, maxBytes: number): Promise<string> {
  return new Promise<string>((resolveBody, rejectBody) => {
    const chunks: Buffer[] = [];
    let totalBytes = 0;
    let settled = false;

    const finish = (err?: unknown, body?: string): void => {
      if (settled) {
        return;
      }
      settled = true;
      if (err !== undefined) {
        rejectBody(err);
      } else {
        resolveBody(body ?? '');
      }
    };

    req.on('data', (chunk: Buffer | string) => {
      if (settled) {
        return;
      }
      const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk, 'utf8');
      totalBytes += buf.byteLength;
      if (totalBytes > maxBytes) {
        req.pause();
        finish(new BodyTooLargeError(maxBytes));
        return;
      }
      chunks.push(buf);
    });

    req.on('end', () => {
      finish(undefined, Buffer.concat(chunks).toString('utf8'));
    });

    req.on('error', (err) => {
      finish(err);
    });
  });
}

function sendJson(
  res: http.ServerResponse,
  statusCode: number,
  payload: unknown,
  extraHeaders?: Record<string, string>,
): void {
  if (res.writableEnded || res.destroyed) {
    return;
  }
  const body = JSON.stringify(payload);
  res.writeHead(statusCode, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': String(Buffer.byteLength(body, 'utf8')),
    ...extraHeaders,
  });
  res.end(body);
}

function sendErrorJson(
  res: http.ServerResponse,
  err: unknown,
  explicitStatus?: number,
  extraHeaders?: Record<string, string>,
): void {
  const serialized = serializeLgsvrError(err);
  const status = explicitStatus ?? httpStatusForError(serialized);
  sendJson(res, status, { error: serialized }, extraHeaders);
}

function sendDrainingJson(res: http.ServerResponse): void {
  sendErrorJson(
    res,
    new LgsvrError('unavailable', DAEMON_DRAINING_MESSAGE, {
      httpStatus: 503,
      retryable: true,
    }),
    503,
    { [DAEMON_DRAINING_HEADER]: '1' },
  );
}

function bindDisconnectAbort(
  req: http.IncomingMessage,
  res: http.ServerResponse,
  ac: AbortController,
): () => void {
  if (res.destroyed || res.closed || req.aborted) {
    ac.abort(new Error('Client disconnected'));
    return () => {};
  }
  const onResClose = (): void => {
    if (!res.writableEnded) {
      ac.abort(new Error('Client response closed before completion'));
    }
  };
  const onReqAborted = (): void => {
    ac.abort(new Error('Client request aborted'));
  };
  res.on('close', onResClose);
  req.on('aborted', onReqAborted);
  return () => {
    res.off('close', onResClose);
    req.off('aborted', onReqAborted);
  };
}

// ---------------------------------------------------------------------------
// Daemon HTTP Server (Spec §3.4.B & §3.4.C)
// ---------------------------------------------------------------------------

export interface StartDaemonServerOptions {
  config?: LgsvrConfigInput;
  rootHomeDir: string;
  toolsetKey: string;
  toolsetDigest: string;
  buildHash?: string;
  commandPath?: string;
  packageRoot?: string;
  idleTimeoutMs?: number;
  drainGraceMs?: number;
  maxToolsetDirs?: number;
  pruneGraceMs?: number;
  keepaliveMs?: number;
  attachSignalHandlers?: boolean;
  onExit?: () => void;
  /** @internal Offline test-only host override forwarded to `LgsvrRuntime`. */
  testHost?: TestHostOverrides;
}

export interface DaemonServerHandle {
  readonly port: number;
  readonly token: string;
  readonly pid: number;
  readonly toolsetKey: string;
  readonly toolsetDigest: string;
  readonly toolsetDir: string;
  readonly buildHash: string;
  readonly commandPath: string;
  readonly runtime: LgsvrRuntime;
  shutdown(): Promise<void>;
}

interface LeaseEntry {
  readonly clientId: string;
  readonly res: http.ServerResponse;
  readonly activeTurnControllers: Set<AbortController>;
  readonly ownedSessionIds: Set<string>;
  readonly keepaliveTimer: ReturnType<typeof setInterval>;
}

interface DaemonHealthResponse {
  ok: true;
  pid: number;
  buildHash: string;
  commandPath: string;
  toolsetKey: string;
  toolsetDigest: string;
  draining: boolean;
  status: RuntimeStatus;
  quotaDisplayMode: QuotaDisplayMode;
  models: CatalogModel[];
}

export async function startDaemonServer(
  options: StartDaemonServerOptions,
): Promise<DaemonServerHandle> {
  const rootHomeDir = resolve(options.rootHomeDir);
  const toolsetKey = options.toolsetKey;
  const toolsetDigest = options.toolsetDigest;
  const toolsetDir = join(rootHomeDir, 'toolsets', toolsetKey);
  const packageRoot = resolve(options.packageRoot ?? DEFAULT_PACKAGE_ROOT);
  const resolvedConfig = resolveConfig(options.config);
  const commandPath =
    options.commandPath ?? resolveLanguageServerCommand(resolvedConfig, process.env, packageRoot);
  const buildHash = options.buildHash ?? computeBuildHash(packageRoot, commandPath);
  const idleTimeoutMs = options.idleTimeoutMs ?? DEFAULT_IDLE_TIMEOUT_MS;
  const drainGraceMs = options.drainGraceMs ?? DEFAULT_DRAIN_GRACE_MS;
  const keepaliveMs = options.keepaliveMs ?? DEFAULT_SSE_KEEPALIVE_MS;

  assertSafePathNoSymlinks(toolsetDir, 'toolset directory');
  mkdirSync(toolsetDir, { recursive: true, mode: 0o700 });

  try {
    pruneInactiveToolsetDirs(rootHomeDir, toolsetKey, {
      ...(options.maxToolsetDirs !== undefined ? { maxToolsetDirs: options.maxToolsetDirs } : {}),
      ...(options.pruneGraceMs !== undefined ? { graceMs: options.pruneGraceMs } : {}),
    });
  } catch (err) {
    reportError('daemon: prune inactive toolset directories', err);
  }

  const token = randomBytes(32).toString('hex');
  const tokenBuf = Buffer.from(token, 'utf8');

  let port = 0;
  let draining = false;
  let finalizingShutdown = false;
  let shutdownPromise: Promise<void> | null = null;
  let idleTimer: ReturnType<typeof setTimeout> | null = null;

  const activeLeases = new Map<string, LeaseEntry>();
  const sessionOwnerLease = new Map<string, LeaseEntry>();
  const activeTurns = new Set<AbortController>();
  const drainWaiters = new Set<() => void>();

  const broadcastSse = (event: string, data: unknown): void => {
    const frame = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
    for (const lease of activeLeases.values()) {
      if (!lease.res.writableEnded && !lease.res.destroyed) {
        try {
          lease.res.write(frame);
        } catch {
          // Closed lease sockets are cleaned up by their close listener.
        }
      }
    }
  };

  const runtime = new LgsvrRuntime(
    { ...resolvedConfig, isolatedHome: toolsetDir },
    options.testHost,
    {
      sharedMetaDir: rootHomeDir,
      onRunningChanged: (running: boolean) => {
        broadcastSse('running', { running });
        if (running) {
          broadcastSse('quotaMode', { mode: runtime.getQuotaDisplayMode() });
        }
      },
    },
  );

  const unsubscribeModels = runtime.onModelsChanged((models) => {
    broadcastSse('models', { models });
  });

  const getStatusWithDaemon = (): RuntimeStatus => {
    const base = runtime.getStatus();
    return {
      ...base,
      daemon: {
        pid: process.pid,
        port,
        buildHash,
        leaseCount: activeLeases.size,
        toolsetKey,
      },
    };
  };

  const isQuiescent = (): boolean =>
    activeTurns.size === 0 && runtime.getStatus().parkedSessionCount === 0;

  const notifyDrainWaiters = (): void => {
    if (!isQuiescent()) {
      return;
    }
    for (const notify of drainWaiters) {
      notify();
    }
    drainWaiters.clear();
  };

  const cancelIdleTimer = (): void => {
    if (idleTimer !== null) {
      clearTimeout(idleTimer);
      idleTimer = null;
    }
  };

  const maybeArmIdleTimer = (): void => {
    if (draining || shutdownPromise !== null || idleTimeoutMs <= 0) {
      return;
    }
    if (activeLeases.size === 0 && isQuiescent()) {
      cancelIdleTimer();
      idleTimer = setTimeout(() => {
        idleTimer = null;
        if (!draining && activeLeases.size === 0 && isQuiescent()) {
          void beginDrainAndShutdown(0);
        }
      }, idleTimeoutMs);
      idleTimer.unref();
    }
  };

  const onSigInt = (): void => {
    void beginDrainAndShutdown(drainGraceMs);
  };
  const onSigTerm = (): void => {
    void beginDrainAndShutdown(drainGraceMs);
  };

  const server = http.createServer((req, res) => {
    void handleHttpRequest(req, res).catch((err) => {
      reportError('daemon: unhandled request error', err);
      if (!res.headersSent) {
        sendErrorJson(res, err);
      } else if (!res.writableEnded && !res.destroyed) {
        res.end();
      }
    });
  });

  server.requestTimeout = 0;
  server.headersTimeout = 0;

  const waitForDrainQuiescence = async (graceMs: number): Promise<void> => {
    if (isQuiescent() || graceMs <= 0) {
      return;
    }
    await new Promise<void>((resolveWait) => {
      let settled = false;
      const done = (): void => {
        if (settled) {
          return;
        }
        settled = true;
        clearTimeout(timer);
        clearInterval(poller);
        drainWaiters.delete(done);
        resolveWait();
      };
      const timer = setTimeout(done, graceMs);
      const poller = setInterval(() => {
        if (isQuiescent()) {
          done();
        }
      }, 50);
      drainWaiters.add(done);
      if (isQuiescent()) {
        done();
      }
    });
  };

  const beginDrainAndShutdown = (graceMs: number): Promise<void> => {
    if (shutdownPromise !== null) {
      return shutdownPromise;
    }
    draining = true;
    cancelIdleTimer();
    broadcastSse('draining', { draining: true });

    shutdownPromise = (async () => {
      try {
        await waitForDrainQuiescence(graceMs);
      } finally {
        unsubscribeModels();
        for (const lease of activeLeases.values()) {
          clearInterval(lease.keepaliveTimer);
        }
        finalizingShutdown = true;
        activeLeases.clear();
        try {
          await runtime.dispose();
        } catch (err) {
          reportError('daemon: runtime dispose', err);
        }
        removeOwnedDaemonDiscoverySync(toolsetDir, process.pid);
        if (options.attachSignalHandlers) {
          process.off('SIGINT', onSigInt);
          process.off('SIGTERM', onSigTerm);
        }
        server.closeAllConnections();
        await new Promise<void>((resolveClose) => {
          server.close(() => resolveClose());
        });
        options.onExit?.();
      }
    })();

    return shutdownPromise;
  };

  const readJsonBody = async (
    req: http.IncomingMessage,
    res: http.ServerResponse,
    maxBytes: number,
  ): Promise<{ ok: true; value: unknown } | { ok: false }> => {
    let raw: string;
    try {
      raw = await readRequestBody(req, maxBytes);
    } catch (err) {
      if (err instanceof BodyTooLargeError) {
        sendErrorJson(
          res,
          new LgsvrError('invalid_argument', err.message, { httpStatus: 413, retryable: false }),
          413,
        );
        return { ok: false };
      }
      sendErrorJson(res, err, 400);
      return { ok: false };
    }

    if (raw.trim().length === 0) {
      return { ok: true, value: {} };
    }
    try {
      return { ok: true, value: JSON.parse(raw) };
    } catch {
      sendErrorJson(
        res,
        new LgsvrError('invalid_argument', 'Invalid JSON request body', {
          httpStatus: 400,
          retryable: false,
        }),
        400,
      );
      return { ok: false };
    }
  };

  const handleHttpRequest = async (
    req: http.IncomingMessage,
    res: http.ServerResponse,
  ): Promise<void> => {
    if (!verifyBearerToken(req.headers.authorization, tokenBuf)) {
      sendErrorJson(
        res,
        new LgsvrError('unauthenticated', 'Missing or invalid daemon bearer token', {
          httpStatus: 401,
          retryable: false,
        }),
        401,
      );
      return;
    }

    const parsedUrl = new URL(req.url ?? '/', 'http://127.0.0.1');
    const pathname = parsedUrl.pathname;
    const method = (req.method ?? 'GET').toUpperCase();

    if (method === 'GET' && pathname === '/v1/health') {
      const payload: DaemonHealthResponse = {
        ok: true,
        pid: process.pid,
        buildHash,
        commandPath,
        toolsetKey,
        toolsetDigest,
        draining,
        status: getStatusWithDaemon(),
        quotaDisplayMode: runtime.getQuotaDisplayMode(),
        models: runtime.peekCachedModels(),
      };
      sendJson(res, 200, payload);
      return;
    }

    if (method === 'GET' && pathname === '/v1/lease') {
      if (draining) {
        sendDrainingJson(res);
        return;
      }
      const clientId = parsedUrl.searchParams.get('clientId')?.trim();
      if (!clientId) {
        sendErrorJson(
          res,
          new LgsvrError('invalid_argument', 'Missing clientId query parameter', {
            httpStatus: 400,
            retryable: false,
          }),
          400,
        );
        return;
      }

      const existing = activeLeases.get(clientId);
      if (existing !== undefined) {
        clearInterval(existing.keepaliveTimer);
        activeLeases.delete(clientId);
        if (!existing.res.writableEnded && !existing.res.destroyed) {
          existing.res.end();
        }
      }

      cancelIdleTimer();
      res.writeHead(200, {
        'Content-Type': 'text/event-stream; charset=utf-8',
        'Cache-Control': 'no-cache, no-transform',
        Connection: 'keep-alive',
      });
      res.flushHeaders();

      const keepaliveTimer = setInterval(() => {
        if (!res.writableEnded && !res.destroyed) {
          try {
            res.write(': keepalive\n\n');
          } catch {
            // Handled on close.
          }
        }
      }, keepaliveMs);
      keepaliveTimer.unref();

      const entry: LeaseEntry = {
        clientId,
        res,
        activeTurnControllers: new Set<AbortController>(),
        ownedSessionIds: new Set<string>(),
        keepaliveTimer,
      };
      activeLeases.set(clientId, entry);

      const snapshot = {
        status: getStatusWithDaemon(),
        models: runtime.peekCachedModels(),
        quotaDisplayMode: runtime.getQuotaDisplayMode(),
      };
      res.write(`event: snapshot\ndata: ${JSON.stringify(snapshot)}\n\n`);

      let cleaned = false;
      const cleanupLease = (): void => {
        if (cleaned) {
          return;
        }
        cleaned = true;
        clearInterval(entry.keepaliveTimer);
        if (activeLeases.get(clientId) === entry) {
          activeLeases.delete(clientId);
        }
        for (const ac of entry.activeTurnControllers) {
          ac.abort(new Error(`Client lease ${clientId} disconnected`));
        }
        entry.activeTurnControllers.clear();

        const ownedSids = [...entry.ownedSessionIds];
        entry.ownedSessionIds.clear();

        const sidsToTeardown: string[] = [];
        for (const sid of ownedSids) {
          if (sessionOwnerLease.get(sid) === entry) {
            sessionOwnerLease.delete(sid);
            sidsToTeardown.push(sid);
          }
        }

        void (async () => {
          for (const sid of sidsToTeardown) {
            try {
              await runtime.teardownSessionTurn(sid);
            } catch (err) {
              reportError('daemon: teardown parked session on lease close', err);
            }
          }
          notifyDrainWaiters();
          maybeArmIdleTimer();
        })();
      };

      res.once('close', cleanupLease);
      return;
    }

    if (method === 'POST' && pathname === '/v1/turn') {
      const parsed = await readJsonBody(req, res, TURN_MAX_BODY_BYTES);
      if (!parsed.ok) {
        return;
      }
      if (!isPlainRecord(parsed.value) || !isValidTurnRequest(parsed.value['request'])) {
        sendErrorJson(
          res,
          new LgsvrError('invalid_argument', 'Malformed turn request or tools definition', {
            httpStatus: 400,
            retryable: false,
          }),
          400,
        );
        return;
      }

      const preAborted = parsed.value['preAborted'] === true;

      if ((draining && !preAborted) || finalizingShutdown) {
        sendDrainingJson(res);
        return;
      }

      const clientId = parsed.value['clientId'];
      const lease = typeof clientId === 'string' ? activeLeases.get(clientId) : undefined;
      if (lease === undefined) {
        sendErrorJson(
          res,
          new LgsvrError('failed_precondition', 'Active /v1/lease is required before POST /v1/turn', {
            httpStatus: 409,
            retryable: false,
          }),
          409,
        );
        return;
      }

      const turnRequest = parsed.value['request'];
      const requestDigest = computeToolsDigest(turnRequest.tools);
      if (requestDigest !== toolsetDigest) {
        sendErrorJson(
          res,
          new LgsvrError(
            'failed_precondition',
            `Toolset digest mismatch: expected ${toolsetKey}, got ${requestDigest.slice(0, 16)}`,
            { httpStatus: 409, retryable: false },
          ),
          409,
        );
        return;
      }

      cancelIdleTimer();

      const ac = new AbortController();
      if (preAborted) {
        ac.abort(new Error('Turn pre-aborted by client'));
      }
      activeTurns.add(ac);
      lease.activeTurnControllers.add(ac);
      if (!turnRequest.ephemeral && typeof turnRequest.sessionId === 'string' && turnRequest.sessionId.length > 0) {
        const prevOwner = sessionOwnerLease.get(turnRequest.sessionId);
        if (prevOwner !== undefined && prevOwner !== lease) {
          prevOwner.ownedSessionIds.delete(turnRequest.sessionId);
        }
        sessionOwnerLease.set(turnRequest.sessionId, lease);
        lease.ownedSessionIds.add(turnRequest.sessionId);
      }

      const unbindAbort = bindDisconnectAbort(req, res, ac);

      res.writeHead(200, {
        'Content-Type': 'application/x-ndjson; charset=utf-8',
        'Cache-Control': 'no-cache, no-transform',
      });
      res.flushHeaders();

      try {
        for await (const event of runtime.runTurn({ ...turnRequest, signal: ac.signal })) {
          if (res.writableEnded || res.destroyed) {
            break;
          }
          if (event.type === 'error') {
            res.write(
              `${JSON.stringify({
                type: 'error',
                error: serializeLgsvrError(event.error),
                thrown: false,
              })}\n`,
            );
          } else {
            res.write(`${JSON.stringify(event)}\n`);
          }
        }
      } catch (err) {
        if (!res.writableEnded && !res.destroyed) {
          res.write(
            `${JSON.stringify({
              type: 'error',
              error: serializeLgsvrError(err),
              thrown: true,
            })}\n`,
          );
        }
      } finally {
        unbindAbort();
        activeTurns.delete(ac);
        lease.activeTurnControllers.delete(ac);
        if (!res.writableEnded && !res.destroyed) {
          res.end();
        }
        notifyDrainWaiters();
        maybeArmIdleTimer();
      }
      return;
    }

    if (method === 'POST' && pathname === '/v1/models') {
      const parsed = await readJsonBody(req, res, CONTROL_MAX_BODY_BYTES);
      if (!parsed.ok) {
        return;
      }
      if (draining) {
        sendDrainingJson(res);
        return;
      }
      if (!isPlainRecord(parsed.value)) {
        sendErrorJson(
          res,
          new LgsvrError('invalid_argument', 'Expected JSON object body', {
            httpStatus: 400,
            retryable: false,
          }),
          400,
        );
        return;
      }
      const force = parsed.value['force'] === true;
      const ac = new AbortController();
      const unbindAbort = bindDisconnectAbort(req, res, ac);
      try {
        const models = await runtime.listModels({ force, signal: ac.signal });
        sendJson(res, 200, {
          models,
          quotaDisplayMode: runtime.getQuotaDisplayMode(),
        });
      } catch (err) {
        sendErrorJson(res, err);
      } finally {
        unbindAbort();
      }
      return;
    }

    if (method === 'POST' && pathname === '/v1/quota') {
      const parsed = await readJsonBody(req, res, CONTROL_MAX_BODY_BYTES);
      if (!parsed.ok) {
        return;
      }
      if (draining) {
        sendDrainingJson(res);
        return;
      }
      if (!isPlainRecord(parsed.value)) {
        sendErrorJson(
          res,
          new LgsvrError('invalid_argument', 'Expected JSON object body', {
            httpStatus: 400,
            retryable: false,
          }),
          400,
        );
        return;
      }
      const force = parsed.value['force'] === true;
      const rawMode = parsed.value['mode'];
      let mode: QuotaDisplayMode | undefined;
      if (rawMode !== undefined) {
        if (rawMode !== 'remaining' && rawMode !== 'used') {
          sendErrorJson(
            res,
            new LgsvrError('invalid_argument', 'Invalid quota display mode', {
              httpStatus: 400,
              retryable: false,
            }),
            400,
          );
          return;
        }
        mode = rawMode;
      }
      const ac = new AbortController();
      const unbindAbort = bindDisconnectAbort(req, res, ac);
      try {
        const result = await runtime.getQuota({
          force,
          ...(mode !== undefined ? { mode } : {}),
          signal: ac.signal,
        });
        sendJson(res, 200, {
          ...result,
          mode: mode ?? runtime.getQuotaDisplayMode(),
        });
      } catch (err) {
        sendErrorJson(res, err);
      } finally {
        unbindAbort();
      }
      return;
    }

    if (method === 'POST' && pathname === '/v1/quota-mode') {
      const parsed = await readJsonBody(req, res, CONTROL_MAX_BODY_BYTES);
      if (!parsed.ok) {
        return;
      }
      const rawMode = isPlainRecord(parsed.value) ? parsed.value['mode'] : undefined;
      if (rawMode !== 'remaining' && rawMode !== 'used') {
        sendErrorJson(
          res,
          new LgsvrError('invalid_argument', 'mode must be "remaining" or "used"', {
            httpStatus: 400,
            retryable: false,
          }),
          400,
        );
        return;
      }
      runtime.setQuotaDisplayMode(rawMode);
      broadcastSse('quotaMode', { mode: rawMode });
      sendJson(res, 200, { mode: rawMode });
      return;
    }

    if (method === 'POST' && pathname === '/v1/session/teardown') {
      const parsed = await readJsonBody(req, res, CONTROL_MAX_BODY_BYTES);
      if (!parsed.ok) {
        return;
      }
      const sessionId = isPlainRecord(parsed.value) ? parsed.value['sessionId'] : undefined;
      if (typeof sessionId !== 'string' || sessionId.length === 0) {
        sendErrorJson(
          res,
          new LgsvrError('invalid_argument', 'sessionId must be a non-empty string', {
            httpStatus: 400,
            retryable: false,
          }),
          400,
        );
        return;
      }
      try {
        await runtime.teardownSessionTurn(sessionId);
        notifyDrainWaiters();
        maybeArmIdleTimer();
        sendJson(res, 200, { ok: true });
      } catch (err) {
        sendErrorJson(res, err);
      }
      return;
    }

    if (method === 'POST' && pathname === '/v1/session/reset') {
      const parsed = await readJsonBody(req, res, CONTROL_MAX_BODY_BYTES);
      if (!parsed.ok) {
        return;
      }
      const sessionId = isPlainRecord(parsed.value) ? parsed.value['sessionId'] : undefined;
      if (sessionId !== undefined && typeof sessionId !== 'string') {
        sendErrorJson(
          res,
          new LgsvrError('invalid_argument', 'sessionId must be a string when provided', {
            httpStatus: 400,
            retryable: false,
          }),
          400,
        );
        return;
      }
      try {
        await runtime.resetSession(sessionId);
        notifyDrainWaiters();
        maybeArmIdleTimer();
        sendJson(res, 200, { ok: true });
      } catch (err) {
        sendErrorJson(res, err);
      }
      return;
    }

    if (method === 'POST' && pathname === '/v1/drain-restart') {
      const parsed = await readJsonBody(req, res, CONTROL_MAX_BODY_BYTES);
      if (!parsed.ok) {
        return;
      }
      draining = true;
      cancelIdleTimer();
      broadcastSse('draining', { draining: true });
      sendJson(res, 200, { ok: true, draining: true });
      setImmediate(() => {
        void beginDrainAndShutdown(drainGraceMs);
      });
      return;
    }

    sendErrorJson(
      res,
      new LgsvrError('invalid_argument', `Unknown daemon endpoint: ${method} ${pathname}`, {
        httpStatus: 404,
        retryable: false,
      }),
      404,
    );
  };

  await new Promise<void>((resolveListen, rejectListen) => {
    server.once('error', rejectListen);
    server.listen(0, '127.0.0.1', () => {
      server.off('error', rejectListen);
      resolveListen();
    });
  });

  const addr = server.address();
  if (addr === null || typeof addr === 'string') {
    await beginDrainAndShutdown(0);
    throw new LgsvrError('internal', 'Failed to determine daemon loopback port');
  }
  port = addr.port;

  const discovery: DaemonDiscoveryRecord = {
    version: 1,
    pid: process.pid,
    port,
    token,
    buildHash,
    commandPath,
    toolsetKey,
    toolsetDigest,
    startedAt: Date.now(),
  };

  try {
    writeDaemonDiscoveryAtomicSync(toolsetDir, discovery);
  } catch (err) {
    await beginDrainAndShutdown(0);
    throw err;
  }

  if (options.attachSignalHandlers) {
    process.once('SIGINT', onSigInt);
    process.once('SIGTERM', onSigTerm);
  }

  maybeArmIdleTimer();

  return {
    port,
    token,
    pid: process.pid,
    toolsetKey,
    toolsetDigest,
    toolsetDir,
    buildHash,
    commandPath,
    runtime,
    shutdown: () => beginDrainAndShutdown(drainGraceMs),
  };
}

// ---------------------------------------------------------------------------
// Loopback HTTP Client Primitives (node:http, timeout: 0 for streams)
// ---------------------------------------------------------------------------

interface HttpJsonResponse<T> {
  statusCode: number;
  data: T;
}

class DaemonHttpStatusError extends Error {
  readonly statusCode: number;
  readonly lgsvrError: LgsvrError;
  readonly draining: boolean;

  constructor(statusCode: number, lgsvrError: LgsvrError, draining = false) {
    super(lgsvrError.message);
    this.name = 'DaemonHttpStatusError';
    this.statusCode = statusCode;
    this.lgsvrError = lgsvrError;
    this.draining = draining;
  }
}

function parseDaemonHttpStatusError(
  res: http.IncomingMessage,
  statusCode: number,
  parsed: unknown,
): DaemonHttpStatusError {
  const rawErr = isPlainRecord(parsed) ? parsed['error'] : undefined;
  const lgsvrErr = deserializeLgsvrError(rawErr, statusCode);
  const hdr = res.headers[DAEMON_DRAINING_HEADER];
  const hasHeader = Array.isArray(hdr) ? hdr.includes('1') : hdr === '1';
  const draining = hasHeader || lgsvrErr.message === DAEMON_DRAINING_MESSAGE;
  return new DaemonHttpStatusError(statusCode, lgsvrErr, draining);
}

class DaemonAttachUnavailableError extends Error {
  constructor(message = 'Daemon live attach unavailable') {
    super(message);
    this.name = 'DaemonAttachUnavailableError';
  }
}

class DaemonTransportResetError extends LgsvrError {
  constructor(message: string, cause?: unknown) {
    super('unavailable', message, {
      retryable: true,
      ...(cause !== undefined ? { cause } : {}),
    });
    this.name = 'DaemonTransportResetError';
  }
}

function isTransportResetErrno(err: unknown): boolean {
  const code = (err as NodeJS.ErrnoException | undefined)?.code;
  return (
    code === 'ECONNRESET' ||
    code === 'ECONNREFUSED' ||
    code === 'ECONNABORTED' ||
    code === 'EPIPE' ||
    code === 'UND_ERR_SOCKET'
  );
}

function wrapTransportResetError(err: unknown, prematureMessage: string): unknown {
  if (err instanceof LgsvrError || !isTransportResetErrno(err)) {
    return err;
  }
  const detail = err instanceof Error ? redactSecrets(err.message) : redactSecrets(String(err));
  return new DaemonTransportResetError(`${prematureMessage}: ${detail}`, err);
}

function isRetryableResetError(err: unknown): boolean {
  if (err instanceof DaemonTransportResetError) {
    return true;
  }
  if (err instanceof DaemonHttpStatusError) {
    return err.statusCode === 503 && err.draining;
  }
  if (err instanceof LgsvrError) {
    return false;
  }
  return isTransportResetErrno(err);
}

function readBufferedHttpJson(
  res: http.IncomingMessage,
  prematureMessage: string,
  onJson: (parsed: unknown) => void,
  onError: (err: unknown) => void,
): void {
  const chunks: Buffer[] = [];
  let settled = false;
  res.on('data', (chunk: Buffer | string) => {
    if (settled) {
      return;
    }
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk, 'utf8'));
  });
  res.on('end', () => {
    if (settled) {
      return;
    }
    settled = true;
    const text = Buffer.concat(chunks).toString('utf8');
    let parsed: unknown;
    try {
      parsed = text.length > 0 ? JSON.parse(text) : {};
    } catch {
      parsed = {};
    }
    onJson(parsed);
  });
  res.on('error', (err) => {
    if (settled) {
      return;
    }
    settled = true;
    onError(
      err instanceof LgsvrError
        ? err
        : new DaemonTransportResetError(
            `${prematureMessage}: ${redactSecrets(err.message)}`,
            err,
          ),
    );
  });
  res.on('close', () => {
    if (!settled && !res.complete) {
      settled = true;
      onError(new DaemonTransportResetError(prematureMessage));
    }
  });
}

function httpJsonRequest<T>(params: {
  port: number;
  token: string;
  method: 'GET' | 'POST';
  path: string;
  body?: unknown;
  timeoutMs: number;
  signal?: AbortSignal;
}): Promise<HttpJsonResponse<T>> {
  const { port, token, method, path, body, timeoutMs, signal } = params;
  const bodyBuf = body !== undefined ? Buffer.from(JSON.stringify(body), 'utf8') : undefined;

  return new Promise<HttpJsonResponse<T>>((resolveReq, rejectReq) => {
    if (signal?.aborted) {
      rejectReq(
        new LgsvrError('canceled', 'Request canceled', {
          retryable: false,
          cause: signal.reason,
        }),
      );
      return;
    }

    let settled = false;
    const finish = (err?: unknown, value?: HttpJsonResponse<T>): void => {
      if (settled) {
        return;
      }
      settled = true;
      signal?.removeEventListener('abort', onAbort);
      if (err !== undefined) {
        rejectReq(err);
      } else if (value !== undefined) {
        resolveReq(value);
      }
    };

    const headers: Record<string, string> = {
      Authorization: `Bearer ${token}`,
    };
    if (bodyBuf !== undefined) {
      headers['Content-Type'] = 'application/json; charset=utf-8';
      headers['Content-Length'] = String(bodyBuf.byteLength);
    }

    const req = http.request({
      hostname: '127.0.0.1',
      port,
      path,
      method,
      headers,
      timeout: timeoutMs,
      agent: false,
    });

    const onAbort = (): void => {
      finish(
        new LgsvrError('canceled', 'Request canceled', {
          retryable: false,
          cause: signal?.reason,
        }),
      );
      req.destroy();
    };
    signal?.addEventListener('abort', onAbort, { once: true });

    req.on('timeout', () => {
      const timeoutErr = new Error(`Daemon HTTP timeout after ${timeoutMs}ms`);
      finish(timeoutErr);
      req.destroy(timeoutErr);
    });

    req.on('error', (err) => {
      finish(wrapTransportResetError(err, 'Daemon HTTP connection reset'));
    });

    req.on('response', (res) => {
      const statusCode = res.statusCode ?? 0;
      readBufferedHttpJson(
        res,
        'Daemon HTTP response closed prematurely',
        (parsed) => {
          if (statusCode < 200 || statusCode >= 300) {
            finish(parseDaemonHttpStatusError(res, statusCode, parsed));
            return;
          }

          finish(undefined, { statusCode, data: parsed as T });
        },
        (err) => finish(err),
      );
    });

    if (bodyBuf !== undefined) {
      req.write(bodyBuf);
    }
    req.end();
  });
}

// ---------------------------------------------------------------------------
// DaemonRuntimeClient (Spec §3.4.C)
// ---------------------------------------------------------------------------

export interface SpawnedDaemonProcess {
  readonly pid: number | undefined;
}

export interface DaemonRuntimeClientOptions {
  packageRoot?: string;
  env?: NodeJS.ProcessEnv;
  buildHashOverride?: string;
  idleTimeoutMs?: number;
  drainGraceMs?: number;
  drainWaitMs?: number;
  ephemeralLeaseGraceMs?: number;
  maxToolsetDirs?: number;
  healthProbeTimeoutMs?: number;
  lockWaitTimeoutMs?: number;
  /** @internal Optional custom daemon spawner for fast offline tests without launching real `language_server.exe`. */
  spawnDaemonImpl?: (params: {
    config: LgsvrConfig;
    rootHomeDir: string;
    toolsetKey: string;
    toolsetDigest: string;
    toolsetDir: string;
    buildHash: string;
    commandPath: string;
    idleTimeoutMs: number;
    drainGraceMs: number;
    maxToolsetDirs: number;
  }) => Promise<SpawnedDaemonProcess> | SpawnedDaemonProcess;
}

interface DaemonConnection {
  readonly toolsetKey: string;
  readonly toolsetDigest: string;
  readonly pid: number;
  readonly port: number;
  readonly token: string;
  readonly buildHash: string;
  readonly commandPath: string;
  readonly clientId: string;
  leaseReq: http.ClientRequest | null;
  leaseRes: http.IncomingMessage | null;
  closed: boolean;
  draining: boolean;
  localActiveTurns: number;
  localActiveControls: number;
  idleReleaseTimer: ReturnType<typeof setTimeout> | null;
  lastStatus: RuntimeStatus;
  leaseCount: number;
  close(): void;
}

function defaultEmptyStatus(): RuntimeStatus {
  return {
    running: false,
    disposed: false,
    mcpUrl: null,
    serverBaseUrl: null,
    liveSessionCount: 0,
    parkedSessionCount: 0,
    activeTurnCount: 0,
    cachedModelCount: 0,
    sessions: [],
  };
}

export class DaemonRuntimeClient implements RuntimeLike {
  readonly #config: LgsvrConfig;
  readonly #packageRoot: string;
  readonly #env: NodeJS.ProcessEnv;
  readonly #hasCustomEnv: boolean;
  readonly #buildHashOverride: string | undefined;
  readonly #idleTimeoutMs: number;
  readonly #drainGraceMs: number;
  readonly #drainWaitMs: number;
  readonly #ephemeralLeaseGraceMs: number;
  readonly #maxToolsetDirs: number;
  readonly #healthProbeTimeoutMs: number;
  readonly #lockWaitTimeoutMs: number;
  readonly #spawnDaemonImpl: DaemonRuntimeClientOptions['spawnDaemonImpl'];

  #rootHomeDir: string | undefined;
  #commandPath: string | undefined;

  #disposed = false;
  readonly #disposeAbortController = new AbortController();
  readonly #connections = new Map<string, DaemonConnection>();
  readonly #openConnections = new Set<DaemonConnection>();
  readonly #connectPromises = new Map<
    string,
    { promise: Promise<DaemonConnection>; allowSpawn: boolean }
  >();
  readonly #sessionToolsetMap = new Map<string, { toolsetKey: string; seq: number }>();
  #sessionMapSeq = 0;
  #lastUsedToolsetKey: string | null = null;
  #localActiveTurnCount = 0;

  #models: CatalogModel[] | null = null;
  readonly #modelsChangedListeners = new Set<(models: readonly CatalogModel[]) => void>();
  #quotaDisplayMode: QuotaDisplayMode | null = null;
  #quotaDisplayModeDirty = false;
  #quotaDisplayModeSeq = 0;

  /**
   * Zero-I/O cold-start constructor (Spec §3.4.C): does not compute buildHash,
   * touch disk, or spawn any daemon until an operation requires it.
   */
  constructor(configInput?: LgsvrConfigInput, options?: DaemonRuntimeClientOptions) {
    this.#config = resolveConfig(configInput);
    this.#packageRoot = resolve(options?.packageRoot ?? DEFAULT_PACKAGE_ROOT);
    this.#hasCustomEnv = options?.env !== undefined;
    this.#env = options?.env ?? process.env;
    this.#buildHashOverride = options?.buildHashOverride;
    this.#idleTimeoutMs = options?.idleTimeoutMs ?? DEFAULT_IDLE_TIMEOUT_MS;
    this.#drainGraceMs = options?.drainGraceMs ?? DEFAULT_DRAIN_GRACE_MS;
    this.#drainWaitMs = options?.drainWaitMs ?? DEFAULT_CLIENT_DRAIN_WAIT_MS;
    this.#ephemeralLeaseGraceMs =
      options?.ephemeralLeaseGraceMs ?? DEFAULT_EPHEMERAL_LEASE_GRACE_MS;
    this.#maxToolsetDirs = options?.maxToolsetDirs ?? DEFAULT_MAX_TOOLSET_DIRS;
    this.#healthProbeTimeoutMs = options?.healthProbeTimeoutMs ?? DEFAULT_HEALTH_PROBE_TIMEOUT_MS;
    this.#lockWaitTimeoutMs = options?.lockWaitTimeoutMs ?? DEFAULT_LOCK_WAIT_TIMEOUT_MS;
    this.#spawnDaemonImpl = options?.spawnDaemonImpl;
  }

  #disposedError(): LgsvrError {
    return new LgsvrError('failed_precondition', 'DaemonRuntimeClient has been disposed', {
      retryable: false,
    });
  }

  #assertNotDisposed(): void {
    if (this.#disposed) {
      throw this.#disposedError();
    }
  }

  #combineWithDisposeSignal(signal?: AbortSignal): AbortSignal {
    return signal !== undefined
      ? AbortSignal.any([signal, this.#disposeAbortController.signal])
      : this.#disposeAbortController.signal;
  }

  #normalizeExternalConnectError(err: unknown, signal?: AbortSignal): Error {
    if (this.#disposed) {
      return this.#disposedError();
    }
    if (signal?.aborted) {
      return err instanceof LgsvrError && err.code === 'canceled'
        ? err
        : new LgsvrError('canceled', 'Daemon connection canceled', {
            retryable: false,
            cause: signal.reason,
          });
    }
    if (err instanceof DaemonHttpStatusError) {
      return err.lgsvrError;
    }
    if (err instanceof DaemonAttachUnavailableError) {
      return new LgsvrError('unavailable', 'Daemon connection unavailable', {
        retryable: true,
      });
    }
    return err instanceof Error
      ? err
      : new LgsvrError('unavailable', redactSecrets(String(err)), {
          retryable: true,
          cause: err,
        });
  }

  #syncQuotaDisplayMode(mode: unknown): void {
    if (
      !this.#disposed &&
      !this.#quotaDisplayModeDirty &&
      (mode === 'remaining' || mode === 'used')
    ) {
      this.#quotaDisplayMode = mode;
    }
  }

  #getSessionToolset(sessionId: string): string | undefined {
    return this.#sessionToolsetMap.get(sessionId)?.toolsetKey;
  }

  #setSessionToolset(sessionId: string, toolsetKey: string): number {
    this.#sessionMapSeq += 1;
    this.#sessionToolsetMap.set(sessionId, { toolsetKey, seq: this.#sessionMapSeq });
    return this.#sessionMapSeq;
  }

  #getRootHomeDir(): string {
    if (this.#rootHomeDir === undefined) {
      this.#rootHomeDir = resolveCandidateIsolatedHome(
        this.#config,
        this.#env,
        this.#hasCustomEnv,
      ).resolvedHome;
    }
    return this.#rootHomeDir;
  }

  #getLocalCommandPath(): string {
    if (this.#commandPath === undefined) {
      this.#commandPath = resolveLanguageServerCommand(
        this.#config,
        this.#env,
        this.#packageRoot,
      );
    }
    return this.#commandPath;
  }

  #computeLocalBuildHash(): string {
    if (this.#buildHashOverride !== undefined) {
      return this.#buildHashOverride;
    }
    return computeBuildHash(this.#packageRoot, this.#getLocalCommandPath());
  }

  #updateModels(models: readonly CatalogModel[]): void {
    if (this.#disposed) {
      return;
    }
    this.#models = [...models];
    for (const listener of [...this.#modelsChangedListeners]) {
      try {
        listener(this.#models);
      } catch (err) {
        reportError('daemon-client: notify models listener', err);
      }
    }
  }

  #hasMappedSessions(toolsetKey: string, excludeSessionId?: string): boolean {
    for (const [sid, entry] of this.#sessionToolsetMap) {
      if (excludeSessionId !== undefined && sid === excludeSessionId) {
        continue;
      }
      if (entry.toolsetKey === toolsetKey) {
        return true;
      }
    }
    return false;
  }

  #hasActiveWorkOrOtherSessions(
    conn: DaemonConnection,
    options?: {
      excludeSessionId?: string;
      excludeCurrentTurn?: boolean;
      excludeCurrentControl?: boolean;
    },
  ): boolean {
    const activeTurns = options?.excludeCurrentTurn
      ? Math.max(0, conn.localActiveTurns - 1)
      : conn.localActiveTurns;
    const activeControls = options?.excludeCurrentControl
      ? Math.max(0, conn.localActiveControls - 1)
      : conn.localActiveControls;
    return (
      activeTurns > 0 ||
      activeControls > 0 ||
      this.#hasMappedSessions(conn.toolsetKey, options?.excludeSessionId)
    );
  }

  #cancelIdleRelease(conn: DaemonConnection): void {
    if (conn.idleReleaseTimer !== null) {
      clearTimeout(conn.idleReleaseTimer);
      conn.idleReleaseTimer = null;
    }
  }

  #scheduleEphemeralLeaseReleaseIfIdle(conn: DaemonConnection): void {
    if (
      conn.closed ||
      conn.localActiveTurns > 0 ||
      conn.localActiveControls > 0
    ) {
      return;
    }
    const isDetached = this.#connections.get(conn.toolsetKey) !== conn;
    if (isDetached) {
      this.#cancelIdleRelease(conn);
      conn.close();
      return;
    }
    if (this.#hasMappedSessions(conn.toolsetKey)) {
      return;
    }
    if (conn.draining) {
      this.#cancelIdleRelease(conn);
      conn.close();
      return;
    }
    this.#cancelIdleRelease(conn);
    conn.idleReleaseTimer = setTimeout(() => {
      conn.idleReleaseTimer = null;
      if (
        !conn.closed &&
        conn.localActiveTurns === 0 &&
        conn.localActiveControls === 0 &&
        !this.#hasMappedSessions(conn.toolsetKey)
      ) {
        conn.close();
      }
    }, this.#ephemeralLeaseGraceMs);
    conn.idleReleaseTimer.unref();
  }

  #getPrimaryConnection(): DaemonConnection | undefined {
    if (this.#lastUsedToolsetKey !== null) {
      const last = this.#connections.get(this.#lastUsedToolsetKey);
      if (last !== undefined && !last.closed) {
        return last;
      }
    }
    for (const conn of this.#connections.values()) {
      if (!conn.closed) {
        return conn;
      }
    }
    return undefined;
  }

  getStatus(): RuntimeStatus {
    const primary = this.#getPrimaryConnection();
    let anyRunning = false;
    for (const conn of this.#connections.values()) {
      if (!conn.closed && conn.lastStatus.running) {
        anyRunning = true;
        break;
      }
    }
    const base = primary?.lastStatus ?? defaultEmptyStatus();
    const cachedModelCount =
      this.#models !== null ? this.#models.length : base.cachedModelCount;

    return {
      running: anyRunning && !this.#disposed,
      disposed: this.#disposed,
      mcpUrl: primary?.lastStatus.mcpUrl ?? null,
      serverBaseUrl: primary?.lastStatus.serverBaseUrl ?? null,
      liveSessionCount: primary?.lastStatus.liveSessionCount ?? 0,
      parkedSessionCount: primary?.lastStatus.parkedSessionCount ?? 0,
      activeTurnCount: this.#localActiveTurnCount,
      cachedModelCount,
      sessions: primary?.lastStatus.sessions ?? [],
      ...(primary !== undefined
        ? {
            daemon: {
              pid: primary.pid,
              port: primary.port,
              buildHash: primary.buildHash,
              leaseCount: primary.leaseCount,
              toolsetKey: primary.toolsetKey,
              activeDaemonCount: this.#connections.size,
            },
          }
        : {}),
    };
  }

  async refreshStatus(): Promise<RuntimeStatus> {
    if (this.#disposed) {
      return this.getStatus();
    }
    const primary = this.#getPrimaryConnection();
    if (primary === undefined) {
      return this.getStatus();
    }
    const health = await this.#probeHealth(
      primary.port,
      primary.token,
      this.#disposeAbortController.signal,
    );
    if (health !== undefined && !this.#disposed && !primary.closed) {
      primary.lastStatus = health.status;
      primary.leaseCount = health.status.daemon?.leaseCount ?? primary.leaseCount;
      if (health.draining) {
        primary.draining = true;
      }
      if (!primary.draining) {
        if (health.models.length > 0) {
          this.#updateModels(health.models);
        }
        this.#syncQuotaDisplayMode(health.quotaDisplayMode);
      }
    }
    return this.getStatus();
  }

  peekCachedModels(): CatalogModel[] {
    if (this.#models !== null) {
      return [...this.#models];
    }
    return readPersistedModelCatalogFile(this.#getRootHomeDir());
  }

  onModelsChanged(listener: (models: readonly CatalogModel[]) => void): () => void {
    this.#modelsChangedListeners.add(listener);
    return () => {
      this.#modelsChangedListeners.delete(listener);
    };
  }

  getQuotaDisplayMode(): QuotaDisplayMode {
    const envRaw = getEnvCaseInsensitive(this.#env, 'PI_AGY_LGSVR_QUOTA_DISPLAY')
      ?.trim()
      .toLowerCase();
    if (envRaw === 'remaining' || envRaw === 'used') {
      return envRaw;
    }
    return this.#quotaDisplayMode ?? 'remaining';
  }

  async #pushQuotaDisplayMode(
    conn: DaemonConnection,
    mode: QuotaDisplayMode,
    seq: number,
    signal?: AbortSignal,
  ): Promise<void> {
    const reqSignal =
      signal !== undefined
        ? this.#combineWithDisposeSignal(signal)
        : this.#disposeAbortController.signal;
    try {
      const res = await httpJsonRequest({
        port: conn.port,
        token: conn.token,
        method: 'POST',
        path: '/v1/quota-mode',
        body: { mode },
        timeoutMs: 2_000,
        signal: reqSignal,
      });
      if (
        res.statusCode === 200 &&
        !this.#disposed &&
        !conn.closed &&
        !conn.draining &&
        this.#quotaDisplayModeSeq === seq
      ) {
        this.#quotaDisplayModeDirty = false;
      }
    } catch (err) {
      if (err instanceof DaemonHttpStatusError && err.draining) {
        conn.draining = true;
      }
      if (!this.#disposed && !signal?.aborted) {
        reportError('daemon-client: push quota-mode', err);
      }
    }
  }

  setQuotaDisplayMode(mode: QuotaDisplayMode): void {
    const seq = ++this.#quotaDisplayModeSeq;
    this.#quotaDisplayMode = mode;
    this.#quotaDisplayModeDirty = true;
    for (const conn of this.#connections.values()) {
      if (!conn.closed && !conn.draining) {
        void this.#pushQuotaDisplayMode(conn, mode, seq);
      }
    }
  }

  getQuotaStatusPill(modelId: string, mode?: QuotaDisplayMode): QuotaStatusPill | null {
    const models = this.#models ?? [];
    const model = findCatalogModel(models, modelId);
    return formatQuotaStatusPill(model, mode ?? this.getQuotaDisplayMode());
  }

  async #probeHealth(
    port: number,
    token: string,
    signal?: AbortSignal,
  ): Promise<DaemonHealthResponse | undefined> {
    try {
      const res = await httpJsonRequest<DaemonHealthResponse>({
        port,
        token,
        method: 'GET',
        path: '/v1/health',
        timeoutMs: this.#healthProbeTimeoutMs,
        ...(signal !== undefined ? { signal } : {}),
      });
      if (isPlainRecord(res.data) && res.data['ok'] === true) {
        return res.data;
      }
      return undefined;
    } catch {
      return undefined;
    }
  }

  #openLease(
    record: DaemonDiscoveryRecord,
    signal: AbortSignal | undefined,
    quotaSyncBaseline: { readonly startSeq: number; readonly startedDirty: boolean },
  ): Promise<DaemonConnection> {
    const clientId = randomUUID();
    const openStartSeq = quotaSyncBaseline.startSeq;
    const openStartedDirty = quotaSyncBaseline.startedDirty;
    return new Promise<DaemonConnection>((resolveLease, rejectLease) => {
      if (this.#disposed) {
        rejectLease(this.#disposedError());
        return;
      }
      if (signal?.aborted) {
        rejectLease(
          new LgsvrError('canceled', 'Lease connection canceled', {
            retryable: false,
            cause: signal.reason,
          }),
        );
        return;
      }

      let settled = false;
      let snapshotCommitStarted = false;
      let pendingSnapshotPayload: Record<string, unknown> | null = null;
      let prePublishModels: CatalogModel[] | null = null;
      let prePublishQuotaMode: QuotaDisplayMode | null = null;
      let activeConn: DaemonConnection | null = null;
      const flushAbortController = new AbortController();
      const finishError = (err: unknown): void => {
        if (settled) {
          return;
        }
        settled = true;
        signal?.removeEventListener('abort', onAbort);
        flushAbortController.abort();
        activeConn?.close();
        rejectLease(err);
      };
      const finishSuccess = (conn: DaemonConnection): void => {
        if (settled) {
          return;
        }
        settled = true;
        signal?.removeEventListener('abort', onAbort);
        resolveLease(conn);
      };

      const req = http.request({
        hostname: '127.0.0.1',
        port: record.port,
        path: `/v1/lease?clientId=${encodeURIComponent(clientId)}`,
        method: 'GET',
        headers: {
          Authorization: `Bearer ${record.token}`,
          Accept: 'text/event-stream',
        },
        timeout: 0,
        agent: false,
      });

      // Never keep the client Node process alive due to a background SSE lease socket.
      req.on('socket', (socket) => {
        socket.unref();
      });

      const onAbort = (): void => {
        finishError(
          this.#disposed
            ? this.#disposedError()
            : new LgsvrError('canceled', 'Lease connection canceled', {
                retryable: false,
                cause: signal?.reason,
              }),
        );
        req.destroy();
      };
      signal?.addEventListener('abort', onAbort, { once: true });

      req.on('error', (err) => {
        finishError(wrapTransportResetError(err, 'Daemon lease connection reset'));
      });

      req.on('response', (res) => {
        res.socket?.unref();
        const statusCode = res.statusCode ?? 0;
        if (statusCode !== 200) {
          readBufferedHttpJson(
            res,
            'Daemon lease error response closed prematurely',
            (parsed) => {
              finishError(parseDaemonHttpStatusError(res, statusCode, parsed));
            },
            finishError,
          );
          return;
        }

        const conn: DaemonConnection = {
          toolsetKey: record.toolsetKey,
          toolsetDigest: record.toolsetDigest,
          pid: record.pid,
          port: record.port,
          token: record.token,
          buildHash: record.buildHash,
          commandPath: record.commandPath,
          clientId,
          leaseReq: req,
          leaseRes: res,
          closed: false,
          draining: false,
          localActiveTurns: 0,
          localActiveControls: 0,
          idleReleaseTimer: null,
          lastStatus: defaultEmptyStatus(),
          leaseCount: 1,
          close: () => {
            if (conn.closed) {
              return;
            }
            conn.closed = true;
            this.#openConnections.delete(conn);
            if (conn.idleReleaseTimer !== null) {
              clearTimeout(conn.idleReleaseTimer);
              conn.idleReleaseTimer = null;
            }
            if (this.#connections.get(conn.toolsetKey) === conn) {
              this.#connections.delete(conn.toolsetKey);
            }
            conn.leaseRes?.destroy();
            conn.leaseReq?.destroy();
            conn.leaseRes = null;
            conn.leaseReq = null;
          },
        };
        this.#openConnections.add(conn);
        activeConn = conn;

        let sseBuf = '';
        const processEventBlock = (block: string): void => {
          let eventName = 'message';
          const dataLines: string[] = [];
          for (const line of block.split(/\r?\n/)) {
            if (line.startsWith(':')) {
              continue;
            }
            if (line.startsWith('event:')) {
              eventName = line.slice('event:'.length).trim();
            } else if (line.startsWith('data:')) {
              dataLines.push(line.slice('data:'.length).trimStart());
            }
          }
          if (dataLines.length === 0) {
            return;
          }
          let payload: unknown;
          try {
            payload = JSON.parse(dataLines.join('\n'));
          } catch {
            return;
          }
          if (!isPlainRecord(payload)) {
            return;
          }

          if (eventName === 'snapshot') {
            if (isPlainRecord(payload['status'])) {
              const st = payload['status'] as unknown as RuntimeStatus;
              conn.lastStatus = st;
              conn.leaseCount = st.daemon?.leaseCount ?? 1;
            }
            if (payload['draining'] === true) {
              conn.draining = true;
            }
            if (!settled && !snapshotCommitStarted && pendingSnapshotPayload === null) {
              pendingSnapshotPayload = payload;
            }
            return;
          }

          if (eventName === 'models' && Array.isArray(payload['models'])) {
            if (!conn.draining) {
              if (!settled) {
                prePublishModels = payload['models'] as CatalogModel[];
              } else {
                this.#updateModels(payload['models'] as CatalogModel[]);
              }
            }
            return;
          }

          if (eventName === 'quotaMode') {
            if (!conn.draining) {
              if (!settled) {
                const mode = payload['mode'];
                if (mode === 'remaining' || mode === 'used') {
                  prePublishQuotaMode = mode;
                }
              } else {
                this.#syncQuotaDisplayMode(payload['mode']);
              }
            }
            return;
          }

          if (eventName === 'running' && typeof payload['running'] === 'boolean') {
            conn.lastStatus = { ...conn.lastStatus, running: payload['running'] };
            return;
          }

          if (eventName === 'draining') {
            conn.draining = true;
            if (snapshotCommitStarted && !settled) {
              flushAbortController.abort();
            }
            return;
          }
        };

        res.setEncoding('utf8');
        res.on('data', (chunk: string) => {
          if (conn.closed) {
            return;
          }
          sseBuf += chunk;
          let sepIdx: number;
          while (!conn.closed && (sepIdx = sseBuf.indexOf('\n\n')) !== -1) {
            const block = sseBuf.slice(0, sepIdx);
            sseBuf = sseBuf.slice(sepIdx + 2);
            processEventBlock(block);
          }
          if (pendingSnapshotPayload !== null && !snapshotCommitStarted && !settled && !conn.closed) {
            snapshotCommitStarted = true;
            const snapshotPayload = pendingSnapshotPayload;
            pendingSnapshotPayload = null;

            const publishLease = (syncSnapshotQuota: boolean): void => {
              if (syncSnapshotQuota) {
                this.#syncQuotaDisplayMode(
                  prePublishQuotaMode ?? snapshotPayload['quotaDisplayMode'],
                );
              }
              const prev = this.#connections.get(conn.toolsetKey);
              if (
                prev !== undefined &&
                prev !== conn &&
                prev.localActiveTurns === 0 &&
                prev.localActiveControls === 0
              ) {
                prev.close();
              }
              this.#connections.set(conn.toolsetKey, conn);
              this.#lastUsedToolsetKey = conn.toolsetKey;
              if (prePublishModels !== null) {
                this.#updateModels(prePublishModels);
              } else if (
                Array.isArray(snapshotPayload['models']) &&
                snapshotPayload['models'].length > 0
              ) {
                this.#updateModels(snapshotPayload['models'] as CatalogModel[]);
              }
              if (settled) {
                return;
              }
              if (this.#disposed) {
                conn.close();
                finishError(this.#disposedError());
                return;
              }
              if (conn.closed) {
                finishError(
                  new DaemonTransportResetError(
                    'Daemon lease stream closed during lease publication',
                  ),
                );
                return;
              }
              finishSuccess(conn);
            };

            if (conn.draining) {
              conn.close();
              finishSuccess(conn);
              return;
            }
            if (this.#disposed) {
              conn.close();
              finishError(this.#disposedError());
              return;
            }
            const shouldFlushQuotaMode =
              this.#quotaDisplayModeDirty ||
              openStartedDirty ||
              this.#quotaDisplayModeSeq !== openStartSeq;
            if (!shouldFlushQuotaMode) {
              publishLease(true);
              return;
            }

            const flushSignal =
              signal !== undefined
                ? AbortSignal.any([signal, flushAbortController.signal])
                : flushAbortController.signal;
            void (async () => {
              let lastAttemptedSeq = -1;
              let lastAttemptedMode: QuotaDisplayMode | null = null;
              while (true) {
                if (settled) {
                  return;
                }
                if (this.#disposed) {
                  conn.close();
                  finishError(this.#disposedError());
                  return;
                }
                if (signal?.aborted) {
                  conn.close();
                  finishError(
                    new LgsvrError('canceled', 'Lease connection canceled', {
                      retryable: false,
                      cause: signal.reason,
                    }),
                  );
                  return;
                }
                if (conn.closed) {
                  finishError(
                    new DaemonTransportResetError(
                      'Daemon lease stream closed during initial quota-mode sync',
                    ),
                  );
                  return;
                }
                if (conn.draining) {
                  conn.close();
                  finishSuccess(conn);
                  return;
                }
                const mode = this.#quotaDisplayMode;
                const seq = this.#quotaDisplayModeSeq;
                if (
                  mode === null ||
                  (seq === lastAttemptedSeq && mode === lastAttemptedMode)
                ) {
                  publishLease(false);
                  return;
                }
                lastAttemptedSeq = seq;
                lastAttemptedMode = mode;
                await this.#pushQuotaDisplayMode(conn, mode, seq, flushSignal);
              }
            })();
          }
        });

        const onStreamEnded = (): void => {
          if (!settled) {
            finishError(
              new DaemonTransportResetError(
                snapshotCommitStarted
                  ? 'Daemon lease stream closed during initial quota-mode sync'
                  : 'Daemon lease stream closed before initial snapshot',
              ),
            );
          }
          conn.close();
        };

        res.once('end', onStreamEnded);
        res.once('close', onStreamEnded);
        res.on('error', () => {
          onStreamEnded();
        });
      });

      req.end();
    });
  }

  async #acquireDaemonLock(lockPath: string, signal?: AbortSignal): Promise<void> {
    const deadline = Date.now() + this.#lockWaitTimeoutMs;
    while (true) {
      if (this.#disposed) {
        throw this.#disposedError();
      }
      if (signal?.aborted) {
        throw new LgsvrError('canceled', 'Daemon election canceled', {
          retryable: false,
          cause: signal.reason,
        });
      }
      if (acquireExclusiveLockFile(lockPath, process.pid, 'daemon.lock')) {
        return;
      }
      if (Date.now() >= deadline) {
        throw new LgsvrError(
          'unavailable',
          `Timed out waiting for daemon election lock: ${lockPath}`,
          { retryable: true },
        );
      }
      await sleepAsync(40, signal);
    }
  }

  async #waitForPidExit(pid: number, timeoutMs: number, signal?: AbortSignal): Promise<boolean> {
    const deadline = Date.now() + Math.max(0, timeoutMs);
    while (isPidAliveSync(pid)) {
      if (this.#disposed || signal?.aborted) {
        return false;
      }
      if (Date.now() >= deadline) {
        return !isPidAliveSync(pid);
      }
      await sleepAsync(40, signal);
    }
    return true;
  }

  async #spawnAndWaitForDaemon(params: {
    rootHomeDir: string;
    toolsetDir: string;
    toolsetKey: string;
    toolsetDigest: string;
    buildHash: string;
    commandPath: string;
    signal?: AbortSignal;
  }): Promise<DaemonDiscoveryRecord> {
    const { rootHomeDir, toolsetDir, toolsetKey, toolsetDigest, buildHash, commandPath, signal } =
      params;

    const startupErrPath = join(toolsetDir, 'daemon-startup.err');
    let childPid: number | undefined;
    let isExternalProcess = false;

    if (this.#spawnDaemonImpl !== undefined) {
      const spawned = await this.#spawnDaemonImpl({
        config: this.#config,
        rootHomeDir,
        toolsetKey,
        toolsetDigest,
        toolsetDir,
        buildHash,
        commandPath,
        idleTimeoutMs: this.#idleTimeoutMs,
        drainGraceMs: this.#drainGraceMs,
        maxToolsetDirs: this.#maxToolsetDirs,
      });
      childPid = spawned.pid;
      isExternalProcess = childPid !== undefined && childPid !== process.pid;
    } else {
      assertSafePathNoSymlinks(startupErrPath, 'daemon-startup.err');
      const errFd = openSync(startupErrPath, 'w', 0o600);
      try {
        const daemonEnv: NodeJS.ProcessEnv = {
          ...this.#env,
          [DAEMON_CONFIG_ENV]: JSON.stringify({
            config: this.#config,
            rootHomeDir,
            toolsetKey,
            toolsetDigest,
            buildHash,
            commandPath,
            packageRoot: this.#packageRoot,
            idleTimeoutMs: this.#idleTimeoutMs,
            drainGraceMs: this.#drainGraceMs,
            maxToolsetDirs: this.#maxToolsetDirs,
          }),
        };
        const child = spawn(process.execPath, [DAEMON_ENTRY_PATH, '--lgsvr-daemon'], {
          detached: true,
          windowsHide: true,
          stdio: ['ignore', 'ignore', errFd],
          env: daemonEnv,
        });
        child.unref();
        childPid = child.pid;
        isExternalProcess = true;
      } finally {
        closeSync(errFd);
      }
    }

    const deadline = Date.now() + this.#config.startupTimeoutMs;
    while (true) {
      if (this.#disposed) {
        throw this.#disposedError();
      }
      if (signal?.aborted) {
        throw new LgsvrError('canceled', 'Daemon startup canceled', {
          retryable: false,
          cause: signal.reason,
        });
      }

      const rec = readDaemonDiscoverySync(toolsetDir);
      if (
        rec !== undefined &&
        rec.buildHash === buildHash &&
        rec.commandPath === commandPath &&
        rec.toolsetDigest === toolsetDigest &&
        (!isExternalProcess || childPid === undefined || rec.pid === childPid)
      ) {
        const health = await this.#probeHealth(rec.port, rec.token, signal);
        if (health !== undefined && health.ok && !health.draining) {
          return rec;
        }
      }

      if (isExternalProcess && childPid !== undefined && !isPidAliveSync(childPid)) {
        let detail = '';
        try {
          const rawErr = readRegularFileWithRetrySync(startupErrPath, 'daemon-startup.err');
          if (rawErr && rawErr.trim().length > 0) {
            detail = `: ${redactSecrets(rawErr.trim()).slice(0, 1024)}`;
          }
        } catch {
          // ignore
        }
        throw new LgsvrError(
          'unavailable',
          `Daemon process (pid=${childPid}) exited early during startup${detail}`,
          { retryable: true },
        );
      }

      if (Date.now() >= deadline) {
        throw new LgsvrError(
          'unavailable',
          `Timed out waiting ${this.#config.startupTimeoutMs}ms for daemon (${toolsetKey}) to become healthy`,
          { retryable: true },
        );
      }

      await sleepAsync(40, signal);
    }
  }

  #raceWithAbort<T>(promise: Promise<T>, signal?: AbortSignal, message = 'Operation canceled'): Promise<T> {
    if (signal === undefined) {
      return promise;
    }
    if (signal.aborted) {
      promise.catch(() => {});
      return Promise.reject(
        new LgsvrError('canceled', message, { retryable: false, cause: signal.reason }),
      );
    }
    return new Promise<T>((resolvePromise, rejectPromise) => {
      const onAbort = (): void => {
        promise.catch(() => {});
        rejectPromise(
          new LgsvrError('canceled', message, { retryable: false, cause: signal.reason }),
        );
      };
      signal.addEventListener('abort', onAbort, { once: true });
      promise.then(
        (value) => {
          signal.removeEventListener('abort', onAbort);
          resolvePromise(value);
        },
        (err) => {
          signal.removeEventListener('abort', onAbort);
          rejectPromise(err);
        },
      );
    });
  }

  #acceptConnectedLease(
    conn: DaemonConnection,
    toolsetKey: string,
    entry: { promise: Promise<DaemonConnection>; allowSpawn: boolean },
    allowSpawn: boolean,
    signal?: AbortSignal,
  ): DaemonConnection | null {
    this.#assertNotDisposed();
    if (signal?.aborted) {
      throw new LgsvrError('canceled', 'Daemon connection canceled', {
        retryable: false,
        cause: signal.reason,
      });
    }
    if (conn.closed || conn.draining) {
      if (!conn.closed && conn.localActiveTurns === 0 && conn.localActiveControls === 0) {
        conn.close();
      }
      if (this.#connectPromises.get(toolsetKey) === entry) {
        this.#connectPromises.delete(toolsetKey);
      }
      if (!allowSpawn) {
        throw new DaemonAttachUnavailableError();
      }
      return null;
    }
    this.#cancelIdleRelease(conn);
    this.#lastUsedToolsetKey = toolsetKey;
    return conn;
  }

  async #ensureConnected(
    toolsetDigest: string,
    signal?: AbortSignal,
    options?: {
      readonly allowSpawn?: boolean;
      readonly quotaSyncBaseline?: {
        readonly startSeq: number;
        readonly startedDirty: boolean;
      };
    },
  ): Promise<DaemonConnection> {
    const quotaSyncBaseline = options?.quotaSyncBaseline ?? {
      startSeq: this.#quotaDisplayModeSeq,
      startedDirty: this.#quotaDisplayModeDirty,
    };
    const allowSpawn = options?.allowSpawn ?? true;
    const toolsetKey = toolsetDigest.slice(0, 16);

    for (let attempt = 0; attempt < 3; attempt++) {
      this.#assertNotDisposed();
      if (signal?.aborted) {
        throw new LgsvrError('canceled', 'Daemon connection canceled', {
          retryable: false,
          cause: signal.reason,
        });
      }

      const existing = this.#connections.get(toolsetKey);
      if (existing !== undefined && !existing.closed && !existing.draining) {
        this.#cancelIdleRelease(existing);
        this.#lastUsedToolsetKey = toolsetKey;
        return existing;
      }

      const inFlight = this.#connectPromises.get(toolsetKey);
      if (inFlight !== undefined) {
        try {
          const conn = await this.#raceWithAbort(
            inFlight.promise,
            this.#combineWithDisposeSignal(signal),
            'Daemon connection canceled',
          );
          const accepted = this.#acceptConnectedLease(conn, toolsetKey, inFlight, allowSpawn, signal);
          if (accepted === null) {
            continue;
          }
          return accepted;
        } catch (err) {
          if (this.#disposed) {
            throw this.#disposedError();
          }
          if (signal?.aborted) {
            throw this.#normalizeExternalConnectError(err, signal);
          }
          if (err instanceof DaemonAttachUnavailableError) {
            if (!inFlight.allowSpawn && allowSpawn) {
              if (this.#connectPromises.get(toolsetKey) === inFlight) {
                this.#connectPromises.delete(toolsetKey);
              }
              continue;
            }
            if (!allowSpawn) {
              throw err;
            }
          }
          throw this.#normalizeExternalConnectError(err, signal);
        }
      }

      // Shared connectTask is intentionally decoupled from any individual caller's AbortSignal
      // so aborting one caller neither aborts sibling waiters nor force-kills a draining daemon.
      const disposeSignal = this.#disposeAbortController.signal;
      const connectTask = (async (): Promise<DaemonConnection> => {
        this.#assertNotDisposed();
        const rootHomeDir = this.#getRootHomeDir();
        const commandPath = this.#getLocalCommandPath();
        const buildHash = this.#computeLocalBuildHash();
        const toolsetDir = join(rootHomeDir, 'toolsets', toolsetKey);

        const matchesLocal = (health: DaemonHealthResponse): boolean =>
          health.ok &&
          !health.draining &&
          health.buildHash === buildHash &&
          health.commandPath === commandPath &&
          health.toolsetDigest === toolsetDigest;

        // Fast path: existing daemon.json + healthy matching daemon.
        const fastRec = readDaemonDiscoverySync(toolsetDir);
        if (fastRec !== undefined) {
          const health = await this.#probeHealth(fastRec.port, fastRec.token, disposeSignal);
          this.#assertNotDisposed();
          if (health !== undefined && matchesLocal(health)) {
            try {
              return await this.#openLease(fastRec, disposeSignal, quotaSyncBaseline);
            } catch (err) {
              if (this.#disposed) {
                throw this.#disposedError();
              }
              if (!isRetryableResetError(err)) {
                throw err instanceof DaemonHttpStatusError ? err.lgsvrError : err;
              }
            }
          }
        }

        if (!allowSpawn) {
          throw new DaemonAttachUnavailableError();
        }

        // Locked election / drain-replace path.
        this.#assertNotDisposed();
        assertSafePathNoSymlinks(toolsetDir, 'toolset directory');
        mkdirSync(toolsetDir, { recursive: true, mode: 0o700 });
        const lockPath = join(toolsetDir, 'daemon.lock');
        await this.#acquireDaemonLock(lockPath, disposeSignal);

        try {
          this.#assertNotDisposed();
          const lockedRec = readDaemonDiscoverySync(toolsetDir);
          if (lockedRec !== undefined) {
            const health = await this.#probeHealth(lockedRec.port, lockedRec.token, disposeSignal);
            this.#assertNotDisposed();
            if (health !== undefined && matchesLocal(health)) {
              try {
                return await this.#openLease(lockedRec, disposeSignal, quotaSyncBaseline);
              } catch (err) {
                if (this.#disposed) {
                  throw this.#disposedError();
                }
                if (!isRetryableResetError(err)) {
                  throw err instanceof DaemonHttpStatusError ? err.lgsvrError : err;
                }
              }
            }

            // Mismatched or already-draining live daemon: drain and wait before spawning replacement.
            const oldPid = lockedRec.pid;
            const isExternalOld = oldPid !== process.pid;
            if (health !== undefined && !health.draining) {
              try {
                await httpJsonRequest({
                  port: lockedRec.port,
                  token: lockedRec.token,
                  method: 'POST',
                  path: '/v1/drain-restart',
                  body: {},
                  timeoutMs: this.#healthProbeTimeoutMs,
                  signal: disposeSignal,
                });
              } catch {
                // Best effort; proceed to wait / terminate.
              }
              this.#assertNotDisposed();
            }

            if (isExternalOld && isPidAliveSync(oldPid)) {
              const exited = await this.#waitForPidExit(oldPid, this.#drainWaitMs, disposeSignal);
              this.#assertNotDisposed();
              if (!exited && isPidAliveSync(oldPid)) {
                await terminatePidTree(oldPid);
              }
            } else if (!isExternalOld && health !== undefined) {
              // In-process test server: wait briefly for daemon.json removal or health failure.
              const deadline = Date.now() + this.#drainWaitMs;
              while (Date.now() < deadline) {
                this.#assertNotDisposed();
                const probe = await this.#probeHealth(
                  lockedRec.port,
                  lockedRec.token,
                  disposeSignal,
                );
                this.#assertNotDisposed();
                if (probe === undefined) {
                  break;
                }
                await sleepAsync(40, disposeSignal);
              }
            }
          }

          this.#assertNotDisposed();
          const freshRec = await this.#spawnAndWaitForDaemon({
            rootHomeDir,
            toolsetDir,
            toolsetKey,
            toolsetDigest,
            buildHash,
            commandPath,
            signal: disposeSignal,
          });
          this.#assertNotDisposed();
          try {
            return await this.#openLease(freshRec, disposeSignal, quotaSyncBaseline);
          } catch (err) {
            if (this.#disposed) {
              throw this.#disposedError();
            }
            throw err instanceof DaemonHttpStatusError ? err.lgsvrError : err;
          }
        } finally {
          releaseOwnedLockSync(lockPath, 'daemon.lock');
        }
      })();

      const entry = { promise: connectTask, allowSpawn };
      this.#connectPromises.set(toolsetKey, entry);
      const cleanupPromise = connectTask.then(
        (conn) => {
          if (this.#connectPromises.get(toolsetKey) === entry) {
            this.#connectPromises.delete(toolsetKey);
          }
          queueMicrotask(() => {
            if (!this.#disposed && !conn.closed) {
              if (
                conn.draining &&
                conn.localActiveTurns === 0 &&
                conn.localActiveControls === 0
              ) {
                conn.close();
              } else {
                this.#scheduleEphemeralLeaseReleaseIfIdle(conn);
              }
            }
          });
        },
        () => {
          if (this.#connectPromises.get(toolsetKey) === entry) {
            this.#connectPromises.delete(toolsetKey);
          }
        },
      );
      cleanupPromise.catch(() => {});
      try {
        const conn = await this.#raceWithAbort(
          connectTask,
          this.#combineWithDisposeSignal(signal),
          'Daemon connection canceled',
        );
        const accepted = this.#acceptConnectedLease(conn, toolsetKey, entry, allowSpawn, signal);
        if (accepted === null) {
          continue;
        }
        return accepted;
      } catch (err) {
        if (this.#disposed) {
          throw this.#disposedError();
        }
        if (signal?.aborted) {
          throw this.#normalizeExternalConnectError(err, signal);
        }
        if (!allowSpawn && err instanceof DaemonAttachUnavailableError) {
          throw err;
        }
        throw this.#normalizeExternalConnectError(err, signal);
      }
    }
    throw new LgsvrError(
      'unavailable',
      'Daemon connection closed or draining immediately after attach',
      { retryable: true },
    );
  }

  async #ensureAnyConnected(signal?: AbortSignal): Promise<DaemonConnection> {
    this.#assertNotDisposed();
    if (signal?.aborted) {
      throw new LgsvrError('canceled', 'Daemon connection canceled', {
        retryable: false,
        cause: signal.reason,
      });
    }
    const quotaSyncBaseline = {
      startSeq: this.#quotaDisplayModeSeq,
      startedDirty: this.#quotaDisplayModeDirty,
    };

    const claimHealthyConnection = (): DaemonConnection | undefined => {
      if (this.#lastUsedToolsetKey !== null) {
        const last = this.#connections.get(this.#lastUsedToolsetKey);
        if (last !== undefined && !last.closed && !last.draining) {
          this.#cancelIdleRelease(last);
          return last;
        }
      }
      for (const conn of this.#connections.values()) {
        if (!conn.closed && !conn.draining) {
          this.#cancelIdleRelease(conn);
          return conn;
        }
      }
      return undefined;
    };

    const existingHealthy = claimHealthyConnection();
    if (existingHealthy !== undefined) {
      return existingHealthy;
    }

    // If no healthy connection is live yet, await any in-flight connect first to avoid redundant
    // disk scans or spawning EMPTY_TOOLSET_DIGEST while a toolset daemon is connecting.
    if (this.#connectPromises.size > 0) {
      for (const entry of [...this.#connectPromises.values()]) {
        try {
          const conn = await this.#raceWithAbort(
            entry.promise,
            this.#combineWithDisposeSignal(signal),
            'Daemon connection canceled',
          );
          this.#assertNotDisposed();
          if (signal?.aborted) {
            throw new LgsvrError('canceled', 'Daemon connection canceled', {
              retryable: false,
              cause: signal.reason,
            });
          }
          if (!conn.closed && !conn.draining) {
            this.#cancelIdleRelease(conn);
            return conn;
          }
          if (
            !conn.closed &&
            conn.draining &&
            conn.localActiveTurns === 0 &&
            conn.localActiveControls === 0
          ) {
            conn.close();
          }
        } catch (err) {
          if (this.#disposed) {
            throw this.#disposedError();
          }
          if (signal?.aborted) {
            throw this.#normalizeExternalConnectError(err, signal);
          }
        }
      }
    }

    const healthyAfterAwait = claimHealthyConnection();
    if (healthyAfterAwait !== undefined) {
      return healthyAfterAwait;
    }

    // Scan `<rootHomeDir>/toolsets/*/daemon.json` for any live matching daemon.
    const rootHomeDir = this.#getRootHomeDir();
    const commandPath = this.#getLocalCommandPath();
    const buildHash = this.#computeLocalBuildHash();
    const toolsetsRoot = join(rootHomeDir, 'toolsets');
    const probeSignal = this.#combineWithDisposeSignal(signal);

    try {
      assertSafePathNoSymlinks(toolsetsRoot, 'toolsets directory');
      const entries = readdirSync(toolsetsRoot, { withFileTypes: true });
      for (const entry of entries) {
        if (!entry.isDirectory()) {
          continue;
        }
        const healthyBeforeProbe = claimHealthyConnection();
        if (healthyBeforeProbe !== undefined) {
          return healthyBeforeProbe;
        }
        const dirPath = join(toolsetsRoot, entry.name);
        let rec: DaemonDiscoveryRecord | undefined;
        try {
          rec = readDaemonDiscoverySync(dirPath);
        } catch {
          continue;
        }
        if (
          rec === undefined ||
          rec.toolsetKey !== rec.toolsetDigest.slice(0, 16) ||
          entry.name !== rec.toolsetKey ||
          rec.buildHash !== buildHash ||
          rec.commandPath !== commandPath
        ) {
          continue;
        }
        const health = await this.#probeHealth(rec.port, rec.token, probeSignal);
        this.#assertNotDisposed();
        if (signal?.aborted) {
          throw new LgsvrError('canceled', 'Daemon connection canceled', {
            retryable: false,
            cause: signal.reason,
          });
        }
        const healthyAfterProbe = claimHealthyConnection();
        if (healthyAfterProbe !== undefined) {
          return healthyAfterProbe;
        }
        if (
          health !== undefined &&
          health.ok &&
          !health.draining &&
          health.buildHash === buildHash &&
          health.commandPath === commandPath &&
          health.toolsetDigest === rec.toolsetDigest
        ) {
          try {
            return await this.#ensureConnected(rec.toolsetDigest, signal, {
              allowSpawn: false,
              quotaSyncBaseline,
            });
          } catch (err) {
            if (this.#disposed) {
              throw this.#disposedError();
            }
            if (signal?.aborted) {
              throw this.#normalizeExternalConnectError(err, signal);
            }
            continue;
          }
        }
      }
    } catch (err) {
      if (this.#disposed) {
        throw this.#disposedError();
      }
      if (signal?.aborted) {
        throw this.#normalizeExternalConnectError(err, signal);
      }
      // toolsets directory absent or inaccessible; fall back to EMPTY_TOOLSET_DIGEST.
    }

    const healthyBeforeFallback = claimHealthyConnection();
    if (healthyBeforeFallback !== undefined) {
      return healthyBeforeFallback;
    }
    return await this.#ensureConnected(EMPTY_TOOLSET_DIGEST, signal, { quotaSyncBaseline });
  }

  async #withControlRetry<T>(
    signal: AbortSignal | undefined,
    fn: (conn: DaemonConnection) => Promise<T>,
  ): Promise<T> {
    for (let attempt = 1; attempt <= 2; attempt++) {
      const conn = await this.#ensureAnyConnected(signal);
      conn.localActiveControls += 1;
      this.#cancelIdleRelease(conn);
      try {
        return await fn(conn);
      } catch (err) {
        if (this.#disposed) {
          throw this.#disposedError();
        }
        if (err instanceof DaemonHttpStatusError && err.draining) {
          conn.draining = true;
        }
        if (attempt === 1 && isRetryableResetError(err) && !signal?.aborted) {
          if (err instanceof DaemonHttpStatusError && err.draining) {
            if (!this.#hasActiveWorkOrOtherSessions(conn, { excludeCurrentControl: true })) {
              conn.close();
            }
          } else {
            conn.close();
          }
          continue;
        }
        if (err instanceof DaemonHttpStatusError) {
          throw err.lgsvrError;
        }
        throw err;
      } finally {
        conn.localActiveControls = Math.max(0, conn.localActiveControls - 1);
        if (!this.#disposed && !conn.closed) {
          this.#scheduleEphemeralLeaseReleaseIfIdle(conn);
        }
      }
    }
    throw new LgsvrError('unavailable', 'Daemon control request failed after retry', {
      retryable: true,
    });
  }

  async listModels(options?: { force?: boolean; signal?: AbortSignal }): Promise<CatalogModel[]> {
    this.#assertNotDisposed();
    return this.#withControlRetry(options?.signal, async (conn) => {
      const reqSignal = this.#combineWithDisposeSignal(options?.signal);
      try {
        const res = await httpJsonRequest<{
          models: CatalogModel[];
          quotaDisplayMode?: QuotaDisplayMode;
        }>({
          port: conn.port,
          token: conn.token,
          method: 'POST',
          path: '/v1/models',
          body: { force: options?.force === true },
          timeoutMs: this.#config.unaryTimeoutMs,
          signal: reqSignal,
        });
        const models = Array.isArray(res.data?.models) ? res.data.models : [];
        if (!this.#disposed) {
          this.#updateModels(models);
          if (!conn.draining) {
            this.#syncQuotaDisplayMode(res.data?.quotaDisplayMode);
          }
        }
        return models;
      } catch (err) {
        if (this.#disposed) {
          throw this.#disposedError();
        }
        throw err;
      }
    });
  }

  async getQuota(options?: {
    force?: boolean;
    mode?: QuotaDisplayMode;
    signal?: AbortSignal;
  }): Promise<RuntimeQuotaResult> {
    this.#assertNotDisposed();
    return this.#withControlRetry(options?.signal, async (conn) => {
      const reqSignal = this.#combineWithDisposeSignal(options?.signal);
      try {
        const res = await httpJsonRequest<RuntimeQuotaResult & { mode?: QuotaDisplayMode }>({
          port: conn.port,
          token: conn.token,
          method: 'POST',
          path: '/v1/quota',
          body: {
            force: options?.force === true,
            ...(options?.mode !== undefined ? { mode: options.mode } : {}),
          },
          timeoutMs: this.#config.unaryTimeoutMs,
          signal: reqSignal,
        });
        if (!this.#disposed) {
          if (Array.isArray(res.data?.models)) {
            this.#updateModels(res.data.models);
          }
          if (options?.mode === undefined && !conn.draining) {
            this.#syncQuotaDisplayMode(res.data?.mode);
          }
        }
        return {
          models: res.data.models,
          summary: res.data.summary,
          level: res.data.level,
        };
      } catch (err) {
        if (this.#disposed) {
          throw this.#disposedError();
        }
        throw err;
      }
    });
  }

  async #teardownOnConnection(conn: DaemonConnection, sessionId: string): Promise<void> {
    if (conn.closed) {
      return;
    }
    try {
      await httpJsonRequest({
        port: conn.port,
        token: conn.token,
        method: 'POST',
        path: '/v1/session/teardown',
        body: { sessionId },
        timeoutMs: this.#config.cancelTimeoutMs + 2_000,
        signal: this.#disposeAbortController.signal,
      });
    } catch (err) {
      if (!this.#disposed) {
        reportError('daemon-client: teardown session', err);
      }
    }
  }

  async teardownSessionTurn(sessionId: string): Promise<void> {
    if (this.#disposed || sessionId.length === 0) {
      return;
    }
    const toolsetKey = this.#getSessionToolset(sessionId);
    if (toolsetKey === undefined) {
      return;
    }
    const conn = this.#connections.get(toolsetKey);
    if (conn === undefined || conn.closed) {
      return;
    }
    await this.#teardownOnConnection(conn, sessionId);
  }

  async resetSession(sessionId?: string): Promise<void> {
    if (this.#disposed) {
      return;
    }
    const singleSnapSeq =
      sessionId !== undefined ? this.#sessionToolsetMap.get(sessionId)?.seq : undefined;
    const allSnapSeq = sessionId === undefined ? this.#sessionMapSeq : undefined;

    const liveConns = [...this.#connections.values()].filter((c) => !c.closed);
    if (liveConns.length > 0) {
      await Promise.allSettled(
        liveConns.map((conn) =>
          httpJsonRequest({
            port: conn.port,
            token: conn.token,
            method: 'POST',
            path: '/v1/session/reset',
            body: sessionId !== undefined ? { sessionId } : {},
            timeoutMs: this.#config.unaryTimeoutMs,
            signal: this.#disposeAbortController.signal,
          }),
        ),
      );
    }
    if (this.#disposed) {
      return;
    }
    if (sessionId !== undefined) {
      if (singleSnapSeq !== undefined) {
        const current = this.#sessionToolsetMap.get(sessionId);
        if (current !== undefined && current.seq <= singleSnapSeq) {
          this.#sessionToolsetMap.delete(sessionId);
        }
      }
    } else if (allSnapSeq !== undefined) {
      for (const [sid, entry] of this.#sessionToolsetMap) {
        if (entry.seq <= allSnapSeq) {
          this.#sessionToolsetMap.delete(sid);
        }
      }
    }
    for (const conn of liveConns) {
      if (!conn.closed) {
        this.#scheduleEphemeralLeaseReleaseIfIdle(conn);
      }
    }
  }

  async *#streamTurnOnConnection(
    conn: DaemonConnection,
    request: RuntimeTurnRequest,
    preAborted: boolean,
  ): AsyncGenerator<TurnEvent, void, undefined> {
    const { signal, ...wireRequest } = request;
    const bodyBuf = Buffer.from(
      JSON.stringify({
        clientId: conn.clientId,
        request: wireRequest,
        ...(preAborted ? { preAborted: true } : {}),
      }),
      'utf8',
    );

    const queue: Array<
      | { kind: 'event'; event: TurnEvent }
      | { kind: 'throw'; error: unknown }
      | { kind: 'end' }
    > = [];
    let wake: (() => void) | null = null;
    let done = false;

    const push = (
      item:
        | { kind: 'event'; event: TurnEvent }
        | { kind: 'throw'; error: unknown }
        | { kind: 'end' },
    ): void => {
      if (done) {
        return;
      }
      if (item.kind === 'throw' || item.kind === 'end') {
        done = true;
      }
      queue.push(item);
      if (wake !== null) {
        const fn = wake;
        wake = null;
        fn();
      }
    };

    if (this.#disposed) {
      throw this.#disposedError();
    }
    if (!preAborted && request.signal?.aborted) {
      throw new LgsvrError('canceled', 'Turn canceled', {
        retryable: false,
        cause: request.signal.reason,
      });
    }

    const req = http.request({
      hostname: '127.0.0.1',
      port: conn.port,
      path: '/v1/turn',
      method: 'POST',
      headers: {
        Authorization: `Bearer ${conn.token}`,
        'Content-Type': 'application/json; charset=utf-8',
        'Content-Length': String(bodyBuf.byteLength),
      },
      timeout: 0,
      agent: false,
    });

    const effectiveSignal = preAborted
      ? this.#disposeAbortController.signal
      : this.#combineWithDisposeSignal(signal);

    const onAbort = (): void => {
      push({
        kind: 'throw',
        error: this.#disposed
          ? this.#disposedError()
          : new LgsvrError('canceled', 'Turn canceled by caller', {
              retryable: false,
              cause: signal?.reason,
            }),
      });
      req.destroy();
    };

    if (effectiveSignal.aborted) {
      onAbort();
    } else {
      effectiveSignal.addEventListener('abort', onAbort, { once: true });
    }

    req.on('error', (err) => {
      push({
        kind: 'throw',
        error: wrapTransportResetError(err, 'Daemon turn stream closed prematurely'),
      });
    });

    req.on('response', (res) => {
      const statusCode = res.statusCode ?? 0;
      if (statusCode !== 200) {
        readBufferedHttpJson(
          res,
          'Daemon turn error response closed prematurely',
          (parsed) => {
            push({
              kind: 'throw',
              error: parseDaemonHttpStatusError(res, statusCode, parsed),
            });
          },
          (err) => push({ kind: 'throw', error: err }),
        );
        return;
      }

      let lineBuf = '';
      let ended = false;
      const processLine = (line: string): void => {
        const trimmed = line.trim();
        if (trimmed.length === 0) {
          return;
        }
        let parsed: unknown;
        try {
          parsed = JSON.parse(trimmed);
        } catch {
          push({
            kind: 'throw',
            error: new LgsvrError('protocol_error', 'Invalid NDJSON frame from daemon', {
              retryable: false,
            }),
          });
          return;
        }
        if (!isPlainRecord(parsed)) {
          return;
        }
        if (parsed['type'] === 'error') {
          const reconstructed = deserializeLgsvrError(parsed['error']);
          if (parsed['thrown'] === true) {
            push({ kind: 'throw', error: reconstructed });
          } else {
            push({ kind: 'event', event: { type: 'error', error: reconstructed } });
          }
          return;
        }
        push({ kind: 'event', event: parsed as unknown as TurnEvent });
      };

      res.setEncoding('utf8');
      res.on('data', (chunk: string) => {
        if (done) {
          return;
        }
        lineBuf += chunk;
        let nlIdx: number;
        while ((nlIdx = lineBuf.indexOf('\n')) !== -1) {
          const line = lineBuf.slice(0, nlIdx);
          lineBuf = lineBuf.slice(nlIdx + 1);
          processLine(line);
        }
      });

      res.on('end', () => {
        ended = true;
        if (lineBuf.trim().length > 0) {
          processLine(lineBuf);
        }
        push({ kind: 'end' });
      });

      res.on('error', (err) =>
        push({
          kind: 'throw',
          error:
            err instanceof LgsvrError
              ? err
              : new DaemonTransportResetError(
                  `Daemon turn stream closed prematurely: ${redactSecrets(err.message)}`,
                  err,
                ),
        }),
      );
      res.on('close', () => {
        if (!ended && !res.complete) {
          push({
            kind: 'throw',
            error: new DaemonTransportResetError('Daemon turn stream closed prematurely'),
          });
        }
      });
    });

    if (!done) {
      req.write(bodyBuf);
      req.end();
    }

    try {
      while (true) {
        if (this.#disposed) {
          throw this.#disposedError();
        }
        if (!preAborted && request.signal?.aborted) {
          throw new LgsvrError('canceled', 'Turn canceled', {
            retryable: false,
            cause: request.signal.reason,
          });
        }
        if (queue.length === 0) {
          await new Promise<void>((r) => {
            wake = r;
          });
          continue;
        }
        const item = queue.shift();
        if (item === undefined) {
          continue;
        }
        if (item.kind === 'end') {
          return;
        }
        if (item.kind === 'throw') {
          throw this.#disposed ? this.#disposedError() : item.error;
        }
        yield item.event;
      }
    } finally {
      effectiveSignal.removeEventListener('abort', onAbort);
      if (!done) {
        req.destroy();
      }
    }
  }

  async *runTurn(request: RuntimeTurnRequest): AsyncGenerator<TurnEvent, void, undefined> {
    this.#assertNotDisposed();

    let toolsetDigest: string;
    try {
      toolsetDigest = computeToolsDigest(request.tools);
    } catch (err) {
      throw new LgsvrError('invalid_argument', 'Invalid tool definitions (cannot serialize schema)', {
        retryable: false,
        cause: err,
      });
    }
    const toolsetKey = toolsetDigest.slice(0, 16);
    const sessionId = !request.ephemeral ? request.sessionId : undefined;

    // Step 0 pre-aborted handling (Spec §3.4.C.6): never cold-spawn when unconnected.
    if (request.signal?.aborted === true) {
      if (sessionId !== undefined && sessionId.length > 0) {
        const prevToolsetKey = this.#getSessionToolset(sessionId);
        if (prevToolsetKey !== undefined && prevToolsetKey !== toolsetKey) {
          const prevConn = this.#connections.get(prevToolsetKey);
          this.#sessionToolsetMap.delete(sessionId);
          if (prevConn !== undefined && !prevConn.closed) {
            await this.#teardownOnConnection(prevConn, sessionId);
            if (
              !this.#disposed &&
              !prevConn.closed &&
              prevConn.localActiveTurns === 0 &&
              prevConn.localActiveControls === 0 &&
              !this.#hasMappedSessions(prevToolsetKey)
            ) {
              prevConn.close();
            }
          }
          this.#assertNotDisposed();
          throw new LgsvrError('canceled', 'Turn was canceled before start', { retryable: false });
        }

        const existingConn = this.#connections.get(toolsetKey);
        if (existingConn !== undefined && !existingConn.closed) {
          this.#localActiveTurnCount += 1;
          existingConn.localActiveTurns += 1;
          this.#cancelIdleRelease(existingConn);
          try {
            for await (const ev of this.#streamTurnOnConnection(existingConn, request, true)) {
              yield ev;
            }
            return;
          } catch (err) {
            if (this.#disposed) {
              throw this.#disposedError();
            }
            if (err instanceof DaemonHttpStatusError && err.draining) {
              existingConn.draining = true;
            }
            if (isRetryableResetError(err)) {
              if (!existingConn.closed && !this.#disposed) {
                await this.#teardownOnConnection(existingConn, sessionId);
              }
              this.#assertNotDisposed();
              throw new LgsvrError('canceled', 'Turn was canceled before start', {
                retryable: false,
                cause: request.signal?.reason,
              });
            }
            if (err instanceof DaemonHttpStatusError) {
              throw err.lgsvrError;
            }
            throw err;
          } finally {
            existingConn.localActiveTurns = Math.max(0, existingConn.localActiveTurns - 1);
            this.#localActiveTurnCount = Math.max(0, this.#localActiveTurnCount - 1);
            if (!this.#disposed && !existingConn.closed) {
              this.#scheduleEphemeralLeaseReleaseIfIdle(existingConn);
            }
          }
        }
      }

      throw new LgsvrError('canceled', 'Turn was canceled before start', { retryable: false });
    }

    // Mid-session toolset switch: tear down old daemon's parked turn & release idle lease.
    if (sessionId !== undefined && sessionId.length > 0) {
      const prevEntry = this.#sessionToolsetMap.get(sessionId);
      if (prevEntry !== undefined && prevEntry.toolsetKey !== toolsetKey) {
        const prevConn = this.#connections.get(prevEntry.toolsetKey);
        if (prevConn !== undefined && !prevConn.closed) {
          await this.#teardownOnConnection(prevConn, sessionId);
        }
        this.#assertNotDisposed();
        const current = this.#sessionToolsetMap.get(sessionId);
        if (current !== undefined && current.seq <= prevEntry.seq) {
          this.#sessionToolsetMap.delete(sessionId);
        }
        if (
          prevConn !== undefined &&
          !prevConn.closed &&
          prevConn.localActiveTurns === 0 &&
          prevConn.localActiveControls === 0 &&
          !this.#hasMappedSessions(prevEntry.toolsetKey)
        ) {
          prevConn.close();
        }
      }
    }

    for (let attempt = 1; attempt <= 2; attempt++) {
      const conn = await this.#ensureConnected(toolsetDigest, request.signal);
      this.#assertNotDisposed();
      const mappedSeq =
        sessionId !== undefined && sessionId.length > 0
          ? this.#setSessionToolset(sessionId, toolsetKey)
          : undefined;
      let yieldedAny = false;
      this.#localActiveTurnCount += 1;
      conn.localActiveTurns += 1;
      this.#cancelIdleRelease(conn);

      try {
        for await (const ev of this.#streamTurnOnConnection(conn, request, false)) {
          yieldedAny = true;
          yield ev;
        }
        return;
      } catch (err) {
        if (this.#disposed) {
          throw this.#disposedError();
        }
        if (err instanceof DaemonHttpStatusError && err.draining) {
          conn.draining = true;
        }
        if (
          !yieldedAny &&
          isRetryableResetError(err) &&
          sessionId !== undefined &&
          mappedSeq !== undefined
        ) {
          const current = this.#sessionToolsetMap.get(sessionId);
          if (current !== undefined && current.seq <= mappedSeq) {
            this.#sessionToolsetMap.delete(sessionId);
          }
        }
        if (attempt === 1 && !yieldedAny && isRetryableResetError(err) && !request.signal?.aborted) {
          if (err instanceof DaemonHttpStatusError && err.draining) {
            if (
              !this.#hasActiveWorkOrOtherSessions(conn, {
                ...(sessionId !== undefined ? { excludeSessionId: sessionId } : {}),
                excludeCurrentTurn: true,
              })
            ) {
              conn.close();
            }
          } else {
            conn.close();
          }
          continue;
        }
        if (err instanceof DaemonHttpStatusError) {
          throw err.lgsvrError;
        }
        throw err;
      } finally {
        conn.localActiveTurns = Math.max(0, conn.localActiveTurns - 1);
        this.#localActiveTurnCount = Math.max(0, this.#localActiveTurnCount - 1);
        if (!this.#disposed && !conn.closed) {
          this.#scheduleEphemeralLeaseReleaseIfIdle(conn);
        }
      }
    }
  }

  async dispose(): Promise<void> {
    if (this.#disposed) {
      return;
    }
    this.#disposed = true;
    this.#disposeAbortController.abort(this.#disposedError());
    const conns = [...new Set([...this.#connections.values(), ...this.#openConnections])];
    this.#connections.clear();
    this.#openConnections.clear();
    this.#sessionToolsetMap.clear();
    this.#lastUsedToolsetKey = null;
    for (const conn of conns) {
      conn.close();
    }
  }
}

// ---------------------------------------------------------------------------
// Strict ESM Entry-Point Guard (Spec §3.4.A)
// ---------------------------------------------------------------------------

function isDirectDaemonEntryPoint(): boolean {
  if (!process.argv.includes('--lgsvr-daemon')) {
    return false;
  }
  const arg1 = process.argv[1];
  if (typeof arg1 !== 'string' || arg1.length === 0) {
    return false;
  }
  const resolvedArg1 = resolve(arg1);
  const resolvedSelf = resolve(DAEMON_ENTRY_PATH);
  return process.platform === 'win32'
    ? resolvedArg1.toLowerCase() === resolvedSelf.toLowerCase()
    : resolvedArg1 === resolvedSelf;
}

if (isDirectDaemonEntryPoint()) {
  const rawConfig = process.env[DAEMON_CONFIG_ENV];
  delete process.env[DAEMON_CONFIG_ENV];

  if (!rawConfig) {
    process.stderr.write('[pi-agy-lgsvr] Missing PI_AGY_LGSVR_DAEMON_CONFIG\n');
    process.exit(1);
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(rawConfig);
  } catch (err) {
    process.stderr.write(
      `[pi-agy-lgsvr] Invalid PI_AGY_LGSVR_DAEMON_CONFIG: ${redactSecrets(String(err))}\n`,
    );
    process.exit(1);
  }

  if (!isPlainRecord(parsed)) {
    process.stderr.write('[pi-agy-lgsvr] PI_AGY_LGSVR_DAEMON_CONFIG must be a JSON object\n');
    process.exit(1);
  }

  const rootHomeDir = parsed['rootHomeDir'];
  const toolsetKey = parsed['toolsetKey'];
  const toolsetDigest = parsed['toolsetDigest'];
  if (
    typeof rootHomeDir !== 'string' ||
    typeof toolsetKey !== 'string' ||
    typeof toolsetDigest !== 'string'
  ) {
    process.stderr.write('[pi-agy-lgsvr] Incomplete daemon configuration\n');
    process.exit(1);
  }

  void startDaemonServer({
    ...(isPlainRecord(parsed['config']) ? { config: parsed['config'] as LgsvrConfigInput } : {}),
    rootHomeDir,
    toolsetKey,
    toolsetDigest,
    ...(typeof parsed['buildHash'] === 'string' ? { buildHash: parsed['buildHash'] } : {}),
    ...(typeof parsed['commandPath'] === 'string' ? { commandPath: parsed['commandPath'] } : {}),
    ...(typeof parsed['packageRoot'] === 'string' ? { packageRoot: parsed['packageRoot'] } : {}),
    ...(typeof parsed['idleTimeoutMs'] === 'number'
      ? { idleTimeoutMs: parsed['idleTimeoutMs'] }
      : {}),
    ...(typeof parsed['drainGraceMs'] === 'number' ? { drainGraceMs: parsed['drainGraceMs'] } : {}),
    ...(typeof parsed['maxToolsetDirs'] === 'number'
      ? { maxToolsetDirs: parsed['maxToolsetDirs'] }
      : {}),
    attachSignalHandlers: true,
    onExit: () => {
      process.exit(0);
    },
  }).catch((err) => {
    const msg = err instanceof Error ? err.message : String(err);
    process.stderr.write(`[pi-agy-lgsvr] Daemon startup failed: ${redactSecrets(msg)}\n`);
    process.exit(1);
  });
}
