import { closeSync, lstatSync, openSync, readdirSync, readFileSync, readSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { LgsvrError, REQUIRED_MOD_NAMES } from './types.ts';
import type { DoorstopPreflightResult, LgsvrConfigInput, RequiredModName } from './types.ts';

const DEFAULT_PACKAGE_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');

export interface DoorstopPreflightCheck {
  binDir: string;
  dbghelpPath: string;
  modsDir: string;
  modFiles: Record<RequiredModName, string>;
  logPath: string;
  logStartOffset: number;
}

export interface DoorstopReadyResult extends DoorstopPreflightResult {
  logPath: string;
  logStartOffset: number;
}

function misconfigured(message: string, cause?: unknown): LgsvrError {
  return new LgsvrError(
    'doorstop_misconfigured',
    message,
    cause !== undefined ? { cause } : undefined,
  );
}

function getEnvCaseInsensitive(env: NodeJS.ProcessEnv, targetKey: string): string | undefined {
  const upper = targetKey.toUpperCase();
  for (const [key, value] of Object.entries(env)) {
    if (key.toUpperCase() === upper) {
      return value;
    }
  }
  return undefined;
}

/**
 * Rejects `AGY_DOORSTOP_DISABLE=1` using a case-insensitive key scan
 * (required for Windows environment variable semantics).
 */
export function assertDoorstopEnvAllowed(env: NodeJS.ProcessEnv = process.env): void {
  const disableVal = getEnvCaseInsensitive(env, 'AGY_DOORSTOP_DISABLE');
  if (disableVal?.trim() === '1') {
    throw misconfigured(
      'Doorstop is disabled via AGY_DOORSTOP_DISABLE=1; production runtime requires doorstop.',
    );
  }
}

/**
 * Resolves the `language_server.exe` path using precedence:
 * `config.command` -> `PI_AGY_LGSVR_COMMAND` -> `<packageRoot>/vendor/lgsvr/language_server.exe`.
 */
export function resolveLanguageServerCommand(
  config?: Pick<LgsvrConfigInput, 'command'>,
  env: NodeJS.ProcessEnv = process.env,
  packageRoot: string = DEFAULT_PACKAGE_ROOT,
): string {
  const fromConfig = config?.command?.trim();
  if (fromConfig && fromConfig.length > 0) {
    return resolve(fromConfig);
  }

  const fromEnv = getEnvCaseInsensitive(env, 'PI_AGY_LGSVR_COMMAND')?.trim();
  if (fromEnv && fromEnv.length > 0) {
    return resolve(fromEnv);
  }

  return resolve(packageRoot, 'vendor', 'lgsvr', 'language_server.exe');
}

function assertRealDir(dirPath: string, label: string): void {
  let st;
  try {
    st = lstatSync(dirPath, { throwIfNoEntry: false });
  } catch (err) {
    throw misconfigured(`Failed to inspect ${label}: ${dirPath}`, err);
  }
  if (st === undefined) {
    throw misconfigured(`Missing ${label}: ${dirPath}`);
  }
  if (st.isSymbolicLink()) {
    throw misconfigured(`Refusing symlink for ${label}: ${dirPath}`);
  }
  if (!st.isDirectory()) {
    throw misconfigured(`Expected directory for ${label}: ${dirPath}`);
  }
}

function assertRealFile(filePath: string, label: string) {
  let st;
  try {
    st = lstatSync(filePath, { throwIfNoEntry: false });
  } catch (err) {
    throw misconfigured(`Failed to inspect ${label}: ${filePath}`, err);
  }
  if (st === undefined) {
    throw misconfigured(`Missing ${label}: ${filePath}`);
  }
  if (st.isSymbolicLink()) {
    throw misconfigured(`Refusing symlink for ${label}: ${filePath}`);
  }
  if (!st.isFile()) {
    throw misconfigured(`Expected regular file for ${label}: ${filePath}`);
  }
  return st;
}

function assertMzHeader(filePath: string, label: string): void {
  let fd: number;
  try {
    fd = openSync(filePath, 'r');
  } catch (err) {
    throw misconfigured(`Failed to open ${label}: ${filePath}`, err);
  }
  try {
    const header = Buffer.alloc(2);
    const bytesRead = readSync(fd, header, 0, 2, 0);
    if (bytesRead < 2 || header[0] !== 0x4d || header[1] !== 0x5a) {
      throw misconfigured(`Invalid PE header (missing MZ magic) in ${label}: ${filePath}`);
    }
  } catch (err) {
    if (err instanceof LgsvrError) {
      throw err;
    }
    throw misconfigured(`Failed to read PE header from ${label}: ${filePath}`, err);
  } finally {
    closeSync(fd);
  }
}

function isNonEmptyString(value: unknown): value is string {
  return typeof value === 'string' && value.trim().length > 0;
}

function isValidPatchEntry(value: unknown): boolean {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return false;
  }
  const entry = value as Record<string, unknown>;
  return isNonEmptyString(entry['symbol']) && isNonEmptyString(entry['patch']);
}

function validateModJsonFile(filePath: string, expectedName?: RequiredModName): void {
  let raw: string;
  try {
    raw = readFileSync(filePath, 'utf8');
  } catch (err) {
    throw misconfigured(`Failed to read mod JSON: ${filePath}`, err);
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch (err) {
    throw misconfigured(`Invalid JSON in mod file: ${filePath}`, err);
  }

  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    throw misconfigured(`Mod JSON root must be an object: ${filePath}`);
  }

  const record = parsed as Record<string, unknown>;
  const name = record['name'];
  const enabled = record['enabled'];

  if (!isNonEmptyString(name)) {
    throw misconfigured(`Mod JSON missing valid string "name": ${filePath}`);
  }
  if (typeof enabled !== 'boolean') {
    throw misconfigured(`Mod JSON missing boolean "enabled": ${filePath}`);
  }

  const hasPatchesKey = Object.prototype.hasOwnProperty.call(record, 'patches');
  const hasInlineKeys =
    Object.prototype.hasOwnProperty.call(record, 'symbol') ||
    Object.prototype.hasOwnProperty.call(record, 'patch');

  if (hasPatchesKey && hasInlineKeys) {
    throw misconfigured(
      `Mod JSON must not mix "patches" array with top-level inline "symbol"/"patch" fields: ${filePath}`,
    );
  }

  if (hasPatchesKey) {
    const patches = record['patches'];
    if (!Array.isArray(patches) || patches.length === 0 || !patches.every(isValidPatchEntry)) {
      throw misconfigured(
        `Mod JSON "patches" must be a non-empty array of valid patch objects: ${filePath}`,
      );
    }
  } else if (hasInlineKeys) {
    if (!isNonEmptyString(record['symbol']) || !isNonEmptyString(record['patch'])) {
      throw misconfigured(
        `Mod JSON inline patch must contain non-empty string "symbol" and "patch": ${filePath}`,
      );
    }
  } else {
    throw misconfigured(
      `Mod JSON must define either a non-empty "patches" array or top-level "symbol" and "patch" strings: ${filePath}`,
    );
  }

  if (expectedName !== undefined) {
    if (name !== expectedName) {
      throw misconfigured(
        `Mod JSON "name" mismatch in ${filePath}: expected "${expectedName}", got "${name}"`,
      );
    }
    if (enabled !== true) {
      throw misconfigured(`Required doorstop mod "${expectedName}" is not enabled: ${filePath}`);
    }
  }
}

/**
 * Performs fail-closed preflight verification of the staged doorstop directory:
 * - Rejects `AGY_DOORSTOP_DISABLE=1`
 * - Verifies `<binDir>/dbghelp.dll` is a regular non-symlink PE file (`MZ` header)
 * - Verifies `<binDir>/lgsvr-mods` is a real non-symlink directory
 * - Verifies all 16 `REQUIRED_MOD_NAMES` `<name>.json` files are regular non-symlink
 *   valid mod JSON files with `enabled === true` and matching `name`, and rejects any
 *   extra symlink or invalid `.json` files in `lgsvr-mods`
 * - Rejects symlink `<binDir>/lgsvr-mods/doorstop.log` if present, returning its current
 *   byte size as `logStartOffset` (or `0` when absent)
 */
export function assertDoorstopPreflight(
  binDir: string,
  env: NodeJS.ProcessEnv = process.env,
): DoorstopPreflightCheck {
  assertDoorstopEnvAllowed(env);

  const resolvedBinDir = resolve(binDir);
  assertRealDir(resolvedBinDir, 'bin directory');

  const dbghelpPath = join(resolvedBinDir, 'dbghelp.dll');
  const dllStat = assertRealFile(dbghelpPath, 'dbghelp.dll');
  if (dllStat.size < 2) {
    throw misconfigured(`dbghelp.dll is truncated (< 2 bytes): ${dbghelpPath}`);
  }
  assertMzHeader(dbghelpPath, 'dbghelp.dll');

  const modsDir = join(resolvedBinDir, 'lgsvr-mods');
  assertRealDir(modsDir, 'lgsvr-mods directory');

  let entries: string[];
  try {
    entries = readdirSync(modsDir);
  } catch (err) {
    throw misconfigured(`Failed to read lgsvr-mods directory: ${modsDir}`, err);
  }

  const requiredByFileName = new Map<string, RequiredModName>();
  for (const modName of REQUIRED_MOD_NAMES) {
    requiredByFileName.set(`${modName}.json`, modName);
  }

  const validatedRequired = new Set<RequiredModName>();
  for (const entry of entries) {
    if (!entry.toLowerCase().endsWith('.json')) {
      continue;
    }
    const entryPath = join(modsDir, entry);
    assertRealFile(entryPath, `mod JSON (${entry})`);
    const requiredName = requiredByFileName.get(entry);
    validateModJsonFile(entryPath, requiredName);
    if (requiredName !== undefined) {
      validatedRequired.add(requiredName);
    }
  }

  const modFiles = {} as Record<RequiredModName, string>;
  for (const modName of REQUIRED_MOD_NAMES) {
    const fileName = `${modName}.json`;
    const filePath = join(modsDir, fileName);
    assertRealFile(filePath, `required mod JSON (${fileName})`);
    if (!validatedRequired.has(modName)) {
      validateModJsonFile(filePath, modName);
    }
    modFiles[modName] = filePath;
  }

  const logPath = join(modsDir, 'doorstop.log');
  let logStat;
  try {
    logStat = lstatSync(logPath, { throwIfNoEntry: false });
  } catch (err) {
    throw misconfigured(`Failed to inspect doorstop.log: ${logPath}`, err);
  }

  let logStartOffset = 0;
  if (logStat !== undefined) {
    if (logStat.isSymbolicLink()) {
      throw misconfigured(`Refusing symlink for doorstop.log: ${logPath}`);
    }
    if (!logStat.isFile()) {
      throw misconfigured(`Expected regular file for doorstop.log: ${logPath}`);
    }
    logStartOffset = logStat.size;
  }

  return {
    binDir: resolvedBinDir,
    dbghelpPath,
    modsDir,
    modFiles,
    logPath,
    logStartOffset,
  };
}

/**
 * Resolves `language_server.exe`, verifies it is a real non-symlink PE file (`MZ`),
 * and validates its sibling `dbghelp.dll`, `lgsvr-mods/`, and `doorstop.log`.
 */
export function assertDoorstopReady(
  config?: Pick<LgsvrConfigInput, 'command'>,
  env: NodeJS.ProcessEnv = process.env,
  packageRoot: string = DEFAULT_PACKAGE_ROOT,
): DoorstopReadyResult {
  assertDoorstopEnvAllowed(env);

  const commandPath = resolveLanguageServerCommand(config, env, packageRoot);
  const exeStat = assertRealFile(commandPath, 'language_server.exe');
  if (exeStat.size < 2) {
    throw misconfigured(`language_server.exe is truncated (< 2 bytes): ${commandPath}`);
  }
  assertMzHeader(commandPath, 'language_server.exe');

  const binDir = dirname(commandPath);
  const preflight = assertDoorstopPreflight(binDir, env);

  return {
    commandPath,
    binDir: preflight.binDir,
    dbghelpPath: preflight.dbghelpPath,
    modsDir: preflight.modsDir,
    modFiles: preflight.modFiles,
    logPath: preflight.logPath,
    logStartOffset: preflight.logStartOffset,
  };
}

function readBytesFromOffset(filePath: string, offset: number, length: number): Buffer {
  let fd: number;
  try {
    fd = openSync(filePath, 'r');
  } catch (err) {
    throw misconfigured(`Failed to open doorstop.log: ${filePath}`, err);
  }
  try {
    const buffer = Buffer.alloc(length);
    let totalRead = 0;
    while (totalRead < length) {
      const n = readSync(fd, buffer, totalRead, length - totalRead, offset + totalRead);
      if (n <= 0) {
        break;
      }
      totalRead += n;
    }
    return totalRead === length ? buffer : buffer.subarray(0, totalRead);
  } catch (err) {
    throw misconfigured(`Failed to read doorstop.log: ${filePath}`, err);
  } finally {
    closeSync(fd);
  }
}

/**
 * Verifies post-launch that `doorstop.log` recorded `[OK] <modName>` for all 16
 * required mods and zero `[ERROR]` lines for `childPid` strictly within the
 * incremental bytes written after `logStartOffset`.
 */
export function assertDoorstopLogApplied(
  modsDir: string,
  childPid: number,
  logStartOffset: number,
): void {
  if (!Number.isInteger(childPid) || childPid <= 0) {
    throw misconfigured(`Invalid childPid for doorstop log verification: ${String(childPid)}`);
  }
  if (!Number.isInteger(logStartOffset) || logStartOffset < 0) {
    throw misconfigured(
      `Invalid logStartOffset for doorstop log verification: ${String(logStartOffset)}`,
    );
  }

  const resolvedModsDir = resolve(modsDir);
  assertRealDir(resolvedModsDir, 'lgsvr-mods directory');

  const logPath = join(resolvedModsDir, 'doorstop.log');
  const logStat = assertRealFile(logPath, 'doorstop.log');

  if (logStat.size < logStartOffset) {
    throw misconfigured(
      `doorstop.log was truncated (size ${logStat.size} < logStartOffset ${logStartOffset}): ${logPath}`,
    );
  }

  const deltaBytes = logStat.size - logStartOffset;
  if (deltaBytes === 0) {
    throw misconfigured(
      `doorstop.log has no incremental entries after offset ${logStartOffset} for pid ${childPid}`,
    );
  }

  const deltaText = readBytesFromOffset(logPath, logStartOffset, deltaBytes).toString('utf8');
  const pidPrefix = `[pid=${childPid}] `;
  const appliedMods = new Set<string>();
  const errorLines: string[] = [];

  for (const line of deltaText.split(/\r?\n/)) {
    if (!line.startsWith(pidPrefix)) {
      continue;
    }
    const rest = line.slice(pidPrefix.length);
    if (rest.startsWith('[ERROR]')) {
      errorLines.push(rest);
      continue;
    }
    if (rest.startsWith('[OK] ')) {
      const match = /^(\S+)(?:\s|$)/.exec(rest.slice('[OK] '.length));
      if (match?.[1] !== undefined) {
        appliedMods.add(match[1]);
      }
    }
  }

  if (errorLines.length > 0) {
    throw misconfigured(
      `doorstop.log reported ${errorLines.length} [ERROR] line(s) for pid ${childPid}: ${errorLines[0]}`,
    );
  }

  const missingMods = REQUIRED_MOD_NAMES.filter((name) => !appliedMods.has(name));
  if (missingMods.length > 0) {
    throw misconfigured(
      `doorstop.log missing [OK] entries for pid ${childPid}: ${missingMods.join(', ')}`,
    );
  }
}
