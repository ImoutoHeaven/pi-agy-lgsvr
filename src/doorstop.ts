import { closeSync, lstatSync, openSync, readdirSync, readFileSync, readSync } from 'node:fs';
import { dirname, join, parse, relative, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { LgsvrError, REQUIRED_MOD_NAMES } from './types.ts';
import type { DoorstopPreflightResult, LgsvrConfigInput, RequiredModName } from './types.ts';

const DEFAULT_PACKAGE_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');

const MOD_MAX_FILE_BYTES = 65_536;
const MOD_MAX_MOD_FILES = 128;
const MOD_MAX_NAME_BYTES = 127;
const MOD_MAX_SYMBOL_BYTES = 511;
const MOD_MAX_KEY_BYTES = 63;
const MOD_MAX_JSON_DEPTH = 16;
const MOD_MAX_HEX_BYTES = 256;
const MOD_MAX_HEX_STRING_BYTES = 1_023;
const MOD_MAX_PATCHES = 8;
// Matches `mod_loader.c:218` (`val > (uint64_t)INT64_MAX`), accepting `-INT64_MAX .. +INT64_MAX` and rejecting `INT64_MIN`.
const INT64_MAX_BIGINT = 9_223_372_036_854_775_807n;

const INLINE_PATCH_KEYS = [
  'symbol',
  'match_mode',
  'offset',
  'patch_offset',
  'pattern',
  'expected',
  'patch',
] as const;

export interface DoorstopModsDirOptions {
  exactSet?: boolean;
}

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

/**
 * Walks every existing path segment from `path.parse(resolved).root` down to `targetPath`
 * via `lstatSync`, rejecting any symlink along ancestors or at the leaf, and rejecting
 * any non-directory existing ancestor segment.
 */
export function assertNoSymlinkAncestors(targetPath: string, label: string = 'path'): void {
  const resolved = resolve(targetPath);
  const { root } = parse(resolved);

  if (root.length > 0) {
    let rootStat;
    try {
      rootStat = lstatSync(root, { throwIfNoEntry: false });
    } catch (err) {
      throw misconfigured(`Failed to inspect root of ${label}: ${root}`, err);
    }
    if (rootStat?.isSymbolicLink()) {
      throw misconfigured(`Refusing symlink root for ${label}: ${root}`);
    }
  }

  const rel = relative(root, resolved);
  const parts = rel.length === 0 ? [] : rel.split(/[\\/]+/).filter((part) => part.length > 0);

  let cur = root;
  for (let i = 0; i < parts.length; i++) {
    cur = join(cur, parts[i]!);
    const isLeaf = i === parts.length - 1;
    let st;
    try {
      st = lstatSync(cur, { throwIfNoEntry: false });
    } catch (err) {
      throw misconfigured(`Failed to inspect ${label}: ${cur}`, err);
    }
    if (st === undefined) {
      break;
    }
    if (st.isSymbolicLink()) {
      throw misconfigured(
        isLeaf
          ? `Refusing symlink for ${label}: ${cur}`
          : `Refusing symlink ancestor directory for ${label}: ${cur}`,
      );
    }
    if (!isLeaf && !st.isDirectory()) {
      throw misconfigured(`Expected directory for ancestor of ${label}: ${cur}`);
    }
  }
}

function assertRealDir(dirPath: string, label: string): void {
  const resolved = resolve(dirPath);
  assertNoSymlinkAncestors(resolved, label);

  let st;
  try {
    st = lstatSync(resolved, { throwIfNoEntry: false });
  } catch (err) {
    throw misconfigured(`Failed to inspect ${label}: ${resolved}`, err);
  }
  if (st === undefined) {
    throw misconfigured(`Missing ${label}: ${resolved}`);
  }
  if (st.isSymbolicLink()) {
    throw misconfigured(`Refusing symlink for ${label}: ${resolved}`);
  }
  if (!st.isDirectory()) {
    throw misconfigured(`Expected directory for ${label}: ${resolved}`);
  }
}

function assertRealFile(filePath: string, label: string) {
  const resolved = resolve(filePath);
  assertNoSymlinkAncestors(resolved, label);

  let st;
  try {
    st = lstatSync(resolved, { throwIfNoEntry: false });
  } catch (err) {
    throw misconfigured(`Failed to inspect ${label}: ${resolved}`, err);
  }
  if (st === undefined) {
    throw misconfigured(`Missing ${label}: ${resolved}`);
  }
  if (st.isSymbolicLink()) {
    throw misconfigured(`Refusing symlink for ${label}: ${resolved}`);
  }
  if (!st.isFile()) {
    throw misconfigured(`Expected regular file for ${label}: ${resolved}`);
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

function hasControlChars(value: string): boolean {
  for (let i = 0; i < value.length; i++) {
    if (value.charCodeAt(i) < 0x20) {
      return true;
    }
  }
  return false;
}

function isValidBoundedCString(value: unknown, maxUtf8Bytes: number): value is string {
  if (typeof value !== 'string' || hasControlChars(value)) {
    return false;
  }
  const byteLen = Buffer.byteLength(value, 'utf8');
  return byteLen >= 1 && byteLen <= maxUtf8Bytes;
}

function isValidModHex(value: unknown, allowWildcards: boolean): boolean {
  if (typeof value !== 'string') {
    return false;
  }
  if (Buffer.byteLength(value, 'utf8') > MOD_MAX_HEX_STRING_BYTES) {
    return false;
  }
  if (/[^0-9a-fA-F? \t\r\n]/.test(value)) {
    return false;
  }
  const trimmed = value.replace(/^[ \t\r\n]+|[ \t\r\n]+$/g, '');
  if (trimmed.length === 0) {
    return false;
  }
  const tokens = trimmed.split(/[ \t\r\n]+/);
  if (tokens.length < 1 || tokens.length > MOD_MAX_HEX_BYTES) {
    return false;
  }
  for (const tok of tokens) {
    if (tok === '??') {
      if (!allowWildcards) {
        return false;
      }
      continue;
    }
    if (!/^[0-9a-fA-F]{2}$/.test(tok)) {
      return false;
    }
  }
  return true;
}

function validatePatchEntry(value: unknown, filePath: string, patchLabel: string): void {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw misconfigured(`${patchLabel} must be an object: ${filePath}`);
  }
  const entry = value as Record<string, unknown>;

  if (!isValidBoundedCString(entry['symbol'], MOD_MAX_SYMBOL_BYTES)) {
    throw misconfigured(
      `${patchLabel} missing valid "symbol" (1..${MOD_MAX_SYMBOL_BYTES} UTF-8 bytes, no control characters): ${filePath}`,
    );
  }

  let matchMode: 'offset' | 'pattern' = 'offset';
  if (Object.prototype.hasOwnProperty.call(entry, 'match_mode')) {
    const rawMode = entry['match_mode'];
    if (rawMode !== 'offset' && rawMode !== 'pattern') {
      throw misconfigured(
        `${patchLabel} invalid "match_mode" (expected "offset" or "pattern"): ${filePath}`,
      );
    }
    matchMode = rawMode;
  }

  if (!isValidModHex(entry['patch'], false)) {
    throw misconfigured(
      `${patchLabel} invalid "patch" hex (expected 1..${MOD_MAX_HEX_BYTES} 2-nibble hex bytes without ?? wildcards): ${filePath}`,
    );
  }

  const hasOffset = Object.prototype.hasOwnProperty.call(entry, 'offset');
  const hasPatchOffset = Object.prototype.hasOwnProperty.call(entry, 'patch_offset');
  const hasPattern = Object.prototype.hasOwnProperty.call(entry, 'pattern');
  const hasExpected = Object.prototype.hasOwnProperty.call(entry, 'expected');

  if (hasOffset && typeof entry['offset'] !== 'bigint') {
    throw misconfigured(
      `${patchLabel} invalid "offset" (expected signed 64-bit integer): ${filePath}`,
    );
  }
  if (hasPatchOffset && typeof entry['patch_offset'] !== 'bigint') {
    throw misconfigured(
      `${patchLabel} invalid "patch_offset" (expected signed 64-bit integer): ${filePath}`,
    );
  }
  if (hasPattern && !isValidModHex(entry['pattern'], true)) {
    throw misconfigured(
      `${patchLabel} invalid "pattern" hex (expected 1..${MOD_MAX_HEX_BYTES} hex bytes): ${filePath}`,
    );
  }
  if (hasExpected && !isValidModHex(entry['expected'], true)) {
    throw misconfigured(
      `${patchLabel} invalid "expected" hex (expected 1..${MOD_MAX_HEX_BYTES} hex bytes): ${filePath}`,
    );
  }

  if (hasOffset && hasPatchOffset) {
    throw misconfigured(
      `${patchLabel} cannot specify both "offset" and "patch_offset": ${filePath}`,
    );
  }

  if (matchMode === 'offset') {
    if (hasPatchOffset || hasPattern) {
      throw misconfigured(
        `${patchLabel} in "offset" mode cannot specify "pattern" or "patch_offset": ${filePath}`,
      );
    }
    if (!hasExpected) {
      throw misconfigured(`${patchLabel} in "offset" mode requires "expected" bytes: ${filePath}`);
    }
  } else {
    if (hasOffset) {
      throw misconfigured(
        `${patchLabel} in "pattern" mode cannot specify "offset": ${filePath}`,
      );
    }
    if (!hasPattern) {
      throw misconfigured(`${patchLabel} in "pattern" mode requires "pattern" bytes: ${filePath}`);
    }
  }
}

/**
 * Enforces C11 `doorstop/src/mod_loader.c` lexical & structural limits on an already
 * syntactically valid RFC 8259 JSON string:
 * - Rejects `\uXXXX` string escapes (`mod_loader.c:150-161`)
 * - Rejects object keys `> 63` UTF-8 bytes (`char key[64]`, `mod_loader.c:408,446`)
 * - Rejects duplicate object keys within any JSON object
 * - Rejects container nesting depth `> 16` (`mod_loader.c:225`)
 */
function assertC11ModJsonLexicalParity(rawText: string, filePath: string): void {
  const stack: Array<'array' | Set<string>> = [];
  const len = rawText.length;
  let i = 0;

  while (i < len) {
    const ch = rawText[i]!;
    if (ch === '{') {
      if (stack.length + 1 > MOD_MAX_JSON_DEPTH) {
        throw misconfigured(
          `Mod JSON exceeds max nesting depth (${MOD_MAX_JSON_DEPTH}): ${filePath}`,
        );
      }
      stack.push(new Set<string>());
      i++;
      continue;
    }
    if (ch === '[') {
      if (stack.length + 1 > MOD_MAX_JSON_DEPTH) {
        throw misconfigured(
          `Mod JSON exceeds max nesting depth (${MOD_MAX_JSON_DEPTH}): ${filePath}`,
        );
      }
      stack.push('array');
      i++;
      continue;
    }
    if (ch === '}' || ch === ']') {
      stack.pop();
      i++;
      continue;
    }
    if (ch === '"') {
      i++;
      let decoded = '';
      while (i < len) {
        const c = rawText[i++]!;
        if (c === '"') {
          break;
        }
        if (c === '\\') {
          const esc = rawText[i++]!;
          switch (esc) {
            case '"':
            case '\\':
            case '/':
              decoded += esc;
              break;
            case 'b':
              decoded += '\b';
              break;
            case 'f':
              decoded += '\f';
              break;
            case 'n':
              decoded += '\n';
              break;
            case 'r':
              decoded += '\r';
              break;
            case 't':
              decoded += '\t';
              break;
            default:
              throw misconfigured(
                `Mod JSON contains unsupported "\\${esc}" string escape: ${filePath}`,
              );
          }
        } else {
          decoded += c;
        }
      }

      const top = stack[stack.length - 1];
      if (top instanceof Set) {
        let k = i;
        while (
          k < len &&
          (rawText[k] === ' ' || rawText[k] === '\t' || rawText[k] === '\r' || rawText[k] === '\n')
        ) {
          k++;
        }
        if (rawText[k] === ':') {
          const keyBytes = Buffer.byteLength(decoded, 'utf8');
          if (keyBytes > MOD_MAX_KEY_BYTES) {
            throw misconfigured(
              `Mod JSON object key exceeds ${MOD_MAX_KEY_BYTES} UTF-8 bytes: ${filePath}`,
            );
          }
          if (top.has(decoded)) {
            throw misconfigured(`Mod JSON contains duplicate object key "${decoded}": ${filePath}`);
          }
          top.add(decoded);
        }
      }
      continue;
    }
    i++;
  }
}

function parseModJsonWithInt64(rawText: string, filePath: string): unknown {
  const reviver = (
    key: string,
    value: unknown,
    context?: { source?: string },
  ): unknown => {
    if ((key === 'offset' || key === 'patch_offset') && typeof value === 'number') {
      const source = context?.source;
      if (typeof source === 'string') {
        if (!/^-?[0-9]+$/.test(source)) {
          return { __invalidInt64: true };
        }
        const bi = BigInt(source);
        if (bi < -INT64_MAX_BIGINT || bi > INT64_MAX_BIGINT) {
          return { __invalidInt64: true };
        }
        return bi;
      }
      if (!Number.isSafeInteger(value)) {
        return { __invalidInt64: true };
      }
      return BigInt(value);
    }
    return value;
  };

  let parsed: unknown;
  try {
    parsed = JSON.parse(rawText, reviver);
  } catch (err) {
    throw misconfigured(`Invalid JSON in mod file: ${filePath}`, err);
  }

  assertC11ModJsonLexicalParity(rawText, filePath);
  return parsed;
}

function validateModJsonFile(filePath: string, expectedName?: RequiredModName): void {
  let rawBuf: Buffer;
  try {
    rawBuf = readFileSync(filePath);
  } catch (err) {
    throw misconfigured(`Failed to read mod JSON: ${filePath}`, err);
  }

  if (rawBuf.byteLength < 1 || rawBuf.byteLength > MOD_MAX_FILE_BYTES) {
    throw misconfigured(
      `Mod JSON file size (${rawBuf.byteLength} bytes) must be within 1..${MOD_MAX_FILE_BYTES}: ${filePath}`,
    );
  }

  const parsed = parseModJsonWithInt64(rawBuf.toString('utf8'), filePath);

  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    throw misconfigured(`Mod JSON root must be an object: ${filePath}`);
  }

  const record = parsed as Record<string, unknown>;
  const name = record['name'];
  const enabled = record['enabled'];

  if (!isValidBoundedCString(name, MOD_MAX_NAME_BYTES)) {
    throw misconfigured(
      `Mod JSON missing valid string "name" (1..${MOD_MAX_NAME_BYTES} UTF-8 bytes, no control characters): ${filePath}`,
    );
  }
  if (typeof enabled !== 'boolean') {
    throw misconfigured(`Mod JSON missing boolean "enabled": ${filePath}`);
  }

  const hasPatchesKey = Object.prototype.hasOwnProperty.call(record, 'patches');
  const hasInlineKeys = INLINE_PATCH_KEYS.some((key) =>
    Object.prototype.hasOwnProperty.call(record, key),
  );

  if (hasPatchesKey && hasInlineKeys) {
    throw misconfigured(
      `Mod JSON must not mix "patches" array with top-level inline patch fields: ${filePath}`,
    );
  }

  if (hasPatchesKey) {
    const patches = record['patches'];
    if (!Array.isArray(patches) || patches.length < 1 || patches.length > MOD_MAX_PATCHES) {
      throw misconfigured(
        `Mod JSON "patches" must be an array of 1..${MOD_MAX_PATCHES} patch objects: ${filePath}`,
      );
    }
    for (let i = 0; i < patches.length; i++) {
      validatePatchEntry(patches[i], filePath, `Mod JSON patch[${i}]`);
    }
  } else if (hasInlineKeys) {
    validatePatchEntry(record, filePath, 'Mod JSON inline patch');
  } else {
    throw misconfigured(
      `Mod JSON must define either a "patches" array (1..${MOD_MAX_PATCHES}) or top-level inline patch fields: ${filePath}`,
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
 * Validates `<modsDir>` against ancestor + leaf non-symlink checks and the full C11
 * `doorstop/src/mod_loader.c` schema contract across all 17 `REQUIRED_MOD_NAMES`.
 * When `options?.exactSet === true`, rejects any extra `.json` files in `modsDir`.
 */
export function assertDoorstopModsDir(
  modsDir: string,
  options?: DoorstopModsDirOptions,
): Record<RequiredModName, string> {
  const resolvedModsDir = resolve(modsDir);
  assertRealDir(resolvedModsDir, 'lgsvr-mods directory');

  let entries: string[];
  try {
    entries = readdirSync(resolvedModsDir);
  } catch (err) {
    throw misconfigured(`Failed to read lgsvr-mods directory: ${resolvedModsDir}`, err);
  }

  const jsonEntries = entries.filter((entry) => entry.toLowerCase().endsWith('.json'));
  if (jsonEntries.length > MOD_MAX_MOD_FILES) {
    throw misconfigured(
      `Too many mod JSON files in lgsvr-mods (${jsonEntries.length} > ${MOD_MAX_MOD_FILES}): ${resolvedModsDir}`,
    );
  }

  const requiredByFileName = new Map<string, RequiredModName>();
  for (const modName of REQUIRED_MOD_NAMES) {
    requiredByFileName.set(`${modName}.json`, modName);
  }

  const entrySet = new Set(entries);

  for (const entry of jsonEntries) {
    const entryPath = join(resolvedModsDir, entry);
    const st = assertRealFile(entryPath, `mod JSON (${entry})`);
    if (st.size < 1 || st.size > MOD_MAX_FILE_BYTES) {
      throw misconfigured(
        `Mod JSON file size (${st.size} bytes) must be within 1..${MOD_MAX_FILE_BYTES}: ${entryPath}`,
      );
    }
    const requiredName = requiredByFileName.get(entry);
    if (options?.exactSet === true && requiredName === undefined) {
      throw misconfigured(`Unexpected extra mod JSON file in lgsvr-mods: ${entryPath}`);
    }
    validateModJsonFile(entryPath, requiredName);
  }

  const modFiles = {} as Record<RequiredModName, string>;
  for (const modName of REQUIRED_MOD_NAMES) {
    const fileName = `${modName}.json`;
    const filePath = join(resolvedModsDir, fileName);
    if (!entrySet.has(fileName)) {
      throw misconfigured(`Missing required mod JSON (${fileName}): ${filePath}`);
    }
    modFiles[modName] = filePath;
  }

  return modFiles;
}

/**
 * Performs fail-closed preflight verification of the staged doorstop directory:
 * - Rejects `AGY_DOORSTOP_DISABLE=1`
 * - Verifies ancestor + leaf non-symlink integrity on `<binDir>` and `<binDir>/dbghelp.dll` (`MZ` header)
 * - Delegates `<binDir>/lgsvr-mods` validation to `assertDoorstopModsDir` (all 17 required mods)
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
  const modFiles = assertDoorstopModsDir(modsDir);

  const logPath = join(modsDir, 'doorstop.log');
  assertNoSymlinkAncestors(logPath, 'doorstop.log');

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
 * Resolves `language_server.exe`, verifies ancestor + leaf non-symlink integrity and
 * PE `MZ` header, and validates its sibling `dbghelp.dll`, `lgsvr-mods/`, and `doorstop.log`.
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
 * Verifies post-launch that `doorstop.log` recorded `[OK] <modName>` for all 17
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
