import test from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  chmodSync,
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  realpathSync,
  renameSync,
  rmSync,
  symlinkSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { runPinLgsvr } from '../scripts/pin-lgsvr.mjs';
import { REQUIRED_MOD_NAMES } from '../src/types.ts';

const REPO_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const PIN_SCRIPT = join(REPO_ROOT, 'scripts', 'pin-lgsvr.mjs');
const REAL_TMP = realpathSync(tmpdir());

/**
 * Builds a minimal valid synthetic PE32+ (`magic = 0x020b`) binary buffer with a unique payload tag.
 */
function makeSyntheticPe64(tag, magic = 0x020b) {
  const buf = Buffer.alloc(512, 0);
  buf[0] = 0x4d; // 'M'
  buf[1] = 0x5a; // 'Z'
  const eLfanew = 0x80;
  buf.writeUInt32LE(eLfanew, 0x3c);
  buf[eLfanew] = 0x50; // 'P'
  buf[eLfanew + 1] = 0x45; // 'E'
  buf[eLfanew + 2] = 0x00;
  buf[eLfanew + 3] = 0x00;
  buf.writeUInt16LE(0x8664, eLfanew + 4); // IMAGE_FILE_MACHINE_AMD64
  buf.writeUInt16LE(magic, eLfanew + 24); // PE32+ magic (0x020b)
  buf.write(tag, 0x120, 'utf8');
  return buf;
}

function alignUp(value, alignment) {
  return Math.ceil(value / alignment) * alignment;
}

function materializeHex(hex) {
  return hex
    .trim()
    .split(/\s+/)
    .filter(Boolean)
    .map((tok) => (tok === '??' ? 0x42 : parseInt(tok, 16)));
}

/**
 * Builds a valid synthetic PE32+ binary containing `.text` and `.rdata` with a Go 1.20+ pclntab
 * matching every curated mod in `lgsvr-mods/` (with optional fault injection for negative tests).
 */
function makeSyntheticGoPe64(tag, options = {}) {
  const modsDir = options.modsDir ?? join(REPO_ROOT, 'lgsvr-mods');
  const patchesBySymbol = new Map();
  for (const modName of REQUIRED_MOD_NAMES) {
    const spec = JSON.parse(readFileSync(join(modsDir, `${modName}.json`), 'utf8'));
    const patches = Array.isArray(spec.patches) ? spec.patches : [spec];
    for (const patch of patches) {
      const list = patchesBySymbol.get(patch.symbol) ?? [];
      list.push(patch);
      patchesBySymbol.set(patch.symbol, list);
    }
  }

  const funcChunks = [];
  const funcEntries = [];
  let textCursor = 0;

  for (const [symbol, patches] of patchesBySymbol.entries()) {
    if (symbol === options.omitSymbol) continue;

    const offsetPatches = patches.filter((p) => (p.match_mode ?? 'offset') === 'offset');
    const patternPatches = patches.filter((p) => p.match_mode === 'pattern');

    let bodyLen = 32;
    for (const p of offsetPatches) {
      const off = p.offset ?? 0;
      const expLen = p.expected ? materializeHex(p.expected).length : 0;
      const patchLen = materializeHex(p.patch).length;
      bodyLen = Math.max(bodyLen, off + Math.max(expLen, patchLen) + 16);
    }

    const patternPlacements = [];
    let patCursor = bodyLen;
    for (const p of patternPatches) {
      const patBytes = materializeHex(p.pattern);
      const patchLen = materializeHex(p.patch).length;
      const patchOff = p.patch_offset ?? 0;
      const repeatCount = symbol === options.duplicatePatternSymbol ? 2 : 1;
      for (let r = 0; r < repeatCount; r++) {
        patCursor += Math.max(8, patchOff < 0 ? -patchOff + 4 : 8);
        const matchStart = patCursor;
        patternPlacements.push({ matchStart, patBytes, patch: p });
        const end = Math.max(matchStart + patBytes.length, matchStart + patchOff + patchLen);
        patCursor = end + 8;
      }
    }
    const funcSize = alignUp(Math.max(bodyLen, patCursor) + 8, 16);
    const funcBuf = Buffer.alloc(funcSize, 0xcc);

    for (const p of offsetPatches) {
      const off = p.offset ?? 0;
      const expBytes = materializeHex(p.expected);
      Buffer.from(expBytes).copy(funcBuf, off);
    }
    for (const { matchStart, patBytes, patch } of patternPlacements) {
      Buffer.from(patBytes).copy(funcBuf, matchStart);
      if (patch.expected) {
        const expBytes = materializeHex(patch.expected);
        Buffer.from(expBytes).copy(funcBuf, matchStart + (patch.patch_offset ?? 0));
      }
    }

    if (symbol === options.corruptSymbol) {
      if (offsetPatches.length > 0) {
        const off = offsetPatches[0].offset ?? 0;
        funcBuf[off] ^= 0xff;
      } else if (patternPlacements.length > 0) {
        funcBuf[patternPlacements[0].matchStart] ^= 0xff;
      }
    }

    funcEntries.push({ symbol, entryOff: textCursor });
    funcChunks.push(funcBuf);
    textCursor += funcSize;
  }

  // Distinct tag sentinel at end of .text so v1 and v2 have unique SHA-256 digests
  const tagBuf = Buffer.alloc(alignUp(Buffer.byteLength(tag, 'utf8') + 16, 16), 0x90);
  tagBuf.write(tag, 0, 'utf8');
  funcChunks.push(tagBuf);
  textCursor += tagBuf.length;

  const textBuf = Buffer.concat(funcChunks);

  // Build Go 1.20+ pclntab inside .rdata
  const nameChunks = [];
  const nameOffsets = [];
  let nameCursor = 0;
  for (const entry of funcEntries) {
    nameOffsets.push(nameCursor);
    const nb = Buffer.concat([Buffer.from(entry.symbol, 'utf8'), Buffer.from([0])]);
    nameChunks.push(nb);
    nameCursor += nb.length;
  }
  const funcnamesBuf = Buffer.concat(nameChunks);
  const funcnameOff = 72;
  const pclnOff = alignUp(funcnameOff + funcnamesBuf.length, 8);
  const nfunc = funcEntries.length;
  const functabBytes = (nfunc + 1) * 8;
  const funcInfoBytes = nfunc * 8;
  const rdataBuf = Buffer.alloc(pclnOff + functabBytes + funcInfoBytes, 0);

  if (!options.omitPclntab) {
    rdataBuf.writeUInt32LE(0xfffffff1, 0);
    rdataBuf[4] = 0;
    rdataBuf[5] = 0;
    rdataBuf[6] = 1;
    rdataBuf[7] = 8;
    rdataBuf.writeBigUInt64LE(BigInt(nfunc), 8);
    rdataBuf.writeBigUInt64LE(0n, 24); // Windows PE Go 1.20+ leaves textStart == 0
    rdataBuf.writeBigUInt64LE(BigInt(funcnameOff), 32);
    rdataBuf.writeBigUInt64LE(BigInt(pclnOff), 64);
    funcnamesBuf.copy(rdataBuf, funcnameOff);

    for (let i = 0; i < nfunc; i++) {
      const funcOff = functabBytes + i * 8;
      rdataBuf.writeUInt32LE(funcEntries[i].entryOff, pclnOff + i * 8);
      rdataBuf.writeUInt32LE(funcOff, pclnOff + i * 8 + 4);
      rdataBuf.writeUInt32LE(funcEntries[i].entryOff, pclnOff + funcOff);
      rdataBuf.writeInt32LE(nameOffsets[i], pclnOff + funcOff + 4);
    }
    // Sentinel entry marking end of final function
    rdataBuf.writeUInt32LE(textCursor - tagBuf.length, pclnOff + nfunc * 8);
  }

  // Assemble PE32+ image with .text and .rdata sections
  const eLfanew = 0x80;
  const optSize = 0xf0;
  const textRawOff = 0x400;
  const textRawSize = alignUp(textBuf.length, 0x200);
  const rdataRawOff = textRawOff + textRawSize;
  const rdataRawSize = alignUp(rdataBuf.length, 0x200);
  const textVaddr = 0x1000;
  const rdataVaddr = alignUp(textVaddr + textBuf.length, 0x1000);

  const pe = Buffer.alloc(rdataRawOff + rdataRawSize, 0);
  pe[0] = 0x4d;
  pe[1] = 0x5a;
  pe.writeUInt32LE(eLfanew, 0x3c);
  pe[eLfanew] = 0x50;
  pe[eLfanew + 1] = 0x45;
  pe.writeUInt16LE(0x8664, eLfanew + 4);
  pe.writeUInt16LE(2, eLfanew + 6); // NumberOfSections
  pe.writeUInt16LE(optSize, eLfanew + 20);
  pe.writeUInt16LE(0x020b, eLfanew + 24); // PE32+
  pe.writeBigUInt64LE(0x140000000n, eLfanew + 24 + 24); // ImageBase

  const secOff = eLfanew + 24 + optSize;
  // Section 0: .text
  Buffer.from('.text\0\0\0', 'latin1').copy(pe, secOff);
  pe.writeUInt32LE(textBuf.length, secOff + 8);
  pe.writeUInt32LE(textVaddr, secOff + 12);
  pe.writeUInt32LE(textRawSize, secOff + 16);
  pe.writeUInt32LE(textRawOff, secOff + 20);
  // Section 1: .rdata
  Buffer.from('.rdata\0\0', 'latin1').copy(pe, secOff + 40);
  pe.writeUInt32LE(rdataBuf.length, secOff + 40 + 8);
  pe.writeUInt32LE(rdataVaddr, secOff + 40 + 12);
  pe.writeUInt32LE(rdataRawSize, secOff + 40 + 16);
  pe.writeUInt32LE(rdataRawOff, secOff + 40 + 20);

  textBuf.copy(pe, textRawOff);
  rdataBuf.copy(pe, rdataRawOff);
  return pe;
}

function sha256File(filePath) {
  return createHash('sha256').update(readFileSync(filePath)).digest('hex');
}

function createSymlinkPath(targetFile, linkPath, fallbackTargetDir) {
  try {
    symlinkSync(targetFile, linkPath, 'file');
  } catch (err) {
    if (process.platform === 'win32' && err && (err.code === 'EPERM' || err.code === 'EACCES')) {
      symlinkSync(fallbackTargetDir, linkPath, 'junction');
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

function makeWorkspace() {
  const root = mkdtempSync(join(REAL_TMP, 'pi-agy-lgsvr-pin-test-'));
  const srcDir = join(root, 'sources');
  const dummyDir = join(root, 'dummy-dir');
  mkdirSync(srcDir, { recursive: true });
  mkdirSync(dummyDir, { recursive: true });

  const exeV1 = join(srcDir, 'language_server_v1.exe');
  const dllV1 = join(srcDir, 'dbghelp_v1.dll');
  const exeV2 = join(srcDir, 'language_server_v2.exe');
  const dllV2 = join(srcDir, 'dbghelp_v2.dll');

  writeFileSync(exeV1, makeSyntheticGoPe64('lgsvr-v1'));
  writeFileSync(dllV1, makeSyntheticPe64('doorstop-v1'));
  writeFileSync(exeV2, makeSyntheticGoPe64('lgsvr-v2'));
  writeFileSync(dllV2, makeSyntheticPe64('doorstop-v2'));

  return {
    root,
    srcDir,
    dummyDir,
    exeV1,
    dllV1,
    exeV2,
    dllV2,
    cleanup() {
      for (const entry of readdirSync(root, { withFileTypes: true })) {
        const full = join(root, entry.name);
        if (entry.isDirectory() && !entry.isSymbolicLink()) {
          const maybeExe = join(full, 'language_server.exe');
          if (existsSync(maybeExe)) {
            try {
              chmodSync(maybeExe, 0o644);
            } catch {
              // ignore
            }
          }
        }
      }
      rmSync(root, { recursive: true, force: true });
    },
  };
}

test('pins controlled 22-mod layout offline, verifies via --check (CLI & in-process), and prunes stale .json on re-pin', () => {
  const ws = makeWorkspace();
  try {
    const destDir = join(ws.root, 'pinned');

    // 1. Initial pin via CLI subprocess
    const pinStdout = execFileSync(
      process.execPath,
      [PIN_SCRIPT, '--source', ws.exeV1, '--dll', ws.dllV1, '--dest', destDir],
      { encoding: 'utf8', env: { ...process.env, AGY_DOORSTOP_DISABLE: '' } },
    );
    assert.match(pinStdout, /lgsvr-mods \(22\/22\)/);
    assert.match(pinStdout, /doorstop match\s+:\s+22\/22 mods \(\d+ patches verified against Go pclntab\)/);
    assert.match(pinStdout, /allow-midturn-fork/);
    assert.match(pinStdout, /context-1m/);
    assert.match(pinStdout, /no-default-prompt/);
    assert.match(pinStdout, /no-fork-notice/);
    assert.match(pinStdout, /no-sonar-monitoring/);
    assert.match(pinStdout, /parallel-mcp-tools/);

    assert.equal(sha256File(join(destDir, 'language_server.exe')), sha256File(ws.exeV1));
    assert.equal(sha256File(join(destDir, 'dbghelp.dll')), sha256File(ws.dllV1));

    const modEntries = readdirSync(join(destDir, 'lgsvr-mods')).sort();
    assert.equal(modEntries.length, 22);
    assert.deepEqual(
      modEntries,
      REQUIRED_MOD_NAMES.map((name) => `${name}.json`),
    );

    // Zero leftover staging directories
    assert.equal(
      readdirSync(ws.root).some((name) => name.startsWith('.pin-lgsvr-stage-')),
      false,
    );

    // 2. --check succeeds (even when doorstop.log exists)
    writeFileSync(
      join(destDir, 'lgsvr-mods', 'doorstop.log'),
      '[pid=99] [OK] context-1m (3 patches applied, first=0x1000)\r\n',
      'utf8',
    );
    assert.doesNotThrow(() => runPinLgsvr(['--check', '--dest', destDir]));

    // 3. Plant an extra stale .json -> --check rejects it (exactSet: true), then re-pinning v2 prunes it!
    const staleJson = join(destDir, 'lgsvr-mods', 'obsolete-mod.json');
    writeFileSync(
      staleJson,
      JSON.stringify({
        name: 'obsolete-mod',
        enabled: true,
        symbol: 'pkg.Old',
        expected: '90',
        patch: 'c3',
      }),
      'utf8',
    );
    assert.throws(() => runPinLgsvr(['--check', '--dest', destDir]), /extra mod JSON/i);

    runPinLgsvr(['--source', ws.exeV2, '--dll', ws.dllV2, '--dest', destDir]);
    assert.equal(existsSync(staleJson), false);
    assert.equal(sha256File(join(destDir, 'language_server.exe')), sha256File(ws.exeV2));
    assert.equal(sha256File(join(destDir, 'dbghelp.dll')), sha256File(ws.dllV2));
    assert.doesNotThrow(() => runPinLgsvr(['--check', '--dest', destDir]));
  } finally {
    ws.cleanup();
  }
});

test('rejects invalid PE32/non-MZ binaries, self-overwrite, symlink leaves, symlink ancestors, invalid C11 mod JSON, and AGY_DOORSTOP_DISABLE=1', () => {
  const ws = makeWorkspace();
  try {
    const destDir = join(ws.root, 'pinned');
    runPinLgsvr(['--source', ws.exeV1, '--dll', ws.dllV1, '--dest', destDir]);

    // 1. Self-overwrite rejected
    assert.throws(
      () =>
        runPinLgsvr([
          '--source',
          join(destDir, 'language_server.exe'),
          '--dll',
          ws.dllV1,
          '--dest',
          destDir,
        ]),
      /onto itself/i,
    );

    // 2. Non-PE32+ (32-bit PE32 0x010b) rejected
    const pe32Exe = join(ws.srcDir, 'pe32.exe');
    writeFileSync(pe32Exe, makeSyntheticPe64('32bit', 0x010b));
    assert.throws(
      () => runPinLgsvr(['--source', pe32Exe, '--dll', ws.dllV1, '--dest', join(ws.root, 'bad-pe')]),
      /PE32\+/,
    );

    // 3. Symlink --source rejected
    const symExe = join(ws.srcDir, 'sym-lgsvr.exe');
    createSymlinkPath(ws.exeV1, symExe, ws.dummyDir);
    assert.throws(
      () => runPinLgsvr(['--source', symExe, '--dll', ws.dllV1, '--dest', join(ws.root, 'sym-out')]),
      /symlink/i,
    );

    // 4. Symlink ancestor directory above --dest rejected for both pinning and --check
    const realParent = join(ws.root, 'real-parent');
    mkdirSync(realParent, { recursive: true });
    const symParent = join(ws.root, 'sym-parent');
    createDirSymlink(realParent, symParent);

    assert.throws(
      () =>
        runPinLgsvr([
          '--source',
          ws.exeV1,
          '--dll',
          ws.dllV1,
          '--dest',
          join(symParent, 'dest'),
        ]),
      /symlink ancestor/i,
    );

    const symPinned = join(ws.root, 'sym-pinned-parent');
    createDirSymlink(ws.root, symPinned);
    assert.throws(
      () => runPinLgsvr(['--check', '--dest', join(symPinned, 'pinned')]),
      /symlink ancestor/i,
    );

    // 5. Invalid C11 mod JSON (wildcard ?? in patch) rejected by --check via shared assertDoorstopModsDir
    const contextModPath = join(destDir, 'lgsvr-mods', 'context-1m.json');
    const origContextMod = readFileSync(contextModPath, 'utf8');
    writeFileSync(
      contextModPath,
      JSON.stringify({
        name: 'context-1m',
        enabled: true,
        patches: [{ symbol: 'pkg.Bad', expected: '90 90', patch: '90 ??' }],
      }),
      'utf8',
    );
    assert.throws(() => runPinLgsvr(['--check', '--dest', destDir]), /"patch" hex/);
    writeFileSync(contextModPath, origContextMod, 'utf8');
    assert.doesNotThrow(() => runPinLgsvr(['--check', '--dest', destDir]));

    // 6. Missing context-1m.json rejected by --check
    unlinkSync(contextModPath);
    assert.throws(() => runPinLgsvr(['--check', '--dest', destDir]), /context-1m/);
    writeFileSync(contextModPath, origContextMod, 'utf8');

    // 7. AGY_DOORSTOP_DISABLE=1 rejected by --check
    assert.throws(
      () =>
        execFileSync(process.execPath, [PIN_SCRIPT, '--check', '--dest', destDir], {
          stdio: 'pipe',
          env: { ...process.env, AGY_DOORSTOP_DISABLE: '1' },
        }),
      /AGY_DOORSTOP_DISABLE/,
    );
  } finally {
    ws.cleanup();
  }
});

test('rolls back installed files and restores previous read-only binaries and mods on mid-commit failure', () => {
  const ws = makeWorkspace();
  try {
    const destDir = join(ws.root, 'rollback-dest');
    runPinLgsvr(['--source', ws.exeV1, '--dll', ws.dllV1, '--dest', destDir]);

    const origExeSha = sha256File(join(destDir, 'language_server.exe'));
    const origDllSha = sha256File(join(destDir, 'dbghelp.dll'));

    // Plant a directory ending in .json inside lgsvr-mods so stale-mod pruning throws AFTER v2 files were committed
    const poisonStaleDir = join(destDir, 'lgsvr-mods', 'poison-stale.json');
    mkdirSync(poisonStaleDir, { recursive: true });

    assert.throws(
      () => runPinLgsvr(['--source', ws.exeV2, '--dll', ws.dllV2, '--dest', destDir]),
      /non-regular stale mod file/i,
    );

    // Verify rollback restored exact v1 binaries and cleaned up temporary stage directory
    assert.equal(sha256File(join(destDir, 'language_server.exe')), origExeSha);
    assert.equal(sha256File(join(destDir, 'dbghelp.dll')), origDllSha);
    assert.equal(
      readdirSync(ws.root).some((name) => name.startsWith('.pin-lgsvr-stage-')),
      false,
    );

    // After removing the poison directory, --check succeeds on the restored v1 layout!
    rmSync(poisonStaleDir, { recursive: true, force: true });
    assert.doesNotThrow(() => runPinLgsvr(['--check', '--dest', destDir]));
  } finally {
    ws.cleanup();
  }
});

test('rejects symlinked doorstop/build before spawning build.mjs when --dll is omitted', () => {
  const ws = makeWorkspace();
  const doorstopBuildDir = join(REPO_ROOT, 'doorstop', 'build');
  const doorstopBuildBackup = join(REPO_ROOT, 'doorstop', `.build-backup-test-${process.pid}`);
  const hadExistingBuildDir = lstatSync(doorstopBuildDir, { throwIfNoEntry: false }) !== undefined;

  if (hadExistingBuildDir) {
    renameSync(doorstopBuildDir, doorstopBuildBackup);
  }

  try {
    const symlinkTarget = join(ws.root, 'untrusted-build-target');
    mkdirSync(symlinkTarget, { recursive: true });
    createDirSymlink(symlinkTarget, doorstopBuildDir);

    assert.throws(
      () => runPinLgsvr(['--source', ws.exeV1, '--dest', join(ws.root, 'default-dll-dest')]),
      /symlink/i,
    );
    // Verify build.mjs / gcc never ran or wrote files through the symlinked build directory
    assert.deepEqual(readdirSync(symlinkTarget), []);
  } finally {
    rmSync(doorstopBuildDir, { recursive: true, force: true });
    if (hadExistingBuildDir) {
      renameSync(doorstopBuildBackup, doorstopBuildDir);
    }
    ws.cleanup();
  }
});

test('verifies Go pclntab and rejects missing pclntab, truncated sections, missing symbol, drifted/ambiguous pattern, bounds/expected errors, and cross-mod mutation conflicts on pin and --check', () => {
  const ws = makeWorkspace();
  try {
    // 1. Valid PE32+ with .text and .rdata but missing Go 1.20+ pclntab reaches locateGoPclntab and fails
    const noPclntabExe = join(ws.srcDir, 'no-pclntab.exe');
    writeFileSync(noPclntabExe, makeSyntheticGoPe64('no-pclntab', { omitPclntab: true }));
    assert.throws(
      () => runPinLgsvr(['--source', noPclntabExe, '--dll', ws.dllV1, '--dest', join(ws.root, 'no-pcln-out')]),
      /Failed to locate Go 1\.20\+ pclntab/,
    );

    // 2. Truncated PE32+ (.rdata raw data extends past EOF) rejected fail-closed
    const fullGoPe = makeSyntheticGoPe64('trunc-pe');
    const truncExe = join(ws.srcDir, 'truncated.exe');
    writeFileSync(truncExe, fullGoPe.subarray(0, fullGoPe.length - 64));
    assert.throws(
      () => runPinLgsvr(['--source', truncExe, '--dll', ws.dllV1, '--dest', join(ws.root, 'trunc-out')]),
      /Truncated \.rdata section raw data/,
    );

    // 3. Missing symbol rejected before touching destination
    const missingSymExe = join(ws.srcDir, 'missing-sym.exe');
    const targetPatternSym = 'google3/third_party/jetski/cortex/core/tools/tools.GetDiscoveredMcpTools';
    writeFileSync(missingSymExe, makeSyntheticGoPe64('missing', { omitSymbol: targetPatternSym }));
    const missingOut = join(ws.root, 'missing-out');
    assert.throws(
      () => runPinLgsvr(['--source', missingSymExe, '--dll', ws.dllV1, '--dest', missingOut]),
      /\[no-builtin-tools\] symbol not found:.*GetDiscoveredMcpTools/,
    );
    assert.equal(existsSync(missingOut), false);

    // 4. Drifted pattern (count=0) rejected on pin
    const driftedExe = join(ws.srcDir, 'drifted.exe');
    writeFileSync(driftedExe, makeSyntheticGoPe64('drifted', { corruptSymbol: targetPatternSym }));
    assert.throws(
      () => runPinLgsvr(['--source', driftedExe, '--dll', ws.dllV1, '--dest', join(ws.root, 'drift-out')]),
      /\[no-builtin-tools\] pattern match count=0 \(expected 1\).*GetDiscoveredMcpTools/,
    );

    // 5. Ambiguous duplicate pattern (count=2) rejected on pin
    const dupExe = join(ws.srcDir, 'dup.exe');
    writeFileSync(dupExe, makeSyntheticGoPe64('dup', { duplicatePatternSymbol: targetPatternSym }));
    assert.throws(
      () => runPinLgsvr(['--source', dupExe, '--dll', ws.dllV1, '--dest', join(ws.root, 'dup-out')]),
      /\[no-builtin-tools\] pattern match count=2 \(expected 1\).*GetDiscoveredMcpTools/,
    );

    // 6. Offset-mode expected bytes mismatch rejected on pin
    const offsetSym =
      'google3/third_party/jetski/cortex/core/core.constructMissing[go.shape.struct { Name string; Source google3/third_party/jetski/cortex_pb/cortex_go_proto.CortexComponentSource; Component google3/third_party/oneharness/internal/core/core.Tool }]';
    const mismatchExe = join(ws.srcDir, 'mismatch.exe');
    writeFileSync(mismatchExe, makeSyntheticGoPe64('mismatch', { corruptSymbol: offsetSym }));
    assert.throws(
      () => runPinLgsvr(['--source', mismatchExe, '--dll', ws.dllV1, '--dest', join(ws.root, 'mismatch-out')]),
      /\[no-builtin-tools\] expected bytes mismatch at.*constructMissing.*\+0x0/,
    );

    // 7. --check catches drifted pattern, out-of-bounds offset, negative patch_offset, patch-length overflow, and cross-mod mutation conflicts
    const destDir = join(ws.root, 'checked');
    runPinLgsvr(['--source', ws.exeV1, '--dll', ws.dllV1, '--dest', destDir]);

    const withMutatedMod = (modFile, mutateFn, expectedPattern) => {
      const modPath = join(destDir, 'lgsvr-mods', modFile);
      const original = readFileSync(modPath, 'utf8');
      try {
        const parsed = JSON.parse(original);
        mutateFn(parsed);
        writeFileSync(modPath, `${JSON.stringify(parsed, null, 2)}\n`, 'utf8');
        assert.throws(() => runPinLgsvr(['--check', '--dest', destDir]), expectedPattern);
      } finally {
        writeFileSync(modPath, original, 'utf8');
      }
    };

    // 7a. Drifted pattern on --check
    withMutatedMod(
      'no-retry-notices.json',
      (m) => {
        m.patches[1].pattern = 'ff ff ff ff ff ff ff ff';
      },
      /\[no-retry-notices\] pattern match count=0 \(expected 1\).*finishModelOutput/,
    );

    // 7b. Out-of-bounds offset in offset mode
    withMutatedMod(
      'no-builtin-tools.json',
      (m) => {
        m.patches[0].offset = 999_999;
      },
      /\[no-builtin-tools\] patch offset out of function bounds/,
    );

    // 7c. Negative signed patch_offset stepping before function start
    withMutatedMod(
      'no-retry-notices.json',
      (m) => {
        m.patches[1].patch_offset = -999_999;
      },
      /\[no-retry-notices\] patch offset out of function bounds/,
    );

    // 7d. Patch length extending past function bounds
    withMutatedMod(
      'no-builtin-tools.json',
      (m) => {
        m.patches[0].offset = 40;
        m.patches[0].expected = 'cc';
        m.patches[0].patch = Array(64).fill('90').join(' ');
      },
      /\[no-builtin-tools\] patch length exceeds function bounds/,
    );

    // 7e. Cross-mod sequential write visibility: no-retry-notices overwrites completeModelError bytes
    // before pre-stream-api-retry runs, so reusing no-retry-notices' pre-patch pattern must fail!
    const retryMod = JSON.parse(readFileSync(join(destDir, 'lgsvr-mods', 'no-retry-notices.json'), 'utf8'));
    withMutatedMod(
      'pre-stream-api-retry.json',
      (m) => {
        m.patches[0].pattern = retryMod.patches[0].pattern;
        m.patches[0].patch_offset = 0;
        m.patches[0].patch = '90';
      },
      /\[pre-stream-api-retry\] pattern match count=0 \(expected 1\).*completeModelError/,
    );

    assert.doesNotThrow(() => runPinLgsvr(['--check', '--dest', destDir]));
  } finally {
    ws.cleanup();
  }
});

test('auto-discovers language_server.exe from env and PATH without hardcoded paths, skips symlinks/ancestors/self, and honors --source', () => {
  const ws = makeWorkspace();
  try {
    // 1. Fails cleanly in isolated env with no candidate binaries
    assert.throws(
      () => runPinLgsvr(['--dll', ws.dllV1, '--dest', join(ws.root, 'none-dest')], { PATH: '' }),
      /Unable to locate language_server\.exe automatically/,
    );

    // 2. Discovers standard LOCALAPPDATA install layout when --source is omitted
    const fakeLocalAppData = join(ws.root, 'local-app-data');
    const standardExe = join(
      fakeLocalAppData,
      'Programs',
      'antigravity',
      'resources',
      'bin',
      'language_server.exe',
    );
    mkdirSync(dirname(standardExe), { recursive: true });
    writeFileSync(standardExe, readFileSync(ws.exeV1));

    const destDir = join(ws.root, 'auto-dest');
    runPinLgsvr(['--dll', ws.dllV1, '--dest', destDir], {
      LOCALAPPDATA: fakeLocalAppData,
      PATH: '',
    });
    assert.equal(sha256File(join(destDir, 'language_server.exe')), sha256File(ws.exeV1));

    // 3. Skips destDir/language_server.exe (self), symlink leaf, AND symlink ancestor on PATH, selecting valid PATH fallback
    const pathBinDir = join(ws.root, 'path-bin');
    const symAncestorReal = join(ws.root, 'sym-ancestor-real');
    const symAncestorLink = join(ws.root, 'sym-ancestor-link');
    const pathFallbackInstall = join(ws.root, 'path-install');
    const pathFallbackBin = join(pathFallbackInstall, 'bin');
    const pathFallbackExe = join(
      pathFallbackInstall,
      'resources',
      'bin',
      'language_server.exe',
    );
    mkdirSync(pathBinDir, { recursive: true });
    mkdirSync(join(symAncestorReal, 'bin'), { recursive: true });
    mkdirSync(pathFallbackBin, { recursive: true });
    mkdirSync(dirname(pathFallbackExe), { recursive: true });
    createSymlinkPath(ws.exeV2, join(pathBinDir, 'language_server.exe'), ws.dummyDir);
    writeFileSync(join(symAncestorReal, 'bin', 'language_server.exe'), readFileSync(ws.exeV1));
    createDirSymlink(symAncestorReal, symAncestorLink);
    writeFileSync(pathFallbackExe, readFileSync(ws.exeV2));

    const pathDelimiter = process.platform === 'win32' ? ';' : ':';
    runPinLgsvr(['--dll', ws.dllV2, '--dest', destDir], {
      PATH: [destDir, pathBinDir, join(symAncestorLink, 'bin'), pathFallbackBin].join(pathDelimiter),
    });
    assert.equal(sha256File(join(destDir, 'language_server.exe')), sha256File(ws.exeV2));

    // 4. Explicit --source overrides auto-discovered binary
    runPinLgsvr(['--source', ws.exeV1, '--dll', ws.dllV1, '--dest', destDir], {
      LOCALAPPDATA: fakeLocalAppData,
      PATH: [pathFallbackBin].join(pathDelimiter),
    });
    assert.equal(sha256File(join(destDir, 'language_server.exe')), sha256File(ws.exeV1));
  } finally {
    ws.cleanup();
  }
});
