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

  writeFileSync(exeV1, makeSyntheticPe64('lgsvr-v1'));
  writeFileSync(dllV1, makeSyntheticPe64('doorstop-v1'));
  writeFileSync(exeV2, makeSyntheticPe64('lgsvr-v2'));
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

test('pins controlled 19-mod layout offline, verifies via --check (CLI & in-process), and prunes stale .json on re-pin', () => {
  const ws = makeWorkspace();
  try {
    const destDir = join(ws.root, 'pinned');

    // 1. Initial pin via CLI subprocess
    const pinStdout = execFileSync(
      process.execPath,
      [PIN_SCRIPT, '--source', ws.exeV1, '--dll', ws.dllV1, '--dest', destDir],
      { encoding: 'utf8', env: { ...process.env, AGY_DOORSTOP_DISABLE: '' } },
    );
    assert.match(pinStdout, /lgsvr-mods \(19\/19\)/);
    assert.match(pinStdout, /context-1m/);
    assert.match(pinStdout, /no-default-prompt/);
    assert.match(pinStdout, /no-sonar-monitoring/);

    assert.equal(sha256File(join(destDir, 'language_server.exe')), sha256File(ws.exeV1));
    assert.equal(sha256File(join(destDir, 'dbghelp.dll')), sha256File(ws.dllV1));

    const modEntries = readdirSync(join(destDir, 'lgsvr-mods')).sort();
    assert.equal(modEntries.length, 19);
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
