import test from 'node:test';
import assert from 'node:assert/strict';
import {
  appendFileSync,
  cpSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  rmSync,
  symlinkSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  assertDoorstopLogApplied,
  assertDoorstopPreflight,
  assertDoorstopReady,
  resolveLanguageServerCommand,
} from '../src/doorstop.ts';
import { LgsvrError, REQUIRED_MOD_NAMES } from '../src/types.ts';

const REPO_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const MZ_STUB = Buffer.from([0x4d, 0x5a, 0x90, 0x00, 0x03, 0x00]);

function makeModJson(name, overrides = {}) {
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
      ...overrides,
    },
    null,
    2,
  );
}

function makeInlineModJson(name, overrides = {}) {
  return JSON.stringify(
    {
      name,
      enabled: true,
      symbol: `example/${name}.SingleFunc`,
      match_mode: 'pattern',
      pattern: '48 83 ec 28',
      patch_offset: 0,
      patch: '31 c0 c3 90',
      ...overrides,
    },
    null,
    2,
  );
}

function createValidStage() {
  const root = mkdtempSync(join(tmpdir(), 'pi-agy-lgsvr-doorstop-'));
  const binDir = join(root, 'bin');
  const modsDir = join(binDir, 'lgsvr-mods');
  const dummyTargetDir = join(root, 'dummy-target-dir');
  mkdirSync(modsDir, { recursive: true });
  mkdirSync(dummyTargetDir, { recursive: true });

  writeFileSync(join(binDir, 'language_server.exe'), MZ_STUB);
  writeFileSync(join(binDir, 'dbghelp.dll'), MZ_STUB);

  for (const modName of REQUIRED_MOD_NAMES) {
    writeFileSync(join(modsDir, `${modName}.json`), makeModJson(modName), 'utf8');
  }

  return {
    root,
    binDir,
    modsDir,
    commandPath: join(binDir, 'language_server.exe'),
    dummyTargetDir,
    cleanup() {
      rmSync(root, { recursive: true, force: true });
    },
  };
}

/**
 * Creates a file symlink when permitted, or falls back to a Windows NTFS junction
 * when unprivileged file symlinks return EPERM. In both cases `lstatSync(linkPath).isSymbolicLink()`
 * is strictly `true`, exercising the exact symlink-rejection path.
 */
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
  assert.equal(lstatSync(linkPath).isSymbolicLink(), true, `expected symlink at ${linkPath}`);
}

function createDirSymlink(targetDir, linkPath) {
  symlinkSync(targetDir, linkPath, process.platform === 'win32' ? 'junction' : 'dir');
  assert.equal(lstatSync(linkPath).isSymbolicLink(), true, `expected dir symlink at ${linkPath}`);
}

function assertMisconfigured(fn, messagePattern) {
  assert.throws(fn, (err) => {
    assert.ok(err instanceof LgsvrError, `expected LgsvrError, got ${String(err)}`);
    assert.equal(err.code, 'doorstop_misconfigured');
    if (messagePattern) {
      assert.match(err.message, messagePattern);
    }
    return true;
  });
}

function buildAllOkLines(pid) {
  return (
    REQUIRED_MOD_NAMES.map(
      (name, idx) => `[pid=${pid}] [OK] ${name} (1 patch applied, first=0x${(0x1000 + idx).toString(16)})`,
    ).join('\r\n') + '\r\n'
  );
}

test('preflight passes on valid staged layout and returns logStartOffset', () => {
  const stage = createValidStage();
  try {
    const res1 = assertDoorstopPreflight(stage.binDir, {});
    assert.equal(res1.modsDir, stage.modsDir);
    assert.equal(res1.logStartOffset, 0);
    assert.equal(Object.keys(res1.modFiles).length, REQUIRED_MOD_NAMES.length);

    const priorContent = '[pid=100] [OK] no-builtin-tools (1 patch applied, first=0x1000)\r\n';
    const logPath = join(stage.modsDir, 'doorstop.log');
    writeFileSync(logPath, priorContent, 'utf8');

    const res2 = assertDoorstopPreflight(stage.binDir, {});
    assert.equal(res2.modsDir, stage.modsDir);
    assert.equal(res2.logStartOffset, Buffer.byteLength(priorContent, 'utf8'));
  } finally {
    stage.cleanup();
  }
});

test('preflight accepts inline single-patch schema, rejects mixed schema, and validates all 16 real repo lgsvr-mods', () => {
  // Single-patch inline schema accepted
  {
    const stage = createValidStage();
    try {
      writeFileSync(
        join(stage.modsDir, 'no-lazy-mcp.json'),
        makeInlineModJson('no-lazy-mcp'),
        'utf8',
      );
      const res = assertDoorstopPreflight(stage.binDir, {});
      assert.equal(res.modsDir, stage.modsDir);
    } finally {
      stage.cleanup();
    }
  }

  // Mixing `patches` array and top-level `symbol`/`patch` rejected
  {
    const stage = createValidStage();
    try {
      writeFileSync(
        join(stage.modsDir, 'no-lazy-mcp.json'),
        JSON.stringify(
          {
            name: 'no-lazy-mcp',
            enabled: true,
            symbol: 'example/mixed.Func',
            patch: '31 c0 c3',
            patches: [{ symbol: 'example/mixed.Func2', patch: '90 90' }],
          },
          null,
          2,
        ),
        'utf8',
      );
      assertMisconfigured(() => assertDoorstopPreflight(stage.binDir, {}), /must not mix/i);
    } finally {
      stage.cleanup();
    }
  }

  // Direct verification against all 16 real lgsvr-mods/*.json in this repository
  {
    const root = mkdtempSync(join(tmpdir(), 'pi-agy-lgsvr-real-mods-'));
    try {
      const binDir = join(root, 'bin');
      mkdirSync(binDir, { recursive: true });
      writeFileSync(join(binDir, 'dbghelp.dll'), MZ_STUB);
      cpSync(join(REPO_ROOT, 'lgsvr-mods'), join(binDir, 'lgsvr-mods'), { recursive: true });

      const res = assertDoorstopPreflight(binDir, {});
      assert.equal(Object.keys(res.modFiles).length, 16);
      assert.equal(res.logStartOffset, 0);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  }
});

test('preflight rejects AGY_DOORSTOP_DISABLE=1 (case-insensitive)', () => {
  const stage = createValidStage();
  try {
    assertMisconfigured(
      () => assertDoorstopPreflight(stage.binDir, { AGY_DOORSTOP_DISABLE: '1' }),
      /AGY_DOORSTOP_DISABLE/,
    );
    assertMisconfigured(
      () => assertDoorstopPreflight(stage.binDir, { agy_doorstop_disable: '1' }),
      /AGY_DOORSTOP_DISABLE/,
    );
  } finally {
    stage.cleanup();
  }
});

test('preflight rejects missing, non-MZ, and symlink dbghelp.dll', () => {
  // Missing dbghelp.dll
  {
    const stage = createValidStage();
    try {
      unlinkSync(join(stage.binDir, 'dbghelp.dll'));
      assertMisconfigured(() => assertDoorstopPreflight(stage.binDir, {}), /dbghelp\.dll/);
    } finally {
      stage.cleanup();
    }
  }

  // Non-MZ header
  {
    const stage = createValidStage();
    try {
      writeFileSync(join(stage.binDir, 'dbghelp.dll'), Buffer.from('PK\x03\x04not-a-pe'));
      assertMisconfigured(() => assertDoorstopPreflight(stage.binDir, {}), /MZ/);
    } finally {
      stage.cleanup();
    }
  }

  // Symlink dbghelp.dll
  {
    const stage = createValidStage();
    try {
      const realDll = join(stage.root, 'real-dbghelp.dll');
      writeFileSync(realDll, MZ_STUB);
      const dllPath = join(stage.binDir, 'dbghelp.dll');
      unlinkSync(dllPath);
      createSymlinkPath(realDll, dllPath, stage.dummyTargetDir);
      assertMisconfigured(() => assertDoorstopPreflight(stage.binDir, {}), /symlink/i);
    } finally {
      stage.cleanup();
    }
  }
});

test('preflight rejects missing/symlink lgsvr-mods, missing/disabled/invalid/symlink mod JSONs', () => {
  // Missing lgsvr-mods
  {
    const stage = createValidStage();
    try {
      rmSync(stage.modsDir, { recursive: true, force: true });
      assertMisconfigured(() => assertDoorstopPreflight(stage.binDir, {}), /lgsvr-mods/);
    } finally {
      stage.cleanup();
    }
  }

  // Symlink lgsvr-mods
  {
    const stage = createValidStage();
    try {
      const externalMods = join(stage.root, 'external-mods');
      mkdirSync(externalMods, { recursive: true });
      for (const modName of REQUIRED_MOD_NAMES) {
        writeFileSync(join(externalMods, `${modName}.json`), makeModJson(modName), 'utf8');
      }
      rmSync(stage.modsDir, { recursive: true, force: true });
      createDirSymlink(externalMods, stage.modsDir);
      assertMisconfigured(() => assertDoorstopPreflight(stage.binDir, {}), /symlink/i);
    } finally {
      stage.cleanup();
    }
  }

  // Missing one required mod
  {
    const stage = createValidStage();
    try {
      unlinkSync(join(stage.modsDir, 'no-lazy-mcp.json'));
      assertMisconfigured(() => assertDoorstopPreflight(stage.binDir, {}), /no-lazy-mcp/);
    } finally {
      stage.cleanup();
    }
  }

  // Required mod disabled
  {
    const stage = createValidStage();
    try {
      writeFileSync(
        join(stage.modsDir, 'no-mcp-timeout.json'),
        makeModJson('no-mcp-timeout', { enabled: false }),
        'utf8',
      );
      assertMisconfigured(() => assertDoorstopPreflight(stage.binDir, {}), /not enabled/);
    } finally {
      stage.cleanup();
    }
  }

  // Required mod name mismatch
  {
    const stage = createValidStage();
    try {
      writeFileSync(
        join(stage.modsDir, 'no-mcp-prefix.json'),
        makeModJson('wrong-mod-name'),
        'utf8',
      );
      assertMisconfigured(() => assertDoorstopPreflight(stage.binDir, {}), /name.*mismatch/i);
    } finally {
      stage.cleanup();
    }
  }

  // Symlink required mod JSON
  {
    const stage = createValidStage();
    try {
      const targetMod = join(stage.root, 'target-mod.json');
      writeFileSync(targetMod, makeModJson('no-builtin-tools'), 'utf8');
      const modPath = join(stage.modsDir, 'no-builtin-tools.json');
      unlinkSync(modPath);
      createSymlinkPath(targetMod, modPath, stage.dummyTargetDir);
      assertMisconfigured(() => assertDoorstopPreflight(stage.binDir, {}), /symlink/i);
    } finally {
      stage.cleanup();
    }
  }

  // Extra symlink .json in lgsvr-mods
  {
    const stage = createValidStage();
    try {
      const extraTarget = join(stage.root, 'extra.json');
      writeFileSync(extraTarget, makeModJson('extra-mod'), 'utf8');
      createSymlinkPath(extraTarget, join(stage.modsDir, 'extra-mod.json'), stage.dummyTargetDir);
      assertMisconfigured(() => assertDoorstopPreflight(stage.binDir, {}), /symlink/i);
    } finally {
      stage.cleanup();
    }
  }

  // Extra invalid .json in lgsvr-mods
  {
    const stage = createValidStage();
    try {
      writeFileSync(join(stage.modsDir, 'corrupt.json'), '{not valid json', 'utf8');
      assertMisconfigured(() => assertDoorstopPreflight(stage.binDir, {}), /Invalid JSON/);
    } finally {
      stage.cleanup();
    }
  }
});

test('assertDoorstopReady resolves config.command, PI_AGY_LGSVR_COMMAND, default path, and rejects symlink/non-MZ exe', () => {
  const stage = createValidStage();
  try {
    // 1. config.command takes precedence over PI_AGY_LGSVR_COMMAND
    const byConfig = assertDoorstopReady(
      { command: stage.commandPath },
      { PI_AGY_LGSVR_COMMAND: join(stage.root, 'nonexistent.exe') },
      stage.root,
    );
    assert.equal(byConfig.commandPath, stage.commandPath);
    assert.equal(byConfig.binDir, stage.binDir);
    assert.equal(byConfig.dbghelpPath, join(stage.binDir, 'dbghelp.dll'));
    assert.equal(byConfig.modsDir, stage.modsDir);
    assert.equal(byConfig.logStartOffset, 0);

    // 2. PI_AGY_LGSVR_COMMAND (case-insensitive) when config.command is omitted
    const byEnv = assertDoorstopReady(
      undefined,
      { pi_agy_lgsvr_command: stage.commandPath },
      stage.root,
    );
    assert.equal(byEnv.commandPath, stage.commandPath);
    assert.equal(byEnv.modsDir, stage.modsDir);

    // 3. Default vendor/lgsvr/language_server.exe path under packageRoot
    const fakePkgRoot = join(stage.root, 'fake-pkg');
    const defaultBinDir = join(fakePkgRoot, 'vendor', 'lgsvr');
    const defaultModsDir = join(defaultBinDir, 'lgsvr-mods');
    mkdirSync(defaultModsDir, { recursive: true });
    writeFileSync(join(defaultBinDir, 'language_server.exe'), MZ_STUB);
    writeFileSync(join(defaultBinDir, 'dbghelp.dll'), MZ_STUB);
    for (const modName of REQUIRED_MOD_NAMES) {
      writeFileSync(join(defaultModsDir, `${modName}.json`), makeModJson(modName), 'utf8');
    }

    assert.equal(
      resolveLanguageServerCommand(undefined, {}, fakePkgRoot),
      join(defaultBinDir, 'language_server.exe'),
    );
    const byDefault = assertDoorstopReady(undefined, {}, fakePkgRoot);
    assert.equal(byDefault.commandPath, join(defaultBinDir, 'language_server.exe'));
    assert.equal(byDefault.modsDir, defaultModsDir);

    // 4. Rejects non-MZ language_server.exe
    writeFileSync(stage.commandPath, Buffer.from('NOT-MZ'));
    assertMisconfigured(() => assertDoorstopReady({ command: stage.commandPath }, {}), /MZ/);

    // 5. Rejects symlink language_server.exe
    const realExe = join(stage.root, 'real-language_server.exe');
    writeFileSync(realExe, MZ_STUB);
    unlinkSync(stage.commandPath);
    createSymlinkPath(realExe, stage.commandPath, stage.dummyTargetDir);
    assertMisconfigured(() => assertDoorstopReady({ command: stage.commandPath }, {}), /symlink/i);
  } finally {
    stage.cleanup();
  }
});

test('symlink doorstop.log is rejected in both preflight and post-launch verification', () => {
  const stage = createValidStage();
  try {
    const realLog = join(stage.root, 'real-doorstop.log');
    writeFileSync(realLog, buildAllOkLines(4242), 'utf8');
    const logPath = join(stage.modsDir, 'doorstop.log');
    createSymlinkPath(realLog, logPath, stage.dummyTargetDir);

    assertMisconfigured(() => assertDoorstopPreflight(stage.binDir, {}), /symlink/i);
    assertMisconfigured(() => assertDoorstopLogApplied(stage.modsDir, 4242, 0), /symlink/i);
  } finally {
    stage.cleanup();
  }
});

test('assertDoorstopLogApplied enforces incremental offset and PID filtering', () => {
  const stage = createValidStage();
  try {
    const logPath = join(stage.modsDir, 'doorstop.log');
    const oldPid = 1001;
    const currentPid = 2002;

    // Prior launch left [ERROR] and 16 [OK] lines for oldPid
    const priorText =
      `[pid=${oldPid}] [ERROR] doorstop: stale error from previous process\r\n` +
      buildAllOkLines(oldPid);
    writeFileSync(logPath, priorText, 'utf8');

    const { modsDir, logStartOffset } = assertDoorstopPreflight(stage.binDir, {});
    assert.equal(logStartOffset, Buffer.byteLength(priorText, 'utf8'));

    // 1. No new bytes after logStartOffset -> fail-closed
    assertMisconfigured(
      () => assertDoorstopLogApplied(modsDir, currentPid, logStartOffset),
      /no incremental entries/,
    );

    // 2. Only oldPid wrote 16 [OK] after logStartOffset (currentPid missing) -> fail-closed
    appendFileSync(logPath, buildAllOkLines(oldPid), 'utf8');
    assertMisconfigured(
      () => assertDoorstopLogApplied(modsDir, currentPid, logStartOffset),
      /missing \[OK\]/,
    );

    // 3. Old PID [ERROR] after logStartOffset does NOT falsely fail currentPid when currentPid has all 16 [OK]
    appendFileSync(
      logPath,
      `[pid=${oldPid}] [ERROR] doorstop: unrelated old pid error\r\n` + buildAllOkLines(currentPid),
      'utf8',
    );
    assert.doesNotThrow(() => assertDoorstopLogApplied(modsDir, currentPid, logStartOffset));

    // 4. Current PID [ERROR] line -> fail-closed
    appendFileSync(
      logPath,
      `[pid=${currentPid}] [ERROR] no-tool-output-truncation: expected bytes mismatch\r\n`,
      'utf8',
    );
    assertMisconfigured(
      () => assertDoorstopLogApplied(modsDir, currentPid, logStartOffset),
      /\[ERROR\]/,
    );

    // 5. Truncated log (size < logStartOffset) -> fail-closed
    writeFileSync(logPath, 'short\r\n', 'utf8');
    assertMisconfigured(
      () => assertDoorstopLogApplied(modsDir, currentPid, logStartOffset),
      /truncated/i,
    );
  } finally {
    stage.cleanup();
  }
});
