import test from 'node:test';
import assert from 'node:assert/strict';
import {
  appendFileSync,
  cpSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  realpathSync,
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
  assertDoorstopModsDir,
  assertDoorstopPreflight,
  assertDoorstopReady,
  assertNoSymlinkAncestors,
  resolveLanguageServerCommand,
} from '../src/doorstop.ts';
import { LgsvrError, REQUIRED_MOD_NAMES } from '../src/types.ts';

const REPO_ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const REAL_TMP = realpathSync(tmpdir());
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
      pattern: '48 83 ec ??',
      patch_offset: -4,
      expected: '?? 83 ec ??',
      patch: '31 c0 c3 90',
      ...overrides,
    },
    null,
    2,
  );
}

function createValidStage() {
  const root = mkdtempSync(join(REAL_TMP, 'pi-agy-lgsvr-doorstop-'));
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
      (name, idx) =>
        `[pid=${pid}] [OK] ${name} (1 patch applied, first=0x${(0x1000 + idx).toString(16)})`,
    ).join('\r\n') + '\r\n'
  );
}

test('REQUIRED_MOD_NAMES has all 22 mods in lexicographical order including allow-midturn-fork, context-1m, no-default-prompt, no-fork-notice, no-sonar-monitoring, and parallel-mcp-tools', () => {
  assert.equal(REQUIRED_MOD_NAMES.length, 22);
  assert.equal(REQUIRED_MOD_NAMES[0], 'allow-midturn-fork');
  assert.ok(REQUIRED_MOD_NAMES.includes('context-1m'));
  assert.ok(REQUIRED_MOD_NAMES.includes('no-default-prompt'));
  assert.ok(REQUIRED_MOD_NAMES.includes('no-fork-notice'));
  assert.ok(REQUIRED_MOD_NAMES.includes('no-sonar-monitoring'));
  assert.ok(REQUIRED_MOD_NAMES.includes('parallel-mcp-tools'));
  const sorted = [...REQUIRED_MOD_NAMES].sort();
  assert.deepEqual([...REQUIRED_MOD_NAMES], sorted);
});

test('preflight passes on valid 22-mod staged layout and returns logStartOffset', () => {
  const stage = createValidStage();
  try {
    const res1 = assertDoorstopPreflight(stage.binDir, {});
    assert.equal(res1.modsDir, stage.modsDir);
    assert.equal(res1.logStartOffset, 0);
    assert.equal(Object.keys(res1.modFiles).length, REQUIRED_MOD_NAMES.length);

    const priorContent = '[pid=100] [OK] context-1m (6 patches applied, first=0x1000)\r\n';
    const logPath = join(stage.modsDir, 'doorstop.log');
    writeFileSync(logPath, priorContent, 'utf8');

    const res2 = assertDoorstopPreflight(stage.binDir, {});
    assert.equal(res2.modsDir, stage.modsDir);
    assert.equal(res2.logStartOffset, Buffer.byteLength(priorContent, 'utf8'));
  } finally {
    stage.cleanup();
  }
});

test('assertDoorstopModsDir validates all 22 real repo lgsvr-mods with exactSet: true and rejects extra .json only when exactSet is true', () => {
  const realModFiles = assertDoorstopModsDir(join(REPO_ROOT, 'lgsvr-mods'), { exactSet: true });
  assert.equal(Object.keys(realModFiles).length, REQUIRED_MOD_NAMES.length);
  assert.ok(realModFiles['allow-midturn-fork']);
  assert.ok(realModFiles['no-default-prompt']);
  assert.ok(realModFiles['no-fork-notice']);
  assert.ok(realModFiles['no-sonar-monitoring']);
  assert.ok(realModFiles['parallel-mcp-tools']);

  const stage = createValidStage();
  try {
    writeFileSync(join(stage.modsDir, 'doorstop.log'), '[pid=1] [OK] context-1m\n', 'utf8');
    // doorstop.log is allowed even with exactSet: true
    assert.equal(
      Object.keys(assertDoorstopModsDir(stage.modsDir, { exactSet: true })).length,
      REQUIRED_MOD_NAMES.length,
    );

    // Extra valid .json is allowed when exactSet is omitted/false, but rejected when exactSet: true
    writeFileSync(join(stage.modsDir, 'custom-extra.json'), makeModJson('custom-extra'), 'utf8');
    assert.equal(
      Object.keys(assertDoorstopModsDir(stage.modsDir)).length,
      REQUIRED_MOD_NAMES.length,
    );
    assertMisconfigured(
      () => assertDoorstopModsDir(stage.modsDir, { exactSet: true }),
      /extra mod JSON/i,
    );
  } finally {
    stage.cleanup();
  }
});

test('assertDoorstopModsDir enforces full C11 mod_loader.c schema, hex, wildcard, mode, int64, and size bounds', () => {
  const targetMod = 'context-1m';

  function withMutatedMod(rawContent, expectedPattern) {
    const stage = createValidStage();
    try {
      writeFileSync(join(stage.modsDir, `${targetMod}.json`), rawContent);
      assertMisconfigured(() => assertDoorstopModsDir(stage.modsDir), expectedPattern);
    } finally {
      stage.cleanup();
    }
  }

  // 1. Inline single-patch pattern schema with ?? in pattern/expected & negative patch_offset passes
  {
    const stage = createValidStage();
    try {
      writeFileSync(
        join(stage.modsDir, 'no-lazy-mcp.json'),
        makeInlineModJson('no-lazy-mcp'),
        'utf8',
      );
      assert.equal(Object.keys(assertDoorstopModsDir(stage.modsDir)).length, REQUIRED_MOD_NAMES.length);
    } finally {
      stage.cleanup();
    }
  }

  // 2. 8 patches accepted; 0 or 9 patches rejected
  {
    const stage = createValidStage();
    try {
      const eightPatches = Array.from({ length: 8 }, (_, idx) => ({
        symbol: `pkg/sym.F${idx}`,
        match_mode: 'offset',
        offset: idx,
        expected: '90 ??',
        patch: 'c3 90',
      }));
      writeFileSync(
        join(stage.modsDir, `${targetMod}.json`),
        makeModJson(targetMod, { patches: eightPatches }),
        'utf8',
      );
      assert.doesNotThrow(() => assertDoorstopModsDir(stage.modsDir));
    } finally {
      stage.cleanup();
    }
  }
  withMutatedMod(makeModJson(targetMod, { patches: [] }), /1\.\.8/);
  withMutatedMod(
    makeModJson(targetMod, {
      patches: Array.from({ length: 9 }, (_, i) => ({
        symbol: `pkg/sym.F${i}`,
        expected: '90',
        patch: 'c3',
      })),
    }),
    /1\.\.8/,
  );

  // 3. File size bounds: 0 bytes and 65537 bytes rejected; 65536 bytes accepted
  withMutatedMod(Buffer.alloc(0), /1\.\.65536/);
  {
    const base = makeModJson(targetMod);
    const pad65536 = base + ' '.repeat(65_536 - Buffer.byteLength(base, 'utf8'));
    assert.equal(Buffer.byteLength(pad65536, 'utf8'), 65_536);
    const stage = createValidStage();
    try {
      writeFileSync(join(stage.modsDir, `${targetMod}.json`), pad65536, 'utf8');
      assert.doesNotThrow(() => assertDoorstopModsDir(stage.modsDir));
    } finally {
      stage.cleanup();
    }
    withMutatedMod(pad65536 + ' ', /1\.\.65536/);
  }

  // 4. Name bounds (1..127 UTF-8 bytes, no < 0x20 control chars)
  withMutatedMod(makeModJson(''), /"name"/);
  withMutatedMod(makeModJson('a'.repeat(128)), /"name"/);
  withMutatedMod(makeModJson('bad\nname'), /"name"/);
  withMutatedMod(makeModJson('bad\tname'), /"name"/);

  // 5. Symbol bounds (1..511 UTF-8 bytes, no < 0x20 control chars)
  {
    const stage = createValidStage();
    try {
      writeFileSync(
        join(stage.modsDir, `${targetMod}.json`),
        makeModJson(targetMod, {
          patches: [{ symbol: 's'.repeat(511), expected: '90', patch: 'c3' }],
        }),
        'utf8',
      );
      assert.doesNotThrow(() => assertDoorstopModsDir(stage.modsDir));
    } finally {
      stage.cleanup();
    }
  }
  withMutatedMod(
    makeModJson(targetMod, {
      patches: [{ symbol: 's'.repeat(512), expected: '90', patch: 'c3' }],
    }),
    /"symbol"/,
  );
  withMutatedMod(
    makeModJson(targetMod, {
      patches: [{ symbol: 'pkg/bad\nsym', expected: '90', patch: 'c3' }],
    }),
    /"symbol"/,
  );

  // 6. Mixing patches array with ANY inline patch key rejected
  for (const inlineKey of [
    'symbol',
    'match_mode',
    'offset',
    'patch_offset',
    'pattern',
    'expected',
    'patch',
  ]) {
    withMutatedMod(
      makeModJson(targetMod, { [inlineKey]: inlineKey === 'offset' ? 0 : '90' }),
      /must not mix/i,
    );
  }

  // 7. Hex rules: ?? forbidden in patch, allowed in pattern & expected; 1..256 bytes; 2-nibble tokens
  withMutatedMod(
    makeModJson(targetMod, {
      patches: [{ symbol: 'pkg.F', expected: '90 90', patch: '90 ??' }],
    }),
    /"patch" hex/,
  );
  withMutatedMod(
    makeModJson(targetMod, {
      patches: [{ symbol: 'pkg.F', expected: '0x90', patch: 'c3' }],
    }),
    /"expected" hex/,
  );
  withMutatedMod(
    makeModJson(targetMod, {
      patches: [{ symbol: 'pkg.F', expected: '9', patch: 'c3' }],
    }),
    /"expected" hex/,
  );
  const hex256 = Array.from({ length: 256 }, () => '90').join(' ');
  const hex257 = Array.from({ length: 257 }, () => '90').join(' ');
  {
    const stage = createValidStage();
    try {
      writeFileSync(
        join(stage.modsDir, `${targetMod}.json`),
        makeModJson(targetMod, {
          patches: [{ symbol: 'pkg.F', expected: hex256, patch: hex256 }],
        }),
        'utf8',
      );
      assert.doesNotThrow(() => assertDoorstopModsDir(stage.modsDir));
    } finally {
      stage.cleanup();
    }
  }
  withMutatedMod(
    makeModJson(targetMod, {
      patches: [{ symbol: 'pkg.F', expected: hex256, patch: hex257 }],
    }),
    /"patch" hex/,
  );
  withMutatedMod(
    makeModJson(targetMod, {
      patches: [{ symbol: 'pkg.F', match_mode: 'pattern', pattern: hex257, patch: 'c3' }],
    }),
    /"pattern" hex/,
  );

  // 8. match_mode exclusivity and signed 64-bit integer offset / patch_offset bounds
  withMutatedMod(
    makeModJson(targetMod, {
      patches: [{ symbol: 'pkg.F', match_mode: 'regex', expected: '90', patch: 'c3' }],
    }),
    /"match_mode"/,
  );
  // offset mode missing expected
  withMutatedMod(
    makeModJson(targetMod, {
      patches: [{ symbol: 'pkg.F', match_mode: 'offset', offset: 0, patch: 'c3' }],
    }),
    /requires "expected"/,
  );
  // offset mode with pattern or patch_offset
  withMutatedMod(
    makeModJson(targetMod, {
      patches: [{ symbol: 'pkg.F', expected: '90', pattern: '90', patch: 'c3' }],
    }),
    /cannot specify "pattern" or "patch_offset"/,
  );
  withMutatedMod(
    makeModJson(targetMod, {
      patches: [{ symbol: 'pkg.F', expected: '90', patch_offset: 0, patch: 'c3' }],
    }),
    /cannot specify "pattern" or "patch_offset"/,
  );
  // pattern mode missing pattern or with offset
  withMutatedMod(
    makeModJson(targetMod, {
      patches: [{ symbol: 'pkg.F', match_mode: 'pattern', patch: 'c3' }],
    }),
    /requires "pattern"/,
  );
  withMutatedMod(
    makeModJson(targetMod, {
      patches: [{ symbol: 'pkg.F', match_mode: 'pattern', pattern: '90', offset: 0, patch: 'c3' }],
    }),
    /cannot specify "offset"/,
  );
  // int64 bounds: -INT64_MAX (-9223372036854775807) & +INT64_MAX (9223372036854775807) accepted;
  // INT64_MIN (-9223372036854775808), INT64_MAX+1 (9223372036854775808), and float 1.5 rejected (matching mod_loader.c:218)
  {
    const stage = createValidStage();
    try {
      const validMaxInt64 = `{"name":"${targetMod}","enabled":true,"patches":[{"symbol":"pkg.F","match_mode":"pattern","pattern":"90","patch_offset":9223372036854775807,"patch":"c3"},{"symbol":"pkg.G","match_mode":"pattern","pattern":"90","patch_offset":-9223372036854775807,"patch":"c3"}]}`;
      writeFileSync(join(stage.modsDir, `${targetMod}.json`), validMaxInt64, 'utf8');
      assert.doesNotThrow(() => assertDoorstopModsDir(stage.modsDir));
    } finally {
      stage.cleanup();
    }
  }
  withMutatedMod(
    `{"name":"${targetMod}","enabled":true,"patches":[{"symbol":"pkg.F","match_mode":"pattern","pattern":"90","patch_offset":9223372036854775808,"patch":"c3"}]}`,
    /"patch_offset"/,
  );
  withMutatedMod(
    `{"name":"${targetMod}","enabled":true,"patches":[{"symbol":"pkg.F","match_mode":"pattern","pattern":"90","patch_offset":-9223372036854775808,"patch":"c3"}]}`,
    /"patch_offset"/,
  );
  withMutatedMod(
    `{"name":"${targetMod}","enabled":true,"patches":[{"symbol":"pkg.F","match_mode":"offset","expected":"90","offset":1.5,"patch":"c3"}]}`,
    /"offset"/,
  );

  // 9. C11 lexical & structural parity: \uXXXX escapes, duplicate object keys, >63-byte keys, and >16 nesting depth
  withMutatedMod(
    `{"name":"context\\u002d1m","enabled":true,"patches":[{"symbol":"pkg.F","expected":"90","patch":"c3"}]}`,
    /unsupported "\\u" string escape/i,
  );
  withMutatedMod(
    `{"name":"${targetMod}","enabled":true,"note":"unicode \\u0041","patches":[{"symbol":"pkg.F","expected":"90","patch":"c3"}]}`,
    /unsupported "\\u" string escape/i,
  );
  withMutatedMod(
    `{"name":"${targetMod}","enabled":true,"enabled":true,"patches":[{"symbol":"pkg.F","expected":"90","patch":"c3"}]}`,
    /duplicate object key "enabled"/i,
  );
  withMutatedMod(
    `{"name":"${targetMod}","enabled":true,"patches":[{"symbol":"pkg.F","symbol":"pkg.G","expected":"90","patch":"c3"}]}`,
    /duplicate object key "symbol"/i,
  );

  // 63-byte key accepted; 64-byte key rejected (char key[64] in mod_loader.c)
  {
    const stage = createValidStage();
    try {
      const key63 = 'k'.repeat(63);
      writeFileSync(
        join(stage.modsDir, `${targetMod}.json`),
        makeModJson(targetMod, { [key63]: 'ok' }),
        'utf8',
      );
      assert.doesNotThrow(() => assertDoorstopModsDir(stage.modsDir));
    } finally {
      stage.cleanup();
    }
  }
  withMutatedMod(makeModJson(targetMod, { ['k'.repeat(64)]: 'too-long' }), /63 UTF-8 bytes/);

  // Container nesting depth: 16 containers accepted (root '{' + 15 '['); 17 containers rejected (root '{' + 16 '[')
  {
    const stage = createValidStage();
    try {
      const nested15Arrays = '['.repeat(15) + '1' + ']'.repeat(15);
      const depth16Json = `{"name":"${targetMod}","enabled":true,"extra":${nested15Arrays},"patches":[{"symbol":"pkg.F","expected":"90","patch":"c3"}]}`;
      writeFileSync(join(stage.modsDir, `${targetMod}.json`), depth16Json, 'utf8');
      assert.doesNotThrow(() => assertDoorstopModsDir(stage.modsDir));
    } finally {
      stage.cleanup();
    }
  }
  {
    const nested16Arrays = '['.repeat(16) + '1' + ']'.repeat(16);
    const depth17Json = `{"name":"${targetMod}","enabled":true,"extra":${nested16Arrays},"patches":[{"symbol":"pkg.F","expected":"90","patch":"c3"}]}`;
    withMutatedMod(depth17Json, /max nesting depth \(16\)/i);
  }
});

test('assertDoorstopModsDir enforces dllmain.c MAX_MOD_FILES (128) total .json cap even when exactSet is omitted', () => {
  const stage = createValidStage();
  try {
    // 22 required + 106 extra = 128 total .json files -> accepted when exactSet is omitted
    const maxExtra = 128 - REQUIRED_MOD_NAMES.length;
    for (let i = 0; i < maxExtra; i++) {
      const extraName = `extra-mod-${i}`;
      writeFileSync(join(stage.modsDir, `${extraName}.json`), makeModJson(extraName), 'utf8');
    }
    assert.equal(Object.keys(assertDoorstopModsDir(stage.modsDir)).length, REQUIRED_MOD_NAMES.length);

    // 129th .json file -> rejected (> 128)
    writeFileSync(
      join(stage.modsDir, `extra-mod-${maxExtra}.json`),
      makeModJson(`extra-mod-${maxExtra}`),
      'utf8',
    );
    assertMisconfigured(() => assertDoorstopModsDir(stage.modsDir), /129 > 128/);
  } finally {
    stage.cleanup();
  }
});

test('rejects symlinked ancestor directories above binDir, modsDir, and language_server.exe', () => {
  const stage = createValidStage();
  try {
    const symlinkParent = join(stage.root, 'symlink-parent');
    createDirSymlink(stage.binDir, symlinkParent);

    assertMisconfigured(
      () => assertNoSymlinkAncestors(join(symlinkParent, 'lgsvr-mods')),
      /symlink ancestor/i,
    );
    assertMisconfigured(
      () => assertDoorstopModsDir(join(symlinkParent, 'lgsvr-mods')),
      /symlink ancestor/i,
    );
    assertMisconfigured(() => assertDoorstopPreflight(symlinkParent, {}), /symlink/i);
    assertMisconfigured(
      () => assertDoorstopReady({ command: join(symlinkParent, 'language_server.exe') }, {}),
      /symlink ancestor/i,
    );
  } finally {
    stage.cleanup();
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
  {
    const stage = createValidStage();
    try {
      unlinkSync(join(stage.binDir, 'dbghelp.dll'));
      assertMisconfigured(() => assertDoorstopPreflight(stage.binDir, {}), /dbghelp\.dll/);
    } finally {
      stage.cleanup();
    }
  }

  {
    const stage = createValidStage();
    try {
      writeFileSync(join(stage.binDir, 'dbghelp.dll'), Buffer.from('PK\x03\x04not-a-pe'));
      assertMisconfigured(() => assertDoorstopPreflight(stage.binDir, {}), /MZ/);
    } finally {
      stage.cleanup();
    }
  }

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
  {
    const stage = createValidStage();
    try {
      rmSync(stage.modsDir, { recursive: true, force: true });
      assertMisconfigured(() => assertDoorstopPreflight(stage.binDir, {}), /lgsvr-mods/);
    } finally {
      stage.cleanup();
    }
  }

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

  // Missing context-1m.json
  {
    const stage = createValidStage();
    try {
      unlinkSync(join(stage.modsDir, 'context-1m.json'));
      assertMisconfigured(() => assertDoorstopPreflight(stage.binDir, {}), /context-1m/);
    } finally {
      stage.cleanup();
    }
  }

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

  {
    const stage = createValidStage();
    try {
      writeFileSync(join(stage.modsDir, 'corrupt.json'), '{not valid json', 'utf8');
      assertMisconfigured(() => assertDoorstopPreflight(stage.binDir, {}), /Invalid JSON/);
    } finally {
      stage.cleanup();
    }
  }

  // Real 22 mods directory copy passes full preflight
  {
    const root = mkdtempSync(join(REAL_TMP, 'pi-agy-lgsvr-real-mods-'));
    try {
      const binDir = join(root, 'bin');
      mkdirSync(binDir, { recursive: true });
      writeFileSync(join(binDir, 'dbghelp.dll'), MZ_STUB);
      cpSync(join(REPO_ROOT, 'lgsvr-mods'), join(binDir, 'lgsvr-mods'), { recursive: true });

      const res = assertDoorstopPreflight(binDir, {});
      assert.equal(Object.keys(res.modFiles).length, REQUIRED_MOD_NAMES.length);
      assert.equal(res.logStartOffset, 0);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  }
});

test('assertDoorstopReady resolves config.command, PI_AGY_LGSVR_COMMAND, default path, and rejects symlink/non-MZ exe', () => {
  const stage = createValidStage();
  try {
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

    const byEnv = assertDoorstopReady(
      undefined,
      { pi_agy_lgsvr_command: stage.commandPath },
      stage.root,
    );
    assert.equal(byEnv.commandPath, stage.commandPath);
    assert.equal(byEnv.modsDir, stage.modsDir);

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

    writeFileSync(stage.commandPath, Buffer.from('NOT-MZ'));
    assertMisconfigured(() => assertDoorstopReady({ command: stage.commandPath }, {}), /MZ/);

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

test('assertDoorstopLogApplied enforces incremental offset, PID filtering, and all 22 mods', () => {
  const stage = createValidStage();
  try {
    const logPath = join(stage.modsDir, 'doorstop.log');
    const oldPid = 1001;
    const currentPid = 2002;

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

    // 2. Only 21 of 22 mods logged (missing context-1m) -> fail-closed
    const missingContext1m =
      REQUIRED_MOD_NAMES.filter((name) => name !== 'context-1m')
        .map((name) => `[pid=${currentPid}] [OK] ${name} (1 patch applied, first=0x1000)`)
        .join('\r\n') + '\r\n';
    appendFileSync(logPath, missingContext1m, 'utf8');
    assertMisconfigured(
      () => assertDoorstopLogApplied(modsDir, currentPid, logStartOffset),
      /missing \[OK\].*context-1m/,
    );

    // 3. Old PID [ERROR] after logStartOffset does NOT fail currentPid once context-1m [OK] arrives
    appendFileSync(
      logPath,
      `[pid=${oldPid}] [ERROR] doorstop: unrelated old pid error\r\n` +
        `[pid=${currentPid}] [OK] context-1m (6 patches applied, first=0x2000)\r\n`,
      'utf8',
    );
    assert.doesNotThrow(() => assertDoorstopLogApplied(modsDir, currentPid, logStartOffset));

    // 4. Current PID [ERROR] line -> fail-closed
    appendFileSync(
      logPath,
      `[pid=${currentPid}] [ERROR] context-1m: pattern match count=0\r\n`,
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
