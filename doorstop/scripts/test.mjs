#!/usr/bin/env node
import { execFileSync } from 'node:child_process'
import { mkdtempSync, readFileSync, realpathSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { assertDoorstopModsDir } from '../../src/doorstop.ts'
import { REQUIRED_MOD_NAMES } from '../../src/types.ts'
import { resolveGcc } from './build.mjs'

const __dirname = dirname(fileURLToPath(import.meta.url))
const doorstopRoot = resolve(__dirname, '..')
const repoRoot = resolve(doorstopRoot, '..')
const srcDir = join(doorstopRoot, 'src')
const modsDir = join(repoRoot, 'lgsvr-mods')

function verifyCuratedMods() {
  const modFiles = assertDoorstopModsDir(modsDir, { exactSet: true })
  const count = Object.keys(modFiles).length
  if (count !== REQUIRED_MOD_NAMES.length) {
    throw new Error(`Expected ${REQUIRED_MOD_NAMES.length} validated mods, got ${count}`)
  }

  const context1m = JSON.parse(readFileSync(modFiles['context-1m'], 'utf8'))
  if (!Array.isArray(context1m.patches) || context1m.patches.length !== 3) {
    throw new Error(
      `context-1m.json must contain exactly 3 verified patches, got ${context1m.patches?.length}`,
    )
  }

  const noTruncation = JSON.parse(readFileSync(modFiles['no-tool-output-truncation'], 'utf8'))
  if (!Array.isArray(noTruncation.patches) || noTruncation.patches.length !== 4) {
    throw new Error(
      `no-tool-output-truncation.json must contain exactly 4 verified patches, got ${noTruncation.patches?.length}`,
    )
  }
  for (const p of noTruncation.patches) {
    if (typeof p.symbol === 'string' && p.symbol.includes('newOutputTruncationDecoratorV2026_10')) {
      throw new Error(
        'no-tool-output-truncation.json must not include newOutputTruncationDecoratorV2026_10',
      )
    }
  }

  const noSonar = JSON.parse(readFileSync(modFiles['no-sonar-monitoring'], 'utf8'))
  if (!Array.isArray(noSonar.patches) || noSonar.patches.length !== 3) {
    throw new Error(
      `no-sonar-monitoring.json must contain exactly 3 verified patches, got ${noSonar.patches?.length}`,
    )
  }
  const sonarSymbols = noSonar.patches.map((p) => p.symbol)
  for (const requiredSuffix of [
    '(*PreToolEvaluator).EvaluateToolCall',
    '(*PostToolEvaluator).EvaluateToolResult',
    '(*PostInvocationEvaluator).EvaluateFinalResponse',
  ]) {
    if (!sonarSymbols.some((s) => typeof s === 'string' && s.endsWith(requiredSuffix))) {
      throw new Error(`no-sonar-monitoring.json missing required symbol suffix ${requiredSuffix}`)
    }
  }

  console.log(`[PASS] verify_curated_mods (${REQUIRED_MOD_NAMES.length} mods validated)`)
}

function main() {
  const gcc = resolveGcc()
  const tempRoot = mkdtempSync(join(realpathSync(tmpdir()), 'pi-agy-lgsvr-doorstop-test-'))
  try {
    const testExe = join(tempRoot, 'test_doorstop.exe')
    console.log(`[test:doorstop] Compiling C11 unit tests with ${gcc}...`)
    execFileSync(
      gcc,
      [
        '-std=c11',
        '-O2',
        '-Wall',
        '-Wextra',
        '-Werror',
        '-DDOORSTOP_TESTING',
        '-I',
        srcDir,
        join(doorstopRoot, 'tests', 'test_doorstop.c'),
        join(srcDir, 'dllmain.c'),
        join(srcDir, 'pclntab.c'),
        join(srcDir, 'mod_loader.c'),
        '-o',
        testExe,
      ],
      { stdio: 'inherit' },
    )

    console.log('[test:doorstop] Running C11 unit tests...')
    execFileSync(testExe, [modsDir], { stdio: 'inherit' })

    verifyCuratedMods()

    const buildOut = join(tempRoot, 'build')
    console.log('[test:doorstop] Verifying dbghelp.dll build via doorstop/scripts/build.mjs...')
    execFileSync(process.execPath, [join(__dirname, 'build.mjs'), '--out', buildOut], {
      stdio: 'inherit',
    })
    const builtDll = join(buildOut, 'dbghelp.dll')
    const dllBytes = readFileSync(builtDll)
    if (dllBytes.length < 4096 || dllBytes[0] !== 0x4d || dllBytes[1] !== 0x5a) {
      throw new Error(`Built dbghelp.dll is invalid PE (size=${dllBytes.length})`)
    }
    console.log(`[PASS] verify_dbghelp_dll_build (${dllBytes.length} bytes, valid MZ PE)`)
  } finally {
    rmSync(tempRoot, { recursive: true, force: true })
  }
}

main()
