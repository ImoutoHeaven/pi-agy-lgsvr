#!/usr/bin/env node
import { execFileSync } from 'node:child_process'
import { lstatSync, mkdtempSync, readdirSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { resolveGcc } from './build.mjs'

const __dirname = dirname(fileURLToPath(import.meta.url))
const doorstopRoot = resolve(__dirname, '..')
const repoRoot = resolve(doorstopRoot, '..')
const srcDir = join(doorstopRoot, 'src')
const modsDir = join(repoRoot, 'lgsvr-mods')

const REQUIRED_MOD_FILES = [
  'no-builtin-tools.json',
  'no-checkpoint.json',
  'no-customization-truncation.json',
  'no-dynamic-reminders.json',
  'no-lazy-mcp.json',
  'no-mcp-desc-prefix.json',
  'no-mcp-prefix.json',
  'no-mcp-timeout.json',
  'no-restart-notice.json',
  'no-retry-notices.json',
  'no-settings-change.json',
  'no-step-truncation.json',
  'no-tool-output-truncation.json',
  'no-tool-summary.json',
  'no-tool-timestamp.json',
  'pre-stream-api-retry.json',
]

function verifyCuratedMods() {
  const entries = readdirSync(modsDir).sort()
  if (entries.length !== REQUIRED_MOD_FILES.length) {
    throw new Error(
      `Expected exactly ${REQUIRED_MOD_FILES.length} files in lgsvr-mods/, found ${entries.length}: ${entries.join(', ')}`,
    )
  }
  for (let i = 0; i < REQUIRED_MOD_FILES.length; i++) {
    if (entries[i] !== REQUIRED_MOD_FILES[i]) {
      throw new Error(`Mod file mismatch at index ${i}: expected ${REQUIRED_MOD_FILES[i]}, got ${entries[i]}`)
    }
    const fullPath = join(modsDir, entries[i])
    const st = lstatSync(fullPath)
    if (st.isSymbolicLink() || !st.isFile()) {
      throw new Error(`Mod file must be a regular non-symlink file: ${fullPath}`)
    }
    const parsed = JSON.parse(readFileSync(fullPath, 'utf8'))
    const expectedName = entries[i].replace(/\.json$/, '')
    if (parsed.name !== expectedName) {
      throw new Error(`Mod name mismatch in ${entries[i]}: expected "${expectedName}", got "${parsed.name}"`)
    }
    if (parsed.enabled !== true) {
      throw new Error(`Mod ${entries[i]} must have enabled: true`)
    }
    const hasPatchesArray = Array.isArray(parsed.patches) && parsed.patches.length > 0
    const hasInlinePatch = typeof parsed.symbol === 'string' && typeof parsed.patch === 'string'
    if (!hasPatchesArray && !hasInlinePatch) {
      throw new Error(`Mod ${entries[i]} must define non-empty patches`)
    }
    if (entries[i] === 'no-tool-output-truncation.json') {
      if (!Array.isArray(parsed.patches) || parsed.patches.length !== 4) {
        throw new Error(
          `no-tool-output-truncation.json must contain exactly 4 verified patches, got ${parsed.patches?.length}`,
        )
      }
      for (const p of parsed.patches) {
        if (typeof p.symbol === 'string' && p.symbol.includes('newOutputTruncationDecoratorV2026_10')) {
          throw new Error('no-tool-output-truncation.json must not include newOutputTruncationDecoratorV2026_10')
        }
      }
    }
  }
  console.log(`[PASS] verify_curated_mods (${REQUIRED_MOD_FILES.length} mods validated)`)
}

function main() {
  const gcc = resolveGcc()
  const tempRoot = mkdtempSync(join(tmpdir(), 'pi-agy-lgsvr-doorstop-test-'))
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
