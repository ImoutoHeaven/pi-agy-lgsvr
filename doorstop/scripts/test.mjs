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

const CURATED_MOD_CHECKS = [
  {
    name: 'allow-midturn-fork',
    patchCount: 1,
    requiredSymbolSuffixes: ['fork.requireForkAtTurnBoundary'],
  },
  {
    name: 'context-1m',
    patchCount: 6,
    requiredSymbolSuffixes: [
      'model_config.ModelDetailsToModelInfo',
      'utils.GetCheckpointConfig',
      'config.applyCheckpointExperimentOverride',
      '(*TrajectoryChatConverter).TrajectoryToChatMessages',
      'serializers.DefaultSerializer.serialize',
      'serializers.DefaultSerializer.finalizeMCDI',
    ],
  },
  {
    name: 'no-fork-notice',
    patchCount: 1,
    requiredSymbolSuffixes: ['(*CascadeManager).appendForkNotice'],
  },
  {
    name: 'no-tool-output-truncation',
    patchCount: 5,
    requiredSymbolSuffixes: [
      'tooldecorators.NewOutputTruncationDecorator',
      'tooldecorators.NewOutputTruncationDecoratorV202610',
      'tools.newMcpToolRunner',
      'handlers.(*McpHandler).Handle',
      'tools.NewProviderTool',
    ],
  },
  {
    name: 'no-sonar-monitoring',
    patchCount: 3,
    requiredSymbolSuffixes: [
      '(*PreToolEvaluator).EvaluateToolCall',
      '(*PostToolEvaluator).EvaluateToolResult',
      '(*PostInvocationEvaluator).evaluateFinalResponse',
    ],
  },
  {
    name: 'parallel-mcp-tools',
    patchCount: 2,
    requiredSymbolSuffixes: [
      '(*mcpToolWrapper).CanRunConcurrently',
      '(*PreparedTurn).BuildRunInput',
    ],
  },
]

function verifyCuratedMods() {
  const modFiles = assertDoorstopModsDir(modsDir, { exactSet: true })
  const count = Object.keys(modFiles).length
  if (count !== REQUIRED_MOD_NAMES.length) {
    throw new Error(`Expected ${REQUIRED_MOD_NAMES.length} validated mods, got ${count}`)
  }

  for (const check of CURATED_MOD_CHECKS) {
    const mod = JSON.parse(readFileSync(modFiles[check.name], 'utf8'))
    const patches = Array.isArray(mod.patches) ? mod.patches : [mod]
    if (patches.length !== check.patchCount) {
      throw new Error(
        `${check.name}.json must contain exactly ${check.patchCount} verified patches, got ${patches.length}`,
      )
    }
    const symbols = patches.map((p) => p.symbol)
    for (const requiredSuffix of check.requiredSymbolSuffixes ?? []) {
      if (!symbols.some((s) => typeof s === 'string' && s.endsWith(requiredSuffix))) {
        throw new Error(`${check.name}.json missing required symbol suffix ${requiredSuffix}`)
      }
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
