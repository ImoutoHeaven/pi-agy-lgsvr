#!/usr/bin/env node
import { execFileSync } from 'node:child_process'
import { mkdirSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const __dirname = dirname(fileURLToPath(import.meta.url))
const root = resolve(__dirname, '..')
const srcDir = join(root, 'src')

export function resolveGcc(env = process.env) {
  const ccOverride = env.CC?.trim()
  if (ccOverride) {
    execFileSync(ccOverride, ['--version'], { stdio: 'ignore' })
    return ccOverride
  }
  for (const cmd of ['x86_64-w64-mingw32-gcc', 'gcc']) {
    try {
      execFileSync(cmd, ['--version'], { stdio: 'ignore' })
      return cmd
    } catch {
      // Try next candidate.
    }
  }
  throw new Error('Could not find MinGW-w64 gcc (tried CC, x86_64-w64-mingw32-gcc, gcc)')
}

export function resolvePython() {
  const candidates = process.platform === 'win32' ? ['python', 'python3'] : ['python3', 'python']
  for (const cmd of candidates) {
    try {
      execFileSync(cmd, ['--version'], { stdio: 'ignore' })
      return cmd
    } catch {
      // Try next candidate.
    }
  }
  throw new Error('Could not find Python 3 (tried python3, python)')
}

function parseArgs(argv) {
  let outDir = join(root, 'build')
  let runTests = false
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]
    if (arg === '--test') {
      runTests = true
    } else if (arg === '--out') {
      if (i + 1 >= argv.length || !argv[i + 1] || argv[i + 1].startsWith('-')) {
        throw new Error('Missing value for --out')
      }
      outDir = resolve(argv[++i])
    } else if (arg === '--help' || arg === '-h') {
      console.log('Usage: node doorstop/scripts/build.mjs [--out <dir>] [--test]')
      process.exit(0)
    } else {
      throw new Error(`Unknown argument: ${arg}`)
    }
  }
  return { outDir, runTests }
}

function main() {
  const { outDir, runTests } = parseArgs(process.argv.slice(2))

  if (runTests) {
    execFileSync(process.execPath, [join(__dirname, 'test.mjs')], { stdio: 'inherit' })
    return
  }

  mkdirSync(outDir, { recursive: true })
  const defPath = join(outDir, 'dbghelp_fwd.def')
  const outDll = join(outDir, 'dbghelp.dll')
  const gcc = resolveGcc()
  const python = resolvePython()

  console.log('[build:doorstop] Generating export forwarders...')
  execFileSync(python, [join(__dirname, 'gen_def.py'), defPath], {
    stdio: 'inherit',
  })

  console.log(`[build:doorstop] Compiling dbghelp.dll with ${gcc}...`)
  execFileSync(
    gcc,
    [
      '-std=c11',
      '-shared',
      '-O2',
      '-Wall',
      '-Wextra',
      '-Werror',
      '-I',
      srcDir,
      join(srcDir, 'dllmain.c'),
      join(srcDir, 'pclntab.c'),
      join(srcDir, 'mod_loader.c'),
      defPath,
      '-o',
      outDll,
      '-Wl,--enable-stdcall-fixup',
    ],
    { stdio: 'inherit' },
  )

  console.log(`[build:doorstop] Built ${outDll}`)
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main()
}
