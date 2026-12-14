#!/usr/bin/env node
import { execFileSync } from 'node:child_process'
import { createHash } from 'node:crypto'
import {
  chmodSync,
  copyFileSync,
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  realpathSync,
  renameSync,
  rmdirSync,
  rmSync,
  statSync,
} from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import {
  assertDoorstopModsDir,
  assertDoorstopPreflight,
  assertNoSymlinkAncestors,
} from '../src/doorstop.ts'
import { REQUIRED_MOD_NAMES } from '../src/types.ts'

const __dirname = dirname(fileURLToPath(import.meta.url))
const repoRoot = resolve(__dirname, '..')

const REQUIRED_MOD_FILES = REQUIRED_MOD_NAMES.map((name) => `${name}.json`)

const USAGE = [
  'Usage: node scripts/pin-lgsvr.mjs --source <language_server.exe> [--dest <dir>] [--dll <dbghelp.dll>]',
  '       node scripts/pin-lgsvr.mjs --check [--dest <dir>]',
  '',
  'Options:',
  '  --source <path>  Path to official language_server.exe to pin (non-symlink PE64 binary)',
  '  --dest <dir>     Controlled destination directory (default: vendor/lgsvr)',
  '  --dll <path>     Path to prebuilt dbghelp.dll (default: builds doorstop/build/dbghelp.dll if missing/stale)',
  '  --check          Verify an already-pinned destination directory without modifying files',
  '  -h, --help       Show this help message and exit',
].join('\n')

function parseArgs(argv) {
  const opts = { source: '', dest: '', dll: '', check: false, help: false }
  if (argv.length === 0) {
    opts.help = true
    return opts
  }
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]
    if (arg === '--help' || arg === '-h') {
      opts.help = true
    } else if (arg === '--check') {
      opts.check = true
    } else if (arg === '--source') {
      if (i + 1 >= argv.length || !argv[i + 1] || argv[i + 1].startsWith('-')) {
        throw new Error(`Missing value for --source\n${USAGE}`)
      }
      opts.source = argv[++i]
    } else if (arg === '--dest') {
      if (i + 1 >= argv.length || !argv[i + 1] || argv[i + 1].startsWith('-')) {
        throw new Error(`Missing value for --dest\n${USAGE}`)
      }
      opts.dest = argv[++i]
    } else if (arg === '--dll') {
      if (i + 1 >= argv.length || !argv[i + 1] || argv[i + 1].startsWith('-')) {
        throw new Error(`Missing value for --dll\n${USAGE}`)
      }
      opts.dll = argv[++i]
    } else {
      throw new Error(`Unknown argument: ${arg}\n${USAGE}`)
    }
  }
  return opts
}

function assertRealDirOrMissing(targetPath, label) {
  const st = lstatSync(targetPath, { throwIfNoEntry: false })
  if (st === undefined) return
  if (st.isSymbolicLink() || !st.isDirectory()) {
    throw new Error(`Refusing to use symlink or non-directory ${label}: ${targetPath}`)
  }
}

function assertRealDir(targetPath, label) {
  assertNoSymlinkAncestors(targetPath, label)
  const st = lstatSync(targetPath, { throwIfNoEntry: false })
  if (st === undefined || st.isSymbolicLink() || !st.isDirectory()) {
    throw new Error(`Refusing to use missing, symlink, or non-directory ${label}: ${targetPath}`)
  }
}

function assertRealFile(targetPath, label) {
  assertNoSymlinkAncestors(targetPath, label)
  const st = lstatSync(targetPath, { throwIfNoEntry: false })
  if (st === undefined || st.isSymbolicLink() || !st.isFile()) {
    throw new Error(`Refusing to use missing, symlink, or non-regular ${label}: ${targetPath}`)
  }
  return st
}

function assertOwnedDestDirs(destDir, modsDestDir) {
  assertNoSymlinkAncestors(destDir, 'destination directory')
  assertNoSymlinkAncestors(modsDestDir, 'destination mods directory')
  assertRealDirOrMissing(destDir, 'destination directory')
  assertRealDirOrMissing(modsDestDir, 'destination mods directory')
}

function assertNotSameFile(srcPath, destPath, label) {
  if (!existsSync(destPath)) return
  const srcReal = realpathSync(srcPath)
  const destReal = realpathSync(destPath)
  const sameReal =
    process.platform === 'win32'
      ? srcReal.toLowerCase() === destReal.toLowerCase()
      : srcReal === destReal
  const srcStat = statSync(srcReal, { bigint: true })
  const destStat = statSync(destReal, { bigint: true })
  const sameInode =
    srcStat.ino !== 0n &&
    destStat.ino !== 0n &&
    srcStat.dev === destStat.dev &&
    srcStat.ino === destStat.ino
  if (sameReal || sameInode) {
    throw new Error(`Refusing to pin ${label} onto itself: ${srcPath} -> ${destPath}`)
  }
}

function assertValidPe64(filePath, label) {
  const data = readFileSync(filePath)
  if (data.length < 0x100 || data[0] !== 0x4d || data[1] !== 0x5a) {
    throw new Error(`Invalid PE header (missing MZ) for ${label}: ${filePath}`)
  }
  const eLfanew = data.readUInt32LE(0x3c)
  if (eLfanew < 0x40 || eLfanew + 26 > data.length) {
    throw new Error(`Invalid PE e_lfanew for ${label}: ${filePath}`)
  }
  if (
    data[eLfanew] !== 0x50 ||
    data[eLfanew + 1] !== 0x45 ||
    data[eLfanew + 2] !== 0x00 ||
    data[eLfanew + 3] !== 0x00
  ) {
    throw new Error(`Invalid PE signature for ${label}: ${filePath}`)
  }
  const magic = data.readUInt16LE(eLfanew + 24)
  if (magic !== 0x20b) {
    throw new Error(`Expected PE32+ (0x20b) for ${label}, got 0x${magic.toString(16)}: ${filePath}`)
  }
  const sha256 = createHash('sha256').update(data).digest('hex')
  return { size: data.length, sha256 }
}

function isDoorstopStale(dllPath) {
  if (!existsSync(dllPath)) return true
  const st = lstatSync(dllPath)
  if (st.isSymbolicLink() || !st.isFile()) return true
  const dllMtime = st.mtimeMs
  for (const dir of [join(repoRoot, 'doorstop', 'src'), join(repoRoot, 'doorstop', 'scripts')]) {
    for (const entry of readdirSync(dir)) {
      if (statSync(join(dir, entry)).mtimeMs > dllMtime) return true
    }
  }
  return false
}

function checkPinnedDir(destDir) {
  const modsDestDir = join(destDir, 'lgsvr-mods')
  const exeDest = join(destDir, 'language_server.exe')
  const dllDest = join(destDir, 'dbghelp.dll')

  assertOwnedDestDirs(destDir, modsDestDir)
  assertRealDir(destDir, 'pinned destination directory')
  assertRealFile(exeDest, 'pinned language_server.exe')
  assertRealFile(dllDest, 'pinned dbghelp.dll')
  assertDoorstopPreflight(destDir)
  assertDoorstopModsDir(modsDestDir, { exactSet: true })
  const exeInfo = assertValidPe64(exeDest, 'pinned language_server.exe')
  const dllInfo = assertValidPe64(dllDest, 'pinned dbghelp.dll')

  console.log(`[pin-lgsvr] Verified pinned layout: ${destDir}`)
  console.log(`[pin-lgsvr]   language_server.exe : ${exeInfo.size} bytes  sha256=${exeInfo.sha256}`)
  console.log(`[pin-lgsvr]   dbghelp.dll         : ${dllInfo.size} bytes  sha256=${dllInfo.sha256}`)
  console.log(
    `[pin-lgsvr]   lgsvr-mods (${REQUIRED_MOD_NAMES.length}/${REQUIRED_MOD_NAMES.length}) : ${REQUIRED_MOD_NAMES.join(', ')}`,
  )
}

export function runPinLgsvr(argv = process.argv.slice(2)) {
  const opts = parseArgs(argv)
  if (opts.help) {
    console.log(USAGE)
    return
  }

  const destDir = opts.dest ? resolve(opts.dest) : join(repoRoot, 'vendor', 'lgsvr')
  if (opts.check) {
    checkPinnedDir(destDir)
    return
  }

  if (!opts.source) {
    throw new Error(`Missing required --source <language_server.exe>\n${USAGE}`)
  }

  const modsSrcDir = join(repoRoot, 'lgsvr-mods')
  const modsDestDir = join(destDir, 'lgsvr-mods')
  const exeDest = join(destDir, 'language_server.exe')
  const dllDest = join(destDir, 'dbghelp.dll')

  assertOwnedDestDirs(destDir, modsDestDir)

  const sourceExe = resolve(opts.source)
  assertRealFile(sourceExe, 'source language_server.exe')
  assertNotSameFile(sourceExe, exeDest, 'language_server.exe')
  const exeInfo = assertValidPe64(sourceExe, 'source language_server.exe')

  const dllSrc = opts.dll ? resolve(opts.dll) : join(repoRoot, 'doorstop', 'build', 'dbghelp.dll')
  assertNoSymlinkAncestors(dllSrc, 'source dbghelp.dll')
  if (!opts.dll && isDoorstopStale(dllSrc)) {
    execFileSync(process.execPath, [join(repoRoot, 'doorstop', 'scripts', 'build.mjs')], {
      stdio: 'inherit',
    })
  }
  assertRealFile(dllSrc, 'source dbghelp.dll')
  assertNotSameFile(dllSrc, dllDest, 'dbghelp.dll')
  const dllInfo = assertValidPe64(dllSrc, 'source dbghelp.dll')

  assertDoorstopModsDir(modsSrcDir, { exactSet: true })
  const requiredModSet = new Set(REQUIRED_MOD_FILES)

  assertOwnedDestDirs(destDir, modsDestDir)
  mkdirSync(dirname(destDir), { recursive: true })
  assertOwnedDestDirs(destDir, modsDestDir)

  const stageDir = mkdtempSync(join(dirname(destDir), '.pin-lgsvr-stage-'))
  const stageExe = join(stageDir, 'language_server.exe')
  const stageDll = join(stageDir, 'dbghelp.dll')
  const stageModsDir = join(stageDir, 'lgsvr-mods')
  let preserveStageOnRollbackFailure = false

  try {
    mkdirSync(stageModsDir, { recursive: true })
    copyFileSync(sourceExe, stageExe)
    copyFileSync(dllSrc, stageDll)
    for (const fileName of REQUIRED_MOD_FILES) {
      copyFileSync(join(modsSrcDir, fileName), join(stageModsDir, fileName))
    }

    assertDoorstopPreflight(stageDir)
    assertDoorstopModsDir(stageModsDir, { exactSet: true })

    assertOwnedDestDirs(destDir, modsDestDir)
    const createdDestDir = lstatSync(destDir, { throwIfNoEntry: false }) === undefined
    const createdModsDir = lstatSync(modsDestDir, { throwIfNoEntry: false }) === undefined
    mkdirSync(modsDestDir, { recursive: true })
    assertRealDir(destDir, 'destination directory')
    assertRealDir(modsDestDir, 'destination mods directory')

    const backupDir = join(stageDir, '.backup')
    const backups = []
    const installed = []

    const backupTarget = (target, backup) => {
      const st = lstatSync(target, { throwIfNoEntry: false })
      if (st === undefined) return
      if (st.isSymbolicLink() || !st.isFile()) {
        throw new Error(`Refusing to overwrite symlink or non-regular target: ${target}`)
      }
      const mode = st.mode & 0o777
      if ((mode & 0o200) === 0) chmodSync(target, 0o644)
      try {
        mkdirSync(dirname(backup), { recursive: true })
        renameSync(target, backup)
      } catch (err) {
        if ((mode & 0o200) === 0) chmodSync(target, mode)
        throw err
      }
      backups.push({ target, backup, mode })
    }

    const commitFile = (src, target, backup, finalMode) => {
      backupTarget(target, backup)
      renameSync(src, target)
      installed.push(target)
      if (finalMode !== undefined) chmodSync(target, finalMode)
    }

    try {
      assertRealDir(destDir, 'destination directory')
      assertRealDir(modsDestDir, 'destination mods directory')
      commitFile(stageExe, exeDest, join(backupDir, 'language_server.exe'), 0o444)
      commitFile(stageDll, dllDest, join(backupDir, 'dbghelp.dll'))
      for (const fileName of REQUIRED_MOD_FILES) {
        commitFile(
          join(stageModsDir, fileName),
          join(modsDestDir, fileName),
          join(backupDir, 'lgsvr-mods', fileName),
        )
      }
      for (const entry of readdirSync(modsDestDir)) {
        if (entry.toLowerCase().endsWith('.json') && !requiredModSet.has(entry)) {
          const stalePath = join(modsDestDir, entry)
          const st = lstatSync(stalePath, { throwIfNoEntry: false })
          if (st === undefined) continue
          if (st.isSymbolicLink() || !st.isFile()) {
            throw new Error(`Refusing to leave symlink or non-regular stale mod file: ${stalePath}`)
          }
          backupTarget(stalePath, join(backupDir, 'lgsvr-mods', entry))
        }
      }
      assertDoorstopPreflight(destDir)
      assertDoorstopModsDir(modsDestDir, { exactSet: true })
    } catch (installErr) {
      const rollbackErrors = []
      const failedTargets = new Set()
      for (const target of installed.reverse()) {
        try {
          const st = lstatSync(target, { throwIfNoEntry: false })
          if (st?.isFile()) {
            if ((st.mode & 0o200) === 0) chmodSync(target, 0o644)
            rmSync(target, { force: true })
          }
        } catch (err) {
          failedTargets.add(target)
          rollbackErrors.push(`${target}: ${err instanceof Error ? err.message : String(err)}`)
        }
      }
      for (const { target, backup, mode } of backups.reverse()) {
        if (failedTargets.has(target)) continue
        try {
          renameSync(backup, target)
          chmodSync(target, mode)
        } catch (err) {
          rollbackErrors.push(
            `${target} (backup preserved at ${backup}): ${err instanceof Error ? err.message : String(err)}`,
          )
        }
      }
      if (rollbackErrors.length === 0) {
        if (
          createdModsDir &&
          lstatSync(modsDestDir, { throwIfNoEntry: false })?.isDirectory() &&
          readdirSync(modsDestDir).length === 0
        ) {
          rmdirSync(modsDestDir)
        }
        if (
          createdDestDir &&
          lstatSync(destDir, { throwIfNoEntry: false })?.isDirectory() &&
          readdirSync(destDir).length === 0
        ) {
          rmdirSync(destDir)
        }
        throw installErr
      }
      preserveStageOnRollbackFailure = true
      throw new Error(
        `Install failed (${installErr instanceof Error ? installErr.message : String(installErr)}) and rollback was incomplete; backups preserved in ${backupDir}:\n${rollbackErrors.join('\n')}`,
        { cause: installErr },
      )
    }
  } finally {
    if (!preserveStageOnRollbackFailure) {
      const st = lstatSync(stageExe, { throwIfNoEntry: false })
      if (st?.isFile() && (st.mode & 0o200) === 0) {
        chmodSync(stageExe, 0o644)
      }
      rmSync(stageDir, { recursive: true, force: true })
    }
  }

  console.log(`[pin-lgsvr] Pinned controlled layout -> ${destDir}`)
  console.log(`[pin-lgsvr]   language_server.exe : ${exeInfo.size} bytes  sha256=${exeInfo.sha256}`)
  console.log(`[pin-lgsvr]   dbghelp.dll         : ${dllInfo.size} bytes  sha256=${dllInfo.sha256}`)
  console.log(
    `[pin-lgsvr]   lgsvr-mods (${REQUIRED_MOD_NAMES.length}/${REQUIRED_MOD_NAMES.length}) : ${REQUIRED_MOD_NAMES.join(', ')}`,
  )
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  runPinLgsvr()
}
