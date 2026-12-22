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
import { homedir } from 'node:os'
import { delimiter, dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import {
  assertDoorstopModsDir,
  assertDoorstopPreflight,
  assertNoSymlinkAncestors,
} from '../src/doorstop.ts'
import { getEnvCaseInsensitive, REQUIRED_MOD_NAMES } from '../src/types.ts'

const __dirname = dirname(fileURLToPath(import.meta.url))
const repoRoot = resolve(__dirname, '..')
const DEFAULT_DLL_PATH = join(repoRoot, 'doorstop', 'build', 'dbghelp.dll')

const REQUIRED_MOD_FILES = REQUIRED_MOD_NAMES.map((name) => `${name}.json`)
const GO120_PCLNTAB_MAGIC = 0xfffffff1
const PCLNTAB_HEADER_SIZE = 72
const MAX_PCLNTAB_NFUNC = 2_000_000n
const RDATA_SECTION_NAME = Buffer.from('.rdata\0\0', 'latin1')
const TEXT_SECTION_NAME = Buffer.from('.text\0\0\0', 'latin1')

const USAGE = [
  'Usage: node scripts/pin-lgsvr.mjs [--source <language_server.exe>] [--dest <dir>] [--dll <dbghelp.dll>]',
  '       node scripts/pin-lgsvr.mjs --check [--dest <dir>]',
  '',
  'Options:',
  '  --source <path>  Path to official language_server.exe (optional; auto-discovered when omitted)',
  '  --dest <dir>     Controlled destination directory (default: vendor/lgsvr)',
  '  --dll <path>     Path to prebuilt dbghelp.dll (default: builds doorstop/build/dbghelp.dll if missing/stale)',
  '  --check          Verify an already-pinned destination directory and mod offsets without modifying files',
  '  -h, --help       Show this help message and exit',
].join('\n')

function parseArgs(argv) {
  const opts = { source: '', dest: '', dll: '', check: false, help: false }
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

function isSameFile(srcPath, destPath) {
  if (!existsSync(srcPath) || !existsSync(destPath)) return false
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
  return sameReal || sameInode
}

function assertNotSameFile(srcPath, destPath, label) {
  if (isSameFile(srcPath, destPath)) {
    throw new Error(`Refusing to pin ${label} onto itself: ${srcPath} -> ${destPath}`)
  }
}

function getEnvTrimmed(env, name) {
  return getEnvCaseInsensitive(env, name)?.trim() ?? ''
}

function collectAutoDiscoveryCandidates(env) {
  const candidates = []
  const seen = new Set()
  const add = (candidatePath) => {
    if (!candidatePath) return
    const resolved = resolve(candidatePath)
    const key = process.platform === 'win32' ? resolved.toLowerCase() : resolved
    if (seen.has(key)) return
    seen.add(key)
    candidates.push(resolved)
  }

  const addInstallRoot = (rootDir) => {
    if (!rootDir) return
    add(join(rootDir, 'resources', 'bin', 'language_server.exe'))
    add(
      join(
        rootDir,
        'resources',
        'app',
        'extensions',
        'antigravity',
        'bin',
        'language_server_windows_x64.exe',
      ),
    )
  }

  const localAppData = getEnvTrimmed(env, 'LOCALAPPDATA')
  const homeDir =
    getEnvTrimmed(env, 'USERPROFILE') ||
    getEnvTrimmed(env, 'HOME') ||
    (env === process.env ? homedir() : '')

  if (localAppData) {
    addInstallRoot(join(localAppData, 'Programs', 'antigravity'))
    addInstallRoot(join(localAppData, 'Programs', 'Antigravity'))
  }
  if (homeDir) {
    const derivedLocalAppData = join(homeDir, 'AppData', 'Local')
    addInstallRoot(join(derivedLocalAppData, 'Programs', 'antigravity'))
    addInstallRoot(join(derivedLocalAppData, 'Programs', 'Antigravity'))
  }

  for (const envVar of ['PROGRAMFILES', 'PROGRAMFILES(X86)']) {
    const programFiles = getEnvTrimmed(env, envVar)
    if (!programFiles) continue
    addInstallRoot(join(programFiles, 'Antigravity'))
    addInstallRoot(join(programFiles, 'antigravity'))
  }

  const pathEnv = getEnvTrimmed(env, 'PATH')
  if (pathEnv) {
    for (const rawEntry of pathEnv.split(delimiter)) {
      const entry = rawEntry.trim().replace(/^"+|"+$/g, '')
      if (!entry) continue
      add(join(entry, 'language_server.exe'))
      addInstallRoot(entry)
      addInstallRoot(dirname(entry))
    }
  }

  return candidates
}

function discoverLanguageServerSource(env = process.env, excludePath = undefined) {
  const candidates = collectAutoDiscoveryCandidates(env)
  for (const candidate of candidates) {
    try {
      assertNoSymlinkAncestors(candidate, 'discovered language_server.exe')
      const st = lstatSync(candidate, { throwIfNoEntry: false })
      if (st === undefined || st.isSymbolicLink() || !st.isFile()) {
        continue
      }
      if (excludePath && isSameFile(candidate, excludePath)) {
        continue
      }
      return candidate
    } catch {
      continue
    }
  }
  throw new Error(
    `Unable to locate language_server.exe automatically (checked ${candidates.length} standard/PATH location(s)). Pass --source <path> explicitly.\n${USAGE}`,
  )
}

function assertValidPe64Header(data, label, requireDoorstopBounds = false) {
  if (data.length < 0x100 || data[0] !== 0x4d || data[1] !== 0x5a) {
    throw new Error(`Invalid PE header (missing MZ) for ${label}`)
  }
  const eLfanew = data.readUInt32LE(0x3c)
  if (
    eLfanew < 0x40 ||
    (requireDoorstopBounds && eLfanew > 0x10000) ||
    eLfanew + 26 > data.length
  ) {
    throw new Error(`Invalid PE e_lfanew for ${label}`)
  }
  if (
    data[eLfanew] !== 0x50 ||
    data[eLfanew + 1] !== 0x45 ||
    data[eLfanew + 2] !== 0x00 ||
    data[eLfanew + 3] !== 0x00
  ) {
    throw new Error(`Invalid PE signature for ${label}`)
  }
  const magic = data.readUInt16LE(eLfanew + 24)
  if (magic !== 0x20b) {
    throw new Error(`Expected PE32+ (0x20b) for ${label}, got 0x${magic.toString(16)}`)
  }
  return eLfanew
}

function assertValidPe64(filePath, label) {
  const data = readFileSync(filePath)
  assertValidPe64Header(data, `${label}: ${filePath}`)
  const sha256 = createHash('sha256').update(data).digest('hex')
  return { size: data.length, sha256, data }
}

function parseHexPattern(hex, allowWildcards) {
  const tokens = hex.trim().split(/\s+/).filter(Boolean)
  if (tokens.length === 0) {
    throw new Error(`Empty hex byte sequence: ${hex}`)
  }
  const bytes = new Uint8Array(tokens.length)
  const mask = new Uint8Array(tokens.length)
  for (let i = 0; i < tokens.length; i++) {
    const tok = tokens[i]
    if (tok === '??') {
      if (!allowWildcards) {
        throw new Error(`Wildcard "??" is not allowed in concrete hex bytes: ${hex}`)
      }
      bytes[i] = 0
      mask[i] = 0
    } else if (/^[0-9a-fA-F]{2}$/.test(tok)) {
      bytes[i] = parseInt(tok, 16)
      mask[i] = 1
    } else {
      throw new Error(`Invalid hex token "${tok}" in byte sequence`)
    }
  }
  return { bytes, mask }
}

function matchBytesAt(buf, offset, pattern) {
  const { bytes, mask } = pattern
  for (let i = 0; i < bytes.length; i++) {
    if (mask[i] && buf[offset + i] !== bytes[i]) {
      return false
    }
  }
  return true
}

function findPatternMatches(buf, pattern) {
  const patLen = pattern.bytes.length
  if (patLen === 0 || patLen > buf.length) {
    return { count: 0, offset: 0 }
  }
  let count = 0
  let firstOffset = 0
  const limit = buf.length - patLen
  for (let i = 0; i <= limit; i++) {
    if (matchBytesAt(buf, i, pattern)) {
      if (count === 0) {
        firstOffset = i
      }
      count++
      if (count >= 2) {
        return { count, offset: firstOffset }
      }
    }
  }
  return { count, offset: firstOffset }
}

function parsePe64CodeAndRdata(peData, label) {
  const eLfanew = assertValidPe64Header(peData, label, true)
  const numSections = peData.readUInt16LE(eLfanew + 6)
  const optSize = peData.readUInt16LE(eLfanew + 20)
  if (optSize < 32 || eLfanew + 24 + optSize > peData.length) {
    throw new Error(`Truncated PE32+ optional header for ${label}`)
  }
  const imageBase = peData.readBigUInt64LE(eLfanew + 24 + 24)
  const secTableOff = eLfanew + 24 + optSize
  if (secTableOff + numSections * 40 > peData.length) {
    throw new Error(`Truncated PE32+ section table for ${label}`)
  }

  let rdata = null
  let text = null
  for (let i = 0; i < numSections; i++) {
    const s = secTableOff + i * 40
    const nameBuf = peData.subarray(s, s + 8)
    const isRdata = nameBuf.equals(RDATA_SECTION_NAME)
    const isText = nameBuf.equals(TEXT_SECTION_NAME)
    if (!isRdata && !isText) continue

    const vsize = peData.readUInt32LE(s + 8)
    const vaddr = peData.readUInt32LE(s + 12)
    const rsize = peData.readUInt32LE(s + 16)
    const roff = peData.readUInt32LE(s + 20)
    const memLen = vsize > 0 ? vsize : rsize
    if (roff > peData.length || rsize > peData.length - roff) {
      throw new Error(`Truncated ${isRdata ? '.rdata' : '.text'} section raw data in ${label}`)
    }
    const rawLen = Math.min(memLen, rsize)
    if (isRdata) {
      rdata = { vaddr, memLen, roff, rawLen }
    } else {
      text = { vaddr, memLen, roff, rawLen }
    }
  }

  if (!rdata || rdata.memLen === 0 || rdata.rawLen < PCLNTAB_HEADER_SIZE) {
    throw new Error(`Missing or truncated .rdata section in ${label}`)
  }
  if (!text || text.memLen === 0 || text.rawLen === 0) {
    throw new Error(`Missing or truncated .text section in ${label}`)
  }

  const textVaStart = imageBase + BigInt(text.vaddr)
  const textVaEnd = textVaStart + BigInt(text.memLen)
  const rdataBuf = peData.subarray(rdata.roff, rdata.roff + rdata.rawLen)
  const textRaw = peData.subarray(text.roff, text.roff + text.rawLen)
  return { rdataBuf, textRaw, textVaStart, textVaEnd }
}

function locateGoPclntab(rdataBuf, textVaStart, textVaEnd, label) {
  for (let off = 0; off + PCLNTAB_HEADER_SIZE <= rdataBuf.length; off += 8) {
    if (rdataBuf.readUInt32LE(off) !== GO120_PCLNTAB_MAGIC) continue
    if (
      rdataBuf[off + 4] !== 0 ||
      rdataBuf[off + 5] !== 0 ||
      rdataBuf[off + 6] !== 1 ||
      rdataBuf[off + 7] !== 8
    ) {
      continue
    }

    const rem = BigInt(rdataBuf.length - off)
    const nfunc = rdataBuf.readBigUInt64LE(off + 8)
    let textStart = rdataBuf.readBigUInt64LE(off + 24)
    const funcnameOff = rdataBuf.readBigUInt64LE(off + 32)
    const pclnOff = rdataBuf.readBigUInt64LE(off + 64)

    if (nfunc === 0n || nfunc > MAX_PCLNTAB_NFUNC) continue
    if (funcnameOff >= rem || pclnOff >= rem) continue
    if ((nfunc + 1n) * 8n > rem - pclnOff) continue

    if (textStart === 0n) {
      textStart = textVaStart
    } else if (textStart < textVaStart || textStart >= textVaEnd) {
      continue
    }

    const base = rdataBuf.subarray(off)
    return {
      nfunc: Number(nfunc),
      textStart,
      textVaStart,
      textVaEnd,
      funcnames: base.subarray(Number(funcnameOff)),
      functab: base.subarray(Number(pclnOff)),
    }
  }
  throw new Error(`Failed to locate Go 1.20+ pclntab in ${label}`)
}

function resolvePclntabSymbols(pclntab, symbolNames) {
  const resolved = new Map()
  const buckets = new Map()
  const seenSymbols = new Set()

  for (const sym of symbolNames) {
    if (!sym || seenSymbols.has(sym)) continue
    seenSymbols.add(sym)
    const buf = Buffer.from(sym, 'utf8')
    const firstByte = buf[0]
    let list = buckets.get(firstByte)
    if (!list) {
      list = []
      buckets.set(firstByte, list)
    }
    list.push({ sym, buf })
  }

  const { nfunc, textStart, textVaStart, textVaEnd, funcnames, functab } = pclntab
  const pclnMax = functab.length
  const funcnameMax = funcnames.length

  for (let i = 0; i < nfunc; i++) {
    const entryOff = functab.readUInt32LE(i * 8)
    const funcOff = functab.readUInt32LE(i * 8 + 4)
    if (funcOff + 8 > pclnMax) continue
    const nameOff = functab.readInt32LE(funcOff + 4)
    if (nameOff < 0 || nameOff >= funcnameMax) continue

    const list = buckets.get(funcnames[nameOff])
    if (!list) continue

    for (const { sym, buf } of list) {
      if (resolved.has(sym)) continue
      const endOff = nameOff + buf.length
      if (endOff >= funcnameMax || funcnames[endOff] !== 0) continue
      if (funcnames.compare(buf, 0, buf.length, nameOff, endOff) !== 0) continue

      const va = textStart + BigInt(entryOff)
      if (va < textVaStart || va >= textVaEnd) {
        resolved.set(sym, null)
        break
      }
      const nextEntryOff = functab.readUInt32LE((i + 1) * 8)
      let endVa = nextEntryOff > entryOff ? textStart + BigInt(nextEntryOff) : textVaEnd
      if (endVa > textVaEnd) {
        endVa = textVaEnd
      }
      if (endVa <= va) {
        resolved.set(sym, null)
        break
      }
      resolved.set(sym, { va, size: Number(endVa - va) })
      break
    }

    if (resolved.size === seenSymbols.size) {
      break
    }
  }

  return resolved
}

function verifyModsAgainstPe64(peData, modsDir, label) {
  const { rdataBuf, textRaw, textVaStart, textVaEnd } = parsePe64CodeAndRdata(peData, label)
  const pclntab = locateGoPclntab(rdataBuf, textVaStart, textVaEnd, label)

  const mods = []
  const symbolSet = new Set()
  for (const fileName of REQUIRED_MOD_FILES) {
    const spec = JSON.parse(readFileSync(join(modsDir, fileName), 'utf8'))
    if (spec.enabled === false) continue
    const patches = Array.isArray(spec.patches) ? spec.patches : [spec]
    mods.push({ name: spec.name, patches })
    for (const p of patches) {
      symbolSet.add(p.symbol)
    }
  }

  const resolvedSymbols = resolvePclntabSymbols(pclntab, symbolSet)
  const shadowFuncs = new Map()

  const getFunctionBytes = (sym, symInfo) => {
    const cached = shadowFuncs.get(sym)
    if (cached) return cached
    const funcRel = Number(symInfo.va - textVaStart)
    if (funcRel < 0 || funcRel >= textRaw.length) {
      return null
    }
    const copy = new Uint8Array(symInfo.size)
    const avail = Math.min(symInfo.size, textRaw.length - funcRel)
    copy.set(textRaw.subarray(funcRel, funcRel + avail), 0)
    shadowFuncs.set(sym, copy)
    return copy
  }

  const failures = []
  let verifiedPatches = 0

  for (const mod of mods) {
    const stagedWrites = []
    let modOk = true

    for (const patch of mod.patches) {
      const symInfo = resolvedSymbols.get(patch.symbol)
      if (!symInfo) {
        failures.push(`[${mod.name}] symbol not found: ${patch.symbol}`)
        modOk = false
        continue
      }

      const funcBuf = getFunctionBytes(patch.symbol, symInfo)
      if (!funcBuf) {
        failures.push(`[${mod.name}] symbol outside .text raw data: ${patch.symbol}`)
        modOk = false
        continue
      }

      const mode = patch.match_mode ?? 'offset'
      let uoff = 0
      if (mode === 'offset') {
        const off = patch.offset ?? 0
        if (!Number.isSafeInteger(off) || off < 0 || off >= funcBuf.length) {
          failures.push(`[${mod.name}] patch offset out of function bounds in ${patch.symbol}`)
          modOk = false
          continue
        }
        uoff = off
      } else {
        const pattern = parseHexPattern(patch.pattern, true)
        const { count, offset: matchOff } = findPatternMatches(funcBuf, pattern)
        if (count !== 1) {
          failures.push(
            `[${mod.name}] pattern match count=${count} (expected 1) in ${patch.symbol}`,
          )
          modOk = false
          continue
        }
        const patchOffset = patch.patch_offset ?? 0
        const resolvedOff = matchOff + patchOffset
        if (!Number.isSafeInteger(resolvedOff) || resolvedOff < 0 || resolvedOff >= funcBuf.length) {
          failures.push(`[${mod.name}] patch offset out of function bounds in ${patch.symbol}`)
          modOk = false
          continue
        }
        uoff = resolvedOff
      }

      const patchBytes = parseHexPattern(patch.patch, false).bytes
      if (patchBytes.length > funcBuf.length - uoff) {
        failures.push(`[${mod.name}] patch length exceeds function bounds in ${patch.symbol}`)
        modOk = false
        continue
      }

      if (patch.expected !== undefined) {
        const expected = parseHexPattern(patch.expected, true)
        if (
          expected.bytes.length > funcBuf.length - uoff ||
          !matchBytesAt(funcBuf, uoff, expected)
        ) {
          failures.push(
            `[${mod.name}] expected bytes mismatch at ${patch.symbol}+0x${uoff.toString(16)}`,
          )
          modOk = false
          continue
        }
      }

      const patchVa = symInfo.va + BigInt(uoff)
      if (
        patchVa < textVaStart ||
        patchVa >= textVaEnd ||
        BigInt(patchBytes.length) > textVaEnd - patchVa
      ) {
        failures.push(`[${mod.name}] patch VA outside .text in ${patch.symbol}`)
        modOk = false
        continue
      }

      stagedWrites.push({ funcBuf, uoff, patchBytes })
    }

    if (modOk) {
      for (const write of stagedWrites) {
        write.funcBuf.set(write.patchBytes, write.uoff)
      }
      verifiedPatches += stagedWrites.length
    }
  }

  if (failures.length > 0) {
    throw new Error(
      `Doorstop mod verification failed against ${label} (${failures.length} issue(s)):\n${failures.map((line) => `  - ${line}`).join('\n')}`,
    )
  }

  return { modCount: mods.length, patchCount: verifiedPatches }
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

function logPinSummary({ header, discoveredSource, exeInfo, dllInfo, matchInfo }) {
  console.log(header)
  if (discoveredSource) {
    console.log(`[pin-lgsvr]   discovered source   : ${discoveredSource}`)
  }
  console.log(`[pin-lgsvr]   language_server.exe : ${exeInfo.size} bytes  sha256=${exeInfo.sha256}`)
  console.log(`[pin-lgsvr]   dbghelp.dll         : ${dllInfo.size} bytes  sha256=${dllInfo.sha256}`)
  console.log(
    `[pin-lgsvr]   lgsvr-mods (${REQUIRED_MOD_NAMES.length}/${REQUIRED_MOD_NAMES.length}) : ${REQUIRED_MOD_NAMES.join(', ')}`,
  )
  console.log(
    `[pin-lgsvr]   doorstop match      : ${matchInfo.modCount}/${REQUIRED_MOD_NAMES.length} mods (${matchInfo.patchCount} patches verified against Go pclntab)`,
  )
}

function checkPinnedDir(destDir, env = process.env) {
  const modsDestDir = join(destDir, 'lgsvr-mods')
  const exeDest = join(destDir, 'language_server.exe')
  const dllDest = join(destDir, 'dbghelp.dll')

  assertOwnedDestDirs(destDir, modsDestDir)
  assertRealDir(destDir, 'pinned destination directory')
  assertRealFile(exeDest, 'pinned language_server.exe')
  assertRealFile(dllDest, 'pinned dbghelp.dll')
  assertDoorstopPreflight(destDir, env)
  assertDoorstopModsDir(modsDestDir, { exactSet: true })
  const exeInfo = assertValidPe64(exeDest, 'pinned language_server.exe')
  const matchInfo = verifyModsAgainstPe64(exeInfo.data, modsDestDir, exeDest)
  const dllInfo = assertValidPe64(dllDest, 'pinned dbghelp.dll')

  logPinSummary({
    header: `[pin-lgsvr] Verified pinned layout: ${destDir}`,
    exeInfo,
    dllInfo,
    matchInfo,
  })
}

export function runPinLgsvr(
  argv = process.argv.slice(2),
  env = process.env,
  { defaultDllPath = DEFAULT_DLL_PATH } = {},
) {
  const opts = parseArgs(argv)
  if (opts.help) {
    console.log(USAGE)
    return
  }

  const destDir = opts.dest ? resolve(opts.dest) : join(repoRoot, 'vendor', 'lgsvr')
  if (opts.check) {
    checkPinnedDir(destDir, env)
    return
  }

  const modsSrcDir = join(repoRoot, 'lgsvr-mods')
  const modsDestDir = join(destDir, 'lgsvr-mods')
  const exeDest = join(destDir, 'language_server.exe')
  const dllDest = join(destDir, 'dbghelp.dll')

  assertOwnedDestDirs(destDir, modsDestDir)

  const autoDiscovered = !opts.source
  const sourceExe = opts.source
    ? resolve(opts.source)
    : discoverLanguageServerSource(env, exeDest)
  assertRealFile(sourceExe, 'source language_server.exe')
  assertNotSameFile(sourceExe, exeDest, 'language_server.exe')
  const exeInfo = assertValidPe64(sourceExe, 'source language_server.exe')

  assertDoorstopModsDir(modsSrcDir, { exactSet: true })
  const matchInfo = verifyModsAgainstPe64(exeInfo.data, modsSrcDir, sourceExe)

  const dllSrc = opts.dll ? resolve(opts.dll) : resolve(defaultDllPath)
  assertNoSymlinkAncestors(dllSrc, 'source dbghelp.dll')
  if (!opts.dll && isDoorstopStale(dllSrc)) {
    execFileSync(
      process.execPath,
      [join(repoRoot, 'doorstop', 'scripts', 'build.mjs'), '--out', dirname(dllSrc)],
      { stdio: 'inherit' },
    )
  }
  assertRealFile(dllSrc, 'source dbghelp.dll')
  assertNotSameFile(dllSrc, dllDest, 'dbghelp.dll')
  const dllInfo = assertValidPe64(dllSrc, 'source dbghelp.dll')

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

    assertDoorstopPreflight(stageDir, env)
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
      assertDoorstopPreflight(destDir, env)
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

  logPinSummary({
    header: `[pin-lgsvr] Pinned controlled layout -> ${destDir}`,
    discoveredSource: autoDiscovered ? sourceExe : undefined,
    exeInfo,
    dllInfo,
    matchInfo,
  })
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  runPinLgsvr()
}
