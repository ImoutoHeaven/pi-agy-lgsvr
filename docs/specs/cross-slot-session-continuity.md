# Cross-Slot Session Continuity & Runtime Hardening Specification

## 1. Problem Statement, Goals & Scope

`pi-agy-lgsvr` coordinates concurrent runtimes on a single machine using persistent numbered home slots (`<rootHomeDir>` and `<rootHomeDir>/slots/slot-1..8`), each guarded by `<slotDir>/owner.lock` with its own `sessions.json` and `antigravity/conversations/<cascadeId>.db`. When a user closes one terminal and resumes or branches a session in another terminal that owns a different slot, the active `language_server.exe` cannot see the trajectory stored in the now-idle sibling slot and falls back to Step 6 (`StartCascade`) with full history replay.

Because `language_server.exe`'s `trajectorystore.(*Manager).LoadUnsafe` / `Exists` loads `<geminiDir>/antigravity/conversations/<cascadeId>.db` strictly on demand with zero negative caching, committing a trajectory's `.db` and `.db-wal` from an idle sibling slot into the active persistent slot makes it immediately available to the running server with zero restart.

### Goals

1. **Zero-Restart Cross-Slot Continuity**: Transparently discover and migrate matching session trajectories (two-pass ranked direct `sessionId` matches for Steps 3–4 and fork-anchor peer matches for Step 5) from idle sibling slots into the active persistent slot using a target-first two-phase commit with zero data-loss window.
2. **Zero Live-WAL Reads & Zero Split-Brain**: Acquire `<sourceSlotDir>/owner.lock` non-blocking before inspecting or migrating any sibling state, order target renames `.db-wal` before `.db`, commit target `sessions.json` before mutating the source slot, and then prune `<sourceSlotDir>/sessions.json` and remove source `.db`/`.db-wal`/`.db-shm`.
3. **Remediate 7 Pre-Existing L2/L3 Bugs**:
   - **Bug #1**: Reset in-memory session state on server restart across any slot/ephemeral boundary.
   - **Bug #2**: Anchor `quota-display.json` to `rootHomeDir` (with zero cold-start I/O) and flush pre-start mode updates on startup.
   - **Bug #3**: Reclaim stale empty/corrupt `owner.lock` files older than `RECLAIM_STALE_MS`.
   - **Bug #4**: Sweep orphaned `agy-lgsvr-cfg-*` directories after acquiring a persistent slot lock.
   - **Bug #5**: Validate/coerce `lastUsedAt` to a finite non-negative number and validate `cascadeId` via a shared `sessions.json` entry parser.
   - **Bug #6**: Clear `#sessionsLoadCorruptedHomeDir` on explicit full `resetSession()`.
   - **Bug #7**: Eliminate redundant RPC re-verification and disk writes on repeated Step 5 forks against non-resident persisted peers.

### Non-Goals & What Was Skipped (Ponytail `full`)

- **Cross-slot migration from live/locked sibling slots**: Skipped; reading a hot SQLite WAL risks corruption and split-brain across two active `language_server.exe` instances.
- **Migration into ephemeral fallback `--gemini_dir`**: Skipped; moving from a persistent slot into an ephemeral directory that is deleted on exit would destroy user trajectories, and copying would create split-brain duplicates.
- **Exposing `geminiDir` on `ServerHandle`**: Skipped; cross-slot migration is strictly gated on `persistentHomeDir`, so `ServerHandle` adds only `rootHomeDir?: string`.
- **Copying companion metadata (`annotations/<id>.pbtxt`, `brain/<id>/`, `presence/<id>.lock`, `conversation_summaries.db`)**: Skipped; `annotations/` and `brain/` are non-blocking for headless Cascade RPCs, and `presence/*.lock` / `conversation_summaries.db` are per-process runtime state that must never be copied.
- **Cross-slot `quota-display.json` legacy migration from `slots/slot-k/`**: Skipped; `quota-display.json` anchors directly to `rootHomeDir` with no legacy fallback shim.
- **Shared multi-tenant `language_server.exe` daemon or IPC broker**: Skipped; target-first idle-slot migration solves cross-terminal resume without daemon complexity.
- **Cross-slot longest-prefix competition when a local Step 5 fork candidate already succeeds**: Skipped; see §5 Shortcuts.

---

## 2. Locked Invariants & Axiomatic Decomposition

### Mandatory Repo Invariants

1. **Strict L0–L5 Lower-Triangular DAG**:
   - **L0**: `src/types.ts` (zero internal or external imports).
   - **L1**: `src/connect-client.ts`, `src/doorstop.ts`, `src/mcp-bridge.ts` (depend only on L0 + Node built-ins).
   - **L2**: `src/server-process.ts`, `src/catalog.ts`, `src/turn-coordinator.ts` (depend only on L0–L1 + Node built-ins).
   - **L3**: `src/runtime.ts` (depends only on L0–L2 + Node built-ins; zero `@earendil-works/*` imports).
   - **L4**: `src/pi-adapter.ts` (L0, L3, `@earendil-works/pi-ai`).
   - **L5**: `index.ts` (L0, L3, L4, `@earendil-works/pi-coding-agent`).
2. **Cascade RPC Only**: Zero ACP stdio JSON-RPC, zero `agy` CLI shelling, zero SQLite DB mutation/truncation (migration stages and renames intact SQLite files byte-for-byte without opening or editing SQLite pages).
3. **Doorstop-Only Production Runtime**: All 18 `lgsvr-mods/*.json` checks remain fail-closed; offline tests inject fakes solely via `@internal TestHostOverrides.startServer`.
4. **100% Offline Verification & TypeScript 7 Strictness**: `npm run check`, `npm run test:doorstop`, and `npm test` run offline with `erasableSyntaxOnly: true`, `verbatimModuleSyntax: true`, `strict: true`, `noUncheckedIndexedAccess: true`, and zero new npm dependencies.
5. **Trust-Boundary Fail-Closed Hygiene**: Reject ancestor and leaf symlinks on all managed paths, validate `cascadeId` before filesystem access, and redact secrets via L0 `redactSecrets`.

### Axiomatic Decomposition (FR -> DP Lower-Triangular Matrix)

| Functional Requirement (FR) | Design Parameter (DP) | Layer / File | Depends On |
|---|---|---|---|
| FR1: Expose root home alongside persistent slot on `ServerHandle` | DP1: Add `readonly rootHomeDir?: string` to `ServerHandle` | L0 `src/types.ts` | — |
| FR2: Reclaim dead/empty locks & sweep orphan config dirs | DP2: Stale-mtime check in `isStaleDeadExternalLock` (Bug #3) + `sweepOrphanedConfigDirsSync` in `prepareSpawnIsolation` (Bug #4) | L2 `src/server-process.ts` | — |
| FR3: Lock-safe sibling discovery & two-phase WAL-first trajectory commit/remove | DP3: Export `isSafeCascadeId`, `enumerateSiblingSlotDirs`, `withIdleSlotLock`, `stageAndCommitTrajectoryDb`, `removeTrajectoryDb` | L2 `src/server-process.ts` | DP2 |
| FR4: Durable state & preference integrity across restarts/slots | DP4: `#lastStartedSessionsHomeDir` reset (Bug #1), `rootHomeDir` quota preference + deferred flush + shared `EBUSY`-retrying atomic JSON writer (Bug #2), shared `sessions.json` parser with `lastUsedAt` coercion (Bug #5), full-reset corruption recovery (Bug #6), generation-scoped `#verifiedPersistedCascades` with LRU eviction pruning (Bug #7) | L3 `src/runtime.ts` | DP1 |
| FR5: Cross-slot session/peer recovery without restart | DP5: Two-pass ranked direct cross-slot migration before Step 3 & two-pass cross-slot peer migration on empty local Step 5 with target-first two-phase commit and `#verifySessionTrajectory` hydration | L3 `src/runtime.ts` | DP1, DP3, DP4 |

The design matrix is strictly lower-triangular (L0 -> L2 -> L3); L1, L4, and L5 require zero code changes.

---

## 3. Detailed Design

### 3.1 `ServerHandle` Topology (L0 `src/types.ts`, L2 `src/server-process.ts`)

Extend `ServerHandle` (`src/types.ts:249-256`) with only `rootHomeDir?: string`, keeping `persistentHomeDir?: string` intact and omitting `geminiDir`:

```ts
export interface ServerHandle {
  baseUrl: string;
  csrfToken: string;
  /** Resolved base isolated home containing `slots/` and `quota-display.json`. */
  readonly rootHomeDir?: string;
  /** Resolved --gemini_dir when backed by a persistent locked isolatedHome or slot; undefined when ephemeral or fake. */
  readonly persistentHomeDir?: string;
  onExit(cb: (code: number | null, signal: NodeJS.Signals | null) => void): void;
  dispose(): Promise<void>;
}
```

In `src/server-process.ts`:
- `SpawnIsolationSetup` carries `readonly rootHomeDir: string` (the resolved `resolvedHome` from `resolveCandidateIsolatedHome`).
- `startLanguageServer` populates `rootHomeDir: isolation.rootHomeDir` and `persistentHomeDir: isolation.persistentHomeDir` (when defined) on the returned `ServerHandle`.
- `rootHomeDir` is always populated by `startLanguageServer`, even when `--gemini_dir` falls back to `slot-1..8` or an ephemeral temp directory.

### 3.2 Idle-Slot Discovery, Transient Locking & Two-Phase WAL-Ordered Commit (L2 `src/server-process.ts`)

Export five minimal, synchronous primitives from `src/server-process.ts`:

#### A. `isSafeCascadeId(cascadeId: string): boolean`
- Matches `/^[A-Za-z0-9_-]+$/` (non-empty ASCII alphanumerics, underscore, hyphen; rejects `/`, `\`, `..`, `.`, `:`, NUL, whitespace, and control characters).

#### B. `enumerateSiblingSlotDirs(rootHomeDir: string, currentSlotDir: string): string[]`
- Resolves `root = resolve(rootHomeDir)` and `current = resolve(currentSlotDir)`.
- Validates `root` via `assertSafeExistingOrMissingDir(root, 'root isolatedHome')` (throws `LgsvrError('failed_precondition')` on symlink). Returns `[]` if `root` does not exist.
- Builds candidate list in deterministic order: `[root, join(root, 'slots', 'slot-1'), ..., join(root, 'slots', 'slot-8')]`.
- Checks `join(root, 'slots')` via `lstatSync(..., { throwIfNoEntry: false })`: if present and symlink or non-directory, omits all `slot-*` entries and logs via `reportError` (never follows symlinks).
- Excludes any candidate matching `current` via `samePath(candidate, current)` (case-insensitive `resolve()` comparison on `win32`, exact on POSIX).
- For each remaining candidate, inspects via `lstatSync(..., { throwIfNoEntry: false })` and includes only existing real non-symlink directories.

#### C. `withIdleSlotLock<T>(slotDir: string, fn: () => T): { acquired: true; value: T } | { acquired: false }`
- Validates `slotDir` via `assertSafeExistingDir(slotDir, 'sibling slot')` (fail-closed on symlink).
- Calls `acquireExclusiveOwnerLock(slotDir, process.pid)` (non-blocking, with existing `owner.lock.reclaim` dead-PID/stale-lock support).
- If `false`, returns `{ acquired: false }` immediately — live slots are never inspected or read.
- Executes synchronous `fn()` inside `try { return { acquired: true, value: fn() }; } finally { releaseOwnedLockSync(join(slotDir, 'owner.lock')); }`.
- `releaseOwnedLockSync` verifies `assertSafePathNoSymlinks` and `lstatSync` (regular non-symlink file) and calls `unlinkWithWindowsRetry(lockPath, 'owner.lock')` (reporting any residual busy error via `reportError`).
- Because `fn` is synchronous, the lock is held for milliseconds with zero async interleaving inside the same process.

#### D. Two-Phase Trajectory Primitives: `stageAndCommitTrajectoryDb` & `removeTrajectoryDb`

```ts
export type MigrateTrajectoryResult = 'migrated' | 'not_found' | 'target_exists';

export function stageAndCommitTrajectoryDb(params: {
  sourceSlotDir: string;
  targetHomeDir: string;
  cascadeId: string;
  overwriteExistingTarget?: boolean;
}): MigrateTrajectoryResult

export function removeTrajectoryDb(sourceSlotDir: string, cascadeId: string): void
```

Precondition: caller holds `sourceSlotDir/owner.lock` (via `withIdleSlotLock`) and already owns `targetHomeDir/owner.lock` (as the active persistent slot).

**`stageAndCommitTrajectoryDb` execution & invariants** (stages and commits into target WITHOUT deleting source):
1. **Validate inputs**:
   - If `!isSafeCascadeId(params.cascadeId)`, throw `LgsvrError('invalid_argument', ..., { retryable: false })`.
   - Resolve `sourceSlotDir` and `targetHomeDir`; if `samePath(sourceSlotDir, targetHomeDir)`, return `'target_exists'`.
   - Validate `sourceSlotDir/antigravity` and `sourceConvDir = join(sourceSlotDir, 'antigravity', 'conversations')` via `assertSafeExistingOrMissingDir`. If `sourceConvDir` does not exist, return `'not_found'`.
   - Validate `targetHomeDir/antigravity` and `targetConvDir = join(targetHomeDir, 'antigravity', 'conversations')` via `assertSafeExistingOrMissingDir`; create `targetConvDir` (`mkdirSync(..., { recursive: true, mode: 0o700 })`) and verify with `assertSafeExistingDir`.
2. **Inspect source and target files (symlink-safe)**:
   - `srcDb = join(sourceConvDir, `${cascadeId}.db`)`, `srcWal = join(sourceConvDir, `${cascadeId}.db-wal`)`.
   - `dstDb = join(targetConvDir, `${cascadeId}.db`)`, `dstWal = join(targetConvDir, `${cascadeId}.db-wal`)`, `dstShm = join(targetConvDir, `${cascadeId}.db-shm`)`.
   - `lstatSync(srcDb)`: if missing -> return `'not_found'`; if symlink or non-file -> throw `LgsvrError('failed_precondition', ...)`.
   - `lstatSync(srcWal)`: if present and (symlink or non-file) -> throw `LgsvrError('failed_precondition', ...)`.
   - `lstatSync(dstDb)`: if present:
     - If symlink or non-file -> throw `LgsvrError('failed_precondition', ...)`.
     - If `params.overwriteExistingTarget !== true` -> return `'target_exists'` (never clobber a tracked target trajectory).
   - `lstatSync(dstWal)` and `lstatSync(dstShm)`: if present and (symlink or non-file) -> throw `LgsvrError('failed_precondition', ...)`.
3. **Stage temp files in `targetConvDir` with `O_CREAT | O_EXCL` + `fsyncSync`**:
   - Create unique temp paths:
     - `tmpWal = join(targetConvDir, `${cascadeId}.db-wal.${process.pid}.${++migrateSeq}.tmp`)` (only if `srcWal` exists)
     - `tmpDb = join(targetConvDir, `${cascadeId}.db.${process.pid}.${++migrateSeq}.tmp`)`
   - Copy bytes in 256 KiB chunks from `srcWal -> tmpWal` (if present) and `srcDb -> tmpDb` using `openSync(tmp, O_CREAT | O_EXCL | O_WRONLY, 0o600)`, calling `fsyncSync(dstFd)` and `closeSync(dstFd)` in `finally`.
4. **Strict Orphan WAL/SHM Removal & WAL-First Atomic Rename (with Windows Retry & Rollback)**:
   - Re-verify `dstDb` via `lstatSync`: if present and (symlink or non-file), throw `LgsvrError('failed_precondition', ...)`; if present and `params.overwriteExistingTarget !== true`, return `'target_exists'`.
   - If `tmpWal === undefined` and an orphan regular non-symlink `dstWal` exists: call `unlinkWithWindowsRetry(dstWal, 'target orphan .db-wal')`; **if it returns `'busy'`, throw `LgsvrError('failed_precondition', ...)`** so SQLite never pairs a stale WAL with the migrated `.db`.
   - If a regular non-symlink `dstShm` exists: call `unlinkWithWindowsRetry(dstShm, 'target .db-shm')`; **if it returns `'busy'`, throw `LgsvrError('failed_precondition', ...)`**.
   - Track `walCommitted = false`.
   - If `tmpWal !== undefined`: rename `tmpWal -> dstWal` via `renameWithWindowsRetry` (3 retries on `EPERM`/`EACCES`/`EBUSY`, 15 ms backoff), then set `walCommitted = true`.
   - Rename `tmpDb -> dstDb` via `renameWithWindowsRetry`.
   - **Rollback invariant**: If `rename(tmpDb, dstDb)` throws after `walCommitted === true`, best-effort unlink `dstWal` before rethrowing so target never retains an orphan WAL without its `.db`; `finally` unlinks any surviving `tmpWal` / `tmpDb`. Source files remain untouched.
   - Return `'migrated'`.

**`removeTrajectoryDb(sourceSlotDir, cascadeId)`**:
- Validates `isSafeCascadeId(cascadeId)` and `assertSafeExistingOrMissingDir` on `sourceSlotDir/antigravity/conversations`.
- Best-effort removes `srcDb`, `srcWal`, and `srcShm` (verifying each via `lstatSync` as a regular non-symlink file before `unlinkWithWindowsRetry`, ignoring `ENOENT` and logging any residual `'busy'` or unexpected error via `reportError`).

#### E. Ephemeral-Target Rule
- Cross-slot migration runs **only** when `serverHandle.persistentHomeDir !== undefined && serverHandle.rootHomeDir !== undefined`.
- When `persistentHomeDir === undefined` (ephemeral fallback after all 9 persistent slots are busy, or a fake handle without persistent home), cross-slot lookup and migration are skipped completely. This prevents deleting persistent trajectories into a temporary directory that `releaseHomeSync` removes on exit.

### 3.3 Runtime Cross-Slot Lookup & Step 3/4/5 Integration (L3 `src/runtime.ts`)

#### A. Shared `sessions.json` Parsing, Atomic Write & Sibling Helpers in L3
- **`parsePersistedSessionEntries(rawText: string): PersistedCascadeSession[] | null`** (pure helper shared by `#ensurePersistedLoaded` and `#readSlotSessionsFileSync`):
  - Strips UTF-8 BOM (`\uFEFF`), parses JSON, verifies `isPlainRecord(parsed) && parsed['version'] === 1 && Array.isArray(parsed['sessions'])`. Returns `null` on invalid format/JSON.
  - Filters entries requiring non-empty `sessionId`, `isSafeCascadeId(cascadeId)`, `typeof modelId === 'string'`, `typeof modelEnum === 'string'`, and coerces `lastUsedAt` via `sanitizeLastUsedAt(raw['lastUsedAt'])` (Bug #5).
- **`#writeJsonFileAtomicSync(dirPath: string, fileName: string, payload: unknown, label: string): void`** (shared by `#persistSessionsSync`, `setQuotaDisplayMode`, and `#pruneSessionFromSlotFileSync`):
  - Validates `dirPath` and `join(dirPath, fileName)` via `assertSafePersistencePath` + `lstatSync` (rejecting symlinks/non-files).
  - Writes `${JSON.stringify(payload, null, 2)}\n` to `<fileName>.<pid>.<++persistSeq>.tmp` (`mode: 0o600`), `chmodSync` on POSIX, re-verifies target is not a symlink, and renames with `RENAME_MAX_RETRIES = 3` retrying `EPERM`, `EACCES`, and **`EBUSY`** (`10 * (retry + 1)` ms backoff), unlinking any leftover `.tmp` in `finally`.
- **`#readSlotSessionsFileSync(slotDir: string): PersistedCascadeSession[] | null`**:
  - Validates `slotDir` and `join(slotDir, 'sessions.json')` via `assertSafePersistencePath` (fail-closed on symlink) and `lstatSync`.
  - Returns `null` if missing, unreadable, or `parsePersistedSessionEntries` returns `null` (logging read/parse errors via `reportError`).
- **`#pruneSessionFromSlotFileSync(slotDir: string, sessionId: string): void`**:
  - Called **while holding `slotDir/owner.lock`**, strictly AFTER target `sessions.json` is durably written.
  - Reads `slotDir/sessions.json` via `#readSlotSessionsFileSync`; if `null`, returns silently.
  - Filters out `entry.sessionId === sessionId` and writes `{ version: 1, sessions: remaining }` via `#writeJsonFileAtomicSync`.
  - Wraps errors in `try/catch` calling `reportError('runtime: prune sibling sessions.json', err)` so a read-only or corrupt source `sessions.json` never fails an already-committed target migration.
- **`#isCascadeTrackedLocally(cascadeId: string): boolean`**:
  - Returns `true` if any resident entry in `this.#sessions` or persisted entry in `this.#persistedSessions` has `entry.cascadeId === cascadeId`. Used to distinguish tracked target trajectories (skip) from untracked crash orphans (`overwriteExistingTarget: true`).
- **Per-Sibling Error Isolation**:
  - While L2 primitives throw fail-closed `LgsvrError('failed_precondition')` on symlink/trust-boundary errors, every L3 loop iterating over sibling slots wraps per-sibling inspection/migration in `try { ... } catch (err) { reportError('runtime: cross-slot sibling', err); continue; }` so a single broken or symlinked sibling never DoSes the active slot.

#### B. Direct `sessionId` Cross-Slot Migration (Two-Pass Ranked, Target-First Commit; Enables Steps 3 & 4)
In `runTurn`, immediately after local `#getOrReloadResidentSession` + `#verifySessionTrajectory` yields `currentSession === undefined`:
- **Gate**: `isPersistent && currentSession === undefined && isEpochCurrent() && !request.signal?.aborted && host.serverHandle.persistentHomeDir !== undefined && host.serverHandle.rootHomeDir !== undefined && this.#sessionsLoadCorruptedHomeDir !== host.serverHandle.persistentHomeDir`.
- Call `currentSession = await this.#tryMigrateCrossSlotDirectSession(host, sessionKey!, incomingPrefixKeys, turnResetEpoch, request.signal)`:
  1. **Pass 1 (Read-Only Idle Scan & Ranking across all siblings)**:
     - Enumerate siblings via `enumerateSiblingSlotDirs(rootHomeDir, persistentHomeDir)` (wrapped in `try/catch` with `reportError`).
     - For each `siblingDir` (per-sibling `try/catch`): under `withIdleSlotLock(siblingDir, ...)`, read `entries = this.#readSlotSessionsFileSync(siblingDir)`.
     - Find `entry` with `entry.sessionId === sessionKey && entry.turnAnchors.length > 0`. If found, hydrate a temporary snapshot and compute `match = findLongestMatchingAnchorAnyTail(snapshot.turnAnchors, incomingPrefixKeys)`.
     - If `match !== null`, record `{ siblingDir, cascadeId: entry.cascadeId, matchLen: match.anchor.prefixKeys.length, lastUsedAt: entry.lastUsedAt }`.
     - Sort candidates by `matchLen` descending, tie-break `lastUsedAt` descending.
  2. **Pass 2 (Re-Lock, TOCTOU Guard & Target-First Two-Phase Commit)**:
     - Iterate ranked candidates until one commits:
       - If `!isEpochCurrent() || request.signal?.aborted`, abort scan and return `undefined`.
       - Inside per-sibling `try/catch` and `withIdleSlotLock(candidate.siblingDir, () => { ... })`:
         1. Re-read `candidate.siblingDir/sessions.json` and confirm `entry.sessionId === sessionKey && entry.cascadeId === candidate.cascadeId` (TOCTOU guard). If absent, return `null`.
         2. If `this.#isCascadeTrackedLocally(entry.cascadeId)`, return `null` (skip tracked collision).
         3. Call `stageAndCommitTrajectoryDb({ sourceSlotDir: candidate.siblingDir, targetHomeDir: persistentHomeDir, cascadeId: entry.cascadeId, overwriteExistingTarget: true })`. If result !== `'migrated'`, return `null`.
         4. **Durable Target Commit BEFORE Source Cleanup**: Build `adopted: PersistedCascadeSession = { ...entry, lastUsedAt: Date.now() }` (so 256-LRU never immediately evicts it). Insert `this.#persistedSessions.set(sessionKey, adopted)` and call `overflowCascades = this.#persistSessionsSync()`. If `#persistSessionsSync()` throws, delete `sessionKey` from `this.#persistedSessions`, best-effort `removeTrajectoryDb(persistentHomeDir, entry.cascadeId)`, and rethrow (source remains 100% intact).
         5. **Source Cleanup (Post-Commit)**: Prune `sessionKey` via `this.#pruneSessionFromSlotFileSync(candidate.siblingDir, sessionKey)` and call `removeTrajectoryDb(candidate.siblingDir, entry.cascadeId)`.
         6. Return `{ adopted, overflowCascades }`.
     - After lock release, if `overflowCascades.length > 0`, fire `void this.#deleteServerCascadesBestEffort(overflowCascades)`.
  3. **Post-Commit Resident Adoption & Executor Hydration**:
     - If no candidate committed, return `undefined`.
     - Re-check `request.signal?.aborted` and `isEpochCurrent()`.
     - Call `await this.#ensureSessionCapacity(sessionKey)` (deferred until AFTER durable adoption + source cleanup so capacity errors never abort mid-commit). Re-check `isEpochCurrent()`.
     - Hydrate `const migrated = hydrateSessionFromDisk(adopted)` (`verified: false`) and store `this.#sessions.set(sessionKey, migrated)`.
     - Call `const verifiedOk = await this.#verifySessionTrajectory(host, migrated, request.signal, turnResetEpoch)`:
       - Calls `GetCascadeTrajectorySteps` + `GetCascadeTrajectoryGeneratorMetadata`, triggering `Manager.LoadUnsafe` -> `SqliteStore` open and **hydrating the trajectory executor in memory** (satisfying `CascadeManager.RevertToStep`'s in-memory load prerequisite before Step 4).
       - If `!verifiedOk`, remove from `this.#sessions` and return `undefined`.
     - Return `migrated`; normal Step 3 (`SendUserCascadeMessage`) and Step 4 (`RevertToCascadeStep`) proceed unchanged.

#### C. Cross-Slot Step 5 Fork-Anchor Peer Migration (Two-Pass, Target-First Commit & Full Concurrency Guards)
In `runTurn` Step 5, if local `#findVerifiedForkCandidates` yields no succeeding candidate (either empty or every local fork RPC failed):
- **Gate**: `targetCascadeId === null && isPersistent && isEpochCurrent() && !request.signal?.aborted && host.serverHandle.persistentHomeDir !== undefined && host.serverHandle.rootHomeDir !== undefined && this.#sessionsLoadCorruptedHomeDir !== host.serverHandle.persistentHomeDir`.
1. **Pass 1 (Read-Only Idle Scan)**:
   - For each `siblingDir` in `enumerateSiblingSlotDirs(rootHomeDir, persistentHomeDir)` (per-sibling `try/catch`):
     - Under `withIdleSlotLock(siblingDir, ...)`, read `siblingDir/sessions.json`.
     - For each entry:
       - Skip colliding `entry.sessionId` already present in target `this.#sessions` or `this.#persistedSessions`.
       - Skip `entry.cascadeId` if `this.#isCascadeTrackedLocally(entry.cascadeId)`.
       - Hydrate temporary snapshot and compute `match = findLongestMatchingAnchorAnyTail(snapshot.turnAnchors, incomingPrefixKeys)`.
       - If `match !== null`, collect `{ siblingDir, peerId: entry.sessionId, cascadeId: entry.cascadeId, matchLen: match.anchor.prefixKeys.length, lastUsedAt: entry.lastUsedAt }`.
   - Sort collected candidates by `matchLen` descending, then `lastUsedAt` descending.
2. **Pass 2 (Re-Lock, TOCTOU/Concurrent-Reuse Check, Target-First Commit, Verify & Fork)**:
   - Iterate sorted candidates until one succeeds:
     - If `!isEpochCurrent() || request.signal?.aborted`, break.
     - Re-check local collision/reuse BEFORE locking sibling:
       - If a concurrent turn already migrated `candidate.cascadeId` into local `#sessions` or `#persistedSessions`, reuse that local session/persisted record as `peerSnapshot` without touching the sibling slot.
       - Else if `this.#sessions.has(candidate.peerId) || this.#persistedSessions.has(candidate.peerId)`, `continue` (colliding `sessionId` with different `cascadeId`).
     - Otherwise, inside per-sibling `try/catch` and `withIdleSlotLock(candidate.siblingDir, () => { ... })`:
       1. Re-read `candidate.siblingDir/sessions.json` and confirm `entry.sessionId === candidate.peerId && entry.cascadeId === candidate.cascadeId` (TOCTOU guard). If missing, return `{ status: 'toctou_miss' }`.
       2. Re-check `!this.#sessions.has(entry.sessionId) && !this.#persistedSessions.has(entry.sessionId)` and `!this.#isCascadeTrackedLocally(entry.cascadeId)`; if now colliding, return `{ status: 'collision' }`.
       3. Call `stageAndCommitTrajectoryDb({ sourceSlotDir: candidate.siblingDir, targetHomeDir: persistentHomeDir, cascadeId: entry.cascadeId, overwriteExistingTarget: true })`. If !== `'migrated'`, return `{ status: 'skip' }`.
       4. **Durable Target Commit BEFORE Source Cleanup**: Build `adopted: PersistedCascadeSession = { ...entry, lastUsedAt: Date.now() }`. Insert `this.#persistedSessions.set(entry.sessionId, adopted)` and call `overflowCascades = this.#persistSessionsSync()`. On error, roll back `this.#persistedSessions.delete(entry.sessionId)` and best-effort `removeTrajectoryDb(persistentHomeDir, entry.cascadeId)`, then rethrow.
       5. **Source Cleanup (Post-Commit)**: Prune `entry.sessionId` via `#pruneSessionFromSlotFileSync(candidate.siblingDir, entry.sessionId)` and call `removeTrajectoryDb(candidate.siblingDir, entry.cascadeId)`.
       6. Return `{ status: 'migrated', adopted, overflowCascades }`.
     - Handle lock result:
       - If `'toctou_miss'` (or lock contended), check local `#sessions`/`#persistedSessions` for `candidate.cascadeId` in case a concurrent turn just migrated it; if found, reuse it, else `continue`.
       - If `'migrated'` and `overflowCascades.length > 0`, fire `void this.#deleteServerCascadesBestEffort(overflowCascades)`.
     - **Verification & `canWriteBack` Guard**:
       - Record `wasIdleBefore = this.#isPeerUnlockedAndIdle(peerId, this.#sessions.get(peerId))`.
       - Run `res = await this.#computeTrajectoryVerification(host, peerSnapshot, request.signal)`.
       - Re-check `isEpochCurrent()` and `!request.signal?.aborted` immediately after `await`; if epoch changed, break.
       - Compute `canWriteBack` using the exact `#findVerifiedForkCandidates` invariant (`isEpochCurrent() && wasIdleBefore && this.#isPeerUnlockedAndIdle(peerId, currentResident)` and matching resident/persisted identity & `cascadeId`).
       - If `!res.ok`:
         - Only when `canWriteBack`: remove from `#sessions`/`#persistedSessions`, prune `#verifiedPersistedCascades`, call `#persistSessionsSync()`, and delete `res.staleCascadeIdToDelete` best-effort.
         - `continue` to next candidate.
       - If `res.ok && canWriteBack`:
         - Record `${peerId}\0${res.verifiedSnapshot.cascadeId}` in `#verifiedPersistedCascades`, and update `#persistedSessions` + `#persistSessionsSync()` only if serialized metadata changed.
     - **Anchor Re-Check & Fork**:
       - Compute `verifiedMatch = findLongestMatchingAnchorAnyTail(res.verifiedSnapshot.turnAnchors, incomingPrefixKeys)`.
       - If `verifiedMatch === null`, `continue` to next candidate.
       - Execute standard Step 5 `ForkConversation({ sourceCascadeId: res.verifiedSnapshot.cascadeId, forkAtStepIndex: verifiedMatch.anchor.stepCount - 1 })` to create `forkedSession` for `sessionKey!`.
       - If `ForkConversation` fails with `canceled` (or `request.signal?.aborted`), rethrow `LgsvrError('canceled', ...)`; on other errors, log via `reportRecoveryFailure` and `continue` to next candidate.

#### D. Concurrent-Session Serialization
- Within a single Node.js process, `withIdleSlotLock`, `stageAndCommitTrajectoryDb`, `#persistSessionsSync`, `#pruneSessionFromSlotFileSync`, and `removeTrajectoryDb` are strictly synchronous: no two concurrent `runTurn` calls for different `sessionId`s can interleave during a sibling commit.
- Across separate OS processes, `acquireExclusiveOwnerLock` (`O_CREAT | O_EXCL` on `owner.lock`) guarantees mutual exclusion on every sibling slot.
- Per-`sessionId` FIFO locks (`#sessionLocks`) serialize concurrent turns for the same `sessionId` in the same process.

### 3.4 Pre-Existing Bug Fixes (Exact File:Line Anchors & Semantics)

#### Bug #1 — Session State Reset Across Any Slot/Ephemeral Restart (`src/runtime.ts:2553-2565`, `#startHostInternal`)
- **Defect**: After a server crash and restart into a different slot (or ephemeral-to-persistent / ephemeral-to-ephemeral / persistent-to-ephemeral transition), `#sessions` and `#persistedSessions` retain old-server entries, shadowing or polluting the new slot's `sessions.json`.
- **Fix**: Track `this.#lastStartedSessionsHomeDir: string | null | undefined = undefined` (`undefined` = never started, `null` = ephemeral, `string` = persistent slot path). In `#startHostInternal`, right after assigning `this.#serverHandle = serverHandle` and before `this.#ensurePersistedLoaded()`:
  ```ts
  const nextHomeDir = this.#resolveSessionsHomeDir() ?? null;
  if (
    this.#lastStartedSessionsHomeDir !== undefined &&
    (nextHomeDir === null ||
      this.#lastStartedSessionsHomeDir === null ||
      !samePath(nextHomeDir, this.#lastStartedSessionsHomeDir))
  ) {
    this.#sessions.clear();
    this.#persistedSessions.clear();
    this.#verifiedPersistedCascades.clear();
    this.#loadedSessionsHomeDir = null;
    this.#sessionsLoadCorruptedHomeDir = null;
  }
  this.#lastStartedSessionsHomeDir = nextHomeDir;
  ```
  where `samePath(a, b)` compares `resolve(a)` and `resolve(b)` case-insensitively on `win32` and exact on POSIX.
- **Edge cases**:
  - Cold start (`#lastStartedSessionsHomeDir === undefined`): no-op.
  - Same persistent slot restart (`samePath(nextHomeDir, #lastStartedSessionsHomeDir)`): preserves `#sessions` (marked `verified = false` by `#handleServerExit`) and `#persistedSessions`.
  - Different persistent slot, persistent-to-ephemeral, ephemeral-to-persistent, or ephemeral-to-ephemeral restart: clears all in-memory session state and corruption flags cleanly.
  - Test note for `TestHostOverrides.startServer`: testing ephemeral fallback requires omitting `config.isolatedHome` (and unsetting `PI_AGY_LGSVR_HOME`) so `#resolveSessionsHomeDir()` resolves to `undefined` (`nextHomeDir === null`).

#### Bug #2 — Root-Anchored `quota-display.json`, Zero Cold-Start I/O & Pre-Start Flush (`src/runtime.ts:1463-1570`, `#startHostInternal`)
- **Defect**: `getQuotaDisplayMode` (`src/runtime.ts:1473`) and `setQuotaDisplayMode` (`src/runtime.ts:1500`) resolve the preference path via `#resolveSessionsHomeDir()` (the active slot dir), splitting the preference across slots. Calling `setQuotaDisplayMode` before `#ensureStarted` returns without persisting and never flushes once started.
- **Fix**:
  - Add `#resolveQuotaHomeDir(): string | undefined`:
    ```ts
    if (this.#serverHandle === null) {
      return undefined; // Zero cold-start disk I/O
    }
    if (this.#serverHandle.rootHomeDir !== undefined) {
      return resolve(this.#serverHandle.rootHomeDir);
    }
    if (this.#serverHandle.persistentHomeDir !== undefined) {
      return resolve(this.#serverHandle.persistentHomeDir);
    }
    if (this.#testHost?.startServer !== undefined) {
      const fromConfig = this.#config.isolatedHome?.trim();
      if (fromConfig && fromConfig.length > 0) return resolve(fromConfig);
      const fromEnv = getEnvCaseInsensitive(process.env, 'PI_AGY_LGSVR_HOME')?.trim();
      if (fromEnv && fromEnv.length > 0) return resolve(fromEnv);
    }
    return undefined;
    ```
  - Update **both** `getQuotaDisplayMode()` (`src/runtime.ts:1473`) and `setQuotaDisplayMode()` (`src/runtime.ts:1500`) to call `this.#resolveQuotaHomeDir()`.
  - Track `#quotaDisplayModeDirty = false`:
    - In `setQuotaDisplayMode(mode)`: set `this.#quotaDisplayMode = mode`. Call `homeDir = this.#resolveQuotaHomeDir()`. If `homeDir === undefined`, set `this.#quotaDisplayModeDirty = true` and return. Otherwise call `this.#writeJsonFileAtomicSync(homeDir, 'quota-display.json', { mode }, 'quota-display.json')` (retrying `EPERM`/`EACCES`/`EBUSY`), update `this.#loadedQuotaModeHomeDir = homeDir`, and set `this.#quotaDisplayModeDirty = false`.
    - In `#startHostInternal` (after `this.#serverHandle = serverHandle`): if `this.#quotaDisplayModeDirty && this.#quotaDisplayMode !== null`, flush to `this.#resolveQuotaHomeDir()` (if defined) inside `try/catch` calling `reportError('runtime: flush quota-display.json', err)` (so preference I/O errors never abort server startup) and clear `#quotaDisplayModeDirty = false`.

#### Bug #3 — Reclaim Stale Empty/Corrupt `owner.lock` (`src/server-process.ts:423-434`, `isStaleDeadExternalLock`)
- **Defect**: When `readLockFilePid(lockPath)` returns `undefined` (process crashed between `O_CREAT | O_EXCL` and `writeFileSync`, or corrupt JSON), `isStaleDeadExternalLock` returns `false` unconditionally, permanently deadlocking the slot.
- **Fix**:
  ```ts
  const pid = readLockFilePid(lockPath);
  if (pid === process.pid) {
    return false;
  }
  if (pid === undefined) {
    return Date.now() - Number(st.mtimeMs) >= RECLAIM_STALE_MS;
  }
  return !isPidAliveSync(pid);
  ```
- **Edge cases**: Fresh empty locks (`< 10_000 ms` old) remain protected while a concurrent spawner finishes `writeFileSync`; stale empty/corrupt locks (`>= 10_000 ms` old) are reclaimed atomically behind `owner.lock.reclaim`.

#### Bug #4 — Sweep Orphaned `agy-lgsvr-cfg-*` Directories (`src/server-process.ts:594-680`, `prepareSpawnIsolation`)
- **Defect**: `SIGKILL` / `taskkill /F` crashes leak `agy-lgsvr-cfg-*` directories (containing stale `mcp_config.json` bearer tokens) inside persistent home/slot directories indefinitely.
- **Fix**: Immediately after `acquireOwnerLockOrFallback` succeeds with `homeLock.persistentHomeDir !== undefined` (exclusive `owner.lock` held) and before `mkdtempSync(join(homeLock.geminiDir, 'agy-lgsvr-cfg-'))`, run `sweepOrphanedConfigDirsSync(homeLock.geminiDir)`:
  - Read entries with `readdirSync(dir, { withFileTypes: true })`.
  - For each entry whose name matches `/^agy-lgsvr-cfg-/`:
    - Inspect `entryPath` with `lstatSync(..., { throwIfNoEntry: false })`; skip unless `!st.isSymbolicLink() && st.isDirectory()`.
    - Best-effort scrub `join(entryPath, 'mcp_config.json')` to `"{}\n"` if it is a regular non-symlink file with `nlink === 1`.
    - `rmSync(entryPath, { recursive: true, force: true })`.
    - Catch and report per-entry errors via `reportError('server: sweep orphaned config dir', err)` without failing spawn.

#### Bug #5 — Shared `sessions.json` Entry Parser & `lastUsedAt` Coercion (`src/runtime.ts:3174-3191`, `#ensurePersistedLoaded`, `src/runtime.ts:1289-1292`, `hydrateSessionFromDisk`)
- **Defect**: Corrupt or non-numeric `lastUsedAt` (e.g., `"invalid"`, `NaN`, `-5`, `Infinity`, `null`) passes through `(b.lastUsedAt ?? 0) - (a.lastUsedAt ?? 0)` as `NaN` or wrong order, corrupting LRU sorting and eviction.
- **Fix**: Introduce `sanitizeLastUsedAt(value: unknown): number`:
  ```ts
  function sanitizeLastUsedAt(value: unknown): number {
    return typeof value === 'number' && Number.isFinite(value) && value >= 0 ? value : 0;
  }
  ```
  Use the shared pure `parsePersistedSessionEntries` helper (enforcing `isSafeCascadeId` + `sanitizeLastUsedAt`) in both `#ensurePersistedLoaded` and `#readSlotSessionsFileSync`, and apply `sanitizeLastUsedAt(persisted.lastUsedAt)` in `hydrateSessionFromDisk` (`src/runtime.ts:1289-1292`).

#### Bug #6 — Clear Corruption Lockout on Explicit Full Reset (`src/runtime.ts:1592-1665`, `resetSession`)
- **Defect**: When `sessions.json` is corrupt, `#sessionsLoadCorruptedHomeDir` blocks `#persistSessionsSync()` from overwriting it. Explicit `/agy-lgsvr reset` (`resetSession()`) leaves the runtime permanently locked out from persisting new sessions.
- **Fix**: In `resetSession(sessionId?: string)`, on the full-reset branch (`sessionId === undefined`), clear `this.#sessionsLoadCorruptedHomeDir = null` and `this.#verifiedPersistedCascades.clear()` before `this.#persistSessionsSync()` so `/agy-lgsvr reset` atomically writes a clean `{ version: 1, sessions: [] }` file. Single-session `resetSession(sessionId)` preserves `#sessionsLoadCorruptedHomeDir` so unparsed sibling entries are not accidentally destroyed.

#### Bug #7 — Deduplicate Step 5 Non-Resident Peer Verification & Disk Writes (`src/runtime.ts:3564-3705`, `#findVerifiedForkCandidates`)
- **Defect**: Non-resident persisted peers hydrated via `hydrateSessionFromDisk` always have `verified = false`, causing every repeated Step 5 fork to re-run `GetCascadeTrajectorySteps` + `GetCascadeTrajectoryGeneratorMetadata` and rewrite `sessions.json` even when nothing changed.
- **Fix**:
  - Maintain an in-memory generation-scoped set `readonly #verifiedPersistedCascades = new Set<string>()` keyed by `${sessionId}\0${cascadeId}`.
  - Clear `#verifiedPersistedCascades` in `#handleServerExit`, `#performDispose`, full `resetSession()`, and slot-change reset in `#startHostInternal`; remove matching keys on single-session `resetSession(sessionId)`, invalidation, and **256-LRU overflow eviction in `#persistSessionsSync()`**.
  - Record `${victim.sessionId}\0${victim.cascadeId}` when evicting a `verified === true` resident session in `#evictResidentSessionToDiskMemoryOnly`.
  - In `#findVerifiedForkCandidates` (and `#getOrReloadResidentSession`), mark hydrated non-resident snapshots `verified = true` when `#verifiedPersistedCascades.has(`${peerId}\0${persisted.cascadeId}`)` is true.
  - When `#computeTrajectoryVerification` succeeds for a non-resident persisted peer and `canWriteBack` is true:
    - Add `${candidate.peerId}\0${candidate.expectedCascadeId}` to `#verifiedPersistedCascades`.
    - Compare serialized `nextPersisted` against `currentPersisted` (via `stableCanonicalJson`); call `this.#persistedSessions.set(...)` + `this.#persistSessionsSync()` **only** when the serialized metadata actually changed.

---

## 4. Security & Trust-Boundary Validation

| Boundary | Threat | Fail-Closed Control |
|---|---|---|
| `cascadeId` from `sessions.json` | Path traversal (`../`, `C:\...`, NUL) | Strict `SAFE_CASCADE_ID_RE = /^[A-Za-z0-9_-]+$/` enforced in L2 `stageAndCommitTrajectoryDb` / `removeTrajectoryDb` (throws `invalid_argument`) and in L3 `parsePersistedSessionEntries`. |
| Symlinks (ancestor or leaf) | Arbitrary file read/overwrite/delete outside slot dir | `assertNoSymlinkAncestors` + `lstatSync` on `rootHomeDir`, `slots/`, sibling slot dir, `antigravity/`, `conversations/`, `.db`, `.db-wal`, `.db-shm`, `sessions.json`, `quota-display.json`, `owner.lock`, and `agy-lgsvr-cfg-*`. L2 throws `failed_precondition`; L3 catches per-sibling errors to prevent DoS. |
| Temp file creation | Pre-planted symlink race in target dir | `openSync(tmpPath, O_CREAT | O_EXCL | O_WRONLY, 0o600)` with unique `.<pid>.<seq>.tmp` suffix; `fsyncSync` before rename; `unlinkSync` in `finally`. |
| Busy orphan WAL/SHM in target | SQLite replaying stale orphan WAL onto migrated `.db` | `unlinkWithWindowsRetry` on orphan `dstWal` (when `srcWal` absent) and `dstShm`; aborts with `LgsvrError('failed_precondition')` if `'busy'`. |
| Live sibling slot | Hot SQLite WAL read / split-brain corruption | Mandatory non-blocking `acquireExclusiveOwnerLock(sourceSlotDir, process.pid)` before reading `sessions.json` or touching `.db`/`.db-wal`; live slots skipped immediately. |
| Target collision & crash recovery | Clobbering tracked target trajectory or losing source on crash | Tracked target `cascadeId` is skipped; untracked crash orphans are atomically replaced (`overwriteExistingTarget: true`). Source `sessions.json` and `.db`/`.db-wal`/`.db-shm` are mutated ONLY after target `sessions.json` is durably written. |
| Orphaned config dirs | Stale MCP bearer tokens left on disk after `SIGKILL` | `sweepOrphanedConfigDirsSync` scrubs `mcp_config.json` (`nlink === 1`, regular non-symlink) and removes `^agy-lgsvr-cfg-` directories under exclusive `owner.lock`. |
| Error diagnostics | Secret or payload leakage | All error logging uses L0 `reportError` with static scopes and `redactSecrets`. |

---

## 5. Explicit Shortcuts

1. `shortcut: cross-slot Step 5 fork lookup runs only when no local Step 5 fork candidate succeeds; upgrade to cross-slot longest-prefix competition if multi-slot branching with partial local ancestors becomes common.`
2. `shortcut: companion annotations/<id>.pbtxt and brain/<id>/ directories are not migrated; upgrade only if a future Cascade RPC requires them on resume.`
3. `shortcut: sibling slot discovery scans fixed rootHomeDir + slots/slot-1..8 (MAX_PERSISTENT_SLOTS = 8); upgrade if slot allocation becomes dynamic.`

---

## 6. 100% Offline Test & Verification Plan

All tests run offline (`npm run check`, `npm run test:doorstop`, `npm test`) using temporary directories under `os.tmpdir()` and fake local Connect-RPC servers via `@internal TestHostOverrides.startServer` (zero live network calls, zero real credentials, zero `~/.cache/antigravity-lgsvr` access).

### Existing Test Hygiene Update

- Update `tests/runtime.test.mjs:1991` to write valid JSON (`JSON.stringify({ pid: process.pid, startedAt: Date.now() }) + '\n'`) to `primaryHome/owner.lock` (replacing raw `${process.pid}\n`) so slow CI runners never trigger Bug #3's 10s stale-mtime reclaim.

### L2 Unit Tests (`tests/server-process.test.mjs`)

1. **`ServerHandle` topology**: Verify `startLanguageServer` returns `rootHomeDir` and `persistentHomeDir` across root slot, contended `slot-1`, and ephemeral fallback (all 9 slots locked -> `rootHomeDir` still set, `persistentHomeDir === undefined`).
2. **`enumerateSiblingSlotDirs`**: Excludes current slot (case-insensitively on Windows), skips missing slots, skips symlinked `slots/` or symlinked `slot-k` without following symlinks.
3. **`withIdleSlotLock`**: Acquires and releases `owner.lock` on an idle slot; returns `{ acquired: false }` immediately on a live-PID locked slot; reclaims a dead-PID locked slot; releases `owner.lock` even when `fn()` throws.
4. **`stageAndCommitTrajectoryDb` & `removeTrajectoryDb` happy path & WAL ordering**:
   - Stages and commits `.db` + `.db-wal` (omitting `.db-shm`) into target while leaving source intact until `removeTrajectoryDb` is called; `removeTrajectoryDb` removes source `.db`/`.db-wal`/`.db-shm` cleanly.
   - Verifies `.db-wal` is placed before `.db` and removes any stale orphan target `.db-wal` / `.db-shm` when source has no `.db-wal`.
   - Verifies `overwriteExistingTarget: true` atomically replaces an untracked orphan target `.db`, while default `overwriteExistingTarget: false` returns `'target_exists'` without clobbering.
5. **`stageAndCommitTrajectoryDb` safety & rollback**:
   - Returns `'not_found'` when source `.db` is missing.
   - Rejects invalid `cascadeId` (`../evil`, `a/b`, empty, NUL) with `LgsvrError('invalid_argument')`.
   - Rejects symlinked source `.db`, source `.db-wal`, target `conversations/`, or target `.db` with `LgsvrError('failed_precondition')`.
6. **Bug #3 (`isStaleDeadExternalLock`)**:
   - Fresh (`< 10s`) empty or corrupt `owner.lock` is NOT reclaimed (returns `false`).
   - Stale (`>= 10s` via `utimesSync`) empty or corrupt `owner.lock` IS reclaimed behind `owner.lock.reclaim`.
7. **Bug #4 (`sweepOrphanedConfigDirsSync`)**:
   - Pre-seeded `agy-lgsvr-cfg-old1` (with `mcp_config.json`) in a persistent slot is scrubbed and removed on spawn; unrelated directories (`antigravity/`, `custom-dir/`) and symlinked `agy-lgsvr-cfg-sym` are untouched.

### L3 Integration Tests (`tests/runtime.test.mjs`)

8. **Direct cross-slot resume (Step 3 & Step 4) with two-pass best-match ranking**:
   - Session `S1` recorded in both idle `slot-1` (1-turn anchor) and idle `slot-2` (3-turn anchor); runtime in `rootHomeDir` selects `slot-2` (longest matching anchor), commits target `sessions.json` before pruning `slot-2`, resumes via Step 3 and rolls back via Step 4 with zero `StartCascade`.
   - Verifies `GetCascadeTrajectorySteps` is invoked before `RevertToCascadeStep` (executor hydration invariant).
   - Verifies untracked orphan target `.db` left from a prior crash is atomically replaced from the intact source, while a tracked target `cascadeId` is skipped.
   - Verifies target `sessions.json` corruption lockout (`#sessionsLoadCorruptedHomeDir === persistentHomeDir`) gates off migration cleanly.
9. **Live sibling slot & broken sibling isolation**:
   - Live-PID locked `slot-1` is skipped untouched; a symlinked/corrupt `slot-1` is skipped with `reportError` while idle `slot-2` still migrates successfully.
10. **Cross-slot Step 5 fork-anchor peer migration**:
    - Parent session `P1` lives in idle `slot-2`; new branched session `B1` in `rootHomeDir` shares `P1`'s prefix.
    - Runtime migrates `P1`, commits `P1` (with fresh `lastUsedAt`) to `rootHomeDir/sessions.json` before pruning `slot-2`, verifies `P1`, and calls `ForkConversation` to create `B1`.
    - Colliding `P1` `sessionId` already present in target is skipped before staging; concurrent migration reuse and epoch invalidation after `#computeTrajectoryVerification` are verified.
11. **Ephemeral-target rule**:
    - Runtime with `persistentHomeDir === undefined`, `rootHomeDir` set, and `config.isolatedHome` omitted skips cross-slot migration completely; idle sibling `.db` and `sessions.json` remain intact.
12. **Bug #1 (Slot/ephemeral boundary reset on restart)**:
    - Verifies clean reset across persistent-to-different-slot, persistent-to-ephemeral, ephemeral-to-persistent, and ephemeral-to-ephemeral restarts (with `config.isolatedHome` omitted for ephemeral runs), while same-slot restarts preserve `#sessions`.
13. **Bug #2 (Root-anchored `quota-display.json`, zero cold-start I/O & pre-start flush)**:
    - Cold `getQuotaDisplayMode()` performs zero disk I/O (`#serverHandle === null`).
    - Pre-start `setQuotaDisplayMode('used')` flushes to `<rootHomeDir>/quota-display.json` once started, and a second runtime in `slot-1` (sharing `rootHomeDir`) reads `'used'`.
14. **Bug #5 (Corrupt `lastUsedAt` coercion & invalid `cascadeId` filtering)**:
    - `sessions.json` containing `lastUsedAt: "bad"`, `NaN`, `-10`, traversal `cascadeId: "../evil"`, and valid entries loads cleanly, drops invalid `cascadeId`, coerces invalid `lastUsedAt` to `0`, and preserves deterministic LRU ordering.
15. **Bug #6 (`resetSession()` corruption recovery)**:
    - Corrupt `sessions.json` triggers lockout; single-session `resetSession('s1')` preserves lockout; explicit full `resetSession()` clears lockout and writes `{ version: 1, sessions: [] }`.
16. **Bug #7 (Step 5 non-resident peer verification deduplication & LRU pruning)**:
    - Two consecutive Step 5 forks against the same non-resident persisted peer trigger `GetCascadeTrajectorySteps` + `GetCascadeTrajectoryGeneratorMetadata` only once and skip redundant `sessions.json` rewrites when unchanged; 256-LRU overflow eviction and server restart both clear the cached verification entry.

### Verification Gate

```bash
npm run check
npm run test:doorstop
npm test
```
