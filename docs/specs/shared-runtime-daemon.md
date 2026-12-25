# Toolset-Sharded Shared Runtime Daemon & Native-Tool Clean Refactor Specification

## 1. Problem Statement, Goals & Locked Decisions

### Context & Root Cause

`pi-agy-lgsvr` currently binds one `language_server.exe` process to each host Node process and uses synthetic `call_tool` + `<harness_tool_update>` routing to multiplex differing toolsets onto a single server. When multiple Pi processes run concurrently on the same machine — most notably `pi-subagent-rpc-extension` spawning independent `pi --mode rpc` child processes alongside the main TUI, or multiple terminal sessions across different projects — this causes three structural defects:

1. **Process & directory fragmentation**: Each concurrent Pi process contends on `<homeDir>/owner.lock`, falls back to `<homeDir>/slots/slot-1..8` (and then an ephemeral temp directory), spawns another ~240 MB `language_server.exe` instance, and relies on idle-slot scanning and two-phase WAL migration.
2. **Degraded tool calling & ghost tools**: Sharing one `language_server.exe` across differing toolsets forces either global `tools/list` ping-pong (invalidating Gemini Prompt Cache) or freezing one baseline `tools/list` and demoting every other session's tools to untyped `call_tool(name, arguments)` + soft `<harness_tool_update>` prompt constraints ("ghost" native tools that models can still mistakenly invoke).
3. **Unnecessary dynamic-tool complexity**: Because Gemini Prompt Cache is a strict prefix cache (`[System Prompt] -> [Tool Declarations] -> [Conversation History]`), changing native `[Tool Declarations]` already invalidates the prefix cache once. Keeping `call_tool`, `<harness_tool_update>`, and per-session tool digest diffing adds substantial runtime complexity solely to work around rare mid-session tool toggles.

### User-Locked Decisions

1. **Per-`toolsetHash` shared `LgsvrRuntime` daemon pool** cut cleanly at the L3 (`src/runtime.ts`) / L4 (`src/pi-adapter.ts`) boundary, with **zero cross-plugin coupling** (`pi-agy-lgsvr` and `pi-subagent-rpc-extension` remain 100% unaware of each other).
   - Sessions with the **same canonical outbound toolset** (`toolsetDigest = computeToolsDigest(tools)`) share one `language_server.exe` daemon at `<rootHomeDir>/toolsets/<toolsetKey>/` (e.g., 10 concurrent worker subagents with the same toolset share 1 daemon, and same-toolset `from: "main"` forks hit Step 5 native `ForkConversation` + Prompt Cache).
   - Sessions with **different toolsets** (e.g., main TUI vs. a specialized subagent, or Project A vs. Project B) run on separate toolset daemons, each with **100% pure native typed `FunctionDeclaration`s** and zero cross-contamination.
   - Switching tools mid-session routes the next turn to the new `toolsetKey` daemon (triggering a one-time Step 6 `<conversation_history>` replay and one-time cache miss, which is expected when changing tools).
2. **Delete `call_tool` and dynamic tool-update machinery completely**: Remove `SYNTHETIC_CALL_TOOL_DEF`, `call_tool` unwrapping/routing, `CALL_TOOL_ROUTING_INSTRUCTION`, `<harness_tool_update>`, `consumeToolDelta`, `advertisedToolDigests`, `advertisedToolSchemaDigests`, `knownTools`, `routedViaCallTool`, and `#updateIdleSessionsAdvertisedToolDigests()`.
3. **Clean refactor (deletion-first)**: Remove `slots/slot-1..8`, `ephemeralHome` fallback, and all cross-slot migration machinery (`enumerateSiblingSlotDirs`, `withIdleSlotLock`, `stageAndCommitTrajectoryDb`, `removeTrajectoryDb`, and `ServerHandle.rootHomeDir`). No internal `legacy`/`compat` shims.
4. **Auto-restart on code/binary change**: When a connecting client detects a `buildHash` or `commandPath` mismatch against a running toolset daemon, it triggers a coordinated drain-and-restart of the old daemon and launches a fresh daemon with the current code/binary.
5. **Raise concurrency cap**: Increase `DEFAULT_CONFIG.maxLiveSessions` from `16` to `64` (clamped `[1, 256]`) and `MAX_PERSISTED_SESSIONS` from `256` to `512` (retaining LRU idle eviction to disk).

### Non-Goals & Explicitly Skipped Items (Ponytail `full`)

- **No cross-plugin env-var handoff**: Skipped; `<rootHomeDir>/toolsets/<toolsetKey>/daemon.json` discovery works identically for `pi-subagent`, multi-terminal Pi, and any other host process with zero plugin coupling.
- **No bidirectional reverse tool-call RPC**: Skipped; L3 already uses MCP Batch Parking (`runTurn` yields `tool_use` and resumes on the next `runTurn` with `toolResult`), so L3/L4 communication is strictly unidirectional request -> stream.
- **No legacy `slots/slot-*` disk migration**: Skipped per clean refactor mandate (`shortcut: existing trajectories in legacy slots/slot-1..8/ are not auto-imported; users who want old slot DBs can move them manually or start fresh`).
- **No public `daemonIdleTimeoutMs` or `maxToolsetDirs` config knobs**: Skipped; fixed `60_000 ms` idle exit and `MAX_TOOLSET_DIRS = 128` inactive directory LRU cap in production (internal test-only overrides for fast offline tests).

---

## 2. Axiomatic Design Matrix (FR -> DP)

| Functional Requirement (FR) | Design Parameter (DP) | Layer / File | Depends On |
| --- | --- | --- | --- |
| FR1: Shared runtime contract, pure-tool session types & higher concurrency defaults | DP1: Move `QuotaDisplayMode`, `QuotaStatusPill`, `RuntimeQuotaResult`, `RuntimeSessionStatus`, `RuntimeStatus`, `SerializedLgsvrError`, `DaemonDiscoveryRecord`, and `RuntimeLike` into L0; raise `DEFAULT_CONFIG.maxLiveSessions` to `64` (clamped `[1, 256]`); remove `ServerHandle.rootHomeDir` and dynamic-tool fields (`advertisedToolDigests`, `advertisedToolSchemaDigests`, `knownTools`, `routedViaCallTool`) from `CascadeSession` / `TurnAnchor` (replacing with `toolsetDigest`) | L0 `src/types.ts` | — |
| FR2: Single-home exclusive `language_server.exe` ownership & reusable lock/process primitives | DP2: Delete `MAX_PERSISTENT_SLOTS`, `slots/slot-1..8`, `ephemeralHome`, and cross-slot migration exports from `src/server-process.ts`; fail closed with `failed_precondition` on `owner.lock` contention; export lock, symlink, PID, and process-tree helpers for L3.5 | L2 `src/server-process.ts` | DP1 |
| FR3: Pure native-tool L3 runtime without `call_tool` or cross-slot migration | DP3: Delete `call_tool`, `<harness_tool_update>`, `consumeToolDelta`, and all cross-slot migration methods from `src/runtime.ts`; sync pure native `clonedTools` once per toolset (rejecting concurrent mismatched toolsets with `failed_precondition`, and re-syncing + forcing fresh cascade on idle toolset change in standalone mode); raise `MAX_PERSISTED_SESSIONS = 512`; support optional internal `sharedMetaDir` for root-shared `model-catalog.json` / `quota-display.json`; export `readPersistedModelCatalogFile` and `onRunningChanged` hook; export pure `findCatalogModel` from L2 `src/catalog.ts` | L2 `src/catalog.ts`, L3 `src/runtime.ts` | DP1, DP2 |
| FR4: Zero-coupling per-`toolsetHash` daemon pool, auto-restart & crash-safe leases | DP4: Add `src/daemon.ts` (loopback `127.0.0.1:0` `node:http` + NDJSON daemon server scoped to `<rootHomeDir>/toolsets/<toolsetKey>/`, `daemon.lock`-serialized election & drain-restart, `daemon.json` NTFS-retry discovery, lazy `buildHash` covering code + deployed binary/mods, `GET /v1/lease` TCP-bound client lifecycle with parked-session crash cleanup & 60s idle exit, inactive toolset-dir LRU pruning, and `DaemonRuntimeClient` implementing `RuntimeLike` over a per-`toolsetKey` connection map) | L3.5 `src/daemon.ts` | DP1, L1 `src/doorstop.ts`, DP2, L2 `src/catalog.ts`, DP3 |
| FR5: Cold-start zero-I/O L4/L5 wiring & safe multi-process shutdown/reset | DP5: Type L4 (`src/pi-adapter.ts`) against L0 `RuntimeLike` (dropping L3 import); wire `index.ts` to `DaemonRuntimeClient` in production (`testHost === undefined`) and in-process `LgsvrRuntime` when `testHost` is provided; scope headless `session_shutdown` to local runner activity and scope no-arg `/agy-lgsvr reset` safely | L4 `src/pi-adapter.ts`, L5 `index.ts` | DP1, DP3, DP4 |

The module DAG is strictly lower-triangular: `L0 -> L1 -> L2 -> L3 -> L3.5 -> L4 -> L5` (and L4 depends only on L0 + `@earendil-works/pi-ai`).

---

## 3. Detailed Design

### 3.1 L0 Contracts (`src/types.ts`)

1. **`DEFAULT_CONFIG.maxLiveSessions`**: Change `16` -> `64`. In `resolveConfig`, explicitly normalize `maxLiveSessions` to a finite integer clamped to `[1, 256]`, falling back to `64`.
2. **`ServerHandle` & Session/Anchor Cleanup**:
   - Remove `readonly rootHomeDir?: string` from `ServerHandle`. Retain `readonly persistentHomeDir?: string` (always populated in production with `resolvedHome`; optional only for minimal test fakes).
   - Remove `advertisedToolDigests`, `advertisedToolSchemaDigests`, `knownTools`, and `routedViaCallTool` from `CascadeSession` and `TurnAnchor`; add `toolsetDigest: string` on `CascadeSession` (persisted in `sessions.json`).
3. **Moved & Shared L0 Types** (re-exported from `src/catalog.ts` and `src/runtime.ts` to preserve existing imports):
   - `QuotaDisplayMode = 'remaining' | 'used'` (moved from `src/catalog.ts`).
   - `QuotaStatusPill = { readonly text: string; readonly level: 'normal' | 'warning' | 'error'; readonly remainingPct: number }`.
   - `RuntimeQuotaResult = { readonly models: CatalogModel[]; readonly summary: string; readonly level: 'info' | 'warning' | 'error' }` (moved from `src/runtime.ts`).
   - `RuntimeSessionStatus` and `RuntimeStatus` (moved from `src/runtime.ts`), adding optional `readonly daemon?: { readonly pid: number; readonly port: number; readonly buildHash: string; readonly leaseCount: number; readonly toolsetKey: string; readonly activeDaemonCount?: number }`.
   - `SerializedLgsvrError = { readonly code: LgsvrErrorCode; readonly message: string; readonly httpStatus?: number; readonly retryable: boolean }`.
   - `DaemonDiscoveryRecord = { readonly version: 1; readonly pid: number; readonly port: number; readonly token: string; readonly buildHash: string; readonly commandPath: string; readonly toolsetKey: string; readonly toolsetDigest: string; readonly startedAt: number }`.
4. **`RuntimeLike` interface** (exact signature parity with `LgsvrRuntime`):
   - `getStatus(): RuntimeStatus`
   - `refreshStatus?(): Promise<RuntimeStatus>`
   - `peekCachedModels(): CatalogModel[]`
   - `onModelsChanged(listener: (models: readonly CatalogModel[]) => void): () => void`
   - `listModels(options?: { force?: boolean; signal?: AbortSignal }): Promise<CatalogModel[]>`
   - `getQuota(options?: { force?: boolean; mode?: QuotaDisplayMode; signal?: AbortSignal }): Promise<RuntimeQuotaResult>`
   - `getQuotaStatusPill(modelId: string, mode?: QuotaDisplayMode): QuotaStatusPill | null`
   - `getQuotaDisplayMode(): QuotaDisplayMode`
   - `setQuotaDisplayMode(mode: QuotaDisplayMode): void`
   - `teardownSessionTurn(sessionId: string): Promise<void>`
   - `resetSession(sessionId?: string): Promise<void>`
   - `runTurn(request: RuntimeTurnRequest): AsyncGenerator<TurnEvent, void, undefined>`
   - `dispose(): Promise<void>`

### 3.2 L2 Single-Home Process Isolation (`src/server-process.ts`) & Pure Catalog Helper (`src/catalog.ts`)

1. **Delete slot & cross-slot machinery (`src/server-process.ts`)**:
   - Delete `MAX_PERSISTENT_SLOTS`, `slots/slot-1..8` fallback loop, `ephemeralHome` fallback, `enumerateSiblingSlotDirs`, `withIdleSlotLock`, `stageAndCommitTrajectoryDb`, `removeTrajectoryDb`, and `MigrateTrajectoryResult`.
2. **Single-home `owner.lock` semantics (`src/server-process.ts`)**:
   - `resolveCandidateIsolatedHome(config, env)` returns `resolvedHome` (`config.isolatedHome`, `PI_AGY_LGSVR_HOME`, or `~/.cache/antigravity-lgsvr`).
   - `prepareSpawnIsolation` acquires `<resolvedHome>/owner.lock` exclusively (atomic `O_CREAT | O_EXCL` + stale/dead-PID reclaim via `owner.lock.reclaim`). If contended by another live process, throw `LgsvrError('failed_precondition', ...)` immediately.
   - Retain per-spawn temporary `--config_dir` (`agy-lgsvr-cfg-*`) and orphaned config-dir sweeping on startup.
3. **Explicit L2 exports for L3.5 reuse**:
   - From `src/server-process.ts`:
     - `acquireExclusiveLockFile(lockPath: string, pid?: number, label?: string): boolean` (generalized from `acquireExclusiveOwnerLock`, which becomes a thin call to `acquireExclusiveLockFile(join(dir, 'owner.lock'), pid, 'owner.lock')`).
     - `releaseOwnedLockSync(lockPath: string, label?: string): void`
     - `assertSafePathNoSymlinks(targetPath: string, label?: string): void`
     - `isPidAliveSync(pid: number): boolean`
     - `terminatePidTree(pid: number, timeoutMs?: number): Promise<void>` (reusing existing `taskkill /PID <pid> /T /F` on Windows and process-group/SIGTERM->SIGKILL on POSIX).
   - From `src/catalog.ts` (strictly pure — zero `node:fs` or `doorstop.ts` imports, preserving `tests/catalog.test.mjs`):
     - `findCatalogModel(models: readonly CatalogModel[], modelId: string): CatalogModel | undefined` (matching `ModelCatalogCache.findModel`'s 4-way lookup across `id`, `modelEnum`, and `effortVariants`).

### 3.3 L3 Pure Native-Tool Runtime (`src/runtime.ts`)

1. **Delete `call_tool` and `<harness_tool_update>` completely**:
   - Delete `SYNTHETIC_CALL_TOOL_NAME`, `SYNTHETIC_CALL_TOOL_DEF`, `CALL_TOOL_ROUTING_INSTRUCTION`, `consumeToolDelta`, `<harness_tool_update>` formatting/injection, `computeSingleToolDigest`, `computeSingleToolSchemaDigest`, `#updateIdleSessionsAdvertisedToolDigests()`, `#serverToolDigests`, `#serverToolSchemaDigests`, `call_tool` unwrapping/short-circuiting in MCP tool execution, and the reserved `"call_tool"` name rejection in `validateAndCloneTools`. Also remove `knownTools` and `routedViaCallTool` from internal `PendingToolRound`.
   - Remove `harness_tool_update` from `BOUNDARY_TAG_RE` (keep `conversation_history` and `system_update`).
   - Simplify native system prompt composition to `systemPrompt.trim()` directly (no `CALL_TOOL_ROUTING_INSTRUCTION` appended).
   - Update `sessions.json` serialization/hydration to store `toolsetDigest` instead of `advertisedToolDigests` / `advertisedToolSchemaDigests` / `knownTools` / `routedViaCallTool`. (Old `sessions.json` entries missing `toolsetDigest` are skipped cleanly on load — clean refactor, no legacy migration.)
2. **Pure native `tools/list` sync (`#acquireTurnHostLease`)**:
   - Compute `nextDigest = computeToolsDigest(clonedTools)` (canonical SHA-256 over `{ name, description: description ?? '', inputSchema }` in declared order).
   - When `!this.#serverSyncedOnce`, call `host.mcpBridge.setTools(clonedTools)` (pure native tools, zero synthetic `call_tool`) + `refreshMcpServers({ shallow: false, serverName: 'host' })`, set `#serverSyncedOnce = true`, `#serverToolsDigest = nextDigest`.
   - When `this.#serverSyncedOnce && nextDigest !== this.#serverToolsDigest`:
     - If `this.#activeCascadeTurns > 0 || this.#parkedSessions.size > 0` (busy): throw `LgsvrError('failed_precondition', 'Concurrent turn with mismatched toolset on single LgsvrRuntime instance', { retryable: false })`.
     - If idle (`#activeCascadeTurns === 0 && #parkedSessions.size === 0`, e.g., standalone in-process `LgsvrRuntime` usage): sync `host.mcpBridge.setTools(clonedTools)` + `refreshMcpServers({ shallow: false, serverName: 'host' })` and update `#serverToolsDigest = nextDigest`.
   - **Cascade toolset invariant (Steps 1, 3, 4, 5)**:
     - In Step 1 (`#matchCachedParkedContinuation`), require `existingSession.toolsetDigest === nextDigest`; on mismatch, tear down the parked turn (Step 2) and fall through to `#acquireTurnLeaseAndSyncTools` -> Step 6.
     - In Steps 3/4/5, a resident/persisted session or fork source is eligible for reuse ONLY when `session.toolsetDigest === nextDigest`; otherwise it falls through cleanly to Step 6 (`<conversation_history>` fresh cascade) with the new native tool declarations.
3. **Delete cross-slot migration**:
   - Delete all imports and calls to `enumerateSiblingSlotDirs`, `withIdleSlotLock`, `stageAndCommitTrajectoryDb`, `removeTrajectoryDb`, `#resolveCrossSlotDirs`, `#tryMigrateDirectSessionFromSiblingSlots`, and `#tryMigrateForkPeerFromSiblingSlots`.
4. **Raise persistence limit, root-shared metadata & L3.5 hooks**:
   - Raise `MAX_PERSISTED_SESSIONS` from `256` to `512`.
   - Keep `new LgsvrRuntime(configInput?, testHost?, internalOptions?: { sharedMetaDir?: string; onRunningChanged?: (running: boolean) => void })` backward-compatible: `sharedMetaDir` defaults to `persistentHomeDir` when omitted (standalone/test mode unchanged), while in daemon mode `sessions.json` lives in `persistentHomeDir` (per-toolset dir) and `model-catalog.json` / `quota-display.json` live in `sharedMetaDir` (`<rootHomeDir>/`, shared across all toolset daemons).
   - Export the symlink-checked, 2 MiB-capped, Windows-retry `readPersistedModelCatalogFile(homeDir: string): CatalogModel[]` helper from `src/runtime.ts` for L3.5 cold-start reuse.
   - Invoke `internalOptions.onRunningChanged(running)` whenever `language_server.exe` starts or exits so the daemon broadcasts `event: running` immediately.

### 3.4 L3.5 Toolset-Sharded Shared Daemon & Client (`src/daemon.ts`)

`src/daemon.ts` imports ONLY L0 (`src/types.ts`), L1 (`src/doorstop.ts`), L2 (`src/server-process.ts`, `src/catalog.ts`), L3 (`src/runtime.ts`), and Node built-ins (zero `@earendil-works/*` imports).

#### A. Directory Layout, Toolset Identity, Lazy Build Fingerprint & Entry-Point Guard

- **Directory layout under `<rootHomeDir>`** (resolved via `resolveCandidateIsolatedHome`):
  - Root-shared metadata: `<rootHomeDir>/model-catalog.json`, `<rootHomeDir>/quota-display.json`.
  - Per-toolset instance directory: `<rootHomeDir>/toolsets/<toolsetKey>/`, where `toolsetDigest = computeToolsDigest(tools)` (64-char SHA-256 hex) and `toolsetKey = toolsetDigest.slice(0, 16)` (16 lowercase hex chars; short Windows-safe path).
  - Inside `<rootHomeDir>/toolsets/<toolsetKey>/`: `daemon.json`, `daemon.lock`, `owner.lock`, `daemon-startup.err`, `sessions.json`, and `antigravity/`.
  - `EMPTY_TOOLSET_DIGEST = computeToolsDigest([])` and `EMPTY_TOOLSET_KEY = EMPTY_TOOLSET_DIGEST.slice(0, 16)` serve toolless turns (e.g., compaction/title calls) and fallback control-only calls when no other daemon is running.
- **Discovery file**: `<toolsetDir>/daemon.json` (`DaemonDiscoveryRecord`, atomic temp-file + rename with `0o600` on POSIX, `assertSafePathNoSymlinks` on ancestors/leaf, and Windows NTFS `EPERM`/`EACCES`/`EBUSY` retry loops on read, rename, and unlink).
- **Inactive toolset directory LRU pruning (`MAX_TOOLSET_DIRS = 128`)**:
  - On daemon startup, scan `<rootHomeDir>/toolsets/*`; compute each candidate's recency as `Math.max(dirStat.mtimeMs, sessionsStat?.mtimeMs ?? 0, daemonStat?.mtimeMs ?? 0)` (working around Windows NTFS directory `mtimeMs` behavior).
  - Always skip the current `<toolsetKey>` and any directory whose recency is within a `60_000 ms` creation grace window (protecting concurrent `mkdirSync` -> `daemon.lock` elections).
  - For oldest candidates beyond `MAX_TOOLSET_DIRS`, acquire `<candidateDir>/daemon.lock` non-blockingly via `acquireExclusiveLockFile` (skip immediately if contended), re-verify no live `daemon.json` PID or live `owner.lock` holder exists and `assertSafePathNoSymlinks(candidateDir)`, then remove the directory (`rmSync(..., { recursive: true, force: true })`, ignoring transient errors).
- **Lazy `computeBuildHash(packageRoot, commandPath)`**: Computed lazily on first `ensureConnected()` (never in `DaemonRuntimeClient` constructor, preserving cold-start zero-I/O). SHA-256 over:
  - Sorted relative paths + UTF-8 contents of `package.json`, `index.ts`, all `src/*.ts`, and `<packageRoot>/lgsvr-mods/*.json`;
  - `size` + `mtimeMs` of `commandPath` (e.g., `vendor/lgsvr/language_server.exe`), sibling `dbghelp.dll`, and sorted `dirname(commandPath)/lgsvr-mods/*.json` (when present) so `npm run pin:lgsvr` or `npm run build:doorstop` automatically triggers drain-and-restart.
- **Strict ESM entry-point guard & config forwarding**:
  - Self-execution runs ONLY when `process.argv.includes('--lgsvr-daemon')` AND `process.argv[1]` resolves to `fileURLToPath(import.meta.url)` (case-insensitive on `win32`). Importing `src/daemon.ts` from L5 or tests never launches a daemon.
  - The spawning client passes `{ config, rootHomeDir, toolsetKey, toolsetDigest, idleTimeoutMs? }` via a private JSON env var (`PI_AGY_LGSVR_DAEMON_CONFIG`) that the daemon reads once and immediately deletes from `process.env` before starting `LgsvrRuntime({ ...config, isolatedHome: toolsetDir }, undefined, { sharedMetaDir: rootHomeDir })`.

#### B. Loopback HTTP + NDJSON Protocol (`node:http`, `timeout: 0`)

- Daemon binds strictly to `127.0.0.1` on port `0` with `server.requestTimeout = 0` and `server.headersTimeout = 0` (preventing Node's 300s default timeout from killing `/v1/lease` or long `max_tokens` `/v1/turn` streams).
- Client uses `node:http` (`http.request` with `timeout: 0` for streaming `/v1/lease` and `/v1/turn`, and bounded timeouts for unary endpoints — avoiding undici `fetch`'s 300s `bodyTimeout`).
- Every endpoint requires `Authorization: Bearer <token>` verified via `timingSafeEqual` (401 on mismatch).
- Request body caps: `64 MiB` for `POST /v1/turn` (supports 32 multimodal images at 20 MiB raw + base64 overhead), `1 MiB` for all control endpoints (413 on overflow).

| Endpoint | Method | Request | Response |
| --- | --- | --- | --- |
| `/v1/health` | `GET` | — | `200` `{ ok: true, pid, buildHash, commandPath, toolsetKey, toolsetDigest, draining, status, quotaDisplayMode, models }` |
| `/v1/lease` | `GET` | `?clientId=<uuid>` | `200` `text/event-stream`: initial `event: snapshot` (`{ status, models, quotaDisplayMode }`), live `event: models`, `event: quotaMode`, `event: running`, `event: draining`, and `: keepalive` every 15s |
| `/v1/turn` | `POST` | `{ clientId, request: Omit<RuntimeTurnRequest, 'signal'>, preAborted?: boolean }` | `200` `application/x-ndjson`: one JSON line per `TurnEvent` (`error` events carry `SerializedLgsvrError`). Validates `request` & `request.tools` shape first (`400 invalid_argument` if malformed), then requires active `clientId` lease (`409` if unleased) and matching `computeToolsDigest(request.tools) === daemon.toolsetDigest` (`409` on mismatch). |
| `/v1/models` | `POST` | `{ force?: boolean }` | `200` `{ models: CatalogModel[], quotaDisplayMode: QuotaDisplayMode }` (propagates client abort) |
| `/v1/quota` | `POST` | `{ force?: boolean, mode?: QuotaDisplayMode }` | `200` `RuntimeQuotaResult & { mode: QuotaDisplayMode }` (propagates client abort) |
| `/v1/quota-mode` | `POST` | `{ mode: QuotaDisplayMode }` | `200` `{ mode: QuotaDisplayMode }` (broadcasts `event: quotaMode`) |
| `/v1/session/teardown` | `POST` | `{ sessionId: string }` | `200` `{ ok: true }` |
| `/v1/session/reset` | `POST` | `{ sessionId?: string }` | `200` `{ ok: true }` |
| `/v1/drain-restart` | `POST` | `{}` | `200` `{ ok: true, draining: true }` |

- **Error framing & reconstruction**:
  - Pre-headers errors return `{ error: SerializedLgsvrError }` with HTTP status mapped from `LgsvrError.httpStatus` (default 500; 400 `invalid_argument`, 409 `failed_precondition`, 503 `draining` with additive `'x-daemon-draining': '1'` response header).
  - Post-headers errors thrown by `runtime.runTurn()` flush a final NDJSON `{ type: 'error', error: SerializedLgsvrError }` line before ending the response.
  - `DaemonRuntimeClient` reconstructs real `new LgsvrError(e.code, e.message, { httpStatus: e.httpStatus, retryable: e.retryable })` instances for both HTTP errors and NDJSON `error` events so L4 `formatPiErrorMessage` (`error instanceof LgsvrError`) works identically to in-process mode.
- **Disconnect cancellation (Node 22/24 safe)**:
  - Server-side `AbortController` for `/v1/turn`, `/v1/models`, and `/v1/quota` binds strictly to `res.on('close', () => { if (!res.writableEnded) ac.abort(); })` and `req.on('aborted', () => ac.abort())` — **never** `req.on('close')`.

#### C. Serialized Election, Drain-Restart, Multi-Toolset Routing & Lifecycle

1. **Per-`toolsetKey` connection (`ensureConnected(toolsetDigest)`)**:
   - `DaemonRuntimeClient` maintains `Map<toolsetKey, DaemonConnection>` plus `sessionToolsetMap: Map<sessionId, toolsetKey>`.
   - **Fast path**: Read `<toolsetDir>/daemon.json` (with NTFS retries) and probe `GET /v1/health` (1.5s timeout).
     - If `ok === true && !draining && buildHash === localBuildHash && commandPath === localCommandPath && toolsetDigest === expectedToolsetDigest`: open `GET /v1/lease?clientId=<id>` (with socket `.unref()`'d so it never blocks Node process exit) and flush any pre-connect dirty `quotaDisplayMode`.
   - **Locked Election / Drain-Replace path** (entered whenever `daemon.json` is missing, unreachable, `draining === true`, or `buildHash`/`commandPath`/`toolsetDigest` mismatches):
     - Acquire `<toolsetDir>/daemon.lock` via `acquireExclusiveLockFile` (retrying briefly if held by a sibling client doing election/drain).
     - Inside `daemon.lock`, re-read `daemon.json` and probe `GET /v1/health` (double-checked locking):
       - If a matching, non-draining daemon is now live -> release `daemon.lock` and connect `/v1/lease`.
       - If an older/mismatched or already-`draining` live daemon is running:
         - If not yet `draining`, send `POST /v1/drain-restart` with the old `token`.
         - Wait for `oldPid` to exit (polling `isPidAliveSync(oldPid)` up to **`25_000 ms`**, strictly exceeding the daemon's `15_000 ms` drain grace + `~5_000 ms` dispose budget).
         - Only if `oldPid` is still alive after `25_000 ms`, call `terminatePidTree(oldPid)` (killing the full tree including `language_server.exe` so `owner.lock` / SQLite WAL are never orphaned).
       - Spawn detached daemon (`process.execPath`, `[daemonEntryPath, '--lgsvr-daemon']`, `detached: true`, `windowsHide: true`, `stdio: ['ignore', 'ignore', stderrFd]` capturing fatal startup stderr to `<toolsetDir>/daemon-startup.err` truncated on start, `.unref()`).
       - Poll `<toolsetDir>/daemon.json` + `GET /v1/health` up to `config.startupTimeoutMs`, checking `isPidAliveSync(child.pid)` on every tick to fail fast with the captured startup error if the child exits early.
       - Release `daemon.lock` and connect `GET /v1/lease`.
2. **Control-only connection (`ensureAnyConnected`) for `listModels` / `getQuota`**:
   - If the client already holds any live `DaemonConnection`, reuse the most recently used one.
   - Otherwise, scan `<rootHomeDir>/toolsets/*/daemon.json` for any live, non-draining daemon matching `localBuildHash` and `localCommandPath`, and attach `/v1/lease` to it without spawning a new process.
   - Otherwise, call `ensureConnected(EMPTY_TOOLSET_DIGEST)` to connect/spawn the default empty-toolset daemon.
3. **Mid-session toolset switch & unused lease release**:
   - On `runTurn(request)`, compute `toolsetDigest = computeToolsDigest(request.tools)` and `toolsetKey = toolsetDigest.slice(0, 16)`.
   - If `!request.ephemeral` and `sessionToolsetMap.get(request.sessionId)` points to a *different* `prevToolsetKey` that still has an active connection in this client, call `teardownSessionTurn(request.sessionId)` on `prevToolsetKey` first (so no parked turn leaks on the old daemon), update `sessionToolsetMap.set(request.sessionId, toolsetKey)`, and immediately release (close `/v1/lease` on) `prevToolsetKey` if it now has zero local active turns and zero remaining `sessionToolsetMap` entries pointing to it.
   - For ephemeral turns or control-only calls (`listModels`, `getQuota`) that attach to a connection with zero `sessionToolsetMap` entries, release that `/v1/lease` after a short client-side idle grace (`5_000 ms`, timer `.unref()`'d, canceled if reused) so temporary `EMPTY_TOOLSET_KEY` or prior-toolset daemons are never pinned alive indefinitely in RAM.
4. **Drain-and-restart & Signal Shutdown on the Daemon**:
   - On `POST /v1/drain-restart` (and on `SIGINT`/`SIGTERM`), set `draining = true`, broadcast `event: draining` on all `/v1/lease` streams, and reject new `/v1/lease`, `/v1/turn`, `/v1/models`, and `/v1/quota` requests with `503` (`unavailable`, `retryable: true`).
   - Wait until `activeTurns.size === 0 && runtime.getStatus().parkedSessionCount === 0` up to `15_000 ms` grace (immediate if already idle).
   - Call `await runtime.dispose()`, remove `<toolsetDir>/daemon.json` (only if `daemon.json.pid === process.pid`), call `server.closeAllConnections()` + `server.close()`, and exit `0`.
5. **Lease-bound crash cleanup (in-flight AND parked sessions) & idle auto-exit**:
   - Daemon tracks `clientId -> { activeTurnAbortControllers, ownedSessionIds }`. Every `POST /v1/turn` records `request.sessionId` in `ownedSessionIds` when `!request.ephemeral`.
   - When a client's `/v1/lease` socket closes unexpectedly, the daemon immediately aborts all `activeTurnAbortControllers` for that `clientId` AND calls `runtime.teardownSessionTurn(sid)` for every `sid` in `ownedSessionIds` that is currently parked — preventing leaked parked MCP calls on `taskkill /F`.
   - When `activeLeases.size === 0 && activeTurns.size === 0 && runtime.getStatus().parkedSessionCount === 0`, the daemon arms an idle timer (`60_000 ms` default). Any new lease/turn cancels it. On expiry, the daemon runs the same clean shutdown (`runtime.dispose()`, unlink owned `daemon.json`, `closeAllConnections()`, exit `0`).
6. **Step 0 Pre-Aborted Turns, `503 draining` Retry & `dispose()`**:
   - If `request.signal?.aborted === true` on a persistent session (`!request.ephemeral`):
     - If `sessionToolsetMap.get(request.sessionId)` points to an already-connected `prevToolsetKey` that differs from `toolsetKey`, call `teardownSessionTurn(request.sessionId)` on `prevToolsetKey` and immediately throw `LgsvrError('canceled', ...)` without connecting or spawning `toolsetKey`.
     - If the client already holds a live connection to `toolsetKey`, send `POST /v1/turn` with `preAborted: true` (without aborting the HTTP request locally) so L3 Step 0 captures any cancel anchor / tears down the parked turn before returning `canceled`.
     - If no live connection exists for `toolsetKey` (cold start or unmapped session), immediately throw `LgsvrError('canceled', ...)` with zero spawn or network I/O.
   - If `POST /v1/turn` (before the first yielded event), `POST /v1/models`, or `POST /v1/quota` receives `503` (`draining`) or a pre-first-event connection reset, `DaemonRuntimeClient` transparently drops that connection, re-runs `ensureConnected` / `ensureAnyConnected`, and retries once.
   - `DaemonRuntimeClient.dispose()` sets local `disposed = true` (reflected in `getStatus().disposed`), rejects future operations with `LgsvrError('failed_precondition', ...)`, and closes all of its `/v1/lease` sockets (never killing shared daemons).
   - On an unconnected client (cold start), `teardownSessionTurn()` is a no-op and `resetSession()` never cold-spawns a daemon. When connected, `teardownSessionTurn(sid)` routes to the `toolsetKey` daemon recorded in `sessionToolsetMap.get(sid)`, whereas `resetSession(sid)` fans out `POST /v1/session/reset { sessionId: sid }` to all currently connected daemons (since `LgsvrRuntime.resetSession(sid)` is a fast no-op for unknown session IDs, ensuring resets for sessions persisted from prior runs or prior toolsets are never silently dropped).
7. **Cold-start zero-I/O & sync getters on `DaemonRuntimeClient`**:
   - Constructor performs zero network/spawn I/O.
   - `peekCachedModels()` returns live cached models when connected, or reads `<rootHomeDir>/model-catalog.json` via the shared L3 `readPersistedModelCatalogFile(rootHomeDir)` helper on cold start.
   - `getQuotaDisplayMode()` honors `PI_AGY_LGSVR_QUOTA_DISPLAY` env precedence first, then local pre-connect dirty mode, then daemon-synced mode, defaulting to `'remaining'`. A pre-connect dirty `setQuotaDisplayMode()` wins over initial `snapshot.quotaDisplayMode` and flushes via `POST /v1/quota-mode` upon connect (and broadcasts to all connected daemons when called while connected).
   - `getQuotaStatusPill(modelId, mode?)` uses the pure L2 `findCatalogModel` helper + `catalog.ts` pill formatter against cached live models.
   - `getStatus()` returns local `disposed`, `running` (true if any connected daemon reports `running`), local `activeTurnCount`, and `daemon: { pid, port, buildHash, leaseCount, toolsetKey, activeDaemonCount }` for the most recently used connected daemon. `refreshStatus()` queries `GET /v1/health` on the active connection (without cold-spawning when unconnected).

### 3.5 L4 & L5 Integration (`src/pi-adapter.ts`, `index.ts`)

1. **`src/pi-adapter.ts`**: Import `RuntimeLike` from `./types.ts` and drop `import type { LgsvrRuntime } from './runtime.ts'` (making L4 depend strictly on L0 + `@earendil-works/pi-ai`).
2. **`index.ts`**:
   - Construct `new DaemonRuntimeClient(undefined)` when `testHost === undefined`, and `new LgsvrRuntime(undefined, testHost)` when `testHost !== undefined`.
   - **Headless `session_shutdown` (`hasUI === false`)**: When `status.daemon !== undefined`, gate `state.runtime.dispose()` strictly on `!hasRemainingSiblings` and local in-flight turns (never daemon-wide `parkedSessionCount` / `activeTurnCount`), preventing `pi-subagent` child processes from leaking leases or hanging on exit.
   - **`/agy-lgsvr status`**: When connected to a daemon, query fresh status via `state.runtime.refreshStatus?.()` (falling back to cached `getStatus()` when unconnected so cold-start status never spawns a daemon) and display daemon PID/port/toolsetKey/leaseCount.
   - **`/agy-lgsvr reset [sessionId|--all]`**: When invoked with no argument in daemon mode, reset only the current Pi process's tracked session IDs (so one terminal/subagent cannot wipe sibling processes' active turns); `/agy-lgsvr reset --all` invokes `resetSession(undefined)` to reset all sessions on connected daemons; `/agy-lgsvr reset <sessionId>` resets that specific session.

### 3.6 Security & Secret Hygiene

- `daemon.json` is written with mode `0o600` (POSIX) and verified against ancestor/leaf symlinks.
- Daemon binds strictly to `127.0.0.1`; `token` is 32 random bytes (hex) and redacted by L0 `redactSecrets`.
- All HTTP inputs (`clientId`, `request`, `sessionId`, `mode`) are validated at the daemon trust boundary before forwarding to `LgsvrRuntime`.

---

## 4. Verification Plan (100% Offline)

1. **Type check & doorstop**: `npm run check` (`tsc --noEmit`) and `npm run test:doorstop`.
2. **Updated existing suites & fixtures**:
   - `tests/fake-lgsvr.mjs`: Remove `rootHomeDir` from fake `ServerHandle`.
   - `tests/types.test.mjs`: Verify `DEFAULT_CONFIG.maxLiveSessions === 64`, `resolveConfig` `[1, 256]` clamping, removed dynamic-tool fields, and moved L0 types (`QuotaDisplayMode`, `QuotaStatusPill`, `RuntimeQuotaResult`, `RuntimeLike`).
   - `tests/catalog.test.mjs`: Remove any `call_tool` fixture usage; verify `findCatalogModel` and `src/catalog.ts` zero-`node:fs` invariant.
   - `tests/mcp-bridge.test.mjs`: Remove `call_tool` listing assertion (pure native tools only).
   - `tests/server-process.test.mjs`: Replace `slot-1..8` / `ephemeralHome` / cross-slot migration tests with single-home `owner.lock` fail-closed contention, dead-PID reclaim, and exported lock/PID/tree helper tests.
   - `tests/runtime.test.mjs`: Delete obsolete `call_tool` / `<harness_tool_update>` / cross-slot migration tests; add/update tests verifying: (a) pure native `tools/list` registration without `call_tool` or `CALL_TOOL_ROUTING_INSTRUCTION` in system prompt, (b) concurrent mismatched toolset on a single `LgsvrRuntime` fails closed with `failed_precondition`, (c) idle toolset change re-syncs native tools and forces Step 6 fresh cascade for sessions with an older `toolsetDigest`, (d) `sharedMetaDir` separates `sessions.json` from root-shared `model-catalog.json`/`quota-display.json`, and (e) `maxLiveSessions = 64` and `MAX_PERSISTED_SESSIONS = 512`.
   - `tests/pi-adapter.test.mjs` & `tests/pi-extension.test.mjs`: Update L4/L5 DAG import assertions, remove `call_tool` system-prompt assertion, verify `DaemonRuntimeClient` cold-start zero-I/O, headless `session_shutdown` lease release while sibling is parked, `disposed: true` singleton recreation, `/agy-lgsvr reset` vs `--all` scoping, and `formatRuntimeStatus` daemon fields.
3. **New daemon suite (`tests/daemon.test.mjs`)**:
   - **Toolset sharding & sharing**: 2+ clients with the **same** toolset share 1 daemon (including Step 5 `from: "main"` fork without replay); 2 clients with **different** toolsets spawn 2 isolated daemons, each receiving 100% pure native `tools/list` with zero `call_tool`.
   - **Mid-session toolset switch**: Switching `request.tools` on an existing `sessionId` tears down any parked turn on the old toolset daemon and seamlessly routes to the new toolset daemon (falling back cleanly to Step 6).
   - **Concurrent cold-start election**: `Promise.all` of 4 clients with the same toolset spawns exactly 1 daemon.
   - **Control-only reuse**: `listModels`/`getQuota` before any turn reuses an already-running daemon without spawning an extra one, and shares `model-catalog.json`/`quota-display.json` in `<rootHomeDir>/`.
   - **Auto-restart on code/binary change**: `buildHash` / `commandPath` / `dbghelp.dll` mtime change triggers locked `POST /v1/drain-restart`, waits for active & parked turns, cleanly shuts down old daemon, and connects to new daemon (plus single-retry on pre-event `503 draining`).
   - **Step 0 pre-aborted turn & crash cleanup**: `request.signal.aborted === true` transmits `preAborted: true` and executes Step 0 on the daemon; abrupt `/v1/lease` disconnect aborts in-flight turns and tears down parked sessions without affecting sibling clients.
   - **Error reconstruction, idle exit & LRU pruning**: `LgsvrError` reconstruction across HTTP errors and post-headers NDJSON `error` events; idle auto-exit after `idleTimeoutMs` removes `daemon.json`; early daemon crash fails fast with diagnostic error; inactive toolset directories beyond cap are pruned without touching active daemons.
   - **Trust-boundary checks**: wrong Bearer token -> 401, unleased `POST /v1/turn` -> 409, mismatched `toolsetDigest` on `POST /v1/turn` -> 409, oversized body -> 413, symlinked `daemon.json` / `daemon.lock` fails closed.
4. **Docs sync**: Update `AGENTS.md` and `README.md` to reflect the toolset-sharded shared daemon architecture, removal of `call_tool` / `<harness_tool_update>` / `slots/`, and `maxLiveSessions = 64`.
