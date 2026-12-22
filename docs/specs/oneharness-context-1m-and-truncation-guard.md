# Specification: OneHarness 1M Context Retention & Silent Truncation Guard

## 1. Purpose & Boundaries

`language_server.exe`'s `oneharness` conversation serializer retains full model context up to `1,048,576` tokens without silent local hard-truncation, remote `512,000`-token checkpoint experiment overrides, or smaller legacy `ModelInfo`/checkpoint ceilings, while TypeScript L2/L3 fail closed and evict poisoned cascades if upstream silent truncation ever occurs so sessions recover cleanly via Replay.

### Architectural Boundaries
- **Doorstop mod (`lgsvr-mods/context-1m.json`)**: Contains 6 atomic patches (`<= MOD_MAX_PATCHES = 8`) covering `ModelDetailsToModelInfo`, `GetCheckpointConfig`, `config.applyCheckpointExperimentOverride`, `TrajectoryChatConverter.TrajectoryToChatMessages`, `DefaultSerializer.serialize`, and `DefaultSerializer.finalizeMCDI`. `ByteApproximationTokenCounter.Count` (`ceil(bytes / 3)`) remains unpatched so `estimatedTokensUsed` telemetry stays intact while `DefaultSerializer` patches eliminate local truncation decisions.
- **L0/L2/L3 fail-closed guard (`src/types.ts`, `src/turn-coordinator.ts`, `src/runtime.ts`)**: Reuses non-retryable `LgsvrError('protocol_error', ...)` across both in-process and shared-daemon (`src/daemon.ts`) topologies without adding a `TurnEvent` variant, NDJSON protocol version, `LgsvrErrorCode`, or runtime disable toggle.

---

## 2. Verified Binary & Wire Evidence (`language_server.exe`, `251,691,160` bytes, `sha256=2d697d32...`)

1. **OneHarness serializer pipeline**:
   - `PreparedTurn.BuildRunInput` copies `CheckpointConfig.MaxTokenLimit` (`[ckpt+0xc]`) into `RunInput.MaxContextTokens` (`[runInput+0xe0]`).
   - `core.(*Machine).advanceGenerate` forwards `[runInput+0xe0]` into `GenerateEffect` → `DefaultSerializer.Serialize` (`r10`, saved at `[rsp+0x500]`).
   - `DefaultSerializer.Serialize` passes `[rsp+0x500]` to:
     - `DefaultSerializer.serialize` (`rsi`), where `rdx = rsi` (`maxContextTokens`, saved to `[rsp+0x210]`) and `rsi = max(0, rsi - r8)` (`maxMessageTokens`, saved to `[rsp+0x198]`). All 4 `finalizeHardTruncation` call sites in `.text` live inside `DefaultSerializer.serialize` and compare accumulated estimated tokens strictly against `[rsp+0x198]` or `[rsp+0x210]`; neither slot is used for buffer allocation. `serializers.finalizeTruncation` (`0x142d23320`) has 3 direct call sites in `.text`: 2 in `DefaultSerializer.serialize` (one budget-checked branch and one normal end-of-loop finalization path) and 1 inside `finalizeHardTruncation`.
     - `DefaultSerializer.finalizeMCDI` (`[rsp+0x500]`), which compares `sum_tokens <= maxContextTokens` (`cmp r10, rdx; jge` at `0x142d1cacf`/`0x142d1cad2`, jumping to `0x142d1ccac`) and skips truncation when the `jge` branch is taken.
2. **Remote override & `ModelInfo` interactions**:
   - `config.applyCheckpointExperimentOverride` (`0x141b4ab80`) has a single direct caller (`config.applyFeatureProviderCheckpointOverrideConfig`) and zero indirect/pointer references in PE; it receives `base *CheckpointConfig` in `rax` and returns `*CheckpointConfig` in `rax` only. Returning (`c3`) at offset `0` returns `base` unchanged without stack frame setup.
   - `model_config.ModelDetailsToModelInfo` (`0x141518ba0`) natively copies `ModelDetails.MaxTokens` (`[rcx+0x28]` → `[rax+0x14]`). Setting `[rax+0x14]` to `1,048,576` (`0x00100000`) unlocks 1 MiB for Jetski/Cortex internal model definitions that carry smaller legacy caps without downgrading native `1,048,576`-token models. `(*Server).GetAvailableModels` does not call `ModelDetailsToModelInfo`, so `src/catalog.ts` preserves real backend `contextWindow` for every model.
   - `utils.GetCheckpointConfig` (`0x141ac7360`) computes `min(max(0, ModelInfo.MaxTokens - max(MaxOutputTokens, 40000)), cap)` for primary model families (with secondary branches for enum `0x143` and non-`{3,0x18,0x1a}` fallback when `MaxTokens <= 0`). With both `ModelDetailsToModelInfo` and `GetCheckpointConfig` at `1,048,576` (`0x00100000`), `MaxTokenLimit <= 1,008,576 <= ModelInfo.MaxTokens - MaxOutputTokens` holds across models, satisfying `utils.ClampCheckpointConfigForModelInfo` and `utils.ValidateCheckpointConfigForModelInfo` without error; Patches 5–6 independently eliminate `oneharness` truncation for all model families.
3. **Exact `exa.cortex_pb` protojson schema** (from binary `DescriptorProto` `@0x55e1628` and Go struct tags `@0xbec899f`):
   - `GeneratorMetadata.chatModel` (`chat_model`) → `chatStartMetadata` (`chat_start_metadata`):
     - `startStepIndex?: number` (`uint32`, proto3 default `0` / omitted)
     - `checkpointIndex?: number` (`int32`, proto3 default `0` omitted on wire under `EmitUnpopulated: false`; `oneharness` stores `-1` when no checkpoint was serialized and `>= 0` when a checkpoint step index exists)
     - `stepsCoveredByCheckpoint?: readonly number[]` (`repeated uint32`, JSON number array; catches checkpoints at step `0` even when `checkpointIndex` is omitted on the wire)
     - `contextWindowMetadata` (`context_window_metadata`): `estimatedTokensUsed?: number` (`int32`), `truncationReason?: TruncationReason` (`TRUNCATION_REASON_UNSPECIFIED` = `0`, `TRUNCATION_REASON_PROMPT_CACHE_TTL_EXPIRED` = `1`, `TRUNCATION_REASON_MAX_TOKEN_LIMIT` = `2`), `maxContextTokens?: number` (`int32`).

---

## 3. Axiomatic Design Matrix (FR → DP, Lower-Triangular)

| Functional Requirement (FR) | Design Parameter (DP) | Layer(s) |
|---|---|---|
| **FR1**: Preserve `1,048,576`-token `ModelInfo` & checkpoint defaults and block remote `512,000` checkpoint overrides | **DP1**: `lgsvr-mods/context-1m.json` Patches 1–2 (`0x00100000`) and Patch 3 (`config.applyCheckpointExperimentOverride` offset `0` → `c3`) | Doorstop (`lgsvr-mods/context-1m.json`) |
| **FR2**: Prevent `oneharness` local hard-truncation and MCDI message slicing regardless of `MaxOutputTokens` deduction or `bytes/3` overestimation | **DP2**: `lgsvr-mods/context-1m.json` Patch 5 (`DefaultSerializer.serialize` budgets `0x01000000` for `rsi`/`rdx`), Patch 6 (`DefaultSerializer.finalizeMCDI` `0f 8d` → `90 e9`), and Patch 4 (`TrajectoryToChatMessages`) | Doorstop (`lgsvr-mods/context-1m.json`) |
| **FR3**: Enforce C11/TS/pin verification of all 6 `context-1m` patches | **DP3**: `doorstop/tests/test_doorstop.c` asserts `patch_count == 6`, `doorstop/scripts/test.mjs` asserts `patchCount === 6` and all 6 symbol suffixes, and `scripts/pin-lgsvr.mjs` verifies all `48` patches against Go pclntab | Doorstop tests & `scripts/pin-lgsvr.mjs` |
| **FR4**: Represent `chatStartMetadata` / `contextWindowMetadata` wire fields and latched turn truncation status in L0 | **DP4**: `TruncationReason`, `ContextWindowMetadata`, `ChatStartMetadata`, and `ActiveTurnHandle.silentTruncationDetected` in `src/types.ts` | L0 (`src/types.ts`) |
| **FR5**: Fail closed on upstream silent context truncation across `tool_use`, `done`, and `cancelAndSettle` without coupling to usage watermarks or masking as retryable errors | **DP5**: `detectSilentContextTruncation` and `isSilentContextTruncationError` in `src/turn-coordinator.ts`; `#silentTruncationDetected` latched across `#triggerToolBatchYield()`, `#settleIdle()`, and `cancelAndSettle()` slicing `allMeta.slice(this.#baselineMetaCount)` | L2 (`src/turn-coordinator.ts`) |
| **FR6**: Invalidate pre-truncated persisted/forked cascades, calibrate post-fork `lastMetaCount`, evict and delete poisoned live cascades (including canceled/aborted/early-closed turns), and re-verify unsettled dirty turns | **DP6**: Pre-truncation check in `#computeTrajectoryVerification`; parallel post-fork metadata calibration in Step 4; `#evictPoisonedSession` + post-cancel cascade deletion across `#drainTurnWithContinuations`, `#settleInterruptedTurn`, and `#teardownParkedTurn`; `#clearSessionVerified` on unsettled dirty paths | L3 (`src/runtime.ts`) |

---

## 4. Implementation Specification

### 4.1 `lgsvr-mods/context-1m.json` (6 Patches)

The canonical JSON definition lives in `lgsvr-mods/context-1m.json`. All 6 patterns match uniquely (`count === 1`) in `vendor/lgsvr/language_server.exe` (`251,691,160` bytes) with zero jump targets inside patched ranges and stay within `MOD_MAX_PATCHES = 8`:

| # | Symbol (`google3/third_party/...`) | `match_mode` / Offset | Patched Bytes | Register & Control-Flow Invariant |
|---|---|---|---|---|
| 1 | `jetski/models/model_config/model_config.ModelDetailsToModelInfo` | `pattern` (`patch_offset: 0`) | `c7 40 14 00 00 10 00` (7 bytes) | Replaces `mov ecx, [rsp+??]; mov [rax+0x14], ecx` with `mov DWORD PTR [rax+0x14], 0x00100000`; `ecx` is dead (immediately reloaded on the next instruction). |
| 2 | `jetski/cortex/utils/utils.GetCheckpointConfig` | `pattern` (`patch_offset: 0`) | `81 fa 00 00 10 00 be 00 00 10 00` (11 bytes) | Replaces `cmp edx, 0x3e800; mov esi, 0x3e800` with `0x00100000`, preserving `cmovb esi, edx`. |
| 3 | `jetski/cortex/config/config.applyCheckpointExperimentOverride` | `offset: 0` | `c3` (1 byte) | Returns `base *CheckpointConfig` in `rax` at entry without touching the stack frame. |
| 4 | `jetski/cortex/chatconverters/chatconverters.(*TrajectoryChatConverter).TrajectoryToChatMessages` | `pattern` (`patch_offset: 7`) | `eb` (1 byte) | Replaces `74` (`je`) with `eb` (`jmp`) to skip `CheckpointConfig.MaxTokenLimit` clamping on legacy non-oneharness paths. |
| 5 | `oneharness/internal/core/serializers/serializers.DefaultSerializer.serialize` | `pattern` (`patch_offset: 0`) | `be 00 00 00 01 48 89 f2` + 11 `90` NOPs (19 bytes) | Sets `rsi` (`maxMessageTokens`) and `rdx` (`maxContextTokens`) to `0x01000000` (`16,777,216`), covering `[rsp+0x198]` and `[rsp+0x210]`; preserves `r8` (`baselineTokens`), while `r9` is dead on the taken `jg` branch. Zero hardcoded stack offsets in the pattern. |
| 6 | `oneharness/internal/core/serializers/serializers.DefaultSerializer.finalizeMCDI` | `pattern` (`patch_offset: 14`) | `90 e9` (2 bytes) | Replaces `0f 8d` (`jge rel32`) with `nop; jmp rel32`, preserving the 4-byte displacement and jumping cleanly to the no-truncation return block with all live registers/stack slots intact. |

Patch 1 note: `shortcut: ModelDetailsToModelInfo overwrites ModelInfo.MaxTokens to 1,048,576 unconditionally (including smaller 16k/64k models whose backend catalog contextWindow remains accurate in GetAvailableModels); upgrade if non-serializer Jetski logic requires per-model ModelInfo.MaxTokens or a model exceeds 1,048,576 native tokens.`

### 4.2 L0 Wire Types & Handle Contract (`src/types.ts`)

Under section `8. GetCascadeTrajectoryGeneratorMetadata` in `src/types.ts`:
- `TruncationReason`: `'TRUNCATION_REASON_UNSPECIFIED' | 'TRUNCATION_REASON_PROMPT_CACHE_TTL_EXPIRED' | 'TRUNCATION_REASON_MAX_TOKEN_LIMIT' | (string & {}) | number`
- `ContextWindowMetadata`: `{ estimatedTokensUsed?: number; truncationReason?: TruncationReason; maxContextTokens?: number }`
- `ChatStartMetadata`: `{ startStepIndex?: number; checkpointIndex?: number; stepsCoveredByCheckpoint?: readonly number[]; contextWindowMetadata?: ContextWindowMetadata }`
- `GeneratorMetadataEntry`: `{ chatModel?: { usage?: CortexStepUsage; chatStartMetadata?: ChatStartMetadata } }`
- `ActiveTurnHandle`: exposes `readonly silentTruncationDetected: boolean`.

### 4.3 L2 Silent Context Truncation Guard (`src/turn-coordinator.ts`)

#### Pure Detector & Classifier
`src/turn-coordinator.ts` exports `isSilentContextTruncationError(error: unknown): boolean` and `detectSilentContextTruncation(entries: readonly GeneratorMetadataEntry[]): LgsvrError | null`, matching `LgsvrError` with `code === 'protocol_error'` and message prefix `'Upstream language_server silently truncated conversation history'`.

Internal `parseOptionalFiniteNumber(value: unknown): number | undefined` accepts finite numbers and non-empty trimmed finite numeric strings; `""`, `"   "`, `null`, `false`, `true`, `[]`, `NaN`, and `±Infinity` return `undefined` (never coercing to `0`).

`detectSilentContextTruncation` inspects each `entry` in `entries` and returns on the first triggering entry:
1. Guards explicit proto3 JSON `null` / non-object values: skips when `entry == null || typeof entry !== 'object'` or `startMeta == null || typeof startMeta !== 'object'`; treats `contextWindowMetadata` as `undefined` unless non-null object.
2. Evaluates four truncation predicates:
   - `startStepIndex`: triggers when `parseOptionalFiniteNumber(startMeta.startStepIndex) > 0`.
   - `checkpointIndex`: triggers when `parseOptionalFiniteNumber(startMeta.checkpointIndex) >= 0` (`undefined`, `-1`, `""`, `null`, and booleans do not trigger).
   - `stepsCoveredByCheckpoint`: triggers when `Array.isArray(startMeta.stepsCoveredByCheckpoint) && startMeta.stepsCoveredByCheckpoint.length > 0`.
   - `isActiveTruncationReason(windowMeta?.truncationReason)`:
     - `number`: `Number.isFinite(reason) && reason > 0`.
     - `string`: trims whitespace; returns `false` for `""` and `'TRUNCATION_REASON_UNSPECIFIED'`; if `parseOptionalFiniteNumber(trimmed)` is defined (`"0.0"`, `"0e0"`, `"-0.0"`, `"-1.5"` → `false`; `"2.0"`, `"1e1"` → `true`), returns `parsedNum > 0`; otherwise returns `true`.
     - anything else: `false`.
3. Formats `details` in fixed order (`startStepIndex=`, `checkpointIndex=`, `stepsCoveredByCheckpoint=`, `truncationReason=`, `estimatedTokensUsed=`, `maxContextTokens=`), redacting string `truncationReason` via `redactSecrets(reason.trim())` and capping to 128 characters (`${redacted.slice(0, 128)}...`), then constructs non-retryable `new LgsvrError('protocol_error', ...)`.
4. Standard enum values pass through `formatPiErrorMessage` (`src/pi-adapter.ts`) verbatim with `!isContextOverflow && !isRetryableAssistantError`; custom `truncationReason` strings or numeric values matching HTTP status codes are scrubbed by `formatPiErrorMessage` while preserving `!isContextOverflow && !isRetryableAssistantError`.

#### Exact Enforcement Points in `TurnCoordinator`
`TurnCoordinator` tracks `#silentTruncationDetected = false` (exposed via `get silentTruncationDetected(): boolean`) and always slices from immutable `this.#baselineMetaCount` (`allMeta.slice(this.#baselineMetaCount)`), keeping detection decoupled from `#phaseMetaWatermark` and `step.metadata.usage` fallback accounting:

1. **`#triggerToolBatchYield()`**:
   - Guards `allMeta = Array.isArray(metaRes?.generatorMetadata) ? metaRes.generatorMetadata : undefined;` so `generatorMetadata: null` falls back cleanly without throwing, and `#collectPhaseUsage` guards `entry?.chatModel?.usage`.
   - Checks `if (this.#terminated || this.#canceled) return;` and evaluates `detectSilentContextTruncation(allMeta.slice(this.#baselineMetaCount))` **before** `if (stillParked.length === 0)`.
   - On detection: sets `this.#silentTruncationDetected = true;`, calls `this.#failAndCancelTurn(truncationErr);`, and returns immediately (rejects parked calls, aborts stream, emits `{ type: 'error', error: truncationErr }`, issues best-effort `CancelCascadeInvocation`, never emits `tool_use`).
   - When `stillParked.length === 0`, records `reevaluateAfterFinally = true` and runs `#resetInactivityTimer()`, `#maybeSettlePendingIdle()`, and `#evaluateYield()` **after** `try { ... } finally { this.#yieldingToolBatch = false; }` so re-entrant Batch 2 acquisitions never have `#yieldingToolBatch` clobbered.
   - When `allMeta === undefined` (transient metadata RPC failure during `tool_use`), `step.metadata.usage` fallback runs as usual and `#baselineMetaCount` slicing inspects the missed entry on the next `tool_use` phase, `#settleIdle()`, or `cancelAndSettle()`.
2. **`#settleIdle()`**:
   - Immediately after `if (this.#terminated) return;` and `const allMeta = Array.isArray(metaRes?.generatorMetadata) ? metaRes.generatorMetadata : [];` — **before** `#emitPlannerDeltas` final flushing, the empty-output guard, and `#collectPhaseUsage()` — evaluates `detectSilentContextTruncation(allMeta.slice(this.#baselineMetaCount))`.
   - On detection: sets `this.#silentTruncationDetected = true;`, calls `this.#failTurn(truncationErr);`, and returns immediately (prevents flushing unstreamed final deltas, prevents retryable `malformed_response` from masking truncation, and never emits `done`).
3. **`cancelAndSettle()` (`#runCancelAndSettle()`)**:
   - Immediately after reading `allMeta = Array.isArray(metaRes?.generatorMetadata) ? metaRes.generatorMetadata : []`, if `detectSilentContextTruncation(allMeta.slice(this.#baselineMetaCount)) !== null`, sets `this.#silentTruncationDetected = true;` and returns `{ settledIdle: false }` so interrupted truncated turns commit zero canceled `TurnAnchor`s or sub-anchors and trigger poisoned-cascade eviction in `LgsvrRuntime`.
4. **`max_tokens` continuations & ephemeral turns**:
   - Continuation coordinators receive `baselineMetaCount: lengthDoneEvent.finalMetaCount` from `src/runtime.ts`, checking strictly their own new metadata entries. Ephemeral turns fail identically with `protocol_error`.

### 4.4 L3 Poisoned-Cascade Invalidation, Calibration & Eviction (`src/runtime.ts`)

1. **Pre-truncated persisted cascade invalidation (`#computeTrajectoryVerification`)**:
   - Inspects `allMeta = Array.isArray(metaRes?.generatorMetadata) ? metaRes.generatorMetadata : []` via `detectSilentContextTruncation(allMeta)`.
   - On non-null detection, clears `working` (`cascadeId = ''`, `turnAnchors = []`, `lastStepCount = 0`, `lastMetaCount = 0`, `dirty = false`, `verified = true`) and returns `{ ok: false, verifiedSnapshot: working, staleCascadeIdToDelete: staleCascadeId }`.
   - In `#verifySessionTrajectory`, guards stale deletion with `epochCurrent && res.staleCascadeIdToDelete !== null && !this.#isCascadeTrackedLocally(res.staleCascadeIdToDelete)` so a concurrent `resetSession()` never suffers a duplicate delete.
2. **Step 4 post-fork metadata calibration & truncation check**:
   - Fetches trailing steps and metadata concurrently via `Promise.all([fetchTrajectoryStepsFrom(...), host.client.getCascadeTrajectoryGeneratorMetadata(...)])`.
   - If `detectSilentContextTruncation(forkedMeta) !== null`, fails closed: calls `cleanupCreatedCascade()`, calls `reportRecoveryFailure('runtime: forked cascade contains silent context truncation', truncationErr)`, and returns `false`.
   - Allocates `copiedAnchors` once after `Promise.all` passes, clamping prior anchors to `forkedMetaCount = forkedMeta.length` and setting the final copied anchor's `stepCount = forkedStepCount` and `metaCount = forkedMetaCount`, and assigns `forkedSession.lastMetaCount = forkedMetaCount` so `baselineMetaCount` on the first post-fork turn matches actual `generatorMetadata.length` even after an earlier tool-round metadata RPC failure.
3. **Poisoned-session eviction & post-cancel cascade deletion**:
   - `#evictPoisonedSession(session, expectedEpoch?)`: guards disposal, epoch mismatch, and session identity; deletes `session` from `#sessions`, `#persistedSessions`, `#verifiedPersistedCascades`, and `#parkedSessions`; clears `turnAnchors`, sets `dirty = true`, `verified = false`; persists via `#persistSessionsSync()`; returns `poisonedCid`.
   - `#drainTurnWithContinuations`: on `rawEvent.type === 'error'` for persistent turns, if `isSilentContextTruncationError(rawEvent.error)` clears `activeTurn`, calls `#evictPoisonedSession`, and records `state.outcome.poisonedCascadeId`; otherwise clears `#parkedSessions`, sets `dirty = true`, calls `#clearSessionVerified` when `!keepActiveTurnForCancelSettle`, and saves.
   - `#settleInterruptedTurn`: accepts optional `deleteAfterCancelCascadeId?: string | null` and returns `Promise<string | null>`. After `try { ... } finally { ... }`, resolves `poisonedCid = deleteAfterCancelCascadeId ?? (turn.silentTruncationDetected ? this.#evictPoisonedSession(session, expectedEpoch) : null)` and deletes it when `poisonedCid !== null && this.#client !== null`. Main `runTurn` `finally` skips duplicate deletion when `deleteCid === deletedPoisonedCid`.
   - `#teardownParkedTurn(session)`: marks `dirty = true`, calls `#clearSessionVerified(session)`, persists, cancels `staleTurn`, and if `staleTurn.silentTruncationDetected`, evicts via `#evictPoisonedSession(session)` and deletes `poisonedCid`.
4. **Re-verification invariant on unsettled dirty turns**:
   - `#clearSessionVerified(session)` clears `session.verified = false` and deletes `verifiedCascadeKey(session.sessionId, session.cascadeId)` across all four unsettled dirty paths (`runTurn` `finally`, `#drainTurnWithContinuations` error path, `#settleInterruptedTurn` pre-cancel, and `#teardownParkedTurn`), forcing `#computeTrajectoryVerification` on the next turn.

### 4.5 Curated Mod Checks, Staging & Daemon Reload

1. `doorstop/tests/test_doorstop.c` asserts `spec->patch_count == 6` for `"context-1m"`.
2. `doorstop/scripts/test.mjs` asserts `patchCount: 6` and all 6 symbol suffixes (`model_config.ModelDetailsToModelInfo`, `utils.GetCheckpointConfig`, `config.applyCheckpointExperimentOverride`, `(*TrajectoryChatConverter).TrajectoryToChatMessages`, `serializers.DefaultSerializer.serialize`, `serializers.DefaultSerializer.finalizeMCDI`).
3. `tests/doorstop.test.mjs` and `tests/pin-lgsvr.test.mjs` cover `(6 patches applied, ...)` log fixtures.
4. `docs/specs/pi-agy-lgsvr-mva.md` links here from `context-1m` (total `48` patches across `22` mods); `AGENTS.md` and `README.md` include this file in the authoritative specification list.
5. `npm run pin:lgsvr` stages `lgsvr-mods/context-1m.json` into `vendor/lgsvr/lgsvr-mods/context-1m.json` and verifies all `48` patches against `language_server.exe`'s Go pclntab; `src/daemon.ts` includes deployed `lgsvr-mods/*.json` in `buildHash` for automatic drain-and-restart.

---

## 5. Verification Gates

All checks execute offline against local fakes and ephemeral `127.0.0.1` sockets, plus local binary verification:

1. `npm run check` (`tsc --noEmit`)
2. `npm run test:doorstop` (C11 doorstop unit tests, 22-mod parity validation, `dbghelp.dll` build)
3. `npm test` (`tests/turn-coordinator.test.mjs`, `tests/runtime.test.mjs`, `tests/daemon.test.mjs`, `tests/pi-adapter.test.mjs`, `tests/doorstop.test.mjs`, `tests/pin-lgsvr.test.mjs`, and remaining offline unit/integration suites)
4. `npm run pin:lgsvr` and `npm run pin:lgsvr -- --check` (`22/22` mods, `48` patches verified against Go pclntab)
