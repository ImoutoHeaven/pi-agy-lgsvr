# Spec: Native `/tree` Branch Preservation & Mid-Turn Tool-Batch Anchors

## 1. Problem & Root Cause

When Pi uses `/tree` (in-session branch navigation) or `/fork` (new-session branching) against `pi-agy-lgsvr`, two avoidable degradations occur that are **caused by our L2/L3 state management choices rather than `language_server.exe` RPC limitations**:

1. **A1 — Mid-turn tool-batch boundary degradation**: `LgsvrRuntime` currently records `TurnAnchor` entries only at full-turn `CASCADE_RUN_STATUS_IDLE` settlement (`#finalizeSessionDone`) or verified `cancelAndSettle()` interrupts (`#finalizeSessionCanceled`). If Pi `/tree` or `/fork` lands after an intermediate completed tool batch (`assistant(toolCalls) + toolResults`) inside a multi-round turn, Step 4/5 can only revert/fork back to the *previous* turn's anchor and must replay all intermediate tool calls and results as `<conversation_history>` prose.
2. **A2 — Destructive `/tree` branch loss**: Step 4 (`RevertToCascadeStep`) currently mutates the active `cascadeId` in place and truncates `session.turnAnchors` whenever a same-session rewind targets a non-tip anchor. Hopping back to the previous sibling branch via `/tree` loses that branch's native trajectory and forces `<conversation_history>` delta replay (or Step 6 full rebuild).

### Out of Scope (Inherent Cascade Invariants — Intentionally Skipped)

- **Mid-parallel-batch splitting** (e.g., selecting 1 of 3 concurrent `toolResult`s emitted by a single `PLANNER_RESPONSE`): breaks Cascade's `PLANNER_RESPONSE.toolCalls` pairing invariant; falls back to the preceding anchor + `<conversation_history>`.
- **Edited historical messages or changed `systemPrompt`**: Cascade trajectories are append-only immutable prefixes; mutations fall back to Step 6 `StartCascade`.
- **Pre-`IDLE` speculative sub-anchor persistence**: sub-anchor `stepCount`s are derived strictly from authoritative `GetCascadeTrajectorySteps` (`newSteps` / `deltaSteps`), never from streaming heuristics.
- **New persistence files, `sessions.json` schema version bump, new RPCs, or new config knobs**: none are needed.

---

## 2. Axiomatic Design & Layer Boundaries

The design decouples the two requirements cleanly across the existing L0–L3 DAG (`src/types.ts` -> `src/doorstop.ts` -> `src/turn-coordinator.ts` -> `src/runtime.ts`), one doorstop mod (`lgsvr-mods/allow-midturn-fork.json`), plus offline test-fixture alignment (`tests/fake-lgsvr.mjs`, `tests/runtime.test.mjs`, `tests/turn-coordinator.test.mjs`, `tests/doorstop.test.mjs`, `tests/types.test.mjs`). **Zero changes** to L1 (`connect-client.ts`, `mcp-bridge.ts`), L4 (`pi-adapter.ts`), L5 (`index.ts`), or the public L3 -> L4 `TurnEvent` stream contract.

| Functional Requirement (FR) | Design Parameter (DP) | Layer |
| --- | --- | --- |
| **FR1**: Native revert/fork at any completed intermediate tool-batch boundary inside a multi-round turn | **DP1**: Record authoritative mid-turn tool-batch `TurnAnchor`s on `IDLE` / `cancelAndSettle` from `ActiveTurnHandle` trajectory facts + Step 1 round metadata, paired with doorstop mod `allow-midturn-fork` bypassing `language_server.exe`'s local-only `fork.requireForkAtTurnBoundary` guard | Doorstop + L0 + L2 + L3 |
| **FR2**: Lossless `/tree` navigation back and forth across sibling branches within one `sessionId` | **DP2**: Tip-only Step 4 + unified Step 5 fork-on-branch + owned archived branches in `#persistedSessions` (`sessions.json` v1) with zero-copy tip adoption | L3 |

DP1 and DP2 are strictly orthogonal (lower-triangular): DP1 only appends valid `TurnAnchor` entries to `turnAnchors[]`; DP2 only governs how active sessions and owned archived branches are selected, archived, forked, and switched.

---

## 3. DP1: Mid-Turn Tool-Batch Sub-Anchors

### 3.1 L0 & L2 Contract (`src/types.ts`, `src/turn-coordinator.ts`)

Keep `TurnEvent` unchanged so internal `CortexStep` wire DTOs never leak across the L3 -> L4 boundary (`onProviderStreamEvent`). Consolidate all L2 -> L3 trajectory-fact accessors onto `ActiveTurnHandle`:

- Add three read-only getters to `ActiveTurnHandle` (`src/types.ts`) and `TurnCoordinator` (`src/turn-coordinator.ts`):
  1. `readonly activePlannerStepIndex: number` — returns `#activePlannerStepIndex`.
  2. `readonly phaseMetaWatermark: number` — returns `#phaseMetaWatermark`.
  3. `readonly settledDeltaSteps: readonly CortexStep[] | undefined` — populated in `TurnCoordinator.#settleIdle()` with the `newSteps` slice already fetched from `fetchTrajectoryStepsFrom(this.#client, this.cascadeId, this.#baselineStepCount, settleOpts)` right before pushing the `done` event (`undefined` before clean `IDLE` settlement). Zero extra RPCs.
- Note: `CancelTurnResult` already exposes `deltaSteps?: readonly CortexStep[]` from `cancelAndSettle()`.

### 3.2 L3 Round Recording & Invalidation Guards (`src/runtime.ts`)

In `LgsvrRuntime`, track per-turn tool-round state in memory via two `ActiveTurnHandle`-scoped weak structures (automatically GC'd, never serialized):

```ts
interface PendingToolRound {
  readonly prefixKeys: readonly string[];
  readonly plannerStepIndex: number;
  readonly metaCount: number;
  readonly knownTools: Readonly<Record<string, string>>;
  readonly routedViaCallTool: readonly string[];
}

interface TurnSubAnchorState {
  readonly rounds: PendingToolRound[];
  readonly taintedPlannerSteps: Set<number>;
}
```

- `#turnSubAnchors = new WeakMap<ActiveTurnHandle, TurnSubAnchorState>()`
- `#continuationTurns = new WeakSet<ActiveTurnHandle>()` — whenever `#drainTurnWithContinuations` spawns a `continuationTurn` after `stopReason === 'length'`, immediately call `this.#continuationTurns.add(continuationTurn)`.

When **Step 1 (`resumeWithToolResults`)** executes on a persistent session with `expectedTurn`:
1. If `this.#continuationTurns.has(expectedTurn)`: skip recording (continuation turns inject synthetic `CONTINUE_PROMPT` `USER_INPUT` steps absent from Pi's transcript, and this check persists across any number of Step 1 resumes on `continuationTurn`).
2. Let `plannerIdx = expectedTurn.activePlannerStepIndex`. If `plannerIdx < 0`, skip.
3. **Split-batch tainting guard**: if `queuedUserMessages.length > 0` (mid-turn human steering `USER_INPUT` injected via `MESSAGE_DELIVERY_STRATEGY_NEXT_INVOCATION`), **mark `plannerIdx` tainted** in `taintedPlannerSteps` AND **remove any prior `PendingToolRound` with `round.plannerStepIndex === plannerIdx`**, then skip recording. (Prevents a staggered split batch on the same `PLANNER_RESPONSE` where Batch 1 had no steer and Batch 2 had a steer from leaving a mismatched Batch-1-only `prefixKeys` entry paired with Batch 1+2's steps.)
4. If `taintedPlannerSteps.has(plannerIdx)`: skip recording.
5. Otherwise, immediately after committing `existingSession.knownTools` / `existingSession.routedViaCallTool` and before `expectedTurn.resumeWithToolResults(...)`, record:
   ```ts
   {
     prefixKeys: [...incomingPrefixKeys],
     plannerStepIndex: plannerIdx,
     metaCount: expectedTurn.phaseMetaWatermark,
     knownTools: Object.fromEntries(existingSession.knownTools),
     routedViaCallTool: Array.from(existingSession.routedViaCallTool),
   }
   ```

### 3.3 Authoritative Sub-Anchor Extraction & Commit (`src/runtime.ts`)

#### Pure Extractor: `extractCompletedToolRoundAnchors(state, deltaSteps, finalStepCount, finalMetaCount)`

- If `!state || state.rounds.length === 0 || deltaSteps.length === 0`, return `[]`.
- Let `deltaStartIndex = finalStepCount - deltaSteps.length`.
- Deduplicate `state.rounds` by `plannerStepIndex` keeping the **latest** round per `plannerStepIndex` (handles staggered `microSettleMs` split batches on the same `PLANNER_RESPONSE`), skip any index in `state.taintedPlannerSteps`, and sort by `plannerStepIndex` ascending.
- For each `round` where `round.plannerStepIndex >= deltaStartIndex`:
  1. Let `plannerOffset = round.plannerStepIndex - deltaStartIndex`.
  2. Require `deltaSteps[plannerOffset]` to be `CORTEX_STEP_TYPE_PLANNER_RESPONSE` with `status === 'CORTEX_STEP_STATUS_DONE'`.
  3. Scan forward from `offset = plannerOffset + 1` until the next `CORTEX_STEP_TYPE_PLANNER_RESPONSE` step or the end of `deltaSteps`.
  4. Require:
     - At least 1 step in the scanned range;
     - Every step in the scanned range satisfies `isToolExecutionStepType(step.type)` (`GENERIC` or `MCP_TOOL`) AND `step.status === 'CORTEX_STEP_STATUS_DONE'`.
     - If any `USER_INPUT`, `ERROR_MESSAGE`, `CANCELED`, or non-`DONE` step appears in this range, **skip this round**.
  5. Compute `stepCount = deltaStartIndex + lastToolOffset + 1` (requiring `stepCount < finalStepCount`).
  6. Emit `TurnAnchor` with clamped `metaCount`:
     ```ts
     {
       prefixKeys: [...round.prefixKeys],
       stepCount,
       metaCount: Math.min(round.metaCount, finalMetaCount),
       knownTools: { ...round.knownTools },
       routedViaCallTool: [...round.routedViaCallTool],
     }
     ```

#### Dedicated Append Helper: `#appendSubAnchors(session, subAnchors)`

Never reuse `#commitSessionAnchor()` for sub-anchors (which clears `dirty` and overwrites `lastStepCount`/`knownTools`). Instead, `#appendSubAnchors(session, subAnchors)` iterates `subAnchors` in ascending `stepCount` order and pushes each anchor onto `session.turnAnchors` only if its `stepCount` is strictly greater than the current trailing anchor's `stepCount` (if any) and its `prefixKeys` differs from the trailing anchor's `prefixKeys`. It does **not** mutate `session.dirty`, `session.lastStepCount`, `session.lastMetaCount`, `session.knownTools`, or `session.activeTurn`.

#### Commit Points

1. **Clean `IDLE` settlement (`#finalizeSessionDone(boundSession, incomingPrefixKeys, outcome, currentTurn)`)**:
   - If `currentTurn.settledDeltaSteps !== undefined`, extract sub-anchors via `extractCompletedToolRoundAnchors(this.#turnSubAnchors.get(currentTurn), currentTurn.settledDeltaSteps, outcome.finalStepCount, outcome.finalMetaCount)` and call `this.#appendSubAnchors(boundSession, subAnchors)` immediately before `#commitSessionAnchor(...)` commits the final `IDLE` anchor and persists `sessions.json`.
2. **Post-interrupt settlement (`#settleInterruptedTurn`)**:
   - When `canAttemptCancelAnchor === true` and `cancelResult.settledIdle === true && cancelResult.deltaSteps !== undefined && cancelResult.finalStepCount !== undefined` (and `!this.#disposed && epoch/hostGeneration/session/activeTurn` match):
     - Let `finalMetaCount = cancelResult.finalMetaCount ?? session.lastMetaCount`.
     - Extract earlier completed sub-anchors via `extractCompletedToolRoundAnchors(this.#turnSubAnchors.get(turn), cancelResult.deltaSteps, cancelResult.finalStepCount, finalMetaCount)`.
     - **Case 2a (`isValidCanceledAnchorResult(...) === true`)**: call `this.#appendSubAnchors(session, subAnchors)`, then `this.#finalizeSessionCanceled(session, anchorPrefixKeys, cancelResult)` (sets `dirty = false`, updates `lastStepCount`/`lastMetaCount`, persists `sessions.json`).
     - **Case 2b (`isValidCanceledAnchorResult(...) === false && subAnchors.length > 0`)**: call `this.#appendSubAnchors(session, subAnchors)`, update `session.lastStepCount = Math.max(session.lastStepCount, cancelResult.finalStepCount)` and `session.lastMetaCount = Math.max(session.lastMetaCount, finalMetaCount)`, keep `session.dirty = true`, and call `this.#syncResidentToPersistedAndSave(session)` so the verified earlier sub-anchors survive crash/eviction/restart.
- **Verification compatibility**: `isValidVerifiedAnchor()` already accepts any final step where `type !== 'CORTEX_STEP_TYPE_USER_INPUT'` and `status === 'CORTEX_STEP_STATUS_DONE' || status === 'CORTEX_STEP_STATUS_CANCELED'`, so mid-turn `DONE` `GENERIC`/`MCP_TOOL` anchors pass restart verification unchanged.

---

## 4. DP2: Non-Destructive Branch Preservation & Zero-Copy Branch Switch

### 4.1 Persistence Model (`sessions.json` `version: 1` Backwards-Compatible)

Add one optional field to `PersistedCascadeSession` (leaving `CascadeSession` unchanged):

```ts
interface PersistedCascadeSession {
  // ...existing fields unchanged...
  ownerSessionId?: string;
}
```

- Helper `makeArchivedBranchKey(cascadeId: string): string` returns `` `branch:${cascadeId}` ``. Ownership is determined **strictly by `entry.ownerSessionId === sessionKey`**, never by parsing `sessionId`.
- **Trust-boundary sanitization (`parsePersistedSessionEntries`)**: strip any invalid `ownerSessionId` loaded from disk — retain `ownerSessionId` **only** when `typeof raw['ownerSessionId'] === 'string' && raw['ownerSessionId'].length > 0 && raw['ownerSessionId'] !== raw['sessionId']`; otherwise delete/omit the field.
- **Preserving `ownerSessionId` on serialization**: `serializeSessionForDisk(session, ownerSessionId?)` accepts an optional `ownerSessionId?: string` and includes it when non-empty. Every verification write-back path (`#findVerifiedForkCandidates`, `#tryForkCrossSlotPeer`, and Step 3a owned-branch verification) MUST pass `currentPersisted.ownerSessionId` to `serializeSessionForDisk(...)` so lazy verification never strips `ownerSessionId` or causes spurious `sessions.json` rewrites.
- **Raw lookup guard (`#getOrReloadResidentSession`)**: skip any `#persistedSessions` entry where `persisted.ownerSessionId !== undefined` so direct session reload never hydrates an archived branch record.
- Older runtimes reading `sessions.json` ignore the unknown `ownerSessionId` field and treat archived entries as ordinary persisted peers.

### 4.2 Unified Archiving, Zero-Copy Tip Adoption & Fork-on-Branch Flow (`src/runtime.ts`)

Define two small internal helpers:
- **`#archiveSessionToBranch(session: CascadeSession, ownerSessionId: string): void`**:
  - Precondition: `session.cascadeId.length > 0 && session.turnAnchors.length > 0`.
  - Compute `branchKey = makeArchivedBranchKey(session.cascadeId)`.
  - Build `archived = serializeSessionForDisk(session, ownerSessionId)` with `archived.sessionId = branchKey`.
  - Store `this.#persistedSessions.set(branchKey, archived)`.
  - Migrate `#verifiedPersistedCascades`: delete `verifiedCascadeKey(session.sessionId, session.cascadeId)`; if `session.verified`, add `verifiedCascadeKey(branchKey, session.cascadeId)`.
- **`#retireSupersededSession(currentSession: CascadeSession | undefined, sessionKey: string, newCascadeId: string): string | null`**:
  - Used by **both Step 5 and Step 6** right before installing the replacement session into `#sessions.set(sessionKey, ...)`:
  - If `currentSession === undefined || currentSession.cascadeId.length === 0 || currentSession.cascadeId === newCascadeId`, return `null`.
  - If `currentSession.verified && currentSession.turnAnchors.length > 0`: call `this.#archiveSessionToBranch(currentSession, sessionKey)` and return `null` (do **not** delete). This also preserves Branch A if `/tree` jumps to the session root before Turn 1 and hits Step 6.
  - Otherwise (zero valid anchors): return `currentSession.cascadeId` for best-effort `DeleteCascadeTrajectory` (still guarded by `!this.#isCascadeTrackedLocally(cid)` after `#sessions` / `#persistedSessions` are updated).

Now the 6-step dispatch stays linear with **zero duplicated `ForkConversation` code**:

1. **Step 3a — Owned Archived Branch Zero-Copy Tip Adoption (Pre-Step-3)**:
   - Runs for persistent `sessionKey` after `currentSession` is loaded and verified.
   - Let `currentMatchLen = currentSession?.verified ? (findLongestMatchingAnchorAnyTail(currentSession.turnAnchors, incomingPrefixKeys)?.anchor.prefixKeys.length ?? 0) : 0`.
   - Collect all `#persistedSessions` entries `B` where `B.ownerSessionId === sessionKey && B.cascadeId.length > 0 && B.cascadeId !== currentSession?.cascadeId` whose **tip anchor** (`index === B.turnAnchors.length - 1`) is a strict prefix of `incomingPrefixKeys` with `prefixKeys.length > currentMatchLen`.
   - Sort candidates by `matchLen` desc, `!B.dirty` desc, `B.lastUsedAt` desc.
   - Iterate candidates:
     - Let `branchKey = B.sessionId` and `snapshot = hydrateSessionFromDisk(B)` (marking `snapshot.verified = true` if `this.#verifiedPersistedCascades.has(verifiedCascadeKey(branchKey, B.cascadeId))`).
     - If `!snapshot.verified`:
       - Run `res = await this.#computeTrajectoryVerification(host, snapshot, request.signal)`.
       - Re-check `if (!isEpochCurrent() || request.signal?.aborted)` -> stop/throw canceled.
       - If `!res.ok`: delete `branchKey` from `#persistedSessions`, delete `verifiedCascadeKey(branchKey, B.cascadeId)`, call `this.#persistSessionsSync()`, schedule `DeleteCascadeTrajectory(res.staleCascadeIdToDelete)` if non-null, and `continue`.
       - If `res.ok`: add `verifiedCascadeKey(branchKey, B.cascadeId)`, write back `nextPersisted = serializeSessionForDisk(res.verifiedSnapshot, sessionKey)` (preserving `branchKey` and `ownerSessionId`) to `#persistedSessions` and persist if changed; set `snapshot = res.verifiedSnapshot`.
       - Recompute `verifiedMatch = findLongestMatchingAnchorAnyTail(snapshot.turnAnchors, incomingPrefixKeys)`. If `verifiedMatch === null || verifiedMatch.index !== snapshot.turnAnchors.length - 1 || verifiedMatch.anchor.prefixKeys.length <= currentMatchLen`, `continue` to next candidate.
     - **Atomic adoption**:
       - If `currentSession === undefined`: bump `B.lastUsedAt = Date.now()` in `#persistedSessions` first (so `#persistSessionsSync()` inside capacity eviction cannot LRU-evict `B`), run `await this.#ensureSessionCapacity(sessionKey)`, and re-check `isEpochCurrent() && !request.signal?.aborted && this.#persistedSessions.has(branchKey)`.
       - In memory (before any `#persistSessionsSync()`):
         1. If `currentSession !== undefined && currentSession.verified && currentSession.cascadeId.length > 0 && currentSession.turnAnchors.length > 0 && currentSession.cascadeId !== snapshot.cascadeId`: call `this.#archiveSessionToBranch(currentSession, sessionKey)`.
         2. Delete `branchKey` from `#persistedSessions` and `verifiedCascadeKey(branchKey, snapshot.cascadeId)` from `#verifiedPersistedCascades`.
         3. Rewrite **`snapshot.sessionId = sessionKey`**, `snapshot.verified = true`, `snapshot.lastUsedAt = Date.now()`, install `this.#sessions.set(sessionKey, snapshot)`, set `currentSession = snapshot`.
         4. Persist once via `this.#syncResidentToPersistedAndSave(snapshot)`.
       - Break and proceed straight into normal **Step 3** (if `!snapshot.dirty && isUserOnlyTail`) or **Step 4** (if `snapshot.dirty` or non-user-only tail). Zero `ForkConversation`, zero `<conversation_history>`.
   - *(Owned archived branches that match at a **non-tip** anchor are intentionally not handled in Step 3a — Step 5 already discovers, verifies, and forks them with zero code duplication and zero premature archiving.)*

2. **Step 3 — Live Prefix Continuation**: unchanged.

3. **Step 4 — Tip-Only In-Place `RevertToCascadeStep`**:
   - Compute `match = findLongestMatchingAnchorAnyTail(currentSession.turnAnchors, incomingPrefixKeys)`.
   - Check whether any owned archived branch (`B.ownerSessionId === sessionKey && B.cascadeId !== currentSession.cascadeId`) has a candidate anchor with `prefixKeys.length > match.anchor.prefixKeys.length`.
   - **If `match !== null && match.index === currentSession.turnAnchors.length - 1` (tip anchor) AND no owned archived branch has a strictly longer candidate match**: run existing in-place `RevertToCascadeStep` logic (cleans dirty tail or non-user-only delta with zero valid later anchors lost).
   - **Otherwise (non-tip match on `currentSession`, OR an owned archived branch has a strictly longer non-tip candidate)**: save `revertFallback = match` and **skip Step 4** directly to Step 5 so `currentSession` is preserved (or the longer owned branch is forked natively) via `ForkConversation`.

4. **Step 5 — Single Unified `ForkConversation` Path (Self, Owned Branches, Peers, Cross-Slot)**:
   - `#findVerifiedForkCandidates` searches `currentSession` (`isSelf`), owned archived branches (`isOwnedBranch = persisted.ownerSessionId === targetSessionKey`), and external peers in `#sessions` / `#persistedSessions`, ranking by:
     1. `anchor.prefixKeys.length` descending;
     2. On equal `matchLen`: **`isSelf` (tier 0) < `isOwnedBranch` (tier 1) < external peer (tier 2)**. (Keeps a session's own `/tree` forks self-contained and avoids verifying unrelated peers when the session's own cascade already has the exact same prefix.)
   - Because `runTurn` for `targetSessionKey` already holds `#sessionLocks.get(targetSessionKey)`, `#findVerifiedForkCandidates` treats `isOwnedBranch` as lock-owned (`wasIdleBefore: true`, `stillIdle: true`) so lazy verification write-back (preserving `ownerSessionId`) and stale-branch deletion run on the first Step 5 scan, while external sessions' archived branches remain gated by `#isPeerUnlockedAndIdle(peerId, resident, persisted.ownerSessionId)`.
   - On `ForkConversation` success (including `extraForkSteps` `SYSTEM_MESSAGE` alignment): call `const cascadeToDelete = this.#retireSupersededSession(currentSession, sessionKey!, forkRes.newCascadeId)` right before installing `forkedSession` into `#sessions.set(sessionKey!, forkedSession)` and calling `#syncResidentToPersistedAndSave(forkedSession)`. Call `DeleteCascadeTrajectory(cascadeToDelete)` only when `cascadeToDelete !== null && !this.#isCascadeTrackedLocally(cascadeToDelete)`.
   - **Step 4 resilience fallback**: if Step 5 finishes with `targetCascadeId === null` (all fork candidates failed with non-cancel errors) and `revertFallback !== null && currentSession !== undefined && isEpochCurrent()`, run in-place `RevertToCascadeStep` on `currentSession` at `revertFallback` before falling through to Step 6. (No duplicate self-fork retry occurs because `triedCascadeIds` is scoped to Step 5.)

5. **Step 6 — Fresh Cascade (`StartCascade`)**:
   - Uses the same `#retireSupersededSession(currentSession, sessionKey, targetCascadeId)` helper so jumping to session root (before Turn 1) archives `currentSession` instead of deleting it.

### 4.3 Concurrency, Cleanup, Eviction & Cross-Slot Invariants

- **Cross-session lock safety (`#isPeerUnlockedAndIdle`)**: update `#isPeerUnlockedAndIdle(peerId, resident, ownerSessionId?)` to also return `false` when `ownerSessionId !== undefined && this.#sessionLocks.has(ownerSessionId)`. Prevents another session's Step 5 peer scan from verifying, mutating, or deleting `branch:<cid>` while its owner holds `#sessionLocks.get(ownerSessionId)`.
- **`resetSession(sessionId)`**: collect all owned archived branches (`entry.ownerSessionId === sessionId`) **before** the `if (!resident && !persisted) return` check. Remove every matched archived branch from `#persistedSessions`, call `#deleteVerifiedPersistedBySessionId(branchKey)` for each, and include all their `cascadeId`s in `overflowOrDeletedCascades` for `DeleteCascadeTrajectory`.
- **256-entry LRU (`#persistSessionsSync`)**: archived branches live in `#persistedSessions` and compete naturally by `lastUsedAt` under `MAX_PERSISTED_SESSIONS = 256`, with automatic `DeleteCascadeTrajectory` on eviction. (Archived branches are never pinned by `resident` since they are not in `#sessions`.)
- **Cross-slot direct migration (`#tryMigrateCrossSlotDirectSession`)**: guard `entry.ownerSessionId === undefined` when matching `entry.sessionId === sessionKey`.

---

## 5. Risks, Shortcuts & Verification Plan

### Shortcuts Recorded

- `shortcut: Sub-anchors are committed only upon authoritative IDLE or cancelAndSettle() deltaSteps inspection rather than mid-stream, and are not extracted when canAttemptCancelAnchor is false (e.g., steered/errored interrupt) or across max_tokens continuation turns; if interrupted/crashed in those paths, recovery falls back to the last persisted TurnAnchor + <conversation_history>. Upgrade only if mid-turn crash recovery requires live per-round GetCascadeTrajectorySteps polling.`
- `shortcut: Owned archived branches share the global 256-entry sessions.json LRU cap with normal sessions; upgrade to a per-session branch cap only if heavy /tree users routinely exceed 256 total branches.`
- `shortcut: Cross-slot direct migration (#tryMigrateCrossSlotDirectSession) migrates only the active sessionKey entry, not its archived sibling branches in the old slot; rewinding to a branch archived in another slot relies on Step 5 #tryForkCrossSlotPeer (or a local non-tip fork). Upgrade to batch-migrate ownerSessionId entries only if multi-slot /tree hopping becomes common.`

### Real-Server Pre-Implementation Gate (Verified)

Live PoC against real `language_server.exe` verified:
1. Multi-round tool turn (`U1 -> P1(poc_tool_a, poc_tool_b) -> G1(DONE), G2(DONE) -> P2(poc_tool_c) -> G3(DONE) -> P3(DONE)`).
2. Unpatched `language_server.exe` rejects `ForkConversation({ sourceCascadeId, forkAtStepIndex: 3 })` locally inside `google3/third_party/jetski/cortex/fork/fork.requireForkAtTurnBoundary` (`step 4 is CORTEX_STEP_TYPE_PLANNER_RESPONSE`), whereas `RevertToCascadeStep({ cascadeId, stepIndex: 3, conversationOnly: true })` succeeds natively (`steps.length === 4`).
3. With doorstop mod `allow-midturn-fork` (`google3/third_party/jetski/cortex/fork/fork.requireForkAtTurnBoundary` offset 0 `4c 8d 64 24 80 4d 3b 66 10 0f 86` -> `31 c0 31 db c3` returning `nil` error), `ForkConversation(forkAtStepIndex: 3)` succeeds (`forkExtra = 1` trailing `SYSTEM_MESSAGE`, `metaCount = 1`), and upstream continuation passes on **both** Claude (`MODEL_PLACEHOLDER_M403`) and Gemini (`MODEL_GOOGLE_GEMINI_2_5_FLASH`): prior tool results (`ALPHA_771`, `BETA_882`) are recalled, later-round results (`GAMMA_993`) are absent, and the original cascade remains untouched.

### Doorstop Mod & Offline Test Scope

0. **Doorstop mod (`lgsvr-mods/allow-midturn-fork.json` + `REQUIRED_MOD_NAMES`)**:
   - Add `lgsvr-mods/allow-midturn-fork.json` patching `google3/third_party/jetski/cortex/fork/fork.requireForkAtTurnBoundary` at offset `0` (`expected: "4c 8d 64 24 80 4d 3b 66 10 0f 86"`, `patch: "31 c0 31 db c3"`).
   - Register `'allow-midturn-fork'` in `REQUIRED_MOD_NAMES` (`src/types.ts`, lexicographical order, 21 total mods), update `src/doorstop.ts` count comment, `doorstop/scripts/test.mjs`, `tests/types.test.mjs`, and `tests/doorstop.test.mjs`.
1. **Test fixture (`tests/fake-lgsvr.mjs`)**:
   - Update `validBoundary` in `ForkConversation` (`requireForkAtTurnBoundary`) to also allow `isToolExecutionStepType(targetStep.type) && targetStep.status === 'CORTEX_STEP_STATUS_DONE' && nextStep?.type === 'CORTEX_STEP_TYPE_PLANNER_RESPONSE'`.
2. **New L2 tests (`tests/turn-coordinator.test.mjs`)**:
   - Verify `activePlannerStepIndex`, `phaseMetaWatermark`, and `settledDeltaSteps` populated on `IDLE` `done` without altering `TurnEvent` shape.
3. **New L3 tests (`tests/runtime.test.mjs`)**:
   - **DP1 happy path**: 2-round tool turn (`U1 -> T1 -> T2 -> final reply`); `/tree` (same `sessionId`) and `/fork` (new `sessionId`) to after `T1`'s `toolResult` both `ForkConversation` at `T1`'s exact `DONE` tool step with zero `<conversation_history>`.
   - **DP1 guards**:
     - Split-batch + steered round on same `plannerStepIndex` invalidates the earlier batch's `PendingToolRound` (no mismatched prefix/stepCount).
     - `max_tokens` continuation turn suppresses sub-anchor recording across multiple Step 1 resumes via `#continuationTurns`.
     - Interrupted Round 2 (`cancelAndSettle`): Round 1's completed sub-anchor is committed even when Round 2 fails cancel-anchor validation (persisted to `sessions.json` with `dirty = true`, `lastStepCount >= cancelResult.finalStepCount`, clamped `metaCount`).
     - Mid-parallel-batch split (1 of 2 parallel tools): falls back cleanly to prior anchor + `<conversation_history>`.
   - **DP2 branch preservation & zero-copy switch**:
     - Branch A Turn 2 (`cid-A`) -> `/tree` to Turn 1 -> Branch B (`cid-B` via `ForkConversation`, `cid-A` archived with `ownerSessionId`, NOT deleted).
     - `/tree` back to Branch A Turn 2 -> zero-copy adoption (`adopted.sessionId === sessionKey`, `cid-B` archived, Step 3 runs with 0 `ForkConversation`, 0 `RevertToCascadeStep`, 0 `<conversation_history>`).
     - `/tree` back to Branch B Turn 2 -> zero-copy adoption back to `cid-B`.
     - `/tree` to session root (before Turn 1, Step 6 `StartCascade`) archives Branch A instead of deleting it.
     - Owned branch verification write-back preserves `ownerSessionId` (never orphaned by peer scan or non-winning verification) and respects `#sessionLocks.has(ownerSessionId)`.
     - `resetSession(sessionId)` deletes active cascade AND all `ownerSessionId === sessionId` archived branches even when direct `resident`/`persisted` is absent.
     - Dirty tip recovery still uses in-place Step 4 `RevertToCascadeStep`; non-tip `ForkConversation` failure falls back cleanly to Step 4 `RevertToCascadeStep` without duplicate self-fork retry.
     - `parsePersistedSessionEntries` strips invalid/self-referential `ownerSessionId` values.
4. **Existing test updates (`tests/runtime.test.mjs`)**:
   - Update clean non-tip same-session rewind assertions (`Test 6d`, `Test 14`, `Test 23b`, and `appendPromptSections` test) to assert non-destructive fork-on-branch, while keeping dedicated dirty-tip Step 4 `RevertToCascadeStep` coverage.
   - Update `Test 20` to reflect the deterministic Step 5 tie-break order (`isSelf < isOwnedBranch < external peer`) and fallback to external peer when `isSelf` fails.
