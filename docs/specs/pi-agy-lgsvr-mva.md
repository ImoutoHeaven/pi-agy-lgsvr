# `pi-agy-lgsvr` MVA Technical Specification (v4)

## 1. Overview & Locked Decisions

`pi-agy-lgsvr` is a greenfield Pi Coding Agent provider extension (`provider: "antigravity-lgsvr"`) that drives Google Antigravity's official `language_server.exe` directly over local Connect-RPC HTTP (`exa.language_server_pb.LanguageServerService`) using the **Cascade RPC** path.

### Locked Invariants

1. **Official Language Server Auth & Routing Only**: No OAuth token extraction or thin shim to internal Google APIs. Official `language_server.exe` handles authentication (OS keyring via `--subclient_type hub --app_data_dir antigravity`), token refresh, and upstream model routing while isolating all local state under `--gemini_dir <isolatedHome>`.
2. **Cascade RPC Path (No ACP, No `agy -p`)**: All turns, streaming, cancellation, rollback, fork, model catalog, auth status, and quota reads go through `LanguageServerService` Connect-RPC endpoints. Zero ACP stdio JSON-RPC, zero `agy usage` CLI shelling, zero manual SQLite trajectory DB truncation (`truncateSessionDb`), and zero log scraping.
3. **Doorstop-Only Production Execution**: Production runtime strictly requires `doorstop` (`dbghelp.dll` + all 16 required `lgsvr-mods/*.json` enabled alongside `language_server.exe`). `LgsvrConfig` has **no** `requireDoorstop` disable knob; `AGY_DOORSTOP_DISABLE=1`, missing `dbghelp.dll`, symlinked files, or missing/disabled mods fail closed at preflight. Offline tests inject a fake Connect-RPC server starter via the `@internal TestHostOverrides.startServer` hook (never exposed via environment variables or public config).
4. **Greenfield Clean Architecture**: No `pi-agy-mod` ACP legacy layers, compatibility shims, or migrated dead abstractions. Modules follow a lower-triangular dependency DAG.
5. **100% Offline Mock/Fake Verification**: All automated tests run against a local `tests/fake-lgsvr.mjs` Connect-RPC server and ephemeral `127.0.0.1` sockets. Zero real account credentials, zero live network calls, zero quota consumption.

### Explicitly Out of Scope (MVA Skips)

- `GetModelResponse` / `StreamModelResponse` direct model RPC path (Cascade RPC is locked).
- Non-doorstop production fallback mode.
- Legacy `agy acp` / `agy -p` fallback or SQLite trajectory DB inspection/truncation.
- Local `host-bridge` plugin staging (`enable-local-plugins.json` is omitted; `no-builtin-tools.json` + `mcp_config.json` provides tool isolation directly).
- Multi-host / remote-control / cloud proxy backends (local standalone `language_server.exe` only).
- Non-Windows native binary patching (C11 `dbghelp.dll` targets Windows x86_64; TypeScript runtime and fake-server test suite are platform-neutral and verified on Windows).
- Live API E2E tests.

---

## 2. System Architecture & Module DAG

### 2.1 End-to-End Runtime Topology

```text
Pi Coding Agent
  └── index.ts (Pi Extension: provider "antigravity-lgsvr", refreshModels, session_shutdown, /agy-lgsvr)
        └── src/pi-adapter.ts (Pi TranscriptContext <-> Runtime, AssistantMessageEventStream)
              └── src/runtime.ts (CascadeSession lifecycle, single-flight turn lock, prefix match, revert/fork/replay)
                    ├── src/catalog.ts (GetAvailableModels -> models + 1M window + live quotaInfo)
                    ├── src/turn-coordinator.ts (single owner of active turn: StreamAgentStateUpdates + parked calls)
                    ├── src/mcp-bridge.ts (pure 127.0.0.1:0 Streamable HTTP/SSE MCP transport)
                    ├── src/server-process.ts (isolated language_server.exe lifecycle + mcp_config.json + GetAuthStatus probe)
                    │     └── src/doorstop.ts (doorstop-only preflight + language_server.exe resolution)
                    └── src/connect-client.ts (node:http Connect-RPC unary JSON + 5-byte framed streaming)
                          └── src/types.ts (pure domain types, wire DTOs, error taxonomy, config, ServerHandle, TestHostOverrides)
```

### 2.2 Lower-Triangular Axiomatic Mapping (FR -> DP)

Every module owns one orthogonal responsibility and depends strictly on lower layers (no cycles):

| Layer | Module | Functional Requirement (FR) | Design Parameter (DP) | Allowed Dependencies |
| --- | --- | --- | --- | --- |
| L0 | `src/types.ts` | Shared contracts, config, error taxonomy, `ServerHandle`, `@internal TestHostOverrides` | Pure TS types + `LgsvrError` + `DEFAULT_CONFIG` (no `requireDoorstop` toggle) | None |
| L1 | `src/connect-client.ts` | Connect-RPC transport (unary + server-streaming) | `node:http` + 5-byte `[flags:u8][len:u32be]` framing + `X-Codeium-Csrf-Token` + `16 MiB` frame cap + `30s` unary timeout | `types.ts` |
| L1 | `src/doorstop.ts` | Doorstop-only preflight & binary/mod verification | Validates non-symlink `dbghelp.dll`, `lgsvr-mods/*.json`, & `doorstop.log`; rejects `AGY_DOORSTOP_DISABLE=1`; checks per-PID incremental `doorstop.log` | `types.ts` |
| L1 | `src/mcp-bridge.ts` | Loopback MCP HTTP/SSE transport | `node:http` on `127.0.0.1:0`, `timingSafeEqual` bearer auth, 8 MiB body cap, SSE keepalive, independent `setTools()` + `setActiveToolCallHandler()` | `types.ts` |
| L2 | `src/server-process.ts` | Isolated `language_server.exe` lifecycle & readiness | Spawns binary with `--gemini_dir <home>`, ephemeral port (retry x3), `randomBytes(32)` CSRF, writes `mcp_config.json`, probes `GetAuthStatus` only, returns `ServerHandle` (with `onExit`), kills tree on dispose | `types.ts`, `doorstop.ts`, `connect-client.ts` |
| L2 | `src/catalog.ts` | Live model inventory & quota snapshot | Exclusive owner of `GetAvailableModels`; maps model enums, `maxTokens`, `maxOutputTokens`, capabilities, `quotaInfo` | `types.ts`, `connect-client.ts` |
| L2 | `src/turn-coordinator.ts` | Single-turn state machine & deadlock-free batch parking | Single owner of active `StreamAgentStateUpdates` stream + `parkedCalls`; exposes `handleToolCall(name, args, signal)` & `parkedCallCount`; read-only `baselineStepCount`, per-step tracking, deterministic FIFO matching | `types.ts`, `connect-client.ts` |
| L3 | `src/runtime.ts` | Multi-session Cascade lifecycle & native recovery | Single-flight active-turn lock, session map (`maxLiveSessions=16`), canonical `prefixKeys`, `RevertToCascadeStep` / `ForkConversation` / replay, crash recovery, idle eviction | L0–L2 |
| L4 | `src/pi-adapter.ts` | Pi AI 1.9.1 streaming contract | Maps `TranscriptContext` (`getCurrentSystemPrompt`, `getCurrentTools`), `SimpleStreamOptions` <-> `Runtime` -> `AssistantMessageEventStream` | `types.ts`, `runtime.ts`, `@earendil-works/pi-ai` |
| L5 | `index.ts` | Pi extension registration, lifecycle & `/agy-lgsvr` UX | Zero-I/O cold start, `registerProvider` with `refreshModels`, `session_shutdown` -> `dispose()`, `/agy-lgsvr status\|quota\|refresh\|reset` | `types.ts`, `runtime.ts`, `pi-adapter.ts`, `@earendil-works/pi-coding-agent` |

---

## 3. Protocol & Subsystem Contracts

### 3.1 Connect-RPC Client & Wire DTOs (`src/connect-client.ts`, `src/types.ts`)

Uses `node:http` exclusively against `http://127.0.0.1:<port>/exa.language_server_pb.LanguageServerService/<Method>`.

- **Required headers**:
  - `Connect-Protocol-Version: 1`
  - `X-Codeium-Csrf-Token: <csrfToken>`
- **Unary RPC (`callUnary`)**:
  - `POST`, `Content-Type: application/json`, default timeout `30_000 ms` (overridable per call).
  - Non-2xx HTTP status or Connect JSON `{ code, message }` throws typed `LgsvrError` (`unauthenticated`, `invalid_argument`, `failed_precondition`, `resource_exhausted`, `unavailable`, `canceled`, `internal`, `doorstop_misconfigured`, `protocol_error`, `unknown`).
- **Server-Streaming RPC (`callServerStream`)**:
  - `POST`, `Content-Type: application/connect+json`, `Connect-Accept-Encoding: identity`, `Accept-Encoding: identity`.
  - Non-2xx HTTP response before framing begins is read (up to 64 KiB) and thrown as typed `LgsvrError`.
  - Request body framed as `[flags=0x00 (1B)][length (4B big-endian)][utf8 json]`.
  - Response parser incrementally decodes 5-byte envelopes across arbitrary TCP chunk boundaries:
    - Enforces a **`16 MiB` maximum frame length** (`protocol_error` on overflow to prevent OOM).
    - `flags & 0x01`: rejects compressed frames with `protocol_error`.
    - `flags & 0x02`: end-stream frame (`{ error?: { code, message } }`); throws `LgsvrError` if `error` is present, else terminates stream cleanly.
    - `flags === 0x00`: yields parsed JSON payload.
  - Destroys the underlying `http.ClientRequest` immediately on `AbortSignal`.
- **Secret redaction**: All `LgsvrError` messages and debug logs redact CSRF tokens, MCP bearer tokens, `ya29.*`, and OAuth query parameters.
- **L0 `ServerHandle` contract (`src/types.ts`)**:
  ```ts
  export interface ServerHandle {
    baseUrl: string
    csrfToken: string
    onExit(cb: (code: number | null, signal: NodeJS.Signals | null) => void): void
    dispose(): Promise<void>
  }
  ```

#### Used `LanguageServerService` Wire Contracts

| RPC | Request Fields | Response Fields Used |
| --- | --- | --- |
| `GetAuthStatus` | `{}` | `{ authResult?: { hasValidAuth?: boolean } }` |
| `GetAvailableModels` | `{}` | `{ response?: { models?: Record<string, { displayName, model, maxTokens, maxOutputTokens, supportsImages, supportsThinking, thinkingLevel, quotaInfo?: { remainingFraction, resetTime } }> } }` |
| `RefreshMcpServers` | `{}` | `{}` |
| `StartCascade` | `{ source: 1, requestedModel: string }` | `{ cascadeId: string }` |
| `SendUserCascadeMessage` | `{ cascadeId: string, items: Array<{ text: string }>, media?: Array<{ mimeType: string, inlineData: string }>, cascadeConfig: { plannerConfig: { requestedModel: { model: string } } }, blocking: false }` | `{}` (non-blocking enqueue) |
| `StreamAgentStateUpdates` | `{ conversationId: string, subscriberId: string }` (framed) | Stream of `{ update?: { status?: string, mainTrajectoryUpdate?: { stepsUpdate?: { indices?: number[], steps?: CortexStep[] } } } }` |
| `GetCascadeTrajectorySteps` | `{ cascadeId: string }` | `{ steps?: CortexStep[] }` |
| `GetCascadeTrajectoryGeneratorMetadata` | `{ cascadeId: string }` | `{ generatorMetadata?: Array<{ chatModel?: { usage?: { inputTokens?, outputTokens?, cacheReadTokens?, cacheCreationTokens?, thinkingOutputTokens?, responseOutputTokens? } } }> }` |
| `CancelCascadeInvocation` | `{ cascadeId: string }` | `{}` |
| `RevertToCascadeStep` | `{ cascadeId: string, stepIndex: number, conversationOnly: true }` | `{}` |
| `ForkConversation` | `{ sourceCascadeId: string, forkAtStepIndex: number }` | `{ cascadeId: string }` |
| `DeleteCascadeTrajectory` | `{ cascadeId: string }` | `{}` |

### 3.2 Language Server Process & Isolation (`src/server-process.ts`)

- **Launch arguments**:
  ```text
  language_server.exe
    --standalone
    --override_ide_name antigravity
    --subclient_type hub
    --override_ide_version 2.40.0
    --override_user_agent_name antigravity
    --http_server_port <port>
    --https_server_port 0
    --csrf_token <randomBytes(32).toString('hex')>
    --gemini_dir <isolatedHome>
    --app_data_dir antigravity
    --cloud_code_endpoint https://daily-cloudcode-pa.googleapis.com
    --api_server_url https://generativelanguage.googleapis.com
    --disable_telemetry
  ```
  - `--headless` is omitted so `language_server.exe` uses the OS keyring (`compositeTokenStorage`).
  - `stdin` is `'ignore'`.
- **Port allocation**: Reserves an ephemeral port via `net.createServer().listen(0, '127.0.0.1')` + `close()`, with up to **3 launch retries** if the child exits early due to a bind race.
- **Pre-launch setup & hygiene**:
  - Creates `<isolatedHome>/antigravity/` (refusing symlinks along managed paths).
  - Writes `<isolatedHome>/antigravity/mcp_config.json` (mode `0o600` on POSIX, overwritten/unlinked on dispose) pointing `"host"` to `http://127.0.0.1:<mcpPort>/mcp` with `Authorization: Bearer <randomBytes(32).toString('hex')>`.
  - Strips `GEMINI_API_KEY`, `GOOGLE_API_KEY`, `GEMINI_HOME`, `ELECTRON_RUN_AS_NODE`, `CHROME_CRASHPAD_PIPE_NAME` (case-insensitive on Windows). Sets `AGY_DOORSTOP_LOG=1` so `dbghelp.dll` writes attachment telemetry.
  - Before spawning `language_server.exe`, if `lgsvr-mods/doorstop.log` already exists, calls `lstat` first to reject symlinks and records `logStartOffset = stat.size` (or `0` if the file does not exist).
- **Readiness probe & lifecycle handle**:
  - Polls `GetAuthStatus` only until responsive or `startupTimeoutMs` (`15_000 ms`) / early exit. If `!authResult?.hasValidAuth`, throws `LgsvrError('unauthenticated', ...)`.
  - Then calls `assertDoorstopLogApplied(modsDir, childPid, logStartOffset)` via `src/doorstop.ts` to verify the incremental bytes after `logStartOffset` for `[pid=${childPid}] ` recorded `[OK] <modName>` for all 16 required mods and zero `[ERROR]` lines.
  - Returns a `ServerHandle` exposing `onExit(cb: (code: number | null, signal: NodeJS.Signals | null) => void): void` so `Runtime` can react to unexpected child exits.
- **Shutdown**: Terminates process tree (`taskkill /T /F /PID <pid>` on Windows, `-pid` on POSIX) and removes `<isolatedHome>/antigravity/mcp_config.json` best-effort.

### 3.3 Doorstop Loader & Native Mods (`src/doorstop.ts`, `doorstop/`, `lgsvr-mods/`)

- **Loader (`doorstop/`)**: C11 Windows x86_64 `dbghelp.dll` PE export-forwarding proxy (`dllmain.c`, `pclntab.c`, `mod_loader.c`, `gen_def.py`, `build.mjs`), compiled via MinGW-w64 (`x86_64-w64-mingw32-gcc`) with C11 unit tests (`npm run test:doorstop`).
  - **Mandatory loader adaptation**: `doorstop/src/dllmain.c` (`build_mods_dir`) MUST resolve sibling `L"\\lgsvr-mods"` (NOT `L"\\agy-mods"`). Env vars remain `AGY_DOORSTOP_DISABLE` (disabled check) and `AGY_DOORSTOP_LOG` (log enable). The `doorstop/` log writer MUST prefix every line written to `doorstop.log` with `[pid=%lu] ` using `GetCurrentProcessId()` (e.g., `[pid=%lu] [OK] <modName>`, `[pid=%lu] [ERROR] ...`). C11 unit tests verify both `lgsvr-mods` directory resolution and the `[pid=<pid>] ` log line format.
- **Curated `lgsvr-mods/*.json` (16 Cascade-engine mods, 100% symbol-verified in `language_server.exe`)**:
  1. `no-builtin-tools.json`
  2. `no-checkpoint.json`
  3. `no-customization-truncation.json`
  4. `no-dynamic-reminders.json`
  5. `no-lazy-mcp.json`
  6. `no-mcp-desc-prefix.json`
  7. `no-mcp-prefix.json`
  8. `no-mcp-timeout.json`
  9. `no-restart-notice.json`
  10. `no-retry-notices.json`
  11. `no-settings-change.json`
  12. `no-step-truncation.json`
  13. `no-tool-output-truncation.json` (**4 verified symbols only**; `newOutputTruncationDecoratorV2026_10`, absent from `language_server.exe`, is pruned so `mod_apply()` succeeds atomically)
  14. `no-tool-summary.json`
  15. `no-tool-timestamp.json`
  16. `pre-stream-api-retry.json`
  *(Omitted vs. `pi-agy-mod`: 4 ACP-only mods, CLI `no-autoupdate.json`, `enable-local-plugins.json`, and `context-1m.json` — `language_server.exe` natively reports 1M `maxTokens` in `GetAvailableModels`.)*
- **Preflight (`assertDoorstopReady`) & Post-Launch Log Verification (`assertDoorstopLogApplied`)**:
  - Rejects `AGY_DOORSTOP_DISABLE=1` (case-insensitive key scan on Windows).
  - Resolves `language_server.exe` (`PI_AGY_LGSVR_COMMAND` -> `vendor/lgsvr/language_server.exe`).
  - Verifies sibling `dbghelp.dll`, `lgsvr-mods/` directory, and every required `lgsvr-mods/*.json` are real non-symlink files/dir with `enabled: true` and non-empty `patches`.
  - After process launch, `assertDoorstopLogApplied(modsDir, childPid, logStartOffset)` verifies via `lstat` that `lgsvr-mods/doorstop.log` is not a symlink, reads only the incremental bytes after `logStartOffset`, strictly filters lines starting with `[pid=${childPid}] `, and confirms `[OK] <modName>` for every required mod with zero `[ERROR]` lines for that PID; otherwise fails closed with `doorstop_misconfigured` and terminates the server.
- **`scripts/pin-lgsvr.mjs`**: Stages `language_server.exe`, built `dbghelp.dll`, and all 16 `lgsvr-mods/*.json` into `vendor/lgsvr/` (optional deployment tool; never run by automated tests).

### 3.4 Loopback MCP Bridge (`src/mcp-bridge.ts`)

Pure L1 transport bound strictly to `127.0.0.1:0` with two independent registration surfaces:
```ts
export interface McpBridge {
  setTools(tools: readonly PiToolDef[]): void
  setActiveToolCallHandler(
    handler: ((name: string, args: Record<string, unknown>, signal: AbortSignal) => Promise<McpToolResult>) | null,
    expectedConversationId?: string,
  ): void
}
```
- `setTools(tools)` updates the tool catalog served by `tools/list`, completely independent of any active turn.
- `setActiveToolCallHandler(handler, expectedConversationId?)` binds or clears the single active `tools/call` receiver (managed strictly by `LgsvrRuntime` under `activeTurnLock`). When `handler` is `null`, any arriving `tools/call` immediately returns JSON-RPC `-32000`. When `expectedConversationId` is non-empty and a `tools/call` request carries `params._meta?.["antigravity.google/conversation_id"]` that does not equal `expectedConversationId`, `McpBridge` MUST immediately return JSON-RPC `-32000`.
- **Security**: Constant-time `crypto.timingSafeEqual` check on `Authorization: Bearer <token>` (`401` on mismatch); `8 MiB` request body cap (`413` on overflow); malformed JSON-RPC rejected with `400`.
- **Methods**:
  - `server/discover` -> `200` `{ jsonrpc: "2.0", id, result: {} }`.
  - `initialize` -> `200` echoing `params.protocolVersion ?? "2025-03-26"`, `capabilities: { tools: {} }`, `serverInfo: { name: "pi-agy-lgsvr", version }`.
  - `notifications/initialized` -> `202 Accepted`.
  - `tools/list` -> `200` returning the current tools set via `setTools(...)` (`name`, `description`, `inputSchema`).
  - `tools/call` -> if `activeToolCallHandler === null`, immediately returns JSON-RPC error `-32000`. Otherwise **immediately flushes `200 OK` with `Content-Type: text/event-stream; charset=utf-8`** (preventing Go HTTP client ~60s header timeout during long Pi tool runs), emits `: keepalive\n\n` every `15_000 ms` (and JSON-RPC `notifications/progress` SSE events when `params._meta?.progressToken !== undefined`), and awaits `activeToolCallHandler(name, args, signal)`.
    - On resolution: writes `event: message\ndata: <jsonrpc result>\n\n` and ends response.
    - On turn cancel / rejection: writes `event: message\ndata: <jsonrpc error -32000>\n\n` and ends response cleanly (no unhandled rejections or leaked sockets).
    - On client HTTP disconnect: fires the per-call `AbortSignal` passed to `activeToolCallHandler`.

### 3.5 Turn Coordinator & Deadlock-Free Batch Parking (`src/turn-coordinator.ts`)

Single owner of one active Cascade turn (including its live `StreamAgentStateUpdates` stream and suspended `parkedCalls` across Pi's tool-execution yield/resume cycle). Depends only on `src/types.ts` and `src/connect-client.ts`, exposing `handleToolCall(name, args, signal)` and `parkedCallCount` (with zero import dependency on `src/mcp-bridge.ts`).

1. **Read-Only Watermark & Non-Blocking Enqueue**:
   - Captures `baselineStepCount` (from `session.lastStepCount`) as **read-only and immutable** for the entire lifetime of the `TurnCoordinator` instance, and sets `sawTurnActivity = false`.
   - Opens `StreamAgentStateUpdates(conversationId: cascadeId, subscriberId)` **before** calling `SendUserCascadeMessage(..., blocking: false)`.
   - Never treats `SendUserCascadeMessage`'s HTTP 200 return as turn completion; only treats synchronous `SendUserCascadeMessage` RPC failure or unexpected stream EOF before settle as turn error.
   - Sets `sawTurnActivity = true` once `update.status === 'CASCADE_RUN_STATUS_RUNNING'` or any step update arrives with `index >= baselineStepCount`. Ignores the initial `CASCADE_RUN_STATUS_IDLE` snapshot while `!sawTurnActivity`.
2. **Per-Step State & Real-Time Delta Streaming**:
   - Ignores steps with `index < baselineStepCount`.
   - Maintains per-step state tables: `emittedLengthsByStep`, `activePlannerStepIndex` (initial `-1`), `plannerResponseDone` (initial `false`), `remainingExpectedToolCalls` (initial `[]`), and `mcpStepStatusByIndex`.
   - Only when receiving a new `CORTEX_STEP_TYPE_PLANNER_RESPONSE` with `stepIndex > activePlannerStepIndex` does it update `activePlannerStepIndex = stepIndex` and reset `plannerResponseDone = false` and `remainingExpectedToolCalls = []`.
   - Diffs cumulative `thinking` and `response` strings against `emittedLengthsByStep.get(stepIndex)` and emits `thinking_delta` / `text_delta`.
   - When the active `PLANNER_RESPONSE` reaches `DONE`, sets `plannerResponseDone = true` and populates `remainingExpectedToolCalls` (`id`, `name`, `argumentsJson`). Across serialized mini-batches under the same `activePlannerStepIndex`, `plannerResponseDone` remains `true`.
3. **Out-of-Order Dual-Connection Correlation & Deadlock-Free Batch Parking**:
   - Tracks `CORTEX_STEP_TYPE_MCP_TOOL` steps (`index >= baselineStepCount`) in `mcpStepStatusByIndex` (`PENDING`, `RUNNING`, `DONE`, `ERROR`, `CANCELED`).
   - **Out-of-order queueing**: Because `McpBridge` HTTP `tools/call` and `StreamAgentStateUpdates` arrive on separate connections, arriving `handleToolCall(name, args, signal)` invocations enqueue in an uncorrelated state first.
   - **Unified yield evaluation (Zero-Race, Zero-Deadlock)**: Re-evaluates the yield condition uniformly on all three events (`tools/call` arrival, `PLANNER_RESPONSE` reaching `DONE`, and `MCP_TOOL` status change):
     - Never waits for `PENDING` steps (which Cascade may serialize).
     - Requires `plannerResponseDone === true` AND `arrivedCalls.length > 0` AND `runningMcpCount > 0`.
     - **Fast path**: If `arrivedCalls.length >= remainingExpectedToolCalls.length` (all remaining planned calls arrived concurrently), immediately yields the batch to Pi as `tool_use` (0 ms wait).
     - **Staggered / serialized path**: If `arrivedCalls.length >= runningMcpCount`, starts a resettable `microSettleMs = 40 ms` debounce (reset whenever another `MCP_TOOL` step enters `RUNNING` or another HTTP `tools/call` arrives); when the debounce fires, yields the currently arrived batch to Pi.
   - **Deferred deterministic correlation**: Only when `plannerResponseDone === true` and a yield triggers does it correlate each queued call against `remainingExpectedToolCalls` via `(name, stableCanonicalJson(args))` -> fallback FIFO by `name`, assigns each matched call its exact `toolCallId`, and consumes those entries from `remainingExpectedToolCalls`.
   - **Resuming parked calls**: When Pi returns matching `toolResult`s, resolves each parked `McpBridge` promise (`content` text + base64 images + `isError`) without mutating `baselineStepCount`, and resumes reading the same live `StreamAgentStateUpdates` stream for the next serialized mini-batch (same `activePlannerStepIndex`) or next `PLANNER_RESPONSE`.
4. **Settlement, Usage, Errors & Teardown**:
   - When `sawTurnActivity && update.status === 'CASCADE_RUN_STATUS_IDLE'` with zero pending parked calls: concurrently calls `GetCascadeTrajectorySteps({ cascadeId })` and `GetCascadeTrajectoryGeneratorMetadata({ cascadeId })` (falling back to step metadata if generator metadata is empty for `usage`), takes `steps.length` as the authoritative `finalStepCount`, and yields `done` (`stop` or `length`).
   - On `CORTEX_STEP_TYPE_ERROR_MESSAGE` or stream error: aborts parked calls, closes stream, and yields typed `LgsvrError`.
   - `cancel()`: **first** synchronously rejects all pending `McpBridge` calls (writing JSON-RPC `-32000` and ending their SSE responses) and immediately destroys the `StreamAgentStateUpdates` stream; **last**, issues a best-effort `CancelCascadeInvocation({ cascadeId })` call with a `5_000 ms` timeout and swallows network/state errors so it never blocks `dispose()` or leaks connections.

### 3.6 Session Runtime, Concurrency Lock & Native Recovery (`src/runtime.ts`)

- **Single-Flight Active-Turn Lock & `McpBridge` Handler Binding**:
  - Because one shared `language_server.exe` + `McpBridge` serves up to `maxLiveSessions = 16` Pi sessions, `Runtime` enforces a FIFO `activeTurnLock` (abortable via `AbortSignal`).
  - The lock is held **only while Cascade is actively running** (from `SendUserCascadeMessage` or parked-call resumption until `TurnCoordinator` yields a parked batch or settles `IDLE`), and is **released while Pi executes parked tools**.
  - `activeToolCallHandler` is strictly bound to `activeTurnLock`: every acquisition of `activeTurnLock` (both new turns and Step 1 parked resumption) unconditionally calls `mcpBridge.setActiveToolCallHandler(turn.handleToolCall, session.cascadeId)` targeting the current session's `activeTurn` (passing `session.cascadeId` as `expectedConversationId` so `McpBridge` rejects mismatched `_meta["antigravity.google/conversation_id"]` with JSON-RPC `-32000`); the `finally` block releasing the lock immediately calls `mcpBridge.setActiveToolCallHandler(null)`.
- **Tool Schema Refresh & Parked-SSE Protection**:
  - Tracks `lastAdvertisedToolsDigest` and a global `parkedSessionCount` (number of sessions parked outside `activeTurnLock` awaiting Pi tool execution).
  - **Ordering against same-session parked turns**: Whenever a request does not match Step 1 (Parked tool continuation), `Runtime` MUST execute Step 2 **first** — cancelling the current session's residual `session.activeTurn` and decrementing `parkedSessionCount` — **before** entering the tool schema refresh wait, preventing same-session self-deadlock.
  - **TOCTOU-safe re-check loop (abortable via `AbortSignal`)**: When a turn requires a tool schema refresh (`toolsDigest !== lastAdvertisedToolsDigest`), `Runtime` runs an `AbortSignal`-interruptible loop: wait outside `activeTurnLock` until `parkedSessionCount === 0` -> acquire `activeTurnLock` -> re-check inside the lock; if a refresh is still needed (`toolsDigest !== lastAdvertisedToolsDigest`) and `parkedSessionCount > 0`, immediately release `activeTurnLock` and continue the loop. Once `parkedSessionCount === 0` is confirmed inside `activeTurnLock`, safely call `mcpBridge.setTools(tools)` and `RefreshMcpServers({})` and update `lastAdvertisedToolsDigest`, preventing `RefreshMcpServers({})` from severing another session's parked SSE connection.
- **Canonical `prefixKeys` & Session `dirty` Flag**:
  - Entry 0: SHA-256 of canonical `{ systemPrompt, model, reasoningEffort }`.
  - Entries 1..N: One SHA-256 per normalized Pi message (`role`, text, image `{ mimeType, sha256(data) }`, assistant `toolCalls` `(id, name, canonicalArgs)`, tool result `(toolCallId, text, images, isError)`).
  - Each `CascadeSession` maintains `dirty: boolean`: set to `true` as soon as `SendUserCascadeMessage` is issued, and cleared to `false` **only** upon clean `IDLE` settlement or successful `RevertToCascadeStep`.
- **Turn Anchors & Step-Index Semantics**:
  - `turnAnchors: Array<{ prefixKeys: string[]; stepCount: number }>` records the **exclusive step count** (`steps.length` from `GetCascadeTrajectorySteps` after `IDLE` settle—the exact index of the next `USER_INPUT` step, matching `ForkConversation`'s turn-boundary invariant and `RevertToCascadeStep`'s `stepIndex`).
- **System Prompt & Images**:
  - Opening user turn of a fresh cascade prepends `<system_instructions>\n...\n</system_instructions>\n\n` when `systemPrompt` is non-empty (because hub-mode Cascade rejects `CustomAgentSpec`). Any `systemPrompt` change invalidates Entry 0 of `prefixKeys` and cleanly opens a fresh cascade.
  - User `ImageContent` blocks encode into `SendUserCascadeMessage.media: [{ mimeType, inlineData }]`; rejected with `invalid_argument` if the selected model has `!supportsImages`.
- **Dispatch & Recovery Order**:
  1. **Parked tool continuation**: If `session.activeTurn` has parked calls AND incoming messages match the pre-tool prefix + same `(systemPrompt, model, reasoningEffort)` + matching `toolResult`s for all parked call IDs + `toolsDigest === lastAdvertisedToolsDigest` -> acquire `activeTurnLock`, bind `mcpBridge.setActiveToolCallHandler(session.activeTurn.handleToolCall, session.cascadeId)`, resume `session.activeTurn`, unbind (`setActiveToolCallHandler(null)`) & release lock on next yield/settle.
  2. **Divergence teardown**: If `session.activeTurn` is non-null on any path other than Step 1 -> call `await session.activeTurn.cancel()`, clear `session.activeTurn`, and decrement `parkedSessionCount` (leaving `session.dirty === true`) **before** entering the tool schema refresh wait loop.
  3. **Live prefix continuation**: Requires `!session.dirty` AND incoming `prefixKeys` strictly extends the latest `turnAnchor.prefixKeys` with pure new `user` input -> send delta via `SendUserCascadeMessage`. If `session.dirty === true` (e.g., after Step 2 divergence cancel or abnormal turn abort), skips Step 3 and proceeds to Step 4 (rollback) or Step 6 (fresh cascade).
  4. **In-place rollback (`RevertToCascadeStep`)**: Selects the **longest-matching** earlier `turnAnchor` on the same session whose remaining tail consists **strictly of `user` messages only** (otherwise falls through directly to Step 6) -> calls `RevertToCascadeStep({ cascadeId, stepIndex: anchor.stepCount, conversationOnly: true })`; on success MUST set `session.lastStepCount = anchor.stepCount`, `session.dirty = false`, and truncate subsequent `turnAnchors`, then send the new tail. On RPC error, falls through to Step 6.
  5. **Branch fork (`ForkConversation`)**: Selects the **longest-matching** `turnAnchor` on another live session whose remaining tail consists **strictly of `user` messages only** (otherwise falls through directly to Step 6) -> calls `ForkConversation({ sourceCascadeId, forkAtStepIndex: anchor.stepCount })`; on success MUST initialize the new session with `lastStepCount = anchor.stepCount`, `dirty = false`, and a copy of `turnAnchors` up to that anchor, then send the new tail. On RPC error, falls through to Step 6.
  6. **Fresh cascade fallback (`StartCascade`)**: Starts a fresh `StartCascade({ source: 1, requestedModel: modelEnum })`, renders prior turns (if any) as a concise `<conversation_history>` preamble + current user turn, and runs.
- **Child Process Crash Recovery & Idle Lifecycle**:
  - `Runtime` subscribes to `serverHandle.onExit(...)`. On unexpected `language_server.exe` exit, it immediately clears `serverHandle` and `lastAdvertisedToolsDigest`, aborts and clears every `session.activeTurn` (resetting `parkedSessionCount`), and invalidates all cached `cascadeId`s across sessions so the next request automatically restarts `language_server.exe` and recovers seamlessly via Step 6 (`StartCascade` + `<conversation_history>`).
  - Requests with `ephemeral: true` (missing `sessionId`, `disableContinuation`, or `cacheRetention === 'none'`) run on a disposable cascade deleted via `DeleteCascadeTrajectory` on completion.
  - Idle sweep evicts sessions unused beyond `idleSessionTtlMs` (`1_800_000 ms`) with best-effort `DeleteCascadeTrajectory`. `dispose()` cancels active turns, shuts down `language_server.exe`, and closes `McpBridge`.

### 3.7 Model Catalog & Quota (`src/catalog.ts`)

- Exclusive owner of `GetAvailableModels({})`.
- Maps each model entry to:
  - `id` (model key, e.g. `claude-opus-5-5-high`, `gemini-3-flash`)
  - `modelEnum` (e.g. `MODEL_PLACEHOLDER_M402`, `MODEL_PLACEHOLDER_M18`)
  - `name` (`displayName`)
  - `contextWindow` (`maxTokens || 1_000_000`, natively 1M/1048576 in `language_server.exe`)
  - `maxOutputTokens` (`maxOutputTokens || 65_536`)
  - `supportsImages`, `supportsThinking`, `thinkingLevel`
  - `quota`: `{ remainingFraction, resetTime }` (cached for `quotaTtlMs = 120_000 ms`).

### 3.8 Pi Adapter, Extension Entrypoint & `@internal TestHostOverrides` (`src/pi-adapter.ts`, `index.ts`)

- **Pi 1.9.1 Provider Mapping**:
  - `ProviderModelConfig`: `id`, `name`, `input: supportsImages ? ['text', 'image'] : ['text']`, `reasoning: supportsThinking`, `thinkingLevelMap`, `cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 }`, `contextWindow`, **`maxTokens: maxOutputTokens`** (Pi's `maxTokens` is max output tokens).
  - Pi 1.9.1 `TranscriptContext` only contains `{ messages }`; `PiAdapter` extracts the system prompt via `@earendil-works/pi-ai`'s `getCurrentSystemPrompt(context.messages)` and the active tool set via `getCurrentTools(context.messages)`.
  - Maps `options.disableContinuation === true || options.cacheRetention === 'none' || !options.sessionId` to `ephemeral: true`.
- **Extension Lifecycle (`index.ts`)**:
  - Zero I/O at cold startup (`models: []`, no processes, sockets, or timers).
  - Registers provider `antigravity-lgsvr` with `api: 'antigravity-lgsvr'`, `baseUrl: 'lgsvr://local'`, `apiKey: 'local-lgsvr'`, `streamSimple`, and **`refreshModels`** (populates models on demand when Pi opens the picker or `/agy-lgsvr refresh` runs).
  - Hooks **`pi.on('session_shutdown', () => runtime.dispose())`** so `language_server.exe` and `McpBridge` never leak on Pi exit.
  - Registers `/agy-lgsvr [status|quota [used|remaining]|refresh|reset]`.
- **`@internal TestHostOverrides` (defined in `src/types.ts`)**:
  ```ts
  export interface TestHostOverrides {
    /** Optional custom server starter for offline fake-server and process-lifecycle tests; bypasses ServerProcess & doorstop. */
    startServer?: (mcpUrl: string, mcpToken: string) => Promise<ServerHandle>
  }
  ```
  - Accepted only as the second function argument to `index.ts` default export and `new LgsvrRuntime(config, testHost)`. Never read from `process.env` or config files.

---

## 4. Known Shortcuts & Trade-Offs

- `shortcut: Cascade server-side config overrides (enableLazyLoad/noToolSummary/noWaitForPreviousTools) are ignored by language_server.exe in hub mode; we rely on 16 doorstop lgsvr-mods/*.json until Antigravity exposes a public SDK/custom-agent mode without SDK-executable gating.`
- `shortcut: Single shared language_server.exe with a single-flight active-turn lock serializes concurrent LLM generation turns across sessions while keeping Pi tool execution fully parallel; upgrade to per-session language_server workers only if multi-subagent LLM latency becomes a measured bottleneck.`

---

## 5. Verification & Test Plan (100% Offline, Windows Full Suite)

All tests run on Windows without real credentials, real network access, or live API calls:

1. **Type check**: `npm run check` (`tsc --noEmit` with strict TypeScript 7, `erasableSyntaxOnly`, `verbatimModuleSyntax`).
2. **Doorstop C11 unit tests**: `npm run test:doorstop` (`node doorstop/scripts/build.mjs --test` via MinGW-w64, including `lgsvr-mods` directory resolution and `[pid=<pid>] ` `doorstop.log` line format checks).
3. **Mock/Fake Connect-RPC + MCP integration & unit tests** (`npm test` -> `node --test tests/*.test.mjs`):
   - `tests/fake-lgsvr.mjs`: Ephemeral HTTP Connect-RPC fake server implementing all 12 RPCs in §3.1 (`GetAuthStatus`, `GetAvailableModels`, `RefreshMcpServers`, `StartCascade`, `SendUserCascadeMessage`, `StreamAgentStateUpdates`, `GetCascadeTrajectorySteps`, `GetCascadeTrajectoryGeneratorMetadata`, `CancelCascadeInvocation`, `RevertToCascadeStep`, `ForkConversation`, `DeleteCascadeTrajectory`) + real HTTP/SSE MCP client calls against `McpBridge` (supporting concurrent parallel dispatch, serialized `PENDING`->`RUNNING` dispatch, duplicate tool names, image tool results, `isError`, auth failure, stream error frames, and `RevertToCascadeStep` / `ForkConversation` failures).
   - `tests/connect-client.test.mjs`: Unary JSON, 5-byte framed streaming across split TCP chunks, `Connect-Accept-Encoding: identity`, 16 MiB frame cap, non-2xx streaming errors, end-stream error frames, CSRF enforcement, abort & redaction.
   - `tests/doorstop.test.mjs`: Doorstop-only preflight (`AGY_DOORSTOP_DISABLE=1`, missing `dbghelp.dll`, symlinked `dbghelp.dll`/`lgsvr-mods/`/JSON/`doorstop.log`, disabled mod, valid staged layout) and incremental per-PID `doorstop.log` verification (current PID `[ERROR]` rejected, old PID `[ERROR]` does not falsely fail current launch, old PID `[OK]` without current PID fails closed).
   - `tests/mcp-bridge.test.mjs`: Loopback bind, constant-time bearer auth, 8 MiB limit, `server/discover`, `initialize` protocolVersion echo, independent `setTools` / `tools/list`, `setActiveToolCallHandler(null)` returning `-32000`, `_meta["antigravity.google/conversation_id"]` mismatch rejection, SSE `tools/call` keepalive + progress + park/resolve/cancel.
   - `tests/turn-coordinator.test.mjs`: Read-only watermark filtering, ignoring initial `IDLE`, per-step delta streaming, out-of-order `tools/call` vs `StreamAgentStateUpdates` arrival, parallel `RUNNING` batch parking (fast path via `remainingExpectedToolCalls`), staggered/serialized mini-batches under one `activePlannerStepIndex`, duplicate tool name FIFO correlation, concurrent `GetCascadeTrajectorySteps` + `GetCascadeTrajectoryGeneratorMetadata` settlement, error & `cancel()` cleanup ordering.
   - `tests/runtime.test.mjs`: Single-flight active-turn lock with `setActiveToolCallHandler` bind/unbind and concurrent Pi tool execution, `parkedSessionCount` drain before `RefreshMcpServers`, multi-turn conversation, parallel & serialized tool batches with images + `isError`, stale parked-call teardown & `dirty` session forcing Step 4/Step 6, longest-matching user-only tail `RevertToCascadeStep` / `ForkConversation` + `lastStepCount`/`dirty` reset + fallback, `onExit` crash recovery via Step 6, `systemPrompt` change -> fresh cascade, ephemeral cleanup, idle eviction.
   - `tests/pi-extension.test.mjs`: Provider registration (`maxTokens` mapping, `refreshModels`), lazy cold start, `streamSimple` Pi event stream contract, `session_shutdown` disposal, `/agy-lgsvr` commands.
