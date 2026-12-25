# `pi-agy-lgsvr` MVA Technical Specification

## 1. Overview & Locked Decisions

`pi-agy-lgsvr` is a Pi Coding Agent provider extension (`provider: "antigravity-lgsvr"`) that drives Google Antigravity's official `language_server.exe` directly over local Connect-RPC HTTP (`exa.language_server_pb.LanguageServerService`) using the **Cascade RPC** path. For native `/tree` branch preservation and mid-turn tool-batch anchors, see [`docs/specs/native-tree-and-midturn-anchors.md`](native-tree-and-midturn-anchors.md).

### Locked Invariants

1. **Official Language Server Auth & Routing Only**: Official `language_server.exe` handles authentication (OS keyring via `--subclient_type hub --app_data_dir antigravity`), token refresh, and upstream model routing while isolating local state under `--gemini_dir <geminiDir>` and `--config_dir <perSpawnConfigDir>`. Zero OAuth token extraction or direct shims to internal Google APIs.
2. **Cascade RPC Path (Zero ACP, Zero CLI Shelling)**: All turns, streaming, cancellation, rollback, fork, model catalog, auth status, and quota reads execute through `LanguageServerService` Connect-RPC endpoints. Zero ACP stdio JSON-RPC, zero `agy -p` / `agy usage` CLI shelling, zero manual SQLite trajectory DB inspection or truncation, and zero log scraping.
3. **Doorstop-Only Production Execution (22 Required Mods)**: Production execution strictly requires `dbghelp.dll` and all **22** enabled `lgsvr-mods/*.json` (including `allow-midturn-fork.json`, `context-1m.json`, `no-fork-notice.json`, and `parallel-mcp-tools.json`) alongside `language_server.exe`. `LgsvrConfig` exposes no disable toggle; `AGY_DOORSTOP_DISABLE=1`, missing `dbghelp.dll`, symlinked files or ancestor directories, or missing/disabled/invalid mods fail closed at preflight. Offline tests inject a fake Connect-RPC server starter exclusively via `@internal TestHostOverrides.startServer` (never via environment variables or public config).
4. **Zero-Bloat Lower-Triangular Architecture**: Modules obey a strict L0–L5 lower-triangular dependency DAG with zero runtime npm dependencies beyond Node `>=22.19.0` built-ins and Pi peer packages (`@earendil-works/pi-ai`, `@earendil-works/pi-coding-agent`).
5. **Security, Secret Redaction & Loopback Hygiene**: Local HTTP/MCP endpoints bind strictly to `127.0.0.1`. Canonical L0 `redactSecrets` scrubs CSRF tokens, MCP bearer tokens, `ya29.*` tokens, and OAuth/API query parameters across all layers. Managed paths verify every existing ancestor directory segment and leaf entry via `lstatSync` to reject symlinks.
6. **100% Offline Verification**: Automated checks and tests (`npm run check`, `npm run test:doorstop`, `npm test`) execute offline against local fakes and ephemeral `127.0.0.1` sockets without touching real credentials, live network endpoints, `~/.pi/agent/antigravity-lgsvr`, or account quota.

### Explicitly Out of Scope (MVA Skips)

Skipped: `GetModelResponse` / `StreamModelResponse` direct non-Cascade RPCs, non-doorstop production fallback, legacy ACP/CLI wrappers or SQLite DB mutation, local `host-bridge` plugin staging (`enable-local-plugins.json`), remote/cloud proxy backends, non-Windows binary patching (`dbghelp.dll` targets Windows x86_64 PE64), and live API E2E tests.

---

## 2. System Architecture, Module DAG & Repository Surface

### 2.1 End-to-End Runtime Topology

```text
Pi Coding Agent (interactive UI sessions, /reload, + in-process subagents)
  └── index.ts (L5: provider "antigravity-lgsvr", globalThis singleton runtime, subagent-safe lifecycle, cache_warming_decision, /agy-lgsvr)
        └── src/pi-adapter.ts (L4: Pi 1.9.1 TranscriptContext <-> LgsvrRuntime, LgsvrProviderModelConfig, streamSimple hooks, Pi error formatting)
              └── src/runtime.ts (L3: per-sessionId locks, __pi_agy_call_tool + <harness_tool_update>, Cascade XML framing, durable sessions.json)
                    ├── src/catalog.ts (L2: GetAvailableModels -> live models + 1M window + 120s TTL quota cache)
                    ├── src/turn-coordinator.ts (L2: single-turn state machine, onOpen handshake, watermarks, short-circuit tracking, error classifier)
                    ├── src/server-process.ts (L2: language_server.exe lifecycle, owner.lock, per-spawn --config_dir, sync exit safety net)
                    │     └── src/doorstop.ts (L1: ancestor+leaf symlink checks, C11-parity 22-mod validator, per-PID incremental doorstop.log check)
                    ├── src/mcp-bridge.ts (L1: pure 127.0.0.1:0 HTTP/SSE MCP server, per-cascade handler map)
                    └── src/connect-client.ts (L1: node:http Connect-RPC unary JSON + 5-byte framed streaming + paginated trajectory reader)
                          └── src/types.ts (L0: domain types, wire DTOs, LgsvrError, REQUIRED_MOD_NAMES, DEFAULT_CONFIG, redactSecrets)
```

### 2.2 Lower-Triangular Axiomatic Mapping (FR -> DP)

Every module owns one orthogonal responsibility and imports strictly from lower layers (no upward, lateral-cycle, or cross-SDK leaks):

| Layer | Module | Functional Requirement (FR) | Design Parameter (DP) | Allowed Imports |
| --- | --- | --- | --- | --- |
| L0 | `src/types.ts` | Shared contracts, config, error taxonomy, canonical secret redaction, `ServerHandle`, `@internal TestHostOverrides` | Pure TypeScript types, `LgsvrError`, `REQUIRED_MOD_NAMES` (22 mods), `DEFAULT_CONFIG`, `redactSecrets` (zero Pi provider types) | Node built-ins / types only (zero internal or external package imports) |
| L1 | `src/connect-client.ts` | Connect-RPC HTTP transport & paginated step reader | `ConnectClient` (`node:http` unary JSON `30s` timeout + 5-byte `[flags:u8][len:u32be]` streaming `16 MiB` cap with `onOpen` callback) + 256-step paginated trajectory helpers | `types.ts`, Node built-ins |
| L1 | `src/doorstop.ts` | Doorstop-only preflight, C11-schema mod validation & log verification | Ancestor + leaf `lstatSync` checks, PE header checks, `assertDoorstopModsDir` (22 mods, full `mod_loader.c` schema/bounds), `assertDoorstopPreflight`, `assertDoorstopReady`, incremental `[pid=<pid>] ` `doorstop.log` check | `types.ts`, Node built-ins |
| L1 | `src/mcp-bridge.ts` | Pure loopback MCP Streamable HTTP/SSE transport | `node:http` on `127.0.0.1:0`, `timingSafeEqual` Bearer auth, `8 MiB` cap (`413` + socket destroy), `.unref()` keepalive timers, pure `setTools()`, per-cascade `registerCascadeHandler` / `unregisterCascadeHandler`, single `close()` | `types.ts`, Node built-ins |
| L2 | `src/server-process.ts` | Isolated `language_server.exe` process lifecycle & locking | `--gemini_dir` with exclusive `<isolatedHome>/owner.lock` (ephemeral fallback on contention), per-spawn `--config_dir` for `mcp_config.json`, `maxAttempts = 4` (1 + 3 retries), `GetAuthStatus` probe, direct `taskkill /T /F` on `win32`, synchronous `process.once('exit')` cleanup | `types.ts`, `doorstop.ts`, `connect-client.ts`, Node built-ins |
| L2 | `src/catalog.ts` | Live model catalog & TTL quota cache | Exclusive owner of `GetAvailableModels`; `ModelCatalogCache` (`120s` TTL, starts `null`, zero static placeholder models); `formatQuotaSummary` | `types.ts`, `connect-client.ts`, Node built-ins (zero `@earendil-works/*` imports) |
| L2 | `src/turn-coordinator.ts` | Single-turn state machine, batch parking & error classification | Single owner of one `StreamAgentStateUpdates` stream + parked calls; awaits `onOpen`; `baselineStepCount` & `baselineMetaCount`; `#retiredMcpStepIndices`; `noteShortCircuitedToolCall`; prefix-invariant `<SYSTEM_MESSAGE>` stripping; occupancy usage; rich error & empty-output classification | `types.ts`, `connect-client.ts`, Node built-ins (zero `mcp-bridge.ts` imports; zero `__pi_agy_call_tool` coupling) |
| L3 | `src/runtime.ts` | Concurrent multi-session Cascade orchestration, `__pi_agy_call_tool` routing, XML framing & durable recovery | Per-`sessionId` FIFO locks (`16` concurrent live sessions), race-free `#toolRefreshMutex` turn leases, `__pi_agy_call_tool` + exhaustive `consumeToolDelta`, Cascade XML framing & tag escaping, atomic `sessions.json` (`256` LRU), pure-RPC lazy recovery, 6-step dispatch & multimodal replay | L0–L2, Node built-ins (zero `@earendil-works/*` imports) |
| L4 | `src/pi-adapter.ts` | Pi 1.9.1 provider & streaming adapter | `LgsvrProviderModelConfig` (reusing `ThinkingLevelMap` from `@earendil-works/pi-ai`), `toProviderModelConfigs`, `createRefreshModels`, transcript normalization (`renderSystemMessageUpdate`, failed-assistant & orphan-tool cleanup), `onPayload`/`onResponse`/`onProviderStreamEvent`, Pi regex-exact error formatting | `types.ts`, `runtime.ts`, `@earendil-works/pi-ai`, Node built-ins (zero `@earendil-works/pi-coding-agent` or `catalog.ts` imports) |
| L5 | `index.ts` | Pi extension composition root & `/agy-lgsvr` commands | Zero-I/O cold start, `globalThis[Symbol.for('pi-agy-lgsvr.singleton')]` shared state (isolated per-call when `testHost` is passed), subagent-safe `session_start`/`session_shutdown`, `cache_warming_decision`, `/agy-lgsvr` | `types.ts`, `runtime.ts`, `pi-adapter.ts`, `@earendil-works/pi-coding-agent`, Node built-ins |

Redundant wrappers, duplicate methods, and static placeholder catalogs are omitted across the codebase: `createConnectClient`, `createTurnCoordinator`, `createLgsvrRuntime`, `LgsvrRuntime.getCatalog`, `McpBridgeInstance.dispose`, `FALLBACK_CATALOG_MODELS`, `getFallbackCatalogModels`, `getFallbackProviderModels`, and `redactAdapterSecrets` do not exist (`new ConnectClient(...)`, `new TurnCoordinator(...)`, `new LgsvrRuntime(...)`, `runtime.listModels(...)` / `runtime.peekCachedModels()`, `bridge.close()`, live `ModelCatalogCache`, and L0 `redactSecrets` are used directly).

### 2.3 Packaging, Scripts, Documentation & CI Surface

- **`lgsvr-mods/context-1m.json`**: Required 6-patch doorstop mod aligning `ModelInfo.MaxTokens` and `GetCheckpointConfig` to `1,048,576` (`0x00100000`), blocking remote checkpoint overrides, bypassing legacy `TrajectoryToChatMessages` clamping, and eliminating `oneharness` local hard-truncation and MCDI slicing (see [`docs/specs/oneharness-context-1m-and-truncation-guard.md`](oneharness-context-1m-and-truncation-guard.md)).
- **`package.json`**: ESM (`"type": "module"`), `"license": "MIT"`, `"engines": { "node": ">=22.19.0" }`, zero `"dependencies"`, `"peerDependencies"` on `@earendil-works/pi-ai: "*"` and `@earendil-works/pi-coding-agent: "*"`, and an explicit `"files"` publish whitelist:
  ```json
  ["index.ts", "src", "doorstop/src", "doorstop/scripts", "lgsvr-mods", "scripts", "README.md", "LICENSE"]
  ```
  (`vendor/`, `doorstop/build/`, `doorstop/tests/`, `tests/`, `docs/`, and `.github/` are excluded from published tarballs.)
- **`LICENSE`**: Standard MIT license file at repository root.
- **`AGENTS.md` & `README.md`**: Repository architecture guide and user documentation aligned with the 22-mod doorstop preflight, `--config_dir` / `owner.lock` durable home layout, concurrent multi-session execution, and `/agy-lgsvr` commands.
- **`scripts/pin-lgsvr.mjs` & `doorstop/scripts/test.mjs`**: Import `REQUIRED_MOD_NAMES` from `src/types.ts` and `assertDoorstopModsDir` / `assertDoorstopPreflight` from `src/doorstop.ts` so mod inventory and C11 JSON schema checks share one implementation.
- **`.github/workflows/ci.yml`**:
  1. `linux` (`ubuntu-latest`, Node `22.19.0` and `24.x`): `npm install`, `npm run check`, `npm test`, `npm pack --dry-run` (verifying tarball whitelist), and Pi `1.9.1` peer compatibility check.
  2. `windows` (`windows-latest`, Node `22.19.0`, MinGW-w64 `x86_64-w64-mingw32-gcc`): `npm install`, `npm run build:doorstop`, `npm run test:doorstop`, `npm run check`, `npm test`, and `npm pack --dry-run`.

---

## 3. Protocol & Subsystem Contracts

### 3.1 Connect-RPC Client, Wire DTOs, Pagination & Redaction (`src/connect-client.ts`, `src/types.ts`)

`ConnectClient` uses `node:http` exclusively against `http://127.0.0.1:<port>/exa.language_server_pb.LanguageServerService/<Method>`. Non-loopback or non-`http:` endpoints throw `LgsvrError('invalid_argument', ...)`.

- **Required headers**:
  - `Connect-Protocol-Version: 1`
  - `X-Codeium-Csrf-Token: <csrfToken>`
  - `Accept-Encoding: identity` (plus `Connect-Accept-Encoding: identity` on streaming RPCs)
- **Canonical Secret Redaction (`redactSecrets` in L0 `src/types.ts`)**:
  - `export function redactSecrets(input: string, extraSecrets?: readonly string[]): string`
  - Replaces every non-empty literal in `extraSecrets` (CSRF token, MCP bearer token) with `[REDACTED]`, and scrubs:
    - `--csrf_token(?:=|\s+)([^\s"'&]+)`
    - `(?:x-codeium-csrf-token|csrf[_-]?token)\s*[:=]\s*["']?([^\s,;'"&]+)`
    - `\bBearer\s+[A-Za-z0-9._~+/=-]+`
    - `\bya29\.[A-Za-z0-9._~+/=-]+` (no trailing `\b`, ensuring tokens ending in `=`, `+`, or `/` are fully redacted)
    - `([?&](?:access_token|refresh_token|id_token|client_secret|code|token|csrf_token|api_key|key)=)([^&\s'"#<>]+)`
  - Shared directly across L0–L5; no other module defines local redaction regexes.
- **L0 `LgsvrConfig` & `ServerHandle` (`src/types.ts`)**:
  ```ts
  export interface LgsvrConfig {
    readonly command?: string;
    readonly isolatedHome?: string;
    readonly startupTimeoutMs: number;
    readonly unaryTimeoutMs: number;
    readonly cancelTimeoutMs: number;
    readonly quotaTtlMs: number;
    readonly idleSessionTtlMs: number;
    readonly maxLiveSessions: number;
    readonly maxParallelTools: number;
    readonly microSettleMs: number;
    readonly sseKeepaliveMs: number;
    readonly maxFrameBytes: number;
    readonly maxMcpBodyBytes: number;
    readonly cloudCodeEndpoint: string;
    readonly apiServerUrl: string;
    readonly ideVersion: string;
  }

  export interface ServerHandle {
    baseUrl: string;
    csrfToken: string;
    /** Resolved --gemini_dir when backed by a persistent locked isolatedHome; undefined when ephemeral or fake. */
    readonly persistentHomeDir?: string;
    onExit(cb: (code: number | null, signal: NodeJS.Signals | null) => void): void;
    dispose(): Promise<void>;
  }
  ```
- **Unary RPC (`callUnary`)**:
  - `POST`, `Content-Type: application/json`, default timeout `30_000 ms` (`cancelTimeoutMs = 5_000 ms` for `CancelCascadeInvocation`), response body capped at `maxFrameBytes` (`16 MiB`; `64 KiB` on error bodies).
  - Non-2xx HTTP status or Connect JSON `{ code, message }` throws typed `LgsvrError` (`unauthenticated`, `invalid_argument`, `failed_precondition`, `resource_exhausted`, `unavailable`, `canceled`, `internal`, `doorstop_misconfigured`, `protocol_error`, `unknown`).
- **Server-Streaming RPC (`callServerStream`)**:
  - `ConnectStreamOptions`: `{ signal?: AbortSignal; maxFrameBytes?: number; onOpen?: () => void }`.
  - Sends `POST` with `Content-Type: application/connect+json` and 5-byte request frame `[0x00][u32be length][utf8 json]`.
  - Once HTTP `2xx` response headers arrive, invokes `options?.onOpen?.()` synchronously before awaiting body chunks so `TurnCoordinator` confirms subscription establishment prior to calling `SendUserCascadeMessage`. Non-2xx responses read up to `64 KiB` and throw `LgsvrError` without calling `onOpen`.
  - Incrementally decodes 5-byte frames across arbitrary TCP chunk boundaries:
    - `frameLen > maxFrameBytes` (`16 MiB`): throws `LgsvrError('protocol_error', ...)`.
    - `(flags & 0x01) !== 0`: rejects compressed frames with `protocol_error`.
    - `(flags & 0x02) !== 0`: parses EndStream JSON `{ error?: { code, message } }`; throws `LgsvrError` if `error` is present, otherwise terminates cleanly.
    - `flags === 0x00`: yields parsed JSON frame.
    - Premature EOF without EndStream frame throws `protocol_error`; `AbortSignal` destroys `ClientRequest` and response stream immediately and throws `canceled`.
- **Paginated Trajectory Step Reader (`src/connect-client.ts`)**:
  - Real `language_server.exe` clamps `GetCascadeTrajectorySteps` responses to **`256` steps (`0x100`)** per page (`TRAJECTORY_STEPS_PAGE_SIZE = 256`).
  - `fetchTrajectoryStepsFrom(client, cascadeId, startOffset = 0, options?)`: calls `getCascadeTrajectorySteps({ cascadeId, ...(offset > 0 ? { stepOffset: offset } : {}) }, options)` in a loop, appending `page = res.steps ?? []` and advancing `offset += page.length` **`while (page.length >= TRAJECTORY_STEPS_PAGE_SIZE)`**, stopping once `page.length < TRAJECTORY_STEPS_PAGE_SIZE`. Enforces `MAX_TRAJECTORY_STEPS = 65_536` (`protocol_error` if exceeded) to prevent infinite loops on malformed servers.
  - `fetchAllTrajectorySteps(client, cascadeId, options?)`: invokes `fetchTrajectoryStepsFrom(client, cascadeId, 0, options)`.

#### `LanguageServerService` Wire Contracts

| RPC | Request DTO | Response DTO Used | Wire Semantics |
| --- | --- | --- | --- |
| `GetAuthStatus` | `{}` | `{ authResult?: { hasValidAuth?: boolean; uiMessage?: string; generalError?: Record<string, unknown>; ineligible?: Record<string, unknown>; verificationRequired?: Record<string, unknown>; tosViolation?: Record<string, unknown>; projectRequired?: Record<string, unknown>; headlessAuthRequired?: Record<string, unknown>; licenseRequired?: Record<string, unknown> } }` | Readiness and keyring auth check (`hasValidAuth === true`), plus account-block oneof and transient `generalError` diagnostics |
| `GetAvailableModels` | `{}` | `{ response?: { models?: Record<string, WireAvailableModel> } }` | Live model inventory, capabilities, and `quotaInfo` |
| `RefreshMcpServers` | `{ shallow?: boolean; serverName?: string }` | `{}` | Invoked as `{ shallow: true, serverName: 'host' }` to reload `"host"` `tools/list` in place without `"already loaded, skipping append"` |
| `StartCascade` | `{ source: 1; requestedModel: string }` | `{ cascadeId: string }` | Allocates a new Cascade trajectory |
| `SendUserCascadeMessage` | `{ cascadeId: string; items: Array<{ text: string }>; media?: CascadeMediaItem[]; deliveryStrategy?: MessageDeliveryStrategy; cascadeConfig: { plannerConfig: { requestedModel: { model: string }; toolConfig?: CascadeToolConfig; promptSectionCustomizationConfig?: PromptSectionCustomizationConfig }; executorConfig?: CascadeExecutorConfig }; blocking: false }` | `{}` | Non-blocking turn enqueue after `StreamAgentStateUpdates` `onOpen` |
| `StreamAgentStateUpdates` | `{ conversationId: string; subscriberId: string }` | Framed stream of `{ update?: { status?: CascadeRunStatus; mainTrajectoryUpdate?: { stepsUpdate?: { indices?: number[]; steps?: CortexStep[] } } } }` | Real-time step and status updates |
| `GetCascadeTrajectorySteps` | `{ cascadeId: string; stepOffset?: number }` | `{ steps?: CortexStep[] }` | Up to `256` steps starting at `stepOffset` (default `0`) |
| `GetCascadeTrajectoryGeneratorMetadata` | `{ cascadeId: string }` | `{ generatorMetadata?: GeneratorMetadataEntry[] }` | Per-generation token usage entries across the cascade |
| `CancelCascadeInvocation` | `{ cascadeId: string }` | `{}` | Best-effort server turn cancellation (`5_000 ms` timeout) |
| `RevertToCascadeStep` | `{ cascadeId: string; stepIndex: number; conversationOnly: true }` | `{}` | **`stepIndex` is 0-based inclusive** (`anchor.stepCount - 1`), keeping steps `0 .. stepIndex` (`anchor.stepCount` steps). Valid strictly for **`0 <= stepIndex < serverSteps.length - 1`** (at least 1 terminal trailing step removed). |
| `ForkConversation` | `{ sourceCascadeId: string; forkAtStepIndex: number }` | `{ newCascadeId: string; forkedAtStepIndex?: number }` | **`forkAtStepIndex` is 0-based inclusive** (`anchor.stepCount - 1`, final completed turn step before next `USER_INPUT`; requires `anchor.stepCount >= 1`). Client validates non-empty `newCascadeId`. |
| `DeleteCascadeTrajectory` | `{ cascadeId: string }` | `{}` | Best-effort trajectory deletion on explicit reset, ephemeral turn end, superseded cascade replacement, or 256-entry durable LRU overflow |

### 3.2 Language Server Process, Per-Spawn `--config_dir` & `owner.lock` Isolation (`src/server-process.ts`)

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
    --gemini_dir <geminiDir>
    --config_dir <perSpawnConfigDir>
    --app_data_dir antigravity
    --cloud_code_endpoint https://daily-cloudcode-pa.googleapis.com
    --api_server_url https://generativelanguage.googleapis.com
    --disable_telemetry
  ```
  `--headless` is omitted so `language_server.exe` authenticates through the OS keyring (`compositeTokenStorage`). `stdin` is `'ignore'`.
- **Per-Spawn `--config_dir` (`mcp_config.json` Isolation)**:
  - `language_server.exe` resolves a relative `--config_dir` under `--gemini_dir`. Pass only the generated directory name.
  - Each launch creates a private `pi-agy-lgsvr-cfg-*` directory (mode `0o700`) under the locked or ephemeral Gemini home. Its `mcp_config.json` (mode `0o600`) holds the host bridge URL and bearer token.
  - Shutdown clears the token and removes the temporary directory. A forced process kill can leave an orphan directory; subsequent launches use a fresh directory.
- **Durable `isolatedHome` Resolution & Exclusive `<isolatedHome>/owner.lock`**:
  - Candidate durable `isolatedHome` resolves in order:
    1. `config.isolatedHome` (when non-empty; marks `explicitIsolatedHome = true`)
    2. `PI_AGY_LGSVR_HOME` environment variable (case-insensitive key scan on Windows)
    3. `join(os.homedir(), '.pi', 'agent', 'antigravity-lgsvr')`
  - Walks every existing ancestor directory segment from `path.parse(resolvedHome).root` down to `resolvedHome` and `<resolvedHome>/antigravity` via `lstatSync` (failing closed with `LgsvrError('failed_precondition', ...)` on any symlink or non-directory), then creates `resolvedHome` and `<resolvedHome>/antigravity` (`0o700`).
  - Attempts exclusive acquisition of `<resolvedHome>/owner.lock` via `openSync(lockPath, constants.O_CREAT | constants.O_EXCL | constants.O_WRONLY, 0o600)`, writing `{ "pid": <process.pid>, "startedAt": <ms> }\n`:
    - On success: uses `geminiDir = resolvedHome`, `ownsGeminiDir = false`, `persistentHomeDir = resolvedHome`.
    - On `EEXIST`: checks `lstatSync(lockPath)` (rejecting symlinks with `failed_precondition`), parses `pid`, and probes `process.kill(pid, 0)`:
      - Reclaims and unlinks `owner.lock` (retrying `O_CREAT | O_EXCL` once) **only** when `Number.isInteger(pid) && pid > 0 && pid !== process.pid` and `process.kill(pid, 0)` fails with `err.code === 'ESRCH'` (dead process).
      - Otherwise (another live `pi` process owns `resolvedHome`, `EPERM`, or same-PID secondary runtime):
        - If `explicitIsolatedHome === true`: throws `LgsvrError('failed_precondition', ...)` rather than ignoring explicit caller configuration.
        - Otherwise: transparently falls back to an isolated per-process ephemeral `geminiDir = mkdtempSync(join(realpathSync(os.tmpdir()), 'pi-agy-lgsvr-home-'))` (`mkdirSync(join(geminiDir, 'antigravity'), { recursive: true, mode: 0o700 })`, `ownsGeminiDir = true`, `persistentHomeDir = undefined`) so concurrent `pi` instances never corrupt each other's SQLite `.db` files or `sessions.json`.
- **Environment & Launch Retries**:
  - Case-insensitively strips `GEMINI_API_KEY`, `GOOGLE_API_KEY`, `GEMINI_HOME`, `ELECTRON_RUN_AS_NODE`, `CHROME_CRASHPAD_PIPE_NAME`, and incoming `AGY_DOORSTOP_LOG`, then sets `AGY_DOORSTOP_LOG=1`.
  - Reserves an ephemeral loopback port on `127.0.0.1` and executes **1 initial launch + up to 3 bind-race retries (`DEFAULT_MAX_LAUNCH_ATTEMPTS = 4`)** on early child exit before readiness, refreshing `doorstop.log` `logStartOffset` and generating a fresh `csrfToken` per attempt.
- **Readiness & Post-Launch Verification**:
  - Polls `GetAuthStatus({})` (with per-probe timeout `Math.min(5_000, Math.max(100, remainingMs))`) until `authResult?.hasValidAuth === true` within `startupTimeoutMs` (`15_000 ms`):
    - Permanent account-block oneofs (`tosViolation`, `ineligible`, `verificationRequired`, `projectRequired`, `headlessAuthRequired`, `licenseRequired`) or terminal auth `uiMessage` / `generalError` (`message`/`reason`) diagnostics fail fast immediately with non-retryable `unauthenticated` (redacted; transient transport/proxy/refresh signals in either field override soft-auth wording and keep polling until `startupTimeoutMs`).
    - Transient `generalError` or non-terminal `uiMessage` diagnostics reset the bare-unauth counter and continue polling until `startupTimeoutMs` expires (throwing retryable `unavailable` with the redacted probe detail).
    - Bare `hasValidAuth !== true` responses (no permanent oneof, no `generalError`, no `uiMessage`) require **3 consecutive** probes before failing with non-retryable `unauthenticated`.
  - Calls `assertDoorstopLogApplied(modsDir, child.pid, logStartOffset)` to verify all **22** required mods logged `[OK]` for `child.pid` with zero `[ERROR]` lines, then confirms the child is still alive.
- **Shutdown & Synchronous `process.once('exit')` Safety Net**:
  - Upon spawning a child process, `src/server-process.ts` attaches a synchronous `process.once('exit', onProcessExit)` listener (detached via `process.off('exit', onProcessExit)` once normal `dispose()` completes) that synchronously terminates any still-running child tree (`spawnSync('taskkill', ['/T', '/F', '/PID', String(pid)], { stdio: 'ignore', windowsHide: true })` on `win32`; `process.kill(-pid, 'SIGKILL')` / `child.kill('SIGKILL')` on POSIX) and runs synchronous directory/lock cleanup.
  - Async `terminateProcessTree` on Windows (`win32`) runs `taskkill /T /F /PID <pid>` directly without a prior non-force `WM_CLOSE` spawn (falling back to `child.kill('SIGKILL')` if needed); on POSIX, signals `-pid` with `SIGTERM` then `SIGKILL`.
  - Cleanup always overwrites `<perSpawnConfigDir>/mcp_config.json` with `{}\n`, removes `perSpawnConfigDir`, unlinks `<resolvedHome>/owner.lock` when owned by this handle, removes `geminiDir` when `ownsGeminiDir === true`, and preserves durable `<resolvedHome>/antigravity/conversations/*.db` and `<resolvedHome>/sessions.json` when `ownsGeminiDir === false`.

### 3.3 Doorstop Loader & 22 Native Mods (`src/doorstop.ts`, `doorstop/`, `lgsvr-mods/`, `scripts/pin-lgsvr.mjs`)

- **C11 PE Proxy Loader (`doorstop/`)**:
  - Windows x86_64 `dbghelp.dll` PE export-forwarding proxy (`dllmain.c`, `pclntab.c`, `mod_loader.c`, `gen_def.py`, `build.mjs`), built with MinGW-w64 (`x86_64-w64-mingw32-gcc`).
  - Resolves sibling `L"\\lgsvr-mods"`, honors `AGY_DOORSTOP_DISABLE` and `AGY_DOORSTOP_LOG`, and prefixes every `doorstop.log` line with `[pid=%lu] ` via `GetCurrentProcessId()`.
- **22 Required `lgsvr-mods/*.json` (`REQUIRED_MOD_NAMES` in L0 `src/types.ts`)**:
  `language_server.exe` reports `1048576` `maxTokens` in `GetAvailableModels`, while internal `ModelDetailsToModelInfo`, `GetCheckpointConfig`, remote checkpoint experiment overrides, `TrajectoryToChatMessages`, and `oneharness` `DefaultSerializer` token budgets (`serialize` and `finalizeMCDI`) clamp or truncate history unless patched in memory. `REQUIRED_MOD_NAMES` therefore contains **22** required mods (all **47** patches across all **22** mods match `language_server.exe`'s compiled x86_64 codegen with exact `count === 1`):
  1. `allow-midturn-fork` (bypasses local-only `fork.requireForkAtTurnBoundary` so `ForkConversation` succeeds at completed mid-turn tool-batch anchors; see [`docs/specs/native-tree-and-midturn-anchors.md`](native-tree-and-midturn-anchors.md))
  2. `context-1m` (**6 verified `language_server.exe` patches**: aligns `ModelDetailsToModelInfo` and `GetCheckpointConfig` to `1,048,576` (`0x00100000`), returns early from `config.applyCheckpointExperimentOverride`, bypasses `(*TrajectoryChatConverter).TrajectoryToChatMessages`, sets `DefaultSerializer.serialize` budgets to `0x01000000`, and skips `DefaultSerializer.finalizeMCDI` slicing; see [`docs/specs/oneharness-context-1m-and-truncation-guard.md`](oneharness-context-1m-and-truncation-guard.md))
  3. `no-builtin-tools`
  4. `no-checkpoint`
  5. `no-customization-truncation`
  6. `no-default-prompt`
  7. `no-dynamic-reminders` (**3 verified `language_server.exe` symbols**: `prehooks.NewExplorationBudgetHook`, `prehooks.newDirectoryCustomizationsHook`, and `prehooks.newSteerFramingHook`)
  8. `no-fork-notice` (short-circuits `(*CascadeManager).appendForkNotice` at entry so native forks emit no synthetic fork-notice step; see [`docs/specs/fork-only-recovery.md`](fork-only-recovery.md))
  9. `no-lazy-mcp`
  10. `no-mcp-desc-prefix`
  11. `no-mcp-prefix`
  12. `no-mcp-timeout`
  13. `no-restart-notice`
  14. `no-retry-notices`
  15. `no-settings-change`
  16. `no-sonar-monitoring` (**3 verified `language_server.exe` symbols**: `jetski.(*PreToolEvaluator).EvaluateToolCall`, `(*PostToolEvaluator).EvaluateToolResult`, `(*PostInvocationEvaluator).evaluateFinalResponse` (private core reached via `EnforceFinalResponse` and the post-invocation hook), each short-circuited at entry to its no-op early-return ABI (`rax/rbx/rcx/rdi/rsi = 0` + `ret` for `EvaluateToolCall`/`EvaluateToolResult`, and `rax/rbx/rcx/rdi = 0`, `rsi = -1` + `ret` matching `evaluateFinalResponse`'s own early-return sentinel) so no Sonar monitor — heuristic tool-safety or cloud LLM — ever evaluates a tool call, tool result, or final response)
  17. `no-step-truncation`
  18. `no-tool-output-truncation` (**5 verified `language_server.exe` symbols**: `oneharness/internal/tooldecorators.NewOutputTruncationDecorator`, `oneharness/internal/tooldecorators.NewOutputTruncationDecoratorV202610`, `tools.newMcpToolRunner`, `handlers.(*McpHandler).Handle`, and `oneharness/internal/tools/tools.NewProviderTool` so MCP multimodal tool results — images, audio, video, PDF, embedded binary resources — are never stripped from `ToolResult.Media` by `(*providerToolWrapper).offloadMedia`)
  19. `no-tool-summary`
  20. `no-tool-timestamp`
  21. `parallel-mcp-tools` (**2 verified `language_server.exe` symbols**: patches `jetski/cortex/core/tools/tools.(*mcpToolWrapper).CanRunConcurrently` to return `true` so `oneharness` dispatches sibling MCP tool calls concurrently, and patches `oneharness/internal/agentexecutor/agentexecutor.(*PreparedTurn).BuildRunInput` so `ExecutorConfig.MaxParallelTools` honors any explicit TS RPC value while falling back to `16` when `nil`)
  22. `pre-stream-api-retry` (**2 verified `language_server.exe` patches** in `oneharness/internal/core/core.(*Machine).completeModelError`: guards retries on pre-stream `*r9 == 0` with NOP padding over the removed stack-offset check, and caps pre-stream retries at `2` via `cmp r13, 2`)

- **Single-Source-of-Truth C11-Schema Mod Validation (`assertDoorstopModsDir`, `assertDoorstopPreflight`, `assertDoorstopReady`)**:
  - `assertDoorstopModsDir(modsDir: string, options?: { exactSet?: boolean }): Record<RequiredModName, string>` in L1 `src/doorstop.ts`:
    - Walks every existing ancestor directory segment from the path root via `lstatSync` plus `modsDir` and every `.json` file inside it (rejecting symlinks with `doorstop_misconfigured`).
    - Validates every `.json` file against the full C11 `doorstop/src/mod_loader.c` contract:
      - File byte size in `1 .. 65536` (`MOD_MAX_FILE_BYTES`).
      - String `"name"` (`1 .. 127` UTF-8 bytes, no control characters `< 0x20`), boolean `"enabled"`.
      - Either a `"patches"` array of `1 .. 8` (`MOD_MAX_PATCHES`) patch objects or top-level inline patch fields (never both).
      - Each patch object has `"symbol"` (`1 .. 511` UTF-8 bytes, no control chars), `"match_mode"` in `"offset"` (default when omitted) or `"pattern"`, and `"patch"` whitespace-separated 2-nibble hex bytes (`1 .. 256` bytes, **`??` wildcards forbidden**).
      - `"offset"` mode requires `"expected"` hex (`1 .. 256` bytes, `??` wildcards allowed), optional signed 64-bit integer `"offset"`, and forbids `"pattern"` and `"patch_offset"`.
      - `"pattern"` mode requires `"pattern"` hex (`1 .. 256` bytes, `??` wildcards allowed), optional signed 64-bit integer `"patch_offset"`, optional `"expected"` hex (`1 .. 256` bytes, `??` wildcards allowed), and forbids `"offset"`.
    - Confirms all 22 `REQUIRED_MOD_NAMES` exist with matching `"name"` and `enabled === true` (and when `options?.exactSet === true`, rejects any extra `.json` files in `modsDir`).
  - `assertDoorstopPreflight(binDir, env)` rejects `AGY_DOORSTOP_DISABLE=1`, verifies ancestor + leaf non-symlink integrity and PE `MZ` header on `<binDir>/dbghelp.dll`, delegates `<binDir>/lgsvr-mods` validation to `assertDoorstopModsDir`, and checks `<binDir>/lgsvr-mods/doorstop.log` (when present) via `lstatSync`.
  - `assertDoorstopReady(config, env, packageRoot)` resolves `language_server.exe`, verifies ancestor + leaf non-symlink integrity and PE `MZ` header on `language_server.exe`, and calls `assertDoorstopPreflight`.
  - `doorstop/scripts/test.mjs` and `scripts/pin-lgsvr.mjs` call `assertDoorstopModsDir(modsDir, { exactSet: true })` (and `assertDoorstopPreflight` on pinned destinations) directly.

### 3.4 Pure Loopback MCP Bridge & Per-Cascade Routing (`src/mcp-bridge.ts`, `src/types.ts`)

`src/mcp-bridge.ts` is a pure L1 Streamable HTTP/SSE MCP transport bound strictly to `127.0.0.1:0` with zero knowledge of `__pi_agy_call_tool` or `<harness_tool_update>`:

```ts
export interface McpBridge {
  readonly url: string;
  readonly token: string;
  setTools(tools: readonly PiToolDef[]): void;
  registerCascadeHandler(cascadeId: string, handler: McpToolCallHandler): void;
  unregisterCascadeHandler(cascadeId: string): void;
  close(): Promise<void>;
}
```

- **Security & Resource Hygiene**:
  - Constant-time `crypto.timingSafeEqual` check on `Authorization: Bearer <token>` (`401` before reading body).
  - Enforces `maxMcpBodyBytes` (`8 MiB`): when `Content-Length` or streamed bytes exceed `8 MiB`, immediately stops reading, sends `413 Payload Too Large` with `Connection: close`, and destroys the underlying socket once flushed (never calling `req.resume()` on oversized bodies).
  - Every per-call SSE keepalive `setInterval` timer calls `.unref()` so open SSE streams never pin the Node event loop on process exit.
- **Pure `tools/list`**:
  - Serves the exact tool array last configured via `setTools(tools)` (`{ name, description: tool.description ?? '', inputSchema }`).
- **Per-Cascade `tools/call` Dispatch & Non-Destructive Unregistration**:
  - Extracts `conversationId = params._meta?.["antigravity.google/conversation_id"]` (`language_server.exe` unconditionally injects `convID` on every `callToolMCP`).
  - Requires `typeof conversationId === 'string' && conversationId.length > 0` and a matching handler in `#handlers.get(conversationId)`. Missing, `null`, non-string, or unregistered `conversation_id` (or a closed bridge) immediately returns HTTP `200` JSON-RPC error `{ code: -32000, message: ... }` without opening SSE.
  - For a registered cascade: immediately flushes `200 OK` (`Content-Type: text/event-stream; charset=utf-8`), emits `: keepalive\n\n` every `sseKeepaliveMs` (`15_000 ms`) (plus JSON-RPC `notifications/progress` when `_meta.progressToken` is a string or number), and awaits `handler(toolName, toolArgs, callAbortController.signal)`.
  - Writes `event: message\ndata: <jsonrpc result or -32000 error>\n\n` and ends the response; client HTTP disconnect fires `callAbortController.abort(...)`.
  - `unregisterCascadeHandler(cascadeId)` deletes `cascadeId` from `#handlers` so **new** incoming `tools/call` requests for `cascadeId` immediately return JSON-RPC `-32000`, **without** aborting already-accepted in-flight SSE requests (already-accepted in-flight SSE requests complete or terminate cleanly when their `handler` promise resolves/rejects — such as via `TurnCoordinator.cancel()` — or when `McpBridge.close()` shuts down the server).
  - `close()` marks the bridge closed, clears `#handlers`, aborts and terminates all remaining in-flight SSE responses with JSON-RPC `-32000`, and closes the HTTP server and active sockets.

### 3.5 Turn Coordinator, Watermarks, Short-Circuit Accounting & Error Classification (`src/turn-coordinator.ts`)

`TurnCoordinator` owns one active Cascade turn (one `StreamAgentStateUpdates` stream and its parked MCP calls across Pi tool-execution yield/resume rounds). It depends only on `src/types.ts`, `src/connect-client.ts`, and Node built-ins, and has zero awareness of `__pi_agy_call_tool` (correlating raw wire tool names and canonicalized arguments 1-to-1 against `plannerResponse.toolCalls`).

1. **Stream Handshake Before Enqueue & Dual Read-Only Watermarks**:
   - Captures `baselineStepCount` (`session.lastStepCount`) and `baselineMetaCount` (`session.lastMetaCount`) at construction.
   - `start()` opens `streamAgentStateUpdates({ conversationId: cascadeId, subscriberId }, { signal, onOpen })` and **awaits `onOpen`** (racing early stream error, premature EOF, or `AbortSignal`) **before** calling `sendUserCascadeMessage(..., blocking: false)`.
   - Ignores initial `CASCADE_RUN_STATUS_IDLE` frames until `sawTurnActivity` becomes `true` (`status === 'CASCADE_RUN_STATUS_RUNNING'` or any step update with `stepIndex >= baselineStepCount`). Ignores all steps with `stepIndex < baselineStepCount`.
2. **Prefix-Invariant `<SYSTEM_MESSAGE>` Stripping & Rewrite-Safe Delta Diffing**:
   - Strips regurgitated Cortex reminder blocks matching `The following is a <SYSTEM_MESSAGE>[\s\S]*?<\/SYSTEM_MESSAGE>[ \t]*(?:\r?\n)?` **only** when `The following is a <SYSTEM_MESSAGE>` starts at string index `0` or immediately after `\n` (never consuming a preceding `\n` that was already emitted, preserving strict prefix invariance of already-emitted text).
   - While `step.status !== 'CORTEX_STEP_STATUS_DONE'`, holds back a trailing suffix starting at index `0` or immediately after `\n` if it is a strict prefix of `The following is a <SYSTEM_MESSAGE>` or an unclosed `The following is a <SYSTEM_MESSAGE>...` block of length `<= 8_192` bytes (`8 KiB` cap; also waiting one frame if a closed block ends with `\r` at buffer end so `\r\n` is consumed cleanly). Releases held-back bytes verbatim once the prefix diverges, exceeds `8 KiB`, or the step reaches `DONE`.
   - Guards cumulative delta diffing if cleaned `thinking` or `text` shrinks/rewrites: clamps `emitted.thinking = Math.min(emitted.thinking, thinking.length)` and `emitted.text = Math.min(emitted.text, cleanedText.length)`, emitting a delta only when the new string extends past the clamped offset.
3. **Retiring Resolved `MCP_TOOL` Steps, `noteShortCircuitedToolCall`, & Batch Parking**:
   - Tracks active `CORTEX_STEP_TYPE_MCP_TOOL` / `CORTEX_STEP_TYPE_GENERIC` steps (`stepIndex >= baselineStepCount`) in `#mcpStepsByIndex`, plus `#retiredMcpStepIndices = new Set<number>()`.
   - Any `stepIndex` in `#retiredMcpStepIndices` (or `< #activePlannerStepIndex`) is ignored by `#processMcpToolStep`.
   - When a new `PLANNER_RESPONSE` (`stepIndex > #activePlannerStepIndex`) arrives, all entries in `#mcpStepsByIndex` move to `#retiredMcpStepIndices` and `#mcpStepsByIndex` clears. When `resumeWithToolResults` resolves a batch of parked calls, all `DONE`/`ERROR`/`CANCELED` indices move to `#retiredMcpStepIndices` and each resolved parked or short-circuited call retires its exact `RUNNING` step (by `mcpTool.toolCall.id` or contiguous `activePlannerStepIndex + 1 + orderIndex`, falling back to oldest remaining unprotected `RUNNING` indices—with an excess-running cap for unobserved non-contiguous short-circuits—only when unmatched) so active out-of-order sibling steps remain unretired.
   - `ActiveTurnHandle` exposes `noteShortCircuitedToolCall(rawName: string, rawArgs: Record<string, unknown>): void`:
     - Invoked by L3 `LgsvrRuntime` whenever a disallowed or malformed `tools/call` is answered immediately with `{ isError: true }` without parking.
     - Marks `#phaseSubstantiveOutput = true` so if Cascade transitions silently to `IDLE` after receiving the tool error, `#settleIdle` settles cleanly instead of failing with `malformed_response`.
     - Consumes an exact `(rawName, stableCanonicalJson(rawArgs))` match from `#remainingExpectedToolCalls` immediately (and retires its exact step when on a contiguous layout or matched by `mcpTool.toolCall.id`) if `#plannerResponseDone` is `true`, deferring non-exact round-scoped matches into `#deferredRoundShortCircuits` (so they cannot steal an exact valid sibling's slot or leak into the next planner round) and queuing pre-DONE calls in `#pendingPreDoneShortCircuits`, then evaluates yield/settlement so sibling valid tools in a mixed `[valid, forbidden]` batch take the `0 ms` fast-path yield with zero deadlock.
   - Yield evaluation runs on `tools/call` arrival, `noteShortCircuitedToolCall`, `PLANNER_RESPONSE` `DONE`, and `MCP_TOOL` / `GENERIC` status transitions (`#plannerResponseDone && #arrivedCalls.length > 0`):
     - **0 ms fast path**: `#remainingExpectedToolCalls.length > 0 && #arrivedCalls.length + matchedDeferredShortCircuits >= #remainingExpectedToolCalls.length`.
     - **Debounced staggered/serialized path**: requires `#getRunningMcpCount() > 0` and `#arrivedCalls.length >= #getRunningMcpCount()`, arming a resettable `microSettleMs` (`40 ms`) timer without waiting for `PENDING` steps.
   - Uses 3-pass correlation (Pass 1: exact `(rawName, stableCanonicalJson(rawArgs))` across arrived calls; Pass 2: drain `#deferredRoundShortCircuits` only when no unarrived valid sibling remains; Pass 3: FIFO `rawName` fallback / synthetic fallback ID) and yields raw `TurnToolCall[]` (and registers `parkedCallIds`) in `plannerResponse.toolCalls` declaration order to L3.
4. **Absolute-Index Flush, Occupancy Usage Accounting & Empty-Output Detection**:
   - On `IDLE` settlement (`sawTurnActivity && status === 'CASCADE_RUN_STATUS_IDLE' && parkedCallCount === 0`), concurrently calls `fetchTrajectoryStepsFrom(client, cascadeId, baselineStepCount)` (`newSteps`, giving `finalStepCount = baselineStepCount + newSteps.length`) and `getCascadeTrajectoryGeneratorMetadata({ cascadeId })` (`allMeta`, giving `finalMetaCount = allMeta.length`).
   - **Unstreamed `ERROR_MESSAGE` Guard in `#settleIdle`**: Immediately after `detectSilentContextTruncation(...)` and before flushing final deltas or emitting `done`, `#settleIdle` scans `newSteps` for any `CORTEX_STEP_TYPE_ERROR_MESSAGE` step and routes it through `#processErrorStep` so unstreamed turn errors fail closed rather than settling `done`.
   - Iterates `j = 0 .. newSteps.length - 1` using the **absolute step index** `absStepIndex = this.#baselineStepCount + j` against `#emittedLengthsByStep` to flush any unstreamed final cleaned `thinking` or `text` (`isDone = true`) from `PLANNER_RESPONSE` steps in `newSteps`.
   - **Empty-Output Guard**: Tracks `#phaseSubstantiveOutput` (reset to `false` at `start()` and `resumeWithToolResults()`, set to `true` on any non-whitespace `text_delta`, non-whitespace `thinking_delta`, yielded `tool_use`, or `noteShortCircuitedToolCall`). If `#settleIdle` completes with `!#phaseSubstantiveOutput`, fails the turn with retryable `new LgsvrError('unavailable', 'provider stopped with: malformed_response', { retryable: true })`.
   - **Per-Turn Watermark & Occupancy Usage Calculation (`computeTurnUsage`)**:
     - Slices `newMeta = allMeta.slice(baselineMetaCount)` for `chatModel?.usage` entries, falling back to `step.metadata?.usage` across `newSteps` when `newMeta` has zero usage entries.
     - **Prompt occupancy (`input`, `cacheRead`, `cacheWrite`)**: taken from the **final** usage entry in the turn slice (actual context-window occupancy at turn end, avoiding $O(N^2)$ inflation across multi-step tool loops or multi-turn cascades).
     - **Generated tokens (`output`, `thinkingOutput`)**: **summed** across all usage entries in the turn slice (`entryOutput = directOutput > 0 ? directOutput : responseOutputTokens + thinkingOutputTokens`).
     - `totalTokens = input + output + cacheRead + cacheWrite`.
   - Emits `{ type: 'done', stopReason, usage, finalStepCount, finalMetaCount }`.
5. **Rich Error Classification (`classifyCascadeError`) & Cancel Semantics**:
   - Inspects numeric/string `errorCode` (gRPC codes and HTTP statuses) together with `userErrorMessage`, `shortError`, `fullError`, `errorMessage.message`, and Connect transport details (all passed through `redactSecrets`):
     - Skips generic OneHarness placeholder `userErrorMessage` (`'Agent execution terminated due to error.'`) when choosing `primaryDetail` so real `shortError`/`message`/`fullError` diagnostics surface, trimming `primaryDetail` before `\n(N) attached stack trace` / `Wraps: (N) attached stack trace` and stripping attached stack traces and echoed malformed function-call payloads from `combined` during classification.
     1. **Context Window Overflow** -> `LgsvrError('invalid_argument', 'context window exceeded: <detail>', { retryable: false })` on token/prompt/context-limit patterns (`context window`, `context length`, `prompt is too long`, `prompt too long`, `input token count.*exceeds`, `maximum context`, `request_too_large`, HTTP `413`, or `too many tokens` without rate-limit/throttle wording).
     2. **Hard Quota / Plan / Billing Exhaustion** -> `LgsvrError('resource_exhausted', 'quota exceeded: <detail>', { retryable: false })` on monthly/daily/plan allowance exhaustion, `insufficient_quota`, `out of budget`, `billing`, model unavailable on plan, or multi-hour quota reset windows without short retry-after hints.
     3. **Transient Rate Limit (`429`)** -> `LgsvrError('resource_exhausted', '429 rate limit exceeded: <detail>', { retryable: true })` on burst throttles, `RATE_LIMIT`, `RESOURCE_EXHAUSTED` per-minute rate limits, `too many requests`, `slow_down`, or short `retry after` cooldowns.
     3b. **Transient Malformed / Discarded Model Output** -> `LgsvrError('unavailable', 'provider stopped with: malformed_response: <detail>', { retryable: true })` (guarded by `!hasExplicitAuthSignal && !hasExplicitPermanentClientCode`, defined in rules 5 and 6) on OneHarness `core.resolveModelOutput` malformed function call / generation error / unspecified stop-reason failures and empty model output responses (`model output must contain either output text or tool calls`), leaving content safety filter blocks and output-token-limit errors non-retryable.
     4. **Transient Upstream / Capacity / Transport Error (`5xx` / Overload / Network)** -> `LgsvrError('unavailable', '503 service unavailable: <detail>', { retryable: true })` on gRPC `14`/`UNAVAILABLE`, `4`/`DEADLINE_EXCEEDED`, HTTP `408`/`500`/`502`/`503`/`504`/`520`/`524`/`525`/`529`, `OVERLOADED`, and (guarded by `!hasExplicitAuthSignal && !hasExplicitPermanentClientCode`) `fallback === 'unavailable'`, `overloaded`, `model is at capacity`, `experiencing high traffic`, `model_capacity_exhausted`, `prefill_queue_overloaded`, `server_busy`, `network issue`, `network_error`, stream disconnects, HTTP/2 GOAWAY/stream resets, and Go/WinSock transport resets (`tls:? handshake`, `broken pipe`, `no such host`, `forcibly closed by the remote host`, `dial|read|write tcp[46]?`, `wsarecv`/`wsasend`).
     5. **Auth / Permission (`401` / `403`)** -> `LgsvrError('unauthenticated', '<detail>', { retryable: false })` on `hasExplicitAuthSignal`: gRPC `16`/`7`, HTTP `401`/`403`, `UNAUTHENTICATED`/`PERMISSION_DENIED`, Connect EndStream `unauthenticated`/`permission_denied` fallback (`fallback === 'unauthenticated'`), or auth-failure messages.
     6. **Remaining Non-Retryable Permanent Errors** -> `LgsvrError(permanentCode, '<detail>', { retryable: false })`. `hasExplicitPermanentClientCode` covers `invalid_argument` signals (gRPC `3`/`11`, HTTP `400`, `INVALID_ARGUMENT`/`OUT_OF_RANGE`, `fallback === 'invalid_argument'`) and `failed_precondition` signals (gRPC `5`/`9`, HTTP `404`/`412`, `NOT_FOUND`/`FAILED_PRECONDITION`, `fallback === 'failed_precondition'`). Remaining permanent mappings resolve gRPC `10`/HTTP `409`/`ABORTED` to `failed_precondition`, gRPC `2`/`UNKNOWN` to `unknown`, and gRPC `12`/`13`/`15`/`INTERNAL`/`UNIMPLEMENTED`/`DATA_LOSS` to `internal`, otherwise keeping `fallback ?? 'internal'`.
   - `cancel(options?: { skipRpc?: boolean })`: synchronously clears debounce timers, rejects all pending/parked MCP promises, and aborts `StreamAgentStateUpdates`; unless `options?.skipRpc === true` (used when `language_server.exe` has already exited), awaits best-effort `CancelCascadeInvocation({ cascadeId })` bounded by `cancelTimeoutMs` (`5_000 ms`).

### 3.6 Multi-Session Concurrency, `__pi_agy_call_tool` Evolution & Durable Recovery (`src/runtime.ts`)

#### A. Per-`sessionId` Concurrency, Parked `finally` Guard & Race-Free `#toolRefreshMutex` Turn Leases

- **Per-`sessionId` FIFO Lock & `RuntimeStatus`**:
  - `LgsvrRuntime` serializes turns **only per `sessionId`** (`#sessionLocks: Map<string, SessionLockQueue>`, abortable via `AbortSignal`). Ephemeral turns (`ephemeral: true` or omitted `sessionId`) run without a session lock.
  - Up to `maxLiveSessions = 16` independent Pi sessions and subagents stream LLM generation and execute tools **concurrently in parallel** on one shared `language_server.exe`.
  - `RuntimeStatus` exposes `activeTurnCount: number` (current `#activeCascadeTurns`), `liveSessionCount`, `parkedSessionCount`, `cachedModelCount`, `running`, `disposed`, `mcpUrl`, `serverBaseUrl`, and `sessions`.
- **Upfront Request & Tool Schema Validation**:
  - Rejects any caller-supplied `PiToolDef` named `'__pi_agy_call_tool'` (`SYNTHETIC_CALL_TOOL_NAME`, defined exclusively inside L3 `src/runtime.ts`) with non-retryable `LgsvrError('invalid_argument', ...)`.
  - Deep-clones every `tool.inputSchema` via `JSON.parse(JSON.stringify(tool.inputSchema))` up front, throwing non-retryable `LgsvrError('invalid_argument', ...)` on circular or non-serializable schemas.
  - For non-Step-1 turns: rejects empty `request.messages` (`messages.length === 0`) or any turn whose uncovered delta slice contains neither prior `<conversation_history>` turns to continue nor any non-empty `user`/`systemUpdate` text nor any `media` with non-retryable `LgsvrError('invalid_argument', ...)`.
- **Atomic Turn-Lease Transitions Under `#toolRefreshMutex`**:
  - Runtime maintains `#hostGeneration: number`, `#resetEpoch: number`, `#serverTools: Map<string, PiToolDef>`, `#serverSyncedOnce: boolean`, `#activeCascadeTurns: number`, `#parkedSessions: Set<string>`, and `#toolRefreshMutex`.
  - Every active turn lease captures `leaseGen = #hostGeneration` at creation; `releaseActive()` and `transferToParked()` become no-ops whenever `#hostGeneration !== leaseGen` (after `onExit` or `dispose()`).
  - **New / Delta Turn Lease Acquisition (`#acquireTurnLeaseAndSyncTools`)** executes under `#toolRefreshMutex`:
    1. **Branch 1 — Mandatory Initial Sync or Idle Fast-Sync (`!#serverSyncedOnce || (#activeCascadeTurns === 0 && #parkedSessions.size === 0)`)**:
       - Increments `#activeCascadeTurns += 1`.
       - If `!#serverSyncedOnce` or `clonedTools` differs from `#serverTools`: calls `host.mcpBridge.setTools([...clonedTools, SYNTHETIC_CALL_TOOL_DEF])` and `await host.client.refreshMcpServers({ shallow: true, serverName: 'host' }, { signal })`.
         - If `refreshMcpServers` fails (and `#hostGeneration` is unchanged): restores previous `host.mcpBridge.setTools(#serverSyncedOnce ? [...#serverTools.values(), SYNTHETIC_CALL_TOOL_DEF] : [])`, decrements `#activeCascadeTurns -= 1`, releases `#toolRefreshMutex`, and rethrows the `LgsvrError`.
         - On success: updates `#serverTools` (`#serverSyncedOnce = true`) and updates **only** `advertisedToolDigests` and `advertisedToolSchemaDigests` on all idle resident/persisted sessions (**never** overwriting `session.knownTools` or `session.routedViaCallTool`).
       - Releases `#toolRefreshMutex` with `#activeCascadeTurns` held (`>= 1`).
    2. **Branch 2 — Busy / Parked Non-Blocking (`#serverSyncedOnce && (#activeCascadeTurns > 0 || #parkedSessions.size > 0)`)**:
       - Never waits for another session's active stream or parked tool (`0 ms` wait). Increments `#activeCascadeTurns += 1` inside `#toolRefreshMutex` and releases `#toolRefreshMutex` immediately, handling per-session tool deltas via `<harness_tool_update>` and `__pi_agy_call_tool`.
  - **Step 1 (Parked Continuation) Lease Acquisition**: acquires `#toolRefreshMutex` briefly to atomically execute `#activeCascadeTurns += 1` and `#parkedSessions.delete(sessionId)` before calling `resumeWithToolResults`.
  - **Yield-to-Parked Transition**: when a persistent session yields `tool_use`, executes `#parkedSessions.add(sessionId)` **before** decrementing `#activeCascadeTurns -= 1` (marking the turn lease transferred to `#parkedSessions` so `#activeCascadeTurns + #parkedSessions.size` never momentarily drops to `0`).
  - **Parked `finally` Guard & Cleanup Ordering**:
    - When `outcome.yieldedToolUse === true` (persistent session): keeps `cascadeId` registered on `McpBridge` and does **not** call `activeTurn.cancel()`, releasing only the per-`sessionId` lock.
    - Whenever `!outcome.yieldedToolUse` (settled `done`, `error`, thrown exception, early consumer break, or ephemeral turn): decrements `#activeCascadeTurns -= 1` (if still holding the active lease), calls `mcpBridge.unregisterCascadeHandler(cascadeId)`, awaits `activeTurn.cancel()` whenever `!outcome.settledDone`, deletes any ephemeral `cascadeId`, and **then** releases the per-`sessionId` lock.

#### B. `__pi_agy_call_tool` Router, Exhaustive `consumeToolDelta` & Cascade XML Framing

- **Synthetic Router Definition (L3-private `SYNTHETIC_CALL_TOOL_DEF`)**:
  ```json
  {
    "name": "__pi_agy_call_tool",
    "description": "Invoke a dynamic or schema-updated tool declared in <harness_tool_update> by name and arguments object.",
    "inputSchema": {
      "type": "object",
      "properties": {
        "name": { "type": "string", "description": "Target tool name." },
        "arguments": { "type": "object", "description": "JSON object of arguments for the target tool." }
      },
      "required": ["name"]
    }
  }
  ```
- **Opening `<system_instructions>` Routing Rule**: On Step 6 (`StartCascade`), `<system_instructions>` appends:
  > `If a tool listed in <harness_tool_update> is absent from your direct tool declarations or marked stale, invoke it via __pi_agy_call_tool with {"name": "<tool_name>", "arguments": { ... }}.`
- **Per-Session Tool Tracking & Exhaustive `consumeToolDelta(session, tools)`**:
  - Each `CascadeSession` tracks (and persists in `sessions.json`):
    - `advertisedToolDigests: Map<string, string>` — full `{ name, description: description ?? '', inputSchema }` SHA-256 digests currently in `#serverTools`.
    - `advertisedToolSchemaDigests: Map<string, string>` — `inputSchema`-only SHA-256 digests currently in `#serverTools`.
    - `knownTools: Map<string, string>` — tool state delivered into this cascade's conversation (`fullHash` or `'disabled'`), initialized from `advertisedToolDigests` when the cascade opens.
    - `routedViaCallTool: Set<string>` — tool names whose latest declaration in this cascade instructed the model to route via `__pi_agy_call_tool`, initialized empty when the cascade opens.
    - `allowedTools: Map<string, PiToolDef>` — runtime-only active tool map for the current step.
  - `consumeToolDelta(session, tools)` computes `{ deltaText, nextKnown, nextRouted }` against cloned `nextKnown = new Map(session.knownTools)` and `nextRouted = new Set(session.routedViaCallTool)`:
    1. For each `tool` in `tools` (`fullHash`, `schemaHash`, `needsCallTool = session.advertisedToolSchemaDigests.get(tool.name) !== schemaHash`):
       - If `nextKnown.get(tool.name) === fullHash && needsCallTool === nextRouted.has(tool.name)` (equivalently, `!(session.advertisedToolDigests.get(tool.name) === fullHash && nextRouted.has(tool.name))` and not newly demoted from `advertisedToolSchemaDigests`): emit nothing.
       - Otherwise set `nextKnown.set(tool.name, fullHash)`:
         - If `session.advertisedToolDigests.get(tool.name) === fullHash`: `nextRouted.delete(tool.name)` -> emit `[tool restored — invoke <name> directly]`.
         - Else if `session.advertisedToolSchemaDigests.get(tool.name) === schemaHash`: `nextRouted.delete(tool.name)` -> emit `[tool description updated — direct <name> schema is current; invoke <name> directly]: {"name":...,"description":...}`.
         - Else: `nextRouted.add(tool.name)` -> if `!session.advertisedToolDigests.has(tool.name)`, emit `[tool available via __pi_agy_call_tool — invoke __pi_agy_call_tool with {"name":"<name>","arguments":{...}}]: {"name":...,"description":...,"parameters":...}`; else emit `[tool schema updated — direct <name> is stale; invoke via __pi_agy_call_tool with {"name":"<name>","arguments":{...}}]: {"name":...,"description":...,"parameters":...}`.
    2. For each `name` in `nextKnown` (with value `!== 'disabled'`) or in `session.advertisedToolDigests` (when `!nextKnown.has(name)`) that is absent from `tools`:
       - Set `nextKnown.set(name, 'disabled')`, `nextRouted.delete(name)`, and emit `[tool disabled: <name>]`.
  - **Step 1 Delivery**: Never rejects on tool changes. Embeds any `<system_update>\n...\n</system_update>` and `<harness_tool_update>\n...\n</harness_tool_update>` blocks into the last non-error, non-image parked `McpToolResult`'s final text item (or appends a text item to the last parked `McpToolResult` when all results are `isError: true` or image-only), committing `session.knownTools = nextKnown` and `session.routedViaCallTool = nextRouted` once `resumeWithToolResults` dispatches.
  - **Steps 3–6 Delivery**: Prepends `<harness_tool_update>\n...\n</harness_tool_update>\n\n` ahead of the outgoing prompt text when non-empty, committing `knownTools` and `routedViaCallTool` once `SendUserCascadeMessage` succeeds.
- **L3 Cascade `McpToolCallHandler` Validation, Short-Circuiting & `tool_use` Unwrapping**:
  - When `rawName === '__pi_agy_call_tool'`: validates `isPlainRecord(rawArgs)`, `typeof rawArgs.name === 'string' && rawArgs.name.length > 0`, `rawArgs.name !== '__pi_agy_call_tool'`, `rawArgs.arguments === undefined || isPlainRecord(rawArgs.arguments)`, and `session.allowedTools.has(rawArgs.name)`.
  - Otherwise: validates `session.allowedTools.has(rawName)`.
  - If validation fails: calls `activeTurn.noteShortCircuitedToolCall(rawName, rawArgs)` and immediately resolves `{ content: [{ type: 'text', text: '...' }], isError: true }` over SSE without parking or yielding to Pi.
  - If valid: forwards `(rawName, rawArgs, signal)` unchanged to `activeTurn.handleToolCall(rawName, rawArgs, signal)`. When `activeTurn` yields `{ type: 'tool_use', toolCalls }`, L3 unwraps every `tc.name === '__pi_agy_call_tool'` into `{ id: tc.id, name: tc.arguments.name as string, arguments: (tc.arguments.arguments as Record<string, unknown> | undefined) ?? {} }` before yielding `TurnEvent` to L4.
- **Exclusive L3 Cascade XML Framing & Boundary-Tag Escaping**:
  - L3 `src/runtime.ts` is the **sole** layer emitting `<system_instructions>`, `<conversation_history>`, `<system_update>`, and `<harness_tool_update>`.
  - `escapeHarnessBoundaryTags(text)` case-insensitively replaces `</?(?:conversation_history|system_instructions|system_update|harness_tool_update)\b` (`<` -> `&lt;`), and is applied to every `user`, `assistant`, and `toolResult` message inside `renderConversationHistory`, every `systemUpdate: true` message wrapped in `<system_update>\n...\n</system_update>`, and untrusted trailing `user` message text.

#### C. Durable Session Index (`sessions.json`), Non-Destructive In-Memory Eviction & Pure-RPC Lazy Recovery

- **Storage Scope & Windows Atomic Rename Retry**:
  - `LgsvrRuntime` reads/writes `<homeDir>/sessions.json` when backed by `serverHandle.persistentHomeDir` in production, or when `config.isolatedHome` / `PI_AGY_LGSVR_HOME` is explicitly configured under `testHost`. Pure `testHost` unit tests with neither `config.isolatedHome` nor `PI_AGY_LGSVR_HOME` perform zero `sessions.json` disk I/O.
  - Verifies ancestor and leaf `lstatSync` non-symlink integrity on `<homeDir>` and `<homeDir>/sessions.json`.
  - Serializes `{ version: 1, sessions: PersistedCascadeSession[] }` (LRU-bounded to `maxPersistedSessions = 256` by `lastUsedAt`) to `<homeDir>/sessions.json.<pid>.<seq>.tmp` (`0o600`), then atomically replaces `<homeDir>/sessions.json` via `renameSync` with up to **3 bounded retries** on Windows `EPERM` / `EACCES` lock contention.
  - Persists per `sessionId`: `{ sessionId, cascadeId, modelId, modelEnum, dirty, lastStepCount, lastMetaCount, turnAnchors, advertisedToolDigests, advertisedToolSchemaDigests, knownTools, routedViaCallTool, lastUsedAt }`.
- **Non-Destructive In-Memory Eviction vs. Explicit Trajectory Destruction**:
  - `sweepIdleSessions()` (`idleSessionTtlMs = 1_800_000 ms`) and `#ensureSessionCapacity()` (`maxLiveSessions = 16`):
    - Consider only resident sessions where `session.activeTurn === null`, `!#parkedSessions.has(session.sessionId)`, and no per-`sessionId` lock is held or queued (re-checking eligibility after any `await`).
    - If `#ensureSessionCapacity()` finds all `16` resident slots occupied by active/parked/locked sessions, throws retryable `LgsvrError('resource_exhausted', 'Maximum concurrent active sessions (16) reached', { retryable: true })` rather than aborting an in-flight turn.
    - Evict the victim **only from the in-memory `#sessions` map** — preserving both its `<homeDir>/sessions.json` record and its server `.db` trajectory so later turns reload and resume it lazily.
  - `teardownSessionTurn(sessionId)` acquires the per-`sessionId` lock (unabortable) and tears down any parked `activeTurn` (canceling `activeTurn`, unregistering `McpBridge`, removing `sessionId` from `#parkedSessions`, marking `dirty = true`, and saving `sessions.json` while retaining `cascadeId` and `turnAnchors`).
  - `resetSession(sessionId)` pre-cancels any active turn on `sessionId`, acquires `#acquireSessionLock(sessionId)`, and removes `sessionId` from `#sessions`, `sessions.json`, and server trajectories; global `resetSession()` increments `#resetEpoch += 1` so any concurrently unwinding turn from an earlier epoch skips `#sessions` / `sessions.json` write-back and deletes any newly allocated `cascadeId`.
  - `DeleteCascadeTrajectory` + `sessions.json` entry removal runs **only** on:
    1. Explicit `resetSession(sessionId?)`
    2. `ephemeral: true` turn completion/teardown (or post-`#resetEpoch` orphan cleanup)
    3. Superseded `cascadeId` replacement on the same `sessionId` in Step 5 or Step 6 (or unrecoverable stale trajectory in `#verifySessionTrajectory`)
    4. `256`-entry durable `sessions.json` LRU overflow.
- **Unexpected `language_server.exe` Exit (`onExit`) & Lazy Pure-RPC Verification**:
  - On unexpected `serverHandle.onExit`, `LgsvrRuntime` increments `#hostGeneration += 1`, resets `#activeCascadeTurns = 0`, clears `#parkedSessions`, `#serverHandle`, `#client`, `#serverSyncedOnce = false`, and `#serverTools.clear()`, invalidates `#catalogCache`, clears `McpBridge` handlers, cancels active/parked `TurnCoordinator`s with `cancel({ skipRpc: true })`, and marks resident persistent sessions `verified = false` (setting `dirty = true` on any session that had an active/parked turn and persisting `sessions.json` when backed by `persistentHomeDir`) without wiping `cascadeId` or `turnAnchors`.
  - Before reusing any session with `verified === false` (loaded from `sessions.json` on startup/eviction reload or after `onExit`, including Step 5 fork sources), `#verifySessionTrajectory` fetches `serverSteps = await fetchAllTrajectorySteps(client, session.cascadeId)` and `allMeta = await getCascadeTrajectoryGeneratorMetadata({ cascadeId: session.cascadeId })`:
    - Prunes any trailing `TurnAnchor` where `anchor.stepCount < 1`, `anchor.stepCount > serverSteps.length`, or `serverSteps[anchor.stepCount - 1]` is missing, has `type === 'CORTEX_STEP_TYPE_USER_INPUT'`, or has `status !== 'CORTEX_STEP_STATUS_DONE' && status !== 'CORTEX_STEP_STATUS_CANCELED'`.
    - If `>= 1` valid `TurnAnchor` survives: sets `session.verified = true`, `session.lastStepCount = serverSteps.length`, `session.lastMetaCount = allMeta.length`, `session.dirty = session.dirty || serverSteps.length > latestValidAnchor.stepCount`, updates `advertisedToolDigests` / `advertisedToolSchemaDigests` to `#serverTools` (preserving `knownTools` and `routedViaCallTool`), and persists `sessions.json`.
    - If the RPC fails or zero valid anchors survive: clears `cascadeId = ''` and `turnAnchors = []`, removes the stale `sessions.json` entry, marks `verified = true`, and falls through to Step 5 or Step 6.

#### D. Canonical `prefixKeys`, Settled `TurnAnchor`s, 6-Step Dispatch & Multimodal Replay

- **Canonical `prefixKeys`**:
  - Entry `0`: SHA-256 of canonical `{ systemPrompt, model: modelId }` (`reasoningEffort` is omitted because `LanguageServerService` pins thinking tier per `modelEnum` and `SendUserCascadeMessage` carries no wire `reasoningEffort` field).
  - Entries `1..N`: SHA-256 per `NormalizedMessage`:
    - `user`: `{ role: 'user', systemUpdate: Boolean(msg.systemUpdate), text: msg.text, images: msg.images.map(i => ({ mimeType, sha256 })) }`
    - `assistant`: `{ role: 'assistant', text: msg.text, toolCalls }` (**omitting `thinking`** so thinking stripping/compaction never invalidates prefix anchors)
    - `toolResult`: `{ role: 'toolResult', toolCallId, toolName, content, isError }`.
- **Settled & Post-Cancel `TurnAnchor`s + Multi-Round `expectedPreToolPrefixKeys`**:
  - `TurnAnchor` is `{ prefixKeys: string[]; stepCount: number; metaCount: number; knownTools?: Record<string, string>; routedViaCallTool?: string[] }`, snapshotting the session's `(knownTools, routedViaCallTool)` state upon clean `CASCADE_RUN_STATUS_IDLE` turn settlement or verified post-interrupt `cancelAndSettle()` `IDLE` capture (replacing the trailing anchor if `prefixKeys` matches), guaranteeing every `TurnAnchor` is a valid turn boundary with exact tool-declaration history for Step 3 live continuation, `RevertToCascadeStep` (Step 4), and `ForkConversation` (Step 5).
  - Across multi-round Step 1 parked tool batches within an active turn, `CascadeSession` advances `expectedPreToolPrefixKeys` in memory after each resumed round to cover all completed `assistant(toolCalls)` and `toolResult` messages so far.
- **6-Step Dispatch & Recovery Order**:
  - **Step 0 (Pre-Aborted Signal Cleanup)**: If `request.signal?.aborted` on entry and `existingSession?.activeTurn !== null`, checks whether `request.messages` matches the parked batch with all `toolResult`s marked `isError: true` (catching any validation errors and falling back conservatively); when matched, settles via `cancelAndSettle()` (keeping `activeTurn` and `#parkedSessions` registered while awaiting `IDLE` and pre-persisting `dirty = true`) and commits a post-cancel `CORTEX_STEP_STATUS_CANCELED` `TurnAnchor` with `dirty = false` if every tool step after the last `PLANNER_RESPONSE(DONE)` settled `CANCELED`, otherwise tears down via `cancel()` with `dirty = true`, and throws `LgsvrError('canceled', ...)`.
  1. **Step 1 — Parked tool continuation**: Matches when `session.activeTurn` has parked calls and `incomingPrefixKeys` strictly extends `expectedPreToolPrefixKeys` with no human `user` messages (`systemUpdate !== true`), containing only the yielded `assistant(toolCalls)`, exact `toolResult`s for all `parkedCallIds`, and optional trailing `systemUpdate: true` notices. Acquires turn lease (`#activeCascadeTurns += 1`, `#parkedSessions.delete`), embeds any `<system_update>` / `<harness_tool_update>` blocks into the parked `McpToolResult`s, advances `expectedPreToolPrefixKeys`, and resumes `session.activeTurn`. If interrupted by user abort after parked tools have been delivered (with no mid-turn steer messages, no `max_tokens` continuation, and no non-cancel error), `cancelAndSettle()` captures a post-cancel `TurnAnchor` when every tool step after `resumePlannerStepIndex` is `DONE` and the tail is `PLANNER_RESPONSE(CANCELED)` or a `DONE` tool step.
  2. **Step 2 — Divergence teardown**: If `session.activeTurn !== null` on any non-Step-1 path, awaits `session.activeTurn.cancel()`, unregisters its `McpBridge` handler, clears `activeTurn = null`, unmarks `#parkedSessions`, sets `session.dirty = true`, and persists `sessions.json`.
  3. **Step 3 — Live prefix continuation**: After lazy verification (if `!session.verified`), requires `!session.dirty`, `session.cascadeId.length > 0`, and `incomingPrefixKeys` strictly extending the latest `TurnAnchor` with a pure `user` / `systemUpdate` tail -> formats user/`<system_update>` payload (prepending `<harness_tool_update>` if non-empty) and sends via `SendUserCascadeMessage`.
  4. **Step 4 — In-place rollback / delta continuation (`RevertToCascadeStep`)**: Matches the **longest** `TurnAnchor` (`anchor.stepCount >= 1`) on `currentSession` that is a strict prefix of `incomingPrefixKeys` for **any non-empty remaining tail**.
     - Whenever `currentSession.dirty || currentSession.lastStepCount > anchor.stepCount`, queries `trailingSteps = await fetchTrajectoryStepsFrom(client, currentSession.cascadeId, anchor.stepCount, { signal })`:
       - If `trailingSteps.length === 0` (`serverSteps.length === anchor.stepCount`): **skips `RevertToCascadeStep`** (avoiding real `language_server.exe`'s `"step_index out of bounds"` error when `stepIndex === serverSteps.length - 1`).
       - If `trailingSteps.length > 0`: calls `RevertToCascadeStep({ cascadeId: currentSession.cascadeId, stepIndex: anchor.stepCount - 1, conversationOnly: true }, { signal })`.
     - Sets `currentSession.dirty = false`, `currentSession.lastStepCount = anchor.stepCount`, `currentSession.lastMetaCount = anchor.metaCount`, restores `(knownTools, routedViaCallTool)` from `anchor` (`anchor.knownTools` / `anchor.routedViaCallTool`, falling back to `advertisedToolDigests` / empty set) as the baseline for `consumeToolDelta`, truncates `turnAnchors` to `match.index + 1`, persists `sessions.json`, and sends the formatted delta tail (`extractUserPayload` if `user`/`systemUpdate`-only, else `<conversation_history>` + trailing prompt + bounded historical images). On `RevertToCascadeStep` RPC failure, falls through to Step 6.
  5. **Step 5 — Branch fork (`ForkConversation`)**: Searches resident and persisted peer sessions (`other.sessionId !== sessionKey && other.cascadeId.length > 0`, lazily verifying unverified peers on cloned snapshots without mutating locked/active peers) for the **longest** matching `TurnAnchor` (`anchor.stepCount >= 1`) across **any non-empty remaining tail**. Calls `ForkConversation({ sourceCascadeId, forkAtStepIndex: anchor.stepCount - 1 }, { signal })`, validates non-empty `forkRes.newCascadeId`, queries any trailing steps beyond `anchor.stepCount` (aligning `lastStepCount` and the final copied anchor when forking at a `CANCELED` step appends a trailing `CORTEX_STEP_TYPE_SYSTEM_MESSAGE (DONE)`, and scheduling `DeleteCascadeTrajectory` on `forkRes.newCascadeId` if aborted during alignment), initializes the forked `CascadeSession` (`cascadeId: forkRes.newCascadeId`, `lastStepCount: forkedStepCount`, `lastMetaCount: anchor.metaCount`, `dirty: false`, cloned `turnAnchors` up to `match.index + 1`, cloned `advertisedToolDigests` / `advertisedToolSchemaDigests` from the source session, and baseline `knownTools` / `routedViaCallTool` from the matched `anchor`), deletes any superseded trajectory on `sessionKey`, and sends the formatted delta tail. On RPC error or missing `newCascadeId`, falls through to Step 6.
  6. **Step 6 — Fresh cascade (`StartCascade`)**: Calls `StartCascade({ source: 1, requestedModel: resolvedModel.modelEnum }, { signal })`, formats `<system_instructions>` + `<harness_tool_update>` (if non-empty) + `<conversation_history>` (if prior messages exist) + trailing prompt, and runs.
- **Image-Only Prompts & Multimodal Historical Image Replay (`MAX_REPLAY_IMAGES = 32`, `MAX_REPLAY_IMAGE_BYTES = 20 MiB`)**:
  - New trailing `user` images (`U = trailingUserMedia.length`) require `resolvedModel.supportsImages === true`; otherwise throws non-retryable `LgsvrError('invalid_argument', ...)`.
  - For image-only user turns (`text === '' && media.length > 0`), sends `items: [{ text: '[Attached image(s)]' }]` alongside `media`.
  - Historical images in `priorMessages` (`user.images` and `toolResult` image items) rendered inside `<conversation_history>`:
    - When `!resolvedModel.supportsImages`: omits historical image binaries and renders `[image omitted: model does not support images]` inline so switching an existing session to a text-only model continues working.
    - When `resolvedModel.supportsImages === true`: selects up to the most recent `32` historical images within a `20 MiB` decoded-byte budget (`Math.floor(base64.length * 3 / 4)`), places those `H` images in `SendUserCascadeMessage.media[0 .. H-1]` ahead of the `U` trailing current-turn user images (`media[H .. H+U-1]`), tags each historical image inline in `<conversation_history>` as `[attached image #k: <mimeType>]` (`1 <= k <= H`), degrades any older overflow images to `[historical image omitted (budget cap): <mimeType>]`, and when `H > 0 && U > 0`, labels current-turn attachments `[current turn attached image #${H + 1}..#${H + U}]` in the trailing prompt text so attachment indices remain unambiguous.

### 3.7 Live Model Catalog & Quota Cache (`src/catalog.ts`)

Strictly L2: depends **only** on L0 `src/types.ts` and L1 `src/connect-client.ts` (zero `@earendil-works/*` imports, zero static placeholder models).

- `fetchModelCatalog(client, signal?)`: calls `GetAvailableModels({})` and maps live supported entries (`id`, `modelEnum`, `name`, `contextWindow` defaulting to `1_000_000` when `>= 1024` is absent, `maxOutputTokens` defaulting to `65_536` clamped to `contextWindow`, `supportsImages`, `supportsThinking`, `thinkingLevel`, and clamped `[0, 1]` `quota: { remainingFraction, resetTime? }`).
- `ModelCatalogCache`: starts empty (`#models: CatalogModel[] | null = null`), caches live `GetAvailableModels` snapshots for `quotaTtlMs` (`120_000 ms`), and `findModel(idOrEnum)` searches `#models` only (`undefined` when unpopulated or unmatched).
- `LgsvrRuntime.peekCachedModels()` returns `this.#catalogCache.peek() ?? []` with zero I/O.
- `LgsvrRuntime.#resolveModel(client, modelId, signal?)`:
  - If `#catalogCache.peek() === null`, fetches live models via `#catalogCache.get(client, { signal })` — **propagating** all `LgsvrError`s (`canceled`, `unauthenticated`, `doorstop_misconfigured`, `protocol_error`, `unavailable`, etc.) directly.
  - Checks `#catalogCache.findModel(modelId)`; on miss when `!#catalogCache.isFresh()`, refreshes once with `{ force: true, signal }`. If still absent from the live catalog, throws non-retryable `LgsvrError('invalid_argument', \`Unknown or unavailable model "\${modelId}"\`, { retryable: false })`.

### 3.8 Pi 1.9.1 Adapter, Global Singleton Lifecycle & `/agy-lgsvr` UX (`src/pi-adapter.ts`, `index.ts`)

#### A. Pure L4 Pi 1.9.1 Adapter (`src/pi-adapter.ts`)

Imports **only** from L0 `src/types.ts`, L3 `src/runtime.ts`, `@earendil-works/pi-ai`, and Node built-ins (zero `@earendil-works/pi-coding-agent` and zero `./catalog.ts` imports).

- **`LgsvrProviderModelConfig` & Wire-Honest `thinkingLevelMap`**:
  - Defines `LgsvrProviderModelConfig` in `src/pi-adapter.ts` reusing `ThinkingLevelMap` from `@earendil-works/pi-ai`:
    ```ts
    export interface LgsvrProviderModelConfig {
      id: string;
      name: string;
      input: ('text' | 'image')[];
      reasoning: boolean;
      thinkingLevelMap?: ThinkingLevelMap;
      cost: { input: number; output: number; cacheRead: number; cacheWrite: number };
      contextWindow: number;
      maxTokens: number;
    }
    ```
  - `toProviderModelConfigs(models)`: maps `maxTokens` to `Math.min(model.maxOutputTokens, contextWindow)` and `reasoning` to `model.supportsThinking`. Because `LanguageServerService` binds thinking effort per `modelEnum`, if `model.supportsThinking` is `true` and `model.thinkingLevel` (after stripping optional `THINKING_LEVEL_` prefix and lowercasing) matches a valid Pi 1.9.1 tier `T` in `['minimal', 'low', 'medium', 'high', 'xhigh', 'max']`, sets `thinkingLevelMap` with `off: null`, `T: T`, and `null` for the remaining 5 tiers; otherwise omits `thinkingLevelMap`.
- **`createRefreshModels(runtime)`**:
  - When `context?.allowNetwork === false`: returns `toProviderModelConfigs(runtime.peekCachedModels())` with **zero I/O** (never spawning `language_server.exe` and never clobbering Pi's cached live models).
  - When `context?.allowNetwork !== false`: calls `await runtime.listModels({ force: context?.force, signal: context?.signal })` and returns `toProviderModelConfigs(liveModels)` directly (`[]` when 0 models exist).
- **Transcript Normalization (`normalizePiMessages` & `buildRuntimeTurnRequest`)**:
  - Slices contiguous leading `role === 'system'` messages (before the first non-system message) to compute `systemPrompt = getCurrentSystemPrompt(leadingSystemMessages)` (`prefixKeys[0]`), and resolves active tools across the full transcript via `getCurrentTools(context.messages)`.
  - In `normalizePiMessages`:
    1. Drops any `AssistantMessage` with `stopReason === 'error' || stopReason === 'aborted'`.
    2. Tracks unmatched `toolCalls` from the preceding `assistant` message; if a subsequent `user`, `system`, or `assistant` message appears before matching `toolResult` entries arrive for all of those `toolCalls`, synthesizes `{ role: 'toolResult', toolCallId: tc.id, toolName: tc.name, content: [{ type: 'text', text: 'Tool execution was interrupted before a result was recorded.' }], isError: true }` for each orphaned `toolCall` in order.
    3. Renders mid-conversation `role === 'system'` messages via `@earendil-works/pi-ai`'s `renderSystemMessageUpdate(message)` into `{ role: 'user', text: updateText, images: [], systemUpdate: true }` when `updateText.trim().length > 0` (emitting zero XML tags in L4 and omitting empty tool-only system deltas).
- **`streamSimple` Callbacks (`onPayload`, `onResponse`, `onProviderStreamEvent`), Explicit Iterator Drain & Step 0 / Pre-`toolUse` Cleanup**:
  - Clones serializable `turnRequest` fields via `JSON.parse(JSON.stringify(...))`, brands `clonedPayload` with non-enumerable `LGSVR_TURN_PAYLOAD_BRAND = Symbol.for('pi-agy-lgsvr.turn-payload')`, and attaches `signal: options?.signal` onto `clonedPayload` before calling `replacement = await options.onPayload(clonedPayload, model)` (including on pre-aborted persistent turns so `before_provider_request` resolves per-runner `sessionId` scoping ahead of Step 0). Structurally validates `candidate = replacement !== undefined ? replacement : clonedPayload` (supporting both returned replacements and in-place mutations), re-binds harness-owned `signal: options?.signal` and omitted `sessionId`/`ephemeral` defaults, and throws `LgsvrError('invalid_argument', ...)` on invalid structure.
  - Does not short-circuit `options?.signal?.aborted` ahead of `options?.onPayload` and `runtime.runTurn(turnRequest)` when `turnRequest.sessionId !== undefined && !turnRequest.ephemeral` so Step 0 in `LgsvrRuntime` cleans up any parked turn on that resolved session.
  - Drives `runtime.runTurn(turnRequest)[Symbol.asyncIterator]()` explicitly and awaits `iterator.return?.()` **before** pushing terminal `{ type: 'done' }` / `{ type: 'error' }` and calling `stream.end()`, guaranteeing `runTurn`'s `finally` (`lease.releaseActive()`, `unregisterCascadeHandler`, ephemeral `deleteCascadeTrajectory`, `releaseSessionLock`) completes before `await stream.result()` resolves. If `runTurn` yielded `tool_use` on a persistent session and an exception or abort prevents pushing `{ type: 'done', reason: 'toolUse' }`, invokes `await runtime.teardownSessionTurn(turnRequest.sessionId)` before pushing `{ type: 'error' }`.
  - Invokes `await options?.onResponse?.({ status: 200, headers: {} }, model)` when turn streaming starts, and forwards each `TurnEvent` to `await options?.onProviderStreamEvent?.(event, model)`.
- **Pi 1.9.1 Regex-Exact Error Formatting (`formatPiErrorMessage`)**:
  Formats `partial.errorMessage` (after canonical L0 `redactSecrets`) to guarantee exact classification by `@earendil-works/pi-ai`'s `isContextOverflow` (`overflow.js`) and `isRetryableAssistantError` (`retry.js`):
  1. **Context overflow** (`error.code === 'invalid_argument'` with `'context window exceeded:'` prefix): outputs `'context window exceeded: <detail>'` with `NON_OVERFLOW_PATTERNS` phrases (`rate limit`, `too many requests`, leading `Throttling error:` / `Service unavailable:`) scrubbed from `<detail>`.
  2. **Retryable transient failure** (`error.retryable === true`): outputs `'429 rate limit exceeded: <detail>'`, `'503 service unavailable: <detail>'`, `'provider stopped with: malformed_response'`, or `'provider stopped with: malformed_response (<detail>)'`, scrubbing `NON_RETRYABLE_PROVIDER_LIMIT_ERROR_PATTERN` triggers (`quota exceeded`, `insufficient_quota`, `out of budget`, `billing`, `available balance`, `payment required`, `GoUsageLimitError`, `FreeUsageLimitError`, `Monthly usage limit reached`, `Monthly Google AI Ultra allowance reached`, `is not available on the Google AI Ultra plan`, `subscription_sharing_`, `"code":1308`) from `<detail>`.
  3. **Non-retryable permanent failure** (`error.retryable === false`, non-overflow): scrubs/neutralizes standalone retryable HTTP codes (`429`, `500`, `502`, `503`, `504`, `520`, `524`, `525` -> alphanumeric-adjacent `code429x`..`code525x`), retryable keywords (`rate limit`, `too many requests`, `overloaded`, `server_busy`, `servers are currently busy`, `currently experiencing high demand`, `model is at capacity`, `admission ceiling`, `throttling error`, `rate increased too quickly`, `service unavailable` / `temporarily unavailable`, `server error`, `internal error`, `provider returned`, `"type":"api_error"`, `upstream`, `stream`, `network error`, `connection`, `other side closed`, `fetch failed`, `failed, reason:`, `getaddrinfo`, `ECONNRESET`, `ECONNABORTED`, `ECONNREFUSED`, `ETIMEDOUT`, `EPIPE`, `ENOTFOUND`, `EAI_AGAIN`, `reset before headers`, `socket`, `timed out`, `timeout`, `terminated`, `websocket`, `ended without`, `http2`, `provider finish_reason: error`, `provider stopped with:`, `returned an empty response`, `stopped before completing`, `cut short`, `ended the response`, `reported a failure`, `retry delay`, `retry your request`, `try your request again`, `repeat the request later`), and `OVERFLOW_PATTERNS` phrases so Pi never auto-retries or auto-compacts a permanent error.

#### B. L5 `globalThis` Singleton Lifecycle, Cache Warmer Stop & `/agy-lgsvr` (`index.ts`)

- **Global Shared Singleton Across `/reload` & Subagents**:
  - When `testHost === undefined` (production): stores and reuses `{ runtime, activeSessions, uiSessions }` on `globalThis[Symbol.for('pi-agy-lgsvr.singleton')]` (re-allocating `runtime` only when `runtime.getStatus().disposed === true`), so `/reload` (cache-busted module reloads) and in-process subagents share one `LgsvrRuntime` and one `language_server.exe`.
  - When `testHost !== undefined` (offline tests): allocates an isolated per-call `{ runtime, activeSessions, uiSessions }` state without touching `globalThis`.
  - Registers `antigravity-lgsvr` with `models: toProviderModelConfigs(runtime.peekCachedModels())` (`[]` and zero-I/O on cold start; warm across `/reload` and subagents), `streamSimple`, and `refreshModels`.
  - Resolves singleton state dynamically on access (`getState()`) and activates mounts lazily (recording `mountId` in `mountedInstances` only when `session_start`, `before_provider_request`, or raw `streamSimple` runs, so unused `createAgentSession()` mounts leave zero footprint and cold mounts bind cleanly across `runtime.dispose()` recreations).
  - Tracks per-`AgentSession` runner state (`RunnerState` keyed by `runnerId` with `ctxProbe`, resolved via `ctx.modelRegistry`, `(ctx.sessionManager, mountId, Boolean(ctx.hasUI))`, or `(mountId, Boolean(ctx.hasUI))`), active sessions (`activeSessions`), UI sessions (`uiSessions`), and live UI raw-session ownership (`uiOwnerByRawSessionId`) across shared `ModelRuntime`, shared `ResourceLoader`, and programmatic `createAgentSession()` + `session.dispose()` SDK modes:
    - **Invalidated SDK Runner Pruning (`pruneStaleRunners`)**: probes `runner.ctxProbe.hasUI` (`ExtensionRunner.invalidate()` throws synchronously once `AgentSession.dispose()` or `reload()` tears down a runner without `session_shutdown`) to detach invalidated `RunnerState`s, release their `mountedInstances` entries when empty, reset `subagentNamespacedSessionIds`, and tear down released `ownedRawSessionIds`.
    - **Payload-Branded `before_provider_request` Caller Resolution & Ephemeral Skip**: gates `pi.on('before_provider_request', ...)` on `LGSVR_TURN_PAYLOAD_BRAND` / `state.lgsvrPayloads` (rather than `ctx.model.provider`), so virtual models (`pi.registerVirtualModel` routing to `antigravity-lgsvr`) resolve per-runner `sessionId` isolation while cross-provider requests during an `antigravity-lgsvr` session are ignored. When `payload.sessionId` references a `rawSid` owned by a live UI runner (`uiOwnerByRawSessionId`), the owning UI runner keeps `rawSid` while any borrowing subagent or non-owner runner rewrites `payload.sessionId` to `${runner.prefix}:${rawSid}` (leaving `options.sessionId` untouched in the mount's `streamSimple` closure whenever `options.onPayload` is provided, with a live-mount non-UI fallback only for direct `streamSimple` callers without `onPayload`). Ephemeral requests (`payload.ephemeral === true` / `cacheRetention: 'none'`, such as compaction turns) skip `uiOwnerByRawSessionId`, `ownedRawSessionIds`, and `subagentNamespacedSessionIds` tracking.
    - **Abandoned Parked-Turn Teardown on Switch / Subagent Quit**: on any `session_shutdown` with `event.reason !== 'reload'` where `runtime.dispose()` does not run (`'new' | 'resume' | 'fork'`, or non-UI `quit` while sibling runners remain), cleans up only the shutting-down `RunnerState` and calls `runtime.teardownSessionTurn(rawSid)` for every raw `sessionId` exclusively released by that runner so abandoned parked tool turns never linger in `#parkedSessions`.
    - **Non-UI subagent shutdown (`ctx?.hasUI === false`)**: after pruning invalidated runners, removes only that subagent `RunnerState`; **never** disposes `runtime` while any UI session, active session, live sibling runner, live mount, active turn, or parked session remains (and disposes `runtime` on headless top-level `quit` when zero live siblings remain).
    - **Session replacement / reload (`event.reason` in `'new' | 'resume' | 'fork' | 'reload'`)**: keeps `runtime` alive and preserves durable `<isolatedHome>` artifacts.
    - **Top-level UI final quit (`ctx?.hasUI !== false` with `event.reason === 'quit'` or `undefined` when `uiSessions.size === 0 && activeSessions.size === 0`)**: clears singleton tracking state and calls `await runtime.dispose()`.
- **Cache Warming Suppression**:
  - Hooks `pi.on('cache_warming_decision', (_event, ctx) => ctx.model?.provider === PROVIDER_ID ? { action: 'stop' } : undefined)`.
- **`/agy-lgsvr` Slash Command**:
  - Subcommands: `status`, `quota [remaining|used]`, `refresh`, `models`, `reset [sessionId]`, `help`.
  - `/agy-lgsvr quota [remaining|used]` uses `ModelCatalogCache` (`runtime.getQuota({ force: false, mode })`, respecting `quotaTtlMs = 120_000 ms`); `/agy-lgsvr refresh` forces `runtime.listModels({ force: true })` and updates `pi.registerProvider`.

---

## 4. Known Shortcuts & Trade-Offs

- `shortcut: Cascade server-side config overrides (enableLazyLoad/noToolSummary/CanRunConcurrently on MCP tools/256K checkpoint cap) are ignored or hardcoded in language_server.exe hub mode; we apply 22 verified doorstop lgsvr-mods/*.json until Antigravity exposes an official unthrottled local SDK mode.`
- `shortcut: Dynamic tool additions or inputSchema mutations that arrive while another session has an active turn or parked tool execute through <harness_tool_update> prompt deltas + the reserved __pi_agy_call_tool MCP router until the next idle window allows RefreshMcpServers({ shallow: true, serverName: 'host' }); upgrade only if Antigravity adds per-conversation MCP server scoping.`
- `shortcut: Secondary concurrent pi processes contending on the same default <isolatedHome>/owner.lock fall back to an ephemeral --gemini_dir for that process lifetime rather than multiplexing over an inter-process RPC daemon; upgrade to a local shared daemon socket only if cross-process durable trajectory sharing becomes necessary.`
- `shortcut: Historical multimodal replay in <conversation_history> caps re-attached prior images to the latest 32 images / 20 MiB per turn (degrading older overflow images to text placeholders); raise or externalize only if real multimodal workflows exceed 32 prior images after fallback/fork.`

---

## 5. Verification, Packaging & CI Plan (100% Offline)

All checks and tests execute 100% offline against local fakes and `127.0.0.1` ephemeral sockets without real credentials, live network calls, or touching `~/.pi/agent/antigravity-lgsvr`:

1. **TypeScript 7 Type Check & DAG Boundary Audit**: `npm run check` (`tsc --noEmit` with `strict`, `noUncheckedIndexedAccess`, `erasableSyntaxOnly`, `verbatimModuleSyntax`), verifying zero `@earendil-works/*` imports in L0–L3, zero `@earendil-works/pi-coding-agent` or `./catalog.ts` imports in L4, and zero deleted legacy exports.
2. **Doorstop Build & C11 Native Unit Tests (Windows MinGW-w64)**: `npm run build:doorstop` and `npm run test:doorstop` (`doorstop/scripts/test.mjs` compiling `test_doorstop.c` + calling `assertDoorstopModsDir(modsDir, { exactSet: true })` across all **22** `lgsvr-mods/*.json` including 6-patch `context-1m.json`, 5-patch `no-tool-output-truncation.json`, and 2-patch `parallel-mcp-tools.json`).
3. **Offline Connect-RPC + MCP Unit & Integration Suite** (`npm test` -> `node --test tests/*.test.mjs`):
   - `tests/fake-lgsvr.mjs`: Ephemeral HTTP Connect-RPC fake implementing all 12 RPCs with real `language_server.exe` wire semantics: `GetCascadeTrajectorySteps` 256-step page clamping + `stepOffset`, strict `0 <= stepIndex < steps.length - 1` `RevertToCascadeStep` bounds (`"step_index out of bounds"` when `stepIndex === steps.length - 1` or on non-terminal removed steps), 0-based inclusive `ForkConversation` (`{ newCascadeId, forkedAtStepIndex }`), `RefreshMcpServers({ shallow: true, serverName: 'host' })` in-place refresh vs non-shallow skip simulation, per-step `GetCascadeTrajectoryGeneratorMetadata`, `_meta["antigravity.google/conversation_id"]` injection on every MCP `tools/call`, and durable trajectory export/import across simulated restarts.
   - `tests/connect-client.test.mjs`: Unary JSON (`new ConnectClient`), 5-byte framed streaming across split TCP chunks, `onOpen` callback before first frame, 256-step multi-page `fetchAllTrajectorySteps` / `fetchTrajectoryStepsFrom` (`>=` loop + max-steps guard), 16 MiB frame cap, EndStream errors, abort, and canonical L0 `redactSecrets` (`ya29.*=`, `--csrf_token`, headers, Bearer, query params).
   - `tests/doorstop.test.mjs`: `assertDoorstopModsDir` full C11 `mod_loader.c` schema/hex/mode/bounds enforcement across 22 mods (`allow-midturn-fork`, `context-1m`, `no-fork-notice`, and `parallel-mcp-tools` included), `AGY_DOORSTOP_DISABLE=1` rejection, ancestor directory + leaf symlink rejection, and incremental per-PID `doorstop.log` verification.
   - `tests/mcp-bridge.test.mjs`: Pure L1 `setTools` (`tools/list` serves exact passed array with zero synthetic injection), loopback bind, constant-time Bearer auth, `8 MiB` overflow `413` + `Connection: close` + socket destroy, per-cascade `registerCascadeHandler` / non-aborting `unregisterCascadeHandler` concurrent dispatch, rejection of missing/`null`/non-string/unregistered `_meta["antigravity.google/conversation_id"]` with `-32000`, `.unref()` keepalive timers, and `bridge.close()`.
   - `tests/catalog.test.mjs`: Live `GetAvailableModels` parsing, `ModelCatalogCache` empty initial state (zero placeholder models), `120_000 ms` TTL caching, `force: true` invalidation, and `formatQuotaSummary`.
   - `tests/server-process.test.mjs`: Per-spawn `--config_dir` `mcp_config.json` isolation & cleanup, `<isolatedHome>/owner.lock` exclusive acquisition + stale dead-PID `ESRCH` reclamation + live-PID contention fallback to ephemeral `--gemini_dir` (vs `failed_precondition` when `config.isolatedHome` is explicit), ancestor + leaf symlink rejection, 4 launch attempts (`1 + 3` retries), direct `taskkill /T /F` on `win32`, synchronous `process.once('exit')` cleanup registration/detachment, `GetAuthStatus` auth failure, and post-launch 22-mod `doorstop.log` check.
   - `tests/turn-coordinator.test.mjs`: `onOpen` handshake before `SendUserCascadeMessage`, `baselineStepCount` & `baselineMetaCount` watermarks, `#retiredMcpStepIndices` across rounds, `noteShortCircuitedToolCall` (`0 ms` fast-path on mixed `[valid, forbidden]` batches + clean silent `IDLE` settle without false `malformed_response`), prefix-invariant `<SYSTEM_MESSAGE>` regurgitation stripping (preserving preceding `\n` + `8 KiB` holdback cap) + absolute-index `#settleIdle` flush, last-entry prompt occupancy + summed output usage accounting, empty-output retryable `provider stopped with: malformed_response`, rich error classification, and `cancel({ skipRpc: true })`.
   - `tests/runtime.test.mjs`: Parallel multi-session execution (`activeTurnCount`), race-free `#toolRefreshMutex` turn leases & parked `finally` guard, `__pi_agy_call_tool` reserved-name rejection + unwrapping + `noteShortCircuitedToolCall` short-circuiting, exhaustive `consumeToolDelta` (`routedViaCallTool` promotion/demotion across idle server refreshes without clobbering `knownTools`), L3 XML framing & boundary-tag escaping, Step 4 zero-trailing-step `RevertToCascadeStep` skip vs `>0` trailing-step revert, durable `<isolatedHome>/sessions.json` persistence + non-destructive in-memory idle/capacity eviction (`resource_exhausted` when all 16 slots are active) + `onExit` retention + pure-RPC lazy recovery, settled-only `TurnAnchor`s + multi-round `expectedPreToolPrefixKeys`, delta-tail `<conversation_history>` replay on Steps 4 & 5 (`newCascadeId`), image-only turns (`[Attached image(s)]`) + multimodal historical image replay (`32`-image / `20 MiB` cap + `[current turn attached image #H+1..#H+U]` disambiguation), and `#resolveModel` error propagation.
   - `tests/pi-adapter.test.mjs` & `tests/pi-extension.test.mjs`: Wire-honest `thinkingLevelMap` (`off: null` + pinned tier `T` only), zero-I/O `refreshModels({ allowNetwork: false })` via `peekCachedModels()`, `normalizePiMessages` (dropping `error`/`aborted` assistant messages, synthesizing `isError: true` `toolResult`s for orphaned `toolCalls`, L4 XML-free `renderSystemMessageUpdate`), `onPayload` (signal preservation, in-place mutation + return validation), `onResponse` (`{ status: 200, headers: {} }`), direct `isContextOverflow` & `isRetryableAssistantError` verification of `formatPiErrorMessage` across overflow/retryable/permanent errors, `globalThis[Symbol.for('pi-agy-lgsvr.singleton')]` persistence across `/reload` & subagents, subagent `session_shutdown` (`ctx.hasUI === false`) safety, `cache_warming_decision` (`{ action: 'stop' }`), and `/agy-lgsvr` (`quota` TTL cache vs `refresh` forced fetch).
   - `tests/pin-lgsvr.test.mjs`: Offline verification of `scripts/pin-lgsvr.mjs` (`--source`, `--dll`, `--dest`, `--check`, ancestor/leaf symlink rejection, PE32+ validation, atomic staging/rollback, and shared 22-mod `assertDoorstopModsDir` / `assertDoorstopPreflight` validation).
4. **Package Tarball Audit**: `npm pack --dry-run` verifying `LICENSE`, `index.ts`, `src/**`, `doorstop/src/**`, `doorstop/scripts/**`, `lgsvr-mods/*.json` (22 files), `scripts/pin-lgsvr.mjs`, and `README.md` are included and `vendor/`, `tests/`, and `docs/` are excluded.
