# `pi-agy-lgsvr`

Google Antigravity `language_server.exe` Cascade RPC provider extension (`antigravity-lgsvr`) for [Pi Coding Agent](https://github.com/earendil-works/pi).

## Overview & Architecture

`pi-agy-lgsvr` drives Google Antigravity's official `language_server.exe` directly over local Connect-RPC HTTP (`exa.language_server_pb.LanguageServerService`) using the **Cascade RPC** path. Authentication (OS keyring via `--subclient_type hub --app_data_dir antigravity`), token refresh, and upstream model routing run inside the official binary while trajectories persist in an isolated `--gemini_dir` (`~/.cache/antigravity-lgsvr` by default) and `mcp_config.json` runs in a per-spawn temporary `--config_dir`.

```text
Host Harness
  └── index.ts (L5: provider "antigravity-lgsvr", globalThis singleton, quota status pill & alerts, cache_warming_decision, /agy-lgsvr)
        ├── src/pi-adapter.ts (L4: TranscriptContext <-> RuntimeLike, wire-honest thinkingLevelMap, error formatting)
        └── src/daemon.ts (L3.5: per-toolsetHash shared HTTP+NDJSON daemon pool, daemon.lock election, auto-restart, /v1/lease)
              └── src/runtime.ts (L3: 64 concurrent sessions, pure native tools/list, sessions.json, 4-stage fork-only recovery)
                    ├── src/catalog.ts (L2: live GetAvailableModels catalog + 120s TTL quota cache)
                    ├── src/turn-coordinator.ts (L2: StreamAgentStateUpdates + dual watermarks + batch parking)
                    ├── src/mcp-bridge.ts (L1: 127.0.0.1:0 Streamable HTTP/SSE per-cascade MCP bridge, server name "host")
                    ├── src/server-process.ts (L2: owner.lock + per-spawn --config_dir + GetAuthStatus readiness)
                    │     └── src/doorstop.ts (L1: 22-mod C11 parity preflight & per-PID doorstop.log verification)
                    └── src/connect-client.ts (L1: node:http Connect-RPC unary JSON + 5-byte framed streaming)
                          └── src/types.ts (L0: domain types, wire DTOs, LgsvrError, redactSecrets, RuntimeLike contracts)
```

Core capabilities and invariants:
- **Cascade RPC only**: Zero ACP stdio JSON-RPC, zero `agy -p` / `agy usage` CLI shelling, zero SQLite trajectory DB truncation, and zero log scraping.
- **Doorstop-only production runtime**: Production execution requires `dbghelp.dll` and all 22 enabled `lgsvr-mods/*.json` (including `allow-midturn-fork` for mid-turn tool-batch forks, `no-fork-notice` for 1:1 `<fork_notice>`-free forks, and `context-1m` for full 1M context retention alongside `no-builtin-tools`, `no-default-prompt`, `no-sonar-monitoring`, `parallel-mcp-tools`, `no-checkpoint`, and truncation/timeout removal mods) next to `language_server.exe`. Missing/disabled mods, symlinks, or `AGY_DOORSTOP_DISABLE=1` fail closed.
- **Toolset-sharded shared daemon & pure native tools**: Concurrent Pi processes and RPC subagents with identical outbound toolsets share one `language_server.exe` daemon under `<home>/toolsets/<toolsetKey>/` (supporting up to 64 concurrent live sessions per daemon, auto-restarting cleanly on code/binary updates, and auto-exiting after 60s idle). Distinct toolsets shard cleanly onto separate daemons with 100% pure native typed `FunctionDeclaration`s (zero `call_tool` wrapper or `<harness_tool_update>` prompt workarounds).
- **Durable trajectory recovery, native `/tree` & `/fork`, and multimodal replay**: Persists a 512-session LRU index in `<toolsetDir>/sessions.json`, verifies trajectories lazily across restarts via `GetCascadeTrajectorySteps`, records authoritative mid-turn tool-batch `TurnAnchor`s for native `/tree` and `/fork` without `<conversation_history>` replay, resolves every persistent turn through a monotonic 4-stage fork-only pipeline (`Adopt → Continue → Fork → Replay`, zero `RevertToCascadeStep`) that preserves sibling `/tree` branches non-destructively while immediately deleting superseded failed-tail cascades, and replays up to 32 historical images (20 MiB cap) on fallback/delta turns.
- **Loopback & secret hygiene**: Local Connect-RPC, daemon HTTP/NDJSON, and MCP HTTP/SSE servers bind strictly to `127.0.0.1`. `--csrf_token` flags, CSRF headers, bearer tokens, `ya29.*` tokens, OAuth query parameters, and JSON-quoted credential fields are redacted across errors and diagnostics.

Full technical specifications: [`docs/specs/pi-agy-lgsvr-mva.md`](docs/specs/pi-agy-lgsvr-mva.md), [`docs/specs/native-tree-and-midturn-anchors.md`](docs/specs/native-tree-and-midturn-anchors.md), [`docs/specs/shared-runtime-daemon.md`](docs/specs/shared-runtime-daemon.md), [`docs/specs/fork-only-recovery.md`](docs/specs/fork-only-recovery.md), and [`docs/specs/oneharness-context-1m-and-truncation-guard.md`](docs/specs/oneharness-context-1m-and-truncation-guard.md).

## Prerequisites

- **OS**: Windows x86_64 (for `language_server.exe` and the native C11 `dbghelp.dll` doorstop loader)
- **Node.js**: `>=22.19.0` (native ESM + direct `.ts` execution)
- **MinGW-w64**: `x86_64-w64-mingw32-gcc` (and Python 3 for `doorstop/scripts/gen_def.py`) to build `doorstop/build/dbghelp.dll`
- **Antigravity Binary**: Official `language_server.exe` with an active Google Antigravity OS keyring login

## Building Doorstop & Pinning `language_server.exe`

1. Build the C11 Windows x86_64 `dbghelp.dll` export-forwarding proxy:

   ```bash
   npm run build:doorstop
   ```

2. Stage `language_server.exe`, `dbghelp.dll`, and all 22 `lgsvr-mods/*.json` into `vendor/lgsvr/` (auto-discovers the official installation when `--source` is omitted and verifies all 22 mods against the binary's Go pclntab and bytecode patterns):

   ```bash
   npm run pin:lgsvr
   # or specify an explicit binary path:
   npm run pin:lgsvr -- --source "C:\path\to\language_server.exe"
   ```

3. Verify the pinned layout and mod offset/pattern matches without modifying files:

   ```bash
   npm run pin:lgsvr -- --check
   ```

## Configuration & Environment Variables

- `PI_AGY_LGSVR_COMMAND`: Optional override path to a staged `language_server.exe` (defaults to `vendor/lgsvr/language_server.exe`). Its directory must contain non-symlink `dbghelp.dll` and all 22 enabled `lgsvr-mods/*.json`.
- `PI_AGY_LGSVR_HOME`: Optional override path for the durable root state directory (defaults to `~/.cache/antigravity-lgsvr`), storing root-shared `model-catalog.json` (quota-free cold-start model catalog cache) and `quota-display.json` alongside per-toolset shared daemon directories `<home>/toolsets/<toolsetKey>/` (`daemon.json`, `daemon.lock`, `owner.lock`, `sessions.json`, and `antigravity/`).
- `PI_AGY_LGSVR_QUOTA_DISPLAY`: Optional override (`remaining` or `used`) for the quota display mode persisted in `quota-display.json`.
- `AGY_DOORSTOP_LOG`: Managed automatically by `src/server-process.ts` (`AGY_DOORSTOP_LOG=1`) so post-launch preflight verifies incremental per-PID `[OK] <modName>` entries across all 22 mods in `lgsvr-mods/doorstop.log`.
- `AGY_DOORSTOP_DISABLE`: Setting `AGY_DOORSTOP_DISABLE=1` is rejected and fails closed (`doorstop_misconfigured`).

## Slash Commands (`/agy-lgsvr`)

| Command | Description |
| --- | --- |
| `/agy-lgsvr status` | Show runtime status, server/MCP URLs, active turn count, cached model count, and live/parked sessions (default when invoked with no arguments). |
| `/agy-lgsvr quota [remaining\|used]` | Force-refresh live model quota (`force: true`) and reset times, persist the display mode to `quota-display.json` (`PI_AGY_LGSVR_QUOTA_DISPLAY` overrides), and update the `AGY XX%` status pill (with proactive `<= 20%` warning and `<= 5%` error alerts). |
| `/agy-lgsvr refresh` | Force-refresh the live model catalog from `language_server.exe` and update registered host models immediately. |
| `/agy-lgsvr models` | List available models with context windows, max output tokens, and image/reasoning capabilities. |
| `/agy-lgsvr reset [sessionId\|--all]` | Delete and reset a specific Cascade session, the current Pi process's sessions (when omitted in daemon mode), or all sessions across connected daemons (`--all`). |
| `/agy-lgsvr help` | Show command usage. |

## Verification & Offline Tests

All automated checks run **100% offline** against local fakes and ephemeral `127.0.0.1` sockets (zero real credentials, live network calls, or quota consumption):

```bash
# TypeScript 7 strict type check (erasableSyntaxOnly + verbatimModuleSyntax)
npm run check

# C11 doorstop loader unit tests + 22-mod validation (MinGW-w64)
npm run test:doorstop

# Full offline Connect-RPC, MCP, Runtime, Adapter, and Extension E2E test suite
npm test
```
