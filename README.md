# `pi-agy-lgsvr`

Google Antigravity `language_server.exe` Cascade RPC provider extension (`antigravity-lgsvr`) for [Pi Coding Agent](https://github.com/earendil-works/pi).

## Overview & Architecture

`pi-agy-lgsvr` drives Google Antigravity's official `language_server.exe` directly over local Connect-RPC HTTP (`exa.language_server_pb.LanguageServerService`) using the **Cascade RPC** path. Authentication (OS keyring via `--subclient_type hub --app_data_dir antigravity`), token refresh, and upstream model routing remain inside the official binary while all local state is isolated under `--gemini_dir <isolatedHome>`.

```text
Pi Coding Agent
  └── index.ts (L5: provider "antigravity-lgsvr", refreshModels, session_shutdown, /agy-lgsvr)
        └── src/pi-adapter.ts (L4: TranscriptContext <-> Runtime, AssistantMessageEventStream)
              └── src/runtime.ts (L3: CascadeSession lifecycle, single-flight lock, revert/fork/replay)
                    ├── src/catalog.ts (L2: GetAvailableModels -> models + 1M context + live quota)
                    ├── src/turn-coordinator.ts (L2: StreamAgentStateUpdates + deadlock-free batch parking)
                    ├── src/mcp-bridge.ts (L1: 127.0.0.1:0 Streamable HTTP/SSE MCP bridge)
                    ├── src/server-process.ts (L2: isolated language_server.exe + mcp_config.json + GetAuthStatus)
                    │     └── src/doorstop.ts (L1: doorstop-only preflight & per-PID doorstop.log verification)
                    └── src/connect-client.ts (L1: node:http Connect-RPC unary JSON + 5-byte framed streaming)
                          └── src/types.ts (L0: domain types, wire DTOs, LgsvrError, config, contracts)
```

Key design invariants:
- **Cascade RPC only**: No ACP stdio JSON-RPC, no `agy -p` / `agy usage` CLI shelling, no SQLite trajectory DB truncation, and no log scraping.
- **Doorstop-only production runtime**: Production execution requires `dbghelp.dll` and all 16 enabled `lgsvr-mods/*.json` alongside `language_server.exe`. Missing/disabled mods, symlinked files, or `AGY_DOORSTOP_DISABLE=1` fail closed.
- **Loopback & secret hygiene**: Local Connect-RPC and MCP HTTP/SSE servers bind strictly to `127.0.0.1`. CSRF tokens, MCP bearer tokens, `ya29.*` tokens, and OAuth query parameters are redacted from errors and diagnostics.

Full technical specification: [`docs/specs/pi-agy-lgsvr-mva.md`](docs/specs/pi-agy-lgsvr-mva.md).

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

2. Stage `language_server.exe`, `dbghelp.dll`, and all 16 `lgsvr-mods/*.json` into `vendor/lgsvr/`:

   ```bash
   npm run pin:lgsvr -- --source "C:\path\to\language_server.exe"
   ```

3. Verify the pinned layout without modifying files:

   ```bash
   npm run pin:lgsvr -- --check
   ```

## Configuration & Environment Variables

- `PI_AGY_LGSVR_COMMAND`: Optional override path to a staged `language_server.exe` (defaults to `vendor/lgsvr/language_server.exe`). Its sibling directory must contain non-symlink `dbghelp.dll` and all 16 enabled `lgsvr-mods/*.json`.
- `AGY_DOORSTOP_LOG`: Managed automatically by `src/server-process.ts` (`AGY_DOORSTOP_LOG=1`) so post-launch preflight can verify per-PID `[OK] <modName>` entries in `lgsvr-mods/doorstop.log`.
- `AGY_DOORSTOP_DISABLE`: Setting `AGY_DOORSTOP_DISABLE=1` is rejected and fails closed (`doorstop_misconfigured`).

## Slash Commands (`/agy-lgsvr`)

| Command | Description |
| --- | --- |
| `/agy-lgsvr status` | Show runtime status, server/MCP URLs, active turn lock, cached model count, and live sessions (default when invoked with no arguments). |
| `/agy-lgsvr quota [remaining\|used]` | Fetch live model quota from `GetAvailableModels` and display remaining (default) or used percentages with reset times. |
| `/agy-lgsvr refresh` | Force-refresh the live model catalog from `language_server.exe` and update registered Pi models immediately. |
| `/agy-lgsvr models` | List available models with context windows, max output tokens, and image/reasoning capabilities. |
| `/agy-lgsvr reset [sessionId]` | Reset a specific Cascade session, or all live sessions if `sessionId` is omitted. |
| `/agy-lgsvr help` | Show command usage. |

## Verification & Offline Tests

All automated checks run **100% offline** against local fakes and ephemeral `127.0.0.1` sockets (zero real credentials, live network calls, or quota consumption):

```bash
# TypeScript 7 strict type check (erasableSyntaxOnly + verbatimModuleSyntax)
npm run check

# C11 doorstop loader unit tests (MinGW-w64)
npm run test:doorstop

# Full offline Connect-RPC, MCP, Runtime, and Pi Adapter E2E test suite
npm test
```
