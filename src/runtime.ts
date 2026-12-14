/// <reference types="node" />

/**
 * L3 Multi-session Cascade runtime, single-flight active-turn lock, tool schema
 * refresh protection, and 6-step native recovery (Spec §3.6).
 *
 * Strictly L3: depends only on L0 (`./types.ts`), L1 (`./connect-client.ts`,
 * `./mcp-bridge.ts`), L2 (`./server-process.ts`, `./catalog.ts`,
 * `./turn-coordinator.ts`), and Node built-in modules. Never imports L4/L5 or Pi SDKs.
 */

import { createHash } from 'node:crypto';
import {
  formatQuotaSummary,
  getFallbackCatalogModels,
  ModelCatalogCache,
} from './catalog.ts';
import type { QuotaDisplayMode } from './catalog.ts';
import { ConnectClient, redactSecrets } from './connect-client.ts';
import { createMcpBridge } from './mcp-bridge.ts';
import type { McpBridgeInstance } from './mcp-bridge.ts';
import { startLanguageServer } from './server-process.ts';
import { stableCanonicalJson, TurnCoordinator } from './turn-coordinator.ts';
import { DEFAULT_CONFIG, LgsvrError } from './types.ts';
import type {
  ActiveTurnHandle,
  CascadeMediaItem,
  CascadeSession,
  CatalogModel,
  LgsvrConfig,
  LgsvrConfigInput,
  McpToolResult,
  NormalizedAssistantMessage,
  NormalizedMessage,
  NormalizedToolResultMessage,
  NormalizedUserMessage,
  PiToolDef,
  RuntimeTurnRequest,
  ServerHandle,
  TestHostOverrides,
  TurnAnchor,
  TurnEvent,
} from './types.ts';

const IDLE_SWEEP_MIN_INTERVAL_MS = 10_000;
const IDLE_SWEEP_MAX_INTERVAL_MS = 60_000;

export interface RuntimeSessionStatus {
  sessionId: string;
  cascadeId: string;
  modelId: string;
  dirty: boolean;
  lastStepCount: number;
  anchorCount: number;
  hasActiveTurn: boolean;
  parkedCallCount: number;
  lastUsedAt: number;
}

export interface RuntimeStatus {
  running: boolean;
  disposed: boolean;
  mcpUrl: string | null;
  serverBaseUrl: string | null;
  liveSessionCount: number;
  parkedSessionCount: number;
  activeTurnLocked: boolean;
  cachedModelCount: number;
  sessions: RuntimeSessionStatus[];
}

export interface RuntimeQuotaResult {
  models: CatalogModel[];
  summary: string;
}

interface LockWaiter {
  resolve: () => void;
  reject: (err: LgsvrError) => void;
  signal?: AbortSignal;
  onAbort?: () => void;
}

interface ParkedZeroWaiter {
  resolve: () => void;
  reject: (err: LgsvrError) => void;
  signal?: AbortSignal;
  onAbort?: () => void;
}

interface StartedHost {
  serverHandle: ServerHandle;
  client: ConnectClient;
  mcpBridge: McpBridgeInstance;
}

interface TurnExecutionOutcome {
  yieldedToolUse: boolean;
  settledDone: boolean;
  finalStepCount: number;
  accumulatedText: string;
  accumulatedThinking: string;
}

function sha256Hex(input: string): string {
  return createHash('sha256').update(input, 'utf8').digest('hex');
}

function resolveConfig(input?: LgsvrConfigInput): LgsvrConfig {
  if (!input) {
    return DEFAULT_CONFIG;
  }
  return {
    ...DEFAULT_CONFIG,
    ...input,
  };
}

/**
 * Computes a deterministic SHA-256 digest of the active Pi tool schema list.
 */
export function computeToolsDigest(tools: readonly PiToolDef[]): string {
  const normalized = tools.map((tool) => ({
    name: tool.name,
    description: tool.description ?? '',
    inputSchema: tool.inputSchema,
  }));
  return sha256Hex(stableCanonicalJson(normalized));
}

function hashNormalizedMessage(message: NormalizedMessage): string {
  switch (message.role) {
    case 'user':
      return sha256Hex(
        stableCanonicalJson({
          role: 'user',
          text: message.text,
          images: message.images.map((img) => ({
            mimeType: img.mimeType,
            sha256: sha256Hex(img.inlineData),
          })),
        }),
      );
    case 'assistant':
      return sha256Hex(
        stableCanonicalJson({
          role: 'assistant',
          text: message.text,
          thinking: message.thinking,
          toolCalls: message.toolCalls.map((tc) => ({
            id: tc.id,
            name: tc.name,
            args: stableCanonicalJson(tc.arguments),
          })),
        }),
      );
    case 'toolResult':
      return sha256Hex(
        stableCanonicalJson({
          role: 'toolResult',
          toolCallId: message.toolCallId,
          toolName: message.toolName,
          content: message.content.map((item) =>
            item.type === 'text'
              ? { type: 'text', text: item.text }
              : {
                  type: 'image',
                  mimeType: item.mimeType,
                  sha256: sha256Hex(item.data),
                },
          ),
          isError: message.isError,
        }),
      );
  }
}

/**
 * Computes canonical `prefixKeys` (Spec §3.6):
 * - Entry 0: SHA-256 of `{ systemPrompt, model, reasoningEffort }`
 * - Entries 1..N: SHA-256 per normalized message
 */
export function computePrefixKeys(params: {
  systemPrompt: string;
  modelId: string;
  reasoningEffort?: string;
  messages: readonly NormalizedMessage[];
}): string[] {
  const entry0 = sha256Hex(
    stableCanonicalJson({
      systemPrompt: params.systemPrompt,
      model: params.modelId,
      reasoningEffort: params.reasoningEffort ?? '',
    }),
  );
  const keys: string[] = [entry0];
  for (const msg of params.messages) {
    keys.push(hashNormalizedMessage(msg));
  }
  return keys;
}

function isStrictPrefix(
  prefix: readonly string[],
  full: readonly string[],
): boolean {
  if (full.length <= prefix.length) {
    return false;
  }
  for (let i = 0; i < prefix.length; i++) {
    if (prefix[i] !== full[i]) {
      return false;
    }
  }
  return true;
}

function isUserOnlyTail(
  messages: readonly NormalizedMessage[],
  startMessageIndex: number,
): boolean {
  if (startMessageIndex < 0 || startMessageIndex >= messages.length) {
    return false;
  }
  for (let i = startMessageIndex; i < messages.length; i++) {
    if (messages[i]?.role !== 'user') {
      return false;
    }
  }
  return true;
}

function extractUserPayload(
  userMessages: readonly NormalizedUserMessage[],
): { text: string; media: CascadeMediaItem[] } {
  const textParts: string[] = [];
  const media: CascadeMediaItem[] = [];
  for (const msg of userMessages) {
    if (msg.text.length > 0) {
      textParts.push(msg.text);
    }
    for (const img of msg.images) {
      media.push({ mimeType: img.mimeType, inlineData: img.inlineData });
    }
  }
  return {
    text: textParts.join('\n\n'),
    media,
  };
}

/**
 * Renders prior conversation turns into a concise `<conversation_history>` preamble
 * for Step 6 fresh-cascade fallback (Spec §3.6).
 */
export function renderConversationHistory(
  messages: readonly NormalizedMessage[],
): string {
  const sections: string[] = [];
  for (const msg of messages) {
    switch (msg.role) {
      case 'user': {
        const imgNote =
          msg.images.length > 0 ? ` [${msg.images.length} image(s) attached]` : '';
        sections.push(`User: ${msg.text}${imgNote}`.trim());
        break;
      }
      case 'assistant': {
        const parts: string[] = [];
        if (msg.text.length > 0) {
          parts.push(msg.text);
        }
        if (msg.toolCalls.length > 0) {
          const calls = msg.toolCalls
            .map((tc) => `${tc.name}(${stableCanonicalJson(tc.arguments)})`)
            .join(', ');
          parts.push(`[Tool calls: ${calls}]`);
        }
        if (parts.length > 0) {
          sections.push(`Assistant: ${parts.join('\n')}`);
        }
        break;
      }
      case 'toolResult': {
        const contentParts: string[] = [];
        for (const item of msg.content) {
          if (item.type === 'text') {
            contentParts.push(item.text);
          } else {
            contentParts.push(`[image: ${item.mimeType}]`);
          }
        }
        const status = msg.isError ? ' (error)' : '';
        sections.push(
          `ToolResult[${msg.toolName}#${msg.toolCallId}]${status}: ${contentParts.join('\n')}`,
        );
        break;
      }
    }
  }
  return `<conversation_history>\n${sections.join('\n\n')}\n</conversation_history>`;
}

function buildFreshCascadePrompt(
  systemPrompt: string,
  messages: readonly NormalizedMessage[],
): { text: string; media: CascadeMediaItem[] } {
  // Split trailing contiguous user messages from prior history
  let tailStart = messages.length;
  while (tailStart > 0 && messages[tailStart - 1]?.role === 'user') {
    tailStart -= 1;
  }

  const priorMessages = messages.slice(0, tailStart);
  const trailingUserMessages = messages.slice(tailStart) as NormalizedUserMessage[];

  const chunks: string[] = [];
  if (systemPrompt.trim().length > 0) {
    chunks.push(`<system_instructions>\n${systemPrompt}\n</system_instructions>`);
  }

  if (priorMessages.length > 0) {
    chunks.push(renderConversationHistory(priorMessages));
  }

  const userPayload = extractUserPayload(trailingUserMessages);
  if (userPayload.text.length > 0) {
    chunks.push(userPayload.text);
  } else if (chunks.length === 0) {
    chunks.push('');
  } else if (trailingUserMessages.length === 0) {
    chunks.push('Continue the conversation from the history above.');
  }

  return {
    text: chunks.join('\n\n'),
    media: userPayload.media,
  };
}

/**
 * Checks whether an incoming request matches Step 1 (parked tool continuation)
 * for a session's active turn, and if so returns the matched `McpToolResult` map.
 */
function matchParkedContinuation(
  session: CascadeSession,
  incomingPrefixKeys: readonly string[],
  messages: readonly NormalizedMessage[],
  toolsDigest: string,
  lastAdvertisedToolsDigest: string | null,
): Map<string, McpToolResult> | null {
  const activeTurn = session.activeTurn;
  if (activeTurn === null || activeTurn.parkedCallCount === 0) {
    return null;
  }
  if (lastAdvertisedToolsDigest === null || toolsDigest !== lastAdvertisedToolsDigest) {
    return null;
  }

  const preToolPrefixKeys = activeTurn.preToolPrefixKeys;
  if (!isStrictPrefix(preToolPrefixKeys, incomingPrefixKeys)) {
    return null;
  }

  const startMsgIndex = preToolPrefixKeys.length - 1;
  if (startMsgIndex < 0 || startMsgIndex >= messages.length) {
    return null;
  }

  // Tail after pre-tool prefix must contain NO new `user` messages (only `assistant` / `toolResult`)
  let lastAssistantIdx = -1;
  for (let i = startMsgIndex; i < messages.length; i++) {
    const msg = messages[i];
    if (!msg || msg.role === 'user') {
      return null;
    }
    if (msg.role === 'assistant') {
      lastAssistantIdx = i;
    }
  }

  // Collect toolResult messages after the last assistant message (or from startMsgIndex if none)
  const resultScanStart = lastAssistantIdx >= startMsgIndex ? lastAssistantIdx + 1 : startMsgIndex;
  const resultsById = new Map<string, McpToolResult>();
  for (let i = resultScanStart; i < messages.length; i++) {
    const msg = messages[i];
    if (msg?.role === 'toolResult') {
      const tr = msg as NormalizedToolResultMessage;
      if (resultsById.has(tr.toolCallId)) {
        return null;
      }
      resultsById.set(tr.toolCallId, {
        content: tr.content,
        ...(tr.isError ? { isError: true } : {}),
      });
    }
  }

  const parkedIds = activeTurn.parkedCallIds;
  if (parkedIds.length === 0 || resultsById.size !== parkedIds.length) {
    return null;
  }

  const matched = new Map<string, McpToolResult>();
  for (const id of parkedIds) {
    const res = resultsById.get(id);
    if (!res) {
      return null;
    }
    matched.set(id, res);
  }

  return matched;
}

function findLongestMatchingAnchor(
  anchors: readonly TurnAnchor[],
  incomingPrefixKeys: readonly string[],
  messages: readonly NormalizedMessage[],
): { anchor: TurnAnchor; index: number } | null {
  let best: { anchor: TurnAnchor; index: number } | null = null;
  for (let i = 0; i < anchors.length; i++) {
    const anchor = anchors[i];
    if (!anchor) {
      continue;
    }
    if (!isStrictPrefix(anchor.prefixKeys, incomingPrefixKeys)) {
      continue;
    }
    if (!isUserOnlyTail(messages, anchor.prefixKeys.length - 1)) {
      continue;
    }
    if (best === null || anchor.prefixKeys.length >= best.anchor.prefixKeys.length) {
      best = { anchor, index: i };
    }
  }
  return best;
}

function toLgsvrError(err: unknown): LgsvrError {
  if (err instanceof LgsvrError) {
    return err;
  }
  const message = err instanceof Error ? err.message : String(err);
  return new LgsvrError('internal', redactSecrets(message), { cause: err });
}

export class LgsvrRuntime {
  readonly #config: LgsvrConfig;
  readonly #testHost: TestHostOverrides | undefined;
  readonly #catalogCache: ModelCatalogCache;

  // Host lifecycle state (lazy cold start)
  #mcpBridge: McpBridgeInstance | null = null;
  #serverHandle: ServerHandle | null = null;
  #client: ConnectClient | null = null;
  #startPromise: Promise<StartedHost> | null = null;
  #startAbortController: AbortController | null = null;
  #lastAdvertisedToolsDigest: string | null = null;
  #disposed = false;
  #disposePromise: Promise<void> | null = null;

  // Sessions & idle sweep
  readonly #sessions = new Map<string, CascadeSession>();
  #idleSweepTimer: ReturnType<typeof setInterval> | null = null;

  // Single-flight active-turn lock (FIFO, AbortSignal-interruptible)
  #turnLockHeld = false;
  readonly #turnLockQueue: LockWaiter[] = [];

  // Global parked session tracking (protects RefreshMcpServers from severing parked SSEs)
  readonly #parkedSessions = new Set<string>();
  readonly #parkedZeroWaiters = new Set<ParkedZeroWaiter>();

  constructor(config?: LgsvrConfigInput, testHost?: TestHostOverrides) {
    this.#config = resolveConfig(config);
    this.#testHost = testHost;
    this.#catalogCache = new ModelCatalogCache({
      ttlMs: this.#config.quotaTtlMs,
    });
  }

  get parkedSessionCount(): number {
    return this.#parkedSessions.size;
  }

  getStatus(): RuntimeStatus {
    const sessions: RuntimeSessionStatus[] = [];
    for (const s of this.#sessions.values()) {
      sessions.push({
        sessionId: s.sessionId,
        cascadeId: s.cascadeId,
        modelId: s.modelId,
        dirty: s.dirty,
        lastStepCount: s.lastStepCount,
        anchorCount: s.turnAnchors.length,
        hasActiveTurn: s.activeTurn !== null,
        parkedCallCount: s.activeTurn?.parkedCallCount ?? 0,
        lastUsedAt: s.lastUsedAt,
      });
    }

    const cached = this.#catalogCache.peek();
    return {
      running: this.#serverHandle !== null && !this.#disposed,
      disposed: this.#disposed,
      mcpUrl: this.#mcpBridge?.url ?? null,
      serverBaseUrl: this.#serverHandle?.baseUrl ?? null,
      liveSessionCount: this.#sessions.size,
      parkedSessionCount: this.#parkedSessions.size,
      activeTurnLocked: this.#turnLockHeld,
      cachedModelCount: cached ? cached.length : 0,
      sessions,
    };
  }

  async listModels(options?: {
    force?: boolean;
    signal?: AbortSignal;
  }): Promise<CatalogModel[]> {
    const { client } = await this.#ensureStarted(options?.signal);
    return this.#catalogCache.get(client, options);
  }

  async getCatalog(options?: {
    force?: boolean;
    signal?: AbortSignal;
  }): Promise<CatalogModel[]> {
    return this.listModels(options);
  }

  async getQuota(options?: {
    force?: boolean;
    mode?: QuotaDisplayMode;
    signal?: AbortSignal;
  }): Promise<RuntimeQuotaResult> {
    const models = await this.listModels({
      force: options?.force,
      signal: options?.signal,
    });
    return {
      models,
      summary: formatQuotaSummary(models, options?.mode ?? 'remaining'),
    };
  }

  async resetSession(sessionId?: string): Promise<void> {
    if (sessionId !== undefined) {
      const session = this.#sessions.get(sessionId);
      if (!session) {
        return;
      }
      this.#sessions.delete(sessionId);
      await this.#teardownSession(session);
      return;
    }

    const allSessions = Array.from(this.#sessions.values());
    this.#sessions.clear();
    await Promise.all(allSessions.map((s) => this.#teardownSession(s)));
  }

  async sweepIdleSessions(): Promise<number> {
    const now = Date.now();
    const ttl = this.#config.idleSessionTtlMs;
    const toEvict: CascadeSession[] = [];

    for (const session of this.#sessions.values()) {
      if (now - session.lastUsedAt > ttl) {
        toEvict.push(session);
      }
    }

    for (const session of toEvict) {
      this.#sessions.delete(session.sessionId);
      await this.#teardownSession(session);
    }

    return toEvict.length;
  }

  async *runTurn(
    request: RuntimeTurnRequest,
  ): AsyncGenerator<TurnEvent, void, undefined> {
    if (this.#disposed) {
      throw new LgsvrError('failed_precondition', 'LgsvrRuntime has been disposed');
    }
    if (request.signal?.aborted) {
      throw new LgsvrError('canceled', 'Turn canceled', {
        retryable: false,
        cause: request.signal.reason,
      });
    }

    // Best-effort idle sweep before running
    await this.sweepIdleSessions();

    const incomingPrefixKeys = computePrefixKeys({
      systemPrompt: request.systemPrompt,
      modelId: request.modelId,
      reasoningEffort: request.reasoningEffort,
      messages: request.messages,
    });
    const toolsDigest = computeToolsDigest(request.tools);

    const isPersistent = !request.ephemeral && Boolean(request.sessionId);
    const sessionKey = isPersistent ? request.sessionId! : undefined;
    const existingSession = sessionKey !== undefined ? this.#sessions.get(sessionKey) : undefined;

    // -----------------------------------------------------------------------
    // Step 1: Parked tool continuation
    // -----------------------------------------------------------------------
    if (existingSession !== undefined) {
      const matchedResults = matchParkedContinuation(
        existingSession,
        incomingPrefixKeys,
        request.messages,
        toolsDigest,
        this.#lastAdvertisedToolsDigest,
      );

      if (matchedResults !== null) {
        const expectedTurn = existingSession.activeTurn!;
        const releaseLock = await this.#acquireTurnLock(request.signal);

        // Re-verify session & server survived while waiting for activeTurnLock
        const currentSession = this.#sessions.get(sessionKey!);
        const host =
          this.#serverHandle !== null && this.#client !== null && this.#mcpBridge !== null
            ? {
                serverHandle: this.#serverHandle,
                client: this.#client,
                mcpBridge: this.#mcpBridge,
              }
            : null;

        if (
          currentSession !== undefined &&
          currentSession === existingSession &&
          currentSession.activeTurn === expectedTurn &&
          host !== null &&
          !this.#disposed
        ) {
          // Session is no longer parked outside the lock — it is now actively executing
          this.#unmarkSessionParked(currentSession.sessionId);
          currentSession.lastUsedAt = Date.now();

          host.mcpBridge.setActiveToolCallHandler(
            expectedTurn.handleToolCall,
            currentSession.cascadeId,
          );

          const outcome: TurnExecutionOutcome = {
            yieldedToolUse: false,
            settledDone: false,
            finalStepCount: currentSession.lastStepCount,
            accumulatedText: '',
            accumulatedThinking: '',
          };

          try {
            for await (const event of expectedTurn.resumeWithToolResults(
              matchedResults,
              request.signal,
            )) {
              if (event.type === 'tool_use') {
                if (!this.#canParkSession(currentSession, expectedTurn)) {
                  yield {
                    type: 'error',
                    error: new LgsvrError(
                      'canceled',
                      'Turn was invalidated before tool_use could be parked',
                      { retryable: false },
                    ),
                  };
                  return;
                }
                this.#recordTurnEvent(outcome, event);
                // Re-park before yielding so parkedSessionCount reflects parked state immediately
                this.#markSessionParked(currentSession.sessionId);
                yield event;
                continue;
              }
              this.#recordTurnEvent(outcome, event);
              if (event.type === 'done') {
                if (
                  !this.#disposed &&
                  this.#sessions.get(currentSession.sessionId) === currentSession &&
                  currentSession.activeTurn === expectedTurn
                ) {
                  this.#finalizeSessionDone(
                    currentSession,
                    incomingPrefixKeys,
                    outcome,
                  );
                }
              } else if (event.type === 'error') {
                if (currentSession.activeTurn === expectedTurn) {
                  currentSession.activeTurn = null;
                }
                this.#unmarkSessionParked(currentSession.sessionId);
              }
              yield event;
            }
            return;
          } finally {
            host.mcpBridge.setActiveToolCallHandler(null);
            if (!outcome.yieldedToolUse && !outcome.settledDone) {
              if (currentSession.activeTurn === expectedTurn) {
                currentSession.activeTurn = null;
              }
              this.#unmarkSessionParked(currentSession.sessionId);
              void expectedTurn.cancel();
            }
            releaseLock();
          }
        }

        // Turn or server disappeared while waiting for lock — release and fall through to Step 2+
        releaseLock();
      }
    }

    // -----------------------------------------------------------------------
    // Step 2: Divergence teardown — cancel stale session.activeTurn FIRST
    // (before tool-schema refresh wait, preventing same-session self-deadlock)
    // -----------------------------------------------------------------------
    if (existingSession !== undefined && existingSession.activeTurn !== null) {
      const staleTurn = existingSession.activeTurn;
      existingSession.activeTurn = null;
      existingSession.dirty = true;
      this.#unmarkSessionParked(existingSession.sessionId);
      await staleTurn.cancel();
    }

    // -----------------------------------------------------------------------
    // Tool Schema Refresh + Single-Flight Lock Acquisition (TOCTOU-safe loop)
    // -----------------------------------------------------------------------
    const { releaseLock, host } = await this.#acquireLockAndSyncTools(
      request.tools,
      toolsDigest,
      request.signal,
    );

    let ephemeralCascadeId: string | null = null;
    let activeTurn: TurnCoordinator | null = null;
    let boundSession: CascadeSession | null = null;
    const outcome: TurnExecutionOutcome = {
      yieldedToolUse: false,
      settledDone: false,
      finalStepCount: 0,
      accumulatedText: '',
      accumulatedThinking: '',
    };

    try {
      const resolvedModel = await this.#resolveModel(host.client, request.modelId, request.signal);
      const currentSession = sessionKey !== undefined ? this.#sessions.get(sessionKey) : undefined;

      // Re-check after acquiring activeTurnLock in case a concurrent same-session call parked a turn
      if (currentSession !== undefined && currentSession.activeTurn !== null) {
        const concurrentTurn = currentSession.activeTurn;
        currentSession.activeTurn = null;
        currentSession.dirty = true;
        this.#unmarkSessionParked(currentSession.sessionId);
        await concurrentTurn.cancel();
      }

      let targetCascadeId: string | null = null;
      let baselineStepCount = 0;
      let payload: { text: string; media: CascadeMediaItem[] } | null = null;
      let sessionForTurn: CascadeSession | null = null;

      // ---------------------------------------------------------------------
      // Step 3: Live prefix continuation (!session.dirty + latest anchor + user-only tail)
      // ---------------------------------------------------------------------
      if (
        isPersistent &&
        currentSession !== undefined &&
        currentSession.cascadeId.length > 0 &&
        !currentSession.dirty &&
        currentSession.turnAnchors.length > 0
      ) {
        const latestAnchor = currentSession.turnAnchors[currentSession.turnAnchors.length - 1]!;
        if (
          isStrictPrefix(latestAnchor.prefixKeys, incomingPrefixKeys) &&
          isUserOnlyTail(request.messages, latestAnchor.prefixKeys.length - 1)
        ) {
          const tail = request.messages.slice(
            latestAnchor.prefixKeys.length - 1,
          ) as NormalizedUserMessage[];
          payload = extractUserPayload(tail);
          this.#assertImageSupport(resolvedModel, payload.media);
          targetCascadeId = currentSession.cascadeId;
          baselineStepCount = currentSession.lastStepCount;
          sessionForTurn = currentSession;
        }
      }

      // ---------------------------------------------------------------------
      // Step 4: In-place rollback (RevertToCascadeStep)
      // ---------------------------------------------------------------------
      let step4AttemptedAndFailed = false;
      if (
        targetCascadeId === null &&
        isPersistent &&
        currentSession !== undefined &&
        currentSession.cascadeId.length > 0 &&
        currentSession.turnAnchors.length > 0
      ) {
        const match = findLongestMatchingAnchor(
          currentSession.turnAnchors,
          incomingPrefixKeys,
          request.messages,
        );
        if (match !== null) {
          const tail = request.messages.slice(
            match.anchor.prefixKeys.length - 1,
          ) as NormalizedUserMessage[];
          const candidatePayload = extractUserPayload(tail);
          this.#assertImageSupport(resolvedModel, candidatePayload.media);

          try {
            await host.client.revertToCascadeStep(
              {
                cascadeId: currentSession.cascadeId,
                stepIndex: match.anchor.stepCount,
                conversationOnly: true,
              },
              { signal: request.signal },
            );
            currentSession.lastStepCount = match.anchor.stepCount;
            currentSession.dirty = false;
            currentSession.turnAnchors = currentSession.turnAnchors.slice(0, match.index + 1);

            targetCascadeId = currentSession.cascadeId;
            baselineStepCount = currentSession.lastStepCount;
            payload = candidatePayload;
            sessionForTurn = currentSession;
          } catch (err) {
            if (request.signal?.aborted) {
              throw new LgsvrError('canceled', 'Turn canceled', {
                retryable: false,
                cause: request.signal.reason,
              });
            }
            // Spec §3.6 Step 4: On RPC error, fall through to Step 6
            step4AttemptedAndFailed = true;
          }
        }
      }

      // ---------------------------------------------------------------------
      // Step 5: Branch fork (ForkConversation from another live session)
      // ---------------------------------------------------------------------
      if (targetCascadeId === null && isPersistent && !step4AttemptedAndFailed) {
        let bestFork: {
          sourceSession: CascadeSession;
          anchor: TurnAnchor;
          index: number;
        } | null = null;

        for (const otherSession of this.#sessions.values()) {
          if (otherSession.sessionId === sessionKey || otherSession.cascadeId.length === 0) {
            continue;
          }
          const match = findLongestMatchingAnchor(
            otherSession.turnAnchors,
            incomingPrefixKeys,
            request.messages,
          );
          if (
            match !== null &&
            (bestFork === null ||
              match.anchor.prefixKeys.length > bestFork.anchor.prefixKeys.length)
          ) {
            bestFork = {
              sourceSession: otherSession,
              anchor: match.anchor,
              index: match.index,
            };
          }
        }

        if (bestFork !== null) {
          const tail = request.messages.slice(
            bestFork.anchor.prefixKeys.length - 1,
          ) as NormalizedUserMessage[];
          const candidatePayload = extractUserPayload(tail);
          this.#assertImageSupport(resolvedModel, candidatePayload.media);

          try {
            const forkRes = await host.client.forkConversation(
              {
                sourceCascadeId: bestFork.sourceSession.cascadeId,
                forkAtStepIndex: bestFork.anchor.stepCount,
              },
              { signal: request.signal },
            );

            // Clean up any previous cascade on this sessionKey
            if (currentSession !== undefined && currentSession.cascadeId.length > 0) {
              void host.client
                .deleteCascadeTrajectory({ cascadeId: currentSession.cascadeId })
                .catch(() => undefined);
            }

            const copiedAnchors = bestFork.sourceSession.turnAnchors
              .slice(0, bestFork.index + 1)
              .map((a) => ({
                prefixKeys: [...a.prefixKeys],
                stepCount: a.stepCount,
              }));

            await this.#ensureSessionCapacity(sessionKey!);
            const forkedSession: CascadeSession = {
              sessionId: sessionKey!,
              cascadeId: forkRes.cascadeId,
              modelId: request.modelId,
              modelEnum: resolvedModel.modelEnum,
              dirty: false,
              lastStepCount: bestFork.anchor.stepCount,
              turnAnchors: copiedAnchors,
              activeTurn: null,
              lastUsedAt: Date.now(),
            };
            this.#sessions.set(sessionKey!, forkedSession);

            targetCascadeId = forkedSession.cascadeId;
            baselineStepCount = forkedSession.lastStepCount;
            payload = candidatePayload;
            sessionForTurn = forkedSession;
          } catch (err) {
            if (request.signal?.aborted) {
              throw new LgsvrError('canceled', 'Turn canceled', {
                retryable: false,
                cause: request.signal.reason,
              });
            }
            // Spec §3.6 Step 5: On RPC error, fall through to Step 6
          }
        }
      }

      // ---------------------------------------------------------------------
      // Step 6: Fresh cascade fallback (StartCascade + <conversation_history>)
      // ---------------------------------------------------------------------
      if (targetCascadeId === null || payload === null) {
        const freshPayload = buildFreshCascadePrompt(request.systemPrompt, request.messages);
        this.#assertImageSupport(resolvedModel, freshPayload.media);

        const startRes = await host.client.startCascade(
          {
            source: 1,
            requestedModel: resolvedModel.modelEnum,
          },
          { signal: request.signal },
        );

        targetCascadeId = startRes.cascadeId;
        baselineStepCount = 0;
        payload = freshPayload;

        if (isPersistent && sessionKey !== undefined) {
          if (currentSession !== undefined && currentSession.cascadeId.length > 0) {
            void host.client
              .deleteCascadeTrajectory({ cascadeId: currentSession.cascadeId })
              .catch(() => undefined);
          }
          await this.#ensureSessionCapacity(sessionKey);
          const freshSession: CascadeSession = {
            sessionId: sessionKey,
            cascadeId: targetCascadeId,
            modelId: request.modelId,
            modelEnum: resolvedModel.modelEnum,
            dirty: false,
            lastStepCount: 0,
            turnAnchors: [],
            activeTurn: null,
            lastUsedAt: Date.now(),
          };
          this.#sessions.set(sessionKey, freshSession);
          sessionForTurn = freshSession;
        } else {
          ephemeralCascadeId = targetCascadeId;
        }
      }

      // Mark session dirty right before SendUserCascadeMessage (Spec §3.6)
      if (sessionForTurn !== null) {
        sessionForTurn.dirty = true;
        sessionForTurn.modelId = request.modelId;
        sessionForTurn.modelEnum = resolvedModel.modelEnum;
        sessionForTurn.lastUsedAt = Date.now();
        boundSession = sessionForTurn;
      }

      activeTurn = new TurnCoordinator({
        client: host.client,
        cascadeId: targetCascadeId,
        baselineStepCount,
        preToolPrefixKeys: incomingPrefixKeys,
        microSettleMs: this.#config.microSettleMs,
        cancelTimeoutMs: this.#config.cancelTimeoutMs,
      });

      if (sessionForTurn !== null) {
        sessionForTurn.activeTurn = activeTurn;
      }

      // Unconditionally bind McpBridge handler under activeTurnLock
      host.mcpBridge.setActiveToolCallHandler(activeTurn.handleToolCall, targetCascadeId);

      for await (const event of activeTurn.start({
        items: [{ text: payload.text }],
        ...(payload.media.length > 0 ? { media: payload.media } : {}),
        modelEnum: resolvedModel.modelEnum,
        signal: request.signal,
      })) {
        if (event.type === 'tool_use') {
          if (sessionForTurn !== null) {
            if (!this.#canParkSession(sessionForTurn, activeTurn)) {
              yield {
                type: 'error',
                error: new LgsvrError(
                  'canceled',
                  'Turn was invalidated before tool_use could be parked',
                  { retryable: false },
                ),
              };
              return;
            }
            this.#recordTurnEvent(outcome, event);
            this.#markSessionParked(sessionForTurn.sessionId);
            yield event;
            continue;
          }
          this.#recordTurnEvent(outcome, event);
          yield event;
          continue;
        }
        this.#recordTurnEvent(outcome, event);
        if (event.type === 'done') {
          if (
            sessionForTurn !== null &&
            !this.#disposed &&
            this.#sessions.get(sessionForTurn.sessionId) === sessionForTurn &&
            sessionForTurn.activeTurn === activeTurn
          ) {
            this.#finalizeSessionDone(sessionForTurn, incomingPrefixKeys, outcome);
          }
        } else if (event.type === 'error') {
          if (sessionForTurn !== null) {
            if (sessionForTurn.activeTurn === activeTurn) {
              sessionForTurn.activeTurn = null;
            }
            this.#unmarkSessionParked(sessionForTurn.sessionId);
          }
        }
        yield event;
      }
    } finally {
      host.mcpBridge.setActiveToolCallHandler(null);

      if (activeTurn !== null) {
        if (ephemeralCascadeId !== null) {
          // Ephemeral cascades cannot be resumed; cancel only if not already settled
          if (!outcome.settledDone) {
            await activeTurn.cancel();
          }
        } else if (!outcome.yieldedToolUse && !outcome.settledDone) {
          if (boundSession !== null && boundSession.activeTurn === activeTurn) {
            boundSession.activeTurn = null;
          }
          if (boundSession !== null) {
            this.#unmarkSessionParked(boundSession.sessionId);
          }
          void activeTurn.cancel();
        }
      }

      if (ephemeralCascadeId !== null && this.#client !== null) {
        void this.#client
          .deleteCascadeTrajectory({ cascadeId: ephemeralCascadeId })
          .catch(() => undefined);
      }

      releaseLock();
    }
  }

  async dispose(): Promise<void> {
    if (this.#disposePromise !== null) {
      return this.#disposePromise;
    }

    this.#disposed = true;
    this.#disposePromise = this.#performDispose();
    return this.#disposePromise;
  }

  // -------------------------------------------------------------------------
  // Internal: Host Startup, Crash Recovery & Disposal
  // -------------------------------------------------------------------------

  async #ensureStarted(signal?: AbortSignal): Promise<StartedHost> {
    if (this.#disposed) {
      throw new LgsvrError('failed_precondition', 'LgsvrRuntime has been disposed');
    }
    if (signal?.aborted) {
      throw new LgsvrError('canceled', 'Operation canceled', {
        retryable: false,
        cause: signal.reason,
      });
    }
    if (
      this.#serverHandle !== null &&
      this.#client !== null &&
      this.#mcpBridge !== null
    ) {
      return {
        serverHandle: this.#serverHandle,
        client: this.#client,
        mcpBridge: this.#mcpBridge,
      };
    }

    if (this.#startPromise === null) {
      this.#startPromise = this.#startHostInternal().finally(() => {
        this.#startPromise = null;
      });
    }

    const startPromise = this.#startPromise;
    if (!signal) {
      return startPromise;
    }

    return await new Promise<StartedHost>((resolve, reject) => {
      if (signal.aborted) {
        reject(
          new LgsvrError('canceled', 'Operation canceled', {
            retryable: false,
            cause: signal.reason,
          }),
        );
        return;
      }

      const onAbort = (): void => {
        reject(
          new LgsvrError('canceled', 'Operation canceled', {
            retryable: false,
            cause: signal.reason,
          }),
        );
      };

      signal.addEventListener('abort', onAbort, { once: true });
      startPromise.then(
        (host) => {
          signal.removeEventListener('abort', onAbort);
          resolve(host);
        },
        (err) => {
          signal.removeEventListener('abort', onAbort);
          reject(err);
        },
      );
    });
  }

  async #startHostInternal(): Promise<StartedHost> {
    const startAbort = new AbortController();
    this.#startAbortController = startAbort;

    try {
      if (this.#mcpBridge === null) {
        const createdBridge = await createMcpBridge({
          sseKeepaliveMs: this.#config.sseKeepaliveMs,
          maxBodyBytes: this.#config.maxMcpBodyBytes,
        });
        if (this.#disposed) {
          await createdBridge.close().catch(() => undefined);
          throw new LgsvrError('canceled', 'LgsvrRuntime disposed during startup', {
            retryable: false,
          });
        }
        this.#mcpBridge = createdBridge;
      }

      const mcpBridge = this.#mcpBridge;

      let serverHandle: ServerHandle;
      if (this.#testHost?.startServer !== undefined) {
        serverHandle = await this.#testHost.startServer(mcpBridge.url, mcpBridge.token);
      } else {
        serverHandle = await startLanguageServer({
          config: this.#config,
          mcpUrl: mcpBridge.url,
          mcpToken: mcpBridge.token,
          signal: startAbort.signal,
        });
      }

      if (this.#disposed) {
        await serverHandle.dispose().catch(() => undefined);
        const bridge = this.#mcpBridge;
        this.#mcpBridge = null;
        if (bridge !== null) {
          await bridge.close().catch(() => undefined);
        }
        throw new LgsvrError('canceled', 'LgsvrRuntime disposed during startup', {
          retryable: false,
        });
      }

      const client = new ConnectClient({
        baseUrl: serverHandle.baseUrl,
        csrfToken: serverHandle.csrfToken,
        unaryTimeoutMs: this.#config.unaryTimeoutMs,
        maxFrameBytes: this.#config.maxFrameBytes,
      });

      this.#serverHandle = serverHandle;
      this.#client = client;
      this.#lastAdvertisedToolsDigest = null;

      serverHandle.onExit((_code, _sig) => {
        this.#handleServerExit(serverHandle);
      });

      this.#ensureIdleSweepTimer();

      return { serverHandle, client, mcpBridge };
    } catch (err) {
      if (this.#disposed && this.#mcpBridge !== null) {
        const bridge = this.#mcpBridge;
        this.#mcpBridge = null;
        await bridge.close().catch(() => undefined);
      }
      throw err;
    } finally {
      if (this.#startAbortController === startAbort) {
        this.#startAbortController = null;
      }
    }
  }

  #handleServerExit(exitedHandle: ServerHandle): void {
    if (this.#disposed || this.#serverHandle !== exitedHandle) {
      return;
    }

    this.#serverHandle = null;
    this.#client = null;
    this.#lastAdvertisedToolsDigest = null;
    this.#catalogCache.invalidate();
    this.#mcpBridge?.setActiveToolCallHandler(null);

    // Cancel all active/parked turns and invalidate all cached cascadeIds
    const sessions = Array.from(this.#sessions.values());
    this.#sessions.clear();
    this.#parkedSessions.clear();
    this.#notifyParkedWaiters();

    for (const session of sessions) {
      const turn = session.activeTurn;
      session.activeTurn = null;
      session.cascadeId = '';
      session.dirty = true;
      session.lastStepCount = 0;
      session.turnAnchors = [];
      if (turn !== null) {
        void turn.cancel();
      }
    }
  }

  async #performDispose(): Promise<void> {
    if (this.#idleSweepTimer !== null) {
      clearInterval(this.#idleSweepTimer);
      this.#idleSweepTimer = null;
    }

    const disposeErr = new LgsvrError('canceled', 'LgsvrRuntime disposed', {
      retryable: false,
    });

    // Abort any in-flight host startup
    if (this.#startAbortController !== null) {
      this.#startAbortController.abort(disposeErr);
      this.#startAbortController = null;
    }

    // Reject all queued lock waiters
    const lockWaiters = this.#turnLockQueue.splice(0, this.#turnLockQueue.length);
    for (const waiter of lockWaiters) {
      if (waiter.signal && waiter.onAbort) {
        waiter.signal.removeEventListener('abort', waiter.onAbort);
      }
      waiter.reject(disposeErr);
    }

    // Reject all parked-zero waiters
    const parkedWaiters = Array.from(this.#parkedZeroWaiters);
    this.#parkedZeroWaiters.clear();
    for (const waiter of parkedWaiters) {
      if (waiter.signal && waiter.onAbort) {
        waiter.signal.removeEventListener('abort', waiter.onAbort);
      }
      waiter.reject(disposeErr);
    }

    // Cancel all active/parked turns
    const sessions = Array.from(this.#sessions.values());
    this.#sessions.clear();
    this.#parkedSessions.clear();

    this.#mcpBridge?.setActiveToolCallHandler(null);

    await Promise.all(
      sessions.map(async (session) => {
        const turn = session.activeTurn;
        session.activeTurn = null;
        if (turn !== null) {
          await turn.cancel().catch(() => undefined);
        }
      }),
    );

    const serverHandle = this.#serverHandle;
    const mcpBridge = this.#mcpBridge;
    this.#serverHandle = null;
    this.#client = null;
    this.#mcpBridge = null;
    this.#lastAdvertisedToolsDigest = null;
    this.#catalogCache.invalidate();

    if (serverHandle !== null) {
      await serverHandle.dispose().catch(() => undefined);
    }
    if (mcpBridge !== null) {
      await mcpBridge.close().catch(() => undefined);
    }
  }

  #ensureIdleSweepTimer(): void {
    if (this.#idleSweepTimer !== null || this.#disposed) {
      return;
    }
    const intervalMs = Math.min(
      IDLE_SWEEP_MAX_INTERVAL_MS,
      Math.max(IDLE_SWEEP_MIN_INTERVAL_MS, Math.floor(this.#config.idleSessionTtlMs / 2)),
    );
    this.#idleSweepTimer = setInterval(() => {
      void this.sweepIdleSessions().catch(() => undefined);
    }, intervalMs);
    this.#idleSweepTimer.unref();
  }

  // -------------------------------------------------------------------------
  // Internal: Single-Flight Lock & Tool Refresh Protection
  // -------------------------------------------------------------------------

  #acquireTurnLock(signal?: AbortSignal): Promise<() => void> {
    if (this.#disposed) {
      return Promise.reject(
        new LgsvrError('canceled', 'LgsvrRuntime disposed', { retryable: false }),
      );
    }
    if (signal?.aborted) {
      return Promise.reject(
        new LgsvrError('canceled', 'Turn canceled while waiting for activeTurnLock', {
          retryable: false,
          cause: signal.reason,
        }),
      );
    }

    const createRelease = (): (() => void) => {
      let released = false;
      return () => {
        if (released) {
          return;
        }
        released = true;
        const next = this.#turnLockQueue.shift();
        if (next !== undefined) {
          if (next.signal && next.onAbort) {
            next.signal.removeEventListener('abort', next.onAbort);
          }
          next.resolve();
        } else {
          this.#turnLockHeld = false;
        }
      };
    };

    if (!this.#turnLockHeld) {
      this.#turnLockHeld = true;
      return Promise.resolve(createRelease());
    }

    return new Promise<() => void>((resolve, reject) => {
      const waiter: LockWaiter = {
        resolve: () => resolve(createRelease()),
        reject,
        signal,
      };

      if (signal) {
        const onAbort = (): void => {
          const idx = this.#turnLockQueue.indexOf(waiter);
          if (idx !== -1) {
            this.#turnLockQueue.splice(idx, 1);
          }
          reject(
            new LgsvrError('canceled', 'Turn canceled while waiting for activeTurnLock', {
              retryable: false,
              cause: signal.reason,
            }),
          );
        };
        waiter.onAbort = onAbort;
        signal.addEventListener('abort', onAbort, { once: true });
      }

      this.#turnLockQueue.push(waiter);
    });
  }

  #canParkSession(session: CascadeSession, turn: ActiveTurnHandle): boolean {
    return (
      !this.#disposed &&
      this.#sessions.get(session.sessionId) === session &&
      session.activeTurn === turn &&
      turn.parkedCallCount > 0
    );
  }

  #markSessionParked(sessionId: string): void {
    this.#parkedSessions.add(sessionId);
  }

  #unmarkSessionParked(sessionId: string): void {
    if (this.#parkedSessions.delete(sessionId)) {
      this.#notifyParkedWaiters();
    }
  }

  #notifyParkedWaiters(): void {
    if (this.#parkedSessions.size !== 0 || this.#parkedZeroWaiters.size === 0) {
      return;
    }
    const waiters = Array.from(this.#parkedZeroWaiters);
    this.#parkedZeroWaiters.clear();
    for (const waiter of waiters) {
      if (waiter.signal && waiter.onAbort) {
        waiter.signal.removeEventListener('abort', waiter.onAbort);
      }
      waiter.resolve();
    }
  }

  #waitForZeroParkedSessions(signal?: AbortSignal): Promise<void> {
    if (this.#parkedSessions.size === 0) {
      return Promise.resolve();
    }
    if (this.#disposed) {
      return Promise.reject(
        new LgsvrError('canceled', 'LgsvrRuntime disposed', { retryable: false }),
      );
    }
    if (signal?.aborted) {
      return Promise.reject(
        new LgsvrError('canceled', 'Turn canceled while waiting for parked sessions to drain', {
          retryable: false,
          cause: signal.reason,
        }),
      );
    }

    return new Promise<void>((resolve, reject) => {
      const waiter: ParkedZeroWaiter = {
        resolve,
        reject,
        signal,
      };

      if (signal) {
        const onAbort = (): void => {
          this.#parkedZeroWaiters.delete(waiter);
          reject(
            new LgsvrError('canceled', 'Turn canceled while waiting for parked sessions to drain', {
              retryable: false,
              cause: signal.reason,
            }),
          );
        };
        waiter.onAbort = onAbort;
        signal.addEventListener('abort', onAbort, { once: true });
      }

      this.#parkedZeroWaiters.add(waiter);
    });
  }

  async #acquireLockAndSyncTools(
    tools: readonly PiToolDef[],
    toolsDigest: string,
    signal?: AbortSignal,
  ): Promise<{ releaseLock: () => void; host: StartedHost }> {
    while (true) {
      if (this.#disposed) {
        throw new LgsvrError('failed_precondition', 'LgsvrRuntime has been disposed');
      }
      if (signal?.aborted) {
        throw new LgsvrError('canceled', 'Turn canceled', {
          retryable: false,
          cause: signal.reason,
        });
      }

      const needsRefresh = toolsDigest !== this.#lastAdvertisedToolsDigest;
      if (needsRefresh && this.#parkedSessions.size > 0) {
        await this.#waitForZeroParkedSessions(signal);
        continue;
      }

      const releaseLock = await this.#acquireTurnLock(signal);

      // Re-check inside activeTurnLock (TOCTOU protection)
      const stillNeedsRefresh = toolsDigest !== this.#lastAdvertisedToolsDigest;
      if (stillNeedsRefresh && this.#parkedSessions.size > 0) {
        releaseLock();
        continue;
      }

      try {
        const host = await this.#ensureStarted(signal);
        if (toolsDigest !== this.#lastAdvertisedToolsDigest) {
          host.mcpBridge.setTools(tools);
          await host.client.refreshMcpServers({}, { signal });
          this.#lastAdvertisedToolsDigest = toolsDigest;
        }
        return { releaseLock, host };
      } catch (err) {
        releaseLock();
        throw toLgsvrError(err);
      }
    }
  }

  // -------------------------------------------------------------------------
  // Internal: Model Resolution, Session Helpers & Turn Recording
  // -------------------------------------------------------------------------

  async #resolveModel(
    client: ConnectClient,
    modelId: string,
    signal?: AbortSignal,
  ): Promise<CatalogModel> {
    if (this.#catalogCache.peek() === null) {
      try {
        await this.#catalogCache.get(client, { signal });
      } catch {
        // Fall back to static/raw model mapping if GetAvailableModels is unavailable
      }
    }

    const found = this.#catalogCache.findModel(modelId);
    if (found !== undefined) {
      return found;
    }

    const fallback = getFallbackCatalogModels().find(
      (m) => m.id === modelId || m.modelEnum === modelId,
    );
    if (fallback !== undefined) {
      return fallback;
    }

    return {
      id: modelId,
      modelEnum: modelId,
      name: modelId,
      contextWindow: 1_000_000,
      maxOutputTokens: 65_536,
      supportsImages: true,
      supportsThinking: true,
    };
  }

  #assertImageSupport(model: CatalogModel, media: readonly CascadeMediaItem[]): void {
    if (media.length > 0 && !model.supportsImages) {
      throw new LgsvrError(
        'invalid_argument',
        `Model "${model.id}" does not support image inputs`,
      );
    }
  }

  #recordTurnEvent(outcome: TurnExecutionOutcome, event: TurnEvent): void {
    switch (event.type) {
      case 'text_delta':
        outcome.accumulatedText += event.delta;
        break;
      case 'thinking_delta':
        outcome.accumulatedThinking += event.delta;
        break;
      case 'tool_use':
        outcome.yieldedToolUse = true;
        break;
      case 'done':
        outcome.settledDone = true;
        outcome.finalStepCount = event.finalStepCount;
        break;
      case 'error':
        break;
    }
  }

  #finalizeSessionDone(
    session: CascadeSession,
    incomingPrefixKeys: readonly string[],
    outcome: TurnExecutionOutcome,
  ): void {
    session.activeTurn = null;
    session.dirty = false;
    session.lastStepCount = outcome.finalStepCount;
    session.lastUsedAt = Date.now();
    this.#unmarkSessionParked(session.sessionId);

    const finalAssistantMsg: NormalizedAssistantMessage = {
      role: 'assistant',
      text: outcome.accumulatedText,
      thinking: outcome.accumulatedThinking,
      toolCalls: [],
    };
    const anchorPrefixKeys = [
      ...incomingPrefixKeys,
      hashNormalizedMessage(finalAssistantMsg),
    ];

    session.turnAnchors.push({
      prefixKeys: anchorPrefixKeys,
      stepCount: outcome.finalStepCount,
    });
  }

  async #teardownSession(session: CascadeSession): Promise<void> {
    const turn = session.activeTurn;
    session.activeTurn = null;
    this.#unmarkSessionParked(session.sessionId);

    if (turn !== null) {
      await turn.cancel().catch(() => undefined);
    }

    if (session.cascadeId.length > 0 && this.#client !== null) {
      const cascadeId = session.cascadeId;
      session.cascadeId = '';
      await this.#client
        .deleteCascadeTrajectory({ cascadeId })
        .catch(() => undefined);
    }
  }

  async #ensureSessionCapacity(incomingSessionId: string): Promise<void> {
    if (this.#sessions.has(incomingSessionId)) {
      return;
    }
    const maxSessions = Math.max(1, this.#config.maxLiveSessions);
    while (this.#sessions.size >= maxSessions) {
      let victim: CascadeSession | null = null;
      // Prefer evicting the oldest session without an active turn
      for (const candidate of this.#sessions.values()) {
        if (candidate.activeTurn !== null) {
          continue;
        }
        if (victim === null || candidate.lastUsedAt < victim.lastUsedAt) {
          victim = candidate;
        }
      }
      // If every session has an active turn, evict the oldest overall
      if (victim === null) {
        for (const candidate of this.#sessions.values()) {
          if (victim === null || candidate.lastUsedAt < victim.lastUsedAt) {
            victim = candidate;
          }
        }
      }
      if (victim === null) {
        break;
      }
      this.#sessions.delete(victim.sessionId);
      await this.#teardownSession(victim);
    }
  }
}

export function createLgsvrRuntime(
  config?: LgsvrConfigInput,
  testHost?: TestHostOverrides,
): LgsvrRuntime {
  return new LgsvrRuntime(config, testHost);
}
