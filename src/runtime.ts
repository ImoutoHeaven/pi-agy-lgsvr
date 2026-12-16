/// <reference types="node" />

/**
 * L3 Multi-session Cascade runtime, per-session concurrency locks, dynamic
 * `call_tool` + `<harness_tool_update>` tool routing, Cascade XML
 * framing, durable `sessions.json` persistence, and 6-step pure-RPC recovery
 * (Spec §3.6, §3.7).
 *
 * Strictly L3: depends only on L0 (`./types.ts`), L1 (`./connect-client.ts`,
 * `./doorstop.ts`, `./mcp-bridge.ts`), L2 (`./server-process.ts`, `./catalog.ts`,
 * `./turn-coordinator.ts`), and Node built-in modules.
 */

import { createHash } from 'node:crypto';
import {
  chmodSync,
  existsSync,
  lstatSync,
  mkdirSync,
  readFileSync,
  renameSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs';
import { join, resolve } from 'node:path';
import {
  formatQuotaReport,
  formatQuotaStatusPill,
  MAX_MODEL_CATALOG_DISK_BYTES,
  ModelCatalogCache,
  normalizeThinkingLevel,
  parsePersistedModelCatalog,
  serializeModelCatalogForDisk,
} from './catalog.ts';
import type { QuotaDisplayMode } from './catalog.ts';
import {
  ConnectClient,
  fetchAllTrajectorySteps,
  fetchTrajectoryStepsFrom,
} from './connect-client.ts';
import { assertNoSymlinkAncestors } from './doorstop.ts';
import { createMcpBridge } from './mcp-bridge.ts';
import {
  enumerateSiblingSlotDirs,
  isSafeCascadeId,
  removeTrajectoryDb,
  resolveCandidateIsolatedHome,
  stageAndCommitTrajectoryDb,
  startLanguageServer,
  withIdleSlotLock,
} from './server-process.ts';
import { stableCanonicalJson, TurnCoordinator } from './turn-coordinator.ts';
import type { TurnCoordinatorClient } from './turn-coordinator.ts';
import {
  getEnvCaseInsensitive,
  isPlainRecord,
  LgsvrError,
  redactSecrets,
  reportError,
  resolveConfig,
  THINKING_LEVEL_ORDER,
} from './types.ts';
import type {
  ActiveTurnHandle,
  CancelTurnResult,
  CascadeMediaItem,
  CascadeSession,
  CatalogModel,
  CortexStep,
  LgsvrConfig,
  LgsvrConfigInput,
  McpBridge,
  McpToolCallHandler,
  McpToolContentItem,
  McpToolResult,
  NormalizedAssistantMessage,
  NormalizedMessage,
  NormalizedToolResultMessage,
  NormalizedUserMessage,
  PiToolDef,
  QueuedCascadeUserMessage,
  RuntimeTurnRequest,
  ServerHandle,
  TestHostOverrides,
  ThinkingLevelName,
  TurnAnchor,
  TurnEvent,
  TurnToolCall,
  TurnUsage,
} from './types.ts';

export type { QuotaDisplayMode };

const IDLE_SWEEP_MIN_INTERVAL_MS = 10_000;
const IDLE_SWEEP_MAX_INTERVAL_MS = 60_000;
const MAX_PERSISTED_SESSIONS = 256;
const RENAME_MAX_RETRIES = 3;

const MAX_REPLAY_IMAGES = 32;
const MAX_REPLAY_IMAGE_BYTES = 20 * 1024 * 1024;

const SYNTHETIC_CALL_TOOL_NAME = 'call_tool';

const SYNTHETIC_CALL_TOOL_DEF: PiToolDef = {
  name: SYNTHETIC_CALL_TOOL_NAME,
  description:
    'Invoke a dynamic or schema-updated tool declared in <harness_tool_update> by name and arguments object.',
  inputSchema: {
    type: 'object',
    properties: {
      name: { type: 'string', description: 'Target tool name.' },
      arguments: {
        type: 'object',
        description: 'JSON object of arguments for the target tool.',
      },
    },
    required: ['name'],
  },
};

const CONTINUE_PROMPT =
  'Continue exactly where your previous output stopped. Do not repeat any earlier text.';

const CALL_TOOL_ROUTING_INSTRUCTION = `If a tool listed in <harness_tool_update> is absent from your direct tool declarations or marked stale, invoke it via ${SYNTHETIC_CALL_TOOL_NAME} with {"name": "<tool_name>", "arguments": { ... }}. Entries inside the conversation_history block are past records only; never imitate their bracketed syntax—use ${SYNTHETIC_CALL_TOOL_NAME} for any new tool call.`;

const BOUNDARY_TAG_RE = /<(\/?(?:conversation_history|system_update|harness_tool_update)\b)/gi;

const HISTORY_PROSE_MARKER_RE =
  /^(?=\[(?:Prior action |Outcome of prior action |End of outcome |Tool calls:))/gm;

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
  activeTurnCount: number;
  cachedModelCount: number;
  sessions: RuntimeSessionStatus[];
}

export interface RuntimeQuotaResult {
  models: CatalogModel[];
  summary: string;
  level: 'info' | 'warning' | 'error';
}

interface MutexWaiter {
  resolve: () => void;
  reject: (err: LgsvrError) => void;
  signal?: AbortSignal;
  onAbort?: () => void;
}

interface SessionLockQueue {
  locked: boolean;
  waiters: MutexWaiter[];
}

interface StartedHost {
  serverHandle: ServerHandle;
  client: ConnectClient;
  mcpBridge: McpBridge;
}

interface TurnLease {
  releaseActive(): void;
  transferToParked(sessionId: string): void;
}

interface TurnExecutionOutcome {
  yieldedToolUse: boolean;
  settledDone: boolean;
  usedContinuation: boolean;
  sawNonCancelError: boolean;
  finalStepCount: number;
  finalMetaCount: number;
  accumulatedText: string;
  accumulatedThinking: string;
}

type CancelAnchorOrigin = 'initial_turn' | 'step1_resume' | 'step0_parked';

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

interface ToolDeltaResult {
  deltaText: string;
  nextKnown: Map<string, string>;
  nextRouted: Set<string>;
}

interface PersistedCascadeSession {
  sessionId: string;
  cascadeId: string;
  modelId: string;
  modelEnum: string;
  dirty: boolean;
  lastStepCount: number;
  lastMetaCount: number;
  turnAnchors: TurnAnchor[];
  advertisedToolDigests: Record<string, string>;
  advertisedToolSchemaDigests: Record<string, string>;
  knownTools: Record<string, string>;
  routedViaCallTool: string[];
  lastUsedAt: number;
  ownerSessionId?: string;
}

interface PersistedSessionsFile {
  version: 1;
  sessions: PersistedCascadeSession[];
}

function makeArchivedBranchKey(cascadeId: string): string {
  return `branch:${cascadeId}`;
}

function samePath(a: string, b: string): boolean {
  const resolvedA = resolve(a);
  const resolvedB = resolve(b);
  return process.platform === 'win32'
    ? resolvedA.toLowerCase() === resolvedB.toLowerCase()
    : resolvedA === resolvedB;
}

function sanitizeLastUsedAt(value: unknown): number {
  return typeof value === 'number' && Number.isFinite(value) && value >= 0 ? value : 0;
}

function verifiedCascadeKey(sessionId: string, cascadeId: string): string {
  return `${sessionId}\0${cascadeId}`;
}

function parsePersistedSessionEntries(rawText: string): PersistedCascadeSession[] | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(rawText.replace(/^\uFEFF/, ''));
  } catch {
    return null;
  }
  if (!isPlainRecord(parsed) || parsed['version'] !== 1 || !Array.isArray(parsed['sessions'])) {
    return null;
  }
  const entries: PersistedCascadeSession[] = [];
  for (const raw of parsed['sessions']) {
    if (
      isPlainRecord(raw) &&
      typeof raw['sessionId'] === 'string' &&
      raw['sessionId'].length > 0 &&
      typeof raw['cascadeId'] === 'string' &&
      isSafeCascadeId(raw['cascadeId']) &&
      typeof raw['modelId'] === 'string' &&
      typeof raw['modelEnum'] === 'string'
    ) {
      const rawOwner = raw['ownerSessionId'];
      const validOwnerSessionId =
        typeof rawOwner === 'string' &&
        rawOwner.trim().length > 0 &&
        rawOwner !== raw['sessionId']
          ? rawOwner
          : undefined;
      const sanitized: PersistedCascadeSession = {
        ...(raw as unknown as PersistedCascadeSession),
        lastUsedAt: sanitizeLastUsedAt(raw['lastUsedAt']),
      };
      if (validOwnerSessionId !== undefined) {
        sanitized.ownerSessionId = validOwnerSessionId;
      } else {
        delete sanitized.ownerSessionId;
      }
      entries.push(sanitized);
    }
  }
  return entries;
}

function sha256Hex(input: string): string {
  return createHash('sha256').update(input, 'utf8').digest('hex');
}

function resolveModelEnumForRequest(
  model: CatalogModel,
  requestedModelId: string,
  reasoningEffort?: ThinkingLevelName,
): string {
  if (reasoningEffort !== undefined && model.effortVariants !== undefined) {
    const exact = model.effortVariants[reasoningEffort];
    if (exact !== undefined) {
      return exact;
    }
    const requestedRank = THINKING_LEVEL_ORDER.indexOf(reasoningEffort);
    if (requestedRank !== -1) {
      let bestEnum: string | undefined;
      let bestDist = Number.POSITIVE_INFINITY;
      let bestRank = -1;
      for (let rank = 0; rank < THINKING_LEVEL_ORDER.length; rank++) {
        const tier = THINKING_LEVEL_ORDER[rank]!;
        const candidateEnum = model.effortVariants[tier];
        if (candidateEnum === undefined) {
          continue;
        }
        const dist = Math.abs(rank - requestedRank);
        if (dist < bestDist || (dist === bestDist && rank > bestRank)) {
          bestDist = dist;
          bestRank = rank;
          bestEnum = candidateEnum;
        }
      }
      if (bestEnum !== undefined) {
        return bestEnum;
      }
    }
  }
  const rawVariant = model.rawVariantsById?.[requestedModelId];
  if (reasoningEffort === undefined && rawVariant !== undefined) {
    return rawVariant.modelEnum;
  }
  return model.modelEnum;
}

function computeSingleToolDigest(tool: PiToolDef): string {
  return sha256Hex(
    stableCanonicalJson({
      name: tool.name,
      description: tool.description ?? '',
      inputSchema: tool.inputSchema,
    }),
  );
}

function computeSingleToolSchemaDigest(tool: PiToolDef): string {
  return sha256Hex(stableCanonicalJson(tool.inputSchema));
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

function composeNativeSystemPrompt(systemPrompt: string): string {
  const trimmed = systemPrompt.trim();
  return trimmed.length > 0
    ? `${trimmed}\n\n${CALL_TOOL_ROUTING_INSTRUCTION}`
    : CALL_TOOL_ROUTING_INSTRUCTION;
}

/**
 * Escapes L3 Cascade XML boundary tags (`<conversation_history>`, `<system_update>`,
 * `<harness_tool_update>`) case-insensitively (`<` -> `&lt;`).
 */
export function escapeHarnessBoundaryTags(text: string): string {
  return text.replace(BOUNDARY_TAG_RE, '&lt;$1');
}

function escapeHistoryProseText(text: string): string {
  return escapeHarnessBoundaryTags(text).replace(HISTORY_PROSE_MARKER_RE, '\u200B');
}

function validateAndCloneTools(tools: readonly PiToolDef[]): PiToolDef[] {
  const cloned: PiToolDef[] = [];
  for (const tool of tools) {
    if (!tool || typeof tool.name !== 'string' || tool.name.trim().length === 0) {
      throw new LgsvrError('invalid_argument', 'Tool definition requires a non-empty name', {
        retryable: false,
      });
    }
    if (tool.name === SYNTHETIC_CALL_TOOL_NAME) {
      throw new LgsvrError(
        'invalid_argument',
        `Tool name "${SYNTHETIC_CALL_TOOL_NAME}" is reserved by LgsvrRuntime`,
        { retryable: false },
      );
    }
    if (!isPlainRecord(tool.inputSchema)) {
      throw new LgsvrError(
        'invalid_argument',
        `Tool "${tool.name}" inputSchema must be a plain JSON object`,
        { retryable: false },
      );
    }

    let clonedSchema: Record<string, unknown>;
    try {
      const parsed: unknown = JSON.parse(JSON.stringify(tool.inputSchema));
      if (!isPlainRecord(parsed)) {
        throw new Error('inputSchema must serialize to a JSON object');
      }
      clonedSchema = parsed;
    } catch (err) {
      throw new LgsvrError(
        'invalid_argument',
        `Tool "${tool.name}" has non-serializable inputSchema`,
        { retryable: false, cause: err },
      );
    }

    cloned.push({
      name: tool.name,
      ...(tool.description !== undefined ? { description: tool.description } : {}),
      inputSchema: clonedSchema,
    });
  }
  return cloned;
}

function buildAllowedToolsMap(tools: readonly PiToolDef[]): Map<string, PiToolDef> {
  const map = new Map<string, PiToolDef>();
  for (const tool of tools) {
    map.set(tool.name, tool);
  }
  return map;
}

function consumeToolDelta(
  session: Pick<
    CascadeSession,
    'advertisedToolDigests' | 'advertisedToolSchemaDigests' | 'knownTools' | 'routedViaCallTool'
  >,
  tools: readonly PiToolDef[],
): ToolDeltaResult {
  const nextKnown = new Map(session.knownTools);
  const nextRouted = new Set(session.routedViaCallTool);
  const lines: string[] = [];
  const activeNames = new Set<string>();

  for (const tool of tools) {
    activeNames.add(tool.name);
    const fullHash = computeSingleToolDigest(tool);
    const schemaHash = computeSingleToolSchemaDigest(tool);
    const needsCallTool = session.advertisedToolSchemaDigests.get(tool.name) !== schemaHash;

    if (nextKnown.get(tool.name) === fullHash && needsCallTool === nextRouted.has(tool.name)) {
      continue;
    }

    nextKnown.set(tool.name, fullHash);

    if (session.advertisedToolDigests.get(tool.name) === fullHash) {
      nextRouted.delete(tool.name);
      lines.push(`[tool restored — invoke ${tool.name} directly]`);
    } else if (session.advertisedToolSchemaDigests.get(tool.name) === schemaHash) {
      nextRouted.delete(tool.name);
      const payload = JSON.stringify({
        name: tool.name,
        description: tool.description ?? '',
      });
      lines.push(
        `[tool description updated — direct ${tool.name} schema is current; invoke ${tool.name} directly]: ${payload}`,
      );
    } else {
      nextRouted.add(tool.name);
      const payload = JSON.stringify({
        name: tool.name,
        description: tool.description ?? '',
        parameters: tool.inputSchema,
      });
      if (!session.advertisedToolDigests.has(tool.name)) {
        lines.push(
          `[tool available via ${SYNTHETIC_CALL_TOOL_NAME} — invoke ${SYNTHETIC_CALL_TOOL_NAME} with {"name":"${tool.name}","arguments":{...}}]: ${payload}`,
        );
      } else {
        lines.push(
          `[tool schema updated — direct ${tool.name} is stale; invoke via ${SYNTHETIC_CALL_TOOL_NAME} with {"name":"${tool.name}","arguments":{...}}]: ${payload}`,
        );
      }
    }
  }

  const disabledNames = new Set<string>();
  for (const [name, state] of nextKnown.entries()) {
    if (state !== 'disabled' && !activeNames.has(name)) {
      disabledNames.add(name);
    }
  }
  for (const name of session.advertisedToolDigests.keys()) {
    if (!nextKnown.has(name) && !activeNames.has(name)) {
      disabledNames.add(name);
    }
  }

  for (const name of disabledNames) {
    nextKnown.set(name, 'disabled');
    nextRouted.delete(name);
    lines.push(`[tool disabled: ${name}]`);
  }

  return {
    deltaText: lines.join('\n'),
    nextKnown,
    nextRouted,
  };
}

function createCascadeMcpHandler(
  session: CascadeSession,
  activeTurn: ActiveTurnHandle,
): McpToolCallHandler {
  return async (rawName, rawArgs, signal) => {
    const safeRawArgs = isPlainRecord(rawArgs) ? rawArgs : {};

    if (rawName === SYNTHETIC_CALL_TOOL_NAME) {
      if (!isPlainRecord(rawArgs)) {
        activeTurn.noteShortCircuitedToolCall(rawName, safeRawArgs);
        return {
          content: [
            {
              type: 'text',
              text: `Invalid ${SYNTHETIC_CALL_TOOL_NAME} arguments: expected a JSON object.`,
            },
          ],
          isError: true,
        };
      }

      const targetName = rawArgs['name'];
      const targetArgs = rawArgs['arguments'];

      if (
        typeof targetName !== 'string' ||
        targetName.length === 0 ||
        targetName === SYNTHETIC_CALL_TOOL_NAME
      ) {
        activeTurn.noteShortCircuitedToolCall(rawName, safeRawArgs);
        return {
          content: [
            {
              type: 'text',
              text: `Invalid ${SYNTHETIC_CALL_TOOL_NAME} invocation: "name" must name a valid target tool.`,
            },
          ],
          isError: true,
        };
      }

      if (targetArgs !== undefined && !isPlainRecord(targetArgs)) {
        activeTurn.noteShortCircuitedToolCall(rawName, safeRawArgs);
        return {
          content: [
            {
              type: 'text',
              text: `Invalid ${SYNTHETIC_CALL_TOOL_NAME} "arguments" for tool "${targetName}": expected a JSON object.`,
            },
          ],
          isError: true,
        };
      }

      if (!session.allowedTools.has(targetName)) {
        activeTurn.noteShortCircuitedToolCall(rawName, safeRawArgs);
        return {
          content: [
            {
              type: 'text',
              text: `Tool "${targetName}" is disabled or not permitted in this turn.`,
            },
          ],
          isError: true,
        };
      }

      return activeTurn.handleToolCall(rawName, rawArgs, signal);
    }

    if (!session.allowedTools.has(rawName)) {
      activeTurn.noteShortCircuitedToolCall(rawName, safeRawArgs);
      return {
        content: [
          {
            type: 'text',
            text: `Tool "${rawName}" is disabled or not permitted in this turn.`,
          },
        ],
        isError: true,
      };
    }

    return activeTurn.handleToolCall(rawName, safeRawArgs, signal);
  };
}

function unwrapYieldedToolCalls(rawCalls: readonly TurnToolCall[]): TurnToolCall[] {
  return rawCalls.map((tc) => {
    if (tc.name !== SYNTHETIC_CALL_TOOL_NAME) {
      return tc;
    }
    const targetName = tc.arguments['name'] as string;
    const rawInner = tc.arguments['arguments'];
    const innerArgs = isPlainRecord(rawInner) ? rawInner : {};
    return {
      id: tc.id,
      name: targetName,
      arguments: innerArgs,
    };
  });
}

function hashNormalizedMessage(message: NormalizedMessage): string {
  switch (message.role) {
    case 'user':
      return sha256Hex(
        stableCanonicalJson({
          role: 'user',
          systemUpdate: Boolean(message.systemUpdate),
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

function computePrefixKeys(params: {
  systemPrompt: string;
  messages: readonly NormalizedMessage[];
}): string[] {
  const entry0 = sha256Hex(
    stableCanonicalJson({
      promptChannel: 'append_prompt_sections',
      systemPrompt: composeNativeSystemPrompt(params.systemPrompt),
    }),
  );
  const keys: string[] = [entry0];
  for (const msg of params.messages) {
    keys.push(hashNormalizedMessage(msg));
  }
  return keys;
}

function areStringArraysEqual(a: readonly string[], b: readonly string[]): boolean {
  if (a.length !== b.length) {
    return false;
  }
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) {
      return false;
    }
  }
  return true;
}

function isStrictPrefix(prefix: readonly string[], full: readonly string[]): boolean {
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

function splitPriorAndTrailingUsers(messages: readonly NormalizedMessage[]): {
  priorMessages: NormalizedMessage[];
  trailingUsers: NormalizedUserMessage[];
} {
  let tailStart = messages.length;
  while (tailStart > 0 && messages[tailStart - 1]?.role === 'user') {
    tailStart -= 1;
  }
  return {
    priorMessages: messages.slice(0, tailStart),
    trailingUsers: messages.slice(tailStart) as NormalizedUserMessage[],
  };
}

function assertNonEmptyTurnDelta(
  priorMessages: readonly NormalizedMessage[],
  trailingUsers: readonly NormalizedUserMessage[],
): void {
  if (priorMessages.length > 0) {
    return;
  }
  for (const msg of trailingUsers) {
    if (msg.text.trim().length > 0 || msg.images.length > 0) {
      return;
    }
  }
  throw new LgsvrError(
    'invalid_argument',
    'Turn delta contains neither non-empty user/system text, media, nor prior conversation history',
    { retryable: false },
  );
}

function estimateBase64DecodedBytes(base64: string): number {
  return Math.floor(base64.length * 3 / 4);
}

function renderConversationHistoryWithImages(
  priorMessages: readonly NormalizedMessage[],
  supportsImages: boolean,
): { historyXml: string; historicalMedia: CascadeMediaItem[] } {
  const occurrences: CascadeMediaItem[] = [];
  for (const msg of priorMessages) {
    if (msg.role === 'user') {
      for (const img of msg.images) {
        occurrences.push({ mimeType: img.mimeType, inlineData: img.inlineData });
      }
    } else if (msg.role === 'toolResult') {
      for (const item of msg.content) {
        if (item.type === 'image') {
          occurrences.push({ mimeType: item.mimeType, inlineData: item.data });
        }
      }
    }
  }

  const selectedOccurrenceIndices = new Set<number>();
  if (supportsImages && occurrences.length > 0) {
    let selectedCount = 0;
    let totalBytes = 0;
    for (let idx = occurrences.length - 1; idx >= 0; idx--) {
      const occ = occurrences[idx]!;
      const bytes = estimateBase64DecodedBytes(occ.inlineData);
      if (selectedCount >= MAX_REPLAY_IMAGES || totalBytes + bytes > MAX_REPLAY_IMAGE_BYTES) {
        break;
      }
      selectedOccurrenceIndices.add(idx);
      selectedCount += 1;
      totalBytes += bytes;
    }
  }

  const historicalMedia: CascadeMediaItem[] = [];
  const tagByOccurrence: string[] = [];
  for (let idx = 0; idx < occurrences.length; idx++) {
    const occ = occurrences[idx]!;
    if (!supportsImages) {
      tagByOccurrence.push('[image omitted: model does not support images]');
    } else if (selectedOccurrenceIndices.has(idx)) {
      historicalMedia.push(occ);
      tagByOccurrence.push(
        `[attached image #${historicalMedia.length}: ${escapeHarnessBoundaryTags(occ.mimeType)}]`,
      );
    } else {
      tagByOccurrence.push(
        `[historical image omitted (budget cap): ${escapeHarnessBoundaryTags(occ.mimeType)}]`,
      );
    }
  }

  let occCursor = 0;
  const nextImageTag = (): string => tagByOccurrence[occCursor++] ?? '[image omitted]';

  const actionNumberByToolCallId = new Map<string, number>();
  let nextActionNumber = 1;
  const sections: string[] = [];
  for (const msg of priorMessages) {
    switch (msg.role) {
      case 'user': {
        const escaped = escapeHistoryProseText(msg.text);
        const imgTags = msg.images.map(() => nextImageTag()).join(' ');
        if (msg.systemUpdate) {
          if (escaped.trim().length > 0) {
            sections.push(`System: ${escaped}`);
          }
        } else {
          const combined = [escaped, imgTags].filter((part) => part.length > 0).join(' ');
          if (combined.trim().length > 0) {
            sections.push(`User: ${combined}`.trim());
          }
        }
        break;
      }
      case 'assistant': {
        const parts: string[] = [];
        if (msg.text.length > 0) {
          parts.push(escapeHistoryProseText(msg.text));
        }
        for (const tc of msg.toolCalls) {
          const actionNum = nextActionNumber++;
          actionNumberByToolCallId.set(tc.id, actionNum);
          const safeName = escapeHarnessBoundaryTags(tc.name);
          const safeArgs = escapeHarnessBoundaryTags(stableCanonicalJson(tc.arguments));
          parts.push(`[Prior action #${actionNum}: called ${safeName} with ${safeArgs}]`);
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
            contentParts.push(escapeHistoryProseText(item.text));
          } else {
            contentParts.push(nextImageTag());
          }
        }
        const statusWord = msg.isError ? 'failed' : 'succeeded';
        const safeName = escapeHarnessBoundaryTags(msg.toolName);
        const body = contentParts.join('\n');
        const actionNum = actionNumberByToolCallId.get(msg.toolCallId);
        if (actionNum !== undefined) {
          sections.push(
            `[Outcome of prior action #${actionNum} (${safeName}, ${statusWord}):]\n${body}\n[End of outcome #${actionNum}]`,
          );
        } else {
          sections.push(
            `[Outcome of prior action (${safeName}, ${statusWord}):]\n${body}\n[End of outcome]`,
          );
        }
        break;
      }
    }
  }

  return {
    historyXml:
      sections.length > 0
        ? `<conversation_history>\n${sections.join('\n\n')}\n</conversation_history>`
        : '',
    historicalMedia,
  };
}

const IMAGE_ONLY_PLACEHOLDER = '[Attached image(s)]';

function formatSystemUpdateBlock(text: string): string {
  return `<system_update>\n${escapeHarnessBoundaryTags(text)}\n</system_update>`;
}

function formatHarnessToolUpdateBlock(text: string): string {
  return `<harness_tool_update>\n${escapeHarnessBoundaryTags(text)}\n</harness_tool_update>`;
}

function formatTrailingUsers(trailingUsers: readonly NormalizedUserMessage[]): {
  trailingText: string;
  trailingMedia: CascadeMediaItem[];
} {
  const blocks: string[] = [];
  const trailingMedia: CascadeMediaItem[] = [];

  for (const msg of trailingUsers) {
    if (msg.systemUpdate) {
      if (msg.text.trim().length > 0) {
        blocks.push(formatSystemUpdateBlock(msg.text));
      }
    } else if (msg.text.length > 0) {
      blocks.push(escapeHarnessBoundaryTags(msg.text));
    }
    for (const img of msg.images) {
      trailingMedia.push({ mimeType: img.mimeType, inlineData: img.inlineData });
    }
  }

  return {
    trailingText: blocks.join('\n\n'),
    trailingMedia,
  };
}

function buildOutgoingTurnPayload(params: {
  toolDeltaText: string;
  deltaMessages: readonly NormalizedMessage[];
  resolvedModel: CatalogModel;
}): { text: string; media: CascadeMediaItem[] } {
  const { priorMessages, trailingUsers } = splitPriorAndTrailingUsers(params.deltaMessages);
  assertNonEmptyTurnDelta(priorMessages, trailingUsers);

  const { trailingText: rawTrailingText, trailingMedia } = formatTrailingUsers(trailingUsers);
  if (trailingMedia.length > 0 && !params.resolvedModel.supportsImages) {
    throw new LgsvrError(
      'invalid_argument',
      `Model "${params.resolvedModel.id}" does not support image inputs`,
      { retryable: false },
    );
  }

  const chunks: string[] = [];

  if (params.toolDeltaText.length > 0) {
    chunks.push(formatHarnessToolUpdateBlock(params.toolDeltaText));
  }

  let historicalMedia: CascadeMediaItem[] = [];
  let hasHistoryXml = false;
  if (priorMessages.length > 0) {
    const rendered = renderConversationHistoryWithImages(
      priorMessages,
      params.resolvedModel.supportsImages,
    );
    if (rendered.historyXml.length > 0) {
      chunks.push(rendered.historyXml);
      hasHistoryXml = true;
    }
    historicalMedia = rendered.historicalMedia;
  }

  let finalTrailingText = rawTrailingText;
  if (finalTrailingText.length === 0 && trailingMedia.length > 0) {
    finalTrailingText = IMAGE_ONLY_PLACEHOLDER;
  } else if (finalTrailingText.length === 0 && hasHistoryXml) {
    finalTrailingText = 'Continue the conversation from the history above.';
  }

  const hCount = historicalMedia.length;
  const uCount = trailingMedia.length;
  if (hCount > 0 && uCount > 0) {
    const label = `[current turn attached image #${hCount + 1}..#${hCount + uCount}]`;
    finalTrailingText =
      finalTrailingText.length > 0 ? `${finalTrailingText}\n${label}` : label;
  }

  if (finalTrailingText.length > 0) {
    chunks.push(finalTrailingText);
  }

  return {
    text: chunks.join('\n\n'),
    media: [...historicalMedia, ...trailingMedia],
  };
}

interface MatchedParkedContinuation {
  resultsById: Map<string, McpToolResult>;
  trailingUsers: NormalizedUserMessage[];
}

function matchParkedContinuation(
  session: CascadeSession,
  requestedModelId: string,
  resolvedModel: CatalogModel,
  resolvedModelEnum: string,
  incomingPrefixKeys: readonly string[],
  messages: readonly NormalizedMessage[],
): MatchedParkedContinuation | null {
  const activeTurn = session.activeTurn;
  if (activeTurn === null || activeTurn.parkedCallCount === 0) {
    return null;
  }

  if (session.modelId !== requestedModelId || session.modelEnum !== resolvedModelEnum) {
    return null;
  }

  const preToolPrefixKeys = activeTurn.expectedPreToolPrefixKeys;
  if (!isStrictPrefix(preToolPrefixKeys, incomingPrefixKeys)) {
    return null;
  }

  const startMsgIndex = preToolPrefixKeys.length - 1;
  if (startMsgIndex < 0 || startMsgIndex >= messages.length) {
    return null;
  }

  const firstTailMsg = messages[startMsgIndex];
  if (!firstTailMsg || firstTailMsg.role !== 'assistant') {
    return null;
  }

  const parkedIds = activeTurn.parkedCallIds;
  if (parkedIds.length === 0 || firstTailMsg.toolCalls.length !== parkedIds.length) {
    return null;
  }
  const parkedIdSet = new Set(parkedIds);
  const seenAssistantCallIds = new Set<string>();
  for (const tc of firstTailMsg.toolCalls) {
    if (!parkedIdSet.has(tc.id) || seenAssistantCallIds.has(tc.id)) {
      return null;
    }
    seenAssistantCallIds.add(tc.id);
  }

  const resultsById = new Map<string, McpToolResult>();
  const trailingUsers: NormalizedUserMessage[] = [];
  let sawTrailingUser = false;

  for (let i = startMsgIndex + 1; i < messages.length; i++) {
    const msg = messages[i];
    if (!msg) {
      return null;
    }
    if (msg.role === 'assistant') {
      return null;
    }
    if (msg.role === 'user') {
      sawTrailingUser = true;
      if (!msg.systemUpdate && msg.images.length > 0 && !resolvedModel.supportsImages) {
        throw new LgsvrError(
          'invalid_argument',
          `Model "${resolvedModel.id}" does not support image inputs`,
          { retryable: false },
        );
      }
      trailingUsers.push(msg);
      continue;
    }
    // Tool results must appear before any trailing user/systemUpdate messages, match parkedCallIds, and be unique
    if (sawTrailingUser) {
      return null;
    }
    const tr = msg as NormalizedToolResultMessage;
    if (!parkedIdSet.has(tr.toolCallId) || resultsById.has(tr.toolCallId)) {
      return null;
    }
    resultsById.set(tr.toolCallId, {
      content: tr.content.map((item): McpToolContentItem => {
        if (item.type === 'text') {
          return { type: 'text', text: item.text };
        }
        if (!resolvedModel.supportsImages) {
          return { type: 'text', text: '[image omitted: model does not support images]' };
        }
        return { type: 'image', data: item.data, mimeType: item.mimeType };
      }),
      ...(tr.isError ? { isError: true } : {}),
    });
  }

  if (resultsById.size !== parkedIds.length) {
    return null;
  }

  const ordered = new Map<string, McpToolResult>();
  for (const id of parkedIds) {
    const res = resultsById.get(id);
    if (!res) {
      return null;
    }
    ordered.set(id, res);
  }

  return {
    resultsById: ordered,
    trailingUsers,
  };
}

function partitionStep1TrailingUsers(trailingUsers: readonly NormalizedUserMessage[]): {
  embeddedSystemUpdateBlocks: string[];
  queuedUserMessages: QueuedCascadeUserMessage[];
} {
  const embeddedSystemUpdateBlocks: string[] = [];
  const queuedUserMessages: QueuedCascadeUserMessage[] = [];
  let sawNativeUserMessage = false;

  for (const msg of trailingUsers) {
    if (msg.systemUpdate) {
      if (msg.text.trim().length === 0) {
        continue;
      }
      const formatted = formatSystemUpdateBlock(msg.text);
      if (!sawNativeUserMessage) {
        embeddedSystemUpdateBlocks.push(formatted);
      } else {
        queuedUserMessages.push({ text: formatted });
      }
      continue;
    }

    const hasText = msg.text.trim().length > 0;
    const hasImages = msg.images.length > 0;
    if (!hasText && !hasImages) {
      continue;
    }
    sawNativeUserMessage = true;
    queuedUserMessages.push({
      text: hasText ? escapeHarnessBoundaryTags(msg.text) : IMAGE_ONLY_PLACEHOLDER,
      ...(hasImages
        ? {
            media: msg.images.map((img) => ({
              mimeType: img.mimeType,
              inlineData: img.inlineData,
            })),
          }
        : {}),
    });
  }

  return { embeddedSystemUpdateBlocks, queuedUserMessages };
}

function embedUpdatesIntoParkedResults(
  parkedIds: readonly string[],
  baseResults: ReadonlyMap<string, McpToolResult>,
  embeddedSystemUpdateBlocks: readonly string[],
  toolDeltaText: string,
): Map<string, McpToolResult> {
  const extraBlocks: string[] = [...embeddedSystemUpdateBlocks];
  if (toolDeltaText.length > 0) {
    extraBlocks.push(formatHarnessToolUpdateBlock(toolDeltaText));
  }

  const out = new Map<string, McpToolResult>();
  for (const id of parkedIds) {
    const res = baseResults.get(id)!;
    out.set(id, {
      content: res.content.map((item): McpToolContentItem =>
        item.type === 'text'
          ? { type: 'text', text: item.text }
          : { type: 'image', data: item.data, mimeType: item.mimeType },
      ),
      ...(res.isError ? { isError: true } : {}),
    });
  }

  if (extraBlocks.length === 0 || parkedIds.length === 0) {
    return out;
  }

  const combinedExtra = extraBlocks.join('\n\n');

  // Select one target parked McpToolResult: last non-error result, falling back to last result
  let targetId = parkedIds[parkedIds.length - 1]!;
  for (let i = parkedIds.length - 1; i >= 0; i--) {
    const id = parkedIds[i]!;
    if (!out.get(id)!.isError) {
      targetId = id;
      break;
    }
  }
  const targetRes = out.get(targetId)!;

  if (!targetRes.isError) {
    const last = targetRes.content[targetRes.content.length - 1];
    if (last !== undefined && last.type === 'text') {
      targetRes.content[targetRes.content.length - 1] = {
        type: 'text',
        text: last.text.length > 0 ? `${last.text}\n\n${combinedExtra}` : combinedExtra,
      };
      return out;
    }
  }

  targetRes.content.push({ type: 'text', text: combinedExtra });
  return out;
}

function findLongestMatchingAnchorAnyTail(
  anchors: readonly TurnAnchor[],
  incomingPrefixKeys: readonly string[],
): { anchor: TurnAnchor; index: number } | null {
  let best: { anchor: TurnAnchor; index: number } | null = null;
  for (let i = 0; i < anchors.length; i++) {
    const anchor = anchors[i];
    if (!anchor || anchor.stepCount < 1) {
      continue;
    }
    if (!isStrictPrefix(anchor.prefixKeys, incomingPrefixKeys)) {
      continue;
    }
    if (best === null || anchor.prefixKeys.length >= best.anchor.prefixKeys.length) {
      best = { anchor, index: i };
    }
  }
  return best;
}

function isValidVerifiedAnchor(anchor: TurnAnchor, serverSteps: readonly CortexStep[]): boolean {
  if (!Number.isInteger(anchor.stepCount) || anchor.stepCount < 1) {
    return false;
  }
  if (anchor.stepCount > serverSteps.length) {
    return false;
  }
  const finalStep = serverSteps[anchor.stepCount - 1];
  if (!finalStep) {
    return false;
  }
  if (finalStep.type === 'CORTEX_STEP_TYPE_USER_INPUT') {
    return false;
  }
  if (
    finalStep.status !== 'CORTEX_STEP_STATUS_DONE' &&
    finalStep.status !== 'CORTEX_STEP_STATUS_CANCELED'
  ) {
    return false;
  }
  return true;
}

function isToolExecutionStepType(type: CortexStep['type']): boolean {
  return type === 'CORTEX_STEP_TYPE_GENERIC' || type === 'CORTEX_STEP_TYPE_MCP_TOOL';
}

function isValidCanceledAnchorResult(
  origin: CancelAnchorOrigin,
  cancelResult: CancelTurnResult,
  minExclusiveStepCount: number,
): cancelResult is CancelTurnResult & {
  readonly settledIdle: true;
  readonly finalStepCount: number;
  readonly finalMetaCount: number;
} {
  if (
    !cancelResult.settledIdle ||
    cancelResult.finalStepCount === undefined ||
    cancelResult.finalMetaCount === undefined ||
    cancelResult.finalStepCount < 2 ||
    cancelResult.finalStepCount <= minExclusiveStepCount
  ) {
    return false;
  }
  const deltaSteps = cancelResult.deltaSteps;
  if (!deltaSteps || deltaSteps.length === 0) {
    return false;
  }
  const deltaStartIndex = cancelResult.finalStepCount - deltaSteps.length;
  const lastStep = deltaSteps[deltaSteps.length - 1];
  if (!lastStep || lastStep.type === 'CORTEX_STEP_TYPE_USER_INPUT') {
    return false;
  }

  if (origin === 'initial_turn') {
    // Before any tool_use is yielded to Pi, Pi's transcript only has [..., U_N].
    // Require no tool steps, no completed planner replies, and no error steps in this turn's delta;
    // the tail must be PLANNER_RESPONSE(CANCELED) (skipped by DefaultSerializer).
    if (
      lastStep.type !== 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' ||
      lastStep.status !== 'CORTEX_STEP_STATUS_CANCELED'
    ) {
      return false;
    }
    for (let i = 0; i < deltaSteps.length - 1; i++) {
      const step = deltaSteps[i];
      if (!step) {
        return false;
      }
      if (
        isToolExecutionStepType(step.type) ||
        step.type === 'CORTEX_STEP_TYPE_ERROR_MESSAGE' ||
        (step.type === 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' &&
          step.status === 'CORTEX_STEP_STATUS_DONE')
      ) {
        return false;
      }
    }
    return true;
  }

  if (origin === 'step0_parked') {
    // Parked tools were canceled before returning to the server.
    // Find the last PLANNER_RESPONSE(DONE) in deltaSteps; every step after it must be a CANCELED tool step.
    let lastDonePlannerOffset = -1;
    for (let i = deltaSteps.length - 1; i >= 0; i--) {
      const step = deltaSteps[i];
      if (
        step?.type === 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' &&
        step.status === 'CORTEX_STEP_STATUS_DONE'
      ) {
        lastDonePlannerOffset = i;
        break;
      }
    }
    if (lastDonePlannerOffset < 0 || lastDonePlannerOffset >= deltaSteps.length - 1) {
      return false;
    }
    for (let i = lastDonePlannerOffset + 1; i < deltaSteps.length; i++) {
      const step = deltaSteps[i];
      if (
        !step ||
        !isToolExecutionStepType(step.type) ||
        step.status !== 'CORTEX_STEP_STATUS_CANCELED'
      ) {
        return false;
      }
    }
    return true;
  }

  // step1_resume: tools from resumePlannerStepIndex were delivered; validate EVERY step
  // after resumePlannerStepIndex so a half-canceled parallel batch or an unyielded Round-2
  // PLANNER_RESPONSE(DONE) + short-circuited tool never passes.
  const resumePlannerIdx = cancelResult.resumePlannerStepIndex;
  if (resumePlannerIdx === undefined || resumePlannerIdx < deltaStartIndex) {
    return false;
  }
  const resumePlannerOffset = resumePlannerIdx - deltaStartIndex;
  if (resumePlannerOffset >= deltaSteps.length - 1) {
    return false;
  }

  let sawDoneTool = false;
  let sawCanceledPlanner = false;
  for (let i = resumePlannerOffset + 1; i < deltaSteps.length; i++) {
    const step = deltaSteps[i];
    if (!step) {
      return false;
    }
    if (isToolExecutionStepType(step.type)) {
      if (sawCanceledPlanner || step.status !== 'CORTEX_STEP_STATUS_DONE') {
        return false;
      }
      sawDoneTool = true;
      continue;
    }
    if (
      step.type === 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' &&
      step.status === 'CORTEX_STEP_STATUS_CANCELED' &&
      i === deltaSteps.length - 1
    ) {
      sawCanceledPlanner = true;
      continue;
    }
    // Reject any DONE planner step, ERROR_MESSAGE, USER_INPUT, or unexpected trailing step.
    return false;
  }
  return sawDoneTool;
}

function extractCompletedToolRoundAnchors(
  state: TurnSubAnchorState | undefined,
  deltaSteps: readonly CortexStep[],
  finalStepCount: number,
  finalMetaCount: number,
): TurnAnchor[] {
  if (state === undefined || state.rounds.length === 0 || deltaSteps.length === 0) {
    return [];
  }
  const deltaStartIndex = finalStepCount - deltaSteps.length;
  if (deltaStartIndex < 0) {
    return [];
  }

  const latestByPlanner = new Map<number, PendingToolRound>();
  for (const round of state.rounds) {
    if (state.taintedPlannerSteps.has(round.plannerStepIndex)) {
      continue;
    }
    latestByPlanner.set(round.plannerStepIndex, round);
  }

  const orderedRounds = Array.from(latestByPlanner.values()).sort(
    (a, b) => a.plannerStepIndex - b.plannerStepIndex,
  );

  const anchors: TurnAnchor[] = [];
  for (const round of orderedRounds) {
    if (round.plannerStepIndex < deltaStartIndex) {
      continue;
    }
    const plannerOffset = round.plannerStepIndex - deltaStartIndex;
    const plannerStep = deltaSteps[plannerOffset];
    if (
      !plannerStep ||
      plannerStep.type !== 'CORTEX_STEP_TYPE_PLANNER_RESPONSE' ||
      plannerStep.status !== 'CORTEX_STEP_STATUS_DONE'
    ) {
      continue;
    }

    let lastToolOffset = -1;
    let validRange = true;
    for (let offset = plannerOffset + 1; offset < deltaSteps.length; offset++) {
      const step = deltaSteps[offset];
      if (!step) {
        validRange = false;
        break;
      }
      if (step.type === 'CORTEX_STEP_TYPE_PLANNER_RESPONSE') {
        break;
      }
      if (!isToolExecutionStepType(step.type) || step.status !== 'CORTEX_STEP_STATUS_DONE') {
        validRange = false;
        break;
      }
      lastToolOffset = offset;
    }

    if (!validRange || lastToolOffset < 0) {
      continue;
    }

    const stepCount = deltaStartIndex + lastToolOffset + 1;
    if (stepCount >= finalStepCount) {
      continue;
    }

    anchors.push({
      prefixKeys: [...round.prefixKeys],
      stepCount,
      metaCount: Math.min(round.metaCount, finalMetaCount),
      knownTools: { ...round.knownTools },
      routedViaCallTool: [...round.routedViaCallTool],
    });
  }

  return anchors;
}

function assertSafePersistencePath(targetPath: string, label: string): void {
  try {
    assertNoSymlinkAncestors(targetPath, label);
  } catch (err) {
    if (err instanceof LgsvrError) {
      throw new LgsvrError('failed_precondition', err.message, {
        retryable: false,
        cause: err,
      });
    }
    throw new LgsvrError('failed_precondition', `Failed to inspect ${label}: ${targetPath}`, {
      retryable: false,
      cause: err,
    });
  }
}

function cloneTurnAnchor(anchor: TurnAnchor, maxMetaCount?: number): TurnAnchor {
  return {
    prefixKeys: [...anchor.prefixKeys],
    stepCount: anchor.stepCount,
    metaCount:
      maxMetaCount !== undefined ? Math.min(anchor.metaCount, maxMetaCount) : anchor.metaCount,
    ...(anchor.knownTools !== undefined ? { knownTools: { ...anchor.knownTools } } : {}),
    ...(anchor.routedViaCallTool !== undefined
      ? { routedViaCallTool: [...anchor.routedViaCallTool] }
      : {}),
  };
}

function buildAnchorToolBaseline(
  session: Pick<CascadeSession, 'advertisedToolDigests' | 'advertisedToolSchemaDigests'>,
  anchor: TurnAnchor,
): Pick<
  CascadeSession,
  'advertisedToolDigests' | 'advertisedToolSchemaDigests' | 'knownTools' | 'routedViaCallTool'
> {
  return {
    advertisedToolDigests: session.advertisedToolDigests,
    advertisedToolSchemaDigests: session.advertisedToolSchemaDigests,
    knownTools:
      anchor.knownTools !== undefined
        ? new Map(Object.entries(anchor.knownTools))
        : new Map(session.advertisedToolDigests),
    routedViaCallTool:
      anchor.routedViaCallTool !== undefined
        ? new Set(anchor.routedViaCallTool)
        : new Set<string>(),
  };
}

function serializeSessionForDisk(
  session: CascadeSession,
  ownerSessionId?: string,
): PersistedCascadeSession {
  return {
    sessionId: session.sessionId,
    cascadeId: session.cascadeId,
    modelId: session.modelId,
    modelEnum: session.modelEnum,
    dirty: session.dirty,
    lastStepCount: session.lastStepCount,
    lastMetaCount: session.lastMetaCount,
    turnAnchors: session.turnAnchors.map((a) => cloneTurnAnchor(a)),
    advertisedToolDigests: Object.fromEntries(session.advertisedToolDigests),
    advertisedToolSchemaDigests: Object.fromEntries(session.advertisedToolSchemaDigests),
    knownTools: Object.fromEntries(session.knownTools),
    routedViaCallTool: Array.from(session.routedViaCallTool),
    lastUsedAt: session.lastUsedAt,
    ...(ownerSessionId !== undefined && ownerSessionId.length > 0 ? { ownerSessionId } : {}),
  };
}

function hydrateSessionFromDisk(persisted: PersistedCascadeSession): CascadeSession {
  return {
    sessionId: persisted.sessionId,
    cascadeId: persisted.cascadeId,
    modelId: persisted.modelId,
    modelEnum: persisted.modelEnum,
    dirty: Boolean(persisted.dirty),
    verified: false,
    lastStepCount: Number.isInteger(persisted.lastStepCount) ? persisted.lastStepCount : 0,
    lastMetaCount: Number.isInteger(persisted.lastMetaCount) ? persisted.lastMetaCount : 0,
    turnAnchors: Array.isArray(persisted.turnAnchors)
      ? persisted.turnAnchors
          .filter(
            (a) =>
              isPlainRecord(a) &&
              Array.isArray(a['prefixKeys']) &&
              typeof a['stepCount'] === 'number' &&
              Number.isInteger(a['stepCount']),
          )
          .map((a): TurnAnchor => {
            const rawRecord = a as unknown as Record<string, unknown>;
            const rawKnown = rawRecord['knownTools'];
            const knownTools = isPlainRecord(rawKnown)
              ? Object.fromEntries(
                  Object.entries(rawKnown).filter(
                    (e): e is [string, string] => typeof e[1] === 'string',
                  ),
                )
              : undefined;
            const rawRouted = rawRecord['routedViaCallTool'];
            const routedViaCallTool = Array.isArray(rawRouted)
              ? rawRouted.filter((name): name is string => typeof name === 'string')
              : undefined;
            return {
              prefixKeys: (a.prefixKeys as unknown[]).map((k) => String(k)),
              stepCount: a.stepCount,
              metaCount:
                typeof a.metaCount === 'number' &&
                Number.isInteger(a.metaCount) &&
                a.metaCount >= 0
                  ? a.metaCount
                  : 0,
              ...(knownTools !== undefined ? { knownTools } : {}),
              ...(routedViaCallTool !== undefined ? { routedViaCallTool } : {}),
            };
          })
      : [],
    advertisedToolDigests: isPlainRecord(persisted.advertisedToolDigests)
      ? new Map(
          Object.entries(persisted.advertisedToolDigests).filter(
            (e): e is [string, string] => typeof e[1] === 'string',
          ),
        )
      : new Map(),
    advertisedToolSchemaDigests: isPlainRecord(persisted.advertisedToolSchemaDigests)
      ? new Map(
          Object.entries(persisted.advertisedToolSchemaDigests).filter(
            (e): e is [string, string] => typeof e[1] === 'string',
          ),
        )
      : new Map(),
    knownTools: isPlainRecord(persisted.knownTools)
      ? new Map(
          Object.entries(persisted.knownTools).filter(
            (e): e is [string, string] => typeof e[1] === 'string',
          ),
        )
      : new Map(),
    routedViaCallTool: Array.isArray(persisted.routedViaCallTool)
      ? new Set(
          persisted.routedViaCallTool.filter((name): name is string => typeof name === 'string'),
        )
      : new Set(),
    allowedTools: new Map(),
    activeTurn: null,
    lastUsedAt: sanitizeLastUsedAt(persisted.lastUsedAt),
  };
}

function cloneSessionSnapshot(session: CascadeSession): CascadeSession {
  const hydrated = hydrateSessionFromDisk(serializeSessionForDisk(session));
  hydrated.verified = session.verified;
  return hydrated;
}

// Missing or divergent history is a normal signal to try the next recovery step.
function reportRecoveryFailure(scope: string, err: unknown): void {
  if (err instanceof LgsvrError && (err.httpStatus === 404 || err.httpStatus === 412)) return;
  reportError(scope, err);
}

function reportCancelFailure(err: unknown): void {
  reportError('runtime: cancel turn', err);
}

function reportBridgeCloseFailure(err: unknown): void {
  reportError('runtime: close MCP bridge', err);
}

function reportDeleteFailure(err: unknown): void {
  if (err instanceof LgsvrError && err.httpStatus === 404) return;
  reportError('runtime: DeleteCascadeTrajectory', err);
}

function sleepSyncBrief(ms: number): void {
  try {
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
  } catch {
    // Ignore if SharedArrayBuffer wait is restricted.
  }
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
  #mcpBridge: McpBridge | null = null;
  #serverHandle: ServerHandle | null = null;
  #client: ConnectClient | null = null;
  #startPromise: Promise<StartedHost> | null = null;
  #startAbortController: AbortController | null = null;
  #disposed = false;
  #disposePromise: Promise<void> | null = null;

  // Server-wide MCP tool sync state & turn lease counters (protected by #toolRefreshMutex)
  #hostGeneration = 0;
  #resetEpoch = 0;
  #serverSyncedOnce = false;
  #serverToolsDigest: string | null = null;
  readonly #serverTools = new Map<string, PiToolDef>();
  readonly #serverToolDigests = new Map<string, string>();
  readonly #serverToolSchemaDigests = new Map<string, string>();
  #activeCascadeTurns = 0;
  readonly #parkedSessions = new Set<string>();
  #refreshMutexLocked = false;
  readonly #refreshMutexQueue: MutexWaiter[] = [];

  // Per-sessionId FIFO locks & resident/persisted session maps
  readonly #sessionLocks = new Map<string, SessionLockQueue>();
  readonly #sessions = new Map<string, CascadeSession>();
  readonly #persistedSessions = new Map<string, PersistedCascadeSession>();
  readonly #verifiedPersistedCascades = new Set<string>();
  readonly #activeEphemeralTurns = new Set<ActiveTurnHandle>();
  readonly #turnSubAnchors = new WeakMap<ActiveTurnHandle, TurnSubAnchorState>();
  readonly #continuationTurns = new WeakSet<ActiveTurnHandle>();
  #lastStartedSessionsHomeDir: string | null | undefined = undefined;
  #loadedSessionsHomeDir: string | null = null;
  #sessionsLoadCorruptedHomeDir: string | null = null;
  #persistSeq = 0;
  #idleSweepTimer: ReturnType<typeof setInterval> | null = null;

  // Model change subscribers & quota display mode preference
  readonly #modelsChangedListeners = new Set<(models: readonly CatalogModel[]) => void>();
  #catalogDiskLoadedHomeDir: string | null = null;
  #quotaDisplayMode: QuotaDisplayMode | null = null;
  #quotaDisplayModeDirty = false;
  #loadedQuotaModeHomeDir: string | null = null;

  constructor(configInput?: LgsvrConfigInput, testHost?: TestHostOverrides) {
    this.#config = resolveConfig(configInput);
    this.#testHost = testHost;
    this.#catalogCache = new ModelCatalogCache({
      ttlMs: this.#config.quotaTtlMs,
    });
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
      activeTurnCount: this.#activeCascadeTurns,
      cachedModelCount: cached !== null ? cached.length : 0,
      sessions,
    };
  }

  peekCachedModels(): CatalogModel[] {
    this.#ensureCatalogHydratedFromDisk();
    const cached = this.#catalogCache.peek();
    return cached !== null ? [...cached] : [];
  }

  onModelsChanged(listener: (models: readonly CatalogModel[]) => void): () => void {
    this.#modelsChangedListeners.add(listener);
    return () => {
      this.#modelsChangedListeners.delete(listener);
    };
  }

  async listModels(options?: {
    force?: boolean;
    signal?: AbortSignal;
  }): Promise<CatalogModel[]> {
    const { client } = await this.#ensureStarted(options?.signal);
    return this.#fetchCatalog(client, options);
  }

  async getQuota(options?: {
    force?: boolean;
    mode?: QuotaDisplayMode;
    signal?: AbortSignal;
  }): Promise<RuntimeQuotaResult> {
    const models = await this.listModels({
      force: options?.force ?? false,
      signal: options?.signal,
    });
    const mode = options?.mode ?? this.getQuotaDisplayMode();
    const report = formatQuotaReport(models, mode);
    return {
      models,
      summary: report.text,
      level: report.level,
    };
  }

  getQuotaStatusPill(
    modelId: string,
    mode?: QuotaDisplayMode,
  ): { text: string; level: 'normal' | 'warning' | 'error'; remainingPct: number } | null {
    const model = this.#catalogCache.findModel(modelId);
    return formatQuotaStatusPill(model, mode ?? this.getQuotaDisplayMode());
  }

  getQuotaDisplayMode(): QuotaDisplayMode {
    const envRaw = getEnvCaseInsensitive(process.env, 'PI_AGY_LGSVR_QUOTA_DISPLAY')
      ?.trim()
      .toLowerCase();
    if (envRaw === 'remaining' || envRaw === 'used') {
      return envRaw;
    }
    if (this.#quotaDisplayMode !== null) {
      return this.#quotaDisplayMode;
    }
    const homeDir = this.#resolveQuotaHomeDir();
    if (
      homeDir !== undefined &&
      (this.#loadedQuotaModeHomeDir === null || !samePath(this.#loadedQuotaModeHomeDir, homeDir))
    ) {
      this.#loadedQuotaModeHomeDir = homeDir;
      try {
        assertSafePersistencePath(homeDir, 'quota display home directory');
        const prefPath = join(homeDir, 'quota-display.json');
        assertSafePersistencePath(prefPath, 'quota-display.json');
        const st = lstatSync(prefPath, { throwIfNoEntry: false });
        if (st !== undefined && !st.isSymbolicLink() && st.isFile()) {
          const raw = readFileSync(prefPath, 'utf8').replace(/^\uFEFF/, '');
          const parsed: unknown = JSON.parse(raw);
          if (isPlainRecord(parsed)) {
            const m = parsed['mode'];
            if (m === 'remaining' || m === 'used') {
              this.#quotaDisplayMode = m;
            }
          }
        }
      } catch (err) {
        reportError('runtime: read quota-display.json', err);
      }
    }
    return this.#quotaDisplayMode ?? 'remaining';
  }

  setQuotaDisplayMode(mode: QuotaDisplayMode): void {
    this.#quotaDisplayMode = mode;
    const homeDir = this.#resolveQuotaHomeDir();
    if (homeDir === undefined) {
      this.#quotaDisplayModeDirty = true;
      return;
    }
    this.#writeJsonFileAtomicSync(homeDir, 'quota-display.json', { mode }, 'quota-display.json');
    this.#loadedQuotaModeHomeDir = homeDir;
    this.#quotaDisplayModeDirty = false;
  }

  async teardownSessionTurn(sessionId: string): Promise<void> {
    if (this.#disposed || sessionId.length === 0) {
      return;
    }
    let release: () => void;
    try {
      release = await this.#acquireSessionLock(sessionId);
    } catch {
      return;
    }
    try {
      const session = this.#sessions.get(sessionId);
      if (session !== undefined && session.activeTurn !== null) {
        await this.#teardownParkedTurn(session);
      }
    } finally {
      release();
    }
  }

  async resetSession(sessionId?: string): Promise<void> {
    if (this.#disposed) {
      return;
    }

    if (sessionId !== undefined) {
      // Pre-cancel any currently streaming turn on this sessionId so an active SSE consumer wakes up and releases the session lock
      const inFlight = this.#sessions.get(sessionId);
      if (inFlight?.activeTurn !== null && inFlight?.activeTurn !== undefined) {
        void inFlight.activeTurn.cancel().catch(reportCancelFailure);
      }

      let release: () => void;
      try {
        release = await this.#acquireSessionLock(sessionId);
      } catch {
        return;
      }

      try {
        this.#ensurePersistedLoaded();
        const overflowOrDeletedCascades: string[] = [];
        const resident = this.#sessions.get(sessionId);
        const persisted = this.#persistedSessions.get(sessionId);
        const ownedBranches: Array<{ key: string; cascadeId: string }> = [];
        for (const [key, entry] of this.#persistedSessions.entries()) {
          if (entry.ownerSessionId === sessionId) {
            ownedBranches.push({ key, cascadeId: entry.cascadeId });
          }
        }
        if (!resident && !persisted && ownedBranches.length === 0) {
          return;
        }
        this.#sessions.delete(sessionId);
        this.#persistedSessions.delete(sessionId);
        this.#deleteVerifiedPersistedBySessionId(sessionId);

        for (const branch of ownedBranches) {
          this.#persistedSessions.delete(branch.key);
          this.#deleteVerifiedPersistedBySessionId(branch.key);
          if (branch.cascadeId.length > 0) {
            overflowOrDeletedCascades.push(branch.cascadeId);
          }
        }

        if (resident) {
          const cid = await this.#cancelResidentSessionTurn(resident);
          if (cid) {
            overflowOrDeletedCascades.push(cid);
          }
        } else if (persisted && persisted.cascadeId.length > 0) {
          overflowOrDeletedCascades.push(persisted.cascadeId);
        }

        this.#persistSessionsSync();
        await this.#deleteServerCascadesBestEffort(overflowOrDeletedCascades);
      } finally {
        release();
      }
      return;
    }

    this.#resetEpoch += 1;
    this.#ensurePersistedLoaded();
    const overflowOrDeletedCascades: string[] = [];
    const allResident = Array.from(this.#sessions.values());
    for (const p of this.#persistedSessions.values()) {
      if (!this.#sessions.has(p.sessionId) && p.cascadeId.length > 0) {
        overflowOrDeletedCascades.push(p.cascadeId);
      }
    }
    this.#sessions.clear();
    this.#persistedSessions.clear();
    this.#verifiedPersistedCascades.clear();
    this.#parkedSessions.clear();
    this.#sessionsLoadCorruptedHomeDir = null;

    const residentCascades = await Promise.all(
      allResident.map((s) => this.#cancelResidentSessionTurn(s)),
    );
    for (const cid of residentCascades) {
      if (cid) {
        overflowOrDeletedCascades.push(cid);
      }
    }

    this.#persistSessionsSync();
    await this.#deleteServerCascadesBestEffort(overflowOrDeletedCascades);
  }

  async sweepIdleSessions(now?: number): Promise<number> {
    const currentNow = now ?? Date.now();
    const ttl = this.#config.idleSessionTtlMs;
    let evicted = 0;

    for (const session of Array.from(this.#sessions.values())) {
      if (currentNow - session.lastUsedAt <= ttl) {
        continue;
      }
      if (!this.#isSessionEvictable(session)) {
        continue;
      }
      this.#evictResidentSessionToDiskMemoryOnly(session);
      evicted += 1;
    }

    if (evicted > 0) {
      const prunedCascades = this.#persistSessionsSync();
      await this.#deleteServerCascadesBestEffort(prunedCascades);
    }

    return evicted;
  }

  async *runTurn(request: RuntimeTurnRequest): AsyncGenerator<TurnEvent, void, undefined> {
    if (this.#disposed) {
      throw new LgsvrError('failed_precondition', 'LgsvrRuntime has been disposed', {
        retryable: false,
      });
    }

    const turnResetEpoch = this.#resetEpoch;
    const isEpochCurrent = (): boolean => this.#resetEpoch === turnResetEpoch;
    const saveResidentIfCurrent = (session: CascadeSession): void => {
      if (isEpochCurrent() && this.#sessions.get(session.sessionId) === session) {
        this.#syncResidentToPersistedAndSave(session);
      }
    };

    const clonedTools = validateAndCloneTools(request.tools);

    const isPersistent = !request.ephemeral && Boolean(request.sessionId);
    const sessionKey = isPersistent ? request.sessionId! : undefined;

    // Acquire per-sessionId FIFO lock only for persistent sessions (if free, acquires in 0 ms
    // even when signal is pre-aborted so Step 0 can tear down any parked turn safely under lock).
    const releaseSessionLock =
      sessionKey !== undefined
        ? await this.#acquireSessionLock(sessionKey, request.signal)
        : () => {};

    try {
      const existingSession =
        sessionKey !== undefined && isEpochCurrent()
          ? this.#sessions.get(sessionKey)
          : undefined;

      const nativeSystemPrompt = composeNativeSystemPrompt(request.systemPrompt);
      let incomingPrefixKeys: string[];
      let step1HandedOff = false;
      try {
        // -------------------------------------------------------------------
        // Step 0: Pre-aborted signal cleanup on parked turn
        // -------------------------------------------------------------------
        if (request.signal?.aborted) {
          if (existingSession !== undefined && existingSession.activeTurn !== null) {
            const step0PrefixKeys = computePrefixKeys({
              systemPrompt: request.systemPrompt,
              messages: request.messages,
            });
            const step0Lookup = this.#matchCachedParkedContinuation(
              existingSession,
              request,
              step0PrefixKeys,
              true,
            );
            const allParkedResultsAborted =
              step0Lookup !== null &&
              step0Lookup.matched.resultsById.size > 0 &&
              Array.from(step0Lookup.matched.resultsById.values()).every(
                (res) => res.isError === true,
              );

            if (allParkedResultsAborted && existingSession.cascadeId.length > 0) {
              const anchorPrefixKeys =
                step0Lookup.matched.trailingUsers.length > 0
                  ? step0PrefixKeys.slice(
                      0,
                      step0PrefixKeys.length - step0Lookup.matched.trailingUsers.length,
                    )
                  : step0PrefixKeys;
              await this.#settleInterruptedTurn({
                session: existingSession,
                turn: existingSession.activeTurn,
                origin: 'step0_parked',
                anchorPrefixKeys,
                minExclusiveStepCount: existingSession.lastStepCount,
                expectedEpoch: turnResetEpoch,
                expectedHostGeneration: this.#hostGeneration,
                canAttemptCancelAnchor: true,
              });
            } else {
              await this.#teardownParkedTurn(existingSession);
            }
          }
          throw new LgsvrError('canceled', 'Turn canceled', {
            retryable: false,
            cause: request.signal.reason,
          });
        }

        // Best-effort non-destructive idle sweep before turn dispatch
        await this.sweepIdleSessions();

        if (request.signal?.aborted) {
          throw new LgsvrError('canceled', 'Turn canceled', {
            retryable: false,
            cause: request.signal.reason,
          });
        }

        incomingPrefixKeys = computePrefixKeys({
          systemPrompt: request.systemPrompt,
          messages: request.messages,
        });

        // -------------------------------------------------------------------
        // Step 1: Parked tool continuation (synchronous cached model lookup)
        // -------------------------------------------------------------------
        if (existingSession !== undefined) {
          const step1Lookup = this.#matchCachedParkedContinuation(
            existingSession,
            request,
            incomingPrefixKeys,
            false,
          );

          if (step1Lookup !== null) {
            const { matched, modelEnum: step1ModelEnum } = step1Lookup;
            const expectedTurn = existingSession.activeTurn!;
            const step1Run = await this.#acquireStep1TurnLease(
              existingSession,
              expectedTurn,
              request.signal,
            );

            if (step1Run !== null) {
              step1HandedOff = true;
              const { host, lease } = step1Run;
              const step1HostGeneration = this.#hostGeneration;
              const drainState = {
                activeTurn: expectedTurn as ActiveTurnHandle,
                parkedForContinuation: false,
                outcome: {
                  yieldedToolUse: false,
                  settledDone: false,
                  usedContinuation: false,
                  sawNonCancelError: false,
                  finalStepCount: existingSession.lastStepCount,
                  finalMetaCount: existingSession.lastMetaCount,
                  accumulatedText: '',
                  accumulatedThinking: '',
                } as TurnExecutionOutcome,
              };
              let step1QueuedUserMessageCount = 0;

              try {
                existingSession.allowedTools = buildAllowedToolsMap(clonedTools);
                existingSession.lastUsedAt = Date.now();

                const toolDelta = consumeToolDelta(existingSession, clonedTools);
                const { embeddedSystemUpdateBlocks, queuedUserMessages } =
                  partitionStep1TrailingUsers(matched.trailingUsers);
                step1QueuedUserMessageCount = queuedUserMessages.length;
                const embeddedResults = embedUpdatesIntoParkedResults(
                  expectedTurn.parkedCallIds,
                  matched.resultsById,
                  embeddedSystemUpdateBlocks,
                  toolDelta.deltaText,
                );

                host.mcpBridge.registerCascadeHandler(
                  existingSession.cascadeId,
                  createCascadeMcpHandler(existingSession, expectedTurn),
                );

                // Commit per-session tool delta & advance multi-round expectedPreToolPrefixKeys
                existingSession.knownTools = toolDelta.nextKnown;
                existingSession.routedViaCallTool = toolDelta.nextRouted;
                expectedTurn.expectedPreToolPrefixKeys = [...incomingPrefixKeys];
                saveResidentIfCurrent(existingSession);

                if (!this.#continuationTurns.has(expectedTurn)) {
                  const plannerIdx = expectedTurn.activePlannerStepIndex;
                  if (plannerIdx >= 0) {
                    let subState = this.#turnSubAnchors.get(expectedTurn);
                    if (subState === undefined) {
                      subState = { rounds: [], taintedPlannerSteps: new Set<number>() };
                      this.#turnSubAnchors.set(expectedTurn, subState);
                    }
                    if (queuedUserMessages.length > 0) {
                      subState.taintedPlannerSteps.add(plannerIdx);
                      for (let i = subState.rounds.length - 1; i >= 0; i--) {
                        if (subState.rounds[i]?.plannerStepIndex === plannerIdx) {
                          subState.rounds.splice(i, 1);
                        }
                      }
                    } else if (!subState.taintedPlannerSteps.has(plannerIdx)) {
                      subState.rounds.push({
                        prefixKeys: [...incomingPrefixKeys],
                        plannerStepIndex: plannerIdx,
                        metaCount: expectedTurn.phaseMetaWatermark,
                        knownTools: Object.fromEntries(existingSession.knownTools),
                        routedViaCallTool: Array.from(existingSession.routedViaCallTool),
                      });
                    }
                  }
                }

                yield* this.#drainTurnWithContinuations({
                  host,
                  lease,
                  boundSession: existingSession,
                  initialStream: expectedTurn.resumeWithToolResults(
                    embeddedResults,
                    request.signal,
                    queuedUserMessages,
                  ),
                  isPersistent: true,
                  allowContinuation: !request.ephemeral && this.#config.longDecodeContinuations > 0,
                  turnResetEpoch,
                  incomingPrefixKeys,
                  resolvedModelEnum: step1ModelEnum,
                  nativeSystemPrompt,
                  signal: request.signal,
                  saveResidentIfCurrent,
                  state: drainState,
                });
                return;
              } finally {
                if (!drainState.parkedForContinuation) {
                  try {
                    if (!drainState.outcome.settledDone) {
                      const canAttemptCancelAnchor =
                        this.#canAttemptCancelAnchor({
                          session: existingSession,
                          expectedEpoch: turnResetEpoch,
                          expectedHostGeneration: step1HostGeneration,
                          signal: request.signal,
                          outcome: drainState.outcome,
                        }) &&
                        step1QueuedUserMessageCount === 0 &&
                        drainState.activeTurn.resumedParkedCallsInCurrentPhase;

                      await this.#settleInterruptedTurn({
                        session: existingSession,
                        turn: drainState.activeTurn,
                        alsoClearTurn: expectedTurn,
                        origin: 'step1_resume',
                        anchorPrefixKeys: incomingPrefixKeys,
                        minExclusiveStepCount: existingSession.lastStepCount,
                        expectedEpoch: turnResetEpoch,
                        expectedHostGeneration: step1HostGeneration,
                        canAttemptCancelAnchor,
                      });
                    } else {
                      this.#clearSettledTurnTracking(
                        existingSession,
                        drainState.activeTurn,
                        expectedTurn,
                      );
                    }
                  } finally {
                    lease.releaseActive();
                  }
                }
              }
            }
          }
        }

        // -------------------------------------------------------------------
        // Step 2: Divergence teardown on stale activeTurn
        // -------------------------------------------------------------------
        if (existingSession !== undefined && existingSession.activeTurn !== null) {
          await this.#teardownParkedTurn(existingSession);
        }
        step1HandedOff = true;
      } finally {
        if (
          !step1HandedOff &&
          existingSession !== undefined &&
          existingSession.activeTurn !== null
        ) {
          await this.#teardownParkedTurn(existingSession);
        }
      }

      if (request.messages.length === 0) {
        throw new LgsvrError(
          'invalid_argument',
          'RuntimeTurnRequest.messages must not be empty',
          { retryable: false },
        );
      }

      // ---------------------------------------------------------------------
      // Acquire Turn Lease & Conditionally Fast-Sync MCP Tools Under #toolRefreshMutex
      // ---------------------------------------------------------------------
      const { host, lease } = await this.#acquireTurnLeaseAndSyncTools(
        clonedTools,
        request.signal,
      );

      let ephemeralCascadeId: string | null = null;
      let orphanedResetCascadeId: string | null = null;
      let targetCascadeId: string | null = null;
      let sessionForTurn: CascadeSession | null = null;
      const drainState: {
        activeTurn: ActiveTurnHandle | null;
        parkedForContinuation: boolean;
        outcome: TurnExecutionOutcome;
      } = {
        activeTurn: null,
        parkedForContinuation: false,
        outcome: {
          yieldedToolUse: false,
          settledDone: false,
          usedContinuation: false,
          sawNonCancelError: false,
          finalStepCount: 0,
          finalMetaCount: 0,
          accumulatedText: '',
          accumulatedThinking: '',
        },
      };
      let committedInitialDelta = false;
      let baselineStepCount = 0;
      const runHostGeneration = this.#hostGeneration;

      try {
        this.#ensurePersistedLoaded();
        const resolvedModel = await this.#resolveModel(
          host.client,
          request.modelId,
          request.signal,
        );
        const normalizedEffort = normalizeThinkingLevel(request.reasoningEffort);
        const resolvedModelEnum = resolveModelEnumForRequest(
          resolvedModel,
          request.modelId,
          normalizedEffort,
        );

        let currentSession =
          sessionKey !== undefined && isEpochCurrent()
            ? await this.#getOrReloadResidentSession(sessionKey, turnResetEpoch)
            : undefined;

        if (currentSession !== undefined && !currentSession.verified) {
          const verifiedOk = await this.#verifySessionTrajectory(
            host,
            currentSession,
            runHostGeneration,
            request.signal,
            turnResetEpoch,
          );
          if (!verifiedOk) {
            if (isEpochCurrent() && this.#sessions.get(currentSession.sessionId) === currentSession) {
              this.#sessions.delete(currentSession.sessionId);
            }
            currentSession = undefined;
          }
        }

        if (
          isPersistent &&
          currentSession === undefined &&
          isEpochCurrent() &&
          !request.signal?.aborted &&
          this.#canRunCrossSlotMigration(host.serverHandle) !== null
        ) {
          currentSession = await this.#tryMigrateCrossSlotDirectSession(
            host,
            sessionKey!,
            incomingPrefixKeys,
            turnResetEpoch,
            runHostGeneration,
            request.signal,
          );
        }

        baselineStepCount = 0;
        let baselineMetaCount = 0;
        let payload: { text: string; media: CascadeMediaItem[] } | null = null;
        let pendingToolDelta: ToolDeltaResult | null = null;

        // -------------------------------------------------------------------
        // Step 3a: Owned archived branch zero-copy tip adoption (Pre-Step-3)
        // -------------------------------------------------------------------
        if (
          isPersistent &&
          sessionKey !== undefined &&
          isEpochCurrent() &&
          !request.signal?.aborted
        ) {
          const currentMatchLen = currentSession?.verified
            ? (findLongestMatchingAnchorAnyTail(currentSession.turnAnchors, incomingPrefixKeys)
                ?.anchor.prefixKeys.length ?? 0)
            : 0;

          interface OwnedTipCandidate {
            branchKey: string;
            snapshot: CascadeSession;
            matchLen: number;
            dirty: boolean;
            lastUsedAt: number;
          }

          const ownedTipCandidates: OwnedTipCandidate[] = [];
          for (const persisted of this.#persistedSessions.values()) {
            if (
              persisted.ownerSessionId !== sessionKey ||
              persisted.cascadeId.length === 0 ||
              persisted.cascadeId === currentSession?.cascadeId
            ) {
              continue;
            }
            const snapshot = hydrateSessionFromDisk(persisted);
            if (snapshot.turnAnchors.length === 0) {
              continue;
            }
            const tipAnchor = snapshot.turnAnchors[snapshot.turnAnchors.length - 1]!;
            if (
              tipAnchor.stepCount < 1 ||
              !isStrictPrefix(tipAnchor.prefixKeys, incomingPrefixKeys) ||
              tipAnchor.prefixKeys.length <= currentMatchLen
            ) {
              continue;
            }
            ownedTipCandidates.push({
              branchKey: persisted.sessionId,
              snapshot,
              matchLen: tipAnchor.prefixKeys.length,
              dirty: snapshot.dirty,
              lastUsedAt: persisted.lastUsedAt,
            });
          }

          ownedTipCandidates.sort((a, b) => {
            if (b.matchLen !== a.matchLen) {
              return b.matchLen - a.matchLen;
            }
            if (a.dirty !== b.dirty) {
              return Number(a.dirty) - Number(b.dirty);
            }
            return b.lastUsedAt - a.lastUsedAt;
          });

          for (const candidate of ownedTipCandidates) {
            if (this.#disposed || !isEpochCurrent() || this.#hostGeneration !== runHostGeneration) {
              break;
            }
            if (request.signal?.aborted) {
              throw new LgsvrError('canceled', 'Turn canceled', {
                retryable: false,
                cause: request.signal.reason,
              });
            }

            const { branchKey } = candidate;
            let snapshot = candidate.snapshot;
            if (
              this.#verifiedPersistedCascades.has(verifiedCascadeKey(branchKey, snapshot.cascadeId))
            ) {
              snapshot.verified = true;
            }

            if (!snapshot.verified) {
              const res = await this.#computeTrajectoryVerification(
                host,
                snapshot,
                request.signal,
              );
              if (request.signal?.aborted) {
                throw new LgsvrError('canceled', 'Turn canceled', {
                  retryable: false,
                  cause: request.signal.reason,
                });
              }
              if (
                this.#disposed ||
                !isEpochCurrent() ||
                this.#hostGeneration !== runHostGeneration
              ) {
                break;
              }
              const currentPersisted = this.#persistedSessions.get(branchKey);
              if (
                currentPersisted === undefined ||
                currentPersisted.cascadeId !== snapshot.cascadeId
              ) {
                continue;
              }
              if (!res.ok) {
                this.#persistedSessions.delete(branchKey);
                this.#verifiedPersistedCascades.delete(
                  verifiedCascadeKey(branchKey, snapshot.cascadeId),
                );
                this.#persistSessionsSync();
                if (
                  res.staleCascadeIdToDelete !== null &&
                  !this.#isCascadeTrackedLocally(res.staleCascadeIdToDelete)
                ) {
                  void host.client
                    .deleteCascadeTrajectory({ cascadeId: res.staleCascadeIdToDelete })
                    .catch(reportDeleteFailure);
                }
                continue;
              }

              this.#verifiedPersistedCascades.add(
                verifiedCascadeKey(branchKey, res.verifiedSnapshot.cascadeId),
              );
              const nextPersisted = serializeSessionForDisk(res.verifiedSnapshot, sessionKey);
              if (stableCanonicalJson(nextPersisted) !== stableCanonicalJson(currentPersisted)) {
                this.#persistedSessions.set(branchKey, nextPersisted);
                this.#persistSessionsSync();
              }
              snapshot = res.verifiedSnapshot;

              const verifiedMatch = findLongestMatchingAnchorAnyTail(
                snapshot.turnAnchors,
                incomingPrefixKeys,
              );
              if (
                verifiedMatch === null ||
                verifiedMatch.index !== snapshot.turnAnchors.length - 1 ||
                verifiedMatch.anchor.prefixKeys.length <= currentMatchLen
              ) {
                continue;
              }
            }

            if (currentSession === undefined) {
              const livePersisted = this.#persistedSessions.get(branchKey);
              if (livePersisted === undefined || livePersisted.cascadeId !== snapshot.cascadeId) {
                continue;
              }
              livePersisted.lastUsedAt = Date.now();
              await this.#ensureSessionCapacity(sessionKey);
              if (request.signal?.aborted) {
                throw new LgsvrError('canceled', 'Turn canceled', {
                  retryable: false,
                  cause: request.signal.reason,
                });
              }
              if (
                this.#disposed ||
                !isEpochCurrent() ||
                this.#hostGeneration !== runHostGeneration ||
                !this.#persistedSessions.has(branchKey)
              ) {
                break;
              }
            }

            const supersededCascadeId = this.#retireSupersededSession(
              currentSession,
              sessionKey,
              snapshot.cascadeId,
            );
            this.#persistedSessions.delete(branchKey);
            this.#verifiedPersistedCascades.delete(
              verifiedCascadeKey(branchKey, snapshot.cascadeId),
            );
            snapshot.sessionId = sessionKey;
            snapshot.verified = true;
            snapshot.lastUsedAt = Date.now();
            this.#sessions.set(sessionKey, snapshot);
            currentSession = snapshot;
            this.#syncResidentToPersistedAndSave(snapshot);
            if (
              supersededCascadeId !== null &&
              !this.#isCascadeTrackedLocally(supersededCascadeId)
            ) {
              void host.client
                .deleteCascadeTrajectory({ cascadeId: supersededCascadeId })
                .catch(reportDeleteFailure);
            }
            break;
          }
        }

        // -------------------------------------------------------------------
        // Step 3: Live prefix continuation
        // -------------------------------------------------------------------
        if (
          isPersistent &&
          currentSession !== undefined &&
          currentSession.verified &&
          !currentSession.dirty &&
          currentSession.cascadeId.length > 0 &&
          currentSession.turnAnchors.length > 0
        ) {
          const latestAnchor =
            currentSession.turnAnchors[currentSession.turnAnchors.length - 1]!;
          if (
            isStrictPrefix(latestAnchor.prefixKeys, incomingPrefixKeys) &&
            isUserOnlyTail(request.messages, latestAnchor.prefixKeys.length - 1)
          ) {
            const deltaMessages = request.messages.slice(latestAnchor.prefixKeys.length - 1);
            const toolDelta = consumeToolDelta(currentSession, clonedTools);
            payload = buildOutgoingTurnPayload({
              toolDeltaText: toolDelta.deltaText,
              deltaMessages,
              resolvedModel,
            });
            targetCascadeId = currentSession.cascadeId;
            baselineStepCount = currentSession.lastStepCount;
            baselineMetaCount = currentSession.lastMetaCount;
            sessionForTurn = currentSession;
            pendingToolDelta = toolDelta;
          }
        }

        const tryInPlaceRevert = async (match: {
          anchor: TurnAnchor;
          index: number;
        }): Promise<boolean> => {
          if (currentSession === undefined) {
            return false;
          }
          const deltaMessages = request.messages.slice(match.anchor.prefixKeys.length - 1);
          const anchorBaseline = buildAnchorToolBaseline(currentSession, match.anchor);
          const toolDelta = consumeToolDelta(anchorBaseline, clonedTools);
          const candidatePayload = buildOutgoingTurnPayload({
            toolDeltaText: toolDelta.deltaText,
            deltaMessages,
            resolvedModel,
          });

          try {
            if (currentSession.dirty || currentSession.lastStepCount > match.anchor.stepCount) {
              const trailingSteps = await fetchTrajectoryStepsFrom(
                host.client,
                currentSession.cascadeId,
                match.anchor.stepCount,
                { signal: request.signal },
              );
              if (trailingSteps.length > 0) {
                await host.client.revertToCascadeStep(
                  {
                    cascadeId: currentSession.cascadeId,
                    stepIndex: match.anchor.stepCount - 1,
                    conversationOnly: true,
                  },
                  { signal: request.signal },
                );
              }
            }

            currentSession.dirty = false;
            currentSession.lastStepCount = match.anchor.stepCount;
            currentSession.lastMetaCount = match.anchor.metaCount;
            currentSession.turnAnchors = currentSession.turnAnchors.slice(0, match.index + 1);
            currentSession.knownTools = new Map(anchorBaseline.knownTools);
            currentSession.routedViaCallTool = new Set(anchorBaseline.routedViaCallTool);
            saveResidentIfCurrent(currentSession);

            targetCascadeId = currentSession.cascadeId;
            baselineStepCount = currentSession.lastStepCount;
            baselineMetaCount = currentSession.lastMetaCount;
            payload = candidatePayload;
            sessionForTurn = currentSession;
            pendingToolDelta = toolDelta;
            return true;
          } catch (err) {
            if (
              request.signal?.aborted ||
              (err instanceof LgsvrError && err.code === 'canceled')
            ) {
              throw new LgsvrError('canceled', 'Turn canceled', {
                retryable: false,
                cause: request.signal?.reason ?? err,
              });
            }
            reportRecoveryFailure('runtime: revert cascade', err);
            return false;
          }
        };

        // -------------------------------------------------------------------
        // Step 4: Tip-only in-place rollback / delta continuation (RevertToCascadeStep)
        // -------------------------------------------------------------------
        let revertFallback: { anchor: TurnAnchor; index: number } | null = null;
        if (
          targetCascadeId === null &&
          isPersistent &&
          currentSession !== undefined &&
          currentSession.cascadeId.length > 0 &&
          currentSession.turnAnchors.length > 0
        ) {
          const match = findLongestMatchingAnchorAnyTail(
            currentSession.turnAnchors,
            incomingPrefixKeys,
          );
          if (match !== null) {
            const isTipMatch = match.index === currentSession.turnAnchors.length - 1;
            const hasStrictlyLongerOwnedBranch = this.#hasStrictlyLongerOwnedBranchCandidate(
              sessionKey!,
              currentSession.cascadeId,
              incomingPrefixKeys,
              match.anchor.prefixKeys.length,
            );
            if (isTipMatch && !hasStrictlyLongerOwnedBranch) {
              await tryInPlaceRevert(match);
            } else {
              revertFallback = match;
            }
          }
        }

        // -------------------------------------------------------------------
        // Step 5: Branch fork (ForkConversation across peers and self)
        // -------------------------------------------------------------------
        if (targetCascadeId === null && isPersistent && isEpochCurrent()) {
          const triedCascadeIds = new Set<string>();
          const tryForkFromVerifiedCandidate = async (candidate: {
            sourceSession: CascadeSession;
            anchor: TurnAnchor;
            index: number;
          }): Promise<boolean> => {
            if (!isEpochCurrent()) {
              return false;
            }
            triedCascadeIds.add(candidate.sourceSession.cascadeId);
            const deltaMessages = request.messages.slice(
              candidate.anchor.prefixKeys.length - 1,
            );
            const anchorBaseline = buildAnchorToolBaseline(
              candidate.sourceSession,
              candidate.anchor,
            );
            const toolDelta = consumeToolDelta(anchorBaseline, clonedTools);
            const candidatePayload = buildOutgoingTurnPayload({
              toolDeltaText: toolDelta.deltaText,
              deltaMessages,
              resolvedModel,
            });

            try {
              const forkRes = await host.client.forkConversation(
                {
                  sourceCascadeId: candidate.sourceSession.cascadeId,
                  forkAtStepIndex: candidate.anchor.stepCount - 1,
                },
                { signal: request.signal },
              );

              if (
                typeof forkRes.newCascadeId !== 'string' ||
                forkRes.newCascadeId.trim().length === 0
              ) {
                throw new LgsvrError(
                  'protocol_error',
                  'ForkConversation returned empty newCascadeId',
                );
              }

              if (isEpochCurrent()) {
                await this.#ensureSessionCapacity(sessionKey!);
              }

              const copiedAnchors = candidate.sourceSession.turnAnchors
                .slice(0, candidate.index + 1)
                .map((a) => cloneTurnAnchor(a));

              // Forking at a CANCELED step appends a trailing CORTEX_STEP_TYPE_SYSTEM_MESSAGE (DONE)
              // on the forked trajectory (steps.length = forkAtStepIndex + 2). Query trailing steps
              // beyond candidate.anchor.stepCount so baselineStepCount and verification stay exact.
              let forkedStepCount = candidate.anchor.stepCount;
              try {
                const extraForkSteps = await fetchTrajectoryStepsFrom(
                  host.client,
                  forkRes.newCascadeId,
                  candidate.anchor.stepCount,
                  { signal: request.signal },
                );
                if (extraForkSteps.length > 0) {
                  forkedStepCount = candidate.anchor.stepCount + extraForkSteps.length;
                  const allExtraSystemDone = extraForkSteps.every(
                    (step) =>
                      step.type === 'CORTEX_STEP_TYPE_SYSTEM_MESSAGE' &&
                      step.status === 'CORTEX_STEP_STATUS_DONE',
                  );
                  if (allExtraSystemDone && copiedAnchors.length > 0) {
                    const lastCopied = copiedAnchors[copiedAnchors.length - 1]!;
                    copiedAnchors[copiedAnchors.length - 1] = {
                      ...lastCopied,
                      stepCount: forkedStepCount,
                    };
                  }
                }
              } catch (extraErr) {
                if (
                  request.signal?.aborted ||
                  (extraErr instanceof LgsvrError && extraErr.code === 'canceled')
                ) {
                  orphanedResetCascadeId = forkRes.newCascadeId;
                  throw extraErr;
                }
                // Best-effort alignment; keep candidate.anchor.stepCount if trailing query fails.
              }

              const forkedSession: CascadeSession = {
                sessionId: sessionKey!,
                cascadeId: forkRes.newCascadeId,
                modelId: request.modelId,
                modelEnum: resolvedModelEnum,
                dirty: false,
                verified: true,
                lastStepCount: forkedStepCount,
                lastMetaCount: candidate.anchor.metaCount,
                turnAnchors: copiedAnchors,
                advertisedToolDigests: new Map(candidate.sourceSession.advertisedToolDigests),
                advertisedToolSchemaDigests: new Map(
                  candidate.sourceSession.advertisedToolSchemaDigests,
                ),
                knownTools: new Map(anchorBaseline.knownTools),
                routedViaCallTool: new Set(anchorBaseline.routedViaCallTool),
                allowedTools: buildAllowedToolsMap(clonedTools),
                activeTurn: null,
                lastUsedAt: Date.now(),
              };

              let supersededCascadeId: string | null = null;
              if (isEpochCurrent()) {
                supersededCascadeId = this.#retireSupersededSession(
                  currentSession,
                  sessionKey!,
                  forkRes.newCascadeId,
                );
                this.#sessions.set(sessionKey!, forkedSession);
                currentSession = forkedSession;
                this.#syncResidentToPersistedAndSave(forkedSession);
              } else {
                orphanedResetCascadeId = forkRes.newCascadeId;
              }

              if (
                supersededCascadeId !== null &&
                !this.#isCascadeTrackedLocally(supersededCascadeId)
              ) {
                void host.client
                  .deleteCascadeTrajectory({ cascadeId: supersededCascadeId })
                  .catch(reportDeleteFailure);
              }

              targetCascadeId = forkedSession.cascadeId;
              baselineStepCount = forkedSession.lastStepCount;
              baselineMetaCount = forkedSession.lastMetaCount;
              payload = candidatePayload;
              sessionForTurn = forkedSession;
              pendingToolDelta = toolDelta;
              return true;
            } catch (err) {
              if (
                request.signal?.aborted ||
                (err instanceof LgsvrError && err.code === 'canceled')
              ) {
                throw new LgsvrError('canceled', 'Turn canceled', {
                  retryable: false,
                  cause: request.signal?.reason ?? err,
                });
              }
              reportRecoveryFailure('runtime: fork conversation', err);
              return false;
            }
          };

          const forkCandidates = await this.#findVerifiedForkCandidates(
            host,
            sessionKey!,
            incomingPrefixKeys,
            runHostGeneration,
            request.signal,
            turnResetEpoch,
          );

          for (const candidate of forkCandidates) {
            if (!isEpochCurrent()) {
              break;
            }
            if (triedCascadeIds.has(candidate.sourceSession.cascadeId)) {
              continue;
            }
            if (await tryForkFromVerifiedCandidate(candidate)) {
              break;
            }
          }

          if (
            targetCascadeId === null &&
            isEpochCurrent() &&
            !request.signal?.aborted &&
            this.#canRunCrossSlotMigration(host.serverHandle) !== null
          ) {
            const forkedCrossSlot = await this.#tryForkCrossSlotPeer(
              host,
              incomingPrefixKeys,
              turnResetEpoch,
              runHostGeneration,
              request.signal,
              tryForkFromVerifiedCandidate,
            );
            if (
              !forkedCrossSlot &&
              targetCascadeId === null &&
              isEpochCurrent() &&
              !request.signal?.aborted
            ) {
              const postMigrationLocal = await this.#findVerifiedForkCandidates(
                host,
                sessionKey!,
                incomingPrefixKeys,
                runHostGeneration,
                request.signal,
                turnResetEpoch,
              );
              for (const candidate of postMigrationLocal) {
                if (!isEpochCurrent()) {
                  break;
                }
                if (triedCascadeIds.has(candidate.sourceSession.cascadeId)) {
                  continue;
                }
                if (await tryForkFromVerifiedCandidate(candidate)) {
                  break;
                }
              }
            }
          }
          if (
            targetCascadeId === null &&
            isPersistent &&
            revertFallback !== null &&
            currentSession !== undefined &&
            isEpochCurrent() &&
            !request.signal?.aborted
          ) {
            await tryInPlaceRevert(revertFallback);
          }
        }

        // -------------------------------------------------------------------
        // Step 6: Fresh cascade (StartCascade)
        // -------------------------------------------------------------------
        if (targetCascadeId === null || payload === null || pendingToolDelta === null) {
          const initialToolState = {
            advertisedToolDigests: new Map(this.#serverToolDigests),
            advertisedToolSchemaDigests: new Map(this.#serverToolSchemaDigests),
            knownTools: new Map(this.#serverToolDigests),
            routedViaCallTool: new Set<string>(),
          };
          const toolDelta = consumeToolDelta(initialToolState, clonedTools);
          const freshPayload = buildOutgoingTurnPayload({
            toolDeltaText: toolDelta.deltaText,
            deltaMessages: request.messages,
            resolvedModel,
          });

          if (isPersistent && sessionKey !== undefined && isEpochCurrent()) {
            await this.#ensureSessionCapacity(sessionKey);
          }

          const startRes = await host.client.startCascade(
            {
              source: 1,
              requestedModel: resolvedModelEnum,
            },
            { signal: request.signal },
          );

          targetCascadeId = startRes.cascadeId;
          baselineStepCount = 0;
          baselineMetaCount = 0;
          payload = freshPayload;
          pendingToolDelta = toolDelta;

          if (isPersistent && sessionKey !== undefined) {
            const freshSession: CascadeSession = {
              sessionId: sessionKey,
              cascadeId: targetCascadeId,
              modelId: request.modelId,
              modelEnum: resolvedModelEnum,
              dirty: false,
              verified: true,
              lastStepCount: 0,
              lastMetaCount: 0,
              turnAnchors: [],
              advertisedToolDigests: initialToolState.advertisedToolDigests,
              advertisedToolSchemaDigests: initialToolState.advertisedToolSchemaDigests,
              knownTools: initialToolState.knownTools,
              routedViaCallTool: initialToolState.routedViaCallTool,
              allowedTools: buildAllowedToolsMap(clonedTools),
              activeTurn: null,
              lastUsedAt: Date.now(),
            };

            let supersededCascadeId: string | null = null;
            if (isEpochCurrent()) {
              supersededCascadeId = this.#retireSupersededSession(
                currentSession,
                sessionKey,
                targetCascadeId,
              );
              this.#sessions.set(sessionKey, freshSession);
              currentSession = freshSession;
              this.#syncResidentToPersistedAndSave(freshSession);
            } else {
              orphanedResetCascadeId = targetCascadeId;
            }
            sessionForTurn = freshSession;

            if (
              supersededCascadeId !== null &&
              !this.#isCascadeTrackedLocally(supersededCascadeId)
            ) {
              void host.client
                .deleteCascadeTrajectory({ cascadeId: supersededCascadeId })
                .catch(reportDeleteFailure);
            }
          } else {
            ephemeralCascadeId = targetCascadeId;
            sessionForTurn = {
              sessionId: '',
              cascadeId: targetCascadeId,
              modelId: request.modelId,
              modelEnum: resolvedModelEnum,
              dirty: false,
              verified: true,
              lastStepCount: 0,
              lastMetaCount: 0,
              turnAnchors: [],
              advertisedToolDigests: initialToolState.advertisedToolDigests,
              advertisedToolSchemaDigests: initialToolState.advertisedToolSchemaDigests,
              knownTools: initialToolState.knownTools,
              routedViaCallTool: initialToolState.routedViaCallTool,
              allowedTools: buildAllowedToolsMap(clonedTools),
              activeTurn: null,
              lastUsedAt: Date.now(),
            };
          }
        }

        const boundSession = sessionForTurn!;
        boundSession.allowedTools = buildAllowedToolsMap(clonedTools);
        boundSession.modelId = request.modelId;
        boundSession.modelEnum = resolvedModelEnum;
        boundSession.lastUsedAt = Date.now();

        if (isPersistent) {
          boundSession.dirty = true;
          saveResidentIfCurrent(boundSession);
        }

        const committedDelta = pendingToolDelta;
        committedInitialDelta = false;
        const wrappedClient: TurnCoordinatorClient = {
          sendUserCascadeMessage: async (req, opts) => {
            const res = await host.client.sendUserCascadeMessage(req, opts);
            if (!committedInitialDelta) {
              committedInitialDelta = true;
              boundSession.knownTools = committedDelta.nextKnown;
              boundSession.routedViaCallTool = committedDelta.nextRouted;
              if (isPersistent) {
                saveResidentIfCurrent(boundSession);
              }
            }
            return res;
          },
          streamAgentStateUpdates: (req, opts) =>
            host.client.streamAgentStateUpdates(req, opts),
          getCascadeTrajectorySteps: (req, opts) =>
            host.client.getCascadeTrajectorySteps(req, opts),
          getCascadeTrajectoryGeneratorMetadata: (req, opts) =>
            host.client.getCascadeTrajectoryGeneratorMetadata(req, opts),
          cancelCascadeInvocation: (req, opts) =>
            host.client.cancelCascadeInvocation(req, opts),
        };

        const initialTurn = new TurnCoordinator({
          client: wrappedClient,
          cascadeId: targetCascadeId,
          baselineStepCount,
          baselineMetaCount,
          expectedPreToolPrefixKeys: incomingPrefixKeys,
          maxParallelTools: this.#config.maxParallelTools,
          microSettleMs: this.#config.microSettleMs,
          cancelTimeoutMs: this.#config.cancelTimeoutMs,
          inactivityTimeoutMs: this.#config.turnInactivityTimeoutMs,
          settleCancelOnAbort: isPersistent,
        });

        drainState.activeTurn = initialTurn;
        if (isPersistent && isEpochCurrent()) {
          boundSession.activeTurn = initialTurn;
        } else {
          this.#activeEphemeralTurns.add(initialTurn);
        }

        host.mcpBridge.registerCascadeHandler(
          targetCascadeId,
          createCascadeMcpHandler(boundSession, initialTurn),
        );

        yield* this.#drainTurnWithContinuations({
          host,
          lease,
          boundSession,
          initialStream: initialTurn.start({
            items: [{ text: payload.text }],
            ...(payload.media.length > 0 ? { media: payload.media } : {}),
            modelEnum: resolvedModelEnum,
            systemPrompt: nativeSystemPrompt,
            signal: request.signal,
          }),
          isPersistent,
          allowContinuation: !request.ephemeral && this.#config.longDecodeContinuations > 0,
          turnResetEpoch,
          incomingPrefixKeys,
          resolvedModelEnum,
          nativeSystemPrompt,
          signal: request.signal,
          saveResidentIfCurrent,
          state: drainState as {
            activeTurn: ActiveTurnHandle;
            parkedForContinuation: boolean;
            outcome: TurnExecutionOutcome;
          },
        });
      } finally {
        if (!drainState.parkedForContinuation) {
          try {
            const currentActiveTurn = drainState.activeTurn;
            if (currentActiveTurn !== null) {
              this.#activeEphemeralTurns.delete(currentActiveTurn);
            }

            if (currentActiveTurn !== null && !drainState.outcome.settledDone) {
              if (isPersistent && sessionForTurn !== null) {
                const canAttemptCancelAnchor =
                  this.#canAttemptCancelAnchor({
                    session: sessionForTurn,
                    expectedEpoch: turnResetEpoch,
                    expectedHostGeneration: runHostGeneration,
                    signal: request.signal,
                    outcome: drainState.outcome,
                  }) && committedInitialDelta;

                await this.#settleInterruptedTurn({
                  session: sessionForTurn,
                  turn: currentActiveTurn,
                  origin: 'initial_turn',
                  anchorPrefixKeys: incomingPrefixKeys,
                  minExclusiveStepCount: baselineStepCount,
                  expectedEpoch: turnResetEpoch,
                  expectedHostGeneration: runHostGeneration,
                  canAttemptCancelAnchor,
                });
              } else {
                host.mcpBridge.unregisterCascadeHandler(currentActiveTurn.cascadeId);
                await currentActiveTurn.cancel();
              }
            } else if (isPersistent && sessionForTurn !== null) {
              this.#clearSettledTurnTracking(sessionForTurn, currentActiveTurn);
              if (!drainState.outcome.settledDone && sessionForTurn.cascadeId.length > 0) {
                sessionForTurn.dirty = true;
                saveResidentIfCurrent(sessionForTurn);
              }
            } else if (currentActiveTurn !== null) {
              host.mcpBridge.unregisterCascadeHandler(currentActiveTurn.cascadeId);
            }

            const deleteCid =
              ephemeralCascadeId ??
              (orphanedResetCascadeId ??
                (isPersistent && !isEpochCurrent() ? targetCascadeId : null));
            if (deleteCid !== null && this.#client !== null) {
              await this.#client
                .deleteCascadeTrajectory({ cascadeId: deleteCid })
                .catch(reportDeleteFailure);
            }
          } finally {
            lease.releaseActive();
          }
        }
      }
    } finally {
      releaseSessionLock();
    }
  }

  async dispose(): Promise<void> {
    if (this.#disposePromise !== null) {
      return this.#disposePromise;
    }

    this.#disposed = true;
    this.#hostGeneration += 1;
    this.#activeCascadeTurns = 0;
    this.#disposePromise = this.#performDispose();
    return this.#disposePromise;
  }

  // -------------------------------------------------------------------------
  // Internal: Host Startup, Crash Recovery & Disposal
  // -------------------------------------------------------------------------

  async #ensureStarted(signal?: AbortSignal): Promise<StartedHost> {
    if (this.#disposed) {
      throw new LgsvrError('failed_precondition', 'LgsvrRuntime has been disposed', {
        retryable: false,
      });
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

    return await new Promise<StartedHost>((resolveHost, rejectHost) => {
      if (signal.aborted) {
        rejectHost(
          new LgsvrError('canceled', 'Operation canceled', {
            retryable: false,
            cause: signal.reason,
          }),
        );
        return;
      }

      const onAbort = (): void => {
        rejectHost(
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
          resolveHost(host);
        },
        (err) => {
          signal.removeEventListener('abort', onAbort);
          rejectHost(err);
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
          await createdBridge.close().catch(reportBridgeCloseFailure);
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
        await serverHandle.dispose().catch((err) => reportError('runtime: dispose server', err));
        const bridge = this.#mcpBridge;
        this.#mcpBridge = null;
        if (bridge !== null) {
          await bridge.close().catch(reportBridgeCloseFailure);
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
      this.#serverSyncedOnce = false;
      this.#serverToolsDigest = null;
      this.#serverTools.clear();
      this.#serverToolDigests.clear();
      this.#serverToolSchemaDigests.clear();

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

      if (this.#quotaDisplayModeDirty && this.#quotaDisplayMode !== null) {
        const quotaHomeDir = this.#resolveQuotaHomeDir();
        if (quotaHomeDir !== undefined) {
          try {
            this.#writeJsonFileAtomicSync(
              quotaHomeDir,
              'quota-display.json',
              { mode: this.#quotaDisplayMode },
              'quota-display.json',
            );
            this.#loadedQuotaModeHomeDir = quotaHomeDir;
          } catch (err) {
            reportError('runtime: flush quota-display.json', err);
          }
          this.#quotaDisplayModeDirty = false;
        }
      }

      this.#ensurePersistedLoaded();

      serverHandle.onExit((_code, _sig) => {
        this.#handleServerExit(serverHandle);
      });

      this.#ensureIdleSweepTimer();

      return { serverHandle, client, mcpBridge };
    } catch (err) {
      if (this.#disposed && this.#mcpBridge !== null) {
        const bridge = this.#mcpBridge;
        this.#mcpBridge = null;
        await bridge.close().catch(reportBridgeCloseFailure);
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

    const exitedHomeDir = this.#serverHandle?.persistentHomeDir;
    if (this.#catalogDiskLoadedHomeDir === null) {
      const catalogHomeDir = this.#resolveCatalogHomeDir();
      if (catalogHomeDir !== undefined) {
        this.#catalogDiskLoadedHomeDir = catalogHomeDir;
      }
    }

    this.#hostGeneration += 1;
    this.#activeCascadeTurns = 0;
    this.#serverHandle = null;
    this.#client = null;
    this.#serverSyncedOnce = false;
    this.#serverToolsDigest = null;
    this.#serverTools.clear();
    this.#serverToolDigests.clear();
    this.#serverToolSchemaDigests.clear();
    this.#verifiedPersistedCascades.clear();
    this.#catalogCache.invalidate();

    for (const ephTurn of Array.from(this.#activeEphemeralTurns)) {
      this.#activeEphemeralTurns.delete(ephTurn);
      this.#mcpBridge?.unregisterCascadeHandler(ephTurn.cascadeId);
      void ephTurn.cancel({ skipRpc: true });
    }

    let needsSave = false;
    for (const session of this.#sessions.values()) {
      if (session.cascadeId.length > 0) {
        this.#mcpBridge?.unregisterCascadeHandler(session.cascadeId);
      }
      const turn = session.activeTurn;
      const wasParked = this.#parkedSessions.delete(session.sessionId);
      session.activeTurn = null;
      session.verified = false;
      if (turn !== null || wasParked) {
        session.dirty = true;
      }
      if (session.cascadeId.length > 0) {
        this.#persistedSessions.set(session.sessionId, serializeSessionForDisk(session));
        needsSave = true;
      }
      if (turn !== null) {
        void turn.cancel({ skipRpc: true });
      }
    }

    this.#parkedSessions.clear();

    if (needsSave && exitedHomeDir !== undefined) {
      this.#persistSessionsSync(exitedHomeDir);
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

    if (this.#startAbortController !== null) {
      this.#startAbortController.abort(disposeErr);
      this.#startAbortController = null;
    }
    const pendingStart = this.#startPromise;
    this.#startPromise = null;

    // Reject all queued refresh-mutex waiters
    const refreshWaiters = this.#refreshMutexQueue.splice(0, this.#refreshMutexQueue.length);
    for (const waiter of refreshWaiters) {
      if (waiter.signal && waiter.onAbort) {
        waiter.signal.removeEventListener('abort', waiter.onAbort);
      }
      waiter.reject(disposeErr);
    }

    // Reject all queued per-session lock waiters
    for (const queue of this.#sessionLocks.values()) {
      const waiters = queue.waiters.splice(0, queue.waiters.length);
      for (const waiter of waiters) {
        if (waiter.signal && waiter.onAbort) {
          waiter.signal.removeEventListener('abort', waiter.onAbort);
        }
        waiter.reject(disposeErr);
      }
    }
    this.#sessionLocks.clear();

    const ephTurns = Array.from(this.#activeEphemeralTurns);
    this.#activeEphemeralTurns.clear();

    const sessions = Array.from(this.#sessions.values());
    this.#parkedSessions.clear();

    let persistDirty = false;
    for (const session of sessions) {
      if (session.activeTurn !== null) {
        session.dirty = true;
        if (session.cascadeId.length > 0) {
          this.#persistedSessions.set(session.sessionId, serializeSessionForDisk(session));
          persistDirty = true;
        }
      }
    }
    if (persistDirty) {
      try {
        this.#persistSessionsSync();
      } catch (err) {
        reportError('runtime: save sessions.json on shutdown', err);
      }
    }

    this.#sessions.clear();
    this.#verifiedPersistedCascades.clear();

    await Promise.all([
      ...ephTurns.map(async (turn) => {
        this.#mcpBridge?.unregisterCascadeHandler(turn.cascadeId);
        await turn.cancel().catch(reportCancelFailure);
      }),
      ...sessions.map(async (session) => {
        if (session.cascadeId.length > 0) {
          this.#mcpBridge?.unregisterCascadeHandler(session.cascadeId);
        }
        const turn = session.activeTurn;
        session.activeTurn = null;
        if (turn !== null) {
          await turn.cancel().catch(reportCancelFailure);
        }
      }),
    ]);

    if (pendingStart !== null) {
      await pendingStart.catch(() => undefined);
    }

    const serverHandle = this.#serverHandle;
    const mcpBridge = this.#mcpBridge;
    this.#serverHandle = null;
    this.#client = null;
    this.#mcpBridge = null;
    this.#serverSyncedOnce = false;
    this.#serverToolsDigest = null;
    this.#serverTools.clear();
    this.#serverToolDigests.clear();
    this.#serverToolSchemaDigests.clear();
    this.#activeCascadeTurns = 0;
    this.#catalogCache.invalidate();

    if (serverHandle !== null) {
      await serverHandle.dispose().catch((err) => reportError('runtime: dispose server', err));
    }
    if (mcpBridge !== null) {
      await mcpBridge.close().catch(reportBridgeCloseFailure);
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
      void this.sweepIdleSessions().catch((err) => reportError('runtime: sweep idle sessions', err));
    }, intervalMs);
    this.#idleSweepTimer.unref();
  }

  // -------------------------------------------------------------------------
  // Internal: Per-Session FIFO Locks & #toolRefreshMutex Turn Leases
  // -------------------------------------------------------------------------

  #acquireSessionLock(sessionId: string, signal?: AbortSignal): Promise<() => void> {
    if (this.#disposed) {
      return Promise.reject(
        new LgsvrError('failed_precondition', 'LgsvrRuntime has been disposed', {
          retryable: false,
        }),
      );
    }

    let queue = this.#sessionLocks.get(sessionId);
    if (queue === undefined) {
      queue = { locked: false, waiters: [] };
      this.#sessionLocks.set(sessionId, queue);
    }

    const activeQueue = queue;
    const createRelease = (): (() => void) => {
      let released = false;
      return () => {
        if (released) {
          return;
        }
        released = true;
        const next = activeQueue.waiters.shift();
        if (next !== undefined) {
          if (next.signal && next.onAbort) {
            next.signal.removeEventListener('abort', next.onAbort);
          }
          next.resolve();
        } else {
          activeQueue.locked = false;
          if (this.#sessionLocks.get(sessionId) === activeQueue) {
            this.#sessionLocks.delete(sessionId);
          }
        }
      };
    };

    // Acquire immediately when free (including pre-aborted signals so Step 0 runs safely under lock).
    if (!activeQueue.locked) {
      activeQueue.locked = true;
      return Promise.resolve(createRelease());
    }

    if (signal?.aborted) {
      return Promise.reject(
        new LgsvrError('canceled', 'Turn canceled while waiting for session lock', {
          retryable: false,
          cause: signal.reason,
        }),
      );
    }

    return new Promise<() => void>((resolveLock, rejectLock) => {
      const waiter: MutexWaiter = {
        resolve: () => resolveLock(createRelease()),
        reject: rejectLock,
        signal,
      };

      if (signal) {
        const onAbort = (): void => {
          const idx = activeQueue.waiters.indexOf(waiter);
          if (idx !== -1) {
            activeQueue.waiters.splice(idx, 1);
          }
          if (!activeQueue.locked && activeQueue.waiters.length === 0) {
            this.#sessionLocks.delete(sessionId);
          }
          rejectLock(
            new LgsvrError('canceled', 'Turn canceled while waiting for session lock', {
              retryable: false,
              cause: signal.reason,
            }),
          );
        };
        waiter.onAbort = onAbort;
        signal.addEventListener('abort', onAbort, { once: true });
      }

      activeQueue.waiters.push(waiter);
    });
  }

  #acquireRefreshMutex(signal?: AbortSignal): Promise<() => void> {
    if (this.#disposed) {
      return Promise.reject(
        new LgsvrError('failed_precondition', 'LgsvrRuntime has been disposed', {
          retryable: false,
        }),
      );
    }
    if (signal?.aborted) {
      return Promise.reject(
        new LgsvrError('canceled', 'Turn canceled', {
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
        const next = this.#refreshMutexQueue.shift();
        if (next !== undefined) {
          if (next.signal && next.onAbort) {
            next.signal.removeEventListener('abort', next.onAbort);
          }
          next.resolve();
        } else {
          this.#refreshMutexLocked = false;
        }
      };
    };

    if (!this.#refreshMutexLocked) {
      this.#refreshMutexLocked = true;
      return Promise.resolve(createRelease());
    }

    return new Promise<() => void>((resolveMutex, rejectMutex) => {
      const waiter: MutexWaiter = {
        resolve: () => resolveMutex(createRelease()),
        reject: rejectMutex,
        signal,
      };

      if (signal) {
        const onAbort = (): void => {
          const idx = this.#refreshMutexQueue.indexOf(waiter);
          if (idx !== -1) {
            this.#refreshMutexQueue.splice(idx, 1);
          }
          rejectMutex(
            new LgsvrError('canceled', 'Turn canceled', {
              retryable: false,
              cause: signal.reason,
            }),
          );
        };
        waiter.onAbort = onAbort;
        signal.addEventListener('abort', onAbort, { once: true });
      }

      this.#refreshMutexQueue.push(waiter);
    });
  }

  #createActiveTurnLease(): TurnLease {
    const leaseGen = this.#hostGeneration;
    let holdsActive = true;
    return {
      releaseActive: () => {
        if (!holdsActive || this.#hostGeneration !== leaseGen) {
          holdsActive = false;
          return;
        }
        holdsActive = false;
        this.#activeCascadeTurns = Math.max(0, this.#activeCascadeTurns - 1);
      },
      transferToParked: (sessionId: string) => {
        if (!holdsActive || this.#hostGeneration !== leaseGen) {
          holdsActive = false;
          return;
        }
        // Transfer to #parkedSessions BEFORE decrementing #activeCascadeTurns
        // so (#activeCascadeTurns + #parkedSessions.size) never drops to 0 mid-park.
        this.#parkedSessions.add(sessionId);
        holdsActive = false;
        this.#activeCascadeTurns = Math.max(0, this.#activeCascadeTurns - 1);
      },
    };
  }

  async #acquireStep1TurnLease(
    expectedSession: CascadeSession,
    expectedTurn: ActiveTurnHandle,
    signal?: AbortSignal,
  ): Promise<{ host: StartedHost; lease: TurnLease } | null> {
    const releaseMutex = await this.#acquireRefreshMutex(signal);
    try {
      if (this.#disposed) {
        throw new LgsvrError('failed_precondition', 'LgsvrRuntime has been disposed', {
          retryable: false,
        });
      }
      if (signal?.aborted) {
        throw new LgsvrError('canceled', 'Turn canceled', {
          retryable: false,
          cause: signal.reason,
        });
      }

      if (
        this.#sessions.get(expectedSession.sessionId) !== expectedSession ||
        expectedSession.activeTurn !== expectedTurn ||
        this.#serverHandle === null ||
        this.#client === null ||
        this.#mcpBridge === null
      ) {
        return null;
      }

      const host: StartedHost = {
        serverHandle: this.#serverHandle,
        client: this.#client,
        mcpBridge: this.#mcpBridge,
      };

      this.#activeCascadeTurns += 1;
      this.#parkedSessions.delete(expectedSession.sessionId);
      return { host, lease: this.#createActiveTurnLease() };
    } finally {
      releaseMutex();
    }
  }

  async #acquireTurnLeaseAndSyncTools(
    clonedTools: readonly PiToolDef[],
    signal?: AbortSignal,
  ): Promise<{ host: StartedHost; lease: TurnLease }> {
    const nextDigest = computeToolsDigest(clonedTools);

    while (true) {
      const host = await this.#ensureStarted(signal);
      const releaseMutex = await this.#acquireRefreshMutex(signal);

      try {
        if (this.#disposed) {
          throw new LgsvrError('failed_precondition', 'LgsvrRuntime has been disposed', {
            retryable: false,
          });
        }
        if (signal?.aborted) {
          throw new LgsvrError('canceled', 'Turn canceled', {
            retryable: false,
            cause: signal.reason,
          });
        }
        // Server exited while waiting for #toolRefreshMutex -> restart loop
        if (this.#serverHandle !== host.serverHandle || this.#client !== host.client) {
          continue;
        }

        // Branch 1 — Mandatory Initial Sync (!#serverSyncedOnce) or Idle Fast-Sync (#activeCascadeTurns === 0 && #parkedSessions.size === 0)
        if (
          !this.#serverSyncedOnce ||
          (this.#activeCascadeTurns === 0 && this.#parkedSessions.size === 0)
        ) {
          const genBeforeSync = this.#hostGeneration;
          this.#activeCascadeTurns += 1;
          const needsSync = !this.#serverSyncedOnce || nextDigest !== this.#serverToolsDigest;

          if (needsSync) {
            host.mcpBridge.setTools([...clonedTools, SYNTHETIC_CALL_TOOL_DEF]);
            try {
              await host.client.refreshMcpServers(
                { shallow: false, serverName: 'host' },
                { signal },
              );
            } catch (err) {
              if (this.#hostGeneration === genBeforeSync) {
                host.mcpBridge.setTools(
                  this.#serverSyncedOnce
                    ? [...this.#serverTools.values(), SYNTHETIC_CALL_TOOL_DEF]
                    : [],
                );
                this.#activeCascadeTurns = Math.max(0, this.#activeCascadeTurns - 1);
              }
              throw toLgsvrError(err);
            }

            if (
              this.#hostGeneration !== genBeforeSync ||
              this.#serverHandle !== host.serverHandle ||
              this.#client !== host.client
            ) {
              continue;
            }

            this.#serverTools.clear();
            this.#serverToolDigests.clear();
            this.#serverToolSchemaDigests.clear();
            for (const tool of clonedTools) {
              this.#serverTools.set(tool.name, tool);
              this.#serverToolDigests.set(tool.name, computeSingleToolDigest(tool));
              this.#serverToolSchemaDigests.set(tool.name, computeSingleToolSchemaDigest(tool));
            }
            this.#serverToolsDigest = nextDigest;
            this.#serverSyncedOnce = true;

            this.#updateIdleSessionsAdvertisedToolDigests();
          }

          return { host, lease: this.#createActiveTurnLease() };
        }

        // Branch 2 — Busy / Parked Non-Blocking (0 ms wait)
        this.#activeCascadeTurns += 1;
        return { host, lease: this.#createActiveTurnLease() };
      } finally {
        releaseMutex();
      }
    }
  }

  #updateIdleSessionsAdvertisedToolDigests(): void {
    this.#ensurePersistedLoaded();
    const nextFullObj = Object.fromEntries(this.#serverToolDigests);
    const nextSchemaObj = Object.fromEntries(this.#serverToolSchemaDigests);
    let updatedPersisted = false;

    for (const session of this.#sessions.values()) {
      if (session.activeTurn !== null || this.#parkedSessions.has(session.sessionId)) {
        continue;
      }
      session.advertisedToolDigests = new Map(this.#serverToolDigests);
      session.advertisedToolSchemaDigests = new Map(this.#serverToolSchemaDigests);
      if (session.cascadeId.length > 0) {
        this.#persistedSessions.set(session.sessionId, serializeSessionForDisk(session));
        updatedPersisted = true;
      }
    }

    for (const [sessionId, persisted] of this.#persistedSessions.entries()) {
      if (this.#sessions.has(sessionId)) {
        continue;
      }
      persisted.advertisedToolDigests = { ...nextFullObj };
      persisted.advertisedToolSchemaDigests = { ...nextSchemaObj };
      updatedPersisted = true;
    }

    if (updatedPersisted) {
      this.#persistSessionsSync();
    }
  }

  // -------------------------------------------------------------------------
  // Internal: Durable sessions.json, Eviction & Lazy Pure-RPC Verification
  // -------------------------------------------------------------------------

  #resolveCatalogHomeDir(): string | undefined {
    if (this.#testHost?.startServer !== undefined) {
      const fromConfig = this.#config.isolatedHome?.trim();
      return fromConfig && fromConfig.length > 0 ? resolve(fromConfig) : undefined;
    }
    if (this.#serverHandle?.rootHomeDir !== undefined) {
      return resolve(this.#serverHandle.rootHomeDir);
    }
    return resolveCandidateIsolatedHome(this.#config, process.env, false).resolvedHome;
  }

  #ensureCatalogHydratedFromDisk(): void {
    if (this.#disposed || this.#catalogCache.peek() !== null) {
      return;
    }
    const homeDir = this.#resolveCatalogHomeDir();
    if (homeDir === undefined) {
      return;
    }
    if (
      this.#catalogDiskLoadedHomeDir !== null &&
      samePath(this.#catalogDiskLoadedHomeDir, homeDir)
    ) {
      return;
    }
    this.#catalogDiskLoadedHomeDir = homeDir;

    try {
      assertSafePersistencePath(homeDir, 'model catalog home directory');
      const catalogPath = join(homeDir, 'model-catalog.json');
      assertSafePersistencePath(catalogPath, 'model-catalog.json');

      const st = lstatSync(catalogPath, { throwIfNoEntry: false });
      if (st === undefined) {
        return;
      }
      if (st.isSymbolicLink() || !st.isFile()) {
        reportError(
          'runtime: read model-catalog.json',
          new LgsvrError(
            'failed_precondition',
            `Refusing to read symlink or non-file model-catalog.json: ${catalogPath}`,
            { retryable: false },
          ),
        );
        return;
      }
      if (st.size > MAX_MODEL_CATALOG_DISK_BYTES) {
        reportError(
          'runtime: read model-catalog.json',
          new LgsvrError(
            'failed_precondition',
            `model-catalog.json exceeds maximum size (${st.size} > ${MAX_MODEL_CATALOG_DISK_BYTES} bytes)`,
            { retryable: false },
          ),
        );
        return;
      }

      let raw: string;
      for (let retry = 0; ; retry++) {
        try {
          raw = readFileSync(catalogPath, 'utf8');
          break;
        } catch (err) {
          const code = (err as NodeJS.ErrnoException | undefined)?.code;
          if (
            (code === 'EPERM' || code === 'EACCES' || code === 'EBUSY') &&
            retry < RENAME_MAX_RETRIES
          ) {
            sleepSyncBrief(10 * (retry + 1));
            continue;
          }
          throw err;
        }
      }

      const parsed = parsePersistedModelCatalog(raw);
      if (parsed === null) {
        reportError(
          'runtime: read model-catalog.json',
          new SyntaxError('Invalid model-catalog.json schema'),
        );
        return;
      }
      if (parsed.length > 0) {
        this.#catalogCache.seedFromDisk(parsed);
      }
    } catch (err) {
      reportError('runtime: read model-catalog.json', err);
    }
  }

  #persistCatalogSync(models: readonly CatalogModel[]): void {
    if (models.length === 0) {
      return;
    }
    const homeDir = this.#resolveCatalogHomeDir();
    if (homeDir === undefined) {
      return;
    }
    try {
      const payload = serializeModelCatalogForDisk(models);
      this.#writeJsonFileAtomicSync(
        homeDir,
        'model-catalog.json',
        payload,
        'model-catalog.json',
      );
      this.#catalogDiskLoadedHomeDir = homeDir;
    } catch (err) {
      reportError('runtime: write model-catalog.json', err);
    }
  }

  #resolveQuotaHomeDir(): string | undefined {
    if (this.#serverHandle === null) {
      return undefined;
    }
    if (this.#serverHandle.rootHomeDir !== undefined) {
      return resolve(this.#serverHandle.rootHomeDir);
    }
    if (this.#serverHandle.persistentHomeDir !== undefined) {
      return resolve(this.#serverHandle.persistentHomeDir);
    }
    if (this.#testHost?.startServer !== undefined) {
      const fromConfig = this.#config.isolatedHome?.trim();
      if (fromConfig && fromConfig.length > 0) {
        return resolve(fromConfig);
      }
      const fromEnv = getEnvCaseInsensitive(process.env, 'PI_AGY_LGSVR_HOME')?.trim();
      if (fromEnv && fromEnv.length > 0) {
        return resolve(fromEnv);
      }
    }
    return undefined;
  }

  #writeJsonFileAtomicSync(
    dirPath: string,
    fileName: string,
    payload: unknown,
    label: string,
  ): void {
    assertSafePersistencePath(dirPath, `${label} home directory`);
    mkdirSync(dirPath, { recursive: true, mode: 0o700 });
    const dirSt = lstatSync(dirPath, { throwIfNoEntry: false });
    if (dirSt === undefined || dirSt.isSymbolicLink() || !dirSt.isDirectory()) {
      throw new LgsvrError(
        'failed_precondition',
        `Invalid ${label} home directory: ${dirPath}`,
        { retryable: false },
      );
    }

    const targetPath = join(dirPath, fileName);
    assertSafePersistencePath(targetPath, label);
    const existingSt = lstatSync(targetPath, { throwIfNoEntry: false });
    if (existingSt !== undefined && (existingSt.isSymbolicLink() || !existingSt.isFile())) {
      throw new LgsvrError(
        'failed_precondition',
        `Refusing to overwrite symlink or non-file ${label}: ${targetPath}`,
        { retryable: false },
      );
    }

    this.#persistSeq += 1;
    const tmpPath = join(dirPath, `${fileName}.${process.pid}.${this.#persistSeq}.tmp`);
    try {
      writeFileSync(tmpPath, `${JSON.stringify(payload, null, 2)}\n`, {
        encoding: 'utf8',
        mode: 0o600,
      });
      if (process.platform !== 'win32') {
        try {
          chmodSync(tmpPath, 0o600);
        } catch (err) {
          reportError(`runtime: chmod ${label} temp file`, err);
        }
      }

      for (let retry = 0; ; retry++) {
        const preRenameSt = lstatSync(targetPath, { throwIfNoEntry: false });
        if (
          preRenameSt !== undefined &&
          (preRenameSt.isSymbolicLink() || !preRenameSt.isFile())
        ) {
          throw new LgsvrError(
            'failed_precondition',
            `Refusing to overwrite symlink or non-file ${label}: ${targetPath}`,
            { retryable: false },
          );
        }
        try {
          renameSync(tmpPath, targetPath);
          break;
        } catch (err) {
          const code = (err as NodeJS.ErrnoException | undefined)?.code;
          if (
            (code === 'EPERM' || code === 'EACCES' || code === 'EBUSY') &&
            retry < RENAME_MAX_RETRIES
          ) {
            sleepSyncBrief(10 * (retry + 1));
            continue;
          }
          throw err;
        }
      }
    } finally {
      if (existsSync(tmpPath)) {
        try {
          unlinkSync(tmpPath);
        } catch (err) {
          reportError(`runtime: remove ${label} temp file`, err);
        }
      }
    }
  }

  #deleteVerifiedPersistedBySessionId(sessionId: string): void {
    const prefix = `${sessionId}\0`;
    for (const key of this.#verifiedPersistedCascades) {
      if (key.startsWith(prefix)) {
        this.#verifiedPersistedCascades.delete(key);
      }
    }
  }

  #canRunCrossSlotMigration(serverHandle: ServerHandle): {
    persistentHomeDir: string;
    rootHomeDir: string;
  } | null {
    if (
      serverHandle.persistentHomeDir === undefined ||
      serverHandle.rootHomeDir === undefined
    ) {
      return null;
    }
    const persistentHomeDir = resolve(serverHandle.persistentHomeDir);
    const rootHomeDir = resolve(serverHandle.rootHomeDir);
    if (
      this.#sessionsLoadCorruptedHomeDir !== null &&
      samePath(this.#sessionsLoadCorruptedHomeDir, persistentHomeDir)
    ) {
      return null;
    }
    return { persistentHomeDir, rootHomeDir };
  }

  #readSlotSessionsFileSync(slotDir: string): PersistedCascadeSession[] | null {
    assertSafePersistencePath(slotDir, 'sibling slot directory');
    const sessionsPath = join(slotDir, 'sessions.json');
    assertSafePersistencePath(sessionsPath, 'sibling sessions.json');
    const st = lstatSync(sessionsPath, { throwIfNoEntry: false });
    if (st === undefined) {
      return null;
    }
    if (st.isSymbolicLink() || !st.isFile()) {
      throw new LgsvrError(
        'failed_precondition',
        `Expected regular non-symlink file for sibling sessions.json: ${sessionsPath}`,
        { retryable: false },
      );
    }

    let rawText: string;
    try {
      rawText = readFileSync(sessionsPath, 'utf8');
    } catch (err) {
      reportError('runtime: read sibling sessions.json', err);
      return null;
    }

    const entries = parsePersistedSessionEntries(rawText);
    if (entries === null) {
      reportError('runtime: parse sibling sessions.json', new SyntaxError());
      return null;
    }
    return entries;
  }

  #pruneSessionFromSlotFileSync(slotDir: string, sessionId: string): void {
    try {
      const entries = this.#readSlotSessionsFileSync(slotDir);
      if (entries === null) {
        return;
      }
      const remaining = entries.filter((entry) => entry.sessionId !== sessionId);
      const payload: PersistedSessionsFile = {
        version: 1,
        sessions: remaining,
      };
      this.#writeJsonFileAtomicSync(slotDir, 'sessions.json', payload, 'sibling sessions.json');
    } catch (err) {
      reportError('runtime: prune sibling sessions.json', err);
    }
  }

  #isCascadeTrackedLocally(cascadeId: string): boolean {
    for (const session of this.#sessions.values()) {
      if (session.cascadeId === cascadeId) {
        return true;
      }
    }
    for (const persisted of this.#persistedSessions.values()) {
      if (persisted.cascadeId === cascadeId) {
        return true;
      }
    }
    return false;
  }

  #findLocallyTrackedSessionByCascadeId(cascadeId: string): {
    peerId: string;
    snapshot: CascadeSession;
    isResident: boolean;
    residentRef: CascadeSession | undefined;
  } | null {
    for (const resident of this.#sessions.values()) {
      if (resident.cascadeId === cascadeId) {
        return {
          peerId: resident.sessionId,
          snapshot: cloneSessionSnapshot(resident),
          isResident: true,
          residentRef: resident,
        };
      }
    }
    for (const [peerId, persisted] of this.#persistedSessions.entries()) {
      if (persisted.cascadeId === cascadeId) {
        const snapshot = hydrateSessionFromDisk(persisted);
        if (this.#verifiedPersistedCascades.has(verifiedCascadeKey(peerId, persisted.cascadeId))) {
          snapshot.verified = true;
        }
        return {
          peerId,
          snapshot,
          isResident: false,
          residentRef: undefined,
        };
      }
    }
    return null;
  }

  async #tryMigrateCrossSlotDirectSession(
    host: StartedHost,
    sessionKey: string,
    incomingPrefixKeys: readonly string[],
    turnResetEpoch: number,
    expectedHostGeneration: number,
    signal?: AbortSignal,
  ): Promise<CascadeSession | undefined> {
    const slotDirs = this.#canRunCrossSlotMigration(host.serverHandle);
    if (slotDirs === null) {
      return undefined;
    }
    const { persistentHomeDir, rootHomeDir } = slotDirs;
    const isEpochCurrent = (): boolean => this.#resetEpoch === turnResetEpoch;

    let siblings: string[];
    try {
      siblings = enumerateSiblingSlotDirs(rootHomeDir, persistentHomeDir);
    } catch (err) {
      reportError('runtime: cross-slot enumerate siblings', err);
      return undefined;
    }

    interface DirectCandidate {
      siblingDir: string;
      cascadeId: string;
      matchLen: number;
      lastUsedAt: number;
    }

    const candidates: DirectCandidate[] = [];
    for (const siblingDir of siblings) {
      if (!isEpochCurrent() || signal?.aborted) {
        return undefined;
      }
      try {
        const lockRes = withIdleSlotLock(siblingDir, () => {
          const entries = this.#readSlotSessionsFileSync(siblingDir);
          if (entries === null) {
            return null;
          }
          const entry = entries.find(
            (e) => e.sessionId === sessionKey && e.ownerSessionId === undefined,
          );
          if (entry === undefined) {
            return null;
          }
          const snapshot = hydrateSessionFromDisk(entry);
          if (snapshot.turnAnchors.length === 0) {
            return null;
          }
          const match = findLongestMatchingAnchorAnyTail(snapshot.turnAnchors, incomingPrefixKeys);
          if (match === null) {
            return null;
          }
          return {
            siblingDir,
            cascadeId: entry.cascadeId,
            matchLen: match.anchor.prefixKeys.length,
            lastUsedAt: entry.lastUsedAt,
          };
        });
        if (lockRes.acquired && lockRes.value !== null) {
          candidates.push(lockRes.value);
        }
      } catch (err) {
        reportError('runtime: cross-slot sibling', err);
        continue;
      }
    }

    candidates.sort((a, b) => {
      if (b.matchLen !== a.matchLen) {
        return b.matchLen - a.matchLen;
      }
      return b.lastUsedAt - a.lastUsedAt;
    });

    let committedAdopted: PersistedCascadeSession | null = null;
    for (const candidate of candidates) {
      if (!isEpochCurrent() || signal?.aborted) {
        return undefined;
      }
      let overflowCascades: string[] = [];
      try {
        const lockRes = withIdleSlotLock(candidate.siblingDir, () => {
          const entries = this.#readSlotSessionsFileSync(candidate.siblingDir);
          if (entries === null) {
            return null;
          }
          const entry = entries.find(
            (e) =>
              e.sessionId === sessionKey &&
              e.cascadeId === candidate.cascadeId &&
              e.ownerSessionId === undefined,
          );
          if (entry === undefined) {
            return null;
          }
          if (this.#isCascadeTrackedLocally(entry.cascadeId)) {
            return null;
          }
          const stageRes = stageAndCommitTrajectoryDb({
            sourceSlotDir: candidate.siblingDir,
            targetHomeDir: persistentHomeDir,
            cascadeId: entry.cascadeId,
            overwriteExistingTarget: true,
          });
          if (stageRes !== 'migrated') {
            return null;
          }

          const adopted: PersistedCascadeSession = {
            ...entry,
            lastUsedAt: Date.now(),
          };
          this.#persistedSessions.set(sessionKey, adopted);
          let persistedOverflow: string[];
          try {
            persistedOverflow = this.#persistSessionsSync(persistentHomeDir);
          } catch (persistErr) {
            this.#persistedSessions.delete(sessionKey);
            try {
              removeTrajectoryDb(persistentHomeDir, entry.cascadeId);
            } catch (rollbackErr) {
              reportError('runtime: rollback target trajectory', rollbackErr);
            }
            throw persistErr;
          }

          this.#pruneSessionFromSlotFileSync(candidate.siblingDir, sessionKey);
          removeTrajectoryDb(candidate.siblingDir, entry.cascadeId);
          return { adopted, overflowCascades: persistedOverflow };
        });

        if (lockRes.acquired && lockRes.value !== null) {
          committedAdopted = lockRes.value.adopted;
          overflowCascades = lockRes.value.overflowCascades;
          break;
        }
      } catch (err) {
        reportError('runtime: cross-slot sibling', err);
        continue;
      } finally {
        if (overflowCascades.length > 0) {
          void this.#deleteServerCascadesBestEffort(overflowCascades);
        }
      }
    }

    if (committedAdopted === null) {
      return undefined;
    }

    if (signal?.aborted || !isEpochCurrent()) {
      return undefined;
    }
    await this.#ensureSessionCapacity(sessionKey);
    if (signal?.aborted || !isEpochCurrent()) {
      return undefined;
    }

    const migrated = hydrateSessionFromDisk(committedAdopted);
    this.#sessions.set(sessionKey, migrated);

    const verifiedOk = await this.#verifySessionTrajectory(
      host,
      migrated,
      expectedHostGeneration,
      signal,
      turnResetEpoch,
    );
    if (!verifiedOk) {
      if (isEpochCurrent() && this.#sessions.get(sessionKey) === migrated) {
        this.#sessions.delete(sessionKey);
      }
      return undefined;
    }
    if (!isEpochCurrent()) {
      return undefined;
    }
    return migrated;
  }

  async #tryForkCrossSlotPeer(
    host: StartedHost,
    incomingPrefixKeys: readonly string[],
    turnResetEpoch: number,
    expectedHostGeneration: number,
    signal: AbortSignal | undefined,
    tryForkFromVerifiedCandidate: (candidate: {
      sourceSession: CascadeSession;
      anchor: TurnAnchor;
      index: number;
    }) => Promise<boolean>,
  ): Promise<boolean> {
    const slotDirs = this.#canRunCrossSlotMigration(host.serverHandle);
    if (slotDirs === null) {
      return false;
    }
    const { persistentHomeDir, rootHomeDir } = slotDirs;
    const isEpochCurrent = (): boolean => this.#resetEpoch === turnResetEpoch;

    let siblings: string[];
    try {
      siblings = enumerateSiblingSlotDirs(rootHomeDir, persistentHomeDir);
    } catch (err) {
      reportError('runtime: cross-slot enumerate siblings', err);
      return false;
    }

    interface PeerCandidate {
      siblingDir: string;
      peerId: string;
      cascadeId: string;
      matchLen: number;
      lastUsedAt: number;
    }

    const candidates: PeerCandidate[] = [];
    for (const siblingDir of siblings) {
      if (!isEpochCurrent() || signal?.aborted) {
        return false;
      }
      try {
        const lockRes = withIdleSlotLock(siblingDir, () => {
          const entries = this.#readSlotSessionsFileSync(siblingDir);
          if (entries === null) {
            return [];
          }
          const matched: PeerCandidate[] = [];
          for (const entry of entries) {
            if (this.#sessions.has(entry.sessionId) || this.#persistedSessions.has(entry.sessionId)) {
              continue;
            }
            if (this.#isCascadeTrackedLocally(entry.cascadeId)) {
              continue;
            }
            const snapshot = hydrateSessionFromDisk(entry);
            if (snapshot.turnAnchors.length === 0) {
              continue;
            }
            const match = findLongestMatchingAnchorAnyTail(snapshot.turnAnchors, incomingPrefixKeys);
            if (match !== null) {
              matched.push({
                siblingDir,
                peerId: entry.sessionId,
                cascadeId: entry.cascadeId,
                matchLen: match.anchor.prefixKeys.length,
                lastUsedAt: entry.lastUsedAt,
              });
            }
          }
          return matched;
        });
        if (lockRes.acquired && lockRes.value.length > 0) {
          candidates.push(...lockRes.value);
        }
      } catch (err) {
        reportError('runtime: cross-slot sibling', err);
        continue;
      }
    }

    candidates.sort((a, b) => {
      if (b.matchLen !== a.matchLen) {
        return b.matchLen - a.matchLen;
      }
      return b.lastUsedAt - a.lastUsedAt;
    });

    for (const candidate of candidates) {
      if (!isEpochCurrent() || signal?.aborted) {
        break;
      }

      let peerId: string;
      let peerSnapshot: CascadeSession;
      let isResident: boolean;
      let residentRef: CascadeSession | undefined;

      const localReuseBeforeLock = this.#findLocallyTrackedSessionByCascadeId(candidate.cascadeId);
      if (localReuseBeforeLock !== null) {
        peerId = localReuseBeforeLock.peerId;
        peerSnapshot = localReuseBeforeLock.snapshot;
        isResident = localReuseBeforeLock.isResident;
        residentRef = localReuseBeforeLock.residentRef;
      } else if (
        this.#sessions.has(candidate.peerId) ||
        this.#persistedSessions.has(candidate.peerId)
      ) {
        continue;
      } else {
        let overflowCascades: string[] = [];
        let migratedAdopted: PersistedCascadeSession | null = null;
        let checkLocalReuseAfterMiss = false;

        try {
          const lockRes = withIdleSlotLock(candidate.siblingDir, () => {
            const entries = this.#readSlotSessionsFileSync(candidate.siblingDir);
            if (entries === null) {
              return { status: 'toctou_miss' as const };
            }
            const entry = entries.find(
              (e) => e.sessionId === candidate.peerId && e.cascadeId === candidate.cascadeId,
            );
            if (entry === undefined) {
              return { status: 'toctou_miss' as const };
            }
            if (
              this.#sessions.has(entry.sessionId) ||
              this.#persistedSessions.has(entry.sessionId) ||
              this.#isCascadeTrackedLocally(entry.cascadeId)
            ) {
              return { status: 'collision' as const };
            }
            const stageRes = stageAndCommitTrajectoryDb({
              sourceSlotDir: candidate.siblingDir,
              targetHomeDir: persistentHomeDir,
              cascadeId: entry.cascadeId,
              overwriteExistingTarget: true,
            });
            if (stageRes !== 'migrated') {
              return { status: 'skip' as const };
            }

            const adopted: PersistedCascadeSession = {
              ...entry,
              lastUsedAt: Date.now(),
            };
            this.#persistedSessions.set(entry.sessionId, adopted);
            let persistedOverflow: string[];
            try {
              persistedOverflow = this.#persistSessionsSync(persistentHomeDir);
            } catch (persistErr) {
              this.#persistedSessions.delete(entry.sessionId);
              try {
                removeTrajectoryDb(persistentHomeDir, entry.cascadeId);
              } catch (rollbackErr) {
                reportError('runtime: rollback target trajectory', rollbackErr);
              }
              throw persistErr;
            }

            this.#pruneSessionFromSlotFileSync(candidate.siblingDir, entry.sessionId);
            removeTrajectoryDb(candidate.siblingDir, entry.cascadeId);
            return {
              status: 'migrated' as const,
              adopted,
              overflowCascades: persistedOverflow,
            };
          });

          if (!lockRes.acquired) {
            checkLocalReuseAfterMiss = true;
          } else if (lockRes.value.status === 'toctou_miss') {
            checkLocalReuseAfterMiss = true;
          } else if (lockRes.value.status === 'migrated') {
            migratedAdopted = lockRes.value.adopted;
            overflowCascades = lockRes.value.overflowCascades;
          } else {
            continue;
          }
        } catch (err) {
          reportError('runtime: cross-slot sibling', err);
          continue;
        } finally {
          if (overflowCascades.length > 0) {
            void this.#deleteServerCascadesBestEffort(overflowCascades);
          }
        }

        if (checkLocalReuseAfterMiss) {
          const localReuseAfterMiss = this.#findLocallyTrackedSessionByCascadeId(
            candidate.cascadeId,
          );
          if (localReuseAfterMiss === null) {
            continue;
          }
          peerId = localReuseAfterMiss.peerId;
          peerSnapshot = localReuseAfterMiss.snapshot;
          isResident = localReuseAfterMiss.isResident;
          residentRef = localReuseAfterMiss.residentRef;
        } else {
          peerId = migratedAdopted!.sessionId;
          peerSnapshot = hydrateSessionFromDisk(migratedAdopted!);
          isResident = false;
          residentRef = undefined;
        }
      }

      const initialPersisted = this.#persistedSessions.get(peerId);
      const wasIdleBefore = this.#isPeerUnlockedAndIdle(
        peerId,
        this.#sessions.get(peerId),
        initialPersisted?.ownerSessionId,
      );
      let verifiedSource = peerSnapshot;
      if (!verifiedSource.verified) {
        if (this.#disposed || this.#hostGeneration !== expectedHostGeneration) {
          return false;
        }
        const res = await this.#computeTrajectoryVerification(host, verifiedSource, signal);
        if (
          this.#disposed ||
          this.#hostGeneration !== expectedHostGeneration ||
          !isEpochCurrent() ||
          signal?.aborted
        ) {
          return false;
        }
        const currentResident = this.#sessions.get(peerId);
        const currentPersisted = this.#persistedSessions.get(peerId);
        const stillIdle = this.#isPeerUnlockedAndIdle(
          peerId,
          currentResident,
          currentPersisted?.ownerSessionId,
        );
        const canWriteBack =
          !this.#disposed &&
          this.#hostGeneration === expectedHostGeneration &&
          isEpochCurrent() &&
          wasIdleBefore &&
          stillIdle &&
          (isResident
            ? currentResident !== undefined &&
              currentResident === residentRef &&
              currentResident.cascadeId === candidate.cascadeId
            : currentResident === undefined &&
              currentPersisted !== undefined &&
              currentPersisted.cascadeId === candidate.cascadeId);

        if (!res.ok) {
          if (canWriteBack) {
            if (currentResident !== undefined) {
              this.#sessions.delete(peerId);
            }
            this.#persistedSessions.delete(peerId);
            this.#deleteVerifiedPersistedBySessionId(peerId);
            this.#persistSessionsSync();
            if (res.staleCascadeIdToDelete !== null) {
              void host.client
                .deleteCascadeTrajectory({ cascadeId: res.staleCascadeIdToDelete })
                .catch(reportDeleteFailure);
            }
          }
          continue;
        }

        if (canWriteBack) {
          this.#verifiedPersistedCascades.add(
            verifiedCascadeKey(peerId, res.verifiedSnapshot.cascadeId),
          );
          if (currentResident !== undefined) {
            currentResident.turnAnchors = res.verifiedSnapshot.turnAnchors;
            currentResident.verified = true;
            currentResident.lastStepCount = res.verifiedSnapshot.lastStepCount;
            currentResident.lastMetaCount = res.verifiedSnapshot.lastMetaCount;
            currentResident.dirty = res.verifiedSnapshot.dirty;
            currentResident.advertisedToolDigests = res.verifiedSnapshot.advertisedToolDigests;
            currentResident.advertisedToolSchemaDigests =
              res.verifiedSnapshot.advertisedToolSchemaDigests;
            this.#syncResidentToPersistedAndSave(currentResident);
          } else {
            const nextPersisted = serializeSessionForDisk(
              res.verifiedSnapshot,
              currentPersisted?.ownerSessionId,
            );
            if (stableCanonicalJson(nextPersisted) !== stableCanonicalJson(currentPersisted)) {
              this.#persistedSessions.set(peerId, nextPersisted);
              this.#persistSessionsSync();
            }
          }
        }
        verifiedSource = res.verifiedSnapshot;
      }

      const verifiedMatch = findLongestMatchingAnchorAnyTail(
        verifiedSource.turnAnchors,
        incomingPrefixKeys,
      );
      if (verifiedMatch === null) {
        continue;
      }

      if (
        await tryForkFromVerifiedCandidate({
          sourceSession: verifiedSource,
          anchor: verifiedMatch.anchor,
          index: verifiedMatch.index,
        })
      ) {
        return true;
      }
    }

    return false;
  }

  #resolveSessionsHomeDir(overrideHomeDir?: string): string | undefined {
    if (overrideHomeDir !== undefined && overrideHomeDir.trim().length > 0) {
      return resolve(overrideHomeDir.trim());
    }
    if (this.#serverHandle?.persistentHomeDir !== undefined) {
      return resolve(this.#serverHandle.persistentHomeDir);
    }
    if (this.#testHost?.startServer !== undefined) {
      const fromConfig = this.#config.isolatedHome?.trim();
      if (fromConfig && fromConfig.length > 0) {
        return resolve(fromConfig);
      }
      const fromEnv = getEnvCaseInsensitive(process.env, 'PI_AGY_LGSVR_HOME')?.trim();
      if (fromEnv && fromEnv.length > 0) {
        return resolve(fromEnv);
      }
      return undefined;
    }
    return undefined;
  }

  #ensurePersistedLoaded(): void {
    const homeDir = this.#resolveSessionsHomeDir();
    if (
      homeDir === undefined ||
      (this.#loadedSessionsHomeDir !== null && samePath(this.#loadedSessionsHomeDir, homeDir))
    ) {
      return;
    }

    assertSafePersistencePath(homeDir, 'sessions home directory');
    const sessionsPath = join(homeDir, 'sessions.json');
    assertSafePersistencePath(sessionsPath, 'sessions.json');

    const st = lstatSync(sessionsPath, { throwIfNoEntry: false });
    this.#loadedSessionsHomeDir = homeDir;
    if (st === undefined) {
      return;
    }
    if (st.isSymbolicLink() || !st.isFile()) {
      throw new LgsvrError(
        'failed_precondition',
        `Expected regular non-symlink file for sessions.json: ${sessionsPath}`,
        { retryable: false },
      );
    }

    let rawText: string;
    try {
      rawText = readFileSync(sessionsPath, 'utf8');
    } catch (err) {
      reportError('runtime: read sessions.json', err);
      this.#sessionsLoadCorruptedHomeDir = homeDir;
      return;
    }

    const entries = parsePersistedSessionEntries(rawText);
    if (entries === null) {
      reportError('runtime: invalid sessions.json format or version', new SyntaxError());
      this.#sessionsLoadCorruptedHomeDir = homeDir;
      return;
    }

    if (
      this.#sessionsLoadCorruptedHomeDir !== null &&
      samePath(this.#sessionsLoadCorruptedHomeDir, homeDir)
    ) {
      this.#sessionsLoadCorruptedHomeDir = null;
    }

    entries.sort((a, b) => b.lastUsedAt - a.lastUsedAt);
    for (const entry of entries.slice(0, MAX_PERSISTED_SESSIONS)) {
      if (!this.#persistedSessions.has(entry.sessionId)) {
        this.#persistedSessions.set(entry.sessionId, entry);
      }
    }
  }

  #syncResidentToPersistedAndSave(session: CascadeSession): void {
    if (session.cascadeId.length > 0) {
      this.#persistedSessions.set(session.sessionId, serializeSessionForDisk(session));
    } else {
      this.#persistedSessions.delete(session.sessionId);
    }
    const overflowCascades = this.#persistSessionsSync();
    if (overflowCascades.length > 0) {
      void this.#deleteServerCascadesBestEffort(overflowCascades);
    }
  }

  /**
   * Atomically writes `<homeDir>/sessions.json` (`256` LRU) when durable storage is active,
   * returning any overflowed `cascadeId`s evicted beyond `MAX_PERSISTED_SESSIONS = 256`.
   */
  #persistSessionsSync(overrideHomeDir?: string): string[] {
    const homeDir = this.#resolveSessionsHomeDir(overrideHomeDir);

    // Keep resident sessions synchronized into #persistedSessions before LRU trimming
    for (const resident of this.#sessions.values()) {
      if (resident.cascadeId.length > 0) {
        this.#persistedSessions.set(resident.sessionId, serializeSessionForDisk(resident));
      }
    }

    const allEntries = Array.from(this.#persistedSessions.values()).sort(
      (a, b) => b.lastUsedAt - a.lastUsedAt,
    );

    const surviving: PersistedCascadeSession[] = [];
    const overflowCascades: string[] = [];

    for (const entry of allEntries) {
      const resident = this.#sessions.get(entry.sessionId);
      const pinned =
        resident !== undefined &&
        (resident.activeTurn !== null ||
          this.#parkedSessions.has(entry.sessionId) ||
          this.#sessionLocks.has(entry.sessionId));

      if (surviving.length < MAX_PERSISTED_SESSIONS || pinned) {
        surviving.push(entry);
      } else {
        this.#persistedSessions.delete(entry.sessionId);
        this.#sessions.delete(entry.sessionId);
        this.#verifiedPersistedCascades.delete(
          verifiedCascadeKey(entry.sessionId, entry.cascadeId),
        );
        if (entry.cascadeId.length > 0) {
          overflowCascades.push(entry.cascadeId);
        }
      }
    }

    if (
      homeDir === undefined ||
      (this.#sessionsLoadCorruptedHomeDir !== null &&
        samePath(this.#sessionsLoadCorruptedHomeDir, homeDir))
    ) {
      return overflowCascades;
    }

    const payload: PersistedSessionsFile = {
      version: 1,
      sessions: surviving,
    };
    this.#writeJsonFileAtomicSync(homeDir, 'sessions.json', payload, 'sessions.json');

    return overflowCascades;
  }

  #isSessionEvictable(session: CascadeSession, excludeSessionId?: string): boolean {
    if (excludeSessionId !== undefined && session.sessionId === excludeSessionId) {
      return false;
    }
    if (session.activeTurn !== null) {
      return false;
    }
    if (this.#parkedSessions.has(session.sessionId)) {
      return false;
    }
    if (this.#sessionLocks.has(session.sessionId)) {
      return false;
    }
    return true;
  }

  #evictResidentSessionToDiskMemoryOnly(victim: CascadeSession): void {
    if (victim.cascadeId.length > 0) {
      if (victim.verified) {
        this.#verifiedPersistedCascades.add(
          verifiedCascadeKey(victim.sessionId, victim.cascadeId),
        );
      }
      this.#persistedSessions.set(victim.sessionId, serializeSessionForDisk(victim));
    }
    this.#sessions.delete(victim.sessionId);
  }

  async #ensureSessionCapacity(incomingSessionId: string): Promise<void> {
    if (this.#sessions.has(incomingSessionId)) {
      return;
    }
    const maxSessions = Math.max(1, this.#config.maxLiveSessions);
    let evictedAny = false;

    while (this.#sessions.size >= maxSessions) {
      let victim: CascadeSession | null = null;
      for (const candidate of this.#sessions.values()) {
        if (!this.#isSessionEvictable(candidate, incomingSessionId)) {
          continue;
        }
        if (victim === null || candidate.lastUsedAt < victim.lastUsedAt) {
          victim = candidate;
        }
      }

      if (victim === null) {
        throw new LgsvrError(
          'resource_exhausted',
          `Maximum concurrent active sessions (${maxSessions}) reached`,
          { retryable: true },
        );
      }

      this.#evictResidentSessionToDiskMemoryOnly(victim);
      evictedAny = true;
    }

    if (evictedAny) {
      const overflowCascades = this.#persistSessionsSync();
      await this.#deleteServerCascadesBestEffort(overflowCascades);
    }
  }

  async #getOrReloadResidentSession(
    sessionId: string,
    expectedEpoch: number,
  ): Promise<CascadeSession | undefined> {
    if (this.#resetEpoch !== expectedEpoch) {
      return undefined;
    }
    const existing = this.#sessions.get(sessionId);
    if (existing !== undefined) {
      return existing;
    }

    this.#ensurePersistedLoaded();
    const persisted = this.#persistedSessions.get(sessionId);
    if (persisted === undefined || persisted.ownerSessionId !== undefined) {
      return undefined;
    }

    await this.#ensureSessionCapacity(sessionId);
    if (this.#resetEpoch !== expectedEpoch) {
      return undefined;
    }
    const hydrated = hydrateSessionFromDisk(persisted);
    if (this.#verifiedPersistedCascades.has(verifiedCascadeKey(sessionId, persisted.cascadeId))) {
      hydrated.verified = true;
    }
    this.#sessions.set(sessionId, hydrated);
    return hydrated;
  }

  async #computeTrajectoryVerification(
    host: StartedHost,
    snapshot: CascadeSession,
    signal?: AbortSignal,
  ): Promise<{
    ok: boolean;
    verifiedSnapshot: CascadeSession;
    staleCascadeIdToDelete: string | null;
  }> {
    const working = cloneSessionSnapshot(snapshot);

    if (working.verified) {
      return {
        ok: working.cascadeId.length > 0 && working.turnAnchors.length > 0,
        verifiedSnapshot: working,
        staleCascadeIdToDelete: null,
      };
    }

    if (working.cascadeId.length === 0) {
      working.turnAnchors = [];
      working.lastStepCount = 0;
      working.lastMetaCount = 0;
      working.dirty = false;
      working.verified = true;
      return { ok: false, verifiedSnapshot: working, staleCascadeIdToDelete: null };
    }

    let serverSteps: CortexStep[];
    let metaCount = 0;
    try {
      const [stepsRes, metaRes] = await Promise.all([
        fetchAllTrajectorySteps(host.client, working.cascadeId, { signal }),
        host.client.getCascadeTrajectoryGeneratorMetadata(
          { cascadeId: working.cascadeId },
          { signal },
        ),
      ]);
      serverSteps = stepsRes;
      metaCount = (metaRes.generatorMetadata ?? []).length;
    } catch (err) {
      if (signal?.aborted || (err instanceof LgsvrError && err.code === 'canceled')) {
        throw new LgsvrError('canceled', 'Turn canceled', {
          retryable: false,
          cause: signal?.reason ?? err,
        });
      }
      reportRecoveryFailure('runtime: verify cascade', err);
      working.cascadeId = '';
      working.turnAnchors = [];
      working.lastStepCount = 0;
      working.lastMetaCount = 0;
      working.dirty = false;
      working.verified = true;
      return { ok: false, verifiedSnapshot: working, staleCascadeIdToDelete: null };
    }

    const prunedAnchors = [...working.turnAnchors];
    while (
      prunedAnchors.length > 0 &&
      !isValidVerifiedAnchor(prunedAnchors[prunedAnchors.length - 1]!, serverSteps)
    ) {
      prunedAnchors.pop();
    }
    const validAnchors = prunedAnchors
      .filter((a) => isValidVerifiedAnchor(a, serverSteps))
      .map((a) => cloneTurnAnchor(a, metaCount));

    if (validAnchors.length === 0) {
      const staleCascadeId = working.cascadeId;
      working.cascadeId = '';
      working.turnAnchors = [];
      working.lastStepCount = 0;
      working.lastMetaCount = 0;
      working.dirty = false;
      working.verified = true;
      return {
        ok: false,
        verifiedSnapshot: working,
        staleCascadeIdToDelete: staleCascadeId,
      };
    }

    const latestValidAnchor = validAnchors[validAnchors.length - 1]!;
    working.turnAnchors = validAnchors;
    working.verified = true;
    working.lastStepCount = serverSteps.length;
    working.lastMetaCount = metaCount;
    working.dirty = working.dirty || serverSteps.length > latestValidAnchor.stepCount;
    working.advertisedToolDigests = new Map(this.#serverToolDigests);
    working.advertisedToolSchemaDigests = new Map(this.#serverToolSchemaDigests);

    return {
      ok: true,
      verifiedSnapshot: working,
      staleCascadeIdToDelete: null,
    };
  }

  async #verifySessionTrajectory(
    host: StartedHost,
    session: CascadeSession,
    expectedHostGeneration: number,
    signal?: AbortSignal,
    expectedEpoch?: number,
  ): Promise<boolean> {
    if (this.#disposed || this.#hostGeneration !== expectedHostGeneration) {
      return false;
    }
    const res = await this.#computeTrajectoryVerification(host, session, signal);
    if (this.#disposed || this.#hostGeneration !== expectedHostGeneration) {
      return false;
    }
    const epochCurrent = expectedEpoch === undefined || this.#resetEpoch === expectedEpoch;
    if (!res.ok) {
      session.cascadeId = '';
      session.turnAnchors = [];
      session.lastStepCount = 0;
      session.lastMetaCount = 0;
      session.dirty = false;
      session.verified = true;
      if (epochCurrent) {
        this.#persistedSessions.delete(session.sessionId);
        this.#deleteVerifiedPersistedBySessionId(session.sessionId);
        this.#persistSessionsSync();
      }
      if (res.staleCascadeIdToDelete !== null) {
        void host.client
          .deleteCascadeTrajectory({ cascadeId: res.staleCascadeIdToDelete })
          .catch(reportDeleteFailure);
      }
      return false;
    }

    session.turnAnchors = res.verifiedSnapshot.turnAnchors;
    session.verified = true;
    session.lastStepCount = res.verifiedSnapshot.lastStepCount;
    session.lastMetaCount = res.verifiedSnapshot.lastMetaCount;
    session.dirty = res.verifiedSnapshot.dirty;
    session.advertisedToolDigests = res.verifiedSnapshot.advertisedToolDigests;
    session.advertisedToolSchemaDigests = res.verifiedSnapshot.advertisedToolSchemaDigests;
    if (epochCurrent && this.#sessions.get(session.sessionId) === session) {
      this.#syncResidentToPersistedAndSave(session);
    }
    return true;
  }

  #archiveSessionToBranch(session: CascadeSession, ownerSessionId: string): void {
    if (session.cascadeId.length === 0 || session.turnAnchors.length === 0) {
      return;
    }
    const branchKey = makeArchivedBranchKey(session.cascadeId);
    const archived = serializeSessionForDisk(session, ownerSessionId);
    archived.sessionId = branchKey;
    this.#persistedSessions.set(branchKey, archived);
    this.#verifiedPersistedCascades.delete(
      verifiedCascadeKey(session.sessionId, session.cascadeId),
    );
    if (session.verified) {
      this.#verifiedPersistedCascades.add(verifiedCascadeKey(branchKey, session.cascadeId));
    }
  }

  #retireSupersededSession(
    currentSession: CascadeSession | undefined,
    sessionKey: string,
    newCascadeId: string,
  ): string | null {
    if (
      currentSession === undefined ||
      currentSession.cascadeId.length === 0 ||
      currentSession.cascadeId === newCascadeId
    ) {
      return null;
    }
    if (currentSession.verified && currentSession.turnAnchors.length > 0) {
      this.#archiveSessionToBranch(currentSession, sessionKey);
      return null;
    }
    return currentSession.cascadeId;
  }

  #hasStrictlyLongerOwnedBranchCandidate(
    sessionKey: string,
    currentCascadeId: string,
    incomingPrefixKeys: readonly string[],
    currentMatchLen: number,
  ): boolean {
    for (const persisted of this.#persistedSessions.values()) {
      if (
        persisted.ownerSessionId !== sessionKey ||
        persisted.cascadeId.length === 0 ||
        persisted.cascadeId === currentCascadeId
      ) {
        continue;
      }
      const snapshot = hydrateSessionFromDisk(persisted);
      const match = findLongestMatchingAnchorAnyTail(snapshot.turnAnchors, incomingPrefixKeys);
      if (match !== null && match.anchor.prefixKeys.length > currentMatchLen) {
        return true;
      }
    }
    return false;
  }

  #isPeerUnlockedAndIdle(
    peerId: string,
    resident: CascadeSession | undefined,
    ownerSessionId?: string,
  ): boolean {
    if (ownerSessionId !== undefined && this.#sessionLocks.has(ownerSessionId)) {
      return false;
    }
    return (
      !this.#sessionLocks.has(peerId) &&
      (resident === undefined || resident.activeTurn === null) &&
      !this.#parkedSessions.has(peerId)
    );
  }

  async #findVerifiedForkCandidates(
    host: StartedHost,
    targetSessionKey: string,
    incomingPrefixKeys: readonly string[],
    expectedHostGeneration: number,
    signal?: AbortSignal,
    expectedEpoch?: number,
  ): Promise<Array<{ sourceSession: CascadeSession; anchor: TurnAnchor; index: number }>> {
    if (
      this.#disposed ||
      this.#hostGeneration !== expectedHostGeneration ||
      (expectedEpoch !== undefined && this.#resetEpoch !== expectedEpoch)
    ) {
      return [];
    }
    this.#ensurePersistedLoaded();

    interface ForkCandidate {
      peerId: string;
      isSelf: boolean;
      isOwnedBranch: boolean;
      rankTier: 0 | 1 | 2;
      snapshot: CascadeSession;
      isResident: boolean;
      residentRef: CascadeSession | undefined;
      expectedCascadeId: string;
      wasIdleBefore: boolean;
      matchLen: number;
    }

    const candidates: ForkCandidate[] = [];

    for (const resident of this.#sessions.values()) {
      if (resident.cascadeId.length === 0) {
        continue;
      }
      const isSelf = resident.sessionId === targetSessionKey;
      if (isSelf && resident.activeTurn !== null) {
        continue;
      }
      const snapshot = cloneSessionSnapshot(resident);
      const match = findLongestMatchingAnchorAnyTail(snapshot.turnAnchors, incomingPrefixKeys);
      if (match !== null) {
        candidates.push({
          peerId: resident.sessionId,
          isSelf,
          isOwnedBranch: false,
          rankTier: isSelf ? 0 : 2,
          snapshot,
          isResident: true,
          residentRef: resident,
          expectedCascadeId: resident.cascadeId,
          wasIdleBefore: isSelf ? true : this.#isPeerUnlockedAndIdle(resident.sessionId, resident),
          matchLen: match.anchor.prefixKeys.length,
        });
      }
    }

    for (const [peerId, persisted] of this.#persistedSessions.entries()) {
      if (this.#sessions.has(peerId) || persisted.cascadeId.length === 0) {
        continue;
      }
      const isSelf = peerId === targetSessionKey;
      const isOwnedBranch = !isSelf && persisted.ownerSessionId === targetSessionKey;
      const snapshot = hydrateSessionFromDisk(persisted);
      if (this.#verifiedPersistedCascades.has(verifiedCascadeKey(peerId, persisted.cascadeId))) {
        snapshot.verified = true;
      }
      const match = findLongestMatchingAnchorAnyTail(snapshot.turnAnchors, incomingPrefixKeys);
      if (match !== null) {
        candidates.push({
          peerId,
          isSelf,
          isOwnedBranch,
          rankTier: isSelf ? 0 : isOwnedBranch ? 1 : 2,
          snapshot,
          isResident: false,
          residentRef: undefined,
          expectedCascadeId: persisted.cascadeId,
          wasIdleBefore:
            isSelf || isOwnedBranch
              ? true
              : this.#isPeerUnlockedAndIdle(peerId, undefined, persisted.ownerSessionId),
          matchLen: match.anchor.prefixKeys.length,
        });
      }
    }

    candidates.sort((a, b) => {
      if (b.matchLen !== a.matchLen) {
        return b.matchLen - a.matchLen;
      }
      return a.rankTier - b.rankTier;
    });

    const verifiedList: Array<{
      sourceSession: CascadeSession;
      anchor: TurnAnchor;
      index: number;
      rankTier: 0 | 1 | 2;
    }> = [];

    for (const candidate of candidates) {
      if (this.#disposed || this.#hostGeneration !== expectedHostGeneration) {
        break;
      }
      let verifiedSource = candidate.snapshot;
      if (!verifiedSource.verified) {
        const res = await this.#computeTrajectoryVerification(host, verifiedSource, signal);
        if (this.#disposed || this.#hostGeneration !== expectedHostGeneration) {
          break;
        }
        const currentResident = this.#sessions.get(candidate.peerId);
        const currentPersisted = this.#persistedSessions.get(candidate.peerId);
        const epochStillCurrent =
          expectedEpoch === undefined || this.#resetEpoch === expectedEpoch;
        const stillIdle = candidate.isSelf
          ? currentResident === undefined || currentResident.activeTurn === null
          : candidate.isOwnedBranch
            ? true
            : this.#isPeerUnlockedAndIdle(
                candidate.peerId,
                currentResident,
                currentPersisted?.ownerSessionId,
              );
        const canWriteBack =
          !this.#disposed &&
          this.#hostGeneration === expectedHostGeneration &&
          epochStillCurrent &&
          candidate.wasIdleBefore &&
          stillIdle &&
          (candidate.isResident
            ? currentResident !== undefined &&
              currentResident === candidate.residentRef &&
              currentResident.cascadeId === candidate.expectedCascadeId
            : currentResident === undefined &&
              currentPersisted !== undefined &&
              currentPersisted.cascadeId === candidate.expectedCascadeId);

        if (canWriteBack) {
          if (res.ok) {
            if (currentResident !== undefined) {
              currentResident.turnAnchors = res.verifiedSnapshot.turnAnchors;
              currentResident.verified = true;
              currentResident.lastStepCount = res.verifiedSnapshot.lastStepCount;
              currentResident.lastMetaCount = res.verifiedSnapshot.lastMetaCount;
              currentResident.dirty = res.verifiedSnapshot.dirty;
              currentResident.advertisedToolDigests =
                res.verifiedSnapshot.advertisedToolDigests;
              currentResident.advertisedToolSchemaDigests =
                res.verifiedSnapshot.advertisedToolSchemaDigests;
              this.#syncResidentToPersistedAndSave(currentResident);
            } else {
              this.#verifiedPersistedCascades.add(
                verifiedCascadeKey(candidate.peerId, candidate.expectedCascadeId),
              );
              const nextPersisted = serializeSessionForDisk(
                res.verifiedSnapshot,
                currentPersisted?.ownerSessionId,
              );
              if (stableCanonicalJson(nextPersisted) !== stableCanonicalJson(currentPersisted)) {
                this.#persistedSessions.set(candidate.peerId, nextPersisted);
                this.#persistSessionsSync();
              }
            }
          } else {
            if (currentResident !== undefined) {
              this.#sessions.delete(candidate.peerId);
            }
            this.#persistedSessions.delete(candidate.peerId);
            this.#deleteVerifiedPersistedBySessionId(candidate.peerId);
            this.#persistSessionsSync();
            if (res.staleCascadeIdToDelete !== null) {
              void host.client
                .deleteCascadeTrajectory({ cascadeId: res.staleCascadeIdToDelete })
                .catch(reportDeleteFailure);
            }
          }
        }

        if (!res.ok) {
          continue;
        }
        verifiedSource = res.verifiedSnapshot;
      }

      const verifiedMatch = findLongestMatchingAnchorAnyTail(
        verifiedSource.turnAnchors,
        incomingPrefixKeys,
      );
      if (verifiedMatch !== null) {
        verifiedList.push({
          sourceSession: verifiedSource,
          anchor: verifiedMatch.anchor,
          index: verifiedMatch.index,
          rankTier: candidate.rankTier,
        });
      }
    }

    verifiedList.sort((a, b) => {
      if (b.anchor.prefixKeys.length !== a.anchor.prefixKeys.length) {
        return b.anchor.prefixKeys.length - a.anchor.prefixKeys.length;
      }
      return a.rankTier - b.rankTier;
    });

    return verifiedList.map(({ sourceSession, anchor, index }) => ({
      sourceSession,
      anchor,
      index,
    }));
  }

  // -------------------------------------------------------------------------
  // Internal: Model Resolution, Catalog Notifications & Turn Continuation
  // -------------------------------------------------------------------------

  async #fetchCatalog(
    client: ConnectClient,
    options?: { force?: boolean; signal?: AbortSignal },
  ): Promise<CatalogModel[]> {
    const wasFreshHit =
      !options?.force && this.#catalogCache.isFresh() && this.#catalogCache.peek() !== null;
    const models = await this.#catalogCache.get(client, options);
    if (!wasFreshHit) {
      if (models.length > 0) {
        this.#persistCatalogSync(models);
      }
      if (this.#modelsChangedListeners.size > 0) {
        const snapshot = [...models];
        for (const listener of [...this.#modelsChangedListeners]) {
          try {
            listener(snapshot);
          } catch (err) {
            reportError('runtime: notify model listener', err);
          }
        }
      }
    }
    return models;
  }

  async #resolveModel(
    client: ConnectClient,
    modelId: string,
    signal?: AbortSignal,
  ): Promise<CatalogModel> {
    if (!this.#catalogCache.hasLiveSnapshot()) {
      await this.#fetchCatalog(client, { signal });
    }

    const found = this.#catalogCache.findModel(modelId);
    if (found !== undefined) {
      return found;
    }

    if (!this.#catalogCache.isFresh()) {
      await this.#fetchCatalog(client, { force: true, signal });
      const refreshed = this.#catalogCache.findModel(modelId);
      if (refreshed !== undefined) {
        return refreshed;
      }
    }

    throw new LgsvrError(
      'invalid_argument',
      `Unknown or unavailable model "${modelId}"`,
      { retryable: false },
    );
  }

  #mergeContinuationUsage(
    summedOutput: number,
    summedThinking: number,
    hasThinkingOutput: boolean,
    finalUsage: TurnUsage,
  ): TurnUsage {
    const input = finalUsage.input;
    const cacheRead = finalUsage.cacheRead;
    const cacheWrite = finalUsage.cacheWrite;
    const output = summedOutput + finalUsage.output;
    const thinkingOutput = summedThinking + (finalUsage.thinkingOutput ?? 0);
    const includeThinking =
      hasThinkingOutput || finalUsage.thinkingOutput !== undefined || thinkingOutput > 0;
    return {
      input,
      output,
      cacheRead,
      cacheWrite,
      ...(includeThinking ? { thinkingOutput } : {}),
      totalTokens: input + cacheRead + cacheWrite + output,
    };
  }

  async *#drainTurnWithContinuations(params: {
    host: StartedHost;
    lease: TurnLease;
    boundSession: CascadeSession;
    initialStream: AsyncIterable<TurnEvent>;
    isPersistent: boolean;
    allowContinuation: boolean;
    turnResetEpoch: number;
    incomingPrefixKeys: readonly string[];
    resolvedModelEnum: string;
    nativeSystemPrompt: string;
    signal?: AbortSignal;
    saveResidentIfCurrent: (session: CascadeSession) => void;
    state: {
      activeTurn: ActiveTurnHandle;
      parkedForContinuation: boolean;
      outcome: TurnExecutionOutcome;
    };
  }): AsyncGenerator<TurnEvent, void, undefined> {
    const {
      host,
      lease,
      boundSession,
      isPersistent,
      allowContinuation,
      turnResetEpoch,
      incomingPrefixKeys,
      resolvedModelEnum,
      nativeSystemPrompt,
      signal,
      saveResidentIfCurrent,
      state,
    } = params;

    let currentTurn = state.activeTurn;
    let currentStream = params.initialStream;
    let continuationCount = 0;
    let summedOutput = 0;
    let summedThinking = 0;
    let hasThinkingOutput = false;

    while (true) {
      let lengthDoneEvent: Extract<TurnEvent, { type: 'done' }> | null = null;

      for await (const rawEvent of currentStream) {
        if (rawEvent.type === 'tool_use') {
          const unwrappedCalls = unwrapYieldedToolCalls(rawEvent.toolCalls);
          const foldedUsage =
            continuationCount > 0
              ? this.#mergeContinuationUsage(
                  summedOutput,
                  summedThinking,
                  hasThinkingOutput,
                  rawEvent.usage,
                )
              : rawEvent.usage;
          if (isPersistent) {
            if (!this.#canParkSession(boundSession, currentTurn, turnResetEpoch)) {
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
            state.outcome.yieldedToolUse = true;
            state.parkedForContinuation = true;
            lease.transferToParked(boundSession.sessionId);
            continuationCount = 0;
            summedOutput = 0;
            summedThinking = 0;
            hasThinkingOutput = false;
            yield { type: 'tool_use', toolCalls: unwrappedCalls, usage: foldedUsage };
            continue;
          }
          state.outcome.yieldedToolUse = true;
          continuationCount = 0;
          summedOutput = 0;
          summedThinking = 0;
          hasThinkingOutput = false;
          yield { type: 'tool_use', toolCalls: unwrappedCalls, usage: foldedUsage };
          continue;
        }

        if (rawEvent.type === 'done') {
          const shouldContinue =
            allowContinuation &&
            rawEvent.stopReason === 'length' &&
            continuationCount < this.#config.longDecodeContinuations &&
            !signal?.aborted &&
            !this.#disposed &&
            (!isPersistent ||
              (this.#resetEpoch === turnResetEpoch &&
                this.#sessions.get(boundSession.sessionId) === boundSession &&
                boundSession.activeTurn === currentTurn));

          if (shouldContinue) {
            lengthDoneEvent = rawEvent;
            break;
          }

          const finalDoneEvent: Extract<TurnEvent, { type: 'done' }> =
            continuationCount > 0
              ? {
                  ...rawEvent,
                  usage: this.#mergeContinuationUsage(
                    summedOutput,
                    summedThinking,
                    hasThinkingOutput,
                    rawEvent.usage,
                  ),
                }
              : rawEvent;

          this.#recordTurnEvent(state.outcome, finalDoneEvent);
          if (
            isPersistent &&
            !this.#disposed &&
            this.#resetEpoch === turnResetEpoch &&
            this.#sessions.get(boundSession.sessionId) === boundSession &&
            boundSession.activeTurn === currentTurn
          ) {
            this.#finalizeSessionDone(
              boundSession,
              incomingPrefixKeys,
              state.outcome,
              currentTurn,
            );
          }
          yield finalDoneEvent;
          return;
        }

        this.#recordTurnEvent(state.outcome, rawEvent);
        if (rawEvent.type === 'error') {
          if (isPersistent) {
            const keepActiveTurnForCancelSettle =
              rawEvent.error.code === 'canceled' && signal?.aborted === true;
            if (!keepActiveTurnForCancelSettle && boundSession.activeTurn === currentTurn) {
              boundSession.activeTurn = null;
            }
            this.#parkedSessions.delete(boundSession.sessionId);
            boundSession.dirty = true;
            saveResidentIfCurrent(boundSession);
          }
        }
        yield rawEvent;
      }

      if (lengthDoneEvent === null) {
        return;
      }

      summedOutput += lengthDoneEvent.usage.output;
      if (lengthDoneEvent.usage.thinkingOutput !== undefined) {
        summedThinking += lengthDoneEvent.usage.thinkingOutput;
        hasThinkingOutput = true;
      }
      continuationCount += 1;
      state.outcome.usedContinuation = true;

      if (!isPersistent) {
        this.#activeEphemeralTurns.delete(currentTurn);
      }

      const continuationTurn = new TurnCoordinator({
        client: host.client,
        cascadeId: boundSession.cascadeId,
        baselineStepCount: lengthDoneEvent.finalStepCount,
        baselineMetaCount: lengthDoneEvent.finalMetaCount,
        expectedPreToolPrefixKeys: [...incomingPrefixKeys],
        maxParallelTools: this.#config.maxParallelTools,
        microSettleMs: this.#config.microSettleMs,
        cancelTimeoutMs: this.#config.cancelTimeoutMs,
        inactivityTimeoutMs: this.#config.turnInactivityTimeoutMs,
        allowEmptyOutput: true,
      });
      this.#continuationTurns.add(continuationTurn);

      currentTurn = continuationTurn;
      state.activeTurn = continuationTurn;
      if (isPersistent && this.#resetEpoch === turnResetEpoch) {
        boundSession.activeTurn = continuationTurn;
      } else {
        this.#activeEphemeralTurns.add(continuationTurn);
      }

      host.mcpBridge.registerCascadeHandler(
        boundSession.cascadeId,
        createCascadeMcpHandler(boundSession, continuationTurn),
      );

      currentStream = continuationTurn.start({
        items: [{ text: CONTINUE_PROMPT }],
        modelEnum: resolvedModelEnum,
        systemPrompt: nativeSystemPrompt,
        signal,
      });
    }
  }

  #canParkSession(
    session: CascadeSession,
    turn: ActiveTurnHandle,
    expectedEpoch: number,
  ): boolean {
    return (
      !this.#disposed &&
      this.#resetEpoch === expectedEpoch &&
      this.#sessions.get(session.sessionId) === session &&
      session.activeTurn === turn &&
      turn.parkedCallCount > 0
    );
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
        outcome.finalMetaCount = event.finalMetaCount;
        break;
      case 'error':
        if (event.error.code !== 'canceled') {
          outcome.sawNonCancelError = true;
        }
        break;
    }
  }

  #matchCachedParkedContinuation(
    session: CascadeSession,
    request: Pick<RuntimeTurnRequest, 'modelId' | 'reasoningEffort' | 'messages'>,
    incomingPrefixKeys: readonly string[],
    swallowErrors: boolean,
  ): { matched: MatchedParkedContinuation; modelEnum: string } | null {
    const cachedModel =
      this.#catalogCache.peek() !== null
        ? this.#catalogCache.findModel(request.modelId)
        : undefined;
    if (cachedModel === undefined) {
      return null;
    }
    const modelEnum = resolveModelEnumForRequest(
      cachedModel,
      request.modelId,
      normalizeThinkingLevel(request.reasoningEffort),
    );
    try {
      const matched = matchParkedContinuation(
        session,
        request.modelId,
        cachedModel,
        modelEnum,
        incomingPrefixKeys,
        request.messages,
      );
      return matched !== null ? { matched, modelEnum } : null;
    } catch (err) {
      if (swallowErrors) {
        return null;
      }
      throw err;
    }
  }

  #commitSessionAnchor(
    session: CascadeSession,
    anchorPrefixKeys: readonly string[],
    stepCount: number,
    metaCount: number,
    replaceIfSamePrefix: boolean,
  ): void {
    session.activeTurn = null;
    session.dirty = false;
    session.verified = true;
    session.lastStepCount = stepCount;
    session.lastMetaCount = metaCount;
    session.lastUsedAt = Date.now();
    this.#parkedSessions.delete(session.sessionId);

    const nextAnchor: TurnAnchor = {
      prefixKeys: [...anchorPrefixKeys],
      stepCount,
      metaCount,
      knownTools: Object.fromEntries(session.knownTools),
      routedViaCallTool: Array.from(session.routedViaCallTool),
    };

    const prevAnchor =
      session.turnAnchors.length > 0
        ? session.turnAnchors[session.turnAnchors.length - 1]
        : undefined;
    if (
      replaceIfSamePrefix &&
      prevAnchor !== undefined &&
      areStringArraysEqual(prevAnchor.prefixKeys, nextAnchor.prefixKeys)
    ) {
      session.turnAnchors[session.turnAnchors.length - 1] = nextAnchor;
    } else {
      session.turnAnchors.push(nextAnchor);
    }

    this.#syncResidentToPersistedAndSave(session);
  }

  #appendSubAnchors(session: CascadeSession, subAnchors: readonly TurnAnchor[]): void {
    if (subAnchors.length === 0) {
      return;
    }
    const ordered = [...subAnchors].sort((a, b) => a.stepCount - b.stepCount);
    for (const anchor of ordered) {
      const trailing =
        session.turnAnchors.length > 0
          ? session.turnAnchors[session.turnAnchors.length - 1]
          : undefined;
      if (
        trailing !== undefined &&
        (anchor.stepCount <= trailing.stepCount ||
          areStringArraysEqual(trailing.prefixKeys, anchor.prefixKeys))
      ) {
        continue;
      }
      session.turnAnchors.push(anchor);
    }
  }

  #finalizeSessionDone(
    session: CascadeSession,
    incomingPrefixKeys: readonly string[],
    outcome: TurnExecutionOutcome,
    currentTurn: ActiveTurnHandle,
  ): void {
    if (currentTurn.settledDeltaSteps !== undefined) {
      const subAnchors = extractCompletedToolRoundAnchors(
        this.#turnSubAnchors.get(currentTurn),
        currentTurn.settledDeltaSteps,
        outcome.finalStepCount,
        outcome.finalMetaCount,
      );
      this.#appendSubAnchors(session, subAnchors);
    }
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
    this.#commitSessionAnchor(
      session,
      anchorPrefixKeys,
      outcome.finalStepCount,
      outcome.finalMetaCount,
      false,
    );
  }

  #finalizeSessionCanceled(
    session: CascadeSession,
    anchorPrefixKeys: readonly string[],
    cancelResult: { finalStepCount: number; finalMetaCount: number },
  ): void {
    this.#commitSessionAnchor(
      session,
      anchorPrefixKeys,
      cancelResult.finalStepCount,
      cancelResult.finalMetaCount,
      true,
    );
  }

  #canAttemptCancelAnchor(params: {
    session: CascadeSession;
    expectedEpoch: number;
    expectedHostGeneration: number;
    signal?: AbortSignal;
    outcome: TurnExecutionOutcome;
  }): boolean {
    const { session, expectedEpoch, expectedHostGeneration, signal, outcome } = params;
    return (
      !this.#disposed &&
      this.#resetEpoch === expectedEpoch &&
      this.#hostGeneration === expectedHostGeneration &&
      this.#sessions.get(session.sessionId) === session &&
      session.cascadeId.length > 0 &&
      signal?.aborted === true &&
      !outcome.usedContinuation &&
      !outcome.sawNonCancelError &&
      !outcome.yieldedToolUse
    );
  }

  #clearSettledTurnTracking(
    session: CascadeSession,
    turn: ActiveTurnHandle | null,
    alsoClearTurn?: ActiveTurnHandle,
  ): void {
    const cascadeId = turn?.cascadeId ?? session.cascadeId;
    if (cascadeId.length > 0) {
      this.#mcpBridge?.unregisterCascadeHandler(cascadeId);
    }
    this.#parkedSessions.delete(session.sessionId);
    if (
      (turn !== null && session.activeTurn === turn) ||
      (alsoClearTurn !== undefined && session.activeTurn === alsoClearTurn)
    ) {
      session.activeTurn = null;
    }
  }

  async #settleInterruptedTurn(params: {
    session: CascadeSession;
    turn: ActiveTurnHandle;
    alsoClearTurn?: ActiveTurnHandle;
    origin: CancelAnchorOrigin;
    anchorPrefixKeys: readonly string[];
    minExclusiveStepCount: number;
    expectedEpoch: number;
    expectedHostGeneration: number;
    canAttemptCancelAnchor: boolean;
  }): Promise<void> {
    const {
      session,
      turn,
      alsoClearTurn,
      origin,
      anchorPrefixKeys,
      minExclusiveStepCount,
      expectedEpoch,
      expectedHostGeneration,
      canAttemptCancelAnchor,
    } = params;

    // Prevent any new MCP tool dispatches while canceling, and pre-persist dirty=true
    // BEFORE awaiting cancel/settle so dispose()/onExit/crash never leaves a falsely clean disk record.
    // Keep session.activeTurn and #parkedSessions intact during await so #toolRefreshMutex
    // never fires mid-cancel and dispose()/onExit/resetSession() can abort the settle wait immediately.
    const cascadeId = turn.cascadeId || session.cascadeId;
    if (cascadeId.length > 0) {
      this.#mcpBridge?.unregisterCascadeHandler(cascadeId);
    }
    if (session.cascadeId.length > 0) {
      session.dirty = true;
      if (
        !this.#disposed &&
        this.#resetEpoch === expectedEpoch &&
        this.#sessions.get(session.sessionId) === session
      ) {
        this.#syncResidentToPersistedAndSave(session);
      }
    }

    try {
      if (canAttemptCancelAnchor) {
        const cancelResult = await turn.cancelAndSettle();
        if (
          !this.#disposed &&
          this.#resetEpoch === expectedEpoch &&
          this.#hostGeneration === expectedHostGeneration &&
          this.#sessions.get(session.sessionId) === session &&
          session.activeTurn === turn &&
          cancelResult.settledIdle &&
          cancelResult.deltaSteps !== undefined &&
          cancelResult.finalStepCount !== undefined
        ) {
          const finalMetaCount = cancelResult.finalMetaCount ?? session.lastMetaCount;
          const subAnchors = extractCompletedToolRoundAnchors(
            this.#turnSubAnchors.get(turn),
            cancelResult.deltaSteps,
            cancelResult.finalStepCount,
            finalMetaCount,
          );
          if (isValidCanceledAnchorResult(origin, cancelResult, minExclusiveStepCount)) {
            this.#appendSubAnchors(session, subAnchors);
            this.#finalizeSessionCanceled(session, anchorPrefixKeys, cancelResult);
          } else if (subAnchors.length > 0) {
            this.#appendSubAnchors(session, subAnchors);
            session.lastStepCount = Math.max(session.lastStepCount, cancelResult.finalStepCount);
            session.lastMetaCount = Math.max(session.lastMetaCount, finalMetaCount);
            session.dirty = true;
            this.#syncResidentToPersistedAndSave(session);
          }
        }
      } else {
        await turn.cancel();
      }
    } finally {
      this.#parkedSessions.delete(session.sessionId);
      if (
        session.activeTurn === turn ||
        (alsoClearTurn !== undefined && session.activeTurn === alsoClearTurn)
      ) {
        session.activeTurn = null;
      }
    }
  }

  async #teardownParkedTurn(session: CascadeSession): Promise<void> {
    const staleTurn = session.activeTurn;
    session.activeTurn = null;
    this.#parkedSessions.delete(session.sessionId);
    if (session.cascadeId.length > 0) {
      this.#mcpBridge?.unregisterCascadeHandler(session.cascadeId);
    }
    if (staleTurn !== null) {
      session.dirty = true;
      this.#syncResidentToPersistedAndSave(session);
      await staleTurn.cancel();
    }
  }

  async #cancelResidentSessionTurn(session: CascadeSession): Promise<string | null> {
    const turn = session.activeTurn;
    session.activeTurn = null;
    this.#parkedSessions.delete(session.sessionId);
    if (session.cascadeId.length > 0) {
      this.#mcpBridge?.unregisterCascadeHandler(session.cascadeId);
    }
    if (turn !== null) {
      await turn.cancel().catch(reportCancelFailure);
    }
    const cascadeId = session.cascadeId.length > 0 ? session.cascadeId : null;
    session.cascadeId = '';
    return cascadeId;
  }

  async #deleteServerCascadesBestEffort(cascadeIds: readonly string[]): Promise<void> {
    if (cascadeIds.length === 0 || this.#client === null) {
      return;
    }
    const client = this.#client;
    const unique = Array.from(new Set(cascadeIds.filter((id) => id.length > 0)));
    await Promise.all(
      unique.map((cascadeId) =>
        client.deleteCascadeTrajectory({ cascadeId }).catch(reportDeleteFailure),
      ),
    );
  }
}
