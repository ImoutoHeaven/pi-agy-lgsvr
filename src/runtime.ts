/// <reference types="node" />

/**
 * L3 Multi-session Cascade runtime, per-session concurrency locks, dynamic
 * `__pi_agy_call_tool` + `<harness_tool_update>` tool routing, Cascade XML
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
import { formatQuotaSummary, ModelCatalogCache } from './catalog.ts';
import type { QuotaDisplayMode } from './catalog.ts';
import {
  ConnectClient,
  fetchAllTrajectorySteps,
  fetchTrajectoryStepsFrom,
} from './connect-client.ts';
import { assertNoSymlinkAncestors } from './doorstop.ts';
import { createMcpBridge } from './mcp-bridge.ts';
import { startLanguageServer } from './server-process.ts';
import { stableCanonicalJson, TurnCoordinator } from './turn-coordinator.ts';
import type { TurnCoordinatorClient } from './turn-coordinator.ts';
import { DEFAULT_CONFIG, LgsvrError, redactSecrets } from './types.ts';
import type {
  ActiveTurnHandle,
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
  RuntimeTurnRequest,
  ServerHandle,
  TestHostOverrides,
  TurnAnchor,
  TurnEvent,
  TurnToolCall,
} from './types.ts';

const IDLE_SWEEP_MIN_INTERVAL_MS = 10_000;
const IDLE_SWEEP_MAX_INTERVAL_MS = 60_000;
const MAX_PERSISTED_SESSIONS = 256;
const RENAME_MAX_RETRIES = 3;

const MAX_REPLAY_IMAGES = 32;
const MAX_REPLAY_IMAGE_BYTES = 20 * 1024 * 1024;

const SYNTHETIC_CALL_TOOL_NAME = '__pi_agy_call_tool';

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

const CALL_TOOL_ROUTING_INSTRUCTION =
  'If a tool listed in <harness_tool_update> is absent from your direct tool declarations or marked stale, invoke it via __pi_agy_call_tool with {"name": "<tool_name>", "arguments": { ... }}.';

const BOUNDARY_TAG_RE =
  /<(\/?(?:conversation_history|system_instructions|system_update|harness_tool_update)\b)/gi;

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
  finalStepCount: number;
  finalMetaCount: number;
  accumulatedText: string;
  accumulatedThinking: string;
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
}

interface PersistedSessionsFile {
  version: 1;
  sessions: PersistedCascadeSession[];
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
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

function getEnvCaseInsensitive(env: NodeJS.ProcessEnv, targetKey: string): string | undefined {
  const upper = targetKey.toUpperCase();
  for (const [key, value] of Object.entries(env)) {
    if (key.toUpperCase() === upper) {
      return value;
    }
  }
  return undefined;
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

/**
 * Escapes L3 Cascade XML boundary tags (`<conversation_history>`, `<system_instructions>`,
 * `<system_update>`, `<harness_tool_update>`) case-insensitively (`<` -> `&lt;`).
 */
export function escapeHarnessBoundaryTags(text: string): string {
  return text.replace(BOUNDARY_TAG_RE, '&lt;$1');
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
          `[tool available via __pi_agy_call_tool — invoke __pi_agy_call_tool with {"name":"${tool.name}","arguments":{...}}]: ${payload}`,
        );
      } else {
        lines.push(
          `[tool schema updated — direct ${tool.name} is stale; invoke via __pi_agy_call_tool with {"name":"${tool.name}","arguments":{...}}]: ${payload}`,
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
              text: 'Invalid __pi_agy_call_tool arguments: expected a JSON object.',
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
              text: 'Invalid __pi_agy_call_tool invocation: "name" must name a valid target tool.',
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
              text: `Invalid __pi_agy_call_tool "arguments" for tool "${targetName}": expected a JSON object.`,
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
  modelId: string;
  messages: readonly NormalizedMessage[];
}): string[] {
  const entry0 = sha256Hex(
    stableCanonicalJson({
      systemPrompt: params.systemPrompt,
      model: params.modelId,
    }),
  );
  const keys: string[] = [entry0];
  for (const msg of params.messages) {
    keys.push(hashNormalizedMessage(msg));
  }
  return keys;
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

  const sections: string[] = [];
  for (const msg of priorMessages) {
    switch (msg.role) {
      case 'user': {
        const escaped = escapeHarnessBoundaryTags(msg.text);
        const imgTags = msg.images.map(() => nextImageTag()).join(' ');
        if (msg.systemUpdate) {
          if (escaped.trim().length > 0) {
            sections.push(`System: ${escaped}`);
          }
        } else {
          const combined = [escaped, imgTags].filter((part) => part.length > 0).join(' ');
          sections.push(`User: ${combined}`.trim());
        }
        break;
      }
      case 'assistant': {
        const parts: string[] = [];
        if (msg.text.length > 0) {
          parts.push(escapeHarnessBoundaryTags(msg.text));
        }
        if (msg.toolCalls.length > 0) {
          const calls = msg.toolCalls
            .map(
              (tc) =>
                `${escapeHarnessBoundaryTags(tc.name)}(${escapeHarnessBoundaryTags(stableCanonicalJson(tc.arguments))})`,
            )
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
            contentParts.push(escapeHarnessBoundaryTags(item.text));
          } else {
            contentParts.push(nextImageTag());
          }
        }
        const status = msg.isError ? ' (error)' : '';
        sections.push(
          `ToolResult[${escapeHarnessBoundaryTags(msg.toolName)}#${escapeHarnessBoundaryTags(msg.toolCallId)}]${status}: ${contentParts.join('\n')}`,
        );
        break;
      }
    }
  }

  return {
    historyXml: `<conversation_history>\n${sections.join('\n\n')}\n</conversation_history>`,
    historicalMedia,
  };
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
        blocks.push(`<system_update>\n${escapeHarnessBoundaryTags(msg.text)}\n</system_update>`);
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
  includeSystemInstructions: boolean;
  systemPrompt: string;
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

  if (params.includeSystemInstructions) {
    const trimmedSys = params.systemPrompt.trim();
    const sysBody =
      trimmedSys.length > 0
        ? `${escapeHarnessBoundaryTags(params.systemPrompt)}\n\n${CALL_TOOL_ROUTING_INSTRUCTION}`
        : CALL_TOOL_ROUTING_INSTRUCTION;
    chunks.push(`<system_instructions>\n${sysBody}\n</system_instructions>`);
  }

  if (params.toolDeltaText.length > 0) {
    chunks.push(
      `<harness_tool_update>\n${escapeHarnessBoundaryTags(params.toolDeltaText)}\n</harness_tool_update>`,
    );
  }

  let historicalMedia: CascadeMediaItem[] = [];
  if (priorMessages.length > 0) {
    const rendered = renderConversationHistoryWithImages(
      priorMessages,
      params.resolvedModel.supportsImages,
    );
    chunks.push(rendered.historyXml);
    historicalMedia = rendered.historicalMedia;
  }

  let finalTrailingText = rawTrailingText;
  if (finalTrailingText.length === 0 && trailingMedia.length > 0) {
    finalTrailingText = '[Attached image(s)]';
  } else if (finalTrailingText.length === 0 && priorMessages.length > 0) {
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
  systemUpdates: string[];
}

function matchParkedContinuation(
  session: CascadeSession,
  incomingPrefixKeys: readonly string[],
  messages: readonly NormalizedMessage[],
): MatchedParkedContinuation | null {
  const activeTurn = session.activeTurn;
  if (activeTurn === null || activeTurn.parkedCallCount === 0) {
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
  const systemUpdates: string[] = [];
  let sawSystemUpdate = false;

  for (let i = startMsgIndex + 1; i < messages.length; i++) {
    const msg = messages[i];
    if (!msg) {
      return null;
    }
    if (msg.role === 'assistant') {
      return null;
    }
    if (msg.role === 'user') {
      if (!msg.systemUpdate || msg.images.length > 0) {
        return null;
      }
      sawSystemUpdate = true;
      if (msg.text.trim().length > 0) {
        systemUpdates.push(msg.text);
      }
      continue;
    }
    // Tool results must appear before any trailing systemUpdate notices, match parkedCallIds, and be unique
    if (sawSystemUpdate) {
      return null;
    }
    const tr = msg as NormalizedToolResultMessage;
    if (!parkedIdSet.has(tr.toolCallId) || resultsById.has(tr.toolCallId)) {
      return null;
    }
    resultsById.set(tr.toolCallId, {
      content: tr.content.map((item): McpToolContentItem =>
        item.type === 'text'
          ? { type: 'text', text: item.text }
          : { type: 'image', data: item.data, mimeType: item.mimeType },
      ),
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
    systemUpdates,
  };
}

function embedUpdatesIntoParkedResults(
  parkedIds: readonly string[],
  baseResults: ReadonlyMap<string, McpToolResult>,
  systemUpdates: readonly string[],
  toolDeltaText: string,
): Map<string, McpToolResult> {
  const blocks: string[] = [];
  for (const sysText of systemUpdates) {
    if (sysText.trim().length > 0) {
      blocks.push(`<system_update>\n${escapeHarnessBoundaryTags(sysText)}\n</system_update>`);
    }
  }
  if (toolDeltaText.length > 0) {
    blocks.push(
      `<harness_tool_update>\n${escapeHarnessBoundaryTags(toolDeltaText)}\n</harness_tool_update>`,
    );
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

  if (blocks.length === 0 || parkedIds.length === 0) {
    return out;
  }

  const suffix = blocks.join('\n\n');

  // Prefer the last non-error, non-image-only parked McpToolResult's final text item
  for (let i = parkedIds.length - 1; i >= 0; i--) {
    const id = parkedIds[i]!;
    const res = out.get(id)!;
    if (res.isError) {
      continue;
    }
    let lastTextIdx = -1;
    for (let j = res.content.length - 1; j >= 0; j--) {
      if (res.content[j]?.type === 'text') {
        lastTextIdx = j;
        break;
      }
    }
    if (lastTextIdx !== -1) {
      const prev = res.content[lastTextIdx] as { type: 'text'; text: string };
      res.content[lastTextIdx] = {
        type: 'text',
        text: prev.text.length > 0 ? `${prev.text}\n\n${suffix}` : suffix,
      };
      return out;
    }
  }

  // Fallback when all results are isError: true or image-only: append text item to last parked result
  const lastId = parkedIds[parkedIds.length - 1]!;
  const lastRes = out.get(lastId)!;
  lastRes.content.push({ type: 'text', text: suffix });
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
  if (finalStep.status !== 'CORTEX_STEP_STATUS_DONE') {
    return false;
  }
  return true;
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

function serializeSessionForDisk(session: CascadeSession): PersistedCascadeSession {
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
    lastUsedAt:
      typeof persisted.lastUsedAt === 'number' && Number.isFinite(persisted.lastUsedAt)
        ? persisted.lastUsedAt
        : 0,
  };
}

function cloneSessionSnapshot(session: CascadeSession): CascadeSession {
  const hydrated = hydrateSessionFromDisk(serializeSessionForDisk(session));
  hydrated.verified = session.verified;
  return hydrated;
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
  readonly #activeEphemeralTurns = new Set<ActiveTurnHandle>();
  #loadedSessionsHomeDir: string | null = null;
  #persistSeq = 0;
  #idleSweepTimer: ReturnType<typeof setInterval> | null = null;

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
    const cached = this.#catalogCache.peek();
    return cached !== null ? [...cached] : [];
  }

  async listModels(options?: {
    force?: boolean;
    signal?: AbortSignal;
  }): Promise<CatalogModel[]> {
    const { client } = await this.#ensureStarted(options?.signal);
    return this.#catalogCache.get(client, options);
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
    return {
      models,
      summary: formatQuotaSummary(models, options?.mode ?? 'remaining'),
    };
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
        void inFlight.activeTurn.cancel().catch(() => undefined);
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
        if (!resident && !persisted) {
          return;
        }
        this.#sessions.delete(sessionId);
        this.#persistedSessions.delete(sessionId);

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
    this.#parkedSessions.clear();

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

      let incomingPrefixKeys: string[];
      let step1HandedOff = false;
      try {
        // -------------------------------------------------------------------
        // Step 0: Pre-aborted signal cleanup on parked turn
        // -------------------------------------------------------------------
        if (request.signal?.aborted) {
          if (existingSession !== undefined && existingSession.activeTurn !== null) {
            await this.#teardownParkedTurn(existingSession);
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
          modelId: request.modelId,
          messages: request.messages,
        });

        // -------------------------------------------------------------------
        // Step 1: Parked tool continuation
        // -------------------------------------------------------------------
        if (existingSession !== undefined) {
          const matched = matchParkedContinuation(
            existingSession,
            incomingPrefixKeys,
            request.messages,
          );

          if (matched !== null) {
            const expectedTurn = existingSession.activeTurn!;
            const step1Run = await this.#acquireStep1TurnLease(
              existingSession,
              expectedTurn,
              request.signal,
            );

            if (step1Run !== null) {
              step1HandedOff = true;
              const { host, lease } = step1Run;
              const outcome: TurnExecutionOutcome = {
                yieldedToolUse: false,
                settledDone: false,
                finalStepCount: existingSession.lastStepCount,
                finalMetaCount: existingSession.lastMetaCount,
                accumulatedText: '',
                accumulatedThinking: '',
              };
              let parkedForContinuation = false;

              try {
                existingSession.allowedTools = buildAllowedToolsMap(clonedTools);
                existingSession.lastUsedAt = Date.now();

                const toolDelta = consumeToolDelta(existingSession, clonedTools);
                const embeddedResults = embedUpdatesIntoParkedResults(
                  expectedTurn.parkedCallIds,
                  matched.resultsById,
                  matched.systemUpdates,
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

                for await (const rawEvent of expectedTurn.resumeWithToolResults(
                  embeddedResults,
                  request.signal,
                )) {
                  if (rawEvent.type === 'tool_use') {
                    if (!this.#canParkSession(existingSession, expectedTurn, turnResetEpoch)) {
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
                    outcome.yieldedToolUse = true;
                    parkedForContinuation = true;
                    lease.transferToParked(existingSession.sessionId);
                    yield {
                      type: 'tool_use',
                      toolCalls: unwrapYieldedToolCalls(rawEvent.toolCalls),
                    };
                    continue;
                  }

                  this.#recordTurnEvent(outcome, rawEvent);
                  if (rawEvent.type === 'done') {
                    if (
                      !this.#disposed &&
                      isEpochCurrent() &&
                      this.#sessions.get(existingSession.sessionId) === existingSession &&
                      existingSession.activeTurn === expectedTurn
                    ) {
                      this.#finalizeSessionDone(existingSession, incomingPrefixKeys, outcome);
                    }
                  } else if (rawEvent.type === 'error') {
                    if (existingSession.activeTurn === expectedTurn) {
                      existingSession.activeTurn = null;
                    }
                    this.#parkedSessions.delete(existingSession.sessionId);
                    existingSession.dirty = true;
                    saveResidentIfCurrent(existingSession);
                  }
                  yield rawEvent;
                }
                return;
              } finally {
                if (!parkedForContinuation) {
                  lease.releaseActive();
                  host.mcpBridge.unregisterCascadeHandler(existingSession.cascadeId);
                  this.#parkedSessions.delete(existingSession.sessionId);
                  if (existingSession.activeTurn === expectedTurn) {
                    existingSession.activeTurn = null;
                  }
                  if (!outcome.settledDone) {
                    existingSession.dirty = true;
                    saveResidentIfCurrent(existingSession);
                    await expectedTurn.cancel();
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
      let activeTurn: TurnCoordinator | null = null;
      let sessionForTurn: CascadeSession | null = null;
      let parkedForContinuation = false;
      const outcome: TurnExecutionOutcome = {
        yieldedToolUse: false,
        settledDone: false,
        finalStepCount: 0,
        finalMetaCount: 0,
        accumulatedText: '',
        accumulatedThinking: '',
      };

      try {
        this.#ensurePersistedLoaded();
        const resolvedModel = await this.#resolveModel(
          host.client,
          request.modelId,
          request.signal,
        );

        let currentSession =
          sessionKey !== undefined && isEpochCurrent()
            ? await this.#getOrReloadResidentSession(sessionKey, turnResetEpoch)
            : undefined;

        if (currentSession !== undefined && !currentSession.verified) {
          const verifiedOk = await this.#verifySessionTrajectory(
            host,
            currentSession,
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

        let baselineStepCount = 0;
        let baselineMetaCount = 0;
        let payload: { text: string; media: CascadeMediaItem[] } | null = null;
        let pendingToolDelta: ToolDeltaResult | null = null;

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
              includeSystemInstructions: false,
              systemPrompt: request.systemPrompt,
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

        // -------------------------------------------------------------------
        // Step 4: In-place rollback / delta continuation (RevertToCascadeStep)
        // -------------------------------------------------------------------
        let step4AttemptedAndFailed = false;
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
            const deltaMessages = request.messages.slice(match.anchor.prefixKeys.length - 1);
            const anchorBaseline = buildAnchorToolBaseline(currentSession, match.anchor);
            const toolDelta = consumeToolDelta(anchorBaseline, clonedTools);
            const candidatePayload = buildOutgoingTurnPayload({
              includeSystemInstructions: false,
              systemPrompt: request.systemPrompt,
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
              step4AttemptedAndFailed = true;
            }
          }
        }

        // -------------------------------------------------------------------
        // Step 5: Branch fork (ForkConversation across resident & persisted peers)
        // -------------------------------------------------------------------
        if (
          targetCascadeId === null &&
          isPersistent &&
          !step4AttemptedAndFailed &&
          isEpochCurrent()
        ) {
          const bestFork = await this.#findBestVerifiedForkPeer(
            host,
            sessionKey!,
            incomingPrefixKeys,
            request.signal,
            turnResetEpoch,
          );

          if (bestFork !== null && isEpochCurrent()) {
            const deltaMessages = request.messages.slice(
              bestFork.anchor.prefixKeys.length - 1,
            );
            const anchorBaseline = buildAnchorToolBaseline(
              bestFork.sourceSession,
              bestFork.anchor,
            );
            const toolDelta = consumeToolDelta(anchorBaseline, clonedTools);
            const candidatePayload = buildOutgoingTurnPayload({
              includeSystemInstructions: false,
              systemPrompt: request.systemPrompt,
              toolDeltaText: toolDelta.deltaText,
              deltaMessages,
              resolvedModel,
            });

            try {
              const forkRes = await host.client.forkConversation(
                {
                  sourceCascadeId: bestFork.sourceSession.cascadeId,
                  forkAtStepIndex: bestFork.anchor.stepCount - 1,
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

              const supersededCascadeId =
                isEpochCurrent() &&
                currentSession !== undefined &&
                currentSession.cascadeId.length > 0 &&
                currentSession.cascadeId !== forkRes.newCascadeId
                  ? currentSession.cascadeId
                  : null;

              const copiedAnchors = bestFork.sourceSession.turnAnchors
                .slice(0, bestFork.index + 1)
                .map((a) => cloneTurnAnchor(a));

              const forkedSession: CascadeSession = {
                sessionId: sessionKey!,
                cascadeId: forkRes.newCascadeId,
                modelId: request.modelId,
                modelEnum: resolvedModel.modelEnum,
                dirty: false,
                verified: true,
                lastStepCount: bestFork.anchor.stepCount,
                lastMetaCount: bestFork.anchor.metaCount,
                turnAnchors: copiedAnchors,
                advertisedToolDigests: new Map(bestFork.sourceSession.advertisedToolDigests),
                advertisedToolSchemaDigests: new Map(
                  bestFork.sourceSession.advertisedToolSchemaDigests,
                ),
                knownTools: new Map(anchorBaseline.knownTools),
                routedViaCallTool: new Set(anchorBaseline.routedViaCallTool),
                allowedTools: buildAllowedToolsMap(clonedTools),
                activeTurn: null,
                lastUsedAt: Date.now(),
              };

              if (isEpochCurrent()) {
                this.#sessions.set(sessionKey!, forkedSession);
                currentSession = forkedSession;
                this.#syncResidentToPersistedAndSave(forkedSession);
              } else {
                orphanedResetCascadeId = forkRes.newCascadeId;
              }

              if (supersededCascadeId !== null) {
                void host.client
                  .deleteCascadeTrajectory({ cascadeId: supersededCascadeId })
                  .catch(() => undefined);
              }

              targetCascadeId = forkedSession.cascadeId;
              baselineStepCount = forkedSession.lastStepCount;
              baselineMetaCount = forkedSession.lastMetaCount;
              payload = candidatePayload;
              sessionForTurn = forkedSession;
              pendingToolDelta = toolDelta;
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
              // Spec §3.6 Step 5: On RPC error or missing newCascadeId, fall through to Step 6
            }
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
            includeSystemInstructions: true,
            systemPrompt: request.systemPrompt,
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
              requestedModel: resolvedModel.modelEnum,
            },
            { signal: request.signal },
          );

          targetCascadeId = startRes.cascadeId;
          baselineStepCount = 0;
          baselineMetaCount = 0;
          payload = freshPayload;
          pendingToolDelta = toolDelta;

          if (isPersistent && sessionKey !== undefined) {
            const supersededCascadeId =
              isEpochCurrent() &&
              currentSession !== undefined &&
              currentSession.cascadeId.length > 0 &&
              currentSession.cascadeId !== targetCascadeId
                ? currentSession.cascadeId
                : null;

            const freshSession: CascadeSession = {
              sessionId: sessionKey,
              cascadeId: targetCascadeId,
              modelId: request.modelId,
              modelEnum: resolvedModel.modelEnum,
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

            if (isEpochCurrent()) {
              this.#sessions.set(sessionKey, freshSession);
            } else {
              orphanedResetCascadeId = targetCascadeId;
            }
            sessionForTurn = freshSession;

            if (supersededCascadeId !== null) {
              void host.client
                .deleteCascadeTrajectory({ cascadeId: supersededCascadeId })
                .catch(() => undefined);
            }
          } else {
            ephemeralCascadeId = targetCascadeId;
            sessionForTurn = {
              sessionId: '',
              cascadeId: targetCascadeId,
              modelId: request.modelId,
              modelEnum: resolvedModel.modelEnum,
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
        boundSession.modelEnum = resolvedModel.modelEnum;
        boundSession.lastUsedAt = Date.now();

        if (isPersistent) {
          boundSession.dirty = true;
          saveResidentIfCurrent(boundSession);
        }

        const committedDelta = pendingToolDelta;
        const wrappedClient: TurnCoordinatorClient = {
          sendUserCascadeMessage: async (req, opts) => {
            const res = await host.client.sendUserCascadeMessage(req, opts);
            boundSession.knownTools = committedDelta.nextKnown;
            boundSession.routedViaCallTool = committedDelta.nextRouted;
            if (isPersistent) {
              saveResidentIfCurrent(boundSession);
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

        activeTurn = new TurnCoordinator({
          client: wrappedClient,
          cascadeId: targetCascadeId,
          baselineStepCount,
          baselineMetaCount,
          expectedPreToolPrefixKeys: incomingPrefixKeys,
          microSettleMs: this.#config.microSettleMs,
          cancelTimeoutMs: this.#config.cancelTimeoutMs,
        });

        if (isPersistent && isEpochCurrent()) {
          boundSession.activeTurn = activeTurn;
        } else {
          this.#activeEphemeralTurns.add(activeTurn);
        }

        host.mcpBridge.registerCascadeHandler(
          targetCascadeId,
          createCascadeMcpHandler(boundSession, activeTurn),
        );

        for await (const rawEvent of activeTurn.start({
          items: [{ text: payload.text }],
          ...(payload.media.length > 0 ? { media: payload.media } : {}),
          modelEnum: resolvedModel.modelEnum,
          signal: request.signal,
        })) {
          if (rawEvent.type === 'tool_use') {
            const unwrappedCalls = unwrapYieldedToolCalls(rawEvent.toolCalls);
            if (isPersistent) {
              if (!this.#canParkSession(boundSession, activeTurn, turnResetEpoch)) {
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
              outcome.yieldedToolUse = true;
              parkedForContinuation = true;
              lease.transferToParked(boundSession.sessionId);
              yield { type: 'tool_use', toolCalls: unwrappedCalls };
              continue;
            }
            outcome.yieldedToolUse = true;
            yield { type: 'tool_use', toolCalls: unwrappedCalls };
            continue;
          }

          this.#recordTurnEvent(outcome, rawEvent);
          if (rawEvent.type === 'done') {
            if (
              isPersistent &&
              !this.#disposed &&
              isEpochCurrent() &&
              this.#sessions.get(boundSession.sessionId) === boundSession &&
              boundSession.activeTurn === activeTurn
            ) {
              this.#finalizeSessionDone(boundSession, incomingPrefixKeys, outcome);
            }
          } else if (rawEvent.type === 'error') {
            if (isPersistent) {
              if (boundSession.activeTurn === activeTurn) {
                boundSession.activeTurn = null;
              }
              this.#parkedSessions.delete(boundSession.sessionId);
              boundSession.dirty = true;
              saveResidentIfCurrent(boundSession);
            }
          }
          yield rawEvent;
        }
      } finally {
        if (!parkedForContinuation) {
          lease.releaseActive();

          if (activeTurn !== null) {
            this.#activeEphemeralTurns.delete(activeTurn);
            host.mcpBridge.unregisterCascadeHandler(activeTurn.cascadeId);
          }

          if (isPersistent && sessionForTurn !== null) {
            this.#parkedSessions.delete(sessionForTurn.sessionId);
            if (activeTurn !== null && sessionForTurn.activeTurn === activeTurn) {
              sessionForTurn.activeTurn = null;
            }
            if (!outcome.settledDone && sessionForTurn.cascadeId.length > 0) {
              sessionForTurn.dirty = true;
              saveResidentIfCurrent(sessionForTurn);
            }
          }

          if (activeTurn !== null && !outcome.settledDone) {
            await activeTurn.cancel();
          }

          const deleteCid =
            ephemeralCascadeId ??
            (orphanedResetCascadeId ??
              (isPersistent && !isEpochCurrent() ? targetCascadeId : null));
          if (deleteCid !== null && this.#client !== null) {
            await this.#client
              .deleteCascadeTrajectory({ cascadeId: deleteCid })
              .catch(() => undefined);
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
      this.#serverSyncedOnce = false;
      this.#serverToolsDigest = null;
      this.#serverTools.clear();
      this.#serverToolDigests.clear();
      this.#serverToolSchemaDigests.clear();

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

    const exitedHomeDir = this.#serverHandle?.persistentHomeDir;

    this.#hostGeneration += 1;
    this.#activeCascadeTurns = 0;
    this.#serverHandle = null;
    this.#client = null;
    this.#serverSyncedOnce = false;
    this.#serverToolsDigest = null;
    this.#serverTools.clear();
    this.#serverToolDigests.clear();
    this.#serverToolSchemaDigests.clear();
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
      } catch {
        // Best-effort persistence on shutdown.
      }
    }

    this.#sessions.clear();

    await Promise.all([
      ...ephTurns.map(async (turn) => {
        this.#mcpBridge?.unregisterCascadeHandler(turn.cascadeId);
        await turn.cancel().catch(() => undefined);
      }),
      ...sessions.map(async (session) => {
        if (session.cascadeId.length > 0) {
          this.#mcpBridge?.unregisterCascadeHandler(session.cascadeId);
        }
        const turn = session.activeTurn;
        session.activeTurn = null;
        if (turn !== null) {
          await turn.cancel().catch(() => undefined);
        }
      }),
    ]);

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
                { shallow: true, serverName: 'host' },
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
    if (homeDir === undefined || this.#loadedSessionsHomeDir === homeDir) {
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

    let parsed: unknown;
    try {
      parsed = JSON.parse(readFileSync(sessionsPath, 'utf8'));
    } catch {
      return;
    }

    if (!isPlainRecord(parsed) || parsed['version'] !== 1 || !Array.isArray(parsed['sessions'])) {
      return;
    }

    const entries: PersistedCascadeSession[] = [];
    for (const raw of parsed['sessions']) {
      if (
        isPlainRecord(raw) &&
        typeof raw['sessionId'] === 'string' &&
        raw['sessionId'].length > 0 &&
        typeof raw['cascadeId'] === 'string' &&
        raw['cascadeId'].length > 0 &&
        typeof raw['modelId'] === 'string' &&
        typeof raw['modelEnum'] === 'string'
      ) {
        entries.push(raw as unknown as PersistedCascadeSession);
      }
    }

    entries.sort((a, b) => (b.lastUsedAt ?? 0) - (a.lastUsedAt ?? 0));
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
        if (entry.cascadeId.length > 0) {
          overflowCascades.push(entry.cascadeId);
        }
      }
    }

    if (homeDir === undefined) {
      return overflowCascades;
    }

    assertSafePersistencePath(homeDir, 'sessions home directory');
    mkdirSync(homeDir, { recursive: true, mode: 0o700 });
    const homeSt = lstatSync(homeDir, { throwIfNoEntry: false });
    if (homeSt === undefined || homeSt.isSymbolicLink() || !homeSt.isDirectory()) {
      throw new LgsvrError(
        'failed_precondition',
        `Invalid sessions home directory: ${homeDir}`,
        { retryable: false },
      );
    }

    const sessionsPath = join(homeDir, 'sessions.json');
    assertSafePersistencePath(sessionsPath, 'sessions.json');
    const existingSt = lstatSync(sessionsPath, { throwIfNoEntry: false });
    if (existingSt !== undefined && (existingSt.isSymbolicLink() || !existingSt.isFile())) {
      throw new LgsvrError(
        'failed_precondition',
        `Refusing to overwrite symlink or non-file sessions.json: ${sessionsPath}`,
        { retryable: false },
      );
    }

    this.#persistSeq += 1;
    const tmpPath = join(homeDir, `sessions.json.${process.pid}.${this.#persistSeq}.tmp`);
    const payload: PersistedSessionsFile = {
      version: 1,
      sessions: surviving,
    };

    try {
      writeFileSync(tmpPath, `${JSON.stringify(payload, null, 2)}\n`, {
        encoding: 'utf8',
        mode: 0o600,
      });
      if (process.platform !== 'win32') {
        try {
          chmodSync(tmpPath, 0o600);
        } catch {
          // Best-effort permission tightening.
        }
      }

      for (let retry = 0; ; retry++) {
        const preRenameSt = lstatSync(sessionsPath, { throwIfNoEntry: false });
        if (
          preRenameSt !== undefined &&
          (preRenameSt.isSymbolicLink() || !preRenameSt.isFile())
        ) {
          throw new LgsvrError(
            'failed_precondition',
            `Refusing to overwrite symlink or non-file sessions.json: ${sessionsPath}`,
            { retryable: false },
          );
        }
        try {
          renameSync(tmpPath, sessionsPath);
          break;
        } catch (err) {
          const code = (err as NodeJS.ErrnoException | undefined)?.code;
          if ((code === 'EPERM' || code === 'EACCES') && retry < RENAME_MAX_RETRIES) {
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
        } catch {
          // Best-effort temp file cleanup.
        }
      }
    }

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
    if (persisted === undefined) {
      return undefined;
    }

    await this.#ensureSessionCapacity(sessionId);
    if (this.#resetEpoch !== expectedEpoch) {
      return undefined;
    }
    const hydrated = hydrateSessionFromDisk(persisted);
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
    signal?: AbortSignal,
    expectedEpoch?: number,
  ): Promise<boolean> {
    const res = await this.#computeTrajectoryVerification(host, session, signal);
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
        this.#persistSessionsSync();
      }
      if (res.staleCascadeIdToDelete !== null) {
        void host.client
          .deleteCascadeTrajectory({ cascadeId: res.staleCascadeIdToDelete })
          .catch(() => undefined);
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

  #isPeerUnlockedAndIdle(peerId: string, resident: CascadeSession | undefined): boolean {
    return (
      !this.#sessionLocks.has(peerId) &&
      (resident === undefined || resident.activeTurn === null) &&
      !this.#parkedSessions.has(peerId)
    );
  }

  async #findBestVerifiedForkPeer(
    host: StartedHost,
    targetSessionKey: string,
    incomingPrefixKeys: readonly string[],
    signal?: AbortSignal,
    expectedEpoch?: number,
  ): Promise<{ sourceSession: CascadeSession; anchor: TurnAnchor; index: number } | null> {
    if (expectedEpoch !== undefined && this.#resetEpoch !== expectedEpoch) {
      return null;
    }
    this.#ensurePersistedLoaded();

    interface ForkCandidate {
      peerId: string;
      snapshot: CascadeSession;
      isResident: boolean;
      residentRef: CascadeSession | undefined;
      expectedCascadeId: string;
      wasIdleBefore: boolean;
      matchLen: number;
    }

    const candidates: ForkCandidate[] = [];

    for (const resident of this.#sessions.values()) {
      if (resident.sessionId === targetSessionKey || resident.cascadeId.length === 0) {
        continue;
      }
      const snapshot = cloneSessionSnapshot(resident);
      const match = findLongestMatchingAnchorAnyTail(snapshot.turnAnchors, incomingPrefixKeys);
      if (match !== null) {
        candidates.push({
          peerId: resident.sessionId,
          snapshot,
          isResident: true,
          residentRef: resident,
          expectedCascadeId: resident.cascadeId,
          wasIdleBefore: this.#isPeerUnlockedAndIdle(resident.sessionId, resident),
          matchLen: match.anchor.prefixKeys.length,
        });
      }
    }

    for (const [peerId, persisted] of this.#persistedSessions.entries()) {
      if (
        peerId === targetSessionKey ||
        this.#sessions.has(peerId) ||
        persisted.cascadeId.length === 0
      ) {
        continue;
      }
      const snapshot = hydrateSessionFromDisk(persisted);
      const match = findLongestMatchingAnchorAnyTail(snapshot.turnAnchors, incomingPrefixKeys);
      if (match !== null) {
        candidates.push({
          peerId,
          snapshot,
          isResident: false,
          residentRef: undefined,
          expectedCascadeId: persisted.cascadeId,
          wasIdleBefore: this.#isPeerUnlockedAndIdle(peerId, undefined),
          matchLen: match.anchor.prefixKeys.length,
        });
      }
    }

    candidates.sort((a, b) => b.matchLen - a.matchLen);

    let best: { sourceSession: CascadeSession; anchor: TurnAnchor; index: number } | null = null;

    for (const candidate of candidates) {
      if (best !== null && candidate.matchLen <= best.anchor.prefixKeys.length) {
        break;
      }

      let verifiedSource = candidate.snapshot;
      if (!verifiedSource.verified) {
        const res = await this.#computeTrajectoryVerification(host, verifiedSource, signal);
        const currentResident = this.#sessions.get(candidate.peerId);
        const currentPersisted = this.#persistedSessions.get(candidate.peerId);
        const epochStillCurrent =
          expectedEpoch === undefined || this.#resetEpoch === expectedEpoch;
        const canWriteBack =
          epochStillCurrent &&
          candidate.wasIdleBefore &&
          this.#isPeerUnlockedAndIdle(candidate.peerId, currentResident) &&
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
              this.#persistedSessions.set(
                candidate.peerId,
                serializeSessionForDisk(res.verifiedSnapshot),
              );
              this.#persistSessionsSync();
            }
          } else {
            if (currentResident !== undefined) {
              this.#sessions.delete(candidate.peerId);
            }
            this.#persistedSessions.delete(candidate.peerId);
            this.#persistSessionsSync();
            if (res.staleCascadeIdToDelete !== null) {
              void host.client
                .deleteCascadeTrajectory({ cascadeId: res.staleCascadeIdToDelete })
                .catch(() => undefined);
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
      if (
        verifiedMatch !== null &&
        (best === null || verifiedMatch.anchor.prefixKeys.length > best.anchor.prefixKeys.length)
      ) {
        best = {
          sourceSession: verifiedSource,
          anchor: verifiedMatch.anchor,
          index: verifiedMatch.index,
        };
      }
    }

    return best;
  }

  // -------------------------------------------------------------------------
  // Internal: Model Resolution & Session Turn Helpers
  // -------------------------------------------------------------------------

  async #resolveModel(
    client: ConnectClient,
    modelId: string,
    signal?: AbortSignal,
  ): Promise<CatalogModel> {
    if (this.#catalogCache.peek() === null) {
      await this.#catalogCache.get(client, { signal });
    }

    const found = this.#catalogCache.findModel(modelId);
    if (found !== undefined) {
      return found;
    }

    if (!this.#catalogCache.isFresh()) {
      await this.#catalogCache.get(client, { force: true, signal });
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
    session.verified = true;
    session.lastStepCount = outcome.finalStepCount;
    session.lastMetaCount = outcome.finalMetaCount;
    session.lastUsedAt = Date.now();
    this.#parkedSessions.delete(session.sessionId);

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
      metaCount: outcome.finalMetaCount,
      knownTools: Object.fromEntries(session.knownTools),
      routedViaCallTool: Array.from(session.routedViaCallTool),
    });

    this.#syncResidentToPersistedAndSave(session);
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
      await turn.cancel().catch(() => undefined);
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
        client.deleteCascadeTrajectory({ cascadeId }).catch(() => undefined),
      ),
    );
  }
}
