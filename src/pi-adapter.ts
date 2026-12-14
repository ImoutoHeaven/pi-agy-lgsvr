/// <reference types="node" />

/**
 * L4 Pi AI 1.9.1 streaming & provider adapter (Spec §2.2, §3.8).
 *
 * Translates between Pi 1.9.1 `TranscriptContext` / `SimpleStreamOptions` /
 * `AssistantMessageEventStream` / `ProviderModelConfig` and L3 `LgsvrRuntime`.
 *
 * Strictly L4: imports ONLY from L0 (`./types.ts`), L2 (`./catalog.ts`),
 * L3 (`./runtime.ts`), Pi SDKs (`@earendil-works/pi-ai`,
 * `@earendil-works/pi-coding-agent`), and Node built-ins. Never imports L1 or L5.
 */

import {
  createAssistantMessageEventStream,
  getCurrentSystemPrompt,
  getCurrentTools,
} from '@earendil-works/pi-ai';
import type {
  Api,
  AssistantMessage,
  AssistantMessageEventStream,
  JsonObject,
  Message,
  Model,
  RefreshModelsContext,
  SimpleStreamOptions,
  TextContent,
  ThinkingContent,
  Tool,
  ToolCall,
  TranscriptContext,
  Usage,
} from '@earendil-works/pi-ai';
import type { ProviderModelConfig } from '@earendil-works/pi-coding-agent';
import { getFallbackCatalogModels, toProviderModelConfigs } from './catalog.ts';
export { toProviderModelConfigs };
import type { LgsvrRuntime } from './runtime.ts';
import { LgsvrError } from './types.ts';
import type {
  CascadeMediaItem,
  McpToolContentItem,
  NormalizedMessage,
  PiToolDef,
  RuntimeTurnRequest,
  TurnUsage,
} from './types.ts';

export const PROVIDER_ID = 'antigravity-lgsvr';
export const PROVIDER_API = 'antigravity-lgsvr';
export const PROVIDER_BASE_URL = 'lgsvr://local';
export const PROVIDER_API_KEY = 'local-lgsvr';

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

/**
 * Redacts CSRF tokens, MCP bearer tokens, Google OAuth access tokens (`ya29.*`),
 * and OAuth query parameters from adapter-level error messages.
 */
export function redactAdapterSecrets(input: string): string {
  if (input.length === 0) {
    return input;
  }
  return input
    .replace(/\bya29\.[A-Za-z0-9._-]{8,}\b/g, '[REDACTED_OAUTH_TOKEN]')
    .replace(/\b(Bearer\s+)[A-Za-z0-9._~+/=-]{8,}/gi, '$1[REDACTED_TOKEN]')
    .replace(
      /((?:x-codeium-csrf-token|csrf[_-]?token)\s*[:=]\s*["']?)([A-Za-z0-9._~+/=-]{8,})/gi,
      '$1[REDACTED_CSRF]',
    )
    .replace(
      /([?&](?:access_token|refresh_token|id_token|token|key|client_secret|code|csrf_token)=)[^&\s"'<>]+/gi,
      '$1[REDACTED]',
    );
}

function createZeroUsage(): Usage {
  return {
    input: 0,
    output: 0,
    cacheRead: 0,
    cacheWrite: 0,
    totalTokens: 0,
    cost: {
      input: 0,
      output: 0,
      cacheRead: 0,
      cacheWrite: 0,
      total: 0,
    },
  };
}

function toPiUsage(usage: TurnUsage): Usage {
  return {
    input: usage.input,
    output: usage.output,
    cacheRead: usage.cacheRead,
    cacheWrite: usage.cacheWrite,
    ...(usage.thinkingOutput !== undefined ? { reasoning: usage.thinkingOutput } : {}),
    totalTokens: usage.totalTokens,
    cost: {
      input: 0,
      output: 0,
      cacheRead: 0,
      cacheWrite: 0,
      total: 0,
    },
  };
}

function toJsonObject(value: unknown): JsonObject {
  if (!isPlainRecord(value)) {
    return {};
  }
  try {
    const cloned: unknown = JSON.parse(JSON.stringify(value));
    return isPlainRecord(cloned) ? (cloned as JsonObject) : {};
  } catch {
    return {};
  }
}

function toInputSchema(parameters: unknown): Record<string, unknown> {
  if (!isPlainRecord(parameters)) {
    return { type: 'object', properties: {} };
  }
  try {
    const cloned: unknown = JSON.parse(JSON.stringify(parameters));
    return isPlainRecord(cloned) ? cloned : { type: 'object', properties: {} };
  } catch {
    return { type: 'object', properties: {} };
  }
}

/**
 * Converts Pi 1.9.1 tool declarations to L0 `PiToolDef[]`.
 */
export function toPiToolDefs(tools: readonly Tool[]): PiToolDef[] {
  return tools.map((tool): PiToolDef => ({
    name: tool.name,
    ...(tool.description ? { description: tool.description } : {}),
    inputSchema: toInputSchema(tool.parameters),
  }));
}

/**
 * Converts Pi 1.9.1 transcript messages (excluding `system` messages, which are
 * extracted via `getCurrentSystemPrompt` / `getCurrentTools`) into L0 `NormalizedMessage[]`.
 */
export function normalizePiMessages(messages: readonly Message[]): NormalizedMessage[] {
  const normalized: NormalizedMessage[] = [];

  for (const msg of messages) {
    switch (msg.role) {
      case 'system':
        // Handled by getCurrentSystemPrompt / getCurrentTools
        break;

      case 'user': {
        if (typeof msg.content === 'string') {
          normalized.push({
            role: 'user',
            text: msg.content,
            images: [],
          });
          break;
        }
        const textParts: string[] = [];
        const images: CascadeMediaItem[] = [];
        for (const block of msg.content) {
          if (block.type === 'text') {
            textParts.push(block.text);
          } else if (block.type === 'image') {
            images.push({
              mimeType: block.mimeType,
              inlineData: block.data,
            });
          }
        }
        normalized.push({
          role: 'user',
          text: textParts.join('\n'),
          images,
        });
        break;
      }

      case 'assistant': {
        const textParts: string[] = [];
        const thinkingParts: string[] = [];
        const toolCalls: Array<{
          id: string;
          name: string;
          arguments: Record<string, unknown>;
        }> = [];

        for (const block of msg.content) {
          if (block.type === 'text') {
            textParts.push(block.text);
          } else if (block.type === 'thinking') {
            thinkingParts.push(block.thinking);
          } else if (block.type === 'toolCall') {
            toolCalls.push({
              id: block.id,
              name: block.name,
              arguments: isPlainRecord(block.arguments) ? block.arguments : {},
            });
          }
        }

        normalized.push({
          role: 'assistant',
          text: textParts.join(''),
          thinking: thinkingParts.join(''),
          toolCalls,
        });
        break;
      }

      case 'toolResult': {
        const content: McpToolContentItem[] = [];
        for (const item of msg.content) {
          if (item.type === 'text') {
            content.push({ type: 'text', text: item.text });
          } else if (item.type === 'image') {
            content.push({
              type: 'image',
              data: item.data,
              mimeType: item.mimeType,
            });
          }
        }
        normalized.push({
          role: 'toolResult',
          toolCallId: msg.toolCallId,
          toolName: msg.toolName,
          content,
          isError: Boolean(msg.isError),
        });
        break;
      }
    }
  }

  return normalized;
}

/**
 * Builds an L0 `RuntimeTurnRequest` from Pi 1.9.1 `Model`, `TranscriptContext`,
 * and `SimpleStreamOptions` (Spec §3.8).
 */
export function buildRuntimeTurnRequest(
  model: Model<Api>,
  context: TranscriptContext,
  options?: SimpleStreamOptions,
): RuntimeTurnRequest {
  const systemPrompt = getCurrentSystemPrompt(context.messages);
  const activeTools = getCurrentTools(context.messages);
  const tools = toPiToolDefs(activeTools);
  const messages = normalizePiMessages(context.messages);

  const sessionId =
    typeof options?.sessionId === 'string' && options.sessionId.trim().length > 0
      ? options.sessionId
      : undefined;

  const ephemeral =
    options?.disableContinuation === true ||
    options?.cacheRetention === 'none' ||
    sessionId === undefined;

  const reasoningEffort =
    typeof options?.reasoning === 'string' && options.reasoning.length > 0
      ? options.reasoning
      : undefined;

  return {
    ...(sessionId !== undefined ? { sessionId } : {}),
    ephemeral,
    modelId: model.id,
    ...(reasoningEffort !== undefined ? { reasoningEffort } : {}),
    systemPrompt,
    tools,
    messages,
    ...(options?.signal !== undefined ? { signal: options.signal } : {}),
  };
}

/**
 * Returns the static fallback Pi `ProviderModelConfig[]` without performing any I/O.
 */
export function getFallbackProviderModels(): ProviderModelConfig[] {
  return toProviderModelConfigs(getFallbackCatalogModels());
}

/**
 * Creates the Pi 1.9.1 `refreshModels` callback backed by `LgsvrRuntime`.
 *
 * When `context.allowNetwork` is `false` (Pi offline/cache-only init), returns
 * the static fallback catalog without spawning `language_server.exe`.
 */
export function createRefreshModels(
  runtime: LgsvrRuntime,
): (context: RefreshModelsContext) => Promise<ProviderModelConfig[]> {
  return async (context: RefreshModelsContext): Promise<ProviderModelConfig[]> => {
    if (context?.allowNetwork === false) {
      return getFallbackProviderModels();
    }

    const liveModels = await runtime.listModels({
      force: context?.force,
      signal: context?.signal,
    });

    if (liveModels.length === 0) {
      return getFallbackProviderModels();
    }

    return toProviderModelConfigs(liveModels);
  };
}

/**
 * Creates the Pi 1.9.1 `streamSimple` handler backed by `LgsvrRuntime`.
 */
export function createStreamSimple(
  runtime: LgsvrRuntime,
): (
  model: Model<Api>,
  context: TranscriptContext,
  options?: SimpleStreamOptions,
) => AssistantMessageEventStream {
  return (
    model: Model<Api>,
    context: TranscriptContext,
    options?: SimpleStreamOptions,
  ): AssistantMessageEventStream => {
    const stream = createAssistantMessageEventStream();

    const partial: AssistantMessage = {
      role: 'assistant',
      content: [],
      api: model.api,
      provider: model.provider,
      model: model.id,
      usage: createZeroUsage(),
      stopReason: 'stop',
      timestamp: Date.now(),
    };

    void (async () => {
      let activeThinkingIndex: number | null = null;
      let activeTextIndex: number | null = null;
      let terminated = false;

      const closeActiveThinking = (): void => {
        if (activeThinkingIndex === null) {
          return;
        }
        const block = partial.content[activeThinkingIndex];
        const thinkingText = block?.type === 'thinking' ? block.thinking : '';
        const idx = activeThinkingIndex;
        activeThinkingIndex = null;
        stream.push({
          type: 'thinking_end',
          contentIndex: idx,
          content: thinkingText,
          partial,
        });
      };

      const closeActiveText = (): void => {
        if (activeTextIndex === null) {
          return;
        }
        const block = partial.content[activeTextIndex];
        const text = block?.type === 'text' ? block.text : '';
        const idx = activeTextIndex;
        activeTextIndex = null;
        stream.push({
          type: 'text_end',
          contentIndex: idx,
          content: text,
          partial,
        });
      };

      const terminateWithError = (reason: 'aborted' | 'error', message: string): void => {
        if (terminated) {
          return;
        }
        terminated = true;
        closeActiveThinking();
        closeActiveText();
        partial.stopReason = reason;
        partial.errorMessage = redactAdapterSecrets(message);
        stream.push({
          type: 'error',
          reason,
          error: partial,
        });
        stream.end();
      };

      try {
        if (options?.signal?.aborted) {
          terminateWithError('aborted', 'Request aborted');
          return;
        }

        let turnRequest = buildRuntimeTurnRequest(model, context, options);

        if (options?.onPayload) {
          const replacement = await options.onPayload(turnRequest, model);
          if (isPlainRecord(replacement)) {
            turnRequest = replacement as unknown as RuntimeTurnRequest;
          }
        }

        stream.push({ type: 'start', partial });

        for await (const event of runtime.runTurn(turnRequest)) {
          if (options?.onProviderStreamEvent) {
            await options.onProviderStreamEvent(event, model);
          }

          switch (event.type) {
            case 'thinking_delta': {
              if (event.delta.length === 0) {
                break;
              }
              closeActiveText();
              if (activeThinkingIndex === null) {
                const block: ThinkingContent = {
                  type: 'thinking',
                  thinking: '',
                };
                partial.content.push(block);
                activeThinkingIndex = partial.content.length - 1;
                stream.push({
                  type: 'thinking_start',
                  contentIndex: activeThinkingIndex,
                  partial,
                });
              }
              const thinkingBlock = partial.content[activeThinkingIndex];
              if (thinkingBlock?.type === 'thinking') {
                thinkingBlock.thinking += event.delta;
              }
              stream.push({
                type: 'thinking_delta',
                contentIndex: activeThinkingIndex,
                delta: event.delta,
                partial,
              });
              break;
            }

            case 'text_delta': {
              if (event.delta.length === 0) {
                break;
              }
              closeActiveThinking();
              if (activeTextIndex === null) {
                const block: TextContent = {
                  type: 'text',
                  text: '',
                };
                partial.content.push(block);
                activeTextIndex = partial.content.length - 1;
                stream.push({
                  type: 'text_start',
                  contentIndex: activeTextIndex,
                  partial,
                });
              }
              const textBlock = partial.content[activeTextIndex];
              if (textBlock?.type === 'text') {
                textBlock.text += event.delta;
              }
              stream.push({
                type: 'text_delta',
                contentIndex: activeTextIndex,
                delta: event.delta,
                partial,
              });
              break;
            }

            case 'tool_use': {
              closeActiveThinking();
              closeActiveText();

              for (const tc of event.toolCalls) {
                const argsObj = toJsonObject(tc.arguments);
                const toolCall: ToolCall = {
                  type: 'toolCall',
                  id: tc.id,
                  name: tc.name,
                  arguments: argsObj,
                };
                partial.content.push(toolCall);
                const contentIndex = partial.content.length - 1;
                stream.push({
                  type: 'toolcall_start',
                  contentIndex,
                  partial,
                });
                stream.push({
                  type: 'toolcall_delta',
                  contentIndex,
                  delta: JSON.stringify(argsObj),
                  partial,
                });
                stream.push({
                  type: 'toolcall_end',
                  contentIndex,
                  toolCall,
                  partial,
                });
              }

              partial.stopReason = 'toolUse';
              terminated = true;
              stream.push({
                type: 'done',
                reason: 'toolUse',
                message: partial,
              });
              stream.end();
              return;
            }

            case 'done': {
              closeActiveThinking();
              closeActiveText();
              partial.usage = toPiUsage(event.usage);
              const reason = event.stopReason === 'length' ? 'length' : 'stop';
              partial.stopReason = reason;
              terminated = true;
              stream.push({
                type: 'done',
                reason,
                message: partial,
              });
              stream.end();
              return;
            }

            case 'error': {
              const isAborted =
                event.error.code === 'canceled' || options?.signal?.aborted === true;
              terminateWithError(isAborted ? 'aborted' : 'error', event.error.message);
              return;
            }
          }
        }

        if (!terminated) {
          const isAborted = options?.signal?.aborted === true;
          terminateWithError(
            isAborted ? 'aborted' : 'error',
            isAborted ? 'Turn aborted' : 'Turn ended without a terminal event',
          );
        }
      } catch (err) {
        const isAborted =
          options?.signal?.aborted === true ||
          (err instanceof LgsvrError && err.code === 'canceled');
        const message = err instanceof Error ? err.message : String(err);
        terminateWithError(isAborted ? 'aborted' : 'error', message);
      }
    })();

    return stream;
  };
}
