/// <reference types="node" />

import { randomBytes, timingSafeEqual } from 'node:crypto';
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import {
  DEFAULT_CONFIG,
  isPlainRecord,
  LgsvrError,
  redactSecrets,
  reportError,
  type McpBridge,
  type McpToolCallHandler,
  type PiToolDef,
} from './types.ts';

const DEFAULT_PROTOCOL_VERSION = '2025-03-26';
const DEFAULT_SERVER_NAME = 'host';
const DEFAULT_SERVER_VERSION = '0.1.0';
const DEFAULT_MCP_PATH = '/mcp';
const CONVERSATION_ID_META_KEY = 'antigravity.google/conversation_id';

export interface McpBridgeOptions {
  /** Interval in ms for SSE `: keepalive` comments and `notifications/progress` events. */
  sseKeepaliveMs?: number;
  /** Maximum accepted HTTP request body size in bytes (default: 8 MiB). */
  maxBodyBytes?: number;
  /** MCP serverInfo.name value returned by `initialize`. */
  serverName?: string;
  /** MCP serverInfo.version value returned by `initialize`. */
  serverVersion?: string;
  /** HTTP endpoint path (default: `/mcp`). */
  path?: string;
}

type JsonRpcId = string | number | null;

interface JsonRpcRequest {
  jsonrpc: '2.0';
  id?: JsonRpcId;
  method: string;
  params?: unknown;
}

interface InFlightCall {
  readonly id: JsonRpcId;
  readonly res: ServerResponse;
  readonly abortController: AbortController;
  timer: ReturnType<typeof setInterval> | null;
}

class BodyTooLargeError extends Error {
  constructor(limit: number) {
    super(`Request body exceeded ${limit} bytes`);
    this.name = 'BodyTooLargeError';
  }
}

function isValidJsonRpcId(value: unknown): value is JsonRpcId {
  return value === null || typeof value === 'string' || typeof value === 'number';
}

function isConnectionClosed(req: IncomingMessage, res: ServerResponse): boolean {
  return (
    res.writableEnded ||
    res.destroyed ||
    res.closed ||
    res.socket?.destroyed === true ||
    (req.destroyed && !req.complete)
  );
}

function sendJson(res: ServerResponse, statusCode: number, payload: unknown): void {
  if (res.writableEnded || res.destroyed) return;
  const body = JSON.stringify(payload);
  res.writeHead(statusCode, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(body, 'utf8'),
  });
  res.end(body);
}

function sendPayloadTooLargeAndClose(res: ServerResponse): void {
  const sock = res.socket ?? null;
  if (res.headersSent || res.writableEnded || res.destroyed) {
    if (sock && !sock.destroyed) {
      sock.destroy();
    }
    return;
  }

  // Override `destroySoon` before `Connection: close` triggers Node's internal `resOnFinish`,
  // preventing immediate 0ms `closesocket()` TCP RST on Windows while unread POST bytes sit in Winsock.
  if (sock && !sock.destroyed) {
    sock.destroySoon = () => {
      if (sock.destroyed) {
        return;
      }
      sock.end();
      const timer = setTimeout(() => {
        if (!sock.destroyed) {
          sock.destroy();
        }
      }, 100);
      timer.unref();
      sock.once('close', () => {
        clearTimeout(timer);
      });
    };
  }

  const body = JSON.stringify({ error: 'Payload Too Large' });
  res.writeHead(413, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(body, 'utf8'),
    Connection: 'close',
  });
  res.end(body);
}

function writeSseMessage(res: ServerResponse, payload: unknown): void {
  if (res.writableEnded || res.destroyed) return;
  res.write(`event: message\ndata: ${JSON.stringify(payload)}\n\n`);
}

function readRequestBody(req: IncomingMessage, maxBodyBytes: number): Promise<Buffer> {
  const contentLengthHeader = req.headers['content-length'];
  if (typeof contentLengthHeader === 'string') {
    const declaredLength = Number.parseInt(contentLengthHeader, 10);
    if (Number.isFinite(declaredLength) && declaredLength > maxBodyBytes) {
      req.pause();
      return Promise.reject(new BodyTooLargeError(maxBodyBytes));
    }
  }

  return new Promise<Buffer>((resolve, reject) => {
    const chunks: Buffer[] = [];
    let totalBytes = 0;
    let settled = false;

    const cleanup = () => {
      req.off('data', onData);
      req.off('end', onEnd);
      req.off('error', onError);
      req.off('aborted', onAborted);
    };

    const fail = (err: Error) => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(err);
    };

    const onData = (chunk: Buffer | string) => {
      if (settled) return;
      const buf = typeof chunk === 'string' ? Buffer.from(chunk, 'utf8') : chunk;
      totalBytes += buf.length;
      if (totalBytes > maxBodyBytes) {
        req.pause();
        fail(new BodyTooLargeError(maxBodyBytes));
        return;
      }
      chunks.push(buf);
    };

    const onEnd = () => {
      if (settled) return;
      settled = true;
      cleanup();
      resolve(Buffer.concat(chunks, totalBytes));
    };

    const onError = (err: Error) => {
      fail(err);
    };

    const onAborted = () => {
      fail(new Error('Request aborted before body completed'));
    };

    req.on('data', onData);
    req.on('end', onEnd);
    req.on('error', onError);
    req.on('aborted', onAborted);
  });
}

function verifyBearerToken(
  authorizationHeader: string | undefined,
  expectedTokenBuf: Buffer,
): boolean {
  if (typeof authorizationHeader !== 'string') return false;
  if (!authorizationHeader.startsWith('Bearer ')) return false;
  const provided = authorizationHeader.slice('Bearer '.length);
  if (provided.length === 0) return false;
  const providedBuf = Buffer.from(provided, 'utf8');
  if (providedBuf.length !== expectedTokenBuf.length) return false;
  return timingSafeEqual(providedBuf, expectedTokenBuf);
}

/**
 * Creates a pure L1 loopback Streamable HTTP/SSE MCP bridge bound strictly to `127.0.0.1:0`.
 */
export async function createMcpBridge(options?: McpBridgeOptions): Promise<McpBridge> {
  const rawKeepalive = options?.sseKeepaliveMs;
  const sseKeepaliveMs =
    typeof rawKeepalive === 'number' && Number.isFinite(rawKeepalive)
      ? Math.min(2_147_483_647, Math.max(0, Math.trunc(rawKeepalive)))
      : DEFAULT_CONFIG.sseKeepaliveMs;
  const rawMaxBodyBytes = options?.maxBodyBytes;
  const maxBodyBytes =
    typeof rawMaxBodyBytes === 'number' &&
    Number.isFinite(rawMaxBodyBytes) &&
    Math.trunc(rawMaxBodyBytes) > 0
      ? Math.trunc(rawMaxBodyBytes)
      : DEFAULT_CONFIG.maxMcpBodyBytes;
  const serverName = options?.serverName ?? DEFAULT_SERVER_NAME;
  const serverVersion = options?.serverVersion ?? DEFAULT_SERVER_VERSION;
  const mcpPath = options?.path ?? DEFAULT_MCP_PATH;

  const token = randomBytes(32).toString('hex');
  const expectedTokenBuf = Buffer.from(token, 'utf8');

  let tools: PiToolDef[] = [];
  const handlers = new Map<string, McpToolCallHandler>();
  let closed = false;
  let closePromise: Promise<void> | null = null;

  const inFlightCalls = new Set<InFlightCall>();

  const handleToolsCall = async (
    req: IncomingMessage,
    res: ServerResponse,
    id: JsonRpcId,
    params: unknown,
  ): Promise<void> => {
    if (!isPlainRecord(params) || typeof params['name'] !== 'string' || params['name'].length === 0) {
      sendJson(res, 200, {
        jsonrpc: '2.0',
        id,
        error: { code: -32602, message: 'Invalid params: missing tool name' },
      });
      return;
    }

    const rawArgs = params['arguments'];
    if (rawArgs !== undefined && !isPlainRecord(rawArgs)) {
      sendJson(res, 200, {
        jsonrpc: '2.0',
        id,
        error: { code: -32602, message: 'Invalid params: arguments must be an object' },
      });
      return;
    }

    if (closed) {
      sendJson(res, 200, {
        jsonrpc: '2.0',
        id,
        error: { code: -32000, message: 'MCP bridge closed' },
      });
      return;
    }

    const toolName = params['name'];
    const toolArgs: Record<string, unknown> = rawArgs ?? {};
    const meta = isPlainRecord(params['_meta']) ? params['_meta'] : undefined;
    const conversationId = meta?.[CONVERSATION_ID_META_KEY];

    if (typeof conversationId !== 'string' || conversationId.length === 0) {
      sendJson(res, 200, {
        jsonrpc: '2.0',
        id,
        error: {
          code: -32000,
          message: 'Missing or invalid _meta["antigravity.google/conversation_id"]',
        },
      });
      return;
    }

    const handler = handlers.get(conversationId);
    if (handler === undefined) {
      sendJson(res, 200, {
        jsonrpc: '2.0',
        id,
        error: {
          code: -32000,
          message: 'No registered tool call handler for conversation_id',
        },
      });
      return;
    }

    if (isConnectionClosed(req, res)) {
      return;
    }

    // Immediately flush SSE headers to prevent client header timeout during long tool runs.
    res.writeHead(200, {
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-cache',
      Connection: 'keep-alive',
    });
    res.flushHeaders();

    const abortController = new AbortController();
    const inFlight: InFlightCall = {
      id,
      res,
      abortController,
      timer: null,
    };
    inFlightCalls.add(inFlight);

    const onDisconnect = () => {
      if (!res.writableEnded && !abortController.signal.aborted) {
        abortController.abort(new Error('MCP client disconnected'));
      }
    };
    const onResponseError = () => {
      if (!abortController.signal.aborted) {
        abortController.abort(new Error('MCP response stream error'));
      }
    };

    res.on('close', onDisconnect);
    req.on('aborted', onDisconnect);
    res.on('error', onResponseError);

    if (isConnectionClosed(req, res)) {
      onDisconnect();
    }

    const rawProgressToken = meta?.['progressToken'];
    const progressToken =
      typeof rawProgressToken === 'string' || typeof rawProgressToken === 'number'
        ? rawProgressToken
        : undefined;
    let progressCount = 0;

    if (sseKeepaliveMs > 0 && !abortController.signal.aborted) {
      inFlight.timer = setInterval(() => {
        if (res.writableEnded || res.destroyed) {
          if (inFlight.timer !== null) {
            clearInterval(inFlight.timer);
            inFlight.timer = null;
          }
          return;
        }
        res.write(': keepalive\n\n');
        if (progressToken !== undefined) {
          progressCount += 1;
          writeSseMessage(res, {
            jsonrpc: '2.0',
            method: 'notifications/progress',
            params: {
              progressToken,
              progress: progressCount,
            },
          });
        }
      }, sseKeepaliveMs);
      inFlight.timer.unref();
    }

    try {
      const result = await handler(toolName, toolArgs, abortController.signal);
      if (!res.writableEnded && !res.destroyed) {
        writeSseMessage(res, {
          jsonrpc: '2.0',
          id,
          result,
        });
        res.end();
      }
    } catch (err: unknown) {
      const rawMessage = err instanceof Error ? err.message : String(err);
      const safeMessage = redactSecrets(rawMessage || 'Tool call failed', [token]);
      if (!res.writableEnded && !res.destroyed) {
        writeSseMessage(res, {
          jsonrpc: '2.0',
          id,
          error: {
            code: -32000,
            message: safeMessage,
          },
        });
        res.end();
      }
    } finally {
      if (inFlight.timer !== null) {
        clearInterval(inFlight.timer);
        inFlight.timer = null;
      }
      inFlightCalls.delete(inFlight);
      res.off('close', onDisconnect);
      req.off('aborted', onDisconnect);
      res.off('error', onResponseError);
    }
  };

  const handleRequest = async (req: IncomingMessage, res: ServerResponse): Promise<void> => {
    // 1. Constant-time Bearer authentication check before reading body.
    if (!verifyBearerToken(req.headers.authorization, expectedTokenBuf)) {
      sendJson(res, 401, { error: 'Unauthorized' });
      return;
    }

    // 2. Endpoint path validation.
    let pathname: string;
    try {
      pathname = new URL(req.url ?? '/', 'http://127.0.0.1').pathname;
    } catch {
      sendJson(res, 400, { error: 'Bad Request' });
      return;
    }
    if (pathname !== mcpPath) {
      sendJson(res, 404, { error: 'Not Found' });
      return;
    }

    // 3. HTTP method validation (Streamable HTTP JSON-RPC uses POST).
    if (req.method !== 'POST') {
      res.writeHead(405, {
        Allow: 'POST',
        'Content-Type': 'application/json; charset=utf-8',
      });
      res.end(JSON.stringify({ error: 'Method Not Allowed' }));
      return;
    }

    // 4. Read request body with strict byte cap (never calling req.resume() on oversized bodies).
    let rawBody: Buffer;
    try {
      rawBody = await readRequestBody(req, maxBodyBytes);
    } catch (err: unknown) {
      if (err instanceof BodyTooLargeError) {
        sendPayloadTooLargeAndClose(res);
        return;
      }
      if (!res.writableEnded && !res.destroyed) {
        sendJson(res, 400, { error: 'Bad Request' });
      }
      return;
    }

    // 5. Parse and validate JSON-RPC 2.0 envelope.
    let parsed: unknown;
    try {
      parsed = JSON.parse(rawBody.toString('utf8'));
    } catch {
      sendJson(res, 400, {
        jsonrpc: '2.0',
        id: null,
        error: { code: -32700, message: 'Parse error' },
      });
      return;
    }

    if (
      !isPlainRecord(parsed) ||
      parsed['jsonrpc'] !== '2.0' ||
      typeof parsed['method'] !== 'string' ||
      parsed['method'].length === 0
    ) {
      const id = isPlainRecord(parsed) && isValidJsonRpcId(parsed['id']) ? parsed['id'] : null;
      sendJson(res, 400, {
        jsonrpc: '2.0',
        id,
        error: { code: -32600, message: 'Invalid Request' },
      });
      return;
    }

    const hasId = Object.prototype.hasOwnProperty.call(parsed, 'id') && parsed['id'] !== undefined;
    if (hasId && !isValidJsonRpcId(parsed['id'])) {
      sendJson(res, 400, {
        jsonrpc: '2.0',
        id: null,
        error: { code: -32600, message: 'Invalid Request: invalid id' },
      });
      return;
    }

    const rpc: JsonRpcRequest = {
      jsonrpc: '2.0',
      method: parsed['method'],
      ...(hasId ? { id: parsed['id'] as JsonRpcId } : {}),
      ...(Object.prototype.hasOwnProperty.call(parsed, 'params')
        ? { params: parsed['params'] }
        : {}),
    };

    const id: JsonRpcId = rpc.id ?? null;

    switch (rpc.method) {
      case 'server/discover': {
        sendJson(res, 200, { jsonrpc: '2.0', id, result: {} });
        return;
      }

      case 'initialize': {
        const paramsObj = isPlainRecord(rpc.params) ? rpc.params : undefined;
        const requestedVersion = paramsObj?.['protocolVersion'];
        const protocolVersion =
          typeof requestedVersion === 'string' && requestedVersion.length > 0
            ? requestedVersion
            : DEFAULT_PROTOCOL_VERSION;
        sendJson(res, 200, {
          jsonrpc: '2.0',
          id,
          result: {
            protocolVersion,
            capabilities: { tools: {} },
            serverInfo: {
              name: serverName,
              version: serverVersion,
            },
          },
        });
        return;
      }

      case 'notifications/initialized': {
        res.writeHead(202);
        res.end();
        return;
      }

      case 'ping': {
        sendJson(res, 200, { jsonrpc: '2.0', id, result: {} });
        return;
      }

      case 'tools/list': {
        const listed = tools.map((tool) => ({
          name: tool.name,
          description: tool.description ?? '',
          inputSchema: tool.inputSchema,
        }));
        sendJson(res, 200, {
          jsonrpc: '2.0',
          id,
          result: { tools: listed },
        });
        return;
      }

      case 'tools/call': {
        await handleToolsCall(req, res, id, rpc.params);
        return;
      }

      default: {
        if (!hasId) {
          res.writeHead(202);
          res.end();
          return;
        }
        sendJson(res, 200, {
          jsonrpc: '2.0',
          id,
          error: { code: -32601, message: `Method not found: ${rpc.method}` },
        });
      }
    }
  };

  const server: Server = createServer((req, res) => {
    void handleRequest(req, res).catch((err: unknown) => {
      if (!req.aborted && !res.destroyed) reportError('MCP: handle request', err);
      const rawMessage = err instanceof Error ? err.message : String(err);
      const safeMessage = redactSecrets(rawMessage || 'Internal server error', [token]);
      if (!res.headersSent && !res.writableEnded && !res.destroyed) {
        sendJson(res, 500, {
          jsonrpc: '2.0',
          id: null,
          error: { code: -32603, message: safeMessage },
        });
      } else if (!res.writableEnded && !res.destroyed) {
        res.end();
      }
    });
  });

  await new Promise<void>((resolve, reject) => {
    const onError = (err: Error) => {
      server.off('listening', onListening);
      reject(err);
    };
    const onListening = () => {
      server.off('error', onError);
      resolve();
    };
    server.once('error', onError);
    server.once('listening', onListening);
    server.listen(0, '127.0.0.1');
  });

  const addr = server.address() as AddressInfo | null;
  if (addr === null || typeof addr === 'string') {
    server.close();
    throw new Error('Failed to bind MCP bridge to 127.0.0.1');
  }

  const url = `http://127.0.0.1:${addr.port}${mcpPath}`;

  const close = (): Promise<void> => {
    if (closePromise !== null) return closePromise;

    let resolveClose!: () => void;
    let rejectClose!: (err: Error) => void;
    closePromise = new Promise<void>((resolve, reject) => {
      resolveClose = resolve;
      rejectClose = reject;
    });

    closed = true;
    handlers.clear();

    const pendingCalls = Array.from(inFlightCalls);
    inFlightCalls.clear();

    for (const call of pendingCalls) {
      if (call.timer !== null) {
        clearInterval(call.timer);
        call.timer = null;
      }
      if (!call.abortController.signal.aborted) {
        call.abortController.abort(new Error('MCP bridge closed'));
      }
      if (!call.res.writableEnded && !call.res.destroyed) {
        writeSseMessage(call.res, {
          jsonrpc: '2.0',
          id: call.id,
          error: { code: -32000, message: 'MCP bridge closed' },
        });
        call.res.end();
      }
    }

    server.close((err) => {
      if (err) rejectClose(err);
      else resolveClose();
    });
    server.closeAllConnections();

    return closePromise;
  };

  return {
    url,
    token,
    setTools(nextTools: readonly PiToolDef[]): void {
      tools = nextTools.map((tool) => ({
        name: tool.name,
        ...(tool.description !== undefined ? { description: tool.description } : {}),
        inputSchema: tool.inputSchema,
      }));
    },
    registerCascadeHandler(cascadeId: string, handler: McpToolCallHandler): void {
      if (typeof cascadeId !== 'string' || cascadeId.length === 0) {
        throw new LgsvrError('invalid_argument', 'cascadeId must be a non-empty string');
      }
      if (!closed) {
        handlers.set(cascadeId, handler);
      }
    },
    unregisterCascadeHandler(cascadeId: string): void {
      handlers.delete(cascadeId);
    },
    close,
  };
}
