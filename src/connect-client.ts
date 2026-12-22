/// <reference types="node" />

/**
 * L1 Connect-RPC transport client and paginated trajectory step reader for
 * `exa.language_server_pb.LanguageServerService`.
 *
 * Uses `node:http` exclusively against `http://127.0.0.1:<port>` with:
 * - Unary JSON RPCs (`application/json`) + configurable per-call timeout & AbortSignal
 * - Server-streaming RPC (`application/connect+json`) with 5-byte `[flags:u8][len:u32be]`
 *   envelope framing, `onOpen` handshake callback, 16 MiB frame cap, compression
 *   rejection, and EndStream error handling
 * - 256-step paginated trajectory step reading (`fetchTrajectoryStepsFrom` / `fetchAllTrajectorySteps`)
 * - Typed `LgsvrError` mapping and canonical L0 secret redaction
 *
 * Strictly L1: depends only on `./types.ts` and Node built-in modules.
 */

import * as http from 'node:http';
import type { ClientRequest, IncomingMessage } from 'node:http';
import { DEFAULT_CONFIG, isPlainRecord, LgsvrError, redactSecrets } from './types.ts';
import type {
  CancelCascadeInvocationRequest,
  CancelCascadeInvocationResponse,
  CortexStep,
  DeleteCascadeTrajectoryRequest,
  DeleteCascadeTrajectoryResponse,
  ForkConversationRequest,
  ForkConversationResponse,
  GetAuthStatusRequest,
  GetAuthStatusResponse,
  GetAvailableModelsRequest,
  GetAvailableModelsResponse,
  GetCascadeTrajectoryGeneratorMetadataRequest,
  GetCascadeTrajectoryGeneratorMetadataResponse,
  GetCascadeTrajectoryStepsRequest,
  GetCascadeTrajectoryStepsResponse,
  LgsvrErrorCode,
  RefreshMcpServersRequest,
  RefreshMcpServersResponse,
  SendUserCascadeMessageRequest,
  SendUserCascadeMessageResponse,
  StartCascadeRequest,
  StartCascadeResponse,
  StreamAgentStateUpdatesRequest,
  StreamAgentStateUpdatesResponse,
} from './types.ts';

const SERVICE_PATH_PREFIX = '/exa.language_server_pb.LanguageServerService/';
const CONNECT_PROTOCOL_VERSION = '1';
const MAX_ERROR_BODY_BYTES = 64 * 1024;
const FRAME_HEADER_BYTES = 5;
const FLAG_COMPRESSED = 0x01;
const FLAG_END_STREAM = 0x02;
const EMPTY_BUFFER = Buffer.alloc(0);

export const TRAJECTORY_STEPS_PAGE_SIZE = 256;
export const MAX_TRAJECTORY_STEPS = 65_536;

const CONNECT_CODE_MAP: Readonly<Record<string, LgsvrErrorCode>> = {
  unauthenticated: 'unauthenticated',
  permission_denied: 'unauthenticated',
  invalid_argument: 'invalid_argument',
  out_of_range: 'invalid_argument',
  failed_precondition: 'failed_precondition',
  aborted: 'failed_precondition',
  already_exists: 'failed_precondition',
  not_found: 'failed_precondition',
  resource_exhausted: 'resource_exhausted',
  unavailable: 'unavailable',
  deadline_exceeded: 'unavailable',
  canceled: 'canceled',
  cancelled: 'canceled',
  internal: 'internal',
  data_loss: 'internal',
  unimplemented: 'internal',
  unknown: 'unknown',
};

export interface ConnectClientOptions {
  baseUrl: string;
  csrfToken: string;
  unaryTimeoutMs?: number;
  maxFrameBytes?: number;
}

export interface ConnectCallOptions {
  timeoutMs?: number;
  signal?: AbortSignal;
}

export interface ConnectStreamOptions {
  signal?: AbortSignal;
  maxFrameBytes?: number;
  onOpen?: () => void;
}

export type TrajectoryStepsClient = Pick<ConnectClient, 'getCascadeTrajectorySteps'>;

interface ParsedEndpoint {
  hostname: string;
  port: number;
  basePath: string;
}

interface ConnectErrorPayload {
  code?: unknown;
  message?: unknown;
}

interface ConnectEndStreamPayload {
  error?: ConnectErrorPayload;
}

function parseLoopbackEndpoint(baseUrl: string): ParsedEndpoint {
  let parsed: URL;
  try {
    parsed = new URL(baseUrl);
  } catch (err) {
    throw new LgsvrError(
      'invalid_argument',
      `Invalid Connect-RPC baseUrl: ${redactSecrets(baseUrl)}`,
      { cause: err },
    );
  }

  if (parsed.protocol !== 'http:') {
    throw new LgsvrError(
      'invalid_argument',
      `Connect-RPC baseUrl must use http:// protocol (got ${parsed.protocol})`,
    );
  }

  if (parsed.hostname !== '127.0.0.1') {
    throw new LgsvrError(
      'invalid_argument',
      `Connect-RPC baseUrl must target loopback 127.0.0.1 (got ${parsed.hostname})`,
    );
  }

  const port = parsed.port.length > 0 ? Number(parsed.port) : 80;
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new LgsvrError('invalid_argument', 'Invalid Connect-RPC port in baseUrl');
  }

  const basePath = parsed.pathname.endsWith('/')
    ? parsed.pathname.slice(0, -1)
    : parsed.pathname;

  return { hostname: parsed.hostname, port, basePath };
}

function mapConnectCode(rawCode: unknown): LgsvrErrorCode | undefined {
  if (typeof rawCode !== 'string') {
    return undefined;
  }
  const normalized = rawCode.trim().toLowerCase();
  return Object.hasOwn(CONNECT_CODE_MAP, normalized) ? CONNECT_CODE_MAP[normalized] : undefined;
}

function mapHttpStatusToErrorCode(status: number): LgsvrErrorCode {
  switch (status) {
    case 400:
      return 'invalid_argument';
    case 401:
    case 403:
      return 'unauthenticated';
    case 404:
    case 409:
    case 412:
      return 'failed_precondition';
    case 408:
    case 502:
    case 503:
    case 504:
      return 'unavailable';
    case 429:
      return 'resource_exhausted';
    case 499:
      return 'canceled';
    case 500:
    case 501:
      return 'internal';
    default:
      if (status >= 500) {
        return 'internal';
      }
      if (status >= 400) {
        return 'invalid_argument';
      }
      return 'unknown';
  }
}

function buildConnectError(
  method: string,
  httpStatus: number | undefined,
  bodyText: string,
  csrfToken: string,
): LgsvrError {
  let connectCode: LgsvrErrorCode | undefined;
  let detail: string | undefined;

  const trimmed = bodyText.trim();
  if (trimmed.length > 0) {
    try {
      const parsed: unknown = JSON.parse(trimmed);
      if (parsed !== null && typeof parsed === 'object') {
        const obj = parsed as ConnectErrorPayload;
        connectCode = mapConnectCode(obj.code);
        if (typeof obj.message === 'string' && obj.message.trim().length > 0) {
          detail = obj.message.trim();
        }
      }
    } catch {
      detail = trimmed.slice(0, 512);
    }
  }

  const code: LgsvrErrorCode =
    connectCode ?? (httpStatus !== undefined ? mapHttpStatusToErrorCode(httpStatus) : 'unknown');

  const statusPart = httpStatus !== undefined ? ` (HTTP ${httpStatus})` : '';
  const rawMessage = detail
    ? `Connect RPC ${method} failed${statusPart}: ${detail}`
    : `Connect RPC ${method} failed${statusPart}: ${code}`;

  return new LgsvrError(code, redactSecrets(rawMessage, [csrfToken]), {
    httpStatus,
  });
}

function encodeConnectFrame(payload: Buffer): Buffer {
  const frame = Buffer.allocUnsafe(FRAME_HEADER_BYTES + payload.byteLength);
  frame[0] = 0x00;
  frame.writeUInt32BE(payload.byteLength, 1);
  payload.copy(frame, FRAME_HEADER_BYTES);
  return frame;
}

async function readStreamUpTo(stream: IncomingMessage, maxBytes: number): Promise<Buffer> {
  const chunks: Buffer[] = [];
  let total = 0;

  for await (const rawChunk of stream) {
    const chunk = Buffer.isBuffer(rawChunk) ? rawChunk : Buffer.from(rawChunk as Uint8Array);
    if (total + chunk.byteLength > maxBytes) {
      const remaining = maxBytes - total;
      if (remaining > 0) {
        chunks.push(chunk.subarray(0, remaining));
      }
      stream.destroy();
      break;
    }
    chunks.push(chunk);
    total += chunk.byteLength;
  }

  return chunks.length === 0 ? EMPTY_BUFFER : Buffer.concat(chunks);
}

function safeDestroyRequest(req: ClientRequest): void {
  if (!req.destroyed) {
    req.on('error', () => {
      // Swallow post-destroy socket errors.
    });
    req.destroy();
  }
}

export class ConnectClient {
  readonly #endpoint: ParsedEndpoint;
  readonly #csrfToken: string;
  readonly #unaryTimeoutMs: number;
  readonly #maxFrameBytes: number;

  constructor(options: ConnectClientOptions) {
    this.#endpoint = parseLoopbackEndpoint(options.baseUrl);
    this.#csrfToken = options.csrfToken;
    this.#unaryTimeoutMs = options.unaryTimeoutMs ?? DEFAULT_CONFIG.unaryTimeoutMs;
    this.#maxFrameBytes = options.maxFrameBytes ?? DEFAULT_CONFIG.maxFrameBytes;
  }

  #buildPath(method: string): string {
    return `${this.#endpoint.basePath}${SERVICE_PATH_PREFIX}${method}`;
  }

  #redact(message: string): string {
    return redactSecrets(message, [this.#csrfToken]);
  }

  async callUnary<TReq, TRes>(
    method: string,
    request: TReq,
    options?: ConnectCallOptions,
  ): Promise<TRes> {
    const signal = options?.signal;
    if (signal?.aborted) {
      throw new LgsvrError('canceled', this.#redact(`Connect RPC ${method} canceled`), {
        retryable: false,
        cause: signal.reason,
      });
    }

    const timeoutMs = options?.timeoutMs ?? this.#unaryTimeoutMs;
    const bodyBuf = Buffer.from(JSON.stringify(request ?? {}), 'utf8');

    return await new Promise<TRes>((resolve, reject) => {
      let settled = false;
      let timedOut = false;
      let aborted = false;
      let timer: ReturnType<typeof setTimeout> | undefined;
      let activeRes: IncomingMessage | undefined;

      const cleanup = (): void => {
        if (timer !== undefined) {
          clearTimeout(timer);
          timer = undefined;
        }
        if (signal) {
          signal.removeEventListener('abort', onAbort);
        }
      };

      const fail = (err: LgsvrError): void => {
        if (settled) {
          return;
        }
        settled = true;
        cleanup();
        reject(err);
      };

      const succeed = (value: TRes): void => {
        if (settled) {
          return;
        }
        settled = true;
        cleanup();
        resolve(value);
      };

      const req = http.request({
        hostname: this.#endpoint.hostname,
        port: this.#endpoint.port,
        path: this.#buildPath(method),
        method: 'POST',
        agent: false,
        headers: {
          'Content-Type': 'application/json',
          'Connect-Protocol-Version': CONNECT_PROTOCOL_VERSION,
          'X-Codeium-Csrf-Token': this.#csrfToken,
          'Accept-Encoding': 'identity',
          'Content-Length': String(bodyBuf.byteLength),
        },
      });

      const onAbort = (): void => {
        aborted = true;
        if (activeRes && !activeRes.destroyed) {
          activeRes.destroy();
        }
        safeDestroyRequest(req);
        fail(
          new LgsvrError('canceled', this.#redact(`Connect RPC ${method} canceled`), {
            retryable: false,
            cause: signal?.reason,
          }),
        );
      };

      if (signal) {
        signal.addEventListener('abort', onAbort, { once: true });
      }

      if (Number.isFinite(timeoutMs) && timeoutMs > 0) {
        timer = setTimeout(() => {
          timedOut = true;
          if (activeRes && !activeRes.destroyed) {
            activeRes.destroy();
          }
          safeDestroyRequest(req);
          fail(
            new LgsvrError(
              'unavailable',
              this.#redact(`Connect RPC ${method} timed out after ${timeoutMs}ms`),
              { retryable: true },
            ),
          );
        }, timeoutMs);
        timer.unref();
      }

      req.on('error', (err) => {
        if (aborted) {
          fail(
            new LgsvrError('canceled', this.#redact(`Connect RPC ${method} canceled`), {
              retryable: false,
              cause: signal?.reason ?? err,
            }),
          );
          return;
        }
        if (timedOut) {
          fail(
            new LgsvrError(
              'unavailable',
              this.#redact(`Connect RPC ${method} timed out after ${timeoutMs}ms`),
              { retryable: true, cause: err },
            ),
          );
          return;
        }
        fail(
          new LgsvrError(
            'unavailable',
            this.#redact(`Connect RPC ${method} transport error: ${err.message}`),
            { retryable: true, cause: err },
          ),
        );
      });

      req.on('response', (res) => {
        activeRes = res;
        const statusCode = res.statusCode ?? 0;
        const isOk = statusCode >= 200 && statusCode < 300;
        const cap = isOk ? this.#maxFrameBytes : MAX_ERROR_BODY_BYTES;
        const chunks: Buffer[] = [];
        let totalBytes = 0;
        let overflowed = false;

        res.on('data', (rawChunk: Buffer | string) => {
          const chunk = Buffer.isBuffer(rawChunk) ? rawChunk : Buffer.from(rawChunk);
          if (totalBytes + chunk.byteLength > cap) {
            if (isOk) {
              overflowed = true;
              res.destroy();
              safeDestroyRequest(req);
              fail(
                new LgsvrError(
                  'protocol_error',
                  this.#redact(
                    `Connect RPC ${method} response exceeds ${cap} byte limit`,
                  ),
                  { httpStatus: statusCode },
                ),
              );
              return;
            }
            const remaining = cap - totalBytes;
            if (remaining > 0) {
              chunks.push(chunk.subarray(0, remaining));
              totalBytes += remaining;
            }
            overflowed = true;
            res.destroy();
            return;
          }
          chunks.push(chunk);
          totalBytes += chunk.byteLength;
        });

        res.on('error', (err) => {
          if (aborted || timedOut || settled) {
            return;
          }
          fail(
            new LgsvrError(
              'unavailable',
              this.#redact(`Connect RPC ${method} response error: ${err.message}`),
              { httpStatus: statusCode || undefined, retryable: true, cause: err },
            ),
          );
        });

        const finalize = (): void => {
          if (settled) {
            return;
          }
          if (aborted) {
            fail(
              new LgsvrError('canceled', this.#redact(`Connect RPC ${method} canceled`), {
                retryable: false,
                cause: signal?.reason,
              }),
            );
            return;
          }
          if (timedOut) {
            fail(
              new LgsvrError(
                'unavailable',
                this.#redact(`Connect RPC ${method} timed out after ${timeoutMs}ms`),
                { retryable: true },
              ),
            );
            return;
          }

          const bodyText =
            chunks.length === 0 ? '' : Buffer.concat(chunks).toString('utf8');

          if (!isOk) {
            fail(buildConnectError(method, statusCode, bodyText, this.#csrfToken));
            return;
          }

          if (bodyText.trim().length === 0) {
            succeed({} as TRes);
            return;
          }

          let parsed: unknown;
          try {
            parsed = JSON.parse(bodyText);
          } catch (err) {
            fail(
              new LgsvrError(
                'protocol_error',
                this.#redact(`Connect RPC ${method} returned invalid JSON`),
                { httpStatus: statusCode, cause: err },
              ),
            );
            return;
          }
          if (!isPlainRecord(parsed)) {
            fail(
              new LgsvrError(
                'protocol_error',
                this.#redact(`Connect RPC ${method} returned non-object JSON response`),
                { httpStatus: statusCode },
              ),
            );
            return;
          }
          succeed(parsed as TRes);
        };

        res.on('end', finalize);
        res.on('close', () => {
          if (!settled && overflowed && !isOk) {
            finalize();
          } else if (!settled && !res.complete) {
            if (aborted) {
              fail(
                new LgsvrError('canceled', this.#redact(`Connect RPC ${method} canceled`), {
                  retryable: false,
                  cause: signal?.reason,
                }),
              );
            } else if (timedOut) {
              fail(
                new LgsvrError(
                  'unavailable',
                  this.#redact(`Connect RPC ${method} timed out after ${timeoutMs}ms`),
                  { retryable: true },
                ),
              );
            } else {
              fail(
                new LgsvrError(
                  'unavailable',
                  this.#redact(`Connect RPC ${method} connection closed prematurely`),
                  { httpStatus: statusCode || undefined, retryable: true },
                ),
              );
            }
          }
        });
      });

      req.end(bodyBuf);
    });
  }

  async *callServerStream<TReq, TRes>(
    method: string,
    request: TReq,
    options?: ConnectStreamOptions,
  ): AsyncGenerator<TRes, void, undefined> {
    const signal = options?.signal;
    if (signal?.aborted) {
      throw new LgsvrError('canceled', this.#redact(`Connect stream ${method} canceled`), {
        retryable: false,
        cause: signal.reason,
      });
    }

    const maxFrameBytes = options?.maxFrameBytes ?? this.#maxFrameBytes;
    const payloadBuf = Buffer.from(JSON.stringify(request ?? {}), 'utf8');
    const framedReq = encodeConnectFrame(payloadBuf);

    const req = http.request({
      hostname: this.#endpoint.hostname,
      port: this.#endpoint.port,
      path: this.#buildPath(method),
      method: 'POST',
      agent: false,
      headers: {
        'Content-Type': 'application/connect+json',
        'Connect-Protocol-Version': CONNECT_PROTOCOL_VERSION,
        'Connect-Accept-Encoding': 'identity',
        'Accept-Encoding': 'identity',
        'X-Codeium-Csrf-Token': this.#csrfToken,
        'Content-Length': String(framedReq.byteLength),
      },
    });

    let aborted = false;
    let res: IncomingMessage | undefined;

    const onAbort = (): void => {
      aborted = true;
      if (res && !res.destroyed) {
        res.destroy();
      }
      safeDestroyRequest(req);
    };

    if (signal) {
      signal.addEventListener('abort', onAbort, { once: true });
    }

    try {
      res = await new Promise<IncomingMessage>((resolve, reject) => {
        let settled = false;

        const onSignalAbortDuringConnect = (): void => {
          if (settled) {
            return;
          }
          settled = true;
          reject(
            new LgsvrError('canceled', this.#redact(`Connect stream ${method} canceled`), {
              retryable: false,
              cause: signal?.reason,
            }),
          );
        };

        if (signal) {
          signal.addEventListener('abort', onSignalAbortDuringConnect, { once: true });
        }

        const cleanupConnect = (): void => {
          if (signal) {
            signal.removeEventListener('abort', onSignalAbortDuringConnect);
          }
        };

        req.once('response', (incoming) => {
          if (settled) {
            incoming.destroy();
            return;
          }
          settled = true;
          cleanupConnect();
          resolve(incoming);
        });

        req.once('error', (err) => {
          if (settled) {
            return;
          }
          settled = true;
          cleanupConnect();
          if (aborted) {
            reject(
              new LgsvrError('canceled', this.#redact(`Connect stream ${method} canceled`), {
                retryable: false,
                cause: signal?.reason ?? err,
              }),
            );
            return;
          }
          reject(
            new LgsvrError(
              'unavailable',
              this.#redact(`Connect stream ${method} transport error: ${err.message}`),
              { retryable: true, cause: err },
            ),
          );
        });

        req.end(framedReq);
      });

      const statusCode = res.statusCode ?? 0;
      if (statusCode < 200 || statusCode >= 300) {
        let errBuf: Buffer;
        try {
          errBuf = await readStreamUpTo(res, MAX_ERROR_BODY_BYTES);
        } catch (err) {
          if (aborted || signal?.aborted) {
            throw new LgsvrError('canceled', this.#redact(`Connect stream ${method} canceled`), {
              retryable: false,
              cause: signal?.reason ?? err,
            });
          }
          const message = err instanceof Error ? err.message : String(err);
          throw new LgsvrError(
            'unavailable',
            this.#redact(`Connect stream ${method} error response read failed: ${message}`),
            { httpStatus: statusCode || undefined, retryable: true, cause: err },
          );
        }
        if (aborted || signal?.aborted) {
          throw new LgsvrError('canceled', this.#redact(`Connect stream ${method} canceled`), {
            retryable: false,
            cause: signal?.reason,
          });
        }
        throw buildConnectError(method, statusCode, errBuf.toString('utf8'), this.#csrfToken);
      }

      if (aborted || signal?.aborted) {
        throw new LgsvrError('canceled', this.#redact(`Connect stream ${method} canceled`), {
          retryable: false,
          cause: signal?.reason,
        });
      }

      options?.onOpen?.();

      let buffer: Buffer = EMPTY_BUFFER;
      let endedCleanly = false;

      try {
        for await (const rawChunk of res) {
          if (aborted || signal?.aborted) {
            throw new LgsvrError('canceled', this.#redact(`Connect stream ${method} canceled`), {
              retryable: false,
              cause: signal?.reason,
            });
          }

          const chunk = Buffer.isBuffer(rawChunk)
            ? rawChunk
            : Buffer.from(rawChunk as Uint8Array);
          buffer = buffer.byteLength === 0 ? chunk : Buffer.concat([buffer, chunk]);

          while (buffer.byteLength >= FRAME_HEADER_BYTES) {
            if (aborted || signal?.aborted) {
              throw new LgsvrError('canceled', this.#redact(`Connect stream ${method} canceled`), {
                retryable: false,
                cause: signal?.reason,
              });
            }

            const flags = buffer[0]!;
            const frameLen = buffer.readUInt32BE(1);

            if ((flags & FLAG_COMPRESSED) !== 0) {
              throw new LgsvrError(
                'protocol_error',
                this.#redact(
                  `Connect stream ${method} received unsupported compressed frame (flags=0x${flags.toString(16)})`,
                ),
              );
            }

            if (frameLen > maxFrameBytes) {
              throw new LgsvrError(
                'protocol_error',
                this.#redact(
                  `Connect stream ${method} frame length ${frameLen} exceeds maximum ${maxFrameBytes} bytes`,
                ),
              );
            }

            const totalFrameBytes = FRAME_HEADER_BYTES + frameLen;
            if (buffer.byteLength < totalFrameBytes) {
              break;
            }

            const framePayload = buffer.subarray(FRAME_HEADER_BYTES, totalFrameBytes);
            buffer =
              buffer.byteLength === totalFrameBytes
                ? EMPTY_BUFFER
                : buffer.subarray(totalFrameBytes);

            const payloadText = framePayload.toString('utf8');

            if ((flags & FLAG_END_STREAM) !== 0) {
              if (flags !== FLAG_END_STREAM) {
                throw new LgsvrError(
                  'protocol_error',
                  this.#redact(
                    `Connect stream ${method} received unsupported EndStream frame flags 0x${flags.toString(16)}`,
                  ),
                );
              }
              let endPayload: ConnectEndStreamPayload = {};
              if (payloadText.trim().length > 0) {
                let parsed: unknown;
                try {
                  parsed = JSON.parse(payloadText);
                } catch (err) {
                  throw new LgsvrError(
                    'protocol_error',
                    this.#redact(`Connect stream ${method} received invalid EndStream JSON`),
                    { cause: err },
                  );
                }
                if (!isPlainRecord(parsed)) {
                  throw new LgsvrError(
                    'protocol_error',
                    this.#redact(`Connect stream ${method} received non-object EndStream JSON`),
                  );
                }
                endPayload = parsed as ConnectEndStreamPayload;
              }

              if (endPayload.error !== undefined && endPayload.error !== null) {
                const errCode = mapConnectCode(endPayload.error.code) ?? 'unknown';
                const errMsg =
                  typeof endPayload.error.message === 'string' &&
                  endPayload.error.message.trim().length > 0
                    ? endPayload.error.message.trim()
                    : errCode;
                throw new LgsvrError(
                  errCode,
                  this.#redact(`Connect stream ${method} error: ${errMsg}`),
                );
              }

              endedCleanly = true;
              return;
            }

            if (flags !== 0x00) {
              throw new LgsvrError(
                'protocol_error',
                this.#redact(
                  `Connect stream ${method} received unsupported frame flags 0x${flags.toString(16)}`,
                ),
              );
            }

            let parsedFrame: unknown;
            try {
              parsedFrame = JSON.parse(payloadText);
            } catch (err) {
              throw new LgsvrError(
                'protocol_error',
                this.#redact(`Connect stream ${method} received invalid JSON frame`),
                { cause: err },
              );
            }
            if (!isPlainRecord(parsedFrame)) {
              throw new LgsvrError(
                'protocol_error',
                this.#redact(`Connect stream ${method} received non-object JSON frame`),
              );
            }

            yield parsedFrame as TRes;
          }
        }
      } catch (err) {
        if (aborted) {
          throw new LgsvrError('canceled', this.#redact(`Connect stream ${method} canceled`), {
            retryable: false,
            cause: signal?.reason ?? err,
          });
        }
        if (err instanceof LgsvrError) {
          throw err;
        }
        const message = err instanceof Error ? err.message : String(err);
        throw new LgsvrError(
          'unavailable',
          this.#redact(`Connect stream ${method} read error: ${message}`),
          { retryable: true, cause: err },
        );
      }

      if (aborted || signal?.aborted) {
        throw new LgsvrError('canceled', this.#redact(`Connect stream ${method} canceled`), {
          retryable: false,
          cause: signal?.reason,
        });
      }

      if (!endedCleanly) {
        const detail =
          buffer.byteLength > 0
            ? `ended unexpectedly with ${buffer.byteLength} trailing bytes`
            : 'ended without EndStream frame';
        throw new LgsvrError(
          'protocol_error',
          this.#redact(`Connect stream ${method} ${detail}`),
        );
      }
    } finally {
      if (signal) {
        signal.removeEventListener('abort', onAbort);
      }
      if (res && !res.destroyed) {
        res.destroy();
      }
      safeDestroyRequest(req);
    }
  }

  // -------------------------------------------------------------------------
  // 11 LanguageServerService RPCs (Spec §3.1)
  // -------------------------------------------------------------------------

  getAuthStatus(
    request: GetAuthStatusRequest = {},
    options?: ConnectCallOptions,
  ): Promise<GetAuthStatusResponse> {
    return this.callUnary<GetAuthStatusRequest, GetAuthStatusResponse>(
      'GetAuthStatus',
      request,
      options,
    );
  }

  getAvailableModels(
    request: GetAvailableModelsRequest = {},
    options?: ConnectCallOptions,
  ): Promise<GetAvailableModelsResponse> {
    return this.callUnary<GetAvailableModelsRequest, GetAvailableModelsResponse>(
      'GetAvailableModels',
      request,
      options,
    );
  }

  refreshMcpServers(
    request: RefreshMcpServersRequest = {},
    options?: ConnectCallOptions,
  ): Promise<RefreshMcpServersResponse> {
    return this.callUnary<RefreshMcpServersRequest, RefreshMcpServersResponse>(
      'RefreshMcpServers',
      request,
      options,
    );
  }

  startCascade(
    request: StartCascadeRequest,
    options?: ConnectCallOptions,
  ): Promise<StartCascadeResponse> {
    return this.callUnary<StartCascadeRequest, StartCascadeResponse>(
      'StartCascade',
      request,
      options,
    );
  }

  sendUserCascadeMessage(
    request: SendUserCascadeMessageRequest,
    options?: ConnectCallOptions,
  ): Promise<SendUserCascadeMessageResponse> {
    return this.callUnary<SendUserCascadeMessageRequest, SendUserCascadeMessageResponse>(
      'SendUserCascadeMessage',
      request,
      options,
    );
  }

  streamAgentStateUpdates(
    request: StreamAgentStateUpdatesRequest,
    options?: ConnectStreamOptions,
  ): AsyncGenerator<StreamAgentStateUpdatesResponse, void, undefined> {
    return this.callServerStream<
      StreamAgentStateUpdatesRequest,
      StreamAgentStateUpdatesResponse
    >('StreamAgentStateUpdates', request, options);
  }

  getCascadeTrajectorySteps(
    request: GetCascadeTrajectoryStepsRequest,
    options?: ConnectCallOptions,
  ): Promise<GetCascadeTrajectoryStepsResponse> {
    return this.callUnary<
      GetCascadeTrajectoryStepsRequest,
      GetCascadeTrajectoryStepsResponse
    >('GetCascadeTrajectorySteps', request, options);
  }

  getCascadeTrajectoryGeneratorMetadata(
    request: GetCascadeTrajectoryGeneratorMetadataRequest,
    options?: ConnectCallOptions,
  ): Promise<GetCascadeTrajectoryGeneratorMetadataResponse> {
    return this.callUnary<
      GetCascadeTrajectoryGeneratorMetadataRequest,
      GetCascadeTrajectoryGeneratorMetadataResponse
    >('GetCascadeTrajectoryGeneratorMetadata', request, options);
  }

  cancelCascadeInvocation(
    request: CancelCascadeInvocationRequest,
    options?: ConnectCallOptions,
  ): Promise<CancelCascadeInvocationResponse> {
    return this.callUnary<
      CancelCascadeInvocationRequest,
      CancelCascadeInvocationResponse
    >('CancelCascadeInvocation', request, {
      ...options,
      timeoutMs: options?.timeoutMs ?? DEFAULT_CONFIG.cancelTimeoutMs,
    });
  }

  forkConversation(
    request: ForkConversationRequest,
    options?: ConnectCallOptions,
  ): Promise<ForkConversationResponse> {
    return this.callUnary<ForkConversationRequest, ForkConversationResponse>(
      'ForkConversation',
      request,
      options,
    );
  }

  deleteCascadeTrajectory(
    request: DeleteCascadeTrajectoryRequest,
    options?: ConnectCallOptions,
  ): Promise<DeleteCascadeTrajectoryResponse> {
    return this.callUnary<
      DeleteCascadeTrajectoryRequest,
      DeleteCascadeTrajectoryResponse
    >('DeleteCascadeTrajectory', request, options);
  }
}

/**
 * Fetches trajectory steps starting at `startOffset` across 256-step server pages
 * (`while (page.length >= TRAJECTORY_STEPS_PAGE_SIZE)`), bounded by `MAX_TRAJECTORY_STEPS`.
 */
export async function fetchTrajectoryStepsFrom(
  client: TrajectoryStepsClient,
  cascadeId: string,
  startOffset: number = 0,
  options?: ConnectCallOptions,
): Promise<CortexStep[]> {
  if (!Number.isInteger(startOffset) || startOffset < 0) {
    throw new LgsvrError(
      'invalid_argument',
      `Invalid trajectory step startOffset: ${String(startOffset)}`,
    );
  }

  const collected: CortexStep[] = [];
  let offset = startOffset;

  while (true) {
    const req: GetCascadeTrajectoryStepsRequest =
      offset > 0 ? { cascadeId, stepOffset: offset } : { cascadeId };
    const res = await client.getCascadeTrajectorySteps(req, options);
    if (res.steps !== undefined && !Array.isArray(res.steps)) {
      throw new LgsvrError('protocol_error', 'GetCascadeTrajectorySteps returned non-array steps');
    }
    const page = res.steps ?? [];
    if (page.length === 0) {
      break;
    }
    if (collected.length + page.length > MAX_TRAJECTORY_STEPS) {
      throw new LgsvrError(
        'protocol_error',
        `Cascade trajectory step count exceeded maximum ${MAX_TRAJECTORY_STEPS} steps`,
      );
    }
    collected.push(...page);
    offset += page.length;
    if (page.length < TRAJECTORY_STEPS_PAGE_SIZE) {
      break;
    }
  }

  return collected;
}

/**
 * Fetches all trajectory steps from index 0 across 256-step server pages.
 */
export async function fetchAllTrajectorySteps(
  client: TrajectoryStepsClient,
  cascadeId: string,
  options?: ConnectCallOptions,
): Promise<CortexStep[]> {
  return fetchTrajectoryStepsFrom(client, cascadeId, 0, options);
}
