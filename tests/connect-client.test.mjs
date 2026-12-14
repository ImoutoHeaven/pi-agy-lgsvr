import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as http from 'node:http';
import { ConnectClient, createConnectClient, redactSecrets } from '../src/connect-client.ts';
import { LgsvrError } from '../src/types.ts';

const SERVICE_PREFIX = '/exa.language_server_pb.LanguageServerService/';

/**
 * Starts an ephemeral 127.0.0.1:0 HTTP server for a single test.
 */
async function withStubServer(handler, fn) {
  const server = http.createServer(handler);
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  const addr = server.address();
  assert.ok(addr && typeof addr === 'object');
  const baseUrl = `http://127.0.0.1:${addr.port}`;
  try {
    await fn({ baseUrl, server });
  } finally {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
}

async function readBody(req) {
  const chunks = [];
  for await (const chunk of req) {
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  }
  return Buffer.concat(chunks);
}

function makeFrame(flags, payload) {
  const body =
    typeof payload === 'string'
      ? Buffer.from(payload, 'utf8')
      : Buffer.isBuffer(payload)
        ? payload
        : Buffer.from(JSON.stringify(payload), 'utf8');
  const header = Buffer.alloc(5);
  header[0] = flags;
  header.writeUInt32BE(body.byteLength, 1);
  return Buffer.concat([header, body]);
}

describe('ConnectClient', () => {
  it('enforces loopback 127.0.0.1 http:// baseUrl', () => {
    assert.throws(
      () => new ConnectClient({ baseUrl: 'https://127.0.0.1:8080', csrfToken: 'tok' }),
      (err) => err instanceof LgsvrError && err.code === 'invalid_argument',
    );
    assert.throws(
      () => new ConnectClient({ baseUrl: 'http://example.com:8080', csrfToken: 'tok' }),
      (err) => err instanceof LgsvrError && err.code === 'invalid_argument',
    );
    assert.throws(
      () => new ConnectClient({ baseUrl: 'not-a-url', csrfToken: 'tok' }),
      (err) => err instanceof LgsvrError && err.code === 'invalid_argument',
    );
  });

  it('covers all 12 LanguageServerService RPC paths, headers, and JSON framing', async () => {
    const csrfToken = 'csrf-secret-token-12345';
    const seen = [];

    await withStubServer(
      async (req, res) => {
        const body = await readBody(req);
        const methodName = (req.url ?? '').slice(SERVICE_PREFIX.length);
        seen.push({
          httpMethod: req.method,
          url: req.url,
          methodName,
          contentType: req.headers['content-type'],
          protocolVersion: req.headers['connect-protocol-version'],
          csrf: req.headers['x-codeium-csrf-token'],
          connectAcceptEncoding: req.headers['connect-accept-encoding'],
          acceptEncoding: req.headers['accept-encoding'],
          body,
        });

        if (methodName === 'StreamAgentStateUpdates') {
          assert.equal(body[0], 0x00);
          const len = body.readUInt32BE(1);
          assert.equal(body.byteLength, 5 + len);
          const reqJson = JSON.parse(body.subarray(5).toString('utf8'));
          assert.deepEqual(reqJson, { conversationId: 'cas-1', subscriberId: 'sub-1' });

          res.writeHead(200, { 'Content-Type': 'application/connect+json' });
          res.write(
            makeFrame(0x00, {
              update: {
                status: 'CASCADE_RUN_STATUS_RUNNING',
                mainTrajectoryUpdate: { stepsUpdate: { indices: [0], steps: [] } },
              },
            }),
          );
          res.end(makeFrame(0x02, {}));
          return;
        }

        const reqJson = JSON.parse(body.toString('utf8'));
        const responses = {
          GetAuthStatus: { authResult: { hasValidAuth: true } },
          GetAvailableModels: {
            response: {
              models: {
                'gemini-3-flash': {
                  displayName: 'Gemini 3 Flash',
                  model: 'MODEL_PLACEHOLDER_M18',
                  maxTokens: 1_048_576,
                  maxOutputTokens: 65_536,
                  supportsImages: true,
                  supportsThinking: true,
                },
              },
            },
          },
          RefreshMcpServers: {},
          StartCascade: { cascadeId: `cas-from-${reqJson.requestedModel}` },
          SendUserCascadeMessage: {},
          GetCascadeTrajectorySteps: { steps: [{ type: 'CORTEX_STEP_TYPE_USER_INPUT' }] },
          GetCascadeTrajectoryGeneratorMetadata: {
            generatorMetadata: [{ chatModel: { usage: { inputTokens: 10, outputTokens: 20 } } }],
          },
          CancelCascadeInvocation: {},
          RevertToCascadeStep: {},
          ForkConversation: { cascadeId: `fork-of-${reqJson.sourceCascadeId}` },
          DeleteCascadeTrajectory: {},
        };

        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify(responses[methodName] ?? {}));
      },
      async ({ baseUrl }) => {
        const client = createConnectClient({ baseUrl, csrfToken });

        const auth = await client.getAuthStatus();
        assert.equal(auth.authResult?.hasValidAuth, true);

        const models = await client.getAvailableModels();
        assert.equal(models.response?.models?.['gemini-3-flash']?.maxTokens, 1_048_576);

        await client.refreshMcpServers();

        const started = await client.startCascade({
          source: 1,
          requestedModel: 'MODEL_PLACEHOLDER_M18',
        });
        assert.equal(started.cascadeId, 'cas-from-MODEL_PLACEHOLDER_M18');

        await client.sendUserCascadeMessage({
          cascadeId: 'cas-1',
          items: [{ text: 'hello' }],
          cascadeConfig: { plannerConfig: { requestedModel: { model: 'MODEL_PLACEHOLDER_M18' } } },
          blocking: false,
        });

        const updates = [];
        for await (const frame of client.streamAgentStateUpdates({
          conversationId: 'cas-1',
          subscriberId: 'sub-1',
        })) {
          updates.push(frame);
        }
        assert.equal(updates.length, 1);
        assert.equal(updates[0].update?.status, 'CASCADE_RUN_STATUS_RUNNING');

        const steps = await client.getCascadeTrajectorySteps({ cascadeId: 'cas-1' });
        assert.equal(steps.steps?.length, 1);

        const genMeta = await client.getCascadeTrajectoryGeneratorMetadata({ cascadeId: 'cas-1' });
        assert.equal(genMeta.generatorMetadata?.[0]?.chatModel?.usage?.outputTokens, 20);

        await client.cancelCascadeInvocation({ cascadeId: 'cas-1' });

        await client.revertToCascadeStep({
          cascadeId: 'cas-1',
          stepIndex: 2,
          conversationOnly: true,
        });

        const forked = await client.forkConversation({
          sourceCascadeId: 'cas-1',
          forkAtStepIndex: 2,
        });
        assert.equal(forked.cascadeId, 'fork-of-cas-1');

        await client.deleteCascadeTrajectory({ cascadeId: 'cas-1' });
      },
    );

    assert.equal(seen.length, 12);
    const expectedMethods = [
      'GetAuthStatus',
      'GetAvailableModels',
      'RefreshMcpServers',
      'StartCascade',
      'SendUserCascadeMessage',
      'StreamAgentStateUpdates',
      'GetCascadeTrajectorySteps',
      'GetCascadeTrajectoryGeneratorMetadata',
      'CancelCascadeInvocation',
      'RevertToCascadeStep',
      'ForkConversation',
      'DeleteCascadeTrajectory',
    ];
    assert.deepEqual(
      seen.map((s) => s.methodName),
      expectedMethods,
    );

    for (const req of seen) {
      assert.equal(req.httpMethod, 'POST');
      assert.equal(req.url, `${SERVICE_PREFIX}${req.methodName}`);
      assert.equal(req.protocolVersion, '1');
      assert.equal(req.csrf, csrfToken);
      assert.equal(req.acceptEncoding, 'identity');
      if (req.methodName === 'StreamAgentStateUpdates') {
        assert.equal(req.contentType, 'application/connect+json');
        assert.equal(req.connectAcceptEncoding, 'identity');
      } else {
        assert.equal(req.contentType, 'application/json');
      }
    }
  });

  it('decodes split TCP chunks and coalesced multi-frame payloads in server streams', async () => {
    await withStubServer(
      async (req, res) => {
        await readBody(req);
        res.writeHead(200, { 'Content-Type': 'application/connect+json' });

        const f1 = makeFrame(0x00, { update: { status: 'CASCADE_RUN_STATUS_RUNNING' } });
        const f2 = makeFrame(0x00, {
          update: {
            status: 'CASCADE_RUN_STATUS_RUNNING',
            mainTrajectoryUpdate: {
              stepsUpdate: {
                indices: [1],
                steps: [{ type: 'CORTEX_STEP_TYPE_PLANNER_RESPONSE', plannerResponse: { response: 'hi' } }],
              },
            },
          },
        });
        const f3 = makeFrame(0x00, { update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
        const end = makeFrame(0x02, {});

        // Send frame 1 split byte-by-byte across chunks (including inside 5-byte header).
        for (let i = 0; i < f1.byteLength; i++) {
          res.write(f1.subarray(i, i + 1));
          await new Promise((r) => setTimeout(r, 1));
        }

        // Send frames 2, 3, and EndStream coalesced in a single write.
        res.end(Buffer.concat([f2, f3, end]));
      },
      async ({ baseUrl }) => {
        const client = new ConnectClient({ baseUrl, csrfToken: 'tok' });
        const frames = [];
        for await (const msg of client.streamAgentStateUpdates({
          conversationId: 'c1',
          subscriberId: 's1',
        })) {
          frames.push(msg);
        }
        assert.equal(frames.length, 3);
        assert.equal(frames[0].update?.status, 'CASCADE_RUN_STATUS_RUNNING');
        assert.equal(
          frames[1].update?.mainTrajectoryUpdate?.stepsUpdate?.steps?.[0]?.plannerResponse?.response,
          'hi',
        );
        assert.equal(frames[2].update?.status, 'CASCADE_RUN_STATUS_IDLE');
      },
    );
  });

  it('throws mapped LgsvrError on EndStream error frame and redacts secrets', async () => {
    const csrfToken = 'super-secret-csrf-xyz';
    await withStubServer(
      async (req, res) => {
        await readBody(req);
        res.writeHead(200, { 'Content-Type': 'application/connect+json' });
        res.write(makeFrame(0x00, { update: { status: 'CASCADE_RUN_STATUS_RUNNING' } }));
        res.end(
          makeFrame(0x02, {
            error: {
              code: 'resource_exhausted',
              message: `quota hit for ${csrfToken} Bearer secret_mcp_tok ya29.abc123_XYZ https://x.test/cb?access_token=tok1&refresh_token=tok2`,
            },
          }),
        );
      },
      async ({ baseUrl }) => {
        const client = new ConnectClient({ baseUrl, csrfToken });
        const received = [];
        await assert.rejects(
          async () => {
            for await (const msg of client.streamAgentStateUpdates({
              conversationId: 'c1',
              subscriberId: 's1',
            })) {
              received.push(msg);
            }
          },
          (err) => {
            assert.ok(err instanceof LgsvrError);
            assert.equal(err.code, 'resource_exhausted');
            assert.equal(err.retryable, true);
            assert.doesNotMatch(err.message, /super-secret-csrf-xyz/);
            assert.doesNotMatch(err.message, /secret_mcp_tok/);
            assert.doesNotMatch(err.message, /ya29\.abc123_XYZ/);
            assert.doesNotMatch(err.message, /tok1/);
            assert.doesNotMatch(err.message, /tok2/);
            assert.match(err.message, /\[REDACTED\]/);
            return true;
          },
        );
        assert.equal(received.length, 1);
      },
    );
  });

  it('rejects frames exceeding 16 MiB immediately with protocol_error', async () => {
    let serverClosed = false;
    await withStubServer(
      async (req, res) => {
        await readBody(req);
        res.on('close', () => {
          serverClosed = true;
        });
        res.writeHead(200, { 'Content-Type': 'application/connect+json' });
        // Only send the 5-byte header claiming 16 MiB + 1 byte (no actual 16 MiB body needed).
        const badHeader = Buffer.alloc(5);
        badHeader[0] = 0x00;
        badHeader.writeUInt32BE(16 * 1024 * 1024 + 1, 1);
        res.write(badHeader);
      },
      async ({ baseUrl }) => {
        const client = new ConnectClient({ baseUrl, csrfToken: 'tok' });
        await assert.rejects(
          async () => {
            for await (const _msg of client.streamAgentStateUpdates({
              conversationId: 'c1',
              subscriberId: 's1',
            })) {
              // should not yield
            }
          },
          (err) => {
            assert.ok(err instanceof LgsvrError);
            assert.equal(err.code, 'protocol_error');
            assert.match(err.message, /exceeds maximum/i);
            return true;
          },
        );
        await new Promise((r) => setTimeout(r, 30));
        assert.equal(serverClosed, true);
      },
    );
  });

  it('rejects compressed stream frames (flags & 0x01) with protocol_error', async () => {
    for (const flags of [0x01, 0x03]) {
      await withStubServer(
        async (req, res) => {
          await readBody(req);
          res.writeHead(200, { 'Content-Type': 'application/connect+json' });
          res.end(makeFrame(flags, { update: {} }));
        },
        async ({ baseUrl }) => {
          const client = new ConnectClient({ baseUrl, csrfToken: 'tok' });
          await assert.rejects(
            async () => {
              for await (const _msg of client.streamAgentStateUpdates({
                conversationId: 'c1',
                subscriberId: 's1',
              })) {
                // should not yield
              }
            },
            (err) => {
              assert.ok(err instanceof LgsvrError);
              assert.equal(err.code, 'protocol_error');
              assert.match(err.message, /compressed/i);
              return true;
            },
          );
        },
      );
    }
  });

  it('rejects non-2xx streaming responses and truncated stream frames', async () => {
    await withStubServer(
      async (req, res) => {
        await readBody(req);
        res.writeHead(401, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ code: 'unauthenticated', message: 'bad csrf' }));
      },
      async ({ baseUrl }) => {
        const client = new ConnectClient({ baseUrl, csrfToken: 'tok' });
        await assert.rejects(
          async () => {
            for await (const _msg of client.streamAgentStateUpdates({
              conversationId: 'c1',
              subscriberId: 's1',
            })) {
              // noop
            }
          },
          (err) =>
            err instanceof LgsvrError &&
            err.code === 'unauthenticated' &&
            err.httpStatus === 401,
        );
      },
    );

    await withStubServer(
      async (req, res) => {
        await readBody(req);
        res.writeHead(200, { 'Content-Type': 'application/connect+json' });
        const full = makeFrame(0x00, { update: { status: 'CASCADE_RUN_STATUS_RUNNING' } });
        // Truncate last 3 bytes
        res.end(full.subarray(0, full.byteLength - 3));
      },
      async ({ baseUrl }) => {
        const client = new ConnectClient({ baseUrl, csrfToken: 'tok' });
        await assert.rejects(
          async () => {
            for await (const _msg of client.streamAgentStateUpdates({
              conversationId: 'c1',
              subscriberId: 's1',
            })) {
              // noop
            }
          },
          (err) => err instanceof LgsvrError && err.code === 'protocol_error',
        );
      },
    );
  });

  it('aborts active stream cleanly on AbortSignal and destroys connection', async () => {
    let serverSocketClosed = false;
    await withStubServer(
      async (req, res) => {
        await readBody(req);
        res.on('close', () => {
          serverSocketClosed = true;
        });
        res.writeHead(200, { 'Content-Type': 'application/connect+json' });
        res.write(makeFrame(0x00, { update: { status: 'CASCADE_RUN_STATUS_RUNNING' } }));
        // Keep stream open until client aborts.
      },
      async ({ baseUrl }) => {
        const client = new ConnectClient({ baseUrl, csrfToken: 'tok' });
        const ac = new AbortController();
        const received = [];

        await assert.rejects(
          async () => {
            for await (const msg of client.streamAgentStateUpdates(
              { conversationId: 'c1', subscriberId: 's1' },
              { signal: ac.signal },
            )) {
              received.push(msg);
              ac.abort(new Error('user cancel'));
            }
          },
          (err) => err instanceof LgsvrError && err.code === 'canceled' && err.retryable === false,
        );
        assert.equal(received.length, 1);
        await new Promise((r) => setTimeout(r, 30));
        assert.equal(serverSocketClosed, true);
      },
    );
  });

  it('enforces unary timeout and AbortSignal cancellation', async () => {
    await withStubServer(
      async (req, _res) => {
        await readBody(req);
        // Never reply to simulate a hung RPC.
      },
      async ({ baseUrl }) => {
        const client = new ConnectClient({ baseUrl, csrfToken: 'tok', unaryTimeoutMs: 60 });

        // Default client timeout
        await assert.rejects(
          () => client.getAuthStatus(),
          (err) =>
            err instanceof LgsvrError &&
            err.code === 'unavailable' &&
            err.retryable === true &&
            /timed out/i.test(err.message),
        );

        // Per-call timeout override (e.g., cancelCascadeInvocation)
        await assert.rejects(
          () => client.cancelCascadeInvocation({ cascadeId: 'c1' }, { timeoutMs: 40 }),
          (err) =>
            err instanceof LgsvrError &&
            err.code === 'unavailable' &&
            /40ms/.test(err.message),
        );

        // Pre-aborted signal
        const preAborted = new AbortController();
        preAborted.abort();
        await assert.rejects(
          () => client.getAuthStatus({}, { signal: preAborted.signal }),
          (err) => err instanceof LgsvrError && err.code === 'canceled' && err.retryable === false,
        );

        // Mid-flight AbortSignal
        const ac = new AbortController();
        setTimeout(() => ac.abort(), 25);
        await assert.rejects(
          () => client.getAuthStatus({}, { timeoutMs: 5_000, signal: ac.signal }),
          (err) => err instanceof LgsvrError && err.code === 'canceled' && err.retryable === false,
        );
      },
    );
  });

  it('maps Connect JSON error codes and HTTP status codes to LgsvrError', async () => {
    const cases = [
      {
        status: 401,
        body: JSON.stringify({ code: 'unauthenticated', message: 'not logged in' }),
        expectedCode: 'unauthenticated',
        expectedRetryable: false,
      },
      {
        status: 403,
        body: JSON.stringify({ code: 'permission_denied', message: 'forbidden' }),
        expectedCode: 'unauthenticated',
        expectedRetryable: false,
      },
      {
        status: 400,
        body: JSON.stringify({ code: 'invalid_argument', message: 'bad field' }),
        expectedCode: 'invalid_argument',
        expectedRetryable: false,
      },
      {
        status: 412,
        body: JSON.stringify({ code: 'failed_precondition', message: 'step mismatch' }),
        expectedCode: 'failed_precondition',
        expectedRetryable: false,
      },
      {
        status: 429,
        body: JSON.stringify({ code: 'resource_exhausted', message: 'rate limited' }),
        expectedCode: 'resource_exhausted',
        expectedRetryable: true,
      },
      {
        status: 503,
        body: JSON.stringify({ code: 'unavailable', message: 'upstream down' }),
        expectedCode: 'unavailable',
        expectedRetryable: true,
      },
      {
        status: 504,
        body: JSON.stringify({ code: 'deadline_exceeded', message: 'slow' }),
        expectedCode: 'unavailable',
        expectedRetryable: true,
      },
      {
        status: 499,
        body: JSON.stringify({ code: 'canceled', message: 'canceled' }),
        expectedCode: 'canceled',
        expectedRetryable: false,
      },
      {
        status: 500,
        body: JSON.stringify({ code: 'internal', message: 'panic' }),
        expectedCode: 'internal',
        expectedRetryable: false,
      },
      {
        status: 429,
        body: 'Too Many Requests',
        expectedCode: 'resource_exhausted',
        expectedRetryable: true,
      },
      {
        status: 502,
        body: 'Bad Gateway',
        expectedCode: 'unavailable',
        expectedRetryable: true,
      },
      {
        status: 500,
        body: 'Internal Error',
        expectedCode: 'internal',
        expectedRetryable: false,
      },
    ];

    let idx = 0;
    await withStubServer(
      async (req, res) => {
        await readBody(req);
        const c = cases[idx++];
        res.writeHead(c.status, { 'Content-Type': 'application/json' });
        res.end(c.body);
      },
      async ({ baseUrl }) => {
        const client = new ConnectClient({ baseUrl, csrfToken: 'tok' });
        for (const c of cases) {
          await assert.rejects(
            () => client.getAuthStatus(),
            (err) => {
              assert.ok(err instanceof LgsvrError);
              assert.equal(err.code, c.expectedCode);
              assert.equal(err.httpStatus, c.status);
              assert.equal(err.retryable, c.expectedRetryable);
              return true;
            },
          );
        }
      },
    );
  });

  it('throws protocol_error on malformed JSON unary 200 response', async () => {
    await withStubServer(
      async (req, res) => {
        await readBody(req);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end('{not valid json');
      },
      async ({ baseUrl }) => {
        const client = new ConnectClient({ baseUrl, csrfToken: 'tok' });
        await assert.rejects(
          () => client.getAuthStatus(),
          (err) => err instanceof LgsvrError && err.code === 'protocol_error',
        );
      },
    );
  });

  it('redacts secrets via redactSecrets helper', () => {
    const raw =
      'X-Codeium-Csrf-Token: abc123 Authorization: Bearer my_bearer_99 token=ya29.a0AfH6SM_foo https://auth.test/?code=xyz&client_secret=s3cr3t&csrf_token=ctok';
    const redacted = redactSecrets(raw, ['abc123']);
    assert.doesNotMatch(redacted, /abc123/);
    assert.doesNotMatch(redacted, /my_bearer_99/);
    assert.doesNotMatch(redacted, /ya29\.a0AfH6SM_foo/);
    assert.doesNotMatch(redacted, /code=xyz/);
    assert.doesNotMatch(redacted, /client_secret=s3cr3t/);
    assert.doesNotMatch(redacted, /csrf_token=ctok/);
  });

  it('rejects stream EOF without EndStream (0x02) frame even on clean frame boundary', async () => {
    // Case 1: One complete data frame followed by TCP FIN (0 trailing bytes, no EndStream).
    await withStubServer(
      async (req, res) => {
        await readBody(req);
        res.writeHead(200, { 'Content-Type': 'application/connect+json' });
        res.end(makeFrame(0x00, { update: { status: 'CASCADE_RUN_STATUS_RUNNING' } }));
      },
      async ({ baseUrl }) => {
        const client = new ConnectClient({ baseUrl, csrfToken: 'tok' });
        const received = [];
        await assert.rejects(
          async () => {
            for await (const msg of client.streamAgentStateUpdates({
              conversationId: 'c1',
              subscriberId: 's1',
            })) {
              received.push(msg);
            }
          },
          (err) =>
            err instanceof LgsvrError &&
            err.code === 'protocol_error' &&
            /EndStream/i.test(err.message),
        );
        assert.equal(received.length, 1);
      },
    );

    // Case 2: Empty 200 stream with no EndStream frame at all.
    await withStubServer(
      async (req, res) => {
        await readBody(req);
        res.writeHead(200, { 'Content-Type': 'application/connect+json' });
        res.end();
      },
      async ({ baseUrl }) => {
        const client = new ConnectClient({ baseUrl, csrfToken: 'tok' });
        await assert.rejects(
          async () => {
            for await (const _msg of client.streamAgentStateUpdates({
              conversationId: 'c1',
              subscriberId: 's1',
            })) {
              // noop
            }
          },
          (err) =>
            err instanceof LgsvrError &&
            err.code === 'protocol_error' &&
            /EndStream/i.test(err.message),
        );
      },
    );
  });

  it('stops immediately on AbortSignal mid-chunk without yielding buffered coalesced frames', async () => {
    await withStubServer(
      async (req, res) => {
        await readBody(req);
        res.writeHead(200, { 'Content-Type': 'application/connect+json' });
        const f1 = makeFrame(0x00, { update: { status: 'CASCADE_RUN_STATUS_RUNNING' } });
        const f2 = makeFrame(0x00, { update: { status: 'CASCADE_RUN_STATUS_RUNNING' } });
        const f3 = makeFrame(0x00, { update: { status: 'CASCADE_RUN_STATUS_IDLE' } });
        const end = makeFrame(0x02, {});
        // All frames coalesced in a single TCP chunk.
        res.end(Buffer.concat([f1, f2, f3, end]));
      },
      async ({ baseUrl }) => {
        const client = new ConnectClient({ baseUrl, csrfToken: 'tok' });
        const ac = new AbortController();
        const received = [];

        await assert.rejects(
          async () => {
            for await (const msg of client.streamAgentStateUpdates(
              { conversationId: 'c1', subscriberId: 's1' },
              { signal: ac.signal },
            )) {
              received.push(msg);
              ac.abort(new Error('stop after first coalesced frame'));
            }
          },
          (err) => err instanceof LgsvrError && err.code === 'canceled' && err.retryable === false,
        );
        // Must NOT have yielded f2 or f3 from the same coalesced buffer.
        assert.equal(received.length, 1);
      },
    );
  });

  it('maps AbortSignal and socket reset during non-2xx stream error body read to LgsvrError', async () => {
    // Case 1: AbortSignal fires while reading a slow non-2xx error body.
    await withStubServer(
      async (req, res) => {
        await readBody(req);
        res.writeHead(500, { 'Content-Type': 'application/json' });
        res.write('{"code":"internal","message":"partial');
        // Leave response open so client blocks inside readStreamUpTo.
      },
      async ({ baseUrl }) => {
        const client = new ConnectClient({ baseUrl, csrfToken: 'tok' });
        const ac = new AbortController();
        setTimeout(() => ac.abort(new Error('abort during error body')), 30);

        await assert.rejects(
          async () => {
            for await (const _msg of client.streamAgentStateUpdates(
              { conversationId: 'c1', subscriberId: 's1' },
              { signal: ac.signal },
            )) {
              // noop
            }
          },
          (err) => err instanceof LgsvrError && err.code === 'canceled' && err.retryable === false,
        );
      },
    );

    // Case 2: Server destroys socket mid-body on non-2xx response -> unavailable (not raw Node error).
    await withStubServer(
      async (req, res) => {
        await readBody(req);
        res.writeHead(503, {
          'Content-Type': 'application/json',
          'Content-Length': '1024',
        });
        res.write('{"code":"unavailable"');
        setTimeout(() => {
          res.socket?.destroy();
        }, 15);
      },
      async ({ baseUrl }) => {
        const client = new ConnectClient({ baseUrl, csrfToken: 'tok' });
        await assert.rejects(
          async () => {
            for await (const _msg of client.streamAgentStateUpdates({
              conversationId: 'c1',
              subscriberId: 's1',
            })) {
              // noop
            }
          },
          (err) =>
            err instanceof LgsvrError &&
            err.code === 'unavailable' &&
            err.retryable === true,
        );
      },
    );
  });
});
