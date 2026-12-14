import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { createMcpBridge } from '../src/mcp-bridge.ts';

function postRaw(url, { headers = {}, body = '' } = {}) {
  return new Promise((resolve, reject) => {
    const parsed = new URL(url);
    const req = http.request(
      {
        hostname: parsed.hostname,
        port: parsed.port,
        path: parsed.pathname + parsed.search,
        method: 'POST',
        headers,
      },
      (res) => {
        const chunks = [];
        res.on('data', (chunk) => chunks.push(chunk));
        res.on('end', () => {
          resolve({
            status: res.statusCode,
            headers: res.headers,
            text: Buffer.concat(chunks).toString('utf8'),
          });
        });
      },
    );
    req.on('error', reject);
    if (body) req.write(body);
    req.end();
  });
}

function postRpc(bridge, payload, extraHeaders = {}) {
  const body = JSON.stringify(payload);
  return postRaw(bridge.url, {
    headers: {
      Authorization: `Bearer ${bridge.token}`,
      'Content-Type': 'application/json',
      'Content-Length': String(Buffer.byteLength(body, 'utf8')),
      ...extraHeaders,
    },
    body,
  });
}

function parseSseFrames(rawText) {
  const frames = [];
  const blocks = rawText.split(/\r?\n\r?\n/);
  for (const block of blocks) {
    if (!block.trim()) continue;
    const lines = block.split(/\r?\n/);
    if (lines.every((line) => line.startsWith(':'))) {
      frames.push({ type: 'comment', text: lines.join('\n') });
      continue;
    }
    let eventName = 'message';
    const dataLines = [];
    for (const line of lines) {
      if (line.startsWith('event:')) {
        eventName = line.slice('event:'.length).trim();
      } else if (line.startsWith('data:')) {
        dataLines.push(line.slice('data:'.length).trim());
      }
    }
    if (dataLines.length > 0) {
      frames.push({
        type: 'event',
        event: eventName,
        data: JSON.parse(dataLines.join('\n')),
      });
    }
  }
  return frames;
}

test('binds strictly to 127.0.0.1 ephemeral port with 64-hex bearer token and enforces 401 auth', async () => {
  const bridge = await createMcpBridge();
  try {
    assert.match(bridge.url, /^http:\/\/127\.0\.0\.1:\d+\/mcp$/);
    assert.match(bridge.token, /^[0-9a-f]{64}$/);

    const body = JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'ping' });

    // Missing Authorization header
    const noAuth = await postRaw(bridge.url, {
      headers: { 'Content-Type': 'application/json' },
      body,
    });
    assert.equal(noAuth.status, 401);

    // Wrong scheme
    const wrongScheme = await postRaw(bridge.url, {
      headers: {
        Authorization: `Basic ${bridge.token}`,
        'Content-Type': 'application/json',
      },
      body,
    });
    assert.equal(wrongScheme.status, 401);

    // Wrong token (different length)
    const shortToken = await postRaw(bridge.url, {
      headers: {
        Authorization: 'Bearer invalid',
        'Content-Type': 'application/json',
      },
      body,
    });
    assert.equal(shortToken.status, 401);

    // Wrong token (same length, timingSafeEqual mismatch)
    const flipped = (bridge.token[0] === 'a' ? 'b' : 'a') + bridge.token.slice(1);
    const wrongSameLen = await postRaw(bridge.url, {
      headers: {
        Authorization: `Bearer ${flipped}`,
        'Content-Type': 'application/json',
      },
      body,
    });
    assert.equal(wrongSameLen.status, 401);
  } finally {
    await bridge.dispose();
  }
});

test('enforces maxBodyBytes (413) and rejects malformed JSON-RPC (400)', async () => {
  const bridge = await createMcpBridge({ maxBodyBytes: 128 });
  try {
    const oversized = JSON.stringify({
      jsonrpc: '2.0',
      id: 1,
      method: 'ping',
      params: { pad: 'x'.repeat(256) },
    });
    const res413 = await postRaw(bridge.url, {
      headers: {
        Authorization: `Bearer ${bridge.token}`,
        'Content-Type': 'application/json',
        'Content-Length': String(Buffer.byteLength(oversized, 'utf8')),
      },
      body: oversized,
    });
    assert.equal(res413.status, 413);

    const badJson = await postRaw(bridge.url, {
      headers: {
        Authorization: `Bearer ${bridge.token}`,
        'Content-Type': 'application/json',
      },
      body: '{not-json',
    });
    assert.equal(badJson.status, 400);
    assert.equal(JSON.parse(badJson.text).error.code, -32700);

    const invalidRpc = await postRpc(bridge, { jsonrpc: '1.0', id: 2, method: 'ping' });
    assert.equal(invalidRpc.status, 400);
    assert.equal(JSON.parse(invalidRpc.text).error.code, -32600);
  } finally {
    await bridge.dispose();
  }
});

test('handles initialize, notifications/initialized, ping, server/discover, and dynamic setTools/tools/list', async () => {
  const bridge = await createMcpBridge();
  try {
    // server/discover
    const discoverRes = await postRpc(bridge, { jsonrpc: '2.0', id: 1, method: 'server/discover' });
    assert.equal(discoverRes.status, 200);
    assert.deepEqual(JSON.parse(discoverRes.text), { jsonrpc: '2.0', id: 1, result: {} });

    // initialize with explicit protocolVersion
    const initExplicit = await postRpc(bridge, {
      jsonrpc: '2.0',
      id: 2,
      method: 'initialize',
      params: { protocolVersion: '2025-06-18' },
    });
    assert.equal(initExplicit.status, 200);
    const initExplicitBody = JSON.parse(initExplicit.text);
    assert.equal(initExplicitBody.result.protocolVersion, '2025-06-18');
    assert.deepEqual(initExplicitBody.result.capabilities, { tools: {} });
    assert.equal(typeof initExplicitBody.result.serverInfo.name, 'string');
    assert.equal(typeof initExplicitBody.result.serverInfo.version, 'string');

    // initialize without protocolVersion falls back to 2025-03-26
    const initDefault = await postRpc(bridge, {
      jsonrpc: '2.0',
      id: 3,
      method: 'initialize',
      params: {},
    });
    assert.equal(initDefault.status, 200);
    assert.equal(JSON.parse(initDefault.text).result.protocolVersion, '2025-03-26');

    // notifications/initialized -> 202 Accepted with empty body
    const initializedRes = await postRpc(bridge, {
      jsonrpc: '2.0',
      method: 'notifications/initialized',
    });
    assert.equal(initializedRes.status, 202);
    assert.equal(initializedRes.text, '');

    // ping -> {}
    const pingRes = await postRpc(bridge, { jsonrpc: '2.0', id: 4, method: 'ping' });
    assert.equal(pingRes.status, 200);
    assert.deepEqual(JSON.parse(pingRes.text), { jsonrpc: '2.0', id: 4, result: {} });

    // tools/list starts empty and updates dynamically via setTools (independent of active handler)
    const list0 = await postRpc(bridge, { jsonrpc: '2.0', id: 5, method: 'tools/list' });
    assert.equal(list0.status, 200);
    assert.deepEqual(JSON.parse(list0.text).result.tools, []);

    bridge.setTools([
      {
        name: 'read_file',
        description: 'Read a file',
        inputSchema: { type: 'object', properties: { path: { type: 'string' } } },
      },
    ]);
    const list1 = await postRpc(bridge, { jsonrpc: '2.0', id: 6, method: 'tools/list' });
    assert.deepEqual(JSON.parse(list1.text).result.tools, [
      {
        name: 'read_file',
        description: 'Read a file',
        inputSchema: { type: 'object', properties: { path: { type: 'string' } } },
      },
    ]);

    bridge.setTools([
      {
        name: 'bash',
        description: 'Run shell command',
        inputSchema: { type: 'object', properties: { cmd: { type: 'string' } } },
      },
      {
        name: 'grep',
        inputSchema: { type: 'object' },
      },
    ]);
    const list2 = await postRpc(bridge, { jsonrpc: '2.0', id: 7, method: 'tools/list' });
    assert.deepEqual(JSON.parse(list2.text).result.tools, [
      {
        name: 'bash',
        description: 'Run shell command',
        inputSchema: { type: 'object', properties: { cmd: { type: 'string' } } },
      },
      {
        name: 'grep',
        description: '',
        inputSchema: { type: 'object' },
      },
    ]);
  } finally {
    await bridge.dispose();
  }
});

test('tools/call immediately returns -32000 when activeToolCallHandler is null', async () => {
  const bridge = await createMcpBridge();
  try {
    // Initially null
    const res1 = await postRpc(bridge, {
      jsonrpc: '2.0',
      id: 10,
      method: 'tools/call',
      params: { name: 'echo', arguments: { text: 'hi' } },
    });
    assert.equal(res1.status, 200);
    const body1 = JSON.parse(res1.text);
    assert.equal(body1.id, 10);
    assert.equal(body1.error.code, -32000);

    // Set then clear handler
    bridge.setActiveToolCallHandler(async () => ({
      content: [{ type: 'text', text: 'ok' }],
    }));
    bridge.setActiveToolCallHandler(null);

    const res2 = await postRpc(bridge, {
      jsonrpc: '2.0',
      id: 11,
      method: 'tools/call',
      params: { name: 'echo', arguments: { text: 'hi' } },
    });
    assert.equal(res2.status, 200);
    assert.equal(JSON.parse(res2.text).error.code, -32000);
  } finally {
    await bridge.dispose();
  }
});

test('tools/call enforces expectedConversationId on _meta["antigravity.google/conversation_id"]', async () => {
  const bridge = await createMcpBridge();
  try {
    const calls = [];
    bridge.setActiveToolCallHandler(async (name, args) => {
      calls.push({ name, args });
      return { content: [{ type: 'text', text: `ran:${name}` }] };
    }, 'conv-expected-42');

    // Mismatched conversation_id -> immediately rejected with -32000 without calling handler
    const mismatchRes = await postRpc(bridge, {
      jsonrpc: '2.0',
      id: 20,
      method: 'tools/call',
      params: {
        name: 'echo',
        arguments: { x: 1 },
        _meta: { 'antigravity.google/conversation_id': 'conv-other-99' },
      },
    });
    assert.equal(mismatchRes.status, 200);
    assert.equal(JSON.parse(mismatchRes.text).error.code, -32000);
    assert.equal(calls.length, 0);

    // Matching conversation_id -> succeeds over SSE
    const matchRes = await postRpc(bridge, {
      jsonrpc: '2.0',
      id: 21,
      method: 'tools/call',
      params: {
        name: 'echo',
        arguments: { x: 2 },
        _meta: { 'antigravity.google/conversation_id': 'conv-expected-42' },
      },
    });
    assert.equal(matchRes.status, 200);
    assert.match(String(matchRes.headers['content-type']), /^text\/event-stream/);
    const matchFrames = parseSseFrames(matchRes.text);
    const matchResultFrame = matchFrames.find((f) => f.type === 'event' && f.data.id === 21);
    assert.ok(matchResultFrame);
    assert.deepEqual(matchResultFrame.data.result, {
      content: [{ type: 'text', text: 'ran:echo' }],
    });
    assert.equal(calls.length, 1);

    // Missing conversation_id -> allowed through
    const omittedRes = await postRpc(bridge, {
      jsonrpc: '2.0',
      id: 22,
      method: 'tools/call',
      params: {
        name: 'echo',
        arguments: { x: 3 },
      },
    });
    assert.equal(omittedRes.status, 200);
    const omittedFrames = parseSseFrames(omittedRes.text);
    const omittedResultFrame = omittedFrames.find((f) => f.type === 'event' && f.data.id === 22);
    assert.ok(omittedResultFrame);
    assert.deepEqual(omittedResultFrame.data.result, {
      content: [{ type: 'text', text: 'ran:echo' }],
    });
    assert.equal(calls.length, 2);
  } finally {
    await bridge.dispose();
  }
});

test('tools/call immediately flushes SSE 200 OK, emits keepalive and notifications/progress, and resolves McpToolResult', async () => {
  const bridge = await createMcpBridge({ sseKeepaliveMs: 30 });
  try {
    let releaseHandler;
    let headersReceivedBeforeResolve = false;
    let handlerResolved = false;

    bridge.setActiveToolCallHandler(async (name, args) => {
      await new Promise((resolve) => {
        releaseHandler = resolve;
      });
      handlerResolved = true;
      return {
        content: [
          { type: 'text', text: `done:${name}:${String(args.msg)}` },
          { type: 'image', data: 'AQID', mimeType: 'image/png' },
        ],
        isError: false,
      };
    });

    const parsed = new URL(bridge.url);
    const payload = JSON.stringify({
      jsonrpc: '2.0',
      id: 'call-1',
      method: 'tools/call',
      params: {
        name: 'slow_tool',
        arguments: { msg: 'hello' },
        _meta: { progressToken: 'tok-99' },
      },
    });

    const responseText = await new Promise((resolve, reject) => {
      const req = http.request(
        {
          hostname: parsed.hostname,
          port: parsed.port,
          path: parsed.pathname,
          method: 'POST',
          headers: {
            Authorization: `Bearer ${bridge.token}`,
            'Content-Type': 'application/json',
            'Content-Length': String(Buffer.byteLength(payload, 'utf8')),
          },
        },
        (res) => {
          assert.equal(res.statusCode, 200);
          assert.equal(res.headers['content-type'], 'text/event-stream; charset=utf-8');
          assert.equal(res.headers['cache-control'], 'no-cache');
          assert.equal(res.headers['connection'], 'keep-alive');
          headersReceivedBeforeResolve = !handlerResolved;

          const chunks = [];
          res.on('data', (chunk) => chunks.push(chunk));
          res.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));

          // Wait long enough for at least 2 keepalive/progress ticks before resolving handler.
          setTimeout(() => {
            releaseHandler();
          }, 110);
        },
      );
      req.on('error', reject);
      req.write(payload);
      req.end();
    });

    assert.equal(headersReceivedBeforeResolve, true);

    const frames = parseSseFrames(responseText);
    const keepalives = frames.filter((f) => f.type === 'comment' && f.text === ': keepalive');
    assert.ok(keepalives.length >= 1, `expected >=1 keepalive comments, got ${keepalives.length}`);

    const progressEvents = frames.filter(
      (f) => f.type === 'event' && f.data.method === 'notifications/progress',
    );
    assert.ok(
      progressEvents.length >= 1,
      `expected >=1 notifications/progress events, got ${progressEvents.length}`,
    );
    assert.equal(progressEvents[0].data.params.progressToken, 'tok-99');
    assert.equal(progressEvents[0].data.params.progress, 1);

    const finalEvent = frames.find((f) => f.type === 'event' && f.data.id === 'call-1');
    assert.ok(finalEvent);
    assert.deepEqual(finalEvent.data.result, {
      content: [
        { type: 'text', text: 'done:slow_tool:hello' },
        { type: 'image', data: 'AQID', mimeType: 'image/png' },
      ],
      isError: false,
    });
  } finally {
    await bridge.dispose();
  }
});

test('tools/call sends JSON-RPC -32000 SSE error and redacts secrets when handler rejects', async () => {
  const bridge = await createMcpBridge({ sseKeepaliveMs: 1000 });
  try {
    bridge.setActiveToolCallHandler(async () => {
      throw new Error(`tool failed with ${bridge.token} and ya29.secret_oauth_token`);
    });

    const res = await postRpc(bridge, {
      jsonrpc: '2.0',
      id: 30,
      method: 'tools/call',
      params: { name: 'boom', arguments: {} },
    });
    assert.equal(res.status, 200);
    const frames = parseSseFrames(res.text);
    const errFrame = frames.find((f) => f.type === 'event' && f.data.id === 30);
    assert.ok(errFrame);
    assert.equal(errFrame.data.error.code, -32000);
    assert.doesNotMatch(errFrame.data.error.message, new RegExp(bridge.token));
    assert.doesNotMatch(errFrame.data.error.message, /ya29\.secret_oauth_token/);
    assert.match(errFrame.data.error.message, /\[REDACTED\]/);
  } finally {
    await bridge.dispose();
  }
});

test('aborts handler AbortSignal when client disconnects prematurely', async () => {
  const bridge = await createMcpBridge({ sseKeepaliveMs: 50 });
  try {
    let resolveAborted;
    const abortedPromise = new Promise((resolve) => {
      resolveAborted = resolve;
    });

    bridge.setActiveToolCallHandler(async (_name, _args, signal) => {
      return await new Promise((_resolve, reject) => {
        signal.addEventListener(
          'abort',
          () => {
            resolveAborted(true);
            reject(new Error('aborted'));
          },
          { once: true },
        );
      });
    });

    const parsed = new URL(bridge.url);
    const payload = JSON.stringify({
      jsonrpc: '2.0',
      id: 40,
      method: 'tools/call',
      params: { name: 'hang', arguments: {} },
    });

    await new Promise((resolve, reject) => {
      const req = http.request(
        {
          hostname: parsed.hostname,
          port: parsed.port,
          path: parsed.pathname,
          method: 'POST',
          headers: {
            Authorization: `Bearer ${bridge.token}`,
            'Content-Type': 'application/json',
            'Content-Length': String(Buffer.byteLength(payload, 'utf8')),
          },
        },
        (res) => {
          assert.equal(res.statusCode, 200);
          // Client drops connection immediately after headers arrive.
          req.destroy();
          res.destroy();
          resolve();
        },
      );
      req.on('error', (err) => {
        if (err.code !== 'ECONNRESET') reject(err);
      });
      req.write(payload);
      req.end();
    });

    const wasAborted = await Promise.race([
      abortedPromise,
      new Promise((resolve) => setTimeout(() => resolve(false), 1500)),
    ]);
    assert.equal(wasAborted, true);
  } finally {
    await bridge.dispose();
  }
});

test('dispose() aborts pending calls, clears timers, closes server cleanly, and is idempotent', async () => {
  const bridge = await createMcpBridge({ sseKeepaliveMs: 25 });
  let signalAborted = false;
  let resolveHandlerEntered;
  const handlerEntered = new Promise((resolve) => {
    resolveHandlerEntered = resolve;
  });

  bridge.setActiveToolCallHandler(async (_name, _args, signal) => {
    resolveHandlerEntered();
    return await new Promise((_resolve, reject) => {
      signal.addEventListener(
        'abort',
        () => {
          signalAborted = true;
          reject(new Error('disposed'));
        },
        { once: true },
      );
    });
  });

  const parsed = new URL(bridge.url);
  const payload = JSON.stringify({
    jsonrpc: '2.0',
    id: 50,
    method: 'tools/call',
    params: { name: 'wait_forever', arguments: {} },
  });

  const req = http.request({
    hostname: parsed.hostname,
    port: parsed.port,
    path: parsed.pathname,
    method: 'POST',
    headers: {
      Authorization: `Bearer ${bridge.token}`,
      'Content-Type': 'application/json',
      'Content-Length': String(Buffer.byteLength(payload, 'utf8')),
    },
  });
  req.on('error', () => {
    // Expected when server closes connections during dispose.
  });
  req.write(payload);
  req.end();

  await handlerEntered;
  await bridge.dispose();
  // Calling dispose() / close() again must be idempotent.
  await bridge.dispose();
  await bridge.close();

  assert.equal(signalAborted, true);

  // Server must no longer accept connections.
  await assert.rejects(
    postRpc(bridge, { jsonrpc: '2.0', id: 51, method: 'ping' }),
    (err) => err && (err.code === 'ECONNREFUSED' || err.code === 'ECONNRESET'),
  );
});

test('dispose() handles synchronous reentrant dispose() inside an in-flight abort listener without error', async () => {
  const bridge = await createMcpBridge({ sseKeepaliveMs: 25 });
  let resolveHandlerEntered;
  const handlerEntered = new Promise((resolve) => {
    resolveHandlerEntered = resolve;
  });

  let reentrantDisposePromise = null;
  let abortCount = 0;

  bridge.setActiveToolCallHandler(async (_name, _args, signal) => {
    resolveHandlerEntered();
    return await new Promise((_resolve, reject) => {
      signal.addEventListener(
        'abort',
        () => {
          abortCount += 1;
          // Synchronously re-enter dispose() during shutdown's abort loop.
          reentrantDisposePromise = bridge.dispose();
          reject(new Error('reentrant-disposed'));
        },
        { once: true },
      );
    });
  });

  const parsed = new URL(bridge.url);
  const payload = JSON.stringify({
    jsonrpc: '2.0',
    id: 60,
    method: 'tools/call',
    params: { name: 'reentrant_wait', arguments: {} },
  });

  const req = http.request({
    hostname: parsed.hostname,
    port: parsed.port,
    path: parsed.pathname,
    method: 'POST',
    headers: {
      Authorization: `Bearer ${bridge.token}`,
      'Content-Type': 'application/json',
      'Content-Length': String(Buffer.byteLength(payload, 'utf8')),
    },
  });
  req.on('error', () => {
    // Expected when server closes connections during dispose.
  });
  req.write(payload);
  req.end();

  await handlerEntered;

  const outerDisposePromise = bridge.dispose();
  assert.equal(abortCount, 1);
  assert.strictEqual(reentrantDisposePromise, outerDisposePromise);

  await Promise.all([outerDisposePromise, reentrantDisposePromise]);
});

