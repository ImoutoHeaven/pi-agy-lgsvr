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
        agent: false,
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
            socket: res.socket,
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

test('exposes pure McpBridge contract (no dispose or setActiveToolCallHandler), binds to 127.0.0.1, and enforces 401 auth', async () => {
  const bridge = await createMcpBridge();
  try {
    assert.equal(typeof bridge.close, 'function');
    assert.equal(typeof bridge.registerCascadeHandler, 'function');
    assert.equal(typeof bridge.unregisterCascadeHandler, 'function');
    assert.equal('dispose' in bridge, false);
    assert.equal('setActiveToolCallHandler' in bridge, false);

    assert.match(bridge.url, /^http:\/\/127\.0\.0\.1:\d+\/mcp$/);
    assert.match(bridge.token, /^[0-9a-f]{64}$/);

    const body = JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'ping' });

    const noAuth = await postRaw(bridge.url, {
      headers: { 'Content-Type': 'application/json' },
      body,
    });
    assert.equal(noAuth.status, 401);

    const wrongScheme = await postRaw(bridge.url, {
      headers: {
        Authorization: `Basic ${bridge.token}`,
        'Content-Type': 'application/json',
      },
      body,
    });
    assert.equal(wrongScheme.status, 401);

    const shortToken = await postRaw(bridge.url, {
      headers: {
        Authorization: 'Bearer invalid',
        'Content-Type': 'application/json',
      },
      body,
    });
    assert.equal(shortToken.status, 401);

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
    await bridge.close();
  }
});

test('enforces maxBodyBytes with 413 + Connection: close + socket destroy (both Content-Length and chunked stream) and rejects malformed JSON-RPC (400)', async () => {
  const bridge = await createMcpBridge({ maxBodyBytes: 128 });
  try {
    // 1. Declared Content-Length exceeding maxBodyBytes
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
    assert.equal(res413.headers['connection'], 'close');

    // 2. Chunked stream exceeding maxBodyBytes without declaring Content-Length, holding client request open
    const parsed = new URL(bridge.url);
    const streamedResult = await new Promise((resolve, reject) => {
      let clientSocketClosed = false;
      const req = http.request(
        {
          hostname: parsed.hostname,
          port: parsed.port,
          path: parsed.pathname,
          method: 'POST',
          agent: false,
          headers: {
            Authorization: `Bearer ${bridge.token}`,
            'Content-Type': 'application/json',
            'Transfer-Encoding': 'chunked',
          },
        },
        (res) => {
          const chunks = [];
          res.on('data', (c) => chunks.push(c));
          res.on('end', () => {
            // Wait briefly for server-initiated socket destroy without client calling req.end()
            setTimeout(() => {
              resolve({
                status: res.statusCode,
                connection: res.headers['connection'],
                body: Buffer.concat(chunks).toString('utf8'),
                destroyed: clientSocketClosed || req.socket?.destroyed === true,
              });
            }, 60);
          });
        },
      );
      req.on('socket', (sock) => {
        sock.on('close', () => {
          clientSocketClosed = true;
        });
      });
      req.on('error', (err) => {
        if (err.code !== 'ECONNRESET' && err.code !== 'EPIPE') {
          reject(err);
        }
      });
      // Write > 128 bytes without calling req.end()
      req.write('{"jsonrpc":"2.0","id":9,"method":"ping","params":{"pad":"' + 'y'.repeat(200));
    });
    assert.equal(streamedResult.status, 413);
    assert.equal(streamedResult.connection, 'close');
    assert.equal(streamedResult.destroyed, true);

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
    await bridge.close();
  }
});

test('delivers HTTP 413 + Connection: close reliably without Windows Winsock ECONNRESET on multi-MiB (2 MiB vs 64 KiB cap) Content-Length and chunked bodies', async () => {
  const bridge = await createMcpBridge({ maxBodyBytes: 64 * 1024 });
  try {
    const parsed = new URL(bridge.url);
    const twoMiBPayload = Buffer.from(
      '{"jsonrpc":"2.0","id":1,"method":"ping","params":{"blob":"' +
        'A'.repeat(2 * 1024 * 1024) +
        '"}}',
      'utf8',
    );

    // 1. Repeated 2 MiB Content-Length POSTs
    for (let iter = 0; iter < 4; iter++) {
      const result = await new Promise((resolve, reject) => {
        let gotResponse = false;
        let socketClosedPromise;
        const req = http.request(
          {
            hostname: parsed.hostname,
            port: parsed.port,
            path: parsed.pathname,
            method: 'POST',
            agent: false,
            headers: {
              Authorization: `Bearer ${bridge.token}`,
              'Content-Type': 'application/json',
              'Content-Length': String(twoMiBPayload.byteLength),
            },
          },
          (res) => {
            gotResponse = true;
            const chunks = [];
            res.on('data', (chunk) => chunks.push(chunk));
            res.on('error', reject);
            res.on('end', async () => {
              await socketClosedPromise;
              resolve({
                status: res.statusCode,
                connection: res.headers['connection'],
                text: Buffer.concat(chunks).toString('utf8'),
              });
            });
          },
        );
        req.on('socket', (sock) => {
          socketClosedPromise = new Promise((resClose) => {
            if (sock.destroyed) {
              resClose();
              return;
            }
            sock.once('close', () => resClose());
          });
        });
        req.on('error', (err) => {
          // Write-side EPIPE/ECONNABORTED/ECONNRESET is only acceptable AFTER the 413 response arrives;
          // failing before receiving the 413 response means Winsock sent a premature TCP RST!
          if (!gotResponse) {
            reject(err);
          }
        });
        req.end(twoMiBPayload);
      });

      assert.equal(result.status, 413);
      assert.equal(result.connection, 'close');
      assert.deepEqual(JSON.parse(result.text), { error: 'Payload Too Large' });
    }

    // 2. Repeated 2 MiB chunked transfer-encoding POSTs
    const chunkBuf = Buffer.alloc(256 * 1024, 0x61); // 256 KiB x 8 = 2 MiB
    for (let iter = 0; iter < 4; iter++) {
      const result = await new Promise((resolve, reject) => {
        let gotResponse = false;
        let socketClosedPromise;
        const req = http.request(
          {
            hostname: parsed.hostname,
            port: parsed.port,
            path: parsed.pathname,
            method: 'POST',
            agent: false,
            headers: {
              Authorization: `Bearer ${bridge.token}`,
              'Content-Type': 'application/json',
              'Transfer-Encoding': 'chunked',
            },
          },
          (res) => {
            gotResponse = true;
            const chunks = [];
            res.on('data', (chunk) => chunks.push(chunk));
            res.on('error', reject);
            res.on('end', async () => {
              await socketClosedPromise;
              resolve({
                status: res.statusCode,
                connection: res.headers['connection'],
                text: Buffer.concat(chunks).toString('utf8'),
              });
            });
          },
        );
        req.on('socket', (sock) => {
          socketClosedPromise = new Promise((resClose) => {
            if (sock.destroyed) {
              resClose();
              return;
            }
            sock.once('close', () => resClose());
          });
        });
        req.on('error', (err) => {
          if (!gotResponse) {
            reject(err);
          }
        });

        req.write('{"jsonrpc":"2.0","id":2,"method":"ping","params":{"blob":"');
        for (let c = 0; c < 8; c++) {
          req.write(chunkBuf);
        }
        req.end('"}}');
      });

      assert.equal(result.status, 413);
      assert.equal(result.connection, 'close');
      assert.deepEqual(JSON.parse(result.text), { error: 'Payload Too Large' });
    }
  } finally {
    await bridge.close();
  }
});

test('handles initialize, notifications/initialized, ping, server/discover, and pure setTools/tools/list with zero synthetic tool injection', async () => {
  const bridge = await createMcpBridge();
  try {
    const discoverRes = await postRpc(bridge, { jsonrpc: '2.0', id: 1, method: 'server/discover' });
    assert.equal(discoverRes.status, 200);
    assert.deepEqual(JSON.parse(discoverRes.text), { jsonrpc: '2.0', id: 1, result: {} });

    const initExplicit = await postRpc(bridge, {
      jsonrpc: '2.0',
      id: 2,
      method: 'initialize',
      params: { protocolVersion: '2025-06-18' },
    });
    assert.equal(initExplicit.status, 200);
    const initExplicitBody = JSON.parse(initExplicit.text);
    assert.equal(initExplicitBody.result.protocolVersion, '2025-06-18');
    assert.equal(initExplicitBody.result.serverInfo.name, 'host');
    assert.deepEqual(initExplicitBody.result.capabilities, { tools: {} });

    const initDefault = await postRpc(bridge, {
      jsonrpc: '2.0',
      id: 3,
      method: 'initialize',
      params: {},
    });
    assert.equal(initDefault.status, 200);
    assert.equal(JSON.parse(initDefault.text).result.protocolVersion, '2025-03-26');

    const initializedRes = await postRpc(bridge, {
      jsonrpc: '2.0',
      method: 'notifications/initialized',
    });
    assert.equal(initializedRes.status, 202);
    assert.equal(initializedRes.text, '');

    const pingRes = await postRpc(bridge, { jsonrpc: '2.0', id: 4, method: 'ping' });
    assert.equal(pingRes.status, 200);
    assert.deepEqual(JSON.parse(pingRes.text), { jsonrpc: '2.0', id: 4, result: {} });

    const list0 = await postRpc(bridge, { jsonrpc: '2.0', id: 5, method: 'tools/list' });
    assert.equal(list0.status, 200);
    assert.deepEqual(JSON.parse(list0.text).result.tools, []);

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
    const list1 = await postRpc(bridge, { jsonrpc: '2.0', id: 6, method: 'tools/list' });
    const listedTools = JSON.parse(list1.text).result.tools;
    assert.deepEqual(listedTools, [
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
    await bridge.close();
  }
});

test('tools/call rejects missing, null, empty, non-string, or unregistered _meta["antigravity.google/conversation_id"] immediately with -32000', async () => {
  const bridge = await createMcpBridge();
  try {
    let called = 0;
    bridge.registerCascadeHandler('cas-valid', async () => {
      called += 1;
      return { content: [{ type: 'text', text: 'ok' }] };
    });

    const invalidMetas = [
      undefined,
      {},
      { 'antigravity.google/conversation_id': null },
      { 'antigravity.google/conversation_id': '' },
      { 'antigravity.google/conversation_id': 42 },
      { 'antigravity.google/conversation_id': { id: 'cas-valid' } },
      { 'antigravity.google/conversation_id': 'cas-unregistered' },
    ];

    for (let i = 0; i < invalidMetas.length; i++) {
      const meta = invalidMetas[i];
      const res = await postRpc(bridge, {
        jsonrpc: '2.0',
        id: 100 + i,
        method: 'tools/call',
        params: {
          name: 'echo',
          arguments: { i },
          ...(meta !== undefined ? { _meta: meta } : {}),
        },
      });
      assert.equal(res.status, 200);
      assert.match(String(res.headers['content-type']), /^application\/json/);
      const body = JSON.parse(res.text);
      assert.equal(body.id, 100 + i);
      assert.equal(body.error.code, -32000);
    }

    assert.equal(called, 0);
  } finally {
    await bridge.close();
  }
});

test('dispatches concurrent tools/call requests across multiple cascades and unregisterCascadeHandler does not abort already-accepted in-flight SSE requests', async () => {
  const bridge = await createMcpBridge({ sseKeepaliveMs: 1000 });
  try {
    let releaseA;
    let releaseB;
    let enteredA;
    let enteredB;
    let signalAAborted = false;

    const aEnteredPromise = new Promise((resolve) => {
      enteredA = resolve;
    });
    const bEnteredPromise = new Promise((resolve) => {
      enteredB = resolve;
    });

    bridge.registerCascadeHandler('cas-A', async (name, args, signal) => {
      signal.addEventListener('abort', () => {
        signalAAborted = true;
      });
      enteredA();
      await new Promise((resolve) => {
        releaseA = resolve;
      });
      return { content: [{ type: 'text', text: `A:${name}:${String(args.v)}` }] };
    });

    bridge.registerCascadeHandler('cas-B', async (name, args) => {
      enteredB();
      await new Promise((resolve) => {
        releaseB = resolve;
      });
      return { content: [{ type: 'text', text: `B:${name}:${String(args.v)}` }] };
    });

    const callAPromise = postRpc(bridge, {
      jsonrpc: '2.0',
      id: 'req-A1',
      method: 'tools/call',
      params: {
        name: 'read',
        arguments: { v: 'first' },
        _meta: { 'antigravity.google/conversation_id': 'cas-A' },
      },
    });

    const callBPromise = postRpc(bridge, {
      jsonrpc: '2.0',
      id: 'req-B1',
      method: 'tools/call',
      params: {
        name: 'write',
        arguments: { v: 'second' },
        _meta: { 'antigravity.google/conversation_id': 'cas-B' },
      },
    });

    await Promise.all([aEnteredPromise, bEnteredPromise]);

    // Unregister cas-A while req-A1 is already accepted and in-flight over SSE!
    bridge.unregisterCascadeHandler('cas-A');
    assert.equal(signalAAborted, false);

    // New incoming tools/call for cas-A must immediately fail with -32000
    const newCallARes = await postRpc(bridge, {
      jsonrpc: '2.0',
      id: 'req-A2',
      method: 'tools/call',
      params: {
        name: 'read',
        arguments: { v: 'rejected' },
        _meta: { 'antigravity.google/conversation_id': 'cas-A' },
      },
    });
    assert.equal(newCallARes.status, 200);
    assert.equal(JSON.parse(newCallARes.text).error.code, -32000);

    // Resolve B first, then A — both in-flight SSE responses complete cleanly!
    releaseB();
    const resB = await callBPromise;
    assert.equal(resB.status, 200);
    const frameB = parseSseFrames(resB.text).find((f) => f.type === 'event' && f.data.id === 'req-B1');
    assert.deepEqual(frameB.data.result, { content: [{ type: 'text', text: 'B:write:second' }] });

    assert.equal(signalAAborted, false);
    releaseA();
    const resA = await callAPromise;
    assert.equal(resA.status, 200);
    const frameA = parseSseFrames(resA.text).find((f) => f.type === 'event' && f.data.id === 'req-A1');
    assert.deepEqual(frameA.data.result, { content: [{ type: 'text', text: 'A:read:first' }] });
    assert.equal(signalAAborted, false);
  } finally {
    await bridge.close();
  }
});

test('tools/call immediately flushes SSE 200 OK, emits unref keepalive and notifications/progress, and resolves McpToolResult', async () => {
  const bridge = await createMcpBridge({ sseKeepaliveMs: 30 });
  try {
    let releaseHandler;
    let headersReceivedBeforeResolve = false;
    let handlerResolved = false;

    bridge.registerCascadeHandler('cas-sse', async (name, args) => {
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
        _meta: {
          'antigravity.google/conversation_id': 'cas-sse',
          progressToken: 'tok-99',
        },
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
    await bridge.close();
  }
});

test('tools/call sends JSON-RPC -32000 SSE error and redacts secrets via L0 redactSecrets when handler rejects', async () => {
  const bridge = await createMcpBridge({ sseKeepaliveMs: 1000 });
  try {
    bridge.registerCascadeHandler('cas-err', async () => {
      throw new Error(
        `tool failed with ${bridge.token}, --csrf_token=cli_tok_77, and ya29.secret_oauth_token+/==`,
      );
    });

    const res = await postRpc(bridge, {
      jsonrpc: '2.0',
      id: 30,
      method: 'tools/call',
      params: {
        name: 'boom',
        arguments: {},
        _meta: { 'antigravity.google/conversation_id': 'cas-err' },
      },
    });
    assert.equal(res.status, 200);
    const frames = parseSseFrames(res.text);
    const errFrame = frames.find((f) => f.type === 'event' && f.data.id === 30);
    assert.ok(errFrame);
    assert.equal(errFrame.data.error.code, -32000);
    assert.doesNotMatch(errFrame.data.error.message, new RegExp(bridge.token));
    assert.doesNotMatch(errFrame.data.error.message, /cli_tok_77/);
    assert.doesNotMatch(errFrame.data.error.message, /ya29\.secret_oauth_token/);
    assert.doesNotMatch(errFrame.data.error.message, /\+\/==/);
    assert.match(errFrame.data.error.message, /\[REDACTED\]/);
  } finally {
    await bridge.close();
  }
});

test('aborts handler AbortSignal when client disconnects prematurely', async () => {
  const bridge = await createMcpBridge({ sseKeepaliveMs: 50 });
  try {
    let resolveAborted;
    const abortedPromise = new Promise((resolve) => {
      resolveAborted = resolve;
    });

    bridge.registerCascadeHandler('cas-disc', async (_name, _args, signal) => {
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
      params: {
        name: 'hang',
        arguments: {},
        _meta: { 'antigravity.google/conversation_id': 'cas-disc' },
      },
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
    await bridge.close();
  }
});

test('close() aborts pending calls, clears timers, closes server cleanly, is idempotent, and handles reentrant close()', async () => {
  const bridge = await createMcpBridge({ sseKeepaliveMs: 25 });
  try {
    let resolveHandlerEntered;
    const handlerEntered = new Promise((resolve) => {
      resolveHandlerEntered = resolve;
    });

    let reentrantClosePromise = null;
    let abortCount = 0;

    bridge.registerCascadeHandler('cas-close', async (_name, _args, signal) => {
      resolveHandlerEntered();
      return await new Promise((_resolve, reject) => {
        signal.addEventListener(
          'abort',
          () => {
            abortCount += 1;
            reentrantClosePromise = bridge.close();
            reject(new Error('reentrant-closed'));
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
      params: {
        name: 'reentrant_wait',
        arguments: {},
        _meta: { 'antigravity.google/conversation_id': 'cas-close' },
      },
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
      // Expected when server closes connections during close.
    });
    req.write(payload);
    req.end();

    await handlerEntered;

    const outerClosePromise = bridge.close();
    assert.equal(abortCount, 1);
    assert.strictEqual(reentrantClosePromise, outerClosePromise);

    await Promise.all([outerClosePromise, reentrantClosePromise]);
    await bridge.close();

    await assert.rejects(
      postRpc(bridge, { jsonrpc: '2.0', id: 61, method: 'ping' }),
      (err) => err && (err.code === 'ECONNREFUSED' || err.code === 'ECONNRESET'),
    );
  } finally {
    await bridge.close();
  }
});

test('clamps/falls back non-finite or out-of-range sseKeepaliveMs and maxBodyBytes options cleanly', async () => {
  const bridge = await createMcpBridge({
    sseKeepaliveMs: 1e12,
    maxBodyBytes: Number.NaN,
  });
  try {
    bridge.registerCascadeHandler('cas-bounds', async () => ({
      content: [{ type: 'text', text: 'ok' }],
      isError: false,
    }));

    const pingRes = await postRpc(bridge, { jsonrpc: '2.0', id: 70, method: 'ping' });
    assert.equal(pingRes.status, 200);

    const callRes = await postRpc(bridge, {
      jsonrpc: '2.0',
      id: 71,
      method: 'tools/call',
      params: {
        name: 'quick',
        arguments: {},
        _meta: { 'antigravity.google/conversation_id': 'cas-bounds' },
      },
    });
    assert.equal(callRes.status, 200);
    const frames = parseSseFrames(callRes.text);
    const resultFrame = frames.find((f) => f.type === 'event' && f.data.id === 71);
    assert.ok(resultFrame);
    assert.equal(resultFrame.data.result.content[0].text, 'ok');
  } finally {
    await bridge.close();
  }

  const bridgeNegative = await createMcpBridge({
    sseKeepaliveMs: Number.NaN,
    maxBodyBytes: -50,
  });
  try {
    const pingRes = await postRpc(bridgeNegative, { jsonrpc: '2.0', id: 72, method: 'ping' });
    assert.equal(pingRes.status, 200);
  } finally {
    await bridgeNegative.close();
  }
});
