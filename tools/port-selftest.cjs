'use strict';
// Source-only tests: node tools/port-selftest.cjs (no build or upstream access).
const assert = require('node:assert/strict');
const http = require('node:http');
const { EventEmitter, once } = require('node:events');
const { test } = require('node:test');
const { createRelay } = require('../src/core.js');

async function occupy(port = 0) {
  const server = http.createServer();
  const ready = once(server, 'listening');
  server.listen(port, '127.0.0.1');
  await ready;
  return server;
}
async function close(server) {
  if (server?.listening) await new Promise(resolve => server.close(resolve));
}
async function health(port, path = '/health') {
  return new Promise((resolve, reject) => {
    const req = http.get({ hostname: '127.0.0.1', port, path, agent: false }, res => {
      let raw = '';
      res.setEncoding('utf8');
      res.on('data', chunk => { raw += chunk; });
      res.on('error', reject);
      res.on('end', () => {
        try { assert.equal(res.statusCode, 200); resolve(JSON.parse(raw)); } catch (e) { reject(e); }
      });
    });
    req.on('error', reject);
    req.setTimeout(2000, () => req.destroy(new Error('health timeout')));
  });
}

// Deterministic bind failures cover platform-specific errors and boundary ports.
async function withServers(listen, run) {
  const original = http.createServer;
  const servers = [], ports = [];
  http.createServer = () => {
    const s = new EventEmitter();
    s.listening = false;
    s.closed = 0;
    s.listen = port => { ports.push(port); listen(s, port, ports.length); return s; };
    s.address = () => ({ port: s.port });
    s.close = cb => {
      s.closed++;
      s.listening = false;
      process.nextTick(() => { s.emit('close'); cb(); });
      return s;
    };
    servers.push(s);
    return s;
  };
  try { await run({ servers, ports }); }
  finally { http.createServer = original; }
  for (const s of servers) {
    assert.equal(s.closed, 1, 'each candidate is closed exactly once');
    assert.deepEqual(s.eventNames(), [], 'closed server releases all listeners');
  }
}
function fail(s, code) {
  process.nextTick(() => s.emit('error', Object.assign(new Error(code), { code })));
}
function succeed(s, port) {
  process.nextTick(() => { s.port = port; s.listening = true; s.emit('listening'); });
}

const opts = { timeout: 10000, concurrency: false };

test('default requested port is 19861, before and after start', opts, async () => {
  await withServers(succeed, async ({ ports }) => {
    const relay = createRelay();
    assert.equal(relay.state().requestedPort, 19861);
    assert.equal(relay.state().portFallback, false);
    try {
      const state = await relay.start();
      assert.deepEqual(ports, [19861]);
      assert.equal(state.port, 19861);
      assert.equal(state.portFallback, false);
    } finally { await relay.stop(); }
  });
});

test('real occupied preferred port falls back, health/state and concurrent starts agree', opts, async () => {
  const blocker = await occupy();
  const preferred = blocker.address().port;
  const relay = createRelay({ port: preferred });
  try {
    const first = relay.start();
    assert.strictEqual(relay.start(), first, 'concurrent start shares pending promise');
    const states = await Promise.all([first, relay.start(), relay.start()]);
    const state = states[0];
    assert.ok(state.running);
    assert.notEqual(state.port, preferred);
    assert.equal(state.requestedPort, preferred);
    assert.equal(state.portFallback, true);
    assert.ok(states.every(s => s.port === state.port));
    assert.equal(state.localBaseUrl, `http://127.0.0.1:${state.port}/v1`);
    assert.deepEqual(await health(state.port), { ok: true, service: 'xingchi-relay', port: state.port });
    const apiState = await health(state.port, '/api/state');
    assert.equal(apiState.requestedPort, preferred);
    assert.equal(apiState.portFallback, true);
    assert.equal((await relay.start()).port, state.port, 'repeated start keeps listener');
    const stop = relay.stop();
    assert.strictEqual(relay.stop(), stop);
    await stop;
    assert.equal(relay.state().port, null);
    assert.equal(relay.state().portFallback, false);
    // The selected port must actually be available after stop.
    const probe = await occupy(state.port);
    await close(probe);
    await close(blocker);
    const restarted = await relay.start();
    assert.equal(restarted.port, preferred, 'restart returns to requested port once free');
    assert.equal(restarted.portFallback, false);
    assert.equal((await health(restarted.port)).ok, true);
  } finally { await relay.stop(); await close(blocker); }
});

test('port 0 retains ephemeral allocation semantics across repeated start/stop', opts, async () => {
  const relay = createRelay({ port: 0 });
  try {
    for (let i = 0; i < 3; i++) {
      const state = await relay.start();
      assert.equal(state.requestedPort, 0);
      assert.ok(state.port > 0 && state.port <= 65535);
      assert.equal(state.portFallback, false);
      assert.equal((await relay.start()).port, state.port);
      assert.equal((await health(state.port)).ok, true);
      await relay.stop();
      await relay.stop();
      assert.equal(relay.state().running, false);
    }
  } finally { await relay.stop(); }
});

test('stop during pending start and a following start serialize correctly', opts, async () => {
  const relay = createRelay({ port: 0 });
  try {
    const starting = relay.start();
    const stopping = relay.stop();
    const restarting = relay.start();
    await starting;
    await stopping;
    const state = await restarting;
    assert.ok(state.running);
    assert.equal((await health(state.port)).ok, true);
  } finally { await relay.stop(); }
});

test('65535 wraps to 19861 and closes failed candidates', opts, async () => {
  await withServers((s, port, n) => n === 1 ? fail(s, 'EADDRINUSE') : succeed(s, port), async ({ ports, servers }) => {
    const relay = createRelay({ port: 65535 });
    try {
      const state = await relay.start();
      assert.deepEqual(ports, [65535, 19861]);
      assert.equal(state.requestedPort, 65535);
      assert.equal(state.port, 19861);
      assert.equal(state.portFallback, true);
      assert.deepEqual(servers[0].eventNames(), []);
    } finally { await relay.stop(); }
  });
});

test('20 occupied candidates reject with original error; failed start can be retried', opts, async () => {
  await withServers((s, port, n) => n <= 20 ? fail(s, 'EADDRINUSE') : succeed(s, port), async ({ ports, servers }) => {
    const relay = createRelay({ port: 31000 });
    try {
      const pending = relay.start();
      const results = await Promise.allSettled([pending, relay.start()]);
      assert.ok(results.every(r => r.status === 'rejected' && r.reason.code === 'EADDRINUSE'));
      assert.deepEqual(ports, Array.from({ length: 20 }, (_, i) => 31000 + i));
      assert.ok(servers.every(s => s.closed === 1 && s.eventNames().length === 0));
      assert.equal(relay.state().running, false);
      assert.equal(relay.state().port, null);
      assert.equal(relay.state().portFallback, false);
      const recovered = await relay.start();
      assert.equal(recovered.port, 31000);
      assert.equal(recovered.portFallback, false);
    } finally { await relay.stop(); }
  });
});

test('20th candidate can succeed (no off-by-one)', opts, async () => {
  await withServers((s, port, n) => n < 20 ? fail(s, 'EADDRINUSE') : succeed(s, port), async ({ ports }) => {
    const relay = createRelay({ port: 32000 });
    try {
      const state = await relay.start();
      assert.equal(ports.length, 20);
      assert.equal(state.port, 32019);
      assert.equal(state.portFallback, true);
    } finally { await relay.stop(); }
  });
});

for (const code of ['EACCES', 'EADDRNOTAVAIL']) {
  test(`${code} rejects immediately without fallback; retry remains usable`, opts, async () => {
    await withServers((s, port, n) => n === 1 ? fail(s, code) : succeed(s, port), async ({ ports }) => {
      const relay = createRelay({ port: 33000 });
      try {
        await assert.rejects(relay.start(), { code });
        assert.deepEqual(ports, [33000]);
        assert.equal(relay.state().port, null);
        assert.equal(relay.state().portFallback, false);
        assert.equal((await relay.start()).port, 33000);
      } finally { await relay.stop(); }
    });
  });
}

test('real synchronous invalid-port error is handled and repeated failures clean up', opts, async () => {
  const relay = createRelay({ port: -1 });
  for (let i = 0; i < 2; i++) {
    await assert.rejects(relay.start(), { code: 'ERR_SOCKET_BAD_PORT' });
    assert.equal(relay.state().running, false);
    assert.equal(relay.state().port, null);
    await relay.stop();
  }
});

test('port 0 does not increment even if EADDRINUSE is returned', opts, async () => {
  await withServers(s => fail(s, 'EADDRINUSE'), async ({ ports }) => {
    const relay = createRelay({ port: 0 });
    try {
      await assert.rejects(relay.start(), { code: 'EADDRINUSE' });
      assert.deepEqual(ports, [0]);
      assert.equal(relay.state().portFallback, false);
    } finally { await relay.stop(); }
  });
});
