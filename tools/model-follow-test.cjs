'use strict';

const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const fs = require('node:fs/promises');
const http = require('node:http');
const https = require('node:https');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');
const readline = require('node:readline');
const { urlToHttpOptions } = require('node:url');

const ROOT = path.resolve(__dirname, '..');
const HOST = '127.0.0.1';
const STAR_URL = 'https://api.xingchiapi.com/v1/responses';
const A = 'fixture-model-A', B = 'fixture-model-B';
const LOCAL_KEY = 'fake-follow-local-key';
const UPSTREAM_KEY = 'fake-follow-upstream-key';
const ACTOR = 'fake-follow-actor-authorization';
const PRIVATE_HEADER = 'fake-follow-private-header';
const secrets = new Set([LOCAL_KEY, UPSTREAM_KEY, ACTOR, PRIVATE_HEADER]);
const children = new Set();

// The same file is the child preload, so real HTTPS never leaves this fixture.
if (require.main !== module && process.env.XINGCHI_MODEL_FOLLOW_TEST === '1') {
  const mocks = new Set(JSON.parse(process.env.XINGCHI_MODEL_FOLLOW_UPSTREAMS));
  const allowedPort = Number(process.env.XINGCHI_MODEL_FOLLOW_LISTEN);
  const starPort = Number(process.env.XINGCHI_MODEL_FOLLOW_STAR_PORT);
  const events = [], timers = new Map(), ports = new WeakMap();
  let offset = 0, timerId = 0, ticksLeft = 0;
  const realNow = Date.now;
  Date.now = () => realNow() + offset;
  const block = type => {
    events.push({ type });
    throw new Error('model-follow-test: external network or unreserved listener blocked');
  };
  const connect = net.Socket.prototype.connect;
  net.Socket.prototype.connect = function (...args) {
    const values = Array.isArray(args[0]) ? args[0] : args;
    const options = values[0];
    const host = typeof options === 'object' ? options?.host || options?.hostname : values[1];
    const port = Number(typeof options === 'object' ? options?.port : options);
    if (host !== HOST || !mocks.has(port)) return block('blocked-network');
    return connect.apply(this, args);
  };
  require('node:tls').connect = () => block('blocked-tls');
  function localHttps(method, args) {
    const first = args[0];
    const options = typeof first === 'string' || first instanceof URL ? urlToHttpOptions(new URL(first)) : { ...first };
    if (args[1] && typeof args[1] === 'object') Object.assign(options, args[1]);
    if ((options.hostname || options.host) !== 'api.xingchiapi.com' || (options.port && Number(options.port) !== 443)) return block('blocked-https');
    const callback = args.find(value => typeof value === 'function');
    return http[method]({ ...options, protocol: 'http:', hostname: HOST, host: HOST, port: starPort, agent: false }, callback);
  }
  https.get = (...args) => localHttps('get', args);
  https.request = (...args) => localHttps('request', args);
  const listen = net.Server.prototype.listen;
  net.Server.prototype.listen = function (...args) {
    const value = args[0];
    const port = Number(typeof value === 'object' ? value?.port : value);
    const host = typeof value === 'object' ? value?.host : args[1];
    if (host !== HOST || port !== allowedPort || port === 19861) return block('blocked-listen');
    ports.set(this, port);
    events.push({ type: 'listen', port });
    this.once('listening', () => events.push({ type: 'listening', port: this.address().port }));
    return listen.apply(this, args);
  };
  const close = net.Server.prototype.close;
  net.Server.prototype.close = function (...args) {
    events.push({ type: 'close', port: ports.get(this) });
    return close.apply(this, args);
  };
  const set = global.setInterval, clear = global.clearInterval;
  global.setInterval = (callback, ms, ...args) => {
    if (ms !== 300000) return set(callback, ms, ...args);
    const id = ++timerId;
    const timer = set(() => {
      if (ticksLeft <= 0) return;
      ticksLeft--;
      offset += 300001;
      events.push({ type: 'tick', id });
      callback(...args);
    }, 80);
    timers.set(timer, id);
    events.push({ type: 'timer-start', id, interval: ms });
    return timer;
  };
  global.clearInterval = timer => {
    if (timers.has(timer)) events.push({ type: 'timer-clear', id: timers.get(timer) });
    timers.delete(timer);
    return clear(timer);
  };
  process.on('message', msg => {
    if (msg?.type !== 'follow-control') return;
    if (Number.isInteger(msg.ticks) && msg.ticks >= 0) ticksLeft = msg.ticks;
    if (Number.isFinite(msg.advance)) offset += msg.advance;
    process.send({ type: 'follow-audit', id: msg.id, events, activeTimers: timers.size });
  });
}

function publicValue(value) {
  const text = typeof value === 'string' ? value : JSON.stringify(value);
  assert.equal(typeof text, 'string');
  for (const secret of secrets) assert.ok(!text.includes(secret), 'public output contains a fixture credential');
}
function deferred() {
  let resolve;
  const promise = new Promise(done => { resolve = done; });
  return { promise, resolve };
}
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
async function until(label, check, ms = 7000) {
  const end = Date.now() + ms;
  do {
    const value = await check();
    if (value) return value;
    await sleep(15);
  } while (Date.now() < end);
  throw new Error('timeout: ' + label);
}
async function within(promise, label, ms = 2500) {
  let timer;
  try {
    return await Promise.race([promise, new Promise((_, reject) => { timer = setTimeout(() => reject(new Error('timeout: ' + label)), ms); })]);
  } finally { clearTimeout(timer); }
}

async function unitTests() {
  const { createModelFollower } = require(path.join(ROOT, 'src/model-follow.js'));
  let time = 1000, count = 0, answer = [B], error = null;
  const c = { id: 'arbitrary-config-identity', upstream: STAR_URL, token: UPSTREAM_KEY };
  const follower = createModelFollower(async () => { count++; if (error) throw error; return [...answer]; }, { now: () => time });
  assert.deepEqual(follower.state(c), { enabled: true, intervalSeconds: 300, checkedAt: null, models: [], fresh: false, error: null });
  const first = await follower.get(c);
  first.push(A);
  follower.state(c).models.push(A);
  assert.deepEqual(await follower.get({ ...c }), [B]);
  time += 299999;
  assert.deepEqual(await follower.get(c), [B]);
  assert.equal(count, 1);
  time++;
  assert.equal(follower.state(c).fresh, false);
  answer = [A, B];
  assert.deepEqual(await follower.get(c), [A, B]);
  assert.equal(count, 2, 'TTL boundary must fetch');
  answer = [A];
  assert.deepEqual(await follower.get(c, true), [A]);
  const checkedAt = follower.state(c).checkedAt;
  error = new Error(UPSTREAM_KEY + ACTOR);
  await assert.rejects(follower.get(c, true));
  const failed = follower.state(c);
  assert.equal(failed.checkedAt, checkedAt);
  assert.deepEqual(failed.models, [A]);
  assert.equal(failed.fresh, false, 'failed old singleton must not remain authoritative');
  assert.ok(failed.error);
  publicValue(failed);
  error = null; answer = [B];
  await assert.rejects(follower.get(c));
  time += 29999;
  await assert.rejects(follower.get(c));
  assert.equal(count, 4);
  time++;
  assert.deepEqual(await follower.get(c), [B]);
  assert.equal(count, 5, '30 second cooldown boundary');
  error = new Error('fixture failure');
  await assert.rejects(follower.get(c, true));
  error = null;
  assert.deepEqual(await follower.get(c, true), [B]);
  assert.equal(count, 7, 'force bypasses failure cooldown');

  for (const changed of [{ ...c, id: 'another-id' }, { ...c, upstream: 'https://example.invalid/v1/responses' }, { ...c, token: 'fake-rotated-key' }]) {
    secrets.add(changed.token);
    assert.equal(follower.state(changed).checkedAt, null);
    const before = count;
    await follower.get(changed);
    assert.equal(count, before + 1);
    publicValue(follower.state(changed));
  }
  const gate = deferred();
  let flights = 0;
  const shared = createModelFollower(async () => { flights++; await gate.promise; return [B]; });
  const reads = Array.from({ length: 12 }, (_, i) => shared.get(c, i % 2 === 0));
  assert.equal(flights, 1);
  gate.resolve();
  assert.deepEqual(await Promise.all(reads), Array.from({ length: 12 }, () => [B]));
  const failGate = deferred();
  let failures = 0;
  const failure = createModelFollower(async () => { failures++; await failGate.promise; throw new Error('fixture failure'); });
  const rejected = Promise.allSettled(Array.from({ length: 8 }, () => failure.get(c)));
  failGate.resolve();
  assert.ok((await rejected).every(item => item.status === 'rejected'));
  await assert.rejects(failure.get(c));
  assert.equal(failures, 1);

  const oldGate = deferred(), newGate = deferred();
  const rotated = { ...c, token: 'fake-new-identity-key' };
  secrets.add(rotated.token);
  let identityCalls = 0;
  const identity = createModelFollower(async cfg => {
    identityCalls++;
    await (cfg.token === c.token ? oldGate : newGate).promise;
    return cfg.token === c.token ? [A] : [B];
  });
  const oldRead = identity.get(c), newRead = identity.get(rotated);
  assert.equal(identityCalls, 2);
  newGate.resolve(); assert.deepEqual(await newRead, [B]);
  oldGate.resolve(); assert.deepEqual(await oldRead, [A]);
  assert.deepEqual(identity.state(rotated).models, [B]);
  publicValue(identity.state(rotated));
  console.log('MODEL FOLLOW UNIT PASS: ttl force singleflight failure-cooldown identity token-rotation metadata-redaction');
}

function listen(server, port = 0) {
  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, HOST, () => { server.off('error', reject); resolve(server.address().port); });
  });
}
async function close(server) {
  if (!server?.listening) return;
  await new Promise(resolve => { server.close(resolve); server.closeAllConnections?.(); });
}
function mockUpstream() {
  const mock = { list: [B], listStatus: 200, listRaw: null, gets: 0, posts: [], holds: new Map(), plans: new Map(), listHold: null };
  mock.server = http.createServer(async (req, res) => {
    try {
      assert.equal(req.headers.authorization, 'Bearer ' + UPSTREAM_KEY);
      assert.ok(!JSON.stringify(req.headers).includes(LOCAL_KEY));
      if (req.method === 'GET' && req.url === '/v1/models') {
        mock.gets++;
        const status = mock.listStatus;
        const body = mock.listRaw ?? JSON.stringify({ data: mock.list.map(id => ({ id })) });
        if (mock.listHold) { mock.listHold.entered.resolve(); await mock.listHold.release.promise; }
        res.writeHead(status, { 'content-type': 'application/json' });
        return res.end(body);
      }
      assert.equal(req.method, 'POST');
      assert.equal(req.url, '/v1/responses');
      assert.equal(req.headers['x-openai-actor-authorization'], ACTOR);
      assert.equal(req.headers['x-follow-private'], PRIVATE_HEADER);
      let raw = '';
      for await (const chunk of req) raw += chunk;
      const body = JSON.parse(raw);
      const tag = typeof body.input === 'string' ? body.input : body.input?.[0]?.content;
      mock.posts.push({ model: body.model, tag });
      const hold = mock.holds.get(tag);
      if (hold) { hold.entered.resolve(); await hold.release.promise; }
      const plan = mock.plans.get(tag)?.shift();
      if (plan) {
        if (plan.list) mock.list = [...plan.list];
        res.writeHead(plan.status, { 'content-type': 'application/json' });
        return res.end(plan.raw ?? JSON.stringify({ error: { code: plan.code, message: 'fixture upstream error' } }));
      }
      const response = { id: 'resp_follow_' + mock.posts.length, object: 'response', created_at: 1700000000,
        status: 'completed', model: body.model, usage: { input_tokens: 1, output_tokens: 1, total_tokens: 2 },
        output: [{ type: 'message', role: 'assistant', id: 'msg_follow', status: 'completed',
          content: [{ type: 'output_text', text: 'ok:' + body.model, annotations: [] }] }] };
      if (body.stream) {
        res.writeHead(200, { 'content-type': 'text/event-stream' });
        res.end('event: response.completed\ndata: ' + JSON.stringify({ type: 'response.completed', response }) + '\n\n');
      } else {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify(response));
      }
    } catch (error) {
      mock.failure ??= error;
      if (!res.headersSent) res.writeHead(500, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: { message: 'fixture upstream contract failed' } }));
    }
  });
  return mock;
}

async function fixture(temp, star, other, { upstream = STAR_URL, identity = 'not-a-channel-binding' } = {}) {
  const dir = await fs.mkdtemp(path.join(temp, 'plugin-'));
  await Promise.all(['src', 'dist', 'plugin.json'].map(name => fs.cp(path.join(ROOT, name), path.join(dir, name), { recursive: true })));
  await fs.access(path.join(dir, 'dist/model-follow.js'));
  const manifest = JSON.parse(await fs.readFile(path.join(dir, 'plugin.json'), 'utf8'));
  assert.deepEqual(manifest.contributes.providers.map(p => p.id), ['xingchi']);
  assert.deepEqual(manifest.contributes.tools.map(t => [t.id, t.handler]), [
    ['proxy_start', 'tools.start'], ['proxy_stop', 'tools.stop'], ['proxy_status', 'tools.status'], ['proxy_config', 'tools.config']
  ], 'existing Xingchi tools must remain unchanged');
  let reservation, port;
  do {
    reservation = net.createServer(socket => socket.destroy());
    port = await listen(reservation);
    await close(reservation);
  } while (port === 19861);
  manifest.contributes.providers[0].baseUrl = `http://${HOST}:${port}/v1`;
  await fs.writeFile(path.join(dir, 'plugin.json'), JSON.stringify(manifest));
  const config = { id: identity, upstream, token: UPSTREAM_KEY, actorAuthorization: ACTOR, localApiKey: LOCAL_KEY,
    defaultModel: A, models: [A], port, portMigration19861: true, autoStart: false,
    profile: 'custom', userAgent: 'XingchiModelFollowTest/1.0', extraHeaders: { 'x-follow-private': PRIVATE_HEADER },
    compactEnabled: true, keepTurns: 73 };
  return { dir, port, original: structuredClone(config), stored: JSON.stringify(config), provider: { models: [A], selectedModel: A },
    calls: [], saves: 0, failSave: false, saveFailures: 0, saveHold: null, listHostHold: null, strings: false, star, other };
}
function hostState(f) { return structuredClone(f.provider); }
function hostModels(f, models, selected) {
  assert.deepEqual([...f.provider.models].sort(), [...models].sort());
  assert.equal(f.provider.selectedModel, selected);
}
function immutableConfig(f) {
  const value = JSON.parse(f.stored);
  assert.ok(!Object.hasOwn(value, 'channels'), 'Xingchi config is not channel-based');
  const { defaultModel: _default, models: _models, ...rest } = value;
  const { defaultModel: _oldDefault, models: _oldModels, ...original } = f.original;
  assert.deepEqual(rest, original, 'model following changed credentials, actor, port, compression or other configuration');
}
function followOf(state, enabled = true) {
  const item = state.modelFollow;
  assert.ok(item && typeof item === 'object' && !Array.isArray(item), 'modelFollow is one object, not an array');
  assert.equal(item.enabled, enabled);
  if (!enabled) {
    assert.deepEqual(item, { enabled: false });
    return item;
  }
  assert.deepEqual(Object.keys(item).sort(), ['checkedAt', 'enabled', 'error', 'fresh', 'intervalSeconds', 'models']);
  assert.equal(item.intervalSeconds, 300);
  assert.equal(typeof item.fresh, 'boolean');
  assert.ok(Array.isArray(item.models));
  publicValue(item);
  return item;
}
function listenerEvents(audit) { return audit.events.filter(event => ['listen', 'listening', 'close'].includes(event.type)); }

async function session(f, run) {
  const proc = spawn(process.execPath, ['--require', __filename, path.join(f.dir, 'dist/main.js')], {
    cwd: f.dir, stdio: ['pipe', 'pipe', 'pipe', 'ipc'],
    env: { AICODE_SESSION_ID: 'xingchi-model-follow-fixture', XINGCHI_MODEL_FOLLOW_TEST: '1',
      XINGCHI_MODEL_FOLLOW_UPSTREAMS: JSON.stringify([f.star.port, f.other.port]),
      XINGCHI_MODEL_FOLLOW_LISTEN: String(f.port), XINGCHI_MODEL_FOLLOW_STAR_PORT: String(f.star.port) }
  });
  children.add(proc);
  const lines = readline.createInterface({ input: proc.stdout });
  const pending = new Map(), audits = new Map();
  let seq = 0, failure, stderr = '', closing = false, forced = false;
  const send = msg => proc.stdin.write(JSON.stringify({ jsonrpc: '2.0', ...msg }) + '\n');
  function fail(error) {
    failure ??= error;
    for (const map of [pending, audits]) {
      for (const wait of map.values()) { clearTimeout(wait.timer); wait.reject(failure); }
      map.clear();
    }
  }
  const closed = new Promise(resolve => proc.once('close', (code, signal) => {
    if (!closing) fail(new Error('fixture runtime exited: ' + (signal || code)));
    resolve({ code, signal });
  }));
  proc.on('error', fail);
  proc.stdin.on('error', fail);
  proc.stderr.setEncoding('utf8');
  proc.stderr.on('data', text => { stderr += text; });
  async function hostCall(method, params) {
    if (method === 'host.secrets.get') { assert.equal(params.key, 'xingchi-config'); return { value: f.stored }; }
    if (method === 'host.secrets.set') {
      assert.equal(params.key, 'xingchi-config');
      f.saves++;
      if (f.saveHold) { f.saveHold.entered.resolve(); await f.saveHold.release.promise; }
      if (f.failSave) { f.saveFailures++; return { ok: false }; }
      const next = JSON.parse(params.value);
      assert.equal(next.token, UPSTREAM_KEY);
      assert.equal(next.actorAuthorization, ACTOR);
      assert.equal(next.localApiKey, LOCAL_KEY);
      assert.equal(next.port, f.port);
      assert.equal(next.portMigration19861, true);
      assert.equal(next.autoStart, false);
      assert.equal(next.compactEnabled, true);
      assert.equal(next.keepTurns, 73);
      assert.deepEqual(next.extraHeaders, f.original.extraHeaders);
      assert.ok(!Object.hasOwn(next, 'channels'));
      f.stored = params.value;
      return { ok: true };
    }
    assert.equal(params.providerId, 'xingchi');
    assert.ok(['host.providers.addModel', 'host.providers.listModels', 'host.providers.deleteModel', 'host.providers.setApiKey'].includes(method), 'unexpected host method: ' + method);
    if (method === 'host.providers.setApiKey') {
      assert.equal(params.apiKey, LOCAL_KEY, 'setApiKey must receive local key, not upstream key');
      f.calls.push({ method });
      return { ok: true };
    }
    f.calls.push({ method, ...params });
    if (method === 'host.providers.listModels') {
      if (f.listHostHold) { f.listHostHold.entered.resolve(); await f.listHostHold.release.promise; }
      f.strings = !f.strings;
      return { models: f.strings ? [...f.provider.models] : f.provider.models.map(id => ({ id })), selectedModel: f.provider.selectedModel };
    }
    assert.equal(typeof params.model, 'string');
    if (method === 'host.providers.addModel') {
      if (!f.provider.models.includes(params.model)) f.provider.models.push(params.model);
      if (!f.provider.selectedModel) f.provider.selectedModel = params.model;
    } else {
      assert.equal(f.star.list.length, 1, 'deleting old host models is only allowed for a successful singleton');
      assert.equal(f.star.listStatus, 200);
      assert.equal(f.failSave, false);
      f.provider.models = f.provider.models.filter(model => model !== params.model);
      if (f.provider.selectedModel === params.model) f.provider.selectedModel = f.provider.models[0] || '';
    }
    return { ok: true };
  }
  lines.on('line', text => {
    try {
      const msg = JSON.parse(text);
      if (msg.method?.startsWith('host.')) {
        hostCall(msg.method, msg.params).then(result => send({ id: msg.id, result })).catch(error => {
          send({ id: msg.id, error: { code: -32000, message: 'fixture host contract failed' } }); fail(error);
        });
        return;
      }
      publicValue(msg);
      const wait = pending.get(msg.id);
      assert.ok(wait, 'unexpected runtime reply');
      pending.delete(msg.id); clearTimeout(wait.timer);
      if (msg.error) wait.reject(Object.assign(new Error(msg.error.message), { rpc: true }));
      else wait.resolve(msg.result);
    } catch (error) { fail(error); }
  });
  proc.on('message', msg => {
    try {
      publicValue(msg);
      assert.equal(msg.type, 'follow-audit');
      assert.ok(msg.events.every(event => !event.type.startsWith('blocked-')), 'non-local network or listener drift');
      const wait = audits.get(msg.id);
      assert.ok(wait, 'unexpected audit reply');
      audits.delete(msg.id); clearTimeout(wait.timer); wait.resolve(msg);
    } catch (error) { fail(error); }
  });
  function waitFor(map, id, dispatch) {
    if (failure) return Promise.reject(failure);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => fail(new Error('fixture RPC timeout')), 12000);
      map.set(id, { resolve, reject, timer });
      dispatch();
    });
  }
  const invoke = (handler, args = {}) => {
    const id = ++seq;
    const method = handler.startsWith('tools.') ? 'tool.invoke' : handler.startsWith('hooks.') ? 'hook.invoke' : 'ui.invoke';
    return waitFor(pending, id, () => send({ id, method, params: { handler, args } }));
  };
  const control = (options = {}) => {
    const id = ++seq;
    return waitFor(audits, id, () => proc.send({ type: 'follow-control', id, ...options }, error => { if (error) fail(error); }));
  };
  try {
    await run({ invoke, control });
    await control();
  } finally {
    closing = true;
    f.saveHold?.release.resolve(); f.listHostHold?.release.resolve();
    f.star.listHold?.release.resolve();
    for (const hold of f.star.holds.values()) hold.release.resolve();
    proc.stdin.end();
    const timer = setTimeout(() => { forced = true; proc.kill('SIGKILL'); }, 2500);
    let result;
    try { result = await closed; }
    finally { clearTimeout(timer); lines.close(); children.delete(proc); fail(new Error('fixture session closed')); }
    publicValue(stderr);
    assert.equal(forced, false, 'stdin close must clear timers and listener');
    assert.equal(result.code, 0, 'runtime must exit cleanly; ' + stderr.slice(-500));
    if (failure?.message !== 'fixture session closed') throw failure;
  }
}

function requestAt(port, model, tag, chat = false) {
  assert.notEqual(port, 19861);
  return new Promise((resolve, reject) => {
    const payload = Buffer.from(JSON.stringify(chat ? { model, messages: [{ role: 'user', content: tag }], stream: false } : { model, input: tag, stream: false }));
    const req = http.request({ hostname: HOST, port, path: chat ? '/v1/chat/completions' : '/v1/responses', method: 'POST', agent: false,
      headers: { authorization: 'Bearer ' + LOCAL_KEY, 'content-type': 'application/json', 'content-length': payload.length }, signal: AbortSignal.timeout(10000) }, res => {
      let text = '';
      res.setEncoding('utf8'); res.on('data', chunk => { text += chunk; }); res.on('error', reject);
      res.on('end', () => {
        try { publicValue({ text, headers: res.headers }); resolve({ status: res.statusCode, body: JSON.parse(text) }); }
        catch (error) { reject(error); }
      });
    });
    req.on('error', reject); req.end(payload);
  });
}
const request = (f, model, tag, chat = false) => requestAt(f.port, model, tag, chat);
function response(reply, model) { assert.equal(reply.status, 200); assert.equal(reply.body.model, model); }
async function timedRefresh(rpc, check) {
  await rpc.control({ ticks: 1 });
  try { return await until('automatic five-minute refresh', check); }
  finally { await rpc.control({ ticks: 0 }); }
}

async function integrationTests(temp, star, other) {
  const f = await fixture(temp, star, other);
  await session(f, async rpc => {
    const { invoke, control } = rpc;
    let state = await invoke('ui.getState');
    assert.equal(state.running, false);
    assert.equal((await control()).activeTimers, 0);
    assert.equal(star.gets, 0);
    await invoke('ui.saveConfig', { token: '', actorAuthorization: '   ', extraHeaders: { 'x-follow-private': '[SAVED]' } });
    immutableConfig(f);
    const boot = await invoke('hooks.boot');
    assert.equal(boot.running, false, 'autoStart false must prevent watchdog and boot from starting');
    const startup = await Promise.all(Array.from({ length: 4 }, () => invoke('tools.start')));
    assert.ok(startup.every(value => value.running));
    state = await invoke('ui.getState');
    assert.equal(state.config.defaultModel, B, 'startup A -> singleton B');
    assert.deepEqual(state.config.models, [B]);
    assert.deepEqual(followOf(state).models, [B]);
    assert.equal(followOf(state).fresh, true);
    assert.equal(followOf(state).error, null);
    assert.ok(Number.isFinite(followOf(state).checkedAt));
    assert.equal(star.gets, 1, 'repeated start must share cached discovery');
    hostModels(f, [B], B); immutableConfig(f);
    const audit = await control();
    assert.equal(audit.activeTimers, 1);
    assert.equal(audit.events.filter(event => event.type === 'timer-start').length, 1);
    assert.equal(audit.events.filter(event => event.type === 'listening').length, 1);
    const listeners = listenerEvents(audit);
    const saves = f.saves, calls = f.calls.length, gets = star.gets;
    for (const chat of [false, true]) response(await request(f, A, 'fresh-singleton-' + chat, chat), B);
    assert.equal(star.gets, gets);
    assert.equal(f.saves, saves, 'fresh request must not save config');
    assert.equal(f.calls.length, calls, 'fresh request must not synchronize host');

    f.listHostHold = { entered: deferred(), release: deferred() };
    const sync = invoke('ui.syncProvider'); sync.catch(() => {});
    try {
      await within(f.listHostHold.entered.promise, 'sync entered model list host call');
      const blockedSaves = f.saves, blockedCalls = f.calls.length;
      response(await within(request(f, A, 'fresh-while-mutation-blocked'), 'fresh HTTP must bypass mutation queue'), B);
      assert.equal(f.saves, blockedSaves);
      assert.equal(f.calls.length, blockedCalls);
    } finally { f.listHostHold.release.resolve(); f.listHostHold = null; await sync; }

    star.list = [A, B];
    await timedRefresh(rpc, async () => {
      state = await invoke('ui.getState');
      return state.config.models.length === 2 && f.provider.models.length === 2;
    });
    assert.deepEqual(state.config.models, [A, B]);
    assert.equal(state.config.defaultModel, B);
    hostModels(f, [A, B], B);
    response(await request(f, A, 'explicit-A-multi'), A);
    response(await request(f, A, 'explicit-A-multi-chat', true), A);
    await invoke('ui.syncProvider');
    hostModels(f, [A, B], B);

    const hold = { entered: deferred(), release: deferred() };
    star.holds.set('inflight-B', hold);
    const waiting = request(f, B, 'inflight-B'); waiting.catch(() => {});
    try {
      await within(hold.entered.promise, 'held request reached upstream');
      star.list = [A];
      await timedRefresh(rpc, async () => {
        state = await invoke('ui.getState');
        return state.config.defaultModel === A && f.provider.selectedModel === A;
      });
      hostModels(f, [A], A);
      response(await request(f, B, 'new-request-with-inflight'), A);
      assert.deepEqual(listenerEvents(await control()), listeners, 'model-only update must not relisten');
    } finally { hold.release.resolve(); star.holds.delete('inflight-B'); response(await waiting, B); }

    for (const mode of ['503', 'empty', 'invalid', 'malformed']) {
      const before = (await invoke('ui.getState')).config, stored = f.stored, provider = hostState(f);
      star.listStatus = mode === '503' ? 503 : 200;
      star.list = mode === 'empty' ? [] : [A];
      star.listRaw = mode === 'invalid' ? JSON.stringify({ data: [{ id: 'bad model' }, { id: UPSTREAM_KEY }, { id: LOCAL_KEY }, {}, null] })
        : mode === 'malformed' ? '{not-json' : mode === '503' ? JSON.stringify({ error: { message: UPSTREAM_KEY + ACTOR + PRIVATE_HEADER } }) : null;
      const beforeGets = star.gets;
      await timedRefresh(rpc, async () => star.gets > beforeGets && !!followOf(await invoke('tools.status')).error);
      state = await invoke('ui.getState');
      assert.equal(followOf(state).fresh, false);
      assert.deepEqual(state.config, before, mode + ': config changed');
      assert.equal(f.stored, stored, mode + ': persisted config changed');
      assert.deepEqual(hostState(f), provider, mode + ': host list/selection changed');
      const failedGets = star.gets;
      response(await request(f, B, 'failed-old-singleton-' + mode), B);
      response(await request(f, B, 'failed-cooldown-' + mode, true), B);
      assert.equal(star.gets, failedGets, '30s failure cooldown must suppress network fetches');
      assert.deepEqual(listenerEvents(await control()), listeners);
      immutableConfig(f);
    }
    star.listStatus = 200; star.listRaw = null; star.list = [B];
    await timedRefresh(rpc, async () => {
      state = await invoke('ui.getState');
      return state.config.defaultModel === B && !followOf(state).error && f.provider.selectedModel === B;
    });
    hostModels(f, [B], B);

    const stored = f.stored, beforeSave = (await invoke('ui.getState')).config, hostBeforeSave = hostState(f);
    const failures = f.saveFailures;
    f.failSave = true; star.list = [A];
    try {
      await timedRefresh(rpc, async () => f.saveFailures > failures && !!followOf(await invoke('tools.status')).error);
      assert.equal(f.stored, stored, 'failed save changed storage');
      state = await invoke('ui.getState');
      assert.deepEqual(state.config, beforeSave, 'failed save changed memory');
      assert.deepEqual(hostState(f), hostBeforeSave, 'failed save changed host');
      publicValue(followOf(state));
    } finally { f.failSave = false; }
    await timedRefresh(rpc, async () => {
      state = await invoke('ui.getState');
      return state.config.defaultModel === A && !followOf(state).error && f.provider.selectedModel === A;
    });
    hostModels(f, [A], A);

    star.list = [B];
    await control({ advance: 300001 });
    f.saveHold = { entered: deferred(), release: deferred() };
    const expired = request(f, A, 'expired-before-persist'); expired.catch(() => {});
    try {
      await within(f.saveHold.entered.promise, 'expired discovery reached persistence');
      response(await within(expired, 'resolved model HTTP must not await persistence'), B);
      const blockedGets = star.gets, blockedSaves = f.saves, blockedCalls = f.calls.length;
      response(await within(request(f, A, 'fresh-while-persist-blocked'), 'fresh model HTTP blocked behind persistence'), B);
      assert.equal(star.gets, blockedGets);
      assert.equal(f.saves, blockedSaves);
      assert.equal(f.calls.length, blockedCalls);
    } finally { f.saveHold.release.resolve(); f.saveHold = null; }
    state = await invoke('ui.getState');
    assert.equal(state.config.defaultModel, B);
    hostModels(f, [B], B);

    await control({ advance: 300001 });
    star.listHold = { entered: deferred(), release: deferred() };
    const beforeConcurrent = star.gets;
    const concurrent = Array.from({ length: 8 }, (_, i) => request(f, A, 'concurrent-expired-' + i, i % 2 === 1));
    const pendingConcurrent = Promise.all(concurrent); pendingConcurrent.catch(() => {});
    try { await within(star.listHold.entered.promise, 'expired singleflight entered GET'); }
    finally { star.listHold.release.resolve(); star.listHold = null; }
    for (const reply of await pendingConcurrent) response(reply, B);
    await invoke('ui.getState');
    assert.equal(star.gets, beforeConcurrent + 1, 'concurrent expired requests must fetch once');
    assert.deepEqual(listenerEvents(await control()), listeners);

    star.plans.set('refresh-404', [{ status: 404, code: 'model_not_found', list: [A] }]);
    const before404 = star.gets;
    response(await request(f, B, 'refresh-404'), A);
    assert.deepEqual(star.posts.filter(p => p.tag === 'refresh-404').map(p => p.model), [B, A]);
    assert.equal(star.gets, before404 + 1);
    await invoke('ui.getState');
    star.plans.set('twice-404', [{ status: 404, code: 'model_not_found', list: [B] }, { status: 404, code: 'model_not_found', list: [A] }]);
    const beforeTwice = star.gets;
    assert.equal((await request(f, A, 'twice-404', true)).status, 404);
    assert.deepEqual(star.posts.filter(p => p.tag === 'twice-404').map(p => p.model), [A, B]);
    assert.equal(star.gets, beforeTwice + 1, 'second 404 must not fetch/retry again');
    await invoke('ui.getState');
    for (const [tag, status, code, raw] of [
      ['plain-404', 404, 'not_found'], ['forbidden-model', 403, 'model_not_found'],
      ['wrong-case-code', 404, 'MODEL_NOT_FOUND'], ['message-only', 404, undefined, JSON.stringify({ error: { message: 'model_not_found' } })]
    ]) {
      star.plans.set(tag, [{ status, code, raw }]);
      const before = star.gets;
      assert.equal((await request(f, B, tag)).status, status);
      assert.equal(star.posts.filter(p => p.tag === tag).length, 1);
      assert.equal(star.gets, before, tag + ': only exact 404 model_not_found may refresh');
    }
    assert.deepEqual(listenerEvents(await control()), listeners);
    immutableConfig(f);
    await invoke('tools.stop');
    assert.equal((await control()).activeTimers, 0, 'stop must clear model timer');
    const stoppedGets = star.gets;
    await control({ ticks: 2 });
    await sleep(5200);
    assert.equal(star.gets, stoppedGets, 'stopped service must not poll');
    assert.equal((await invoke('ui.getState')).running, false, 'autoStart false must prevent watchdog restart');
    const probe = net.createServer(socket => socket.destroy());
    try { assert.equal(await listen(probe, f.port), f.port); } finally { await close(probe); }
    await control({ ticks: 0 });
    await invoke('tools.start');
    await invoke('tools.start');
    assert.equal((await control()).activeTimers, 1, 'restart must install exactly one model timer');
    await invoke('tools.stop');
    assert.equal((await control()).activeTimers, 0);
    await invoke('tools.config', { token: '', actorAuthorization: '', extraHeaders: { 'x-follow-private': '[SAVED]' } });
    immutableConfig(f);
  });

  const disabled = await fixture(temp, star, other, { upstream: other.upstream, identity: 'another-arbitrary-identity' });
  const starGets = star.gets, otherGets = other.gets;
  await session(disabled, async rpc => {
    await rpc.invoke('tools.start');
    await rpc.control({ ticks: 2, advance: 600001 });
    await sleep(220);
    const state = await rpc.invoke('tools.status');
    followOf(state, false);
    assert.equal(state.config.defaultModel, A);
    assert.equal(star.gets, starGets);
    assert.equal(other.gets, otherGets, 'other hostname must not auto-discover');
    response(await request(disabled, B, 'other-explicit-model'), B);
    other.plans.set('other-404', [{ status: 404, code: 'model_not_found' }]);
    assert.equal((await request(disabled, A, 'other-404')).status, 404);
    assert.equal(other.posts.filter(p => p.tag === 'other-404').length, 1);
    assert.equal(other.gets, otherGets, 'other upstream must not force-refresh on 404');
    hostModels(disabled, [A], A);
    await rpc.invoke('tools.stop');
    assert.equal((await rpc.control()).activeTimers, 0);
    immutableConfig(disabled);
  });
  console.log('MODEL FOLLOW INTEGRATION PASS: isolated-dist local-only arbitrary-id single-config blank-token-preservation startup-single multi-selection periodic-single no-relisten inflight fresh-fast-path resolve-before-save failed-list cooldown save-recovery concurrent-singleflight exact-404-retry 403-unchanged other-host stop-timer watchdog');
}

async function optionalCoreTest(temp, star, other) {
  const f = await fixture(temp, star, other);
  const { createRelay } = require(path.join(f.dir, 'dist/core.js'));
  const relay = createRelay({ port: 0, upstream: other.upstream, apiKey: UPSTREAM_KEY, actorAuthorization: ACTOR,
    localApiKey: LOCAL_KEY, defaultModel: A, extraHeaders: { 'x-follow-private': PRIVATE_HEADER }, retryCount: 0 });
  try {
    const live = await relay.start();
    assert.notEqual(live.port, 19861);
    response(await requestAt(live.port, B, 'core-without-callback'), B);
    other.plans.set('core-no-callback-404', [{ status: 404, code: 'model_not_found' }]);
    assert.equal((await requestAt(live.port, A, 'core-no-callback-404')).status, 404);
    assert.equal(other.posts.filter(p => p.tag === 'core-no-callback-404').length, 1);
  } finally { await relay.stop(); }
  console.log('MODEL FOLLOW CORE PASS: callback-optional explicit-model original-404');
}

async function main() {
  await unitTests();
  const temp = await fs.mkdtemp(path.join(os.tmpdir(), 'xingchi-model-follow-'));
  const star = mockUpstream(), other = mockUpstream();
  try {
    for (const mock of [star, other]) {
      mock.port = await listen(mock.server);
      assert.notEqual(mock.port, 19861);
      mock.upstream = `http://${HOST}:${mock.port}/v1/responses`;
    }
    await integrationTests(temp, star, other);
    await optionalCoreTest(temp, star, other);
    for (const mock of [star, other]) if (mock.failure) throw mock.failure;
  } finally {
    for (const proc of children) proc.kill('SIGKILL');
    for (const mock of [star, other]) {
      mock.listHold?.release.resolve();
      for (const hold of mock.holds.values()) hold.release.resolve();
    }
    await Promise.all([close(star.server), close(other.server)]);
    await fs.rm(temp, { recursive: true, force: true });
  }
}

if (require.main === module) {
  process.on('exit', () => { for (const proc of children) proc.kill('SIGKILL'); });
  process.once('SIGINT', () => process.exit(130));
  process.once('SIGTERM', () => process.exit(143));
  main().catch(error => {
    let text = error.stack || String(error);
    for (const secret of secrets) text = text.replaceAll(secret, '[redacted]');
    console.error(text);
    process.exitCode = 1;
  });
}
