'use strict';
const readline = require('node:readline');
const crypto = require('node:crypto');
const { createRelay } = require('./core');
const profiles = require('./profiles.json');
const { version: PLUGIN_VERSION } = require('../plugin.json');
const DEFAULTS = { upstream: 'https://api.xingchiapi.com/v1/responses', defaultModel: 'gpt-6.1-sol', port: 19861, profile: 'codex', userAgent: '', extraHeaders: {}, autoStart: false, compactEnabled: true, keepTurns: 80, token: '', actorAuthorization: '', localApiKey: '' };
let config = { ...DEFAULTS }, relay = null, loaded = false, loading = null, seq = 0;
let providerSync = { ok: null, note: '尚未同步' };
let starting = null;
const pending = new Map();
function send(value) { process.stdout.write(JSON.stringify(value) + '\n'); }
function hostCall(method, params = {}) {
  const id = 'host-' + ++seq;
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => { pending.delete(id); reject(new Error('宿主调用超时: ' + method)); }, 10000);
    pending.set(id, { resolve, reject, timer }); send({ jsonrpc: '2.0', id, method, params });
  });
}
async function load() {
  if (loaded) return;
  if (loading) return loading;
  loading = (async () => {
    const result = await hostCall('host.secrets.get', { key: 'xingchi-config' });
    const value = typeof result === 'string' ? result : result?.value;
    if (value) config = { ...DEFAULTS, ...JSON.parse(value) };
    let needsPersist = false;
    if (!config.portMigration19861) {
      if (config.port === 8791 || config.port === 8792) config.port = 19861;
      config.portMigration19861 = true; needsPersist = true;
    }
    if (!config.localApiKey) { config.localApiKey = crypto.randomBytes(32).toString('hex'); needsPersist = true; }
    if (needsPersist) await persist(config);
    loaded = true;
  })();
  try { await loading; } finally { loading = null; }
}
function persist(value) { return hostCall('host.secrets.set', { key: 'xingchi-config', value: JSON.stringify(value) }); }
function publicConfig() {
  const { token, actorAuthorization, localApiKey, portMigration19861, ...rest } = config;
  return { ...rest, extraHeaders: Object.fromEntries(Object.keys(rest.extraHeaders).map(k => [k, '[SAVED]'])), hasToken: !!token, hasActorAuthorization: !!actorAuthorization };
}
function state() {
  const current = relay ? relay.state() : { running: false, port: null, localBaseUrl: null, stats: { total: 0, ok: 0, fail: 0, sumMs: 0, inTok: 0, outTok: 0 }, records: [] };
  return { ...current, version: PLUGIN_VERSION, config: publicConfig(), providerSync, profiles: Object.keys(profiles) };
}
async function syncProvider() {
  try {
    await hostCall('host.providers.addModel', { providerId: 'xingchi', model: config.defaultModel });
    await hostCall('host.providers.setApiKey', { providerId: 'xingchi', apiKey: config.localApiKey });
    const baseUrl = relay?.state().localBaseUrl || 'http://127.0.0.1:' + config.port + '/v1';
    providerSync = { ok: true, credentialsSynced: true, baseUrlSync: 'manual', baseUrl, note: '模型与本地密钥已同步；宿主不支持自动修改地址，请核对提供商 Base URL：' + baseUrl, at: Date.now() };
  } catch (e) { providerSync = { ok: false, note: e.message, at: Date.now() }; }
  return providerSync;
}
async function start() {
  if (starting) return starting;
  starting = (async () => {
    await load();
    if (!config.token) throw new Error('请先保存星池 API Key');
    if (!relay) relay = createRelay({ ...config, apiKey: config.token, compact: { enabled: config.compactEnabled, keepTurns: config.keepTurns } });
    const live = await relay.start();
    if (live.port !== config.port) {
      const next = { ...config, port: live.port };
      try { await persist(next); config = next; }
      catch (e) { await stop(); throw new Error('自动换端口后保存失败：' + e.message); }
    }
    await syncProvider(); return state();
  })();
  try { return await starting; } finally { starting = null; }
}
async function stop() { if (relay) { await relay.stop(); relay = null; } return state(); }
async function save(args) {
  await load();
  const next = { ...config };
  const textKeys = ['upstream', 'defaultModel', 'profile', 'userAgent'];
  for (const key of textKeys) if (key in args) { if (typeof args[key] !== 'string') throw new Error(key + ' 必须为字符串'); next[key] = args[key].trim(); }
  const url = new URL(next.upstream);
  if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password || url.hash) throw new Error('上游 URL 格式无效');
  if (!/\/responses\/?$/.test(url.pathname)) url.pathname = url.pathname.replace(/\/$/, '') + (url.pathname.replace(/\/$/, '').endsWith('/v1') ? '/responses' : '/v1/responses');
  next.upstream = url.toString();
  if (!next.defaultModel || next.defaultModel.length > 200) throw new Error('模型名长度应为 1–200');
  if (!profiles[next.profile]) throw new Error('客户端档位无效');
  for (const [key, min, max] of [['port', 1024, 65535], ['keepTurns', 1, 99]]) if (key in args) {
    const value = Number(args[key]); if (!Number.isInteger(value) || value < min || value > max) throw new Error(key + ' 超出范围'); next[key] = value;
  }
  for (const key of ['autoStart', 'compactEnabled']) if (key in args) { if (typeof args[key] !== 'boolean') throw new Error(key + ' 必须为布尔值'); next[key] = args[key]; }
  if ('extraHeaders' in args) {
    if (!args.extraHeaders || typeof args.extraHeaders !== 'object' || Array.isArray(args.extraHeaders)) throw new Error('extraHeaders 必须为 JSON 对象');
    if (Object.keys(args.extraHeaders).length > 32) throw new Error('额外请求头最多 32 项');
    next.extraHeaders = {};
    for (const [k, v] of Object.entries(args.extraHeaders)) {
      if (!/^[!#$%&'*+.^_`|~0-9A-Za-z-]+$/.test(k) || typeof v !== 'string' || /[\r\n]/.test(v)) throw new Error('额外请求头格式无效');
      if (v === '[SAVED]') { if (config.extraHeaders[k] != null) next.extraHeaders[k] = config.extraHeaders[k]; }
      else next.extraHeaders[k] = v;
    }
  }
  for (const key of ['token', 'actorAuthorization']) if (key in args) {
    if (typeof args[key] !== 'string' || /[\r\n]/.test(args[key])) throw new Error(key + ' 格式无效');
    const value = args[key].trim();
    if (value && value !== '[SAVED]') next[key] = value;
  }
  if (args.clearToken === true) next.token = '';
  if (args.clearActorAuthorization === true) next.actorAuthorization = '';
  if (Buffer.byteLength(JSON.stringify(next)) > 60000) throw new Error('配置超过加密存储上限');
  await persist(next);
  const wasRunning = !!relay?.state().running;
  if (relay) await stop();
  config = next;
  if (wasRunning && config.token) await start();
  return state();
}
const handlers = {
  'ui.getState': async () => { await load(); return state(); },
  'tools.status': async () => { await load(); return state(); },
  'ui.saveConfig': save,
  'tools.config': save,
  'ui.start': start,
  'tools.start': start,
  'ui.stop': async () => { await load(); return stop(); },
  'tools.stop': async () => { await load(); return stop(); },
  'ui.syncProvider': async () => { await load(); await syncProvider(); return state(); },
  'ui.copyLocalKey': async () => { await load(); await hostCall('host.clipboard.write', { text: config.localApiKey }); return { ok: true, note: '本地 API Key 已复制' }; },
  'ui.clearStats': async () => { await load(); if (relay) relay.clearStats(); return state(); },
  'hooks.boot': async () => { await load(); return config.autoStart && config.token ? start() : state(); }
};
const input = readline.createInterface({ input: process.stdin });
let mutation = Promise.resolve();
input.on('line', line => {
  let msg; try { msg = JSON.parse(line); } catch { return; }
  if (!msg.method && pending.has(msg.id)) {
    const p = pending.get(msg.id); pending.delete(msg.id); clearTimeout(p.timer);
    if (msg.error) p.reject(new Error(msg.error.message || '宿主调用失败')); else p.resolve(msg.result);
    return;
  }
  if (msg.id == null) return;
  if (!['tool.invoke', 'hook.invoke', 'ui.invoke'].includes(msg.method)) return send({ jsonrpc: '2.0', id: msg.id, error: { code: 'METHOD_UNKNOWN', message: msg.method } });
  const fn = handlers[msg.params?.handler];
  if (!fn) return send({ jsonrpc: '2.0', id: msg.id, error: { code: 'HANDLER_NOT_FOUND', message: String(msg.params?.handler) } });
  const invoke = () => fn(msg.params?.args || {});
  const run = mutation.then(invoke);
  mutation = run.catch(() => {});
  run.then(result => send({ jsonrpc: '2.0', id: msg.id, result })).catch(e => send({ jsonrpc: '2.0', id: msg.id, error: { code: 'PLUGIN_ERROR', message: e.message } }));
});
let closing = false;
async function shutdown() { if (closing) return; closing = true; if (watchdog) clearInterval(watchdog); await stop(); for (const p of pending.values()) clearTimeout(p.timer); process.exit(0); }
input.on('close', shutdown);
// 不拦截 SIGTERM/SIGINT：由宿主按默认行为结束进程并重新拉起，进程启动即自动绑定，避免卡在优雅关闭导致进程存活却不监听。
process.on('uncaughtException', e => { try { send({ jsonrpc: '2.0', id: 'crash-' + Date.now(), error: { code: 'PLUGIN_UNCAUGHT', message: String((e && e.stack) || e) } }); } catch {} });
process.on('unhandledRejection', reason => { try { send({ jsonrpc: '2.0', id: 'reject-' + Date.now(), error: { code: 'PLUGIN_UNHANDLED', message: String((reason && (reason.message || reason)) || reason) } }); } catch {} });

// 按配置自启与保活；默认 19861，占用时自动顺延并保存实际端口。
let watchdog = null;
load().then(() => {
  watchdog = setInterval(() => {
    if (!config.autoStart || !config.token) return;
    if (relay && relay.state().running) return;
    start().catch(e => hostCall('host.log', { level: 'error', message: 'xingchi watchdog: ' + e.message }).catch(() => {}));
  }, 5000);
}).catch(() => {});
