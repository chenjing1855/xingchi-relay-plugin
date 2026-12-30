'use strict';
const readline = require('node:readline');
const crypto = require('node:crypto');
const http = require('node:http');
const https = require('node:https');
const { once } = require('node:events');
const { createModelFollower } = require('./model-follow');
const modelFollower = createModelFollower(fetchModels);
const validModel = name => typeof name === 'string' && /^[A-Za-z0-9][A-Za-z0-9.:_@/+~-]{0,199}$/.test(name);
let modelTimer = null, modelFollowError = null;
const { createRelay } = require('./core');
const profiles = require('./profiles.json');
const { version: PLUGIN_VERSION } = require('../plugin.json');
const DEFAULTS = { upstream: 'https://api.xingchiapi.com/v1/responses', defaultModel: 'gpt-6.1-sol', port: 19861, profile: 'codex', userAgent: '', extraHeaders: {}, autoStart: false, compactEnabled: true, keepTurns: 80, models: [], token: '', actorAuthorization: '', localApiKey: '' };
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
async function persist(value) {
  const result = await hostCall('host.secrets.set', { key: 'xingchi-config', value: JSON.stringify(value) });
  if (result === false || result?.ok === false) throw new Error('加密配置写入失败');
  return result;
}
function followsModels() { return new URL(config.upstream).hostname === 'api.xingchiapi.com'; }
function modelIdentity() { return { ...config, id: 'xingchi' }; }
async function fetchModels(c) {
  const url = new URL(c.upstream);
  url.pathname = url.pathname.replace(/\/responses\/?$/, '/models');
  let data = '';
  try {
    const request = (url.protocol === 'https:' ? https : http).get(url, { signal: AbortSignal.timeout(10000), headers: {
      authorization: 'Bearer ' + c.token, accept: 'application/json', 'accept-encoding': 'identity',
      'user-agent': c.userAgent || profiles[c.profile]?.userAgent || profiles.codex.userAgent } });
    request.on('error', () => {});
    const [res] = await once(request, 'response');
    if (res.statusCode !== 200) { res.destroy(); throw new Error(); }
    res.setEncoding('utf8');
    for await (const chunk of res) { data += chunk; if (data.length > 1024 * 1024) { res.destroy(); throw new Error(); } }
    const models = [...new Set(JSON.parse(data).data.map(m => m?.id).filter(id => validModel(id) && ![c.token, c.localApiKey, c.actorAuthorization, ...Object.values(c.extraHeaders || {})].some(secret => typeof secret === 'string' && secret.length > 3 && id.includes(secret))))];
    if (!models.length || models.length > 500) throw new Error();
    return models;
  } catch { throw new Error('模型列表刷新失败，保留已保存配置'); }
}
async function applyModels(c, models) {
  if (config.upstream !== c.upstream || config.token !== c.token || !followsModels()) return;
  const next = { ...config, models, defaultModel: models.length === 1 ? models[0] : config.defaultModel };
  if (JSON.stringify(next) !== JSON.stringify(config)) { await persist(next); config = next; }
  relay?.setModelState({ models: config.models, defaultModel: config.defaultModel });
  modelFollowError = null;
}
async function refreshModels() {
  if (!followsModels() || !config.token) return;
  const c = modelIdentity();
  try { await applyModels(c, await modelFollower.get(c, true)); }
  catch { modelFollowError = '模型刷新或保存失败，保留已保存配置'; }
}
function resolveModel(c, requested, refresh = false) {
  if (config.upstream !== c.upstream || config.token !== c.token || !followsModels()) return Promise.resolve(requested);
  const cached = modelFollower.state(c);
  if (!refresh && cached.fresh) return Promise.resolve(cached.models.length === 1 ? cached.models[0] : requested);
  return new Promise((resolve, reject) => {
    mutation = mutation.then(async () => {
      if (config.upstream !== c.upstream || config.token !== c.token || !followsModels()) { resolve(requested); return; }
      const models = await modelFollower.get(c, refresh);
      resolve(models.length === 1 ? models[0] : requested);
      const changed = JSON.stringify(config.models) !== JSON.stringify(models) || (models.length === 1 && config.defaultModel !== models[0]);
      await applyModels(c, models);
      if (changed || refresh) await syncProvider();
    }).catch(e => { modelFollowError = '模型同步或保存失败，保留已保存配置'; reject(e); });
  });
}
function publicConfig() {
  const { token, actorAuthorization, localApiKey, portMigration19861, ...rest } = config;
  return { ...rest, extraHeaders: Object.fromEntries(Object.keys(rest.extraHeaders).map(k => [k, '[SAVED]'])), hasToken: !!token, hasActorAuthorization: !!actorAuthorization };
}
function state() {
  const current = relay ? relay.state() : { running: false, port: null, localBaseUrl: null, stats: { total: 0, ok: 0, fail: 0, sumMs: 0, inTok: 0, outTok: 0 }, records: [] };
  return { ...current, version: PLUGIN_VERSION, config: publicConfig(), providerSync, profiles: Object.keys(profiles),
    modelFollow: followsModels() ? { ...modelFollower.state(modelIdentity()), ...(modelFollowError ? { error: modelFollowError } : {}) } : { enabled: false } };
}
async function syncProvider() {
  try {
    const models = followsModels() && config.models.length ? config.models : [config.defaultModel];
    for (const model of models) {
      const added = await hostCall('host.providers.addModel', { providerId: 'xingchi', model });
      if (added === false || added?.ok === false) throw new Error('模型同步失败');
    }
    const keyed = await hostCall('host.providers.setApiKey', { providerId: 'xingchi', apiKey: config.localApiKey });
    if (keyed === false || keyed?.ok === false) throw new Error('本地密钥同步失败');
    const snapshot = modelFollower.state(modelIdentity());
    if (followsModels() && config.models.length === 1 && snapshot.fresh && snapshot.models.length === 1 && snapshot.models[0] === config.models[0] && !modelFollowError) {
      const saved = await hostCall('host.providers.listModels', { providerId: 'xingchi' });
      if (!Array.isArray(saved?.models)) throw new Error('模型列表读取失败');
      for (const item of saved.models) {
        const model = typeof item === 'string' ? item : item?.id;
        if (!validModel(model)) throw new Error('模型列表格式无效');
        if (model === config.models[0]) continue;
        const result = await hostCall('host.providers.deleteModel', { providerId: 'xingchi', model });
        if (result === false || result?.ok === false) throw new Error('模型选择同步失败');
      }
    }
    const baseUrl = relay?.state().localBaseUrl || 'http://127.0.0.1:' + config.port + '/v1';
    providerSync = { ok: true, credentialsSynced: true, baseUrlSync: 'manual', baseUrl, note: '模型与本地密钥已同步；宿主不支持自动修改地址，请核对提供商 Base URL：' + baseUrl, at: Date.now() };
  } catch { providerSync = { ok: false, note: '供应商同步失败，请重新同步', at: Date.now() }; }
  return providerSync;
}
async function start() {
  if (relay?.state().running) return state();
  if (starting) return starting;
  starting = (async () => {
    await load();
    if (!config.token) throw new Error('请先保存星池 API Key');
    await refreshModels();
    const identity = modelIdentity();
    if (!relay) relay = createRelay({ ...config, apiKey: config.token, compact: { enabled: config.compactEnabled, keepTurns: config.keepTurns },
      ...(followsModels() ? { resolveModel: (requested, refresh) => resolveModel(identity, requested, refresh) } : {}) });
    const live = await relay.start();
    if (live.port !== config.port) {
      const next = { ...config, port: live.port };
      try { await persist(next); config = next; }
      catch (e) { await stop(); throw new Error('自动换端口后保存失败：' + e.message); }
    }
    await syncProvider();
    if (!modelTimer && followsModels()) {
      modelTimer = setInterval(() => {
        mutation = mutation.then(async () => {
          if (!relay?.state().running || closing) return;
          await refreshModels(); await syncProvider();
        }).catch(() => {});
      }, 300000);
      modelTimer.unref();
    }
    return state();
  })();
  try { return await starting; } finally { starting = null; }
}
async function stop() {
  if (modelTimer) { clearInterval(modelTimer); modelTimer = null; }
  if (relay) { await relay.stop(); relay = null; }
  return state();
}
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
  modelFollowError = null;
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
    mutation = mutation.then(() => {
      if (closing || !config.autoStart || !config.token || relay?.state().running) return;
      return start();
    }).catch(() => hostCall('host.log', { level: 'error', message: 'xingchi watchdog: 启动失败' }).catch(() => {}));
  }, 5000);
}).catch(() => {});
