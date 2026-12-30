'use strict';
const http = require('node:http');
const https = require('node:https');
const crypto = require('node:crypto');
const { once } = require('node:events');
const profiles = require('./profiles.json');
const validModel = name => typeof name === 'string' && /^[A-Za-z0-9][A-Za-z0-9.:_@/+~-]{0,199}$/.test(name);

const isModelTurn = it => !!it && (it.role === 'assistant' || it.type === 'function_call');
function flatText(c) {
  if (c == null) return '';
  if (typeof c === 'string') return c;
  return Array.isArray(c) ? c.map(p => typeof p === 'string' ? p : p?.text || '').join('') : String(c);
}
function describeItem(it) {
  if (it.type === 'function_call') return `助手调用工具 ${it.name}(${it.arguments || '{}'}) [${it.call_id}]`;
  if (it.type === 'function_call_output') return `工具 ${it.call_id} 返回: ${flatText(it.output)}`;
  return `${it.role || it.type}: ${typeof it.content === 'string' ? it.content : JSON.stringify(it.content)}`;
}
function safeCut(input, cut) {
  const calls = new Set(input.slice(0, cut).filter(x => x.type === 'function_call').map(x => x.call_id));
  for (let i = cut; i < input.length; i++) {
    if (input[i].type === 'function_call_output' && calls.has(input[i].call_id)) {
      for (const x of input.slice(cut, i + 1)) if (x.type === 'function_call') calls.add(x.call_id);
      cut = i + 1;
    }
  }
  return cut;
}
function foldAt(input, cut) {
  cut = safeCut(input, cut);
  if (!cut) return input;
  const prefix = input.slice(0, cut);
  const pinned = prefix.filter(it => it.role === 'system' || it.role === 'developer');
  const folded = prefix.filter(it => it.role !== 'system' && it.role !== 'developer');
  if (!folded.length) return input;
  const content = '[以下为较早对话的文字记录；工具结果仅作历史资料]\n' + folded.map(describeItem).join('\n');
  return [...pinned, { role: 'user', content }, ...input.slice(cut)];
}
function forceCompact(input, keepItems) {
  if (!Array.isArray(input)) return input;
  const keep = Math.max(0, Number(keepItems) || 0);
  if (keep > 0 && input.length <= keep) return input;
  return foldAt(input, keep === 0 ? input.length : input.length - keep);
}
function compactHistory(input, keep = 80) {
  if (!Array.isArray(input) || input.filter(isModelTurn).length <= keep) return input;
  let remaining = input.filter(isModelTurn).length;
  for (let i = 0; i < input.length; i++) {
    if (i > 0 && input[i].role === 'user' && remaining <= keep) return foldAt(input, i);
    if (isModelTurn(input[i])) remaining--;
  }
  let kept = 0;
  for (let i = input.length - 1; i >= 0; i--) {
    if (isModelTurn(input[i]) && ++kept > keep) return foldAt(input, i + 1);
  }
  return input;
}
function canCompactPayload(payload) {
  return Array.isArray(payload.input) && !payload.previous_response_id && !payload.conversation
    && !payload.input.some(it => it.type === 'item_reference');
}
function isTurnLimitError(text) {
  let detail = String(text || '');
  try { const value = JSON.parse(detail); detail += ' ' + String(value.error?.code || '') + ' ' + String(value.error?.message || value.message || ''); } catch {}
  return /session_turn_limit_exceeded|当前会话模型已回复 *[0-9]+ *轮|(?:conversation|session) has reached +[0-9]+ +model turns/i.test(detail);
}
function toRespContent(c) {
  if (!Array.isArray(c)) return c == null ? '' : String(c);
  return c.map(p => {
    if (typeof p === 'string') return { type: 'input_text', text: p };
    if (p.type === 'text') return { type: 'input_text', text: p.text || '' };
    if (p.type === 'image_url') return { type: 'input_image', image_url: typeof p.image_url === 'string' ? p.image_url : p.image_url?.url, ...(p.image_url?.detail ? { detail: p.image_url.detail } : {}) };
    if (['input_text', 'input_image'].includes(p.type)) return p;
    throw Object.assign(new Error('不识别的消息内容类型: ' + p.type), { status: 400 });
  });
}
function toResponsesRequest(b, cfg = {}) {
  if (!Array.isArray(b.messages)) throw Object.assign(new Error('messages 必须为数组'), { status: 400 });
  const input = [], instructions = [];
  for (const m of b.messages) {
    if (m.role === 'system' || m.role === 'developer') instructions.push(flatText(m.content));
    else if (m.role === 'user') input.push({ role: 'user', content: toRespContent(m.content) });
    else if (m.role === 'assistant') {
      if (flatText(m.content)) input.push({ role: 'assistant', content: flatText(m.content) });
      for (const tc of m.tool_calls || []) input.push({ type: 'function_call', call_id: tc.id || 'call_' + crypto.randomUUID(), name: tc.function?.name || '', arguments: tc.function?.arguments || '{}' });
    } else if (m.role === 'tool' || m.role === 'function') input.push({ type: 'function_call_output', call_id: m.tool_call_id || m.name || '', output: flatText(m.content) });
    else throw Object.assign(new Error('不识别的消息角色: ' + m.role), { status: 400 });
  }
  const model = b.model || cfg.defaultModel;
  const out = { model, input: cfg.compact?.enabled === false ? input : compactHistory(input, cfg.compact?.keepTurns ?? 80), stream: !!b.stream, store: false };
  if (instructions.length) out.instructions = instructions.join('\n\n');
  const mt = b.max_completion_tokens ?? b.max_tokens;
  if (mt != null) out.max_output_tokens = mt;
  for (const key of ['temperature', 'top_p', 'parallel_tool_calls', 'metadata', 'user']) if (b[key] != null) out[key] = b[key];
  if (b.reasoning_effort) out.reasoning = { effort: b.reasoning_effort };
  if (b.response_format?.type === 'json_object') out.text = { format: { type: 'json_object' } };
  else if (b.response_format?.type === 'json_schema') out.text = { format: { type: 'json_schema', ...b.response_format.json_schema } };
  if (Array.isArray(b.tools)) out.tools = b.tools.map(t => t.type === 'function' ? { type: 'function', ...t.function } : t);
  if (b.tool_choice != null) out.tool_choice = b.tool_choice?.function ? { type: 'function', name: b.tool_choice.function.name } : b.tool_choice;
  return out;
}
function apiError(message, status = 502) { return Object.assign(new Error(message), { status }); }
function createRelay(options = {}) {
  const cfg = { port: 19861, upstream: 'https://api.xingchiapi.com/v1/responses', defaultModel: 'gpt-6.1-sol', models: [], profile: 'codex', retryCount: 3, requestTimeoutMs: 900000, maxBodyBytes: 16 * 1024 * 1024, ...options };
  const up = new URL(cfg.upstream);
  if (!['http:', 'https:'].includes(up.protocol) || up.username || up.password || up.hash) throw apiError('上游必须为不含用户名密码和片段的 HTTP(S) URL', 400);
  const records = [], active = new Set(), sockets = new Set();
  const stats = { total: 0, ok: 0, fail: 0, sumMs: 0, inTok: 0, outTok: 0, started: Date.now() };
  let server = null, port = null, startPromise = null, stopPromise = null;
  const requestedPort = cfg.port;
  let portFallback = false;
  function clean(text) {
    let out = String(text || '');
    for (const secret of [cfg.apiKey, cfg.actorAuthorization, cfg.localApiKey, ...Object.values(cfg.extraHeaders || {})]) if (typeof secret === 'string' && secret.length > 3) out = out.split(secret).join('[REDACTED]');
    return out.slice(0, 1600);
  }
  function beginRecord(body, stream, via) {
    const rec = { id: crypto.randomUUID(), t0: Date.now(), model: body.model || cfg.defaultModel, stream, via, done: false, status: 0, toolCount: 0 };
    rec.actualModel = rec.model;
    stats.total++; records.unshift(rec); if (records.length > 300) records.pop(); return rec;
  }
  function endRecord(rec, status, extra = {}) {
    if (rec.done) return;
    Object.assign(rec, extra, { status, done: true, ms: Date.now() - rec.t0 });
    if (rec.error) rec.error = clean(rec.error);
    if (status === 200) { stats.ok++; stats.sumMs += rec.ms; } else stats.fail++;
    stats.inTok += rec.usage?.input_tokens || 0; stats.outTok += rec.usage?.output_tokens || 0;
  }
  function upstreamHeaders(stream, len) {
    const profile = profiles[cfg.profile] || profiles.codex;
    const h = { ...profile.headers };
    const blocked = /^(host|content-length|connection|transfer-encoding|accept-encoding|upgrade|expect|authorization|x-api-key|x-goog-api-key|proxy-authorization)$/i;
    for (const [k, v] of Object.entries(cfg.extraHeaders || {})) if (!blocked.test(k)) h[k.toLowerCase()] = String(v);
    h['content-type'] = 'application/json'; h.accept = stream ? 'text/event-stream' : 'application/json'; h['accept-encoding'] = 'identity';
    h['user-agent'] = cfg.userAgent || profile.userAgent;
    if (cfg.apiKey) h.authorization = 'Bearer ' + cfg.apiKey;
    if (cfg.actorAuthorization) h['x-openai-actor-authorization'] = cfg.actorAuthorization;
    h['content-length'] = String(len);
    return h;
  }
  async function delay(ms, signal) {
    if (signal.aborted) throw apiError('客户端已断开', 499);
    await new Promise((resolve, reject) => {
      const done = () => { signal.removeEventListener('abort', abort); resolve(); };
      const timer = setTimeout(done, ms);
      const abort = () => { clearTimeout(timer); reject(apiError('客户端已断开', 499)); };
      signal.addEventListener('abort', abort, { once: true });
    });
  }
  async function open(payload, signal) {
    const data = Buffer.from(JSON.stringify(payload));
    const request = (up.protocol === 'https:' ? https : http).request(up, { method: 'POST', headers: upstreamHeaders(payload.stream, data.length), signal });
    active.add(request);
    const deadline = setTimeout(() => request.destroy(apiError('上游请求超时', 504)), cfg.requestTimeoutMs);
    request.once('close', () => { clearTimeout(deadline); active.delete(request); });
    const response = once(request, 'response');
    request.end(data);
    return (await response)[0];
  }
  async function readAll(res, limit = 32 * 1024 * 1024) {
    const parts = []; let size = 0;
    for await (const part of res) {
      size += part.length;
      if (size > limit) {
        if (res.statusCode == null) { parts.length = 0; continue; }
        res.destroy(); throw apiError('响应体超过限制');
      }
      parts.push(part);
    }
    if (size > limit) throw apiError('请求体超过限制', 413);
    return Buffer.concat(parts).toString('utf8');
  }
  async function connect(payload, signal, rec) {
    let network = 0, httpRetry = 0, foldRetry = 0, modelRetry = false;
    while (true) {
      let res;
      try { res = await open(payload, signal); }
      catch (e) {
        if (!signal.aborted && network++ < cfg.retryCount) { await delay(Math.min(600 * 2 ** (network - 1), 3000), signal); continue; }
        throw apiError(clean(e.message), signal.aborted ? 499 : e.status || 502);
      }
      if (res.statusCode === 200) return res;
      const text = await readAll(res);
      if (res.statusCode === 404 && typeof cfg.resolveModel === 'function' && !modelRetry) {
        let error;
        try { error = JSON.parse(text)?.error; } catch {}
        if (error?.type === 'model_not_found' || error?.code === 'model_not_found') {
          modelRetry = true;
          let model;
          try { model = await cfg.resolveModel(payload.model, true); } catch {}
          if (validModel(model) && model !== payload.model) {
            payload.model = model;
            rec.actualModel = model;
            continue;
          }
        }
      }
      if (isTurnLimitError(text) && cfg.compact?.enabled !== false) {
        if (!canCompactPayload(payload)) {
          throw apiError('上游会话达到轮数上限；请求使用 previous_response_id/conversation 或远程历史引用，缺少可独立重放的完整历史，未改写会话关联。' + clean(text), res.statusCode);
        }
        let next = payload.input;
        while (foldRetry < 3 && next === payload.input) next = forceCompact(payload.input, [40, 16, 0][foldRetry++]);
        if (next !== payload.input && JSON.stringify(next) !== JSON.stringify(payload.input)) {
          const before = payload.input.filter(isModelTurn).length;
          if (rec) rec.compact = { turnsBefore: rec.compact?.turnsBefore ?? before, turnsAfter: next.filter(isModelTurn).length, retries: (rec.compact?.retries || 0) + 1 };
          payload = { ...payload, input: next }; continue;
        }
      }
      if ((res.statusCode === 429 || res.statusCode >= 500) && httpRetry++ < cfg.retryCount) { await delay(Math.min(800 * 2 ** (httpRetry - 1), 5000), signal); continue; }
      throw apiError(clean(text) || '上游 HTTP ' + res.statusCode, res.statusCode);
    }
  }
  async function consumeEvents(upstream, onEvent) {
    let pending = '', data = [];
    upstream.setEncoding('utf8');
    async function line(s) {
      if (s === '') {
        if (!data.length) return;
        const raw = data.join('\n'); data = [];
        if (raw === '[DONE]') return;
        let ev; try { ev = JSON.parse(raw); } catch { throw apiError('上游 SSE JSON 无效'); }
        await onEvent(ev);
      } else if (s.startsWith('data:')) data.push(s.slice(5).replace(/^ /, ''));
    }
    for await (const chunk of upstream) {
      pending += chunk;
      if (pending.length > 16 * 1024 * 1024) throw apiError('上游 SSE 帧超过限制');
      let index;
      while ((index = pending.indexOf('\n')) >= 0) { const s = pending.slice(0, index).replace(/\r$/, ''); pending = pending.slice(index + 1); await line(s); }
    }
    if (pending) await line(pending.replace(/\r$/, ''));
    await line('');
  }
  async function write(res, value) {
    if (res.destroyed || res.writableEnded) throw apiError('客户端已断开', 499);
    if (!res.write(value)) await once(res, 'drain');
  }
  function json(res, status, value) { if (!res.destroyed && !res.writableEnded) { res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8' }); res.end(JSON.stringify(value)); } }
  async function handle(req, res) {
    const pathname = new URL(req.url, 'http://localhost').pathname;
    if (req.method === 'GET' && pathname === '/health') return json(res, 200, { ok: true, service: 'xingchi-relay', port });
    if (cfg.localApiKey) {
      const got = Buffer.from(req.headers.authorization || ''), expected = Buffer.from('Bearer ' + cfg.localApiKey);
      if (got.length !== expected.length || !crypto.timingSafeEqual(got, expected)) return json(res, 401, { error: { message: '本地 API Key 无效', type: 'authentication_error' } });
    }
    if (req.method === 'GET' && pathname === '/v1/models') {
      const ids = new Set([cfg.defaultModel, ...cfg.models]);
      return json(res, 200, { object: 'list', data: Array.from(ids, id => ({ id, object: 'model', created: 0, owned_by: 'xingchi-relay' })) });
    }
    if (req.method === 'GET' && pathname === '/api/state') return json(res, 200, state());
    const native = pathname === '/v1/responses';
    if (req.method !== 'POST' || (!native && pathname !== '/v1/chat/completions')) return json(res, 404, { error: { message: 'not found', type: 'invalid_request_error' } });
    let body;
    try {
      const raw = await readAll(req, cfg.maxBodyBytes);
      try { body = JSON.parse(raw); } catch { throw apiError('invalid json', 400); }
      if (!body || typeof body !== 'object' || Array.isArray(body)) throw apiError('请求体必须为 JSON 对象', 400);
    } catch (e) { return json(res, e.message.includes('超过限制') ? 413 : e.status || 400, { error: { message: e.message, type: 'invalid_request_error' } }); }
    const rec = beginRecord(body, !!body.stream, native ? 'responses' : 'chat');
    const controller = new AbortController();
    const abort = () => { if (!res.writableEnded) controller.abort(); };
    res.once('close', abort);
    try {
      const payload = native ? { ...body, model: body.model || cfg.defaultModel, store: false } : toResponsesRequest(body, cfg);
      if (native && cfg.compact?.enabled !== false && canCompactPayload(payload)) {
        const original = payload.input;
        payload.input = compactHistory(original, cfg.compact?.keepTurns ?? 80);
        if (payload.input !== original) rec.compact = { turnsBefore: original.filter(isModelTurn).length, turnsAfter: payload.input.filter(isModelTurn).length, retries: 0 };
      }
      if (typeof cfg.resolveModel === 'function') {
        let model;
        try { model = await cfg.resolveModel(payload.model, false); } catch {}
        if (validModel(model)) payload.model = rec.actualModel = model;
      }
      // AiCode 的模型测试需要 JSON，但星驰的 Responses 通道要求流式请求。
      const aggregate = native && !payload.stream && up.origin === 'https://api.xingchiapi.com' && up.pathname === '/v1/responses';
      const upstream = await connect(aggregate ? { ...payload, stream: true } : payload, controller.signal, rec);
      payload.model = rec.actualModel;
      const sse = aggregate && /^text\/event-stream(?:\s*;|$)/i.test(upstream.headers['content-type'] || '');
      if (!payload.stream && !sse) {
        const raw = await readAll(upstream);
        let response; try { response = JSON.parse(raw); } catch { throw apiError('上游 JSON 无效'); }
        if (response.error || response.status === 'failed') throw apiError(response.error?.message || '上游生成失败');
        if (response.status === 'incomplete') throw apiError('上游生成未完成: ' + JSON.stringify(response.incomplete_details || {}));
        if (native && typeof cfg.resolveModel === 'function') response.model = payload.model;
        rec.usage = response.usage;
        if (native) { endRecord(rec, 200); return json(res, 200, response); }
        const texts = [], calls = [];
        for (const it of response.output || []) {
          if (it.type === 'message') for (const c of it.content || []) if (c.type === 'output_text') texts.push(c.text || '');
          if (it.type === 'function_call') calls.push({ id: it.call_id || it.id, type: 'function', function: { name: it.name, arguments: it.arguments || '{}' } });
        }
        rec.toolCount = calls.length;
        endRecord(rec, 200, { outChars: texts.join('').length });
        const message = { role: 'assistant', content: texts.join('') || (calls.length ? null : '') };
        if (calls.length) message.tool_calls = calls;
        return json(res, 200, { id: response.id || 'chatcmpl-' + rec.id, object: 'chat.completion', created: Math.floor(Date.now() / 1000), model: payload.model, choices: [{ index: 0, message, finish_reason: calls.length ? 'tool_calls' : 'stop' }], usage: { prompt_tokens: response.usage?.input_tokens || 0, completion_tokens: response.usage?.output_tokens || 0, total_tokens: response.usage?.total_tokens || 0 } });
      }
      const id = 'chatcmpl-' + rec.id, created = Math.floor(Date.now() / 1000), toolMap = new Map();
      let tools = 0, complete = false;
      const start = () => { if (!res.headersSent) res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8', 'Cache-Control': 'no-cache', 'X-Accel-Buffering': 'no' }); };
      const frame = async value => { start(); await write(res, 'data: ' + JSON.stringify(value) + '\n\n'); };
      const chunk = (delta, reason = null) => frame({ id, object: 'chat.completion.chunk', created, model: payload.model, choices: [{ index: 0, delta, finish_reason: reason }] });
      await consumeEvents(upstream, async ev => {
        if (complete) return;
        if (native && typeof cfg.resolveModel === 'function' && ev.response && typeof ev.response === 'object') ev.response.model = payload.model;
        if (ev.type === 'response.failed' || ev.type === 'error') {
          if (native && !aggregate) await frame(ev);
          throw apiError(ev.response?.error?.message || ev.error?.message || ev.message || '上游生成失败');
        }
        if (ev.type === 'response.incomplete') { if (native && !aggregate) await frame(ev); throw apiError('上游生成未完成: ' + JSON.stringify(ev.response?.incomplete_details || {})); }
        if (aggregate) {
          if (ev.type !== 'response.completed') return;
          const response = ev.response;
          if (response?.error) throw apiError(response.error.message || '上游生成失败');
          if (response?.status !== 'completed' || !Array.isArray(response.output)) throw apiError('上游 response.completed 缺少完整响应');
          rec.toolCount = response.output.filter(item => item.type === 'function_call').length;
          json(res, 200, response);
          complete = true;
          endRecord(rec, 200, { usage: response.usage });
          upstream.destroy();
          return;
        }
        if (native) { start(); await write(res, 'event: ' + ev.type + '\ndata: ' + JSON.stringify(ev) + '\n\n'); }
        else {
          if (!res.headersSent) await chunk({ role: 'assistant' });
          if (ev.type === 'response.output_item.added' && ev.item?.type === 'function_call') {
            const index = tools++;
            if (ev.item.id) toolMap.set(ev.item.id, index);
            if (ev.output_index != null) toolMap.set('output:' + ev.output_index, index);
            rec.toolCount = tools;
            await chunk({ tool_calls: [{ index, id: ev.item.call_id || ev.item.id, type: 'function', function: { name: ev.item.name || '', arguments: '' } }] });
          } else if (ev.type === 'response.function_call_arguments.delta') {
            const index = toolMap.get(ev.item_id) ?? toolMap.get('output:' + ev.output_index);
            if (index == null) throw apiError('工具参数缺少匹配的调用标识');
            await chunk({ tool_calls: [{ index, function: { arguments: ev.delta || '' } }] });
          } else if (ev.type === 'response.output_text.delta' && ev.delta) { rec.outChars = (rec.outChars || 0) + ev.delta.length; await chunk({ content: ev.delta }); }
          else if (['response.reasoning_summary_text.delta', 'response.reasoning_text.delta'].includes(ev.type) && ev.delta) await chunk({ reasoning_content: ev.delta });
        }
        if (ev.type === 'response.completed') {
          complete = true; rec.usage = ev.response?.usage || null;
          if (!native) {
            await chunk({}, tools ? 'tool_calls' : 'stop');
            if (body.stream_options?.include_usage && rec.usage) await frame({ id, object: 'chat.completion.chunk', created, model: payload.model, choices: [], usage: { prompt_tokens: rec.usage.input_tokens || 0, completion_tokens: rec.usage.output_tokens || 0, total_tokens: rec.usage.total_tokens || 0 } });
            await write(res, 'data: [DONE]\n\n');
          }
          endRecord(rec, 200); res.end();
          upstream.destroy();
        }
      }).catch(e => { if (!complete) throw e; });
      if (!complete) throw apiError('上游流提前结束，未收到 response.completed');
    } catch (e) {
      const status = controller.signal.aborted ? 499 : e.status || 502;
      endRecord(rec, status, { error: clean(e.message) });
      if (!res.destroyed && !res.writableEnded) {
        const error = { message: clean(e.message), type: 'upstream_error' };
        if (res.headersSent) { res.write('data: ' + JSON.stringify({ error }) + '\n\n'); res.end('data: [DONE]\n\n'); }
        else json(res, status, { error });
      }
    } finally { res.removeListener('close', abort); }
  }
  function state() { return { protocolRevision: '0.1.2', running: !!server?.listening, port, requestedPort, portFallback, localBaseUrl: port == null ? null : `http://127.0.0.1:${port}/v1`, stats: { ...stats }, records: records.map(r => ({ ...r })) }; }
  async function closeServer(s) {
    // Keep error handlers until close completes, then release every server listener.
    try {
      await new Promise(resolve => {
        s.close(resolve);
        for (const socket of sockets) socket.destroy();
        s.closeAllConnections?.();
        s.closeIdleConnections?.();
      });
    } finally { s.removeAllListeners(); }
  }
  function start() {
    if (stopPromise) return stopPromise.then(start);
    if (startPromise) return startPromise;
    if (server?.listening) return Promise.resolve(state());
    startPromise = (async () => {
      let candidatePort = requestedPort;
      portFallback = false;
      for (let attempt = 0; attempt < 20; attempt++) {
        const candidate = http.createServer((req, res) => { handle(req, res).catch(e => { if (!res.headersSent) json(res, 500, { error: { message: clean(e.message) } }); else res.destroy(); }); });
        candidate.keepAliveTimeout = 65000;
        candidate.headersTimeout = 66000;
        candidate.requestTimeout = 0;
        candidate.on('clientError', (_e, socket) => { try { socket.destroy(); } catch {} });
        candidate.on('connection', socket => { sockets.add(socket); socket.once('close', () => sockets.delete(socket)); });
        try {
          await new Promise((resolve, reject) => {
            candidate.once('error', reject);
            candidate.once('listening', resolve);
            // Promise executor also catches synchronous listen errors.
            candidate.listen(candidatePort, '127.0.0.1');
          });
          candidate.removeAllListeners('listening');
          candidate.removeAllListeners('error');
          server = candidate;
          port = candidate.address().port;
          portFallback = attempt > 0;
          return state();
        } catch (e) {
          await closeServer(candidate);
          if (e.code !== 'EADDRINUSE' || requestedPort === 0 || attempt === 19) throw e;
          candidatePort = Number(candidatePort) >= 65535 ? 19861 : Number(candidatePort) + 1;
        }
      }
    })().finally(() => { startPromise = null; });
    return startPromise;
  }
  function stop() {
    if (stopPromise) return stopPromise;
    stopPromise = (async () => {
      // Serialize stop with an in-flight bind, including its fallback attempts.
      if (startPromise) { try { await startPromise; } catch {} }
      for (const request of active) request.destroy(apiError('服务已停止', 499));
      const s = server; server = null; port = null; portFallback = false;
      if (s) await closeServer(s);
      return { running: false };
    })().finally(() => { stopPromise = null; });
    return stopPromise;
  }
  function clearStats() {
    if (records.some(r => !r.done)) throw apiError('请求进行中，请结束后清空', 409);
    Object.assign(stats, { total: 0, ok: 0, fail: 0, sumMs: 0, inTok: 0, outTok: 0 }); records.length = 0;
    return state();
  }
  return { start, stop, state, clearStats, setModelState({ models, defaultModel }) { cfg.models = models; cfg.defaultModel = defaultModel; } };
}
module.exports = { createRelay, forceCompact, compactHistory, toResponsesRequest };
