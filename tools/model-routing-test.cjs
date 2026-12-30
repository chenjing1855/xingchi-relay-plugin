'use strict';

const assert = require('node:assert/strict');
const http = require('node:http');
const https = require('node:https');
const { once } = require('node:events');
const { createRelay, toResponsesRequest } = require('../src/core.js');

const HOST = '127.0.0.1';
const LOCAL_KEY = 'fake-routing-local-key';
const UPSTREAM_KEY = 'fake-routing-upstream-key';
const ACTOR_KEY = 'fake-routing-actor-key';
const OFFICIAL = 'https://api.xingchiapi.com/v1/responses';
const routes = ['/v1/chat/completions', '/v1/responses'];
const tests = [];
const test = (name, run) => tests.push({ name, run });
const gate = () => {
  let resolve;
  const promise = new Promise(done => { resolve = done; });
  return { promise, resolve };
};
const activeCount = relay => relay.state().records.filter(rec => !rec.done).length;

function bodyFor(route, model, stream = false) {
  return route === routes[0]
    ? { ...(model == null ? {} : { model }), stream, messages: [{ role: 'user', content: [{ type: 'text', text: 'routing fixture' }] }], metadata: { fixture: 'routing' } }
    : { ...(model == null ? {} : { model }), stream, input: [{ role: 'user', content: 'routing fixture' }], metadata: { fixture: 'routing' } };
}

function completed(model) {
  return { id: 'resp_routing', object: 'response', status: 'completed', model,
    output: [{ id: 'msg_routing', type: 'message', role: 'assistant', content: [{ type: 'output_text', text: `ok:${model}` }] }],
    usage: { input_tokens: 2, output_tokens: 1, total_tokens: 3 } };
}

function event(res, value) { res.write(`data: ${JSON.stringify(value)}\n\n`); }

function success(res, payload, response = completed(payload.model)) {
  if (!payload.stream) {
    res.writeHead(200, { 'content-type': 'application/json' });
    return res.end(JSON.stringify(response));
  }
  res.writeHead(200, { 'content-type': 'text/event-stream' });
  event(res, { type: 'response.created', response: { ...response, status: 'in_progress', output: [] } });
  event(res, { type: 'response.reasoning_summary_text.delta', delta: 'fixture reasoning' });
  for (const [output_index, item] of response.output.entries()) {
    event(res, { type: 'response.output_item.added', output_index, item });
    if (item.type === 'message') {
      for (const part of item.content) event(res, { type: 'response.output_text.delta', output_index, delta: part.text });
    } else if (item.type === 'function_call') {
      event(res, { type: 'response.function_call_arguments.delta', item_id: item.id, output_index, delta: item.arguments });
    }
  }
  event(res, { type: 'response.completed', response });
  res.end();
}

function failure(res, status = 404, error = { code: 'model_not_found', message: 'fixture missing model' }) {
  res.writeHead(status, { 'content-type': 'application/json' });
  res.end(JSON.stringify({ error }));
}

function request(port, path, body, onChunk) {
  return new Promise((resolve, reject) => {
    const data = body === undefined ? null : Buffer.from(JSON.stringify(body));
    const req = http.request({ host: HOST, port, path, method: data ? 'POST' : 'GET', agent: false,
      headers: { authorization: 'Bearer ' + LOCAL_KEY, ...(data ? { 'content-type': 'application/json', 'content-length': data.length } : {}) },
      signal: AbortSignal.timeout(5000) }, res => {
      let text = '';
      res.setEncoding('utf8');
      res.on('data', chunk => { text += chunk; onChunk?.(chunk); });
      res.on('error', reject);
      res.on('aborted', () => reject(new Error('routing response aborted')));
      res.on('end', () => {
        let json;
        try { json = JSON.parse(text); } catch {}
        resolve({ status: res.statusCode, headers: res.headers, text, json });
      });
    });
    req.on('error', reject);
    req.end(data);
  });
}

async function bounded(promise) {
  let timer;
  try {
    return await Promise.race([promise, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error('routing fixture timed out')), 7000);
    })]);
  } finally { clearTimeout(timer); }
}

async function fixture(options, respond, run, official = false) {
  const seen = [], errors = [];
  const originalHttpsRequest = https.request;
  const upstream = http.createServer(async (req, res) => {
    try {
      assert.equal(req.method, 'POST');
      assert.equal(req.url, '/v1/responses');
      assert.equal(req.headers.authorization, 'Bearer ' + UPSTREAM_KEY);
      assert.equal(req.headers['x-openai-actor-authorization'], ACTOR_KEY);
      let raw = '';
      for await (const chunk of req) raw += chunk;
      const payload = JSON.parse(raw);
      assert.equal(req.headers.accept, payload.stream ? 'text/event-stream' : 'application/json');
      seen.push(payload);
      await respond(payload, res, seen.length);
    } catch (error) {
      errors.push(error);
      if (!res.headersSent) failure(res, 500, { message: 'mock contract failed' });
      else res.destroy();
    }
  });
  let relay;
  try {
    upstream.listen(0, HOST);
    await once(upstream, 'listening');
    const localUpstream = `http://${HOST}:${upstream.address().port}/v1/responses`;
    if (official) {
      // Exercise the origin-specific aggregation branch without DNS, TLS, or external traffic.
      https.request = (url, requestOptions) => {
        assert.equal(String(url), OFFICIAL);
        return http.request(localUpstream, requestOptions);
      };
    }
    relay = createRelay({ apiKey: UPSTREAM_KEY, localApiKey: LOCAL_KEY, actorAuthorization: ACTOR_KEY,
      defaultModel: 'default-old', retryCount: 0, requestTimeoutMs: 3000, compact: { enabled: false },
      ...options, port: 0, upstream: official ? OFFICIAL : localUpstream });
    const state = await relay.start();
    await bounded(run({ relay, port: state.port, seen }));
    assert.deepEqual(errors, [], 'upstream mock contract');
  } finally {
    try { if (relay) await relay.stop(); }
    finally {
      https.request = originalHttpsRequest;
      if (upstream.listening) await new Promise(resolve => {
        upstream.close(resolve);
        upstream.closeAllConnections?.();
      });
    }
  }
}

function frames(result) {
  return result.text.split(/\r?\n/).filter(line => line.startsWith('data: ') && line !== 'data: [DONE]')
    .map(line => JSON.parse(line.slice(6)));
}

function checkSuccess(result, route, stream, model) {
  assert.equal(result.status, 200, result.text);
  if (!stream) {
    assert.match(result.headers['content-type'], /^application\/json/);
    assert.equal(result.json.model, model);
    return;
  }
  assert.match(result.headers['content-type'], /^text\/event-stream/);
  const values = frames(result);
  const models = route === routes[0] ? values.map(value => value.model) : values.filter(value => value.response).map(value => value.response.model);
  assert.ok(models.length > 0, 'response/chunk models are present');
  assert.ok(models.every(value => value === model), JSON.stringify(models));
  if (route === routes[0]) assert.match(result.text, /data: \[DONE\]/);
  else assert.match(result.text, /event: response.completed/);
}

function checkRecord(relay, requested, actual, status, via) {
  const records = relay.state().records;
  assert.equal(records.length, 1);
  const rec = records[0];
  assert.equal(rec.model, requested);
  assert.equal(rec.actualModel, actual);
  assert.equal(rec.status, status);
  assert.equal(rec.done, true);
  if (via) assert.equal(rec.via, via);
  assert.equal(activeCount(relay), 0);
  return rec;
}

for (const route of routes) {
  const via = route === routes[0] ? 'chat' : 'responses';
  for (const stream of [false, true]) {
    for (const models of [['only-model'], ['model-a', 'model-b']]) {
      const singleton = models.length === 1;
      test(`${via} stream=${stream}: ${singleton ? 'sole corrects old model' : 'multiple preserve explicit model'}`, async () => {
        const calls = [];
        const original = bodyFor(route, singleton ? 'retired-model' : 'model-b', stream);
        const snapshot = JSON.stringify(original);
        const expected = singleton ? models[0] : original.model;
        await fixture({ models, async resolveModel(requested, refresh = false) {
          calls.push([requested, refresh]); return singleton ? models[0] : requested;
        } }, (payload, res) => success(res, payload), async ({ relay, port, seen }) => {
          const result = await request(port, route, original);
          checkSuccess(result, route, stream, expected);
          assert.deepEqual(calls, [[original.model, false]]);
          assert.equal(seen.length, 1);
          assert.equal(seen[0].model, expected);
          assert.equal(seen[0].stream, stream, 'ordinary Xingchi upstream preserves stream mode');
          assert.equal(seen[0].store, false);
          assert.deepEqual(seen[0].metadata, original.metadata);
          assert.deepEqual(seen[0].input, route === routes[0]
            ? [{ role: 'user', content: [{ type: 'input_text', text: 'routing fixture' }] }] : original.input);
          assert.equal(JSON.stringify(original), snapshot);
          checkRecord(relay, original.model, expected, 200, via);
        });
      });
    }

    for (const field of ['type', 'code']) {
      test(`${via} stream=${stream}: exact error.${field} refreshes once and exposes final model`, async () => {
        const calls = [];
        await fixture({ async resolveModel(requested, refresh = false) {
          calls.push([requested, refresh]); return refresh ? 'singleton-b' : 'singleton-a';
        } }, (payload, res, attempt) => attempt === 1
          ? failure(res, 404, { [field]: 'model_not_found', message: 'model rotated' })
          : success(res, payload, completed('stale-upstream-label')), async ({ relay, port, seen }) => {
          const result = await request(port, route, bodyFor(route, 'retired-model', stream));
          checkSuccess(result, route, stream, 'singleton-b');
          assert.deepEqual(seen.map(payload => payload.model), ['singleton-a', 'singleton-b']);
          assert.deepEqual(calls, [['retired-model', false], ['singleton-a', true]]);
          assert.deepEqual({ ...seen[0], model: 'singleton-b' }, seen[1], 'retry changes only model');
          assert.equal(seen[1].stream, stream);
          checkRecord(relay, 'retired-model', 'singleton-b', 200, via);
        });
      });
    }

    test(`${via} stream=${stream}: multiple models retain original model-not-found error`, async () => {
      const calls = [];
      await fixture({ models: ['model-a', 'model-b'], async resolveModel(requested, refresh = false) {
        calls.push([requested, refresh]); return requested;
      } }, (_payload, res) => failure(res), async ({ relay, port, seen }) => {
        const result = await request(port, route, bodyFor(route, 'model-b', stream));
        assert.equal(result.status, 404);
        assert.match(result.json.error.message, /fixture missing model/);
        assert.equal(seen.length, 1);
        assert.deepEqual(calls, [['model-b', false], ['model-b', true]]);
        checkRecord(relay, 'model-b', 'model-b', 404, via);
      });
    });

    for (const model of [undefined, 'explicit-model']) {
      test(`${via} stream=${stream}: absent resolver preserves ${model || 'default'} despite sole model list`, async () => {
        await fixture({ models: ['only-model'] }, (payload, res) => success(res, payload), async ({ relay, port, seen }) => {
          const expected = model || 'default-old';
          const result = await request(port, route, bodyFor(route, model, stream));
          checkSuccess(result, route, stream, expected);
          assert.equal(seen.length, 1);
          assert.equal(seen[0].model, expected);
          assert.equal(seen[0].stream, stream);
          checkRecord(relay, expected, expected, 200, via);
        });
      });
    }

    test(`${via} stream=${stream}: missing model reaches resolver as current default`, async () => {
      const calls = [];
      await fixture({ async resolveModel(requested, refresh = false) {
        calls.push([requested, refresh]); return 'only-model';
      } }, (payload, res) => success(res, payload), async ({ relay, port }) => {
        checkSuccess(await request(port, route, bodyFor(route, undefined, stream)), route, stream, 'only-model');
        assert.deepEqual(calls, [['default-old', false]]);
        checkRecord(relay, 'default-old', 'only-model', 200, via);
      });
    });

    for (const retryCount of [0, 2]) {
      test(`${via} stream=${stream}: model retry limit is one with retryCount=${retryCount}`, async () => {
        const calls = [];
        await fixture({ retryCount, async resolveModel(requested, refresh = false) {
          calls.push([requested, refresh]); return refresh ? 'new-model' : 'old-model';
        } }, (_payload, res, attempt) => failure(res, 404, { code: 'model_not_found', message: `attempt-${attempt}` }), async ({ relay, port, seen }) => {
          const result = await request(port, route, bodyFor(route, 'requested-model', stream));
          assert.equal(result.status, 404);
          assert.match(result.json.error.message, /attempt-2/);
          assert.deepEqual(seen.map(payload => payload.model), ['old-model', 'new-model']);
          assert.deepEqual(calls, [['requested-model', false], ['old-model', true]]);
          checkRecord(relay, 'requested-model', 'new-model', 404, via);
        });
      });
    }
  }

  test(`${via}: no resolver leaves model-not-found untouched`, async () => {
    await fixture({}, (_payload, res) => failure(res), async ({ relay, port, seen }) => {
      const result = await request(port, route, bodyFor(route, 'missing'));
      assert.equal(result.status, 404);
      assert.equal(seen.length, 1);
      checkRecord(relay, 'missing', 'missing', 404, via);
    });
  });

  test(`${via}: existing model and stream input acceptance is unchanged`, async () => {
    await fixture({}, (payload, res) => success(res, payload), async ({ relay, port, seen }) => {
      const result = await request(port, route, { ...bodyFor(route, 'legacy model'), stream: 'true' });
      checkSuccess(result, route, true, 'legacy model');
      assert.equal(seen[0].model, 'legacy model');
      assert.equal(seen[0].stream, route === routes[0] ? true : 'true');
      checkRecord(relay, 'legacy model', 'legacy model', 200, via);
    });
  });

  for (const status of [401, 403, 429, 500, 502, 503]) {
    test(`${via}: HTTP${status} with model_not_found never forces refresh`, async () => {
      const calls = [];
      await fixture({ async resolveModel(requested, refresh = false) {
        calls.push([requested, refresh]); return requested;
      } }, (_payload, res) => failure(res, status), async ({ relay, port, seen }) => {
        const result = await request(port, route, bodyFor(route, 'old-model', true));
        assert.equal(result.status, status);
        assert.equal(seen.length, 1);
        assert.deepEqual(calls, [['old-model', false]]);
        checkRecord(relay, 'old-model', 'old-model', status, via);
      });
    });
  }

  for (const type of ['error', 'response.failed']) {
    test(`${via}: ${type} model_not_found after SSE begins never refreshes`, async () => {
      const calls = [], arrived = gate(), release = gate();
      await fixture({ async resolveModel(requested, refresh = false) {
        calls.push([requested, refresh]); return requested;
      } }, async (_payload, res) => {
        res.writeHead(200, { 'content-type': 'text/event-stream' });
        event(res, { type: 'response.output_text.delta', delta: 'first token' });
        await release.promise;
        event(res, { type, code: 'model_not_found', message: 'stream model missing',
          response: { error: { code: 'model_not_found', message: 'stream model missing' } } });
        res.end();
      }, async ({ relay, port, seen }) => {
        const pending = request(port, route, bodyFor(route, 'old-model', true), () => arrived.resolve());
        try {
          await bounded(arrived.promise);
          assert.equal(activeCount(relay), 1);
        } finally { release.resolve(); }
        const result = await pending;
        assert.equal(result.status, 200);
        assert.match(result.text, /first token/);
        assert.match(result.text, /stream model missing/);
        assert.equal(seen.length, 1);
        assert.deepEqual(calls, [['old-model', false]]);
        checkRecord(relay, 'old-model', 'old-model', 502, via);
      });
    });
  }
}

for (const error of [
  { message: 'model_not_found' },
  { code: 'not_found', message: 'model_not_found' },
  { type: 'invalid_request_error', message: 'model_not_found' },
  { code: 'MODEL_NOT_FOUND' },
  { type: 'model_not_found_extra' },
  { code: { value: 'model_not_found' } },
  { type: ['model_not_found'] }
]) {
  test(`HTTP404 nonmatching JSON never refreshes: ${JSON.stringify(error)}`, async () => {
    const calls = [];
    await fixture({ async resolveModel(requested, refresh = false) {
      calls.push([requested, refresh]); return requested;
    } }, (_payload, res) => failure(res, 404, error), async ({ port, seen }) => {
      assert.equal((await request(port, routes[0], bodyFor(routes[0], 'old-model'))).status, 404);
      assert.equal(seen.length, 1);
      assert.deepEqual(calls, [['old-model', false]]);
    });
  });
}

for (const text of ['model_not_found', '{"error":', '{"code":"model_not_found"}', 'null', '[{"error":{"code":"model_not_found"}}]']) {
  test(`HTTP404 plain/malformed/non-error JSON never refreshes: ${text}`, async () => {
    const calls = [];
    await fixture({ async resolveModel(requested, refresh = false) {
      calls.push([requested, refresh]); return requested;
    } }, (_payload, res) => { res.writeHead(404); res.end(text); }, async ({ port, seen }) => {
      assert.equal((await request(port, routes[1], bodyFor(routes[1], 'old-model'))).status, 404);
      assert.equal(seen.length, 1);
      assert.deepEqual(calls, [['old-model', false]]);
    });
  });
}

for (const value of [undefined, null, '', 'bad model', 'x'.repeat(201), {}, [], 7, '模型', '\nmodel', 'throw']) {
  test(`initial resolver ${JSON.stringify(value)} preserves original model`, async () => {
    const calls = [];
    await fixture({ async resolveModel(requested, refresh = false) {
      calls.push([requested, refresh]);
      if (value === 'throw') throw new Error('discovery unavailable');
      return value;
    } }, (payload, res) => success(res, payload), async ({ relay, port, seen }) => {
      for (const route of routes) {
        const result = await request(port, route, bodyFor(route, 'original-model'));
        checkSuccess(result, route, false, 'original-model');
      }
      assert.deepEqual(seen.map(payload => payload.model), ['original-model', 'original-model']);
      assert.deepEqual(calls, [['original-model', false], ['original-model', false]]);
      assert.ok(relay.state().records.every(rec => rec.model === 'original-model' && rec.actualModel === 'original-model' && rec.status === 200));
    });
  });
}

for (const value of [undefined, null, '', 'bad model', 'x'.repeat(201), {}, 7, 'old-model', 'throw']) {
  test(`refresh resolver ${JSON.stringify(value)} retains original HTTP404 without replay`, async () => {
    const calls = [];
    await fixture({ async resolveModel(requested, refresh = false) {
      calls.push([requested, refresh]);
      if (!refresh) return requested;
      if (value === 'throw') throw new Error('force discovery unavailable');
      return value;
    } }, (_payload, res) => failure(res), async ({ relay, port, seen }) => {
      const result = await request(port, routes[1], bodyFor(routes[1], 'old-model'));
      assert.equal(result.status, 404);
      assert.match(result.json.error.message, /fixture missing model/);
      assert.ok(!result.text.includes('discovery unavailable'));
      assert.equal(seen.length, 1);
      assert.deepEqual(calls, [['old-model', false], ['old-model', true]]);
      checkRecord(relay, 'old-model', 'old-model', 404);
    });
  });
}

for (const model of ['a', 'x'.repeat(200), 'org/model.v1:beta_2@2026+fast~test-model']) {
  test(`resolver accepts strict model name: ${model}`, async () => {
    await fixture({ resolveModel: () => model }, (payload, res) => success(res, payload), async ({ relay, port, seen }) => {
      checkSuccess(await request(port, routes[1], bodyFor(routes[1], 'old-model')), routes[1], false, model);
      assert.equal(seen[0].model, model);
      checkRecord(relay, 'old-model', model, 200);
    });
  });
}

test('without resolver native response models remain upstream-owned', async () => {
  await fixture({}, (payload, res) => success(res, payload, completed('upstream-label')), async ({ relay, port }) => {
    for (const stream of [false, true]) {
      checkSuccess(await request(port, routes[1], bodyFor(routes[1], 'requested-model', stream)), routes[1], stream, 'upstream-label');
    }
    assert.ok(relay.state().records.every(rec => rec.model === 'requested-model' && rec.actualModel === 'requested-model'));
  });
});

test('a rejected initial resolver does not add input validation', async () => {
  await fixture({ resolveModel: () => undefined }, (payload, res) => success(res, payload), async ({ relay, port }) => {
    const result = await request(port, routes[0], bodyFor(routes[0], 'legacy model'));
    checkSuccess(result, routes[0], false, 'legacy model');
    checkRecord(relay, 'legacy model', 'legacy model', 200);
  });
});

for (const stream of [false, true]) {
  test(`Chat stream=${stream}: tool calls and usage survive model resolution`, async () => {
    await fixture({ resolveModel: () => 'actual-model' }, (payload, res) => {
      const response = completed(payload.model);
      response.output.push({ type: 'function_call', id: 'fc_fixture', call_id: 'call_fixture', name: 'lookup', arguments: '{"id":7}' });
      success(res, payload, response);
    }, async ({ relay, port }) => {
      const body = bodyFor(routes[0], 'requested-model', stream);
      body.stream_options = { include_usage: true };
      body.tools = [{ type: 'function', function: { name: 'lookup', parameters: { type: 'object' } } }];
      const result = await request(port, routes[0], body);
      checkSuccess(result, routes[0], stream, 'actual-model');
      if (stream) {
        const values = frames(result);
        assert.ok(values.some(value => value.choices?.[0]?.finish_reason === 'tool_calls'));
        assert.ok(values.some(value => value.choices?.[0]?.delta?.reasoning_content === 'fixture reasoning'));
        const calls = values.flatMap(value => value.choices?.[0]?.delta?.tool_calls || []);
        assert.equal(calls.find(call => call.id)?.id, 'call_fixture');
        assert.equal(calls.map(call => call.function?.arguments || '').join(''), '{"id":7}');
        assert.deepEqual(values.find(value => value.usage)?.usage, { prompt_tokens: 2, completion_tokens: 1, total_tokens: 3 });
      } else {
        const choice = result.json.choices[0];
        assert.equal(choice.finish_reason, 'tool_calls');
        assert.equal(choice.message.content, 'ok:actual-model');
        assert.deepEqual(choice.message.tool_calls, [{ id: 'call_fixture', type: 'function', function: { name: 'lookup', arguments: '{"id":7}' } }]);
        assert.deepEqual(result.json.usage, { prompt_tokens: 2, completion_tokens: 1, total_tokens: 3 });
      }
      assert.equal(checkRecord(relay, 'requested-model', 'actual-model', 200).toolCount, 1);
    });
  });
}

for (const status of [429, 503]) {
  test(`existing HTTP${status} retry is preserved without forcing model discovery`, async () => {
    const calls = [];
    await fixture({ retryCount: 1, async resolveModel(requested, refresh = false) {
      calls.push([requested, refresh]); return requested;
    } }, (payload, res, attempt) => attempt === 1 ? failure(res, status) : success(res, payload), async ({ relay, port, seen }) => {
      checkSuccess(await request(port, routes[1], bodyFor(routes[1], 'chosen-model')), routes[1], false, 'chosen-model');
      assert.deepEqual(calls, [['chosen-model', false]]);
      assert.equal(seen.length, 2);
      assert.deepEqual(seen[0], seen[1]);
      checkRecord(relay, 'chosen-model', 'chosen-model', 200);
    });
  });
}

for (const withResolver of [false, true]) {
  test(`official-origin native aggregation and Chat JSON behavior survive; resolver=${withResolver}`, async () => {
    const calls = [];
    await fixture(withResolver ? { async resolveModel(requested, refresh = false) {
      calls.push([requested, refresh]); return refresh ? 'new-model' : 'old-model';
    } } : {}, (payload, res, attempt) => withResolver && attempt === 1 ? failure(res) : success(res, payload), async ({ relay, port, seen }) => {
      const result = await request(port, routes[1], bodyFor(routes[1], 'requested-model'));
      checkSuccess(result, routes[1], false, withResolver ? 'new-model' : 'requested-model');
      assert.ok(seen.every(payload => payload.stream === true), 'only native official-origin JSON is aggregated from SSE');
      if (withResolver) {
        assert.deepEqual(seen.map(payload => payload.model), ['old-model', 'new-model']);
        assert.deepEqual(calls, [['requested-model', false], ['old-model', true]]);
      } else assert.equal(seen.length, 1);
      checkRecord(relay, 'requested-model', withResolver ? 'new-model' : 'requested-model', 200);
      const chat = await request(port, routes[0], bodyFor(routes[0], 'chat-model'));
      checkSuccess(chat, routes[0], false, withResolver ? 'old-model' : 'chat-model');
      assert.equal(seen.at(-1).stream, false, 'official origin does not force Chat into SSE');
    }, true);
  });
}

test('history-fold retry and model refresh share the final per-request model', async () => {
  const calls = [];
  await fixture({ compact: { enabled: true, keepTurns: 99 }, async resolveModel(requested, refresh = false) {
    calls.push([requested, refresh]); return refresh ? 'new-model' : 'old-model';
  } }, (payload, res, attempt) => {
    if (attempt === 1) return failure(res, 400, { code: 'session_turn_limit_exceeded', message: 'session turn limit' });
    if (attempt === 2) return failure(res);
    success(res, payload);
  }, async ({ relay, port, seen }) => {
    const body = bodyFor(routes[1], 'requested-model');
    body.input = Array.from({ length: 90 }, (_, i) => ({ role: i % 2 ? 'assistant' : 'user', content: `history-${i}` }));
    const snapshot = JSON.stringify(body);
    checkSuccess(await request(port, routes[1], body), routes[1], false, 'new-model');
    assert.deepEqual(seen.map(payload => payload.model), ['old-model', 'old-model', 'new-model']);
    assert.ok(seen[1].input.length < seen[0].input.length);
    assert.deepEqual({ ...seen[1], model: 'new-model' }, seen[2]);
    assert.deepEqual(calls, [['requested-model', false], ['old-model', true]]);
    assert.equal(JSON.stringify(body), snapshot);
    assert.equal(checkRecord(relay, 'requested-model', 'new-model', 200).compact.retries, 1);
  });
});

test('models endpoint merges default/list with stable deduplication and retains other interfaces', async () => {
  await fixture({ models: ['model-a', 'default-old', 'model-a', 'model-b'] }, (payload, res) => success(res, payload), async ({ relay, port }) => {
    const models = await request(port, '/v1/models');
    assert.equal(models.status, 200);
    assert.deepEqual(models.json, { object: 'list', data: ['default-old', 'model-a', 'model-b'].map(id => ({ id, object: 'model', created: 0, owned_by: 'xingchi-relay' })) });
    assert.equal((await request(port, '/health')).json.service, 'xingchi-relay');
    assert.equal((await request(port, '/api/state')).json.protocolRevision, '0.1.2');
    assert.equal((await request(port, '/unknown')).status, 404);
    relay.setModelState({ models: [], defaultModel: 'default-new' });
    assert.deepEqual((await request(port, '/v1/models')).json.data.map(model => model.id), ['default-new']);
    checkSuccess(await request(port, routes[0], bodyFor(routes[0])), routes[0], false, 'default-new');
    relay.clearStats();
    assert.deepEqual(relay.state().records, []);
    assert.equal(relay.state().stats.total, 0);
  });
});

for (const stream of [false, true]) {
  test(`setModelState updates defaults/list without restarting or interrupting stream=${stream}`, async () => {
    const entered = gate(), arrived = gate(), release = gate();
    await fixture({}, async (payload, res) => {
      if (payload.model !== 'default-old') return success(res, payload);
      if (stream) {
        res.writeHead(200, { 'content-type': 'text/event-stream' });
        event(res, { type: 'response.created', response: { model: payload.model, status: 'in_progress' } });
        event(res, { type: 'response.output_text.delta', delta: 'first token' });
      }
      entered.resolve();
      await release.promise;
      if (stream) { event(res, { type: 'response.completed', response: completed(payload.model) }); res.end(); }
      else success(res, payload);
    }, async ({ relay, port, seen }) => {
      const pending = request(port, routes[1], bodyFor(routes[1], undefined, stream), () => arrived.resolve());
      try {
        await bounded(stream ? arrived.promise : entered.promise);
        const before = relay.state();
        assert.equal(activeCount(relay), 1);
        relay.setModelState({ models: ['other-model', 'default-new', 'other-model'], defaultModel: 'default-new' });
        const after = relay.state();
        assert.equal(after.running, true);
        assert.equal(after.port, port);
        assert.equal(after.requestedPort, 0);
        assert.equal(after.portFallback, false);
        assert.equal(after.stats.started, before.stats.started);
        assert.deepEqual(after.records, before.records);
        assert.equal((await request(port, '/health')).status, 200);
        assert.deepEqual((await request(port, '/v1/models')).json.data.map(model => model.id), ['default-new', 'other-model']);
        checkSuccess(await request(port, routes[0], bodyFor(routes[0])), routes[0], false, 'default-new');
        assert.equal(activeCount(relay), 1);
      } finally { release.resolve(); }
      checkSuccess(await pending, routes[1], stream, 'default-old');
      assert.deepEqual(seen.map(payload => payload.model), ['default-old', 'default-new']);
      assert.deepEqual(relay.state().records.map(rec => [rec.model, rec.actualModel, rec.status]),
        [['default-new', 'default-new', 200], ['default-old', 'default-old', 200]]);
      assert.equal(activeCount(relay), 0);
      assert.equal(relay.state().stats.ok, 2);
      assert.equal(relay.state().port, port);
    });
  });
}

test('concurrent resolver, refresh, and state updates keep requests independent', async () => {
  const firstEntered = gate(), firstRelease = gate(), secondEntered = gate(), secondRelease = gate();
  const calls = [];
  await fixture({ async resolveModel(requested, refresh = false) {
    calls.push([requested, refresh]);
    if (refresh) return 'actual-first-b';
    if (requested === 'first') { firstEntered.resolve(); await firstRelease.promise; return 'actual-first-a'; }
    return 'actual-second';
  } }, async (payload, res) => {
    if (payload.model === 'actual-first-a') return failure(res);
    if (payload.model === 'actual-second') { secondEntered.resolve(); await secondRelease.promise; }
    success(res, payload);
  }, async ({ relay, port, seen }) => {
    const first = request(port, routes[0], bodyFor(routes[0], 'first'));
    let second;
    try {
      await bounded(firstEntered.promise);
      second = request(port, routes[1], bodyFor(routes[1], 'second'));
      await bounded(secondEntered.promise);
      assert.equal(activeCount(relay), 2);
      relay.setModelState({ models: ['new-default'], defaultModel: 'new-default' });
      firstRelease.resolve();
      checkSuccess(await first, routes[0], false, 'actual-first-b');
      const inFlight = relay.state().records.find(rec => rec.model === 'second');
      assert.equal(inFlight.actualModel, 'actual-second');
      assert.equal(inFlight.done, false);
      assert.equal(activeCount(relay), 1);
    } finally { firstRelease.resolve(); secondRelease.resolve(); }
    checkSuccess(await second, routes[1], false, 'actual-second');
    assert.deepEqual(seen.map(payload => payload.model), ['actual-second', 'actual-first-a', 'actual-first-b']);
    assert.deepEqual(calls, [['first', false], ['second', false], ['actual-first-a', true]]);
    const records = relay.state().records;
    assert.equal(new Set(records.map(rec => rec.id)).size, 2);
    assert.deepEqual(records.map(rec => [rec.model, rec.actualModel, rec.status, rec.done]),
      [['second', 'actual-second', 200, true], ['first', 'actual-first-b', 200, true]]);
    assert.equal(activeCount(relay), 0);
    assert.equal(relay.state().stats.ok, 2);
  });
});

test('Chat conversion leaves frozen caller input intact', () => {
  const body = bodyFor(routes[0], 'requested-model');
  Object.freeze(body.messages[0].content[0]);
  Object.freeze(body.messages[0].content);
  Object.freeze(body.messages[0]);
  Object.freeze(body.messages);
  Object.freeze(body.metadata);
  Object.freeze(body);
  const before = JSON.stringify(body);
  const payload = toResponsesRequest(body, { compact: { enabled: false } });
  payload.model = 'chosen-model';
  assert.equal(JSON.stringify(body), before);
  assert.equal(body.model, 'requested-model');
});

(async () => {
  let passed = 0;
  for (const { name, run } of tests) {
    try { await run(); passed++; console.log(`PASS ${name}`); }
    catch (error) { console.error(`FAIL ${name}\n${error.stack || error}`); process.exitCode = 1; }
  }
  console.log(`model-routing: ${passed}/${tests.length} passed`);
})().catch(error => { console.error(error); process.exitCode = 1; });
