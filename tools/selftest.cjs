"use strict";

const assert = require("node:assert/strict");
const http = require("node:http");
const { createRelay, forceCompact, toResponsesRequest, compactHistory } = require("../src/core.js");

const LOCAL_KEY = "test-local-key";
const tests = [];
const test = (name, run) => tests.push({ name, run });
const delay = ms => new Promise(resolve => setTimeout(resolve, ms));

function listen(server, port = 0) {
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, "127.0.0.1", () => {
      server.removeListener("error", reject);
      resolve(server.address().port);
    });
  });
}

async function close(server) {
  if (!server.listening) return;
  await new Promise((resolve, reject) => {
    server.close(error => error ? reject(error) : resolve());
    if (server.closeAllConnections) server.closeAllConnections();
  });
}

function request(port, path, body, options = {}) {
  return new Promise((resolve, reject) => {
    const headers = { connection: "close", ...options.headers };
    if (options.auth !== false) headers.authorization = `Bearer ${options.key || LOCAL_KEY}`;
    const payload = body === undefined ? null
      : options.raw ? Buffer.from(body) : Buffer.from(JSON.stringify(body));
    if (payload) {
      headers["content-type"] = "application/json";
      headers["content-length"] = payload.length;
    }
    const req = http.request({
      host: "127.0.0.1", port, path,
      method: options.method || (payload ? "POST" : "GET"), headers
    }, res => {
      const chunks = [];
      res.on("data", chunk => chunks.push(chunk));
      res.on("error", reject);
      res.on("aborted", () => reject(new Error("Relay response aborted")));
      res.on("end", () => resolve({
        status: res.statusCode, headers: res.headers,
        text: Buffer.concat(chunks).toString("utf8")
      }));
    });
    req.setTimeout(6000, () => req.destroy(new Error(`HTTP timeout: ${path}`)));
    req.on("error", reject);
    req.end(payload);
  });
}

function jsonResponse(res, body, status = 200) {
  res.writeHead(status, { "content-type": "application/json" });
  res.end(JSON.stringify(body));
}

function message(text = "hello") {
  return {
    id: "msg_test", type: "message", role: "assistant", status: "completed",
    content: [{ type: "output_text", text, annotations: [] }]
  };
}

function call(id = "call_next", name = "lookup", args = '{"id":7}') {
  return { type: "function_call", id: `fc_${id}`, call_id: id, name, arguments: args, status: "completed" };
}

function completed(output = [message()], overrides = {}) {
  return {
    id: "resp_test", object: "response", created_at: 1700000000,
    status: "completed", model: "test-model", output,
    usage: { input_tokens: 11, output_tokens: 7, total_tokens: 18 }, ...overrides
  };
}

function eventsFor(response) {
  const events = [{ type: "response.created", response: { ...response, status: "in_progress", output: [] } }];
  response.output.forEach((item, output_index) => {
    const initial = item.type === "function_call" ? { ...item, arguments: "", status: "in_progress" }
      : { ...item, content: [], status: "in_progress" };
    events.push({ type: "response.output_item.added", output_index, item: initial });
    if (item.type === "message") {
      item.content.forEach((part, content_index) => {
        events.push({ type: "response.content_part.added", item_id: item.id, output_index, content_index,
          part: { type: "output_text", text: "", annotations: [] } });
        events.push({ type: "response.output_text.delta", item_id: item.id, output_index, content_index, delta: part.text });
        events.push({ type: "response.output_text.done", item_id: item.id, output_index, content_index, text: part.text });
        events.push({ type: "response.content_part.done", item_id: item.id, output_index, content_index, part });
      });
    } else if (item.type === "function_call") {
      events.push({ type: "response.function_call_arguments.delta", item_id: item.id, output_index, delta: item.arguments });
      events.push({ type: "response.function_call_arguments.done", item_id: item.id, output_index, arguments: item.arguments });
    }
    events.push({ type: "response.output_item.done", output_index, item });
  });
  events.push({ type: "response.completed", response });
  return events;
}

function encodeEvents(events) {
  return events.map((event, sequence_number) =>
    `event: ${event.type}\ndata: ${JSON.stringify({ ...event, sequence_number })}\n\n`).join("");
}

async function sendEvents(res, events, splitUtf8 = false) {
  res.writeHead(200, { "content-type": "text/event-stream; charset=utf-8", "cache-control": "no-cache" });
  const bytes = Buffer.from(encodeEvents(events));
  if (!splitUtf8) return res.end(bytes);
  let start = 0;
  for (let i = 0; i < bytes.length; i++) {
    if (bytes[i] < 128) continue;
    if (i > start) res.write(bytes.subarray(start, i));
    res.write(bytes.subarray(i, i + 1));
    start = i + 1;
    await delay(2);
  }
  res.end(bytes.subarray(start));
}

function respond(res, body, response) {
  return body.stream === true ? sendEvents(res, eventsFor(response)) : jsonResponse(res, response);
}

function parseSse(result) {
  assert.equal(result.status, 200, result.text);
  assert.match(result.headers["content-type"] || "", /text\/event-stream/i);
  return result.text.split(/\r?\n\r?\n/).flatMap(frame => {
    const data = frame.split(/\r?\n/).filter(line => line.startsWith("data:"))
      .map(line => line.slice(5).trimStart()).join("\n");
    return data ? [data === "[DONE]" ? data : JSON.parse(data)] : [];
  });
}

async function fixture(handler, run, overrides = {}) {
  const seen = [];
  const faults = [];
  const mock = http.createServer((req, res) => {
    Promise.resolve().then(async () => {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      const text = Buffer.concat(chunks).toString("utf8");
      const body = text ? JSON.parse(text) : undefined;
      seen.push({ path: req.url, method: req.method, headers: req.headers, body });
      assert.equal(req.url, "/v1/responses");
      assert.equal(req.method, "POST");
      assert.equal(req.headers.authorization, "Bearer test-upstream-key");
      assert.equal(req.headers["user-agent"], "codex_cli_rs/0.169.0");
      assert.equal(req.headers.originator, "codex_cli_rs");
      assert.equal(req.headers["x-openai-actor-authorization"], "test-actor");
      await handler({ req, res, body, seen });
    }).catch(error => {
      faults.push(error);
      if (!res.headersSent) jsonResponse(res, { error: { message: error.message } }, 500);
      else res.end();
    });
  });
  let relay;
  try {
    const mockPort = await listen(mock);
    relay = createRelay({
      upstream: `http://127.0.0.1:${mockPort}/v1/responses`,
      apiKey: "test-upstream-key", actorAuthorization: "test-actor",
      profile: "codex", defaultModel: "test-model", port: 0,
      compact: { enabled: true, keepTurns: 80 }, retryCount: 0,
      requestTimeoutMs: 2000, localApiKey: LOCAL_KEY, ...overrides
    });
    const started = await relay.start();
    assert.ok(Number.isInteger(started.port) && started.port > 0, "port:0 must return the allocated port");
    assert.match(started.localBaseUrl, new RegExp(`:${started.port}(?:/|$)`));
    await run({ relay, port: started.port, seen, mockPort });
    assert.equal(faults.length, 0, faults.map(error => error.stack).join("\n"));
  } finally {
    try {
      if (relay) await relay.stop();
    } finally {
      await close(mock);
    }
  }
}

function chat(stream = false, extra = {}) {
  return { messages: [{ role: "user", content: "hello" }], stream, ...extra };
}

async function stateAfter(relay, predicate) {
  let state;
  for (let i = 0; i < 50; i++) {
    state = await relay.state();
    if (predicate(state)) return state;
    await delay(10);
  }
  assert.fail(`State did not settle: ${JSON.stringify(state)}`);
}

function assertFailed(state) {
  assert.equal(state.stats.total, 1);
  assert.equal(state.stats.ok, 0);
  assert.equal(state.stats.fail, 1);
  assert.equal(state.records.length, 1);
  assert.equal(state.records[0].status, 502);
  assert.equal(typeof state.records[0].error, "string");
  assert.ok(state.records[0].error.length > 0);
}

function assertStreamError(frames) {
  const errors = frames.filter(frame => frame !== "[DONE]" && frame.error);
  assert.equal(errors.length, 1, JSON.stringify(frames));
  assert.equal(typeof errors[0].error.message, "string");
  assert.ok(errors[0].error.message.length > 0);
  assert.equal(typeof errors[0].error.type, "string");
  assert.equal(frames.filter(frame => frame === "[DONE]").length, 1);
  const finishes = frames.flatMap(frame => frame.choices || []).filter(choice => choice.finish_reason != null);
  assert.equal(finishes.length, 0, "A failed stream must not emit a successful finish_reason");
}

test("exports and non-stream chat conversion, tool history and output", async () => {
  for (const value of [createRelay, forceCompact, toResponsesRequest, compactHistory]) assert.equal(typeof value, "function");
  const response = completed([message("工具结果已收到"), call()]);
  await fixture(({ res, body }) => respond(res, body, response), async ({ port, relay, seen }) => {
    const result = await request(port, "/v1/chat/completions", chat(false, {
      messages: [
        { role: "system", content: "Be exact" },
        { role: "user", content: "run lookup" },
        { role: "assistant", content: null, tool_calls: [
          { id: "call_old", type: "function", function: { name: "lookup", arguments: '{"id":3}' } }
        ] },
        { role: "tool", tool_call_id: "call_old", content: "OLD_TOOL_RESULT" },
        { role: "user", content: "next" }
      ],
      tools: [{ type: "function", function: { name: "lookup", description: "look up id",
        parameters: { type: "object", properties: { id: { type: "integer" } } } } }],
      tool_choice: "auto"
    }));
    assert.equal(result.status, 200, result.text);
    const body = JSON.parse(result.text);
    assert.equal(body.object, "chat.completion");
    assert.equal(body.choices[0].message.role, "assistant");
    assert.equal(body.choices[0].message.content, "工具结果已收到");
    assert.equal(body.choices[0].finish_reason, "tool_calls");
    assert.deepEqual(body.choices[0].message.tool_calls.map(item => ({
      id: item.id, type: item.type, function: item.function
    })), [{ id: "call_next", type: "function", function: { name: "lookup", arguments: '{"id":7}' } }]);
    assert.equal(body.usage.prompt_tokens, 11);
    assert.equal(body.usage.completion_tokens, 7);
    assert.equal(body.usage.total_tokens, 18);
    assert.equal(seen.length, 1);
    const upstream = seen[0].body;
    assert.equal(upstream.model, "test-model");
    assert.ok(Array.isArray(upstream.input));
    assert.ok(upstream.input.some(item => item.type === "function_call" && item.call_id === "call_old" && item.name === "lookup"));
    assert.ok(upstream.input.some(item => item.type === "function_call_output" && item.call_id === "call_old" && item.output === "OLD_TOOL_RESULT"));
    assert.equal(upstream.tools[0].name, "lookup");
    assert.equal(upstream.tools[0].type, "function");
    assert.equal(upstream.tools[0].parameters.properties.id.type, "integer");
    const state = await stateAfter(relay, value => value.stats.total === 1);
    assert.equal(state.stats.ok, 1);
    assert.equal(state.stats.fail, 0);
    assert.equal(state.stats.inTok, 11);
    assert.equal(state.stats.outTok, 7);
    assert.equal(state.records.length, 1);
    await relay.clearStats();
    const cleared = await relay.state();
    for (const key of ["total", "ok", "fail", "inTok", "outTok", "sumMs"]) assert.equal(cleared.stats[key], 0, key);
    assert.equal(cleared.records.length, 0);
  });
});

test("streaming parallel tools keep independent stable indexes and arguments", async () => {
  const a = call("call_A", "weather", '{"city":"杭州"}');
  const b = call("call_B", "units", '{"unit":"c"}');
  const response = completed([message("working"), a, b]);
  const events = eventsFor(completed([message("working")])).filter(event => event.type !== "response.completed");
  events.push(
    { type: "response.output_item.added", output_index: 1, item: { ...a, arguments: "", status: "in_progress" } },
    { type: "response.output_item.added", output_index: 2, item: { ...b, arguments: "", status: "in_progress" } },
    { type: "response.function_call_arguments.delta", output_index: 1, item_id: a.id, delta: '{"city":' },
    { type: "response.function_call_arguments.delta", output_index: 2, item_id: b.id, delta: '{"unit":' },
    { type: "response.function_call_arguments.delta", output_index: 1, item_id: a.id, delta: '"杭州"}' },
    { type: "response.function_call_arguments.delta", output_index: 2, item_id: b.id, delta: '"c"}' },
    { type: "response.function_call_arguments.done", output_index: 2, item_id: b.id, arguments: b.arguments },
    { type: "response.output_item.done", output_index: 2, item: b },
    { type: "response.function_call_arguments.done", output_index: 1, item_id: a.id, arguments: a.arguments },
    { type: "response.output_item.done", output_index: 1, item: a },
    { type: "response.completed", response }
  );
  await fixture(({ res }) => sendEvents(res, events), async ({ port, relay }) => {
    const frames = parseSse(await request(port, "/v1/chat/completions", chat(true, { stream_options: { include_usage: true } })));
    const tools = new Map();
    for (const frame of frames) {
      if (frame === "[DONE]") continue;
      assert.equal(frame.error, undefined);
      for (const choice of frame.choices || []) {
        for (const piece of choice.delta?.tool_calls || []) {
          assert.ok(Number.isInteger(piece.index) && piece.index >= 0);
          const tool = tools.get(piece.index) || { id: "", name: "", arguments: "" };
          if (piece.id) {
            assert.ok(!tool.id || tool.id === piece.id, "A tool index changed call_id");
            tool.id = piece.id;
          }
          if (piece.function?.name) {
            assert.ok(!tool.name || tool.name === piece.function.name, "A tool index changed function name");
            tool.name = piece.function.name;
          }
          tool.arguments += piece.function?.arguments || "";
          tools.set(piece.index, tool);
        }
      }
    }
    assert.deepEqual([...tools.keys()].sort(), [0, 1]);
    assert.deepEqual([...tools.values()].sort((x, y) => x.id.localeCompare(y.id)), [
      { id: "call_A", name: "weather", arguments: a.arguments },
      { id: "call_B", name: "units", arguments: b.arguments }
    ]);
    const choices = frames.flatMap(frame => frame.choices || []);
    assert.equal(choices.map(choice => choice.delta?.content || "").join(""), "working");
    assert.equal(choices.filter(choice => choice.finish_reason === "tool_calls").length, 1);
    const usage = frames.filter(frame => frame.usage);
    assert.equal(usage.length, 1);
    assert.equal(usage[0].usage.total_tokens, 18);
    assert.equal(frames.at(-1), "[DONE]");
    const state = await stateAfter(relay, value => value.stats.total === 1);
    assert.equal(state.stats.ok, 1);
    assert.equal(state.stats.fail, 0);
  });
});

test("response.failed emits error and records failure", async () => {
  await fixture(({ res }) => sendEvents(res, [
    { type: "response.created", response: { id: "resp_failed", status: "in_progress", output: [] } },
    { type: "response.failed", response: { id: "resp_failed", status: "failed", output: [],
      error: { code: "upstream_test_error", message: "intentional upstream failure" } } }
  ]), async ({ port, relay }) => {
    const frames = parseSse(await request(port, "/v1/chat/completions", chat(true)));
    assertStreamError(frames);
    assert.match(frames.find(frame => frame.error).error.message, /intentional upstream failure/);
    assertFailed(await stateAfter(relay, value => value.stats.total === 1));
  });
});

test("EOF before response.completed fails even after valid text deltas", async () => {
  const events = eventsFor(completed([message("partial")])).filter(event => event.type !== "response.completed");
  await fixture(({ res }) => sendEvents(res, events), async ({ port, relay }) => {
    const frames = parseSse(await request(port, "/v1/chat/completions", chat(true)));
    assertStreamError(frames);
    assertFailed(await stateAfter(relay, value => value.stats.total === 1));
  });
});

test("forceCompact keep=0 folds every model turn; boundaries preserve call pairs", async () => {
  const history = [
    { role: "user", content: "FIRST_USER_MARKER" },
    { role: "assistant", content: "FIRST_MODEL_MARKER" },
    { type: "function_call", call_id: "compact_call", name: "lookup", arguments: '{"q":"ARGUMENT_MARKER"}' },
    { type: "function_call_output", call_id: "compact_call", output: "OUTPUT_MARKER" },
    { role: "user", content: "LATEST_USER_MARKER" }
  ];
  const before = JSON.stringify(history);
  const folded = forceCompact(history, 0);
  assert.ok(Array.isArray(folded));
  assert.equal(folded.filter(item => item.role === "assistant" || item.type === "function_call").length, 0, "modelTurn must be zero");
  assert.equal(folded.filter(item => item.type === "function_call_output").length, 0);
  assert.ok(folded.length > 0);
  assert.equal(folded[0].role, "user");
  assert.equal(typeof folded[0].content, "string");
  for (const marker of ["FIRST_USER_MARKER", "FIRST_MODEL_MARKER", "ARGUMENT_MARKER", "OUTPUT_MARKER", "LATEST_USER_MARKER"])
    assert.ok(JSON.stringify(folded).includes(marker), `Lost folded content: ${marker}`);
  const boundary = forceCompact(history, 1);
  assert.ok(Array.isArray(boundary));
  const calls = boundary.filter(item => item.type === "function_call").map(item => item.call_id).sort();
  const outputs = boundary.filter(item => item.type === "function_call_output").map(item => item.call_id).sort();
  assert.deepEqual(calls, outputs, "Compaction must not leave an orphan function call or output");
  assert.ok(JSON.stringify(boundary).includes("OUTPUT_MARKER"));
  assert.equal(JSON.stringify(history), before, "Compaction must not mutate caller history");
});

async function xingchiFixture(handler, run) {
  const https = require("node:https");
  const original = https.request;
  const upstream = "https://api.xingchiapi.com/v1/responses";
  try {
    await fixture(handler, async context => {
      https.request = (url, options) => {
        assert.equal(url.href, upstream);
        return http.request(`http://127.0.0.1:${context.mockPort}/v1/responses`, options);
      };
      await run(context);
    }, { upstream });
  } finally {
    https.request = original;
  }
}

const probe = { model: "gpt-6.3-astra", input: [{ role: "user", content: "hi" }] };
for (const options of [{}, { stream: false }]) {
  test(`AiCode model test stream=${options.stream} returns one completed JSON response`, async () => {
    const response = completed([message("你好"), call()], { model: probe.model, metadata: { marker: "native" } });
    await xingchiFixture(({ req, res, body }) => {
      if (!body.stream || req.headers.accept !== "text/event-stream")
        return jsonResponse(res, { error: { message: "Upstream request failed" } }, 400);
      return sendEvents(res, eventsFor(response), true);
    }, async ({ port, seen, relay }) => {
      const result = await request(port, "/v1/responses", { ...probe, ...options });
      assert.equal(result.status, 200, `HTTP ${result.status}: ${result.text}`);
      assert.match(result.headers["content-type"], /^application\/json/);
      assert.deepEqual(JSON.parse(result.text), response);
      assert.deepEqual(seen.map(x => x.body), [{ ...probe, store: false, stream: true }]);
      const { stats, records } = relay.state();
      assert.equal(records[0].stream, false);
      assert.deepEqual([stats.total, stats.ok, stats.inTok, stats.outTok], [1, 1, 11, 7]);
    });
  });
}

test("completion does not wait for upstream EOF", async () => {
  await xingchiFixture(({ res }) => {
    res.writeHead(200, { "content-type": "text/event-stream" });
    res.write(encodeEvents(eventsFor(completed())).replace(/\n/g, "\r\n"));
  }, async ({ port }) => {
    const result = await request(port, "/v1/responses", probe);
    assert.deepEqual(JSON.parse(result.text), completed());
  });
});

test("non-stream failure, incomplete, invalid completion and early EOF are JSON errors", async () => {
  const cases = [
    [{ type: "response.failed", response: { error: { message: "failed upstream" } } }, /failed upstream/],
    [{ type: "error", message: "stream error" }, /stream error/],
    [{ type: "response.incomplete", response: { incomplete_details: { reason: "max_output_tokens" } } }, /max_output_tokens/],
    [{ type: "response.completed" }, /response.completed/],
    [{ type: "response.completed", response: { status: "in_progress", output: [] } }, /response.completed/],
    [{ type: "response.output_text.delta", delta: "partial" }, /提前结束/]
  ];
  await xingchiFixture(({ res, seen }) => sendEvents(res, [cases[seen.length - 1][0]]), async ({ port, relay }) => {
    for (const [, error] of cases) {
      const result = await request(port, "/v1/responses", probe);
      assert.equal(result.status, 502);
      assert.match(JSON.parse(result.text).error.message, error);
    }
    assert.equal(relay.state().stats.fail, cases.length);
  });
});

test("Xingchi native streaming, direct JSON and real HTTP errors retain their formats", async () => {
  await xingchiFixture(({ res, seen }) => {
    if (seen.length === 1) return sendEvents(res, eventsFor(completed()));
    if (seen.length === 2) return jsonResponse(res, completed());
    return jsonResponse(res, { error: { message: "invalid model" } }, 400);
  }, async ({ port, seen }) => {
    const frames = parseSse(await request(port, "/v1/responses", { ...probe, stream: true }));
    assert.equal(frames[0].type, "response.created");
    assert.deepEqual(frames.at(-1).response, completed());
    assert.deepEqual(JSON.parse((await request(port, "/v1/responses", probe)).text), completed());
    assert.equal((await request(port, "/v1/responses", probe)).status, 400);
    assert.equal(seen.length, 3);
  });
});

test("native /v1/responses preserves request and response content", async () => {
  const response = completed([message("原生结果🙂"), call("native_call", "lookup", '{"raw":true}')], { metadata: { marker: "response-native" } });
  const body = {
    model: "native-model", stream: false,
    input: [{ role: "user", content: [{ type: "input_text", text: "原生请求🙂" }] }],
    metadata: { marker: "request-native" },
    reasoning: { effort: "low" }, text: { format: { type: "text" } }
  };
  await fixture(({ res }) => jsonResponse(res, response), async ({ port, seen }) => {
    const result = await request(port, "/v1/responses", body);
    assert.equal(result.status, 200, result.text);
    assert.deepEqual(JSON.parse(result.text), response);
    assert.equal(seen.length, 1);
    for (const key of ["model", "stream", "input", "metadata", "reasoning", "text"])
      assert.deepEqual(seen[0].body[key], body[key], `Native request changed ${key}`);
  });
});

test("invalid JSON is 400; missing/wrong auth is 401; health is public", async () => {
  await fixture(({ res }) => jsonResponse(res, completed()), async ({ port, seen }) => {
    for (const path of ["/v1/chat/completions", "/v1/responses"]) {
      const invalid = await request(port, path, '{"broken":', { raw: true });
      assert.equal(invalid.status, 400, invalid.text);
      assert.ok(JSON.parse(invalid.text).error);
      const missing = await request(port, path, chat(), { auth: false });
      assert.equal(missing.status, 401, missing.text);
      const wrong = await request(port, path, chat(), { key: "wrong-key" });
      assert.equal(wrong.status, 401, wrong.text);
    }
    assert.equal((await request(port, "/v1/models", undefined, { auth: false })).status, 401);
    const health = await request(port, "/health", undefined, { auth: false });
    assert.equal(health.status, 200, health.text);
    assert.ok(JSON.parse(health.text));
    const models = await request(port, "/v1/models");
    assert.equal(models.status, 200, models.text);
    assert.ok(Array.isArray(JSON.parse(models.text).data));
    assert.equal(seen.length, 0, "Invalid requests and local endpoints must not reach upstream");
  });
});

test("stop releases listening port", async () => {
  await fixture(({ res }) => jsonResponse(res, completed()), async ({ port, relay }) => {
    assert.equal((await request(port, "/health")).status, 200);
    await relay.stop();
    const replacement = http.createServer((req, res) => res.end("released"));
    try {
      assert.equal(await listen(replacement, port), port);
      const result = await request(port, "/", undefined, { auth: false });
      assert.equal(result.text, "released");
    } finally {
      await close(replacement);
    }
  });
});

test("UTF-8 split inside Chinese/emoji bytes survives upstream SSE decoding", async () => {
  const text = "你好，分片🙂🚀结束";
  await fixture(({ res }) => sendEvents(res, eventsFor(completed([message(text)])), true), async ({ port, relay }) => {
    const result = await request(port, "/v1/chat/completions", chat(true));
    const frames = parseSse(result);
    assert.ok(!result.text.includes("\uFFFD"), "UTF-8 decoder introduced replacement characters");
    assert.equal(frames.flatMap(frame => frame.choices || []).map(choice => choice.delta?.content || "").join(""), text);
    assert.equal(frames.at(-1), "[DONE]");
    assert.equal((await stateAfter(relay, value => value.stats.total === 1)).stats.ok, 1);
  });
});

test("maxBodyBytes rejects oversize request before upstream", async () => {
  await fixture(({ res }) => jsonResponse(res, completed()), async ({ port, seen }) => {
    const result = await request(port, "/v1/chat/completions", chat(false, {
      messages: [{ role: "user", content: "x".repeat(1024) }]
    }));
    assert.equal(result.status, 413, result.text);
    assert.ok(JSON.parse(result.text).error);
    assert.equal(seen.length, 0);
  }, { maxBodyBytes: 256 });
});

(async () => {
  let passed = 0;
  let failed = 0;
  for (const { name, run } of tests) {
    try {
      await run();
      passed++;
      console.log(`PASS ${name}`);
    } catch (error) {
      failed++;
      console.error(`FAIL ${name}\n${error.stack || error}`);
    }
  }
  console.log(`RESULT PASS=${passed} FAIL=${failed} TOTAL=${tests.length}`);
  process.exitCode = failed ? 1 : 0;
})().catch(error => {
  console.error(error.stack || error);
  process.exitCode = 1;
});
