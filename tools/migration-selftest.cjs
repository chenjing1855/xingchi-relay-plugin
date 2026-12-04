'use strict';
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const readline = require('node:readline');
const path = require('node:path');

const mainPath = path.resolve(__dirname, '../src/main.js');

async function launch(initialConfig) {
  let child = spawn(process.execPath, [mainPath], { stdio: ['pipe', 'pipe', 'pipe'] });
  const output = readline.createInterface({ input: child.stdout });
  const secrets = new Map([['xingchi-config', JSON.stringify(initialConfig)]]);
  const pending = new Map();
  let sequence = 0;
  let stderr = '';
  child.stderr.on('data', chunk => { stderr += chunk; });
  function send(value) { child.stdin.write(JSON.stringify(value) + '\n'); }
  output.on('line', line => {
    let message;
    try { message = JSON.parse(line); } catch { return; }
    if (message.method?.startsWith('host.')) {
      let result;
      if (message.method === 'host.secrets.get') result = { value: secrets.get(message.params.key) || null };
      else if (message.method === 'host.secrets.set') {
        secrets.set(message.params.key, message.params.value);
        result = { ok: true };
      } else if (message.method.startsWith('host.providers.')) result = { ok: true };
      else result = { ok: true };
      send({ jsonrpc: '2.0', id: message.id, result });
      return;
    }
    const waiter = pending.get(message.id);
    if (!waiter) return;
    pending.delete(message.id);
    clearTimeout(waiter.timer);
    message.error ? waiter.reject(new Error(message.error.message)) : waiter.resolve(message.result);
  });
  function invoke(handler) {
    const id = ++sequence;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => { pending.delete(id); reject(new Error('RPC timeout: ' + handler)); }, 5000);
      pending.set(id, { resolve, reject, timer });
      send({ jsonrpc: '2.0', id, method: 'ui.invoke', params: { handler, args: {} } });
    });
  }
  try {
    const state = await invoke('ui.getState');
    return { state, stored: JSON.parse(secrets.get('xingchi-config')), stderr };
  } finally {
    child.stdin.end();
    await new Promise(resolve => child.once('exit', resolve));
    output.close();
    for (const waiter of pending.values()) clearTimeout(waiter.timer);
  }
}

async function check(port, migrationMarked, expectedPort) {
  const original = {
    upstream: 'https://example.invalid/v1/responses',
    defaultModel: 'migration-test-model',
    port,
    profile: 'codex',
    extraHeaders: { 'x-private': 'preserve-this-header' },
    token: 'preserve-this-token',
    actorAuthorization: 'preserve-this-actor',
    localApiKey: 'preserve-this-local-key',
    ...(migrationMarked ? { portMigration19861: true } : {})
  };
  const { state, stored, stderr } = await launch(original);
  assert.equal(state.config.port, expectedPort, `public port from ${port}, marked=${migrationMarked}`);
  assert.equal(stored.port, expectedPort, `stored port from ${port}, marked=${migrationMarked}`);
  assert.equal(stored.token, original.token);
  assert.equal(stored.actorAuthorization, original.actorAuthorization);
  assert.equal(stored.localApiKey, original.localApiKey);
  assert.deepEqual(stored.extraHeaders, original.extraHeaders);
  assert.equal(stored.portMigration19861, true, 'migration marker is persisted');
  assert.equal(Object.hasOwn(state.config, 'portMigration19861'), false, 'migration marker is not public');
  assert.equal(stderr, '');
}

async function main() {
  await check(8791, false, 19861);
  await check(8792, false, 19861);
  await check(18765, false, 18765);
  await check(8791, true, 8791);
  console.log('MIGRATION PASS: 8791/8792 one-time migration; credentials and extraHeaders preserved; marker persisted and private; custom port retained; marked 8791 remains user-selected');
}

main().catch(error => { console.error(error.stack); process.exitCode = 1; });
