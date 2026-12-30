'use strict';
function createModelFollower(fetchModels, { ttlMs = 300000, retryMs = 30000, now = Date.now } = {}) {
  const entries = new Map();
  function entry(c) {
    let value = entries.get(c.id);
    if (!value || value.upstream !== c.upstream || value.token !== c.token) {
      value = { upstream: c.upstream, token: c.token, models: [], checkedAt: null, expires: 0, retryAt: 0, pending: null, failed: false };
      entries.set(c.id, value);
    }
    return value;
  }
  async function get(c, force = false) {
    const value = entry(c);
    if (value.pending) return value.pending;
    if (!force && !value.failed && value.checkedAt !== null && now() < value.expires) return [...value.models];
    if (!force && value.failed && now() < value.retryAt) throw new Error('模型列表刷新暂时失败，稍后重试');
    value.pending = (async () => {
      try {
        const models = await fetchModels(c);
        value.models = [...models]; value.checkedAt = now(); value.expires = now() + ttlMs; value.failed = false;
        return [...models];
      } catch (e) {
        value.failed = true; value.retryAt = now() + retryMs;
        throw e;
      } finally { value.pending = null; }
    })();
    return value.pending;
  }
  function state(c) {
    const value = entry(c);
    return { enabled: true, intervalSeconds: ttlMs / 1000, checkedAt: value.checkedAt, models: [...value.models],
      fresh: value.checkedAt !== null && !value.failed && now() < value.expires,
      error: value.failed ? '模型列表刷新失败，保留已保存配置' : null };
  }
  return { get, state };
}
module.exports = { createModelFollower };
