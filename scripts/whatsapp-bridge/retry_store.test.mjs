import test from 'node:test';
import assert from 'node:assert/strict';
import os from 'node:os';
import path from 'node:path';
import { mkdtempSync, rmSync, statSync, existsSync, writeFileSync, readFileSync } from 'node:fs';

import { createRetryMessageStore } from './retry_store.js';

function tempStore(options = {}) {
  const dir = mkdtempSync(path.join(os.tmpdir(), 'hermes-wa-retry-store-'));
  const file = path.join(dir, 'retry-message-store.json');
  const events = [];
  const store = createRetryMessageStore(file, { retentionMs: 1000, maxEntries: 50, pruneIntervalMs: 1, logger: (event, fields) => events.push({ event, ...fields }), ...options });
  return { dir, file, store, events };
}

test('retry store serializes concurrent writes with a mutex and never loses entries', async () => {
  const { dir, file, store } = tempStore();
  try {
    await Promise.all(Array.from({ length: 25 }, (_, i) => store.set('chat@g.us', `msg-${i}`, Buffer.from(`payload-${i}`).toString('base64'), { messageType: 'document' })));
    for (let i = 0; i < 25; i += 1) {
      const entry = await store.get('chat@g.us', `msg-${i}`);
      assert.equal(Buffer.from(entry.protobufBase64, 'base64').toString(), `payload-${i}`);
    }
    assert.ok(existsSync(file));
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('retry store writes via atomic replacement and preserves 0600 permissions', async () => {
  const { dir, file, store } = tempStore();
  try {
    await store.set('chat@g.us', 'msg-1', 'cGF5bG9hZA==');
    if (process.platform !== 'win32') {
      assert.equal((statSync(file).mode & 0o777), 0o600);
    }
    await store.set('chat@g.us', 'msg-2', 'cGF5bG9hZDI=');
    if (process.platform !== 'win32') {
      assert.equal((statSync(file).mode & 0o777), 0o600);
    }
    const parsed = JSON.parse(readFileSync(file, 'utf8'));
    assert.equal(parsed.entries['chat@g.us|msg-1'].protobufBase64, 'cGF5bG9hZA==');
    assert.equal(parsed.entries['chat@g.us|msg-2'].protobufBase64, 'cGF5bG9hZDI=');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('retry store safely recovers from truncated/corrupt JSON', async () => {
  const { dir, file, store, events } = tempStore();
  try {
    writeFileSync(file, '{"version":1,"entries":{"chat@g.us|msg":');
    const entry = await store.get('chat@g.us', 'msg');
    assert.equal(entry, null);
    assert.equal(events.some(e => e.event === 'retry_store_corrupt_recovered'), true);
    assert.equal((await store.listCorruptBackups()).length, 1);
    await store.set('chat@g.us', 'fresh', 'ZnJlc2g=');
    assert.equal(Buffer.from((await store.get('chat@g.us', 'fresh')).protobufBase64, 'base64').toString(), 'fresh');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('retry store cleanup enforces retention and max entries through non-blocking scheduled prune', async () => {
  const { dir, file, store } = tempStore({ maxEntries: 3, retentionMs: 60_000, pruneIntervalMs: 0 });
  try {
    for (let i = 0; i < 6; i += 1) {
      await store.set('chat@g.us', `msg-${i}`, Buffer.from(`payload-${i}`).toString('base64'));
    }
    await new Promise(resolve => setTimeout(resolve, 20));
    const parsed = JSON.parse(readFileSync(file, 'utf8'));
    assert.equal(Object.keys(parsed.entries).length, 3);
    assert.equal(await store.get('chat@g.us', 'msg-0'), null);
    assert.ok(await store.get('chat@g.us', 'msg-5'));
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
