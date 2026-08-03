import path from 'path';
import { randomBytes } from 'crypto';
import { constants } from 'fs';
import {
  access,
  chmod,
  mkdir,
  open,
  readFile,
  rename,
  unlink,
  readdir,
} from 'fs/promises';

const DEFAULT_RETENTION_MS = 14 * 24 * 60 * 60 * 1000;
const DEFAULT_MAX_ENTRIES = 5000;
const DEFAULT_PRUNE_INTERVAL_MS = 5 * 60 * 1000;

function emptyStore() {
  return { version: 1, entries: {} };
}

function retryStoreKey(remoteJid, messageId) {
  return `${String(remoteJid || '')}|${String(messageId || '')}`;
}

function serializeError(err) {
  return err?.message || String(err || 'unknown error');
}

async function exists(filePath) {
  try {
    await access(filePath, constants.F_OK);
    return true;
  } catch {
    return false;
  }
}

async function fsyncDirectory(dirPath) {
  let handle = null;
  try {
    handle = await open(dirPath, 'r');
    await handle.sync();
  } catch {
    // Some platforms/filesystems do not support directory fsync. The file
    // fsync + rename path remains atomic; this is best-effort durability.
  } finally {
    try { await handle?.close(); } catch {}
  }
}

function normalizeStore(parsed) {
  if (!parsed || typeof parsed !== 'object' || parsed.version !== 1) return emptyStore();
  if (!parsed.entries || typeof parsed.entries !== 'object' || Array.isArray(parsed.entries)) return emptyStore();
  const entries = {};
  for (const [key, entry] of Object.entries(parsed.entries)) {
    if (!entry || typeof entry !== 'object') continue;
    if (!entry.remoteJid || !entry.messageId || !entry.protobufBase64) continue;
    entries[key] = {
      remoteJid: String(entry.remoteJid),
      messageId: String(entry.messageId),
      messageType: entry.messageType ? String(entry.messageType) : null,
      createdAt: Number(entry.createdAt || 0),
      protobufBase64: String(entry.protobufBase64),
      callback: entry.callback && typeof entry.callback === 'object' && !Array.isArray(entry.callback)
        ? entry.callback
        : undefined,
      mediaGroup: entry.mediaGroup && typeof entry.mediaGroup === 'object' && !Array.isArray(entry.mediaGroup)
        ? entry.mediaGroup
        : undefined,
      confirmation: entry.confirmation && typeof entry.confirmation === 'object' && !Array.isArray(entry.confirmation)
        ? entry.confirmation
        : undefined,
    };
  }
  return { version: 1, entries };
}

function pruneStore(store, { now = Date.now(), retentionMs = DEFAULT_RETENTION_MS, maxEntries = DEFAULT_MAX_ENTRIES } = {}) {
  const retentionCutoff = now - Math.max(0, retentionMs);
  const max = Math.max(1, maxEntries);
  const entries = Object.entries(store.entries || {})
    .filter(([, entry]) => entry && Number(entry.createdAt || 0) >= retentionCutoff)
    .sort((a, b) => Number(b[1].createdAt || 0) - Number(a[1].createdAt || 0))
    .slice(0, max);
  return { version: 1, entries: Object.fromEntries(entries) };
}

class AsyncMutex {
  constructor() {
    this.tail = Promise.resolve();
  }

  async run(fn) {
    const prev = this.tail;
    let release;
    this.tail = new Promise(resolve => { release = resolve; });
    await prev.catch(() => {});
    try {
      return await fn();
    } finally {
      release();
    }
  }
}

export class RetryMessageStore {
  constructor(filePath, options = {}) {
    this.filePath = filePath;
    this.retentionMs = options.retentionMs ?? DEFAULT_RETENTION_MS;
    this.maxEntries = options.maxEntries ?? DEFAULT_MAX_ENTRIES;
    this.pruneIntervalMs = options.pruneIntervalMs ?? DEFAULT_PRUNE_INTERVAL_MS;
    this.logger = options.logger || (() => {});
    this.mutex = new AsyncMutex();
    this.lastPruneAt = 0;
    this.pruneScheduled = false;
  }

  key(remoteJid, messageId) {
    return retryStoreKey(remoteJid, messageId);
  }

  async readUnlocked() {
    if (!(await exists(this.filePath))) return emptyStore();
    try {
      const raw = await readFile(this.filePath, 'utf8');
      return normalizeStore(JSON.parse(raw));
    } catch (err) {
      await this.quarantineCorruptFile(err);
      return emptyStore();
    }
  }

  async quarantineCorruptFile(err) {
    try {
      const dir = path.dirname(this.filePath);
      const basename = path.basename(this.filePath);
      const corruptPath = path.join(dir, `${basename}.corrupt-${Date.now()}-${randomBytes(3).toString('hex')}`);
      await rename(this.filePath, corruptPath);
      await chmod(corruptPath, 0o600).catch(() => {});
      await fsyncDirectory(dir);
      this.logger('retry_store_corrupt_recovered', { path: this.filePath, corruptPath, error: serializeError(err) });
    } catch (renameErr) {
      this.logger('retry_store_corrupt_recovery_failed', { path: this.filePath, error: serializeError(renameErr) });
    }
  }

  async writeUnlocked(store) {
    const dir = path.dirname(this.filePath);
    await mkdir(dir, { recursive: true, mode: 0o700 });
    await chmod(dir, 0o700).catch(() => {});
    const tmp = path.join(dir, `.${path.basename(this.filePath)}.${process.pid}.${Date.now()}.${randomBytes(6).toString('hex')}.tmp`);
    const payload = `${JSON.stringify(store, null, 2)}\n`;
    let handle = null;
    try {
      handle = await open(tmp, 'wx', 0o600);
      await handle.writeFile(payload, 'utf8');
      await handle.sync();
      await handle.close();
      handle = null;
      await chmod(tmp, 0o600).catch(() => {});
      await rename(tmp, this.filePath);
      await chmod(this.filePath, 0o600).catch(() => {});
      await fsyncDirectory(dir);
    } catch (err) {
      try { await handle?.close(); } catch {}
      try { await unlink(tmp); } catch {}
      throw err;
    }
  }

  async set(remoteJid, messageId, protobufBase64, extra = {}) {
    if (!remoteJid || !messageId || !protobufBase64) return false;
    await this.mutex.run(async () => {
      const store = await this.readUnlocked();
      store.entries[this.key(remoteJid, messageId)] = {
        remoteJid: String(remoteJid),
        messageId: String(messageId),
        messageType: extra.messageType ? String(extra.messageType) : null,
        createdAt: Date.now(),
        protobufBase64: String(protobufBase64),
        callback: extra.callback && typeof extra.callback === 'object' && !Array.isArray(extra.callback)
          ? extra.callback
          : undefined,
        mediaGroup: extra.mediaGroup && typeof extra.mediaGroup === 'object' && !Array.isArray(extra.mediaGroup)
          ? extra.mediaGroup
          : undefined,
        confirmation: extra.confirmation && typeof extra.confirmation === 'object' && !Array.isArray(extra.confirmation)
          ? extra.confirmation
          : undefined,
        };
      // Keep the write path bounded. Expensive long-term cleanup is also queued
      // below, but this prevents unbounded file growth before the background pass.
      await this.writeUnlocked(pruneStore(store, { now: Date.now(), retentionMs: this.retentionMs, maxEntries: this.maxEntries }));
    });
    this.schedulePrune();
    return true;
  }

  async updateMetadata(remoteJid, messageId, metadata = {}) {
    if (!remoteJid || !messageId || !metadata || typeof metadata !== 'object') return false;
    return this.mutex.run(async () => {
      const store = await this.readUnlocked();
      const entry = store.entries?.[this.key(remoteJid, messageId)];
      if (!entry) return false;
      if (metadata.mediaGroup && typeof metadata.mediaGroup === 'object' && !Array.isArray(metadata.mediaGroup)) {
        entry.mediaGroup = metadata.mediaGroup;
      }
      if (metadata.confirmation && typeof metadata.confirmation === 'object' && !Array.isArray(metadata.confirmation)) {
        entry.confirmation = metadata.confirmation;
      }
      await this.writeUnlocked(store);
      return true;
    });
  }

  async get(remoteJid, messageId) {
    return this.mutex.run(async () => {
      const store = await this.readUnlocked();
      return store.entries?.[this.key(remoteJid, messageId)] || null;
    });
  }

  async prune() {
    return this.mutex.run(async () => {
      const before = await this.readUnlocked();
      const after = pruneStore(before, { now: Date.now(), retentionMs: this.retentionMs, maxEntries: this.maxEntries });
      if (Object.keys(after.entries).length !== Object.keys(before.entries || {}).length) {
        await this.writeUnlocked(after);
      }
      this.lastPruneAt = Date.now();
      return after;
    });
  }

  schedulePrune() {
    const now = Date.now();
    if (this.pruneScheduled || now - this.lastPruneAt < this.pruneIntervalMs) return;
    this.pruneScheduled = true;
    const runner = async () => {
      try {
        await this.prune();
      } catch (err) {
        this.logger('retry_store_prune_failed', { path: this.filePath, error: serializeError(err) });
      } finally {
        this.pruneScheduled = false;
      }
    };
    const timer = setTimeout(runner, 0);
    if (typeof timer.unref === 'function') timer.unref();
  }

  async listCorruptBackups() {
    const dir = path.dirname(this.filePath);
    const basename = path.basename(this.filePath);
    try {
      return (await readdir(dir)).filter(name => name.startsWith(`${basename}.corrupt-`));
    } catch {
      return [];
    }
  }
}

export function createRetryMessageStore(filePath, options = {}) {
  return new RetryMessageStore(filePath, options);
}

export { emptyStore, pruneStore, retryStoreKey };
