import test from 'node:test';
import assert from 'node:assert/strict';
import os from 'node:os';
import path from 'node:path';
import { EventEmitter } from 'node:events';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';

process.env.HERMES_WHATSAPP_BRIDGE_TEST = '1';
process.env.HERMES_WHATSAPP_MEDIA_GROUP_CONFIRM_TIMEOUT_MS = '1000';
// Force a visible gap: before the atomicity fix, a normal /send can enter
// between album envelope and child image relays during this delay.
process.env.HERMES_WHATSAPP_MEDIA_GROUP_ITEM_DELAY_MS = '50';
const dir = mkdtempSync(path.join(os.tmpdir(), 'hermes-wa-media-group-extra-'));
process.env.HERMES_WHATSAPP_RETRY_STORE_PATH = path.join(dir, 'retry-message-store.json');
process.argv.push('--session', path.join(dir, 'session'));
await import('./bridge.js');
const helpers = globalThis.__hermesWhatsAppBridgeTest;

test.after(() => rmSync(dir, { recursive: true, force: true }));

function tinyJpeg(name) {
  const filePath = path.join(dir, name.replace(/\.[^.]+$/, '.jpg'));
  writeFileSync(filePath, Buffer.from('/9j/4AAQSkZJRgABAQAAAQABAAD/2wBDAAgGBgcGBQgHBwcJCQgKDBQNDAsLDBkSEw8UHRofHh0aHBwgJC4nICIsIxwcKDcpLDAxNDQ0Hyc5PTgyPC4zNDL/2wBDAQkJCQwLDBgNDRgyIRwhMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjL/wAARCAACAAIDASIAAhEBAxEB/8QAHwAAAQUBAQEBAQEAAAAAAAAAAAECAwQFBgcICQoL/8QAtRAAAgEDAwIEAwUFBAQAAAF9AQIDAAQRBRIhMUEGE1FhByJxFDKBkaEII0KxwRVS0fAkM2JyggkKFhcYGRolJicoKSo0NTY3ODk6Q0RFRkdISUpTVFVWV1hZWmNkZWZnaGlqc3R1dnd4eXqDhIWGh4iJipKTlJWWl5iZmqKjpKWmp6ipqrKztLW2t7i5usLDxMXGx8jJytLT1NXW19jZ2uHi4+Tl5ufo6erx8vP09fb3+Pn6/8QAHwEAAwEBAQEBAQEBAQAAAAAAAAECAwQFBgcICQoL/8QAtREAAgECBAQDBAcFBAQAAQJ3AAECAxEEBSExBhJBUQdhcRMiMoEIFEKRobHBCSMzUvAVYnLRChYkNOEl8RcYGRomJygpKjU2Nzg5OkNERUZHSElKU1RVVldYWVpjZGVmZ2hpanN0dXZ3eHl6goOEhYaHiImKkpOUlZaXmJmaoqOkpaanqKmqsrO0tba3uLm6wsPExcbHyMnK0tPU1dbX2Nna4uPk5ebn6Onq8vP09fb3+Pn6/9oADAMBAAIRAxEAPwDi6KKK+ZP3E//Z', 'base64'));
  return filePath;
}

function testSocket(relays, { onAlbumRelay } = {}) {
  const ev = new EventEmitter();
  return {
    ev,
    user: { id: 'bot@s.whatsapp.net' },
    sendMessage: async (jid, payload) => { relays.push({ kind: 'sendMessage', jid, payload }); return { key: { id: 'TEXT-1', remoteJid: jid } }; },
    relayMessage: async (jid, message, opts) => {
      relays.push({ kind: message.albumMessage ? 'album' : 'image', jid, message, opts });
      if (message.albumMessage && onAlbumRelay) onAlbumRelay();
      if (message.imageMessage) {
        setImmediate(() => ev.emit('message-receipt.update', [{
          key: { id: opts.messageId, remoteJid: jid },
          receipt: { userJid: 'participant@s.whatsapp.net', receiptTimestamp: Date.now() },
        }]));
      }
      return { key: { id: opts.messageId, remoteJid: jid } };
    },
    waUploadToServer: async () => ({ url: 'https://mmg.whatsapp.net/test', directPath: '/test', mediaKey: Buffer.alloc(32, 3) }),
  };
}

test('real Baileys message-receipt.update shape confirms child messages through the listener', async () => {
  const relays = [];
  const sock = testSocket(relays);
  helpers.setBridgeTestSocket(sock);
  helpers.installBridgeSocketListeners(sock);

  const result = await helpers.sendMediaGroup('120363428592384513@g.us', [
    { filePath: tinyJpeg('receipt-a.jpg'), mediaType: 'image' },
    { filePath: tinyJpeg('receipt-b.jpg'), mediaType: 'image' },
  ], 'receipt test');

  assert.equal(result.confirmed, true);
  assert.equal(result.confirmation.pending.length, 0);
  assert.equal(result.confirmation.events.every(event => event.source === 'message-receipt.update'), true);
  assert.equal(result.confirmation.events.every(event => event.participant === 'participant@s.whatsapp.net'), true);
});

test('media group relays are one atomic queue item and never interleave with normal sends', async () => {
  const relays = [];
  let sendPromise;
  const sock = testSocket(relays, {
    onAlbumRelay: () => {
      sendPromise ||= helpers.sendWithTimeout('120363428592384513@g.us', { text: 'normal send' });
    },
  });
  helpers.setBridgeTestSocket(sock);
  helpers.installBridgeSocketListeners(sock);

  const albumResult = await helpers.sendMediaGroup('120363428592384513@g.us', [
    { filePath: tinyJpeg('atomic-a.jpg'), mediaType: 'image' },
    { filePath: tinyJpeg('atomic-b.jpg'), mediaType: 'image' },
  ], 'atomic test');
  await sendPromise;

  assert.equal(albumResult.confirmed, true);
  assert.deepEqual(relays.map(r => r.kind), ['album', 'image', 'image', 'sendMessage']);
});
