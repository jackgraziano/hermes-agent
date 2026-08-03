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

async function waitFor(predicate, timeoutMs = 1000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise(resolve => setTimeout(resolve, 10));
  }
  assert.equal(predicate(), true);
}

function testSocket(relays, { onAlbumRelay, onImageRelay, autoReceipt = true, sendDelayMs = 0, relayDelayMs = 0 } = {}) {
  const ev = new EventEmitter();
  return {
    ev,
    user: { id: 'bot@s.whatsapp.net' },
    sendMessage: async (jid, payload) => {
      relays.push({ kind: 'sendMessage', jid, payload });
      if (sendDelayMs > 0) await new Promise(resolve => setTimeout(resolve, sendDelayMs));
      return { key: { id: 'TEXT-1', remoteJid: jid } };
    },
    relayMessage: async (jid, message, opts) => {
      relays.push({ kind: message.albumMessage ? 'album' : 'image', jid, message, opts });
      if (message.albumMessage && onAlbumRelay) onAlbumRelay();
      if (message.imageMessage && onImageRelay) onImageRelay(opts.messageId);
      if (relayDelayMs > 0) await new Promise(resolve => setTimeout(resolve, relayDelayMs));
      if (message.imageMessage && autoReceipt) {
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

test('one recipient receipt confirms the native album and a later 479 cannot downgrade it', async () => {
  const relays = [];
  const childIds = [];
  const sock = testSocket(relays, {
    autoReceipt: false,
    onImageRelay: id => childIds.push(id),
  });
  helpers.setBridgeTestSocket(sock);

  const albumPromise = helpers.sendMediaGroup('120363428592384513@g.us', [
    { filePath: tinyJpeg('prod-regression-24h.jpg'), mediaType: 'image' },
    { filePath: tinyJpeg('prod-regression-5d.jpg'), mediaType: 'image' },
    { filePath: tinyJpeg('prod-regression-month.jpg'), mediaType: 'image' },
  ], 'production regression receipt test', {
    delivery_id: 'artifact-1224',
    artifact_id: 'artifact-1224',
    correlation_id: 'artifact-1224',
  });

  await waitFor(() => childIds.length === 3);
  await helpers.handleMessageReceiptUpdates([{
    key: { id: childIds[0], remoteJid: '120363428592384513@g.us' },
    receipt: {
      userJid: 'participant@s.whatsapp.net',
      readTimestamp: Date.now(),
    },
  }]);

  helpers.noteMessageConfirmation(childIds[0], {
    source: 'messages.update',
    chatId: '120363428592384513@g.us',
    status: 0,
  });
  const conflicting479 = await helpers.callbackPayloadFromAsyncError({
    key: { id: childIds[0], remoteJid: '120363428592384513@g.us' },
    update: {
      status: 0,
      error: { output: { statusCode: 479 }, message: 'smax-invalid' },
    },
  });

  const result = await albumPromise;
  assert.equal(result.confirmed, true);
  assert.equal(result.confirmation.confirmationMode, 'media_group_recipient_receipt');
  assert.deepEqual(result.confirmation.pending, []);
  assert.deepEqual(new Set(result.confirmation.confirmed), new Set(childIds));
  assert.equal(conflicting479, null);

  const persistedSibling = await helpers.retryMessageStore.get(
    '120363428592384513@g.us',
    childIds[2],
  );
  assert.equal(persistedSibling.confirmation.positive, true);
  assert.equal(persistedSibling.confirmation.recipientReceipt, true);
  assert.equal(
    await helpers.hasPositiveDeliveryEvidence(
      '120363428592384513@g.us',
      childIds[2],
      persistedSibling,
    ),
    true,
  );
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

test('media group releases the global queue after the last child relay while receipts remain pending', async () => {
  const relays = [];
  const childIds = [];
  let sendPromise;
  const sock = testSocket(relays, {
    autoReceipt: false,
    onImageRelay: (id) => {
      childIds.push(id);
      if (childIds.length === 2) {
        setImmediate(() => {
          sendPromise ||= helpers.sendWithTimeout('120363428592384513@g.us', { text: 'normal while receipts pending' });
        });
      }
    },
  });
  helpers.setBridgeTestSocket(sock);
  helpers.installBridgeSocketListeners(sock);

  const albumPromise = helpers.sendMediaGroup('120363428592384513@g.us', [
    { filePath: tinyJpeg('pending-a.jpg'), mediaType: 'image' },
    { filePath: tinyJpeg('pending-b.jpg'), mediaType: 'image' },
  ], 'pending receipt test');

  await waitFor(() => relays.map(r => r.kind).join(',') === 'album,image,image,sendMessage');
  assert.deepEqual(relays.map(r => r.kind), ['album', 'image', 'image', 'sendMessage']);

  for (const id of childIds) {
    sock.ev.emit('message-receipt.update', [{
      key: { id, remoteJid: '120363428592384513@g.us' },
      receipt: { userJid: 'participant@s.whatsapp.net', receiptTimestamp: Date.now() },
    }]);
  }
  const albumResult = await albumPromise;
  await sendPromise;
  assert.equal(albumResult.confirmed, true);
});

test('sendWithTimeout starts its timeout after the queued operation reaches the provider', async () => {
  const relays = [];
  const sock = testSocket(relays, { relayDelayMs: 150 });
  helpers.setBridgeTestSocket(sock);

  const blocker = helpers.relayMessageRawWithTimeout(
    '120363428592384513@g.us',
    { imageMessage: { mimetype: 'image/jpeg', directPath: '/test' } },
    { messageId: 'BLOCKER' },
    1000,
  );
  const sendResult = await helpers.sendWithTimeout('120363428592384513@g.us', { text: 'queued send' }, {}, 50);
  await blocker;

  assert.equal(sendResult.key.id, 'TEXT-1');
  assert.deepEqual(relays.map(r => r.kind), ['image', 'sendMessage']);
});
