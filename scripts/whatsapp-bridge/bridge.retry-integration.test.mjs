import test from 'node:test';
import assert from 'node:assert/strict';
import os from 'node:os';
import path from 'node:path';
import { mkdtempSync, rmSync } from 'node:fs';
import { proto } from '@whiskeysockets/baileys';

process.env.HERMES_WHATSAPP_BRIDGE_TEST = '1';
const dir = mkdtempSync(path.join(os.tmpdir(), 'hermes-wa-bridge-it-'));
process.env.HERMES_WHATSAPP_RETRY_STORE_PATH = path.join(dir, 'retry-message-store.json');
process.argv.push('--session', path.join(dir, 'session'));
await import('./bridge.js');
const helpers = globalThis.__hermesWhatsAppBridgeTest;

test.after(() => rmSync(dir, { recursive: true, force: true }));

test('bridge retry helper stores and recovers original document proto with thumbnail metadata', async () => {
  const jpeg = Buffer.from([0xff, 0xd8, 0xff, 0xe0, 0x00, 0x10, 0x4a, 0x46, 0x49, 0x46, 0x00, 0x01, 0xff, 0xd9]);
  const message = proto.Message.fromObject({
    documentMessage: {
      url: 'https://mmg.whatsapp.net/o1/v/t62.test.enc',
      mimetype: 'application/pdf',
      title: 'Hardening staging PDF',
      fileName: 'hardening-staging.pdf',
      pageCount: 2,
      caption: 'caption com thumbnail real',
      jpegThumbnail: jpeg,
      mediaKey: Buffer.alloc(32, 7),
      directPath: '/v/t62.test.enc?ccb=11-4&oh=abc&oe=def',
      fileLength: 1234,
    },
  });
  const sent = { key: { id: 'MSG-THUMB', remoteJid: '120363428592384513@g.us' }, message };

  assert.equal(await helpers.storeOutboundMessageForRetry(sent, null), true);
  const recovered = await helpers.getStoredMessageForRetry(sent.key);

  assert.ok(recovered.documentMessage);
  assert.equal(recovered.documentMessage.caption, 'caption com thumbnail real');
  assert.equal(recovered.documentMessage.title, 'Hardening staging PDF');
  assert.equal(Number(recovered.documentMessage.pageCount), 2);
  assert.equal(Buffer.from(recovered.documentMessage.jpegThumbnail).toString('hex'), jpeg.toString('hex'));
  assert.equal(Buffer.from(recovered.documentMessage.mediaKey).length, 32);
  assert.match(recovered.documentMessage.directPath, /t62\.test/);
});

test('bridge retry miss returns undefined instead of empty conversation', async () => {
  const recovered = await helpers.getStoredMessageForRetry({ id: 'MISSING', remoteJid: '120363428592384513@g.us' });
  assert.equal(recovered, undefined);
});

test('smax-invalid 479 update is normalized to failed callback payload', async () => {
  const payload = await helpers.callbackPayloadFromAsyncError({
    key: { id: 'MSG-479', remoteJid: '120363428592384513@g.us' },
    update: { error: { output: { statusCode: 479 }, message: 'smax-invalid' } },
  });
  assert.equal(payload.status, 'failed');
  assert.equal(payload.retryable, false);
  assert.equal(payload.error_type, 'smax_invalid_479');
  assert.equal(payload.external_message_id, 'MSG-479');
});

test('callback signature uses separate HMAC contract', () => {
  const sig = helpers.signCallbackPayload('{"ok":true}', '1780000000', 'callback-secret');
  assert.match(sig, /^sha256=[0-9a-f]{64}$/);
  assert.equal(sig, 'sha256=e47ae64feed283a08dc6d59a1a010b3e4e71b2940b4c6b33e1eb7f801cd56ee9');
});
