import test from 'node:test';
import assert from 'node:assert/strict';
import os from 'node:os';
import path from 'node:path';
import { mkdtempSync, rmSync, existsSync, statSync } from 'node:fs';
import { once } from 'node:events';

process.env.HERMES_WHATSAPP_BRIDGE_TEST = '1';
process.argv.push('--session', mkdtempSync(path.join(os.tmpdir(), 'hermes-wa-session-')));

const bridge = await import('./bridge.js');
const {
  app,
  buildSocketConfig,
  proto,
  retryStorePath,
  storeOutboundMessageForRetry,
  getStoredMessageForRetry,
  validateOutboundPayload,
  validateRelayMessage,
  setBridgeTestSocket,
  noteMessageConfirmation,
  getBridgeEventsForTest,
  resetBridgeEventsForTest,
  copyMessageWithPrefix,
} = bridge;

function makeDocumentMessage({ title = 'Mapas EC/ECMWF - 28/07/2026 12z', fileName = 'mapas-ec.pdf', fileLength = 719531, pageCount = 7, mediaKey = 'media-key-1100' } = {}) {
  return proto.Message.fromObject({
    documentMessage: {
      url: 'https://mmg.whatsapp.net/test-doc',
      mimetype: 'application/pdf',
      title,
      fileName,
      fileLength,
      pageCount,
      mediaKey: Buffer.from(mediaKey),
      fileSha256: Buffer.from('file-sha-1100'),
      fileEncSha256: Buffer.from('file-enc-sha-1100'),
      directPath: '/v/t62.7119/test-doc',
      caption: title,
      jpegThumbnail: Buffer.from([0xff, 0xd8, 0xff, 0xdb, 0x00, 0x43]),
      thumbnailDirectPath: '/v/t62.7119/test-thumb',
      thumbnailSha256: Buffer.from('thumb-sha-1100'),
      thumbnailEncSha256: Buffer.from('thumb-enc-sha-1100'),
    },
  });
}

test('getMessage returns undefined on store miss and never a blank conversation placeholder', async () => {
  const cfg = buildSocketConfig({ state: {}, version: [2, 3000, 0] });
  const missing = await cfg.getMessage({ remoteJid: '120363429267054767@g.us', id: 'missing-id', participant: 'user@lid' });
  assert.equal(missing, undefined);
  assert.notDeepEqual(missing, { conversation: '' });
  const events = getBridgeEventsForTest().filter(e => e.event === 'retry_store_miss' || e.event === 'retry_message_missing');
  assert.ok(events.length >= 1);
});

test('retry store persists and returns exact documentMessage across repeated hits and module use', async () => {
  const remoteJid = '120363429267054767@g.us';
  const messageId = '3EB0D71134C666F6A8908F';
  const original = makeDocumentMessage();
  storeOutboundMessageForRetry(remoteJid, messageId, original, { messageType: 'document' });

  assert.ok(existsSync(retryStorePath()));
  if (process.platform !== 'win32') {
    assert.equal((statSync(retryStorePath()).mode & 0o777), 0o600);
  }

  const first = getStoredMessageForRetry(remoteJid, messageId, { participant: 'user@lid' });
  const second = getStoredMessageForRetry(remoteJid, messageId, { participant: 'user@lid' });
  for (const hit of [first, second]) {
    assert.ok(hit?.documentMessage);
    assert.equal(hit.documentMessage.caption, 'Mapas EC/ECMWF - 28/07/2026 12z');
    assert.equal(hit.documentMessage.fileName, 'mapas-ec.pdf');
    assert.equal(hit.documentMessage.directPath, '/v/t62.7119/test-doc');
    assert.equal(hit.documentMessage.pageCount, 7);
    assert.deepEqual(Buffer.from(hit.documentMessage.mediaKey), Buffer.from('media-key-1100'));
    assert.deepEqual(Buffer.from(hit.documentMessage.jpegThumbnail), Buffer.from([0xff, 0xd8, 0xff, 0xdb, 0x00, 0x43]));
  }

  const cfg = buildSocketConfig({ state: {}, version: [2, 3000, 0] });
  const viaGetMessage = await cfg.getMessage({ remoteJid, id: messageId, participant: 'user@lid' });
  assert.equal(viaGetMessage.documentMessage.fileName, 'mapas-ec.pdf');
});



test('regression fixtures for artifacts 1100 and 1101 keep independent PDF metadata', async () => {
  const remoteJid = '120363429267054767@g.us';
  const fixtures = [
    {
      messageId: '3EB0D71134C666F6A8908F',
      title: 'Mapas EC/ECMWF - 28/07/2026 12z',
      fileName: 'artifact-1100-mapas-ec.pdf',
      fileLength: 719531,
      pageCount: 7,
      mediaKey: 'media-key-artifact-1100',
    },
    {
      messageId: '3EB07A4C5F5B291F863',
      title: 'Mapas ECENS/ECMWF - 28/07/2026 12z',
      fileName: 'artifact-1101-mapas-ecens.pdf',
      fileLength: 774221,
      pageCount: 9,
      mediaKey: 'media-key-artifact-1101',
    },
  ];

  for (const fixture of fixtures) {
    storeOutboundMessageForRetry(remoteJid, fixture.messageId, makeDocumentMessage(fixture), { messageType: 'document' });
  }

  for (const fixture of fixtures) {
    const stored = getStoredMessageForRetry(remoteJid, fixture.messageId, { participant: 'reader@lid', retryCount: 2 });
    assert.equal(stored.documentMessage.caption, fixture.title);
    assert.equal(stored.documentMessage.fileName, fixture.fileName);
    assert.equal(Number(stored.documentMessage.fileLength), fixture.fileLength);
    assert.equal(stored.documentMessage.pageCount, fixture.pageCount);
    assert.deepEqual(Buffer.from(stored.documentMessage.mediaKey), Buffer.from(fixture.mediaKey));
  }
});

test('outbound validation rejects blank text and blank conversation but accepts document proto', () => {
  assert.throws(() => validateOutboundPayload('chat@g.us', { text: '   ' }), /empty outbound/i);
  assert.throws(() => validateRelayMessage('chat@g.us', proto.Message.fromObject({ conversation: '   ' })), /empty outbound/i);
  assert.doesNotThrow(() => validateRelayMessage('chat@g.us', makeDocumentMessage()));
});

test('message-receipt.update records only receipt event and does not send or relay', () => {
  resetBridgeEventsForTest();
  let sends = 0;
  let relays = 0;
  setBridgeTestSocket({
    sendMessage: async () => { sends += 1; throw new Error('must not send'); },
    relayMessage: async () => { relays += 1; throw new Error('must not relay'); },
  });

  noteMessageConfirmation('3EB07A4C5F5B291F863', {
    source: 'message-receipt.update',
    chatId: '120363429267054767@g.us',
    userJid: '278730509385878@lid',
    readTimestamp: 1785274131,
  });

  assert.equal(sends, 0);
  assert.equal(relays, 0);
  const events = getBridgeEventsForTest().filter(e => e.messageId === '3EB07A4C5F5B291F863');
  assert.equal(events.some(e => e.event === 'message_receipt'), true);
  assert.equal(events.some(e => e.event === 'outbound_send' || e.event === 'retry_relay'), false);
});

test('smax-invalid 479 is recorded as error and not positive confirmation', async () => {
  resetBridgeEventsForTest();
  const waiter = bridge.waitForMessageConfirmations(['3EB0D71134C666F6A8908F'], 200);
  noteMessageConfirmation('3EB0D71134C666F6A8908F', {
    source: 'messages.update',
    chatId: '120363429267054767@g.us',
    status: 0,
    error: '479',
  });
  await assert.rejects(() => waiter, /479/);
  assert.equal(getBridgeEventsForTest().some(e => e.event === 'smax_invalid'), true);
});

test('copy media download failure does not fall back to unsafe native forward', async () => {
  const sourceMsg = {
    key: { remoteJid: 'source@g.us', id: 'source-msg-1' },
    message: { imageMessage: { caption: 'source image', mimetype: 'image/jpeg' } },
  };
  let sent = 0;
  setBridgeTestSocket({
    sendMessage: async () => { sent += 1; return { key: { id: 'unexpected', remoteJid: 'target@g.us' }, message: { conversation: '' } }; },
    relayMessage: async () => { sent += 1; return {}; },
    updateMediaMessage: async () => { throw new Error('download failed'); },
  });
  const result = await copyMessageWithPrefix({ targetChatId: 'target@g.us', prefix: '[Via Teste]' }, sourceMsg);
  assert.equal(result, null);
  assert.equal(sent, 0);
});

test('HTTP /send rejects whitespace-only messages before socket send', async () => {
  let sends = 0;
  setBridgeTestSocket({
    sendMessage: async () => { sends += 1; return { key: { id: 'unexpected', remoteJid: 'chat@g.us' }, message: { conversation: '' } }; },
    relayMessage: async () => { throw new Error('must not relay'); },
  }, 'connected');
  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  try {
    const { port } = server.address();
    const res = await fetch(`http://127.0.0.1:${port}/send`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ chatId: 'chat@g.us', message: '   ' }),
    });
    assert.equal(res.status, 422);
    assert.equal(sends, 0);
  } finally {
    await new Promise(resolve => server.close(resolve));
  }
});

test.after(() => {
  rmSync(process.argv[process.argv.length - 1], { recursive: true, force: true });
});
