import assert from 'node:assert/strict';
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';

process.env.HERMES_WHATSAPP_BRIDGE_TEST = '1';
process.env.WHATSAPP_MEDIA_GROUP_CONFIRM_TIMEOUT_MS = '50';
process.env.WHATSAPP_FORWARD_RULES_FILE = join(tmpdir(), `hermes-forward-rules-${process.pid}.json`);
process.env.WHATSAPP_IGNORE_CHATS_FILE = join(tmpdir(), `hermes-ignore-chats-${process.pid}.json`);
writeFileSync(process.env.WHATSAPP_FORWARD_RULES_FILE, JSON.stringify([
  {
    enabled: true,
    sourceChatId: '120363411618137860@g.us',
    targetChatId: '120363410138419341@g.us',
    forwardFromMe: true,
  },
  {
    enabled: true,
    mode: 'copy_with_prefix',
    prefix: '[Via Luciano Costa]',
    sourceChatId: '120363200265792308@g.us',
    targetChatId: '120363429267054767@g.us',
    forwardFromMe: true,
  },
]));
writeFileSync(process.env.WHATSAPP_IGNORE_CHATS_FILE, JSON.stringify([
  '120363410138419341@g.us',
]));

const bridge = await import('../scripts/whatsapp-bridge/bridge.js');

async function assertRejectsWith(promise, pattern) {
  try {
    await promise;
  } catch (err) {
    assert.match(err.message, pattern);
    return err;
  }
  throw new Error('expected promise to reject');
}

async function testReceiptConfirmsAllIds() {
  const wait = bridge.waitForMessageConfirmations(['img-a', 'img-b'], 500);
  bridge.noteMessageConfirmation('img-a', {
    source: 'message-receipt.update',
    receiptTimestamp: 123,
    userJid: 'user@s.whatsapp.net',
  });
  let settled = false;
  wait.then(() => { settled = true; });
  await new Promise(resolve => setTimeout(resolve, 20));
  assert.equal(settled, false, 'must not resolve before every image id is confirmed');

  bridge.noteMessageConfirmation('img-b', {
    source: 'message-receipt.update',
    receiptTimestamp: 124,
    userJid: 'user@s.whatsapp.net',
  });
  const result = await wait;
  assert.deepEqual(result.confirmed.sort(), ['img-a', 'img-b']);
  assert.deepEqual(result.pending, []);
  assert.equal(result.events.length >= 2, true);
}

async function testStatusConfirmsId() {
  const wait = bridge.waitForMessageConfirmations(['img-c'], 500);
  bridge.noteMessageConfirmation('img-c', {
    source: 'messages.update',
    status: 2,
  });
  const result = await wait;
  assert.deepEqual(result.confirmed, ['img-c']);
}

async function testTimeoutRejectsWithPendingIds() {
  const err = await assertRejectsWith(
    bridge.waitForMessageConfirmations(['img-timeout'], 25),
    /confirmation timed out/,
  );
  assert.deepEqual(err.confirmation.pending, ['img-timeout']);
}

async function testErrorStatusRejects() {
  const wait = bridge.waitForMessageConfirmations(['img-error'], 500);
  bridge.noteMessageConfirmation('img-error', {
    source: 'messages.update',
    status: 0,
    error: 'device-could-not-display',
  });
  const err = await assertRejectsWith(wait, /confirmation failed/);
  assert.equal(err.confirmation.events[0].error, 'device-could-not-display');
}

function testForwardRulesLoad() {
  const rules = bridge.loadForwardRules();
  assert.equal(rules.length, 2);
  assert.equal(rules[0].sourceChatId, '120363411618137860@g.us');
  assert.equal(rules[0].targetChatId, '120363410138419341@g.us');
  assert.equal(rules[0].forwardFromMe, true);
  assert.equal(rules[1].sourceChatId, '120363200265792308@g.us');
  assert.equal(rules[1].targetChatId, '120363429267054767@g.us');
  assert.equal(rules[1].mode, 'copy_with_prefix');
  assert.equal(rules[1].prefix, '[Via Luciano Costa]');
  assert.equal(rules[1].forwardFromMe, true);
}

function testIgnoredChatsLoad() {
  const ignored = bridge.loadIgnoredChatIds();
  assert.equal(ignored.has('120363410138419341@g.us'), true);
  assert.equal(bridge.isIgnoredChat('120363410138419341@g.us'), true);
  assert.equal(bridge.isIgnoredChat('120363411618137860@g.us'), false);
}

function testDocumentMediaPayloadSupportsOptionalJpegThumbnailDataUrl() {
  const pdfPath = join(tmpdir(), `hermes-doc-${process.pid}.pdf`);
  writeFileSync(pdfPath, Buffer.from('%PDF-1.4\n% test pdf\n'));
  const thumbnail = Buffer.from([0xff, 0xd8, 0xff, 0xd9]);
  const payload = bridge.buildSendMediaPayload({
    filePath: pdfPath,
    mediaType: 'document',
    caption: 'ECENS 6z',
    fileName: 'ecens-6z.pdf',
    thumbnailDataUrl: `data:image/jpeg;base64,${thumbnail.toString('base64')}`,
    title: 'ECENS 6z',
    pageCount: 31,
    thumbnailWidth: 480,
    thumbnailHeight: 600,
  });

  assert.equal(Buffer.isBuffer(payload.document), true);
  assert.equal(payload.fileName, 'ecens-6z.pdf');
  assert.equal(payload.caption, 'ECENS 6z');
  assert.equal(payload.mimetype, 'application/pdf');
  assert.equal(payload.title, 'ECENS 6z');
  assert.equal(payload.pageCount, 31);
  assert.equal(payload.thumbnailWidth, 480);
  assert.equal(payload.thumbnailHeight, 600);
  assert.equal(Buffer.isBuffer(payload.jpegThumbnail), true);
  assert.deepEqual(payload.jpegThumbnail, thumbnail);
}

function testDocumentMediaPayloadWithoutThumbnailIsUnchanged() {
  const pdfPath = join(tmpdir(), `hermes-doc-no-thumb-${process.pid}.pdf`);
  writeFileSync(pdfPath, Buffer.from('%PDF-1.4\n% test pdf\n'));
  const payload = bridge.buildSendMediaPayload({
    filePath: pdfPath,
    mediaType: 'document',
    caption: 'ECENS 6z',
    fileName: 'ecens-6z.pdf',
  });

  assert.equal(Object.prototype.hasOwnProperty.call(payload, 'jpegThumbnail'), false);
  assert.deepEqual(Object.keys(payload).sort(), ['caption', 'document', 'fileName', 'mimetype'].sort());
}

function testZipDocumentWithoutThumbnailStillWorks() {
  const zipPath = join(tmpdir(), `hermes-doc-${process.pid}.zip`);
  writeFileSync(zipPath, Buffer.from('PK\x03\x04 test zip\n'));
  const payload = bridge.buildSendMediaPayload({
    filePath: zipPath,
    mediaType: 'document',
    caption: 'Arquivos',
    fileName: 'arquivos.zip',
  });

  assert.equal(Buffer.isBuffer(payload.document), true);
  assert.equal(payload.fileName, 'arquivos.zip');
  assert.equal(payload.caption, 'Arquivos');
  assert.equal(payload.mimetype, 'application/octet-stream');
  assert.equal(Object.prototype.hasOwnProperty.call(payload, 'jpegThumbnail'), false);
  assert.equal(Object.prototype.hasOwnProperty.call(payload, 'title'), false);
  assert.equal(Object.prototype.hasOwnProperty.call(payload, 'pageCount'), false);
  assert.equal(Object.prototype.hasOwnProperty.call(payload, 'thumbnailWidth'), false);
  assert.equal(Object.prototype.hasOwnProperty.call(payload, 'thumbnailHeight'), false);
}

function testDocumentMediaPayloadSupportsRawJpegThumbnailBase64() {
  const pdfPath = join(tmpdir(), `hermes-doc-raw-thumb-${process.pid}.pdf`);
  writeFileSync(pdfPath, Buffer.from('%PDF-1.4\n% test pdf\n'));
  const thumbnail = Buffer.from([0xff, 0xd8, 0xff, 0xd9]);
  const payload = bridge.buildSendMediaPayload({
    filePath: pdfPath,
    mediaType: 'document',
    jpegThumbnailBase64: thumbnail.toString('base64'),
  });

  assert.deepEqual(payload.jpegThumbnail, thumbnail);
}

function testDocumentMediaPayloadRejectsNonJpegThumbnail() {
  const pdfPath = join(tmpdir(), `hermes-doc-bad-thumb-${process.pid}.pdf`);
  writeFileSync(pdfPath, Buffer.from('%PDF-1.4\n% test pdf\n'));
  assert.throws(
    () => bridge.buildSendMediaPayload({
      filePath: pdfPath,
      mediaType: 'document',
      thumbnailDataUrl: `data:image/png;base64,${Buffer.from('not-jpeg').toString('base64')}`,
    }),
    /JPEG data URL/,
  );
}

function testDocumentMediaPayloadRejectsOversizedThumbnail() {
  const pdfPath = join(tmpdir(), `hermes-doc-large-thumb-${process.pid}.pdf`);
  writeFileSync(pdfPath, Buffer.from('%PDF-1.4\n% test pdf\n'));
  const thumbnail = Buffer.concat([
    Buffer.from([0xff, 0xd8]),
    Buffer.alloc(1024 * 101, 0),
    Buffer.from([0xff, 0xd9]),
  ]);
  assert.throws(
    () => bridge.buildSendMediaPayload({
      filePath: pdfPath,
      mediaType: 'document',
      jpegThumbnailBase64: thumbnail.toString('base64'),
    }),
    /too large/,
  );
}

async function testSendMediaEndpointSendsSingleDocumentPayloadWithJpegThumbnail() {
  const pdfPath = join(tmpdir(), `hermes-endpoint-doc-${process.pid}.pdf`);
  writeFileSync(pdfPath, Buffer.from('%PDF-1.4\n% endpoint test pdf\n'));
  const thumbnail = Buffer.from([0xff, 0xd8, 0xff, 0xd9]);
  const sentPayloads = [];
  bridge.setBridgeTestSocket({
    sendMessage: async (chatId, payload) => {
      sentPayloads.push({ chatId, payload });
      return { key: { id: 'sent-doc-with-thumb' } };
    },
  });

  const server = bridge.app.listen(0, '127.0.0.1');
  try {
    await new Promise(resolve => server.once('listening', resolve));
    const { port } = server.address();
    const response = await fetch(`http://127.0.0.1:${port}/send-media`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Host: `127.0.0.1:${port}` },
      body: JSON.stringify({
        chatId: '120363example@g.us',
        filePath: pdfPath,
        mediaType: 'document',
        caption: 'ECENS 6z',
        fileName: 'ecens-6z.pdf',
        thumbnailDataUrl: `data:image/jpeg;base64,${thumbnail.toString('base64')}`,
        title: 'ECENS 6z',
        pageCount: 31,
        thumbnailWidth: 480,
        thumbnailHeight: 600,
      }),
    });
    const body = await response.json();

    assert.equal(response.status, 200);
    assert.equal(body.success, true);
    assert.equal(body.messageId, 'sent-doc-with-thumb');
    assert.equal(body.thumbnailIncluded, true);
    assert.deepEqual(body.documentMetadataFields.sort(), ['pageCount', 'thumbnailHeight', 'thumbnailWidth', 'title'].sort());
    assert.equal(sentPayloads.length, 1, 'must send exactly one WhatsApp message');
    assert.equal(sentPayloads[0].chatId, '120363example@g.us');
    assert.equal(Buffer.isBuffer(sentPayloads[0].payload.document), true);
    assert.equal(sentPayloads[0].payload.fileName, 'ecens-6z.pdf');
    assert.equal(sentPayloads[0].payload.caption, 'ECENS 6z');
    assert.equal(sentPayloads[0].payload.mimetype, 'application/pdf');
    assert.equal(sentPayloads[0].payload.title, 'ECENS 6z');
    assert.equal(sentPayloads[0].payload.pageCount, 31);
    assert.equal(sentPayloads[0].payload.thumbnailWidth, 480);
    assert.equal(sentPayloads[0].payload.thumbnailHeight, 600);
    assert.deepEqual(sentPayloads[0].payload.jpegThumbnail, thumbnail);
    assert.equal(Object.prototype.hasOwnProperty.call(sentPayloads[0].payload, 'image'), false);
  } finally {
    await new Promise(resolve => server.close(resolve));
  }
}

function testSocketConfigEnablesHighQualityLinkPreview() {
  const config = bridge.buildSocketConfig({ state: { creds: {}, keys: {} }, version: [2, 3000, 0] });
  assert.equal(config.generateHighQualityLinkPreview, true);
}

async function testTextUrlSendUsesBaileysPreviewWithoutManualLinkPreview() {
  const sentPayloads = [];
  bridge.setBridgeTestSocket({
    sendMessage: async (chatId, payload) => {
      sentPayloads.push({ chatId, payload });
      return { key: { id: 'sent-url-text' } };
    },
  });

  const server = bridge.app.listen(0, '127.0.0.1');
  try {
    await new Promise(resolve => server.once('listening', resolve));
    const { port } = server.address();
    const response = await fetch(`http://127.0.0.1:${port}/send`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Host: `127.0.0.1:${port}` },
      body: JSON.stringify({
        chatId: '120363example@g.us',
        message: 'Veja https://teko.com.br',
      }),
    });
    const body = await response.json();

    assert.equal(response.status, 200);
    assert.equal(body.success, true);
    assert.equal(sentPayloads.length, 1);
    assert.equal(sentPayloads[0].payload.text.includes('https://teko.com.br'), true);
    assert.equal(Object.prototype.hasOwnProperty.call(sentPayloads[0].payload, 'linkPreview'), false);
    assert.equal(Object.prototype.hasOwnProperty.call(sentPayloads[0].payload, 'jpegThumbnail'), false);
  } finally {
    await new Promise(resolve => server.close(resolve));
  }
}

await testReceiptConfirmsAllIds();
await testStatusConfirmsId();
await testTimeoutRejectsWithPendingIds();
await testErrorStatusRejects();
testForwardRulesLoad();
testIgnoredChatsLoad();
testDocumentMediaPayloadSupportsOptionalJpegThumbnailDataUrl();
testDocumentMediaPayloadWithoutThumbnailIsUnchanged();
testZipDocumentWithoutThumbnailStillWorks();
testDocumentMediaPayloadSupportsRawJpegThumbnailBase64();
testDocumentMediaPayloadRejectsNonJpegThumbnail();
testDocumentMediaPayloadRejectsOversizedThumbnail();
await testSendMediaEndpointSendsSingleDocumentPayloadWithJpegThumbnail();
testSocketConfigEnablesHighQualityLinkPreview();
await testTextUrlSendUsesBaileysPreviewWithoutManualLinkPreview();
console.log('whatsapp media-group confirmation tests OK');
