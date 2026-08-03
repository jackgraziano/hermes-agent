import test from 'node:test';
import assert from 'node:assert/strict';
import os from 'node:os';
import path from 'node:path';
import { mkdtempSync, rmSync, writeFileSync, readFileSync } from 'node:fs';
import { proto } from '@whiskeysockets/baileys';

process.env.HERMES_WHATSAPP_BRIDGE_TEST = '1';
process.env.HERMES_WHATSAPP_MEDIA_GROUP_CONFIRM_TIMEOUT_MS = '1000';
process.env.HERMES_WHATSAPP_MEDIA_GROUP_ITEM_DELAY_MS = '0';
const dir = mkdtempSync(path.join(os.tmpdir(), 'hermes-wa-media-group-'));
process.env.HERMES_WHATSAPP_RETRY_STORE_PATH = path.join(dir, 'retry-message-store.json');
process.argv.push('--session', path.join(dir, 'session'));
await import('./bridge.js');
const helpers = globalThis.__hermesWhatsAppBridgeTest;

test.after(() => rmSync(dir, { recursive: true, force: true }));

function tinyPng(name) {
  const filePath = path.join(dir, name.replace(/\.[^.]+$/, '.jpg'));
  writeFileSync(filePath, Buffer.from('/9j/4AAQSkZJRgABAQAAAQABAAD/2wBDAAgGBgcGBQgHBwcJCQgKDBQNDAsLDBkSEw8UHRofHh0aHBwgJC4nICIsIxwcKDcpLDAxNDQ0Hyc5PTgyPC4zNDL/2wBDAQkJCQwLDBgNDRgyIRwhMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjIyMjL/wAARCAACAAIDASIAAhEBAxEB/8QAHwAAAQUBAQEBAQEAAAAAAAAAAAECAwQFBgcICQoL/8QAtRAAAgEDAwIEAwUFBAQAAAF9AQIDAAQRBRIhMUEGE1FhByJxFDKBkaEII0KxwRVS0fAkM2JyggkKFhcYGRolJicoKSo0NTY3ODk6Q0RFRkdISUpTVFVWV1hZWmNkZWZnaGlqc3R1dnd4eXqDhIWGh4iJipKTlJWWl5iZmqKjpKWmp6ipqrKztLW2t7i5usLDxMXGx8jJytLT1NXW19jZ2uHi4+Tl5ufo6erx8vP09fb3+Pn6/8QAHwEAAwEBAQEBAQEBAQAAAAAAAAECAwQFBgcICQoL/8QAtREAAgECBAQDBAcFBAQAAQJ3AAECAxEEBSExBhJBUQdhcRMiMoEIFEKRobHBCSMzUvAVYnLRChYkNOEl8RcYGRomJygpKjU2Nzg5OkNERUZHSElKU1RVVldYWVpjZGVmZ2hpanN0dXZ3eHl6goOEhYaHiImKkpOUlZaXmJmaoqOkpaanqKmqsrO0tba3uLm6wsPExcbHyMnK0tPU1dbX2Nna4uPk5ebn6Onq8vP09fb3+Pn6/9oADAMBAAIRAxEAPwDi6KKK+ZP3E//Z', 'base64'));
  return filePath;
}

function appHasPostRoute(pathname) {
  return helpers.registeredRoutes?.includes(`POST ${pathname}`);
}

test('health declares media-group, retry-store and fail-closed capabilities', () => {
  const caps = helpers.healthPayload().capabilities;
  assert.equal(caps.media_group_v1, true);
  assert.equal(caps.media_group_confirmation_v2, true);
  assert.equal(caps.retry_store_v1, true);
  assert.equal(caps.empty_message_fail_closed, true);
});

test('POST /send-media-group route exists and fewer than two images are rejected without relay', async () => {
  assert.equal(appHasPostRoute('/send-media-group'), true);
  const relays = [];
  helpers.setBridgeTestSocket({ user: { id: 'bot@s.whatsapp.net' }, relayMessage: async (...args) => relays.push(args), waUploadToServer: async () => ({}) });
  await assert.rejects(() => helpers.sendMediaGroup('120363428592384513@g.us', [{ filePath: tinyPng('one.png'), mediaType: 'image' }], 'caption'), /at least two/i);
  assert.equal(relays.length, 0);
});

test('POST /send-media-group rejects mixed non-image items without relay', async () => {
  const relays = [];
  helpers.setBridgeTestSocket({ user: { id: 'bot@s.whatsapp.net' }, relayMessage: async (...args) => relays.push(args), waUploadToServer: async () => ({}) });
  await assert.rejects(() => helpers.sendMediaGroup('120363428592384513@g.us', [{ filePath: tinyPng('a.png'), mediaType: 'image' }, { filePath: tinyPng('b.pdf'), mediaType: 'document' }], ''), /image items only/i);
  assert.equal(relays.length, 0);
});

test('POST /send-media-group rejects missing files without relay', async () => {
  const relays = [];
  helpers.setBridgeTestSocket({ user: { id: 'bot@s.whatsapp.net' }, relayMessage: async (...args) => relays.push(args), waUploadToServer: async () => ({}) });
  await assert.rejects(() => helpers.sendMediaGroup('120363428592384513@g.us', [{ filePath: tinyPng('a2.png'), mediaType: 'image' }, { filePath: path.join(dir, 'missing.png'), mediaType: 'image' }], ''), /File not found/i);
  assert.equal(relays.length, 0);
});

test('media group relays album and child images with association, retry-store protos, callback correlation, no empty conversation', async () => {
  const relays = [];
  helpers.setBridgeTestSocket({
    user: { id: 'bot@s.whatsapp.net' },
    relayMessage: async (jid, message, opts) => { relays.push({ jid, message, opts }); if (message.imageMessage) setImmediate(() => helpers.noteMessageConfirmation(opts.messageId, { status: proto.WebMessageInfo.Status.SERVER_ACK, chatId: jid })); return { key: { id: opts.messageId, remoteJid: jid } }; },
    waUploadToServer: async () => ({ url: 'https://mmg.whatsapp.net/test', directPath: '/test', mediaKey: Buffer.alloc(32, 1) }),
  });
  const callback = { delivery_id: 'artifact-uuid', artifact_id: 'artifact-uuid', correlation_id: 'artifact-uuid' };
  const sendPromise = helpers.sendMediaGroup('120363428592384513@g.us', [
    { filePath: tinyPng('img1.png'), mediaType: 'image' },
    { filePath: tinyPng('img2.png'), mediaType: 'image' },
  ], 'album caption', callback);
  const result = await sendPromise;
  assert.equal(relays.length, 3);
  assert.equal(result.confirmed, true);
  assert.equal(result.messageIds.length, 3);

  assert.ok(relays[0].message.albumMessage);
  assert.equal(Number(relays[0].message.albumMessage.expectedImageCount), 2);
  assert.ok(relays[1].message.imageMessage);
  assert.ok(relays[2].message.imageMessage);
  assert.equal(relays[1].message.imageMessage.caption, 'album caption');
  assert.equal(relays[2].message.imageMessage.caption || '', '');
  for (const [idx, relay] of relays.slice(1).entries()) {
    const assoc = relay.message.messageContextInfo.messageAssociation;
    assert.equal(assoc.associationType, proto.MessageAssociation.AssociationType.MEDIA_ALBUM);
    assert.equal(assoc.parentMessageKey.id, relays[0].opts.messageId);
    assert.equal(Number(assoc.messageIndex), idx);
  }

  for (const relay of relays) {
    const recovered = await helpers.getStoredMessageForRetry({ remoteJid: relay.jid, id: relay.opts.messageId });
    assert.notEqual(recovered, undefined);
    assert.notEqual(recovered.conversation, '');
  }
  const rawStore = JSON.parse(readFileSync(path.join(dir, 'retry-message-store.json'), 'utf8'));
  for (const messageId of result.messageIds) {
    const entry = rawStore.entries[`120363428592384513@g.us|${messageId}`];
    assert.equal(entry.callback.correlation_id, 'artifact-uuid');
  }
});

test('retry store miss returns undefined and never empty conversation', async () => {
  const recovered = await helpers.getStoredMessageForRetry({ remoteJid: '120363428592384513@g.us', id: 'MISSING-MEDIA-GROUP' });
  assert.equal(recovered, undefined);
});

test('relay of empty album payload is rejected fail-closed', async () => {
  await assert.rejects(() => helpers.relayMessageRawWithTimeout('120363428592384513@g.us', { conversation: '' }, { messageId: 'EMPTY' }), /refusing to relay empty/i);
});

test('confirmation timeout rejects and does not report success or partial fallback', async () => {
  helpers.setBridgeTestSocket({
    user: { id: 'bot@s.whatsapp.net' },
    relayMessage: async (jid, message, opts) => ({ key: { id: opts.messageId, remoteJid: jid } }),
    waUploadToServer: async () => ({ url: 'https://mmg.whatsapp.net/test', directPath: '/test', mediaKey: Buffer.alloc(32, 2) }),
  });
  await assert.rejects(() => helpers.sendMediaGroup('120363428592384513@g.us', [
    { filePath: tinyPng('timeout1.png'), mediaType: 'image' },
    { filePath: tinyPng('timeout2.png'), mediaType: 'image' },
  ], 'timeout caption', { correlation_id: 'timeout-artifact' }), /confirmation timed out/i);
});

test('smax-invalid for child keeps artifact correlation in callback payload', async () => {
  await helpers.retryMessageStore.set('120363428592384513@g.us', 'CHILD-479', Buffer.from(proto.Message.encode(proto.Message.fromObject({ imageMessage: { caption: 'x' } })).finish()).toString('base64'), {
    messageType: 'imageMessage',
    callback: { delivery_id: 'artifact-child', artifact_id: 'artifact-child', correlation_id: 'artifact-child' },
  });
  const payload = await helpers.callbackPayloadFromAsyncError({ key: { id: 'CHILD-479', remoteJid: '120363428592384513@g.us' }, update: { error: { output: { statusCode: 479 }, message: 'smax-invalid' } } });
  assert.equal(payload.delivery_id, 'artifact-child');
  assert.equal(payload.artifact_id, 'artifact-child');
  assert.equal(payload.external_message_id, 'CHILD-479');
  assert.equal(payload.error_type, 'smax_invalid_479');
});
