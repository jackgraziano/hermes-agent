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

await testReceiptConfirmsAllIds();
await testStatusConfirmsId();
await testTimeoutRejectsWithPendingIds();
await testErrorStatusRejects();
testForwardRulesLoad();
testIgnoredChatsLoad();
console.log('whatsapp media-group confirmation tests OK');
