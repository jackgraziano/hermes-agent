import { strict as assert } from 'node:assert';
import { mkdtempSync, writeFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';

const tmp = mkdtempSync(join(tmpdir(), 'hermes-forward-rules-test-'));
process.env.HERMES_WHATSAPP_BRIDGE_TEST = '1';
process.env.WHATSAPP_FORWARD_RULES_FILE = join(tmp, 'forward-rules.json');
process.env.WHATSAPP_IGNORE_CHATS_FILE = join(tmp, 'ignore-chat-ids.json');
process.argv.push('--session', join(tmp, 'session'));

writeFileSync(process.env.WHATSAPP_FORWARD_RULES_FILE, JSON.stringify([
  {
    name: 'F## -> FMG mensagens',
    enabled: true,
    sourceChatId: '120363411618137860@g.us',
    targetChatId: '120363410138419341@g.us',
    forwardFromMe: true,
  },
  {
    name: 'disabled rule',
    enabled: false,
    sourceChatId: 'disabled@g.us',
    targetChatId: 'target@g.us',
  },
]));
writeFileSync(process.env.WHATSAPP_IGNORE_CHATS_FILE, JSON.stringify([
  '120363410138419341@g.us',
]));

await import('./bridge.js');
const bridge = globalThis.__hermesWhatsAppBridgeTest;

try {
  assert.equal(typeof bridge.loadForwardRules, 'function');
  assert.equal(typeof bridge.forwardMessageByRules, 'function');
  assert.equal(typeof bridge.loadIgnoredChatIds, 'function');
  assert.equal(typeof bridge.isIgnoredChat, 'function');

  const rules = bridge.loadForwardRules();
  assert.equal(rules.length, 1);
  assert.equal(rules[0].name, 'F## -> FMG mensagens');
  assert.equal(rules[0].sourceChatId, '120363411618137860@g.us');
  assert.equal(rules[0].targetChatId, '120363410138419341@g.us');
  assert.equal(rules[0].forwardFromMe, true);

  assert.equal(bridge.isIgnoredChat('120363410138419341@g.us'), true);
  assert.equal(bridge.isIgnoredChat('120363411618137860@g.us'), false);

  const sends = [];
  bridge.setBridgeTestSocket({
    sendMessage: async (chatId, payload) => {
      sends.push({ chatId, payload });
      return { key: { id: `fwd-${sends.length}`, remoteJid: chatId, fromMe: true } };
    },
  });

  const sourceMessage = {
    key: {
      id: 'source-1',
      remoteJid: '120363411618137860@g.us',
      participant: '5511999999999@s.whatsapp.net',
      fromMe: false,
    },
    message: { conversation: 'hello from F##' },
  };

  const result = await bridge.forwardMessageByRules(sourceMessage, sourceMessage.key.remoteJid);
  assert.equal(result.length, 1);
  assert.equal(result[0].ruleName, 'F## -> FMG mensagens');
  assert.equal(result[0].messageId, 'fwd-1');
  assert.deepEqual(sends, [{
    chatId: '120363410138419341@g.us',
    payload: { forward: sourceMessage, force: true },
  }]);

  const fromMeBlocked = {
    key: { ...sourceMessage.key, id: 'source-2', fromMe: true },
    message: { conversation: 'self' },
  };
  await bridge.forwardMessageByRules(fromMeBlocked, fromMeBlocked.key.remoteJid);
  assert.equal(sends.length, 2, 'forwardFromMe=true forwards owner/source self messages');

  writeFileSync(process.env.WHATSAPP_FORWARD_RULES_FILE, JSON.stringify([
    {
      name: 'no self forwards',
      enabled: true,
      sourceChatId: '120363411618137860@g.us',
      targetChatId: '120363410138419341@g.us',
      forwardFromMe: false,
    },
  ]));
  await bridge.forwardMessageByRules(fromMeBlocked, fromMeBlocked.key.remoteJid);
  assert.equal(sends.length, 2, 'forwardFromMe=false skips fromMe source messages');

  console.log('✅ forward-rules tests passed');
} finally {
  rmSync(tmp, { recursive: true, force: true });
}
