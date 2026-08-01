#!/usr/bin/env node
/**
 * Hermes Agent WhatsApp Bridge
 *
 * Standalone Node.js process that connects to WhatsApp via Baileys
 * and exposes HTTP endpoints for the Python gateway adapter.
 *
 * Endpoints (matches gateway/platforms/whatsapp.py expectations):
 *   GET  /messages       - Long-poll for new incoming messages
 *   POST /send           - Send a message { chatId, message, replyTo? }
 *   POST /edit           - Edit a sent message { chatId, messageId, message }
 *   POST /send-media     - Send media natively { chatId, filePath, mediaType?, caption?, fileName? }
 *   POST /typing         - Send typing indicator { chatId }
 *   GET  /chat/:id       - Get chat info
 *   GET  /health         - Health check
 *
 * Usage:
 *   node bridge.js --port 3000 --session ~/.hermes/whatsapp/session
 */

import { makeWASocket, useMultiFileAuthState, DisconnectReason, fetchLatestBaileysVersion, fetchLatestWaWebVersion, downloadMediaMessage, generateWAMessage, generateWAMessageFromContent, proto } from '@whiskeysockets/baileys';
import express from 'express';
import { Boom } from '@hapi/boom';
import pino from 'pino';
import path from 'path';
import { mkdirSync, readFileSync, writeFileSync, existsSync, readdirSync, unlinkSync, chmodSync, renameSync } from 'fs';
import { fileURLToPath } from 'url';
import { randomBytes, createHash } from 'crypto';
import { execSync } from 'child_process';
import { tmpdir } from 'os';
import qrcode from 'qrcode-terminal';
import { matchesAllowedUser, parseAllowedUsers } from './allowlist.js';

// Parse CLI args
const args = process.argv.slice(2);
function getArg(name, defaultVal) {
  const idx = args.indexOf(`--${name}`);
  return idx !== -1 && args[idx + 1] ? args[idx + 1] : defaultVal;
}

const WHATSAPP_DEBUG =
  typeof process !== 'undefined' &&
  process.env &&
  typeof process.env.WHATSAPP_DEBUG === 'string' &&
  ['1', 'true', 'yes', 'on'].includes(process.env.WHATSAPP_DEBUG.toLowerCase());

const PORT = parseInt(getArg('port', '3000'), 10);
const SESSION_DIR = getArg('session', path.join(process.env.HOME || '~', '.hermes', 'whatsapp', 'session'));
// Cache directories: the Python gateway passes the profile-aware paths via
// env (HERMES_HOME-aware, new cache/ layout).  Fall back to the legacy
// hardcoded locations for bridges launched outside the gateway.
const IMAGE_CACHE_DIR = process.env.HERMES_IMAGE_CACHE_DIR
  || path.join(process.env.HOME || '~', '.hermes', 'image_cache');
const DOCUMENT_CACHE_DIR = process.env.HERMES_DOCUMENT_CACHE_DIR
  || path.join(process.env.HOME || '~', '.hermes', 'document_cache');
const AUDIO_CACHE_DIR = process.env.HERMES_AUDIO_CACHE_DIR
  || path.join(process.env.HOME || '~', '.hermes', 'audio_cache');

// Self-hash of this script file.  Reported in /health so the Python gateway
// can detect a running bridge that predates the current bridge.js and
// restart it instead of silently reusing stale code (stale-bridge trap:
// `hermes update` updates bridge.js on disk but a long-lived bridge process
// keeps serving the old behavior forever).
let SCRIPT_HASH = '';
try {
  SCRIPT_HASH = createHash('sha256')
    .update(readFileSync(fileURLToPath(import.meta.url)))
    .digest('hex')
    .slice(0, 16);
} catch {}
const PAIR_ONLY = args.includes('--pair-only');
const WHATSAPP_MODE = getArg('mode', process.env.WHATSAPP_MODE || 'self-chat'); // "bot" or "self-chat"
const ALLOWED_USERS = parseAllowedUsers(process.env.WHATSAPP_ALLOWED_USERS || '');
const DEFAULT_REPLY_PREFIX = '⚕ *Hermes Agent*\n────────────\n';
const REPLY_PREFIX = process.env.WHATSAPP_REPLY_PREFIX === undefined
  ? DEFAULT_REPLY_PREFIX
  : process.env.WHATSAPP_REPLY_PREFIX.replace(/\\n/g, '\n');
const MAX_MESSAGE_LENGTH = parseInt(process.env.WHATSAPP_MAX_MESSAGE_LENGTH || '4096', 10);
const CHUNK_DELAY_MS = parseInt(process.env.WHATSAPP_CHUNK_DELAY_MS || '300', 10);
// Per-call timeout for sock.sendMessage(). Baileys occasionally hangs forever
// when uploading media to WhatsApp servers (and, less often, on text sends),
// which pins the bridge's HTTP handler until the upstream aiohttp timeout
// fires. Fail fast instead so the gateway can surface a real error and retry.
const SEND_TIMEOUT_MS = parseInt(process.env.WHATSAPP_SEND_TIMEOUT_MS || '60000', 10);
// Media-group sends must not be reported as posted merely because Baileys
// accepted relayMessage() locally. Wait for WhatsApp/Baileys ACK evidence for
// the child image messages before returning success to callers.
const MEDIA_GROUP_CONFIRM_TIMEOUT_MS = parseInt(process.env.WHATSAPP_MEDIA_GROUP_CONFIRM_TIMEOUT_MS || '20000', 10);
const MEDIA_GROUP_ITEM_DELAY_MS = parseInt(process.env.WHATSAPP_MEDIA_GROUP_ITEM_DELAY_MS || '250', 10);
const FORWARD_RULES_FILE = process.env.WHATSAPP_FORWARD_RULES_FILE
  || path.join(path.dirname(SESSION_DIR), 'forward-rules.json');
const IGNORE_CHATS_FILE = process.env.WHATSAPP_IGNORE_CHATS_FILE
  || path.join(path.dirname(SESSION_DIR), 'ignore-chat-ids.json');
const FORWARD_RULE_DELAY_MS = parseInt(process.env.WHATSAPP_FORWARD_RULE_DELAY_MS || '250', 10);
const RETRY_STORE_RETENTION_MS = parseInt(process.env.WHATSAPP_RETRY_STORE_RETENTION_MS || String(14 * 24 * 60 * 60 * 1000), 10);
const RETRY_STORE_MAX_ENTRIES = parseInt(process.env.WHATSAPP_RETRY_STORE_MAX_ENTRIES || '5000', 10);
const RETRY_STORE_FILE = process.env.WHATSAPP_RETRY_STORE_FILE
  || path.join(path.dirname(SESSION_DIR), 'retry-message-store.json');
const BRIDGE_TEST_MODE = process.env.HERMES_WHATSAPP_BRIDGE_TEST === '1';

// --- Send queue: serialise all sock.sendMessage() calls across concurrent
//     HTTP handlers so a single Baileys socket never has overlapping sends.
//     Overlapping sends are the root cause of cross-chat contamination
//     (#33360) — the WhatsApp protocol-level routing can misdeliver when
//     two sendMessage() Promises race on the same socket. ---
let _sendQueue = Promise.resolve();

function enqueueSend(fn) {
  const task = _sendQueue.then(() => fn(), () => fn());
  _sendQueue = task.catch(() => {});
  return task;
}

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

function sendMessageRawWithTimeout(chatId, payload, options = {}, timeoutMs = SEND_TIMEOUT_MS) {
  validateOutboundPayload(chatId, payload);
  logBridgeEvent('outbound_send', {
    messageId: null,
    target: chatId,
    messageType: messageTypeFromPayload(payload),
    timestamp: Date.now(),
  });
  let timer;
  const timeoutPromise = new Promise((_, reject) => {
    timer = setTimeout(
      () => reject(new Error(`sendMessage timed out after ${timeoutMs / 1000}s`)),
      timeoutMs,
    );
  });
  return Promise.race([sock.sendMessage(chatId, payload, options), timeoutPromise])
    .then((sent) => {
      trackSentMessageId(sent);
      if (sent?.key?.id && sent?.message) {
        storeOutboundMessageForRetry(sent.key.remoteJid || chatId, sent.key.id, sent.message, {
          messageType: messageTypeFromProto(sent.message),
        });
      }
      logBridgeEvent('server_ack', {
        messageId: sent?.key?.id || null,
        target: sent?.key?.remoteJid || chatId,
        messageType: messageTypeFromProto(sent?.message) || messageTypeFromPayload(payload),
        timestamp: Date.now(),
      });
      return sent;
    })
    .finally(() => clearTimeout(timer));
}

function relayMessageRawWithTimeout(chatId, message, options = {}, timeoutMs = SEND_TIMEOUT_MS) {
  validateRelayMessage(chatId, message);
  const messageId = options?.messageId || null;
  if (messageId) {
    storeOutboundMessageForRetry(chatId, messageId, message, { messageType: messageTypeFromProto(message) });
  }
  logBridgeEvent('retry_relay', {
    messageId,
    target: chatId,
    messageType: messageTypeFromProto(message),
    timestamp: Date.now(),
  });
  let timer;
  const timeoutPromise = new Promise((_, reject) => {
    timer = setTimeout(
      () => reject(new Error(`relayMessage timed out after ${timeoutMs / 1000}s`)),
      timeoutMs,
    );
  });
  return Promise.race([sock.relayMessage(chatId, message, options), timeoutPromise])
    .finally(() => clearTimeout(timer));
}

function sendWithTimeout(chatId, payload, timeoutMs = SEND_TIMEOUT_MS) {
  return enqueueSend(() => sendMessageRawWithTimeout(chatId, payload, {}, timeoutMs));
}

function loadForwardRules() {
  if (!existsSync(FORWARD_RULES_FILE)) return [];
  try {
    const raw = readFileSync(FORWARD_RULES_FILE, 'utf8').trim();
    if (!raw) return [];
    const parsed = JSON.parse(raw);
    const rules = Array.isArray(parsed)
      ? parsed
      : Object.entries(parsed).map(([sourceChatId, target]) => (
          typeof target === 'string'
            ? { sourceChatId, targetChatId: target }
            : { sourceChatId, ...target }
        ));
    return rules
      .filter(rule => rule && rule.enabled !== false && rule.sourceChatId && rule.targetChatId)
      .map(rule => ({
        ...rule,
        sourceChatId: normalizeWhatsAppId(String(rule.sourceChatId)),
        targetChatId: normalizeWhatsAppId(String(rule.targetChatId)),
        forwardFromMe: rule.forwardFromMe === true,
      }));
  } catch (err) {
    console.error('[bridge] Failed to load forward rules:', err.message);
    return [];
  }
}

function loadIgnoredChatIds() {
  if (!existsSync(IGNORE_CHATS_FILE)) return new Set();
  try {
    const raw = readFileSync(IGNORE_CHATS_FILE, 'utf8').trim();
    if (!raw) return new Set();
    const parsed = JSON.parse(raw);
    const values = Array.isArray(parsed)
      ? parsed
      : Object.entries(parsed)
          .filter(([, config]) => config === true || (config && config.enabled !== false))
          .map(([chatId]) => chatId);
    return new Set(values.filter(Boolean).map(chatId => normalizeWhatsAppId(String(chatId))));
  } catch (err) {
    console.error('[bridge] Failed to load ignored chat ids:', err.message);
    return new Set();
  }
}

function isIgnoredChat(chatId) {
  return loadIgnoredChatIds().has(chatId);
}

async function copyMessageWithPrefix(rule, msg) {
  const prefix = String(rule.prefix || '').trim();
  const source = getMessageContent(msg);
  const textWithPrefix = (text = '') => {
    const body = String(text || '').trim();
    return body ? `${prefix}\n\n${body}` : prefix;
  };

  const sendTextThenForward = async (reason) => {
    if (prefix) {
      const note = await sendWithTimeout(rule.targetChatId, { text: prefix });
      trackSentMessageId(note);
    }
    const sent = await sendWithTimeout(rule.targetChatId, { forward: msg, force: true });
    trackSentMessageId(sent);
    logBridgeEvent('forward-rule-copy-fallback-forwarded', {
      reason,
      sourceChatId: msg.key.remoteJid,
      targetChatId: rule.targetChatId,
      sourceMessageId: msg.key.id,
      forwardedMessageId: sent?.key?.id || null,
    });
    return sent;
  };

  const skipUnsupported = (reason) => {
    logBridgeEvent('forward-rule-copy-skipped', {
      reason,
      sourceChatId: msg.key.remoteJid,
      targetChatId: rule.targetChatId,
      sourceMessageId: msg.key.id,
      messageTypes: Object.keys(source || {}),
    });
    return null;
  };

  if (source.conversation) {
    return sendWithTimeout(rule.targetChatId, { text: textWithPrefix(source.conversation) });
  }

  if (source.extendedTextMessage?.text) {
    return sendWithTimeout(rule.targetChatId, { text: textWithPrefix(source.extendedTextMessage.text) });
  }

  if (source.imageMessage) {
    try {
      const buf = await downloadMediaMessage(msg, 'buffer', {}, { logger, reuploadRequest: sock.updateMediaMessage });
      return sendWithTimeout(rule.targetChatId, {
        image: buf,
        caption: textWithPrefix(source.imageMessage.caption || ''),
        mimetype: source.imageMessage.mimetype || 'image/jpeg',
      });
    } catch (err) {
      logBridgeEvent('forward-rule-copy-media-failed', {
        mediaType: 'image',
        sourceChatId: msg.key.remoteJid,
        targetChatId: rule.targetChatId,
        sourceMessageId: msg.key.id,
        error: err.message,
      });
      return null;
    }
  }

  if (source.videoMessage) {
    try {
      const buf = await downloadMediaMessage(msg, 'buffer', {}, { logger, reuploadRequest: sock.updateMediaMessage });
      return sendWithTimeout(rule.targetChatId, {
        video: buf,
        caption: textWithPrefix(source.videoMessage.caption || ''),
        mimetype: source.videoMessage.mimetype || 'video/mp4',
        gifPlayback: !!source.videoMessage.gifPlayback,
      });
    } catch (err) {
      logBridgeEvent('forward-rule-copy-media-failed', {
        mediaType: 'video',
        sourceChatId: msg.key.remoteJid,
        targetChatId: rule.targetChatId,
        sourceMessageId: msg.key.id,
        error: err.message,
      });
      return null;
    }
  }

  if (source.documentMessage) {
    try {
      const buf = await downloadMediaMessage(msg, 'buffer', {}, { logger, reuploadRequest: sock.updateMediaMessage });
      return sendWithTimeout(rule.targetChatId, {
        document: buf,
        caption: textWithPrefix(source.documentMessage.caption || ''),
        mimetype: source.documentMessage.mimetype || 'application/octet-stream',
        fileName: source.documentMessage.fileName || 'document',
      });
    } catch (err) {
      logBridgeEvent('forward-rule-copy-media-failed', {
        mediaType: 'document',
        sourceChatId: msg.key.remoteJid,
        targetChatId: rule.targetChatId,
        sourceMessageId: msg.key.id,
        error: err.message,
      });
      return null;
    }
  }

  // WhatsApp audio/sticker/contact/reaction/protocol messages do not support an
  // added caption in the same bubble. Native fallback forwarding can render as
  // an empty/blank message in the destination, so skip these instead.
  return skipUnsupported('unsupported_same_bubble_message_type');
}

async function forwardMessageByRules(msg, chatId) {
  const rules = loadForwardRules().filter(rule => rule.sourceChatId === chatId);
  if (rules.length === 0) return;

  for (const rule of rules) {
    if (!rule.forwardFromMe && msg.key.fromMe) continue;
    if (rule.targetChatId === chatId) continue;
    try {
      const sent = (rule.mode === 'copy_with_prefix' || rule.prefix)
        ? await copyMessageWithPrefix(rule, msg)
        : await sendWithTimeout(rule.targetChatId, { forward: msg, force: true });
      if (!sent) continue;
      trackSentMessageId(sent);
      logBridgeEvent('forward-rule-forwarded', {
        sourceChatId: chatId,
        targetChatId: rule.targetChatId,
        sourceMessageId: msg.key.id,
        forwardedMessageId: sent?.key?.id || null,
        mode: rule.mode || (rule.prefix ? 'copy_with_prefix' : 'native_forward'),
      });
      await sleep(FORWARD_RULE_DELAY_MS);
    } catch (err) {
      logBridgeEvent('forward-rule-failed', {
        sourceChatId: chatId,
        targetChatId: rule.targetChatId,
        sourceMessageId: msg.key.id,
        mode: rule.mode || (rule.prefix ? 'copy_with_prefix' : 'native_forward'),
        error: err.message,
      });
    }
  }
}

function formatOutgoingMessage(message) {
  // In bot mode, messages come from a different number so the prefix is
  // redundant — the sender identity is already clear.  Only prepend in
  // self-chat mode where bot and user share the same number.
  if (WHATSAPP_MODE !== 'self-chat') return message;
  return REPLY_PREFIX ? `${REPLY_PREFIX}${message}` : message;
}

function splitLongMessage(message, maxLength = MAX_MESSAGE_LENGTH) {
  const text = String(message || '');
  if (!text) return [];
  if (!Number.isFinite(maxLength) || maxLength < 1 || text.length <= maxLength) {
    return [text];
  }

  const chunks = [];
  let remaining = text;
  while (remaining.length > maxLength) {
    let splitAt = remaining.lastIndexOf('\n', maxLength);
    if (splitAt < Math.floor(maxLength / 2)) {
      splitAt = remaining.lastIndexOf(' ', maxLength);
    }
    if (splitAt < 1) splitAt = maxLength;

    chunks.push(remaining.slice(0, splitAt).trimEnd());
    remaining = remaining.slice(splitAt).trimStart();
  }
  if (remaining) chunks.push(remaining);
  return chunks;
}

function trackSentMessageId(sent) {
  if (sent?.key?.id) {
    recentlySentIds.add(sent.key.id);
    if (recentlySentIds.size > MAX_RECENT_IDS) {
      recentlySentIds.delete(recentlySentIds.values().next().value);
    }
  }
}


function retryStorePath() {
  return RETRY_STORE_FILE;
}

function retryStoreKey(remoteJid, messageId) {
  return `${String(remoteJid || '')}|${String(messageId || '')}`;
}

function messageTypeFromProto(message) {
  const content = getMessageContent(message) || message;
  if (!content || typeof content !== 'object') return '';
  if (content.conversation || content.extendedTextMessage) return 'text';
  if (content.imageMessage) return 'image';
  if (content.documentMessage) return 'document';
  if (content.videoMessage) return 'video';
  if (content.audioMessage) return 'audio';
  if (content.stickerMessage) return 'sticker';
  if (content.albumMessage) return 'album';
  const keys = Object.keys(content).filter(k => content[k] !== undefined && content[k] !== null);
  return keys[0] || '';
}

function messageTypeFromPayload(payload) {
  if (!payload || typeof payload !== 'object') return '';
  if (payload.text || payload.conversation) return 'text';
  if (payload.image) return 'image';
  if (payload.document) return 'document';
  if (payload.video) return 'video';
  if (payload.audio) return 'audio';
  if (payload.sticker) return 'sticker';
  if (payload.forward) return 'forward';
  return Object.keys(payload).find(k => payload[k] !== undefined && payload[k] !== null) || '';
}

function bufferLikeHasBytes(value) {
  if (!value) return false;
  if (Buffer.isBuffer(value)) return value.length > 0;
  if (value instanceof Uint8Array) return value.byteLength > 0;
  return typeof value === 'string' && value.trim().length > 0;
}

function protoHasUsefulContent(message) {
  const content = getMessageContent(message) || message;
  if (!content || typeof content !== 'object') return false;
  if (typeof content.conversation === 'string') return content.conversation.trim().length > 0;
  if (content.extendedTextMessage) return String(content.extendedTextMessage.text || '').trim().length > 0;
  if (content.imageMessage) return true;
  if (content.videoMessage) return true;
  if (content.audioMessage) return true;
  if (content.stickerMessage) return true;
  if (content.albumMessage) return true;
  if (content.documentMessage) {
    const doc = content.documentMessage;
    return !!(doc.url || doc.directPath || doc.mediaKey || doc.fileSha256 || doc.fileName || doc.title || doc.mimetype);
  }
  return Object.keys(content).some(k => content[k] && typeof content[k] === 'object');
}

function validateOutboundPayload(chatId, payload) {
  const messageType = messageTypeFromPayload(payload);
  let ok = false;
  if (payload && typeof payload === 'object') {
    if (typeof payload.text === 'string') ok = payload.text.trim().length > 0;
    else if (typeof payload.conversation === 'string') ok = payload.conversation.trim().length > 0;
    else if (payload.image) ok = bufferLikeHasBytes(payload.image);
    else if (payload.video) ok = bufferLikeHasBytes(payload.video);
    else if (payload.audio) ok = bufferLikeHasBytes(payload.audio);
    else if (payload.sticker) ok = bufferLikeHasBytes(payload.sticker);
    else if (payload.document) ok = bufferLikeHasBytes(payload.document) && String(payload.mimetype || '').trim().length > 0;
    else if (payload.forward) ok = protoHasUsefulContent(payload.forward?.message || payload.forward);
  }
  if (!ok) {
    logBridgeEvent('outbound_rejected_empty', { messageId: null, target: chatId, messageType, timestamp: Date.now() });
    const err = new Error('empty outbound message rejected');
    err.statusCode = 422;
    throw err;
  }
  return true;
}

function validateRelayMessage(chatId, message) {
  if (!protoHasUsefulContent(message)) {
    logBridgeEvent('outbound_rejected_empty', { messageId: null, target: chatId, messageType: messageTypeFromProto(message), timestamp: Date.now() });
    const err = new Error('empty outbound relay message rejected');
    err.statusCode = 422;
    throw err;
  }
  return true;
}

function readRetryStore() {
  try {
    if (!existsSync(RETRY_STORE_FILE)) return { version: 1, entries: {} };
    const parsed = JSON.parse(readFileSync(RETRY_STORE_FILE, 'utf8'));
    if (!parsed || typeof parsed !== 'object' || !parsed.entries || typeof parsed.entries !== 'object') {
      return { version: 1, entries: {} };
    }
    return parsed;
  } catch (err) {
    logBridgeEvent('retry_store_decode_failed', { messageId: null, target: null, messageType: null, timestamp: Date.now(), error: err.message });
    return { version: 1, entries: {} };
  }
}

function pruneRetryStore(store, now = Date.now()) {
  const entries = Object.entries(store.entries || {})
    .filter(([, entry]) => entry && Number(entry.createdAt || 0) >= now - RETRY_STORE_RETENTION_MS)
    .sort((a, b) => Number(b[1].createdAt || 0) - Number(a[1].createdAt || 0))
    .slice(0, RETRY_STORE_MAX_ENTRIES);
  store.entries = Object.fromEntries(entries);
  return store;
}

function writeRetryStore(store) {
  mkdirSync(path.dirname(RETRY_STORE_FILE), { recursive: true });
  const tmp = `${RETRY_STORE_FILE}.${process.pid}.${Date.now()}.tmp`;
  writeFileSync(tmp, JSON.stringify(pruneRetryStore(store), null, 2), { mode: 0o600 });
  try { chmodSync(tmp, 0o600); } catch {}
  renameSync(tmp, RETRY_STORE_FILE);
  try { chmodSync(RETRY_STORE_FILE, 0o600); } catch {}
}

function storeOutboundMessageForRetry(remoteJid, messageId, message, extra = {}) {
  if (!remoteJid || !messageId || !protoHasUsefulContent(message)) return false;
  try {
    const encoded = Buffer.from(proto.Message.encode(proto.Message.fromObject(message)).finish()).toString('base64');
    const store = readRetryStore();
    store.entries[retryStoreKey(remoteJid, messageId)] = {
      remoteJid: String(remoteJid),
      messageId: String(messageId),
      messageType: extra.messageType || messageTypeFromProto(message),
      createdAt: Date.now(),
      protobufBase64: encoded,
    };
    writeRetryStore(store);
    return true;
  } catch (err) {
    logBridgeEvent('retry_store_write_failed', { messageId, target: remoteJid, messageType: messageTypeFromProto(message), timestamp: Date.now(), error: err.message });
    return false;
  }
}

function getStoredMessageForRetry(remoteJid, messageId, extra = {}) {
  const store = readRetryStore();
  const entry = store.entries?.[retryStoreKey(remoteJid, messageId)];
  const participant = extra.participant || null;
  const retryCount = extra.retryCount ?? null;
  if (!entry) {
    logBridgeEvent('retry_store_miss', { messageId, target: remoteJid, messageType: null, participant, retryCount, timestamp: Date.now() });
    return undefined;
  }
  try {
    const decoded = proto.Message.decode(Buffer.from(entry.protobufBase64, 'base64'));
    if (!protoHasUsefulContent(decoded)) throw new Error('stored retry message has no useful content');
    logBridgeEvent('retry_store_hit', { messageId, target: remoteJid, messageType: entry.messageType || messageTypeFromProto(decoded), participant, retryCount, timestamp: Date.now() });
    return decoded;
  } catch (err) {
    logBridgeEvent('retry_store_decode_failed', { messageId, target: remoteJid, messageType: entry.messageType || null, participant, retryCount, timestamp: Date.now(), error: err.message });
    return undefined;
  }
}

function normalizeWhatsAppId(value) {
  if (!value) return '';
  return String(value).replace(':', '@');
}

function getMessageContent(msg) {
  const content = msg?.message || msg || {};
  if (content.ephemeralMessage?.message) return content.ephemeralMessage.message;
  if (content.viewOnceMessage?.message) return content.viewOnceMessage.message;
  if (content.viewOnceMessageV2?.message) return content.viewOnceMessageV2.message;
  if (content.documentWithCaptionMessage?.message) return content.documentWithCaptionMessage.message;
  if (content.templateMessage?.hydratedTemplate) return content.templateMessage.hydratedTemplate;
  if (content.buttonsMessage) return content.buttonsMessage;
  if (content.listMessage) return content.listMessage;
  return content;
}

function getContextInfo(messageContent) {
  if (!messageContent || typeof messageContent !== 'object') return {};
  for (const value of Object.values(messageContent)) {
    if (value && typeof value === 'object' && value.contextInfo) {
      return value.contextInfo;
    }
  }
  return {};
}

mkdirSync(SESSION_DIR, { recursive: true });

// Build LID → phone reverse map from session files (lid-mapping-{phone}.json)
function buildLidMap() {
  const map = {};
  try {
    for (const f of readdirSync(SESSION_DIR)) {
      const m = f.match(/^lid-mapping-(\d+)\.json$/);
      if (!m) continue;
      const phone = m[1];
      const lid = JSON.parse(readFileSync(path.join(SESSION_DIR, f), 'utf8'));
      if (lid) map[String(lid)] = phone;
    }
  } catch {}
  return map;
}
let lidToPhone = buildLidMap();

const logger = pino({ level: 'warn' });

// Message queue for polling
const messageQueue = [];
const MAX_QUEUE_SIZE = 100;

// Track recently sent message IDs to prevent echo-back loops with media
const recentlySentIds = new Set();
const MAX_RECENT_IDS = 50;

// ACK/receipt observability for outgoing sends. For group chats Baileys usually
// emits message-receipt.update (participant receipt) instead of messages.update
// status, so media-group confirmation must listen to both.
const latestMessageConfirmations = new Map();
const pendingMessageConfirmations = new Map();

const bridgeEventsForTest = [];

function logBridgeEvent(event, fields = {}) {
  const normalized = { event, messageId: fields.messageId ?? fields.id ?? null, target: fields.target ?? fields.chatId ?? null, messageType: fields.messageType ?? null, timestamp: fields.timestamp ?? fields.at ?? Date.now(), participant: fields.participant ?? fields.userJid ?? null, ...fields };
  if (BRIDGE_TEST_MODE) bridgeEventsForTest.push(normalized);
  try {
    console.log(`[bridge] ${event}`, JSON.stringify(fields));
  } catch {
    console.log(`[bridge] ${event}`);
  }
}

function getBridgeEventsForTest() { return bridgeEventsForTest.slice(); }
function resetBridgeEventsForTest() { bridgeEventsForTest.splice(0, bridgeEventsForTest.length); }

function confirmationIsPositive(evidence) {
  if (!evidence) return false;
  if (evidence.status >= proto.WebMessageInfo.Status.SERVER_ACK) return true;
  if (evidence.receiptTimestamp || evidence.readTimestamp || evidence.playedTimestamp) return true;
  return false;
}

function noteMessageConfirmation(messageId, evidence = {}) {
  if (!messageId) return;
  const normalized = String(messageId);
  const event = { id: normalized, at: Date.now(), ...evidence };
  latestMessageConfirmations.set(normalized, event);
  if (latestMessageConfirmations.size > 500) {
    const first = latestMessageConfirmations.keys().next().value;
    latestMessageConfirmations.delete(first);
  }

  if (event.source === 'message-receipt.update') {
    logBridgeEvent('message_receipt', {
      messageId: normalized,
      target: event.chatId,
      messageType: null,
      participant: event.userJid,
      timestamp: event.at,
      receiptTimestamp: event.receiptTimestamp,
      readTimestamp: event.readTimestamp,
    });
  } else if (String(event.error || '') === '479') {
    logBridgeEvent('smax_invalid', {
      messageId: normalized,
      target: event.chatId,
      messageType: null,
      participant: event.participant || event.userJid || null,
      timestamp: event.at,
      status: event.status,
      error: event.error,
    });
  } else if (confirmationIsPositive(event)) {
    logBridgeEvent('server_ack', {
      messageId: normalized,
      target: event.chatId,
      messageType: null,
      participant: event.participant || event.userJid || null,
      timestamp: event.at,
      status: event.status,
    });
  }
  logBridgeEvent('message-confirmation', event);

  const waiters = pendingMessageConfirmations.get(normalized);
  if (!waiters) return;
  for (const waiter of Array.from(waiters)) {
    waiter.events.push(event);
    if (event.status === proto.WebMessageInfo.Status.ERROR || event.error) {
      waiter.errors.push(event);
    } else if (confirmationIsPositive(event)) {
      waiter.pending.delete(normalized);
      waiter.confirmed[normalized] = event;
    }
    maybeFinishConfirmationWaiter(waiter);
  }
}

function maybeFinishConfirmationWaiter(waiter) {
  if (waiter.done) return;
  if (waiter.errors.length) {
    waiter.done = true;
    clearTimeout(waiter.timer);
    unregisterConfirmationWaiter(waiter);
    const err = new Error(`message confirmation failed for ${waiter.errors[0].id}: ${waiter.errors[0].error || waiter.errors[0].status}`);
    err.confirmation = confirmationSnapshot(waiter);
    waiter.reject(err);
    return;
  }
  if (waiter.pending.size === 0) {
    waiter.done = true;
    clearTimeout(waiter.timer);
    unregisterConfirmationWaiter(waiter);
    waiter.resolve(confirmationSnapshot(waiter));
  }
}

function confirmationSnapshot(waiter) {
  return {
    confirmed: Object.keys(waiter.confirmed),
    pending: Array.from(waiter.pending),
    events: waiter.events,
  };
}

function unregisterConfirmationWaiter(waiter) {
  for (const id of waiter.ids) {
    const set = pendingMessageConfirmations.get(id);
    if (!set) continue;
    set.delete(waiter);
    if (set.size === 0) pendingMessageConfirmations.delete(id);
  }
}

function waitForMessageConfirmations(ids, timeoutMs = MEDIA_GROUP_CONFIRM_TIMEOUT_MS) {
  const wanted = Array.from(new Set((ids || []).filter(Boolean).map(String)));
  if (!wanted.length) return Promise.resolve({ confirmed: [], pending: [], events: [] });

  return new Promise((resolve, reject) => {
    const waiter = {
      ids: wanted,
      pending: new Set(wanted),
      confirmed: {},
      events: [],
      errors: [],
      done: false,
      resolve,
      reject,
      timer: null,
    };

    for (const id of wanted) {
      if (!pendingMessageConfirmations.has(id)) pendingMessageConfirmations.set(id, new Set());
      pendingMessageConfirmations.get(id).add(waiter);
      const existing = latestMessageConfirmations.get(id);
      if (confirmationIsPositive(existing)) {
        waiter.pending.delete(id);
        waiter.confirmed[id] = existing;
        waiter.events.push(existing);
      }
    }

    waiter.timer = setTimeout(() => {
      if (waiter.done) return;
      waiter.done = true;
      unregisterConfirmationWaiter(waiter);
      const err = new Error(`message confirmation timed out after ${timeoutMs}ms`);
      err.confirmation = confirmationSnapshot(waiter);
      reject(err);
    }, timeoutMs);

    maybeFinishConfirmationWaiter(waiter);
  });
}

let sock = null;
let connectionState = 'disconnected';

function setBridgeTestSocket(mockSock, state = 'connected') {
  if (!BRIDGE_TEST_MODE) {
    throw new Error('setBridgeTestSocket is only available when HERMES_WHATSAPP_BRIDGE_TEST=1');
  }
  sock = mockSock;
  connectionState = state;
}

function buildSocketConfig({ state, version }) {
  return {
    version,
    auth: state,
    logger,
    printQRInTerminal: false,
    browser: ['Hermes Agent', 'Chrome', '120.0'],
    syncFullHistory: false,
    markOnlineOnConnect: false,
    // Let Baileys request the official high-quality URL preview from the
    // paired phone. Do not construct manual linkPreview payloads in /send.
    generateHighQualityLinkPreview: true,
    // Required for Baileys 7.x retry handshakes. Return only the original
    // proto.IMessage from the persistent retry store. On miss, fail closed with
    // undefined; never synthesize a blank `{ conversation: '' }` placeholder.
    getMessage: async (key = {}) => {
      const remoteJid = key.remoteJid || key.chatId || '';
      const messageId = key.id || key.messageId || '';
      const participant = key.participant || key.userJid || null;
      const retryCount = key.retryCount ?? key.retry_count ?? null;
      logBridgeEvent('retry_requested', { messageId, target: remoteJid, messageType: null, participant, retryCount, timestamp: Date.now() });
      const stored = getStoredMessageForRetry(remoteJid, messageId, { participant, retryCount });
      if (!stored) {
        logBridgeEvent('retry_message_missing', { messageId, target: remoteJid, messageType: null, participant, retryCount, timestamp: Date.now() });
        return undefined;
      }
      return stored;
    },
  };
}

async function startSocket() {
  const { state, saveCreds } = await useMultiFileAuthState(SESSION_DIR);
  let version;
  try {
    const waWeb = await fetchLatestWaWebVersion();
    version = waWeb.version;
    console.log(`🌐 Using WhatsApp Web version ${version.join('.')} from fetchLatestWaWebVersion()`);
  } catch (error) {
    const baileys = await fetchLatestBaileysVersion();
    version = baileys.version;
    console.log(`🌐 Using WhatsApp Web version ${version.join('.')} from fetchLatestBaileysVersion fallback`);
  }

  sock = makeWASocket(buildSocketConfig({ state, version }));

  sock.ev.on('creds.update', () => { saveCreds(); lidToPhone = buildLidMap(); });

  sock.ev.on('messages.update', (updates) => {
    for (const update of updates || []) {
      const id = update?.key?.id;
      if (!id) continue;
      const status = update?.update?.status;
      const error = update?.update?.messageStubParameters?.[0];
      if (typeof status !== 'undefined' || error) {
        noteMessageConfirmation(id, {
          source: 'messages.update',
          chatId: update?.key?.remoteJid,
          status,
          error,
          messageTimestamp: update?.update?.messageTimestamp,
        });
      }
    }
  });

  sock.ev.on('message-receipt.update', (updates) => {
    for (const update of updates || []) {
      const id = update?.key?.id;
      if (!id) continue;
      noteMessageConfirmation(id, {
        source: 'message-receipt.update',
        chatId: update?.key?.remoteJid,
        userJid: update?.receipt?.userJid,
        receiptTimestamp: update?.receipt?.receiptTimestamp,
        readTimestamp: update?.receipt?.readTimestamp,
        playedTimestamp: update?.receipt?.playedTimestamp,
      });
    }
  });

  sock.ev.on('connection.update', (update) => {
    const { connection, lastDisconnect, qr } = update;

    if (qr) {
      console.log('\n📱 Scan this QR code with WhatsApp on your phone:\n');
      qrcode.generate(qr, { small: true });
      console.log('\nWaiting for scan...\n');
    }

    if (connection === 'close') {
      const reason = new Boom(lastDisconnect?.error)?.output?.statusCode;
      connectionState = 'disconnected';

      if (reason === DisconnectReason.loggedOut) {
        console.log('❌ Logged out. Delete session and restart to re-authenticate.');
        process.exit(1);
      } else {
        // 515 = restart requested (common after pairing). Always reconnect.
        if (reason === 515) {
          console.log('↻ WhatsApp requested restart (code 515). Reconnecting...');
        } else {
          console.log(`⚠️  Connection closed (reason: ${reason}). Reconnecting in 3s...`);
        }
        setTimeout(startSocket, reason === 515 ? 1000 : 3000);
      }
    } else if (connection === 'open') {
      connectionState = 'connected';
      console.log('✅ WhatsApp connected!');
      if (PAIR_ONLY) {
        console.log('✅ Pairing complete. Credentials saved.');
        // Give Baileys a moment to flush creds, then exit cleanly
        setTimeout(() => process.exit(0), 2000);
      }
    }
  });

  sock.ev.on('messages.upsert', async ({ messages, type }) => {
    // In self-chat mode, your own messages commonly arrive as 'append' rather
    // than 'notify'. Accept both and filter agent echo-backs below.
    if (type !== 'notify' && type !== 'append') return;

    const botIds = Array.from(new Set([
      normalizeWhatsAppId(sock.user?.id),
      normalizeWhatsAppId(sock.user?.lid),
    ].filter(Boolean)));

    for (const msg of messages) {
      if (!msg.message) continue;

      const chatId = msg.key.remoteJid;
      if (WHATSAPP_DEBUG) {
        try {
          console.log(JSON.stringify({
            event: 'upsert', type,
            fromMe: !!msg.key.fromMe, chatId,
            senderId: msg.key.participant || chatId,
            messageKeys: Object.keys(msg.message || {}),
          }));
        } catch {}
      }
      const senderId = msg.key.participant || chatId;
      const isGroup = chatId.endsWith('@g.us');
      const senderNumber = senderId.replace(/@.*/, '');

      // Source-to-target forwarding rules are operational automation, not agent
      // intake. Run them before allowlist rejection so a configured source group
      // can be mirrored without exposing its messages to the Python agent queue.
      if (isGroup) {
        await forwardMessageByRules(msg, chatId);
      }

      if (isIgnoredChat(chatId)) {
        logBridgeEvent('ignored', {
          reason: 'ignored_chat',
          chatId,
          senderId,
          messageId: msg.key.id,
        });
        continue;
      }

      // Handle fromMe messages based on mode
      if (msg.key.fromMe) {
        if (isGroup || chatId.includes('status')) continue;

        if (WHATSAPP_MODE === 'bot') {
          // Bot mode: separate number. ALL fromMe are echo-backs of our own replies — skip.
          continue;
        }

        // Self-chat mode: only allow messages in the user's own self-chat
        // WhatsApp now uses LID (Linked Identity Device) format: 67427329167522@lid
        // AND classic format: 34652029134@s.whatsapp.net
        // sock.user has both: { id: "number:10@s.whatsapp.net", lid: "lid_number:10@lid" }
        const myNumber = (sock.user?.id || '').replace(/:.*@/, '@').replace(/@.*/, '');
        const myLid = (sock.user?.lid || '').replace(/:.*@/, '@').replace(/@.*/, '');
        const chatNumber = chatId.replace(/@.*/, '');
        const isSelfChat = (myNumber && chatNumber === myNumber) || (myLid && chatNumber === myLid);
        if (!isSelfChat) continue;
      }

      // Handle !fromMe messages (from other people) based on mode.
      // Self-chat mode only responds to the user's own messages to
      // themselves — stranger DMs / group pings must never reach the
      // Python gateway, otherwise a pairing-code reply fires in response
      // to arbitrary incoming messages (#8389).
      if (!msg.key.fromMe) {
        if (WHATSAPP_MODE === 'self-chat') {
          try {
            console.log(JSON.stringify({
              event: 'ignored',
              reason: 'self_chat_mode_rejects_non_self',
              chatId,
              senderId,
            }));
          } catch {}
          continue;
        }
        if (!matchesAllowedUser(senderId, ALLOWED_USERS, SESSION_DIR)) {
          try {
            console.log(JSON.stringify({
              event: 'ignored',
              reason: 'allowlist_mismatch',
              chatId,
              senderId,
            }));
          } catch {}
          continue;
        }
      }

      const messageContent = getMessageContent(msg);
      const contextInfo = getContextInfo(messageContent);
      const mentionedIds = Array.from(new Set((contextInfo?.mentionedJid || []).map(normalizeWhatsAppId).filter(Boolean)));
      const quotedMessageId = contextInfo?.stanzaId || null;
      const quotedParticipant = normalizeWhatsAppId(contextInfo?.participant || '') || null;
      const quotedRemoteJid = normalizeWhatsAppId(contextInfo?.remoteJid || '') || null;
      const hasQuotedMessage = !!contextInfo?.quotedMessage;

      // Extract message body
      let body = '';
      let hasMedia = false;
      let mediaType = '';
      const mediaUrls = [];

      if (messageContent.conversation) {
        body = messageContent.conversation;
      } else if (messageContent.extendedTextMessage?.text) {
        body = messageContent.extendedTextMessage.text;
      } else if (messageContent.imageMessage) {
        body = messageContent.imageMessage.caption || '';
        hasMedia = true;
        mediaType = 'image';
        try {
          const buf = await downloadMediaMessage(msg, 'buffer', {}, { logger, reuploadRequest: sock.updateMediaMessage });
          const mime = messageContent.imageMessage.mimetype || 'image/jpeg';
          const extMap = { 'image/jpeg': '.jpg', 'image/png': '.png', 'image/webp': '.webp', 'image/gif': '.gif' };
          const ext = extMap[mime] || '.jpg';
          mkdirSync(IMAGE_CACHE_DIR, { recursive: true });
          const filePath = path.join(IMAGE_CACHE_DIR, `img_${randomBytes(6).toString('hex')}${ext}`);
          writeFileSync(filePath, buf);
          mediaUrls.push(filePath);
        } catch (err) {
          console.error('[bridge] Failed to download image:', err.message);
        }
      } else if (messageContent.videoMessage) {
        body = messageContent.videoMessage.caption || '';
        hasMedia = true;
        mediaType = 'video';
        try {
          const buf = await downloadMediaMessage(msg, 'buffer', {}, { logger, reuploadRequest: sock.updateMediaMessage });
          const mime = messageContent.videoMessage.mimetype || 'video/mp4';
          const ext = mime.includes('mp4') ? '.mp4' : '.mkv';
          mkdirSync(DOCUMENT_CACHE_DIR, { recursive: true });
          const filePath = path.join(DOCUMENT_CACHE_DIR, `vid_${randomBytes(6).toString('hex')}${ext}`);
          writeFileSync(filePath, buf);
          mediaUrls.push(filePath);
        } catch (err) {
          console.error('[bridge] Failed to download video:', err.message);
        }
      } else if (messageContent.audioMessage || messageContent.pttMessage) {
        hasMedia = true;
        mediaType = messageContent.pttMessage ? 'ptt' : 'audio';
        try {
          const audioMsg = messageContent.pttMessage || messageContent.audioMessage;
          const buf = await downloadMediaMessage(msg, 'buffer', {}, { logger, reuploadRequest: sock.updateMediaMessage });
          const mime = audioMsg.mimetype || 'audio/ogg';
          const ext = mime.includes('ogg') ? '.ogg' : mime.includes('mp4') ? '.m4a' : '.ogg';
          mkdirSync(AUDIO_CACHE_DIR, { recursive: true });
          const filePath = path.join(AUDIO_CACHE_DIR, `aud_${randomBytes(6).toString('hex')}${ext}`);
          writeFileSync(filePath, buf);
          mediaUrls.push(filePath);
        } catch (err) {
          console.error('[bridge] Failed to download audio:', err.message);
        }
      } else if (messageContent.documentMessage) {
        body = messageContent.documentMessage.caption || '';
        hasMedia = true;
        mediaType = 'document';
        const fileName = messageContent.documentMessage.fileName || 'document';
        try {
          const buf = await downloadMediaMessage(msg, 'buffer', {}, { logger, reuploadRequest: sock.updateMediaMessage });
          mkdirSync(DOCUMENT_CACHE_DIR, { recursive: true });
          const safeFileName = path.basename(fileName).replace(/[^a-zA-Z0-9._-]/g, '_');
          const filePath = path.join(DOCUMENT_CACHE_DIR, `doc_${randomBytes(6).toString('hex')}_${safeFileName}`);
          writeFileSync(filePath, buf);
          mediaUrls.push(filePath);
        } catch (err) {
          console.error('[bridge] Failed to download document:', err.message);
        }
      }

      // For media without caption, use a placeholder so the API message is never empty
      if (hasMedia && !body) {
        body = `[${mediaType} received]`;
      }

      // Ignore Hermes' own reply messages in self-chat mode to avoid loops.
      if (msg.key.fromMe && ((REPLY_PREFIX && body.startsWith(REPLY_PREFIX)) || recentlySentIds.has(msg.key.id))) {
        if (WHATSAPP_DEBUG) {
          try { console.log(JSON.stringify({ event: 'ignored', reason: 'agent_echo', chatId, messageId: msg.key.id })); } catch {}
        }
        continue;
      }

      // Skip empty messages
      if (!body && !hasMedia) {
        if (WHATSAPP_DEBUG) {
          try { 
            console.log(JSON.stringify({ event: 'ignored', reason: 'empty', chatId, messageKeys: Object.keys(msg.message || {}) })); 
          } catch (err) {
            console.error('Failed to log empty message event:', err);
          }
        }
        continue;
      }

      const event = {
        messageId: msg.key.id,
        chatId,
        senderId,
        senderName: msg.pushName || senderNumber,
        chatName: isGroup ? (chatId.split('@')[0]) : (msg.pushName || senderNumber),
        isGroup,
        body,
        hasMedia,
        mediaType,
        mediaUrls,
        mentionedIds,
        quotedMessageId,
        quotedParticipant,
        quotedRemoteJid,
        hasQuotedMessage,
        botIds,
        timestamp: msg.messageTimestamp,
      };

      messageQueue.push(event);
      if (messageQueue.length > MAX_QUEUE_SIZE) {
        messageQueue.shift();
      }
    }
  });
}

// HTTP server
const app = express();
app.use(express.json({ limit: process.env.WHATSAPP_BRIDGE_JSON_LIMIT || '1mb' }));

// Host-header validation — defends against DNS rebinding.
// The bridge binds loopback-only (127.0.0.1) but a victim browser on
// the same machine could be tricked into fetching from an attacker
// hostname that TTL-flips to 127.0.0.1. Reject any request whose Host
// header doesn't resolve to a loopback alias.
// See GHSA-ppp5-vxwm-4cf7.
const _ACCEPTED_HOST_VALUES = new Set([
  'localhost',
  '127.0.0.1',
  '[::1]',
  '::1',
]);

app.use((req, res, next) => {
  const raw = (req.headers.host || '').trim();
  if (!raw) {
    return res.status(400).json({ error: 'Missing Host header' });
  }
  // Strip port suffix: "localhost:3000" → "localhost"
  const hostOnly = (raw.includes(':')
    ? raw.substring(0, raw.lastIndexOf(':'))
    : raw
  ).replace(/^\[|\]$/g, '').toLowerCase();
  if (!_ACCEPTED_HOST_VALUES.has(hostOnly)) {
    return res.status(400).json({
      error: 'Invalid Host header. Bridge accepts loopback hosts only.',
    });
  }
  next();
});

// Poll for new messages (long-poll style)
app.get('/messages', (req, res) => {
  const msgs = messageQueue.splice(0, messageQueue.length);
  res.json(msgs);
});

// Send a message
app.post('/send', async (req, res) => {
  if (!sock || connectionState !== 'connected') {
    return res.status(503).json({ error: 'Not connected to WhatsApp' });
  }

  const { chatId, message, replyTo } = req.body;
  if (!chatId || typeof message !== 'string') {
    return res.status(400).json({ error: 'chatId and message are required' });
  }

  try {
    validateOutboundPayload(chatId, { text: message });
    const chunks = splitLongMessage(formatOutgoingMessage(message));
    const messageIds = [];
    for (let i = 0; i < chunks.length; i += 1) {
      const sent = await sendWithTimeout(chatId, { text: chunks[i] });
      trackSentMessageId(sent);
      if (sent?.key?.id) messageIds.push(sent.key.id);
      if (chunks.length > 1 && i < chunks.length - 1) {
        await sleep(CHUNK_DELAY_MS);
      }
    }

    res.json({
      success: true,
      messageId: messageIds[messageIds.length - 1],
      messageIds,
    });
  } catch (err) {
    res.status(err.statusCode || 500).json({ error: err.message });
  }
});

// Edit a previously sent message
app.post('/edit', async (req, res) => {
  if (!sock || connectionState !== 'connected') {
    return res.status(503).json({ error: 'Not connected to WhatsApp' });
  }

  const { chatId, messageId, message } = req.body;
  if (!chatId || !messageId || typeof message !== 'string') {
    return res.status(400).json({ error: 'chatId, messageId, and message are required' });
  }

  try {
    validateOutboundPayload(chatId, { text: message });
    const key = { id: messageId, fromMe: true, remoteJid: chatId };
    const chunks = splitLongMessage(formatOutgoingMessage(message));
    const messageIds = [];

    await sendWithTimeout(chatId, { text: chunks[0], edit: key });
    if (chunks.length > 1) {
      for (let i = 1; i < chunks.length; i += 1) {
        const sent = await sendWithTimeout(chatId, { text: chunks[i] });
        trackSentMessageId(sent);
        if (sent?.key?.id) messageIds.push(sent.key.id);
        if (i < chunks.length - 1) {
          await sleep(CHUNK_DELAY_MS);
        }
      }
    }

    res.json({ success: true, messageIds });
  } catch (err) {
    res.status(err.statusCode || 500).json({ error: err.message });
  }
});

// MIME type map and media type inference for /send-media
const MIME_MAP = {
  jpg: 'image/jpeg', jpeg: 'image/jpeg', png: 'image/png',
  webp: 'image/webp', gif: 'image/gif',
  mp4: 'video/mp4', mov: 'video/quicktime', avi: 'video/x-msvideo',
  mkv: 'video/x-matroska', '3gp': 'video/3gpp',
  pdf: 'application/pdf',
  doc: 'application/msword',
  docx: 'application/vnd.openxmlformats-officedocument.wordprocessingml.document',
  xlsx: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
};

const MAX_JPEG_THUMBNAIL_BYTES = parseInt(process.env.WHATSAPP_MAX_JPEG_THUMBNAIL_BYTES || '102400', 10);

function inferMediaType(ext) {
  if (['jpg', 'jpeg', 'png', 'webp', 'gif'].includes(ext)) return 'image';
  if (['mp4', 'mov', 'avi', 'mkv', '3gp'].includes(ext)) return 'video';
  if (['ogg', 'opus', 'mp3', 'wav', 'm4a'].includes(ext)) return 'audio';
  return 'document';
}

function imagePayloadFromPath(filePath, caption) {
  if (!existsSync(filePath)) {
    const err = new Error(`File not found: ${filePath}`);
    err.statusCode = 404;
    throw err;
  }
  const buffer = readFileSync(filePath);
  const ext = filePath.toLowerCase().split('.').pop();
  return {
    image: buffer,
    caption: caption || undefined,
    mimetype: MIME_MAP[ext] || 'image/jpeg',
  };
}

function isJpegBuffer(buffer) {
  return Buffer.isBuffer(buffer)
    && buffer.length >= 4
    && buffer[0] === 0xff
    && buffer[1] === 0xd8
    && buffer[buffer.length - 2] === 0xff
    && buffer[buffer.length - 1] === 0xd9;
}

function decodeOptionalJpegThumbnail({ thumbnailDataUrl, jpegThumbnailBase64 } = {}) {
  const hasDataUrl = typeof thumbnailDataUrl === 'string' && thumbnailDataUrl.trim() !== '';
  const hasBase64 = typeof jpegThumbnailBase64 === 'string' && jpegThumbnailBase64.trim() !== '';
  if (!hasDataUrl && !hasBase64) return undefined;
  if (hasDataUrl && hasBase64) {
    const err = new Error('Provide only one thumbnail field: thumbnailDataUrl or jpegThumbnailBase64');
    err.statusCode = 400;
    throw err;
  }

  let base64;
  if (hasDataUrl) {
    const match = thumbnailDataUrl.trim().match(/^data:image\/(?:jpeg|jpg);base64,([A-Za-z0-9+/=\r\n]+)$/i);
    if (!match) {
      const err = new Error('thumbnailDataUrl must be a JPEG data URL: data:image/jpeg;base64,...');
      err.statusCode = 400;
      throw err;
    }
    base64 = match[1];
  } else {
    base64 = jpegThumbnailBase64.trim();
    if (base64.startsWith('data:')) {
      const err = new Error('jpegThumbnailBase64 must contain raw base64 only; use thumbnailDataUrl for data URLs');
      err.statusCode = 400;
      throw err;
    }
    if (!/^[A-Za-z0-9+/=\r\n]+$/.test(base64)) {
      const err = new Error('jpegThumbnailBase64 must be valid base64');
      err.statusCode = 400;
      throw err;
    }
  }

  const buffer = Buffer.from(base64.replace(/\s/g, ''), 'base64');
  if (!buffer.length || !isJpegBuffer(buffer)) {
    const err = new Error('thumbnail must decode to a JPEG image');
    err.statusCode = 400;
    throw err;
  }
  if (buffer.length > MAX_JPEG_THUMBNAIL_BYTES) {
    const err = new Error(`thumbnail JPEG is too large: ${buffer.length} bytes > ${MAX_JPEG_THUMBNAIL_BYTES} bytes`);
    err.statusCode = 413;
    throw err;
  }
  return buffer;
}

function optionalPositiveInteger(value, fieldName) {
  if (value === undefined || value === null || value === '') return undefined;
  const number = Number(value);
  if (!Number.isInteger(number) || number < 1) {
    const err = new Error(`${fieldName} must be a positive integer`);
    err.statusCode = 400;
    throw err;
  }
  return number;
}

function pdfDocumentMetadata({ title, pageCount, thumbnailWidth, thumbnailHeight } = {}) {
  const metadata = {};
  if (typeof title === 'string' && title.trim()) metadata.title = title.trim();
  const normalizedPageCount = optionalPositiveInteger(pageCount, 'pageCount');
  const normalizedThumbnailWidth = optionalPositiveInteger(thumbnailWidth, 'thumbnailWidth');
  const normalizedThumbnailHeight = optionalPositiveInteger(thumbnailHeight, 'thumbnailHeight');
  if (normalizedPageCount !== undefined) metadata.pageCount = normalizedPageCount;
  if (normalizedThumbnailWidth !== undefined) metadata.thumbnailWidth = normalizedThumbnailWidth;
  if (normalizedThumbnailHeight !== undefined) metadata.thumbnailHeight = normalizedThumbnailHeight;
  return metadata;
}

function buildSendMediaPayload({ filePath, mediaType, caption, fileName, thumbnailDataUrl, jpegThumbnailBase64, title, pageCount, thumbnailWidth, thumbnailHeight }) {
  if (!filePath || !existsSync(filePath)) {
    const err = new Error(`File not found: ${filePath || '<missing filePath>'}`);
    err.statusCode = 404;
    throw err;
  }

  const buffer = readFileSync(filePath);
  const ext = filePath.toLowerCase().split('.').pop();
  const type = mediaType || inferMediaType(ext);

  switch (type) {
    case 'image':
      return { image: buffer, caption: caption || undefined, mimetype: MIME_MAP[ext] || 'image/jpeg' };
    case 'video':
      return { video: buffer, caption: caption || undefined, mimetype: MIME_MAP[ext] || 'video/mp4' };
    case 'document':
    default: {
      const msgPayload = {
        document: buffer,
        fileName: fileName || path.basename(filePath),
        caption: caption || undefined,
        mimetype: MIME_MAP[ext] || 'application/octet-stream',
      };
      if (msgPayload.mimetype === 'application/pdf') {
        Object.assign(msgPayload, pdfDocumentMetadata({ title, pageCount, thumbnailWidth, thumbnailHeight }));
      }
      const jpegThumbnail = decodeOptionalJpegThumbnail({ thumbnailDataUrl, jpegThumbnailBase64 });
      if (jpegThumbnail) msgPayload.jpegThumbnail = jpegThumbnail;
      return msgPayload;
    }
  }
}

async function sendMediaGroup(chatId, items, caption) {
  if (!Array.isArray(items) || items.length < 2) {
    const err = new Error('send-media-group requires at least two media items');
    err.statusCode = 400;
    throw err;
  }
  if (items.some(item => (item.mediaType || 'image') !== 'image')) {
    const err = new Error('send-media-group currently supports image items only');
    err.statusCode = 422;
    throw err;
  }
  for (const item of items) {
    if (!item?.filePath || !existsSync(item.filePath)) {
      const err = new Error(`File not found: ${item?.filePath || '<missing filePath>'}`);
      err.statusCode = 404;
      throw err;
    }
  }

  return enqueueSend(async () => {
    const album = generateWAMessageFromContent(
      chatId,
      proto.Message.fromObject({
        albumMessage: {
          expectedImageCount: items.length,
          expectedVideoCount: 0,
        },
      }),
      { userJid: sock.user?.id }
    );

    const imageMessages = [];
    for (let index = 0; index < items.length; index += 1) {
      const item = items[index];
      const msgPayload = imagePayloadFromPath(item.filePath, index === 0 ? caption : '');
      const imageMessage = await generateWAMessage(
        chatId,
        msgPayload,
        {
          logger,
          userJid: sock.user?.id,
          upload: sock.waUploadToServer,
        }
      );
      imageMessage.message.messageContextInfo = {
        ...(imageMessage.message.messageContextInfo || {}),
        messageAssociation: {
          associationType: proto.MessageAssociation.AssociationType.MEDIA_ALBUM,
          parentMessageKey: album.key,
          messageIndex: index,
        },
      };
      imageMessages.push(imageMessage);
    }

    const imageMessageIds = imageMessages.map(msg => msg?.key?.id).filter(Boolean);
    const messageIds = [album.key.id, ...imageMessageIds].filter(Boolean);
    const confirmationPromise = waitForMessageConfirmations(imageMessageIds, MEDIA_GROUP_CONFIRM_TIMEOUT_MS);

    logBridgeEvent('send-media-group-relay-start', {
      chatId,
      media_count: items.length,
      media_group: true,
      single_bubble: true,
      albumMessageId: album.key.id,
      imageMessageIds,
      confirm_timeout_ms: MEDIA_GROUP_CONFIRM_TIMEOUT_MS,
    });

    await relayMessageRawWithTimeout(chatId, album.message, { messageId: album.key.id });
    trackSentMessageId(album);
    if (MEDIA_GROUP_ITEM_DELAY_MS > 0) await sleep(MEDIA_GROUP_ITEM_DELAY_MS);

    for (const imageMessage of imageMessages) {
      await relayMessageRawWithTimeout(chatId, imageMessage.message, { messageId: imageMessage.key.id });
      trackSentMessageId(imageMessage);
      if (MEDIA_GROUP_ITEM_DELAY_MS > 0) await sleep(MEDIA_GROUP_ITEM_DELAY_MS);
    }

    const confirmation = await confirmationPromise;
    return { albumMessageId: album.key.id, messageIds, imageMessageIds, confirmed: true, confirmation };
  });
}

// Send multiple images as a native WhatsApp album/media group. If the bridge or
// upstream Baileys call fails, callers receive an error and must not decompose
// the artifact into per-image fallback messages.
app.post('/send-media-group', async (req, res) => {
  if (!sock || connectionState !== 'connected') {
    return res.status(503).json({ error: 'Not connected to WhatsApp' });
  }

  const { chatId, items, caption } = req.body;
  if (!chatId || !Array.isArray(items)) {
    return res.status(400).json({ error: 'chatId and items are required' });
  }

  try {
    const result = await sendMediaGroup(chatId, items, caption || '');
    logBridgeEvent('send-media-group-confirmed', { chatId, media_count: items.length, media_group: true, single_bubble: true, messageIds: result.messageIds, confirmation: result.confirmation });
    res.json({ success: true, confirmed: true, accepted: true, mediaGroup: true, media_count: items.length, ...result });
  } catch (err) {
    const timedOut = /confirmation timed out/i.test(err.message);
    const status = err.statusCode || (timedOut ? 504 : 500);
    const body = {
      error: timedOut ? 'media group not supported/confirmed' : err.message,
      detail: err.message,
      mediaGroup: true,
      media_count: Array.isArray(items) ? items.length : 0,
      confirmed: false,
      accepted: false,
      retryable: timedOut || status >= 500,
      confirmation: err.confirmation || null,
      supported: status < 500 && !timedOut,
    };
    logBridgeEvent('send-media-group-failed', { chatId, single_bubble: true, ...body });
    res.status(status).json(body);
  }
});

// Send media (image, video, document) natively
app.post('/send-media', async (req, res) => {
  if (!sock || connectionState !== 'connected') {
    return res.status(503).json({ error: 'Not connected to WhatsApp' });
  }

  const { chatId, filePath, mediaType, caption, fileName, thumbnailDataUrl, jpegThumbnailBase64, title, pageCount, thumbnailWidth, thumbnailHeight } = req.body;
  if (!chatId || !filePath) {
    return res.status(400).json({ error: 'chatId and filePath are required' });
  }

  try {
    if (!existsSync(filePath)) {
      return res.status(404).json({ error: `File not found: ${filePath}` });
    }

    const buffer = readFileSync(filePath);
    const ext = filePath.toLowerCase().split('.').pop();
    const type = mediaType || inferMediaType(ext);
    let msgPayload;

    switch (type) {
      case 'audio': {
        // WhatsApp only renders a native voice bubble (ptt) when the file is ogg/opus.
        // If the caller passes mp3, wav, m4a etc. (e.g. from Edge TTS / NeuTTS),
        // silently convert to ogg/opus via ffmpeg so ptt is always honoured.
        let audioBuffer = buffer;
        let audioExt = ext;
        const needsConversion = !['ogg', 'opus'].includes(ext);
        let tmpPath = null;
        if (needsConversion) {
          tmpPath = path.join(tmpdir(), `hermes_voice_${randomBytes(6).toString('hex')}.ogg`);
          try {
            execSync(
              `ffmpeg -y -i ${JSON.stringify(filePath)} -ar 48000 -ac 1 -c:a libopus ${JSON.stringify(tmpPath)}`,
              { timeout: 30000, stdio: 'pipe' }
            );
            audioBuffer = readFileSync(tmpPath);
            audioExt = 'ogg';
          } catch (convErr) {
            // ffmpeg not available or conversion failed — fall back to original format
            console.warn('[bridge] ffmpeg conversion failed, sending as file attachment:', convErr.message);
          } finally {
            try { if (tmpPath && existsSync(tmpPath)) unlinkSync(tmpPath); } catch (_) {}
          }
        }
        const audioMime = (audioExt === 'ogg' || audioExt === 'opus') ? 'audio/ogg; codecs=opus' : 'audio/mpeg';
        msgPayload = { audio: audioBuffer, mimetype: audioMime, ptt: audioExt === 'ogg' || audioExt === 'opus' };
        break;
      }
      default:
        msgPayload = buildSendMediaPayload({ filePath, mediaType: type, caption, fileName, thumbnailDataUrl, jpegThumbnailBase64, title, pageCount, thumbnailWidth, thumbnailHeight });
        break;
    }

    const thumbnailIncluded = Buffer.isBuffer(msgPayload?.jpegThumbnail);
    const documentMetadataFields = ['title', 'pageCount', 'thumbnailWidth', 'thumbnailHeight']
      .filter(field => Object.prototype.hasOwnProperty.call(msgPayload || {}, field));
    const sent = await sendWithTimeout(chatId, msgPayload);

    trackSentMessageId(sent);

    res.json({ success: true, messageId: sent?.key?.id, thumbnailIncluded, documentMetadataFields });
  } catch (err) {
    res.status(err.statusCode || 500).json({ error: err.message });
  }
});

// Typing indicator
app.post('/typing', async (req, res) => {
  if (!sock || connectionState !== 'connected') {
    return res.status(503).json({ error: 'Not connected' });
  }

  const { chatId } = req.body;
  if (!chatId) return res.status(400).json({ error: 'chatId required' });

  try {
    await sock.sendPresenceUpdate('composing', chatId);
    res.json({ success: true });
  } catch (err) {
    res.json({ success: false });
  }
});

// List participating groups (loopback-only via Host validation above). Useful for
// resolving human group names to WhatsApp JIDs when configuring local routing.
app.get('/groups', async (req, res) => {
  if (!sock || connectionState !== 'connected') {
    return res.status(503).json({ error: 'Not connected to WhatsApp' });
  }

  try {
    const groups = await sock.groupFetchAllParticipating();
    const payload = Object.entries(groups).map(([id, metadata]) => ({
      id,
      subject: metadata.subject,
      owner: metadata.owner || '',
      announce: !!metadata.announce,
      restrict: !!metadata.restrict,
      isCommunity: !!metadata.isCommunity,
      isCommunityAnnounce: !!metadata.isCommunityAnnounce,
      linkedParent: metadata.linkedParent || '',
      participantsCount: Array.isArray(metadata.participants) ? metadata.participants.length : 0,
    })).sort((a, b) => String(a.subject || '').localeCompare(String(b.subject || '')));
    res.json(payload);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Chat info
app.get('/chat/:id', async (req, res) => {
  const chatId = req.params.id;
  const isGroup = chatId.endsWith('@g.us');

  if (isGroup && sock) {
    try {
      const metadata = await sock.groupMetadata(chatId);
      return res.json({
        name: metadata.subject,
        isGroup: true,
        participants: metadata.participants.map(p => p.id),
      });
    } catch {
      // Fall through to default
    }
  }

  res.json({
    name: chatId.replace(/@.*/, ''),
    isGroup,
    participants: [],
  });
});

// Health check
app.get('/health', (req, res) => {
  res.json({
    status: connectionState,
    queueLength: messageQueue.length,
    uptime: process.uptime(),
    scriptHash: SCRIPT_HASH,
  });
});

// Start
if (!BRIDGE_TEST_MODE && PAIR_ONLY) {
  // Pair-only mode: just connect, show QR, save creds, exit. No HTTP server.
  console.log('📱 WhatsApp pairing mode');
  console.log(`📁 Session: ${SESSION_DIR}`);
  console.log();
  startSocket();
} else if (!BRIDGE_TEST_MODE) {
  app.listen(PORT, '127.0.0.1', () => {
    console.log(`🌉 WhatsApp bridge listening on port ${PORT} (mode: ${WHATSAPP_MODE})`);
    console.log(`📁 Session stored in: ${SESSION_DIR}`);
    if (ALLOWED_USERS.size > 0) {
      console.log(`🔒 Allowed users: ${Array.from(ALLOWED_USERS).join(', ')}`);
    } else if (WHATSAPP_MODE === 'self-chat') {
      console.log(`🔒 Self-chat mode — only your own messages to yourself are processed.`);
    } else {
      console.log(`🔒 No WHATSAPP_ALLOWED_USERS set — incoming messages are rejected.`);
      console.log(`   Set WHATSAPP_ALLOWED_USERS=<phone> to authorize specific users,`);
      console.log(`   or WHATSAPP_ALLOWED_USERS=* for an explicit open bot.`);
    }
    console.log();
    startSocket();
  });
}

export {
  noteMessageConfirmation,
  waitForMessageConfirmations,
  confirmationIsPositive,
  loadForwardRules,
  loadIgnoredChatIds,
  isIgnoredChat,
  decodeOptionalJpegThumbnail,
  buildSendMediaPayload,
  buildSocketConfig,
  proto,
  retryStorePath,
  storeOutboundMessageForRetry,
  getStoredMessageForRetry,
  validateOutboundPayload,
  validateRelayMessage,
  getBridgeEventsForTest,
  resetBridgeEventsForTest,
  copyMessageWithPrefix,
  setBridgeTestSocket,
  app,
};
