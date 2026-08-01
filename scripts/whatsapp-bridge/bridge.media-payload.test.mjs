import test from 'node:test';
import assert from 'node:assert/strict';
import { mediaPayloadForFile } from './bridge_helpers.js';

test('document media payload preserves jpeg thumbnail title and pageCount', () => {
  const thumbnail = Buffer.from([0xff, 0xd8, 0xff, 0xd9]);
  const payload = mediaPayloadForFile({
    buffer: Buffer.from('%PDF-1.4\n'),
    filePath: '/tmp/staging-thumbnail.pdf',
    mediaType: 'document',
    caption: 'caption ok',
    fileName: 'staging-thumbnail.pdf',
    thumbnailDataUrl: `data:image/jpeg;base64,${thumbnail.toString('base64')}`,
    title: 'Staging thumbnail PDF',
    pageCount: 2,
    thumbnailWidth: 120,
    thumbnailHeight: 160,
  });

  assert.equal(payload.caption, 'caption ok');
  assert.equal(payload.title, 'Staging thumbnail PDF');
  assert.equal(payload.pageCount, 2);
  assert.equal(payload.thumbnailWidth, 120);
  assert.equal(payload.thumbnailHeight, 160);
  assert.deepEqual(payload.jpegThumbnail, thumbnail);
});
